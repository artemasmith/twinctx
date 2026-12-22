//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/artemasmith/twinctx/experimental/replica/policy"
)

// Tie the durable prefix to the exact full rebuild. A legacy process may
// advance quality_checkpoint_v3 without knowing about the prefix.
type journalPrefix struct {
	size   int64
	digest []byte
}

func journalTail(tx *sql.Tx, dir string, previous, current indexVersion) (journalPrefix, map[string]json.RawMessage, error) {
	var next journalPrefix
	if current.journal == "" {
		return next, nil, nil
	}
	f, err := os.Open(filepath.Join(dir, "outbox.jsonl"))
	if err != nil {
		return next, nil, err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		return next, nil, err
	}
	st, err := f.Stat()
	if err != nil {
		return next, nil, err
	}
	if st.Size() > 0 {
		var end [1]byte
		if _, err = f.ReadAt(end[:], st.Size()-1); err != nil {
			return next, nil, err
		}
		if end[0] != '\n' {
			return next, nil, nil
		}
	}
	var old journalPrefix
	var tail map[string]json.RawMessage
	h := sha256.New()
	if previous.snapshot == current.snapshot && previous.marker == current.marker && previous.journal != "" {
		err = tx.QueryRow("SELECT size,digest FROM journal_prefix WHERE singleton=1 AND snapshot=? AND journal=? AND marker=?", previous.snapshot, previous.journal, previous.marker).Scan(&old.size, &old.digest)
		if err != nil && err != sql.ErrNoRows {
			return next, nil, err
		}
		if err == nil && old.size >= 0 && old.size < st.Size() {
			if _, err = io.CopyN(h, f, old.size); err != nil {
				return next, nil, err
			}
			if bytes.Equal(h.Sum(nil), old.digest) {
				tail = make(map[string]json.RawMessage)
				if err = decodeJournal(io.TeeReader(f, h), tail); err != nil {
					return next, nil, err
				}
			}
		}
	}
	if tail == nil {
		if _, err = io.Copy(h, f); err != nil {
			return next, nil, err
		}
	}
	return journalPrefix{st.Size(), h.Sum(nil)}, tail, nil
}

// Only independent identities can leave every existing window untouched.
// Validate the entire batch before making the first change.
func appendIndependent(tx *sql.Tx, tail map[string]json.RawMessage) ([]byte, error) {
	var q quality
	var report []byte
	if err := tx.QueryRow("SELECT report FROM quality_checkpoint_v3 WHERE singleton=1").Scan(&report); err != nil {
		return nil, err
	}
	if json.Unmarshal(report, &q) != nil || q.Status != "green" {
		return nil, nil
	}
	var ok int
	if err := tx.QueryRow("SELECT total=(SELECT count(*) FROM archive_docs) FROM archive_checkpoint WHERE singleton=1").Scan(&ok); err != nil || ok != 1 {
		return nil, nil
	}
	seen := map[historyKey]bool{}
	var all []policy.Record
	for hash, raw := range tail {
		var r policy.Record
		if json.Unmarshal(raw, &r) != nil || r.ID == "" || r.Supersedes != "" || bytes.Contains(raw, []byte(archiveBatch)) {
			return nil, nil
		}
		if r.ProjectID == "" {
			switch r.ID {
			case "m1", "m2", "a1", "legacy/id", "b", "c":
				return nil, nil
			}
			if pilotID.MatchString(r.ID) {
				return nil, nil
			}
		}
		r.Hash = hash
		key := historyKey{r.ProjectID, r.ID}
		if seen[key] {
			return nil, nil
		}
		seen[key] = true
		var identical, related bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM docs WHERE hash=?1),
 EXISTS(SELECT 1 FROM docs WHERE id=?2 AND project=?3) OR
 EXISTS(SELECT 1 FROM docs WHERE replaces<>'' AND replaces=?2 AND project=?3)`, hash, r.ID, r.ProjectID).Scan(&identical, &related); err != nil {
			return nil, err
		}
		if identical {
			delete(tail, hash)
			continue
		}
		if related {
			return nil, nil
		}
		all = append(all, r)
	}
	windows := policy.Compile(all)
	for _, w := range windows {
		if w.Status != "verified" {
			return nil, nil
		}
	}
	for hash, w := range windows {
		if _, err := tx.Exec("INSERT INTO visibility(hash,start,stop,status) VALUES(?,?,?,?)", hash, w.Start, w.End, w.Status); err != nil {
			return nil, err
		}
	}
	if err := insertDocs(tx, tail); err != nil {
		return nil, err
	}
	q.Total += len(all)
	return json.Marshal(q)
}

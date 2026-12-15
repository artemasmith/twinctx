//go:build sqlite_fts5

package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

// Store the text once. Keep conflicting versions in the derived table so
// that the visibility check also considers versions that did not MATCH.
const indexSchema = `
CREATE TABLE IF NOT EXISTS checkpoint(singleton INTEGER PRIMARY KEY, snapshot TEXT, journal TEXT);
CREATE TABLE IF NOT EXISTS docs(
 hash TEXT NOT NULL UNIQUE, id TEXT NOT NULL, text TEXT NOT NULL,
 project TEXT NOT NULL, expires INTEGER, replaces TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS by_id ON docs(id);
CREATE INDEX IF NOT EXISTS by_replacement ON docs(replaces) WHERE replaces <> '';
CREATE VIRTUAL TABLE IF NOT EXISTS words USING fts5(text, content='docs', tokenize='unicode61');
CREATE TRIGGER IF NOT EXISTS added AFTER INSERT ON docs BEGIN
 INSERT INTO words(rowid,text) VALUES(new.rowid,new.text);
END;
CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON docs BEGIN
 INSERT INTO words(words,rowid,text) VALUES('delete',old.rowid,old.text);
END;`

const rankedSearch = `
SELECT d.id,CASE WHEN d.hash GLOB 'vault:*' THEN snippet(words,0,'','',' … ',48) ELSE d.text END,d.project FROM words JOIN docs d ON d.rowid=words.rowid
WHERE words MATCH ?1 AND (?5 OR d.hash NOT GLOB 'vault:*') AND (?2='' OR d.project=?2)
 AND (?2<>'' OR d.project NOT IN ('owner-card-v1','owner-dialog-v1','owner-archive-v1'))
 AND (d.expires IS NULL OR d.expires>?3)
 AND NOT EXISTS (SELECT 1 FROM docs x WHERE x.id=d.id AND (x.hash GLOB 'vault:*')=(d.hash GLOB 'vault:*') AND x.rowid<>d.rowid)
 AND NOT EXISTS (SELECT 1 FROM docs x WHERE x.replaces<>'' AND x.replaces=d.id AND d.hash NOT GLOB 'vault:*'
   AND NOT EXISTS (SELECT 1 FROM docs y WHERE y.id=x.id AND y.hash NOT GLOB 'vault:*' AND y.rowid<>x.rowid))
ORDER BY CASE WHEN ?2='owner-dialog-v1' THEN d.id END DESC,rank,d.id LIMIT ?4`

var indexTokens = regexp.MustCompile(`[\pL\pN]+`)

func search(dir, query, project string, limit int) ([]Fact, error) {
	hits := []Fact{}
	terms := indexTokens.FindAllString(query, -1)
	if len(terms) == 0 {
		return hits, nil
	}
	// Only literal terms, even if the user types FTS syntax.
	match := `"` + strings.Join(terms, `" "`) + `"`
	return searchIndex(dir, project, limit, func(*sql.DB) (string, error) { return match, nil })
}

func searchIndex(dir, project string, limit int, buildMatch func(*sql.DB) (string, error)) ([]Fact, error) {
	hits := []Fact{}
	db, err := openIndex(dir)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	for attempt := 0; attempt < 3; attempt++ {
		err = refreshIndex(db, dir)
		if !errors.Is(err, errSourcesChanged) {
			break
		}
	}
	if err != nil {
		return nil, err
	}
	match, err := buildMatch(db)
	if err != nil || match == "" {
		return hits, err
	}
	rows, err := db.Query(rankedSearch, match, project, time.Now().UnixNano(), limit, vaultEnabled(dir))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var hit Fact
		if err = rows.Scan(&hit.ID, &hit.Text, &hit.ProjectID); err != nil {
			return nil, err
		}
		hits = append(hits, hit)
	}
	return hits, rows.Err()
}

var errSourcesChanged = errors.New("replica changed while indexing")

func sourceStamp(path string) (string, error) {
	fi, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", errors.New("invalid replica source")
	}
	return fmt.Sprintf("%d:%d:%d", fi.Sys().(*syscall.Stat_t).Ino, fi.Size(), fi.ModTime().UnixNano()), nil
}

func refreshIndex(db *sql.DB, dir string) error {
	// Avoid acquiring the writer lock while a background vault refresh commits.
	var priorState, priorBox string
	if db.QueryRow("SELECT snapshot,journal FROM checkpoint WHERE singleton=1").Scan(&priorState, &priorBox) == nil {
		state, e := sourceStamp(filepath.Join(dir, "state.json"))
		box, f := sourceStamp(filepath.Join(dir, "outbox.jsonl"))
		if e == nil && f == nil && state == priorState && box == priorBox {
			return nil
		}
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	statePath, boxPath := filepath.Join(dir, "state.json"), filepath.Join(dir, "outbox.jsonl")
	snapshot, err := sourceStamp(statePath)
	if err != nil {
		return err
	}
	journal, err := sourceStamp(boxPath)
	if err != nil {
		return err
	}
	var oldSnapshot, oldJournal string
	err = tx.QueryRow("SELECT snapshot,journal FROM checkpoint WHERE singleton=1").Scan(&oldSnapshot, &oldJournal)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if (snapshot == "" && oldSnapshot != "") || (journal == "" && oldJournal != "") {
		return errors.New("replica source disappeared")
	}
	if err == nil && snapshot == oldSnapshot && journal == oldJournal {
		return tx.Commit()
	}

	var state struct{ Records map[string]json.RawMessage }
	if snapshot != "" {
		b, err := os.ReadFile(statePath)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(b, &state); err != nil || state.Records == nil {
			return errors.New("invalid snapshot")
		}
		for hash, raw := range state.Records {
			if fmt.Sprintf("%x", sha256.Sum256(raw)) != hash {
				return errors.New("snapshot checksum mismatch")
			}
		}
	} else {
		state.Records = make(map[string]json.RawMessage)
	}
	if journal != "" {
		if err = addJournal(boxPath, state.Records); err != nil {
			return err
		}
	}
	if err = applyDelta(tx, state.Records); err != nil {
		return err
	}
	if next, e := sourceStamp(statePath); e != nil || snapshot != next {
		return errSourcesChanged
	}
	if next, e := sourceStamp(boxPath); e != nil || journal != next {
		return errSourcesChanged
	}
	if _, err = tx.Exec("INSERT OR REPLACE INTO checkpoint VALUES(1,?,?)", snapshot, journal); err != nil {
		return err
	}
	return tx.Commit()
}

func addJournal(path string, records map[string]json.RawMessage) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		return err
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(nil, 8<<20)
	for scanner.Scan() {
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		// Match twinsync's canonical JSON, preserving large numbers and all metadata.
		var fields map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if !json.Valid(raw) || dec.Decode(&fields) != nil {
			return errors.New("invalid journal record")
		}
		b, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		records[fmt.Sprintf("%x", sha256.Sum256(b))] = b
	}
	return scanner.Err()
}

// Consume the snapshot map, touching the FTS index only for changed rows.
func applyDelta(tx *sql.Tx, records map[string]json.RawMessage) error {
	rows, err := tx.Query("SELECT hash FROM docs WHERE hash NOT GLOB 'vault:*'")
	if err != nil {
		return err
	}
	defer rows.Close()
	var removed []string
	for rows.Next() {
		var hash string
		if err = rows.Scan(&hash); err != nil {
			return err
		}
		if _, exists := records[hash]; exists {
			delete(records, hash)
		} else {
			removed = append(removed, hash)
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, hash := range removed {
		if _, err = tx.Exec("DELETE FROM docs WHERE hash=?", hash); err != nil {
			return err
		}
	}
	insert, err := tx.Prepare("INSERT INTO docs(hash,id,text,project,expires,replaces) VALUES(?,?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer insert.Close()
	for hash, raw := range records {
		var d struct {
			Fact
			ValidTo    string `json:"valid_to"`
			Supersedes string `json:"supersedes"`
		}
		if err = json.Unmarshal(raw, &d); err != nil || d.ID == "" {
			return errors.New("invalid indexed fact")
		}
		var expires any
		if d.ValidTo != "" {
			end, err := time.Parse(time.RFC3339, d.ValidTo)
			if err != nil {
				return err
			}
			expires = end.UnixNano()
		}
		if _, err = insert.Exec(hash, d.ID, d.Text, d.ProjectID, expires, d.Supersedes); err != nil {
			return err
		}
	}
	return nil
}

func openIndex(dir string) (*sql.DB, error) {
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("insecure replica directory")
	}
	name := "index.db"
	// Older warm MCP processes prune every non-journal row. Isolate their cache.
	if vaultEnabled(dir) {
		raw, e := readVaultFile(filepath.Join(dir, "vault.json"), true)
		if e != nil {
			return nil, e
		}
		// A changed vault must never expose a previous root's snapshot.
		name = fmt.Sprintf("index-vault-%x.db", sha256.Sum256(raw))
	}
	path, err := filepath.Abs(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	info, err = f.Stat()
	f.Close()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("insecure index")
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "_busy_timeout=5000&_txlock=immediate&_journal_mode=WAL"}
	db, err := sql.Open("sqlite3", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(indexSchema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

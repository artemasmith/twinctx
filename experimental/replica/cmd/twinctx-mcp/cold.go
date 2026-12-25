//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// These are snapshot keys only. The index itself contains a union with the
// outbox, so querying docs cannot tell us which writes have been delivered.
type snapshotKeys map[string]bool

func keyDigest(stamp string, data []byte) []byte {
	h := sha256.New()
	h.Write([]byte(stamp))
	h.Write([]byte{0})
	h.Write(data)
	return h.Sum(nil)
}

func saveSnapshotKeys(tx *sql.Tx, stamp string, keys snapshotKeys) error {
	data := make([]byte, 0, len(keys)*64)
	for key := range keys {
		data = append(data, key...)
	}
	sum := keyDigest(stamp, data)
	_, err := tx.Exec("INSERT OR REPLACE INTO snapshot_keys VALUES(1,?,?,?)", stamp, data, sum[:])
	return err
}

type rowReader interface{ QueryRow(string, ...any) *sql.Row }

func cachedKeys(db rowReader, stamp string) snapshotKeys {
	var data, check []byte
	if stamp == "" || db.QueryRow("SELECT hashes,digest FROM snapshot_keys WHERE singleton=1 AND snapshot=?", stamp).Scan(&data, &check) != nil || len(data)%64 != 0 {
		return nil
	}
	sum := keyDigest(stamp, data)
	if !bytes.Equal(sum[:], check) {
		return nil
	}
	keys := make(snapshotKeys, len(data)/64)
	for len(data) > 0 {
		keys[string(data[:64])] = true
		data = data[64:]
	}
	return keys
}

// Verify every byte of a replacement snapshot, retaining at most one raw
// value in the decoder plus previously unseen rows requested by the caller.
// A nil output requests membership only (health on pre-upgrade indexes).
func scanSnapshot(path string, known snapshotKeys, output map[string]json.RawMessage) (snapshotKeys, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if st, e := f.Stat(); e != nil || !st.Mode().IsRegular() {
		return nil, errors.New("invalid snapshot file")
	}
	dec := json.NewDecoder(f)
	take := func(delim json.Delim) bool { v, e := dec.Token(); return e == nil && v == delim }
	invalid := errors.New("invalid snapshot")
	if !take('{') {
		return nil, invalid
	}
	var keys snapshotKeys
	var raw json.RawMessage
	for dec.More() {
		token, e := dec.Token()
		field, ok := token.(string)
		if e != nil || !ok {
			return nil, invalid
		}
		if !strings.EqualFold(field, "Records") {
			if dec.Decode(&raw) != nil {
				return nil, invalid
			}
			continue
		}
		if keys != nil || !take('{') {
			return nil, invalid
		}
		keys = make(snapshotKeys, len(known))
		for dec.More() {
			token, e = dec.Token()
			key, ok := token.(string)
			if e != nil || !ok || len(key) != 64 || keys[key] || dec.Decode(&raw) != nil {
				return nil, invalid
			}
			sum := sha256.Sum256(raw)
			if hex.EncodeToString(sum[:]) != key {
				return nil, errors.New("snapshot checksum mismatch")
			}
			keys[key] = true
			if output != nil && !known[key] {
				output[key] = bytes.Clone(raw)
			}
		}
		if !take('}') {
			return nil, invalid
		}
	}
	if !take('}') || keys == nil || dec.Decode(&raw) != io.EOF {
		return nil, invalid
	}
	return keys, nil
}

func coldAppend(tx *sql.Tx, dir string, previous, current indexVersion, prefix journalPrefix) ([]byte, error) {
	// A rewritten journal can preserve inode, length and modification time.
	if current.journal != "" {
		var ok int
		if tx.QueryRow("SELECT 1 FROM journal_prefix WHERE singleton=1 AND snapshot=? AND journal=? AND marker=? AND size=? AND digest=?", previous.snapshot, previous.journal, previous.marker, prefix.size, prefix.digest).Scan(&ok) != nil {
			return nil, nil
		}
	}
	old := cachedKeys(tx, previous.snapshot)
	if old == nil {
		return nil, nil
	}
	extra := map[string]json.RawMessage{}
	keys, err := scanSnapshot(filepath.Join(dir, "state.json"), old, extra)
	if err != nil {
		return nil, err
	}
	for key := range old {
		if !keys[key] {
			return nil, nil
		}
	}
	report, err := appendIndependent(tx, extra)
	if err != nil || report == nil {
		return nil, err
	}
	return report, saveSnapshotKeys(tx, current.snapshot, keys)
}

func snapshotOverlap(db *sql.DB, path string, unique map[string]json.RawMessage) (int, error) {
	stamp, err := sourceStamp(path)
	if err != nil || stamp == "" {
		return 0, err
	}
	keys := cachedKeys(db, stamp)
	if keys == nil {
		keys, err = scanSnapshot(path, nil, nil)
		if err != nil {
			return 0, err
		}
	}
	n := 0
	for key := range unique {
		if keys[key] {
			n++
		}
	}
	if next, e := sourceStamp(path); e != nil || next != stamp {
		return 0, errSourcesChanged
	}
	return n, nil
}

//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

// JSON framing makes the project/key pair unambiguous. Do not journal the key.
func clientToken(project, operation string) [16]byte {
	raw, _ := json.Marshal([3]string{"twinctx-remember-v1", project, operation})
	digest := sha256.Sum256(raw)
	return [16]byte(digest[:16])
}

// twinsync takes lock before reading outbox. Use the same order for all
// compare-and-append operations. Never hold an outbox lock while loading it.
func withFactLock(dir string, fn func(map[string]json.RawMessage) error) error {
	if !privateDir(dir) {
		return errors.New("unsafe replica")
	}
	path := filepath.Join(dir, "lock")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if !privateImportFile(f) {
		return errors.New("unsafe lock")
	}
	end := time.Now().Add(5 * time.Second)
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) || time.Now().After(end) {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
	held, err := f.Stat()
	if err != nil {
		return err
	}
	current, err := os.Lstat(path)
	if err != nil || !os.SameFile(held, current) || !privateImportFile(f) {
		return errors.New("lock replaced")
	}
	records, err := loadRecords(dir)
	if err != nil {
		return err
	}
	return fn(records)
}

func appendClientFact(dir string, fields map[string]string) (string, error) {
	id := fields["id"]
	raw, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	err = withFactLock(dir, func(records map[string]json.RawMessage) error {
		found := false
		for _, record := range records {
			if !bytes.Contains(record, []byte(id)) {
				continue
			}
			var stored struct{ ID string }
			if err := json.Unmarshal(record, &stored); err != nil {
				return err
			}
			if stored.ID != id {
				continue
			}
			if found || !bytes.Equal(raw, record) {
				return errors.New("incompatible operation")
			}
			found = true
		}
		// Even a retired version can be acknowledged after a lost reply. A replay
		// must never reactivate it, nor append a second child to its predecessor.
		if found {
			return nil
		}
		if parent := fields["supersedes"]; parent != "" {
			chain, e := factChain(records, fields["project_id"], parent)
			if e != nil || len(chain) == 0 || chain[len(chain)-1].ID != parent || chain[len(chain)-1].Action != "" {
				return errors.New("ambiguous or stale predecessor")
			}
		}
		_, err := appendRecord(dir, fields)
		return err
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

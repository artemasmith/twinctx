//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"

	"github.com/artemasmith/twinctx/experimental/replica/policy"
)

type quality struct {
	excluded    []string // Exact verified hashes, never serialized in the report.
	Status      string   `json:"status"`
	Total       int      `json:"total"`
	Conflicts   int      `json:"conflicts"`
	Missing     int      `json:"missing"`
	Candidates  int      `json:"candidates"`
	Quarantined int      `json:"quarantined"`
	Ambiguous   int      `json:"ambiguous"`
}

// The public fixture is identified by all canonical content hashes together.
// A matching filename, note body, or ID alone never authorizes exclusion.
const pilotDigest = "da1dfbf10119bd770a45c2940ce37efe7dfb33df65c210b35d2ea92b8e85b6c9"
const quarantineDecision = `{"sha256":"` + pilotDigest + `"}` + "\n"

var pilotID = regexp.MustCompile(`^pilot0[0-9]{4}$`)

func inspectMemory(records map[string]json.RawMessage, enabled bool) (quality, map[string]policy.Window, error) {
	type key struct{ project, id string }
	counts := make(map[key]int, len(records))
	parents := make(map[key]bool)
	all := make([]policy.Record, 0, len(records))
	var hashes []string
	q := quality{Status: "green", Total: len(records)}
	for hash, raw := range records {
		var r policy.Record
		if json.Unmarshal(raw, &r) != nil || r.ID == "" {
			return quality{Status: "unknown"}, nil, errors.New("invalid memory record")
		}
		r.Hash = hash
		all = append(all, r)
		k := key{r.ProjectID, r.ID}
		counts[k]++
		if counts[k] == 2 {
			q.Conflicts++
		}
		if r.Supersedes != "" {
			parents[key{r.ProjectID, r.Supersedes}] = true
		}
		if r.ProjectID == "" && pilotID.MatchString(r.ID) {
			hashes = append(hashes, hash)
		}
	}
	if len(hashes) == 10000 {
		slices.Sort(hashes)
		digest := sha256.New()
		for _, h := range hashes {
			io.WriteString(digest, h)
		}
		if fmt.Sprintf("%x", digest.Sum(nil)) == pilotDigest {
			q.Candidates = len(hashes)
		}
	}
	if enabled {
		if q.Candidates == 0 {
			return quality{Status: "unknown"}, nil, errors.New("fixture fingerprint mismatch")
		}
		for _, hash := range hashes {
			delete(records, hash)
		}
		q.Quarantined = len(hashes)
		q.excluded = hashes
	}
	for p := range parents {
		if counts[p] == 0 {
			q.Missing++
		}
	}
	// Evaluate the remaining histories exactly once, including references
	// that may now point to a quarantined predecessor.
	if enabled {
		all = slices.DeleteFunc(all, func(r policy.Record) bool { return records[r.Hash] == nil })
	}
	windows := policy.Compile(all)
	for _, window := range windows {
		if window.Status == "ambiguous" {
			q.Ambiguous++
		}
		if window.Status != "verified" {
			q.Status = "review"
		}
	}
	if q.Candidates > q.Quarantined {
		q.Status = "review"
	}
	return q, windows, nil
}

func quarantineEnabled(dir string) (bool, error) {
	f, err := os.OpenFile(filepath.Join(dir, "quarantine.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	if !privateImportFile(f) {
		return false, errors.New("invalid quarantine permissions")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(len(quarantineDecision)+1)))
	if err != nil || string(data) != quarantineDecision {
		return false, errors.New("invalid quarantine decision")
	}
	return true, nil
}

func backupSource(src, dst string) error {
	in, err := os.OpenFile(src, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer in.Close()
	if !privateImportFile(in) {
		return errors.New("unsafe memory source")
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	before := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, before), in)
	if err == nil {
		err = out.Sync()
	}
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	copyFile, err := os.OpenFile(dst, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer copyFile.Close()
	after := sha256.New()
	if !privateImportFile(copyFile) {
		return errors.New("unsafe backup")
	}
	if _, err = io.Copy(after, copyFile); err != nil {
		return err
	}
	if !bytes.Equal(before.Sum(nil), after.Sum(nil)) {
		return errors.New("memory backup verification failed")
	}
	return nil
}

func syncMaintenanceDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func activateQuarantine(dir string, stamps map[string]string) error {
	backups, err := dialogDir(dir, "backups")
	if err != nil {
		return err
	}
	dest, err := os.MkdirTemp(backups, "memory-")
	if err != nil {
		return err
	}
	for name, stamp := range stamps {
		if stamp != "" {
			if err = backupSource(filepath.Join(dir, name), filepath.Join(dest, name)); err != nil {
				return err
			}
		}
	}
	for _, path := range []string{dest, backups} {
		if err = syncMaintenanceDir(path); err != nil {
			return err
		}
	}
	marker, err := os.CreateTemp(dir, ".quarantine-")
	if err != nil {
		return err
	}
	defer os.Remove(marker.Name())
	if _, err = marker.WriteString(quarantineDecision); err == nil {
		err = marker.Sync()
	}
	if closeErr := marker.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	for name, prior := range stamps {
		if current, e := sourceStamp(filepath.Join(dir, name)); e != nil || current != prior {
			return errSourcesChanged
		}
	}
	return os.Rename(marker.Name(), filepath.Join(dir, "quarantine.json"))
}

func maintain(dir, action string) (quality, error) {
	unknown := quality{Status: "unknown"}
	if !privateDir(dir) {
		return unknown, errors.New("unsafe memory directory")
	}
	lock, err := os.Open(dir)
	if err != nil {
		return unknown, err
	}
	defer lock.Close()
	// Serialize explicit maintenance decisions without creating a file on audit.
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return unknown, err
	}
	enabled, err := quarantineEnabled(dir)
	if err != nil {
		return unknown, err
	}
	target := enabled
	switch action {
	case "audit":
	case "quarantine":
		target = true
	case "restore":
		target = false
	default:
		return unknown, errors.New("unknown maintenance operation")
	}
	stamps := map[string]string{}
	for _, name := range []string{"state.json", "outbox.jsonl"} {
		stamp, e := sourceStamp(filepath.Join(dir, name))
		if e != nil {
			return unknown, e
		}
		stamps[name] = stamp
	}
	records, err := loadRecords(dir)
	if err != nil {
		return unknown, err
	}
	q, _, err := inspectMemory(records, target)
	if err != nil {
		return unknown, err
	}
	if enabled == target {
		return q, nil
	}
	if target {
		err = activateQuarantine(dir, stamps)
	} else {
		err = os.Remove(filepath.Join(dir, "quarantine.json"))
	}
	if err != nil {
		return unknown, err
	}
	if err = lock.Sync(); err != nil {
		return unknown, err
	}
	return q, nil
}

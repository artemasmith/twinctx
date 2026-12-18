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
	KnownMissing      int          `json:"known_missing"`
	IncompleteHistory int          `json:"incomplete_history"`
	HistoryGaps       []historyGap `json:"history_gaps,omitempty"`
	NewGaps           []string     `json:"new_gaps,omitempty"`

	excluded        []string // Exact verified hashes, never serialized in the report.
	excludedTests   []string
	TestCandidates  int    `json:"test_candidates"`
	TestQuarantined int    `json:"test_quarantined"`
	Status          string `json:"status"`
	Total           int    `json:"total"`
	Conflicts       int    `json:"conflicts"`
	Missing         int    `json:"missing"`
	Candidates      int    `json:"candidates"`
	Quarantined     int    `json:"quarantined"`
	Ambiguous       int    `json:"ambiguous"`
}

// The public fixture is identified by all canonical content hashes together.
// A matching filename, note body, or ID alone never authorizes exclusion.
const pilotDigest = "da1dfbf10119bd770a45c2940ce37efe7dfb33df65c210b35d2ea92b8e85b6c9"
const quarantineDecision = `{"sha256":"` + pilotDigest + `"}` + "\n"

var pilotID = regexp.MustCompile(`^pilot0[0-9]{4}$`)

// Pin the complete union from the historical test journals. IDs alone
// cannot prove provenance. There is no runtime override of the digest.
var historyDigest = "d792030423cd6dc0f7f96e1918d93a56175c8c2ecf36dce45bc1ff7b1b5890f3"

const testMarker = "quarantine-tests.json"

var testDecision = `{"sha256":"` + historyDigest + `"}` + "\n"

func matchesBatch(hashes []string, count int, want string) bool {
	if len(hashes) != count {
		return false
	}
	slices.Sort(hashes)
	digest := sha256.New()
	for _, h := range hashes {
		io.WriteString(digest, h)
	}
	return fmt.Sprintf("%x", digest.Sum(nil)) == want
}

func inspectMemory(records map[string]json.RawMessage, enabled, tests bool) (quality, map[string]policy.Window, error) {
	return inspectHistories(records, enabled, tests, false)
}

func inspectHistories(records map[string]json.RawMessage, enabled, tests, audit bool) (quality, map[string]policy.Window, error) {
	counts := make(map[historyKey]int, len(records))
	children := make(map[historyKey][]policy.Record)
	all := make([]policy.Record, 0, len(records))
	var hashes, history []string
	q := quality{Status: "green", Total: len(records)}
	for hash, raw := range records {
		var r policy.Record
		if json.Unmarshal(raw, &r) != nil || r.ID == "" {
			return quality{Status: "unknown"}, nil, errors.New("invalid memory record")
		}
		r.Hash = hash
		all = append(all, r)
		if r.ProjectID == "" {
			switch r.ID {
			case "m1", "m2", "a1", "legacy/id", "b", "c":
				history = append(history, hash)
			default:
				if pilotID.MatchString(r.ID) {
					hashes = append(hashes, hash)
				}
			}
		}
	}
	if matchesBatch(hashes, 10000, pilotDigest) {
		q.Candidates = len(hashes)
	}
	if matchesBatch(history, 323, historyDigest) {
		q.TestCandidates = len(history)
	}
	if tests {
		if q.TestCandidates == 0 {
			return quality{Status: "unknown"}, nil, errors.New("history fingerprint mismatch")
		}
		for _, hash := range history {
			delete(records, hash)
		}
		q.TestQuarantined = len(history)
		q.excludedTests = history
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
	// Count identity conflicts and missing predecessors only among visible histories.
	if enabled || tests {
		all = slices.DeleteFunc(all, func(r policy.Record) bool { return records[r.Hash] == nil })
	}
	for _, r := range all {
		k := historyKey{r.ProjectID, r.ID}
		counts[k]++
		if counts[k] == 2 {
			q.Conflicts++
		}
		if r.Supersedes != "" {
			p := historyKey{r.ProjectID, r.Supersedes}
			children[p] = append(children[p], r)
		}
	}
	windows := policy.Compile(all)
	for p := range children {
		if counts[p] == 0 && !q.recognizeChain(p, counts, children, windows) {
			q.NewGaps = append(q.NewGaps, fmt.Sprintf("%x", sha256.Sum256([]byte(p.project+"\x00"+p.id))))
			q.Missing++
		}
	}
	if audit {
		q.sortGaps()
	} else {
		q.HistoryGaps = nil
		q.NewGaps = nil
	}
	for _, window := range windows {
		if window.Status == "ambiguous" {
			q.Ambiguous++
		}
		if window.Status != "verified" && window.Status != "incomplete_history" {
			q.Status = "review"
		}
	}
	if q.Candidates > q.Quarantined || q.TestCandidates > q.TestQuarantined {
		q.Status = "review"
	}
	return q, windows, nil
}

func quarantineEnabled(dir, marker, decision string) (bool, error) {
	f, err := os.OpenFile(filepath.Join(dir, marker), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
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
	data, err := io.ReadAll(io.LimitReader(f, int64(len(decision)+1)))
	if err != nil || string(data) != decision {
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

func activateQuarantine(dir, name, decision string, stamps map[string]string) error {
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
	if _, err = marker.WriteString(decision); err == nil {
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
	return os.Rename(marker.Name(), filepath.Join(dir, name))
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
	pilot, err := quarantineEnabled(dir, "quarantine.json", quarantineDecision)
	if err != nil {
		return unknown, err
	}
	tests, err := quarantineEnabled(dir, testMarker, testDecision)
	if err != nil {
		return unknown, err
	}
	marker, decision, enabled := "quarantine.json", quarantineDecision, pilot
	if action == "quarantine-tests" || action == "restore-tests" {
		marker, decision, enabled = testMarker, testDecision, tests
	}
	target := enabled
	switch action {
	case "audit":
	case "quarantine", "quarantine-tests":
		target = true
	case "restore", "restore-tests":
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
	if marker == testMarker {
		tests = target
	} else {
		pilot = target
	}
	q, _, err := inspectHistories(records, pilot, tests, action == "audit")
	if err != nil {
		return unknown, err
	}
	if enabled == target {
		return q, nil
	}
	if target {
		err = activateQuarantine(dir, marker, decision, stamps)
	} else {
		err = os.Remove(filepath.Join(dir, marker))
	}
	if err != nil {
		return unknown, err
	}
	if err = lock.Sync(); err != nil {
		return unknown, err
	}
	return q, nil
}

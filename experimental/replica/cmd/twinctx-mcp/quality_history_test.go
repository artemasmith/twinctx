//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Cross the real CLI boundary without committing any personal journal rows.
// Pin the test binary to a deterministic synthetic batch at link time.
func checkQualityHistory(t *testing.T) {
	t.Helper()
	var facts []object
	var keys []string
	for id, n := range map[string]int{"a1": 94, "m1": 111, "m2": 111, "b": 3, "c": 3, "legacy/id": 1} {
		for i := 0; i < n; i++ {
			a := object{"id": id, "text": fmt.Sprintf("fixture %s %d", id, i)}
			if id == "b" || id == "c" {
				a["supersedes"] = "legacy/id"
			}
			facts = append(facts, a)
			keys = append(keys, fmt.Sprintf("%x", sha256.Sum256(encode(t, a))))
		}
	}
	sort.Strings(keys)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(keys, ""))))
	bin := filepath.Join(t.TempDir(), "mcp")
	runCLI(t, "go", "build", "-tags", "sqlite_fts5", "-ldflags", "-X main.historyDigest="+digest, "-o", bin, ".")
	for i := 0; i < 43; i++ {
		facts = append(facts, object{"id": fmt.Sprint("orphan", i), "text": "private note", "supersedes": fmt.Sprint("missing", i%12)})
	}
	similar := object{"id": "a1", "project_id": "elsewhere", "text": "similar private"}
	facts = append(facts, similar)
	dir := readyReplica(t)
	fail := func(bin string) {
		t.Helper()
		if exec.Command(bin, "-dir", dir, "-maintenance", "quarantine-tests").Run() == nil {
			t.Fatal("unexpected quarantine")
		}
		if _, err := os.Lstat(filepath.Join(dir, "quarantine-tests.json")); !os.IsNotExist(err) {
			t.Fatal("marker after failure")
		}
	}
	snapshot(t, dir, facts[1:]...)
	fail(bin)
	snapshot(t, dir, facts...)
	fail(maintenanceBin(t))
	put(t, dir, "backups", []byte("block"))
	fail(bin)
	must(t, os.Remove(filepath.Join(dir, "backups")))
	snapshot(t, dir, append(facts, pilots()...)...)
	before := read(t, dir, "state.json")
	q := reportFor(t, bin, dir, "quarantine")
	if q.Ambiguous != 366 || q.Quarantined != 10000 {
		t.Fatal(q)
	}
	for i := 0; i < 2; i++ {
		var result struct {
			TestQuarantined                            int `json:"test_quarantined"`
			Conflicts, Ambiguous, Missing, Quarantined int
		}
		raw := runCLI(t, bin, "-dir", dir, "-maintenance", "quarantine-tests")
		must(t, json.Unmarshal([]byte(raw), &result))
		if result.TestQuarantined != 323 || result.Ambiguous != 43 || result.Missing != 12 || result.Conflicts != 0 || result.Quarantined != 10000 || strings.Contains(raw, "private note") {
			t.Fatal(raw)
		}
	}
	backups, err := os.ReadDir(filepath.Join(dir, "backups"))
	must(t, err)
	if len(backups) != 2 {
		t.Fatal("unexpected backup count", len(backups))
	}
	// An older writer imports raw snapshot rows without a test marker.
	db, err := openIndex(dir)
	must(t, err)
	defer db.Close()
	records, err := loadRecords(dir)
	must(t, err)
	tx, err := db.Begin()
	must(t, err)
	defer tx.Rollback()
	must(t, applyDelta(tx, records))
	must(t, tx.Commit())
	var blocked, leaked int
	must(t, db.QueryRow("SELECT (SELECT count(*) FROM excluded_tests), (SELECT count(*) FROM docs JOIN excluded_tests USING(hash))").Scan(&blocked, &leaked))
	if blocked != 323 || leaked != 0 {
		t.Fatal("legacy client refilled the index", blocked, leaked)
	}
	c := connect(t, dir, bin)
	c.hits(object{"query": "similar", "project_id": "elsewhere"}, Fact{"a1", "similar private", "elsewhere"})
	saved := c.call("remember", object{"text": "later note"}, false)
	after := read(t, dir, "outbox.jsonl")
	q = reportFor(t, bin, dir, "restore-tests")
	if q.Ambiguous != 366 || q.Quarantined != 10000 || !bytes.Equal(before, read(t, dir, "state.json")) || !bytes.Equal(after, read(t, dir, "outbox.jsonl")) {
		t.Fatal(q)
	}
	c.hits(object{"query": "later"}, Fact{saved.ID, "later note", ""})
}

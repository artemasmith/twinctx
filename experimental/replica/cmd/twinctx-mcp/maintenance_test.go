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
	"strings"
	"testing"
)

type maintenanceView struct {
	Status                                                        string
	Total, Conflicts, Missing, Candidates, Quarantined, Ambiguous int
}

func maintenanceBin(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "twinctx-mcp")
	buildTestServer(t, bin)
	return bin
}

func reportFor(t *testing.T, bin, dir, action string) maintenanceView {
	t.Helper()
	raw := runCLI(t, bin, "-dir", dir, "-maintenance", action)
	var result maintenanceView
	must(t, json.Unmarshal([]byte(raw), &result))
	return result
}

func pilots() []object {
	facts := make([]object, 10000)
	for i := range facts {
		id := fmt.Sprintf("pilot%05d", i)
		facts[i] = object{"corpus": "memory", "doc_type": "note", "end_line": 0, "heading": "", "id": id, "kind": "memory", "observed_at": "", "ord": 0, "source": "memory/" + id, "start_line": 0, "supersedes": "", "text": fmt.Sprintf("%s: решение по запуску пилота после %d интервью", id, 3+i%9), "title": id, "trust": json.Number("1.0"), "updated": "", "valid_from": "2026-01-01", "valid_to": ""}
	}
	return facts
}

// SPEC:maintenance/memory/audit
func TestMaintenanceAudit(t *testing.T) {
	bin, dir := maintenanceBin(t), readyReplica(t)
	first := object{"id": "privateMarker", "text": "sensitiveContent"}
	snapshot(t, dir, append(pilots(), first, object{"id": "privateMarker", "text": "secondVersion"}, object{"id": "orphan", "supersedes": "missingParent", "text": "anotherVersion"})...)
	put(t, dir, "outbox.jsonl", append(encode(t, first), '\n'))
	before, journal := read(t, dir, "state.json"), read(t, dir, "outbox.jsonl")
	raw := runCLI(t, bin, "-dir", dir, "-maintenance", "audit")
	var report maintenanceView
	must(t, json.Unmarshal([]byte(raw), &report))
	if report.Status != "review" || report.Total != 10003 || report.Candidates != 10000 || report.Conflicts != 1 || report.Missing != 1 || report.Ambiguous != 3 || report.Quarantined != 0 {
		t.Fatal(report)
	}
	for _, s := range []string{"privateMarker", "sensitiveContent", "missingParent", fmt.Sprintf("%x", sha256.Sum256(encode(t, first)))} {
		if strings.Contains(raw, s) {
			t.Fatal("audit leaked private fields")
		}
	}
	if !bytes.Equal(before, read(t, dir, "state.json")) || !bytes.Equal(journal, read(t, dir, "outbox.jsonl")) {
		t.Fatal("audit changed history")
	}
	if _, e := os.Stat(filepath.Join(dir, "quarantine.json")); !os.IsNotExist(e) {
		t.Fatal("audit enabled quarantine")
	}
}

// SPEC:maintenance/memory/quarantine
func TestMaintenanceQuarantine(t *testing.T) {
	bin := maintenanceBin(t)
	facts := pilots()
	for _, mode := range []string{"incomplete", "changed", "backup"} {
		dir := readyReplica(t)
		switch mode {
		case "incomplete":
			snapshot(t, dir, facts[:9999]...)
		case "changed":
			altered := pilots()
			altered[9999]["text"] = "different user note"
			snapshot(t, dir, altered...)
		case "backup":
			snapshot(t, dir, facts...)
			put(t, dir, "backups", []byte("not a directory"))
		}
		if err := exec.Command(bin, "-dir", dir, "-maintenance", "quarantine").Run(); err == nil {
			t.Fatal("accepted", mode)
		}
		if _, err := os.Stat(filepath.Join(dir, "quarantine.json")); !os.IsNotExist(err) {
			t.Fatal(mode, err)
		}
	}
	for _, host := range []string{"codex", "hermes"} {
		dir := readyReplica(t)
		snapshot(t, dir, append(facts, object{"id": "similar", "text": "pilot10000: решение по запуску пилота после 3 интервью"})...)
		put(t, dir, "outbox.jsonl", []byte("{\"id\":\"local\",\"text\":\"ordinary\"}\n"))
		before, journal := read(t, dir, "state.json"), read(t, dir, "outbox.jsonl")
		c := connect(t, dir, bin)
		q := object{"query": "pilot00000"}
		c.hits(q, Fact{"pilot00000", facts[0]["text"].(string), ""})
		hook := func() string {
			return runHook(t, dir, host, hookEvent(host, "Что известно про pilot00000?"), bin)
		}
		if !strings.Contains(hook(), "pilot00000") {
			t.Fatal("missing initial hint", host)
		}
		r := reportFor(t, bin, dir, "quarantine")
		if r.Quarantined != 10000 || r.Total != 10002 || r.Status != "green" {
			t.Fatal(r)
		}
		backups, e := os.ReadDir(filepath.Join(dir, "backups"))
		must(t, e)
		if len(backups) != 1 {
			t.Fatal("backup missing")
		}
		backup := filepath.Join(dir, "backups", backups[0].Name())
		for name, want := range map[string][]byte{"state.json": before, "outbox.jsonl": journal} {
			info, err := os.Stat(filepath.Join(backup, name))
			must(t, err)
			if info.Mode().Perm() != 0600 || !bytes.Equal(want, read(t, backup, name)) || !bytes.Equal(want, read(t, dir, name)) {
				t.Fatal("invalid backup or history", name)
			}
		}
		c.hits(q)
		c.hits(object{"query": "pilot10000"}, Fact{"similar", "pilot10000: решение по запуску пилота после 3 интервью", ""})
		must(t, os.Remove(filepath.Join(dir, "index.db")))
		c.hits(q)
		c.hits(object{"query": "ordinary"}, Fact{"local", "ordinary", ""})
		if strings.Contains(hook(), "pilot00000") {
			t.Fatal("quarantine missed hint", host)
		}
	}
}

// SPEC:maintenance/memory/restore
func TestMaintenanceRestore(t *testing.T) {
	bin, dir := maintenanceBin(t), readyReplica(t)
	facts := pilots()
	snapshot(t, dir, facts...)
	before := read(t, dir, "state.json")
	reportFor(t, bin, dir, "quarantine")
	c := connect(t, dir, bin)
	q := object{"query": "pilot09999"}
	c.hits(q)
	saved := c.call("remember", object{"text": "later fact"}, false)
	after := read(t, dir, "outbox.jsonl")
	if r := reportFor(t, bin, dir, "restore"); r.Quarantined != 0 || r.Candidates != 10000 {
		t.Fatal(r)
	}
	c.hits(q, Fact{"pilot09999", facts[9999]["text"].(string), ""})
	c.hits(object{"query": "later"}, Fact{saved.ID, "later fact", ""})
	if !bytes.Equal(before, read(t, dir, "state.json")) || !bytes.Equal(after, read(t, dir, "outbox.jsonl")) {
		t.Fatal("restore replaced history")
	}
}

// SPEC:maintenance/memory/isolation
func TestMaintenanceIsolation(t *testing.T) {
	root, err := filepath.Abs("../../../..")
	must(t, err)
	if _, err = os.Stat(filepath.Join(root, "context/twinctx/cli.py")); os.IsNotExist(err) {
		t.Skip("standalone Go distribution")
	}
	py := filepath.Join(root, ".venv/bin/python")
	if _, err = os.Stat(py); os.IsNotExist(err) {
		py = "python3"
	}
	dir := t.TempDir()
	before := []byte("{\"id\":\"canary\",\"text\":\"external\"}\n")
	put(t, dir, "canary.jsonl", before)
	cmd := exec.Command(py, "-B", "-m", "pytest", "-q", "tests/test_qmd_memory.py", "-k", "live_version_and_historical")
	cmd.Dir = root
	cmd.Env = []string{"HOME=" + dir, "HARNESS_HOME=" + dir, "TWINCTX_MEMORY_CANON=" + filepath.Join(dir, "canary.jsonl"), "TWINCTX_EMBED=none", "PATH=" + os.Getenv("PATH"), "PYTHONPATH=" + filepath.Join(root, "context")}
	out, e := cmd.CombinedOutput()
	if e != nil || !strings.Contains(string(out), "1 passed") {
		t.Fatalf("isolated test %v: %s", e, out)
	}
	if !bytes.Equal(before, read(t, dir, "canary.jsonl")) {
		t.Fatal("test wrote to inherited journal")
	}
}

// SPEC:maintenance/memory/health
func TestMaintenanceHealth(t *testing.T) {
	dir := readyReplica(t)
	c := connect(t, dir, maintenanceBin(t))
	check := func(want string, n int) {
		t.Helper()
		raw := c.rpc("tools/call", object{"name": "twinctx_search", "arguments": object{"query": "Lumena123"}})
		var result struct {
			Quality maintenanceView
			Sync    string
			Hits    []Fact
		}
		must(t, json.Unmarshal([]byte(raw.Content[0].Text), &result))
		if result.Sync != "green" || result.Quality.Status != want || len(result.Hits) != n || (want == "review" && result.Quality.Conflicts != 1) {
			t.Fatal(result)
		}
	}
	check("green", 1)
	snapshot(t, dir, object{"id": "one", "text": "Lumena123"}, object{"id": "one", "text": "another"})
	check("review", 0)
	put(t, dir, "state.json", []byte("broken"))
	check("unknown", 0)
}

// SPEC:maintenance/memory/quarantine
func TestMaintenanceLegacyWriter(t *testing.T) {
	dir := readyReplica(t)
	snapshot(t, dir, pilots()...)
	bin := maintenanceBin(t)
	reportFor(t, bin, dir, "quarantine")
	c := connect(t, dir, bin)
	q := object{"query": "pilot00000"}
	c.hits(q)
	// The old MCP rereads the unfiltered snapshot on the next sync. Exercise
	// its actual delta writer without routing the write through the new filter.
	put(t, dir, "outbox.jsonl", []byte("{\"id\":\"new\",\"text\":\"afterSync\"}\n"))
	records, err := loadRecords(dir)
	must(t, err)
	db, err := openIndex(dir)
	must(t, err)
	defer db.Close()
	tx, err := db.Begin()
	must(t, err)
	defer tx.Rollback()
	must(t, applyDelta(tx, records))
	must(t, tx.Commit())
	var visible, ordinary int
	must(t, db.QueryRow("SELECT count(*) FROM words WHERE words MATCH 'pilot00000'").Scan(&visible))
	must(t, db.QueryRow("SELECT count(*) FROM words WHERE words MATCH 'afterSync'").Scan(&ordinary))
	if visible != 0 || ordinary != 1 {
		t.Fatalf("legacy refresh exposed %d synthetic and %d ordinary hits", visible, ordinary)
	}
	reportFor(t, bin, dir, "restore")
	c.hits(q, Fact{"pilot00000", pilots()[0]["text"].(string), ""})
}

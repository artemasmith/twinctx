//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func indexAxis(i int) []float32 {
	v := make([]float32, 384)
	v[i] = 1
	return v
}

// SPEC:hybrid-search/поиск-решений/обновление-индекса
func TestSearchIndexPublication(t *testing.T) {
	dir := searchTestDir(t)
	path := filepath.Join(dir, "search-vectors.sqlite")
	var calls atomic.Int32
	var fail atomic.Bool
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body struct{ Inputs []string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		var vectors [][]float32
		for _, passage := range body.Inputs {
			switch passage {
			case "passage: current decision":
				vectors = append(vectors, indexAxis(0))
			case "passage: replacement":
				vectors = append(vectors, indexAxis(1))
			default:
				t.Errorf("ineligible data transmitted: %q", passage)
			}
		}
		if fail.Load() {
			http.Error(w, "privateMarker", 503)
			return
		}
		if e := json.NewEncoder(w).Encode(vectors); e != nil {
			t.Error(e)
		}
	})
	permitSearch(t, dir, socket, "P")
	snapshot(t, dir,
		object{"id": "a", "text": "current decision", "project_id": "P"},
		object{"id": "private", "text": "private secret", "project_id": "owner-dialog-v1"},
		object{"id": "other", "text": "other decision", "project_id": "Q"},
		object{"id": "expired", "text": "expired", "project_id": "P", "valid_to": "2020-01-01"},
		object{"id": "conflict", "text": "one", "project_id": "P"},
		object{"id": "conflict", "text": "two", "project_id": "P"},
	)
	check := func(text string, axis int) {
		t.Helper()
		items, err := vectorCandidates(context.Background(), dir, "P", indexAxis(axis))
		must(t, err)
		if len(items) != 1 || items[0].ID != "a" || items[0].Score != 1 || items[0].TextHash != fmt.Sprintf("%x", sha256.Sum256([]byte(text))) {
			t.Fatalf("wrong generation: %+v", items)
		}
	}
	if _, err := vectorCandidates(context.Background(), dir, "P", indexAxis(0)); err == nil {
		t.Fatal("missing cache accepted")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("reader created cache")
	}
	bin := maintenanceBin(t)
	if err := exec.Command(bin, "-dir", dir, "-index-search", "-daemon").Run(); err == nil {
		t.Fatal("accepted combined modes")
	}
	before := read(t, dir, "state.json")
	runCLI(t, bin, "-dir", dir, "-index-search")
	info, err := os.Stat(path)
	must(t, err)
	if info.Mode().Perm() != 0600 {
		t.Fatal(info.Mode())
	}
	check("current decision", 0)
	must(t, indexSearch(dir))
	if calls.Load() != 1 || !bytes.Equal(before, read(t, dir, "state.json")) {
		t.Fatal("unchanged contents regenerated or modified")
	}
	snapshot(t, dir, object{"id": "a", "text": "replacement", "project_id": "P"})
	updated := read(t, dir, "state.json")
	fail.Store(true)
	output, e := exec.Command(bin, "-dir", dir, "-index-search").CombinedOutput()
	if e == nil || len(output) == 0 || strings.Contains(string(output), "privateMarker") {
		t.Fatalf("provider failure: %v %s", e, output)
	}
	check("current decision", 0)
	fail.Store(false)
	db, err := openVectors(dir, true)
	must(t, err)
	defer db.Close()
	tx, err := db.Begin()
	must(t, err)
	if e := exec.Command(bin, "-dir", dir, "-index-search").Run(); e == nil {
		t.Fatal("concurrent writer ignored lock")
	}
	must(t, tx.Rollback())
	check("current decision", 0)
	// Force an actual SQLite write failure during publication.
	_, err = db.Exec("CREATE TRIGGER full BEFORE INSERT ON vectors BEGIN SELECT RAISE(ABORT,'disk full'); END")
	must(t, err)
	if e := indexSearch(dir); e == nil {
		t.Fatal("write error ignored")
	}
	check("current decision", 0)
	_, err = db.Exec("DROP TRIGGER full")
	must(t, err)
	must(t, indexSearch(dir))
	check("replacement", 1)
	_, err = db.Exec("UPDATE format SET version='unknown'")
	must(t, err)
	if _, err = vectorCandidates(context.Background(), dir, "P", indexAxis(1)); err == nil {
		t.Fatal("incompatible format accepted")
	}
	must(t, db.Close())
	must(t, os.Remove(path))
	must(t, indexSearch(dir))
	check("replacement", 1)
	if !bytes.Equal(updated, read(t, dir, "state.json")) || len(read(t, dir, "outbox.jsonl")) != 0 {
		t.Fatal("modified sources")
	}
	permitSearch(t, dir, socket, "Q")
	if _, e := vectorCandidates(context.Background(), dir, "P", indexAxis(1)); e == nil {
		t.Fatal("revoked project accessible")
	}
}

func TestSearchIndexLargeProject(t *testing.T) {
	dir := searchTestDir(t)
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected network access") })
	permitSearch(t, dir, socket, "P")
	db, err := openVectors(dir, true)
	must(t, err)
	defer db.Close()
	tx, err := db.Begin()
	must(t, err)
	defer tx.Rollback()
	_, err = tx.Exec(vectorSchema)
	must(t, err)
	_, err = tx.Exec("INSERT INTO format VALUES(?)", vectorFormat)
	must(t, err)
	// More rows than the scan cap. Unrelated rows have malformed blobs
	// outside all queried buckets, so loading a full scan would fail.
	_, err = tx.Exec(`WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<1025)
 INSERT INTO vectors(project,hash,id,digest,value) SELECT 'P', i, i, 'unused', X'01' FROM ids`)
	must(t, err)
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("d%02d", i)
		must(t, saveSearchVector(tx, "P", searchPassage{id: id, hash: id, digest: id}, indexAxis(5)))
	}
	must(t, tx.Commit())
	got, err := vectorCandidates(context.Background(), dir, "P", indexAxis(5))
	must(t, err)
	if len(got) != 30 || got[0].ID != "d00" || got[29].ID != "d29" || len(slices.Compact(got)) != 30 {
		t.Fatalf("unexpected shortlist: %+v", got)
	}
}

//go:build sqlite_fts5

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"
)

func compareRebuilt(t *testing.T, dir string, queries ...string) {
	t.Helper()
	clean := replica(t)
	for _, p := range []string{"state.json", "outbox.jsonl"} {
		put(t, clean, p, read(t, dir, p))
	}
	for _, q := range queries {
		got, e := search(dir, q, "", 10)
		must(t, e)
		want, e := search(clean, q, "", 10)
		must(t, e)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("rebuild mismatch for %s", q)
		}
	}
	if !reflect.DeepEqual(currentQuality(dir), currentQuality(clean)) {
		t.Fatal("report differs after rebuild")
	}
}

// SPEC:stream/context/append
func TestStreamAppend(t *testing.T) {
	dir := replica(t)
	var facts []object
	for i := 0; i < 512; i++ {
		facts = append(facts, object{"id": fmt.Sprint(i), "text": "Anchor", "payload": string(bytes.Repeat([]byte("x"), 16384))})
	}
	snapshot(t, dir, facts...)
	size := len(read(t, dir, "state.json"))
	if currentQuality(dir).Total != 512 {
		t.Fatal("cold build")
	}
	line := []byte("{\"id\":\"mcp-new\",\"text\":\"StreamCanary\"}\n")
	put(t, dir, "outbox.jsonl", line)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	start := time.Now()
	hits, e := search(dir, "StreamCanary", "", 10)
	elapsed := time.Since(start)
	runtime.ReadMemStats(&after)
	must(t, e)
	if len(hits) != 1 || hits[0].ID != "mcp-new" {
		t.Fatal("missing fact")
	}
	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("snapshot=%d journal=%d allocated=%d latency=%s", size, len(line), alloc, elapsed)
	if alloc >= uint64(size) {
		t.Errorf("allocated at least one snapshot")
	}
	put(t, dir, "outbox.jsonl", append(line, line...))
	compareRebuilt(t, dir, "StreamCanary", "Anchor")
	if currentQuality(dir).Total != 513 {
		t.Fatal("duplicate")
	}
}

// SPEC:stream/context/recovery
func TestStreamRecovery(t *testing.T) {
	d := replica(t)
	snapshot(t, d, object{"id": "root", "text": "Old"})
	if currentQuality(d).Total != 1 {
		t.Fatal("warmup")
	}
	a := []byte("{\"id\":\"a\",\"text\":\"Alpha\"}\n")
	put(t, d, "outbox.jsonl", append(a, '{'))
	if _, e := search(d, "Alpha", "", 10); e == nil {
		t.Fatal("torn input accepted")
	}
	db, e := openIndex(d)
	must(t, e)
	var count int
	must(t, db.QueryRow("SELECT count(*) FROM docs WHERE id='a'").Scan(&count))
	must(t, db.Close())
	if count != 0 {
		t.Fatal("partial commit")
	}
	put(t, d, "outbox.jsonl", a)
	compareRebuilt(t, d, "Alpha")
	b := bytes.ReplaceAll(a, []byte("Alpha"), []byte("Bravo"))
	put(t, d, "outbox.jsonl", append(b, []byte("{\"id\":\"child\",\"text\":\"New\",\"supersedes\":\"root\",\"valid_from\":\"2024-01-01\"}\n")...))
	compareRebuilt(t, d, "Alpha", "Bravo", "Old", "New")
	snapshot(t, d, object{"id": "root", "text": "Older"}, object{"id": "a", "text": "Conflict"})
	compareRebuilt(t, d, "Older", "New", "Bravo", "Conflict")
	must(t, os.Remove(filepath.Join(d, "state.json")))
	if _, e := search(d, "New", "", 10); e == nil {
		t.Fatal("missing source accepted")
	}
}

// SPEC:stream/context/append
func TestStreamNoRead(t *testing.T) {
	d := replica(t)
	snapshot(t, d, object{"id": "prior", "text": "Anchor"})
	if currentQuality(d).Total != 1 {
		t.Fatal("warmup")
	}
	name := filepath.Join(d, "state.json")
	must(t, os.Chmod(name, 0000))
	if _, e := os.ReadFile(name); !os.IsPermission(e) {
		t.Skip("requires enforced read permissions")
	}
	line := []byte("{\"id\":\"isolated\",\"text\":\"Isolated\",\"project_id\":\"north\"}\n")
	for i := 0; i < 2; i++ {
		put(t, d, "outbox.jsonl", bytes.Repeat(line, i+1))
		hits, e := search(d, "Isolated", "north", 10)
		must(t, e)
		if len(hits) != 1 || hits[0].ID != "isolated" {
			t.Fatal("independent update failed")
		}
		hits, e = search(d, "Isolated", "south", 10)
		must(t, e)
		if len(hits) != 0 {
			t.Fatal("project boundary")
		}
	}
	must(t, os.Chmod(name, 0600))
	compareRebuilt(t, d, "Anchor", "Isolated")
}

// SPEC:stream/context/recovery
func TestStreamRollback(t *testing.T) {
	d := replica(t)
	snapshot(t, d, object{"id": "prior", "text": "Anchor"})
	a := []byte("{\"id\":\"one\",\"text\":\"Alpha\"}\n")
	put(t, d, "outbox.jsonl", a)
	if currentQuality(d).Total != 2 {
		t.Fatal("warmup")
	}
	b := append(bytes.ReplaceAll(a, []byte("Alpha"), []byte("Bravo")), []byte("{\"id\":\"two\",\"text\":\"Expired\",\"valid_to\":\"2001-01-01T00:00:00Z\"}\n")...)
	put(t, d, "outbox.jsonl", b)
	compareRebuilt(t, d, "Alpha", "Bravo", "Expired")
	db, e := openIndex(d)
	must(t, e)
	defer db.Close()
	_, e = db.Exec("CREATE TRIGGER stop_update BEFORE UPDATE ON policy_checkpoint BEGIN SELECT RAISE(ABORT,'interrupted'); END; CREATE TRIGGER stop_insert BEFORE INSERT ON policy_checkpoint BEGIN SELECT RAISE(ABORT,'interrupted'); END")
	must(t, e)
	c := append(b, []byte("{\"id\":\"three\",\"text\":\"Third\"}\n")...)
	put(t, d, "outbox.jsonl", c)
	if _, e := search(d, "Third", "", 10); e == nil {
		t.Fatal("unexpected commit")
	}
	var n, offset int
	must(t, db.QueryRow("SELECT (SELECT count(*) FROM docs),size FROM journal_prefix").Scan(&n, &offset))
	if n != 3 || offset != len(b) {
		t.Fatal("incomplete rollback")
	}
	_, e = db.Exec("DROP TRIGGER stop_insert; DROP TRIGGER stop_update")
	must(t, e)
	compareRebuilt(t, d, "Bravo", "Expired", "Third")
	_, e = db.Exec("DROP TABLE journal_prefix")
	must(t, e)
	put(t, d, "outbox.jsonl", append(c, []byte("{\"id\":\"four\",\"text\":\"Fourth\"}\n")...))
	compareRebuilt(t, d, "Anchor", "Bravo", "Third", "Fourth")
}

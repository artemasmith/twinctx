//go:build sqlite_fts5

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func coldFixture(t *testing.T) (string, []object) {
	d := replica(t)
	facts := make([]object, 512)
	payload := string(bytes.Repeat([]byte("x"), 16384))
	for i := range facts {
		facts[i] = object{"id": fmt.Sprintf("r%d", i), "text": fmt.Sprintf("ColdAnchor%d", i), "payload": payload}
	}
	snapshot(t, d, facts...)
	if currentQuality(d).Total != len(facts) {
		t.Fatal("initial snapshot")
	}
	return d, facts
}

func checkColdCost(t *testing.T, d string, run func()) {
	size := len(read(t, d, "state.json"))
	runtime.GC()
	var start, end runtime.MemStats
	runtime.ReadMemStats(&start)
	then := time.Now()
	run()
	elapsed := time.Since(then)
	runtime.ReadMemStats(&end)
	allocated := end.TotalAlloc - start.TotalAlloc
	t.Logf("snapshot=%d allocated=%d latency=%s", size, allocated, elapsed)
	if allocated >= uint64(size) {
		t.Errorf("allocated at least a snapshot")
	}
}

// SPEC:cold/context/exchange
func TestColdExchange(t *testing.T) {
	d, facts := coldFixture(t)
	snapshot(t, d, append(facts, object{"id": "new", "text": "ColdUpdate"})...)
	checkColdCost(t, d, func() {
		hits, err := search(d, "ColdUpdate", "", 10)
		must(t, err)
		if len(hits) != 1 || hits[0].ID != "new" {
			t.Fatal("new record missing")
		}
	})
	compareRebuilt(t, d, "ColdAnchor401", "ColdUpdate")
}

// SPEC:cold/context/health
func TestColdHealth(t *testing.T) {
	d, facts := coldFixture(t)
	item := object{"id": "journal", "text": "JournalDelta"}
	line := append(encode(t, item), '\n')
	put(t, d, "outbox.jsonl", bytes.Repeat(line, 2))
	check := func(overlap int) {
		var r healthReport
		must(t, r.measure(d, false))
		if r.Duplicates != 1 || r.Overlap != overlap || r.Records != 513 {
			t.Fatalf("bad counts %+v", r)
		}
	}
	check(0)
	snapshot(t, d, append(facts, item)...)
	check(1)
	checkColdCost(t, d, func() { check(1) })
	name := filepath.Join(d, "state.json")
	must(t, os.Chmod(name, 0000))
	defer os.Chmod(name, 0600)
	if _, e := os.ReadFile(name); os.IsPermission(e) {
		check(1)
		var r healthReport
		if r.measure(d, true) == nil {
			t.Fatal("daily check skipped source")
		}
	}
}

// SPEC:cold/context/recovery
func TestColdRecovery(t *testing.T) {
	d := replica(t)
	a := object{"id": "original", "text": "FirstValue"}
	b := object{"id": "replacement", "text": "NextValue", "supersedes": "original"}
	snapshot(t, d, a)
	if currentQuality(d).Total != 1 {
		t.Fatal("baseline")
	}
	snapshot(t, d, a, b)
	compareRebuilt(t, d, "FirstValue", "NextValue")
	snapshot(t, d, b)
	compareRebuilt(t, d, "FirstValue", "NextValue")
	db, e := openIndex(d)
	must(t, e)
	_, e = db.Exec("DROP TABLE IF EXISTS snapshot_keys")
	must(t, e)
	must(t, db.Close())
	snapshot(t, d, a)
	compareRebuilt(t, d, "FirstValue", "NextValue")
	snapshot(t, d, a, object{"id": "new", "text": "NewValue"})
	good := read(t, d, "state.json")
	for _, bad := range [][]byte{good[:len(good)-1], bytes.Replace(good, []byte("FirstValue"), []byte("WrongValue"), 1)} {
		put(t, d, "state.json", bad)
		if _, e := search(d, "NewValue", "", 10); e == nil {
			t.Fatal("invalid snapshot accepted")
		}
		db, e = openIndex(d)
		must(t, e)
		var n int
		must(t, db.QueryRow("SELECT count(*) FROM docs WHERE id='new'").Scan(&n))
		must(t, db.Close())
		if n != 0 {
			t.Fatal("partial update")
		}
	}
	put(t, d, "state.json", good)
	compareRebuilt(t, d, "FirstValue", "NewValue")
}

func TestColdChangedJournal(t *testing.T) {
	d := replica(t)
	a := object{"id": "original", "text": "FirstValue"}
	snapshot(t, d, a)
	journal := filepath.Join(d, "outbox.jsonl")
	line := append(encode(t, object{"id": "local", "text": "OldJournal"}), '\n')
	put(t, d, "outbox.jsonl", line)
	if currentQuality(d).Total != 2 {
		t.Fatal("baseline")
	}
	original, e := os.Stat(journal)
	must(t, e)
	must(t, os.WriteFile(journal, bytes.Replace(line, []byte("OldJournal"), []byte("NewJournal"), 1), 0600))
	must(t, os.Chtimes(journal, original.ModTime(), original.ModTime()))
	b := object{"id": "incoming", "text": "RemoteValue"}
	snapshot(t, d, a, b)
	compareRebuilt(t, d, "OldJournal", "NewJournal", "RemoteValue")
	db, e := openIndex(d)
	must(t, e)
	_, e = db.Exec("UPDATE snapshot_keys SET hashes=x'00'")
	must(t, e)
	must(t, db.Close())
	snapshot(t, d, b)
	compareRebuilt(t, d, "FirstValue", "RemoteValue")
}

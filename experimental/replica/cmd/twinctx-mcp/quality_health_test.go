//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"
	"time"
)

func checkQualityHealth(t *testing.T) {
	dir := readyReplica(t)
	a := object{"id": "privateID", "text": "privateText"}
	snapshot(t, dir, a)
	var events []string
	check := func() healthReport {
		t.Helper()
		r, err := monitorReplica(dir, func(event string) error { events = append(events, event); return nil })
		must(t, err)
		data := read(t, dir, "health.json")
		if bytes.Contains(data, []byte("private")) || !json.Valid(data) {
			t.Fatal("invalid or sensitive diagnostics")
		}
		return r
	}
	first := check()
	if first.Status != "green" || first.SearchUS <= 0 || first.RSSBytes <= 0 || first.IndexBytes <= 0 || first.AuditDay == "" {
		t.Fatalf("baseline %+v", first)
	}
	line := append(encode(t, object{"id": "privateID", "text": "other"}), '\n')
	put(t, dir, "outbox.jsonl", append(append(line, line...), append(encode(t, a), '\n')...))
	r := check()
	if r.Status != "review" || r.Growth.Records != 1 || r.Growth.Duplicates != 1 || r.Overlap != 1 || r.Growth.DataBytes <= 0 {
		t.Fatalf("conflict %+v", r)
	}
	check()
	put(t, dir, "outbox.jsonl", nil)
	check()
	if !slices.Equal(events, []string{"conflict", "recovered"}) {
		t.Fatal(events)
	}
	for _, bad := range []object{{"OK": false, "UTC": time.Now()}, {"OK": true, "UTC": time.Now().Add(-time.Hour)}} {
		put(t, dir, "status.json", encode(t, bad))
		check()
		check()
		put(t, dir, "status.json", encode(t, object{"OK": true, "UTC": time.Now()}))
		check()
	}
	if !slices.Equal(events, []string{"conflict", "recovered", "sync", "recovered", "sync", "recovered"}) {
		t.Fatal(events)
	}
	put(t, dir, "state.json", []byte("broken"))
	check()
	check()
	snapshot(t, dir, a)
	check()
	if !slices.Equal(events[6:], []string{"integrity", "recovered"}) {
		t.Fatal(events)
	}
}

func TestHealthRecoveryWithOpenReview(t *testing.T) {
	dir := readyReplica(t)
	snapshot(t, dir, object{"id": "a", "text": "one"}, object{"id": "a", "text": "two"})
	var events []string
	for _, ok := range []bool{true, false, false, true, true} {
		put(t, dir, "status.json", encode(t, object{"OK": ok, "UTC": time.Now()}))
		_, err := monitorReplica(dir, func(issue string) error { events = append(events, issue); return nil })
		must(t, err)
	}
	if !slices.Equal(events, []string{"conflict", "sync", "recovered"}) {
		t.Fatal(events)
	}
}

//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// SPEC:unified/context/history
func checkUnifiedHistory(t *testing.T) {
	dir := replica(t)
	var facts []object
	original := knownChains
	defer func() { knownChains = original }()
	knownChains = map[string]bool{}
	for i := 0; i < 12; i++ {
		parent := fmt.Sprintf("missing%d", i)
		var hashes []string
		for j := i; j < 43; j += 12 {
			id := fmt.Sprintf("row%d", j)
			f := object{"id": id, "text": "fragment " + id, "supersedes": parent}
			facts = append(facts, f)
			hashes = append(hashes, fmt.Sprintf("%x", sha256.Sum256(encode(t, f))))
			parent = id
		}
		slices.Sort(hashes)
		knownChains[fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(hashes, ""))))] = true
	}
	snapshot(t, dir, facts...)
	before := read(t, dir, "state.json")
	for i := 0; i < 2; i++ {
		q, err := maintain(dir, "audit")
		must(t, err)
		if q.Status != "green" || q.KnownMissing != 12 || q.IncompleteHistory != 43 || len(q.HistoryGaps) != 43 || q.Ambiguous != 0 || q.Missing != 0 {
			t.Fatal(q)
		}
		seen := map[string]bool{}
		for _, g := range q.HistoryGaps {
			if seen[g.ID] || g.Parent == "" || g.Root == "" || g.Result != "incomplete_history" || g.Reason == "" {
				t.Fatal(g)
			}
			seen[g.ID] = true
		}
	}
	db, err := openIndex(dir)
	must(t, err)
	defer db.Close()
	must(t, refreshIndex(db, dir))
	if brief := currentQuality(dir); brief.IncompleteHistory != 43 || len(brief.HistoryGaps) != 0 {
		t.Fatal("audit details exposed in routine quality")
	}
	for _, query := range []string{"fragment row0", fmt.Sprintf("%x", sha256.Sum256([]byte("fragment row0")))} {
		hits, err := historyHits(db, query, "", 3)
		must(t, err)
		if len(hits) != 1 || hits[0]["source"] != "incomplete_history" || hits[0]["historical"] != true || hits[0]["text"] != "fragment row0" {
			t.Fatal(hits)
		}
	}
	foreign, err := historyHits(db, "fragment", "other", 3)
	must(t, err)
	active, err := search(dir, "fragment", "", 3)
	must(t, err)
	if len(foreign)+len(active) != 0 || !bytes.Equal(before, read(t, dir, "state.json")) {
		t.Fatal("history leaked or source changed")
	}
	snapshot(t, dir, append(facts, object{"id": "new", "supersedes": "lost"}, object{"id": "branch", "supersedes": "row0"})...)
	q, err := maintain(dir, "audit")
	must(t, err)
	if q.Status != "review" || q.Missing != 2 || q.Ambiguous != 6 || q.KnownMissing != 11 || q.IncompleteHistory != 39 || len(q.NewGaps) != 2 {
		t.Fatal(q)
	}
	must(t, refreshIndex(db, dir))
	hits, err := historyHits(db, "fragment row0", "", 3)
	must(t, err)
	if len(hits) != 0 {
		t.Fatal("branch hidden by earlier review")
	}
}

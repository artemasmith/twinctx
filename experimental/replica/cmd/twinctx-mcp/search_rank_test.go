//go:build sqlite_fts5

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSearchRankFusion(t *testing.T) {
	live := func(id, text string) object {
		return mergeSources([]Fact{{ID: id, Text: text, ProjectID: "P"}}, nil, nil, 1)[0]
	}
	a, b := live("a", "условия сделки"), live("b", "условия сделки")
	similar := live("s", "похожие условия")
	old := object{"id": "history:b", "sha256": b["sha256"], "historical": true, "project_id": "P", "text": b["text"]}
	check := func(q string, lex, sem []object, limit int, want ...string) {
		t.Helper()
		got := fuseHits(q, lex, sem, limit)
		var ids []string
		for _, h := range got {
			ids = append(ids, h["id"].(string))
		}
		if !slices.Equal(ids, want) {
			t.Fatalf("got %v want %v", ids, want)
		}
	}
	// A duplicate in one list cannot outvote a hit supported by both.
	check("условия сделки", []object{a, a, b, old}, []object{similar, b}, 3, "b", "a", "s")
	check("условия сделки", []object{a}, []object{similar}, 1, "a")
	check("условия сделки", []object{old}, []object{b}, 1, "b")
	check("проект зелёный остров", nil, []object{
		live("x", "проект проект проект"),
		live("y", "зелёный остров"),
		live("z", "далёкая земля"),
	}, 3, "y", "x", "z")
	confirmed := live("ok", "спринт согласован")
	draft := live("draft", "спринт предложен")
	check("спринт", []object{confirmed, draft}, []object{draft}, 2, "ok", "draft")
}

// SPEC:hybrid-search/видимость/границы-проекта
func TestSearchRankProject(t *testing.T) {
	dir := searchTestDir(t)
	var calls atomic.Int32
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request struct{ Inputs []string }
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		var rows [][384]float32
		for _, s := range request.Inputs {
			var vec [384]float32
			switch s {
			case "query: когда встреча?", "passage: завтра в офисе":
				vec[0] = 1
			case "passage: смета":
				vec[0], vec[1] = 0.8, 0.6
			default:
				t.Errorf("unexpected input sent: %q", s)
			}
			rows = append(rows, vec)
		}
		json.NewEncoder(w).Encode(rows)
	})
	permitSearch(t, dir, socket, "P", "empty")
	snapshot(t, dir,
		object{"id": "answer", "text": "завтра в офисе", "project_id": "P"},
		object{"id": "other", "text": "смета", "project_id": "P"},
		object{"id": "foreign", "text": "когда встреча?", "project_id": "Q"},
		object{"id": "old", "text": "вчера", "project_id": "P", "valid_to": "2020-01-01"},
		object{"id": "hidden", "text": "встреча в 12", "project_id": "owner-dialog-v1"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	find := func(project, q string) []vectorCandidate { return semanticPool(ctx, dir, project, q) }
	if got := find("P", "missing index"); len(got) > 0 || calls.Load() != 0 {
		t.Fatal("sent without index")
	}
	must(t, indexSearch(dir))
	if got := find("P", "когда встреча?"); len(got) != 1 || got[0].ID != "answer" {
		t.Fatalf("wrong semantic results: %v", got)
	}
	count := calls.Load()
	for _, p := range []string{"", "empty", "Q", "owner-dialog-v1"} {
		if got := find(p, "denied"); len(got) > 0 {
			t.Fatalf("unexpected scope: %v", got)
		}
	}
	for _, q := range []string{" ", "?", strings.Repeat("E1", 32)} {
		if got := find("P", q); len(got) > 0 {
			t.Fatalf("unexpected query: %v", got)
		}
	}
	db, err := openVectors(dir, true)
	must(t, err)
	_, err = db.Exec("UPDATE format SET version='other-model'")
	must(t, err)
	must(t, db.Close())
	find("P", "changed model")
	must(t, os.Remove(filepath.Join(dir, "search.json")))
	find("P", "revoked")
	if calls.Load() != count {
		t.Errorf("sent %d disallowed requests", calls.Load()-count)
	}
}

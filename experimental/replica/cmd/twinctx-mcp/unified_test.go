//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// SPEC:unified/context/search
func TestUnifiedSearch(t *testing.T) {
	checkUnifiedSearch(t)
	dir := replica(t)
	snapshot(t, dir, object{"id": "current", "text": "beacon", "project_id": "alpha"})
	request := json.RawMessage(`{"name":"twinctx_search","arguments":{"query":"beacon"}}`)
	result := invoke(dir, request)
	raw, _ := json.Marshal(result["hits"])
	var hits []object
	if json.Unmarshal(raw, &hits) != nil || len(hits) != 1 || hits[0]["source"] != "memory" || hits[0]["historical"] != false || hits[0]["project_id"] != "alpha" {
		t.Fatalf("unexpected provenance %s", raw)
	}
}

// SPEC:unified/context/archive
func TestUnifiedArchive(t *testing.T) {
	checkUnifiedArchive(t)
	dir := replica(t)
	snapshot(t, dir, object{"id": "one", "text": "anchor"})
	request := json.RawMessage(`{"name":"twinctx_search","arguments":{"query":"anchor"}}`)
	if invoke(dir, request)["status"] != "verified" {
		t.Fatal("missing initial memory")
	}
	path := filepath.Join(dir, "state.json")
	content, err := os.ReadFile(path)
	must(t, err)
	must(t, os.WriteFile(path, []byte("{}"), 0600))
	if result := invoke(dir, request); result["status"] != "degraded" || result["error"] == nil {
		t.Fatal("invalid snapshot served stale hits")
	}
	must(t, os.WriteFile(path, content, 0600))
	if invoke(dir, request)["status"] != "verified" {
		t.Fatal("did not recover")
	}
}

// SPEC:unified/context/history
func TestUnifiedHistory(t *testing.T) {
	checkUnifiedHistory(t)
}

func TestUnifiedMixedRanking(t *testing.T) {
	a := object{"sha256": "old", "historical": true, "source": "contextos_archive"}
	h := object{"sha256": "gap", "historical": true, "source": "incomplete_history"}
	out := mergeSources([]Fact{{"x", "current", "P"}, {"y", "next", "P"}}, []object{a}, []object{h}, 3)
	if len(out) != 3 || out[0]["id"] != "x" || out[1]["sha256"] != "gap" || out[2]["sha256"] != "old" {
		t.Fatalf("lost source: %v", out)
	}
}

func TestUnifiedPreservesLiveProjects(t *testing.T) {
	live := []Fact{{"p", "same", "P"}, {"q", "same", "Q"}}
	out := mergeSources(live, []object{{"sha256": archiveDigest([]byte("same")), "historical": true}}, nil, 3)
	if len(out) != 2 || out[0]["project_id"] != "P" || out[1]["project_id"] != "Q" {
		t.Fatal(out)
	}
}

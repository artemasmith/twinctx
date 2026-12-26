//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

const fallbackText = "ежемесячное собрание"

// SPEC:hybrid-search/доступность/локальная-выдача
// SPEC:hybrid-search/видимость/поиск-на-mac
func TestSearchFallback(t *testing.T) {
	dir := searchTestDir(t)
	primaryNode(t, dir, false, false)
	snapshot(t, dir, object{"id": "meeting", "text": fallbackText, "project_id": "P"})
	before := read(t, dir, "state.json")
	var phase atomic.Value
	phase.Store("healthy")
	var calls atomic.Int32
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.Copy(io.Discard, r.Body)
		switch phase.Load() {
		case "failure":
			http.Error(w, "privateMarker", 503)
		case "missing":
			io.WriteString(w, "[]")
		case "short":
			io.WriteString(w, "[[1,0]]")
		default:
			json.NewEncoder(w).Encode([][]float32{indexAxis(0)})
		}
	})
	client := connect(t, dir, "")
	both := func(query string, want int) {
		t.Helper()
		for _, tool := range []string{"search", "semantic_search"} {
			start := time.Now()
			hits := client.call(tool, projectQuery("P", query), false).Hits
			elapsed := time.Since(start)
			if elapsed >= 10*time.Second || len(hits) != want || (want == 1 && hits[0] != (Fact{ID: "meeting", Text: fallbackText, ProjectID: "P"})) {
				t.Fatalf("%s phase=%s elapsed=%s unexpected hits: %+v", tool, phase.Load(), elapsed, hits)
			}
			t.Logf("tool=%s phase=%s elapsed=%s hits=%d", tool, phase.Load(), elapsed, len(hits))
		}
	}
	phase.Store("no-permission")
	both(fallbackText, 1)
	both("регулярная встреча", 0)
	if calls.Load() != 0 {
		t.Fatal("unexpected network access")
	}
	phase.Store("healthy")
	permitSearch(t, dir, socket, "P")
	must(t, indexSearch(dir))
	both("регулярная встреча", 1)
	if calls.Load() != 3 {
		t.Fatal("embedding calls missing")
	}
	for _, state := range []string{"failure", "missing", "short"} {
		phase.Store(state)
		n := calls.Load()
		both(fallbackText, 1)
		both("регулярная встреча", 0)
		if calls.Load() != n+4 {
			t.Fatalf("%s: failed path was not exercised", state)
		}
		phase.Store("restored")
		both("регулярная встреча", 1)
	}
	db, err := openVectors(dir, true)
	must(t, err)
	_, err = db.Exec("UPDATE vectors SET id='unknown'")
	must(t, err)
	must(t, db.Close())
	phase.Store("invalid-reference")
	both(fallbackText, 1)
	both("регулярная встреча", 0)
	must(t, os.Remove(filepath.Join(dir, "search-vectors.sqlite")))
	must(t, indexSearch(dir))
	phase.Store("restored")
	both("регулярная встреча", 1)
	must(t, os.Remove(socket))
	phase.Store("offline")
	both(fallbackText, 1)
	both("регулярная встреча", 0)
	if !bytes.Equal(before, read(t, dir, "state.json")) || len(read(t, dir, "outbox.jsonl")) != 0 {
		t.Fatal("search changed source data")
	}
}

// SPEC:hybrid-search/доступность/зависание-сервера
func TestSearchFallbackStall(t *testing.T) {
	for _, tool := range []string{"search", "semantic_search"} {
		for _, stage := range []string{"headers", "partial-body"} {
			t.Run(tool+"/"+stage, func(t *testing.T) {
				t.Parallel()
				dir := searchTestDir(t)
				primaryNode(t, dir, false, false)
				snapshot(t, dir, object{"id": "meeting", "text": fallbackText, "project_id": "P"})
				var attempts atomic.Int32
				cancelled := make(chan struct{}, 1)
				socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
					var req struct{ Inputs []string }
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
						return
					}
					if len(req.Inputs) == 1 && req.Inputs[0] == "passage: "+fallbackText {
						json.NewEncoder(w).Encode([][]float32{indexAxis(0)})
						return
					}
					attempts.Add(1)
					if stage == "partial-body" {
						time.Sleep(time.Second)
						io.WriteString(w, "[[1")
						w.(http.Flusher).Flush()
					}
					select {
					case <-r.Context().Done():
						cancelled <- struct{}{}
					case <-time.After(11 * time.Second):
						t.Error("no cancellation")
					}
				})
				permitSearch(t, dir, socket, "P")
				must(t, indexSearch(dir))
				c := connect(t, dir, "")
				start := time.Now()
				hits := c.call(tool, projectQuery("P", fallbackText), false).Hits
				elapsed := time.Since(start)
				if attempts.Load() != 1 || elapsed < 1900*time.Millisecond || elapsed > 2850*time.Millisecond || len(hits) != 1 || hits[0].ID != "meeting" || hits[0].Text != fallbackText {
					t.Fatalf("attempts=%d elapsed=%s hits=%v", attempts.Load(), elapsed, hits)
				}
				select {
				case <-cancelled:
					t.Logf("start=%s budget=2000ms stage=%s cancelled=true local_response=%s", start.UTC().Format(time.RFC3339Nano), stage, elapsed)
				case <-time.After(time.Second):
					t.Fatal("late response not cancelled")
				}
			})
		}
	}
}

// SPEC:hybrid-search/доступность/откат
func TestSearchFallbackRollback(t *testing.T) {
	dir := searchTestDir(t)
	snapshot(t, dir, object{"id": "meeting", "text": fallbackText, "project_id": "P"})
	digest := archiveDigest([]byte("archive note"))
	db, err := openFreshIndex(dir)
	must(t, err)
	tx, err := db.Begin()
	must(t, err)
	must(t, replaceArchive(tx, "synthetic", func(emit func(archiveDocument) error) error {
		return emit(archiveDocument{Hash: digest, Text: "archive note", Projects: []string{"P"}})
	}))
	must(t, tx.Commit())
	must(t, db.Close())
	original := read(t, dir, "state.json")
	journal := read(t, dir, "outbox.jsonl")
	readBoth := func(bin string) []object {
		c := connect(t, dir, bin)
		defer c.close()
		var got []object
		for i, q := range []string{fallbackText, digest} {
			resp := c.rpc("tools/call", object{"name": "twinctx_search", "arguments": projectQuery("P", q)})
			if resp.IsError || len(resp.Content) != 1 {
				t.Fatal("search failed")
			}
			var p struct {
				Status string
				Hits   []object
			}
			must(t, json.Unmarshal([]byte(resp.Content[0].Text), &p))
			if len(p.Hits) != 1 || p.Hits[0]["project_id"] != "P" {
				t.Fatal(p)
			}
			h := p.Hits[0]
			if i == 0 && (p.Status != "verified" || h["id"] != "meeting" || h["text"] != fallbackText) {
				t.Fatal(p)
			}
			if i == 1 && (p.Status != "source_found" || h["sha256"] != digest || h["text"] != "archive note" || h["historical"] != true) {
				t.Fatal(p)
			}
			got = append(got, h)
		}
		return got
	}
	// A release check supplies the independently built previous binary.
	// The ordinary unit run proves disable/re-enable on the current client.
	baseline := os.Getenv("TWINCTX_SEARCH_BASELINE")
	t.Logf("previous executable supplied: %v", baseline != "")
	before := readBoth(baseline)
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Inputs []string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if len(body.Inputs) != 1 || (body.Inputs[0] != "query: "+fallbackText && body.Inputs[0] != "passage: "+fallbackText) {
			t.Error("archive or digest sent to TEI")
		}
		json.NewEncoder(w).Encode([][]float32{indexAxis(0)})
	})
	permitSearch(t, dir, socket, "P")
	must(t, indexSearch(dir))
	active := readBoth("")
	must(t, os.Remove(filepath.Join(dir, "search.json")))
	after := readBoth(baseline)
	if !reflect.DeepEqual(before, active) || !reflect.DeepEqual(before, after) || !bytes.Equal(original, read(t, dir, "state.json")) || !bytes.Equal(journal, read(t, dir, "outbox.jsonl")) {
		t.Fatal("source or document changed on rollback")
	}
}

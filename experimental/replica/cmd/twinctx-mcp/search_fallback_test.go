//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const fallbackText = "ежемесячное собрание"

// SPEC:hybrid-search/доступность/локальная-выдача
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
	baseline, live := fallbackSettings(t)
	if baseline == "" {
		t.Skip("rollback requires the previous binary in TWINCTX_SEARCH_BASELINE")
	}
	candidate := filepath.Join(t.TempDir(), "candidate")
	buildTestServer(t, candidate)
	oldHash, newHash := archiveDigest(read(t, "", baseline)), archiveDigest(read(t, "", candidate))
	if oldHash == newHash {
		t.Fatal("rollback requires distinct baseline and candidate binaries")
	}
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
			got = append(got, object{"status": p.Status, "hit": h})
		}
		return got
	}
	before := readBoth(baseline)
	relay := newFallbackRelay(t, live)
	permitSearch(t, dir, relay.socket, "P")
	runCLI(t, candidate, "-dir", dir, "-index-search")
	active := readBoth(candidate)
	relay.check(t, 2)
	must(t, os.Remove(filepath.Join(dir, "search.json")))
	after := readBoth(baseline)
	relay.check(t, 2)
	finalState, finalJournal := read(t, dir, "state.json"), read(t, dir, "outbox.jsonl")
	if !reflect.DeepEqual(before, active) || !reflect.DeepEqual(before, after) || !bytes.Equal(original, finalState) || !bytes.Equal(journal, finalJournal) {
		t.Fatal("source or document changed on rollback")
	}
	if live {
		recordSearchResult(t, "hybrid-search/доступность/откат", "live", object{
			"baseline_sha256": oldHash, "candidate_sha256": newHash,
			"before": before, "active": active, "after": after,
			"snapshot_sha256": []string{archiveDigest(original), archiveDigest(finalState)},
			"journal_sha256":  []string{archiveDigest(journal), archiveDigest(finalJournal)},
		})
	}
}

func fallbackSettings(t *testing.T) (string, bool) {
	t.Helper()
	baseline, live := os.Getenv("TWINCTX_SEARCH_BASELINE"), os.Getenv("TWINCTX_SEARCH_LIVE") == "1"
	if live && (baseline == "" || os.Getenv("TWINCTX_SEARCH_SOCKET") == "") {
		t.Fatal("live acceptance requires TWINCTX_SEARCH_SOCKET and TWINCTX_SEARCH_BASELINE")
	}
	return baseline, live
}

type fallbackRelay struct {
	socket            string
	requests, replies atomic.Int32
}

func (p *fallbackRelay) check(t *testing.T, want int32) {
	t.Helper()
	if p.requests.Load() != want || p.replies.Load() != want {
		t.Fatalf("TEI requests=%d replies=%d want=%d", p.requests.Load(), p.replies.Load(), want)
	}
}

// Count only the expected synthetic passage and queries. Live mode uses
// the configured Unix tunnel and never substitutes a synthetic vector.
func newFallbackRelay(t *testing.T, live bool) *fallbackRelay {
	p := new(fallbackRelay)
	dir := searchTestDir(t)
	var cfg searchConfig
	if live {
		permitSearch(t, dir, os.Getenv("TWINCTX_SEARCH_SOCKET"), "P")
		var err error
		cfg, err = loadSearchConfig(dir)
		must(t, err)
	}
	p.socket = startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		n := p.requests.Add(1)
		var body struct{ Inputs []string }
		want := "query: " + fallbackText
		if n == 1 {
			want = "passage: " + fallbackText
		}
		if r.Method != "POST" || r.URL.Path != "/embed" || json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Inputs) != 1 || body.Inputs[0] != want {
			t.Error("unexpected TEI request")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var rows [][]float32
		if live {
			ctx, cancel := context.WithTimeout(r.Context(), searchNetworkBudget)
			defer cancel()
			var err error
			rows, err = cfg.embed(ctx, dir, "P", body.Inputs)
			if err != nil {
				t.Errorf("TEI request %d: %v", n, err)
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		} else {
			rows = [][]float32{indexAxis(0)}
		}
		p.replies.Add(1)
		if err := json.NewEncoder(w).Encode(rows); err != nil {
			t.Error(err)
		}
	})
	return p
}

// SPEC:hybrid-search/видимость/поиск-на-mac
func TestSearchFallbackMac(t *testing.T) {
	_, live := fallbackSettings(t)
	if runtime.GOOS != "darwin" {
		if live {
			t.Fatal("Mac acceptance requires macOS")
		}
		t.Skip("requires sandbox-exec on macOS")
	}
	dir := searchTestDir(t)
	primaryNode(t, dir, false, false)
	snapshot(t, dir, object{"id": "meeting", "text": fallbackText, "project_id": "P"})
	relay := newFallbackRelay(t, live)
	// Apply the restrictions only to this test's MCP child. The launcher
	// records its PID and exec preserves it across sandbox-exec and MCP.
	launcher := filepath.Join(dir, "run")
	bin := launcher + ".bin"
	buildTestServer(t, bin)
	profile := fmt.Sprintf(`(version 1)(allow default)
(deny process-fork)(deny process-exec)(allow process-exec (literal %q))
(deny network-outbound)(allow network-outbound (remote unix-socket (path %q)))`, bin, relay.socket)
	put(t, dir, "run.sb", []byte(profile))
	must(t, os.WriteFile(launcher, []byte(`#!/bin/sh
echo $$ > "$0.pid"
exec /usr/bin/sandbox-exec -f "$0.sb" "$0.bin" "$@"
`), 0700))
	var trace []object
	run := func(stage string, remote bool) {
		c := connect(t, dir, launcher)
		defer c.close()
		pid := strings.TrimSpace(string(read(t, dir, "run.pid")))
		if _, err := strconv.Atoi(pid); err != nil {
			t.Fatal(err)
		}
		process := runCLI(t, "/bin/ps", "-p", pid, "-o", "pid=,ppid=,comm=")
		if !strings.Contains(process, "run.bin") {
			t.Fatal(process)
		}
		for _, tool := range []string{"search", "semantic_search"} {
			start := time.Now()
			before := relay.requests.Load()
			hits := c.call(tool, projectQuery("P", fallbackText), false).Hits
			if len(hits) != 1 || hits[0] != (Fact{ID: "meeting", Text: fallbackText, ProjectID: "P"}) {
				t.Fatal(stage, tool, hits)
			}
			want := before
			if remote {
				want++
			}
			relay.check(t, want)
			trace = append(trace, object{"stage": stage, "process": process, "tool": "twinctx_" + tool,
				"started": start.UTC(), "elapsed_ms": time.Since(start).Milliseconds(), "hits": hits,
				"requests": relay.requests.Load() - before, "replies_total": relay.replies.Load()})
		}
	}
	run("unconfigured", false)
	relay.check(t, 0)
	permitSearch(t, dir, relay.socket, "P")
	runCLI(t, launcher, "-dir", dir, "-index-search")
	relay.check(t, 1)
	run("online", true)
	relay.check(t, 3)
	must(t, os.Remove(relay.socket))
	run("offline", false)
	relay.check(t, 3)
	if live {
		recordSearchResult(t, "hybrid-search/видимость/поиск-на-mac", "live", object{
			"candidate_sha256": archiveDigest(read(t, "", bin)), "profile": profile,
			"transport": "unix", "tunnel": os.Getenv("TWINCTX_SEARCH_SOCKET"), "trace": trace,
		})
	}
}

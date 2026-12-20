//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestStatsLifecycle(t *testing.T) {
	dir := replica(t)
	const secret = "SecretCanary777"
	snapshot(t, dir, object{"id": "item", "text": secret, "project_id": secret})
	readStats := func() map[string]any {
		t.Helper()
		var buf bytes.Buffer
		must(t, executeLocal(dir, "maintenance:stats", "", strings.NewReader(""), &buf))
		var report map[string]any
		must(t, json.Unmarshal(buf.Bytes(), &report))
		return report
	}
	r := readStats()
	if r["version"] != 1.0 || r["since_utc"] != "" || len(r["operations"].(object)) != 0 {
		t.Fatal(r)
	}
	call := func(name, q string) object {
		return respond(dir, encode(t, object{"id": 1, "jsonrpc": "2.0", "method": "tools/call", "params": object{"name": name, "arguments": object{"query": q, "project_id": secret}}}))
	}
	ok := call("twinctx_search", secret)
	call("twinctx_search", "missing")
	call(secret, secret)
	runRecallAs(dir, "codex", "", strings.NewReader("{}"), &bytes.Buffer{})
	runRecallAs(dir, "hermes", "", strings.NewReader("{"), &bytes.Buffer{})
	r = readStats()
	if _, err := time.Parse(time.RFC3339, r["since_utc"].(string)); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encode(t, r), encode(t, readStats())) {
		t.Fatal("reading increased counters")
	}
	ops := r["operations"].(object)
	for k, want := range map[string][4]float64{"twinctx_search": {2, 0, 1, 1}, "unknown": {1, 1, 0, 0}, "recall_codex": {1, 0, 1, 0}, "recall_hermes": {1, 1, 0, 0}} {
		row := ops[k].(object)
		for i, col := range []string{"calls", "errors", "empty", "items"} {
			if row[col] != want[i] {
				t.Fatal(row)
			}
		}
	}
	files, err := filepath.Glob(filepath.Join(dir, "stats.db*"))
	must(t, err)
	if len(files) == 0 {
		t.Fatal("no stats")
	}
	for _, p := range files {
		b, e := os.ReadFile(p)
		must(t, e)
		if bytes.Contains(b, []byte(secret)) {
			t.Fatal("statistics leak")
		}
	}
	path := filepath.Join(dir, "stats.db")
	must(t, os.Remove(path))
	must(t, os.Symlink(filepath.Join(dir, "state.json"), path))
	if !bytes.Equal(encode(t, ok), encode(t, call("twinctx_search", secret))) {
		t.Fatal("stats failure changed search")
	}
	if executeLocal(dir, "maintenance:stats", "", strings.NewReader(""), &bytes.Buffer{}) == nil {
		t.Fatal("false healthy report")
	}
}

func TestStatsConcurrent(t *testing.T) {
	dir := replica(t)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, ms := range []int{5, 25, 100, 500, 501} {
				recordStats(dir, "twinctx_search", false, 3, time.Duration(ms)*time.Millisecond)
			}
		}()
	}
	wg.Wait()
	report, err := readObservatory(dir)
	must(t, err)
	row := report.Operations["twinctx_search"]
	if row.Calls != 100 || row.Items != 300 || row.MaxUS != 501000 || row.TotalUS != 22620000 || row.LatencyBins != [5]int64{20, 20, 20, 20, 20} {
		t.Fatal(row)
	}
}

func TestStatsRotation(t *testing.T) {
	dir := replica(t)
	path := filepath.Join(dir, "stats.db")
	count := func(want int64) {
		t.Helper()
		s, e := readObservatory(dir)
		must(t, e)
		if s.Operations["twinctx_search"].Calls != want {
			t.Fatal(s)
		}
	}
	add := func() { recordStats(dir, "twinctx_search", false, 1, time.Millisecond) }
	add()
	count(1)
	must(t, os.Chmod(path, 0644))
	if _, e := readObservatory(dir); e == nil {
		t.Fatal("unsafe file accepted")
	}
	must(t, os.Chmod(path, 0600))
	count(1)
	must(t, os.Remove(path))
	add()
	count(1)
	must(t, os.Rename(path, path+".old"))
	must(t, os.WriteFile(path, []byte("corrupt database"), 0600))
	if _, e := readObservatory(dir); e == nil {
		t.Fatal("corrupt replacement accepted")
	}
	must(t, os.Remove(path))
	count(0)
	add()
	count(1)
	other := replica(t)
	s, e := readObservatory(other)
	must(t, e)
	if len(s.Operations) != 0 {
		t.Fatal("cross replica stats")
	}
	count(1)
}

func TestStatsRecallRed(t *testing.T) {
	dir := replica(t)
	runHook(t, dir, "codex", hookEvent("codex", "neverexists"), "")
	s, e := readObservatory(dir)
	must(t, e)
	if row := s.Operations["recall_codex"]; row.Errors != 1 || row.Items != 0 || row.Empty != 0 {
		t.Fatal(row)
	}
}

func TestStatsBoundedJournal(t *testing.T) {
	dir := replica(t)
	for i := 0; i < 550; i++ {
		recordStats(dir, "twinctx_search", false, 1, time.Millisecond)
	}
	report, e := readObservatory(dir)
	must(t, e)
	if report.Operations["twinctx_search"].Calls != 550 {
		t.Fatal("lost events")
	}
	var size int64
	files, e := filepath.Glob(filepath.Join(dir, "stats.db*"))
	must(t, e)
	for _, f := range files {
		st, e := os.Stat(f)
		must(t, e)
		size += st.Size()
	}
	if size > 512<<10 {
		t.Fatalf("550 samples took %d bytes", size)
	}
}

//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// SPEC:measurement/context/observatory
func TestMeasurementObservatory(t *testing.T) {
	bin, dir := maintenanceBin(t), readyReplica(t)
	stop := startTestDaemon(t, bin, dir, 0)
	readStats := func() map[string]struct {
		Calls, Errors, Empty, Items int
		Bins                        []int `json:"latency_bins"`
	} {
		t.Helper()
		b, e := exec.Command(bin, "-dir", dir, "-maintenance", "stats").Output()
		must(t, e)
		var report struct {
			Version    int
			Operations map[string]struct {
				Calls, Errors, Empty, Items int
				Bins                        []int `json:"latency_bins"`
			}
		}
		must(t, json.Unmarshal(b, &report))
		if report.Version != 1 || report.Operations == nil {
			t.Fatal("invalid statistics schema")
		}
		return report.Operations
	}
	if len(readStats()) != 0 {
		t.Fatal("nonempty on first open")
	}
	c := connect(t, dir, bin)
	c.hits(object{"query": "Lumena123"}, Fact{"one", "Тестовый макет Lumena123 имеет обозначение XQ459.", ""})
	c.hits(object{"query": "privateCanary935", "project_id": "scopeMarker898"})
	c.call("search", object{"query": false}, true)
	c.close()
	if !strings.Contains(runHook(t, dir, "codex", hookEvent("codex", recallQuestion), bin), "XQ459") {
		t.Fatal("missing hook result")
	}
	stats := readStats()
	s := stats["twinctx_search"]
	n := 0
	for _, x := range s.Bins {
		n += x
	}
	if len(stats) != 2 || s.Calls != 3 || s.Errors != 1 || s.Empty != 1 || s.Items != 1 || len(s.Bins) != 5 || n != 3 || stats["recall_codex"].Items != 1 {
		t.Fatal(stats)
	}
	stop()
	startTestDaemon(t, bin, dir, 0)
	if !reflect.DeepEqual(stats, readStats()) {
		t.Fatal("restart or read changed counters")
	}
	paths, err := filepath.Glob(filepath.Join(dir, "stats.db*"))
	must(t, err)
	if len(paths) == 0 {
		t.Fatal("missing local counters")
	}
	for _, path := range paths {
		b, e := os.ReadFile(path)
		must(t, e)
		for _, marker := range []string{"scopeMarker898", "privateCanary935", "XQ459", dir} {
			if bytes.Contains(b, []byte(marker)) {
				t.Fatal("content in stats")
			}
		}
	}
}

// SPEC:measurement/context/bench
func TestMeasurementBench(t *testing.T) {
	bin := maintenanceBin(t)
	bench := "../../../../tools/bench.py"
	if _, err := os.Stat(bench); os.IsNotExist(err) {
		if _, e := os.Stat("../../../../pyproject.toml"); os.IsNotExist(e) {
			t.Skip("standalone replica module without the benchmark runner")
		}
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "python3", bench, "--baseline", bin, "--candidate", bin)
	cmd.Stderr = os.Stderr
	data, e := cmd.Output()
	must(t, e)
	type run struct {
		Questions, Answerable, Errors, Stale, Foreign int
		Calls                                         int     `json:"stats_calls"`
		Hit                                           float64 `json:"hit_at_5"`
		MRR                                           float64
	}
	var r struct {
		Passed              bool
		Categories          map[string]int
		Baseline, Candidate run
		Digest              string `json:"corpus_sha256"`
		Delta               map[string]float64
	}
	must(t, json.Unmarshal(data, &r))
	want := map[string]int{"facts": 100, "paraphrase": 75, "temporal": 75, "relations": 50, "multi": 50, "conflict": 50, "isolation": 50, "absent": 50}
	if !r.Passed || !reflect.DeepEqual(want, r.Categories) || len(r.Digest) != 64 || r.Baseline != r.Candidate || r.Candidate.Questions != 500 || r.Candidate.Answerable < 100 || r.Candidate.Calls != 500 || r.Candidate.Hit <= 0 || r.Candidate.MRR <= 0 || r.Candidate.Errors+r.Candidate.Foreign+r.Candidate.Stale != 0 {
		t.Fatal(r)
	}
	for _, name := range []string{"hit_at_5", "mrr", "p50_ms", "p95_ms"} {
		if d, ok := r.Delta[name]; !ok || ((name == "hit_at_5" || name == "mrr") && d != 0) {
			t.Fatal(name, d)
		}
	}
}

// SPEC:measurement/context/effect
func TestMeasurementEffect(t *testing.T) {
	dir, bin := readyReplica(t), maintenanceBin(t)
	must(t, os.Mkdir(filepath.Join(dir, "stats.db"), 0700))
	c := connect(t, dir, bin)
	c.hits(object{"query": "Lumena123"}, Fact{"one", "Тестовый макет Lumena123 имеет обозначение XQ459.", ""})
	c.close()
	if e := exec.Command(bin, "-dir", dir, "-maintenance", "stats").Run(); e == nil {
		t.Fatal("failure reported as zero usage")
	}
}

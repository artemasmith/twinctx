//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"os/exec"
	"testing"
)

func checkQualityBenchmark(t *testing.T) {
	t.Helper()
	bin := maintenanceBin(t)
	cmd := exec.Command("python3", "../../benchmarks/quality.py", "--candidate", bin, "--baseline", bin)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("quality benchmark: %v %s", err, out)
	}
	var report struct {
		Questions           int
		Positive            int
		Candidate, Baseline map[string]map[string]float64
	}
	must(t, json.Unmarshal(out, &report))
	if report.Questions < 50 || report.Positive <= 0 || report.Positive >= report.Questions {
		t.Fatal(report)
	}
	for _, mode := range []string{"mcp", "hook"} {
		row := report.Candidate[mode]
		for _, key := range []string{"recall_at_3", "precision_at_1", "noise_rate", "extra_tokens_est", "hits", "chars", "false_positives"} {
			x, ok := row[key]
			if !ok || x < 0 || x != report.Baseline[mode][key] {
				t.Fatal(mode, key, row)
			}
		}
		if row["hits"] == 0 || row["chars"] == 0 || row["recall_at_3"] <= 0 || row["precision_at_1"] > row["recall_at_3"] || row["recall_at_3"] > 1 || row["noise_rate"] > 1 || row["p50_ms"] <= 0 || row["p95_ms"] < row["p50_ms"] || row["peak_rss_kib"] <= 0 {
			t.Fatal(mode, row)
		}
	}
	m := report.Candidate["mcp"]
	if m["recall_at_10"] < m["recall_at_3"] || m["recall_at_10"] > 1 || m["recall_at_10"] != report.Baseline["mcp"]["recall_at_10"] {
		t.Fatal(m)
	}
}

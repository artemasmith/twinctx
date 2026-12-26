//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// Keep the measurements, including batch boundaries, for independent review.
type turnTimes struct {
	BatchesMS                      [][]float64
	P50MS, P95MS, MedianBatchP95MS float64
}

func (s *turnTimes) summarize() {
	// Nearest-rank percentiles. Never reorder the raw samples.
	var tails, all []float64
	for _, batch := range s.BatchesMS {
		all = append(all, batch...)
		sorted := slices.Clone(batch)
		slices.Sort(sorted)
		tails = append(tails, sorted[(len(sorted)*95-1)/100])
	}
	slices.Sort(all)
	slices.Sort(tails)
	s.P50MS = (all[(len(all)-1)/2] + all[len(all)/2]) / 2
	s.P95MS = all[(len(all)*95-1)/100]
	s.MedianBatchP95MS = tails[len(tails)/2]
}

type turnSeries struct{ Write, Read turnTimes }

type turnNode struct {
	bin, dir, client string
	service          *http.Client
	stop             func()
	series           *turnSeries
}

func (n *turnNode) call(t *testing.T, input []byte) ([]byte, float64) {
	t.Helper()
	if n.service == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, n.bin, "-dir", n.dir, "-recall", n.client)
		cmd.Stdin = bytes.NewReader(input)
		start := time.Now()
		body, err := cmd.Output()
		elapsed := time.Since(start)
		must(t, err)
		return body, float64(elapsed) / 1e6
	}
	req, err := http.NewRequest("POST", "http://localhost/local", bytes.NewReader(input))
	must(t, err)
	req.Header.Set("X-TwinCtx-Mode", n.client)
	start := time.Now()
	resp, err := n.service.Do(req)
	must(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	elapsed := time.Since(start)
	must(t, err)
	if resp.StatusCode != http.StatusOK {
		t.Fatal(resp.Status)
	}
	return body, float64(elapsed) / 1e6
}

func (n *turnNode) turn(t *testing.T, msg, want string) float64 {
	t.Helper()
	ev := hookEvent(n.client, msg)
	if n.client == "generic" {
		ev = object{"role": "user", "text": msg}
	}
	ev["session_id"] = "probe"
	raw, ms := n.call(t, encode(t, ev))
	var reply struct {
		Context, Status    string
		HookSpecificOutput struct{ AdditionalContext string }
	}
	must(t, json.Unmarshal(raw, &reply))
	if n.client == "codex" {
		reply.Context = reply.HookSpecificOutput.AdditionalContext
	}
	status, contextText := "captured", ""
	if want != "" {
		status = "recalled"
		contextText = recallContext([]Fact{{Text: want}}, false)
	}
	if reply.Context != contextText || n.client == "generic" && reply.Status != status {
		t.Fatalf("%s %q: unexpected result %s", n.client, msg, raw)
	}
	return ms
}

func measureTurns(t *testing.T, bins map[string]string, results map[string]*turnSeries, client, path string, batch, count int) {
	t.Helper()
	var nodes []*turnNode
	for _, version := range []string{"1f4d915", "bc6cd39", "baseline", "candidate"} {
		bin := bins[version]
		if bin == "" || (version == "1f4d915" && client == "generic") {
			continue
		}
		dir := replica(t)
		snapshot(t, dir)
		put(t, dir, "status.json", encode(t, object{"OK": true, "UTC": time.Now().UTC()}))
		primaryNode(t, dir, false, false)
		key := version + "/" + client + "/" + path
		if results[key] == nil {
			results[key] = new(turnSeries)
		}
		n := &turnNode{bin: bin, dir: dir, client: client, series: results[key]}
		nodes = append(nodes, n)
		for _, s := range []*turnTimes{&n.series.Write, &n.series.Read} {
			s.BatchesMS = append(s.BatchesMS, nil)
		}
		if path != "standalone" {
			n.stop = startTestDaemon(t, bin, dir, 0)
			defer n.stop()
		}
		if path == "service" {
			tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", filepath.Join(dir, "service.sock"))
			}}
			defer tr.CloseIdleConnections()
			n.service = &http.Client{Transport: tr, Timeout: 5 * time.Second}
		}
	}
	// Each version sees exactly the same growing journal. Rotate the first
	// executable on every pair and discard one warmup per fresh replica.
	for i := 0; i <= count; i++ {
		id := batch*(count+1) + i
		note := fmt.Sprintf("Я выбираю для Маяк%03d напиток Чай%03d", id, id)
		query := fmt.Sprintf("Какой напиток для Маяк%03d?", id)
		for j := range nodes {
			n := nodes[(j+i+batch)%len(nodes)]
			w := n.turn(t, note, "")
			rows := journalFacts(t, n.dir)
			if len(rows) != i+1 || rows[i].Text != note || rows[i].ProjectID != dialogProject {
				t.Fatalf("wrong journal for %s %s", n.bin, note)
			}
			r := n.turn(t, query, note)
			if i > 0 {
				n.series.Write.BatchesMS[batch] = append(n.series.Write.BatchesMS[batch], w)
				n.series.Read.BatchesMS[batch] = append(n.series.Read.BatchesMS[batch], r)
			}
		}
	}
	for _, n := range nodes {
		if path == "proxy" && batch == 0 {
			n.stop()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, n.bin, "-dir", n.dir, "-recall", client)
			ev := userTurn(client, "Я предпочитаю белый чай.")
			if client == "generic" {
				ev = object{"role": "user", "session_id": "probe", "text": "Я предпочитаю белый чай."}
			}
			cmd.Stdin = bytes.NewReader(encode(t, ev))
			if out, err := cmd.Output(); err == nil || ctx.Err() != nil || len(out) != 0 {
				t.Fatalf("unexpected offline result %s, %v", out, err)
			}
		}
		if len(journalFacts(t, n.dir)) != count+1 {
			t.Fatal("question or retry changed the journal")
		}
	}
}

// SPEC:agreements/dialogue/latency
// Release checks use TWINCTX_BENCH_DIR/{baseline,candidate}/mcp on each node.
// Keep the historical {1f4d915,bc6cd39,candidate}/mcp comparison available.
// Without it the test exercises all three transports but makes no timing claims.
func TestAgreementLatency(t *testing.T) {
	t.Setenv("HERMES_SESSION_CHAT_ID", "")
	root := os.Getenv("TWINCTX_BENCH_DIR")
	batches, count := 1, 2
	bins := map[string]string{}
	if root == "" {
		bins["candidate"] = maintenanceBin(t)
	} else {
		batches, count = 5, 20
		versions := []string{"1f4d915", "bc6cd39", "candidate"}
		if _, err := os.Stat(filepath.Join(root, "baseline", "mcp")); err == nil {
			versions = []string{"baseline", "candidate"}
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		for _, v := range versions {
			bins[v] = filepath.Join(root, v, "mcp")
		}
	}
	results := map[string]*turnSeries{}
	clients := []string{"codex", "hermes", "generic"}
	for batch := 0; batch < batches; batch++ {
		for i := range clients {
			client := clients[(batch+i)%len(clients)]
			for _, path := range []string{"standalone", "proxy", "service"} {
				measureTurns(t, bins, results, client, path, batch, count)
			}
		}
	}
	if root != "" {
		for _, s := range results {
			s.Write.summarize()
			s.Read.summarize()
		}
		put(t, root, "latency.json", encode(t, results))
	}
}

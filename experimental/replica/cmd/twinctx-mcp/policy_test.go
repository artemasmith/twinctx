//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func (c *client) policyHits(args object, status string, want ...Fact) {
	c.t.Helper()
	r := c.rpc("tools/call", object{"name": "twinctx_search", "arguments": args})
	if len(r.Content) != 1 || r.Content[0].Type != "text" {
		c.t.Fatal(r)
	}
	var got struct {
		Status, Error string
		Hits          []Fact
	}
	must(c.t, json.Unmarshal([]byte(r.Content[0].Text), &got))
	if got.Status != status || !slices.Equal(got.Hits, want) || r.IsError != (got.Error != "") || (status != "degraded" && (got.Hits == nil || r.IsError)) {
		c.t.Fatalf("query %v returned %+v; want %s %+v", args, got, status, want)
	}
}

// SPEC:policy/memory/time
func TestPolicyTime(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	for _, bad := range []string{"2026-99-99", "2026-02-01T01:00:00"} {
		c.call("search", object{"query": "decision", "as_of": bad}, true)
		for _, key := range []string{"valid_from", "valid_to"} {
			c.call("remember", object{"text": "invalid decision", key: bad}, true)
		}
	}
	if len(read(t, dir, "outbox.jsonl")) != 0 {
		t.Fatal("invalid writes reached journal")
	}
	id := c.call("remember", object{"text": "decision", "valid_from": "2026-02-01T01:00:00+03:00"}, false).ID
	for _, at := range []string{"2026-01-31T23:00:00Z", "2026-02-01T02:00:00+03:00"} {
		c.policyHits(object{"query": "decision", "as_of": at}, "verified", Fact{id, "decision", ""})
	}
	c.policyHits(object{"query": "decision", "as_of": "2026-01-31T21:59:59Z"}, "not_found")
}

// SPEC:policy/memory/versions
func TestPolicyVersions(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	old := c.call("remember", object{"text": "three interviews", "valid_from": "2026-01-01"}, false).ID
	next := c.call("remember", object{"text": "five interviews", "valid_from": "2026-02-01", "valid_to": "2026-03-01", "supersedes": old}, false).ID
	for _, at := range []string{"2026-01-01", "2026-01-31T23:59:59.999999Z"} {
		c.policyHits(object{"query": "interviews", "as_of": at}, "verified", Fact{old, "three interviews", ""})
	}
	c.policyHits(object{"query": "interviews", "as_of": "2026-02-01T00:00:00Z"}, "verified", Fact{next, "five interviews", ""})
	c.policyHits(object{"query": "three", "as_of": "2026-02-01"}, "not_found")
	c.policyHits(object{"query": "interviews", "as_of": "2026-03-01"}, "not_found")
}

// SPEC:policy/memory/conflict
func TestPolicyConflict(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	first := object{"project_id": "P", "text": "orchard", "id": "a"}
	other := object{"project_id": "Q", "text": "orchard peer", "id": "a"}
	snapshot(t, dir, first, other)
	put(t, dir, "outbox.jsonl", append(encode(t, first), '\n'))
	q := object{"query": "orchard", "project_id": "P"}
	c.policyHits(q, "verified", Fact{"a", "orchard", "P"})
	for _, pair := range [][]object{
		{first, {"project_id": "P", "text": "different", "id": "a"}},
		{{"project_id": "P", "text": "orchard", "id": "b", "supersedes": "a"}, {"project_id": "P", "text": "unrelated", "id": "c", "supersedes": "a"}},
	} {
		for i := range 2 {
			put(t, dir, "outbox.jsonl", bytes.Join([][]byte{encode(t, first), encode(t, pair[i]), encode(t, pair[1-i]), nil}, []byte{'\n'}))
			c.policyHits(q, "ambiguous")
			c.policyHits(object{"query": "orchard", "project_id": "Q"}, "verified", Fact{"a", "orchard peer", "Q"})
		}
	}
}

// SPEC:policy/memory/status
func TestPolicyStatus(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	q := object{"query": "policy"}
	c.policyHits(q, "not_found")
	a := object{"id": "key", "text": "policy one"}
	snapshot(t, dir, a)
	c.policyHits(q, "verified", Fact{"key", "policy one", ""})
	snapshot(t, dir, a, object{"id": "key", "text": "policy two"})
	c.policyHits(q, "ambiguous")
	put(t, dir, "state.json", []byte("not JSON"))
	c.policyHits(q, "degraded")
	v := newVault(t)
	put(t, v.root, "retention.md", []byte("# Backup retention"))
	v.index(1)
	v.policyHits(object{"query": "retention"}, "source_found", Fact{"vault:retention.md", "retention.md\n# Backup retention", ""})
}

// SPEC:policy/memory/compatibility
func TestPolicyCompatibility(t *testing.T) {
	dir := replica(t)
	root, err := filepath.Abs("../../../..")
	must(t, err)
	// Standalone Go distributions have no Python client. Repository CI tests both.
	if _, err := os.Stat(filepath.Join(root, "context/twinctx/cli.py")); os.IsNotExist(err) {
		t.Skip("Python client not included")
	}
	cli := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("python3", append([]string{"-m", "twinctx"}, args...)...)
		cmd.Dir = dir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"HOME=" + dir,
			"PYTHONPATH=" + filepath.Join(root, "context"),
			"HARNESS_HOME=" + dir,
			"TWINCTX_STORE=sqlite",
			"TWINCTX_DB=" + filepath.Join(dir, "client.db"),
			"TWINCTX_EMBED=none",
			"TWINCTX_QMD_ENABLED=0",
			// Feed MCP the actual Python journal without synthesizing a second history.
			"TWINCTX_MEMORY_CANON=" + filepath.Join(dir, "outbox.jsonl"),
		}
		cmd.Stderr = os.Stderr
		out, e := cmd.Output()
		must(t, e)
		return strings.TrimSpace(string(out))
	}
	const first = "Interview policy requires three rounds."
	const second = "Interview policy requires five rounds."
	const cut = "2026-02-01T01:00:00+03:00"
	old := cli("remember", first, "--valid-from", "2026-01-01")
	next := cli("remember", second, "--valid-from", cut, "--supersedes", old)
	if old == "" || next == "" || old == next {
		t.Fatal("expected distinct IDs")
	}
	before := read(t, dir, "outbox.jsonl")
	c := connect(t, dir, "")
	for at, want := range map[string]Fact{"2026-01-31T21:59:59Z": {old, first, ""}, "2026-01-31T23:00:00Z": {next, second, ""}} {
		var result struct {
			Manifest struct{ Items []struct{ ID string } }
		}
		must(t, json.Unmarshal([]byte(cli("query", "Interview policy", "--as-of", at, "--json", "--no-graph")), &result))
		if items := result.Manifest.Items; len(items) != 1 || items[0].ID != want.ID {
			t.Fatalf("Python at %s returned %+v, want %s", at, items, want.ID)
		}
		c.policyHits(object{"query": "Interview policy", "as_of": at}, "verified", want)
	}
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Fatal("search modified source history")
	}
}

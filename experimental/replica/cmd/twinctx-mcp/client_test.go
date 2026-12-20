//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// SPEC:owner/context/clients
func TestOwnerClients(t *testing.T) {
	dirs, exchange, _ := authorityPair(t)
	bin := maintenanceBin(t)
	codex, hermes := connect(t, dirs[0], bin), connect(t, dirs[1], bin)
	type pair struct {
		key           object
		before, after Fact
	}
	var cases []pair
	accepted := 0
	for i := 0; i < 10; i++ {
		a, b := codex, hermes
		if i%2 == 1 {
			a, b = b, a
		}
		project := fmt.Sprintf("project%d", i)
		key := object{"project_id": project, "operation_id": "retry-" + project, "valid_from": "2024-01-01", "text": "rule original"}
		r := a.rpc("tools/call", object{"name": "twinctx_remember", "arguments": key})
		var p payload
		must(t, json.Unmarshal([]byte(r.Content[0].Text), &p))
		// The pre-change binary rejects the new field. Continue measuring legacy reads
		// separately; the final assertion still fails without idempotent writes.
		old := object{"project_id": project, "valid_from": "2024-01-01", "text": "rule original"}
		if r.IsError {
			p = a.call("remember", old, false)
		} else {
			if a.call("remember", key, false).ID != p.ID || b.call("remember", key, false).ID != p.ID {
				t.Fatal("offline retry diverged")
			}
			accepted++
		}
		before := Fact{p.ID, "rule original", project}
		a.hits(object{"query": "rule", "project_id": project}, before)
		next := object{"project_id": project, "text": "rule changed", "valid_from": "2024-02-01", "supersedes": p.ID}
		updated := a.call("remember", next, false)
		cases = append(cases, pair{key, before, Fact{updated.ID, "rule changed", project}})
	}
	codex.close()
	hermes.close()
	exchange()
	clients := []*client{connect(t, dirs[0], bin), connect(t, dirs[1], bin)}
	count := 0
	for _, v := range cases {
		for _, q := range []struct {
			project, at string
			want        []Fact
		}{
			{v.before.ProjectID, "2023-12-31", nil}, {v.before.ProjectID, "2024-01-01", []Fact{v.before}},
			{v.before.ProjectID, "2024-01-31", []Fact{v.before}}, {v.before.ProjectID, "2024-02-01", []Fact{v.after}},
			{"other-" + v.before.ProjectID, "2024-02-01", nil},
		} {
			for _, c := range clients {
				c.hits(object{"query": "rule", "as_of": q.at, "project_id": q.project}, q.want...)
			}
			count++
		}
	}
	t.Logf("paired decisions %d/50; replay-safe operations %d/10", count, accepted)
	if count != 50 || accepted != 10 {
		t.Fatal("required operation unsupported")
	}
	for _, d := range dirs {
		data := read(t, d, "outbox.jsonl")
		if bytes.Contains(data, []byte("retry-")) || bytes.Count(data, []byte{'\n'}) != 15 {
			t.Fatal("raw keys or duplicate writes")
		}
		rec, err := loadRecords(d)
		must(t, err)
		if len(rec) != 20 {
			t.Fatal(len(rec))
		}
	}
	for _, c := range clients {
		raw := read(t, c.dir, "outbox.jsonl")
		for _, v := range cases {
			if c.call("remember", v.key, false).ID != v.before.ID {
				t.Fatal("retry after transfer")
			}
			v.key["valid_to"] = "2025-01-01"
			c.call("remember", v.key, true)
			delete(v.key, "valid_to")
			c.hits(object{"query": "rule", "project_id": v.before.ProjectID}, v.after)
		}
		if !bytes.Equal(raw, read(t, c.dir, "outbox.jsonl")) {
			t.Fatal("replay appended data")
		}
	}
}

func TestOperationBoundary(t *testing.T) {
	d := replica(t)
	c := connect(t, d, "")
	for _, bad := range []any{true, nil, 1, "", " ", strings.Repeat("а", 65)} {
		c.call("remember", object{"operation_id": bad, "text": "abc"}, true)
	}
	const key = "stable"
	args := object{"operation_id": key, "text": "abc"}
	req := encode(t, object{"name": "twinctx_remember", "arguments": args})
	var wg sync.WaitGroup
	replies := make(chan object, 12)
	for range cap(replies) {
		wg.Add(1)
		go func() { defer wg.Done(); replies <- invoke(d, req) }()
	}
	wg.Wait()
	close(replies)
	first := c.call("remember", args, false).ID
	if first != "mcp-6634f0b27856def954ccb115e00480c7" {
		t.Fatal("unexpected canonical id", first)
	}
	for r := range replies {
		if r["id"] != first {
			t.Fatal("retry failed", r)
		}
	}
	if bytes.Count(read(t, d, "outbox.jsonl"), []byte{'\n'}) != 1 {
		t.Fatal("duplicate")
	}
	c.call("remember", object{"operation_id": key, "text": "changed"}, true)
	if c.call("remember", object{"operation_id": key, "project_id": "elsewhere", "text": "abc"}, false).ID == first {
		t.Fatal("cross-project alias")
	}
	snapshot(t, d, object{"origin": "twinctx_remember", "id": first, "text": "competing"})
	c.call("remember", args, true)
	c.policyHits(object{"query": "competing"}, "ambiguous")
	other := replica(t)
	must(t, os.Symlink(filepath.Join(other, "outbox.jsonl"), filepath.Join(other, "lock")))
	connect(t, other, "").call("remember", args, true)
}

func TestNoClientOverrideOfOwnerChange(t *testing.T) {
	d := replica(t)
	snapshot(t, d, object{"id": "mcp-legacy", "text": "legacy"},
		object{"id": "mcp-original", "text": "first", "origin": "twinctx_remember"},
		object{"id": "mcp-owner", "text": "second", "origin": "twinctx_remember", "action": "correct", "supersedes": "mcp-original", "valid_from": "2024-01-01", "reason": "private"})
	c := connect(t, d, "")
	for _, id := range []string{"mcp-original", "mcp-legacy", "mcp-owner"} {
		c.call("remember", object{"text": "third", "supersedes": id, "valid_from": "2025-01-01"}, true)
	}
	if len(read(t, d, "outbox.jsonl")) != 0 {
		t.Fatal("unauthorized edit")
	}
}

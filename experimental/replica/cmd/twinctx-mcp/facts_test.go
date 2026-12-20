//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
)

func factCLI(t *testing.T, bin, dir string, q object) object {
	t.Helper()
	c := exec.Command(bin, "-dir", dir, "-maintenance", "facts")
	c.Stdin = bytes.NewReader(encode(t, q))
	out, err := c.Output()
	must(t, err)
	var a object
	must(t, json.Unmarshal(out, &a))
	return a
}

// SPEC:owner/context/facts
func TestOwnerFacts(t *testing.T) {
	bin := maintenanceBin(t)
	dirs, syncBoth, _ := authorityPair(t)
	stop := startTestDaemon(t, bin, dirs[0], 0)
	clients := [2]*client{connect(t, dirs[0], bin), connect(t, dirs[1], bin)}
	const reason = "privateChangeReason"
	var ids [20]string
	for i := range ids {
		ids[i] = clients[i%2].call("remember", object{"project_id": "P", "text": fmt.Sprintf("launchplan%02d oldvalue", i)}, false).ID
	}
	syncBoth()
	var versions [20]string
	for i, id := range ids {
		dir := dirs[1-i%2]
		req := object{"id": id, "project_id": "P", "action": "inspect"}
		a := factCLI(t, bin, dir, req)
		if a["version"] != id || a["source"] != "twinctx_remember" {
			t.Fatal(a)
		}
		req["action"] = "correct"
		req["expected_version"] = id
		req["reason"] = reason
		req["text"] = fmt.Sprintf("launchplan%02d newvalue", i)
		b := factCLI(t, bin, dir, req)
		if b["text"] != req["text"] || b["version"] == id {
			t.Fatal(b)
		}
		if stale := factCLI(t, bin, dir, req); stale["error"] != "conflict" {
			t.Fatal(stale)
		}
		delete(req, "text")
		req["expected_version"] = b["version"]
		if i%3 == 1 {
			req["action"] = "revoke"
			b = factCLI(t, bin, dir, req)
		} else if i%3 == 2 {
			req["action"] = "rollback"
			req["target_version"] = id
			b = factCLI(t, bin, dir, req)
		}
		versions[i] = b["version"].(string)
	}
	for _, c := range clients {
		c.close()
	}
	stop()
	syncBoth()
	syncBoth()
	startTestDaemon(t, bin, dirs[0], 0)
	for _, dir := range dirs {
		c := connect(t, dir, bin)
		c.call("facts", object{"action": "inspect", "id": ids[0]}, true)
		c.hits(projectQuery("P", reason))
		for i, id := range ids {
			got := factCLI(t, bin, dir, object{"action": "inspect", "id": id, "project_id": "P"})
			key := fmt.Sprintf("launchplan%02d", i)
			want := key + " newvalue"
			if i%3 == 1 {
				want = ""
			} else if i%3 == 2 {
				want = key + " oldvalue"
			}
			if got["version"] != versions[i] || got["reason"] != reason || got["source"] != "twinctx_remember" || got["text"] != want || got["revoked"] != (want == "") {
				t.Fatal(i, got)
			}
			if want == "" {
				c.hits(projectQuery("P", key))
				if r := runHook(t, dir, "codex", hookEvent("codex", "What is "+key+"?"), bin); strings.Contains(r, key) {
					t.Fatal("revoked recall")
				}
			} else {
				c.hits(projectQuery("P", key), Fact{versions[i], want, "P"})
			}
		}
		c.close()
	}
	t.Log("20/20 owner operations verified on both nodes after replay")
}

func TestOwnerGuards(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	id := c.call("remember", object{"text": "anchor", "project_id": "P"}, false).ID
	c.close()
	req := object{"action": "correct", "id": id, "project_id": "P", "expected_version": id, "text": "changed"}
	bin := maintenanceBin(t)
	if factCLI(t, bin, dir, req)["error"] != "invalid" {
		t.Fatal("missing reason")
	}
	req["reason"] = "why"
	req["project_id"] = "Q"
	if factCLI(t, bin, dir, req)["error"] != "not_found" {
		t.Fatal("wrong project")
	}
	req["project_id"] = "P"
	var wg sync.WaitGroup
	var outcomes [2]object
	var failures [2]error
	data := encode(t, req)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cmd := exec.Command(bin, "-dir", dir, "-maintenance", "facts")
			cmd.Stdin = bytes.NewReader(data)
			raw, e := cmd.Output()
			if e == nil {
				e = json.Unmarshal(raw, &outcomes[i])
			}
			failures[i] = e
		}()
	}
	wg.Wait()
	conflicts := 0
	for i, e := range failures {
		must(t, e)
		if outcomes[i]["error"] == "conflict" {
			conflicts++
		} else if outcomes[i]["text"] != "changed" {
			t.Fatal(outcomes[i])
		}
	}
	if conflicts != 1 {
		t.Fatal(outcomes)
	}
	if len(journalFacts(t, dir)) != 2 {
		t.Fatal("stale concurrent write appended")
	}
}

func TestOwnerSourceAndBranch(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	id := c.call("remember", object{"text": "verified owner fact"}, false).ID
	c.close()
	bin := maintenanceBin(t)
	q := object{"action": "inspect", "id": id}
	snapshot(t, dir, object{"id": "foreign", "text": "unrelated", "action": 123, "reason": false})
	if r := factCLI(t, bin, dir, q); r["version"] != id {
		t.Fatal("unrelated metadata blocked owner", r)
	}
	snapshot(t, dir, object{"id": "mcp-pretend", "text": "legacy"})
	if r := factCLI(t, bin, dir, object{"action": "correct", "id": "mcp-pretend", "expected_version": "mcp-pretend", "text": "bad", "reason": "no"}); r["error"] != "not_found" {
		t.Fatal(r)
	}
	snapshot(t, dir, object{"id": "mcp-a", "text": "branch a", "origin": "twinctx_remember", "supersedes": id}, object{"id": "mcp-b", "text": "branch b", "origin": "twinctx_remember", "supersedes": id})
	if r := factCLI(t, bin, dir, q); r["error"] != "conflict" {
		t.Fatal(r)
	}
	if len(journalFacts(t, dir)) != 1 {
		t.Fatal("modified blocked source")
	}
}

//go:build sqlite_fts5

package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type semanticFixture struct {
	*client
	bin     string
	cmd     []string
	calls   atomic.Int32
	offline atomic.Bool
}
type semanticReply struct {
	Source, ID, Error string
	Saved             bool
	Hits              []Fact
}

func newSemantic(t *testing.T) *semanticFixture {
	dir := readyReplica(t)
	f := &semanticFixture{bin: filepath.Join(t.TempDir(), "twinctx-mcp")}
	runCLI(t, "go", "build", "-tags", "sqlite_fts5", "-o", f.bin, ".")
	var mu sync.Mutex
	rows := map[string][]object{}
	const base = "/v3/workspaces/twinctx"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		var b struct {
			ID, Query string
			Messages  []struct {
				Content string
				Peer    string `json:"peer_id"`
			}
			Limit   int
			Filters map[string]string
		}
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake" || json.NewDecoder(r.Body).Decode(&b) != nil {
			t.Error("bad Honcho request")
			w.WriteHeader(400)
			return
		}
		if f.offline.Load() {
			http.Error(w, "privateMarker", 503)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		enc := json.NewEncoder(w)
		switch {
		case r.URL.Path == base+"/sessions":
			if b.ID == "" {
				t.Error("missing session")
			}
			enc.Encode(object{"id": b.ID})
		case strings.HasPrefix(r.URL.Path, base+"/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			session := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, base+"/sessions/"), "/messages")
			if len(b.Messages) != 1 || b.Messages[0].Peer != "owner" {
				t.Error("wrong messages")
				w.WriteHeader(400)
				return
			}
			row := object{"id": fmt.Sprintf("row%d", len(rows[session])), "session_id": session, "content": b.Messages[0].Content}
			rows[session] = append(rows[session], row)
			enc.Encode([]object{row})
		case r.URL.Path == base+"/search":
			session := b.Filters["session_id"]
			if b.Limit != 3 || session == "" || b.Query == "" {
				t.Errorf("invalid search %+v", b)
			}
			// Deliberately violate both the scope and the limit in the upstream response.
			found := []object{}
			if b.Query != "absent" {
				found = append(found, rows[session]...)
				if b.Query == "mixed" {
					found = append(found, rows[fmt.Sprintf("%x", sha256.Sum256([]byte("Q")))]...)
					found = append(found, object{"id": "missing", "content": "missing scope"})
				}
			}
			enc.Encode(found)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(server.Close)
	py, e := exec.LookPath("python3")
	must(t, e)
	script, e := filepath.Abs("../../honcho.py")
	must(t, e)
	conf := filepath.Join(dir, "conf.json")
	put(t, dir, "conf.json", encode(t, object{"url": server.URL, "token": "fake", "workspace": "twinctx"}))
	f.cmd = []string{py, "-I", script, conf}
	put(t, dir, "honcho.json", encode(t, object{"enabled": true, "command": f.cmd}))
	f.client = connect(t, dir, f.bin)
	return f
}
func (f *semanticFixture) request(op string, args object, fail bool) semanticReply {
	f.t.Helper()
	r := f.rpc("tools/call", object{"name": "twinctx_semantic_" + op, "arguments": args})
	if r.IsError != fail || len(r.Content) != 1 {
		f.t.Fatal(op, r)
	}
	var v semanticReply
	raw := r.Content[0].Text
	must(f.t, json.Unmarshal([]byte(raw), &v))
	if fail {
		if v.Error == "" || v.Saved || v.ID != "" || len(v.Hits) > 0 || strings.Contains(raw, "privateMarker") {
			f.t.Fatal(raw)
		}
	} else if v.Source != "honcho" || v.Error != "" {
		f.t.Fatal(raw)
	}
	return v
}
func (f *semanticFixture) save(project, text string) string {
	f.t.Helper()
	v := f.request("save", object{"project_id": project, "text": text}, false)
	if !v.Saved || v.ID == "" {
		f.t.Fatal(v)
	}
	return v.ID
}
func (f *semanticFixture) find(project, query string) []Fact {
	f.t.Helper()
	v := f.request("search", object{"project_id": project, "query": query}, false)
	if v.Hits == nil {
		f.t.Fatal("expected hits array")
	}
	return v.Hits
}

// SPEC:semantic/search/explicit
func TestSemanticExplicit(t *testing.T) {
	f := newSemantic(t)
	tools := map[string]bool{}
	for _, tool := range f.rpc("tools/list", object{}).Tools {
		tools[tool.Name] = true
	}
	if !tools["twinctx_semantic_save"] || !tools["twinctx_semantic_search"] {
		t.Fatal(tools)
	}
	const note = "Предпочтительный выезд после полудня."
	id := f.save("P", note)
	if got := f.find("P", "Какой рейс выбрать?"); !slices.Equal(got, []Fact{{ID: id, Text: note, ProjectID: "P"}}) {
		t.Fatal(got)
	}
	for _, word := range []string{"one", "two", "three"} {
		f.save("P", word)
	}
	if got := f.find("P", "departure"); len(got) != 3 || got[2].Text != "two" {
		t.Fatal(got)
	}
	if got := f.find("P", "absent"); len(got) != 0 {
		t.Fatal(got)
	}
	f.hits(object{"query": "полудня"})
}

// SPEC:semantic/search/scope
func TestSemanticScope(t *testing.T) {
	f := newSemantic(t)
	id := f.save("P", "public-P")
	f.save("Q", "private-Q")
	if got := f.find("P", "mixed"); !slices.Equal(got, []Fact{{ID: id, Text: "public-P", ProjectID: "P"}}) {
		t.Fatal(got)
	}
	before := f.calls.Load()
	for op, key := range map[string]string{"save": "text", "search": "query"} {
		for _, a := range []object{{key: "ok"}, {"project_id": "P"}, {"project_id": "P", key: "ok", "unexpected": true}} {
			f.request(op, a, true)
		}
		for _, bad := range []string{"", "   ", strings.Repeat("я", 129)} {
			f.request(op, object{"project_id": bad, key: "ok"}, true)
		}
		for _, bad := range []string{"", "   ", strings.Repeat("я", 2049)} {
			f.request(op, object{"project_id": "P", key: bad}, true)
		}
	}
	if before != f.calls.Load() {
		t.Fatal("invalid input sent upstream")
	}
}

// SPEC:semantic/search/offline
func TestSemanticOffline(t *testing.T) {
	f := newSemantic(t)
	f.save("P", "privateMarker")
	if got := f.find("P", "prior"); len(got) != 1 || got[0].Text != "privateMarker" {
		t.Fatal(got)
	}
	before := f.calls.Load()
	f.offline.Store(true)
	f.request("search", object{"project_id": "P", "query": "prior"}, true)
	f.request("save", object{"project_id": "P", "text": "new"}, true)
	if f.calls.Load() != before+2 {
		t.Fatal("unexpected retry")
	}
	if got := f.call("search", object{"query": "Lumena123"}, false).Hits; len(got) != 1 || got[0].ID != "one" {
		t.Fatal(got)
	}
	put(t, f.dir, "honcho.json", encode(t, object{"enabled": true, "command": []string{"/bin/sleep", "35"}}))
	start := time.Now()
	f.request("search", object{"project_id": "P", "query": "timeout"}, true)
	if elapsed := time.Since(start); elapsed < 19*time.Second || elapsed > 25*time.Second {
		t.Fatal(elapsed)
	}
}

// SPEC:semantic/search/privacy
func TestSemanticPrivacy(t *testing.T) {
	f := newSemantic(t)
	path := filepath.Join(f.dir, "honcho.json")
	must(t, os.Remove(path))
	deny := func() {
		t.Helper()
		f.request("save", object{"project_id": "P", "text": "no"}, true)
		f.request("search", object{"project_id": "P", "query": "no"}, true)
	}
	deny()
	put(t, f.dir, "honcho.json", encode(t, object{"enabled": false, "command": f.cmd}))
	deny()
	put(t, f.dir, "honcho.json", encode(t, object{"enabled": true, "command": append([]string{"python3"}, f.cmd[1:]...)}))
	deny()
	put(t, f.dir, "honcho.json", encode(t, object{"enabled": true, "command": f.cmd}))
	must(t, os.Chmod(path, 0644))
	deny()
	must(t, os.Chmod(path, 0600))
	f.call("remember", object{"text": "apricot443"}, false)
	f.hits(object{"query": "nonexistent142"})
	for _, name := range []string{"codex", "hermes"} {
		if got := runHook(t, f.dir, name, hookEvent(name, "nonexistent142"), f.bin); got != "" {
			t.Fatal(got)
		}
		if got := runHook(t, f.dir, name, hookEvent(name, recallQuestion), f.bin); !strings.Contains(got, "XQ459") {
			t.Fatal(got)
		}
	}
	if f.calls.Load() != 0 {
		t.Fatal("unexpected external call")
	}
}

//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func encode(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	must(t, err)
	return b
}
func put(t *testing.T, dir, file string, data []byte) {
	t.Helper()
	must(t, os.WriteFile(filepath.Join(dir, file), data, 0600))
}
func read(t *testing.T, dir, file string) []byte {
	t.Helper()
	b, e := os.ReadFile(filepath.Join(dir, file))
	must(t, e)
	return b
}
func sources(dir string) []string { return []string{filepath.Join(dir, "outbox.jsonl")} }
func replica(t *testing.T) string {
	dir := t.TempDir()
	must(t, os.Chmod(dir, 0700))
	put(t, dir, "config.json", encode(t, object{"Sources": sources(dir)}))
	put(t, dir, "outbox.jsonl", nil)
	return dir
}
func snapshot(t *testing.T, dir string, facts ...object) {
	records := map[string]json.RawMessage{}
	for _, f := range facts {
		b := encode(t, f)
		records[fmt.Sprintf("%x", sha256.Sum256(b))] = b
	}
	put(t, dir, "next", encode(t, object{"Records": records, "Heads": object{}}))
	must(t, os.Rename(filepath.Join(dir, "next"), filepath.Join(dir, "state.json")))
}

type client struct {
	t     *testing.T
	dir   string
	in    *json.Encoder
	out   *json.Decoder
	seq   int
	close func()
}
type payload struct {
	Hits            []Fact
	ID, Sync, Error string
	Local           bool
}
type reply struct {
	ProtocolVersion string
	Tools           []struct{ Name string }
	IsError         bool
	Content         []struct{ Text, Type string }
}

func (c *client) rpc(method string, params object) reply {
	c.t.Helper()
	c.seq++
	must(c.t, c.in.Encode(object{"jsonrpc": "2.0", "method": method, "params": params, "id": c.seq}))
	var r struct {
		ID      int
		JSONRPC string
		Result  reply
		Error   any
	}
	must(c.t, c.out.Decode(&r))
	if r.Error != nil || r.ID != c.seq || r.JSONRPC != "2.0" {
		c.t.Fatalf("bad %s reply %+v", method, r)
	}
	return r.Result
}

// Run the actual server over pipes. Exchange additionally exercises the built executable.
func connect(t *testing.T, dir, bin string) *client {
	t.Helper()
	var stdin io.WriteCloser
	var stdout io.ReadCloser
	var wait func() error
	if bin == "" {
		r, w := io.Pipe()
		out, send := io.Pipe()
		done := make(chan error, 1)
		go func() { defer r.Close(); defer send.Close(); done <- serve(dir, r, send) }()
		stdin = w
		stdout = out
		wait = func() error { return <-done }
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
		t.Cleanup(cancel)
		cmd := exec.CommandContext(ctx, bin, "-dir", dir)
		var e error
		stdin, e = cmd.StdinPipe()
		must(t, e)
		stdout, e = cmd.StdoutPipe()
		must(t, e)
		cmd.Stderr = os.Stderr
		must(t, cmd.Start())
		wait = cmd.Wait
	}
	c := &client{t: t, dir: dir, in: json.NewEncoder(stdin), out: json.NewDecoder(stdout)}
	c.close = func() {
		if stdin == nil {
			return
		}
		stdin.Close()
		stdin = nil
		stdout.Close()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(c.close)
	init := c.rpc("initialize", object{"protocolVersion": "2025-06-18", "capabilities": object{}, "clientInfo": object{"name": "fixture", "version": "1"}})
	if init.ProtocolVersion != "2025-06-18" {
		t.Fatal(init)
	}
	must(t, c.in.Encode(object{"jsonrpc": "2.0", "method": "notifications/initialized"}))
	names := map[string]bool{}
	for _, tool := range c.rpc("tools/list", object{}).Tools {
		names[tool.Name] = true
	}
	if !names["twinctx_search"] || !names["twinctx_remember"] {
		t.Fatal(names)
	}
	return c
}
func (c *client) call(tool string, args object, fail bool) payload {
	c.t.Helper()
	r := c.rpc("tools/call", object{"name": "twinctx_" + tool, "arguments": args})
	if r.IsError != fail || len(r.Content) != 1 || r.Content[0].Type != "text" {
		c.t.Fatalf("unexpected %s result %+v", tool, r)
	}
	var p payload
	raw := r.Content[0].Text
	must(c.t, json.Unmarshal([]byte(raw), &p))
	if (p.Error != "") != fail || (p.Sync != "red" && p.Sync != "green") {
		c.t.Fatalf("missing health or error %s", raw)
	}
	if fail && (strings.Contains(raw, c.dir) || strings.Contains(raw, "privateMarker")) {
		c.t.Fatal("sensitive error")
	}
	if !fail && tool == "remember" && (!p.Local || p.ID == "") {
		c.t.Fatal(p)
	}
	if !fail && tool == "search" && p.Hits == nil {
		c.t.Fatal("expected hits array")
	}
	return p
}
func (c *client) hits(args object, want ...Fact) {
	c.t.Helper()
	if got := c.call("search", args, false).Hits; !slices.Equal(got, want) {
		c.t.Fatalf("got %+v, want %+v", got, want)
	}
}

// SPEC:search/index/terms
func TestTerms(t *testing.T) {
	dir := replica(t)
	snapshot(t, dir, object{"id": "1", "text": "Маяк на море", "project_id": "p"}, object{"id": "2", "text": "Маяки на море"}, object{"id": "3", "text": "Маяк OR берег"})
	c := connect(t, dir, "")
	q := object{"query": "«мАяК», МОРЕ!"}
	f := Fact{"1", "Маяк на море", "p"}
	c.hits(q, f)
	c.hits(object{"query": "маяк OR море"})
	c.hits(object{"query": "маяк OR берег"}, Fact{"3", "Маяк OR берег", ""})
	c.hits(object{"query": "...!"})
	idx := filepath.Join(dir, "index.db")
	st, e := os.Stat(idx)
	must(t, e)
	if st.Mode().Perm() != 0600 {
		t.Fatal(st.Mode())
	}
	c.hits(q, f)
	warm, e := os.Stat(idx)
	must(t, e)
	if !warm.ModTime().Equal(st.ModTime()) {
		t.Fatal("unchanged input rewrote index")
	}
	c.close()
	must(t, os.Remove(idx))
	c = connect(t, dir, "")
	c.hits(q, f)
	put(t, dir, "state.json", []byte("privateMarker"))
	c.call("search", q, true)
}

// SPEC:search/index/scope
func TestScope(t *testing.T) {
	dir := replica(t)
	a := Fact{"a", "link link link", "alpha"}
	b := Fact{"b", "link more words here", "beta"}
	u := Fact{"u", "link", ""}
	var rows []object
	for _, f := range []Fact{a, b, u} {
		rows = append(rows, object{"id": f.ID, "text": f.Text, "project_id": f.ProjectID})
	}
	for i := range 11 {
		rows = append(rows, object{"id": fmt.Sprint(i), "text": "extra"})
	}
	snapshot(t, dir, rows...)
	c := connect(t, dir, "")
	c.hits(object{"query": "link"}, a, u, b)
	c.hits(object{"query": "link", "limit": 1, "project_id": "beta"}, b)
	c.hits(object{"query": "link", "project_id": "unknown"})
	if got := len(c.call("search", object{"query": "extra"}, false).Hits); got != 10 {
		t.Fatal(got)
	}
	for _, limit := range []any{0, 51, 1.5} {
		c.call("search", object{"query": "link", "limit": limit}, true)
	}
	c.call("search", object{"query": strings.Repeat("я", 513)}, true)
	c.call("search", object{"query": "link", "project_id": strings.Repeat("a", 257)}, true)
}

// SPEC:search/index/conflict
func TestConflict(t *testing.T) {
	dir := replica(t)
	item := object{"id": "shared", "text": "lighthouse", "source": "one"}
	put(t, dir, "outbox.jsonl", append(encode(t, item), '\n'))
	rows := []object{item, {"id": "closed", "text": "lighthouse", "valid_to": "2020-01-01T00:00:00Z"}, {"id": "old", "text": "lighthouse"}, {"id": "new", "text": "replacement", "supersedes": "old", "valid_to": ""}}
	snapshot(t, dir, rows...)
	c := connect(t, dir, "")
	c.hits(object{"query": "lighthouse"}, Fact{"shared", "lighthouse", ""})
	c.hits(object{"query": "replacement"}, Fact{"new", "replacement", ""})
	snapshot(t, dir, append(rows, object{"id": "shared", "text": "lighthouse", "source": "two"})...)
	before := read(t, dir, "state.json")
	c.hits(object{"query": "lighthouse"})
	if !bytes.Equal(before, read(t, dir, "state.json")) {
		t.Fatal("snapshot changed")
	}
}

// SPEC:search/mcp/write
func TestWrite(t *testing.T) {
	dir := replica(t)
	prior := []byte("{\"id\":\"previous\",\"text\":\"old\"}\n")
	put(t, dir, "outbox.jsonl", prior)
	c := connect(t, dir, "")
	text := "offline\nmultiline"
	p := c.call("remember", object{"text": text, "project_id": "p"}, false)
	q := object{"query": "offline"}
	f := Fact{p.ID, text, "p"}
	c.hits(q, f)
	c.close()
	c = connect(t, dir, "")
	c.hits(q, f)
	ids := map[string]bool{p.ID: true, "previous": true}
	type result struct {
		id  string
		err error
	}
	ch := make(chan result, 8)
	for range 8 {
		go func() { id, e := remember(dir, "parallel", ""); ch <- result{id, e} }()
	}
	for range 8 {
		v := <-ch
		must(t, v.err)
		if ids[v.id] || v.id == "" {
			t.Fatal(v.id)
		}
		ids[v.id] = true
	}
	before := read(t, dir, "outbox.jsonl")
	if !bytes.HasPrefix(before, prior) || bytes.Count(before, []byte("\n")) != len(ids) {
		t.Fatal("bad append")
	}
	for _, line := range bytes.Split(bytes.TrimSuffix(before, []byte("\n")), []byte("\n")) {
		var row Fact
		must(t, json.Unmarshal(line, &row))
		if !ids[row.ID] {
			t.Fatal(row)
		}
		delete(ids, row.ID)
	}
	if len(ids) != 0 {
		t.Fatal("missing rows")
	}
	for _, s := range []string{"", " \t", strings.Repeat("я", 32769)} {
		c.call("remember", object{"text": s}, true)
	}
	c.call("remember", object{"text": "privateMarker", "project_id": strings.Repeat("p", 257)}, true)
	put(t, dir, "config.json", []byte("{}"))
	c.call("remember", object{"text": "privateMarker"}, true)
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Fatal("rejected write appended")
	}
	put(t, dir, "config.json", encode(t, object{"Sources": sources(dir)}))
	must(t, os.Rename(filepath.Join(dir, "outbox.jsonl"), filepath.Join(dir, "saved")))
	must(t, os.Mkdir(filepath.Join(dir, "outbox.jsonl"), 0700))
	c.call("remember", object{"text": "privateMarker"}, true)
}

// SPEC:search/mcp/health
func TestHealth(t *testing.T) {
	dir := replica(t)
	c := connect(t, dir, "")
	now := time.Now().UTC()
	for i, st := range []struct {
		data []byte
		want string
	}{
		{nil, "red"}, {encode(t, object{"OK": false, "UTC": now}), "red"}, {[]byte("{"), "red"},
		{encode(t, object{"OK": true, "UTC": now.Add(-11 * time.Minute)}), "red"}, {encode(t, object{"OK": true, "UTC": now}), "green"},
	} {
		if st.data != nil {
			put(t, dir, "status.json", st.data)
		}
		word := fmt.Sprintf("health%d", i)
		w := c.call("remember", object{"text": word}, false)
		r := c.call("search", object{"query": word}, false)
		bad := c.call("search", object{"query": "privateMarker", "limit": 0}, true)
		if w.Sync != st.want || r.Sync != st.want || bad.Sync != st.want || !slices.Equal(r.Hits, []Fact{{w.ID, word, ""}}) {
			t.Fatal(i, w, r, bad)
		}
	}
}

// Link once per test process. Each client still executes its own binary
// against an isolated replica, including after the first test cleans up.
var testServerImage = sync.OnceValues(func() ([]byte, error) {
	dir, err := os.MkdirTemp("", "twinctx-test-build-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	bin := filepath.Join(dir, "twinctx-mcp")
	if out, err := exec.Command("go", "build", "-tags", "sqlite_fts5", "-o", bin, ".").CombinedOutput(); err != nil {
		return nil, fmt.Errorf("building test MCP: %w: %s", err, out)
	}
	return os.ReadFile(bin)
})

func buildTestServer(t *testing.T, path string) {
	t.Helper()
	image, err := testServerImage()
	must(t, err)
	must(t, os.WriteFile(path, image, 0700))
}

func runCLI(t *testing.T, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v: %s", name, args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// SPEC:search/mcp/exchange
func TestExchange(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	syncBin := filepath.Join(root, "twinsync")
	mcpBin := filepath.Join(root, "twinctx-mcp")
	runCLI(t, "go", "build", "-o", syncBin, "../twinsync")
	buildTestServer(t, mcpBin)
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	runCLI(t, "git", "init", "--bare", "--quiet", remote)
	dirs := [2]string{replica(t), replica(t)}
	devices := [2]string{strings.Repeat("ab", 16), strings.Repeat("cd", 16)}
	peers := map[string]string{}
	for i, dir := range dirs {
		peers[devices[i]] = runCLI(t, syncBin, "-dir", dir, "init")
	}
	key := make([]byte, 32)
	_, err := rand.Read(key)
	must(t, err)
	var clients [2]*client
	var facts [2]Fact
	words := [2]string{"apricot", "celery"}
	for i, dir := range dirs {
		put(t, dir, "key", key)
		put(t, dir, "config.json", encode(t, object{"Device": devices[i], "Channel": strings.Repeat("bc", 16), "Remote": remote, "Peers": peers, "Sources": sources(dir)}))
		clients[i] = connect(t, dir, mcpBin)
		text := "from " + words[i]
		w := clients[i].call("remember", object{"text": text, "project_id": "shared"}, false)
		facts[i] = Fact{w.ID, text, "shared"}
		clients[i].hits(object{"query": words[1-i]})
	}
	for pass := range 2 {
		for _, i := range []int{0, 1, 0} {
			var s struct {
				OK   bool
				Sent int
			}
			must(t, json.Unmarshal([]byte(runCLI(t, syncBin, "-dir", dirs[i], "sync")), &s))
			if !s.OK || pass == 1 && s.Sent != 0 {
				t.Fatal(s)
			}
		}
		for i, c := range clients {
			j := 1 - i
			c.hits(object{"query": words[j], "project_id": "shared"}, facts[j])
			c.hits(object{"query": words[j], "project_id": "other"})
			c.hits(object{"query": words[j]}, facts[j])
		}
	}
}

//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const poolNote = "По четвергам я хожу в бассейн"

func primaryNode(t *testing.T, dir string, enrich, collect bool) {
	t.Helper()
	put(t, dir, "memory.json", encode(t, object{"enabled": true, "automatic": true, "enrich": enrich, "collect": collect}))
}

func projectQuery(project, query string) object {
	return object{"project_id": project, "query": query}
}

func importCLI(t *testing.T, bin, dir string, data object, fail bool) {
	t.Helper()
	c := exec.Command(bin, "-dir", dir, "-import-memory")
	c.Stdin = bytes.NewReader(encode(t, data))
	out, e := c.CombinedOutput()
	if (e != nil) != fail {
		t.Fatalf("import: %v %s", e, out)
	}
}

func authoritySession(name string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(name))) }

func providerSnapshot(day string) object {
	return object{"source": "honcho", "workspace": "native-owner", "card": []string{"Мой выходной — " + day}, "artifacts": []object{
		{"kind": "summary", "id": "s01", "session_id": authoritySession("owner-dialog-v1"), "text": "Сводка: выходной пятница"},
		{"kind": "observation", "id": "o01", "session_id": authoritySession("owner-dialog-v1"), "text": "Наблюдение: выходной пятница"},
	}}
}

// The child process records exactly what crossed the optional provider boundary.
// The first failed capture simulates an unavailable provider. No network is used.
func authorityProvider(t *testing.T, dir string) {
	t.Helper()
	py, err := exec.LookPath("python3")
	must(t, err)
	script := filepath.Join(dir, "provider.py")
	put(t, dir, "provider.py", []byte(`import json,sys,pathlib
d=pathlib.Path(__file__).parent
r=json.load(sys.stdin)
with (d/'calls').open('a') as f:
    print(json.dumps(r),file=f)
if r['op']=='native_capture':
    if (d/'offline').exists():
        sys.exit(1)
    print(json.dumps(dict(source='honcho',saved=True,id='ok')))
elif r['op']=='native_export':
    print((d/'export.json').read_text())
else:
    sys.exit(2)
`))
	put(t, dir, "honcho.json", encode(t, object{"enabled": true, "automatic": true, "native": true, "command": []string{py, "-I", script}}))
	put(t, dir, "export.json", encode(t, providerSnapshot("среда")))
}

func journalFacts(t *testing.T, dir string) []Fact {
	t.Helper()
	var fs []Fact
	for _, line := range bytes.Split(read(t, dir, "outbox.jsonl"), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var f Fact
		must(t, json.Unmarshal(line, &f))
		if f.ID == "" || f.Text == "" {
			t.Fatalf("invalid journal line %s", line)
		}
		fs = append(fs, f)
	}
	return fs
}

// SPEC:authority/memory/capture
func TestAuthorityCapture(t *testing.T) {
	f := setupDialog(t)
	d := readyReplica(t)
	primaryNode(t, d, false, false)
	f.turn(d, "codex", poolNote)
	c := connect(t, d, f.bin)
	found := false
	for _, tool := range c.rpc("tools/list", object{}).Tools {
		if tool.Name == "twinctx_semantic_save" {
			found = true
		}
	}
	if !found {
		t.Fatal("save unavailable without Honcho")
	}
	projectNote := "Canary orchid"
	id := c.call("semantic_save", object{"project_id": "P", "text": projectNote}, false).ID
	c.close()
	rows := journalFacts(t, d)
	if len(rows) != 2 || rows[0].ProjectID != "owner-dialog-v1" || rows[0].Text != poolNote || rows[1] != (Fact{id, projectNote, "P"}) {
		t.Fatal(rows)
	}
	c = connect(t, d, f.bin)
	c.hits(projectQuery("owner-dialog-v1", "бассейн"), rows[0])
	c.hits(projectQuery("P", "orchid"), rows[1])
	c.hits(projectQuery("Q", "orchid"))
	if got := f.turn(d, "hermes", "Когда я хожу в бассейн?"); !strings.Contains(got, "четвергам") {
		t.Fatal(got)
	}
	primaryNode(t, d, true, false)
	authorityProvider(t, d)
	must(t, os.Chmod(filepath.Join(d, "outbox.jsonl"), 0644))
	c.call("semantic_save", object{"project_id": "P", "text": "second"}, true)
	if got := f.turn(d, "codex", friday); !strings.Contains(got, "TwinCtx red:") {
		t.Fatal("failed write not reported", got)
	}
	must(t, os.Chmod(filepath.Join(d, "outbox.jsonl"), 0600))
	f.flush(d, false)
	if _, err := os.Stat(filepath.Join(d, "calls")); !os.IsNotExist(err) || len(journalFacts(t, d)) != 2 {
		t.Fatal("failed or historical save reached provider", err)
	}
}

// Use real CLI replicas and a private bare transport with independently generated
// signing keys. Inspect the uncompressed Git objects, not the compressed files.
func authorityPair(t *testing.T) ([2]string, func(), string) {
	t.Helper()
	root := t.TempDir()
	remote := filepath.Join(root, "remote.git")
	bin := filepath.Join(root, "twinsync")
	runCLI(t, "go", "build", "-o", bin, "../twinsync")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	runCLI(t, "git", "init", "--bare", "--quiet", remote)
	dirs := [2]string{replica(t), replica(t)}
	devices := [2]string{strings.Repeat("ab", 16), strings.Repeat("cd", 16)}
	peers := map[string]string{}
	for i, d := range dirs {
		peers[devices[i]] = runCLI(t, bin, "-dir", d, "init")
	}
	key := make([]byte, 32)
	_, err := rand.Read(key)
	must(t, err)
	for i, d := range dirs {
		put(t, d, "key", key)
		put(t, d, "config.json", encode(t, object{"Device": devices[i], "Channel": strings.Repeat("bc", 16), "Remote": remote, "Peers": peers, "Sources": sources(d)}))
		primaryNode(t, d, false, false)
	}
	syncBoth := func() {
		t.Helper()
		for _, idx := range []int{0, 1, 0} {
			var s struct {
				OK        bool
				Conflicts int
			}
			must(t, json.Unmarshal([]byte(runCLI(t, bin, "-dir", dirs[idx], "sync")), &s))
			if !s.OK || s.Conflicts != 0 {
				t.Fatal(s)
			}
		}
	}
	return dirs, syncBoth, remote
}

// SPEC:authority/memory/sync
func TestAuthoritySync(t *testing.T) {
	f := setupDialog(t)
	d, syncBoth, remote := authorityPair(t)
	f.turn(d[0], "codex", poolNote)
	f.turn(d[1], "hermes", morning)
	var facts []Fact
	for i, dir := range d {
		rows := journalFacts(t, dir)
		if len(rows) != 1 || rows[0].ProjectID != "owner-dialog-v1" || rows[0].Text != []string{poolNote, morning}[i] {
			t.Fatal(rows)
		}
		facts = append(facts, rows[0])
	}
	if facts[0].ID == facts[1].ID {
		t.Fatal("ID collision")
	}
	for range 2 {
		syncBoth()
		for _, dir := range d {
			c := connect(t, dir, f.bin)
			c.hits(projectQuery("owner-dialog-v1", "бассейн"), facts[0])
			c.hits(projectQuery("owner-dialog-v1", "утром"), facts[1])
			c.hits(projectQuery("Q", "бассейн"))
			c.close()
		}
	}
	ids := strings.Fields(runCLI(t, "git", "--git-dir="+remote, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)"))
	if len(ids) == 0 {
		t.Fatal("empty transport")
	}
	for _, id := range ids {
		raw := runCLI(t, "git", "--git-dir="+remote, "cat-file", "-p", id)
		for _, v := range facts {
			if strings.Contains(raw, v.ID) || strings.Contains(raw, v.Text) {
				t.Fatal("plaintext in git", id)
			}
		}
	}
}

func foreignTurn(t *testing.T, d, q, bin string) string {
	ev := userTurn("hermes", q)
	ev["profile"] = "visitor"
	return runHook(t, d, "hermes", ev, bin)
}

// SPEC:authority/memory/enrichment
func TestAuthorityEnrichment(t *testing.T) {
	f := setupDialog(t)
	d := readyReplica(t)
	primaryNode(t, d, true, true)
	authorityProvider(t, d)
	put(t, d, "offline", nil)
	f.turn(d, "codex", "У меня пароль Chestnut")
	f.turn(d, "hermes", "Не запоминай, я люблю кофе")
	foreignTurn(t, d, poolNote, f.bin)
	if len(journalFacts(t, d)) != 0 {
		t.Fatal("blocked input in journal")
	}
	c := connect(t, d, f.bin)
	c.call("semantic_save", object{"project_id": "P", "text": "project-only"}, false)
	f.turn(d, "codex", poolNote)
	if _, err := os.Stat(filepath.Join(d, "calls")); !os.IsNotExist(err) {
		t.Fatal("provider called on request path", err)
	}
	f.flush(d, true)
	rows := journalFacts(t, d)
	if len(rows) < 2 || rows[1].Text != poolNote {
		t.Fatal(rows)
	}
	c.hits(projectQuery("owner-dialog-v1", "бассейн"), rows[1])
	must(t, os.Remove(filepath.Join(d, "offline")))
	f.flush(d, false)
	before := read(t, d, "outbox.jsonl")
	f.flush(d, false)
	if !bytes.Equal(before, read(t, d, "outbox.jsonl")) {
		t.Fatal("duplicate enrichment")
	}
	for _, v := range []struct{ p, k, s string }{{"owner-card-v1", "среда", "Мой выходной — среда"}, {"owner-archive-v1", "сводка", "Сводка: выходной пятница"}, {"owner-archive-v1", "наблюдение", "Наблюдение: выходной пятница"}} {
		hits := c.call("search", projectQuery(v.p, v.k), false).Hits
		if len(hits) != 1 || hits[0].Text != v.s || hits[0].ProjectID != v.p {
			t.Fatal(v, hits)
		}
	}
	var ids []string
	for _, line := range bytes.Split(bytes.TrimSpace(read(t, d, "calls")), []byte("\n")) {
		var req object
		must(t, json.Unmarshal(line, &req))
		if req["project_id"] != "owner-dialog-v1" || bytes.Contains(line, []byte("project-only")) || bytes.Contains(line, []byte("History82")) {
			t.Fatal(req)
		}
		switch req["op"] {
		case "native_capture":
			id, _ := req["delivery_id"].(string)
			if req["text"] != poolNote || len(id) != 64 {
				t.Fatal(req)
			}
			ids = append(ids, id)
		case "native_export":
		default:
			t.Fatal(req)
		}
	}
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatal("delivery keys", ids)
	}
}

// SPEC:authority/memory/correction
func TestAuthorityCorrection(t *testing.T) {
	f := setupDialog(t)
	d, syncBoth, _ := authorityPair(t)
	f.turn(d[0], "codex", friday)
	importCLI(t, f.bin, d[1], providerSnapshot("пятница"), false)
	syncBoth()
	for _, dir := range d {
		if got := f.turn(dir, "hermes", schedule); !strings.Contains(got, "Мой выходной — пятница") {
			t.Fatal("missing initial card", got)
		}
	}
	importCLI(t, f.bin, d[1], providerSnapshot("среда"), false)
	syncBoth()
	for i, dir := range d {
		got := f.turn(dir, []string{"codex", "hermes"}[i], schedule)
		if !strings.Contains(got, "Мой выходной — среда") || strings.Contains(got, "пятниц") || !strings.Contains(got, "недовер") {
			t.Fatal("wrong correction", got)
		}
		if v := foreignTurn(t, dir, schedule, f.bin); v != "" {
			t.Fatal("leaked to visitor", v)
		}
		c := connect(t, dir, f.bin)
		c.hits(projectQuery("owner-card-v1", "пятница"))
		c.hits(object{"query": "Сводка"})
		c.close()
	}
}

// SPEC:authority/memory/migration
func TestAuthorityMigration(t *testing.T) {
	f := setupDialog(t)
	dir := readyReplica(t)
	primaryNode(t, dir, true, false)
	authorityProvider(t, dir)
	legacy := object{"source": "honcho", "workspace": "twinctx-owner", "artifacts": []object{
		{"kind": "message", "id": "same", "text": "Maple", "session_id": authoritySession("P"), "project_id": "P"},
		{"kind": "message", "id": "same", "text": "Birch", "session_id": authoritySession("unknown")},
		{"kind": "message", "id": "old", "text": "Cedar", "session_id": authoritySession("owner-dialog-v1"), "project_id": "owner-dialog-v1"},
	}}
	importCLI(t, f.bin, dir, legacy, false)
	before := read(t, dir, "outbox.jsonl")
	importCLI(t, f.bin, dir, legacy, false)
	legacy["workspace"] = "native-check"
	importCLI(t, f.bin, dir, legacy, true)
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Fatal("repeated or foreign import")
	}
	scope := map[string]string{"Maple": "P", "Birch": "owner-archive-v1", "Cedar": "owner-archive-v1"}
	origin := map[string]string{"Maple": "P", "Birch": "unknown", "Cedar": "owner-dialog-v1"}
	c := connect(t, dir, f.bin)
	for _, line := range bytes.Split(bytes.TrimSpace(before), []byte("\n")) {
		var record object
		must(t, json.Unmarshal(line, &record))
		name, _ := record["text"].(string)
		project, ok := scope[name]
		if !ok || record["project_id"] != project || record["workspace"] != "twinctx-owner" || record["session_id"] != authoritySession(origin[name]) || record["source"] != "honcho" || record["source_id"] != map[string]string{"Maple": "same", "Birch": "same", "Cedar": "old"}[name] {
			t.Fatal("origin mismatch", record)
		}
		c.hits(projectQuery(project, name), Fact{record["id"].(string), name, project})
		if project != "P" {
			c.hits(object{"query": name})
			c.hits(projectQuery("P", name))
		}
		delete(scope, name)
	}
	if len(scope) != 0 {
		t.Fatal("missing rows", scope)
	}
	f.flush(dir, false)
	if _, e := os.Stat(filepath.Join(dir, "calls")); !os.IsNotExist(e) {
		t.Fatal("migration triggered provider call", e)
	}
}

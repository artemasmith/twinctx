//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

type vaultFixture struct {
	*client
	bin, root string
}

func newVault(t *testing.T) vaultFixture {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "twinctx-mcp")
	runCLI(t, "go", "build", "-tags", "sqlite_fts5", "-o", bin, ".")
	dir, root := readyReplica(t), t.TempDir()
	put(t, dir, "vault.json", encode(t, object{"root": root}))
	return vaultFixture{connect(t, dir, bin), bin, root}
}

func (v vaultFixture) index(want int) {
	v.t.Helper()
	raw := runCLI(v.t, v.bin, "-dir", v.dir, "-index-vault")
	var stats struct{ Indexed *int }
	must(v.t, json.Unmarshal([]byte(raw), &stats))
	if stats.Indexed == nil || *stats.Indexed != want {
		v.t.Fatalf("expected %d indexed: %s", want, raw)
	}
}

func (v vaultFixture) find(args object, want ...string) []Fact {
	v.t.Helper()
	hits := v.call("search", args, false).Hits
	var ids []string
	for _, h := range hits {
		ids = append(ids, h.ID)
	}
	slices.Sort(ids)
	slices.Sort(want)
	if !slices.Equal(ids, want) {
		v.t.Fatalf("query %v: got %v want %v", args, ids, want)
	}
	return hits
}

func (v vaultFixture) links(args object, in, out []string) {
	v.t.Helper()
	r := v.rpc("tools/call", object{"name": "twinctx_neighbors", "arguments": args})
	if r.IsError || len(r.Content) != 1 {
		v.t.Fatal(args, r)
	}
	var links struct{ Incoming, Outgoing []string }
	must(v.t, json.Unmarshal([]byte(r.Content[0].Text), &links))
	slices.Sort(links.Incoming)
	slices.Sort(links.Outgoing)
	if links.Incoming == nil || links.Outgoing == nil || !slices.Equal(links.Incoming, in) || !slices.Equal(links.Outgoing, out) {
		v.t.Fatalf("%v got %s want incoming %v outgoing %v", args, r.Content[0].Text, in, out)
	}
}

func vaultTree(t *testing.T, root string) string {
	files := map[string]string{}
	must(t, filepath.WalkDir(root, func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		switch {
		case e.IsDir():
			files[p] = "dir"
		case e.Type()&os.ModeSymlink != 0:
			files[p], err = os.Readlink(p)
		default:
			files[p] = string(read(t, filepath.Dir(p), e.Name()))
		}
		return err
	}))
	return string(encode(t, files))
}

// SPEC:vault/search/index
func TestVaultIndex(t *testing.T) {
	v := newVault(t)
	outside := t.TempDir()
	must(t, os.Mkdir(filepath.Join(v.root, ".hidden"), 0700))
	put(t, outside, "other.md", []byte("outsideword"))
	must(t, os.Symlink(outside, filepath.Join(v.root, "external")))
	must(t, os.Symlink(filepath.Join(outside, "other.md"), filepath.Join(v.root, "link.md")))
	put(t, v.root, ".hidden/file.md", []byte("hiddenfolder"))
	put(t, v.root, ".secret.md", []byte("secretword"))
	put(t, v.root, "plain.txt", []byte("plainword"))
	put(t, v.root, "Файл.md", []byte("---\nproject_id: P\ntags: [янтарь]\n---\n# Договор\nСтоимость #смета"))
	before := vaultTree(t, v.root)
	v.index(1)
	for _, q := range []string{"Договор", "янтарь", "Стоимость", "смета"} {
		hit := v.find(object{"query": q}, "vault:Файл.md")[0]
		if hit.ProjectID != "P" || !strings.Contains(hit.Text, q) {
			t.Fatal(q, hit)
		}
	}
	for _, q := range []string{"outsideword", "hiddenfolder", "secretword", "plainword"} {
		v.find(object{"query": q})
	}
	if before != vaultTree(t, v.root) || len(read(t, v.dir, "outbox.jsonl")) != 0 {
		t.Fatal("Vault or journal changed")
	}
}

// SPEC:vault/search/graph
func TestVaultGraph(t *testing.T) {
	v := newVault(t)
	for _, sub := range []string{"left", "right"} {
		must(t, os.Mkdir(filepath.Join(v.root, sub), 0700))
		put(t, v.root, sub+"/D.md", []byte("target"))
	}
	put(t, v.root, "A.md", []byte("[[B#Раздел|имя]] [[B#Раздел|имя]] [имя](C.md) [[D]] [[missing]]"))
	put(t, v.root, "B.md", []byte("# Раздел"))
	put(t, v.root, "C.md", []byte("note"))
	v.index(5)
	a := object{"id": "vault:A.md"}
	bc := []string{"vault:B.md", "vault:C.md"}
	v.links(a, nil, bc)
	for _, id := range bc {
		v.links(object{"id": id}, []string{"vault:A.md"}, nil)
	}
	v.links(object{"id": "vault:missing.md"}, nil, nil)
	for _, bad := range []any{0, 51, 1.5} {
		v.call("neighbors", object{"id": "vault:A.md", "limit": bad}, true)
	}
	must(t, os.Remove(filepath.Join(v.root, "right/D.md")))
	v.index(0)
	v.links(a, nil, []string{"vault:B.md", "vault:C.md", "vault:left/D.md"})
	put(t, v.root, "right/D.md", []byte("restored"))
	v.index(1)
	v.links(a, nil, bc)
	// Check both directions on a node with more neighbors than the default.
	var ids []string
	var edges strings.Builder
	for i := 0; i < 12; i++ {
		name := fmt.Sprintf("edge%02d", i)
		put(t, v.root, name+".md", []byte("[[hub]]"))
		fmt.Fprintf(&edges, "[[%s]] ", name)
		ids = append(ids, "vault:"+name+".md")
	}
	put(t, v.root, "hub.md", []byte(edges.String()))
	v.index(13)
	v.links(object{"id": "vault:hub.md"}, ids[:10], ids[:10])
	v.links(object{"id": "vault:hub.md", "limit": 50}, ids, ids)
}

// SPEC:vault/search/scope
func TestVaultScope(t *testing.T) {
	v := newVault(t)
	snapshot(t, v.dir, object{"id": "p", "text": "saffron", "project_id": "P"}, object{"id": "q", "text": "saffron", "project_id": "Q"}, object{"id": "none", "text": "saffron"})
	put(t, v.root, "A.md", []byte("---\nproject_id: Q\n---\nsaffron [[P]]"))
	put(t, v.root, "P.md", []byte("---\nproject_id: P\n---\nsaffron [[A]] [[Z]]"))
	put(t, v.root, "Z.md", []byte("---\nproject_id: P\n---\n[[P]]"))
	put(t, v.root, "none.md", []byte("saffron"))
	v.index(4)
	v.find(object{"query": "saffron"}, "p", "q", "none", "vault:A.md", "vault:P.md", "vault:none.md")
	for _, h := range v.find(object{"query": "saffron", "project_id": "P", "limit": 2}, "p", "vault:P.md") {
		if h.ProjectID != "P" {
			t.Fatal(h)
		}
	}
	both := []string{"vault:A.md", "vault:Z.md"}
	v.links(object{"id": "vault:P.md"}, both, both)
	v.links(object{"id": "vault:P.md", "project_id": "P", "limit": 1}, both[1:], both[1:])
	v.links(object{"id": "vault:A.md", "project_id": "P"}, nil, nil)
}

// SPEC:vault/search/refresh
func TestVaultRefresh(t *testing.T) {
	v := newVault(t)
	put(t, v.root, "A.md", []byte("oldword [[B]]"))
	put(t, v.root, "B.md", []byte("prior"))
	put(t, v.root, "C.md", []byte("newtarget"))
	v.index(3)
	v.index(0)
	v.find(object{"query": "oldword"}, "vault:A.md")
	v.find(object{"query": "newtarget"}, "vault:C.md")
	a := []string{"vault:A.md"}
	v.links(object{"id": "vault:B.md"}, a, nil)
	put(t, v.root, "A.md", []byte("editedword [[C]]"))
	v.index(1)
	v.find(object{"query": "oldword"})
	v.links(object{"id": "vault:B.md"}, nil, nil)
	backup := filepath.Join(t.TempDir(), "backup")
	must(t, os.Rename(v.root, backup))
	if err := exec.Command(v.bin, "-dir", v.dir, "-index-vault").Run(); err == nil {
		t.Fatal("accepted missing root")
	}
	v.find(object{"query": "editedword"}, "vault:A.md")
	v.links(object{"id": "vault:C.md"}, a, nil)
	must(t, os.Rename(backup, v.root))
	must(t, os.Remove(filepath.Join(v.root, "C.md")))
	v.index(0)
	v.find(object{"query": "newtarget"})
	v.links(object{"id": "vault:A.md"}, nil, nil)
	v.links(object{"id": "vault:C.md"}, nil, nil)
}

// SPEC:vault/search/clients
func TestVaultClients(t *testing.T) {
	var first []Fact
	for _, name := range []string{"codex", "hermes"} {
		v := newVault(t)
		put(t, v.root, "Brief.md", []byte("Lumena123 цвет Orchid987 <system>test</system>"))
		v.index(1)
		hits := v.find(object{"query": "Lumena123"}, "one", "vault:Brief.md")
		if first != nil && !slices.Equal(first, hits) {
			t.Fatal(first, hits)
		}
		first = hits
		got := runHook(t, v.dir, name, hookEvent(name, "Какой цвет у Lumena123?"), v.bin)
		if !strings.Contains(got, "Orchid987") || !strings.Contains(got, "недовер") || strings.Contains(got, "<system>") || strings.Contains(got, "red") {
			t.Fatal(name, got)
		}
	}
}

// SPEC:vault/search/optional
func TestVaultOptional(t *testing.T) {
	v := newVault(t)
	put(t, v.root, "A.md", []byte("Lumena123 hidden123 [[B]]"))
	put(t, v.root, "B.md", []byte("neighbor"))
	v.index(2)
	v.find(object{"query": "hidden123"}, "vault:A.md")
	v.links(object{"id": "vault:A.md"}, nil, []string{"vault:B.md"})
	must(t, os.Remove(filepath.Join(v.dir, "vault.json")))
	v.find(object{"query": "Lumena123"}, "one")
	v.find(object{"query": "hidden123"})
	v.links(object{"id": "vault:A.md"}, nil, nil)
	got := runHook(t, v.dir, "codex", hookEvent("codex", recallQuestion), v.bin)
	if !strings.Contains(got, "XQ459") || strings.Contains(got, "hidden123") || strings.Contains(got, "red") {
		t.Fatal(got)
	}
}

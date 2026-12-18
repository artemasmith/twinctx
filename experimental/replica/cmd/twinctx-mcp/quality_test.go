//go:build sqlite_fts5

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// SPEC:quality/context/vault
func TestQualityVault(t *testing.T) {
	v := newVault(t)
	put(t, v.root, "A.md", []byte("ordinary [[Private]]"))
	put(t, v.root, "Private.md", []byte("exclusion123"))
	v.index(2)
	v.links(object{"id": "vault:A.md"}, nil, []string{"vault:Private.md"})
	dirs := []string{"node_modules", "venv", "cache", "build", "dist", "target", "__pycache__"}
	for _, name := range dirs {
		d := filepath.Join(v.root, "deep", name)
		must(t, os.MkdirAll(d, 0700))
		put(t, d, "noise.md", []byte("exclusion123 [[A]]"))
	}
	put(t, v.root, ".twinctxignore", []byte("# optional\nPrivat?.md\n"))
	stats, err := indexVault(v.dir)
	must(t, err)
	if stats["previous_notes"] != 2 || stats["notes"] != 1 {
		t.Fatal(stats)
	}
	v.find(object{"query": "ordinary"}, "vault:A.md")
	v.find(object{"query": "exclusion123"})
	v.links(object{"id": "vault:A.md"}, nil, nil)
	if h := runHook(t, v.dir, "codex", hookEvent("codex", "exclusion123"), v.bin); strings.Contains(h, "exclusion123") {
		t.Fatal(h)
	}
	for _, name := range dirs {
		if string(read(t, v.root, filepath.Join("deep", name, "noise.md"))) != "exclusion123 [[A]]" {
			t.Fatal(name)
		}
	}
	must(t, os.Remove(filepath.Join(v.root, ".twinctxignore")))
	v.index(1)
	v.find(object{"query": "exclusion123"}, "vault:Private.md")
}

// SPEC:quality/context/recall
func TestQualityRecall(t *testing.T) {
	v := newVault(t)
	for _, n := range []string{"Notes.md", "Copy.md"} {
		put(t, v.root, n, []byte("---\nproject_id: P\n---\n# Решение\nхранение архива #бэкап approved"))
	}
	put(t, v.root, "Other.md", []byte("---\nproject_id: Q\n---\nхранение архива бэкап foreign"))
	put(t, v.root, "Rare.md", []byte("серебро stray"))
	v.index(4)
	ev := hookEvent("codex", "хранение архива бэкап серебро")
	ev["cwd"] = "/code/P"
	h := runHook(t, v.dir, "codex", ev, v.bin)
	if strings.Count(h, "approved") != 1 || strings.Contains(h, "stray") || strings.Contains(h, "foreign") {
		t.Fatal(h)
	}
	ev = hookEvent("codex", "серебро климат атмосфера")
	if h = runHook(t, v.dir, "codex", ev, v.bin); strings.Contains(h, "stray") {
		t.Fatal(h)
	}
}

// SPEC:quality/context/benchmark
func TestQualityBenchmark(t *testing.T) { checkQualityBenchmark(t) }

// SPEC:quality/context/history
func TestQualityHistory(t *testing.T) { checkQualityHistory(t) }

// SPEC:quality/context/health
func TestQualityHealth(t *testing.T) { checkQualityHealth(t) }

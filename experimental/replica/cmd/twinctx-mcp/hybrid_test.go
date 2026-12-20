//go:build sqlite_fts5

package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// SPEC:performance/context/hybrid
func TestPerformanceHybrid(t *testing.T) {
	dir := replica(t)
	snapshot(t, dir,
		object{"id": "first", "project_id": "alpha", "text": "договор аренды"},
		object{"id": "second", "project_id": "alpha", "text": "контракт аренды"},
		object{"id": "gone", "project_id": "alpha", "text": "контракт аренды", "valid_to": "2023-01-01"},
		object{"id": "other", "project_id": "other", "text": "контракт аренды"})
	q := object{"query": "договор аренды", "project_id": "alpha"}
	first := Fact{"first", "договор аренды", "alpha"}
	second := Fact{"second", "контракт аренды", "alpha"}
	client := connect(t, dir, "")
	client.hits(q, first)
	put(t, dir, "hybrid.json", []byte(`{"version":1,"aliases":{"договор":["контракт"]}}`))
	client.hits(q, first, second)
	client.hits(object{"query": "договор аренды", "project_id": "alpha", "as_of": "2025-01-01"}, first)
	put(t, dir, "hybrid.json", []byte("{"))
	client.hits(q, first)
	must(t, os.Remove(filepath.Join(dir, "hybrid.json")))
	client.hits(q, first)
}

func TestPrivateHybridConfig(t *testing.T) {
	dir := replica(t)
	path := filepath.Join(dir, "hybrid.json")
	const config = `{"version":1,"aliases":{"порт":["гавань","порт","гавань"],"гавань":["судно"],"юг":["южный"]}}`
	const q = "Порт юг"
	disabled := func() {
		t.Helper()
		if got := hybridQueries(dir, q); len(got) != 0 {
			t.Fatal(got)
		}
	}
	disabled()
	for _, raw := range []string{"", config + "{}", strings.Repeat(" ", 65536) + config, strings.Replace(config, "1", "2", 1), strings.Replace(config, "гавань", "OR *", 1), strings.Replace(config, "порт", "порт*", 1)} {
		put(t, dir, "hybrid.json", []byte(raw))
		disabled()
	}
	put(t, dir, "hybrid.json", []byte(config))
	if got := hybridQueries(dir, q); !reflect.DeepEqual(got, []string{"гавань юг", "порт южный"}) {
		t.Fatal(got)
	}
	must(t, os.Chmod(path, 0644))
	disabled()
	must(t, os.Chmod(path, 0600))
	other := filepath.Join(dir, "another")
	must(t, os.Link(path, other))
	disabled()
	must(t, os.Remove(path))
	must(t, os.Symlink(other, path))
	disabled()
	must(t, os.Remove(path))
	put(t, dir, "hybrid.json", []byte(`{"version":1,"aliases":{"порт":["a","b","c","d","e","f","g","h","i"]}}`))
	if n := len(hybridQueries(dir, q)); n != 8 {
		t.Fatal(n)
	}
	hash := strings.Repeat("a", 64)
	put(t, dir, "hybrid.json", []byte(`{"version":1,"aliases":{"`+hash+`":["new"]}}`))
	if len(hybridQueries(dir, hash)) != 0 {
		t.Fatal("expanded hash")
	}
}

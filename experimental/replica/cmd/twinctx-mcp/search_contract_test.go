//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// SPEC:hybrid-search/поиск-решений/перефразировка
func TestSearchContract(t *testing.T) {
	dir := searchTestDir(t)
	primaryNode(t, dir, false, false)
	const decision = "Релиз отменён из-за сбоя оплаты"
	snapshot(t, dir,
		object{"id": "synthetic-0", "project_id": "P", "text": decision},
		object{"id": "synthetic-1", "project_id": "P", "text": "Проверку оплаты перенесли на четверг"},
		object{"id": "synthetic-2", "project_id": "P", "text": "В черновике предложили ускорить релиз"},
	)
	var queries atomic.Int32
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Inputs []string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		var vectors [][]float32
		for _, input := range body.Inputs {
			switch input {
			case "query: Почему остановили выкат?":
				queries.Add(1)
				vectors = append(vectors, indexAxis(0))
			case "query: Релиз отменён", "passage: " + decision:
				vectors = append(vectors, indexAxis(0))
			default:
				vectors = append(vectors, indexAxis(1))
			}
		}
		if err := json.NewEncoder(w).Encode(vectors); err != nil {
			t.Error(err)
		}
	})
	permitSearch(t, dir, socket, "P")
	must(t, indexSearch(dir))
	c := connect(t, dir, "")
	for _, query := range []string{"Релиз отменён", "Почему остановили выкат?"} {
		for _, tool := range []string{"search", "semantic_search"} {
			result := c.call(tool, projectQuery("P", query), false)
			t.Logf("twinctx_%s query=%q hits=%s", tool, query, encode(t, result.Hits))
			count, rank := 0, 0
			for i, hit := range result.Hits {
				if hit.ID == "synthetic-0" {
					if hit.Text != decision || hit.ProjectID != "P" {
						t.Fatalf("wrong source: %+v", hit)
					}
					count++
					rank = i + 1
				}
			}
			if count != 1 || rank > 8 {
				t.Errorf("twinctx_%s query=%q: want synthetic-0 once in top 8, got count=%d rank=%d", tool, query, count, rank)
			}
		}
	}
	if queries.Load() != 2 {
		t.Fatalf("expected two paraphrase lookups, got %d", queries.Load())
	}
}

// SPEC:unified/совместимость-общего-поиска/ответ-поиска
// SPEC:authority/совместимость-проектной-памяти/чтение-проекта
func TestSearchContractResponse(t *testing.T) {
	dir := searchTestDir(t)
	primaryNode(t, dir, false, false)
	const current = "маршрут утверждён"
	snapshot(t, dir,
		object{"id": "current", "text": current, "project_id": "P"},
		object{"id": "peer", "text": "маршрут другой", "project_id": "Q"},
		object{"id": "old", "text": "порог три", "project_id": "P", "valid_from": "2024-01-01"},
		object{"id": "new", "text": "порог пять", "project_id": "P", "valid_from": "2024-02-01", "supersedes": "old"},
		object{"id": "x", "text": "дубль один", "project_id": "P"},
		object{"id": "x", "text": "дубль два", "project_id": "P"},
	)
	var requests atomic.Int32
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var body struct{ Inputs []string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		var vectors [][]float32
		for _, input := range body.Inputs {
			switch input {
			case "query: маршрут", "query: направление", "passage: " + current:
				vectors = append(vectors, indexAxis(0))
			case "passage: порог пять":
				vectors = append(vectors, indexAxis(1))
			default:
				t.Errorf("unexpected input %q", input)
			}
		}
		if err := json.NewEncoder(w).Encode(vectors); err != nil {
			t.Error(err)
		}
	})
	permitSearch(t, dir, socket, "P")
	must(t, indexSearch(dir))
	const historic = "маршрут обсуждали"
	digest := archiveDigest([]byte(historic))
	db, err := openFreshIndex(dir)
	must(t, err)
	tx, err := db.Begin()
	must(t, err)
	must(t, replaceArchive(tx, "fixture", func(emit func(archiveDocument) error) error {
		return emit(archiveDocument{Hash: digest, Text: historic, Projects: []string{"P"}})
	}))
	must(t, tx.Commit())
	must(t, db.Close())
	c := connect(t, dir, "")
	call := func(tool string, args object) object {
		t.Helper()
		r := c.rpc("tools/call", object{"name": tool, "arguments": args})
		if r.IsError || len(r.Content) != 1 {
			t.Fatal(r)
		}
		var data object
		must(t, json.Unmarshal([]byte(r.Content[0].Text), &data))
		return data
	}
	r := call("twinctx_search", object{"query": "маршрут", "project_id": "P", "limit": 2})
	list := r["hits"].([]any)
	if r["status"] != "verified" || r["archive_texts"] != float64(1) || len(list) != 2 || r["sync"] == nil || r["quality"] == nil {
		t.Fatal(r)
	}
	a, b := list[0].(object), list[1].(object)
	if a["id"] != "current" || a["project_id"] != "P" || a["source"] != "memory" || a["historical"] != false || a["text"] != current || b["historical"] != true || b["sha256"] != digest || b["source"] != "contextos_archive" || b["project_id"] != "P" {
		t.Fatal(r)
	}
	c.policyHits(projectQuery("P", "направление"), "source_found", Fact{"current", current, "P"})
	before := requests.Load()
	c.policyHits(object{"query": "порог", "project_id": "P", "as_of": "2024-02-01"}, "verified", Fact{"new", "порог пять", "P"})
	c.policyHits(object{"query": "дубль", "project_id": "P", "as_of": "2024-02-01"}, "ambiguous")
	card := call("twinctx_search", projectQuery("P", digest))
	if rows := card["hits"].([]any); len(rows) != 1 || rows[0].(object)["sha256"] != digest {
		t.Fatal(card)
	}
	c.call("semantic_search", object{"query": "маршрут"}, true)
	if requests.Load() != before {
		t.Fatal("dated, digest or invalid request reached provider")
	}
	for _, offline := range []bool{false, true} {
		if offline {
			must(t, os.Remove(filepath.Join(dir, "search.json")))
		}
		h := call("twinctx_semantic_search", projectQuery("P", "маршрут"))
		rows := h["hits"].([]any)
		if h["source"] != "twinctx" || len(rows) != 1 || rows[0].(object)["id"] != "current" || rows[0].(object)["text"] != current || rows[0].(object)["project_id"] != "P" {
			t.Fatal(h)
		}
		if requests.Load() != before+1 {
			t.Fatalf("unexpected request count, offline=%t", offline)
		}
	}
}

// SPEC:hybrid-search/качество/сравнение-выдачи
func TestSearchContractSharedHeading(t *testing.T) {
	dir := searchTestDir(t)
	primaryNode(t, dir, false, false)
	snapshot(t, dir,
		object{"id": "a", "project_id": "P", "text": "Северный порт. График рейсов"},
		object{"id": "b", "project_id": "P", "text": "Северный порт. Смета ремонта"},
		object{"id": "c", "project_id": "P", "text": "Северный порт. Подрядчик утверждён"})
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Inputs []string }
		json.NewDecoder(r.Body).Decode(&body)
		var vectors [][]float32
		for range body.Inputs {
			vectors = append(vectors, indexAxis(0))
		}
		json.NewEncoder(w).Encode(vectors)
	})
	permitSearch(t, dir, socket, "P")
	must(t, indexSearch(dir))
	c := connect(t, dir, "")
	for _, tool := range []string{"search", "semantic_search"} {
		if got := c.call(tool, projectQuery("P", "Северный порт освещение"), false); len(got.Hits) != 0 {
			t.Errorf("%s: unrelated hits %v", tool, got.Hits)
		}
		if got := c.call(tool, projectQuery("P", "Северный порт цена ремонта"), false); len(got.Hits) != 1 || got.Hits[0].ID != "b" {
			t.Errorf("%s: wrong topic %v", tool, got.Hits)
		}
	}
}

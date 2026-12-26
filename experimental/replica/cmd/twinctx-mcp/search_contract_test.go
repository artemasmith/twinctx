//go:build sqlite_fts5

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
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

// The relay records each real response before forwarding its bytes unchanged.
// Only the supplied Unix socket can be dialled. No TCP, proxy or redirects.
type liveEmbedding struct {
	Inputs  []string
	Digest  string
	vectors [][]float32
}

type liveSearch struct {
	t        *testing.T
	dir, bin string
	calls    chan liveEmbedding
	trace    []any
}

func newLiveSearch(t *testing.T) *liveSearch {
	t.Helper()
	if os.Getenv("TWINCTX_SEARCH_LIVE") != "1" {
		t.Skip("requires an approved TwinCTX TEI tunnel")
	}
	s := &liveSearch{t: t, dir: searchTestDir(t), bin: maintenanceBin(t), calls: make(chan liveEmbedding, 32)}
	primaryNode(t, s.dir, false, false)
	permitSearch(t, s.dir, os.Getenv("TWINCTX_SEARCH_SOCKET"), "P")
	cfg, err := loadSearchConfig(s.dir)
	must(t, err)
	tr := &http.Transport{DisableKeepAlives: true, DisableCompression: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
		if err != nil {
			return nil, err
		}
		if now, e := os.Lstat(cfg.Socket); e != nil || !os.SameFile(now, cfg.endpoint) {
			conn.Close()
			return nil, errSearchPermission
		}
		return conn, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	info, err := http.NewRequestWithContext(ctx, "GET", "http://localhost/info", nil)
	must(t, err)
	res, err := tr.RoundTrip(info)
	must(t, err)
	defer res.Body.Close()
	var meta struct {
		Model string `json:"model_id"`
	}
	must(t, json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&meta))
	if res.StatusCode != 200 || meta.Model == "" {
		t.Fatal("TEI info unavailable")
	}
	s.trace = append(s.trace, object{"tei_model_id": meta.Model, "index_format": vectorFormat, "dimension": searchVectorDim})
	relay := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		raw, e := io.ReadAll(io.LimitReader(r.Body, 65536))
		var req struct {
			Inputs              []string
			Normalize, Truncate bool
		}
		if e != nil || r.Method != "POST" || r.URL.Path != "/embed" || json.Unmarshal(raw, &req) != nil || len(req.Inputs) == 0 || !req.Normalize || !req.Truncate {
			t.Error("invalid embedding request")
			http.Error(w, "request", 400)
			return
		}
		post, e := http.NewRequestWithContext(r.Context(), "POST", "http://localhost/embed", bytes.NewReader(raw))
		if e != nil {
			t.Error(e)
			return
		}
		post.Header.Set("Content-Type", "application/json")
		resp, e := tr.RoundTrip(post)
		if e != nil {
			t.Error("TEI unavailable")
			return
		}
		defer resp.Body.Close()
		body, e := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		vectors, decodeErr := decodeSearchVectors(body, len(req.Inputs))
		if e != nil || decodeErr != nil || resp.StatusCode != 200 {
			t.Error("invalid TEI response")
			return
		}
		s.calls <- liveEmbedding{req.Inputs, fmt.Sprintf("%x", sha256.Sum256(body)), vectors}
		_, _ = w.Write(body)
	})
	permitSearch(t, s.dir, relay, "P")
	return s
}

func (s *liveSearch) expect(inputs ...string) [][]float32 {
	s.t.Helper()
	select {
	case call := <-s.calls:
		slices.Sort(call.Inputs)
		slices.Sort(inputs)
		if !slices.Equal(inputs, call.Inputs) {
			s.t.Fatalf("TEI got %q, want %q", call.Inputs, inputs)
		}
		s.trace = append(s.trace, call)
		return call.vectors
	default:
		if len(inputs) > 0 {
			s.t.Fatalf("missing TEI call for %q", inputs)
		}
		return nil
	}
}

func (s *liveSearch) query(c *client, tool string, args object, invalid bool) object {
	s.t.Helper()
	reply := c.rpc("tools/call", object{"name": "twinctx_" + tool, "arguments": args})
	if reply.IsError != invalid || len(reply.Content) != 1 {
		s.t.Fatal(reply)
	}
	var data object
	must(s.t, json.Unmarshal([]byte(reply.Content[0].Text), &data))
	s.trace = append(s.trace, object{"tool": tool, "args": args, "result": data})
	return data
}

func (s *liveSearch) record(id string) {
	s.t.Helper()
	s.expect()
	recordSearchResult(s.t, id, "live", s.trace)
}

func recordSearchResult(t *testing.T, id, execution string, evidence any) {
	t.Helper()
	if t.Failed() {
		return
	}
	const path = ".mshift/evidence/twin-hybrid-search"
	root := filepath.Join("..", "..", "..", "..", path)
	must(t, os.MkdirAll(root, 0700))
	f, err := os.CreateTemp(root, filepath.Base(t.Name())+"-*.json")
	must(t, err)
	must(t, json.NewEncoder(f).Encode(object{"scenario": id, "trace": evidence}))
	must(t, f.Close())
	fmt.Printf("\nMSHIFT_PRODUCT_RESULT:%s\n", encode(t, object{"scenario": id, "execution": execution, "status": "PASS", "evidence": []string{filepath.Join(path, filepath.Base(f.Name()))}}))
}

// SPEC:hybrid-search/поиск-решений/перефразировка
// SPEC:unified/совместимость-общего-поиска/ответ-поиска
// SPEC:authority/совместимость-проектной-памяти/чтение-проекта
func TestSearchContractLive(t *testing.T) {
	s := newLiveSearch(t)
	const decision = "Релиз отменён из-за сбоя оплаты"
	const question = "Почему остановили выкат?"
	const history = "Заказ отменён"
	const payment = "Проверку оплаты перенесли на четверг"
	const draft = "В черновике предложили ускорить релиз"
	current := object{"id": "synthetic-0", "project_id": "P", "text": decision}
	peer := object{"id": "peer", "project_id": "Q", "text": "Поезд отменён"}
	snapshot(t, s.dir, current, peer,
		object{"id": "payment", "project_id": "P", "text": payment},
		object{"id": "draft", "project_id": "P", "text": draft},
		object{"id": "old", "project_id": "P", "text": "порог три", "valid_from": "2024-01-01"},
		object{"id": "new", "project_id": "P", "text": "порог пять", "valid_from": "2024-02-01", "supersedes": "old"},
		object{"id": "x", "project_id": "P", "text": "дубль один"},
		object{"id": "x", "project_id": "P", "text": "дубль два"})
	runCLI(t, s.bin, "-dir", s.dir, "-index-search")
	s.expect("passage: "+decision, "passage: "+payment, "passage: "+draft, "passage: порог пять")
	digest := archiveDigest([]byte(history))
	db, err := openFreshIndex(s.dir)
	must(t, err)
	tx, err := db.Begin()
	must(t, err)
	must(t, replaceArchive(tx, "fixture", func(emit func(archiveDocument) error) error {
		return emit(archiveDocument{Hash: digest, Text: history, Projects: []string{"P"}})
	}))
	must(t, tx.Commit())
	must(t, db.Close())
	c := connect(t, s.dir, s.bin)
	for _, tool := range []string{"search", "semantic_search"} {
		r := s.query(c, tool, projectQuery("P", question), false)
		v := s.expect("query: " + question)[0]
		items, e := vectorCandidates(context.Background(), s.dir, "P", v)
		must(t, e)
		s.trace = append(s.trace, object{"tool": tool, "candidates": items})
		if !slices.ContainsFunc(items, func(x vectorCandidate) bool {
			return x.ID == "synthetic-0" && x.TextHash == archiveDigest([]byte(decision)) && x.Score >= minSearchCosine
		}) {
			t.Fatalf("missing decision candidate: %+v", items)
		}
		if tool == "search" && r["status"] != "source_found" {
			t.Fatal(r)
		}
		count := 0
		for i, row := range r["hits"].([]any) {
			hit := row.(object)
			if hit["id"] == "synthetic-0" {
				count++
				if i >= 8 || hit["text"] != decision || hit["project_id"] != "P" {
					t.Fatal(r)
				}
			}
		}
		if count != 1 {
			t.Fatal(r)
		}
	}
	card := s.query(c, "search", projectQuery("P", digest), false)["hits"].([]any)
	if len(card) != 1 || card[0].(object)["sha256"] != digest || card[0].(object)["text"] != history {
		t.Fatal(card)
	}
	s.record("hybrid-search/поиск-решений/перефразировка")
	r := s.query(c, "search", object{"query": "отменён", "project_id": "P", "limit": 2}, false)
	s.expect("query: отменён")
	list := r["hits"].([]any)
	if len(list) != 2 || r["status"] != "verified" || r["archive_texts"] != float64(1) || r["quality"] == nil || r["sync"] == nil {
		t.Fatal(r)
	}
	a, b := list[0].(object), list[1].(object)
	if a["id"] != "synthetic-0" || a["source"] != "memory" || a["text"] != decision || a["project_id"] != "P" || a["historical"] != false || b["id"] != "archive:"+digest || b["source"] != "contextos_archive" || b["project_id"] != "P" || b["text"] != history || b["historical"] != true || b["sha256"] != digest {
		t.Fatal(r)
	}
	dated := func(q string) object {
		return s.query(c, "search", object{"query": q, "project_id": "P", "as_of": "2024-02-01"}, false)
	}
	version := dated("порог")
	rows := version["hits"].([]any)
	if version["status"] != "verified" || len(rows) != 1 || rows[0].(object)["id"] != "new" || rows[0].(object)["project_id"] != "P" || rows[0].(object)["text"] != "порог пять" || version["archive_texts"] != nil {
		t.Fatal(version)
	}
	if conflict := dated("дубль"); conflict["status"] != "ambiguous" || len(conflict["hits"].([]any)) != 0 {
		t.Fatal(conflict)
	}
	s.record("unified/совместимость-общего-поиска/ответ-поиска")
	c.close()
	// The archive above belongs only to the unified scenario. Replacing
	// its snapshot without an archive triggers the source-loss guard.
	s = newLiveSearch(t)
	snapshot(t, s.dir, current, peer)
	runCLI(t, s.bin, "-dir", s.dir, "-index-search")
	s.expect("passage: " + decision)
	c = connect(t, s.dir, s.bin)
	for _, online := range []bool{true, false} {
		if !online {
			must(t, os.Remove(filepath.Join(s.dir, "search.json")))
		}
		data := s.query(c, "semantic_search", projectQuery("P", "отменён"), false)
		if online {
			s.expect("query: отменён")
		}
		hits := data["hits"].([]any)
		if data["source"] != "twinctx" || len(hits) != 1 || !bytes.Equal(encode(t, hits[0]), encode(t, current)) {
			t.Fatal(data)
		}
		if bad := s.query(c, "semantic_search", object{"query": "отменён"}, true); bad["error"] == nil {
			t.Fatal(bad)
		}
		s.expect()
	}
	s.record("authority/совместимость-проектной-памяти/чтение-проекта")
}

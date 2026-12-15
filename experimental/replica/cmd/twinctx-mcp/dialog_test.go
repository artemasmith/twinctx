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
	"unicode/utf8"
)

type dialogFixture struct {
	t                          *testing.T
	bin                        string
	server                     *httptest.Server
	mu                         sync.Mutex
	texts                      []string
	calls, queries, insertions atomic.Int32
	offline, loseAck, slow     atomic.Bool
}

func setupDialog(t *testing.T) *dialogFixture {
	f := &dialogFixture{t: t, bin: filepath.Join(t.TempDir(), "twinctx-mcp")}
	runCLI(t, "go", "build", "-tags", "sqlite_fts5", "-o", f.bin, ".")
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}
func (f *dialogFixture) serve(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	if f.offline.Load() {
		http.Error(w, "down", 503)
		return
	}
	var body struct {
		ID, Query string
		Messages  []struct {
			Content  string
			Metadata map[string]string
		}
		Filters struct {
			Session  string `json:"session_id"`
			Metadata map[string]string
		}
		Input []string
	}
	if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&body) != nil {
		f.t.Error("invalid request")
		w.WriteHeader(400)
		return
	}
	enc := json.NewEncoder(w)
	base := "/v3/workspaces/twinctx"
	session := fmt.Sprintf("%x", sha256.Sum256([]byte("owner-dialog-v1")))
	path := base + "/sessions/" + session + "/messages"
	if r.URL.Path == "/v1/embeddings" {
		if len(body.Input) < 2 || r.Header.Get("Authorization") != "" {
			f.t.Error("invalid embedding call")
			w.WriteHeader(400)
			return
		}
		var rows []object
		for i, s := range body.Input {
			if strings.Contains(s, "Foreign57") {
				f.t.Error("other project reached reranker")
			}
			v := []float64{1, 0}
			switch {
			case strings.Contains(s, "напиток"):
				v = []float64{0, -1}
			case strings.Contains(s, "отчёт") || strings.Contains(s, "Table84"):
				v = []float64{0, 1}
			case strings.Contains(s, "Weak31"):
				v = []float64{0.82, 0.5724}
			}
			rows = append(rows, object{"index": i, "embedding": v})
		}
		enc.Encode(object{"data": rows})
		return
	}
	if r.Header.Get("Authorization") != "Bearer fake" {
		w.WriteHeader(401)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	row := func(i int, s string) object { return object{"id": fmt.Sprint(i), "session_id": session, "content": s} }
	digest := func(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }
	switch r.URL.Path {
	case base + "/sessions":
		if body.ID != session {
			f.t.Error("wrong project")
		}
		enc.Encode(object{"id": session})
	case path + "/list":
		items := []object{}
		for i, s := range f.texts {
			if digest(s) == body.Filters.Metadata["dialog_sha"] {
				items = append(items, row(i, s))
			}
		}
		enc.Encode(object{"items": items})
	case path:
		if len(body.Messages) != 1 {
			f.t.Error("expected one message")
			w.WriteHeader(400)
			return
		}
		msg := body.Messages[0]
		if msg.Metadata["dialog_sha"] != digest(msg.Content) {
			f.t.Error("missing digest")
		}
		f.insertions.Add(1)
		f.texts = append(f.texts, msg.Content)
		if f.loseAck.Swap(false) {
			http.Error(w, "lost receipt", 502)
			return
		}
		enc.Encode([]object{row(len(f.texts)-1, msg.Content)})
	case base + "/search":
		f.queries.Add(1)
		if f.slow.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
			}
			return
		}
		if body.Filters.Session != session || body.Query == "" {
			f.t.Error("search scope")
		}
		hits := []object{{"id": "foreign", "session_id": "another", "content": "Foreign57"}, row(-1, "Weak31")}
		for i, s := range f.texts {
			hits = append(hits, row(i, s))
		}
		enc.Encode(hits)
	default:
		f.t.Error(r.URL.Path)
		w.WriteHeader(404)
	}
}

func (f *dialogFixture) node() (string, object) {
	t := f.t
	d := readyReplica(t)
	py, e := exec.LookPath("python3")
	must(t, e)
	script, e := filepath.Abs("../../honcho.py")
	must(t, e)
	put(t, d, "conf.json", encode(t, object{"url": f.server.URL, "workspace": "twinctx", "token": "fake", "embedding_url": f.server.URL + "/v1/embeddings"}))
	cfg := object{"enabled": true, "automatic": true, "command": []string{py, "-I", script, filepath.Join(d, "conf.json")}}
	put(t, d, "honcho.json", encode(t, cfg))
	return d, cfg
}
func (f *dialogFixture) flush(d string, fail bool) {
	f.t.Helper()
	out, err := exec.Command(f.bin, "-dir", d, "-flush-dialog").CombinedOutput()
	if fail != (err != nil) {
		f.t.Fatalf("flush %v %s", err, out)
	}
}
func userTurn(client, q string) object {
	ev := hookEvent(client, q)
	ev["session_id"] = "session-" + client
	ev["history"] = []string{"Я предпочитаю History82"}
	ev["assistant"] = "Мы решили Assistant42"
	return ev
}
func (f *dialogFixture) turn(d, client, q string) string {
	return runHook(f.t, d, client, userTurn(client, q), f.bin)
}
func (f *dialogFixture) saved(want ...string) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	got := slices.Clone(f.texts)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		f.t.Fatalf("saved %q, expected %q", got, want)
	}
}

// SPEC:dialog/memory/capture
func TestDialogCapture(t *testing.T) {
	f := setupDialog(t)
	d, _ := f.node()
	base := "Я предпочитаю "
	edge := base + strings.Repeat("я", 400-utf8.RuneCountInString(base))
	facts := []string{edge, "Мы решили использовать проект Q для макета Lumena123.", "Всегда присылай итоги утром."}
	for _, s := range facts {
		for range 2 {
			f.turn(d, "codex", s)
		}
	}
	f.turn(d, "codex", edge+"я")
	f.turn(d, "codex", "Я предпочитаю выезжать рано?")
	f.flush(d, false)
	f.saved(facts...)
	f.turn(d, "codex", facts[0])
	f.flush(d, false)
	f.saved(facts...)
}

// SPEC:dialog/memory/recall
func TestDialogRecall(t *testing.T) {
	f := setupDialog(t)
	mac, _ := f.node()
	twin, _ := f.node()
	f.turn(mac, "codex", "Я предпочитаю ночной поезд Rail72.")
	f.flush(mac, false)
	check := func(got, want, other string) {
		t.Helper()
		if !strings.Contains(got, want) || !strings.Contains(got, "недовер") || utf8.RuneCountInString(got) > 1800 {
			t.Fatal(got)
		}
		for _, bad := range []string{"Foreign57", "Weak31", other} {
			if strings.Contains(got, bad) {
				t.Fatal(got)
			}
		}
	}
	check(f.turn(twin, "hermes", "Как лучше добраться домой?"), "Rail72", "Table84")
	f.turn(twin, "hermes", "Мы решили оформлять сводки по шаблону Table84.")
	f.flush(twin, false)
	check(f.turn(mac, "codex", "Как составить отчёт?"), "Table84", "Rail72")
	before := f.queries.Load()
	if got := f.turn(mac, "codex", "Какой напиток заказать?"); got != "" || f.queries.Load() == before {
		t.Fatal("unrelated", got)
	}
}

// SPEC:dialog/memory/privacy
func TestDialogPrivacy(t *testing.T) {
	f := setupDialog(t)
	d, _ := f.node()
	for _, s := range []string{"Я предпочитаю пароль Zulu42", "Мы решили не запоминай этот текст", "Какой пароль для входа?", "/status"} {
		f.turn(d, "codex", s)
	}
	for _, s := range []string{"Я предпочитаю макет Lumena123.", "Как выбрать макет Lumena123?"} {
		for _, key := range []string{"profile", "group", "task"} {
			ev := userTurn("hermes", s)
			x := ev["extra"].(object)
			switch key {
			case "profile":
				ev["profile"] = "other"
			case "group":
				x["platform"] = "telegram"
				x["sender_id"] = "42"
				put(t, d, "recall-owner", []byte("42"))
				t.Setenv("HERMES_SESSION_CHAT_ID", "-100")
			case "task":
				x["kanban_task_id"] = "task"
			}
			if got := runHook(t, d, "hermes", ev, f.bin); got != "" {
				t.Fatal(got)
			}
		}
		ev := userTurn("codex", s)
		ev["hook_event_name"] = "Stop"
		runHook(t, d, "codex", ev, f.bin)
		runHook(t, d, "codex", hookEvent("codex", s), f.bin)
	}
	f.flush(d, false)
	if n := f.calls.Load(); n != 0 {
		t.Fatal(n)
	}
}

// SPEC:dialog/memory/offline
func TestDialogOffline(t *testing.T) {
	f := setupDialog(t)
	d, _ := f.node()
	note := "Я предпочитаю утреннюю доставку."
	f.offline.Store(true)
	f.turn(d, "codex", note)
	f.flush(d, true)
	f.saved()
	f.offline.Store(false)
	f.slow.Store(true)
	start := time.Now()
	got := f.turn(d, "hermes", recallQuestion)
	if elapsed := time.Since(start); elapsed > 2600*time.Millisecond || !strings.Contains(got, "XQ459") || f.queries.Load() != 1 {
		t.Fatal(elapsed, got)
	}
	f.loseAck.Store(true)
	f.flush(d, true)
	f.saved(note)
	n := f.calls.Load()
	a := exec.Command(f.bin, "-dir", d, "-flush-dialog")
	must(t, a.Start())
	f.flush(d, false)
	must(t, a.Wait())
	if f.calls.Load() != n+2 || f.insertions.Load() != 1 {
		t.Fatal("duplicate or missing recovery", f.calls.Load()-n)
	}
	n = f.calls.Load()
	f.flush(d, false)
	if f.calls.Load() != n {
		t.Fatal("replayed confirmed record")
	}
	f.saved(note)
}

// SPEC:dialog/memory/optional
func TestDialogOptional(t *testing.T) {
	f := setupDialog(t)
	d, cfg := f.node()
	note := "Я предпочитаю большие окна."
	f.turn(d, "hermes", note)
	file := filepath.Join(d, "honcho.json")
	for _, mode := range []string{"missing", "open", "disabled", "manual"} {
		c := object{"enabled": mode != "disabled", "automatic": mode != "manual", "command": cfg["command"]}
		put(t, d, "honcho.json", encode(t, c))
		must(t, os.Chmod(file, 0600))
		if mode == "missing" {
			must(t, os.Remove(file))
		}
		if mode == "open" {
			must(t, os.Chmod(file, 0644))
		}
		f.turn(d, "codex", "Мы решили оставить "+mode)
		if got := f.turn(d, "codex", recallQuestion); !strings.Contains(got, "XQ459") {
			t.Fatal(got)
		}
		f.flush(d, false)
		if f.calls.Load() != 0 {
			t.Fatal(mode)
		}
	}
	cli := connect(t, d, f.bin)
	found := false
	for _, tool := range cli.rpc("tools/list", object{}).Tools {
		if tool.Name == "twinctx_semantic_search" {
			found = true
		}
	}
	if !found {
		t.Fatal("explicit search missing")
	}
	put(t, d, "honcho.json", encode(t, cfg))
	f.flush(d, false)
	f.saved(note)
}

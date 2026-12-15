//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	friday   = "С марта по пятницам у меня выходной"
	morning  = "Я предпочитаю встречи утром"
	schedule = "Какой у меня выходной?"
)

type nativeMessage struct {
	Peer     string `json:"peer_id"`
	Content  string
	Metadata map[string]string
}

type nativeFixture struct {
	*dialogFixture                  // original endpoint remains independent
	api                             *httptest.Server
	mu                              sync.Mutex
	messages                        []nativeMessage
	card                            []string
	reads, lookups, statuses, calls atomic.Int32
}

func setupNative(t *testing.T) *nativeFixture {
	f := &nativeFixture{dialogFixture: setupDialog(t)}
	f.api = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.api.Close)
	return f
}

func (f *nativeFixture) node() (string, object) {
	d, cfg := f.dialogFixture.node()
	cfg["native"] = true
	put(f.t, d, "honcho.json", encode(f.t, cfg))
	put(f.t, d, "conf.json", encode(f.t, object{
		"url": f.server.URL, "workspace": "twinctx", "token": "fake",
		"embedding_url": f.server.URL + "/v1/embeddings",
		"native":        object{"url": f.api.URL, "workspace": "private", "token": "only-native"},
	}))
	return d, cfg
}

func (f *nativeFixture) handle(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	if r.Header.Get("Authorization") != "Bearer only-native" {
		f.t.Error("wrong native credential")
		w.WriteHeader(401)
		return
	}
	if f.offline.Load() {
		w.WriteHeader(503)
		return
	}
	base := "/v3/workspaces/private"
	session := fmt.Sprintf("%x", sha256.Sum256([]byte("owner-dialog-v1")))
	path := base + "/sessions/" + session + "/messages"
	enc := json.NewEncoder(w)
	if r.Method == "GET" && r.URL.Path == base+"/queue/status" {
		f.statuses.Add(1)
		enc.Encode(object{"failed_work_units": 2, "total_work_units": 6, "completed_work_units": 4, "pending_work_units": 0, "in_progress_work_units": 0})
		return
	}
	if r.Method == "GET" && r.URL.Path == base+"/peers/owner/card" {
		f.reads.Add(1)
		if f.slow.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
			}
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		enc.Encode(object{"peer_card": f.card})
		return
	}
	var body struct {
		ID       string
		Messages []nativeMessage
		Filters  struct{ Metadata map[string]string }
	}
	if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&body) != nil {
		f.t.Error("unexpected call", r.Method, r.URL.Path)
		w.WriteHeader(400)
		return
	}
	row := func(i int, m nativeMessage) object {
		return object{"id": fmt.Sprint(i), "content": m.Content, "session_id": session, "metadata": m.Metadata}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.URL.Path {
	case base + "/sessions":
		if body.ID != session {
			f.t.Error("wrong dialog session")
		}
		enc.Encode(object{"id": session})
	case path + "/list":
		f.lookups.Add(1)
		items := []object{}
		for i, m := range f.messages {
			if body.Filters.Metadata["dialog_sha"] == m.Metadata["dialog_sha"] {
				items = append(items, row(i, m))
			}
		}
		enc.Encode(object{"items": items})
	case path:
		if len(body.Messages) != 1 {
			f.t.Error("unexpected batch")
			w.WriteHeader(400)
			return
		}
		m := body.Messages[0]
		if id, e := hex.DecodeString(m.Metadata["dialog_sha"]); e != nil || len(id) != sha256.Size || m.Peer != "owner" {
			f.t.Error("invalid delivery", m)
		}
		f.messages = append(f.messages, m)
		if f.loseAck.Swap(false) {
			w.WriteHeader(502)
			return
		}
		enc.Encode([]object{row(len(f.messages)-1, m)})
	default:
		f.t.Error("unexpected endpoint", r.URL.Path)
		w.WriteHeader(404)
	}
}

func (f *nativeFixture) setCard(entries ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.card = entries
}

func (f *nativeFixture) check(want ...string) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	var got []string
	for _, m := range f.messages {
		got = append(got, m.Content)
	}
	if !slices.Equal(got, want) {
		f.t.Fatalf("received %q, want %q", got, want)
	}
}

func adapter(cfg object, req object) ([]byte, error) {
	argv := cfg["command"].([]string)
	cmd := exec.Command(argv[0], argv[1:]...)
	data, _ := json.Marshal(req)
	cmd.Stdin = bytes.NewReader(data)
	return cmd.Output()
}

// SPEC:native/memory/capture
func TestNativeCapture(t *testing.T) {
	f := setupNative(t)
	d, _ := f.node()
	f.turn(d, "codex", friday)
	f.loseAck.Store(true)
	f.flush(d, true)
	f.check(friday)
	f.flush(d, false)
	if f.lookups.Load() != 2 {
		t.Fatal("unacknowledged delivery was not retried")
	}
	f.turn(d, "hermes", morning)
	f.flush(d, false)
	f.turn(d, "codex", schedule)
	f.flush(d, false)
	f.check(friday, morning)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.messages[0].Metadata["priority"] != "normal" || f.messages[1].Metadata["priority"] != "high" || f.reads.Load() != 1 {
		t.Fatal(f.messages, f.reads.Load())
	}
}

// SPEC:native/memory/isolation
func TestNativeIsolation(t *testing.T) {
	f := setupNative(t)
	d, cfg := f.node()
	cfg["native"] = false
	put(t, d, "honcho.json", encode(t, cfg))
	f.turn(d, "codex", "Я предпочитаю старый вариант.")
	cfg["native"] = true
	put(t, d, "honcho.json", encode(t, cfg))
	for _, q := range []string{"Я предпочитаю пароль Zulu42", "Не запоминай мои предпочтения", "/status", morning + strings.Repeat("я", 400)} {
		f.turn(d, "codex", q)
	}
	for _, q := range []string{friday, schedule} {
		runHook(t, d, "codex", hookEvent("codex", q), f.bin)
		ev := userTurn("hermes", q)
		ev["profile"] = "other"
		if got := runHook(t, d, "hermes", ev, f.bin); got != "" {
			t.Fatal(got)
		}
		ev = userTurn("hermes", q)
		ev["extra"].(object)["kanban_task_id"] = "task"
		runHook(t, d, "hermes", ev, f.bin)
	}
	f.flush(d, false)
	if f.calls.Load() != 0 || f.dialogFixture.calls.Load() != 0 {
		t.Fatal("private input or legacy queue leaked")
	}
	f.turn(d, "hermes", friday)
	f.flush(d, false)
	f.check(friday)
	before := f.calls.Load()
	for _, project := range []string{"other", "owner-dialog-v1"} {
		if project == "owner-dialog-v1" {
			put(t, d, "conf.json", encode(t, object{"url": f.server.URL, "workspace": "twinctx", "token": "fake", "embedding_url": f.server.URL + "/v1/embeddings"}))
		}
		for _, op := range []string{"native_capture", "native_recall"} {
			if out, e := adapter(cfg, object{"op": op, "project_id": project, "query": schedule, "text": friday, "delivery_id": strings.Repeat("a", 64), "priority": "normal"}); e == nil {
				t.Fatal("unsafe route accepted", string(out))
			}
		}
	}
	if f.calls.Load() != before || f.dialogFixture.calls.Load() != 0 {
		t.Fatal("request escaped isolation")
	}
}

// SPEC:native/memory/synthesis
// These are boundary checks. Derivation, summaries and Dream require the live server.
func TestNativeSynthesis(t *testing.T) {
	f := setupNative(t)
	d, cfg := f.node()
	notes := []string{friday, morning, "По вечерам я гуляю с собакой", "У меня дома растёт лимон"}
	for _, s := range notes {
		f.turn(d, "codex", s)
		f.flush(d, false)
	}
	f.check(notes...)
	if got := f.turn(d, "hermes", schedule); got != "" {
		t.Fatal("raw message before synthesis", got)
	}
	before := f.calls.Load()
	out, e := adapter(cfg, object{"op": "native_status", "project_id": "owner-dialog-v1"})
	must(t, e)
	var status struct {
		Queue struct {
			Failed int `json:"failed_work_units"`
		}
	}
	must(t, json.Unmarshal(out, &status))
	if status.Queue.Failed != 2 || f.statuses.Load() != 1 || f.calls.Load() != before+1 || f.dialogFixture.calls.Load() != 0 {
		t.Fatal("status must only read queue", string(out))
	}
}

// SPEC:native/memory/correction
func TestNativeCorrection(t *testing.T) {
	f := setupNative(t)
	mac, _ := f.node()
	twin, _ := f.node()
	f.turn(mac, "codex", friday)
	f.flush(mac, false)
	f.setCard("Любимый напиток — чай", "Выходной день — пятница")
	check := func(got, day, stale string) {
		t.Helper()
		if !strings.Contains(got, day) || !strings.Contains(got, "недовер") || strings.Contains(got, stale) || strings.Contains(got, "напиток") {
			t.Fatal(got)
		}
	}
	check(f.turn(twin, "hermes", schedule), "пятница", "среда")
	change := "Теперь у меня выходной по средам"
	f.turn(twin, "hermes", change)
	f.flush(twin, false)
	f.check(friday, change)
	f.setCard("Любимый напиток — чай", "Выходной день — среда")
	check(f.turn(mac, "codex", schedule), "среда", "пятниц")
	f.setCard("Любимый напиток — чай")
	if got := f.turn(mac, "codex", schedule); got != "" || f.reads.Load() != 3 || f.dialogFixture.calls.Load() != 3 {
		t.Fatal("expected three card reads and E5 comparisons without fallback", got)
	}
}

// SPEC:native/memory/compatibility
func TestNativeCompatibility(t *testing.T) {
	f := setupNative(t)
	d, cfg := f.node()
	f.offline.Store(true)
	f.turn(d, "codex", friday)
	f.flush(d, true)
	f.check()
	f.offline.Store(false)
	delete(cfg, "native")
	put(t, d, "honcho.json", encode(t, cfg))
	f.turn(d, "codex", friday)
	f.turn(d, "codex", morning)
	f.flush(d, false)
	f.saved(morning)
	f.check()
	cfg["native"] = true
	put(t, d, "honcho.json", encode(t, cfg))
	f.slow.Store(true)
	start := time.Now()
	got := f.turn(d, "hermes", recallQuestion)
	if elapsed := time.Since(start); elapsed > 2600*time.Millisecond || !strings.Contains(got, "XQ459") || f.reads.Load() != 1 {
		t.Fatal(elapsed, got)
	}
	f.flush(d, false)
	f.check(friday)
}

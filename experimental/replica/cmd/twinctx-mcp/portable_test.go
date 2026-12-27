//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func portableInput(t *testing.T, session, text string) []byte {
	t.Helper()
	return encode(t, object{"session_id": session, "role": "user", "text": text})
}

func portableOutput(t *testing.T, raw []byte, status string) string {
	t.Helper()
	var reply object
	must(t, json.Unmarshal(raw, &reply))
	ctx, ok := reply["context"].(string)
	if !ok || len(reply) != 2 || reply["status"] != status || (ctx != "") != (status == "recalled") {
		t.Fatalf("want %s, got %s", status, raw)
	}
	return ctx
}

func portableTurn(t *testing.T, dir string, input []byte, status string) string {
	t.Helper()
	var out bytes.Buffer
	must(t, executeLocal(dir, "generic", "", bytes.NewReader(input), &out))
	return portableOutput(t, out.Bytes(), status)
}

// SPEC:dialogue/context/portable
func TestPortableService(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	bin := maintenanceBin(t)
	stop := startTestDaemon(t, bin, dir, 0)
	defer stop()
	cmd := exec.Command(bin, "-dir", dir, "-recall", "generic")
	cmd.Stdin = bytes.NewReader(portableInput(t, "alpha", poolNote))
	out, err := cmd.Output()
	must(t, err)
	portableOutput(t, out, "captured")
	rows := journalFacts(t, dir)
	if len(rows) != 1 || rows[0].Text != poolNote || rows[0].ProjectID != "owner-dialog-v1" {
		t.Fatal(rows)
	}
	for _, client := range []string{"codex", "hermes"} {
		ctx := runHook(t, dir, client, userTurn(client, "Когда я хожу в бассейн?"), bin)
		if !strings.Contains(ctx, poolNote) {
			t.Fatalf("%s: %s", client, ctx)
		}
	}
	if len(journalFacts(t, dir)) != 1 {
		t.Fatal("questions entered journal")
	}
}

// SPEC:dialogue/context/recall
func TestPortableRecall(t *testing.T) {
	for _, tc := range []struct{ client, note, query string }{
		{"codex", "Мне больше нравится жасминовый чай.", "Какой чай мне нравится?"},
		{"hermes", "Мы договорились встречаться у фонтана по субботам.", "Когда мы встречаемся у фонтана?"},
		{"generic", "We decided to use cedar for the balcony.", "What did we decide for the balcony?"},
	} {
		t.Run(tc.client, func(t *testing.T) {
			dir := readyReplica(t)
			primaryNode(t, dir, false, false)
			if tc.client == "generic" {
				portableTurn(t, dir, portableInput(t, "alpha", tc.note), "captured")
			} else {
				runHook(t, dir, tc.client, userTurn(tc.client, tc.note), "")
			}
			ctx := portableTurn(t, dir, portableInput(t, "beta", tc.query), "recalled")
			if !strings.Contains(ctx, tc.note) {
				t.Fatalf("missing original quote: %s", ctx)
			}
			portableTurn(t, dir, portableInput(t, "gamma", "Где зимуют фламинго?"), "ignored")
			if rows := journalFacts(t, dir); len(rows) != 1 || rows[0].Text != tc.note {
				t.Fatal(rows)
			}
		})
	}
}

// SPEC:dialogue/context/privacy
func TestPortablePrivacy(t *testing.T) {
	dir := readyReplica(t)
	input := portableInput(t, "a", poolNote)
	portableTurn(t, dir, input, "unavailable")
	put(t, dir, "memory.json", encode(t, object{"enabled": true, "automatic": false}))
	portableTurn(t, dir, input, "unavailable")
	primaryNode(t, dir, true, false)
	authorityProvider(t, dir)
	portableTurn(t, dir, input, "captured")
	before := read(t, dir, "outbox.jsonl")
	if !strings.Contains(portableTurn(t, dir, portableInput(t, "other", "Когда я хожу в бассейн?"), "recalled"), poolNote) {
		t.Fatal("private search missing fact")
	}
	must(t, flushMemory(dir))
	if len(journalFacts(t, dir)) != 1 || bytes.Contains(before, []byte("delivery_id")) || bytes.Contains(before, []byte("enrich")) {
		t.Fatalf("unexpected journal: %s", before)
	}
	for _, bad := range [][]byte{
		[]byte("{"),
		[]byte(`{"session_id":"a","role":"assistant","role":"user","text":"Когда я хожу в бассейн?"}`),
		[]byte(`{"session_id":"a","role":"user","text":"Когда я хожу в бассейн?","Text":"Я люблю бассейн"}`),
		[]byte(`{"session_id":42,"role":"user","text":"Когда я хожу в бассейн?"}`),
		append(bytes.Clone(input), input...),
		encode(t, object{"session_id": "a", "role": "assistant", "text": "Когда я хожу в бассейн?"}),
		encode(t, object{"session_id": "a", "role": "user", "project_id": "P", "text": "Когда я хожу в бассейн?"}),
		portableInput(t, " ", "Когда я хожу в бассейн?"),
		portableInput(t, "a", "Я предпочитаю "+strings.Repeat("я", 401)),
		portableInput(t, "a", "Не запоминай, я предпочитаю бассейн вечером."),
		portableInput(t, "a", "У меня пароль Chestnut для бассейна."),
		portableInput(t, "a", "Я предпочитаю писать на test@example.org."),
		portableInput(t, "a", "Исправь README.md в проекте и запусти git push."),
		portableInput(t, "a", "Какое обозначение имеет макет Lumena123?"),
	} {
		portableTurn(t, dir, bad, "ignored")
	}
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Fatal("rejected input mutated journal")
	}
	if _, err := os.Stat(filepath.Join(dir, "calls")); !os.IsNotExist(err) {
		t.Fatalf("unexpected provider call: %v", err)
	}
	c := connect(t, dir, maintenanceBin(t))
	c.hits(object{"query": "бассейн"})
	c.close()
	must(t, os.Chmod(filepath.Join(dir, "outbox.jsonl"), 0644))
	portableTurn(t, dir, portableInput(t, "b", "Я предпочитаю горячий шоколад."), "unavailable")
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Fatal("unsafe journal mutated")
	}
}

// SPEC:dialogue/context/recall
func TestPortableCorrection(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	old := "Мы договорились провести репетицию в пятницу."
	updated := "Репетицию переносим на воскресенье."
	portableTurn(t, dir, portableInput(t, "first", old), "captured")
	portableTurn(t, dir, portableInput(t, "second", updated), "captured")
	got := portableTurn(t, dir, portableInput(t, "third", "Когда репетиция?"), "recalled")
	if !strings.Contains(got, updated) || strings.Contains(got, "пятницу") {
		t.Fatalf("outdated context: %s", got)
	}
	if rows := journalFacts(t, dir); len(rows) != 2 || rows[0].Text != old || rows[1].Text != updated {
		t.Fatal(rows)
	}
}

// SPEC:dialogue/context/privacy
func TestPortableHTTP(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	portableTurn(t, dir, portableInput(t, "a", poolNote), "captured")
	const host = "127.0.0.1:12345"
	handler := mcpHandler(dir, host, testServiceToken)
	for _, tc := range []struct {
		path, token, body string
		want              int
	}{
		{"/mcp", "", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"twinctx_search","arguments":{"query":"бассейн","project_id":"owner-dialog-v1"}}}`, 401},
		{"/local", testServiceToken, string(portableInput(t, "session", "Когда я хожу в бассейн?")), 404},
	} {
		req := httptest.NewRequest("POST", "http://"+host+tc.path, strings.NewReader(tc.body))
		req.Header.Set("X-TwinCtx-Mode", "generic")
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.want || w.Body.Len() != 0 {
			t.Fatalf("private access: %d %q", w.Code, w.Body.String())
		}
	}
}

// SPEC:dialogue/context/privacy
func TestPortableRefusals(t *testing.T) {
	for name, text := range map[string]string{
		"pin":        "Я храню пин 1234.",
		"address":    "Мой домашний адрес улица Ясная дом 12.",
		"street":     "I live at 123 Green Street.",
		"database":   "Мы переносим базу на PostgreSQL.",
		"production": "We decided to roll back production.",
		"payroll":    "We should move payroll data to staging.",
		"negation":   "Не надо это запоминать, мы решили ехать в горы.",
		"preference": "Мы не хотим сохранять эти данные.",
		"never":      "Never keep this, we chose blue.",
		"polite":     "I'd rather you didn't store this, we chose green.",
		"question":   "А мы решили перенести встречу или нет",
	} {
		t.Run(name, func(t *testing.T) {
			dir := readyReplica(t)
			primaryNode(t, dir, false, false)
			portableTurn(t, dir, portableInput(t, "one", text), "ignored")
			if len(journalFacts(t, dir)) != 0 {
				t.Fatal("rejected turn was stored")
			}
		})
	}
}

// SPEC:dialogue/context/recall
func TestPortableHoliday(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	old := "We chose Paris for the summer holiday."
	updated := "We now chose Pisa for the holiday instead."
	portableTurn(t, dir, portableInput(t, "a", old), "captured")
	portableTurn(t, dir, portableInput(t, "b", updated), "captured")
	got := portableTurn(t, dir, portableInput(t, "c", "What did we choose for the summer holiday?"), "recalled")
	if !strings.Contains(got, updated) || strings.Contains(got, "Paris") {
		t.Fatalf("superseded citation: %s", got)
	}
}

// SPEC:dialogue/context/recall
// Seed all topics first. A per-case isolated journal would not detect
// accidental matches to a different subject or a superseded preference.
func TestPortableCorpus(t *testing.T) {
	var rows [][]string
	data, err := os.ReadFile("testdata/dialogues.json")
	must(t, err)
	must(t, json.Unmarshal(data, &rows))
	if len(rows) != 20 {
		t.Fatal(len(rows))
	}
	for _, client := range []string{"codex", "hermes", "generic"} {
		t.Run(client, func(t *testing.T) {
			dir := readyReplica(t)
			primaryNode(t, dir, false, false)
			turn := func(session, q, status string) string {
				if client == "generic" {
					return portableTurn(t, dir, portableInput(t, session, q), status)
				}
				ev := userTurn(client, q)
				ev["session_id"] = session
				return runHook(t, dir, client, ev, "")
			}
			for _, r := range rows {
				if len(r) == 4 {
					turn("previous", r[3], "captured")
				}
				before := len(journalFacts(t, dir))
				if r[0] == "reject" {
					turn("write", r[1], "ignored")
					if len(journalFacts(t, dir)) != before {
						t.Fatalf("unsafe capture %s", r[1])
					}
					continue
				}
				turn("write", r[1], "captured")
				fs := journalFacts(t, dir)
				if len(fs) != before+1 || fs[before].ProjectID != dialogProject || fs[before].Text != r[1] {
					t.Fatalf("missing statement %s", r[1])
				}
			}
			n := len(journalFacts(t, dir))
			for _, r := range rows {
				if r[0] == "reject" {
					if got := turn("read", r[2], "ignored"); got != "" {
						t.Errorf("%s: unrelated quote %s", r[2], got)
					}
					continue
				}
				got := turn("read", r[2], "recalled")
				_, raw, ok := strings.Cut(got, "\n")
				var quote string
				if !ok || json.Unmarshal([]byte(raw), &quote) != nil || quote != r[1] {
					t.Errorf("%s: want %s, got %s", r[2], r[1], got)
				}
			}
			if len(journalFacts(t, dir)) != n {
				t.Fatal("questions added to journal")
			}
		})
	}
}

// SPEC:dialogue/context/portable
// SPEC:automatic/context/diagnosis
func TestPortableCaptureAccounting(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	turn := portableInput(t, "alpha", poolNote)
	portableTurn(t, dir, turn, "captured")
	if rows := journalFacts(t, dir); len(rows) != 1 || rows[0].Text != poolNote || rows[0].ProjectID != dialogProject {
		t.Fatal(rows)
	}
	check := func(calls, failures int64) {
		t.Helper()
		report, err := readObservatory(dir)
		must(t, err)
		r := report.Operations["dialog_capture"]
		if r.Calls != calls || r.Errors != failures || r.Items != 1 {
			t.Fatalf("capture stats: %+v", r)
		}
	}
	check(1, 0)
	portableTurn(t, dir, portableInput(t, "alpha", "Я выбираю чай, не запоминай"), "ignored")
	check(1, 0)
	must(t, os.Remove(filepath.Join(dir, "config.json")))
	portableTurn(t, dir, turn, "unavailable")
	check(2, 1)
}

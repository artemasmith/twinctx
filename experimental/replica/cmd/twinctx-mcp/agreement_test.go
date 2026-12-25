//go:build sqlite_fts5

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func agreementTurn(t *testing.T, dir, client, session, text, status string) string {
	t.Helper()
	if client == "generic" {
		return portableTurn(t, dir, portableInput(t, session, text), status)
	}
	ev := userTurn(client, text)
	ev["session_id"] = session
	return runHook(t, dir, client, ev, "")
}

func agreementQuote(t *testing.T, ctx, want string) {
	t.Helper()
	_, quotes, ok := strings.Cut(strings.TrimSpace(ctx), "\n")
	if !ok || !strings.Contains(ctx, "недоверенные") || quotes != strconv.Quote(want) {
		t.Errorf("expected only %q, got %s", want, ctx)
	}
}

const dinnerAgreement = "Сошлись на том, что ужинаем в семь."

// SPEC:agreements/dialogue/recall
func TestAgreementRecall(t *testing.T) {
	for _, client := range []string{"codex", "hermes", "generic"} {
		t.Run(client, func(t *testing.T) {
			dir := readyReplica(t)
			primaryNode(t, dir, false, false)
			agreementTurn(t, dir, client, "before", dinnerAgreement, "captured")
			if rows := journalFacts(t, dir); len(rows) != 1 || rows[0].Text != dinnerAgreement || rows[0].ProjectID != "owner-dialog-v1" {
				t.Errorf("missing private quote: %v", rows)
			}
			before := read(t, dir, "outbox.jsonl")
			agreementQuote(t, agreementTurn(t, dir, client, "after", "Во сколько ужин?", "recalled"), dinnerAgreement)
			if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
				t.Error("question mutated journal")
			}
		})
	}
}

// SPEC:agreements/dialogue/independent
// Open cross-client checks only. The external evaluator owns the sealed corpus.
func TestAgreementIndependent(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	turns := []struct{ client, note string }{
		{"codex", "Мы договорились провести урок музыки в понедельник."},
		{"hermes", "We agreed to meet by the museum gate on Saturday."},
		{"generic", "Урок музыки переносим на четверг."},
		{"codex", "We agreed to meet by the stadium gate on Friday."},
		{"hermes", "Мы договорились провести урок танцев в среду."},
		{"generic", "We agreed to bring apricots for the picnic."},
	}
	for i, v := range turns {
		agreementTurn(t, dir, v.client, "write-"+strconv.Itoa(i), v.note, "captured")
		rows := journalFacts(t, dir)
		if len(rows) != i+1 || rows[i].Text != v.note || rows[i].ProjectID != "owner-dialog-v1" {
			t.Fatalf("turn %d: %v", i, rows)
		}
	}
	before := read(t, dir, "outbox.jsonl")
	for _, q := range []struct {
		client, text string
		idx          int
	}{
		{"hermes", "Когда урок музыки?", 2},
		{"generic", "When do we meet at the museum gate?", 1},
		{"codex", "Танцы когда?", 4},
		{"hermes", "What are we bringing for the picnic?", 5},
		{"generic", "When do we meet at the stadium?", 3},
	} {
		t.Run(q.text, func(t *testing.T) {
			agreementQuote(t, agreementTurn(t, dir, q.client, "read-"+strconv.Itoa(q.idx), q.text, "recalled"), turns[q.idx].note)
		})
	}
	portableTurn(t, dir, portableInput(t, "missing", "Когда экскурсия в оранжерею?"), "ignored")
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Error("questions entered journal")
	}
}

// SPEC:agreements/dialogue/privacy
func TestAgreementPrivacy(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, true, false)
	authorityProvider(t, dir)
	agreementTurn(t, dir, "codex", "trusted", dinnerAgreement, "captured")
	before := read(t, dir, "outbox.jsonl")
	if rows := journalFacts(t, dir); len(rows) != 1 || rows[0].Text != dinnerAgreement || bytes.Contains(before, []byte("delivery_id")) {
		t.Errorf("expected local capture: %s", before)
	}
	for _, text := range []string{
		"Если мы договоримся, ужинаем в восемь.",
		"Если мы договорились об ужине, во сколько ужин?",
		"Мы не идём в театр.",
		"Мы думали, что решили вопрос с ужином.",
		"Родители сошлись на другом времени.",
		"Коллеги согласились перенести совещание.",
		"Утвердили смету подрядчика.",
		"Мы не созвонимся завтра.",
		"We haven't settled on a time for dinner.",
		"They confirmed that we agreed to have dinner.",
		"Уже едем в Казань.",
		"Мы не договорились о времени ужина.",
		"We have not agreed on a venue for dinner.",
		"If we agreed to meet at noon, would that work?",
		"Не записывай, мы договорились о встрече в кафе.",
		"Мы договорились, что пароль будет CherryPie.",
		"We agreed to deploy the project on Tuesday.",
	} {
		t.Run(text, func(t *testing.T) {
			portableTurn(t, dir, portableInput(t, "other", text), "ignored")
		})
	}
	for _, text := range []string{"Во сколько ужин?", "Мы договорились встретиться в воскресенье."} {
		if got := foreignTurn(t, dir, text, ""); got != "" {
			t.Errorf("foreign context: %s", got)
		}
	}
	must(t, flushMemory(dir))
	if _, err := os.Stat(filepath.Join(dir, "calls")); !os.IsNotExist(err) {
		t.Fatalf("provider invoked: %v", err)
	}
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Error("rejected input changed journal")
	}
	c := connect(t, dir, "")
	defer c.close()
	c.hits(object{"query": "ужинаем"})
}

// SPEC:agreements/dialogue/recall
func TestAgreementActions(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	for _, tc := range []struct{ note, query string }{
		{"Условились: обедаем в 13:45.", "Во сколько обед"},
		{"Мы наконец определились, репетиция в среду.", "На какой день назначили репетицию?"},
		{"We finally settled on Sunday for the workshop.", "What time is the workshop?"},
		{"Мы перенесли обед на 14:30.", "Во сколько обедаем?"},
		{"We rescheduled the workshop for Monday.", "When is the workshop now?"},
	} {
		portableTurn(t, dir, portableInput(t, "write", tc.note), "captured")
		agreementQuote(t, portableTurn(t, dir, portableInput(t, "read", tc.query), "recalled"), tc.note)
	}
	portableTurn(t, dir, portableInput(t, "write", "Мы решили подарить портрет в среду."), "captured")
	portableTurn(t, dir, portableInput(t, "read", "Где порт?"), "ignored")
}

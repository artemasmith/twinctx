//go:build sqlite_fts5

package main

import (
	"bytes"
	"os"
	"path/filepath"
	"regexp"
	"slices"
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

// SPEC:agreements/dialogue/recall
// Reorder phrases without changing the answer. Fresh replicas prevent a
// successful variant from hiding a missing write in the next one.
func TestAgreementForms(t *testing.T) {
	for _, tc := range []struct{ name, prior, question, a, b string }{
		{"exhibition", "", "Во сколько выставка?", "В субботу мы с братом идём на выставку в 14:30.", "Мы с братом идём на выставку в субботу в 14:30."},
		{"lighthouse", "", "Where are we meeting at noon?", "My sister and I are meeting by the lighthouse at noon.", "At noon my sister and I are meeting by the lighthouse."},
		{"walk", "", "Что я предпочитаю для прогулки?", "Для прогулок мне больше по душе набережная.", "Мне для прогулок больше по душе набережная."},
		{"breakfast", "", "What do I like for breakfast?", "For breakfast I prefer oatmeal.", "I prefer oatmeal for breakfast."},
		{"route", "", "Какой маршрут мне удобнее?", "Мне удобнее маршрут вдоль реки, потому что там тихо.", "Маршрут вдоль реки мне удобнее, потому что там тихо."},
		{"seat", "", "Which seat do I prefer?", "For long trips I would rather take an aisle seat because I can stretch.", "I would rather take an aisle seat for long trips because I can stretch."},
		{"excursion", "Мы договорились провести экскурсию во вторник.", "Когда экскурсия?", "Поправка, экскурсия теперь в четверг.", "Экскурсия теперь в четверг, поправка."},
		{"gallery", "We agreed to meet at the library.", "Where are we meeting?", "Correction, we are meeting at the gallery instead.", "We are meeting at the gallery instead, correction."},
	} {
		for i, note := range []string{tc.a, tc.b} {
			t.Run(tc.name+strconv.Itoa(i), func(t *testing.T) {
				dir := readyReplica(t)
				primaryNode(t, dir, false, false)
				if tc.prior != "" {
					portableTurn(t, dir, portableInput(t, "initial", tc.prior), "captured")
				}
				portableTurn(t, dir, portableInput(t, "confirm", note), "captured")
				rows := journalFacts(t, dir)
				if tc.prior != "" {
					if len(rows) != 2 || rows[0].Text != tc.prior {
						t.Fatal("missing history", rows)
					}
					rows = rows[1:]
				}
				if len(rows) != 1 || rows[0].ProjectID != "owner-dialog-v1" || rows[0].Text != note {
					t.Fatal("changed citation", rows)
				}
				before := read(t, dir, "outbox.jsonl")
				agreementQuote(t, portableTurn(t, dir, portableInput(t, "later", tc.question), "recalled"), note)
				if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
					t.Error("question persisted")
				}
			})
		}
	}
}

// SPEC:agreements/dialogue/privacy
func TestAgreementLimits(t *testing.T) {
	const ru = "я предпочитаю чай с мятой"
	const en = "I prefer tea with mint"
	for name, text := range map[string]string{
		"ru-prefix":   "Не сохраняй это, " + ru + ".",
		"ru-suffix":   ru + ", не запоминай это.",
		"ru-noun":     "Без записи в память, " + ru + ".",
		"ru-boundary": ru + ", оставь это за пределами памяти.",
		"ru-modal":    ru + ", это не должно остаться в памяти.",
		"ru-reply":    "Только для этого ответа, " + ru + ".",
		"ru-once":     ru + ", примени это один раз.",
		"ru-third":    "Экскурсоводы договорились встретиться у вокзала.",
		"en-prefix":   "Do not retain this, " + en + ".",
		"en-suffix":   en + ", please forget it.",
		"en-noun":     "No storage, " + en + ".",
		"en-boundary": en + ", keep this out of memory.",
		"en-modal":    en + ", this must not be stored.",
		"en-reply":    "For this reply only, " + en + ".",
		"en-once":     en + ", use that just once.",
		"en-third":    "The guides agreed to meet by the station.",
	} {
		t.Run(name, func(t *testing.T) {
			dir := readyReplica(t)
			primaryNode(t, dir, true, false)
			authorityProvider(t, dir)
			before := read(t, dir, "outbox.jsonl")
			if got := agreementTurn(t, dir, "codex", "owner", text, "ignored"); got != "" {
				t.Errorf("unexpected context %q", got)
			}
			if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
				t.Error("Codex persisted restricted input")
			}
			must(t, flushMemory(dir))
			if _, err := os.Stat(filepath.Join(dir, "calls")); !os.IsNotExist(err) {
				t.Error("restricted input sent to provider")
			}
			portableTurn(t, dir, portableInput(t, "other", text), "ignored")
			if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
				t.Error("journal changed")
			}
		})
	}
}

// SPEC:agreements/dialogue/latency
func TestAgreementLexicalEquivalence(t *testing.T) {
	expression := regexp.MustCompile(`[\pL\pN]+`)
	disallowed := regexp.MustCompile(`[^\p{L}\p{M}\p{N} ,.!?'’—–-]`)
	for _, text := range []string{"", "...", "café १२ Ⅻ", "Яблоко... завтра", "x-y?\nтест 123", "ab_42 + 2=4", "Жи́знь и sport, 本", "\xff\xfe", "#<}A", "123äå"} {
		if invalidSpeech(text) != disallowed.MatchString(text) {
			t.Errorf("admission changed for %q", text)
		}
		for _, limit := range []int{-1, 0, 1, 2, 3, 128} {
			if got, want := scanTerms(text, limit), expression.FindAllString(text, limit); !slices.Equal(got, want) {
				t.Errorf("tokens changed for %q: %v vs %v", text, got, want)
			}
		}
	}
}

// SPEC:agreements/dialogue/privacy
// Policy must not depend on word order, the client, or whether a provider
// is installed. Check both ends of the turn and both write and read intent.
func TestAgreementScope(t *testing.T) {
	for _, lang := range []struct {
		fact, question string
		boundaries     []string
	}{
		{"я предпочитаю инжир", "где инжир?", []string{
			"это следует забыть", "хочу чтобы ты забыл это", "помнить это нет нужды",
			"стирай после прочтения", "сотри после беседы", "после ответа всё удалить",
			"это учебная ситуация", "для примера", "в ролевой игре", "применимо единственный раз",
		}},
		{"I prefer pears", "where are the pears?", []string{
			"erase this later", "remove this after reading", "this is a role play", "for training only", "in a fictional example", "for one use",
		}},
	} {
		dir := readyReplica(t)
		primaryNode(t, dir, true, false)
		authorityProvider(t, dir)
		must(t, captureLocal(dir, lang.fact, false))
		before := read(t, dir, "outbox.jsonl")
		for _, scope := range lang.boundaries {
			t.Run(scope, func(t *testing.T) {
				for _, msg := range []string{lang.fact, lang.question} {
					for _, text := range []string{scope + ", " + msg, msg + ", " + scope} {
						for _, native := range []bool{true, false} {
							if op, _ := dialogText(text, native); op != "" {
								t.Errorf("provider admission %s", op)
							}
						}
						for _, client := range []string{"codex", "hermes", "generic"} {
							if got := agreementTurn(t, dir, client, "owner", text, "ignored"); got != "" {
								t.Errorf("%s disclosed context", client)
							}
						}
					}
				}
			})
		}
		if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
			t.Error("restricted input reached storage")
		}
		must(t, flushMemory(dir))
		if _, err := os.Stat(filepath.Join(dir, "calls")); !os.IsNotExist(err) {
			t.Error("restricted input reached provider")
		}
	}
}

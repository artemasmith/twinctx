//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestPersonalCodePrecision(t *testing.T) {
	dir := replica(t)
	for _, text := range []string{
		"Я выбираю для Маяк000 напиток Чай000",
		"Теперь я выбираю для Маяк000 напиток Сок000",
		"Я выбираю для Маяк000 десерт Торт000",
		"Я выбираю для Маяк099 напиток Сок099",
		"Я выбираю для Маяк777 цвет синий",
		"Я выбираю для Маяк777 форму круг",
		"Я выбираю для A1 марку Sky99",
		"Мой выходной среда",
	} {
		must(t, captureLocal(dir, text, false))
	}
	for q, want := range map[string]string{
		"Какой напиток для Маяк000?":           "Теперь я выбираю для Маяк000 напиток Сок000",
		"Какой напиток для Маяк00?":            "",
		"Какой напиток для Маяк999?":           "",
		"Какой напиток для Маяк000 и Маяк099?": "",
		"Какой десерт для Маяк000?":            "Я выбираю для Маяк000 десерт Торт000",
		"Какой адрес для Маяк000?":             "",
		"Какой цвет для Маяк000?":              "",
		"Какой цвет для Маяк777?":              "Я выбираю для Маяк777 цвет синий",
		"Какую марку для A1?":                  "Я выбираю для A1 марку Sky99",
		"Какую марку для A2?":                  "",
		"Какой мой выходной?":                  "Мой выходной среда",
	} {
		r := localHint(dir, q)
		hits, _ := r["hits"].([]Fact)
		if r["error"] != nil || (want == "" && len(hits) != 0) || (want != "" && (len(hits) != 1 || hits[0].Text != want)) {
			t.Errorf("%q: %v", q, r)
		}
	}
}

func TestAutomaticOutcomes(t *testing.T) {
	dir := readyReplica(t)
	primaryNode(t, dir, false, false)
	ev := recallEvent{Session: "hidden-session"}
	for _, q := range []string{"Я выбираю сок не   запоминай", "Я выбираю сок не\u00a0\u00a0сохраняй", "I prefer juice do   not remember"} {
		dialogRecall(dir, ev, q)
	}
	if len(journalFacts(t, dir)) != 0 {
		t.Fatal("private content captured")
	}
	must(t, os.Chmod(filepath.Join(dir, "outbox.jsonl"), 0644))
	dialogRecall(dir, ev, "Я выбираю для Маяк000 напиток Чай000")
	must(t, os.Chmod(filepath.Join(dir, "outbox.jsonl"), 0600))
	dialogRecall(dir, ev, "Я выбираю для Маяк000 напиток Сок000")
	dialogRecall(dir, ev, "Какой напиток для Маяк000?")
	dialogRecall(dir, ev, "Какой напиток для Маяк999?")
	observeCall(dir, json.RawMessage(`{"name":"dialog_capture"}`), object{"error": "invalid"}, 0)
	report, err := readObservatory(dir)
	must(t, err)
	for op, want := range map[string][4]int64{"dialog_rejected": {3, 0, 0, 0}, "dialog_capture": {2, 1, 0, 1}, "dialog_hint": {2, 1, 1, 0}, "unknown": {1, 0, 0, 1}} {
		s := report.Operations[op]
		if [4]int64{s.Calls, s.Items, s.Empty, s.Errors} != want {
			t.Errorf("%s %v", op, s)
		}
	}
}

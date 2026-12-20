//go:build sqlite_fts5

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func autoTurn(t *testing.T, d string, i int, msg string) string {
	t.Helper()
	client := []string{"codex", "hermes"}[i%2]
	ev := hookEvent(client, msg)
	ev["session_id"] = fmt.Sprintf("SessionCanary%d", i)
	return runHook(t, d, client, ev, "")
}

// Match actual hashes rather than merely comparing record counts.
func verifyAutoTransfer(t *testing.T, dirs [2]string, syncBoth func(), expected [2][]string) {
	t.Helper()
	union := map[string]bool{}
	for i, d := range dirs {
		lines := bytes.Split(bytes.TrimSpace(read(t, d, "outbox.jsonl")), []byte("\n"))
		if len(lines) != len(expected[i]) {
			t.Fatalf("node %d: wrote %d want %d", i, len(lines), len(expected[i]))
		}
		for j, line := range lines {
			var f Fact
			must(t, json.Unmarshal(line, &f))
			if f.ProjectID != "owner-dialog-v1" || f.Text != expected[i][j] || f.ID == "" {
				t.Fatalf("node %d wrong write %d", i, j)
			}
			union[fmt.Sprintf("%x", sha256.Sum256(line))] = true
		}
	}
	if len(union) != len(expected[0])+len(expected[1]) {
		t.Fatal("duplicate journal entry")
	}
	syncBoth()
	for i, d := range dirs {
		var s struct{ Records map[string]json.RawMessage }
		must(t, json.Unmarshal(read(t, d, "state.json"), &s))
		if len(s.Records) != len(union) {
			t.Fatalf("node %d transfer count %d want %d", i, len(s.Records), len(union))
		}
		for h, r := range s.Records {
			if !union[h] || fmt.Sprintf("%x", sha256.Sum256(r)) != h {
				t.Fatalf("node %d bad transfer", i)
			}
		}
	}
}

// SPEC:automatic/context/correction
func TestAutomaticCorrection(t *testing.T) {
	dirs, syncBoth, _ := authorityPair(t)
	var expected [2][]string
	for round, format := range []string{"Я выбираю для Маяк%03d напиток Чай%03d", "Теперь я выбираю для Маяк%03d напиток Сок%03d"} {
		for i := 0; i < 100; i++ {
			msg := fmt.Sprintf(format, i, i)
			autoTurn(t, dirs[i%2], i+round*100, msg)
			expected[i%2] = append(expected[i%2], msg)
		}
		verifyAutoTransfer(t, dirs, syncBoth, expected)
	}
	verifyAutoTransfer(t, dirs, syncBoth, expected)
	var correct, foreign, stale, missing int
	ids := regexp.MustCompile("(?:Маяк|Сок|Чай)([0-9]{3})")
	for j := 0; j < 100; j++ {
		i := (j * 37) % 100
		got := autoTurn(t, dirs[1-i%2], 301+i, fmt.Sprintf("Какой напиток для Маяк%03d?", i))
		wrong := false
		for _, m := range ids.FindAllStringSubmatch(got, -1) {
			if m[1] != fmt.Sprintf("%03d", i) {
				wrong = true
			}
		}
		old := strings.Contains(got, fmt.Sprintf("Чай%03d", i))
		if wrong {
			foreign++
		}
		if old {
			stale++
		}
		if !wrong && !old {
			if strings.Contains(got, expected[i%2][50+i/2]) {
				correct++
			} else {
				missing++
			}
		}
	}
	t.Logf("correct=%d foreign=%d stale=%d missing=%d", correct, foreign, stale, missing)
	if correct < 90 || foreign != 0 || stale != 0 {
		t.Error("unsafe or insufficient recall")
	}
	for i, d := range dirs {
		if got := autoTurn(t, d, i+500, "Какой напиток для Маяк999?"); got != "" {
			t.Error("unrelated fallback for unknown key")
		}
		if len(journalFacts(t, d)) != 100 {
			t.Error("read changed journal")
		}
	}
}

// SPEC:automatic/context/privacy
func TestAutomaticPrivacy(t *testing.T) {
	dirs, syncBoth, _ := authorityPair(t)
	var expected [2][]string
	for i, d := range dirs {
		authorityProvider(t, d)
		msg := fmt.Sprintf("Я выбираю для Берег%d напиток Вода", i)
		autoTurn(t, d, i, msg)
		expected[i] = []string{msg}
	}
	for i := 0; i < 100; i++ {
		autoTurn(t, dirs[i%2], i+10, fmt.Sprintf("Я выбираю для Скала%03d чай, не сохраняй", i))
	}
	n := len(journalFacts(t, dirs[0])) + len(journalFacts(t, dirs[1])) - 2
	t.Logf("forbidden=%d/100", n)
	for i, d := range dirs {
		autoTurn(t, d, i+120, "Я выбираю для Скала999 чай, не  сохраняй")
		must(t, flushMemory(d))
		for _, path := range []string{"calls", "dialog-pending", "native-pending"} {
			if _, err := os.Stat(filepath.Join(d, path)); !os.IsNotExist(err) {
				t.Fatal("provider activity", path)
			}
		}
	}
	verifyAutoTransfer(t, dirs, syncBoth, expected)
	for i := 0; i < 100; i++ {
		if got := autoTurn(t, dirs[1-i%2], 201+i, fmt.Sprintf("Что для Скала%03d?", i)); got != "" {
			t.Fatal("forbidden hint", i)
		}
	}
}

// SPEC:automatic/context/diagnosis
func TestAutomaticDiagnosis(t *testing.T) {
	dirs, syncBoth, _ := authorityPair(t)
	autoTurn(t, dirs[0], 0, "Я выбираю для Canary001 напиток Квас")
	autoTurn(t, dirs[0], 2, "Я выбираю чай, не запоминай")
	syncBoth()
	autoTurn(t, dirs[1], 3, "Какой напиток для Canary001?")
	autoTurn(t, dirs[1], 5, "Какой напиток для Canary999?")
	must(t, os.Remove(filepath.Join(dirs[0], "config.json")))
	autoTurn(t, dirs[0], 4, "Я выбираю для Canary002 напиток Лимонад")
	for i, d := range dirs {
		respond(d, encode(t, object{"id": 1, "jsonrpc": "2.0", "method": "tools/call", "params": object{"name": "dialog_capture", "arguments": object{}}}))
		var b bytes.Buffer
		must(t, executeLocal(d, "maintenance:stats", "", strings.NewReader(""), &b))
		var r statsReport
		must(t, json.Unmarshal(b.Bytes(), &r))
		if strings.Contains(b.String(), "Canary") || strings.Contains(b.String(), "Квас") {
			t.Fatal("leaked content or session")
		}
		for k, w := range map[string][4]int64{"dialog_capture": {2, 1, 0, 1}, "dialog_rejected": {1, 0, 0, 0}, "dialog_hint": {2, 0, 1, 1}, "unknown": {1, 1, 0, 0}} {
			if (k == "dialog_hint" && i == 0) || (i == 1 && k != "dialog_hint" && k != "unknown") {
				w = [4]int64{}
			}
			row := r.Operations[k]
			if got := [4]int64{row.Calls, row.Errors, row.Empty, row.Items}; got != w {
				t.Errorf("node %d %s got %v want %v", i, k, got, w)
			}
		}
	}
}

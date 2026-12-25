//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"time"
	"unicode/utf8"
)

const turnLimit = 8192

// Decode exactly one object. Reject duplicate or case-folded keys instead
// of allowing a second role or message to override the authenticated turn.
func parseTurn(in io.Reader) (string, string) {
	raw, err := io.ReadAll(io.LimitReader(in, turnLimit+1))
	if err != nil || len(raw) > turnLimit || !utf8.Valid(raw) {
		return "", ""
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return "", ""
	}
	fields := map[string]string{}
	for d.More() {
		k, err := d.Token()
		if err != nil || (k != "session_id" && k != "role" && k != "text") {
			return "", ""
		}
		key := k.(string)
		var value string
		if fields[key] != "" || d.Decode(&value) != nil || strings.TrimSpace(value) == "" || strings.ContainsRune(value, utf8.RuneError) {
			return "", ""
		}
		fields[key] = value
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') || d.Decode(new(any)) != io.EOF || len(fields) != 3 || fields["role"] != "user" || utf8.RuneCountInString(fields["text"]) > 400 {
		return "", ""
	}
	return personalTurn(fields["session_id"], fields["text"])
}

// Only the private dispatcher accepts turns. Session labels are not an
// identity boundary. Never fall back to a legacy provider or public search.
func runGeneric(dir string, in io.Reader, out io.Writer) error {
	reply := func(status, context string) error {
		return json.NewEncoder(out).Encode(object{"status": status, "context": context})
	}
	cfg, ok := memoryMode(dir)
	if !ok || !cfg.Enabled || !cfg.Automatic {
		return reply("unavailable", "")
	}
	start := time.Now()
	op, text := parseTurn(in)
	switch op {
	case "capture":
		if captureLocal(dir, text, false) != nil {
			recordStats(dir, "dialog_capture", true, 0, time.Since(start))
			return reply("unavailable", "")
		}
		recordStats(dir, "dialog_capture", false, 1, time.Since(start))
		return reply("captured", "")
	case "recall":
		result := localHint(dir, text)
		hits, _ := result["hits"].([]Fact)
		failed := result["error"] != nil
		recordStats(dir, "dialog_hint", failed, len(hits), time.Since(start))
		if failed {
			return reply("unavailable", "")
		}
		if len(hits) != 0 {
			return reply("recalled", recallContext(hits, false))
		}
	default:
		recordStats(dir, "dialog_rejected", false, 0, time.Since(start))
	}
	return reply("ignored", "")
}

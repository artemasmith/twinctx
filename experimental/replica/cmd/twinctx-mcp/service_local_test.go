//go:build sqlite_fts5

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func checkServiceLocal(t *testing.T) {
	t.Helper()
	dir := readyReplica(t)
	bin := maintenanceBin(t)
	put(t, dir, "recall-owner", []byte("123"))
	put(t, dir, "memory.json", encode(t, object{"enabled": true}))
	root := t.TempDir()
	put(t, root, "sample.md", []byte("# LocalServiceNote"))
	put(t, dir, "vault.json", encode(t, object{"root": root}))
	stop := startTestDaemon(t, bin, dir, 0)
	invoke := func(chat, input string, args ...string) (string, error) {
		t.Helper()
		cmd := exec.Command(bin, append([]string{"-dir", dir}, args...)...)
		cmd.Env = append(os.Environ(), "HERMES_SESSION_CHAT_ID="+chat)
		cmd.Stdin = strings.NewReader(input)
		b, err := cmd.CombinedOutput()
		return string(b), err
	}
	event := string(encode(t, object{"hook_event_name": "pre_llm_call", "profile": "default", "extra": object{"user_message": recallQuestion, "platform": "telegram", "sender_id": "123"}}))
	rpc := func(term string) string {
		return `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"twinctx_search","arguments":{"query":"` + term + `"}}}` + "\n"
	}
	cases := []struct {
		args        []string
		input, want string
	}{
		{[]string{"-index-vault"}, "", "indexed"},
		{nil, rpc("Lumena123") + rpc("LocalServiceNote"), "LocalServiceNote"},
		{[]string{"-recall", "hermes"}, event, "XQ459"},
		{[]string{"-recall", "codex"}, string(encode(t, hookEvent("codex", recallQuestion))), "XQ459"},
		{[]string{"-maintenance", "audit"}, "", "total"},
		{[]string{"-import-memory"}, string(encode(t, providerSnapshot("пятница"))), ""},
		{[]string{"-flush-dialog"}, "", ""},
	}
	for _, tc := range cases {
		got, err := invoke("123", tc.input, tc.args...)
		if err != nil || !strings.Contains(got, tc.want) || (tc.args == nil && (!strings.Contains(got, "XQ459") || strings.Count(got, "\n") != 2)) {
			t.Fatalf("proxy %v: %v %s", tc.args, err, got)
		}
	}
	if !bytes.Contains(read(t, dir, "outbox.jsonl"), []byte("пятница")) {
		t.Fatal("missing import")
	}
	if got, err := invoke("321", event, "-recall", "hermes"); err != nil || strings.TrimSpace(got) != "{}" {
		t.Fatal("caller identity leaked", err, got)
	}
	stop()
	before := read(t, dir, "outbox.jsonl")
	cases = append(cases, struct {
		args        []string
		input, want string
	}{nil, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"twinctx_remember","arguments":{"text":"must not persist"}}}`, ""})
	for _, tc := range cases {
		got, err := invoke("123", tc.input, tc.args...)
		if err == nil || !strings.Contains(got, "service unavailable") || strings.Contains(got, "XQ459") {
			t.Fatal("unexpected fallback", tc.args, err, got)
		}
	}
	if !bytes.Equal(before, read(t, dir, "outbox.jsonl")) {
		t.Fatal("offline write")
	}
	must(t, os.Remove(filepath.Join(dir, "service.json")))
	for _, tc := range cases[:len(cases)-1] {
		got, err := invoke("123", tc.input, tc.args...)
		if err != nil || !strings.Contains(got, tc.want) {
			t.Fatal("standalone", tc.args, err, got)
		}
	}
}

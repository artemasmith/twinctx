//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"testing"
)

// SPEC:authority/memory/enrichment
func TestExportBoundary(t *testing.T) {
	session := dialogID(dialogProject)
	const base = "/v3/workspaces/native-owner"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic" {
			t.Error("wrong credentials")
		}
		enc := json.NewEncoder(w)
		switch r.Method + " " + r.URL.Path {
		case "GET " + base + "/peers/owner/card":
			enc.Encode(object{"peer_card": []string{"Среда выходной"}})
		case "GET " + base + "/sessions/" + session + "/summaries":
			enc.Encode(object{"id": session, "short_summary": object{"message_id": "short", "content": "Обзор за день"}, "long_summary": nil})
		case "POST " + base + "/conclusions/list":
			n := r.URL.Query().Get("page")
			if n == "1" {
				enc.Encode(object{"page": 1, "pages": 2, "items": []object{{"observer_id": "other", "observed_id": "owner", "content": "foreign"}}})
			} else if n == "2" {
				enc.Encode(object{"page": 2, "pages": 2, "items": []object{{"id": "latest", "observer_id": "owner", "observed_id": "owner", "content": "Вывод за день", "session_id": session}}})
			} else {
				t.Error(n)
			}
		default:
			t.Error("unexpected provider operation", r.URL)
			http.Error(w, "unexpected", 400)
		}
	}))
	defer server.Close()
	d := readyReplica(t)
	py, e := exec.LookPath("python3")
	must(t, e)
	script, e := filepath.Abs("../../honcho.py")
	must(t, e)
	cfg := object{"enabled": true, "native": true, "automatic": true, "command": []string{py, "-I", script, filepath.Join(d, "endpoint.json")}}
	put(t, d, "honcho.json", encode(t, cfg))
	endpoint := object{"url": "http://unused.invalid", "native": object{"url": server.URL, "token": "synthetic", "workspace": "native-owner"}}
	put(t, d, "endpoint.json", encode(t, endpoint))
	for range 2 {
		must(t, collectMemory(d))
	}
	got := journalFacts(t, d)
	if len(got) != 3 {
		t.Fatal(got)
	}
	for _, q := range []struct{ project, term, want string }{{"owner-archive-v1", "обзор", "Обзор за день"}, {"owner-archive-v1", "вывод", "Вывод за день"}, {"owner-card-v1", "среда", "Среда выходной"}} {
		hits, e := search(d, q.term, q.project, 10)
		must(t, e)
		if len(hits) != 1 || hits[0].Text != q.want {
			t.Fatal(hits)
		}
	}
	endpoint["native"].(object)["workspace"] = "native-check"
	put(t, d, "endpoint.json", encode(t, endpoint))
	if collectMemory(d) == nil {
		t.Fatal("accepted a test workspace")
	}
}

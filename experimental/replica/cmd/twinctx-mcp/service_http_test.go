//go:build sqlite_fts5

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"

	"strings"
	"testing"
	"time"
)

func checkServiceClients(t *testing.T) {
	bin, dir := maintenanceBin(t), readyReplica(t)
	l, err := listenMCP(0)
	must(t, err)
	addr := l.Addr().String()
	port := l.Addr().(*net.TCPAddr).Port
	if addr != fmt.Sprintf("127.0.0.1:%d", port) {
		l.Close()
		t.Fatalf("unexpected listening address %s", addr)
	}
	must(t, l.Close())
	stop := startTestDaemon(t, bin, dir, port)
	defer stop()
	request := func(t *testing.T, method, path, host, token, origin, body string, want int) string {
		t.Helper()
		req, err := http.NewRequest(method, "http://"+addr+path, strings.NewReader(body))
		must(t, err)
		req.Host = host
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := client.Do(req)
		must(t, err)
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		must(t, err)
		if resp.StatusCode != want || resp.Header.Get("Access-Control-Allow-Origin") != "" || (want != 200 && len(b) > 0) {
			t.Fatalf("status %d want %d body %q", resp.StatusCode, want, b)
		}
		return string(b)
	}
	const save = `{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"twinctx_remember","arguments":{"text":"Almond921 secretberry","project_id":"alpha"}}}`
	token := testServiceToken
	request(t, "POST", "/mcp", addr, "", "", save, 401)
	request(t, "POST", "/mcp", addr, strings.Repeat("z", 64), "", save, 401)
	request(t, "POST", "/mcp", "foreign.example", token, "", save, 403)
	request(t, "POST", "/mcp", addr, token, "https://foreign.example", save, 403)
	request(t, "GET", "/mcp", addr, token, "", "", 405)
	request(t, "POST", "/other", addr, token, "", save, 404)
	request(t, "POST", "/mcp", addr, token, "", strings.Repeat(" ", 1<<20)+save, 413)
	request(t, "POST", "/mcp", addr, token, "", `{"jsonrpc":"2.0","method":"notifications/initialized"}`, 202)
	if len(read(t, dir, "outbox.jsonl")) != 0 {
		t.Fatal("rejected request persisted")
	}
	rpc := func(t *testing.T, body string, id int) string {
		t.Helper()
		raw := request(t, "POST", "/mcp", addr, token, "", body, 200)
		var reply struct {
			ID     int
			Result struct {
				IsError bool
				Content []struct{ Text string }
			}
		}
		must(t, json.Unmarshal([]byte(raw), &reply))
		if reply.ID != id || reply.Result.IsError || len(reply.Result.Content) != 1 {
			t.Fatalf("unexpected response %s", raw)
		}
		return reply.Result.Content[0].Text
	}
	if !strings.Contains(rpc(t, save, 15), `"local":true`) {
		t.Fatal("missing write confirmation")
	}
	const lookup = `{"jsonrpc":"2.0","id":%d,"method":"tools/call","params":{"name":"twinctx_search","arguments":{"query":"Almond921","project_id":"%s"}}}`
	t.Run("parallel", func(t *testing.T) {
		for i := 1; i <= 11; i++ {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				if !strings.Contains(rpc(t, fmt.Sprintf(lookup, i, "alpha"), i), "secretberry") {
					t.Fatal("shared fact missing")
				}
			})
		}
	})
	if strings.Contains(rpc(t, fmt.Sprintf(lookup, 20, "beta"), 20), "secretberry") {
		t.Fatal("project leak")
	}
}

func TestHTTPAccessGuard(t *testing.T) {
	const host = "127.0.0.1:12345"
	handler := mcpHandler(t.TempDir(), host, testServiceToken)
	for _, tc := range []struct {
		header, value string
		want          int
	}{
		{"Origin", "", 403},
		{"Authorization", "Bearer bogus", 401},
		{"Origin", "http://" + host, 403},
	} {
		body := strings.NewReader("unread")
		req := httptest.NewRequest("POST", "http://"+host+"/mcp", body)
		req.Header.Set("Authorization", "Bearer "+testServiceToken)
		req.Header.Add(tc.header, tc.value)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.want || body.Len() != 6 || w.Body.Len() != 0 {
			t.Errorf("guard failed for %s: %d, %d unread", tc.header, w.Code, body.Len())
		}
	}
}

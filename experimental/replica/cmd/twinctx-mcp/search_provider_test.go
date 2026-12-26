//go:build sqlite_fts5

package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func startSearchTEI(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	// Unix socket paths are limited to 103 bytes on macOS.
	short, err := os.MkdirTemp("/tmp", "tei-")
	must(t, err)
	t.Cleanup(func() { os.RemoveAll(short) })
	root, err := filepath.EvalSymlinks(short)
	must(t, err)
	socket := filepath.Join(root, "tei.sock")
	ln, err := net.Listen("unix", socket)
	must(t, err)
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(ln) }()
	t.Cleanup(func() { srv.Close(); <-done })
	return socket
}

func permitSearch(t *testing.T, dir, socket string, projects ...string) {
	t.Helper()
	put(t, dir, "search.json", encode(t, object{"version": 1, "projects": projects, "socket": socket}))
}

func searchTestDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(replica(t))
	must(t, err)
	return dir
}

// SPEC:hybrid-search/видимость/проверка-разрешения
func TestSearchProviderPermission(t *testing.T) {
	dir := searchTestDir(t)
	var calls atomic.Int32
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "http://localhost/elsewhere", http.StatusTemporaryRedirect)
	})
	path := filepath.Join(dir, "search.json")
	permitSearch(t, dir, socket, "P")
	cfg, err := loadSearchConfig(dir)
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, project := range []string{"", "Q", "owner-dialog-v1", "P/other"} {
		if v, err := cfg.embed(ctx, dir, project, []string{"query: denied"}); err == nil || v != nil {
			t.Fatalf("unexpected permission %q", project)
		}
	}
	bad := func(d string) {
		t.Helper()
		if _, err := loadSearchConfig(d); err == nil {
			t.Fatalf("accepted unauthorized configuration in %s", d)
		}
		if v, err := cfg.embed(ctx, d, "P", []string{"passage: denied"}); err == nil || v != nil {
			t.Fatal("stale grant")
		}
	}
	for _, p := range []string{"", "P*", "owner-card-v1", "owner-archive-v1", "Owner-Dialog-v1", " P"} {
		permitSearch(t, dir, socket, p)
		bad(dir)
	}
	for _, s := range []string{"http://localhost/embed", "relative", path} {
		permitSearch(t, dir, s, "P")
		bad(dir)
	}
	for _, raw := range []string{
		`{"version":2,"socket":"SOCKET","projects":["P"]}`,
		`{"version":1,"socket":"SOCKET","projects":["P"],"extra":true}`,
		`{"version":1,"socket":"SOCKET","projects":["Q"],"projects":["P"]}`,
		`{"version":1,"socket":"SOCKET","projects":["P"]}{}`,
	} {
		put(t, dir, "search.json", []byte(strings.ReplaceAll(raw, "SOCKET", socket)))
		bad(dir)
	}
	link := filepath.Join(dir, "link")
	must(t, os.Symlink(socket, link))
	permitSearch(t, dir, link, "P")
	bad(dir)
	must(t, os.Remove(link))
	must(t, os.Symlink(filepath.Dir(socket), link))
	permitSearch(t, dir, filepath.Join(link, "tei.sock"), "P")
	bad(dir)
	permitSearch(t, dir, socket, "P")
	must(t, os.Chmod(path, 0644))
	bad(dir)
	must(t, os.Chmod(path, 0600))
	must(t, os.Rename(path, path+".orig"))
	must(t, os.Symlink(path+".orig", path))
	bad(dir)
	must(t, os.Remove(path))
	must(t, os.Rename(path+".orig", path))
	must(t, os.Remove(link))
	must(t, os.Symlink(dir, link))
	bad(link)
	if os.Geteuid() == 0 {
		for _, target := range []string{path, socket} {
			must(t, os.Chown(target, 1, -1))
			bad(dir)
			must(t, os.Chown(target, 0, -1))
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("denied requests reached server: %d", calls.Load())
	}
	if _, err = cfg.embed(ctx, dir, "P", []string{"query: allowed"}); err == nil || calls.Load() != 1 {
		t.Fatalf("redirect followed or accepted: calls=%d err=%v", calls.Load(), err)
	}
}

func TestSearchProviderProtocol(t *testing.T) {
	dir := searchTestDir(t)
	inputs := []string{"passage: точный текст", "passage: another"}
	var calls atomic.Int32
	socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Inputs              []string
			Normalize, Truncate bool
		}
		if r.Method != "POST" || r.URL.RequestURI() != "/embed" || r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&body) != nil || !body.Normalize || !body.Truncate || !slices.Equal(body.Inputs, inputs) {
			t.Error("unexpected TEI request")
		}
		vectors := make([][384]float32, 2)
		vectors[0][1], vectors[1][3] = 1, -1
		switch calls.Add(1) {
		case 2:
			w.WriteHeader(http.StatusCreated)
		case 3:
			if err := os.Remove(filepath.Join(dir, "search.json")); err != nil {
				t.Error(err)
			}
		}
		json.NewEncoder(w).Encode(vectors)
	})
	permitSearch(t, dir, socket, "P")
	cfg, err := loadSearchConfig(dir)
	must(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	v, err := cfg.embed(ctx, dir, "P", inputs)
	must(t, err)
	if len(v) != 2 || v[0][1] != 1 || v[1][3] != -1 {
		t.Fatal("lost vector order")
	}
	for _, failure := range []string{"non-200", "revoked", "removed"} {
		if v, err := cfg.embed(ctx, dir, "P", inputs); err == nil || v != nil {
			t.Fatal(failure)
		}
	}
	if calls.Load() != 3 {
		t.Fatal("sent after revocation")
	}
}

func TestSearchProviderInvalidVectors(t *testing.T) {
	valid := "[[1" + strings.Repeat(",0", 383) + "]]"
	for _, s := range []string{"[]", "[[1]]", valid + "[]", strings.Replace(valid, ",0", ",null", 1), strings.Replace(valid, ",0", ",\"0\"", 1), strings.Replace(valid, "1", "0.9", 1), strings.Replace(valid, "1", "1e400", 1)} {
		if v, err := decodeSearchVectors([]byte(s), 1); err == nil || v != nil {
			t.Errorf("accepted invalid vector: %.35s", s)
		}
	}
	if _, err := decodeSearchVectors([]byte(valid), 2); err == nil {
		t.Fatal("accepted missing second vector")
	}
}

// SPEC:hybrid-search/доступность/зависание-сервера
func TestSearchProviderSingleDeadline(t *testing.T) {
	for _, phase := range []string{"headers", "partial-body"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			dir := searchTestDir(t)
			disconnected := make(chan struct{}, 1)
			var calls atomic.Int32
			socket := startSearchTEI(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				io.Copy(io.Discard, r.Body)
				if phase == "partial-body" {
					time.Sleep(time.Second)
					io.WriteString(w, "[[1")
					w.(http.Flusher).Flush()
				}
				select {
				case <-r.Context().Done():
					disconnected <- struct{}{}
				case <-time.After(11 * time.Second):
					t.Error("client did not cancel")
				}
			})
			permitSearch(t, dir, socket, "P")
			cfg, err := loadSearchConfig(dir)
			must(t, err)
			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), searchNetworkBudget)
			defer cancel()
			v, err := cfg.embed(ctx, dir, "P", []string{"query: test"})
			elapsed := time.Since(start)
			if err == nil || v != nil || ctx.Err() != context.DeadlineExceeded || elapsed < 1900*time.Millisecond || elapsed > 2500*time.Millisecond || calls.Load() != 1 {
				t.Fatalf("elapsed=%v calls=%d error=%v context=%v", elapsed, calls.Load(), err, ctx.Err())
			}
			select {
			case <-disconnected:
			case <-time.After(time.Second):
				t.Fatal("socket was not closed")
			}
		})
	}
}

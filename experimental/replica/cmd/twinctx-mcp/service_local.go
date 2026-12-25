//go:build sqlite_fts5

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

var errLocalService = errors.New("TwinCtx service unavailable")

func localInputLimit(mode string) int64 {
	switch mode {
	case "stdio":
		return 1 << 20
	case "maintenance:facts":
		return factInputLimit
	case "import":
		return exportLimit
	case "generic":
		return turnLimit
	case "hermes", "codex":
		return 16 << 20
	case "flush", "index", "maintenance:stats", "maintenance:check", "maintenance:audit", "maintenance:quarantine", "maintenance:restore", "maintenance:quarantine-tests", "maintenance:restore-tests":
		return 0
	default:
		return -1
	}
}

// Only the private Unix socket exposes this handler. Telegram identity is
// supplied by the trusted hook process, never by the JSON event.
func localHandler(dir string) http.Handler {

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mode := r.Header.Get("X-TwinCtx-Mode")
		chat := r.Header.Get("X-TwinCtx-Chat")
		limit := localInputLimit(mode)
		if r.Method != "POST" || r.URL.Path != "/local" || r.Host != "localhost" || len(r.Header.Values("Origin")) > 0 || limit < 0 || len(chat) > 128 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
		if err != nil {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		if mode == "stdio" && bytes.Contains(body, []byte{'\n'}) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var result bytes.Buffer
		if r.Context().Err() != nil || executeLocal(dir, mode, chat, bytes.NewReader(body), &result) != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(result.Bytes())
	})
}

func proxyLocal(dir, mode string, in io.Reader, out io.Writer) error {
	limit := localInputLimit(mode)
	if !privateDir(dir) || limit < 0 {
		return errLocalService
	}
	path := filepath.Join(dir, "service.sock")
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm()&0077 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return errLocalService
	}
	// No retries after an ambiguous write, even if the server disappears.
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			d := net.Dialer{Timeout: time.Second}
			return d.DialContext(ctx, "unix", path)
		},
	}
	timeout := 5 * time.Minute
	if mode == "codex" || mode == "hermes" || mode == "generic" {
		timeout = 3 * time.Second
	}
	client := &http.Client{Timeout: timeout, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	send := func(input []byte) error {
		req, err := http.NewRequest("POST", "http://localhost/local", bytes.NewReader(input))
		if err != nil {
			return errLocalService
		}
		req.Header.Set("X-TwinCtx-Mode", mode)
		if mode == "hermes" {
			chat := os.Getenv("HERMES_SESSION_CHAT_ID")
			if strings.TrimSpace(chat) != chat || len(chat) > 128 {
				return errLocalService
			}
			req.Header.Set("X-TwinCtx-Chat", chat)
		}
		resp, err := client.Do(req)
		if err != nil {
			return errLocalService
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return errLocalService
		}
		_, err = io.Copy(out, resp.Body)
		return err
	}
	if mode == "stdio" {
		scanner := bufio.NewScanner(in)
		scanner.Buffer(nil, int(limit))
		for scanner.Scan() {
			if err := send(scanner.Bytes()); err != nil {
				return err
			}
		}
		return scanner.Err()
	}
	if limit == 0 {
		return send(nil)
	}
	data, err := io.ReadAll(io.LimitReader(in, limit+1))
	if err != nil || int64(len(data)) > limit {
		return errLocalService
	}
	return send(data)
}

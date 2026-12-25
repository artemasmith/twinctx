//go:build sqlite_fts5

package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Requests share a timer. Retain no references to replica contents and
// release idle heap pages only after the last burst of index rebuilds.
func delayedRelease(delay time.Duration, release func()) func() {
	var mu sync.Mutex
	var pending *time.Timer
	return func() {
		mu.Lock()
		defer mu.Unlock()
		if pending == nil {
			pending = time.AfterFunc(delay, release)
		} else {
			pending.Reset(delay)
		}
	}
}

var releaseSnapshot = delayedRelease(8*time.Second, debug.FreeOSMemory)

func listenMCP(port int) (net.Listener, error) {
	return net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(port))
}

func runDaemon(dir string) error {
	lock, err := os.OpenFile(filepath.Join(dir, "service.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if !privateImportFile(lock) || syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return errors.New("service locked")
	}
	var cfg struct {
		Port  int
		Token string
	}
	if err = readHealthJSON(filepath.Join(dir, "service.json"), &cfg); err != nil {
		return err
	}
	slots := make(chan struct{}, 16)
	done := make(chan error, 2)
	serveOn := func(l net.Listener, h http.Handler) {
		srv := &http.Server{ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 5 * time.Minute, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16384,
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case slots <- struct{}{}:
					defer func() { <-slots }()
				default:
					http.Error(w, "busy", 503)
					return
				}
				h.ServeHTTP(w, r)
			})}
		go func() { done <- srv.Serve(l) }()
	}
	var tcp net.Listener
	if cfg.Port != 0 {
		if _, err = hex.DecodeString(cfg.Token); err != nil || len(cfg.Token) != 64 {
			return errors.New("invalid service secret")
		}
		tcp, err = listenMCP(cfg.Port)
		if err != nil {
			return err
		}
		defer tcp.Close()
	}
	path := filepath.Join(dir, "service.sock")
	if st, e := os.Lstat(path); e == nil {
		if st.Mode()&os.ModeSocket == 0 || st.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
			return errors.New("unsafe socket")
		}
		if err = os.Remove(path); err != nil {
			return err
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	local, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer local.Close()
	if err = os.Chmod(path, 0600); err != nil {
		return err
	}
	if tcp != nil {
		serveOn(tcp, mcpHandler(dir, tcp.Addr().String(), cfg.Token))
	}
	serveOn(local, localHandler(dir))
	return <-done
}

// The daemon and standalone clients share one dispatcher. Only local
// transports can select administrative operations or supply session identity.
func executeLocal(dir, mode, chatID string, in io.Reader, out io.Writer) error {
	switch mode {
	case "stdio":
		return serve(dir, in, out)
	case "generic":
		return runGeneric(dir, in, out)
	case "codex", "hermes":
		runRecallAs(dir, mode, chatID, in, out)
		return nil
	case "import":
		cfg, _ := memoryMode(dir)
		if !cfg.Enabled {
			return errors.New("memory disabled")
		}
		return importMemory(dir, in)
	case "flush":
		return flushMemory(dir)
	case "index":
		stats, err := indexVault(dir)
		if err != nil {
			writeVaultHealth(dir, false)
			return err
		}
		if !writeVaultHealth(dir, true) {
			return errors.New("vault health unavailable")
		}
		return json.NewEncoder(out).Encode(stats)
	case "maintenance:facts":
		return manageFacts(dir, in, out)
	case "maintenance:stats":
		r, err := readObservatory(dir)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(r)
	case "maintenance:check":
		// A daily check may audit a large snapshot even with a warm index.
		defer releaseSnapshot()
		r, err := monitorReplica(dir, notifyHealth)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(r)
	}
	if action, ok := strings.CutPrefix(mode, "maintenance:"); ok {
		defer releaseSnapshot()
		report, err := maintain(dir, action)
		if err != nil {
			return err
		}
		if action != "audit" && currentQuality(dir).Status == "unknown" {
			return errors.New("index refresh pending")
		}
		return json.NewEncoder(out).Encode(report)
	}
	return errors.New("unknown mode")
}

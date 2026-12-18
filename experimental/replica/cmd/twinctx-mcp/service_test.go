//go:build sqlite_fts5

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

var testServiceToken = func() string {
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(key[:])
}()

func startTestDaemon(t *testing.T, bin, dir string, port int) func() {
	t.Helper()
	put(t, dir, "service.json", encode(t, object{"token": testServiceToken, "port": port}))
	cmd := exec.Command(bin, "-dir", dir, "-daemon")
	cmd.Stderr = os.Stderr
	must(t, cmd.Start())
	stop := sync.OnceFunc(func() { cmd.Process.Kill(); cmd.Wait() })
	t.Cleanup(stop)
	for i := 0; i < 150; i++ {
		c, err := net.DialTimeout("unix", filepath.Join(dir, "service.sock"), 50*time.Millisecond)
		if err == nil {
			c.Close()
			return stop
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("daemon unavailable")
	return stop
}

// SPEC:service/context/singleton
func TestServiceSingleton(t *testing.T) {
	bin, dir, other := maintenanceBin(t), readyReplica(t), readyReplica(t)
	stop := startTestDaemon(t, bin, dir, 0)
	startTestDaemon(t, bin, other, 0)
	put(t, dir, "service.json", encode(t, object{"port": 36499, "token": testServiceToken}))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := exec.CommandContext(ctx, bin, "-daemon", "-dir", dir).Run(); err == nil || ctx.Err() != nil {
		t.Fatal("second daemon not refused", err)
	}
	c := connect(t, dir, bin)
	saved := c.call("remember", object{"text": "isolatedsingleton"}, false)
	c.hits(object{"query": "isolatedsingleton"}, Fact{saved.ID, "isolatedsingleton", ""})
	stop()
	independent := connect(t, other, bin)
	independent.hits(object{"query": "isolatedsingleton"})
	independent.hits(object{"query": "Lumena123"}, Fact{"one", "Тестовый макет Lumena123 имеет обозначение XQ459.", ""})
	startTestDaemon(t, bin, dir, 0)
	connect(t, dir, bin).hits(object{"query": "isolatedsingleton"}, Fact{saved.ID, "isolatedsingleton", ""})
}

// SPEC:service/context/clients
func TestServiceClients(t *testing.T) { checkServiceClients(t) }

// SPEC:service/context/local
func TestServiceLocal(t *testing.T) { checkServiceLocal(t) }

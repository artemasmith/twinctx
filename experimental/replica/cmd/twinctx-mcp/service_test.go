//go:build sqlite_fts5

package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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

// SPEC:performance/context/resources
func TestPerformanceResources(t *testing.T) {
	db, err := openIndex(replica(t))
	must(t, err)
	defer db.Close()
	_, err = db.Exec("INSERT INTO docs(hash,id,text,project,replaces) VALUES('1','prior','private history','',''),('2','unrelated','unrelated body','',''); INSERT INTO visibility VALUES('1',0,0,'incomplete_history'),('2',0,99,'verified')")
	must(t, err)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("private history")))
	hits, err := historyHits(db, digest, "", 1)
	must(t, err)
	if len(hits) != 1 || hits[0]["id"] != "prior" {
		t.Fatal(hits)
	}
	for _, tc := range [][2]string{{strings.Repeat("0", 64), ""}, {digest, "other"}} {
		got, err := historyHits(db, tc[0], tc[1], 1)
		must(t, err)
		if len(got) != 0 {
			t.Fatal(got)
		}
	}
	rows, err := db.Query("EXPLAIN QUERY PLAN " + historyByDigest)
	must(t, err)
	defer rows.Close()
	var plan string
	for rows.Next() {
		var x, y, z int
		var detail string
		must(t, rows.Scan(&x, &y, &z, &detail))
		plan += detail + "\n"
	}
	must(t, rows.Err())
	if strings.Contains(plan, "SCAN d ") || !strings.Contains(plan, "SEARCH d ") || !strings.Contains(plan, "history_only") {
		t.Fatal(plan)
	}

	events := make(chan struct{}, 100)
	reset := delayedRelease(100*time.Millisecond, func() { events <- struct{}{} })
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); reset() }()
	}
	wg.Wait()
	for pass := 0; pass < 2; pass++ {
		select {
		case <-events:
		case <-time.After(3 * time.Second):
			t.Fatal("unreleased")
		}
		if len(events) != 0 {
			t.Fatal("release not coalesced")
		}
		if pass == 0 {
			reset()
		}
	}
}

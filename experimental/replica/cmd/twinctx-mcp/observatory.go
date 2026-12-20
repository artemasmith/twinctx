//go:build sqlite_fts5

package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

type operationStats struct {
	Calls       int64    `json:"calls"`
	Errors      int64    `json:"errors"`
	Empty       int64    `json:"empty"`
	Items       int64    `json:"items"`
	TotalUS     int64    `json:"total_us"`
	MaxUS       int64    `json:"max_us"`
	LatencyBins [5]int64 `json:"latency_bins"`
}
type statsReport struct {
	Version    int                       `json:"version"`
	SinceUTC   string                    `json:"since_utc"`
	Operations map[string]operationStats `json:"operations"`
}

// A service owns one private replica. Serialize its tiny transactions so
// concurrent requests never contend with one another for the writer lock.
var statsMu sync.Mutex

// A single bounded handle keeps hot updates off the connection setup path.
// All access, including invalidation, is guarded by statsMu.
type statsHandle struct {
	db   *sql.DB
	path string
	info os.FileInfo
}

var cachedStats statsHandle

func closeStats() {
	if cachedStats.db != nil {
		cachedStats.db.Close()
		cachedStats = statsHandle{}
	}
}

func safeStatsFile(info os.FileInfo) bool {
	if info == nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return false
	}
	st := info.Sys().(*syscall.Stat_t)
	return st.Nlink == 1 && st.Uid == uint32(os.Geteuid())
}

func openObservatory(dir string) (*sql.DB, error) {
	if !privateDir(dir) {
		closeStats()
		return nil, os.ErrPermission
	}
	path, err := filepath.Abs(filepath.Join(dir, "stats.db"))
	if err != nil {
		return nil, err
	}
	var same bool
	for _, suffix := range []string{"", "-shm", "-wal", "-journal"} {
		info, e := os.Lstat(path + suffix)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil || !safeStatsFile(info) {
			closeStats()
			return nil, os.ErrPermission
		}
		if suffix == "" && cachedStats.path == path && os.SameFile(cachedStats.info, info) {
			same = true
		}
	}
	if same {
		return cachedStats.db, nil
	}
	// Never replay a detached database's pending pages against its replacement.
	if cachedStats.path == path {
		var busy, pages, flushed int
		err = cachedStats.db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &pages, &flushed)
		if err != nil || busy != 0 {
			closeStats()
			return nil, errors.New("stats checkpoint failed")
		}
	}
	closeStats()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	f.Close()
	if err != nil || !safeStatsFile(info) {
		return nil, os.ErrPermission
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "mode=rw&_busy_timeout=25&_synchronous=NORMAL&_journal_mode=WAL"}
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(`PRAGMA wal_autocheckpoint=32; CREATE TABLE IF NOT EXISTS operations (
 op TEXT PRIMARY KEY, since TEXT, calls INTEGER, errors INTEGER, empty INTEGER, items INTEGER,
 total_us INTEGER, max_us INTEGER, b0 INTEGER, b1 INTEGER, b2 INTEGER, b3 INTEGER, b4 INTEGER
 ) WITHOUT ROWID`); err != nil {
		db.Close()
		return nil, err
	}
	cachedStats = statsHandle{db, path, info}
	return db, nil
}

// No user-provided string is persisted, even if a client sends a fake tool name.
func statsKey(op string) string {
	switch op {
	case "twinctx_search", "twinctx_neighbors", "twinctx_semantic_search", "twinctx_remember", "twinctx_semantic_save", "recall_codex", "recall_hermes", "dialog_rejected", "dialog_capture", "dialog_hint":
		return op
	}
	return "unknown"
}
func observeCall(dir string, params json.RawMessage, result object, elapsed time.Duration) {
	var call struct{ Name string }
	if json.Unmarshal(params, &call) != nil || !strings.HasPrefix(call.Name, "twinctx_") {
		call.Name = "unknown"
	}
	var items int
	switch a := result["hits"].(type) {
	case []Fact:
		items = len(a)
	case []object:
		items = len(a)
	}
	if call.Name == "twinctx_neighbors" {
		in, _ := result["incoming"].([]string)
		out, _ := result["outgoing"].([]string)
		items = len(in) + len(out)
	}
	recordStats(dir, call.Name, result["error"] != nil, items, elapsed)
}

func recordStats(dir, op string, failed bool, items int, elapsed time.Duration) {
	op = statsKey(op)
	empty := !failed && items == 0 && op != "twinctx_remember" && op != "twinctx_semantic_save" && op != "unknown" && op != "dialog_rejected" && op != "dialog_capture"
	us := elapsed.Microseconds()
	var bins [5]int
	i := 0
	for _, ms := range [...]int{5, 25, 100, 500} {
		if elapsed <= time.Duration(ms)*time.Millisecond {
			break
		}
		i++
	}
	bins[i] = 1
	statsMu.Lock()
	defer statsMu.Unlock()
	db, err := openObservatory(dir)
	if err != nil {
		return
	}

	// Telemetry failures must not affect the operation or disclose backend errors.
	_, err = db.Exec(`INSERT INTO operations VALUES(?,?,1,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT(op) DO UPDATE SET
 calls=calls+1, errors=errors+excluded.errors, empty=empty+excluded.empty,
 items=items+excluded.items, total_us=total_us+excluded.total_us, max_us=max(max_us,excluded.max_us),
 b0=b0+excluded.b0,b1=b1+excluded.b1,b2=b2+excluded.b2,b3=b3+excluded.b3,b4=b4+excluded.b4`,
		op, time.Now().UTC().Format(time.RFC3339), failed, empty, items, us, us, bins[0], bins[1], bins[2], bins[3], bins[4])
	if err != nil {
		closeStats()
	}
}

func readObservatory(dir string) (report statsReport, err error) {
	report = statsReport{Version: 1, Operations: map[string]operationStats{}}
	statsMu.Lock()
	defer statsMu.Unlock()
	db, err := openObservatory(dir)
	if err != nil {
		return report, err
	}
	defer func() {
		if err != nil {
			closeStats()
		}
	}()
	rows, err := db.Query("SELECT * FROM operations")
	if err != nil {
		return report, err
	}
	defer rows.Close()
	for rows.Next() {
		var op, since string
		var s operationStats
		b := &s.LatencyBins
		if err = rows.Scan(&op, &since, &s.Calls, &s.Errors, &s.Empty, &s.Items, &s.TotalUS, &s.MaxUS, &b[0], &b[1], &b[2], &b[3], &b[4]); err != nil {
			return report, err
		}
		if _, err = time.Parse(time.RFC3339, since); err != nil || statsKey(op) != op {
			return report, errors.New("invalid stats")
		}
		if report.SinceUTC == "" || since < report.SinceUTC {
			report.SinceUTC = since
		}
		report.Operations[op] = s
	}
	return report, rows.Err()
}

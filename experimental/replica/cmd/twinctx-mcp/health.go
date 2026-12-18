//go:build sqlite_fts5

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"time"
)

type healthCounts struct {
	ArchiveTexts int   `json:"archive_texts,omitempty"`
	Records      int   `json:"records"`
	Duplicates   int   `json:"duplicates"`
	DataBytes    int64 `json:"data_bytes"`
	IndexBytes   int64 `json:"index_bytes"`
}
type healthReport struct {
	healthCounts
	Growth    healthCounts `json:"growth"`
	Status    string       `json:"status"`
	Issue     string       `json:"issue"`
	Checked   time.Time    `json:"checked_utc"`
	AuditDay  string       `json:"audit_day"`
	SyncOK    bool         `json:"sync_ok"`
	Fresh     bool         `json:"fresh"`
	Conflicts int          `json:"conflicts"`
	Missing   int          `json:"missing"`
	Ambiguous int          `json:"ambiguous"`
	Overlap   int          `json:"overlap"`
	SearchUS  int64        `json:"search_us"`
	RSSBytes  int64        `json:"peak_rss_bytes"`
}

func notifyHealth(issue string) error {
	if runtime.GOOS != "darwin" {
		_, err := fmt.Fprintln(os.Stderr, "TwinCtx health:", issue)
		return err
	}
	msg := map[string]string{"sync": "Ошибка или задержка синхронизации", "recovered": "Работа памяти восстановлена", "integrity": "Проверка целостности не пройдена", "conflict": "Найдены конфликты памяти", "vault": "Индекс заметок устарел"}[issue]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "/usr/bin/osascript", "-e", `display notification "`+msg+`" with title "TwinCtx"`).Run()
}
func readHealthJSON(path string, dst any) error {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	if !privateImportFile(f) {
		return errors.New("invalid health file")
	}
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(data) > 65536 {
		return errors.New("health read failed")
	}
	return json.Unmarshal(data, dst)
}
func monitorReplica(dir string, notify func(string) error) (healthReport, error) {
	var prev healthReport
	if !privateDir(dir) {
		return prev, errors.New("insecure directory")
	}
	lock, err := os.OpenFile(filepath.Join(dir, "health.lock"), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return prev, err
	}
	defer lock.Close()
	if !privateImportFile(lock) {
		return prev, errors.New("unsafe health lock")
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return prev, err
	}
	path := filepath.Join(dir, "health.json")
	if err = readHealthJSON(path, &prev); err != nil && !os.IsNotExist(err) {
		return prev, errors.New("invalid health checkpoint")
	}
	r := healthReport{Checked: time.Now().UTC(), AuditDay: prev.AuditDay, Status: "green"}
	var delivery struct {
		OK  bool
		UTC time.Time
	}
	if readHealthJSON(filepath.Join(dir, "status.json"), &delivery) == nil {
		r.SyncOK = delivery.OK
		age := r.Checked.Sub(delivery.UTC)
		r.Fresh = age >= 0 && age <= 10*time.Minute
	}
	day := r.Checked.Format(time.DateOnly)
	if err = r.measure(dir, day != prev.AuditDay); err != nil {
		r.Issue = "integrity"
		r.healthCounts = prev.healthCounts
		r.AuditDay = ""
	} else {
		r.AuditDay = day
		switch {
		case !r.SyncOK || !r.Fresh:
			r.Issue = "sync"
		case vaultHealth(dir) == "red":
			r.Issue = "vault"
		case r.Conflicts > 0 || r.Ambiguous > 0 || r.Missing > 0:
			r.Issue = "conflict"
		}
	}
	if r.Issue != "" {
		r.Status = "red"
	}
	if r.Issue == "conflict" {
		r.Status = "review"
	}
	if !prev.Checked.IsZero() {
		r.Growth = healthCounts{r.ArchiveTexts - prev.ArchiveTexts, r.Records - prev.Records, r.Duplicates - prev.Duplicates, r.DataBytes - prev.DataBytes, r.IndexBytes - prev.IndexBytes}
	}
	event := r.Issue
	if (event == "" && prev.Issue != "") || (prev.Status == "red" && r.Status == "review") {
		event = "recovered"
	}
	changed := r.Issue != prev.Issue || (event == "conflict" && (r.Conflicts > prev.Conflicts || r.Ambiguous > prev.Ambiguous || r.Missing > prev.Missing))
	tmp, err := os.CreateTemp(dir, ".health-")
	if err != nil {
		return r, err
	}
	defer os.Remove(tmp.Name())
	if err = json.NewEncoder(tmp).Encode(r); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return r, err
	}
	if changed {
		if err = notify(event); err != nil {
			return r, err
		}
	}
	return r, os.Rename(tmp.Name(), path)
}

func (r *healthReport) measure(dir string, daily bool) error {
	start := time.Now()
	_, err := search(dir, "twinctxhealthprobe", "", 1)
	r.SearchUS = time.Since(start).Microseconds()
	if err != nil {
		return err
	}
	q := currentQuality(dir)
	if q.Status == "unknown" {
		return errors.New("quality unavailable")
	}
	if daily {
		if _, err = maintain(dir, "audit"); err != nil {
			return err
		}
	}
	db, err := openIndex(dir)
	if err != nil {
		return err
	}
	defer db.Close()
	if r.ArchiveTexts, err = archiveCount(db); err != nil {
		return err
	}
	if daily {
		var result string
		if db.QueryRow("PRAGMA quick_check").Scan(&result) != nil || result != "ok" {
			return errors.New("integrity failure")
		}
	}
	var seq int
	var dbName, index string
	if err = db.QueryRow("PRAGMA database_list").Scan(&seq, &dbName, &index); err != nil {
		return err
	}
	for _, path := range []string{index, index + "-wal", index + "-shm"} {
		if info, e := os.Stat(path); e == nil {
			r.IndexBytes += info.Size()
		}
	}
	r.Records = q.Total
	r.Conflicts = q.Conflicts
	r.Ambiguous = q.Ambiguous
	r.Missing = q.Missing
	// Replayed entries within the outbox count as duplicates. Union overlap
	// with an already delivered checkpoint is normal, and reported separately.
	box := filepath.Join(dir, "outbox.jsonl")
	state := filepath.Join(dir, "state.json")
	if info, e := os.Lstat(state); e == nil {
		if !info.Mode().IsRegular() {
			return errors.New("invalid state")
		}
		r.DataBytes += info.Size()
	}
	if info, e := os.Lstat(box); e == nil {
		if !info.Mode().IsRegular() {
			return errors.New("invalid journal")
		}
		r.DataBytes += info.Size()
		unique := map[string]json.RawMessage{}
		if err = addJournal(box, unique); err != nil {
			return err
		}
		f, e := os.OpenFile(box, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
		if e != nil {
			return e
		}
		defer f.Close()
		scanner := bufio.NewScanner(f)
		scanner.Buffer(nil, 8<<20)
		lines := 0
		for scanner.Scan() {
			if len(bytes.TrimSpace(scanner.Bytes())) > 0 {
				lines++
			}
		}
		if err = scanner.Err(); err != nil {
			return err
		}
		r.Duplicates = lines - len(unique)
		if len(unique) > 0 {
			var snapshot struct{ Records map[string]json.RawMessage }
			raw, e := os.ReadFile(state)
			if e != nil && !os.IsNotExist(e) {
				return e
			}
			if e == nil {
				if err = json.Unmarshal(raw, &snapshot); err != nil {
					return err
				}
				for k := range unique {
					if _, ok := snapshot.Records[k]; ok {
						r.Overlap++
					}
				}
			}
		}
	}
	var usage syscall.Rusage
	if err = syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return err
	}
	r.RSSBytes = usage.Maxrss
	if runtime.GOOS == "linux" {
		r.RSSBytes *= 1024
	}
	return nil
}

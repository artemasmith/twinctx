//go:build sqlite_fts5

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/artemasmith/twinctx/experimental/replica/policy"
	_ "github.com/mattn/go-sqlite3"
)

// Store the text once. Keep conflicting versions in the derived table so
// that the visibility check also considers versions that did not MATCH.
const indexSchema = `
CREATE TABLE IF NOT EXISTS snapshot_keys(singleton INTEGER PRIMARY KEY,snapshot TEXT,hashes BLOB,digest BLOB);
CREATE TABLE IF NOT EXISTS journal_prefix(singleton INTEGER PRIMARY KEY,snapshot TEXT,journal TEXT,marker TEXT,size INTEGER,digest BLOB);
CREATE TABLE IF NOT EXISTS quality_checkpoint_v3(singleton INTEGER PRIMARY KEY, snapshot TEXT, journal TEXT, marker TEXT, report BLOB);
CREATE TABLE IF NOT EXISTS policy_checkpoint(singleton INTEGER PRIMARY KEY, snapshot TEXT, journal TEXT);
CREATE TABLE IF NOT EXISTS visibility(hash TEXT PRIMARY KEY, start INTEGER NOT NULL, stop INTEGER NOT NULL, status TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS history_only ON visibility(hash) WHERE status='incomplete_history';
CREATE TABLE IF NOT EXISTS docs(
 hash TEXT NOT NULL UNIQUE, id TEXT NOT NULL, text TEXT NOT NULL,
 project TEXT NOT NULL, expires INTEGER, replaces TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS excluded_memory(hash TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS guard_quarantine BEFORE INSERT ON docs
 WHEN EXISTS(SELECT 1 FROM excluded_memory WHERE hash=new.hash)
 BEGIN SELECT RAISE(IGNORE); END;
CREATE TABLE IF NOT EXISTS excluded_tests(hash TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS guard_test_history BEFORE INSERT ON docs
 WHEN EXISTS(SELECT 1 FROM excluded_tests WHERE hash=new.hash)
 BEGIN SELECT RAISE(IGNORE); END;
CREATE INDEX IF NOT EXISTS by_id ON docs(id);
CREATE INDEX IF NOT EXISTS by_replacement ON docs(replaces) WHERE replaces <> '';
CREATE VIRTUAL TABLE IF NOT EXISTS words USING fts5(text, content='docs', tokenize='unicode61');
CREATE TRIGGER IF NOT EXISTS added AFTER INSERT ON docs BEGIN
 INSERT INTO words(rowid,text) VALUES(new.rowid,new.text);
END;
CREATE TRIGGER IF NOT EXISTS removed AFTER DELETE ON docs BEGIN
 INSERT INTO words(words,rowid,text) VALUES('delete',old.rowid,old.text);
END;`

const matchingDocs = `
FROM words JOIN docs d ON d.rowid=words.rowid LEFT JOIN visibility v ON v.hash=d.hash
WHERE words MATCH ?1 AND (?2='' OR d.project=?2)
 AND (?2<>'' OR d.project NOT IN ('owner-card-v1','owner-dialog-v1','owner-archive-v1'))`

const rankedSearch = `
SELECT d.id,CASE WHEN d.hash GLOB 'vault:*' THEN snippet(words,0,'','',' … ',48) ELSE d.text END,d.project,d.hash GLOB 'vault:*' ` + matchingDocs + `
 AND ((?5 AND d.hash GLOB 'vault:*') OR (v.status='verified' AND v.start<=?3 AND ?3<v.stop))
ORDER BY CASE WHEN ?2='owner-dialog-v1' THEN d.id END DESC,rank,d.id LIMIT ?4`

func search(dir, query, project string, limit int) ([]Fact, error) {
	hits, _, err := searchAt(dir, query, project, limit, time.Now().UnixMicro())
	return hits, err
}

func searchAt(dir, query, project string, limit int, at int64, supplement ...func(*sql.DB) error) ([]Fact, string, error) {
	hits := []Fact{}
	terms := scanTerms(query, -1)
	if len(terms) == 0 {
		return hits, "not_found", nil
	}
	// Only literal terms, even if the user types FTS syntax.
	match := `"` + strings.Join(terms, `" "`) + `"`
	return searchIndexAt(dir, project, limit, at, func(*sql.DB) (string, error) { return match, nil }, supplement...)
}

func openFreshIndex(dir string) (*sql.DB, error) {
	db, err := openIndex(dir)
	if err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 3; attempt++ {
		err = refreshIndex(db, dir)
		if !errors.Is(err, errSourcesChanged) {
			break
		}
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func searchIndexAt(dir, project string, limit int, at int64, buildMatch func(*sql.DB) (string, error), supplement ...func(*sql.DB) error) ([]Fact, string, error) {
	hits := []Fact{}
	db, err := openFreshIndex(dir)
	if err != nil {
		return nil, "degraded", err
	}
	defer db.Close()
	match, err := buildMatch(db)
	if err != nil || match == "" {
		if err != nil {
			return nil, "degraded", err
		}
		return hits, "not_found", nil
	}
	// This handle owns a single connection. Use a deferred read transaction
	// (db.Begin would take the immediate writer lock) for hits and their status.
	if _, err = db.Exec("BEGIN DEFERRED"); err != nil {
		return nil, "degraded", err
	}
	defer db.Exec("ROLLBACK")
	return searchSnapshot(db, dir, match, project, limit, at, supplement...)
}

// The caller owns a deferred read transaction. Never pass private project
// names from a public prompt into this helper.
func searchSnapshot(db *sql.DB, dir, match, project string, limit int, at int64, supplement ...func(*sql.DB) error) ([]Fact, string, error) {
	hits := []Fact{}
	hasSource := false
	rows, err := db.Query(rankedSearch, match, project, at, limit, vaultEnabled(dir))
	if err != nil {
		return nil, "degraded", err
	}
	defer rows.Close()
	for rows.Next() {
		var hit Fact
		var vault bool
		if err = rows.Scan(&hit.ID, &hit.Text, &hit.ProjectID, &vault); err != nil {
			return nil, "degraded", err
		}
		hasSource = hasSource || vault
		hits = append(hits, hit)
	}
	if err = rows.Err(); err != nil {
		return nil, "degraded", err
	}
	for _, read := range supplement {
		if err = read(db); err != nil {
			return nil, "degraded", err
		}
	}
	// Conflicts must be visible even when valid hits exhaust the limit.
	var problem string
	err = db.QueryRow(`SELECT COALESCE(v.status,'degraded') `+matchingDocs+`
 AND d.hash NOT GLOB 'vault:*' AND (v.status IS NULL OR v.status NOT IN ('verified','incomplete_history'))
 ORDER BY COALESCE(v.status,'degraded') DESC LIMIT 1`, match, project).Scan(&problem)
	if err == nil {
		return hits, problem, nil
	}
	if err != sql.ErrNoRows {
		return nil, "degraded", err
	}
	if len(hits) == 0 {
		return hits, "not_found", nil
	}
	if hasSource {
		return hits, "source_found", nil
	}
	return hits, "verified", nil
}

var errSourcesChanged = errors.New("replica changed while indexing")

func sourceStamp(path string) (string, error) {
	fi, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !fi.Mode().IsRegular() {
		return "", errors.New("invalid replica source")
	}
	return fmt.Sprintf("%d:%d:%d", fi.Sys().(*syscall.Stat_t).Ino, fi.Size(), fi.ModTime().UnixNano()), nil
}

func loadRecords(dir string) (map[string]json.RawMessage, error) {
	return loadReplica(dir, nil)
}

func loadReplica(dir string, tx *sql.Tx) (map[string]json.RawMessage, error) {
	state, box := filepath.Join(dir, "state.json"), filepath.Join(dir, "outbox.jsonl")
	snapshot, err := sourceStamp(state)
	if err != nil {
		return nil, err
	}
	journal, err := sourceStamp(box)
	if err != nil {
		return nil, err
	}
	records := map[string]json.RawMessage{}
	if snapshot != "" {
		keys, err := scanSnapshot(state, nil, records)
		if err != nil {
			return nil, err
		}
		if tx != nil {
			if err = saveSnapshotKeys(tx, snapshot, keys); err != nil {
				return nil, err
			}
		}
	}
	if journal != "" {
		if err = addJournal(box, records); err != nil {
			return nil, err
		}
	}
	return records, nil
}

type indexVersion struct{ snapshot, journal, marker string }

func readVersion(dir string) (indexVersion, error) {
	var v indexVersion
	for _, file := range []struct {
		name  string
		stamp *string
	}{
		{"state.json", &v.snapshot}, {"outbox.jsonl", &v.journal}, {"quarantine.json", &v.marker},
	} {
		stamp, err := sourceStamp(filepath.Join(dir, file.name))
		if err != nil {
			return v, err
		}
		*file.stamp = stamp
	}
	tests, e := sourceStamp(filepath.Join(dir, testMarker))
	if e != nil {
		return v, e
	}
	v.marker += "|archive1|" + tests
	return v, nil
}

func refreshIndex(db *sql.DB, dir string) error {
	// A legacy reader can advance policy_checkpoint without applying quarantine.
	// Bind the maintenance report to the exact version actually indexed here.
	var cached indexVersion
	const query = "SELECT snapshot,journal,marker FROM quality_checkpoint_v3 WHERE singleton=1"
	if db.QueryRow(query).Scan(&cached.snapshot, &cached.journal, &cached.marker) == nil {
		current, err := readVersion(dir)
		if err == nil && current == cached {
			return nil
		}
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	v, err := readVersion(dir)
	if err != nil {
		return err
	}
	var previous indexVersion
	err = tx.QueryRow(query).Scan(&previous.snapshot, &previous.journal, &previous.marker)
	verified := err == nil
	if verified && previous == v {
		return tx.Commit()
	}
	if err == sql.ErrNoRows {
		err = tx.QueryRow("SELECT snapshot,journal FROM policy_checkpoint WHERE singleton=1").Scan(&previous.snapshot, &previous.journal)
	}
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if (v.snapshot == "" && previous.snapshot != "") || (v.journal == "" && previous.journal != "") {
		return errors.New("replica source disappeared")
	}
	enabled, err := quarantineEnabled(dir, "quarantine.json", quarantineDecision)
	if err != nil {
		return err
	}
	tests, err := quarantineEnabled(dir, testMarker, testDecision)
	if err != nil {
		return err
	}
	prefix, tail, err := journalTail(tx, dir, previous, v)
	if err != nil {
		return err
	}
	var payload []byte
	if verified && previous.snapshot != v.snapshot && previous.marker == v.marker && previous.journal == v.journal {
		payload, err = coldAppend(tx, dir, previous, v, prefix)
		if err != nil {
			return err
		}
	}
	if tail != nil {
		payload, err = appendIndependent(tx, tail)
		if err != nil {
			return err
		}
	}
	if payload == nil {
		payload, err = rebuildIndex(tx, dir, previous, v, enabled, tests)
		if err != nil {
			return err
		}
	}
	if _, err = tx.Exec("INSERT OR REPLACE INTO journal_prefix VALUES(1,?,?,?,?,?)", v.snapshot, v.journal, v.marker, prefix.size, prefix.digest); err != nil {
		return err
	}
	if next, e := readVersion(dir); e != nil || v != next {
		return errSourcesChanged
	}
	if _, err = tx.Exec("INSERT OR REPLACE INTO quality_checkpoint_v3 VALUES(1,?,?,?,?)", v.snapshot, v.journal, v.marker, payload); err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT OR REPLACE INTO policy_checkpoint VALUES(1,?,?)", v.snapshot, v.journal); err != nil {
		return err
	}
	return tx.Commit()
}

func rebuildIndex(tx *sql.Tx, dir string, previous, v indexVersion, enabled, tests bool) ([]byte, error) {
	defer releaseSnapshot()
	records, err := loadReplica(dir, tx)
	if err != nil {
		return nil, err
	}
	if err = refreshArchive(tx, dir, records); err != nil {
		return nil, err
	}
	report, windows, err := inspectMemory(records, enabled, tests)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(report)
	if err != nil {
		return nil, err
	}
	// An already running pre-maintenance client may import the snapshot again.
	// Protect the shared index in the same transaction as the visibility change.
	if previous.marker != v.marker {
		// Keep an independent guard: pre-upgrade clients clear excluded_memory
		// when the original pilot marker changes.
		if _, err = tx.Exec("DELETE FROM excluded_tests"); err != nil {
			return nil, err
		}
		for _, hash := range report.excludedTests {
			if _, err = tx.Exec("INSERT INTO excluded_tests(hash) VALUES(?)", hash); err != nil {
				return nil, err
			}
		}
		if _, err = tx.Exec("DELETE FROM excluded_memory"); err != nil {
			return nil, err
		}
		if enabled {
			insert, e := tx.Prepare("INSERT INTO excluded_memory(hash) VALUES(?)")
			if e != nil {
				return nil, e
			}
			defer insert.Close()
			for _, hash := range report.excluded {
				if _, e = insert.Exec(hash); e != nil {
					return nil, e
				}
			}
		}
	}
	if err = updateWindows(tx, windows); err != nil {
		return nil, err
	}
	if err = applyDelta(tx, records); err != nil {
		return nil, err
	}
	return payload, nil
}

func currentQuality(dir string) quality {
	unknown := quality{Status: "unknown"}
	db, err := openIndex(dir)
	if err != nil {
		return unknown
	}
	defer db.Close()
	if refreshIndex(db, dir) != nil {
		return unknown
	}
	var raw []byte
	var report quality
	if db.QueryRow("SELECT report FROM quality_checkpoint_v3 WHERE singleton=1").Scan(&raw) != nil || json.Unmarshal(raw, &report) != nil || report.Status == "" {
		return unknown
	}
	return report
}

func addJournal(path string, records map[string]json.RawMessage) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		return err
	}
	return decodeJournal(f, records)
}
func decodeJournal(f io.Reader, records map[string]json.RawMessage) error {
	scanner := bufio.NewScanner(f)
	scanner.Buffer(nil, 8<<20)
	for scanner.Scan() {
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		// Match twinsync's canonical JSON, preserving large numbers and all metadata.
		var fields map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if !json.Valid(raw) || dec.Decode(&fields) != nil {
			return errors.New("invalid journal record")
		}
		b, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		records[fmt.Sprintf("%x", sha256.Sum256(b))] = b
	}
	return scanner.Err()
}

// Only changed windows and changed content touch the persistent index.
func updateWindows(tx *sql.Tx, windows map[string]policy.Window) error {
	rows, err := tx.Query("SELECT hash,start,stop,status FROM visibility")
	if err != nil {
		return err
	}
	defer rows.Close()
	var removed []string
	for rows.Next() {
		var key string
		var w policy.Window
		if err := rows.Scan(&key, &w.Start, &w.End, &w.Status); err != nil {
			return err
		}
		if next, ok := windows[key]; !ok {
			removed = append(removed, key)
		} else if next == w {
			delete(windows, key)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, key := range removed {
		if _, err := tx.Exec("DELETE FROM visibility WHERE hash=?", key); err != nil {
			return err
		}
	}
	stmt, err := tx.Prepare("INSERT OR REPLACE INTO visibility VALUES(?,?,?,?)")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for key, w := range windows {
		if _, err := stmt.Exec(key, w.Start, w.End, w.Status); err != nil {
			return err
		}
	}
	return nil
}

// Consume the snapshot map, touching the FTS index only for changed rows.
func applyDelta(tx *sql.Tx, records map[string]json.RawMessage) error {
	rows, err := tx.Query("SELECT hash FROM docs WHERE hash NOT GLOB 'vault:*'")
	if err != nil {
		return err
	}
	defer rows.Close()
	var removed []string
	for rows.Next() {
		var hash string
		if err = rows.Scan(&hash); err != nil {
			return err
		}
		if _, exists := records[hash]; exists {
			delete(records, hash)
		} else {
			removed = append(removed, hash)
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, hash := range removed {
		if _, err = tx.Exec("DELETE FROM docs WHERE hash=?", hash); err != nil {
			return err
		}
	}
	return insertDocs(tx, records)
}
func insertDocs(tx *sql.Tx, records map[string]json.RawMessage) error {
	insert, err := tx.Prepare("INSERT INTO docs(hash,id,text,project,expires,replaces) VALUES(?,?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer insert.Close()
	for hash, raw := range records {
		var d struct {
			Fact
			ValidTo    string `json:"valid_to"`
			Supersedes string `json:"supersedes"`
		}
		if err = json.Unmarshal(raw, &d); err != nil || d.ID == "" {
			return errors.New("invalid indexed fact")
		}
		if _, err = insert.Exec(hash, d.ID, d.Text, d.ProjectID, nil, d.Supersedes); err != nil {
			return err
		}
	}
	return nil
}

func openIndex(dir string) (*sql.DB, error) {
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("insecure replica directory")
	}
	name := "index.db"
	// Older warm MCP processes prune every non-journal row. Isolate their cache.
	if vaultEnabled(dir) {
		raw, e := readVaultFile(filepath.Join(dir, "vault.json"), true)
		if e != nil {
			return nil, e
		}
		// A changed vault must never expose a previous root's snapshot.
		name = fmt.Sprintf("index-vault-%x.db", sha256.Sum256(raw))
	}
	path, err := filepath.Abs(filepath.Join(dir, name))
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	info, err = f.Stat()
	f.Close()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("insecure index")
	}
	uri := url.URL{Scheme: "file", Path: path, RawQuery: "_busy_timeout=5000&_txlock=immediate&_journal_mode=WAL"}
	db, err := sql.Open("sqlite3", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(indexSchema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// searchSupplement holds no authoritative text. Resolve the vector references
// in the lexical snapshot, after the network call and before scoring.
type searchSupplement struct {
	dir, project, query string
	cfg                 searchConfig
	candidates          []vectorCandidate
	facts               []Fact
	version             indexVersion
	vaultStamp          string
	stop                int64
}

func newSearchSupplement(dir, project, query string) *searchSupplement {
	s := &searchSupplement{dir: dir, project: project, query: query}
	if project == "" || ownerArchiveProject(project) {
		return s
	}
	ctx, cancel := context.WithTimeout(context.Background(), searchNetworkBudget)
	defer cancel()
	cfg, err := loadSearchConfig(dir)
	if err == nil && cfg.allows(project) {
		s.cfg = cfg
		s.candidates = semanticPool(ctx, dir, project, query)
		if s.candidates != nil {
			s.version, err = readVersion(dir)
			if err != nil {
				s.candidates = nil
				return s
			}
			s.vaultStamp, err = sourceStamp(filepath.Join(dir, "vault.json"))
			if err != nil {
				s.candidates = nil
			}
		}
	}
	return s
}

func (s *searchSupplement) read(db *sql.DB) error {
	if s.candidates == nil || !s.cfg.unchanged(s.dir) {
		return nil
	}
	at := time.Now().UnixMicro()
	vault := vaultEnabled(s.dir)
	// A repeated heading identifies a group, not the topic within it.
	// For these queries use the visible FTS postings to require support
	// beyond the heading, even when the vector matched the heading alone.
	terms := scanTerms(s.query, 13)
	if len(terms) >= 3 && len(terms) <= 12 {
		prefix := `^"` + strings.Join(terms[:2], " ") + `"`
		const visible = ` AND ((?5 AND d.hash GLOB 'vault:*') OR (v.status='verified' AND v.start<=?3 AND ?3<v.stop))`
		var repeated bool
		err := db.QueryRow("SELECT EXISTS(SELECT 1 "+matchingDocs+visible+" LIMIT 1 OFFSET ?4)", prefix, s.project, at, 2, vault).Scan(&repeated)
		if err != nil {
			return nil
		}
		if repeated {
			match := prefix + ` AND ("` + strings.Join(terms[2:], `" OR "`) + `")`
			rows, err := db.Query("SELECT d.id, CASE WHEN d.hash GLOB 'vault:*' THEN snippet(words,0,'','',' … ',48) ELSE d.text END, d.project, v.stop "+matchingDocs+visible+" ORDER BY rank,d.id LIMIT ?4", match, s.project, at, 30, vault)
			if err != nil {
				return nil
			}
			defer rows.Close()
			var matches []Fact
			for rows.Next() {
				var f Fact
				var stop sql.NullInt64
				if rows.Scan(&f.ID, &f.Text, &f.ProjectID, &stop) != nil {
					return nil
				}
				if stop.Valid && (s.stop == 0 || stop.Int64 < s.stop) {
					s.stop = stop.Int64
				}
				matches = append(matches, f)
			}
			if rows.Err() == nil {
				s.facts = matches
			}
			return nil
		}
	}
	for _, c := range s.candidates {
		var f Fact
		var stop sql.NullInt64
		err := db.QueryRow(`SELECT d.id,d.text,d.project,v.stop FROM docs d LEFT JOIN visibility v ON v.hash=d.hash
 WHERE d.hash=? AND d.id=? AND d.project=? AND ((? AND d.hash GLOB 'vault:*')
 OR (v.status='verified' AND v.start<=?5 AND ?5<v.stop))`, c.Hash, c.ID, s.project, vault, at).Scan(&f.ID, &f.Text, &f.ProjectID, &stop)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			s.facts = nil
			return nil
		}
		if c.TextHash != fmt.Sprintf("%x", sha256.Sum256([]byte(f.Text))) {
			continue
		}
		if strings.HasPrefix(c.Hash, "vault:") {
			// A semantic hit has no FTS offset to center a snippet on.
			chars := 0
			for i := range f.Text {
				if chars == 1200 {
					f.Text = f.Text[:i] + " …"
					break
				}
				chars++
			}
		}
		if stop.Valid && (s.stop == 0 || stop.Int64 < s.stop) {
			s.stop = stop.Int64
		}
		s.facts = append(s.facts, f)
	}
	return nil
}

func (s *searchSupplement) current() bool {
	version, err := readVersion(s.dir)
	if err != nil || version != s.version {
		return false
	}
	vault, e := sourceStamp(filepath.Join(s.dir, "vault.json"))
	return e == nil && vault == s.vaultStamp && s.cfg.unchanged(s.dir) && (s.stop == 0 || time.Now().UnixMicro() < s.stop)
}

func (s *searchSupplement) fuse(status, query string, lexical []object, limit int) []object {
	if len(s.facts) == 0 || (status != "verified" && status != "source_found" && status != "not_found") || !s.current() {
		return lexical
	}
	merged := fuseHits(query, lexical, mergeSources(s.facts, nil, nil, len(s.facts)), limit)
	if !s.current() {
		return lexical
	}
	return merged
}

func searchPrimary(dir, query, project string, limit int) ([]Fact, error) {
	extra := newSearchSupplement(dir, project, query)
	facts, status, err := searchAt(dir, query, project, limit, time.Now().UnixMicro(), extra.read)
	if err != nil || len(extra.facts) == 0 {
		return facts, err
	}
	rows := extra.fuse(status, query, mergeSources(facts, nil, nil, limit), limit)
	out := make([]Fact, 0, len(rows))
	for _, h := range rows {
		out = append(out, Fact{ID: h["id"].(string), Text: h["text"].(string), ProjectID: h["project_id"].(string)})
	}
	return out, nil
}

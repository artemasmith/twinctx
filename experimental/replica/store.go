// Package replica experiments with local, trusted replicas of a revision graph.
package replica

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	_ "github.com/mattn/go-sqlite3"
)

var (
	ErrConflict   = errors.New("conflicting heads")
	ErrIntegrity  = errors.New("invalid event history")
	devicePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
)

func validDevice(d string) bool { return devicePattern.MatchString(d) }

type Event struct {
	Device                     string
	Seq                        int64
	Project, Object, Day, Text string
	Parents                    []string
}

func (e Event) ID() string { return e.Device + ":" + strconv.FormatInt(e.Seq, 10) }

type Store struct {
	db     *sql.DB
	device string
}

func Open(path, device string) (*Store, error) {
	if path == "" || !validDevice(device) {
		return nil, fmt.Errorf("invalid path or device")
	}
	if path != ":memory:" {
		abs, err := filepath.Abs(path)
		if err != nil {
			return nil, err
		}
		path = (&url.URL{Scheme: "file", Path: filepath.ToSlash(abs)}).String()
	}
	db, err := sql.Open("sqlite3", path+"?_txlock=immediate&_busy_timeout=5000&_journal_mode=WAL")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	// Payloads are immutable. Until is a derived cache of the first child day.
	_, err = db.Exec(`
        CREATE TABLE IF NOT EXISTS events (
            id TEXT PRIMARY KEY, device TEXT NOT NULL, seq INTEGER NOT NULL,
            project TEXT NOT NULL, object TEXT NOT NULL, day TEXT NOT NULL,
            until TEXT, payload BLOB NOT NULL, UNIQUE(device,seq)
        );
        CREATE INDEX IF NOT EXISTS history ON events(project,object,until);
    `)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db, device: device}, nil
}

func (s *Store) Close() error { return s.db.Close() }

type reader interface {
	Query(string, ...any) (*sql.Rows, error)
	QueryRow(string, ...any) *sql.Row
}

// No sequence gaps are accepted, so the cursor cannot drift from the journal.
func cursor(r reader, device string) (int64, error) {
	var seq int64
	err := r.QueryRow("SELECT coalesce(max(seq),0) FROM events WHERE device=?", device).Scan(&seq)
	return seq, err
}

func (s *Store) Cursor(device string) (int64, error) { return cursor(s.db, device) }

func read(r reader, filter string, args ...any) ([]Event, error) {
	rows, err := r.Query("SELECT payload FROM events "+filter+" ORDER BY device,seq", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var payload []byte
		var e Event
		if err := rows.Scan(&payload); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(payload, &e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) Events() ([]Event, error) { return read(s.db, "") }

func canonical(e Event) (Event, error) {
	_, err := time.Parse(time.DateOnly, e.Day)
	if err != nil || !validDevice(e.Device) || e.Seq < 1 || e.Project == "" || e.Object == "" ||
		!utf8.ValidString(e.Project) || !utf8.ValidString(e.Object) || !utf8.ValidString(e.Text) {
		return Event{}, fmt.Errorf("%w: invalid fields in %q", ErrIntegrity, e.ID())
	}
	e.Parents = append([]string(nil), e.Parents...)
	slices.Sort(e.Parents)
	for i, p := range e.Parents {
		if p == "" || (i > 0 && e.Parents[i-1] == p) {
			return Event{}, fmt.Errorf("%w: invalid parent list", ErrIntegrity)
		}
	}
	return e, nil
}

func insert(tx *sql.Tx, e Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT INTO events(id,device,seq,project,object,day,payload) VALUES(?,?,?,?,?,?,?)",
		e.ID(), e.Device, e.Seq, e.Project, e.Object, e.Day, b); err != nil {
		return err
	}
	for _, p := range e.Parents {
		// Arrival of a later sibling never extends a closed interval.
		if _, err = tx.Exec("UPDATE events SET until=? WHERE id=? AND (until IS NULL OR until>?)", e.Day, p, e.Day); err != nil {
			return err
		}
	}
	return nil
}

// Write requires all current heads, including both sides of a conflict.
func (s *Store) Write(project, object, day, text string, parents ...string) (Event, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return Event{}, err
	}
	defer tx.Rollback()
	seq, err := cursor(tx, s.device)
	if err != nil {
		return Event{}, err
	}
	e, err := canonical(Event{Device: s.device, Seq: seq + 1, Project: project, Object: object, Day: day, Text: text, Parents: parents})
	if err != nil {
		return Event{}, err
	}
	heads, err := read(tx, "WHERE project=? AND object=? AND until IS NULL", project, object)
	if err != nil {
		return Event{}, err
	}
	if len(heads) != len(e.Parents) {
		return Event{}, ErrConflict
	}
	for _, h := range heads {
		if _, ok := slices.BinarySearch(e.Parents, h.ID()); !ok {
			return Event{}, ErrConflict
		}
		if h.Day > day {
			return Event{}, fmt.Errorf("%w: child predates parent", ErrIntegrity)
		}
	}
	if err := insert(tx, e); err != nil {
		return Event{}, err
	}
	if err := tx.Commit(); err != nil {
		return Event{}, err
	}
	return e, nil
}

func sameEvent(a, b Event) bool {
	return a.Device == b.Device && a.Seq == b.Seq && a.Project == b.Project && a.Object == b.Object &&
		a.Day == b.Day && a.Text == b.Text && slices.Equal(a.Parents, b.Parents)
}

// Apply accepts an unordered batch. Dependencies include device order as well
// as revision parents. All checks and inserts share one SQLite write lock.
func (s *Store) Apply(batch []Event) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	existing, err := read(tx, "")
	if err != nil {
		return err
	}
	known := make(map[string]Event, len(existing)+len(batch))
	for _, e := range existing {
		known[e.ID()] = e
	}
	pending := make(map[string]bool)
	for _, item := range batch {
		e, err := canonical(item)
		if err != nil {
			return err
		}
		id := e.ID()
		if old, ok := known[id]; ok {
			if !sameEvent(old, e) {
				return fmt.Errorf("%w: changed event %s", ErrIntegrity, id)
			}
			continue
		}
		known[id] = e
		pending[id] = false
	}
	var visit func(string) error
	visit = func(id string) error {
		e, ok := known[id]
		if !ok {
			return fmt.Errorf("%w: missing dependency %s", ErrIntegrity, id)
		}
		visiting, newEvent := pending[id]
		if !newEvent {
			return nil
		}
		if visiting {
			return fmt.Errorf("%w: cycle at %s", ErrIntegrity, id)
		}
		pending[id] = true
		if e.Seq > 1 {
			prev := Event{Device: e.Device, Seq: e.Seq - 1}
			if err := visit(prev.ID()); err != nil {
				return err
			}
		}
		for _, p := range e.Parents {
			if err := visit(p); err != nil {
				return err
			}
			parent := known[p]
			if parent.Project != e.Project || parent.Object != e.Object || parent.Day > e.Day {
				return fmt.Errorf("%w: invalid parent %s of %s", ErrIntegrity, p, id)
			}
		}
		if err := insert(tx, e); err != nil {
			return err
		}
		delete(pending, id)
		return nil
	}
	for id := range pending {
		if err := visit(id); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Search returns every candidate for a matching conflicted object, together
// with ErrConflict. Filtering the heads by text first would hide conflicts.
func (s *Store) Search(project, day, query string) ([]Event, error) {
	filter := "WHERE until IS NULL"
	var args []any
	if day != "" {
		if _, err := time.Parse(time.DateOnly, day); err != nil {
			return nil, err
		}
		filter = "WHERE day<=? AND (until IS NULL OR until>?)"
		args = append(args, day, day)
	}
	if project != "" {
		filter += " AND project=?"
		args = append(args, project)
	}
	// Select matched objects in SQLite. Return all active heads for each of
	// those objects, even if only one side of a conflict matches the text.
	if query != "" {
		args = append(args, args...)
		args = append(args, query)
		filter += " AND (project,object) IN (SELECT project,object FROM events " +
			filter + " AND instr(json_extract(CAST(payload AS TEXT),'$.Text'),?)>0)"
	}
	heads, err := read(s.db, filter, args...)
	if err != nil {
		return nil, err
	}
	seen := make(map[[2]string]bool, len(heads))
	for _, e := range heads {
		key := [2]string{e.Project, e.Object}
		if seen[key] {
			return heads, ErrConflict
		}
		seen[key] = true
	}
	return heads, nil
}

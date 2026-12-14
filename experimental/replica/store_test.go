package replica

import (
	"errors"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
)

const (
	jan = "2026-01-01"
	feb = "2026-02-01"
	mar = "2026-03-01"
)

var (
	first     = Event{Device: "A", Seq: 1, Project: "p", Object: "R", Day: jan, Text: "pilot three"}
	left      = Event{Device: "A", Seq: 2, Project: "p", Object: "R", Day: feb, Text: "pilot five", Parents: []string{"A:1"}}
	right     = Event{Device: "B", Seq: 1, Project: "p", Object: "R", Day: feb, Text: "pilot seven", Parents: []string{"A:1"}}
	decision  = Event{Device: "A", Seq: 3, Project: "p", Object: "R", Day: mar, Text: "pilot five", Parents: []string{"A:2", "B:1"}}
	unrelated = Event{Device: "D", Seq: 1, Project: "other", Object: "R", Day: jan, Text: "pilot separate"}
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func node(t *testing.T, device string) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "node.db"), device)
	must(t, err)
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func checkEvents(t *testing.T, got []Event, want ...Event) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for _, e := range want {
		found := slices.ContainsFunc(got, func(g Event) bool {
			return g.Device == e.Device && g.Seq == e.Seq && g.Project == e.Project && g.Object == e.Object && g.Day == e.Day && g.Text == e.Text && slices.Equal(g.Parents, e.Parents)
		})
		if !found {
			t.Fatalf("missing %+v in %+v", e, got)
		}
	}
}

func write(t *testing.T, s *Store, e Event) {
	t.Helper()
	result, err := s.Write(e.Project, e.Object, e.Day, e.Text, e.Parents...)
	must(t, err)
	checkEvents(t, []Event{result}, e)
}

func journal(t *testing.T, s *Store, want ...Event) {
	t.Helper()
	got, err := s.Events()
	must(t, err)
	checkEvents(t, got, want...)
	for _, device := range []string{"A", "B", "D"} {
		var expected int64
		for _, e := range want {
			if e.Device == device {
				expected = max(expected, e.Seq)
			}
		}
		cursor, err := s.Cursor(device)
		must(t, err)
		if cursor != expected {
			t.Fatalf("cursor %s = %d, want %d", device, cursor, expected)
		}
	}
}

func search(t *testing.T, s *Store, project, day, query string, want ...Event) {
	t.Helper()
	rows, err := s.Search(project, day, query)
	if len(want) > 1 {
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("expected conflict, got %v", err)
		}
	} else {
		must(t, err)
	}
	checkEvents(t, rows, want...)
}

// SPEC:replica/replication/missingparent
func TestAtomicImport(t *testing.T) {
	s := node(t, "C")
	if err := s.Apply([]Event{unrelated, right}); err == nil {
		t.Fatal("missing parent accepted")
	}
	journal(t, s)
	search(t, s, "", jan, "pilot")
	for range 2 {
		must(t, s.Apply([]Event{unrelated, right, first}))
		journal(t, s, first, right, unrelated)
		search(t, s, "p", feb, "pilot", right)
		search(t, s, "other", feb, "pilot", unrelated)
	}
}

// SPEC:replica/replication/tamper
func TestIdentityConflict(t *testing.T) {
	s := node(t, "C")
	must(t, s.Apply([]Event{first}))
	changed := first
	changed.Text = "pilot forged"
	if err := s.Apply([]Event{unrelated, changed}); err == nil {
		t.Fatal("overwritten identity")
	}
	journal(t, s, first)
	search(t, s, "", jan, "pilot", first)
}

func TestInvalidAncestry(t *testing.T) {
	s := node(t, "C")
	wrongObject, wrongProject := right, right
	wrongObject.Object = "else"
	wrongProject.Project = "other"
	cycle := first
	cycle.Parents = []string{"B:1"}
	cycle.Day = feb
	gap := right
	gap.Seq = 2
	for _, batch := range [][]Event{{first, wrongObject}, {first, wrongProject}, {cycle, right}, {first, gap}} {
		if err := s.Apply(batch); err == nil {
			t.Fatalf("invalid batch accepted: %+v", batch)
		}
		journal(t, s)
	}
}

func checkResolved(t *testing.T, s *Store) {
	t.Helper()
	journal(t, s, first, left, right, decision)
	for _, project := range []string{"p", ""} {
		search(t, s, project, jan, "pilot", first)
		search(t, s, project, feb, "pilot", left, right)
		search(t, s, project, mar, "pilot", decision)
		search(t, s, project, "", "pilot", decision)
	}
	search(t, s, "other", mar, "pilot")
	search(t, s, "p", mar, "seven")
}

func TestOfflineHistory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sync.git")
	if out, err := exec.Command("git", "init", "--bare", dir).CombinedOutput(); err != nil {
		t.Fatalf("git init: %s: %v", out, err)
	}
	a, b := node(t, "A"), node(t, "B")

	// SPEC:replica/replication/replay
	write(t, a, first)
	must(t, a.Publish(dir))
	for range 2 {
		must(t, b.Pull(dir))
		journal(t, b, first)
		search(t, b, "p", jan, "pilot", first)
	}

	// SPEC:replica/history/fork
	write(t, a, left)
	write(t, b, right)
	search(t, a, "p", feb, "pilot", left)
	search(t, b, "p", feb, "pilot", right)
	must(t, a.Publish(dir))
	must(t, b.Publish(dir))
	for _, s := range []*Store{a, b} {
		must(t, s.Pull(dir))
		journal(t, s, first, left, right)
		search(t, s, "p", feb, "pilot", left, right)
		search(t, s, "p", feb, "five", left, right)
	}

	// SPEC:replica/history/resolve
	write(t, a, decision)
	must(t, a.Publish(dir))
	must(t, b.Pull(dir))
	checkResolved(t, a)
	checkResolved(t, b)

	// SPEC:replica/history/restore
	path := filepath.Join(t.TempDir(), "restore.db")
	c, err := Open(path, "C")
	must(t, err)
	must(t, c.Pull(dir))
	must(t, c.Close())
	restored, err := Open(path, "C")
	must(t, err)
	defer restored.Close()
	checkResolved(t, restored)
	must(t, restored.Pull(dir))
	checkResolved(t, restored)
}

func TestPublicationPreservesExistingBranch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sync.git")
	must(t, exec.Command("git", "init", "--bare", dir).Run())
	current, stale, divergent := node(t, "A"), node(t, "A"), node(t, "A")
	write(t, current, first)
	write(t, current, left)
	must(t, current.Publish(dir))
	must(t, current.Publish(dir))
	write(t, stale, first)
	write(t, divergent, first)
	other := left
	other.Text = "different"
	write(t, divergent, other)
	for _, s := range []*Store{stale, divergent} {
		if s.Publish(dir) == nil {
			t.Fatal("overwrote published history")
		}
	}
	c := node(t, "C")
	must(t, c.Pull(dir))
	journal(t, c, first, left)
}

func TestParallelWrites(t *testing.T) {
	s := node(t, "A")
	const n = 16
	results := make(chan error, n)
	for i := range n {
		go func() {
			_, err := s.Write("p", string(rune('a'+i)), jan, "parallel")
			results <- err
		}()
	}
	for range n {
		must(t, <-results)
	}
	got, err := s.Events()
	must(t, err)
	cursor, err := s.Cursor("A")
	must(t, err)
	if len(got) != n || cursor != n {
		t.Fatalf("events=%d cursor=%d", len(got), cursor)
	}
}

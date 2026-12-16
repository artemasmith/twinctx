package policy

import (
	"math"
	"slices"
	"testing"
	"time"
)

// SPEC:policy/memory/time
func TestParse(t *testing.T) {
	for input, want := range map[string]int64{
		"1970-01-01":                     0,
		"2026-02-01T01:00:00+03:00":      time.Date(2026, 1, 31, 22, 0, 0, 0, time.UTC).UnixMicro(),
		"1970-01-01T00:00:00.000123456Z": 123,
		"1969-12-31T23:00:00-01:00":      0,
	} {
		if got, err := Parse(input); err != nil || got != want {
			t.Errorf("Parse(%q) = %d, %v; want %d", input, got, err, want)
		}
	}
	for _, invalid := range []string{"", "2026-99-99", "2026-02-29", "0000-01-01", "0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00", "2026-01-01T00:00:00", "2026-01-01T1:00:00Z", "2026-01-01T01:00:00+24:00", "2026-01-01T01:00:00-01:60", "2026-01-01T01:00:00,2Z"} {
		if _, err := Parse(invalid); err == nil {
			t.Errorf("accepted %q", invalid)
		}
	}
}

// SPEC:policy/memory/versions
func TestVersionWindows(t *testing.T) {
	a := Record{ID: "a", Hash: "1", ValidFrom: "2026-01-01"}
	b := Record{ID: "b", Hash: "2", ValidFrom: "2026-02-01", ValidTo: "2026-03-01", Supersedes: "a"}
	c := Record{ID: "c", Hash: "3", ValidFrom: "2026-04-01", Supersedes: "b"}
	windows := Compile([]Record{c, a, b, b})
	for i, want := range []struct{ at, id string }{
		{"2025-12-31", ""}, {"2026-01-01", "1"}, {"2026-02-01T02:59:59+03:00", "1"},
		{"2026-02-01", "2"}, {"2026-03-01", ""}, {"2026-04-01", "3"},
	} {
		at, err := Parse(want.at)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		for hash, w := range windows {
			if w.Status != "verified" {
				t.Fatalf("unexpected status on %s: %s", hash, w.Status)
			}
			if w.Start <= at && at < w.End {
				got += hash
			}
		}
		if got != want.id {
			t.Errorf("case %d: got %q; want %q", i, got, want.id)
		}
	}
	tombstone := Record{ID: "removed", Hash: "4", Supersedes: "a", ValidTo: "1970-01-01T00:00:00Z"}
	closed := Compile([]Record{a, tombstone})
	if closed["1"].End != math.MinInt64 || closed["4"].End != 0 || closed["4"].Status != "verified" {
		t.Fatal(closed)
	}
}

// SPEC:policy/memory/conflict
func TestUnsafeFamily(t *testing.T) {
	a := Record{ID: "a", Hash: "1"}
	b := Record{ID: "b", Hash: "2", Supersedes: "a"}
	other := Record{ID: "a", Hash: "good", ProjectID: "Q"}
	for _, tc := range []struct {
		records []Record
		status  string
	}{
		{[]Record{a, b, {ID: "a", Hash: "3"}}, "ambiguous"},
		{[]Record{a, b, {ID: "c", Hash: "3", Supersedes: "a"}}, "ambiguous"},
		{[]Record{b}, "ambiguous"},
		{[]Record{b, {ID: "a", Hash: "3", Supersedes: "b"}}, "ambiguous"},
		{[]Record{a, b, {ID: "c", Hash: "3", Supersedes: "b", ValidFrom: "2026-99-99"}}, "degraded"},
		{[]Record{a, b, {ID: "c", Hash: "3", Supersedes: "a", ValidFrom: "2026-01-01", ValidTo: "2026-01-01"}}, "degraded"},
	} {
		for range 2 {
			windows := Compile(append(tc.records, other))
			if windows["good"].Status != "verified" {
				t.Fatalf("project isolation: %+v", windows)
			}
			for _, r := range tc.records {
				if windows[r.Hash].Status != tc.status {
					t.Errorf("record %+v: want %s, got %+v", r, tc.status, windows)
				}
			}
			slices.Reverse(tc.records)
		}
	}
}

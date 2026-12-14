package replica

import (
	"fmt"
	"path/filepath"
	"testing"
)

// Keep the dataset fixed between iterations. Neither test includes network I/O.
func BenchmarkReplica(b *testing.B) {
	s, err := Open(filepath.Join(b.TempDir(), "index.sqlite"), "A")
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	const day = "2026-01-01"
	batch := make([]Event, 1000)
	for i := range batch {
		batch[i] = Event{Device: "B", Seq: int64(i + 1), Project: "sample", Object: fmt.Sprint(i), Day: day, Text: fmt.Sprintf("pilot item %04d", i)}
	}
	if err := s.Apply(batch); err != nil {
		b.Fatal(err)
	}
	b.Run("Search1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			hits, err := s.Search("sample", day, "item 0999")
			if err != nil || len(hits) != 1 || hits[0].ID() != "B:1000" {
				b.Fatalf("search: %v, %v", hits, err)
			}
		}
	})
	b.Run("Replay1000", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := s.Apply(batch); err != nil {
				b.Fatal(err)
			}
		}
	})
}

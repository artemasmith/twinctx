// Synthetic benchmark. The driver supplies a fresh working directory per run.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"syscall"
	"time"

	"github.com/artemasmith/twinctx/experimental/replica"
	"github.com/mattn/go-sqlite3"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	var data struct {
		Texts   []string
		Queries []int
		Reads   int
	}
	check(json.NewDecoder(os.Stdin).Decode(&data))
	s, err := replica.Open("index.db", "A")
	check(err)
	out := map[string]any{}
	version, _, _ := sqlite3.Version()
	out["sqlite"] = version
	start := time.Now()
	for i, text := range data.Texts {
		_, err := s.Write("sample", fmt.Sprintf("A:%d", i+1), "2026-01-01", text)
		check(err)
	}
	out["write_ms"] = float64(time.Since(start)) / 1e6
	start = time.Now()
	for _, i := range data.Queries {
		hits, err := s.Search("sample", "", fmt.Sprintf("keyword%04d", i))
		check(err)
		if len(hits) != 1 || hits[0].Text != data.Texts[i] || hits[0].ID() != fmt.Sprintf("A:%d", i+1) {
			panic("invalid search result")
		}
	}
	out["search_ms"] = float64(time.Since(start)) / 1e6
	start = time.Now()
	for range data.Reads {
		rows, err := s.Events()
		check(err)
		if len(rows) != len(data.Texts) {
			panic("invalid row count")
		}
		for _, row := range rows {
			if row.Text != data.Texts[row.Seq-1] || row.ID() != row.Object {
				panic("invalid text")
			}
		}
	}
	out["read_ms"] = float64(time.Since(start)) / 1e6
	wal, err := os.Stat("index.db-wal")
	check(err)
	out["wal_bytes"] = wal.Size()
	check(s.Close())
	var usage syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	out["cpu_ms"] = float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e6
	out["peak_rss"] = usage.Maxrss
	check(json.NewEncoder(os.Stdout).Encode(out))
}

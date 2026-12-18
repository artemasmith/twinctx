//go:build sqlite_fts5

package main

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strings"
	"testing"
)

// SPEC:unified/context/search
func checkUnifiedSearch(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	must(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	docs := []archiveDocument{
		{Text: "словарь", Projects: []string{"R"}},
		{Text: "словарь перевод", Projects: []string{"P", "Q", "P"}},
		{Text: "скрыто", Deleted: true, Projects: []string{"P"}},
		{Text: "   ", Blank: true},
		{Text: strings.Repeat("я", 4096) + " длинный", Projects: []string{"P"}},
		{Text: "личное", Projects: []string{"owner-special"}},
	}
	tx, err := db.Begin()
	must(t, err)
	defer tx.Rollback()
	for i := range docs {
		d := &docs[i]
		d.Hash = fmt.Sprintf("%x", sha256.Sum256([]byte(d.Text)))
	}
	must(t, replaceArchive(tx, "test", func(emit func(archiveDocument) error) error {
		for _, d := range docs {
			if err := emit(d); err != nil {
				return err
			}
		}
		return nil
	}))
	must(t, tx.Commit())
	count, err := archiveCount(db)
	must(t, err)
	if count != len(docs) {
		t.Fatalf("count %d", count)
	}
	find := func(query, project string, n int) object {
		t.Helper()
		hits, err := archiveHits(db, query, project, 1)
		must(t, err)
		if len(hits) != n {
			t.Fatalf("query %q project %q: %v", query, project, hits)
		}
		if n == 0 {
			return nil
		}
		return hits[0]
	}
	for _, p := range []string{"P", "Q"} {
		hit := find("словарь", p, 1)
		if hit["project_id"] != p || hit["historical"] != true || hit["sha256"] != docs[1].Hash || hit["source"] != "contextos_archive" || hit["text"] != docs[1].Text || strings.Contains(string(encode(t, hit)), `"owner-special"`) {
			t.Fatal(hit)
		}
	}
	find("перевод", "R", 0)
	find(docs[1].Hash, "R", 0)
	find("перевод", "", 1)
	find("скрыто", "", 0)
	find("личное", "", 0)
	find("личное", "owner-special", 0)
	find(docs[5].Hash, "", 0)
	find("() *", "", 0)
	if hit := find(docs[2].Hash, "P", 1); hit["text"] != "" || strings.Contains(string(encode(t, hit)), "скрыто") {
		t.Fatal(hit)
	}
	find(strings.ToUpper(docs[3].Hash), "", 1)
	var stored string
	must(t, db.QueryRow("SELECT text FROM archive_docs WHERE hash=?", docs[2].Hash).Scan(&stored))
	if stored != "" {
		t.Fatal("deleted content retained")
	}
	tx, err = db.Begin()
	must(t, err)
	defer tx.Rollback()
	if err := refreshArchive(tx, t.TempDir(), nil); err == nil {
		t.Fatal("missing archive accepted")
	}
	must(t, tx.Rollback())
	find("перевод", "", 1)
	for _, q := range []string{"длинный", docs[4].Hash} {
		if body := find(q, "P", 1)["text"].(string); len([]rune(body)) > 1024 {
			t.Fatal("unbounded response")
		}
	}
	_, err = db.Exec("DELETE FROM archive_docs WHERE hash=?", docs[1].Hash)
	must(t, err)
	if _, err := archiveCount(db); err == nil {
		t.Fatal("incomplete archive accepted")
	}
}

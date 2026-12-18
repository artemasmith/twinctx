//go:build sqlite_fts5

package main

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

// External content keeps one copy of the text. No trigger can insert an
// archive document into the live words index used by recall and as_of.
const archiveSchema = `
CREATE TABLE IF NOT EXISTS archive_docs(
 hash TEXT NOT NULL UNIQUE, text TEXT NOT NULL, project TEXT NOT NULL, kind TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS archive_projects(
 hash TEXT NOT NULL, project TEXT NOT NULL, PRIMARY KEY(hash,project)) WITHOUT ROWID;
CREATE VIRTUAL TABLE IF NOT EXISTS archive_words USING fts5(text,content='archive_docs', tokenize='unicode61');
CREATE TABLE IF NOT EXISTS archive_checkpoint(
 singleton INTEGER PRIMARY KEY, stamp TEXT NOT NULL, total INTEGER NOT NULL);`

func refreshArchive(tx *sql.Tx, dir string, records map[string]json.RawMessage) error {
	stamp, err := archiveStamp(records)
	if err != nil {
		return err
	}
	return replaceArchive(tx, stamp, func(emit func(archiveDocument) error) error {
		return decodeArchive(dir, records, emit)
	})
}

// The caller commits only after both the live and archive indexes succeed.
func replaceArchive(tx *sql.Tx, stamp string, decode func(func(archiveDocument) error) error) error {
	if _, err := tx.Exec(archiveSchema); err != nil {
		return err
	}
	var previous string
	var expected, actual int
	err := tx.QueryRow(`SELECT stamp,total,(SELECT count(*) FROM archive_docs)
 FROM archive_checkpoint WHERE singleton=1`).Scan(&previous, &expected, &actual)
	switch {
	case err != nil && err != sql.ErrNoRows:
		return err
	case stamp == "" && (previous != "" || actual > 0 || expected > 0):
		return errors.New("archive source disappeared")
	case err == nil && previous == stamp && expected == actual:
		return nil
	}
	if _, err := tx.Exec(`DELETE FROM archive_projects; DELETE FROM archive_docs;`); err != nil {
		return err
	}
	put, err := tx.Prepare("INSERT INTO archive_docs(hash,text,project,kind) VALUES(?,?,?,?)")
	if err != nil {
		return err
	}
	defer put.Close()
	link, err := tx.Prepare("INSERT OR IGNORE INTO archive_projects(hash,project) VALUES(?,?)")
	if err != nil {
		return err
	}
	defer link.Close()
	err = decode(func(d archiveDocument) error {
		project := ""
		ownerOnly := len(d.Projects) > 0
		for _, p := range d.Projects {
			if ownerArchiveProject(p) {
				continue
			}
			ownerOnly = false
			if project == "" {
				project = p
			}
			if _, err := link.Exec(d.Hash, p); err != nil {
				return err
			}
		}
		kind := "archive"
		switch {
		case ownerOnly:
			kind, d.Text = "owner", ""
		case d.Deleted:
			kind, d.Text = "deleted", ""
		case protectedArchive(d.Hash):
			kind, d.Text = "protected", ""
		case d.Blank:
			kind = "blank"
		case d.Test:
			kind = "test"
		case d.Hot:
			kind = "hot"
		}
		_, err := put.Exec(d.Hash, d.Text, project, kind)
		return err
	})
	if err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT INTO archive_words(archive_words) VALUES('rebuild')"); err != nil {
		return err
	}
	_, err = tx.Exec(`INSERT OR REPLACE INTO archive_checkpoint(singleton,stamp,total)
 SELECT 1,?,count(*) FROM archive_docs`, stamp)
	return err
}

func ownerArchiveProject(p string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(p)), "owner-")
}

func archiveCount(db *sql.DB) (int, error) {
	var n, expected int
	if err := db.QueryRow("SELECT total,(SELECT count(*) FROM archive_docs) FROM archive_checkpoint WHERE singleton=1").Scan(&expected, &n); err != nil {
		return 0, err
	}
	if n != expected {
		return 0, errors.New("archive index incomplete")
	}
	return n, nil
}

func archiveHits(db *sql.DB, query, project string, limit int) ([]object, error) {
	hits := []object{}
	if limit <= 0 || ownerArchiveProject(project) {
		return hits, nil
	}
	const scope = ` AND d.kind!='owner' AND (?2='' OR EXISTS(
 SELECT 1 FROM archive_projects p WHERE p.hash=d.hash AND p.project=?2))`
	arg := strings.ToLower(strings.TrimSpace(query))
	stmt := `SELECT d.hash,substr(d.text,1,1024),d.project,d.kind
 FROM archive_docs d WHERE d.hash=?1` + scope + ` LIMIT ?3`
	if b, err := hex.DecodeString(arg); err != nil || len(b) != 32 {
		terms := indexTokens.FindAllString(query, -1)
		if len(terms) == 0 {
			return hits, nil
		}
		arg = `"` + strings.Join(terms, `" "`) + `"`
		stmt = `SELECT d.hash,substr(snippet(archive_words,0,'','',' … ',48),1,1024),d.project,d.kind
 FROM archive_words JOIN archive_docs d ON d.rowid=archive_words.rowid
 WHERE archive_words MATCH ?1` + scope + ` ORDER BY rank,d.hash LIMIT ?3`
	}
	rows, err := db.Query(stmt, arg, project, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var hash, text, p, kind string
		if err := rows.Scan(&hash, &text, &p, &kind); err != nil {
			return nil, err
		}
		if project != "" {
			p = project
		}
		hits = append(hits, object{"id": "archive:" + hash, "text": text, "project_id": p, "source": "contextos_archive", "historical": true, "sha256": hash, "kind": kind})
	}
	return hits, rows.Err()
}

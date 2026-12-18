//go:build sqlite_fts5

package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const vaultSchema = `
CREATE TABLE IF NOT EXISTS vault_files (
 path TEXT PRIMARY KEY, stamp TEXT NOT NULL, links BLOB NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS vault_edges (
 src TEXT NOT NULL, dst TEXT NOT NULL, PRIMARY KEY(src, dst)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS backlinks ON vault_edges(dst, src);`

type cachedNote struct {
	stamp string
	links []byte
}

func cachedNotes(db *sql.DB) (map[string]cachedNote, error) {
	rows, err := db.Query("SELECT path,stamp,links FROM vault_files")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	notes := map[string]cachedNote{}
	for rows.Next() {
		var path string
		var n cachedNote
		if err := rows.Scan(&path, &n.stamp, &n.links); err != nil {
			return nil, err
		}
		notes[path] = n
	}
	return notes, rows.Err()
}

func readVaultFile(path string, private bool) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || (private && st.Mode().Perm()&0077 != 0) {
		return nil, errors.New("unsafe vault file")
	}
	return io.ReadAll(f)
}

func indexVault(dir string) (object, error) {
	// Serialize scans, without holding a database write transaction during I/O.
	lock, err := os.OpenFile(filepath.Join(dir, "vault.lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return nil, err
	}
	raw, err := readVaultFile(filepath.Join(dir, "vault.json"), true)
	if err != nil {
		return nil, err
	}
	var cfg struct{ Root string }
	if json.Unmarshal(raw, &cfg) != nil || !filepath.IsAbs(cfg.Root) {
		return nil, errors.New("invalid vault root")
	}
	root := filepath.Clean(cfg.Root)
	st, err := os.Lstat(root)
	if err != nil || !st.IsDir() {
		return nil, errors.New("missing vault directory")
	}
	db, err := openIndex(dir)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if _, err = db.Exec(vaultSchema); err != nil {
		return nil, err
	}
	old, err := cachedNotes(db)
	if err != nil {
		return nil, err
	}

	previous := len(old)
	ignore := filepath.Join(root, ".twinctxignore")
	rules, revision, err := loadRules(ignore)
	if err != nil {
		return nil, err
	}
	// Only keep changed text in memory. Defer decoding unchanged links until
	// we know whether the set of possible destinations needs rebuilding.
	type update struct {
		path, stamp, text, project string
		links                      []byte
	}
	var changed []update
	files := map[string][]byte{}
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		if strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rules.excluded(rel, d.Name(), d.IsDir()) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || !strings.EqualFold(filepath.Ext(path), ".md") {
			return nil
		}
		stamp, err := sourceStamp(path)
		if err != nil {
			return err
		}
		if stamp == "" {
			return errSourcesChanged
		}
		if n, ok := old[rel]; ok && n.stamp == stamp {
			files[rel] = n.links
			delete(old, rel)
			return nil
		}
		data, err := readVaultFile(path, false)
		if err != nil {
			return err
		}
		if next, e := sourceStamp(path); e != nil || stamp != next {
			return errSourcesChanged
		}
		text, project, links := parseNote(rel, data)
		encoded, err := json.Marshal(links)
		if err != nil {
			return err
		}
		files[rel] = encoded
		changed = append(changed, update{rel, stamp, text, project, encoded})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if now, e := sourceStamp(ignore); e != nil || now != revision {
		return nil, errSourcesChanged
	}
	if len(changed) == 0 && len(old) == 0 {
		var count int
		if err = db.QueryRow("SELECT count(*) FROM vault_edges").Scan(&count); err != nil {
			return nil, err
		}
		return object{"previous_notes": previous, "indexed": 0, "notes": len(files), "edges": count}, nil
	}

	// Even unmodified links may have become ambiguous or resolvable.
	notes := make(map[string]vaultLinks, len(files))
	for rel, data := range files {
		var links vaultLinks
		if err = json.Unmarshal(data, &links); err != nil {
			return nil, err
		}
		notes[rel] = links
	}
	edges, err := graphEdges(notes)
	if err != nil {
		return nil, err
	}
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// old now contains both deleted and replaced files. Explicit deletion
	// runs the FTS external-content cleanup trigger for every replaced row.
	for rel := range old {
		if _, err = tx.Exec("DELETE FROM docs WHERE hash=?", "vault:"+rel); err != nil {
			return nil, err
		}
		if _, err = tx.Exec("DELETE FROM vault_files WHERE path=?", rel); err != nil {
			return nil, err
		}
	}
	for _, n := range changed {
		if _, err = tx.Exec("INSERT INTO vault_files(path,stamp,links) VALUES(?,?,?)", n.path, n.stamp, n.links); err != nil {
			return nil, err
		}
		if _, err = tx.Exec("INSERT INTO docs(hash,id,text,project,replaces) VALUES(?1,?1,?2,?3,'')", "vault:"+n.path, n.text, n.project); err != nil {
			return nil, err
		}
	}
	if _, err = tx.Exec("DELETE FROM vault_edges"); err != nil {
		return nil, err
	}
	insert, err := tx.Prepare("INSERT INTO vault_edges(src,dst) VALUES(?,?)")
	if err != nil {
		return nil, err
	}
	defer insert.Close()
	for _, edge := range edges {
		if _, err = insert.Exec("vault:"+edge[0], "vault:"+edge[1]); err != nil {
			return nil, err
		}
	}
	if now, e := sourceStamp(ignore); e != nil || now != revision {
		return nil, errSourcesChanged
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return object{"previous_notes": previous, "indexed": len(changed), "notes": len(files), "edges": len(edges)}, nil
}

// Both directions observe the same snapshot and apply project boundaries
// before LIMIT. Unknown and out-of-scope nodes return identical responses.
const adjacentNotes = `
WITH origin AS (SELECT hash FROM docs WHERE hash=?1 AND (?2='' OR project=?2)),
 forward AS (
  SELECT e.dst AS id FROM vault_edges e JOIN origin ON e.src=origin.hash
  JOIN docs d ON d.hash=e.dst WHERE ?2='' OR d.project=?2 ORDER BY e.dst LIMIT ?3
 ),
 backward AS (
  SELECT e.src AS id FROM vault_edges e JOIN origin ON e.dst=origin.hash
  JOIN docs d ON d.hash=e.src WHERE ?2='' OR d.project=?2 ORDER BY e.src LIMIT ?3
 )
SELECT 'outgoing' AS direction,id FROM forward
UNION ALL SELECT 'incoming',id FROM backward ORDER BY direction,id`

func neighbors(dir, id, project string, limit int) (object, error) {
	result := object{"incoming": []string{}, "outgoing": []string{}}
	if !vaultEnabled(dir) {
		return result, nil
	}
	db, err := openIndex(dir)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if _, err = db.Exec(vaultSchema); err != nil {
		return nil, err
	}
	rows, err := db.Query(adjacentNotes, id, project, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var direction, target string
		if err := rows.Scan(&direction, &target); err != nil {
			return nil, err
		}
		result[direction] = append(result[direction].([]string), target)
	}
	return result, rows.Err()
}

//go:build sqlite_fts5

package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

const (
	vectorFormat    = "v1/intfloat/multilingual-e5-small/384/sparse16x12-1"
	vectorBands     = 16
	vectorReadLimit = 1024
)

type vectorCandidate struct {
	ID, Hash, TextHash string
	Score              float64
}

const vectorSchema = `
CREATE TABLE IF NOT EXISTS format (version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS vectors (
 n INTEGER PRIMARY KEY, project TEXT NOT NULL, hash TEXT NOT NULL,
 id TEXT NOT NULL, digest TEXT NOT NULL, value BLOB NOT NULL, UNIQUE(project,hash));
CREATE TABLE IF NOT EXISTS buckets (
 project TEXT NOT NULL, band INTEGER NOT NULL, signature INTEGER NOT NULL,
 n INTEGER NOT NULL REFERENCES vectors(n) ON DELETE CASCADE,
 PRIMARY KEY(project,band,signature,n)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS bucket_owner ON buckets(n);
CREATE TEMP TABLE seen(n INTEGER PRIMARY KEY);`

func openVectors(dir string, write bool) (*sql.DB, error) {
	path, err := filepath.Abs(filepath.Join(dir, "search-vectors.sqlite"))
	if err != nil || !privateDir(dir) || !searchPhysical(filepath.Dir(path)) {
		return nil, errSearchPermission
	}
	flags, options := os.O_RDONLY, "mode=ro&_query_only=on&_busy_timeout=50"
	if write {
		flags, options = os.O_CREATE|os.O_RDWR, "mode=rw&_txlock=immediate&_foreign_keys=on&_busy_timeout=100"
	}
	f, err := os.OpenFile(path, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if !privateImportFile(f) {
		return nil, errSearchPermission
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: options}
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// Sparse random hyperplanes. The sequence, number of planes and model are
// part of vectorFormat: changing any of them requires rebuilding the buckets.
func searchSignatures(v []float32) [vectorBands]int {
	var bands [vectorBands]int
	seed := uint32(1789)
	next := func() int {
		seed = 1664525*seed + 1013904223
		return int((uint64(seed) * searchVectorDim) >> 32)
	}
	for i := range bands {
		for bit := 0; bit < 12; bit++ {
			var s float32
			for j := 0; j < 16; j++ {
				s += v[next()] - v[next()]
			}
			if s > 0 {
				bands[i] |= 1 << bit
			}
		}
	}
	return bands
}

type searchPassage struct {
	row                    int64
	hash, id, text, digest string
}

func saveSearchVector(tx *sql.Tx, project string, p searchPassage, v []float32) error {
	b := make([]byte, searchVectorDim*4)
	for i, x := range v {
		binary.LittleEndian.PutUint32(b[i*4:], math.Float32bits(x))
	}
	r, err := tx.Exec("INSERT OR REPLACE INTO vectors(project,hash,id,digest,value) VALUES(?,?,?,?,?)", project, p.hash, p.id, p.digest, b)
	if err != nil {
		return err
	}
	n, err := r.LastInsertId()
	if err != nil {
		return err
	}
	for band, key := range searchSignatures(v) {
		if _, err = tx.Exec("INSERT INTO buckets VALUES(?,?,?,?)", project, band, key, n); err != nil {
			return err
		}
	}
	_, err = tx.Exec("INSERT INTO seen VALUES(?)", n)
	return err
}

// Never print SQLite, provider or source errors containing private content.
func indexSearch(dir string) error {
	cfg, err := loadSearchConfig(dir)
	if err != nil {
		return errSearchPermission
	}
	source, err := openFreshIndex(dir)
	if err != nil {
		return errors.New("local snapshot unavailable")
	}
	defer source.Close()
	db, err := openVectors(dir, true)
	if err != nil {
		return errors.New("cannot open private vector cache")
	}
	defer db.Close()
	tx, err := db.Begin()
	if err != nil {
		return errors.New("vector cache locked or unavailable")
	}
	defer tx.Rollback()
	failed := errors.New("cannot publish vector cache")
	if _, err = tx.Exec(vectorSchema); err != nil {
		return failed
	}
	var version string
	err = tx.QueryRow("SELECT version FROM format").Scan(&version)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return failed
	}
	if version != vectorFormat {
		if _, err = tx.Exec("DELETE FROM vectors; DELETE FROM format;"); err != nil {
			return failed
		}
		if _, err = tx.Exec("INSERT INTO format VALUES(?)", vectorFormat); err != nil {
			return failed
		}
	}
	for _, project := range cfg.Projects {
		if err = indexProject(dir, cfg, source, tx, project); err != nil {
			if errors.Is(err, errSearchPermission) || errors.Is(err, errSearchEmbedding) || errors.Is(err, errSourcesChanged) {
				return err
			}
			return failed
		}
	}
	if _, err = tx.Exec("DELETE FROM vectors WHERE n NOT IN (SELECT n FROM seen)"); err != nil {
		return failed
	}
	if !cfg.unchanged(dir) {
		return errSearchPermission
	}
	if err = tx.Commit(); err != nil {
		return failed
	}
	return nil
}

func indexProject(dir string, cfg searchConfig, source *sql.DB, tx *sql.Tx, project string) error {
	if !cfg.allows(project) {
		return errSearchPermission
	}
	version, err := readVersion(dir)
	if err != nil {
		return err
	}
	vault, err := sourceStamp(filepath.Join(dir, "vault.json"))
	if err != nil {
		return err
	}
	if err = refreshIndex(source, dir); err != nil {
		return err
	}
	var generation int64
	if err = source.QueryRow("PRAGMA data_version").Scan(&generation); err != nil {
		return err
	}
	stable := func() bool {
		v, e := readVersion(dir)
		stamp, se := sourceStamp(filepath.Join(dir, "vault.json"))
		var current int64
		return e == nil && v == version && se == nil && stamp == vault && source.QueryRow("PRAGMA data_version").Scan(&current) == nil && current == generation
	}
	var cursor int64
	for {
		rows, err := source.Query(`SELECT d.rowid,d.hash,d.id,d.text FROM docs d
 LEFT JOIN visibility v ON v.hash=d.hash
 WHERE d.rowid>? AND d.project=? AND ((? AND d.hash GLOB 'vault:*')
 OR (v.status='verified' AND v.start<=?4 AND ?4<v.stop))
 ORDER BY d.rowid LIMIT 16`, cursor, project, vaultEnabled(dir), time.Now().UnixMicro())
		if err != nil {
			return err
		}
		read := 0
		var batch []searchPassage
		var inputs []string
		for rows.Next() {
			var p searchPassage
			if err = rows.Scan(&p.row, &p.hash, &p.id, &p.text); err != nil {
				rows.Close()
				return err
			}
			read++
			cursor = p.row
			p.digest = fmt.Sprintf("%x", sha256.Sum256([]byte(p.text)))
			res, e := tx.Exec("INSERT INTO seen SELECT n FROM vectors WHERE project=? AND hash=? AND id=? AND digest=?", project, p.hash, p.id, p.digest)
			if e != nil {
				rows.Close()
				return e
			}
			if n, e := res.RowsAffected(); e != nil {
				rows.Close()
				return e
			} else if n == 0 {
				batch = append(batch, p)
				inputs = append(inputs, "passage: "+p.text)
			}
		}
		if err = rows.Err(); err != nil {
			return err
		}
		if !stable() {
			return errSourcesChanged
		}
		if len(inputs) > 0 {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			vecs, e := cfg.embed(ctx, dir, project, inputs)
			cancel()
			if e != nil {
				return e
			}
			if !stable() {
				return errSourcesChanged
			}
			for i, p := range batch {
				if e = saveSearchVector(tx, project, p, vecs[i]); e != nil {
					return e
				}
			}
		}
		if read < 16 {
			return nil
		}
	}
}

// Candidate generation reads only the derived cache. The caller must match
// both hashes and the ID against the currently visible source before use.
func vectorCandidates(ctx context.Context, dir, project string, vector []float32) ([]vectorCandidate, error) {
	cfg, err := loadSearchConfig(dir)
	if err != nil || !cfg.allows(project) {
		return nil, errSearchPermission
	}
	if len(vector) != searchVectorDim {
		return nil, errSearchEmbedding
	}
	db, err := openVectors(dir, false)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var version string
	if tx.QueryRowContext(ctx, "SELECT version FROM format").Scan(&version) != nil || version != vectorFormat {
		return nil, errors.New("incompatible vector cache")
	}
	var count int
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM (SELECT n FROM vectors WHERE project=? LIMIT ?)", project, vectorReadLimit+1).Scan(&count); err != nil {
		return nil, err
	}
	query := "SELECT id,hash,digest,value FROM vectors WHERE project=?"
	args := []any{project}
	if count > vectorReadLimit {
		var groups []string
		for band, key := range searchSignatures(vector) {
			groups = append(groups, "SELECT n FROM (SELECT n FROM buckets WHERE project=? AND band=? AND signature=? ORDER BY n LIMIT ?)")
			args = append(args, project, band, key, vectorReadLimit/vectorBands)
		}
		query += " AND n IN (" + strings.Join(groups, " UNION ALL ") + ")"
	}
	query += " LIMIT ?"
	args = append(args, vectorReadLimit)
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []vectorCandidate
	for rows.Next() {
		var v vectorCandidate
		var b []byte
		if err = rows.Scan(&v.ID, &v.Hash, &v.TextHash, &b); err != nil {
			return nil, err
		}
		if len(b) != searchVectorDim*4 {
			return nil, errSearchEmbedding
		}
		var norm, queryNorm float64
		for i, x := range vector {
			y := float64(math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:])))
			norm += y * y
			queryNorm += float64(x) * float64(x)
			v.Score += float64(x) * y
		}
		if !(math.Abs(math.Sqrt(norm)-1) < 0.001 && math.Abs(math.Sqrt(queryNorm)-1) < 0.001) {
			return nil, errSearchEmbedding
		}
		v.Score /= math.Sqrt(norm * queryNorm)
		out = append(out, v)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if !cfg.unchanged(dir) {
		return nil, errSearchPermission
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Score != b.Score {
			return a.Score > b.Score
		}
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		return a.Hash < b.Hash
	})
	return out[:min(len(out), 30)], nil
}

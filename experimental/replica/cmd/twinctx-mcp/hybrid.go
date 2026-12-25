//go:build sqlite_fts5

package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"
)

// The owner's private file is the opt-in. Read it anew so that removal,
// permission changes or malformed updates disable expansion immediately.
func hybridQueries(dir, query string) []string {
	if !privateDir(dir) {
		return nil
	}
	if raw, err := hex.DecodeString(strings.TrimSpace(query)); err == nil && len(raw) == 32 {
		return nil
	}
	f, err := os.OpenFile(filepath.Join(dir, "hybrid.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil
	}
	defer f.Close()
	if !privateImportFile(f) {
		return nil
	}
	const maxBytes = 64 << 10
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil || len(b) > maxBytes || !utf8.Valid(b) {
		return nil
	}
	var cfg struct {
		Version int                 `json:"version"`
		Aliases map[string][]string `json:"aliases"`
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF || cfg.Version != 1 {
		return nil
	}
	literal := func(word string) bool {
		return word != "" && strings.IndexFunc(word, func(r rune) bool { return !termRune(r) }) == -1
	}
	for k, values := range cfg.Aliases {
		if !literal(k) || strings.ToLower(k) != k || len(values) == 0 {
			return nil
		}
		for _, v := range values {
			if !literal(v) {
				return nil
			}
		}
	}
	// A strictly single-hop substitution retains every other query term.
	terms := scanTerms(strings.ToLower(query), -1)
	seen := map[string]bool{strings.Join(terms, " "): true}
	var variants []string
	for i, k := range terms {
		for _, alias := range cfg.Aliases[k] {
			terms[i] = strings.ToLower(alias)
			next := strings.Join(terms, " ")
			terms[i] = k
			if !seen[next] && len(next) <= 1024 {
				seen[next] = true
				variants = append(variants, next)
				if len(variants) == 8 {
					return variants
				}
			}
		}
	}
	return variants
}

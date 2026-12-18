//go:build sqlite_fts5

package main

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"strings"
)

// Read both indexes in the same deferred transaction. Never use this path
// for recall, temporal queries or the private owner projections.
func unifiedSearch(dir, query, project string, limit int, at int64) object {
	var archive, history []object
	var count int
	read := func(db *sql.DB) error {
		var err error
		if count, err = archiveCount(db); err != nil {
			return err
		}
		if strings.HasPrefix(project, "owner-") {
			return nil
		}
		if archive, err = archiveHits(db, query, project, limit); err != nil {
			return err
		}
		history, err = historyHits(db, query, project, limit)
		return err
	}
	build := func(*sql.DB) (string, error) {
		terms := indexTokens.FindAllString(query, -1)
		if len(terms) == 0 {
			return "", nil
		}
		return `"` + strings.Join(terms, `" "`) + `"`, nil
	}
	live, status, err := searchIndexAt(dir, project, limit, at, build, read)
	if err != nil {
		return object{"error": "search unavailable", "status": "degraded", "hits": []Fact{}}
	}
	hits := mergeSources(live, archive, history, limit)
	if len(hits) > 0 && status == "not_found" {
		status = "source_found"
	}
	return object{"hits": hits, "status": status, "archive_texts": count}
}

// Round robin keeps historical matches reachable even on broad queries.
// Map imported fragments back to the original document for deduplication.
func mergeSources(live []Fact, archive, history []object, limit int) []object {
	current := make([]object, 0, len(live))
	for _, f := range live {
		source := "memory"
		hash := fmt.Sprintf("%x", sha256.Sum256([]byte(f.Text)))
		if strings.HasPrefix(f.ID, "vault:") {
			source = "obsidian"
			hash = ""
		}
		if strings.HasPrefix(f.ID, "doc-") && len(f.ID) > 69 && f.ID[68] == '-' {
			hash = f.ID[4:68]
			source = "document"
		}
		hit := object{"id": f.ID, "text": f.Text, "project_id": f.ProjectID, "source": source, "historical": false}
		if hash != "" {
			hit["sha256"] = hash
		}
		current = append(current, hit)
	}
	out := make([]object, 0, limit)
	seen := make(map[string]bool)
	for i := 0; i < limit; i++ {
		for _, group := range [][]object{current, history, archive} {
			if i >= len(group) {
				continue
			}
			h := group[i]
			hash, _ := h["sha256"].(string)
			if h["historical"] == true && hash != "" && seen[hash] {
				continue
			}
			seen[hash] = true
			out = append(out, h)
			if len(out) == limit {
				return out
			}
		}
	}
	return out
}

//go:build sqlite_fts5

package main

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Read both indexes in the same deferred transaction. Never use this path
// for recall, temporal queries or the private owner projections.
func unifiedSearch(dir, query, project string, limit int, at int64) object {
	extra := newSearchSupplement(dir, project, query)
	if extra.cfg.Version != 0 {
		at = time.Now().UnixMicro()
	}
	private := ownerArchiveProject(project)
	depth := limit
	if !private {
		depth = min(64, max(8, limit*2))
	}
	var archive, history, expanded []object
	var count int
	read := func(db *sql.DB) error {
		var err error
		if count, err = archiveCount(db); err != nil {
			return err
		}
		if private {
			return nil
		}
		if archive, err = archiveHits(db, query, project, depth); err != nil {
			return err
		}
		history, err = historyHits(db, query, project, depth)
		if err == nil {
			// Query aliases in this read transaction. A broken optional path must
			// not return partial suggestions or hide an exact result.
			for _, variant := range hybridQueries(dir, query) {
				extra, e := variantHits(db, variant, project, depth, at, vaultEnabled(dir))
				if e != nil {
					expanded = nil
					break
				}
				expanded = append(expanded, extra...)
			}
		}
		return err
	}
	build := func(*sql.DB) (string, error) {
		terms := scanTerms(query, -1)
		if len(terms) == 0 {
			return "", nil
		}
		return `"` + strings.Join(terms, `" "`) + `"`, nil
	}
	live, status, err := searchIndexAt(dir, project, depth, at, build, read, extra.read)
	if err != nil {
		return object{"error": "search unavailable", "status": "degraded", "hits": []Fact{}}
	}
	var hits []object
	if private {
		hits = mergeSources(live, nil, nil, limit)
	} else {
		hits = rankSources(query, live, archive, history, limit)
		if len(hits) < limit && len(expanded) != 0 && (status == "verified" || status == "not_found" || status == "source_found") {
			hits = appendVariants(hits, expanded, limit)
		}
	}
	hits = extra.fuse(status, query, hits, limit)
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

// Compare like-for-like lexical matches. A decision marker is a retrieval
// signal only; it never changes the visibility window or proves a fact.
var approvedTerms = deferredPattern(`^(утвержд[её]н|согласован|принят|одобрен|подписан)(а|о|ы)?$|^(approved|confirmed|signed|accepted)$`)
var tentativeTerms = deferredPattern(`^(чернов|обсужда|предложен|предварительн|планиру|отклон[её]н|отмен[её]н)|^(draft|proposed|pending|rejected|cancelled)$`)

func relevance(phrase string, hit object) int {
	text, _ := hit["text"].(string)
	words := scanTerms(strings.ToLower(text), -1)
	score := 0
	if phrase != "" && strings.Contains(" "+strings.Join(words, " ")+" ", " "+phrase+" ") {
		score += 4
	}
	if hit["historical"] != true {
		score++
	}
	decision := 0
	for i, w := range words {
		if tentativeTerms.MatchString(w) {
			decision = -2
			break
		}
		if approvedTerms.MatchString(w) {
			if i > 0 && (words[i-1] == "не" || words[i-1] == "not") {
				decision = -2
				break
			}
			decision = 2
		}
	}
	return score + decision
}

// Keep the previous merge order as the stable tie breaker. Gather all
// candidates before truncating, including live fragments of archived texts.
func rankSources(query string, live []Fact, archive, history []object, limit int) []object {
	all := mergeSources(live, archive, history, len(live)+len(archive)+len(history))
	if len(all) < 2 {
		return all
	}
	phrase := strings.Join(scanTerms(strings.ToLower(query), -1), " ")
	current := map[string]bool{}
	for _, h := range all {
		if h["historical"] != true {
			if sha, _ := h["sha256"].(string); sha != "" {
				current[sha] = true
			}
		}
	}
	type candidate struct {
		hit   object
		score int
	}
	ordered := make([]candidate, 0, len(all))
	for _, h := range all {
		if sha, _ := h["sha256"].(string); h["historical"] == true && current[sha] {
			continue
		}
		ordered = append(ordered, candidate{h, relevance(phrase, h)})
	}
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].score > ordered[j].score })
	out := all[:0]
	for _, c := range ordered[:min(limit, len(ordered))] {
		out = append(out, c.hit)
	}
	return out
}

func variantHits(db *sql.DB, q, project string, depth int, at int64, vault bool) ([]object, error) {
	terms := scanTerms(q, -1)
	if len(terms) == 0 {
		return nil, nil
	}
	match := `"` + strings.Join(terms, `" "`) + `"`
	rows, err := db.Query(rankedSearch, match, project, at, depth, vault)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var live []Fact
	for rows.Next() {
		var f Fact
		var note bool
		if err = rows.Scan(&f.ID, &f.Text, &f.ProjectID, &note); err != nil {
			return nil, err
		}
		live = append(live, f)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	archive, err := archiveHits(db, q, project, depth)
	if err != nil {
		return nil, err
	}
	history, err := historyHits(db, q, project, depth)
	if err != nil {
		return nil, err
	}
	return rankSources(q, live, archive, history, depth), nil
}

func appendVariants(exact, extra []object, limit int) []object {
	type key struct{ id, project string }
	seen := map[key]bool{}
	current := map[string]bool{}
	out := make([]object, 0, limit)
	for _, group := range [][]object{exact, extra} {
		for _, h := range group {
			id, _ := h["id"].(string)
			project, _ := h["project_id"].(string)
			k := key{id, project}
			sha, _ := h["sha256"].(string)
			if seen[k] || (h["historical"] == true && current[sha]) {
				continue
			}
			seen[k] = true
			if sha != "" {
				current[sha] = true
			}
			out = append(out, h)
			if len(out) == limit {
				return out
			}
		}
	}
	return out
}

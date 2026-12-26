//go:build sqlite_fts5

package main

import (
	"context"
	"encoding/hex"
	"sort"
	"strings"
)

// Independent E5 calibration queries: unrelated topics scored up to 0.832,
// the weakest relevant passage scored 0.867. Recalibrate on model changes.
const minSearchCosine = 0.85

func hasSearchVectors(ctx context.Context, dir, project string) bool {
	db, err := openVectors(dir, false)
	if err != nil {
		return false
	}
	defer db.Close()
	var version string
	var available bool
	err = db.QueryRowContext(ctx, `SELECT version, EXISTS(SELECT 1 FROM vectors WHERE project=?) FROM format`, project).Scan(&version, &available)
	return err == nil && version == vectorFormat && available
}

// Return references only. The caller must recheck them against the visible
// records in the local database before ranking or revealing any content.
func semanticPool(ctx context.Context, dir, project, query string) []vectorCandidate {
	if ctx.Err() != nil || project == "" || ownerArchiveProject(project) || len(scanTerms(query, 1)) == 0 {
		return nil
	}
	if raw, err := hex.DecodeString(strings.TrimSpace(query)); err == nil && len(raw) == 32 {
		return nil
	}
	cfg, err := loadSearchConfig(dir)
	if err != nil || !cfg.allows(project) || !hasSearchVectors(ctx, dir, project) {
		return nil
	}
	v, err := cfg.embed(ctx, dir, project, []string{"query: " + query})
	if err != nil {
		return nil
	}
	hits, err := vectorCandidates(ctx, dir, project, v[0])
	if err != nil || !cfg.unchanged(dir) || ctx.Err() != nil {
		return nil
	}
	// vectorCandidates returns descending cosine scores, stable by ID.
	for i, c := range hits {
		if c.Score < minSearchCosine {
			return hits[:i]
		}
	}
	return hits
}

// Count distinct words rather than occurrences. Missing words do not veto a
// paraphrase. Matching more of a multiword name distinguishes similar notes.
func searchOverlap(terms []string, hit object) int {
	text, _ := hit["text"].(string)
	seen := make(map[string]bool, len(terms))
	for _, term := range terms {
		seen[term] = true
	}
	n := 0
	for _, word := range scanTerms(strings.ToLower(text), -1) {
		if seen[word] {
			n++
			delete(seen, word)
		}
		if len(seen) == 0 {
			break
		}
	}
	return n
}

// Each list contributes at most once per version. Keep the local replica's
// exact results ahead of vector-only suggestions, even at a small limit.
func fuseHits(query string, lexical, semantic []object, limit int) []object {
	type key struct{ project, id, history string }
	type candidate struct {
		hit               object
		lexical           bool
		overlap, priority int
		score             float64
	}
	terms := scanTerms(strings.ToLower(query), -1)
	phrase := strings.Join(terms, " ")
	current := map[string]bool{}
	for _, group := range [][]object{lexical, semantic} {
		for _, h := range group {
			if sha, _ := h["sha256"].(string); sha != "" && h["historical"] != true {
				current[sha] = true
			}
		}
	}
	positions := map[key]int{}
	ranked := make([]candidate, 0, len(lexical)+len(semantic))
	for source, group := range [][]object{lexical, semantic} {
		seen := map[key]bool{}
		for rank, h := range group {
			id, _ := h["id"].(string)
			project, _ := h["project_id"].(string)
			k := key{project: project, id: id}
			if h["historical"] == true {
				k.history, _ = h["sha256"].(string)
				if current[k.history] {
					continue
				}
			}
			if seen[k] {
				continue
			}
			seen[k] = true
			pos, ok := positions[k]
			if !ok {
				pos = len(ranked)
				positions[k] = pos
				ranked = append(ranked, candidate{hit: h, lexical: source == 0, overlap: searchOverlap(terms, h), priority: relevance(phrase, h)})
			}
			ranked[pos].score += 1 / float64(60+rank)
		}
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		a, b := ranked[i], ranked[j]
		if a.lexical != b.lexical {
			return a.lexical
		}
		if a.lexical && a.priority != b.priority {
			return a.priority > b.priority
		}
		if !a.lexical && a.overlap != b.overlap {
			return a.overlap > b.overlap
		}
		return a.score > b.score
	})
	out := make([]object, 0, min(len(ranked), limit))
	for _, c := range ranked[:min(len(ranked), limit)] {
		out = append(out, c.hit)
	}
	return out
}

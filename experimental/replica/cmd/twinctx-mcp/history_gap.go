//go:build sqlite_fts5

package main

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"slices"
	"strings"

	"github.com/artemasmith/twinctx/experimental/replica/policy"
)

// Each digest pins one reviewed Hermes chain, including every link, timestamp
// and body via the canonical replica hashes. No runtime overrides.
var knownChains = map[string]bool{
	"d6edcf0965a91d784e8deec2241031804b274ae15ccbdaa299b32288b9048f05": true,
	"35326a4b7584f0038718e78e80b196b4f9de4bd893590b1e8b5ca6ca89aba9c4": true,
	"23b5a88b86fe80b5194fcc54122e7803acfb3071f76b7c2eb0c716f456b6cc2b": true,
	"79b6d4d4636642bc348c8a2bb43001972d0e6947f9d44ce5688ed435b205296b": true,
	"434f6c11b3b06de8be2931d7ddfd391f1cb549d0cc6376bfc7be4241b156735b": true,
	"4c547d78ae02d638fc7ef125a68f670f38adca8b274ee964d897a849a6773eca": true,
	"0d272013a03652a74d2561dd2d5f91f46fbd5f3881ca015971cd743e22b82fd2": true,
	"aaa39942a99fc1cdd111c85e4191a85f48f98949ecdf81f73475b5055ada09af": true,
	"b425b0742b9109908aa5f2553b9983f79da140a2e970117ee9056dd2f39f937a": true,
	"c474bfb64a57ff3a13ceffde79efd456fff0c868952f9abbaebd7a9191076638": true,
	"424e6ea68baacb0a3c3062fea1ce603873767d73a77b337c11348e9551ae87c6": true,
	"c3caf2699af5a30996bb9192b07189028d15b1e2ce0dd2e2bf2d143d69f5d525": true,
}

type historyKey struct{ project, id string }
type historyGap struct {
	ID     string `json:"id"`
	Parent string `json:"supersedes"`
	Root   string `json:"missing_ancestor"`
	Result string `json:"result"`
	Reason string `json:"reason"`
}

func (q *quality) sortGaps() {
	slices.Sort(q.NewGaps)
	slices.SortFunc(q.HistoryGaps, func(a, b historyGap) int { return strings.Compare(a.ID, b.ID) })
}

// Starting at a missing root and requiring a unique identity on every step
// excludes cycles, forks and cross-project matches. Never infer a live tail.
func (q *quality) recognizeChain(root historyKey, counts map[historyKey]int, children map[historyKey][]policy.Record, windows map[string]policy.Window) bool {
	if root.project != "" {
		return false
	}
	var chain []policy.Record
	var hashes []string
	for k := root; len(children[k]) != 0; {
		if len(children[k]) != 1 {
			return false
		}
		r := children[k][0]
		k = historyKey{r.ProjectID, r.ID}
		if counts[k] != 1 || windows[r.Hash].Status != "ambiguous" {
			return false
		}
		chain = append(chain, r)
		hashes = append(hashes, r.Hash)
	}
	slices.Sort(hashes)
	if !knownChains[fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(hashes, ""))))] {
		return false
	}
	q.KnownMissing++
	q.IncompleteHistory += len(chain)
	for _, r := range chain {
		windows[r.Hash] = policy.Window{Status: "incomplete_history"}
		q.HistoryGaps = append(q.HistoryGaps, historyGap{r.ID, r.Supersedes, root.id, "incomplete_history", "verified_hermes_chain_missing_root"})
	}
	return true
}

// Drive the join from the tiny set of known history gaps. Otherwise
// ORDER BY id can induce a scan of all document bodies.
const historyByDigest = `SELECT d.id,d.text,d.project
FROM visibility v INDEXED BY history_only CROSS JOIN docs d ON v.hash=d.hash
WHERE v.status='incomplete_history' AND d.project='' ORDER BY d.id`

// Only explicit search may call this. Current and as-of queries still require verified windows.
func historyHits(db *sql.DB, query, project string, limit int) ([]object, error) {
	var hits []object
	terms := indexTokens.FindAllString(query, -1)
	if len(terms) == 0 || limit <= 0 || project != "" {
		return hits, nil
	}
	match := "\"" + strings.Join(terms, "\" \"") + "\""
	const cols = "SELECT d.id,d.text,d.project "
	var rows *sql.Rows
	var err error
	hash := strings.ToLower(strings.TrimSpace(query))
	if len(hash) == 64 && strings.Trim(hash, "0123456789abcdef") == "" {
		rows, err = db.Query(historyByDigest)
	} else {
		hash = ""
		rows, err = db.Query(cols+matchingDocs+" AND v.status='incomplete_history' AND d.project='' ORDER BY rank,d.id LIMIT ?3", match, project, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, text, p string
		if err = rows.Scan(&id, &text, &p); err != nil {
			return nil, err
		}
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(text)))
		if hash != "" && digest != hash {
			continue
		}
		hits = append(hits, object{"id": id, "text": text, "project_id": p, "source": "incomplete_history", "historical": true, "sha256": digest})
		if len(hits) >= limit {
			break
		}
	}
	return hits, rows.Err()
}

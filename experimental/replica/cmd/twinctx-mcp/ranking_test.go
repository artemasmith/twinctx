//go:build sqlite_fts5

package main

import (
	"testing"
)

// SPEC:performance/context/ranking
func TestPerformanceRanking(t *testing.T) {
	for _, texts := range [][]string{
		{"Эскиз павильона обсуждается", "Эскиз павильона не утверждён", "Эскиз павильона утверждён комиссией после открытого заседания"},
		{"График репетиций предложен", "График репетиций не согласован", "График репетиций согласован со всеми участниками оркестра"},
	} {
		q := "эскиз павильона"
		if texts[0] == "График репетиций предложен" {
			q = "график репетиций"
		}
		for _, order := range [][]int{{0, 1, 2}, {2, 1, 0}} {
			dir := replica(t)
			var rows []object
			for j, i := range order {
				rows = append(rows, object{"id": []string{"a", "b", "c"}[j], "text": texts[i], "project_id": "local"})
			}
			rows = append(rows, object{"id": "private", "text": texts[2], "project_id": "external"})
			snapshot(t, dir, rows...)
			for _, n := range []int{1, 3} {
				result := unifiedSearch(dir, q, "local", n, 1)
				hits := result["hits"].([]object)
				if len(hits) != n || hits[0]["text"] != texts[2] || hits[0]["historical"] != false {
					t.Errorf("rank %d: %v", n, hits)
				}
				for _, hit := range hits {
					if hit["project_id"] != "local" {
						t.Fatal("foreign hit")
					}
				}
			}
		}
	}
}

func TestCrossSourceRanking(t *testing.T) {
	live := []Fact{{"proposal", "черновик схемы маршрута", "a"}, {"positive", "схема маршрута утверждена", "a"}}
	old := object{"id": "o", "text": "схема маршрута", "historical": true, "source": "contextos_archive", "sha256": "older"}
	if before := mergeSources(live, []object{old}, nil, 3); before[0]["id"] != "proposal" {
		t.Fatal(before)
	}
	after := rankSources("схема маршрута", live, []object{old}, nil, 3)
	if len(after) != 3 || after[0]["id"] != "positive" || after[1]["id"] != "o" || after[1]["historical"] != true {
		t.Fatal(after)
	}
	old["sha256"] = archiveDigest([]byte(live[1].Text))
	if hits := rankSources("схема маршрута", live, []object{old}, nil, 3); len(hits) != 2 || hits[0]["id"] != "positive" {
		t.Fatal(hits)
	}
}

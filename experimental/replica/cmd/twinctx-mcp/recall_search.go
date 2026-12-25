//go:build sqlite_fts5

package main

import (
	"database/sql"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Names and identifiers constrain the search. Falling back to generic words
// when an explicitly named object is absent can surface unrelated memories.
func recallSearch(dir, prompt, project, personal string) ([]Fact, object, error) {
	var names, terms []string
	seen := make(map[string]bool)
	for i, token := range indexTokens.FindAllString(prompt, 128) {
		word := strings.ToLower(token)
		if len(word) > 128 || utf8.RuneCountInString(word) < 3 || seen[word] || recallNoise(word) {
			continue
		}
		seen[word] = true
		if strings.IndexFunc(word, unicode.IsLetter) < 0 {
			continue
		}
		// Sentence-initial capitalization alone does not identify a name.
		_, width := utf8.DecodeRuneInString(token)
		named := token != word && (i != 0 || strings.IndexFunc(token[width:], unicode.IsUpper) >= 0)
		if named || strings.IndexFunc(word, unicode.IsDigit) >= 0 {
			names = append(names, word)
		}
		terms = append(terms, word)
		if len(terms) == 16 {
			break
		}
	}
	if len(terms) == 0 {
		if personal != "" {
			return nil, localHint(dir, personal), nil
		}
		return nil, nil, nil
	}
	keys := terms
	if len(names) > 0 {
		keys = names
	}
	var hint object
	read := func(db *sql.DB) error {
		if personal != "" {
			hint = snapshotHint(db, dir, personal)
		}
		return nil
	}
	facts, _, err := searchIndexAt(dir, "", 60, time.Now().UnixMicro(), func(*sql.DB) (string, error) { return recallMatch(keys), nil }, read)
	if err != nil {
		return nil, object{"error": "local memory unavailable"}, err
	}
	return rankHints(facts, terms, project, len(names) > 0), hint, nil
}

func hintProject(f Fact) string {
	if f.ProjectID != "" {
		return f.ProjectID
	}
	if path, ok := strings.CutPrefix(f.ID, "vault:"); ok {
		parts := strings.Split(path, "/")
		for i, part := range parts {
			if strings.EqualFold(part, "projects") && i+2 < len(parts) {
				return parts[i+1]
			}
		}
	}
	return ""
}

// Keep FTS order on ties. A named object is a stronger signal than an
// isolated word. Otherwise require a majority of the question's terms.
func rankHints(facts []Fact, terms []string, project string, named bool) []Fact {
	type candidate struct {
		fact  Fact
		score int
		key   string
	}
	var ranked []candidate
	for _, f := range facts {
		body := strings.TrimPrefix(f.Text, strings.TrimPrefix(f.ID, "vault:")+"\n")
		lower := strings.ToLower(body)
		words := indexTokens.FindAllString(strings.ToLower(f.Text), -1)
		found := make(map[string]bool, len(terms))
		for _, w := range words {
			found[w] = true
		}
		matched, bonus := 0, 0
		for _, term := range terms {
			if found[term] {
				matched++
				if strings.Contains(lower, "#"+term) {
					bonus += 2
				}
			}
		}
		if !named && matched*2 <= len(terms) {
			continue
		}
		scope := hintProject(f)
		if project != "" && scope != "" {
			if strings.EqualFold(scope, project) {
				bonus += 9
			} else {
				bonus -= 9
			}
		}
		content := lower
		if strings.HasPrefix(content, "---\n") {
			if _, after, ok := strings.Cut(content[4:], "\n---\n"); ok {
				content = after
			}
		}
		for _, line := range strings.Split(content, "\n") {
			line = strings.TrimSpace(line)
			title := strings.TrimLeft(line, "# ")
			if strings.HasPrefix(title, "решение") || strings.HasPrefix(title, "decision") || strings.HasPrefix(title, "adr-") {
				bonus += 6
			}
			if strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "## ") {
				for _, term := range terms {
					if strings.Contains(title, term) {
						bonus += 2
					}
				}
				break
			}
			if title != "" && title != "---" {
				break
			}
		}
		ranked = append(ranked, candidate{f, matched*10 + bonus, strings.Join(strings.Fields(lower), " ")})
	}
	sort.SliceStable(ranked, func(i, j int) bool { return ranked[i].score > ranked[j].score })
	var out []Fact
	used := map[string]bool{}
	for _, c := range ranked {
		if c.score < ranked[0].score-8 || len(out) == 3 {
			break
		}
		if !used[c.key] {
			out = append(out, c.fact)
			used[c.key] = true
		}
	}
	return out
}

func recallMatch(terms []string) string {
	if len(terms) == 0 {
		return ""
	}
	return "\"" + strings.Join(terms, "\" OR \"") + "\""
}

func recallNoise(word string) bool {
	switch word {
	case "ладно", "понял", "поняла", "понятно", "ага", "окей", "хорошо", "отлично", "верно", "спасибо", "благодарю", "привет", "здравствуйте", "добрый", "день", "давай", "дальше", "продолжай",
		"нам", "нас", "мой", "мои", "моего", "наш", "нашего", "мне", "тебе", "где", "что", "чем", "кто", "как", "какая", "какие", "какое", "какой", "какую", "когда", "сколько", "зачем", "почему", "про", "это", "этот", "для", "или", "если", "там", "его", "она", "был", "было", "есть", "будет", "сейчас", "пожалуйста", "подскажи", "скажи", "знаешь", "помнишь", "напомни", "расскажи", "нужно", "можешь", "можно", "проект", "проекта", "проекту", "проекте", "обозначение", "название", "код", "цвет", "пароль",
		"yes", "okay", "fine", "thanks", "thank", "hello", "please", "what", "how", "where", "when", "why", "which", "who", "the", "for", "our", "you", "can", "tell", "about", "project", "code", "name", "color":
		return true
	}
	return false
}

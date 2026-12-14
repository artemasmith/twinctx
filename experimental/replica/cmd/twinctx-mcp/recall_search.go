//go:build sqlite_fts5

package main

import (
	"database/sql"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Names and identifiers constrain the search. Falling back to generic words
// when an explicitly named object is absent can surface unrelated memories.
func recallSearch(dir, prompt string) ([]Fact, error) {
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
	if len(names) > 0 {
		return searchIndex(dir, "", 3, func(*sql.DB) (string, error) {
			return recallMatch(names), nil
		})
	}
	if len(terms) == 0 {
		return nil, nil
	}
	return searchIndex(dir, "", 3, func(db *sql.DB) (string, error) {
		// A bounded posting count also works on tiny replicas where BM25
		// assigns nearly identical weights to all common words.
		var rare []string
		best := 65
		for _, term := range terms {
			var n int
			if err := db.QueryRow("SELECT count(*) FROM (SELECT rowid FROM words WHERE words MATCH ? LIMIT 65)", recallMatch([]string{term})).Scan(&n); err != nil {
				return "", err
			}
			if n == 0 || n >= 65 || n > best {
				continue
			}
			if n < best {
				rare = nil
				best = n
			}
			rare = append(rare, term)
		}
		return recallMatch(rare), nil
	})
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

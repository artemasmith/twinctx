//go:build sqlite_fts5

package main

import (
	"regexp"
	"strings"
	"sync"
	"unicode"
)

// A CLI forwarding an event to the Unix service never parses a turn.
// Keep compiled expressions on the processing side, once per process.
type expression func() *regexp.Regexp

func deferredPattern(pattern string) expression {
	return sync.OnceValue(func() *regexp.Regexp { return regexp.MustCompile(pattern) })
}

func (e expression) MatchString(s string) bool { return e().MatchString(s) }
func (e expression) ReplaceAllString(s, replacement string) string {
	return e().ReplaceAllString(s, replacement)
}

// Direct Unicode category checks avoid compiling large character classes
// on every one-shot invocation. Preserve the exact token boundaries and limit.
func termRune(r rune) bool { return unicode.IsLetter(r) || unicode.IsNumber(r) }

func scanTerms(s string, n int) []string {
	if n == 0 {
		return nil
	}
	start := -1
	var result []string
	for i, r := range s {
		if termRune(r) {
			if start < 0 {
				start = i
			}
		} else if start >= 0 {
			result = append(result, s[start:i])
			if len(result) == n {
				return result
			}
			start = -1
		}
	}
	if start >= 0 {
		result = append(result, s[start:])
	}
	return result
}
func invalidSpeech(s string) bool {
	for _, r := range s {
		if !termRune(r) && !unicode.IsMark(r) && !strings.ContainsRune(" ,.!?'’—–-", r) {
			return true
		}
	}
	return false
}

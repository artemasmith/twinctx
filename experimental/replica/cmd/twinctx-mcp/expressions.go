//go:build sqlite_fts5

package main

import (
	"regexp"
	"sync"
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
func (e expression) FindAllString(s string, n int) []string { return e().FindAllString(s, n) }
func (e expression) FindString(s string) string             { return e().FindString(s) }

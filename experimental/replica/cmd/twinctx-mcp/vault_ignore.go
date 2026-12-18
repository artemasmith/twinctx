//go:build sqlite_fts5

package main

import (
	"errors"
	"os"
	"path"
	"strings"
)

type vaultRules []string

func loadRules(file string) (vaultRules, string, error) {
	stamp, err := sourceStamp(file)
	if err != nil || stamp == "" {
		return nil, stamp, err
	}
	st, err := os.Lstat(file)
	if err != nil || st.Size() > 65536 {
		return nil, "", errors.New("invalid .twinctxignore size")
	}
	raw, err := readVaultFile(file, false)
	if err != nil {
		return nil, "", err
	}
	var rules vaultRules
	for _, line := range strings.Split(string(raw), "\n") {
		rule := strings.TrimSuffix(strings.TrimSpace(line), "/")
		if rule == "" || strings.HasPrefix(rule, "#") {
			continue
		}
		if _, err := path.Match(rule, ""); err != nil || strings.HasPrefix(rule, "!") || path.IsAbs(rule) || path.Clean(rule) != rule || strings.HasPrefix(rule, "../") || len(rules) >= 512 {
			return nil, "", errors.New("invalid .twinctxignore pattern")
		}
		rules = append(rules, rule)
	}
	return rules, stamp, nil
}

func (r vaultRules) excluded(rel, name string, dir bool) bool {
	if dir {
		switch name {
		case "node_modules", "venv", "__pycache__", "cache", "build", "dist", "target":
			return true
		}
	}
	for _, rule := range r {
		subject := name
		if strings.Contains(rule, "/") {
			subject = rel
		}
		if ok, _ := path.Match(rule, subject); ok {
			return true
		}
	}
	return false
}

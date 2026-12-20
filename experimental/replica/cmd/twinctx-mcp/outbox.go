//go:build sqlite_fts5

package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"
)

func remember(dir, text, project string) (string, error) {
	return rememberVersion(dir, text, project, nil, "")
}

func rememberVersion(dir, text, project string, meta map[string]string, operation string) (string, error) {
	if reservedMemory(project) {
		return "", errors.New("reserved memory project")
	}
	var token [16]byte
	if operation != "" {
		token = clientToken(project, operation)
	} else if _, err := rand.Read(token[:]); err != nil {
		return "", err
	}
	id := "mcp-" + hex.EncodeToString(token[:])
	fields := map[string]string{"id": id, "text": text}
	if project != "" {
		fields["project_id"] = project
	}
	for k, v := range meta {
		fields[k] = v
	}
	if operation == "" && fields["supersedes"] == "" {
		return appendRecord(dir, fields)
	}
	return appendClientFact(dir, fields)
}

// Keep one persistence boundary for MCP, hook deliveries and derived records.
func appendRecord(dir string, fields map[string]string) (string, error) {
	id, text, project := fields["id"], fields["text"], fields["project_id"]
	if id == "" || len(id) > 256 || strings.TrimSpace(text) == "" || len(text) > 64<<10 || len(project) > 256 || !utf8.ValidString(text) || !utf8.ValidString(project) {
		return "", errors.New("invalid memory")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 || info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return "", errors.New("unsafe replica directory")
	}
	path := filepath.Join(dir, "outbox.jsonl")
	cfg, err := os.OpenFile(filepath.Join(dir, "config.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer cfg.Close()
	var config struct{ Sources []string }
	raw, err := io.ReadAll(io.LimitReader(cfg, 1<<20))
	if err != nil || json.Unmarshal(raw, &config) != nil {
		return "", errors.New("invalid sync configuration")
	}
	enabled := false
	for _, source := range config.Sources {
		if source == path {
			enabled = true
			break
		}
	}
	if !enabled {
		return "", errors.New("outbox not configured")
	}

	// Marshal a map so the byte order matches twinsync's canonical checkpoint.
	line, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return "", err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return "", err
	}
	info, err = f.Stat()
	if err != nil {
		return "", err
	}
	stat := info.Sys().(*syscall.Stat_t)
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
		return "", errors.New("unsafe outbox")
	}
	// Never join a new fact to a torn line left by a previous writer.
	if info.Size() > 0 {
		var tail [1]byte
		if _, err = f.ReadAt(tail[:], info.Size()-1); err != nil || tail[0] != '\n' {
			return "", errors.New("incomplete outbox")
		}
	}
	if _, err = f.Write(line); err != nil {
		return "", err
	}
	if err = f.Sync(); err != nil {
		return "", err
	}
	if info.Size() == 0 {
		parent, err := os.Open(dir)
		if err != nil {
			return "", err
		}
		defer parent.Close()
		if err = parent.Sync(); err != nil {
			return "", err
		}
	}
	return id, nil
}

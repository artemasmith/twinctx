//go:build sqlite_fts5

package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"
)

type memorySettings struct{ Enabled, Automatic, Enrich, Collect bool }

func reservedMemory(project string) bool {
	return project == dialogProject || project == "owner-card-v1" || project == "owner-archive-v1"
}

// Presence selects the new contract. An invalid file must never silently
// re-enable a legacy remote write.
func memoryMode(dir string) (memorySettings, bool) {
	var off memorySettings
	if !privateDir(dir) {
		return off, true
	}
	f, err := os.OpenFile(filepath.Join(dir, "memory.json"), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return off, !os.IsNotExist(err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return off, true
	}
	stat := info.Sys().(*syscall.Stat_t)
	if stat.Uid != uint32(os.Geteuid()) || stat.Nlink != 1 {
		return off, true
	}
	var cfg memorySettings
	dec := json.NewDecoder(io.LimitReader(f, 4097))
	dec.DisallowUnknownFields()
	if info.Size() > 4096 || dec.Decode(&cfg) != nil || dec.Decode(new(any)) != io.EOF {
		return off, true
	}
	return cfg, true
}

func flushMemory(dir string) error {
	cfg, primary := memoryMode(dir)
	if !primary {
		return flushDialog(dir)
	}
	if !cfg.Enabled {
		return errors.New("invalid or disabled memory settings")
	}
	if !cfg.Automatic || !cfg.Enrich {
		return nil
	}
	if configuredCommand(dir, true).Command == nil {
		return nil
	}
	send := deliverLocal(dir)
	if cfg.Collect {
		return errors.Join(send, collectMemory(dir))
	}
	return send
}

// Only the private hook can add a personal hint. Prefer a matching current
// card entry to the underlying statement. Never query the history archive.
func localHint(dir, q string) object {
	var parts, identifiers, attributes []string
	// Mixed identifiers are literal anchors. Stemming Маяк000 to Маяк0*
	// would match other subjects even if the attribute also matches.
	for i, token := range indexTokens.FindAllString(strings.ToLower(q), -1) {
		if strings.IndexFunc(token, unicode.IsDigit) >= 0 && strings.IndexFunc(token, unicode.IsLetter) >= 0 {
			identifiers = append(identifiers, `"`+token+`"`)
			continue
		}
		// Some generic stop words are discriminating attributes when
		// the question identifies a specific subject.
		switch token {
		case "цвет", "обозначение", "название", "код", "color", "colour", "name", "code":
			attributes = append(attributes, `"`+token+`"`)
		}
		if i >= 64 || utf8.RuneCountInString(token) < 4 || recallNoise(token) {
			continue
		}
		switch token {
		case "меня", "мене", "себя", "моей", "нашей", "нашего", "наши", "моих", "моему", "есть", "будет", "какие", "какую", "какого", "который", "your", "have", "does":
			continue
		}
		// Match common inflected forms while leaving short identifiers exact.
		r := []rune(token)
		if len(r) >= 6 && r[0] >= 'а' && r[0] <= 'я' {
			parts = append(parts, "\""+string(r[:len(r)-2])+"\"*")
		} else {
			parts = append(parts, "\""+token+"\"")
		}
	}
	match := strings.Join(parts, " OR ")
	if len(identifiers) > 0 {
		// Require the requested attribute too: an unrelated, newer preference
		// for the same subject must not displace a matching correction.
		match = strings.Join(append(append(identifiers, attributes...), parts...), " AND ")
	}
	if match == "" {
		return object{}
	}
	for _, project := range []string{"owner-card-v1", dialogProject} {
		hits, err := searchIndex(dir, project, 1, func(*sql.DB) (string, error) { return match, nil })
		if err != nil {
			return object{"error": "local memory unavailable"}
		}
		if len(hits) > 0 {
			return object{"hits": hits}
		}
	}
	return object{}
}

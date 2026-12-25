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
	"time"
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

var revision = deferredPattern(`(?i)(^|[ ,])(вместо|теперь|передумал[аи]?|перенесли|переносим|уточнение|поправка|instead|now|changed|rescheduled|correction)([ ,.!]|$)`)

// Only the private hook can add a personal hint. Prefer a matching current
// card entry to the underlying statement. Never query the history archive.
func localHint(dir, q string) object {
	return snapshotHint(nil, dir, q)
}

func snapshotHint(db *sql.DB, dir, q string) object {
	var parts, identifiers, attributes []string
	short := map[string]bool{}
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
		if i >= 64 || utf8.RuneCountInString(token) < 3 || recallNoise(token) {
			continue
		}
		switch token {
		case "меня", "мене", "себя", "моей", "нашей", "нашего", "наши", "моих", "моему", "есть", "будет", "какие", "какую", "какого", "который", "your", "have", "does",
			"моя", "моё", "мое", "наш", "для", "при", "тут", "тоже", "после", "куда", "теперь", "обычно", "всего", "вместо", "люблю", "нравится", "нравятся", "выбрал", "выбрали", "выбрала", "предпочитаю", "решили", "договорились", "решил", "была", "были", "больше", "лучше", "выбираю", "был", "планируем", "всё", "чего",
			"did", "was", "are", "and", "would", "should", "this", "that", "like", "prefer", "usual", "usually", "choose", "chose", "decide", "decided", "agree", "agreed", "now", "with", "from", "for", "mine",
			"том", "часу", "котором", "часов", "время", "времени", "временем", "какое", "каком", "какую-нибудь", "будем", "итоге", "сошлись", "согласовали", "условились", "договорённость", "договоренность", "остановились", "порешили", "решено", "решить", "запланировали", "назначили", "выбор", "начинается", "плану", "быть", "чтобы", "насчёт", "насчет",
			"settled", "scheduled", "confirmed", "will", "shall", "time", "our", "wasn", "were", "arranged", "remind", "plan", "plans", "start", "starting":
			continue
		}
		stem, prefix := topicPrefix(token)
		if prefix && token == stem && utf8.RuneCountInString(stem) == 4 {
			short[stem] = true
		}
		term := `"` + stem + `"`
		if prefix {
			term += "*"
		}
		parts = append(parts, term)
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
	if db == nil {
		own, err := openFreshIndex(dir)
		if err != nil {
			return object{"error": "local memory unavailable"}
		}
		defer own.Close()
		if _, err = own.Exec("BEGIN DEFERRED"); err != nil {
			return object{"error": "local memory unavailable"}
		}
		defer own.Exec("ROLLBACK")
		db = own
	}
	at := time.Now().UnixMicro()
	for _, project := range []string{"owner-card-v1", dialogProject} {
		// Search a bounded recent window. Matching several topical words
		// outranks incidental overlap. Equal support preserves source order,
		// so the newest correction wins in the owner journal.
		hits, _, err := searchSnapshot(db, dir, match, project, 24, at)
		if err != nil {
			return object{"error": "local memory unavailable"}
		}
		if len(hits) > 0 {
			if len(short) == 0 && (len(identifiers) > 0 || len(parts) < 2 || len(hits) == 1) {
				return object{"hits": hits[:1]}
			}
			best, score := 0, 0
			for i, hit := range hits {
				tokens := indexTokens.FindAllString(strings.ToLower(hit.Text), -1)
				n := 0
				for _, part := range parts {
					prefix := strings.HasSuffix(part, "*")
					value := strings.Trim(part, "\"*")
					for _, word := range tokens {
						if word == value || (prefix && strings.HasPrefix(word, value) && (!short[value] || shortInflection(word, value))) {
							n++
							break
						}
					}
				}
				// An explicit update can omit one qualifier. Do not allow
				// an older correction to beat a newer equally specific note.
				if project == dialogProject && i == 0 && n > 0 && revision.MatchString(hit.Text) {
					n++
				}
				if n > score {
					best, score = i, n
				}
			}
			if score > 0 {
				return object{"hits": hits[best : best+1]}
			}
		}
	}
	return object{}
}

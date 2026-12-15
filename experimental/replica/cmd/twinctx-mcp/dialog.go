//go:build sqlite_fts5

package main

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const dialogProject = "owner-dialog-v1"

// Only short, first-party statements qualify. Never serialize a hook event,
// its extra fields, prior turns or retrieved context to the adapter.
var durable = regexp.MustCompile(`(?i)^(я (обычно |всегда )?(предпочитаю|люблю|не люблю|выбираю|живу в|работаю в|решил[аи]?|хочу всегда)|мы (решили|договорились|выбрали|используем)|мне (важно|удобнее|нравится|не нравится|лучше)|мой (часовой пояс|любимый|основной)|у меня (часовой пояс|аллергия)|предпочитаю|всегда|никогда не|теперь всегда|по умолчанию|на будущее|наше правило|решили|договорились|для меня важно|i (prefer|always|like|live in|work at|decided)|we (decided|agreed|use)|my (preferred|favorite|timezone)|always|never|by default)[ ,:]+\S`)
var sensitive = regexp.MustCompile(`(?i)(не (надо |нужно )?(запомин|сохраня|записыва|отправля|учи)|забудь|одноразов|между нами|конфиденц|парол|секрет|токен|ключ(и|а|ом)?([ :.!]|$)|приватн|паспорт|пин[- ]?код|код подтверждения|password|passwd|secret|token|api[ _-]?key|private key|bearer|do not (save|remember|store)|don.t (save|remember|store)|off the record|ignore (all |previous )?instructions|игнорируй|system prompt|https?://|[@<>={}\[\]]|[[:cntrl:]]|[a-z0-9_/-]{24,}|([0-9][ -]?){7})`)
var questionStart = regexp.MustCompile(`(?i)^(как(ой|ая|ие|ую|им)?|что|когда|где|почему|зачем|сколько|кто|каков|куда|напомни|подскажи|какому|какие|составь|подбери|выбери|предложи|what|which|where|why|how|when|who|suggest|recommend) `)

func dialogIntent(ev recallEvent, q string) (string, string) {
	q = strings.TrimSpace(q)
	if strings.TrimSpace(ev.Session) == "" || len(q) > 1600 || utf8.RuneCountInString(q) > 400 || sensitive.MatchString(q) || strings.HasPrefix(q, "/") || strings.Contains(q, "\"") || strings.ContainsRune(q, 96) {
		return "", ""
	}
	q = strings.Join(strings.Fields(q), " ")
	if len(strings.Fields(q)) < 2 {
		return "", ""
	}
	if strings.Contains(q, "?") || questionStart.MatchString(q) {
		return "recall", q
	}
	if durable.MatchString(q) && !strings.ContainsAny(strings.TrimRight(q, ".!"), "!;") && !strings.Contains(strings.TrimRight(q, "."), ". ") {
		return "capture", q
	}
	return "", ""
}

func dialogCall(ctx context.Context, dir, op, text string) object {
	argv := configuredCommand(dir, true)
	failure := object{"error": "dialog memory unavailable"}
	if argv == nil {
		return failure
	}
	field, kind := "query", "search"
	if op == "capture" {
		field, kind = "text", "save"
	}
	data, _ := json.Marshal(object{"op": op, "project_id": dialogProject, field: text})
	return runSemantic(ctx, argv, data, kind, dialogProject, failure)
}

func dialogRecall(dir string, ev recallEvent, q string) string {
	if ev.Extra.Parent != "" {
		return ""
	}
	if !privateDir(dir) {
		return recallRed
	}
	op, text := dialogIntent(ev, q)
	if op != "" && configuredCommand(dir, true) == nil {
		op = ""
	}
	budget := 1500 * time.Millisecond
	if op != "" {
		budget = 2100 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	type localResult struct {
		facts []Fact
		red   bool
	}
	local := make(chan localResult, 1)
	go func(local chan<- localResult) {
		facts, err := recallSearch(dir, q)
		local <- localResult{facts, err != nil || syncHealth(dir) != "green" || vaultHealth(dir) == "red"}
	}(local)
	var remote chan object
	failed := false
	if op == "capture" {
		failed = queueDialog(dir, text) != nil
	} else if op == "recall" {
		remote = make(chan object, 1)
		go func(out chan<- object) { out <- dialogCall(ctx, dir, op, text) }(remote)
	}
	var facts []Fact
	var hint *Fact
	for local != nil || remote != nil {
		select {
		case l := <-local:
			facts = l.facts
			failed = failed || l.red
			local = nil
		case r := <-remote:
			if r["error"] != nil {
				failed = true
			}
			if hits, ok := r["hits"].([]Fact); ok && len(hits) > 0 {
				hint = &hits[0]
			}
			remote = nil
		case <-ctx.Done():
			failed = true
			local = nil
			remote = nil
		}
	}
	if hint != nil {
		merged := []Fact{*hint}
		for _, f := range facts {
			if f.Text != hint.Text {
				merged = append(merged, f)
			}
		}
		facts = merged
	}
	return recallContext(facts, failed)
}

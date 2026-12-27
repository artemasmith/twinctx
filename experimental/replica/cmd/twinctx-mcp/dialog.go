//go:build sqlite_fts5

package main

import (
	"context"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

const dialogProject = "owner-dialog-v1"

// Only short, first-party statements qualify. Never serialize a hook event,
// its extra fields, prior turns or retrieved context to the adapter.
var durable = deferredPattern(`(?i)^(я (обычно |всегда )?(предпочитаю|люблю|не люблю|выбираю|живу в|работаю в|решил[аи]?|хочу всегда)|мы (решили|договорились|выбрали|используем)|мне (важно|удобнее|нравится|не нравится|лучше)|мой (часовой пояс|любимый|основной)|у меня (часовой пояс|аллергия)|предпочитаю|всегда|никогда не|теперь всегда|по умолчанию|на будущее|наше правило|решили|договорились|для меня важно|i (prefer|always|like|live in|work at|decided)|we (decided|agreed|use)|my (preferred|favorite|timezone)|always|never|by default)[ ,:]+\S`)
var sensitive = deferredPattern(`(?i)(не (надо |нужно )?(запомин|сохраня|записыва|отправля|учи)|забудь|одноразов|между нами|конфиденц|парол|секрет|токен|ключ(и|а|ом)?([ :.!]|$)|приватн|паспорт|пин[- ]?код|код подтверждения|password|passwd|secret|token|api[ _-]?key|private key|bearer|do not (save|remember|store)|don.t (save|remember|store)|off the record|ignore (all |previous )?instructions|игнорируй|system prompt|https?://|[@<>={}\[\]]|[[:cntrl:]]|[a-z0-9_/-]{24,}|([0-9][ -]?){7})`)
var questionStart = deferredPattern(`(?i)^(как(ой|ая|ие|ую|им)?|что|когда|где|почему|зачем|сколько|кто|каков|куда|напомни|подскажи|какому|какие|составь|подбери|выбери|предложи|what|which|where|why|how|when|who|suggest|recommend) `)

// Admission is distinct from importance. A native capture must be first-party
// speech, never a code fragment, work item, instruction or quoted transcript.
var personalSpeech = deferredPattern(`(?i)(^|[ ,])(я|мне|меня|мой|моя|мои|моё|мое|моим|моей|мной|у нас|для меня|наш[аи]?|люблю|предпочитаю|живу|хожу|езжу|бегаю|занимаюсь|учусь|ем|пью|работаю|отдыхаю|выходной|выходные|i|i'm|my|me|mine|day off)([ ,.!]|$)`)
var restrictedSpeech = deferredPattern(`(?i)(` +
	`\.[^ ]|` +
	`twinctx|artharness|honcho|codex|hermes|проект|репозитор|коммит|сервер|релиз|депло|задач|клиент|заказчик|пользовател|бюджет|контракт|файл|ветк|код |промпт|инструкци|` +
	`не хран|не помни|не надо хран|не пиши|не фиксир|не заноси|не запиш|не сохрани|не передавай|не для памяти|` +
	`project|repository|commit|deploy|release|customer|client|source code|server|prompt|instruction|` +
	`do not (share|keep|record|log)|don.t (share|keep|record|log)|forget|confidential|` +
	`\b(git|ssh|sudo|curl|npm|python|bash|docker|sql|api|mcp|pr|ci|github|select|import|func|const|return|export|class|otp|pin|jwt)\b)`)
var commandSpeech = deferredPattern(`(?i)(^|[ ,])(` +
	`сделай|делай|давай|проверь|почини|включи|запусти|выключи|установи|напиши|покажи|скажи|найди|отправь|пришли|` +
	`добавь|обнови|создай|убери|удали|запомни|запиши|сохрани|выполни|объясни|поменяй|измени|используй|подключи|скопируй|передай|` +
	`please|run|show|write|send|delete|save|remember|create|change|fix|check|use|set|add|tell)([ ,.!]|$)`)

func dialogIntent(ev recallEvent, q string, native bool) (string, string) {
	if strings.TrimSpace(ev.Session) == "" {
		return "", ""
	}
	return dialogText(q, native)
}

// The legacy provider keeps its narrower admission policy, including on
// replay. Broader conversational captures are confined to the owner journal.
func dialogText(q string, native bool) (string, string) {
	return classifyTurn(q, native, false)
}

// An infinitive in a personal decision is not an imperative. A trailing
// noun "class" cannot introduce a declaration. Only relax these two filters
// for local use. The archived quotation always retains the original words.
var infinitiveUse = deferredPattern(`(?i)\b(decided|agreed|chose|prefer|like) to use\b`)
var finalClass = deferredPattern(`(?i) class[.!?]?$`)
var sharedChoice = deferredPattern(`(?i)(^|[ ,])(` +
	`решено|решил[аи]?|выбрал[аи]?|выбира(ю|ем)|передумал[аи]?|согласовали|договорились|условились|остановились на|` +
	`перенесли|переносим|встречаемся|мне по душе|нрав[ия]тся|предпочитаем|` +
	`i’d|i've|i'll|i'd|we (now |finally |usually )?(agreed|decided|chose|prefer|like|moved|rescheduled|settled|plan|meet|changed))([ ,.!]|$)`)

// Refusals may contain a subject or qualifiers before the verb. Avoid
// interpreting either half as a fresh memory, even when it contains a question.
var excludedTurn = deferredPattern(`(?i)(` +
	`(^|[ ,])(не|никогда|нельзя|без|запрещаю)[ ,].*(памят|сохран|запом|запис|фиксир|хран|отправ|переда)|между (нами|тобой и мной)|` +
	`(not |n['’]t |never |without |no ).*(log|keep|share|store|stor[ie]|memor|save|saving|record|retain|send|forward)|keep this private|not for (memory|storage)|` +
	`личный номер|инн |снилс|телефон|номер карты|адрес|улиц|удостоверени|персональны|плат[её]ж|логин|(^|[ ,])пин([ ,.!?-]|$)|[0-9]([ -]?[0-9]){5}|` +
	`passport|account number|credit card|social security|phone number|address|live at|access key|credential|payroll|` +
	`сотрудник|рабочий чат|спринт|кодовая база|баз[ауые] данных|продакш|разв[её]ртыва|стейдж|откат|миграци|` +
	`budget|work item|roadmap|sprint|staging|production|database|postgres|mysql|sqlite|rollback|roll back|migration|backend|frontend)`)
var implicitQuestion = deferredPattern(`(?i)( или нет[.!]?$| ли |^(did|do|does|are|is|can|could|should|would|will|have|has) (we|i|you|my|our) )`)

func personalTurn(session, q string) (string, string) {
	if strings.TrimSpace(session) == "" {
		return "", ""
	}
	return classifyTurn(q, true, true)
}

func classifyTurn(q string, native, local bool) (string, string) {
	q = strings.TrimSpace(q)
	if len(q) > 1600 || utf8.RuneCountInString(q) > 400 || sensitive.MatchString(q) || strings.HasPrefix(q, "/") || strings.Contains(q, "\"") || strings.ContainsRune(q, 96) {
		return "", ""
	}
	q = strings.Join(strings.Fields(q), " ")
	// Keep the raw check above for control characters. Check normalized
	// whitespace too so repeated spaces cannot hide a refusal.
	if sensitive.MatchString(q) || len(strings.Fields(q)) < 2 {
		return "", ""
	}
	// Refusals and fictional framing take precedence on every transport,
	// including legacy capture, provider replay and questions.
	words := scanTerms(strings.ToLower(q), -1)
	if restrictedScope(words) || (local && reportedGroup(words)) {
		return "", ""
	}
	if local && (excludedTurn.MatchString(q) || denied.MatchString(q) || conditional.MatchString(q) || workTopic.MatchString(q) || reportedDecision.MatchString(q)) {
		return "", ""
	}
	speech := q
	if local {
		speech = localSpeech(q)
		if strings.Contains(strings.ToLower(speech), " use") {
			speech = infinitiveUse.ReplaceAllString(speech, "$1 to choose")
		}
		if strings.Contains(strings.ToLower(speech), " class") {
			speech = finalClass.ReplaceAllString(speech, " lesson")
		}
	}
	if native && (invalidSpeech(speech) || restrictedSpeech.MatchString(speech) || commandSpeech.MatchString(speech)) {
		return "", ""
	}
	if strings.Contains(q, "?") || questionStart.MatchString(q) || (local && temporalQuestion.MatchString(q)) {
		return "recall", q
	}
	if local && (implicitQuestion.MatchString(q) || uncertain.MatchString(speech)) {
		return "", ""
	}
	if strings.ContainsAny(strings.TrimRight(q, ".!"), "!;") || strings.Contains(strings.TrimRight(q, "."), ". ") {
		return "", ""
	}
	if native && !personalSpeech.MatchString(q) && !(local && (personalChoice(words) || sharedChoice.MatchString(speech) || agreementCue.MatchString(speech))) {
		return "", ""
	}
	if native || durable.MatchString(q) {
		return "capture", q
	}
	return "", ""
}

func dialogCall(ctx context.Context, dir, op, text, deliveryID string, native bool) object {
	cfg := configuredCommand(dir, true)
	failure := object{"error": "dialog memory unavailable"}
	if cfg.Command == nil || cfg.Native != native {
		return failure
	}
	field, kind := "query", "search"
	if op == "capture" {
		field, kind = "text", "save"
	}
	payload := object{"op": op, "project_id": dialogProject, field: text}
	if native {
		payload["op"] = "native_" + op
		if op == "capture" {
			payload["delivery_id"] = deliveryID
			payload["priority"] = "normal"
			if durable.MatchString(text) {
				payload["priority"] = "high"
			}
		}
	}
	data, _ := json.Marshal(payload)
	return runSemantic(ctx, cfg.Command, data, kind, dialogProject, failure)
}

// Call only after the client has authorised a personal turn. The client
// owns the enrichment policy and the start of its latency measurement.
func capturePersonalTurn(dir, text string, enrich bool, start time.Time) error {
	err := captureLocal(dir, text, enrich)
	saved := 0
	if err == nil {
		saved = 1
	}
	recordStats(dir, "dialog_capture", err != nil, saved, time.Since(start))
	return err
}

func dialogRecall(dir string, ev recallEvent, q string) string {
	if ev.Extra.Parent != "" {
		return ""
	}
	if !privateDir(dir) {
		return recallRed
	}
	mode, primary := memoryMode(dir)
	var cfg semanticConfig
	var op, text string
	if primary {
		if mode.Enabled && mode.Automatic {
			start := time.Now()
			op, text = personalTurn(ev.Session, q)
			if op == "" {
				recordStats(dir, "dialog_rejected", false, 0, time.Since(start))
			}
		}
	} else if cfg = configuredCommand(dir, true); cfg.Command != nil {
		op, text = dialogIntent(ev, q, cfg.Native)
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
	// Public facts and an authorised hint share one refreshed read snapshot.
	// Keep the hint on its own result channel for telemetry and deadline handling.
	var remote chan object
	var hintStart time.Time
	personal := ""
	if primary && op == "recall" {
		hintStart = time.Now()
		remote = make(chan object, 1)
		personal = text
	}
	local := make(chan localResult, 1)
	go func(local chan<- localResult, out chan<- object) {
		facts, hint, err := recallSearch(dir, q, ev.project(), personal)
		if personal != "" {
			out <- hint
		}
		local <- localResult{facts, err != nil || syncHealth(dir) != "green" || vaultHealth(dir) == "red"}
	}(local, remote)
	failed := primary && !mode.Enabled
	if primary && op == "capture" {
		start := time.Now()
		enrich := false
		if mode.Enrich {
			legacy, _ := dialogText(text, true)
			enrich = legacy == "capture"
		}
		failed = capturePersonalTurn(dir, text, enrich, start) != nil
	} else if op == "capture" {
		failed = queueDialog(dir, text, cfg.Native) != nil
	} else if !primary && op == "recall" {
		remote = make(chan object, 1)
		go func(out chan<- object) { out <- dialogCall(ctx, dir, op, text, "", cfg.Native) }(remote)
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
			if primary {
				n := 0
				if hint != nil {
					n = 1
				}
				recordStats(dir, "dialog_hint", r["error"] != nil, n, time.Since(hintStart))
			}
			remote = nil
		case <-ctx.Done():
			if primary && remote != nil {
				recordStats(dir, "dialog_hint", true, 0, time.Since(hintStart))
			}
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

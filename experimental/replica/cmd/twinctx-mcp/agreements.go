//go:build sqlite_fts5

package main

import (
	"strings"
	"unicode"
)

// Local processing only. Keep the provider's narrower input path intact.
// A completed decision can omit the subject in Russian. In English require
// first-person attribution or an explicit impersonal confirmation.
var agreementCue = deferredPattern(`(?i)(^|[ ,])(` +
	`сошлись|договор[её]нность|порешили|уговорились|согласились|пришли к единому мнению|определились|согласовано|договорено|утвердили|утверждено|назначили|назначено|запланировали|закрепили|зафиксировали|подтвердили|решили|остановились|по рукам|пришли к (согласию|решению)|` +
	`переношу|передвинули|перенес[её]н[аоы]?|` +
	`(we|i)(['’]ve| have)? (all |both |finally |now |just |already )?(agreed|arranged|confirmed|decided|picked|chose|settled|landed on|fixed|booked|scheduled|rescheduled|moved|made plans|shook hands|went with|opted for)|` +
	`we(['’]ll| will|['’]re| are) (meet|meeting|having|moving|bringing)|` +
	`our (agreement|arrangement|decision|plan)|it(['’]s| is) (settled|agreed|decided|confirmed))([ ,.!]|$)`)

// Do not turn an idea, a reported conversation or a denial into a commitment.
var uncertain = deferredPattern(`(?i)(^|[ ,])(` +
	`возможно|может|наверное|предположим|вдруг|допустим|предлагаю|якобы|бы|вроде|пока не|не факт|вряд ли|похоже|обсуждаем|` +
	`maybe|perhaps|might|could|would|tentative|possibly|probably|thought|considering|suppose|supposing|imagine|hypothetically|apparently)([ ,.!?]|$)`)
var denied = deferredPattern(`(?i)(^|[ ,])((не|никто не|так и не) ([а-яёa-z]+ ){0,2}(договор|услов|сошл|пореш|реш|выбра|соглас|подтверд|утверд|назнач|определ|планир|встреч|перен|обещ|ид[её]м|едем|созвон|по[её]дем|предполага|остан|зафикс|собира|подход)|нет договор[её]нности|отменили|отменяется|(not|never|nobody|no|[a-z]+n['’]t) ([а-яёa-z]+ ){0,2}(agree|decid|plan|settl|arrange|confirm|schedul|meet|choose|pick|commit)|cancelled|canceled)`)

// A subject explicitly attributed to others cannot grant permission
// to persist an agreement. Apply this to the whole turn, including quotes.
var reportedDecision = deferredPattern(`(?i)(^|[ ,])(они|родители|коллеги|соседи|друзья|сотрудники|одноклассники|партн[её]ры|он|она|рассказал[аи]?|сказал[аи]?|думал[аи]?|передал[аи]?|говорят|they|he|she|said|told|reportedly)([ ,.!?]|$)`)
var workTopic = deferredPattern(`(?i)(смет[ауые]|подрядчик|совещани|дедлайн|спецификаци|тендер|поставщик|план[её]рк|заказчи|делов[а-яё]* встреч|зарплат|сделк|техническ|техзадан|стендап|контрагент|интеграц|разработк|миграци|развернуть|рабоч(ая|ей|ую) (групп|встреч)|work meeting|standup|deadline|vendor|stakeholder|contractor|business meeting|salary|invoice|milestone|procurement|database)`)
var conditional = deferredPattern(`(?i)(^|[ ,])(если|if|unless|whether|suppose|assuming)([ ,.!?]|$)`)

var temporalQuestion = deferredPattern(`(?i)^(во сколько|в котором часу|на какое время|к какому времени|в какой день|на какой день|в какое время|at what time|remind me when) `)
var preferenceForm = deferredPattern(`(?i)\bwould rather\b`)
var clockTime = deferredPattern(`\b([01]?[0-9]|2[0-3]):[0-5][0-9]\b`)
var agreementIntro = deferredPattern(`(?i)^((мы )?(решили|договорились|условились|сошлись|согласовали|выбрали|договор[её]нность|решено|поправка|уточнение|уточняю|исправление|обновление|решение|мой выбор|по умолчанию|предпочитаю|предпочтение|новый план)|(we )?(agreed|decided|settled|correction|update|decision|change of plan)): `)

// Colons are disallowed in transcripts and payloads. Mask only valid clock
// times and explicit introductory clauses for classification, never storage.
func localSpeech(text string) string {
	if strings.Contains(strings.ToLower(text), "would rather") {
		text = preferenceForm.ReplaceAllString(text, "prefer")
	}
	if strings.Contains(text, ":") {
		text = clockTime.ReplaceAllString(text, "time")
		text = agreementIntro.ReplaceAllString(text, "$1, ")
	}
	return text
}

// Use an action stem to connect nouns and verb forms. Avoid shortening
// mixed identifiers, numbers and very short words into ambiguous prefixes.
func topicPrefix(word string) (string, bool) {
	if strings.IndexFunc(word, unicode.IsDigit) >= 0 {
		return word, false
	}
	r := []rune(word)
	if len(r) < 4 {
		return word, false
	}
	if r[0] >= 'а' && r[0] <= 'я' {
		for _, suffix := range []string{"аемся", "яемся", "имся", "ались", "ились", "аться", "иться", "яем", "аем", "ать", "ить", "ами", "ями", "ают", "яют", "емся", "ете", "ится", "ем", "им", "ет", "ют", "ут"} {
			if stem, ok := strings.CutSuffix(word, suffix); ok && len([]rune(stem)) >= 4 {
				return stem, true
			}
		}
		return string(r[:max(4, len(r)-2)]), true
	}
	if r[0] >= 'a' && r[0] <= 'z' {
		for _, suffix := range []string{"ing", "ed", "es", "s"} {
			if stem, ok := strings.CutSuffix(word, suffix); ok && len(stem) >= 4 {
				return stem, true
			}
		}
	}
	return word, false
}

// Preserve the boundary of short roots. Unconstrained prefix matches
// confuse unrelated words such as a harbour and a portrait.
func shortInflection(word, stem string) bool {
	suffix, ok := strings.CutPrefix(word, stem)
	if !ok {
		return false
	}
	switch suffix {
	case "", "а", "я", "у", "ю", "е", "и", "ы", "о", "ом", "ем", "ам", "ям", "ов", "ев", "ах", "ях", "ами", "ями",
		"ать", "ять", "ить", "ает", "яет", "ают", "яют", "аем", "яем", "аю", "яю", "ал", "ала", "али", "им", "ит", "ят", "ут", "аемся", "имся", "аться", "иться":
		return true
	}
	return false
}

//go:build sqlite_fts5

package main

import (
	"strings"
	"unicode"
)

// Interpret the scope of the entire turn before using any part of it.
// Never infer permission from the position of a qualifier relative to a
// statement. Explicit memory management belongs to the dedicated controls.
func hasStem(word string, stems ...string) bool {
	for _, stem := range stems {
		if strings.HasPrefix(word, stem) {
			return true
		}
	}
	return false
}

func restrictedScope(words []string) bool {
	var limit, here, once, negate, storage bool
	for _, word := range words {
		switch word {
		case "не", "нет", "нельзя", "никогда", "без", "никакой", "ни", "против", "вне", "мимо", "исключи", "незачем", "not", "never", "no", "without", "skip", "avoid", "outside", "off", "omit", "disallow", "out":
			negate = true
		case "только", "лишь", "единожды", "исключительно", "just", "only", "solely", "strictly", "один", "одного", "this", "этот", "одно", "одну", "эту", "одним":
			limit = true
		case "раз", "раза", "разок", "once", "time":
			once = true
		case "сейчас", "здесь", "тут", "пока", "сегодня", "ныне", "ситуации", "here", "now", "today", "current", "temporary", "present":
			here = true
		}
		if hasStem(word, "памят", "запомин", "запомн", "сохран", "записыва", "фиксир", "конфиденц", "разов", "однораз", "однократ", "запре", "забуд", "секрет", "приватн", "временн", "memor", "remember", "persist", "retention", "confidential", "private", "temporar", "ephemeral", "discard", "forget") {
			return true
		}
		here = here || hasStem(word, "ответ", "реплик", "сообщени", "разговор", "бесед", "диалог", "запрос", "обсуждени", "сеанс", "чат", "контекст", "обращени", "сесси", "текущ", "reply", "replies", "response", "answer", "prompt", "message", "conversation", "session", "interaction", "request", "chat", "turn", "exchange")
		storage = storage || hasStem(word, "запис", "хран", "остав", "отклад", "остава", "оста", "внос", "включ", "занос", "замет", "блокнот", "добав", "логир", "архив", "профил", "журнал", "истори", "учитыва", "использ", "передава", "пиши", "впис", "досье", "удерж", "накоп", "след", "будущ", "индекс", "storage", "stor", "sav", "retain", "log", "keep", "record", "note", "write", "profile", "history", "file", "archive", "future", "track", "index", "learn", "cache", "carry")
		negate = negate || hasStem(word, "отказ", "воздерж", "исключ", "удали", "удалять", "избег", "ненуж", "ненад", "don", "isn", "didn", "shouldn", "mustn", "won", "can’t", "shouldn't")
	}
	return (limit && (here || once)) || (storage && (negate || limit))
}

// Reject explicit subjects outside the owner conversation. In particular,
// an unqualified plural noun before a past-tense agreement is not an
// omitted first-person plural. Prepositional phrases can introduce a topic.
func reportedGroup(words []string) bool {
	for i, word := range words {
		if word == "мы" || word == "я" || word == "наш" || word == "нами" || word == "нас" {
			return false
		}
		if i == 0 || !hasStem(word, "договорил", "решили", "сошлись", "согласил", "выбрали", "условил", "определил", "подтвердил", "перенесли", "назначили", "остановил") {
			continue
		}
		if i >= 2 {
			switch words[i-2] {
			case "в", "на", "о", "по", "для", "после", "из", "с", "до", "от":
				continue
			}
		}
		prev := words[i-1]
		if strings.HasSuffix(prev, "ы") || strings.HasSuffix(prev, "и") {
			return true
		}
	}
	return false
}

func personalChoice(words []string) bool {
	var participant, plan, location, when, negated, transient, choice, change, now, contrast bool
	for i, w := range words {
		switch w {
		case "мы", "нами", "нам", "нас", "наша", "наше", "наш", "наши", "we", "our", "us", "i", "я", "мне":
			participant = true
		case "не", "нет", "no", "not", "never", "неясно", "вряд":
			negated = true
		case "уже", "сейчас", "мимо", "просто", "currently":
			transient = true
		case "во", "в", "на", "у", "к", "около", "возле", "перед", "после", "рядом", "напротив", "между", "через", "из", "от", "до", "at", "near", "on", "by", "atop", "in", "from", "outside", "beside", "after", "before", "around":
			location = location || i+1 < len(words)
		case "теперь", "отныне", "ныне", "дальше", "now", "henceforth":
			now = true
		case "вместо", "раньше", "ранее", "а", "больше", "instead", "rather", "previously", "formerly", "than":
			contrast = true
		}
		when = when || strings.IndexFunc(w, unicode.IsDigit) >= 0 || hasStem(w, "сегодня", "завтра", "вечер", "утр", "позже", "полден", "полдн", "утром", "понедель", "вторник", "среду", "четверг", "пятниц", "суббот", "воскресен", "tomorrow", "tonight", "noon", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "morning", "evening")
		if hasStem(w, "встретим", "встречаем", "собираем", "поедем", "пойдём", "пойдем", "заедем", "увидимся", "созвоним", "созванива", "приедем", "планируем", "решаем", "выезжаем", "будем", "соберём", "выйдем", "ждём", "отправимся", "выходим", "придём", "придем", "вылетаем") {
			participant, plan = true, true
		}
		plan = plan || hasStem(w, "идём", "идем", "едем", "встреч", "выезд", "заняти", "сбор", "отъезд", "поездк", "договор", "созвон", "начина", "будет", "meet", "book", "travel", "visit", "gather", "leave", "leaving", "head", "going", "plan", "arriv", "schedul", "join", "pick", "depart")
		choice = choice || hasStem(w, "предпочт", "предпочит", "поеду", "останавливаюсь", "остановился", "остановилась", "выбираем", "выбираю", "решила", "остаюсь", "беру", "обожаю", "любим", "голосую", "утверждаю", "исправляю", "передумал", "окончательно", "остановимся")
		change = change || hasStem(w, "поправк", "уточняю", "уточнение", "исправлен", "перенёс", "перенос", "изменени", "заменяю", "обновление", "корректировк", "поменял", "переназнач", "сдвинули", "взамен", "reschedul", "correction", "amendment", "update", "revised", "instead")
	}
	if change || now && (contrast || choice || plan) {
		return !negated || contrast
	}
	if negated || transient {
		return false
	}
	return choice || participant && plan && (location || when)
}

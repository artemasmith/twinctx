//go:build sqlite_fts5

package main

import (
	"strings"
	"unicode"
)

func hasStem(word string, stems ...string) bool {
	for _, stem := range stems {
		if strings.HasPrefix(word, stem) {
			return true
		}
	}
	return false
}

// Scope applies to the whole turn, regardless of where qualifiers occur.
// Management commands, erasure requests and fictional examples are not
// statements of fact. Inflection and punctuation must not flip permission.
func restrictedScope(words []string) bool {
	var limit, here, once, negate, storage, one, off bool
	for _, word := range words {
		one = one || word == "one"
		off = off || word == "off"
		switch word {
		case "пример", "примере", "примеры", "примера", "примеру", "примером", "примерах", "образец", "образца", "роль", "роли", "ролях", "ролью", "сценарий", "сценария", "сценарии", "забыть", "role", "roles", "roleplay", "demo", "training", "pretend", "once", "единожды":
			return true
		case "не", "нет", "нельзя", "никогда", "без", "никакой", "ни", "против", "вне", "мимо", "исключи", "незачем", "not", "never", "no", "without", "skip", "avoid", "outside", "off", "omit", "disallow", "out":
			negate = true
		case "только", "лишь", "исключительно", "just", "only", "solely", "strictly", "один", "одного", "this", "этот", "этой", "одной", "одном", "однократно", "one", "одно", "одну", "эту", "одним":
			limit = true
		case "раз", "раза", "разок", "употребление", "применение", "применения", "использование", "использования", "сеанс", "ход", "time", "use", "usage", "shot":
			once = true
		case "сейчас", "здесь", "тут", "пока", "сегодня", "ныне", "ситуации", "here", "now", "today", "current", "temporary", "present":
			here = true
		}
		if hasStem(word,
			"забы", "забуд", "забыв", "стира", "сотр", "стереть", "стёр", "удалить", "удали", "удалён",
			"удаля", "удален", "уничтож", "вычерк", "выкин", "исчез", "обезлич", "нефикс", "ненастоящ",
			"учебн", "тренировочн", "ролев", "вымышл", "выдуман", "вообража", "гипотет", "условн",
			"демонстрац", "симуляц", "имитац", "притвор", "представим", "понарош", "цитат", "репетируем",
			"forgot", "erasure", "erase", "erasing", "delet", "remov", "wipe", "wiping", "purge", "fiction",
			"imaginar", "hypothet", "roleplay", "simulat", "example", "sample", "tutorial", "illustrat",
			"demonstrat", "exercise", "practice", "mock", "sandbox", "памят", "запомин", "запомн", "сохран",
			"записыва", "фиксир", "конфиденц", "разов", "однораз", "однократ", "запре", "секрет", "приватн",
			"временн", "memor", "remember", "persist", "retention", "confidential", "private", "temporar",
			"ephemeral", "discard", "forget",
		) {
			return true
		}
		limit = limit || hasStem(word, "единственн", "единожды", "одиночн", "однораз", "однократ", "oneoff", "single")
		here = here || hasStem(word,
			"фраз", "ситуаци", "вопрос", "подсказ", "консультаци", "момент", "разов", "вывод", "прочтен",
			"прочтён", "однораз", "вызов", "read", "example", "occasion", "instance", "call", "question",
			"context", "ответ", "реплик", "сообщени", "разговор", "бесед", "диалог", "запрос", "обсуждени",
			"сеанс", "чат", "контекст", "обращени", "сесси", "текущ", "reply", "replies", "response", "answer",
			"prompt", "message", "conversation", "session", "interaction", "request", "chat", "turn",
			"exchange",
		)
		storage = storage || hasStem(word,
			"помн", "напомин", "припом", "вспомин", "запечатл", "отлож", "запиш", "печат", "закреп", "отмеч",
			"след", "включа", "остав", "сберег", "применя", "воспроизвод", "попада", "отправ", "протокол",
			"увековеч", "архив", "продолж", "следующ", "recall", "learn", "remind", "send", "retain", "hold",
			"use", "add", "share", "trace", "access", "collect", "log", "index", "register", "repeat",
			"future", "reus", "preserv", "запис", "хран", "отклад", "остава", "оста", "внос", "включ", "занос",
			"замет", "блокнот", "добав", "логир", "профил", "журнал", "истори", "учитыва", "использ",
			"передава", "пиши", "впис", "досье", "удерж", "накоп", "будущ", "индекс", "storage", "stor", "sav",
			"keep", "record", "note", "write", "profile", "history", "file", "archive", "track", "cache",
			"carry",
		)
		negate = negate || hasStem(word,
			"ненуж", "ненад", "излиш", "нежелател", "ограни", "запре", "возбран", "исключ", "запрет", "никак",
			"недопуст", "отклон", "пропуст", "отмен", "stop", "forbid", "prohibit", "exclude", "won", "needn",
			"wouldn", "cannot", "отказ", "воздерж", "удали", "удалять", "избег", "don", "isn", "didn",
			"shouldn", "mustn", "can’t", "shouldn't",
		)
	}
	return (one && off) || (limit && (here || once)) || (storage && (negate || limit))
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

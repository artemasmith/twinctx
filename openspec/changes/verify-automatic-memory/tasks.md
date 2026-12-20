<!-- artharness:spec-readiness -->
# Аудит автоматической памяти, 10 SP

## Перед началом

Проверены Go, sqlite_fts5, Git, Observatory версии 1 и обработчики Codex и Hermes. Профили python-fastapi и bash-shell. Пути Go относительно experimental/replica/cmd/twinctx-mcp. Файлы тестов для изменения создаются в рамках задачи.

## 1. Воспроизведение на одинаковом наборе, 3 SP

- [ ] 1.1 Context `SPEC:automatic/context/correction` Собрать изолированный опыт на двух узлах с twinsync и временным Git, 2 SP. **Проверка:** сверить точные множества записей, воспроизвести 1 верный и 99 чужих ответов до исправления.
- [ ] 1.2 Context `SPEC:automatic/context/privacy` В тестах dialog.go проверить запреты и повторные пробелы, 1 SP. **Проверка:** воспроизвести обход, контролировать журнал, очереди и последующую выдачу.

## 2. Независимые изменения, 5 SP

- [ ] 2.1 Context `SPEC:automatic/context/correction` Уточнить localHint в authority.go, 2 SP. **Проверка:** разные номера, неизвестный номер, замена факта и сохранение поведения без номера.
- [ ] 2.2 Context `SPEC:automatic/context/privacy` Закрыть обход запрета в dialog.go, 1 SP. **Проверка:** 100 запретов плюс варианты пробелов без сохранения, разрешённые реплики сохраняются.
- [ ] 2.3 Context `SPEC:automatic/context/diagnosis` Ограничить новые ключи в observatory.go, 2 SP. **Проверка:** фиксированные исходы, ошибка записи, отсутствие содержимого и защита от подделки имён операций.

## 3. Интеграция и приёмка, 2 SP

- [ ] 3.1 Context `SPEC:automatic/context/diagnosis` Подключить измерения в dialog.go и сценарии в experimental/replica/check.sh, 2 SP. **Проверка:** два полных прогона, сверка передачи и счётчиков обоих узлов, отчёт до и после, Tooling Gate зелёный, artharness-spec accept PASS. После выката проверить состояние служб без записи тестовых фактов в рабочую память.

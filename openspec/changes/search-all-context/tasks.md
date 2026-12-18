<!-- artharness:spec-readiness -->
# Полнота поиска, 21 SP

## Перед началом

Go 1.27.5, CGO, sqlite_fts5 и XZ. Изменения под experimental/replica/cmd/twinctx-mcp. Два автономных узла, без внешних вызовов для индексации.

## 1. Реализация

- [ ] 1.1 Context `SPEC:unified/context/archive` Декодер 5 SP. **Проверка:** повреждение и восстановление партии.
- [ ] 1.2 Context `SPEC:unified/context/search` Индекс 5 SP. **Проверка:** фильтры проекта и защита данных.
- [ ] 1.3 Context `SPEC:unified/context/search` MCP 3 SP. **Проверка:** запрос вместе с действующим источником и неизменность recall.
- [ ] 1.4 Context `SPEC:unified/context/history` История 5 SP. **Проверка:** разрывы и отчёт по всем записям.

## 2. Выкат

- [ ] 2.1 Context `SPEC:unified/context/archive` Два узла 3 SP. **Проверка:** сравнение множеств и получение по хешу.

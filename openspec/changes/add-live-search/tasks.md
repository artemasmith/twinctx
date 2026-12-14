<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне репозитория проверены `go version`, `git --version` и `openspec validate add-live-search --strict`. Нужны Go 1.23+, CGO, компилятор C и Git. Использовать профиль .mshift/toolchains/bash-shell.yaml. Создать каталог `experimental/replica/cmd/twinctx-mcp` в существующем модуле. Все имена Go-файлов ниже указаны относительно него.

## 1. Общий контракт и хранилище

- [ ] 1.1 В main.go реализовать MCP, тип Fact, проверку аргументов и ответ с состоянием для `SPEC:search/mcp/health`. **Проверка:** тест меняет status.json без рестарта и видит red и green в обоих инструментах.
- [ ] 1.2 В index.go реализовать Index для `SPEC:search/index/terms` и `SPEC:search/index/scope`. **Проверка:** тест восстанавливает кириллическую выдачу после удаления индекса, проверяет пустой запрос и отбор одного проекта до применения лимита.
- [ ] 1.3 В outbox.go реализовать MCP для `SPEC:search/mcp/write`. **Проверка:** тест сверяет ID после перезапуска, сохранность предыдущих строк и отказ на пустом тексте и ошибке записи.

## 2. Интеграция

- [ ] 2.1 В search_test.go покрыть шесть сценариев Index и MCP, включая `SPEC:search/index/conflict`. **Проверка:** тест запрашивает факт до и после добавления другой версии, подтверждает исчезновение ID из выдачи, сохранность обеих версий и отсутствие дублей для идентичных копий.
- [ ] 2.2 В experimental/replica/check.sh добавить запуск search_test.go с тегом sqlite_fts5. Для MCP `SPEC:search/mcp/exchange` **Проверка:** два клиента stdio с временным Git сверяют текст и ID в обе стороны, после повтора видят по одной записи, чужой проект их не видит.

## 3. Проверка и выкат

- [ ] 3.1 Для Index и MCP прогнать из модуля `go test -tags sqlite_fts5 -race ./...`, из корня `artharness-spec trace --change add-live-search --tests experimental/replica/cmd/twinctx-mcp --record` и `artharness-spec accept --change add-live-search --tests experimental/replica/cmd/twinctx-mcp`. Проверить шесть сценариев и зелёный Tooling Gate.
- [ ] 3.2 После поставки подключить бинарник MCP в личных конфигурациях Codex и Hermes и добавить outbox.jsonl в Sources обоих config.json. Проверить обнаружение инструментов, запись с каждой стороны, доставку через приватный GitHub, противоположное чтение с точным ID и текстом, отсутствие дублей и состояние обмена. В отчёте оставить только результаты проверок и тестовые ID.

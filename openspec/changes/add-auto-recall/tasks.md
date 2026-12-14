<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне репозитория проверены `go version`, `git --version` и `openspec validate add-auto-recall --strict`. Нужны Go 1.23+, CGO, компилятор C, тег sqlite_fts5 и профиль .mshift/toolchains/bash-shell.yaml. Перейти в experimental/replica/cmd/twinctx-mcp, сначала добавить режим запуска по пункту 1.1. Имена Go-файлов ниже указаны относительно этого пакета.

## 1. Обработчики и подбор

- [ ] 1.1 В main.go и recall.go реализовать входы Dialog для `SPEC:recall/dialog/clients`. **Проверка:** отправить по событию обоих форматов с обычным вопросом, сверить значение в правильном поле и неизменность первичных данных, исключить посторонние профили и групповой чат.
- [ ] 1.2 В recall_search.go и index.go реализовать подбор Dialog для `SPEC:recall/dialog/relevance` и `SPEC:recall/dialog/noise`. **Проверка:** проверить действующее значение до и после обновления, исключение спорных и закрытых версий, пустую выдачу на подтверждение и несвязанный вопрос.

## 2. Интеграция

- [ ] 2.1 В recall_test.go покрыть все пять сценариев Dialog, включая `SPEC:recall/dialog/bounds` и `SPEC:recall/dialog/health`. **Проверка:** измерить объём вставки и количество фактов, проверить экранирование, сигнал red при нарушении обмена, время возврата при блокировке индекса и отсутствие внутренних деталей.
- [ ] 2.2 В experimental/replica/check.sh добавить запуск recall_test.go, в experimental/replica/README.md описать личную настройку обоих обработчиков Dialog и откат. Проверить, что штатные команды MCP остаются доступны.

## 3. Проверка и поставка

- [ ] 3.1 Из модуля выполнить `go test -tags sqlite_fts5 -race ./...`. Из корня запустить `artharness-spec trace --change add-auto-recall --tests experimental/replica/cmd/twinctx-mcp/recall_test.go --record` и `artharness-spec accept --change add-auto-recall --tests experimental/replica/cmd/twinctx-mcp/recall_test.go`. Проверить пять сценариев и зелёный Tooling Gate.
- [ ] 3.2 После поставки подключить обработчики Dialog в личных Codex и Hermes. Записать на разных узлах разные синтетические значения, дождаться доставки. В новых диалогах каждого клиента задать обычный вопрос о факте с другого узла без значения в вопросе и без просьбы искать. Сверить точность обоих ответов и срабатывание обработчика до ответа. Проверить журналы ошибок.

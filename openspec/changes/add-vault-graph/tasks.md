<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне TwinCtx проверены `git --version`, `go version`, `artharness-gate --project-root "$PWD" phase0 status --json`. Нужны Go 1.23+, CGO, компилятор C, тег sqlite_fts5 и профиль .mshift/toolchains/bash-shell.yaml. Перейти в experimental/replica. Начать с разделения ключей в cmd/twinctx-mcp/index.go. Имена файлов Go ниже указаны относительно cmd/twinctx-mcp.

## 1. Индексирование, 5 SP

- [ ] 1.1 Реализовать Search в index.go, main.go и vault*.go, добавить команду `-index-vault` для `SPEC:vault/search/index` и `SPEC:vault/search/refresh`. **Проверка:** в тестовом каталоге сверить поля поиска, исключения, неизменность источников, нулевое число повторно обработанных заметок, замену текста и удаление цели.

## 2. Граф и потребители, 5 SP

- [ ] 2.1 Подключить библиотеки в go.mod и go.sum, в vault*.go собрать связи Search для `SPEC:vault/search/graph`. **Проверка:** на примере A, B, C и двух D сопоставить множества соседей в обе стороны и исключить дубли.
- [ ] 2.2 В main.go и index.go подключить соседей и фильтрацию Search для `SPEC:vault/search/scope` и `SPEC:vault/search/optional`. **Проверка:** сравнить общую выдачу с проектной, проверить недоступность соседнего проекта по ID и поиск факта без настройки Vault.

## 3. Приёмка и поставка, 3 SP

- [ ] 3.1 Покрыть шесть сценариев Search в vault_test.go и check.sh, включая `SPEC:vault/search/clients`. **Проверка:** сравнить ответы MCP двух экземпляров и наличие контрольного факта в обоих обработчиках без ContextOS. Запустить `go test -race -tags sqlite_fts5 ./...`, из корня выполнить `artharness-spec trace --change add-vault-graph --tests experimental/replica/cmd/twinctx-mcp/vault_test.go --record` и `artharness-spec accept --change add-vault-graph --tests experimental/replica/cmd/twinctx-mcp/vault_test.go`. Получить PASS приёмки и зелёный Tooling Gate.
- [ ] 3.2 В experimental/replica/README.md описать настройку Search и откат. После поставки включить периодическое обновление на Mac и сервере. **Проверка:** выполнить проверку из Impact предложения на двух узлах, сверить обе стороны связи, автоматическую подгрузку и исчезновение тестовых заметок после очистки. Проверить журналы ошибок.

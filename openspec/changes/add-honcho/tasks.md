<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне TwinCtx проверены `git --version`, `go version`, `artharness-gate --project-root "$PWD" phase0 status --json`. Нужны Go 1.23+, CGO, компилятор C, тег sqlite_fts5, Python 3 и профиль .mshift/toolchains/bash-shell.yaml. Перейти в experimental/replica. Начать с настройки в cmd/twinctx-mcp/semantic.go. Имена файлов Go указаны относительно cmd/twinctx-mcp.

## 1. Подключение и изоляция, 3 SP

- [ ] 1.1 В semantic.go реализовать закрытые настройки и запуск команды для Search, `SPEC:semantic/search/privacy` и `SPEC:semantic/search/offline`. **Проверка:** запрещённое подключение не запускает процесс, таймаут приводит к ошибке без сохранённого ответа.
- [ ] 1.2 В honcho.py реализовать серверную часть Search для `SPEC:semantic/search/scope`. **Проверка:** сверить сессию при записи, фильтрации и возврате данных двух проектов.

## 2. Инструменты, 2 SP

- [ ] 2.1 В main.go и semantic.go подключить Search для `SPEC:semantic/search/explicit`. **Проверка:** сопоставить подтверждение записи, три результата, отсутствие совпадений и ошибку адаптера с ответами MCP.

## 3. Приёмка и поставка, 3 SP

- [ ] 3.1 В semantic_test.go и check.sh покрыть четыре сценария Search. **Проверка:** выполнить `go test -race -tags sqlite_fts5 ./...`, из корня запустить `artharness-spec trace --change add-honcho --tests experimental/replica/cmd/twinctx-mcp/semantic_test.go --record` и `artharness-spec accept --change add-honcho --tests experimental/replica/cmd/twinctx-mcp/semantic_test.go`. Получить PASS приёмки и зелёный Tooling Gate.
- [ ] 3.2 В experimental/replica/README.md описать включение и откат Search. **Проверка:** после поставки проверить поиск синтетических записей с другого узла в обе стороны, границы проекта, локальную подгрузку и журналы ошибок.

<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне TwinCtx проверены artharness-gate phase0 status, go version и python3 -V. Нужны Go с CGO и тегом sqlite_fts5, компилятор C, Python 3.11+ и pytest. Проверить профили bash-shell и python-fastapi из .mshift/toolchains. Сначала воспроизвести сбой времени на временном хранилище. Пути Go указаны от experimental/replica. Команду twinctx-policy создаёт пункт 1.1.

## 1. Правила истории, 8 SP

- [ ] 1.1 В policy и cmd/twinctx-policy реализовать Memory для `SPEC:policy/memory/time` и `SPEC:policy/memory/versions`. **Проверка:** сравнить ID при двух смещениях UTC и при дате без времени, отклонить 2026-99-99. До будущей замены получить старую версию, в момент замены только новую, в момент окончания исключить запись.

## 2. Поиск в реплике, 5 SP

- [ ] 2.1 В cmd/twinctx-mcp/index.go, main.go и dialog.go подключить Memory для `SPEC:policy/memory/conflict` и `SPEC:policy/memory/versions`. **Проверка:** повтор даёт один результат, разные варианты ID и конкурирующие замены дают ambiguous в обоих порядках. Проект Q не раскрывает P. Запрос по старой фразе учитывает замену вне совпадений FTS5. При первом запуске подсказка видит актуальную карточку.

## 3. Совместимость клиентов, 5 SP

- [ ] 3.1 В context/twinctx/qmd_memory.py, engine.py, cli.py и context/stores/sqlite.py согласовать Memory для `SPEC:policy/memory/compatibility` и `SPEC:policy/memory/time`. **Проверка:** сравнить идентификаторы на одних временных срезах в CLI с QMD и без него, с бинарником и без него, затем в Go MCP. Сверить контрольную сумму истории.
- [ ] 3.2 В context/twinctx/project_search.py и mcp_server.py различить исходы Memory для `SPEC:policy/memory/status`. **Проверка:** запросы с цитатой, одним заголовком, конфликтом, пустой выдачей и сбоем возвращают соответственно verified, source_found со ссылкой без цитаты, ambiguous, not_found и degraded.

## 4. Приёмка, 3 SP

- [ ] 4.1 В cmd/twinctx-mcp/policy_test.go, check.sh, tests и .github/workflows подключить сценарии Memory для `SPEC:policy/memory/compatibility`. **Проверка:** сверить копии OpenSpec в Artharness и TwinCtx, проверить запуск контрактных тестов для каждого PR. Из корня выполнить artharness-spec trace --record --change add-go-memory-policy --tests experimental/replica/cmd/twinctx-mcp/policy_test.go и artharness-spec accept --change add-go-memory-policy --tests experimental/replica/cmd/twinctx-mcp/policy_test.go. Получить PASS приёмки и зелёный Tooling Gate.

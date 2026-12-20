<!-- artharness:spec-readiness -->
# Observatory и Bench, 21 SP

## Перед началом

Проверены Go 1.27.5, CGO, sqlite_fts5, Python 3 и профили python-fastapi и bash-shell. Базовая сборка из main до правок. Пути Go ниже относительно experimental/replica/cmd/twinctx-mcp. Новые файлы создаются в рамках изменения. Канонические документы хранятся в Artharness.

## 1. Независимые основания, 8 SP

- [ ] 1.1 Context `SPEC:measurement/context/observatory` Реализовать ограниченные агрегаты в observatory.go и тесты в observatory_test.go, 4 SP. **Проверка:** параллельное накопление, границы задержек, пустая и недоступная БД, контрольная строка.
- [ ] 1.2 Context `SPEC:measurement/context/bench` Подготовить синтетические данные, эталоны и подсчёт рангов в tools/bench.py, 4 SP. **Проверка:** повторяемый отпечаток, 500 вопросов в восьми категориях, пропуск и верный пустой ответ.

## 2. Подключение, 7 SP

- [ ] 2.1 Context `SPEC:measurement/context/observatory` Подключить учёт и локальный отчёт в main.go, recall.go, service.go и service_local.go, 3 SP. **Проверка:** вызов через прокси считается один раз, перезапуск сохраняет итог, чтение не увеличивает счётчики, поиск переживает отказ записи.
- [ ] 2.2 Context `SPEC:measurement/context/bench` Выполнить парный прогон из tools/bench.py, 4 SP. **Проверка:** два изолированных процесса MCP, одинаковые вопросы, обработка аварийного завершения, выдачи чужого проекта и устаревшей версии.

## 3. Контроль эффекта и поставка, 6 SP

- [ ] 3.1 Context `SPEC:measurement/context/effect` Связать три сценария в measurement_test.go и experimental/replica/check.sh, 3 SP. **Проверка:** тест обнаруживает регрессию, отсутствие наблюдения отличается от нулевого результата, два полных отчёта содержат изменения качества и задержки.
- [ ] 3.2 Context `SPEC:measurement/context/effect` Сохранить измерения в .mshift/evidence и проверить поставку на двух узлах, 3 SP. **Проверка:** Tooling Gate зелёный, artharness-spec accept PASS, контрольный вызов и чтение статистики после выката, проверка журналов и состояния узлов.

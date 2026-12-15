<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне TwinCtx проверены git --version, go version и artharness-gate --project-root "$PWD" phase0 status --json. Нужны Go с CGO, компилятор C, тег sqlite_fts5, Python 3 и отдельное тестовое пространство серверного Honcho. Маршрут генерации для личных данных подтверждает владелец. Перейти в experimental/replica и проверить действующий режим dialog. Пути Go ниже указаны относительно cmd/twinctx-mcp.

## 1. Отбор и доставка, 5 SP

- [ ] 1.1 В semantic.go и dialog.go реализовать режим Memory для `SPEC:native/memory/capture` и `SPEC:native/memory/isolation`. **Проверка:** сверить normal для описания расписания, high для предпочтения, только чтение для вопроса и отсутствие отправок для запрещённых событий, включая чужую сессию.
- [ ] 1.2 В dialog_queue.go отделить доставку Memory для `SPEC:native/memory/compatibility` и `SPEC:native/memory/isolation`. **Проверка:** оставить старое сообщение в очереди, отказать в доставке нового и восстановить связь. В новый канал поступает только новое сообщение один раз.

## 2. Серверная обработка и чтение, 5 SP

- [ ] 2.1 В honcho.py реализовать изолированную запись и чтение Memory для `SPEC:native/memory/capture` и `SPEC:native/memory/correction`. **Проверка:** повторить запись после потери подтверждения, проверить единственный экземпляр и приоритет. После обновления карточки сверить замену пятницы средой, при пустой карточке исключить сырую выдачу.
- [ ] 2.2 В NATIVE.md описать настройку отдельного API, базы, обработчика и откат Memory для `SPEC:native/memory/synthesis`. **Проверка:** в отдельном пространстве обработать синтетическую серию до интервала сводки, проверить наблюдение, сводку и расписание в карточке, отсутствие дополнительных вызовов модели при проверке состояния.

## 3. Приёмка, 3 SP

- [ ] 3.1 В native_test.go и check.sh включить интеграционные проверки Memory для `SPEC:native/memory/compatibility` и `SPEC:native/memory/correction`. **Проверка:** проверить прежний режим, локальный результат при отказе в пределах 2100 мс и недоверенные подсказки в обоих направлениях после смены расписания. Из корня запустить artharness-spec trace --record --change add-native-memory --tests experimental/replica/cmd/twinctx-mcp/native_test.go и artharness-spec accept --change add-native-memory --tests experimental/replica/cmd/twinctx-mcp/native_test.go. Получить PASS приёмки и зелёный Tooling Gate.

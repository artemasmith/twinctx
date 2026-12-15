<!-- artharness:spec-readiness -->
# План реализации

## Перед началом

В корне TwinCtx проверены git --version, go version и artharness-gate --project-root "$PWD" phase0 status --json. Потребуются Go с CGO, компилятор C, тег sqlite_fts5, Python 3 и две изолированные тестовые реплики с приватным Git. Проверить профили bash-shell и python-fastapi. Рабочий каталог experimental/replica, пути Go указаны относительно cmd/twinctx-mcp.

## 1. Локальная запись и поиск, 5 SP

- [ ] 1.1 В authority.go, outbox.go, dialog.go и semantic.go реализовать первичный режим Memory для `SPEC:authority/memory/capture`. **Проверка:** через CLI без настройки провайдера сохранить личный факт и фрагмент P, перезапустить процесс и найти обе записи локально. Проверить пустую выдачу для Q и явную ошибку при отказе журнала.
- [ ] 1.2 В index.go разделить выдачу Memory для `SPEC:authority/memory/correction`. **Проверка:** изменить выходной в карточке, после синхронизации на обоих узлах получить только среду без пятницы, в чужой сессии исключить личную подсказку.

## 2. Обогащение и перенос, 5 SP

- [ ] 2.1 В main.go и import.go подключить обработку Memory для `SPEC:authority/memory/migration`. **Проверка:** дважды импортировать набор с известными и неизвестными проектами и тестовым пространством. Сверить происхождение и число записей, доступ к архиву по явному фильтру и отсутствие повторной генерации.
- [ ] 2.2 В honcho.py и AUTHORITY.md оформить обмен и настройку Memory для `SPEC:authority/memory/enrichment`. **Проверка:** отключить провайдера и восстановить связь, проверить локальную доступность до доставки и единственную доставку разрешённой записи. Сверить отсутствие пароля, запрета, чужих и проектных данных в отправках, отсутствие дублей при повторном сборе карточки, сводки и наблюдения.

## 3. Приёмка, 3 SP

- [ ] 3.1 В authority_test.go и check.sh включить CLI-проверки Memory для `SPEC:authority/memory/sync` и остальных сценариев. **Проверка:** при отключённом Honcho записать разные факты на двух узлах, дважды синхронизировать через приватный Git и сверить единичные совпадения с исходными идентификаторами и проектами на обоих узлах. Проверить отсутствие открытого текста в переданных изменениях. Из корня запустить artharness-spec trace --record --change add-memory-authority --tests experimental/replica/cmd/twinctx-mcp/authority_test.go и artharness-spec accept --change add-memory-authority --tests experimental/replica/cmd/twinctx-mcp/authority_test.go. Получить PASS приёмки и зелёный Tooling Gate.

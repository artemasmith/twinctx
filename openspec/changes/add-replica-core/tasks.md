<!-- artharness:spec-readiness -->
# Перед началом

Из корня TwinCtx проверить `go version`, `git --version` и `openspec validate add-replica-core --strict`. Нужны Go 1.23 или новее с CGO, компилятор C и Git. Сначала создать модуль в первом пункте. Все файлы Go ниже лежат в `experimental/replica`.

## 1. Реализация по согласованным сигнатурам

- [ ] 1.1 Реализовать Replication и History в `go.mod`, `go.sum`, `store.go`. Для `SPEC:replica/replication/missingparent` и `SPEC:replica/replication/tamper` **Проверка:** тест сравнивает курсор и журнал при пропущенном родителе и подмене, затем принимает полный пакет в обратном порядке.
- [ ] 1.2 Реализовать Replication в `git.go`. Для `SPEC:replica/replication/replay` **Проверка:** тест дважды читает ветку, получает один факт с курсором 1.

## 2. Проверки

- [ ] 2.1 В `store_test.go` и `.mshift/acceptance-runners.json` связать все сценарии с проверками. Для `SPEC:replica/history/fork`, `SPEC:replica/history/resolve` и `SPEC:replica/history/restore` **Проверка:** тест обнаруживает две головы, сверяет решение на двух датах с фильтром проекта и после перезапуска C получает четыре события и курсоры 3 и 1.
- [ ] 2.2 Выполнить `go test -race ./...` в модуле, проверки инструментов и `artharness-spec accept --change add-replica-core --tests experimental/replica` из корня. Успех требует прохождения всех шести сценариев.

Начало 1.1 из корня — создать каталог experimental/replica и в нём выполнить `go mod init github.com/artemasmith/twinctx/experimental/replica`, `go mod edit -go=1.23`, `go get github.com/mattn/go-sqlite3@v1.14.55`. Для 2.2 дополнительно проверить `go vet ./...`, `go mod verify` и отсутствие вывода `gofmt -l .`.

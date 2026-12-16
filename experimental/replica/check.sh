#!/bin/sh
# Standalone module. Keep the Go toolchain out of the Python installation.
set -eu
cd "$(dirname "$0")"
if [ -x "$HOME/Library/Caches/twinctx-go/1.27.5/go/bin/go" ]; then
    PATH="$HOME/Library/Caches/twinctx-go/1.27.5/go/bin:$PATH"
fi
case "${1:-all}" in
    lint)
        files=$(gofmt -l .)
        if [ -n "$files" ]; then echo "$files"; exit 1; fi
        go vet -tags sqlite_fts5 ./...
        ;;
    verify) go mod verify ;;
    accept)
        case "${2##*/}" in
            store_test.go) go test -count=1 -v . ;;
            search_test.go|recall_test.go|vault_test.go|semantic_test.go|dialog_test.go|native_test.go|authority_test.go|policy_test.go) go test -tags sqlite_fts5 -count=1 -v ./cmd/twinctx-mcp ;;
            sync_test.go) go test -count=1 -v ./cmd/twinsync ;;
            *) exit 2 ;;
        esac
        ;;
    test) go test -tags sqlite_fts5 -race -count=1 -cover ./... ;;
    all)
        sh ./check.sh lint
        sh ./check.sh verify
        sh ./check.sh test
        ;;
    *) exit 2 ;;
esac

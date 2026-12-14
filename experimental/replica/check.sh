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
        go vet ./...
        ;;
    verify) go mod verify ;;
    accept)
        case "${2##*/}" in
            store_test.go) go test -count=1 -v . ;;
            sync_test.go) go test -count=1 -v ./cmd/twinsync ;;
            *) exit 2 ;;
        esac
        ;;
    test) go test -race -count=1 -cover ./... ;;
    all)
        sh ./check.sh lint
        sh ./check.sh verify
        sh ./check.sh test
        ;;
    *) exit 2 ;;
esac

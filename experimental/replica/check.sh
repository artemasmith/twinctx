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
            agreement_test.go|latency_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestAgreement" ./cmd/twinctx-mcp ;;
            portable_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestPortable" ./cmd/twinctx-mcp ;;
            cold_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestCold" ./cmd/twinctx-mcp ;;
            stream_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestStream" ./cmd/twinctx-mcp ;;
            client_test.go|facts_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestOwner" ./cmd/twinctx-mcp ;;
            store_test.go) go test -count=1 -v . ;;
            search_contract_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestSearchContract" ./cmd/twinctx-mcp ;;
            search_provider_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestSearchProvider" ./cmd/twinctx-mcp ;;
            search_index_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestSearchIndex" ./cmd/twinctx-mcp ;;
            search_rank_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestSearchRank" ./cmd/twinctx-mcp ;;
            search_fallback_test.go) go test -tags sqlite_fts5 -count=1 -v -run "^TestSearchFallback" ./cmd/twinctx-mcp ;;
            search_test.go|recall_test.go|vault_test.go|semantic_test.go|dialog_test.go|native_test.go|authority_test.go|policy_test.go|maintenance_test.go|quality_test.go|service_test.go|unified_test.go|measurement_test.go|automatic_test.go|ranking_test.go|hybrid_test.go) go test -tags sqlite_fts5 -count=1 -v ./cmd/twinctx-mcp ;;
            sync_test.go) go test -count=1 -v ./cmd/twinsync ;;
            *) exit 2 ;;
        esac
        ;;
    test)
        go test -tags sqlite_fts5 -race -count=1 -cover ./...
        # The standalone Go module may be distributed without the Python client.
        if [ -f ../../context/twinctx/cli.py ]; then
            temp=$(mktemp -d)
            trap 'rm -f "$temp/twinctx-policy"; rmdir "$temp"' EXIT
            go build -o "$temp/twinctx-policy" ./cmd/twinctx-policy
            cd ../..
            python=python3
            if [ -x .venv/bin/python ]; then python=.venv/bin/python; fi
            for resolver in "" "$temp/twinctx-policy"; do
                TWINCTX_EMBED=none PYTHONPATH="$PWD/context${PYTHONPATH:+:$PYTHONPATH}" TWINCTX_POLICY_BIN="$resolver" \
                    "$python" -B -m pytest -q tests/test_time_policy.py tests/test_project_search.py
            done
        fi
        ;;
    all)
        sh ./check.sh lint
        sh ./check.sh verify
        sh ./check.sh test
        ;;
    *) exit 2 ;;
esac

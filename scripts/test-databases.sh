#!/usr/bin/env bash
# Run the backend contracts against disposable loopback databases.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
scratch=$(mktemp -d)
reaped=

run_interruptibly() {
    # Wait on the compiled runner so a signal can reach our trap while it
    # manages the child process group and its Docker fixtures.
    local result=0
    "$scratch/database-fixtures.exe" "$@" <&0 &
    wait "$!" || result=$?
    reaped=$!
    return "$result"
}

cleanup() {
    local status=$?
    trap '' HUP INT TERM
    # A signal can arrive after launch but before any PID assignment.
    local pending=${!:-}
    if [[ -n "$pending" && "$pending" != "$reaped" ]]; then
        kill -TERM "$pending" 2>/dev/null || true
        wait "$pending" 2>/dev/null || true
    fi
    rm -rf -- "$scratch" || { if (( status == 0 )); then status=1; fi; }
    exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

if (( $# > 0 )) && { [[ $1 != -- ]] || (( $# < 2 )); }; then
    printf 'usage: %s [-- <command> [args...]]\n' "$0" >&2
    exit 2
fi
go build -o "$scratch/database-fixtures.exe" ./internal/testharness/database
if (( $# > 0 )); then
    run_interruptibly "$@"
    exit
fi

pattern=$(python3 scripts/verify-go-contracts.py --database-pattern)
pattern=${pattern%$'\r'}
report="$scratch/go-tests.jsonl"
if ! run_interruptibly -timeout 4m -- go test -race -count=1 -json -run "$pattern" ./internal/... > "$report"; then
    jq -jr 'select(.Action == "output" or .Action == "build-output") | .Output' "$report"
    exit 1
fi
python3 scripts/verify-go-contracts.py --database-only "$report"

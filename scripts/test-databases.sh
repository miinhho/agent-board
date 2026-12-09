#!/usr/bin/env bash
# Run the backend contracts against disposable loopback databases.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
scratch=$(mktemp -d)
export COMPOSE_PROJECT_NAME="agent-board-e2e-$(basename "$scratch" | tr -cd '[:alnum:]' | tr '[:upper:]' '[:lower:]')"
compose=(docker compose -f scripts/db-test.compose.yml)
reaped=

run_interruptibly() {
    # GNU timeout forwards TERM to the wrapped process group. Waiting for it
    # as a background job lets Bash act on our own signal traps immediately.
    local result=0
    timeout -k 5s 240s "$@" &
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
        kill "$pending" 2>/dev/null || true
        wait "$pending" 2>/dev/null || true
    fi
    if ! timeout -k 5s 45s "${compose[@]}" down -v; then
        if (( status == 0 )); then status=1; fi
    fi
    rm -rf -- "$scratch"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

pattern=$(python3 scripts/verify-go-contracts.py --database-pattern)
pattern=${pattern%$'\r'}
run_interruptibly "${compose[@]}" up -d --wait --wait-timeout 150
report="$scratch/go-tests.jsonl"
if ! run_interruptibly bash scripts/db-test-env.sh go test -race -count=1 -json -run "$pattern" ./internal/... > "$report"; then
    jq -jr 'select(.Action == "output" or .Action == "build-output") | .Output' "$report"
    exit 1
fi
python3 scripts/verify-go-contracts.py --database-only "$report"

#!/bin/sh
# Single-host SQLite ownership guard for an operator-placed component shard.
set -eu

fail() {
    printf '%s\n' "$*" >&2
    exit 1
}

[ "$#" -eq 5 ] || fail 'usage: start-shard.sh new|resume ROLE CONFIG SHARD_ID LISTEN'
mode=$1
role=$2
config=$3
shard=$4
listen=$5
exec "${AGENT_BOARD_BINARY:-agent-board}" -role "$role" -listen "$listen" -config "$config" -shard-mode "$mode" -shard-id "$shard"

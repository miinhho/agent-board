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
case "$mode" in new|resume) ;; *) fail 'expected new or resume' ;; esac
case "$role" in gateway|inbox|workspace|execution) ;; *) fail 'expected one component role' ;; esac
[ -n "$shard" ] || fail 'shard ID is required'
# Pin the same config inode for the guard and process, including when an
# orchestrator rotates the mount's symlink.
exec 8< "$config"
config=/proc/self/fd/8
# Go merges repeated role objects and matches field names case-insensitively.
# Inspect every driver occurrence, not just jq's last decoded role object.
jq -en --stream --arg role "$role" '
    def key($name): type == "string" and test("^" + $name + "$"; "i");
    all(inputs | select(length == 2) | select(.[0] |
        length == 3 and (.[0] | key($role)) and (.[1] | key("database")) and (.[2] | key("driver"))
    ); .[1] == "sqlite")
' "$config" >/dev/null || fail 'SQLite shard guard cannot start a server-backed role; use agent-board directly'
root=$(jq -ser '
    select(length == 1) | .[0] | select(type == "object")
    | select(all(keys[]; . == "data_dir" or ascii_downcase != "data_dir"))
    | .data_dir | select(type == "string" and startswith("/") and (explode | all(. >= 32)))
' "$config") || fail 'shard config requires one dataset with a canonical absolute data_dir'
# Go joins the database filename after lexical cleaning. Reject path
# components that could resolve differently through a symlink on Linux.
case "$root/" in */./*|*/../*) fail 'data_dir must not contain dot path components' ;; esac
marker=$root/.agent-board-shard
check_volume() {
    [ -f "$marker" ] && [ "$(cat "$marker")" = "$shard" ] || fail 'expected shard marker is missing or wrong'
}

check_volume
# Keep this inode on the volume. FD 9 stays open across exec, releasing the lock
# only when the service process exits. A second writer never opens SQLite.
exec 9>> "$root/.$role.writer.lock"
flock -n 9 || fail 'shard already has a writer or locking is unavailable'
check_volume
case "$mode" in
    new) [ ! -e "$root/$role.sqlite" ] || fail 'shard database already exists; use resume' ;;
    resume) [ -s "$root/$role.sqlite" ] || fail 'expected shard database is missing or empty' ;;
esac
exec "${AGENT_BOARD_BINARY:-agent-board}" -role "$role" -listen "$listen" -config "$config"

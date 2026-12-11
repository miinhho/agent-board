#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
wire=internal/transport/grpc/wire

case "${1:-generate}" in
  generate) output=. ;;
  check)
    output=$(mktemp -d)
    trap 'rm -rf "$output"' EXIT
    ;;
  *) printf 'Usage: bash scripts/generate-transport-wire.sh [generate|check]\n' >&2; exit 2 ;;
esac

buf generate --output "$output" --path "$wire" \
  --config "{\"version\":\"v2\",\"modules\":[{\"path\":\"api\"},{\"path\":\".\",\"includes\":[\"$wire\"]}]}" \
  --template '{"version":"v2","plugins":[{"local":"protoc-gen-go","out":".","opt":"paths=source_relative"},{"local":"protoc-gen-go-grpc","out":".","opt":"paths=source_relative"}]}'

if [[ "$output" != . ]]; then
  diff -ru --exclude='*.proto' "$wire" "$output/$wire"
fi

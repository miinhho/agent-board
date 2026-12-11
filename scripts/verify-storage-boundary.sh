#!/usr/bin/env bash
set -euo pipefail

# Check production imports only; integration tests are expected to wire real adapters.
"$1" list -f '{{.ImportPath}}{{range .Imports}}{{printf "\n%s %s" $.ImportPath .}}{{end}}' \
    ./internal/{access,execution,gateway,inbox,workspace} \
    ./internal/gateway/{a2ahttp,mcphttp} ./internal/transport/grpc |
    awk '
        NF == 2 && ($2 ~ /^database\/sql(\/|$)/ || $2 ~ /\/(storage|platform\/(serverdb|schemainit|sqlitestate))(\/|$)/ || $2 ~ /\/riverqueue\//) {
            print "storage dependency at service/transport boundary: " $1 " imports " $2 > "/dev/stderr"
            invalid = 1
        }
        END { exit invalid }
    '

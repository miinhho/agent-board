#!/usr/bin/env bash
# Run a command against the loopback fixtures started by Docker Compose.
set -eu
compose=(docker compose -f "$(dirname "$0")/db-test.compose.yml")
mysql=$("${compose[@]}" port mysql 3306)
postgres=$("${compose[@]}" port postgres 5432)
export AGENT_BOARD_TEST_MYSQL_DSN="root:local-test@tcp($mysql)/mysql"
export AGENT_BOARD_TEST_POSTGRES_DSN="postgres://postgres:local-test@$postgres/postgres?sslmode=disable"
exec "$@"

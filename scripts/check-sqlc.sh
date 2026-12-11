#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
components=(access execution gateway inbox workspace)
inputs=(sqlc.yaml)
for component in "${components[@]}"; do
    inputs+=("internal/$component/storage/sql")
done
tar -cf - "${inputs[@]}" | tar -xf - -C "$scratch"
(cd "$scratch" && "$1" run "github.com/sqlc-dev/sqlc/cmd/sqlc@$2" generate)
for component in "${components[@]}"; do
    generated="internal/$component/storage/internal"
    diff -ru "$generated" "$scratch/$generated"
done

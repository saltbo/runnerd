#!/usr/bin/env bash
# The project's gate: the same commands run locally and in CI.
set -euo pipefail
cd "$(dirname "$0")/.."

unformatted=$(gofmt -l .)
[ -z "$unformatted" ] || { echo "not gofmt-formatted:"; echo "$unformatted"; exit 1; }

go vet ./...
golangci-lint run ./...
scripts/check-spec.sh

# -count=1: no cached result stands in for a run.
go test -race -count=1 ./...

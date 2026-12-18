#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export GOWORK="$PWD/go.work" GOPROXY=off GOTOOLCHAIN=local
want=9a34c501fad65f8990e6ce69b242bfc4f9ad07a2
revision=$(git -C ../../../../../../fari rev-parse HEAD)
if [[ "$revision" != "$want" ]]; then
  echo "Expected sibling ../fari at $want, got $revision" >&2
  exit 1
fi
go vet -mod=readonly .
go test -mod=readonly -count=1 -v .
./run.sh < cases.jsonl | diff -u expected.jsonl -

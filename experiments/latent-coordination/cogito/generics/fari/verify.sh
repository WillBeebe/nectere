#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local
want=bb336c036a27a1791631fbb1663de865177ef310
revision=$(git -C ../../../../../../fari rev-parse HEAD)
if [[ "$revision" != "$want" ]]; then
  echo "Expected sibling ../fari at $want, got $revision" >&2
  exit 1
fi
go vet -mod=readonly .
go test -mod=readonly -count=1 -v .
./run.sh < cases.jsonl | diff -u expected.jsonl -

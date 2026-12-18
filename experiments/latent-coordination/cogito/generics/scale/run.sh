#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export GOPROXY=off GOWORK=off GOTOOLCHAIN=local GOMAXPROCS=2
go test -mod=readonly . >&2
go run -mod=readonly . "$@"

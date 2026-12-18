#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export GOWORK="$PWD/go.work" GOPROXY=off GOTOOLCHAIN=local
exec go run -mod=readonly .

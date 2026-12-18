#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export GOWORK=off GOPROXY=off GOTOOLCHAIN=local
exec go run -mod=readonly .

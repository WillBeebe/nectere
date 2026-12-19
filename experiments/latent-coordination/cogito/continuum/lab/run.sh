#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export VOICE_PYTHON="${VOICE_PYTHON:-$HOME/repos/mothers/bin/voice-env/bin/python}"
export CGO_ENABLED=0 GOPROXY=off
exec go run -mod=readonly . "$@"

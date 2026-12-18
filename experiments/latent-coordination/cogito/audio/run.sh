#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
GOPROXY=off go build -mod=readonly -o "$work/wire" ../wire
if [[ "${VOICE_MODE:-}" == warm ]]; then
    swiftc -O voice.swift -o "$work/voice"
    set -- "$@" --voice "$work/voice"
fi
uv run --no-project --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 --with pocketsphinx==5.0.4 python -B stream.py "$work/wire" "$@"

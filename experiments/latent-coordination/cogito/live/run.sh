#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export COGITO_CACHE="${COGITO_CACHE:-$HOME/Library/Caches/cogito-live}"
voice="${VOICE_PYTHON:-$HOME/repos/mothers/bin/voice-env/bin/python}"
wire="${FARI_WIRE:-$PWD/../../../../../fari/wire}"
work=$(mktemp -d)
trap 'rm -f "$work/mind"; rmdir "$work"' EXIT
export TALK_MIND="$work/mind"
talk="$PWD/../talk"
(cd "$wire" && GOWORK=off GOPROXY=off go build -mod=readonly -o "$TALK_MIND" "$talk/mind.go" "$talk/pointer.go")
case "${1:-}" in
  check) shift; "$voice" -Bu -m unittest -v test_speech test_server test_bridge "$@";;
  bench|compare) cmd=$1; shift; "$voice" -Bu "$cmd.py" "$@";;
  *) "$voice" -Bu server.py "$@";;
esac

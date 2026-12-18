#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
umask 077
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
act_python() {
    uv run --offline --no-project --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 --with coremltools==9.0 python -B "$@"
}
if [[ ${1:-} != check ]]; then
    python3 -B corpus.py "$work"
    act_python fit.py "$work"
fi
act_python -m unittest -v test_acoustic.py

#!/usr/bin/env bash
# Rebuild the batched variants from the frozen weights. Stdout is the graded JSON.
set -euo pipefail
cd "$(dirname "$0")"
umask 077
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
beam_parallel_python() {
    uv run --offline --python 3.12 --with torch==2.8.0 --with coremltools==9.0 --with numpy==2.3.5 python -B parallel.py "$@" "$work"
}
beam_parallel_python prepare >&2
cp -R models/full.mlpackage "$work/"
swiftc -O parallel.swift -o "$work/graph"
"$work/graph" "$work"
beam_parallel_python grade

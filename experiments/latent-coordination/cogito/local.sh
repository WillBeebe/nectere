#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec uv run --offline --python 3.12 --with torch==2.8.0 --with coremltools==9.0 --with numpy==2.3.5 python -B "$@"

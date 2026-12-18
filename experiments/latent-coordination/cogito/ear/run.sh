#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OPENBLAS_NUM_THREADS=1
uv run --offline --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 python -B - <<'PY'
from pathlib import Path
import tempfile,json
from render import render
from pilot import evaluate
with tempfile.TemporaryDirectory(dir=Path.cwd()) as d:
    render(Path(d))
    result=evaluate(Path(d))
    Path("results.json").write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result,indent=2))
PY

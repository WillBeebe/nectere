#!/usr/bin/env bash
# Reverse only in a temporary directory. Both saved training manifests must match.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -f "$work/run_gpu.py" "$work/run_gpu.py.orig" "$work/run_gpu.py.rej"; rmdir "$work"' EXIT
cp run_gpu.py "$work/"
patch -s -R -d "$work" -p0 < provenance/scoring-fix.patch
python3 -B - "$work/run_gpu.py" <<'PY'
import hashlib, json, sys
from pathlib import Path
for size in ("8B","14B"):
    d = Path("results")/size
    doc = json.loads((d/"trained.json").read_bytes())
    for path, expected in ((Path(sys.argv[1]),doc["source"]["run_gpu.py"]),
                           (Path("policy.py"),doc["source"]["policy.py"]),
                           (d/"adapter/adapter_model.safetensors",doc["adapter_sha256"])):
        assert hashlib.sha256(path.read_bytes()).hexdigest()==expected
        print(size,path.name,expected,"OK")
PY

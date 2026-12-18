#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
root="$PWD"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export BRIDGE="$work/bridge"
export FOLDS="$work/folds"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1
mkdir -p "$FOLDS"
wire="${FARI_WIRE:-$root/../../../../../fari/wire}"
(cd "$wire" && GOWORK=off GOPROXY=off go build -mod=readonly -o "$BRIDGE" "$root/bridge.go")
python_lab() {
  uv run --offline --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 python -B "$@"
}
if [[ "${1:-}" == benchmark ]]; then
  export FSDD="$(cd "${2:?Pass the FSDD checkout directory}" && pwd)"
  python_lab train.py
  python_lab compare.py
  python_lab windows.py
  python_lab - <<'PY'
import os
from pathlib import Path
import torch
fresh = torch.load(Path(os.environ['FOLDS'])/'jackson.pt', weights_only=True)
shipped = torch.load('ear.pt', weights_only=True)
for key in ('test', 'calibration', 'threshold'):
    if fresh.pop(key) != shipped.pop(key):
        raise ValueError(f'Demo model mismatch for {key}')
torch.testing.assert_close(fresh, shipped, rtol=0, atol=0)
print('Baseline model, acoustic vocabulary and threshold match exactly.')
PY
  exit 0
fi
if [[ "${1:-}" == adapt ]]; then
  export FSDD="$(cd "${2:?Pass the FSDD checkout directory}" && pwd)"
  uv run --offline --python 3.12 --with torch==2.8.0 --with numpy==2.3.5 --with duckdb==1.4.3 \
    python -B adapt.py "${3:?Pass the Speech Commands validation parquet}" "${4:?Pass the test archive}"
  python_lab transfer.py "$4"
  python_lab pair_check.py
  exit 0
fi
if [[ "${1:-}" == transfer ]]; then
  python_lab transfer.py "${2:?Pass the Speech Commands v0.02 test archive}"
  exit 0
fi
voice_python="${VOICE_PYTHON:-$HOME/repos/mothers/bin/voice-env/bin/python}"
if [[ -x "$voice_python" && -r "$HOME/Library/Caches/mothers/voice-v1/kokoro.onnx" && -r "$HOME/Library/Caches/mothers/voice-v1/voices.bin" ]]; then
  export SYNTH="$voice_python"
  echo "Speech output uses local phoneme synthesis."
else
  echo "Speech output uses the three pre-rendered local replies."
fi
case "${1:-}" in
  test) python_lab test_lab.py ;;
  demo) python_lab demo.py ;;
  *) python_lab server.py "$@" ;;
esac

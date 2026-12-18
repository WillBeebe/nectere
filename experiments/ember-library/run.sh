#!/usr/bin/env bash
# Set QWEN_DIR to recompute the logits locally on Apple silicon.
set -euo pipefail
cd "$(dirname "$0")"
py=${PY:-python3}
export VECLIB_MAXIMUM_THREADS=1
"$py" -m unittest
bash compile.sh
node positions.cjs
"$py" train.py
"$py" transfer.py
node inspect.cjs
node branches.cjs
"$py" branches.py
node export.cjs build/library build/next
node practice-test.cjs
node match.cjs
if [[ -n "${QWEN_DIR:-}" ]]; then
  HF_HUB_OFFLINE=1 "$py" qwen.py "$QWEN_DIR"
else
  cp results/qwen.jsonl build/qwen.jsonl
fi
"$py" evaluate.py

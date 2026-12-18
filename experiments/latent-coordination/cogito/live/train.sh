#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
cache="${COGITO_CACHE:-$HOME/Library/Caches/cogito-live}"
python3 -B corpus.py "$cache/data"
run_dir="${1:-$cache/lora}"
mkdir -p "$run_dir"
export HF_HUB_OFFLINE=1 TOKENIZERS_PARALLELISM=false PYTHONDONTWRITEBYTECODE=1
"$cache/env/bin/python" -u -m mlx_lm lora --train --model "$cache/qwen" --data "$cache/data" --mask-prompt --batch-size 2 --num-layers 8 --max-seq-length 192 --iters 100 --steps-per-eval 25 --val-batches 8 --steps-per-report 10 --learning-rate .00008 --save-every 50 --adapter-path "$run_dir" --seed 109 2>&1 | tee "$run_dir/train.log"

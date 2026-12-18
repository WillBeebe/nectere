#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bash build.sh
"${NODE:-node}" test.cjs
for phase in pilot confirm; do
    "${NODE:-node}" make-data.cjs "$phase"
    "${NODE:-node}" prompts.cjs
    cmp "results/$phase/manifest.json" build/manifest.json
    cp "results/$phase/logits.jsonl" build/logits.jsonl
    "${NODE:-node}" score.cjs
    python3 check.py
    for f in score.json checks.json; do
        cmp "results/$phase/$f" "build/$f"
    done
done
"${NODE:-node}" scale.cjs
cmp build/scale/build/tree.json results/scale/tree.json
cp results/scale/logits.jsonl build/scale/build/logits.jsonl
"${NODE:-node}" scale-score.cjs
cmp build/scale/build/score.json results/scale/score.json
python3 scale-check.py
"${NODE:-node}" replay.cjs

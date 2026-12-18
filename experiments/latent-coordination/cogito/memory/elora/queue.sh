#!/usr/bin/env bash
set -euo pipefail
name=${1:-trial}
for sz in 14 8; do
    file=Qwen3-${sz}B-Q8_0.gguf
    for i in $(seq 1 360); do
        if test -s "$file" && test -x readout; then break; fi
        sleep 10
    done
    test -s "$file"
    test -x readout
    for kind in full graph; do
        if test -s "${name}_${sz}_${kind}.json"; then continue; fi
        echo "start $sz $kind" "$(date -u)"
        python3 -Bu run.py "$sz" "$kind" "$name" 2>"${name}_${sz}_${kind}.log"
    done
done
if test ! -s "${name}_14_native.json"; then
    python3 -Bu native.py "$name" 2>"${name}_14_native.log"
fi
echo done

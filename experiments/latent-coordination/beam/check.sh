#!/usr/bin/env bash
# Offline Apple silicon verification. Requires cached packages and the Xcode toolchain.
set -euo pipefail
cd "$(dirname "$0")"
umask 077
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOPROXY=off
beam_python() { uv run --offline --python 3.12 --with torch==2.8.0 --with coremltools==9.0 --with numpy==2.3.5 python -B "$@"; }
beam_python -m unittest -v
go test -race -mod=readonly ./lessonwire ./wire
go vet -mod=readonly ./lessonwire ./wire
go build -mod=readonly -o "$work/lesson" ./lessonwire
go build -mod=readonly -o "$work/wire" ./wire
beam_python export.py models/student.pt "$work/data" --names full --fixtures-only
input="$work/data/full.json"
"$work/wire" < "$input" | diff -u results/verified.json -
beam_python lessons.py models/student.pt models/teacher.pt "$work/lesson" "$work/lessons.json" > "$work/teaching.log"
diff -u results/lessons.json "$work/lessons.json"
swiftc -O bench.swift -o "$work/bench"
"$work/bench" models/full.mlpackage cpu "$input" | tee "$work/coreml.json"
# Delete the saved predictions from the in-memory copy presented to the live classifier.
python3 -c 'import json, sys; x=json.load(sys.stdin); x.pop("picks"); json.dump(x, sys.stdout)' < "$input" |
    "$work/wire" -predictor "$work/bench" -model models/full.mlpackage | tee "$work/native.json"
python3 - "$work" <<'PY'
import json,sys
from pathlib import Path
base=Path(sys.argv[1])
cpu=json.loads((base/'coreml.json').read_bytes())
native=json.loads((base/'native.json').read_bytes())
if not (cpu['correct']==cpu['parity']==native['correct']==1024 and native['verified_frames']==4096 and not cpu['unstable_picks']):
    raise SystemExit("Parity check failed")
PY
python3 -B exact.py "$input"

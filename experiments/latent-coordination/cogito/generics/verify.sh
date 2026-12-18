#!/usr/bin/env bash
# Replay in fresh output paths. Only compare to recorded results after every phase.
set -euo pipefail
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export COGITO_OUTPUT="$work" GOPROXY=off GOWORK=off GOTOOLCHAIN=local
run_python() {
  uv run --offline --python 3.12 --with torch==2.8.0 --with coremltools==9.0 --with numpy==2.3.5 python -B "$@"
}
(cd challenge && python3 -B -m unittest test_challenge.py)
(cd real && go vet -mod=readonly extract.go && python3 -B -m unittest test_real.py)
./fari/verify.sh
go vet -mod=readonly ./transfer
go test -mod=readonly -count=1 ./transfer
if [[ "${1:-}" == "--train" ]]; then
  # Fitting in a scratch copy ensures the saved networks remain intact.
  mkdir -p "$work/checkpoints"
  cp fit.py ask.py "$work/"
  run_python "$work/fit.py"
  run_python "$work/ask.py"
  diff -rq "$work/checkpoints" checkpoints
  cmp train.json "$work/train.json"
  cmp questions.json "$work/questions.json"
fi
run_python evaluate.py
run_python evaluate.py real
run_python induce.py
run_python exchange.py
run_python limits.py
run_python holdout.py
for f in synthetic source induction exchange limits holdout; do
  cmp "$f.json" "$work/$f.json"
done
echo 'Verified learned proposals, source and synthetic panels, Fari 4, path recovery, signed transfer, adversarial cases and confirmation.'

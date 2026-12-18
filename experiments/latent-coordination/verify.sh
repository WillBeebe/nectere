#!/usr/bin/env bash
# All tests use synthetic data and disposable stores. No Nectere daemon required.
set -euo pipefail
cd "$(dirname "$0")"
export GOPROXY=off
lab_python() { uv run --offline --python 3.12 --with numpy==2.5.5 python -B "$@"; }
for suite in speaker forecast dialect
do
  (cd "$suite" && lab_python -m unittest -v)
done
lab_python - <<'PY'
import sync_demo
page = (sync_demo.ROOT / "demo.html").read_text()
if sync_demo.refresh(page) != page:
    raise SystemExit("Embedded checkpoints differ. Run sync_demo.py and verify again.")
PY
go vet -mod=readonly ./framecheck/... ./registry
go test -mod=readonly -race -count=1 ./framecheck/... ./registry
lab_python speaker/speaker.py export --all-dialogues /dev/stdout |
  go run -mod=readonly ./framecheck -bundle speaker/speaker.npz |
  diff -u framecheck/results.json -
lab_python dialect/learn.py wire dialect/model.json |
  go run -mod=readonly ./framecheck/dialect |
  diff -u framecheck/dialect/results.json -
echo "Both full Fari replays matched."

#!/usr/bin/env bash
# Cold repeat of both local pilots. Work in temporary copies to protect saved models.
set -euo pipefail
cd "$(dirname "$0")"
umask 077
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOPROXY=off
go test -race -mod=readonly ./wire ./probe
go vet -mod=readonly ./wire ./probe
go build -mod=readonly -o "$work/wire" ./wire
go build -mod=readonly -o "$work/probe" ./probe
mkdir "$work/lessons" "$work/patch"
cp lessons/*.py "$work/lessons/"
cp patch/{pilot.py,run.sh} "$work/patch/"
./local.sh "$work/lessons/model.py" > "$work/trained.jsonl"
diff -u lessons/train.jsonl "$work/trained.jsonl"
./local.sh "$work/lessons/test_lessons.py"
./local.sh "$work/lessons/replay.py" "$work/wire" > "$work/lessons.json"
diff -u lessons/results.json "$work/lessons.json"
./local.sh "$work/lessons/interaction.py" --fit
./local.sh "$work/lessons/interaction.py" --wire "$work/wire" --probe "$work/probe" > "$work/joint.json"
diff -u lessons/interaction.json "$work/joint.json"
"$work/patch/run.sh" > "$work/patch.log"
diff -u patch/results.json "$work/patch/results.json"
echo "Both pilots reproduced. Saved checkpoints unchanged."

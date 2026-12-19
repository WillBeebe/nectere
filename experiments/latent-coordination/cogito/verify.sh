#!/usr/bin/env bash
# Use --native for Go and Fari only. The default also runs both original pilots.
set -euo pipefail
cd "$(dirname "$0")"
umask 077
if [[ $# -gt 1 || ( $# -eq 1 && ${1:-} != --native ) ]]; then
    echo "usage: $0 [--native]" >&2
    exit 2
fi
export GOPROXY=off
branch=./memory/elora/shared/learned/transfer/imagination
CGO_ENABLED=0 go run -mod=readonly ./promotions
if [[ ${1:-} == --native ]]; then
    export CGO_ENABLED=0
    packages=(./promotions ./continuum/... "$branch/reader" "$branch/replay" ./lessons/replaygraphs ./lessons/start/... ./memory/experience/... ./generics/scale ../../../internal/cogitamus/... ../../../cogitamus/...)
    go test -count=1 -mod=readonly "${packages[@]}"
    go vet -mod=readonly "${packages[@]}"
    go run -mod=readonly ./lessons/start
    exit 0
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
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

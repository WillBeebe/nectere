#!/bin/sh
# Rebuild in isolation using pinned dependencies from the parent experiments.
set -eu
umask 077
src=$(CDPATH= cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
echo "Working in $work/adaptive/bank"
py=${CHESS_PYTHON:-python3}
train=${TRAIN_PYTHON:-python3}
workers=${WORKERS:-6}
: "${INCLUDE_DIR:?absolute directory with pinned chess.hpp}"
: "${STOCKFISH:?absolute path to Stockfish 19}"
export INCLUDE_DIR STOCKFISH OPENBLAS_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OMP_NUM_THREADS=1
if [ -z "${WIRE:-}" ]; then
    WIRE=$(sh "$src/../../wire/build.sh")
fi
export WIRE PLAYER="$work/player"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
"${CXX:-c++}" -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" "$src/../../engine.cpp" -o "$PLAYER"
PASSES=$(sh "$src/build.sh")
export PASSES
mkdir -p "$work/adaptive/bank"
cp "$src"/../../league.py "$src"/../../openings.json "$src"/../../panel.json "$work/"
for file in controls.jsonl games.jsonl labels.py probe.py score_matches.py train.jsonl openings.json; do
    cp "$src/../$file" "$work/adaptive/"
done
cp "$src"/*.py "$work/adaptive/bank/"
cd "$work/adaptive/bank"
"$py" -B panel.py
cmp openings.json "$src/openings.json"
if [ "${1:-}" = "--verify" ]; then
    cp "$src"/samples.jsonl "$src"/games.jsonl "$src"/fresh.jsonl "$src"/strict.jsonl "$src"/fresh_strict.jsonl .
else
    "$py" -B samples.py "$workers"
fi
"$train" -B model.py
if [ "${1:-}" = "--verify" ]; then
    cmp training.json "$src/training.json"
    cmp router/teachers.ftm "$src/router/teachers.ftm"
else
    "$py" -B play.py "$workers"
    "$py" -B play.py "$workers" --fresh
    "$py" -B play.py "$workers" --strict
    "$py" -B play.py "$workers" --strict --fresh
fi
"$py" -B score.py
"$py" -B score.py --fresh
"$py" -B audit.py
"$py" -B strict_check.py
"$py" -B shadow.py "$workers"
"$py" -B shadow.py "$workers" --fresh
if [ "${1:-}" = "--verify" ]; then
    for file in *.pgn *scores.json audit.json *shadow.json *shadow.jsonl; do
        cmp "$file" "$src/$file"
    done
fi
echo "Verified files in $work/adaptive/bank"

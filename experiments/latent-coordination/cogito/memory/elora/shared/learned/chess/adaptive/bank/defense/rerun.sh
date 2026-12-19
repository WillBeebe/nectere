#!/bin/sh
# Rebuild in a private scratch tree without touching the recorded games.
set -eu
umask 077
src=$(CDPATH= cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
echo "Results in $work/adaptive/bank/defense"
py=${CHESS_PYTHON:-python3}
train=${TRAIN_PYTHON:-python3}
workers=${WORKERS:-6}
: "${INCLUDE_DIR:?absolute directory with pinned chess.hpp}"
: "${STOCKFISH:?absolute path to Stockfish 19}"
export TRAIN_PYTHON="$train" INCLUDE_DIR STOCKFISH
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1
if [ -z "${WIRE:-}" ]; then
    WIRE=$(sh "$src/../../../wire/build.sh")
fi
export WIRE PLAYER="$work/player"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
"${CXX:-c++}" -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" "$src/../../../engine.cpp" -o "$PLAYER"
PASSES=$(sh "$src/../build.sh")
export PASSES
mkdir -p "$work/adaptive/bank/defense" "$work/graph"
cp "$src"/../../../graph/continued.jsonl "$work/graph/"
for file in league.py openings.json panel.json deep.json; do
    cp "$src/../../../$file" "$work/"
done
for file in train.jsonl labels.py probe.py score_matches.py openings.json; do
    cp "$src/../../$file" "$work/adaptive/"
done
for file in engine.py samples.py play.py policy.py model.py score.py openings.json strict.jsonl fresh_strict.jsonl games.jsonl fresh.jsonl; do
    cp "$src/../$file" "$work/adaptive/bank/"
done
cp -R "$src/../router" "$work/adaptive/bank/"
cp "$src"/*.py "$work/adaptive/bank/defense/"
cd "$work/adaptive/bank/defense"
"$py" -B holdout.py panel
cmp openings.json "$src/openings.json"
if [ "${1:-}" = "--verify" ]; then
    cp "$src"/*.jsonl .
else
    "$py" -B positions.py "$workers"
    "$py" -B balanced.py "$workers"
    "$py" -B teacher.py "$workers"
fi
"$train" -B guard.py
"$py" -B survival.py
if [ "${1:-}" = "--verify" ]; then
    cmp guard/teachers.ftm "$src/guard/teachers.ftm"
    cmp survival/teachers.ftm "$src/survival/teachers.ftm"
else
    "$py" -B matches_defense.py "$workers"
    "$py" -B matches_defense.py "$workers" --holdout
    "$py" -B endgame.py "$workers"
fi
"$py" -B score_defense.py
"$py" -B holdout.py score
"$py" -B compare.py
"$py" -B verify_defense.py
if [ "${1:-}" = "--verify" ]; then
    for file in *.json *.pgn; do
        cmp "$file" "$src/$file"
    done
fi
echo "Verified results in $work/adaptive/bank/defense"

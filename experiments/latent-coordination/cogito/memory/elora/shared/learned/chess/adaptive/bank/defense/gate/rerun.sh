#!/bin/sh
# Build and check in a new tree, leaving the recorded games unchanged.
set -eu
umask 077
src=$(CDPATH= cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
echo "Working in $work/adaptive/bank/defense/gate"
py=${CHESS_PYTHON:-python3}
train=${TRAIN_PYTHON:-python3}
workers=${WORKERS:-7}
: "${INCLUDE_DIR:?absolute directory with pinned chess.hpp}"
: "${STOCKFISH:?absolute path to Stockfish 19}"
export INCLUDE_DIR STOCKFISH OPENBLAS_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1 OMP_NUM_THREADS=1
if [ -z "${WIRE:-}" ]; then WIRE=$(sh "$src/../../../../wire/build.sh"); fi
export WIRE PLAYER="$work/player"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
"${CXX:-c++}" -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" "$src/../../../../engine.cpp" -o "$PLAYER"
PASSES=$(sh "$src/../../build.sh")
export PASSES
mkdir -p "$work/adaptive/bank/defense/gate"
for f in league.py openings.json panel.json; do
    cp "$src/../../../../$f" "$work/"
done
for f in labels.py probe.py score_matches.py openings.json; do
    cp "$src/../../../$f" "$work/adaptive/"
done
for f in engine.py samples.py play.py model.py policy.py score.py openings.json strict.jsonl fresh_strict.jsonl games.jsonl fresh.jsonl; do
    cp "$src/../../$f" "$work/adaptive/bank/"
done
cp -R "$src/../../router" "$work/adaptive/bank/"
for f in guard.py positions.py matches_defense.py score_defense.py openings.json games.jsonl holdout.jsonl; do
    cp "$src/../$f" "$work/adaptive/bank/defense/"
done
cp -R "$src/../guard" "$work/adaptive/bank/defense/"
cp "$src"/*.py "$work/adaptive/bank/defense/gate/"
cd "$work/adaptive/bank/defense/gate"
"$py" -B panel.py
cmp openings.json "$src/openings.json"
if [ "${1:-}" = "--verify" ]; then
    cp "$src"/*.jsonl .
else
    "$py" -B states.py "$workers"
    "$py" -B rollouts.py "$workers"
fi
"$train" -B learner.py
"$py" -B routes.py --configure
if [ "${1:-}" = "--verify" ]; then
    cmp gate/teachers.ftm "$src/gate/teachers.ftm"
    cmp training.json "$src/training.json"
    cmp config.json "$src/config.json"
else
    "$py" -B routes.py "$workers"
    "$py" -B routes.py "$workers" --holdout
fi
"$py" -B verify_labels.py
"$py" -B score_gate.py --original-only
"$py" -B score_gate.py
"$py" -B audit_gate.py
"$py" -B identity.py
if [ "${1:-}" = "--verify" ]; then
    "$py" -B sensitivity.py --verify
else
    "$py" -B sensitivity.py "$workers"
fi
"$py" -B draws.py
"$py" -B interventions.py "$workers"
if [ "${1:-}" = "--verify" ]; then
    for f in *.pgn draws.csv *.json; do
        cmp "$f" "$src/$f"
    done
fi
"$py" -B inference.py
echo "Verified results in $work/adaptive/bank/defense/gate"

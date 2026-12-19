#!/bin/sh
# Use the pinned dependencies from the parent chess trial. Never overwrite the evidence.
set -eu
umask 077
src=$(CDPATH= cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
echo "New results will be in $work/adaptive"
py=${CHESS_PYTHON:-python3}
train=${TRAIN_PYTHON:-python3}
threads=${WORKERS:-6}
: "${INCLUDE_DIR:?absolute directory with chess.hpp}"
: "${STOCKFISH:?absolute path to Stockfish 19}"
export INCLUDE_DIR STOCKFISH
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 VECLIB_MAXIMUM_THREADS=1
if [ -z "${WIRE:-}" ]; then
    WIRE=$(sh "$src/../wire/build.sh")
fi
export WIRE
export ENGINE="$work/graph" PLAYER="$work/player"
cxx=${CXX:-c++}
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
"$cxx" -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" "$src/../graph/search.cpp" -o "$ENGINE"
"$cxx" -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" "$src/../engine.cpp" -o "$PLAYER"
BUDGET=$(sh "$src/build.sh")
export BUDGET
mkdir "$work/adaptive"
cp "$src"/../train.json "$src"/../openings.json "$src"/../panel.json "$src"/../league.py "$work/"
cp "$src"/*.py "$work/adaptive/"
cd "$work/adaptive"
"$py" -B panel.py
cmp openings.json "$src/openings.json"
if [ "${1:-}" = "--verify" ]; then
    cp -R "$src/router" .
    cp "$src"/train.jsonl "$src"/training.json "$src"/sorted.json "$src"/games.jsonl "$src"/controls.jsonl .
else
    "$py" -B labels.py "$threads"
    "$train" -B learn.py
    "$py" -B matches.py "$threads"
    "$py" -B matches.py "$threads" --controls
fi
"$py" -B score_matches.py
"$py" -B score_matches.py --input controls.jsonl --arms cheap always_deep --focus always_deep \
    --scores control_scores.json --pgn controls.pgn
"$py" -B compare_controls.py
"$py" -B audit.py
"$py" -B diagnostic.py "$threads"
"$py" -B sensitivity.py "$threads"
if [ "${1:-}" = "--verify" ]; then
    for file in scores.json games.pgn control_scores.json controls.pgn contrasts.json audit.json diagnostic.json alternatives.jsonl sensitivity.json rescored.jsonl; do
        cmp "$file" "$src/$file"
    done
fi
echo "Verified results in $work/adaptive"

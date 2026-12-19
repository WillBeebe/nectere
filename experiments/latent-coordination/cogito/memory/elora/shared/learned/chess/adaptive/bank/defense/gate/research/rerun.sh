#!/bin/sh
# From the research directory, stage a fresh study or validate a saved one.
set -eu
umask 077
src=$(CDPATH= cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
py=${CHESS_PYTHON:-python3}
mode=${1:---verify}
case "$mode" in
  --play|--verify) ;;
  *) echo "Use --play or --verify" >&2; exit 2 ;;
esac
if [ -z "${WIRE:-}" ]; then WIRE=$(sh "$src/../../../../wire/build.sh"); fi
export WIRE
dest="$work/adaptive/bank/defense/gate"
mkdir -p "$dest/research"
echo "Study in $dest/research"
cd "$src"
for f in ../../../../league.py ../../../../panel.json ../../../../openings.json \
         ../../../labels.py ../../../probe.py ../../../score_matches.py ../../../openings.json \
         ../../engine.py ../../samples.py ../../play.py ../../model.py ../../policy.py \
         ../../score.py ../../openings.json ../../games.jsonl ../../router \
         ../guard.py ../positions.py ../matches_defense.py ../score_defense.py ../openings.json ../guard \
         gate games.jsonl holdout.jsonl openings.json config.json; do
    ln -s "$src/$f" "$dest/$f"
done
cp ./*.py "$dest/"
cp research/*.py research/PROTOCOL.md "$dest/research/"
if [ "$mode" = "--play" ]; then
    : "${INCLUDE_DIR:?directory with pinned chess.hpp}"
    : "${STOCKFISH:?Stockfish 19 binary}"
    export STOCKFISH INCLUDE_DIR PLAYER="$work/player"
    echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
    "${CXX:-c++}" -std=c++20 -O3 -DNDEBUG -I"$INCLUDE_DIR" ../../../../engine.cpp -o "$PLAYER"
    PASSES=$(sh ../../build.sh)
    export PASSES
    matches=${WORKERS:-6}
else
    matches=0
    for f in research/*.jsonl; do ln -s "$src/$f" "$dest/$f"; done
    cp research/openings.json "$dest/research/"
fi
cd "$dest"
"$py" -B research/test_study.py
"$py" -B research/study.py --workers "$matches" --audit-workers "${AUDIT_WORKERS:-4}"
"$py" -B research/memory.py
if [ "$mode" = "--verify" ]; then
    for f in research/direction.json research/lock.json research/results.json research/check.json research/memory/teachers.ftm; do
        cmp "$f" "$src/$f"
    done
fi

#!/bin/sh
# Run in isolation and compare saved evidence. No writes to the source directory.
set -eu
umask 077
cd "$(dirname "$0")"
: "${INCLUDE_DIR:?absolute directory containing the pinned chess.hpp}"
if [ -z "${WIRE:-}" ]; then WIRE=$(sh ../../chess/wire/build.sh); fi
export WIRE
w=$(mktemp -d)
out="$w/evidence"
jobs=${WORKERS:-6}
echo "Replay in $w"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
for exe in arena duel time test_equivalence test_gate; do
    "${CXX:-c++}" -std=c++20 -O3 -pthread -I"$INCLUDE_DIR" "$exe.cpp" -o "$w/$exe"
done
"$w/test_equivalence"
python3 -B inputs.py "$w"
for i in 0 1; do
    "$w/arena" "$i" 10000 "$jobs" $((1600000+1000000*i)) -1 "$w/config$i" "$w/train$i" train
done
python3 -B fit.py fit "$w" "$out"
for i in 0 1; do
    "$w/arena" "$i" 1500 "$jobs" $((1630000+1000000*i)) -1 "$w/pre$i" "$w/rates$i" 3 9
done
python3 -B fit.py seal "$w" "$out"
"$w/test_gate" "$w/model0" "$w/model1"
for i in 0 1; do
    extra=""
    if [ "$i" = 0 ]; then extra=11; fi
    for opp in 1 0; do
        "$w/arena" "$i" 5000 "$jobs" $((1650000+1000000*i)) "$opp" "$w/model$i" "$w/eval$i$opp" 0 1 2 3 4 5 6 7 8 9 10 $extra
    done
    for opp in 3 2 4; do
        case "$opp" in
            3) set -- 8 12 13 ;;
            2) set -- 12 13 ;;
            4) set -- 13 ;;
        esac
        "$w/arena" "$i" 1000 "$jobs" $((1700000+1000000*i)) "$opp" "$w/model$i" "$w/strong$i$opp" "$@"
    done
done
"$w/duel" "$jobs" "$w/long"
"$w/time" "$w/model0" "$w/model1" 64 > "$w/clock.txt"
python3 -B score.py "$w" "$out"
python3 -B verify_duel.py "$w" "$out"
for file in "$out"/*.gz "$out"/chess.json "$out"/checkers.json "$out"/results.json "$out"/duel.json "$out"/*/teachers.ftm; do
    cmp "$file" "evidence/${file#"$out"/}"
done
echo "Matched all game records, models and scores. CPU timing is machine dependent."

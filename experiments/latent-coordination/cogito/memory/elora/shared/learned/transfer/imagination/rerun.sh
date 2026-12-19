#!/bin/sh
# Refit and score from scratch, without writing to the checked-in rooms.
set -eu
umask 077
cd "$(dirname "$0")"
: "${INCLUDE_DIR:?directory containing the pinned chess.hpp}"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
w=$(mktemp -d)
echo "Replay directory $w"
mkdir "$w/out"
for game in chess checkers; do
    "${CXX:-c++}" -std=c++20 -O3 -pthread -I"$INCLUDE_DIR" "$game.cpp" -o "$w/$game"
done
"$w/chess" 4100000 20000 4 > "$w/train0"
"$w/checkers" 5100000 20000 3 > "$w/train1"
go run ./reader -refit -logs "$w" evidence > "$w/out/decisions.json"
cmp "$w/out/decisions.json" evidence/decisions.json
"$w/chess" 4300000 12000 4 > "$w/test0"
"$w/checkers" 5300000 12000 3 > "$w/test1"
go run ./reader -verify -logs "$w" evidence > "$w/out/results.json"
for batch in train0 train1 test0 test1; do
    gzip -dc "evidence/$batch.txt.gz" > "$w/reference"
    cmp "$w/$batch" "$w/reference"
done
echo "Verified game histories, both Memoria versions, Fari forecasts, decisions and scores."

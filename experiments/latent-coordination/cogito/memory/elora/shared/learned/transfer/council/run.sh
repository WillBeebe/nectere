#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
: "${INCLUDE_DIR:?directory containing the pinned chess.hpp}"
: "${MEMORIA:=$(git rev-parse --show-toplevel)/../memoria}"
export MEMORIA
tmp=$(mktemp -d)
echo "Peer trial in $tmp"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
node council/experts.cjs "$tmp"
python3 -B council/council.py prepare "$tmp"
"${CXX:-c++}" -std=c++20 -pthread -O3 -I"$INCLUDE_DIR" transfer.cpp -o "$tmp/play"
for i in 0 1; do
    "$tmp/play" "$i" "${WORKERS:-6}" "$tmp/policy$i" "$tmp/eval$i" council
done
python3 -B council/council.py score "$tmp"
for file in messages.json results.json chess.txt.gz checkers.txt.gz; do
    if [ -f "council/$file" ]; then cmp "$tmp/$file" "council/$file"
    else cp "$tmp/$file" "council/$file"; fi
done

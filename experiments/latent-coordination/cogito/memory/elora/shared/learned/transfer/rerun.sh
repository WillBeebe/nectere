#!/bin/sh
# Fresh, isolated Memoria rooms. No writes to published evidence.
set -eu
cd "$(dirname "$0")"
: "${INCLUDE_DIR:?directory containing the pinned chess.hpp}"
: "${MEMORIA:=$(git rev-parse --show-toplevel)/../memoria}"
export MEMORIA
jobs=${WORKERS:-6}
tmp=$(mktemp -d)
echo "Working in $tmp"
echo "de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  $INCLUDE_DIR/chess.hpp" | shasum -a 256 -c -
"${CXX:-c++}" -std=c++20 -pthread -O3 -I"$INCLUDE_DIR" transfer.cpp -o "$tmp/play"
for i in 0 1 2 3; do "$tmp/play" "$i" "$jobs" train "$tmp/train$i"; done
node bank.cjs "$tmp"
for i in 0 1; do "$tmp/play" "$i" "$jobs" "$tmp/policies$i" "$tmp/eval$i"; done
python3 -B score.py "$tmp" "$tmp/evidence"
python3 -B probe.py prepare "$tmp" "$tmp/evidence"
for i in 0 1; do "$tmp/play" "$i" "$jobs" "$tmp/probe_policy$i" "$tmp/probe$i" probe; done
python3 -B probe.py summarize "$tmp" "$tmp/evidence"
diff -qr evidence "$tmp/evidence"
echo "Reproduced the frozen evidence."

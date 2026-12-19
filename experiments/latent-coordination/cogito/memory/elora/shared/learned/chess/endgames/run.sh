#!/bin/sh
# Supply a directory containing the pinned chess.hpp and chess 1.11.2 venv.
set -eu
deps=$1
src=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d)
test "$(shasum -a 256 "$deps/chess.hpp" | cut -d' ' -f1)" = de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa
clang++ -std=c++20 -O3 -DNDEBUG -I"$deps" "$src/../engine.cpp" -o "$scratch/reference"
clang++ -std=c++20 -O3 -DNDEBUG -Wno-return-type -I"$deps" "$src/endgames.cpp" -o "$scratch/endgames"
"$deps/venv/bin/python" -B "$src/run.py" --exe "$scratch/endgames" --reference "$scratch/reference" --out "$scratch/trial.json"
echo "$scratch/trial.json"

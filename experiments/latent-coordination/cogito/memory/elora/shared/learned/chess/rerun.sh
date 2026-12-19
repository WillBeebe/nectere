#!/bin/sh
# Mac reproduction in a fresh directory. Keep the recorded experiment intact.
set -eu
umask 077
src=$(cd "$(dirname "$0")" && pwd)
scratch=$(mktemp -d)
echo "New results will be in $scratch"
export WIRE="$(sh "$src/wire/build.sh")"
cd "$scratch"
python3 -m venv venv
venv/bin/python -m pip install chess==1.11.2
curl -fsSL https://raw.githubusercontent.com/Disservin/chess-library/e6ef6b7a54a38534864f4cdafe8354162cd3e23e/include/chess.hpp -o chess.hpp
curl -fsSL https://github.com/official-stockfish/Stockfish/releases/download/sf_19/stockfish-macos-universal.tar.gz -o stockfish.tar.gz
echo 'de387ae9e154a46d05416fbb147a05028ac33473d35514dca38a121e25bec6aa  chess.hpp' | shasum -a 256 -c -
echo 'a1f0e3bcc5a6927a11fe6fc8e54a779754645f3c2bae2cf13420fd1957adaa77  stockfish.tar.gz' | shasum -a 256 -c -
tar -xzf stockfish.tar.gz stockfish/stockfish-macos-universal
export STOCKFISH="$scratch/stockfish/stockfish-macos-universal"
export PLAYER="$scratch/player"
clang++ -std=c++20 -O3 -DNDEBUG -I"$scratch" "$src/engine.cpp" -o "$PLAYER"
leaves=$(echo '0 4 rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq - 0 1' | "$PLAYER")
test "$leaves" = 197281
venv/bin/python -B "$src/league.py" train
venv/bin/python -B "$src/league.py" test
venv/bin/python -B "$src/score.py"
venv/bin/python -B "$src/depth.py"
venv/bin/python -B "$src/verify.py"
echo "$scratch"

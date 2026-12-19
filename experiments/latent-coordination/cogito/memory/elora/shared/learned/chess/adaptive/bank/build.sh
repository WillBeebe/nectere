#!/bin/sh
set -eu
here=$(CDPATH= cd "$(dirname "$0")" && pwd)
out=$(mktemp -d)
cd "$here"
test "$(grep -c '^    ++nodes;' ../../graph/search.cpp)" = 1
sed -e '/^int main()/,$d' -e 's/^    ++nodes;/    budgetCheck(); ++nodes;/' ../../graph/search.cpp > "$out/core.hpp"
"${CXX:-c++}" -std=c++20 -O3 -DNDEBUG -I"${INCLUDE_DIR:?directory containing chess.hpp}" -I"$here/.." -I"$out" passes.cpp -o "$out/passes"
echo "$out/passes"

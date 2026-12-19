#!/bin/sh
set -eu
here=$(CDPATH= cd "$(dirname "$0")" && pwd)
out=$(mktemp -d)
cd "$here"
# Add only an interruption point to the original recursive traversal.
test "$(grep -c '^    ++nodes;' ../graph/search.cpp)" = 1
sed -e '/^int main()/,$d' -e 's/^    ++nodes;/    budgetCheck(); ++nodes;/' ../graph/search.cpp > "$out/core.hpp"
"${CXX:-c++}" -std=c++20 -O3 -DNDEBUG -I"${INCLUDE_DIR:?directory containing chess.hpp}" -I"$here" -I"$out" budget.cpp -o "$out/budget"
echo "$out/budget"

#!/bin/sh
set -eu
# Run in the scratch folder containing batch.cpp, engine/ and build/.
g++ -O3 -std=c++17 -Iengine/include -Iengine/ggml/include -Iengine/vendor \
    batch.cpp -Lbuild/bin -Wl,-rpath,'$ORIGIN/build/bin' -lllama -lggml -o batch

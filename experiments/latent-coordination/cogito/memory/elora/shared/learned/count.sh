#!/bin/sh
set -eu
g++ -O3 -std=c++17 -pthread -Iengine/include -Iengine/ggml/include \
    count.cpp -Lbuild/bin -Wl,-rpath,'$ORIGIN/build/bin' -lllama -lggml -o count

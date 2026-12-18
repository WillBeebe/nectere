set -eu
g++ -O3 -std=c++17 -Iengine/include -Iengine/ggml/include -Iengine/vendor -c readout.cpp -o readout.o
g++ readout.o -Lbuild/bin -Wl,-rpath,'$ORIGIN/build/bin' -lllama -lggml -o readout

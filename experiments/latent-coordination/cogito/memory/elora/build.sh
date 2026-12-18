set -euo pipefail
export PATH="$PWD/env/bin:/usr/local/cuda/bin:$PATH"
pip install --timeout 180 --resume-retries 6 --disable-pip-version-check --no-cache-dir 'cmake<4.2' ninja
test -s engine/include/llama.h || (mkdir -p engine && curl -fLsS --retry 5 https://codeload.github.com/ggml-org/llama.cpp/tar.gz/56f3ebf38ea5757447e7ea167cda15e1eebf9601 | tar xz -C engine --strip-components=1)
cmake -S engine -B build -G Ninja -DGGML_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES=86 -DGGML_NATIVE=ON -DGGML_CUDA_FA_ALL_QUANTS=OFF -DLLAMA_CURL=OFF -DLLAMA_BUILD_TESTS=OFF -DLLAMA_BUILD_EXAMPLES=OFF -DCMAKE_BUILD_TYPE=Release
cmake --build build --target llama -j 5

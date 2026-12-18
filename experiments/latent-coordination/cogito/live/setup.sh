#!/usr/bin/env bash
# Only download model data. No remote model code is loaded.
set -euo pipefail
cd "$(dirname "$0")"
cache="${COGITO_CACHE:-$HOME/Library/Caches/cogito-live}"
mkdir -p "$cache"
if [[ ! -x "$cache/env/bin/python" ]]; then uv venv --python 3.12 "$cache/env"; fi
uv pip install --python "$cache/env/bin/python" mlx-lm==0.32.2 mlx==0.33.0 transformers==5.27.1
download() {
  local dir="$cache/$1" model="$2" revision="$3" file
  shift 3
  mkdir -p "$dir"
  for file in config.json model.safetensors.index.json tokenizer.json tokenizer_config.json "$@" model.safetensors; do
    if [[ ! -s "$dir/$file" ]]; then
      curl --max-time 480 -LSsf --retry 2 -o "$dir/$file.part" "https://huggingface.co/mlx-community/$model/resolve/$revision/$file"
      mv "$dir/$file.part" "$dir/$file"
    fi
  done
}
if [[ "${1:-}" != "--preview" ]]; then
  download qwen Qwen3-0.6B-4bit 73e3e38d981303bc594367cd910ea6eb48349da8
  echo "392e8d466d56100ada00eb82031fb854297fc9e389b7d303eba3af114e87bce2  $cache/qwen/model.safetensors" | shasum -a 256 -c -
fi
if [[ "${1:-}" == "--large" || "${1:-}" == "--preview" ]]; then
  download large Qwen3-4B-Instruct-2507-4bit 50d427756c6b1b2fe0c0a10f67fbda1fc8e82c1b chat_template.jinja generation_config.json
  echo "2a73c6c248601ab904e035548abd8e6abb65ea27dcb5f342fb0a8910eb44173f  $cache/large/model.safetensors" | shasum -a 256 -c -
fi

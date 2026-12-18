set -euo pipefail
fetch() {
  local model=Qwen3-$1B-Q8_0.gguf
  curl --retry 4 --retry-delay 3 -fLsS -C - -o "$model.part" "https://huggingface.co/Qwen/Qwen3-$1B-GGUF/resolve/$2/$model"
  echo "$3  $model.part" | sha256sum --check
  mv "$model.part" "$model"
}
fetch 14 530227a7d994db8eca5ab5ced2fb692b614357fd a0dfe649137410b7d82f06a209240508e218f32f5b6fd81b69d6932160cfcd9d
fetch 8 7c41481f57cb95916b40956ab2f0b139b296d974 408b955510e196121c1c375201744783b5c9a43c7956d73fc78df54c66e883d6

# Reproduction

[Results](README.md) · [Protocol](PROTOCOL.md) · [Original policy](../README.md) · [FARI build](../../METHODS.md) · [Wide model build](../../wide/README.md)

## Check saved data

From this directory in the repository, use Python 3.11 or newer with assertions enabled and Go 1.27. The Go helper expects the adjacent FARI checkout at revision `1672dd4a662840b4daa95827c2815047994bfcfb` and cached dependencies. To use another location, set `FARI_WIRE` to the absolute path of the wire module. The build compiles named files in a scratch folder, renaming the parent entry point so both programs use the original move generator, sampling and CUDA protocol. No GPU is needed for replay.

```sh
set -e
python3 -B audit.py
python3 -B score.py
python3 -B repeated/score_many.py
single=$(sh build.sh)
many=$(sh build.sh repeated)
"$single" verify trial16/*.json.gz trial32/*.json.gz fresh16/*.json.gz
"$many" verify guard
```

The Go programs replay every recorded move and check stopping conditions. The independent [Python audit](audit.py) also reconstructs the historical counts, options, labels, immediate replies, shared prefixes, and decision keys. The [single score](score.py) binds prompt strings, selected logits, game IDs and traces. The [repeated score](repeated/score_many.py) checks the new answers, recounts all wins from logs, and compares the learning batch to its frozen replay. The scoring scripts rewrite only derived summaries. Files under `pilot` preserve the exploratory failure. Its traces are excluded from the 49,000.

## New measurement

Build Linux versions from the same checkout. Run the binaries only in an empty private experiment folder. The combined code writes new files with exclusive creation. All inputs are synthetic. The programs never update the original policy or Qwen checkpoint.

```sh
single=$(GOOS=linux GOARCH=amd64 sh build.sh)
many=$(GOOS=linux GOARCH=amd64 sh build.sh repeated)
```

On Elora place the first executable at `./experiment` and the second at `./many`, along with [run.py](run.py) and [serve.py](repeated/serve.py). Copy or link the original files `games32.json.gz`, `weights.f32`, the compiled CUDA `policy`, the isolated `wide` executable with its libraries and the original Qwen3-8B Q8_0 `qwen.gguf`. Use the same builds linked above. The [recorded metadata](model.json) stores the file digests, GPU sample, sequence geometry and calibration. The timeline store requires private files, created by the commands below.

```sh
set -e
umask 077
export CUDA_VISIBLE_DEVICES=0 GOMAXPROCS=12
python3 -Bu run.py
./experiment verify trial16/*.json.gz trial32/*.json.gz fresh16/*.json.gz
mkdir repeated
cd repeated
ln -s ../many experiment
for name in memory run.py model.json weights.f32 policy wide qwen.gguf
do
  ln -s "../$name" "$name"
done
python3 -Bu ../serve.py
./experiment guard
./experiment verify guard
```

For rescoring, put the new `roll/` beside `trial16/`, `trial32/`, `fresh16/`, `model.json` and `memory/` in a separate copy of this directory. Keep the parent FP32 source and checkpoint. In the recorded safeguard run, the frozen timeline was copied into a private scratch folder. The GPU hosted the small CUDA policy alone for that run. In earlier comparisons, both models remained loaded across arms, including controls. No service or system-wide model setting was modified.

## Record format

- Each single-consultation `arm.json.gz` follows the [original game encoding](../selfplay.go). Its companion JSON lists one case per game. Option indices are zero-based. Exposure, legal capture availability and rates are annotated retrospectively for scoring. Only the two board controls see reply checks before choosing. Language input files include the exact prompts and logits.
- Historical keys are four decimal digits encoding edge, adjacent ally count capped at two, adjacent enemy count capped at two, and presence of an enemy adjacent to the origin. A historical decision packs the observed reply count into the high 32 bits and the count of enemy captures into the low 32 bits. Rates add one observation of each class then round to the nearest integer percent.
- An ordered pair uses the integer key `1 + 2048 * first + second`. FARI stores 1 or 2 for that question. Consultations across concurrent games are grouped by ply in the repeated experiment. Newly answered pairs are appended once for use on later plies. [Query records](roll/calls.json) and [the final timeline](roll/answers.ftm) preserve those additions.
- Repeated runs use the same player assignment and opening threshold. The alternative and option order use a separate random stream indexed by game and ply. Once policies diverge, their later legal moves may differ. Paired outcomes use the original game IDs and include stops in the denominator. Speed ratios compare whole warm batches, excluding model loading and post-run verification.

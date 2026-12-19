# Reproducing the 82M experiment

[Results](README.md) · [Protocol](PROTOCOL.md) · [Parent build](../METHODS.md) · [Separate self-play benchmark](checkers/README.md)

## Score the saved runs on a CPU

Run from this directory with Python 3.11+ and assertions enabled. The scoring scripts use the standard library and rewrite the derived JSON summaries. The two language runs share the prompt generator in the parent directory. The audit regenerates the chronological input, checks the final state digests, and grades path selection against every recorded request. Rebuilding the FARI files or retiming a run requires the separate steps below.

```sh
python3 -B language.py verify
python3 -B language.py verify --wide
python3 -B wide/verify.py
python3 -B audit.py
python3 -B replay.py
```

## Compile the graph and policy executables

Start from the Nectere repository root, alongside the FARI checkout at `1672dd4a662840b4daa95827c2815047994bfcfb`. Use the named files so the two entry points build independently against the wire module.

```sh
set -e
src="$PWD/experiments/latent-coordination/cogito/memory/elora/shared/learned"
out=$(mktemp -d)
(
  cd ../fari/wire
  export GOWORK=off GOPROXY=off CGO_ENABLED=0 GOOS=linux GOARCH=amd64
  go build -mod=readonly -trimpath -o "$out/graph" "$src/graph.go" "$src/cli.go"
  go build -mod=readonly -trimpath -o "$out/learn" "$src/graph.go" "$src/learn.go"
)
```

## Run on Elora

Use a new private child directory under a prepared [shared experiment](../METHODS.md) containing `run.py`, `world.py`, `batch.cpp` and the compiled `batch`. Copy the two Linux executables plus `count.sh`, `count.cpp`, `language.py`, `audit.py` and `replay.py` into the child. Use the same engine, CUDA build and Qwen3-8B Q8_0 weights as the parent. Leave the GPU free during the language panels. Run inside the new child.

```sh
set -e
umask 077
for item in engine build batch qwen.gguf
do
  ln -s "../$item" "$item"
done
sh count.sh
python3 -Bu language.py
export GOMAXPROCS=12
./graph generate archive
./graph verify archive
./count qwen.gguf archive/feed.bin >counts.json 2>count.log
./learn archive practice
cp archive/graph.json archive/restart.json practice/policies.json .
gzip -c practice/decisions.bin >decisions.bin.gz
python3 -B audit.py
python3 -B replay.py
```

Use the [isolated runner instructions](wide/README.md) for the 1,000-sequence panel. On Elora the helper directory has a different name because the executable link is called `wide`. Compare the selected IDs with `cmp queries.bin wide_queries.bin` before reusing graph answers. If they differ, resolve the second panel separately with `./graph resolve archive wide_queries.bin wide_resolved.json`. The checkers benchmark has its own independent build and traces.

## Interpreting the workload

The 100 producers rotate their commit order over 100 rounds. A single sequencer writes 54,700 events per round as one FARI frame. Each segment holds ten frames. The actors share a contested key and contribute links to other actors' paths. There is one model-selected update per actor. The other events are synthetic. The tokenizer counts a text rendering of the history, including separators and line breaks. This count describes external memory only.

For each publication after the first, 1,000 readers pin snapshots and compare paths with the corresponding reference. Readers start before the write and make three checks each after publication. Repeated probes count toward the total. Restart checks use a fresh process. The graph-only burst resolves the IDs already selected by the model and excludes inference time.

The policy benchmark reopens successive prefixes of the FARI history separately from publication. For each of seeds 873, 1337 and 1907, the 100 learners choose up to eight paths apiece before the round's demand arrives. Each has 128 candidate roots and observes 100 requests per round. Eight lagged demand values feed each local regression. Coefficients, training statistics and demand history are additional state. The baseline frozen after 25 rounds keeps its coefficients. Each initial fill or refresh costs one traversal. Dropping a shortcut never deletes the underlying records.

The compressed decision log is ordered by seed, round and actor. Each 140-byte row stores five sets of eight local root IDs, padded with 255, then 100 requests. The sets are recency, frequency, decayed frequency, frozen and online. The independent [audit](audit.py) checks the scores. The [follow-up replay](replay.py) uses the same traces to test pattern matching and switching. Its results are exploratory and exclude implementation timing.

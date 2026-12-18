# Reproducing the shared graph test

[Questions](PROTOCOL.md) · [Results](README.md) · [Model and runner setup](../METHODS.md)

## Replay

Use Python 3.11+ and its standard library in this folder. Leave assertions enabled. The test reconstructs the exact feeds using the synthetic generator. The scorer checks file and graph identities, verifies each literal room instruction, scores constrained logits, and reconstructs all answers including keys reused after updates. A separate Go implementation traverses FARI. Each state audit compares all 80,000 possible source IDs to a Python replay by SHA-256 over their destinations in source order. The fixed-width encoding is little-endian uint32. Absence and deletion both read as zero. Digests are consistency checks within this benchmark.

```sh
python3 -B -m unittest -v test_shared
python3 -B score.py
```

## Rebuild for Elora

From the Nectere repository root, build a named Go file against the adjacent FARI wire module. The checkout used for this run was `1672dd4a662840b4daa95827c2815047994bfcfb`. The reduced run on the Mac uses the race detector, synthetic writer decisions and a smaller feed. Its measurements are excluded from the report.

```sh
src="$PWD/experiments/latent-coordination/cogito/memory/elora/shared"
out=$(mktemp -d)
(
  cd ../fari/wire || exit 1
  export GOWORK=off GOPROXY=off
  go build -race -mod=readonly -o "$out/race-graph" "$src/graph.go" &&
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=readonly -trimpath -o "$out/graph" "$src/graph.go"
)
(cd "$out" && GRAPH="$out/race-graph" python3 -Bu "$src/run.py" race)
```

Create a fresh private scratch directory on Elora. Copy the Linux binary as `graph`, the Python files, `graph.go`, `batch.cpp`, `compile.sh` and `PROTOCOL.md` from this folder. Link in the previous experiment's `engine/` and `build/` directories from the pinned llama.cpp build. Link its Qwen3-8B Q8_0 checkpoint as `qwen.gguf`. The file SHA-256 verified on Elora was `408b955510e196121c1c375201744783b5c9a43c7956d73fc78df54c66e883d6`. Use a new scratch directory for each trial.

```sh
sh compile.sh
python3 -Bu run.py trial
python3 -Bu follow.py
python3 -B score.py
```

We retained the accepted run in `/home/wbeebe/cogitamus-recall.uK6MmofV/verified/shared.25RLZkzU/validated/` on Elora. The parent holds exploratory outputs and binaries. Initial memory pressure from another GPU job prevented allocation. We waited for capacity and used the regular split KV layout. A later exploratory unified KV layout ran out of VRAM and contributed no scores. A pilot writer label reversed the most recent and superseded room. We corrected the reference, independently checked 200 labels against the literal requests, and reran the complete comparison in the fresh directory. Both scoring hosts use only the accepted files.

## What is concurrent

Ten persistent Python actors produce disjoint feeds with deliberate conflicts. Each actor runs in its own task at a barrier in a ten-thread pool. In each round the shared 8B model first interprets ten independent notes. Each actor includes its own resulting room choice and 6,309 scripted events. The actors do not generate every historical event with a model. Each three-link anchor draws from three actors. All actors also propose values for the same 100 contested sources. A rotating order decides precedence with the last proposal winning. The sequencer commits one 63,100-row FARI frame per round and publishes its immutable view by atomic pointer swap. This simulates ten agents using one authority on one host. It does not test independently replicated peers or permission conflicts.

Each window shares immutable compressed frames. A Go reader copies the pristine view on revision change, giving it a private decoded-page cache. The mixed test starts 100 goroutines on 16 logical CPUs. Every reader completes at least one old query before a write begins, loops during the write, then completes 128 queries against the published view. Each read pins its version once. In-flight requests finishing across publication may return their pinned value. We count them separately. The test checks every returned edge against Python's before or after path. The implementation rotates between native reads, a snapshot-scoped memo and the direct table. This is a concurrent publication test, with different modes on different updates. Relative speed comes from the matched steady-state comparisons.

The fixed workload at 1, 10 and 100 readers uses 120,000 reads per condition with three repeats in varied order. We report the median of three run-level percentiles or throughput values. At the first snapshot both age labels sample the same keys. The grown test targets 100 distinct roots for each combination of oldest or newest frame and one or three hops. Readers use a fixed stride. At width 100 each reader cycles through just four roots, favoring caches. A separate control shuffles 75,700 distinct one-link source IDs with no repeated reads per pass. Each case creates a fresh memo. After restart some paths have changed length, so the age comparison uses the grown state before edits.

## What the clocks include

Native FARI searches indexed frames in reverse commit order. The directory stores a reverse row position per key and calls FARI's `AtFromEnd`, which still locates the frame and decodes the page. Its build time is separate from reads. The memo records a complete path on demand and is discarded on publication. The direct table stores one uint32 destination per possible key, copied and updated before publication after the durable append. Reopen reconstructs it from FARI. This representation costs 320,000 bytes per live version. Old versions can remain in memory until readers release them. Work is constant per link in this bounded key range. Changing the key universe or increasing path length changes the cost. The implementation also reopens the FARI window after each append. Publication and startup can therefore depend on history size.

Lookup percentiles time an in-process path read including snapshot selection. Throughput includes dispatch after the barrier, checks and waiting for readers. At tens of nanoseconds timer resolution and instrumentation are material. These numbers exclude IPC, inference, tokenization and networking. Compaction writes a separate verified checkpoint. It drops old versions and tombstones and starts a new chain. The old synthetic file is retained for audit. No concurrent compaction or secure erasure was tested.

The GPU runs 100 distinct sequence IDs with separate attention histories. Prompts are interleaved by position and decoded in batches of up to 1,000 tokens. Every request clears the prior KV state. One GPU model handles the batch. Full burst time includes prompt formatting, local pipes, tokenization, inference, ID selection, 100 barrier-started graph reads and extracting rooms. Results return together. There is no public network, speech, free generation or time waiting for a batch to fill. The width-1 and width-10 controls replay the same first 100 items. The 100-wide test uses ten batches of 100 unique targets. A separate GPU job overlapped part of the run. These are shared-host measurements. Per-query throughput does not imply the same elapsed time for one waiting user.

The fixed-choice task uses two five-digit IDs with different first digits. A regex extracts the candidates. The reader's highest-scoring legal first digit selects one ID and FARI supplies its room. A wrong key may return a coincidentally correct room. We reuse the original keys in the edit test. The model receives no ground truth. The 8.2M figure counts tokens in a chronological text rendering of FARI records, tokenized offline in whole feeds. Only the current prompt and output occupy a sequence's active context. The synthetic benchmark does not establish an 8.2M-token transformer window or unlimited learned memory.

## Additional timing replay

[The timing script](speed.py) builds another isolated copy of the grown graph, checks every head against the original and alternates two prompt formats over the same batches. The timing excludes GPU sampling and evaluation. Use the same scratch folder after the accepted trial, with no existing timing directory. To verify saved outputs locally, run the second command only.

```sh
python3 -Bu speed.py
python3 -B speed_scores.py
```

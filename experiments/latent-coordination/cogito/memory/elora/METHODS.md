# How to repeat the Elora recall comparison

[Design](PROTOCOL.md) · [Generator and controls](world.py) · [Independent world audit](audit_world.py) · [FARI adapter](graph/README.md) · [Scoring](score.py)

## Scoring existing runs

From this directory, Python 3.11+ with its standard library is sufficient for replay. Use [the five archived panels](README.md) to rebuild the summary and per-case records. The panel names include the model size and either the full window, the native control or the graph comparison. The 8B graph panel also carries the 2K suffix, growth, and restart measurements.

```sh
python3 -B -m unittest -v test_elora
python3 -B audit_world.py --width 13
python3 -B score.py
```

The scorer checks code hashes and matching binaries, exact dimensions, model file identities reported by the runner, token limits and coverage. It independently computes the answer from the event history, verifies it by a backward scan, and checks the retrieved packet. Only an already verified answer key is used to grade the eight logits. Ties go to the earliest letter. Run without Python's optimization flag so all assertions execute. Digests here support local consistency checking. They cannot authenticate a worker.

## New execution

Use a dedicated scratch directory. The model files total about 24.4 GB. This trial used a single Linux RTX 3090 with CUDA 13.1, GCC 15.2, Python 3.14, CMake 4.1.3 and [llama.cpp revision 56f3ebf](https://github.com/ggml-org/llama.cpp/tree/56f3ebf38ea5757447e7ea167cda15e1eebf9601). Rebuild [the graph helper](graph/README.md) against the sibling FARI checkout and copy the Linux binary to the scratch directory as `cogitamus-elora-graph-linux`. Copy the scripts and C++ source alongside it. Keep previous traces elsewhere. The measured run used one GPU process at a time and no public service.

```sh
python3 -m venv env
bash build.sh
bash link.sh
bash download.sh
bash queue.sh trial
python3 -B score.py
```

The download script uses the publisher hashes for Qwen's [8B Q8_0](https://huggingface.co/Qwen/Qwen3-8B-GGUF/blob/main/Qwen3-8B-Q8_0.gguf) and [14B Q8_0](https://huggingface.co/Qwen/Qwen3-14B-GGUF/blob/main/Qwen3-14B-Q8_0.gguf). The queue starts 14B, unloads it and runs 8B sequentially. The additional 14B control runs after 8B exits. The main trial uses the GGUF's 40,960 configured positions. The control uses [Qwen's advertised native length](https://huggingface.co/Qwen/Qwen3-14B#processing-long-texts) of 32,768 with the same 81,926-token streams. This control was added before inference since the two limits differ. No YaRN scaling is used.

The queue skips finished panels. For a failed run, keep its files for diagnosis and retry with a fresh scratch prefix. The scorer defaults to `trial` so copy the five intact matching panels under those names to a separate scoring directory. Each raw output contains file digests, allocations reported by the engine, a GPU memory sample before load and after each world, and per-question readout timings. Baseline and graph runs reload weights at their own cache sizes. Do not combine weights or panels from different model builds.

## Inference validation

The initial 14B pass with Flash Attention enabled failed a basic control. It picked H on every full-window item and G on 154 of 160 graph items. With the instruction to copy A through H in turn it gave A, F, A, F, A, A, F, F. We quarantined both panels in [rejected](rejected/README.md). They contribute no samples to the results.

Disabling Flash Attention on the same llama.cpp build restored all eight letters and two further simple choices on Elora. A diagnostic run with zero model layers offloaded agreed on all ten. This narrows the problem to a runtime configuration on this host. It does not identify the root cause. The accepted GPU sessions all use Flash Attention disabled, an internal microbatch limit of 128, and a fresh output directory. Each session must pass the eight-letter copy check before the first benchmark prompt. The scoring script checks these controls as well.

## What the benchmark measures

The world contains a chronological log of numeric links. A change replaces a subject's previous location. A zero destination deletes it. Each complete line in Qwen's input takes 13 tokens. Questions ask which of seven rooms a package finally reaches, with an eighth option for an unknown room. The letter mapping is shuffled. Each raw prompt includes instructions, the largest suffix of complete rows that fits, at most one partial row's worth of newline padding, and a question ending with a no-thinking chat prefix. The experiment directly scores one letter at the next position. It measures neither a free-form reply nor generated reasoning.

Each graph answer uses a real indexed FARI timeline. One root is supplied by the query and 18 roots are fixed distractors. The adapter reads up to three latest links per root. A deterministic selection includes the requested chain when available, then fills the other slots with unrelated chains and shuffles the edges. Every model packet contains exactly 20 current edges. A deterministic answer from those same edges provides the graph-only control. It is possible for an exact program to answer this entire task. No entity resolution, speech recognition or semantic search is needed.

We tested the same 160 queries again after tenfold growth. Unrelated additions deliberately leave the selected evidence identical. We then changed the queried facts and created unrelated churn, dropped obsolete versions and tombstones, and reopened the graph in a fresh process. The neural reader remained loaded with its KV cache reset for every question. All keys, even deleted ones, are checked against the expected current state. The helper implements a single writer and restarts the chain during compaction. It does not address federation, author signatures, concurrent compaction or secure erasure. FARI pages are indexed in host memory. On-disk size differs from resident memory and KV cache cost.

The time from a prepared request to the choice includes Python serialization, local pipes, tokenization, GPU computation and a constrained argmax. Graph requests also include lookup, ordering and rendering of evidence. Dense log construction happens once outside the timed loop. A new dense prefix is sent for the first question in each world. The remaining 39 questions reuse it and replace only the previous question. Every graph request builds its own fresh small prompt. Compare warm medians and amortized means separately. The first-query sample size is only four. GPU load, checkpoint downloads, setup, graph ingestion, compaction and cold opens are separate. No network request, energy estimate or service queue is included.

## Separate follow-ups

The main comparison suggested two failure points, selecting a referenced entity and translating a returned room into a shuffled answer letter. These additional tasks were designed after the main run started. They have different prompts and do not replace the primary score.

- [Length checks](controls.py) place a single direct fact at the end of an otherwise unrelated log. Answer order cycles through eight positions. A separate literal instruction at the end of the same prefix asks for each letter directly. The suffixes have different lengths. The input caps are upper bounds and actual input lengths are saved.
- [Direct room labels](direct.py) use two fresh worlds of 40 questions each and give rooms fixed letter names instead of a shuffled code. The 14B model receives a full log. The 8B reader receives either a packet of 20 edges or just the ordered path. In the latter condition an exact program has already found the links and an empty path signals a missing result. Filler records bring each total history to at least 81,920 actual model tokens. [The scorer](supplement.py) checks coverage and grades these conditions separately.
- [Action selection](actions.py) uses four more fresh streams. Each request includes two numeric IDs with distinct first digits. A regex identifies the candidates. Qwen3-8B scores their first digits and the runtime completes the single matching ID. The model controls which FARI key is looked up. A deterministic traversal supplies the answer without asking the model to copy the room. Templates include negations, changes of mind and already delivered packages. The target appears first half the time within each family and world. The same selected keys are reread at tenfold history and after edits and restart. The model is invoked only on the initial request. [Action scoring](action_scores.py) distinguishes ID selection, first-digit choice with all eight digits available, and correct final room. A wrong key can lead to the right room by coincidence.

Run the follow-ups after the main queue has exited, with the same weight files, engine and graph helper. Close each GPU process before loading the next. For offline verification use only the two scoring commands.

```sh
python3 -Bu controls.py 14
python3 -Bu controls.py 8
python3 -Bu direct.py 8
python3 -Bu direct.py 14
bash digits.sh
python3 -Bu actions.py
python3 -B supplement.py
python3 -B action_scores.py
```

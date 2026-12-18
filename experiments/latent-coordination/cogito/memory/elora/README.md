# Cogitamus on Elora · Two windows of history

[Next experiment · 8.2M tokens, ten contributors and 100 concurrent readers](shared/README.md)

[Design](PROTOCOL.md) · [Setup and validation](METHODS.md) · [FARI adapter](graph/README.md) · [Metrics](results.json) · [Individual outcomes](cases.json)

**The best use of the small model was choosing what to retrieve.** On a separate [two-package test](#let-8b-decide-what-to-look-up), 8B picked the right ID on 156/160 requests in about 23 ms including FARI lookup. Across the main test, the graph itself answered 160/160 at both 81,926 and 819,208 tokens of history. All histories and requests were synthetic.

**FARI recovered the evidence. The first neural readout failed.** The primary experiment compared Qwen3-14B using its full configured context to Qwen3-8B using an indexed FARI graph and 430 active input tokens. Both returned the first answer letter every time, scoring 23/160 on identical questions. The deterministic graph solver answered all 160 from the same packets the 8B model saw. This separates memory failure from answer selection. It supplies no evidence that a smaller model reasoned better than a larger one.

## Memory and latency

The experiment ran on Elora's single RTX 3090 with both frozen models at Q8_0, loaded separately. Each synthetic world contained 6,302 event records or 81,926 Qwen tokens. Dense histories filled the available budget with recent complete records, instructions and the current question. The 40,960-position run used 40,959 input tokens plus one reserved answer slot. The graph stored the entire log in FARI and sent a text view of 20 selected edges. This reduced active prompt length by **95.3×**. It moved history into an external store and did not change model weights.

| Reader | Input tokens | Correct /160 | First full read, median | Later reads, median | All reads, p95 |
|---|---:|---:|---:|---:|---:|
| 14B, configured window | 40,959 | 23 | 72.89 s | 351.67 ms | 352.31 ms |
| 14B, native window | 32,767 | 23 | 45.54 s | 274.63 ms | 275.28 ms |
| 8B, configured window | 40,959 | 24 | 51.50 s | 250.58 ms | 251.14 ms |
| 8B, short recent suffix | 2,047 | 26 | 619.76 ms | 35.19 ms | 35.95 ms |
| 14B, fresh graph prompt | 430 | 24 | — | 191.04 ms | 192.90 ms |
| 8B, fresh graph prompt | 430 | 23 | — | 122.35 ms | 123.80 ms |

The dense runs reused the log's KV cache for 39 of 40 questions per world. Their first-read medians cover four prefills. The p95 across 160 queries misses the four expensive prefills. The graph medians cover all 160 fresh questions, including retrieval and rendering. The warm 14B configured-window response took about 2.9× as long as the 8B graph response. The forced-choice answers in that comparison were useless. Accuracy was too low to claim a useful speedup. The short 8B suffix was faster still, but only 20 target records were in view.

The 14B full session allocated a 6,400 MiB KV cache. The 8B graph session at 2,048 allocated positions used 288 MiB of KV cache. Total GPU memory samples after the final world were 22,156 and 8,400 MiB, respectively. Load times were 5.92 and 3.51 seconds. The GPU performed all model layers. A separate CPU diagnostic briefly overlapped part of the 8B dense and graph runs. These are measurements on this build, with Flash Attention disabled. The [failed preliminary pass](rejected/README.md) was excluded.

**Visibility matters.** Four worlds each had 40 questions. Eighty targets were fully inside the 14B suffix, and eighty had expired. The main readers each got 9/80 visible and 14/80 expired questions right. All 23 happened to have A as their key. An exact program restricted to the same suffix and returning unknown when absent would score 96/160, including 16 correct unknowns on expired records. It would score 48/160 on the short suffix. An exact program using the graph got 160/160. Every retrieved packet contained a fixed mix of direct, two-hop and three-hop chains, even when the correct answer was unknown.

## Growing and pruning the graph

We increased the same histories tenfold, applying unrelated writes while keeping all 160 questions fixed. We then made corrections, deleted and restored facts, compacted the timeline and started a new reader. The model's cache was reset per prompt. All 63,000 source keys per world matched the independently replayed reference after restart, including intentionally absent keys.

| State, per world | Stored events | Mean file size | Median lookup | p95 lookup | Exact answers /160 |
|---|---:|---:|---:|---:|---:|
| 81,926 cumulative tokens | 6,302 | 81,251 B | 35.2 µs | 57.9 µs | 160 |
| 819,208 cumulative tokens | 63,016 | 808,695 B | 39.0 µs | 60.8 µs | 160 |
| After compaction and restart | 48,803–48,805 | 652,698 B | 35.8 µs | 64.1 µs | 160 |

Lookup covers 19 roots and up to three hops each, including deduplication. Median initial evidence preparation including Python, local pipes and rendering took 192 µs. Building the initial graph took about 6.1 ms and appending the next 56,714 events about 37.6 ms, including IPC. The subsequent edit raised each file to 91,401 events and approximately 1.22 MB. The median compaction took 22.9 ms and reduced file size by 46.6%. A fresh reader including process startup took 2.6 ms to open. Filesystem cache was not flushed. The index is resident in host RAM.

Of 160 target rooms, 103 changed. This included 53 deletions, 17 reintroductions and 33 changes to a different known room. The graph solver followed every change. The 8B letter probe continued to choose A. It returned a stale earlier answer on 13 of the 103 changes. Unchanged evidence in the tenfold phase was intentional, so identical model choices there measure retention under unrelated writes. These measurements cannot establish indefinite retention or constant lookup time.

## Can the model read the evidence?

Both models copied eight out of eight letters at each of six input limits from 1,024 to 40,960. When the task was to map a single fact immediately before the question to one of eight shuffled choices, 14B got 1/8 at every length and 8B got 1/8 or 2/8. Even with the fact in view, the original question format failed as a measure of recall. See the [14B](controls_14.json) and [8B](controls_8.json) controls.

For a separate test we named the rooms A through G directly and used H for unknown. We used two new 81,924-token streams with 40 questions each. Half the answers were beyond the full-window suffix. The [14B](direct_14.json) and [8B](direct_8.json) trials used the same histories and questions. [Follow-up scores](supplement.json) are separate from the main test.

| Reader | Median input | Correct /80 | In window /40 | Outside /40 | Median | p95 |
|---|---:|---:|---:|---:|---:|---:|
| 14B full log suffix | 40,959 | 24 | 16 | 8 | 184.05 ms | 184.53 ms |
| 8B, 20 mixed FARI links | 317 | 51 | 28 | 23 | 90.39 ms | 91.86 ms |
| 8B, FARI supplies the ordered path | 110 | 80 | 40 | 40 | 32.17 ms | 51.34 ms |

The first 14B reads took 72.85 and 72.95 seconds. The other 78 reused the prefix. The 14B reader answered unknown 64 times and got all 16 deletions right. The 8B reader with mixed evidence got 14/16 direct lookups, 13/16 corrections, 16/16 deletions, 5/16 two-hop and 3/16 three-hop questions right. In the last row, FARI and the adapter had already found the path. The 8B model only had to read the terminal room or signal that it was missing. This shows the value of resolving links before generation. A program could return that room directly.

## Let 8B decide what to look up

In a [separate experiment](actions.py), we gave the 8B model a request mentioning two packages, then used its selection to perform one exact FARI lookup. The model never saw the stored records. Here is one of the four requests it missed.

> Track 14814. The note naming 50140 was a typo.

It chose 50140. All four errors had that wording with different numbers. Across 160 new requests it chose the correct key **156 times (97.5%)**. Choosing the first or last item every time gives 80/160. The median input was 61.5 tokens. A local request from ID extraction through room lookup took **23.35 ms median and 24.90 ms p95**, including the model. The single-root FARI operation inside it took 9.43 µs median and 18.18 µs p95. The [raw calls](actions.json) and [scores](action_scores.json) separate entity accuracy from final room accuracy.

| Phase | Room correct /160 | Stale answers among changed targets |
|---|---:|---:|
| Initial lookup | 157 | — |
| Tenfold growth | 157 | — |
| Edits, compaction and restart | 158 | 0/81 |

One wrong key originally led to the correct room by coincidence, and two did so after the edits. We reused the selected keys for both follow-ups, isolating changes in stored state. The 8B model ran once per original request.

The requests used four pairs of templates. A regex identified two legal five-digit IDs with distinct first digits. The model selected a digit and the runtime completed the unique matching ID. Allowing all eight possible first digits also gave 156/160. The test provides evidence for a narrow language decision followed by exact retrieval. A template-specific parser could solve this task. Free-form names, genuinely ambiguous requests and several competing writers remain open.

## How I would push this another 10×

1. **Test meaning first.** Hide the numeric IDs and introduce ten plausible entities, similar names, self-corrections, missing facts and requests with two valid interpretations. Hold out whole language templates and speakers. Let 8B choose an entity and a FARI operation, including asking for clarification. Compare to a rules-only selector, exact IDs supplied by the test harness, and a 14B given the same graph. Grade the selected entity and supporting revision before grading the final answer.
2. **Make ten writers disagree.** Replay about 8.2 million tokens of history across partitions with a fixed prompt budget. Ten independent contributors write competing updates, retractions and restorations while queries run. Define authority and event order before scoring. Rebuild from snapshots and replay delayed writes to check that old facts stay deleted. Keep a reference log and a link to the prior snapshot across compaction. The current helper is single-writer and starts a new chain on compaction, so this phase needs a versioned merge policy.
3. **Measure failure under load.** Rotate new target sets through age bands, independently vary hops and distractor count, and sweep 1, 10 and 100 concurrent readers. Report exact recall by age, stale answers after changes, abstention quality, missed evidence, p50/p95/p99 latency, throughput, host RAM and GPU cache. Compare identical inputs at equal answer quality. Keep first reads separate from steady state.

## Run archive

The [14B full](trial_14_full.json), [14B native](trial_14_native.json), [14B graph](trial_14_graph.json), [8B full](trial_8_full.json) and [8B graph](trial_8_graph.json) records include every scored choice. See [reproduction instructions](METHODS.md) for the code, environment and control checks. The weights and isolated runtime remain on Elora under `/home/wbeebe/cogitamus-recall.uK6MmofV/`. Accepted runs are in `verified/`. The experiment used no paid cloud GPU time.

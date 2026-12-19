# Elora · 82 million tokens, 100 agents and 1,000 readers

[Protocol](PROTOCOL.md) · [Reproduce the runs](METHODS.md) · [Graph scores](summary.json) · [1,000-sequence build](wide/README.md) · [GPU checkers](checkers/README.md)

**The agents learned which paths to cache and replace.** An online predictor saved 45.09% of full traversals after paying for cache fills, compared with 30.73% for the best original fixed rule. A simple rule added after seeing the results did slightly better than the predictor. Keeping a complete table of destinations was faster than any of these policies when the key space fit in RAM.

All measurements used Elora, with an RTX 3090 for inference. This work cost $0 in rented compute. The graph, language model and self-play measurements are separate. No production services or model weights were changed.

## How the memory grew

100 concurrent logical contributors each wrote 547 events per round for 100 rounds. One sequencer wrote each round in rotating order. The updates included paths crossing agents, competing values, retractions and restorations. Qwen3-8B inferred one room update per agent. The other records were generated programmatically. The tokenizer counted **82,050,000 tokens** when reading a text rendering of the 5,470,000 FARI events. There were 767,556 live keys in the final state. Ten chronological FARI segments occupied 73,352,953 bytes. This is accumulated history outside the model.

**1,000 concurrent graph readers** made 72,995,644 checks across 99 publications. Every path agreed with its pinned revision. There were 51,964 reads spanning publication, which could correctly finish on the older snapshot. Of 297,000 reads pinned after publication, 223,670 targeted changed paths. All 800,000 possible keys matched the independent replay before and after opening the files in a new process. We also verified the raw chronological feed digest.

| Three-link path, median under 1,000 readers | After 1 round | After 10 | After 100 |
|---|---:|---:|---:|
| FARI indexed history | 6.10 µs | 9.76 µs | 36.58 µs |
| Direct destination table | 50 ns | 50 ns | 50 ns |

The first two links of each sampled path were written in round one. Native FARI may search newer frames before finding the relevant index. The direct table maps each six-digit source to a uint32 destination. It costs 3.2 MB per live revision and has constant work per hop for this bounded universe. Copying and updating it cost a median 2.72 ms per publication, included in the median 64.72 ms commit. The 50 ns timing is an in-process CPU measurement close to timer overhead. It excludes neural inference, storage writes and transport. The [earlier 40 ns test](../README.md) used a smaller key space and 100 readers.

## What the agents learned

Each of 100 agents has its own eight regression coefficients and can retain eight complete paths from 128 possible roots. The predictor sees past local demand only. It commits its choices before new requests appear, then trains on what actually arrived. A shortcut can only contain a path read from FARI. Rewriting a link forces a refill if the path is retained. Pruning a shortcut leaves durable memory intact.

Each policy faced 3,000,000 requests on the same three seeded demand traces. Net savings equal hits minus all full traversals to populate or refresh shortcuts, divided by requests. Elapsed time sums preparation, measured service and training when applicable. FARI publication, trace generation, constructing the reference and direct projection are common setup outside these times. The fixed slot count constrains cached paths. Per-key statistics and predictor metadata cost additional memory.

| Policy | Net traversals saved | Aggregate measured time |
|---|---:|---:|
| No shortcuts | 0% | 3.075 s |
| Most recent | 19.33% | 2.766 s |
| Most frequent | 20.21% | 2.706 s |
| Decayed frequency | 30.73% | 2.427 s |
| Predictor frozen after round 25 | 25.37% | 2.616 s |
| Predictor updated every round | **45.09%** | **2.171 s** |
| Full destination table, separate budget | All direct reads | 0.065 s |

The online predictor scored 1,473,135 hits, dropped 111,806 paths, admitted 114,206 and reloaded 6,369 retained paths after writes. Counting those 120,575 builds leaves 1,352,560 net traversals saved. Per-seed savings were 45.14%, 45.09% and 45.03%. Nearly 51% of requests missed. A hot cache lookup time cannot stand in for the typical learned request.

| Demand | Online predictor | Decayed frequency | Frozen predictor |
|---|---:|---:|---:|
| Stable popular set | 71.65% | 72.75% | 71.65% |
| Local cycles of 2–5 rounds | 55.98% | −3.55% | 9.58% |
| Popular set shifts every five rounds | 51.94% | 52.99% | 18.35% |
| Uniform random | 0.77% | 0.72% | 1.91% |

Learning helped mainly on recurring patterns. With uniform random demand, the trained policy took 1.27 s compared with 1.22 s without shortcuts. The training and maintenance overhead outweighed the saved lookups.

### A stronger control added afterward

The [offline replay](replay.json) tested two more strategies on the same traces. Remembering what followed a similar group of eight hot keys saved 46.46%. Selecting among that rule, the predictor, decayed frequency and keeping the existing paths saved 47.17%. The selector used exponentially discounted realized savings. During uniform demand it chose to keep the current set 6,253 times out of 7,500. This is follow-up trace arithmetic, with no independent test set or wall-time claim. It suggests an agent can benefit from learning when to leave memory alone. A useful next experiment would freeze these rules before testing unseen workload families.

## Can 1,000 inferences stay resident?

Yes, for this short task. The installed llama.cpp build enforced 256 sequence IDs per model context. The [isolated experimental build](wide/README.md) raised the limit to 1,024 and allocated 1,000 separate 64-position KV streams. This used 9,000 MiB for KV and about 17,616 MiB total GPU memory at the load sample. The longest input plus choice was 50 tokens. A 64-position stream cannot hold a 512-token request.

| Qwen3-8B Q8_0 run | First returned group | All 1,000 complete | Correct keys |
|---|---:|---:|---:|
| [Ten groups of 100](language_scores.json) | First 100 in 1.71 s | 17.69 s | 998 |
| [One group of 1,000](wide_language_scores.json) | All together | 14.67 s | 998 |

Each run had a single common queue release. The wide group completed 17.1% sooner overall. Its first user waited longer. Changing the sequence limit also changed KV layout and ordering, so the result applies to this configuration. Both modes chose identical keys and wrote the correct 100/100 language updates. All 1,000 pre- and post-run copy controls passed in the wide build. A regex supplied two explicit IDs with different first digits. The model chose which one to retrieve. A separate graph burst took 2.31 ms to resolve all the selected keys, returning 998 correct rooms. This narrow test cannot establish unrestricted conversational recall.

## The 1,000-game test

On the same GPU, a separate 449-parameter learned evaluator scored legal checkers moves for both sides. A full batch of 1,000 games took 228.22 ms at FP16 and 231.96 ms at FP32 in the lighter-load runs. About 4 ms was device computation. The rest included CPU game rules, feature preparation, scheduling and transfers. All 2,000 game records replayed legally. Repetition and quiet stops are benchmark conventions. No game hit the safety cap. See [checkers results, traces and code](checkers/README.md). This measured concurrency and numerical sensitivity, with no 8B inference or memory shortcuts in the game loop.

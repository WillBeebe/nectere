# Choosing a memory path from a spoken request

**Use learned lookahead when reads are scarce and there is evidence its clues still work.** At eight reads the richer parser with learned ranking gave a verified answer on 34.2% of solvable spoken cases. Richer training alone reached 29.8%. At 32 reads all three search strategies reached 67.2%. By then the remaining mistakes were upstream of search. The learned ranking took longer on a local M4 even when it saved reads.

[Protocol](PROTOCOL.md) · [Measured outcomes](results.json) · [Timing runs](timing.txt) · [Shared Go library](../../../../../cogitamus/lookahead) · [Fari 4 decisions](../../../../../cogitamus/lookahead/policy.fari)

## What the system actually learns

Suppose a speaker asks “Where can I get a camera?” and explicitly accepts any camera. Six cameras appear in the authorized journal. A recent observation says one is in a bag. The bag might lead to a location or a dead end. A second camera has changed hands several times. The [small network](../../../../../cogitamus/lookahead/learn.go) estimates which partial path is most likely to reach a verified place with the reads left. It sees only features of edges already read. It can switch candidates after each read. A path may end only with evidence that the last item is at a known place. A remembered plan to take it there is insufficient.

The model has 145 parameters. It trained on 126,360 partial routes from 6,000 simulated journals by following them to completion and rewarding shorter successful continuations. A separate network of the same size learned only immediate success. The Go caller provides eligible candidates, destinations and a read cap. It must separately establish that any instance is acceptable. Never substitute another person's keys for the user's keys. These runs changed no live memory, routing defaults or speech preview.

## Speech and search together

We synthesized 48 requests. Recognition preserved 40 exactly and made 13 word edits in 360 words. Four encoded requests overlapped with training, so the primary comparison excludes their entire six-request family after the fact. The remaining 42 recordings cover seven phrasings and six item kinds. Each was replayed on 32 new catalogs, leaving 1,071 solvable cases out of 1,344. We reused the same catalogs across arms. Those replays test new memories for the same speakers and wording. Similar training templates may remain.

Each cell is the percentage of **solvable cases** where the operation and item were correct and all supporting facts matched, averaged over the two seeds. The same 529-token dictionary was used in every column. Reads count attempted graph lookups, including misses. A cap of 32 reads can span several paths. Individual paths are capped at 16 hops.

| Read cap | Original training, depth-first | Richer training, depth-first | Richer training, hand rule | Richer training, learned |
|---:|---:|---:|---:|---:|
| 8 | 10.7% | 29.8% | 31.5% | **34.2%** |
| 12 | 16.1% | 43.7% | 47.9% | **50.1%** |
| 16 | 20.7% | 55.6% | **60.1%** | 59.1% |
| 24 | 24.8% | 66.4% | 66.7% | **67.0%** |
| 32 | 25.2% | 67.2% | 67.2% | 67.2% |
| 48 | 25.2% | 67.2% | 67.2% | 67.2% |

At eight reads the two rich models went from 313 and 326 verified answers with depth-first to 356 and 377 with learned ranking. That is 94 additional proofs across 2,142 solvable replays, or **4.4 percentage points**. The larger share of the gain over the original parser, 19.1 points, came from training examples. No wrong item was returned on this constrained panel. The larger dictionary with learned ranking reached 32.4% at eight reads. We have only two seeds and a small number of phrasings.

At 32 reads the rich parsers got 28 and 29 of the 42 recognized requests exactly right. All three search methods found all 705 and 735 solvable routes behind those correct parses. Inspect [the predicted frames](../scale/experience/replay) before spending more on search. A useful next trial would compare asking for clarification with trying another plausible parse on new, independently recorded speech.

### How much did each lookup strategy cost?

[Timed replay on Apple M4](../scale/experience_benchmark_test.go), one request at a time. Each timing is the median of five run means, each over 26,880 catalog calls. Includes rejections, misses and proof construction, excludes recognition, parsing, building the in-memory index, network transport and evaluation against the reference. The benchmark checks read and answer counts against the frozen replay.

| Read cap | Depth-first | Hand rule | Learned |
|---:|---:|---:|---:|
| 8 | 5.06 µs | 4.62 µs | 10.40 µs |
| 16 | 6.85 µs | 7.91 µs | 13.81 µs |
| 32 | 7.47 µs | 7.57 µs | 15.33 µs |

At 32 the learned planner used 21,717 reads versus 23,085 depth-first across the two seeds. Those 5.9% fewer lookups cost about 7.9 µs extra per request locally. With serial per-read delays a simple break-even estimate is roughly 15.5 µs of **additional** latency per lookup. Measure the remote case separately, especially if reads can be batched.

## What changed in language training?

For each training method, two 20M models trained from scratch using 131,072 labeled examples each. The [richer examples](../scale/corpus/rich.go) add conversational fillers, corrections, transfers and requests for any suitable item. For example, one new recognized utterance said “I placed the pie dish on the stove scratch that on the counter.” The rich model at seed 9131 kept the counter. The control missed the exact frame. The expanded dictionary adds 188 IDs to the same new data. The six training loops took 94.8 seconds total on an A100, excluding setup and transfer. All 96 sampled CUDA and Go parity checks passed.

Exact intended operations and copied fields out of 96 answerable requests per panel, in seed order 9131 and 9132.

| Panel | Control, 20,227,604 weights | Rich, 20,227,604 | Expanded, 20,323,860 |
|---|---:|---:|---:|
| Fresh clean text | 62, 67 | 73, 72 | 76, 75 |
| Fresh synthesized speech | 41, 44 | 52, 51 | 53, 51 |
| Earlier clean text | 64, 68 | 69, 71 | 69, 73 |
| Earlier synthesized speech | 43, 43 | 43, 43 | 43, 42 |

Three Kokoro voices fed a local Zipformer recognizer. On the fresh mixed panel, 74 of 120 transcripts matched exactly with 79 word edits out of 1,019. Incorrect proposals passing preview on all 120 rose from 25 and 27 to 27 and 31 with richer training and 30 and 32 with the expanded dictionary. Review remains essential. These outcomes concern synthetic speech and preview proposals only.

## When learned search fails

Here the correct item kind was supplied directly. Each condition used 2,000 new journals, including unsolvable ones. Training made recent, less revised edges more predictive of finding a route. Removing or reversing those correlations tests dependence on them.

| Condition, eight reads | Solvable | Depth-first | Hand rule | Learned |
|---|---:|---:|---:|---:|
| Ordinary | 1,588 | 632 | 715 | 796 |
| Deeper chains | 1,608 | 387 | 400 | 465 |
| Uninformative clues | 1,598 | 631 | 457 | 580 |
| Reversed clues | 1,591 | 612 | 208 | 375 |

On ordinary journals the learned planner found 276 proofs missed by depth-first and missed 112 that depth-first found. The immediate-reward network found 632, tying depth-first. On deeper chains at 32 reads the learned planner still led 1,513 to 1,398. At 48 reads every method found every solvable route in all four conditions. No unsupported proofs were observed.

We then tested a [selector](../../../../../cogitamus/lookahead/selector.go) that sees only whether its chosen attempt returned evidence. Four streams each went through five phases with four unannounced changes. It compares the last 384 outcomes and reserves two of every eight attempts to sample both strategies.

| Budget | Depth-first | Learned | Adaptive |
|---:|---:|---:|---:|
| 8 | 5,997 | 6,140 | 6,329 |
| 12 | 8,877 | 9,308 | 9,632 |
| 16 | 11,489 | 12,019 | 12,431 |
| 32 | 15,629 | 15,874 | 15,827 |

Counts are verified answers across 20,000 requests per budget. During reversal at eight reads the selector recovered 1,169 versus 841 learned and 1,299 depth-first. It adapts with a lag and can lose to a fixed choice. This is an exploratory policy test.

## Reproduce

From this directory, replay all scoring and graph searches using the archived predictions and weights. The first commands require Go and the repository dependencies. No GPU or binary language checkpoint is needed.

```sh
go test -count=1 ./... ../scale/... ../../../../../cogitamus/lookahead/...
go test -run '^$' -bench '^BenchmarkVoiceRoutes$' -benchtime=26880x -count=5 -benchmem ../scale
out=$(mktemp -d)
go run . -out "$out"
cmp future.json "$out/future.json"
cmp one.json "$out/one.json"
```

To refit all six parsers on a CUDA machine, start in [scale](../scale) with PyTorch 2.8 and NumPy. Use a new directory. The GPU adapter loads only the generated training streams. Keep the original test rows frozen.

```sh
d=$(mktemp -d)
cp billion/replay/vocab.json "$d/vocab.json"
go run . -dir "$d" -task experience-prepare
cp train.py experience/fit.py "$d/experience/"
(cd "$d/experience" && python3 fit.py)
go run . -dir "$d" -task experience-score
go run . -dir "$d" -task experience-routes
```

Inspect `report.json` and `routes.json` under `"$d/experience"`. Float training can vary across hardware. The archived [results](results.json) contain training metadata, source and prediction hashes, paired outcomes, the unfiltered replay and the filtered results. For verification across Nectere, Cogitamus and Memoria, run `./cogitamus/verify.sh --full` from the repository root.

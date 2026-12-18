# Three moves ahead

[Run the phone demo](phone.html) · [Core ML package](models/full.mlpackage) · [Study design](DESIGN.md) · [Reproduce on a Mac](check.sh)

A 2,521-parameter network learned to predict how a proposal changes eight checks. With three moves of lookahead, it chose an optimal first move on every one of 16,384 harder simulated cases across all three initializations. Reusing it for eight proposals and five moves, its full selected plan reached the optimum on 1,023 of 1,024 new cases. These are deterministic synthetic tasks with deliberately structured inputs. The [historical forecasting test](../forecast/) remains inconclusive.

**Where this helps.** A small shared transition can be applied repeatedly to branches of a decision tree. Its most interesting use is where predicting the outcome is cheaper than doing the work, such as choosing the most informative clarification. If the rules are fully available, use them. Our explicit solver outpaced the network by orders of magnitude here.

## Try it

Open [phone.html](phone.html) directly in a browser with JavaScript enabled. No connection is needed. The first fixture gives six immediate checks to A and five to C. Starting with C unlocks a path to seven. The page shows the learned scores and the exact solver's best path separately. All 12 demonstrations were chosen for a strict immediate disadvantage of the optimal move, before checking the neural prediction. Tap **Run benchmark** to measure the browser on the current device. This runs the neural math and a bit-mask solver without Fari or Core ML. The [browser check](build_phone.py) compared all 1,024 fixture picks and scores to PyTorch.

## The learned part

Each of three voices sends 32 binary fields. The first eight are the current state. The remaining groups of eight encode prerequisites, gains and invalidations. An unavailable move has no effect. Starting states in training contain one to four satisfied checks. Each move costs 1/8 of a check, so among equally complete paths a shorter one wins. Search includes all prefixes after at least one move. There is no text generation.

The [transition model](study.py) encodes each check in 24 numbers, **192 numbers per state**. All slots share weights. A pooled signal carries dependencies between checks. A learned update consumes a candidate and the current hidden vectors, and a readout estimates satisfied checks. The next imagined move uses the hidden vectors directly. Branch enumeration, horizon, score aggregation and pruning are programmed. The three scores select one prior Fari message by reference. The model never writes a signature, resolves an obligation or spends authority.

The direct comparison network scores all three voices using shared embeddings and their pooled context. Each size received the same 3,000 batches of 512 generated situations for seed 109. The 40,417-parameter ranker and 2,521-parameter transition model were also fitted with two more seeds. Each fit used Elora's RTX 3090 with PyTorch 2.9.1 and CUDA. No live records or paid inference were used. Transition training receives the intermediate flags on all 39 paths, while the direct model receives three final utilities. Differences reflect structure, learning targets and optimization together. The larger rankers had one run each and no hyperparameter search.

### First decision on shifted cases

Each test starts with exactly five checks satisfied. The invalidation probability increases from 0.14 to 0.34 for bits outside the gain set. Each score measures whether the first move admits an optimal continuation. Ties count as correct. Of 16,384 programs, 10,796 had one winner. The same evaluation programs are reused across seeds.

| Method | Parameters | Optimal first moves |
|---|---:|---:|
| Best immediate true state | 0 | 89.08% |
| [Direct](results/small.json) | 40,417 | 89.61–90.04% |
| [Direct](results/d512.json) | 1,067,521 | 91.09% |
| [Direct](results/d1536.json) | 9,494,017 | 84.95% |
| Learned state, width two, depth three | 2,521 | 94.12–97.19% |
| Learned state, all 39 transitions | 2,521 | 100% |
| Exact rules, all 39 transitions | 0 | 100% |

The [raw runs](results/small.json) also report ordinary cases, recovery on greedy errors and mean regret. The constant first-arm comparator always picks A. The first checkpoint was selected by seed order.

### Wider, deeper search with frozen weights

In a [follow-up](stress.py), the frozen student encountered eight proposals with new frequencies and a horizon of five. We followed each predicted path in the exact simulator solely for grading. The reported score now requires the **actual chosen path** to earn optimal utility, including its stopping point. Width limits apply globally to a level. The full search considers 8 + 64 + 512 + 4,096 + 32,768 transitions. The fixed Core ML export has three moves and three proposals. Only the GPU stress harness ran the larger tree.

| Selection rule | Transitions per case | Optimal plans out of 1,024 |
|---|---:|---:|
| Learned, keep two | 72 | 831 |
| Learned, keep eight | 264 | 931 |
| Learned, prefer distinct states, keep eight | 264 | 1,009 |
| Exact, prefer distinct states, keep eight | 264 | 1,009 |
| Learned, full | 37,448 | 1,023 |
| Exact, full | 37,448 | 1,024 |

The [diversity follow-up](results/stress.json) gives the first occurrence of each different thresholded eight-bit state priority, then ranks by count and a stable order. It changes tie handling as well as duplication. It saved 99.3% of transitions relative to full search, with 14 fewer optimal plans for the model. This is a count of expansions, not measured wall-time savings. At width two the same adjustment **hurt** the model, dropping from 831 to 778. Full search still produced 7,505 wrong individual flag predictions over all branches. A successful decision can mask internal errors.

## Can one model teach another without changing weights?

Two separately initialized transition models share a task schema. For each of eight fields, a local convention can reverse the two operation labels. A 310-parameter interpreter was pretrained on 186 conventions. The other 70, each reversing exactly four fields, were withheld. Individual field reversals are familiar. Only the combinations are new.

The [teacher](lessons.py) uses its learned transition to demonstrate one ready operation per field from a blank state. It got 560/560 effects right. Four signed [Fari teach frames](lessonwire/) per convention carry two triples each, specifying the field, local verb and observed effect. The verified examples form eight temporary 12-number vectors. The interpreter uses them to decode subsequent proposals for the frozen student. The two-frame control exposes only the first four fields to the learner. Weight fingerprints before and after all conditions matched.

| Available examples | Correct choices in 4,480 queries |
|---|---:|
| No translation | 2,772 (61.9%) |
| Another convention's lesson | 3,014–3,130 |
| Two frames | 3,243–3,414 |
| Four frames, three interpreter initializations | 4,480 / 3,652 / 4,480 |
| Explicit inversion rule, four frames | 4,480 |

There are 64 queries per convention, including ties. Of 2,993 unique winners, the four-frame interpreters got 2,993, 2,384 and 2,993. [Results and fingerprints](results/lessons.json) show one interpreter recovered the entire meaning of only 93 proposals despite choosing the right action 3,652 times. A correct choice can be a lucky guess. The experiment demonstrates temporary adaptation to a known family of mappings. It does not establish invention of an unfamiliar concept, general teaching, or the ability to replace a trusted vocabulary.

## Parallel decisions

Run [parallel.sh](parallel.sh) on Apple silicon with the same offline dependencies as [check.sh](check.sh). The [Swift experiment](parallel.swift) accepts a wave of independent three-way questions. It can evaluate 100 questions in a single tensor or split that request into four concurrent tensors of 25. Different positions within a tensor never share a choice or compete for the same three scores. Results stay in request order.

| Local Core ML CPU on M4 | Mean ms | p95 ms |
|---|---:|---:|
| 100 serial calls | 5.96 | 6.03 |
| One tensor of 100 | 1.86 | 1.94 |
| Four concurrent tensors of 25 | 0.64 | 0.67 |
| 13 concurrent requests of 100 | 5.45 | 5.62 |
| 1,300 decisions, join and 100 follow-ups, including input packing | 6.42 | 6.59 |

[Measured wall times](results/parallel.json) cover 100 repetitions after 10 warmups per configuration. All modes include score extraction. Inputs are prebuilt except for the final row, which starts with validated in-memory arrays. Timings are independent samples. The [first run](results/parallel-first.json) averaged 6.75 ms for the complete local graph. The table reports the repeat after adding a check for ties to the offline grader. The OS schedules the work, so logical width can exceed physical parallelism. All 13 replicas use the same frozen weights. No transport, Fari signing, persistence, API calls or training are involved.

The first wave contains 1,300 distinct synthetic questions. For each of the 100 columns, simulate one move for each of its 13 picks. A check supported by at least seven resulting states becomes part of the hypothetical starting state for that column's follow-up. This join is a benchmark rule. It confers no authority and establishes no real-world fact.

The [independent grader](parallel.py) reproduced the join. Rotating every first-wave pick changed 96 follow-up inputs and 42 follow-up choices. For 15 of the 100 questions, the sets of optimal answers before and after that change had no overlap. This demonstrates a dependency, without establishing that voting improves quality. Every parallel pick matched serial Core ML. Each pick was optimal for its own simulated input. There were 43 tied follow-ups, and PyTorch chose a different optimal action on 12. Cross-runtime replay would need an explicit tie policy. The per-question oracle does not grade global plan quality.

## Native speed and model size

On an Apple M4 Mac with 16 GB RAM, [Swift](bench.swift) measured 1,000 warm synchronous Core ML CPU calls per model after scoring 1,024 new unique-winner fixtures and performing 100 warmups. Each call receives three prebuilt 32-field rows and returns three scores. Timing includes extracting the scores and choosing a winner. Compilation, loading and tensor construction are separate. These fixtures differ from the larger GPU test above.

| CPU model | Raw FP16 weights | Mean | p95 | Correct / 1,024 |
|---|---:|---:|---:|---:|
| Direct, 40,417 | 81 KB | 31.7 µs | 35.9 µs | 866 |
| Direct, 1,067,521 | 2.14 MB | 40.1 µs | 44.4 µs | 892 |
| Direct, 9,494,017 | 19.0 MB | 328.6 µs | 339.9 µs | 797 |
| Learned state, width two | 5 KB | 47.2 µs | 52.0 µs | 948 |
| Learned state, full | 5 KB | 59.7 µs | 62.9 µs | 1,024 |

The [timing log](results/timings.json) also covers automatic compute placement. The full [iOS 17 Core ML package](models/full.mlpackage) contains 31,555 bytes of files. Its 5,042 raw FP16 weight bytes exclude metadata, tensors, compiled code and runtime memory. Moving the pruned model to FP32 restored all 1,024 PyTorch choices and 978 correct answers, taking 57.4 µs. FP16 changed 51 pruned picks. Selection of nearly tied branches is precision-sensitive. The full FP16 result matched all PyTorch picks here.

The [native exchange](wire/native.go) created four disposable identities and three paired streams per case. Three signed say frames transmit 96 binary fields. Only opened fields cross a local JSON pipe to the warmed Swift process, which creates the tensor, predicts and returns one index. The ranker signs a refer citing the chosen say, then the recipient verifies it. The [run](results/native.json) averaged **1.145 ms** with a 1.194 ms p95, 873 decisions per second and 4,096 verified frames. A second run discarded supplied picks before the test and repeated 1,024/1,024. The separate [replay](results/verified.json) checks precomputed picks. Both paths exclude networking, persistence, remote inference and Nexum settlement.

A [C++ bit-mask solver](exact.cpp) took [36.4 ns per decision](results/exact.json) amortized over 1,000 sweeps of 1,024 cases from prebuilt float inputs, including packing. This throughput uses a tight loop with no framework or message costs. It illustrates the advantage of exploiting known rules.

**Phone estimate.** The browser page is self-contained. The native model is ready to profile in Xcode. No physical phone was tested. A planning range of 2–10 times these M4 timings would put the small full model at 0.12–0.60 ms per decision and this particular signed harness at 2.3–11.5 ms. This is a sensitivity calculation, not a measured device ratio. Mobile frameworks, thermal limits, power use, transport and host integration can dominate. Measure on a target device using [Apple’s performance report](https://developer.apple.com/documentation/coreml/analyzing-a-core-ml-model-s-performance-in-xcode) and an in-app energy trace. A separate [LiteRT deployment](https://developers.google.com/edge/litert) could target Android. This experiment ships the browser and Core ML versions only.

## Reproduce

Use Apple silicon, Xcode, the repository's Go dependencies, Node, uv and Python 3.12. From this directory, prime the Python cache if necessary and run the offline checks.

```sh
uv run --python 3.12 --with torch==2.8.0 --with coremltools==9.0 --with numpy==2.3.5 python -c 'import torch'
./check.sh
```

[check.sh](check.sh) rebuilds fixtures, runs tests and vet, replays the signed lessons, compares their scores, benchmarks Core ML and exercises signed inference with saved predictions removed. Results will vary with machine load. The local conversion tool warned that PyTorch 2.8 was newer than its tested 2.7 version. We verified the exported model's predictions directly. To regenerate the page, export packages, or run the training grid, use the following commands in fresh output directories.

```sh
beam_python() { uv run --offline --python 3.12 --with torch==2.8.0 --with coremltools==9.0 --with numpy==2.3.5 python -B "$@"; }
beam_python build_phone.py models/student.pt
study=$(mktemp -d)
beam_python export.py models/student.pt "$study/fp16"
beam_python export.py models/student.pt "$study/fp32" --names beam --fp32

# CUDA environment with torch 2.9.1+cu128
python -B study.py --out small
python -B study.py --direct 512 --out d512 --seeds 109
python -B study.py --direct 1536 --out d1536 --seeds 109
python -B study.py --out partner --seeds 263
python -B stress.py small/run-109.pt
```

Only the first seed in each training command writes a checkpoint. The student file includes both the small direct ranker and the transition model. The teacher file keeps the independently trained transition weights only. No daemon, account, live permission or real journal is necessary.

## What I would test in Nectere

Use the [existing hedge judge callback](../../../internal/swarm/fari_hedge.go) in a shadow adapter. Real proposals currently arrive as text. Collect typed, independently observable conditions and post-action evidence first. Predict which clarification would change a downstream test outcome, keep distinct candidate outcomes and let the [compiled policy](../../../internal/swarm/fari_hedge_policy.fari) handle bounds and recourse. Compare against deterministic ranking at equal budgets on unseen projects. Proceed to the [isolated randomized trial](../ONLINE.md) only if prospective data support it. Keep identity, access, dissent, deadlines, receipts and acceptance explicit.

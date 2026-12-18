# When should 8B keep working or ask 14B?

[The extended trial](horizon/README.md) follows the same draft through 4,096 tokens. It measures when an apparently stalled answer recovers, tests repeated decisions and checks live routing on 64 new questions.

[Controller weights](weights.json) · [Route a question](route.py) · [Analysis](summary.json) · [Training manifest](frozen.json) · [Previous two-checkpoint trial](../README.md)

**The useful signal was in preventing mistakes.** On 1,600 held-out questions from familiar problem types, the progress-aware gate got **846** right against **811** for the gate using only the current prediction, with the same number of each action. It rescued eight more answers and spoiled 27 fewer. Most of the gain came on the reworded panel. The effect disappeared on five unfamiliar types. We would keep this in the lab.

| Correct out of 800 | Original wording | Reworded | Unfamiliar skills¹ |
|---|---:|---:|---:|
| Direct 8B | 379 | 401 | 236 |
| Stop at 24 tokens | 337 | 373 | 230 |
| Always continue 8B to 88 | 401 | 402 | **301** |
| Always ask 14B with 88 | 419 | 411 | 217 |
| Direct 14B | 409 | **422** | 247 |
| Confidence rule, matched counts | 391 | 414 | 258 |
| Current prediction, own thresholds | 416 | 394 | 259 |
| Current prediction, matched counts | 419 | 392 | 247 |
| **Progress-aware controller** | **425** | **421** | **248** |

¹ The graph in the first two columns used actual conditional inference. The last is offline replay with the same gate on the second GPU's recorded alternatives. The task-type flags are all zero for unfamiliar problems. All statistics concern generated four-way questions, with chance at 200 of 800. Neither the input nor the decoder is a general conversation test.

### The decision that matters

| Chosen route on familiar problems | Cases | Stop now correct | More 8B correct | Ask 14B correct |
|---|---:|---:|---:|---:|
| Finish | 882 | **506** | 501 | 491 |
| Continue | 319 | 91 | **131** | 130 |
| Ask | 399 | 113 | 171 | **209** |

For the 319 cases kept local, 8B answered about as well as 14B. For the 399 escalations, using 14B gained 38 correct answers over continuing locally. The difference between those routes depends on wording. Extra local work gained 40 on the original 208 continuations, and broke even on the 111 reworded continuations. In contrast, using 14B on the selected 86 unfamiliar cases got 21 right against 40 for continuing 8B. A bigger model can be the wrong specialist.

**What “stuck” means here.** We trained a predictor of the benefit of extra work. There is no direct label for an internal mental state. On the training set, when all three tentative choices agreed, more 8B decoding gained only one correct answer in 1,263 cases. When a choice changed, more decoding gained 96 in 737. A hand-written rule to stop for zero changes, continue for one and ask for two only reached 389 and 405 on the two familiar tests. That rule has different call counts and is descriptive.

### Comparisons and limits

The [paired analysis](paired.py) uses 10,000 seeded resamples. On the first test, the graph's gain over a matched current-only policy was +6 with a 95% bootstrap interval of −12 to +23. On the reworded test it was +29 (+8 to +50). Pooling both sets post hoc gives +35 (+8 to +62), or **2.19 percentage points**. Matching maximizes predicted current-only benefit for the same two call counts within each test, without labels. This retrospective benchmark needs the entire batch. Its interval holds assignments fixed. The simpler confidence rule sends the least confident cases to 14B and the next least confident to local continuation. Matching counts does not equalize tokens, time or electricity.

Against full-length 8B, the pooled difference was +43 (+11 to +76). Against full-length 14B the difference was +16 (−23 to +54), and against direct 14B it was +15 (−27 to +55). There is no clear accuracy win over 14B. These are question-level intervals from single synthetic generators. They omit training-seed uncertainty and multiple-comparison corrections.

Shuffling actions within each problem type and current confidence band matched or exceeded the graph on about 0.09% and 0.33% of draws for familiar tasks, but 27.9% for unfamiliar tasks. These are permutation diagnostics, sensitive to how bins are defined. At fixed batch sizes, both sets of 800 routes repeated exactly, while 63 continued 8B answers and 66 consulted 14B answers differed across the two sets combined. The fixed-batch scores were 425 and 423, compared with 419 and 387 for the matched snapshot. The replication shares questions, model revisions and labels.

### Cost of deliberation

The controller asked 14B on **399 of 1,600** questions, or 24.9%. It spent 58,578 8B draft tokens and 35,088 14B draft tokens. These counts omit prompt processing, forced readouts, padding and end tokens. Both GPUs held their own 8B and 14B weights in memory. The two experts ran sequentially on each. On the first H200 the graph took 104.78 seconds for ten batches of 160, compared with 13.65 seconds for direct 14B letter selection. The graph timing includes the two controller scores and excludes running unused paths. Lower referral frequency does not imply lower latency.

[One-request measurements](latency.json) used three calibration examples selected per route, with models warm and prompt tokenization excluded. The median route times were 603 ms to finish early, 2.04 s to continue and 2.84 s to call 14B. Standalone medians were 24 ms and 26 ms for direct 8B and 14B, or 1.97 s and 2.23 s when allowed 88 tokens in one pass. These nine measurements describe this implementation. It reprocesses the prefix for each readout and for continuation. There is no voice, network or cold-start latency in these figures.

### The cutoff changed the apparent winner

The unfamiliar test pushed 14B to its 88-token limit in **all 800 cases**. After seeing this, we [extended the same work](length.py) on the first two shuffled batches of unfamiliar questions and the first reworded batch. Every 88-token answer matched the corresponding fixed-batch run. We scored 160- and 256-token prefixes of the continued generations. These are exploratory replays on 480 existing examples. They do not add independent test cases.

| Correct across these 480 cases | 88 tokens | 160 tokens | 256 tokens |
|---|---:|---:|---:|
| 8B alone | 212 | 289 | **393** |
| 14B alone | 161 | 298 | **415** |
| Original gate, extending chosen branches only | 195 | 239 | **296** |

At 256 tokens the 8B and 14B scores were 256 and 268 on 320 unfamiliar prompts, and 137 and 147 on 160 reworded ones. Even at that cap, 160 of the 8B drafts and 126 of the 14B drafts reached the limit. Early stopping had become expensive. On the 184 unfamiliar examples the gate would have ended immediately, 8B got 53 right at 24 tokens and 131 right at 256.

[Another replay](late.py) held out each of ten skills in turn. A four-cell model learned the value of more local work or a fresh consultation at 160 tokens from the other nine skills. It observed whether 8B was still generating and whether its answer changed between 88 and 160. It reused the original action penalties. It chose to finish on 98 already-ended drafts, let all 382 unfinished drafts continue, and never consulted 14B. That earned 393, exactly the same score and draft count as letting 8B finish. The [fitted tables](late.json) are exploratory and offer no demonstrated savings.

As a separate post hoc check, keeping all 82 original referrals and letting every other case continue to 256 yielded **399/480**. That modest six-answer difference from always-8B needs fresh validation. The useful next comparison is a controller trained at the longer budget that receives a real completion signal. It should beat simply letting 8B finish on new skills, at equal cost, before replacing the existing policy.

Two temporary RunPod H200s at $5.29 per GPU-hour ran the study. The account balance fell by about $2.78 during the run. Both pods were deleted and the pod list was empty afterward. Only new public-model experiment code and synthetic problems ran on the pods.

## Protocol

The controller can finish with the current 8B answer, continue from exactly the same work on 8B, or consult 14B from the question alone. A consultation hands 14B the decision. The controller operates during generation, after a short draft. Both frozen Qwen3 models stayed resident on one H200, with a separate H200 for independent comparisons. Only the small networks were trained. This lab uses synthetic text questions with four answer choices. It has no live microphone, Fari transport or production routing integration.

1. The [generator](tasks.py) supplies products, directed paths, word ordering, clock arithmetic and finishing order. The split contains 2,000 training, 400 calibration and two 800-question tests. The second changes both the instances and the wording. A [separate experiment](replicate.py) adds 800 questions across box swaps, floor area, city blocks, calendar dates and account balances. All ten skills have deterministic answer keys. The [independent solver](audit_questions.py) parses the rendered questions and checks the 4,800 distinct stems. An initial design for account questions always put the answer at the bottom of the numeric range. We varied the distractors before running that set.
2. The [decoder](engine.py) requests a short solution in ordinary output with Qwen thinking mode disabled. Three independent readouts use the prompt and 0, 8 or 24 tokens of the same greedy 8B generation. Each appends a letter-choice suffix to a copy, then normalizes the four letter logits. Forced readouts never enter the continuing work. Continuing adds up to 64 more tokens before reading the answer. Consulting uses up to 88 fresh tokens on 14B. The cap can cut off a solution. Stopping here always refers to the **24-token** answer. A direct answer uses zero generated tokens. Raw drafts are discarded.
3. Both [controllers](policy.py) see a five-way supplied task type, prompt length, generated length and the current distribution's concentration and margin. All five task flags are zero on new skills. The history controller also sees earlier distributions summarized the same way, top-choice changes, confidence movement and probability shifts. It has 34 inputs against the current controller's 12. Each averages four 24-unit tanh networks (3,560 versus 1,448 learned parameters). This matches architecture and optimization, with different input widths and parameter counts.
4. On the first H200 host, [training](trial.py) fits two expected gains relative to stopping, using +1 for a repair, −1 for a regression and 0 otherwise. The controller itself trains on CPU from GPU outcomes. Calibration chooses nonnegative penalties targeting 30% local continuations and 20% calls. These are soft targets. The actual rates can change on fresh questions. The history controller subtracts 0.04 for continuing and 0.16 for asking, then takes the highest positive result. Otherwise it stops. The two scores estimate changes in correctness. The penalties set relative priorities.
5. We saved both controllers before either held-out pass. On every 160-question batch the controller used only the prefix features and executed the chosen continuations and referrals. It fixed answers before running each unused alternative for scoring. The second H200 ran both alternatives on every example with fixed batch composition. Its results were scored offline using the saved controller, including the new skills. Different batch shapes can change greedy decisions. The replicas repeat the same questions and do not increase sample size.

## Try the saved controller

From this directory with Python 3.10 or newer, replay decisions without a GPU. Gains are ordered as continued local work and a fresh consultation. The examples are illustrative successes selected after scoring. Replays use stored alternatives. They do not generate new drafts.

```sh
python3 -B route.py --replay 27
python3 -B route.py --replay 49
python3 -B route.py --replay 1
python3 -B route.py --replay 1 --local-only
```

The clock question at index 27 finishes locally, the word sort at 49 continues, and the multiplication at 1 consults 14B. On that last one, disabling consultation leads to a wrong answer. The standalone CLI loads 14B only if needed for a new question. Its cold-start latency is outside the resident benchmarks. The replay path was tested locally. The GPU jobs exercised the same generation and decision functions using the batch and latency runners.

### Audit

```sh
python3 -B audit_questions.py
python3 -B -m unittest -v test_policy
python3 -B analyze.py
python3 -B overview.py
python3 -B late.py
```

[Analysis](analyze.py) checks the source, weights, outcomes, route features, counts and answer hashes, then regenerates [the per-panel report](summary.json). [Overview](overview.py) combines the two routed tests once and separately verifies time and length data in [the pooled report](overview.json). The files are checksums for reproducibility, without an external signature. The 4,800 examples are synthetic. Some numeric distractors are easy to reject, including three negative options.

### GPU replication

Use an empty directory for a fresh run. Copy the Python scripts without the JSON files. Existing outputs can cause the runners to skip work. The image was `pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime`. Install Transformers 4.56.2, Accelerate and safetensors. [prepare.py](prepare.py) caches two pinned public Qwen3 snapshots. The two roles may run on separate CUDA hosts or sequentially. These commands never provision machines.

```sh
python prepare.py
python engine.py
python trial.py
python latency.py
python replicate.py
python length.py
```

This example uses the saved weights and cached models for a new four-option question.

```sh
python route.py --question 'Compute 17 times 13.' --options 201 211 221 231 --skill product
```

The one-request path is opt-in. Nothing here changes the voice endpoint, dispatches a Nectere worker, or grants access to additional compute. Unknown task types receive zero flags. The unfamiliar test changes both the skill and the availability of a known type. We cannot separate the effects here.

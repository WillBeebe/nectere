# Cogitamus • Stuck or unfinished?

[Next experiment · 8K through 32K, with a million-parameter router](endurance/README.md)

[Protocol](PROTOCOL.md) · [Length curves](curves.json) · [Gate comparison](routing.json) · [Controller weights](weights.json) · [Live check](live.json) · [Earlier 256-token trial](../README.md)

**A repeated wrong answer was a poor reason to give up.** On 35 of 80 hard puzzles, 8B gave the same wrong tentative letter at 512 and 1,024 tokens. It got 30 of those right by 2,048 and **33 of 35 right by 4,096**. The corresponding 14B count was 37 of 37 by 4,096. This is a post hoc check. [Recorded indices and outcomes](overview.json) include the two cases where 8B still failed. Replay challenge 19 for a case that recovered only at the last check.

| Output allowance | 8B ordinary /640 | 14B ordinary /640 | 8B hard /80 | 14B hard /80 |
|---:|---:|---:|---:|---:|
| 88 | 298 | 245 | 38 | 33 |
| 160 | 397 | 419 | 38 | 31 |
| 256 | 542 | 562 | 38 | 34 |
| 512 | 626 | 632 | 37 | 33 |
| 1,024 | 631 | 633 | 37 | 34 |
| 2,048 | 632 | 633 | 74 | 77 |
| 4,096 | 632 | 633 | 78 | 80 |

**Where more tokens helped.** Among ordinary 8B drafts, 188 were still running at 256, 17 at 512 and four at 1,024. The ordinary median was 199 generated tokens. On the 160 fresh ordinary questions, both models ultimately scored 156. On the 480 earlier questions, 8B reached 476 and 14B reached 477. On the hard set every draft was still active at 1,024. Between 1,024 and 2,048, 8B fixed 38 answers and spoiled one. All four gains after 2,048 were on list manipulation. At 4,096, 22 hard 8B drafts and five hard 14B drafts remained active. Their scores reflect forced readouts of incomplete work.

**Changing mode on identical prompts.** A further 80 runs used the same questions in both modes. Standard 8B got 79 correct at 512 using 16,639 generated tokens. In longer reasoning mode it got 65 at 512, 73 at 1,024 and 80 at 2,048 using 116,347 tokens. Full 4,096 eligibility raised that total to 141,372 without a further gain. Standard 14B reached 80 at 512. Its longer mode reached 80 at 1,024. No single allowance dominates both ordinary and hard tasks.

## What was measured

We held both Qwen3 backbones fixed and trained small controllers on the Mac from paired outcomes generated on four RunPod H200s. The 8B model could finish, continue its own draft, or call a fresh 14B expert on the same question. The peer received no 8B answer or KV cache. All tasks were four-way text questions with synthetic answer keys. Nothing was deployed to the voice preview.

This measures **generated tokens**, separate from a model's input context length. A cap of 4,096 lets the model stop earlier. The runner checks answers at 88, 160, 256, 512, 1,024, 2,048 and 4,096. At each check a copy of the draft gets a letter-choice suffix. A still-open thinking section is closed only on that copy. The model picks its highest scoring letter among A–D. The unmodified draft continues from the same prefix. Continuing reprocesses that prefix, so token totals omit real inference costs. Draft text stays ephemeral. We retain answer distributions, generated lengths, finish and repetition signals.

Two GPU workers generated the 608 training and 192 calibration runs. Two different workers independently generated every option for 800 test runs. The test has 720 distinct questions, including 480 previously evaluated under shorter budgets, 160 new ordinary questions and 80 new puzzles. Eighty of the new ordinary questions also appear in thinking mode. The same prompt is always confined to one split. Ordinary mode disables Qwen's long reasoning template. The hard set enables it for six successive multiply-and-subtract steps or 13 changes to a list of eight positions. Performance on the hard set reflects both task and mode.

Our [independent solver](audit_inputs.py) checks every question. It caught zero-based query positions in a one-based permutation puzzle while the first ordinary batches were running. We stopped those workers and restarted in clean directories with corrected prompts. The final run also pooled surviving drafts between checkpoints for efficiency. Different batch shapes can alter greedy decoding. Treat the 480 repeats as a new run with paired prompts. The direct comparisons within this report all use the same draft per example and model.

## How the decision works

Only information available at 256 tokens or an earlier end enters the gate. It never sees a reference answer, a task label, peer predictions or how long an unfinished answer will eventually run. The [history model](gate.py) sees the 8B distributions at three checkpoints, confidence and answer changes, repetition, and whether the draft has ended or its thinking section remains open. The current-only model uses the same architecture with historical and repetition features set to zero. Four 24-unit tanh networks jointly predict the eight possible combinations of correct or incorrect choices for each route, plus the expected remaining length on each branch. Their outputs are averaged. Each ensemble has 4,264 parameters.

The [training script](train.py) learns the benefit and harm of each action. Separate calibration chooses penalties for work and activating 14B. It maximizes correct answers on calibration data subject to a target of at most 15% referrals and 110% of the token proxy for letting 8B finish every time. These calibration targets can be exceeded on new questions. The token proxy charges one unit per 8B token and 1.75 per 14B token using the model-size ratio. It excludes prompt processing, padding, readouts and system costs. We have no energy measurement.

[Analysis](evaluate.py) uses stored alternative outcomes, with a separate deployment check below. The retrospective matched controller maximizes expected benefit with the same numbers of continuations and calls in each mode. Equal action counts can involve different amounts of work. The low-confidence rule sends the least confident cases to the peer and continues the next least confident active cases. The [bootstrap](paired_metrics.py) resamples stems to keep both ordinary and thinking-mode versions of the same prompt together for the accuracy intervals. The descriptive AUC interval resamples individual examples within classes and ignores duplicate prompts. Results use one set of tasks and model revisions. They have no correction for multiple comparisons.

## What the controllers learned

| Policy across 800 held-out runs | Correct | 14B calls | Weighted generated tokens |
|---|---:|---:|---:|
| Finish 8B by 256 | 623 | 0 | 168,494 |
| Finish 8B by 2,048 | 786 | 0 | 434,019 |
| Finish 8B by 4,096 | 790 | 0 | 557,518 |
| Direct 14B by 4,096 | 793 | 800 | 791,515 |
| Current snapshot | 783 | 44 | 506,998 |
| Snapshot with matched counts | 784 | 146 | 515,686 |
| History at 256 | 784 | 146 | 524,846 |
| Recheck at four checkpoints, exploratory | 791 | 40 | 420,992 |

The initial 8B choices contained 177 errors. Continuing the same 8B draft corrected 167. Of the other ten, 14B rescued eight and neither expert got two. Only those eight demonstrate a specific advantage for 14B on an initially wrong choice. One was still generating on 8B at 4,096. The controller has few examples here to distinguish a genuine need for help.

**Single decision at 256.** The history model chose 441 finishes, 213 continuations and 146 calls. Its 18.25% call rate exceeded the 15% calibration target. It caught only two of eight peer-only rescues. Its history had no observed accuracy advantage over the matched snapshot controller. The paired interval was about −6 to +6 correct answers. The score ranking peer-only rescues against unfinished cases reached AUC 0.79 (descriptive interval 0.55–0.95), falling to 0.69 (0.34–0.91) among active drafts. The most likely class was never “peer.” A decision can still select the peer on expected value. This does not establish dependable recognition of a stuck model.

**Repeated decisions.** An [exploratory ridge controller](rolling.py) re-estimates remaining benefit and cost at 256, 512, 1,024 and 2,048 tokens. Each checkpoint uses the latest three observations from training cases that reached it. It received no new labels from the test set. This design was added after looking at the ordinary length curves. It asked 14B 26 times at 256 and 14 times at 512, all on ordinary tasks. It let the harder problems run locally. A [separate replay](recheck.py) consumed only the observation available at each step and reproduced the score. Versus letting 8B finish, it fixed one extra answer and lost none. That tiny difference is inconclusive. The interesting result is **24.5% fewer weighted generated tokens** at similar accuracy. The unweighted total was 409,998 tokens. These are offline estimates. There is no corresponding measured 24.5% time or energy saving. The simpler fallback of 2,048 tokens reached 786 correct at a similar token budget.

**Actual conditional execution.** We ran the primary history controller separately on [64 fresh questions](walk.py), 48 ordinary and 16 harder, using the shorter prompt mode for every case. The 8B worker generated prefixes, the Mac chose the routes, and the workers received lists of question indices. The [verified results](live.json) show 34 finishes, 14 local continuations and 16 fresh 14B calls. Continuing fixed nine answers. Consulting fixed six. The remaining error was in the finish group. Accuracy rose from 48 to 63 out of 64. This proves conditional dispatch worked in the lab. Unselected alternatives were skipped, so this check cannot establish whether another policy would have done better. The four-checkpoint policy remains an offline result.

**Recommendation.** Give an active solver enough room to reach a meaningful checkpoint. Treat an unchanged letter as weak evidence. Before promoting a router, test it on new tasks with many more cases where only the peer can help, including matched examples that look equally uncertain but recover locally. Compare against fixed 2,048 and 4,096 allowances and measure wall time with prefix caching.

## Run and verify

```sh
python3 -B audit_inputs.py
python3 -B -m unittest -v test_horizon
python3 -B curves.py
python3 -B evaluate.py
python3 -B overview.py
python3 -B recheck.py
python3 -B live.py --score
python3 -B inspect_case.py ordinary 0
python3 -B inspect_case.py challenge 19
```

The first five scripts audit the inputs and reproduce the tables without GPUs or training. The last two examples replay a recorded test item, including all three possible outcomes and the predicted class probabilities. Valid zero-based indices are 0–639 for ordinary, 0–79 for paired or challenge. Analysis uses the earlier [matched assignment solver](../paired.py). Source and artifact hashes support reproducibility. The hashes are local integrity checks and have no external signature.

For fresh generations, work in an empty directory with the Python scripts. The GPU image was `pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime` with Transformers 4.56.2, Accelerate and safetensors. The [cache script](prepare.py) pins the public models. Run it for 8B and 14B on the corresponding machines, then invoke [runner.py](runner.py) separately with keys a8, a14, b8 and b14. Each worker needs only its own model. Keep the task and runner sources unchanged when comparing hashes. The runner skips outputs already on disk. These instructions allocate no machines automatically.

After collecting the four manifests and twelve panel files, `python train.py` fits new weights with NumPy. `python rolling.py` fits the separate exploratory rechecking policy. The saved primary weights and recorded live results belong together. Retrain in a copy to preserve them. For the live test, run `python walk.py 8B` and `python walk.py 14B` on their respective hosts. Once the prefix scores arrive, `python live.py` produces two scheduling files. Give each worker only its own integer indices before the 15-minute timeout. Score their returned choices with `python live.py --score`. No other branch outcomes are available for these cases.

The account balance fell about $13.60 during this trial. All four temporary H200s were deleted and the remaining pod count was zero. The runs used public models and synthetic data. The RunPod workers handled inference and the Mac handled fitting and grading.

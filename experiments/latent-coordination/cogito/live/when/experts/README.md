# Cogitamus · A graph of experts

**[Follow-up with a third choice](adaptive/README.md)**. After a 24-token draft, the controller can let 8B finish, give it more time or consult 14B. We tested all three outcomes and repeated the comparison on a second GPU.

**When does another expert earn its place?** The trained controller can interrupt 8B during a forward pass. On 500 reworded questions, it called 14B on 104, fixed 30 answers and broke 17. Randomly choosing the same number of questions **within each problem type** would have done about as well. We can already vary how much computation runs. We still need a better way to tell which individual cases will benefit.

[Graph design and Nectere connections](design.md) · [Trained controller](gates.safetensors) · [Original results](summary.json) · [Reworded results](transfer-summary.json) · [Voice replay](three_stage.json)

## Two checkpoints inside 8B

We trained two linear predictors on the hidden state at the final input position after blocks 12 and 28 of the 36-block Qwen3-8B. The 8,194 fitted parameters predict the change in correctness from consulting Qwen3-14B. Correcting a mistake earns +1, replacing a correct answer with an error earns −1 and a tie earns 0. Both language models stayed frozen. The controller saw 600 training and 150 calibration examples. We kept both weights and thresholds fixed for the two tests.

The first positive decision above the calibrated threshold stops 8B immediately. The 14B model then starts from the same prompt. Otherwise 8B finishes alone. All answers are single choices from A–D, with thinking mode disabled. Both models remain in GPU memory. This tests referral during one forward pass. The second model receives only the original question, without a generated answer or KV state. A referral gives 14B the final decision. Longer reasoning by the same model, native Fari inputs and a 100B node remain open experiments.

| Correct answers | Original, 200 | Fresh, reworded, 500 |
|---|---:|---:|
| 8B alone | 96 (48%) | 268 (53.6%) |
| Learned graph | **109 (54.5%)** | **281 (56.2%)** |
| Lowest 8B confidence at the same call count | 102 | 278 |
| Uniform random, expected | 101.20 | 276.94 |
| Random within problem type, expected | 106.05 | 280.88 |
| 14B alone | 122 (61%) | 311 (62.2%) |
| Hindsight ceiling if either answer is right | 147 | 373 |
| Graph calls to 14B | 40 | 104 |
| Errors fixed / correct answers lost | 16 / 3 | 30 / 17 |

Each test has an equal number of products, link traversals, word sorts, clock calculations and arrival orders. Rewording and new instances changed together. The two sets do not isolate the effect of wording. The [raw runs](study.json) and [transfer run](shift.json) record the conditional pass first and both standalone answers afterward. The extra evaluation calls are excluded from referral counts and graph timings. The confidence comparison ranks all completed 8B answers retrospectively. The hindsight ceiling would require 51 and 105 perfectly selected referrals respectively.

### What happened as work progressed

| When 8B stopped | Original calls | Fixed / lost | Reworded calls | Fixed / lost |
|---|---:|---:|---:|---:|
| After layer 12 | 25 | 9 / 1 | 38 | 7 / 8 |
| After layer 28 | 15 | 7 / 2 | 66 | 23 / 9 |

The late gate added 14 correct answers in the second test. Among the 462 questions that reached it, the result was 269 correct versus 255 for finishing on 8B and 267.78 expected from random routing with the same number of referrals per problem type. The chance of matching or beating 269 under that random policy was 42%. The early and late groups differ, so this cannot tell us what a late-only policy would do.

All 13 net gains on the reworded set can be accounted for by link traversal (+15), word sorting (−3) and arrival order (+1). On the original set, most gains were in clocks and arrival order. The full graph's exact one-sided randomization probabilities were 0.222 and 0.532, conditional on the five referral counts in each test. [Analysis](analyze.py) enumerates each stratum's hypergeometric distribution of fixes and losses, then combines them. This is an exploratory diagnostic of selection within problem types. It does not establish general recognition of difficulty.

### Time and cost

| Synchronized batch-one inference, ms | Original median / mean / p95 | Reworded median / mean / p95 |
|---|---:|---:|
| 8B | 43.9 / 44.4 / 44.3 | 44.4 / 44.4 / 45.4 |
| Graph | 44.5 / 50.0 / 83.6 | 44.7 / 52.8 / 84.4 |
| 14B | 48.7 / 48.6 / 49.2 | 49.0 / 49.2 / 51.8 |

The median stayed close to 8B. Calling 14B directly was faster on average and more accurate in both tests. The graph paid for partial work before restarting. The original run warmed up both models. The second run started timing immediately after loading and encoding, including a 510 ms first graph call. Times omit prompt encoding, audio, network, provisioning and loading. The single A100 SXM4 80 GB held both BF16 models. PyTorch reported 42.8 GiB allocated at the measurement point. Zero calls to an expert save its forward work while it still occupies memory. We did not measure energy or a cold wake-up.

The RunPod balance fell about $0.29 during this trial. The pod was deleted and its absence verified. Automatic review declined a private project upload. The GPU run used new standalone code with public weights and generated synthetic problems. Existing voice data and adapters stayed local.

## Separate voice replay

Using [80 saved synthetic turn snapshots](../README.md), we fitted small action tables with one of five panels held out in each fold. The [8B-first replay](replay.py) scored **65/80** using 21 simulated referrals, exactly matching a rule that asks 14B whenever 8B chooses ASK. It still missed 10 required clarifications. Direct 8B scored 57, direct 14B scored 60, and the tiny model scored 48. Threshold selection was exploratory.

The [three-stage replay](three_stage.py) starts tiny and learns when to pass control to the 8B → 14B pair. It matched 8B's 57/80 on 34 simulated 8B calls and 11 simulated 14B calls. **Eight premature actions versus two for 8B alone** make that trade unattractive for a live microphone. The folds use only other panels to estimate each action's value. Intermediate decisions are evaluated lazily. These replays use completed model decisions and have no live timing, layer probes or streaming audio. The [voice preview](../../README.md) is unchanged. [Curriculum](curriculum.py) and [independent voice cases](blind.json) are reserved for a future replication and contributed no scores here.

## Next test

Give 8B two opportunities to evaluate the *same* subproblem. Train on the change in its tentative answer and evidence between checkpoints, including failed verification and a revised user fact. On matched cases with the same wording and task type, compare finishing locally, doing one more local step, looking up verified Fari state and asking a specialist. Score the answer **and** interruption cost at a fixed deadline and referral budget. Let the specialist return just the unresolved part. Keep 8B responsible for the next step. Require repeatable gains over the task-matched baseline before adding 100B.

## Reproduce and audit

Run the following from this directory with Python 3.10 or later. The offline checks use the standard library. The analysis and replays regenerate their respective summaries.

```sh
python3 -B analyze.py
python3 -B replay.py
python3 -B three_stage.py
python3 -B verify.py
python3 -B curriculum.py
echo '{"question":"What is 6 times 7?","options":["43","32","42","142"]}' | python3 -B run_gate.py --check
```

[Verification](verify.py) checks the weights, exact source hashes, prompt uniqueness across all 1,450 examples, answer keys, decisions, branch counts, and both summary files. It exercises skipped, early and late calls using test doubles. The optional [command-line runner](run_gate.py) checks files and formats prompts offline with `--check`. Omitting that flag loads both public models on CUDA for one JSON object per input line. Its offline path was tested locally. The GPU test used the same prediction function in [transfer_test.py](transfer_test.py).

For a fresh GPU replication, copy [public_benchmark.py](public_benchmark.py) and [transfer_test.py](transfer_test.py) to a separate empty working directory. Use PyTorch 2.6.0 with CUDA 12.4, Transformers 4.56.2, Accelerate and safetensors. The two public revisions are pinned in the benchmark. Run `python public_benchmark.py` followed by `python transfer_test.py` and copy analyze.py, verify.py and run_gate.py into that directory to check the new results. The benchmark writes weights and results into the working directory. Reruns can vary with hardware and software.

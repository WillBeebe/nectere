# Cogitamus at 32K · When to call 14B

[Protocol](PROTOCOL.md) · [Methods and memory](METHODS.md) · [Results by puzzle](routes.json) · [Live decisions](live.json) · [Model capacity](capacity.json) · [Previous 4K experiment](../README.md)

**On these puzzles, waiting until 16K made the choice much easier.** Of the 64 wrong 8B proposals at 4K, 55 turned into correct answers without help. Of the ten still wrong at 16K, just one recovered by 32K. The other nine were correct on 14B. One further puzzle went the other way, with 8B beating 14B.

**What the scores mean.** Two frozen Qwen3 models worked on the same 120 held-out, synthetic, eight-choice questions. An answer probe on a separate copy of each draft had to choose A through H at each limit. These scores measure that constrained decision. They do not establish open-ended problem-solving ability or reliable formatting. At 32K, just 3 of 120 local and 11 of 120 specialist responses stopped with the exact requested marker. Every one of those markers agreed with the probe. Both models had 108 stops with no strict match. The rest reached the cap. A system depending on free-form output would need a separate decoder or validator.

## The cost of patience

| Allowance | 8B right | 8B active | 14B right | 14B active | 8B fixes / losses vs previous |
|---:|---:|---:|---:|---:|---:|
| 1,024 | 11 | 120 | 15 | 120 | — |
| 2,048 | 14 | 120 | 24 | 120 | 3 / 0 |
| 4,096 | 56 | 120 | 67 | 108 | 44 / 2 |
| 8,192 | 84 | 75 | 98 | 66 | 29 / 1 |
| 16,384 | 110 | 34 | 113 | 15 | 26 / 0 |
| 32,768 | 111 | 9 | 119 | 1 | 1 / 0 |

The last doubling cost 257,140 additional 8B tokens for one gain. It cost 88,525 additional 14B tokens for six gains. The median terminal lengths were 11,659 and 9,502.5. Test-panel generation and probing took 1,182 seconds for 8B and 1,055 seconds for 14B across all batches, on different H200 workers. Specialist work often finished earlier. Answers at an earlier stop carry forward to all later limits. [Full curves and timings](curves.json)

| Family, 24 each | 8B at 8K / 16K / 32K | 14B at 8K / 16K / 32K | Only 14B right at 32K | Only 8B right at 32K |
|---|---|---|---:|---:|
| Lineup logic | 16 / 21 / 21 | 18 / 21 / 23 | 3 | 1 |
| Job scheduling | 8 / 20 / 21 | 15 / 20 / 24 | 3 | 0 |
| Counting selections | 18 / 22 / 22 | 20 / 24 / 24 | 2 | 0 |
| Route planning | 19 / 23 / 23 | 21 / 24 / 24 | 1 | 0 |
| Bin operations | 23 / 24 / 24 | 24 / 24 / 24 | 0 | 0 |

The contrast is vivid on three individual questions. On **#19**, 8B stayed wrong through 32K and a call at 16K fixed it. On **#75**, 8B proposed B at every check through 16K, then reached the correct D at 24,167 tokens. A call worked too. On **#78**, 8B alone got it right. Try `python3 -B replay.py 75`. Across the set, 50 of 58 active wrong answers repeated at 2K and 4K recovered locally. Only one of nine repeated at 8K and 16K did. These groups are identifiable in hindsight because they depend on the key. [Plateau cases](delay.json)

## What was learned

The GPU panels contain 160 training, 40 calibration and 120 test questions per model. The Mac trained small controllers, leaving both solvers frozen. At each decision point the router saw the available 8B probe and draft statistics. It never saw the reference key, future length or specialist prediction. No other expert read the draft. Calling 14B gave it the same puzzle from scratch.

**Primary test at 4K.** With exactly 30 calls, the trained history policy reached 115/120, gaining four and losing none relative to letting 8B finish. A current-only model and a rule that simply chose the 30 least confident proposals each reached 115 too. The confidence rule fixed four different puzzles. A family-only control scored 114. Random calls would gain two in expectation. Under the [exact random-call control](random_calls.py), the chance of a gain of at least four was 13.1%, or 10.5% holding each family's call count fixed. The history score separating peer-rescuable from unfinished mistakes had AUC 0.47 with a wide descriptive 95% interval of 0.18–0.77. This early result is inconclusive.

**Secondary test with rechecks.** A current-only controller could finish, wait, or call 14B using fresh measurements at 4K, 8K, 16K and 32K. It made three calls at 4K, two at 8K and eight at 16K. Those captured all nine specialist-only wins and four cases that would have recovered locally. It kept the one local-only win. An [independent replay](audit_snapshot.py) verifies each decision from the recorded observations. Only five of its selected answers met the strict marker rule.

| Offline policy | Right /120 | Calls | Weighted generated tokens |
|---|---:|---:|---:|
| Always let 8B run to 32K or stop | 111 | 0 | 1,627,323 |
| Direct 14B | 119 | 120 | 2,230,634 |
| History at 4K, fixed quota | 115 | 30 | 1,824,726 |
| Recheck with history | 117 | 9 | 1,630,562 |
| Recheck with current state only | 120 | 13 | 1,796,998 |
| Low confidence, same calls at each checkpoint¹ | 119 | 13 | 1,811,994 |
| Low confidence at 16K, stop the rest¹ | 120 | 13 | 1,764,883 |

¹ [Additional controls](confidence.json) were added after seeing the result. Sending the 13 least confident answers at 16K to 14B matched the perfect score. The same rule at 4K, 8K and 32K scored 66, 96 and 119 when stopping the remaining cases immediately. We need a fresh evaluation before preferring any of these rules. The perfect replay on nine opportunities does not establish generalization.

Weighted totals count each generated 14B token as 1.75 local tokens and omit probes, input, KV cache and queueing overhead. The current-only rechecking policy used 10.4% more weighted work than local-only and 19.4% less than specialist-only. Its raw generated count was 1,626,770 versus 1,274,648 for direct 14B. There is no measured latency or energy saving here. [Full comparisons](routing.json)

## A million trainable parameters

[Two additional networks](CAPACITY.md) used the same 23 history features at 4K. The saved 1,010-parameter and 1,000,000-parameter networks both scored 115/120 with 30 calls and captured the same four rescues. Across five fixed seeds the smaller network scored 115, 114, 114, 114, 114. The larger one scored 115 on every seed. Its test log loss on the saved seed was worse, 0.280 versus 0.199, where lower is better. We have little evidence that more weights help on 160 training examples.

| Router | Float32 weight bytes | Median for one | Median for 120 together |
|---|---:|---:|---:|
| [Small](small.npz) | 4,040 | 5.54 µs | 17.75 µs |
| [Million](million.npz) | 4,000,000 | 22.29 µs | 399.67 µs |

These are warm NumPy forward passes on the Mac from already computed inputs. They exclude all language-model work. Training five starts of the larger router took 1.5 seconds after data collection. [Process peak](memory.json) was 92.5 MB with both capacity experiments, including Python and NumPy, up from a 33.0 MB initial peak. A million weights at 16-bit would take 2 MB before runtime overhead. A million tokens would require a very different memory budget. See [cache estimates](METHODS.md#capacity-and-memory). The deployed weights of both Qwen3 solvers stayed unchanged.

## Live dispatch

The preselected **history** policy ran on 20 further puzzles. Six finished at 4K. It advanced 14 to 8K, eight to 16K and three to 32K or earlier stop. The Mac sent three scheduling puzzles to 14B, one following the 16K stage and two following the 32K stage. Every selected 14B answer was correct. Two had already been correct at handoff. On #16 the local model used the entire 32K, remained wrong, and 14B got it right in 14,639 tokens.

The live readout rose from 15/20 at 4K to **18/20**. Local continuation fixed three and spoiled one. A call fixed one. None of the 20 selected outputs met the strict marker rule and three matched the looser formatting check. Skipped paths were never generated. This checks actual conditional scheduling in a lab run. The 120/120 current-only policy remains an offline result. [Live record](live.json)

## Recommendation

Freeze a three-way comparison for new, harder generators. Give the simple 16K rule, the current-only router and the history router equal compute budgets. Include a second independent 8B attempt to distinguish resampling from a true specialist advantage. Force a machine-readable answer at the decoder, then validate it before use. Test an explicit FARI state checkpoint against retaining full context on a separate long-context task. These trials used text puzzles and constrained letter choices. They did not measure native FARI memory, speech, production throughput or a million-token context.

Two temporary RunPod H200s were deleted after verified collection. The prepaid balance fell from $32.50 to $20.79, about **$11.70** across the experiment. No public service changed. [Reproduction guide](METHODS.md#reproduction)

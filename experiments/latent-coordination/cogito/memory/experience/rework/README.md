# Predicting rework before the first submission

**Seven rework rounds fell to three across 50 paired repairs, a 57% reduction.** Each arm completed 49 of 50. That meets the [study target](PROTOCOL.md). Two of the four rounds saved came from tasks where the intervention never ran. On the 17 flagged pairs, the difference was five rounds versus three, or 40%. Keep this feature opt-in until a larger replication can separate a treatment effect from ordinary variation.

## What ran

We trained a [Go risk model](../../../../../../internal/cogitamus/rework/risk.go) on the previous 100 coding swarms. Eight of those submissions needed rework across five distinct functions. We froze the weights and the [Fari threshold](../../../../../../internal/cogitamus/rework/policy.fari) before scoring the next 50 assignments. This model estimates risk from the brief and broken function before a worker starts. It has no access to the proposed solution. The independent duration model continued learning with its routing influence disabled.

We adapted 50 different Go functions from 34 local files, seeding at least two faults apiece. The broken functions averaged 926 characters compared with 411 in the previous study. The preflight tests rejected all 50 damaged versions and accepted all 50 references. These are isolated repairs to real code with seeded faults. There were no changes to the source files by the workers.

Each assignment went to two fresh Nectere swarms with separate workers and independent reviewers. In the assisted arm, a risk of at least 8% triggered a private check of boundary cases, a counterexample, the contract and compilation before submission. Cogitamus also requested one higher effort level. All 17 eligible first claims recorded both requests. The provider's actual compute allocation is unknown. We cannot separate the instruction's effect from the effort request.

## Results by batch

Each row covers ten pairs in launch order. Rework counts additional submissions after rejection. We kept both cancellations in the totals.

| Batch | Pairs flagged | Ordinary rework | Assisted rework | Ordinary accepted | Assisted accepted |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 6 | 1 | 0 | 10 | 10 |
| 2 | 3 | 4 | 3 | 9 | 9 |
| 3 | 1 | 0 | 0 | 10 | 10 |
| 4 | 3 | 2 | 0 | 10 | 10 |
| 5 | 4 | 0 | 0 | 10 | 10 |
| **Total** | **17** | **7** | **3** | **49** | **49** |

First-pass acceptance went from 45/50 to 48/50. Five ordinary assignments needed another submission compared with two assisted assignments. The judge ran 110 submissions. Two ordinary submissions and one assisted submission failed regression tests. Independent review could also trigger rework. Ten recorded rejections led to ten additional attempts with zero infrastructure retries. Nectere verified both signed checks on each of the 100 roots. Verification covers handoff records, including cancellations. Both arms exhausted their three attempts on the same nested parser task, where the reviewers expected behavior beyond what the reference supported. See the [follow-up probes](CHECKS.md).

On the 17 flagged pairs, one round each separated the arms on tag length (`d01`) and integer conversion (`d06`). The ordinary draft accepted an overlong Unicode tag that the assisted draft rejected on its first attempt. Both first attempts mishandled a leading zero in an integer string. They needed three and two attempts respectively. The other two differences occurred on unflagged cases (`d16` and `d18`) with identical routing. No pair needed more assisted rounds.

## Prediction and uncertainty

On ordinary routing, 3 of 17 flagged tasks needed rework versus 2 of 33 unflagged tasks. That gives 60% recall and 17.6% precision, with 14 false alarms and two misses. Predicted risk averaged 7.8% against 10% observed. The Brier score was 0.0877 versus 0.0904 for a constant 8% forecast. Ranking AUC was 0.658 with a stratified bootstrap interval of 0.362 to 0.929. These estimates rest on just five positive labels.

Across all pairs, the assisted arm averaged 0.08 fewer rework rounds per assignment. The paired percentile bootstrap gave a 95% interval of −0.16 to −0.02 for assisted minus ordinary. Only four pairs differed, all in the same direction, so resampling cannot produce an opposite result. The exact two-sided McNemar test for any rework gave p = 0.25. An exploratory paired label-swap test added during the run gave p = 0.125 for the total count and p = 0.50 on flagged pairs. The evidence is too sparse to conclude that assistance reliably halves rework.

Mean elapsed times with the one-hour noncompletion penalty were 120.26 s ordinary and 116.10 s assisted. On the 49 matched completions, means were 49.24 s and 45.00 s. Medians were 40.02 s and 42.20 s. Assistance was faster on 22 of 49. One ordinary worker on `d06` parked during an open third assignment and received a neutral board reminder after about 86 seconds. Its time remains included. Shared infrastructure, the reminder and the timing interval spanning zero limit speed claims.

## Decision and replay

Leave `NECTERE_COGITAMUS_MEMORIA=rework-trial` opt-in. A useful replication would randomize a larger set of flagged cases between ordinary effort, the private check alone, higher effort alone and both together. Retain a representative sample of unflagged cases to measure misses. Freeze a fresh test set before changing the predictor.

[Protocol](PROTOCOL.md) · [Reproduction](RUN.md) · [Verified observations](results.json) · [Paired analysis](report.json) · [Pre-run predictions](predictions.json)

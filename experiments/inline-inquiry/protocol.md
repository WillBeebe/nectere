# When should sibling Cogitos share another read?

This is an offline Nectere experiment. The published Memoria controls are known. Fix the new parent allocation comparison before inspecting its scores. Do not change live decision depth, grant authority or invoke a model.

## Replay check

Rebuild the 4,096-card search in Go with recorded Qwen3 8B word scores. Reproduce all 30 rows of the [Memoria comparison](https://github.com/WillBeebe/memoria/blob/9e3f37e7c65404e649cb95715be3ed46c4cfa02c/beam/conditional/results.csv), including exact routes, reads, rounds, coverage, unresolved winners and differences from width twelve. These controls include a restart at width three. Each attempted record counts, including repeats.

## Parent and children

Give a parent eight simultaneous searches. Group four roots with both directions intact. Require three serial rounds of one read per child to produce initial proposals. Never admit a group that cannot pay for these. Each child keeps a private frontier of the top 24 continuations per expanded prefix. Only a prefix whose optimistic score can tie or beat the current complete route warrants reconsideration. Retry at most three times at width one. If still unresolved, allow three more rounds of up to three reads each, resuming the saved frontier. Cap one child at 15 reads and nine rounds. Do not restart, recurse, transfer answers across siblings or use the scoring keys to allocate work.

Reserve each round before opening records. A round serves at most one request from each eligible sibling before granting second and third slots. Rotate the starting sibling each round. Count parent rounds on the critical path and child rounds separately. Assume simultaneous service within a round. Reads and rounds are cost proxies, not timings.

Compare at 32, 48, 64 and 120 parent reads. Measure all policies under the same cap.

- **Single** stops after the three initial rounds.
- **Local** allows the three narrow retries only, sharing the parent budget.
- **Equal** permits widening, but unused equal shares expire with the child.
- **Shared** permits widening and reallocates unused reads to eligible siblings.
- **Blind** uses the shared schedule but probes even when the leader is already safe. It still ranks using the same evidence.

At 64 reads also stop shared search at six rounds. Never return an unearned result for a partial wave. Keep the best fully observed route when time or budget ends. Report unresolved final decisions, not just accuracy.

## Primary outcome and controls

Compare shared with equal at **48 reads and nine rounds** on reworded clues with fresh simulated receipts. Count exact ordered three-card routes out of all attempts, paired gains and losses, whole groups correct, reads, critical rounds, unresolved decisions and escalations. Also report original wording and every budget. Pair every policy on the same inputs. Require exact route agreement with the scorer. A safe frontier bound is not evidence of truth.

Use the historical matched, absent and shifted receipts and the original grouping as diagnostics. Run 16 additional draws using Go math/rand/v2 PCG seeds (20261222, draw) for draws 1–16. Shuffle the 64 root pairs before grouping. Each receipt is the true lane with probability 7/8, otherwise uniform over the seven others. Shift receipts to the next root in original order without changing direction for a misleading-evidence control. Both wordings reuse each draw. Only the environment may use truth for simulating receipts. The controller sees observations on the original reveal schedule, never which receipts are wrong. Score only after decisions are fixed.

These are repeated noise and grouping trials on the same roots and recorded model outputs. This does not establish a production speedup, transfer to fresh user tasks, or a safe live deadline. Retain adverse controls and keep the policy experimental.

# Ten generations on Elora

Run ten successive populations of 1,000 private 272-parameter heads. A learner receives the previous generation's selected FARI packet, with shared game logic, features and frozen 449-parameter CUDA move proposer. Fit only on randomized decisions in its own games. The first generation starts from the [previous population's packet](../lessons/teachers.ftm). The previous population also supplies the fixed strongest teacher on the training ladder.

Each generation plays 12,000 initial self-play games, updates its individual heads, plays 4,000 more self-play games and 8,000 games against the current ladder opponent, and refits. Use two disjoint three-batch sets of randomized games to rank inherited and new rules. Offer two rules per learner and keep the 24 best in each of the original 24 situations. Reopen the packet before evaluation and the next generation. Exclude a recipient's own contributions in its birth generation. Repeat the final training schedule without inheritance for a control.

## Fixed evaluation plan

Set after ladder calibration and the generation-one search pilot, before evaluating on the following seeds. Do not select the best-looking generation. Evaluate every learner on both colors. Zero wins for all stops. Use matched game streams, report Wilson 95% intervals, paired win differences and separate intervals over seed and learner. Each match starts unassisted for the established four to ten half-moves. The primary endpoint uses the original two-choice rule against the original opponent. Score the same rule against the last training rung separately.

| Panel | Seeds inclusive | Opponent | Policies |
|---|---|---|---|
| fixed | 640001–640012 | Original FP16 proposer | Previous winner, G1, G10, G10 without messages, cold G10 |
| champion | 650001–650012 | Previous taught population | Same five |
| wide_fixed | 640001–640012 | Original FP16 proposer | G1, G10, G10 without messages, search alone |
| wide_champion | 650001–650012 | Previous taught population | Same four |
| equal | 660001–660012 | Same depth-three search with no neural tiebreak | Same four |

Wide panels use the pilot's depth-three search over every legal move, extending mandatory captures. They have a different action space and computational budget. Compare the same search with and without the learned tiebreak. Reuse the same evaluation seeds between the two action spaces only for the corresponding opponent. No evaluation games enter training, selection or the pilot.

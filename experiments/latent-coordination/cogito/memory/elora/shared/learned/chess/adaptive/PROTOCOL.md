# Frozen test plan

**Primary comparison** is the difference in outright wins between the learned schedule and even spending across 128 new openings, each played as both colors. Estimate uncertainty from 128 paired opening means. Also report points with draws and stops worth half, node use, unfinished iterations and latency. Show the first and second 64 openings separately. Additional comparisons are exploratory.

All arms play single-thread Stockfish 19 at a target of 1,024 nodes per move with a 16 MiB hash. Stop at a result, third occurrence, fifty-move threshold or ply 512. Opening IDs 449–576 come from the next unused segment of the original seeded generator. Training uses IDs 0–159 and score percentiles use 160–191. Freeze the model before playing.

Every four consecutive decisions by our player carry 131,072 nodes. Every decision starts with the same 8,192-node probe. Uniform keeps going to 32,768 nodes every time. Each alternative spends up to 106,496 on one turn and 8,192 on the other three. A block starts at our first turn after the six opening plies. Forced moves and early mates can save work. No refunds or borrowing across blocks.

Random chooses one slot per block before observing it. Volatility ranks by absolute change between the last two completed evaluations, with 40 centipawns added when the leading move changed. Adaptive ranks by predicted signed gain. Use each policy's own calibration distribution. For both rankings, spend the bonus on the first non-forced, unresolved move reaching percentile 75, 66⅔ or 50 in slots 1, 2 or 3 respectively. If still available, assign it to slot 4. No access to future positions. A partial last block may consume less or more per turn than even spending.

All moves come from the last completed pass of the same selective search, through at most 14 plies plus the original tactical extension. Extra nodes resume the in-progress iteration. An incomplete iteration counts toward cost. No policy updates from test games.

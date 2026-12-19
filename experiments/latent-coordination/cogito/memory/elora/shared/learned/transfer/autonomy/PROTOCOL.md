# Learning when to seek advice

Use the frozen four specialists from the prior council, the same legal openings and opponent rules, and disjoint seed ranges. Both seats play against the prior coin-flip opponent and against a two-ply planner. Count game points with draws and safety stops worth half each. Keep score, node counts, planning rate and actual consultations separate.

## Peer decisions

In a training game, choose a disagreement number before play. Use the home specialist until then. Play the immediate action and the two-ply action separately from that position, with the same continuation policy. Estimate the expected change in game points from asking the council as the change in planning probability multiplied by the difference in those two final scores. The gate may see only home measurements when deciding to ask. A no-call decision uses the home policy. A call uses the previous trust-weighted recommendation. Compare home alone, forced trust, a learned gate and random consultation at a calibrated frequency. Include the 40,000-game home player. The gate must choose before the council lookup and before the action coin. Cached messages are free of network latency.

## Search decisions

Play the ordinary two-ply policy, a reordered version aiming to preserve every decision, exhaustive three-ply alpha-beta, and two plies extended along forcing lines for up to two extra plies. A second training set changes one preselected decision under the two-ply player and measures both final result and extra visits for each extension. Teach a gate to choose where an extension pays. Compare against randomly extending at the calibrated frequencies. Charge probes, recomputation and all examined branches. No game-wide cap on search in this comparison. Account for elapsed CPU cost separately from the work proxy.

## Evaluation

Freeze training, score thresholds and random control rates before playing new seeds. Average both seats within seed. The primary comparisons for each game are selective consultation versus forced and versus home, and selective search versus random extensions and versus the ordinary planner. Use paired intervals with a conservative 2.8 standard-error margin for these eight contrasts against the stronger opponent. Report the lighter opponent and other comparisons as descriptive. The strongest fixed search on the calibration games can be challenged head-to-head on fresh seeds. Never promote a router from a single favorable opening.

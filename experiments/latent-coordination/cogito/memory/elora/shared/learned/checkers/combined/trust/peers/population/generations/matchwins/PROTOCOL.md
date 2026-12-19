# Win-based FARI retention

**Question.** Can ten generations of 1,000 independent checkers learners reach an 80% win rate against the original sampled FP16 proposer using the previous two-candidate rule? Report the previous taught champion as a separate, harder opponent. No all-moves search or expanded lookahead. The original two-move features, including their fixed capture forecast, stay the same.

## Learning

Keep the ten-rung training ladder. Each learner plays 192 games. Multiply the previous schedule by eight, with 96 initial self-play games, 32 further self-play games and 64 games on its rung. Train on private randomized decisions and freeze the heads before evaluating FARI rules. The original forecasting targets still train the neural heads. Use only completed game wins for retention.

Each of the 1,470 founder rule slots gets one challenger in the same situation. Every generation nominates all 1,000 learners using a shuffled rotation. Play 12,000 matched discovery pairs across both endpoint opponents. On each board, independently sample a slot for each situation, then randomize which arm receives the challenger with the other arm receiving the incumbent. Exclude self-teaching. Partners share the opening seed, player and opponent. Use one peer rule per situation alongside the private head in this screen. Count paired wins for a slot if at least one arm encountered its situation. A single game can contribute to several randomized comparisons. This estimates a noisy average advantage conditional on the situations encountered.

Promote to the draft only when there are at least ten differing win indicators and the net wins exceed the square root of that count. Play the complete draft against the complete incumbent on 8,000 fresh pairs, half against each endpoint. Adopt it only if its net wins exceed the square root of the total number of differing win indicators and neither opponent loses more than 20 net wins. Otherwise keep the incumbent. These are screening heuristics. They do not constitute significance tests. Reopen the winning FARI packet for the next generation.

## Evaluation plan

Recorded during training, before the evaluation panels. Count only wins in the numerator and include every stop in the denominator. Assess the generation 10 packet on all 1,000 recipients. Never choose a generation based on test scores. Use 18,000 games per condition on each opponent, nine games per color per learner, preserving assignment across policies. Seeds 1400001–1400018 are for the original opponent and 1410001–1410018 for the champion. Compare generation 1, generation 10, generation 10 without lessons, with the original founder packet, with the last draft and with a random set of replacements of the same size within each situation as that draft. Also evaluate the original trained population with its own specialist rules. Separately measure all ten selected populations against the same original opponent on shared diagnostic seeds 1420001–1420006.

Report Wilson intervals, paired differences and separate sensitivity intervals over recipients and seed batches. A lower 95% limit over 80% on the original opponent would be evidence of crossing the target in this benchmark. The champion results and exploratory comparisons are reported separately.

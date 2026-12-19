# Two specialists and a frozen exchange

This test uses the [previous checkers benchmark](../README.md) on Elora. The primary question is whether each learner gets better from the other player's packet. A second question is whether the taught players beat 55.74% and a rerun of that policy on matched games.

## Before meeting

Use two separate training invocations. Both colors in each self-play game are controlled by the same community. They have the same fixed 449-parameter FP16 move proposer, board features, two-candidate procedure and one-move fallback. A specializes in positions with at least 15 pieces and B in positions with 14 or fewer. Both play whole games. Outside their specialty they make only the direct capture check. The complementary split is deliberate. No prior 8B advice, other learner, or prior learned tables enter training.

A uses 56 disjoint batches starting at seed 210001 and B starts at 220001. A batch is 1,000 games. Use 24 batches of randomized choices within the specialty, fit a small neural head, then play 16 more self-play batches with the first head and 50% random exploration. Only randomized decisions supply training examples. Fit on those plus the initial experiences. Predict which move improves a combination of the material change over the next eight half-moves and the terminal outcome. This is a local signal as well as a long-horizon one.

Freeze the final heads. Use eight more self-play batches to convert model preferences to rules of depth at most five. With eight independent randomized validation batches, keep only supported rules that agree with the observed direction of the return difference. Write them as indexed FARI events before test play. Send no network parameters, game histories or board IDs. Use the teacher's packet only when outside the recipient's specialty. Freeze both networks and packets and run inference in a new process. Shuffled controls use the same rules and a seeded permutation of the actions. Abstention leaves the one-move fallback intact.

## Tests

Use seeds 240001 through 240010. Each of eight arms plays 10,000 games, all against the original stochastic proposer with the assisted side alternating. Compare A and B before and after receiving the other's validated rules, plus two shuffled controls, the earlier 55.74% policy and a reference that directly uses both networks. The latter bypasses communication and measures the cost of compressing knowledge. Preserve all outcomes including stops. Use paired win indicators for each direction, a two-direction mean paired by game, and controls for content. Outcomes across arms on a seed are related. Report the historical point comparison separately from matched evidence.

Measure warm games in 1,000-game batches with rotated arm order. Preserve the original eligibility and timing boundaries. The GPU scores the shared FP16 proposer. The CPU runs game logic, search, neural heads, rule selection and learning. Search features and the deliberately complementary training split may help these agents. An advantage over earlier work alone cannot demonstrate a teaching effect.

# Two checkers players teach each other through FARI

**Both players beat the previous 55.74% mark on Elora.** They shared 961 bytes of rules in total. Neither recipient changed its neural weights. Teaching improved play when the recipient lacked expertise in a phase of the game. It had little measurable effect when the recipient could already call the previous benchmark policy for that phase.

[Next experiment with 1,000 independent learners and discovered specialties](population/README.md)

[Initial design](PROTOCOL.md) · [Confirmation design](confirmation/PROTOCOL.md) · [How to rerun](METHODS.md) · [Decoded rules](lessons.json)

## Confirmation against the previous benchmark

We locked both players and their messages before testing. In the first test the average lead over the previous policy had a 95% interval that included zero. We kept those results separate and ran a [fixed confirmation](confirmation/results/scores.json) on 50,000 new matched games per player. Each played against the original 449-parameter FP16 opponent and alternated colors. All rates include stopped games in the denominator.

| Policy | Wins | Losses | Stops | Win rate | 95% interval | Median per 1,000 |
|---|---:|---:|---:|---:|---:|---:|
| Prior 55.74% policy | 27,635 | 10,127 | 12,238 | 55.27% | 54.83–55.71% | 280 ms |
| A after learning from B | 28,411 | 9,457 | 12,132 | **56.82%** | 56.39–57.26% | 298 ms |
| B after learning from A | 28,806 | 9,493 | 11,701 | **57.61%** | 57.18–58.05% | 297 ms |

A gained 776 wins over the matched control (+1.55 percentage points, paired 95% interval +1.01 to +2.10). B gained 1,171 wins (+2.34 points, +1.83 to +2.86). The primary comparison averaged the two gains within each matched game. The result was **+1.95 points** (95% interval +1.48 to +2.42). The sensitivity interval across 50 batches was +1.49 to +2.40.

## What each player taught

Both used the same frozen neural move proposer and legal move generator. Each trained a separate 272-parameter neural decision head by playing both sides of 40,000 games, then used 8,000 games to turn its preferences into rules and 8,000 to check them. The division of labor was deliberate. A specialized in boards with 15 or more pieces. B specialized in 14 or fewer. Outside their specialties, both started with a rule that switched moves only to prevent an immediate capture.

| Teacher → recipient | Randomized training decisions | Rules retained | FARI bytes | Recipient before → after | Paired gain |
|---|---:|---:|---:|---:|---:|
| [A → B](A/lesson.ftm) | 425,355 | 24 of 30 | 503 | 46.89% → 56.58% | +9.69 points |
| [B → A](B/lesson.ftm) | 335,350 | 20 of 24 | 458 | 52.00% → 56.47% | +4.47 points |

The packets describe conditions for keeping the direct capture check or taking the other move. One of A's rules favors a small projected material gain if it doesn't open the home row or leave the landing piece more exposed, provided the next response's exposure stays within the learned threshold. This rule covered 8,091 separate validation decisions. Its signal is the combined material and outcome reward. It is not a per-game win-rate estimate.

Only the corresponding FARI file crossed from teacher to recipient. The two players already shared a feature vocabulary, move generator, proposer weights, and rule interpreter. **961 bytes** measures the two indexed files, excluding those shared components. Neither board histories nor teacher weights were in the messages. For each recipient, a separate process supplied with its own head and a copy of the other player's packet reproduced the first 1,000 taught games byte for byte without loading the teacher.

## What the controls showed

In the [initial 10,000 games per condition](results/scores.json), the average improvement from receiving lessons was +7.08 points (paired 95% interval +6.24 to +7.92). B's gain was +8.47 to +10.91 points and A's was +3.38 to +5.56 points. A used B's rules to change 28,611 decisions. B changed 19,655. Randomly permuting the actions among each teacher's rules reduced the win rates to 49.99% and 20.34% respectively. That control can be actively harmful, so the no-message condition is the main measure of learning.

Directly running both neural heads by phase scored 57.19%. The previous control scored 55.57% on this panel. The taught players averaged a +0.96 point lead over it, with an interval of −0.10 to +2.01. This uncertainty prompted the separate confirmation above.

We also tested [better-equipped recipients](strong/results/scores.json) on the original panel. When the previous benchmark policy handled the unfamiliar phase, A went from 56.19% to 56.27% after receiving lessons and B went from 56.43% to 56.30%. The average change was −0.03 points (95% interval −0.71 to +0.66). The main benefit was filling a skill gap. These data do not establish that exchange improves two equally capable generalists.

## Scope and verification

This was a standalone experiment on Elora's RTX 3090, with CPU verification on the Mac. All 270,000 evaluation records across the three comparisons replayed legally, covering 35,483,724 half-moves. The comparisons reuse seeds within matched panels. They are not 270,000 independent starting positions. Another workload shared the GPU during portions of training and evaluation. Timing comparisons across panels are descriptive. The same game and opponent distribution was used throughout. No production service changed and no rented compute was used.

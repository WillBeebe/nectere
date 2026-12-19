# Test of outcome-based trust in checkers

## Before training

Use the previous 414 Qwen3-8B decisions in the [FARI history](../roll/answers.ftm) as frozen advice. Keep the previous FP16 small model, legal moves, matched proposals, color assignment, start offsets, early stops and seed convention from [repeated consultations](../repeated/repeated.go). Only one side receives assistance. All games begin at the normal opening. No games used to construct the adviser enter the training, pruning or final seed panels.

At every eligible turn in training, use an independent fair coin to choose between the two candidates. It uses a distinct random stream from the tiny policy and candidate generator. The primary fallback is the original one-ply rule. It changes the sampled move only to prevent a legal capture. When advice differs from that fallback we measure whether adopting it affects the chance of winning. Count the first observation of each context within a game so repeated situations in a single game never get multiple votes on the same rule. Train two additional sets of rules with the same interventions. One takes the small policy alone as fallback. The other tests the alternative to one-ply without consulting any 8B outputs.

Contexts group the two moves by the difference in immediate capture exposure, expected material exchange through the opponent reply and our response, and positional differences (progress, approaching promotion, leaving home). All of these features are available at decision time. Only the final game outcome supplies the training label. Wins count one and all other outcomes count zero. The two additional half-moves of features may have value on their own.

Use 64,000 training games (seeds 110001–110064) then 32,000 independent pruning games (120001–120032). For each context, require at least 120 trials of each action and higher win rate from switching to write a provisional FARI entry. Retain it only if the pruning split has at least 60 trials of each action, also favors switching, and the pooled win difference exceeds 1.5 pooled standard errors. This is a regularization choice. Only out-of-sample performance is evidence about the policy. Remove rejected entries from the active store and keep the input history intact. Use an empty table as full abstention if needed.

## Fixed comparison

Reopen the compact FARI store in a separate process. Use 10,000 fresh paired games per arm in batches of 1,000 (seeds 130001–130010). Rotate the order between batches. No fitting or pruning on the final panel. The primary arm is trust versus exact. Compare assisted wins divided by all games against the same-seed control and the historical 44.4% result. Report losses, stops, both colors, paired uncertainty and time. The rules-only benchmark previously scored 1,333 out of 3,000. A stronger score on a new panel alone cannot establish improvement over that policy.

- tiny uses the 449-parameter model alone.
- exact uses the original legal-reply check.
- raw takes any available advice and otherwise keeps the tiny move.
- draft uses the provisional trust table before pruning, with exact as fallback.
- trust uses only retained contexts to override exact with the 8B choice.
- solo uses the corresponding learned table to override tiny with the 8B choice.
- blind tests an outcome-based switch away from exact using all paired situations without the 8B.
- exchange takes the higher projected material exchange and breaks ties with exact.

These are simulations against the original stochastic policy. The final tests compare policy performance. They do not infer a causal effect for individual contexts from the repeated interventions in the same game.

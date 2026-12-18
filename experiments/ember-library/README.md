# A shared move policy for Ember

The [current checkpoint](results/library/current.json) holds the identity of a small checkers network. A new reader can use it immediately. For a playable offline copy, set `GAME` to [Fari checkers at 5d8c881](https://github.com/WillBeebe/fari/tree/5d8c881/games/checkers), then run these commands here.

```sh
bash compile.sh
node export.cjs results/library results/next
open build/Ember.html
```

Choose **New game** to switch lookahead on or off. Both modes use the same 5,249 parameters and Fari feature extractor. The default adds the original Ember reply score multiplied by four. Turning it off lets the learned scorer choose directly. The browser needs no model download or server. This is a separate experiment and leaves the released game unchanged.

**Open build/Lookahead.html** to step through held-out position 446. From the same board, with the same learned weights, the player without search moves f2–g3. That makes h4–f2 a compulsory jump for Ivory. With search, Red plays d2–e3 and leaves no immediate capture. These are all-move demonstrations from that board, distinct from the randomly sampled pair used to score the test. Fari evaluates legal hypothetical moves with local board changes and restores those cells. It never asks a human to make a move and take it back.

**Open build/Practice.html** for the experimental learner. It starts with the separate checkpoint trained on rejected alternatives. On each eligible turn it compares its pick with one discarded move, using a three-step material search on both. Compulsory jumps, promotion and chains count. The search ignores draw history and stops after three individual moves, even halfway through a chain. A non-tie updates a 48-feature logistic adjustment in [Fari](practice.fari). Each coefficient is clipped to ±0.15 and the total adjustment to ±0.4. Learning takes effect at **New game**. It stays in this tab until reload. Undo does not erase observations. The released Ember player remains unchanged.

[Practice checks](results/practice.json) verified 1,231 branch scores against independently enumerated moves in the game engine, preserved the live board, and froze the active weights throughout each round. Over 48 varied games, 1,328 updates changed play in 29 games compared with a fresh player on the same path. This tests whether learning changes decisions. It does not establish stronger play.

## What changed in full games

We played [128 seeded openings twice each](results/matches.json) against the original Ember per mode. Each side got both colors. Openings had ten random legal steps. Starting boards were excluded if present in the training, development or test data. Later play can revisit familiar boards.

| Player against original Ember | Wins | Draws | Losses | Score with half a point per draw |
|---|---:|---:|---:|---:|
| Learned scorer | 23 | 198 | 35 | 47.7% |
| Same scorer plus Ember's reply evaluation | 35 | 195 | 26 | 51.8% |

These games use the Fari players. Qwen only participates in the paired move test below. With so many draws and two games per opening, a nine-game margin is weak evidence for a strength advantage.

We also matched the identical trained policy against itself with lookahead on one side only. In the initial 128 color-swapped openings, search had 34 wins, 198 draws and 24 losses. On 1,024 further distinct openings, the search player had **235 wins, 1,636 draws and 177 losses**. That scores 51.42% with half credit for draws. Search did better across both colors in 180 openings, worse in 129 and tied in 715. Both use the same public information.

## Choosing between two moves

Each model rates 256 unseen pairs. A tie earns half a point. The fixed combination improved 8B substantially but lost to the Fari scorer. Calibration on development boards assigned zero weight to 8B. The playable game therefore uses no language model at all.

| Scoring method | Credit out of 256 |
|---|---:|
| Qwen3 8B | 121.5 |
| Original seven weights, no reply search | 123 |
| Shuffled training labels | 157 |
| Avoid offering a jump | 199 |
| Qwen plus the learned scorer, equal logit scales | 196 |
| Original Ember reply evaluation | 211.5 |
| Learned scorer | 215 |
| Learned scorer plus original reply evaluation | 216 |
| Four-turn teacher | 227 |

The learned scorer reached 178, 209, 213, 219 and 215 correct as the prefix grew from 64 to 512, 4,096, 16,384 and 32,768. More examples did not monotonically improve accuracy. The last checkpoint was chosen by development loss, before looking at this test. The paired tests in the report omit rows where either candidate tied.

Each game starts from the standard board and uses a mixture of random legal steps and Ember moves. One candidate position per game is sampled after 10–53 steps. We draw two different legal moves uniformly, removing pairs where the designated judge is indifferent. We exclude duplicates by rotating boards to the moving side. Games share a deterministic sampling stream and are simulated sequentially. Only the 32,768 accepted training pairs contribute updates.

The teacher compares material after four complete turns with alpha-beta search. It follows multi-jumps, values kings at 1.75 men and prioritizes terminal results. Development and test use a five-turn reference with the same rules and evaluation. Their data streams have separate seeds and are generated first to reserve boards. The resulting measure is agreement on selected, decisive move pairs. It is sensitive to horizon effects. It is neither an estimate of perfect play nor a measure of broad language ability.

[policy.fari](policy.fari) computes 32 normalized board values and 16 move and tactical features for each candidate. These include immediate exposure to capture. The two candidates share a 48 → 64 → 32 → 1 ReLU network. [train.py](train.py) fits pairwise cross-entropy with Adam and four passes over each growing prefix. The shuffled control repeats the fit with shuffled preferences. A single publisher promotes the candidate only when log loss improves on 96 development pairs. This explicitly rewards confidence calibration as well as correctness. The 16,384-example version failed the gate. Training continued internally. The 32,768-example version beat the 4,096-example version on loss despite three fewer correct development picks.

We ran [Qwen3 8B in 4-bit MLX format](https://huggingface.co/mlx-community/Qwen3-8B-4bit/tree/545dc4251c05440727734bcd94334791f6ab0192) once per board locally. It sees coordinates, two legal moves and brief instructions. The raw next-token logits for A and B were saved [here](results/qwen.jsonl). The fixed combination adds the Fari scores to those logits. The calibrated combination searches a nonnegative scale grid using only the development split. It can suppress either input. This is an external decision layer. No Qwen tensor changed.

## What did rejected moves teach?

[Training](branches.py) · [Comparison](results/branches.json) · [Selected checkpoint](results/next/current.json)

On 4,096 fresh games with at least three choices, we froze the original trained player and compared its chosen move to one rejected move per arm. One arm chooses a uniform alternative. The other takes the lowest reply evaluation, breaking ties by move order. They coincided 727 times. The four-turn teacher preferred the apparently weakest move in 214 cases. A tie contributes an old training example instead. Equal-update controls replay old examples. All candidates start at the same checkpoint. Four passes of small Adam updates mix equal numbers of study slots and replay slots. Validation uses 256 new pairs, with a separate test of 1,024 pairs. All new boards are disjoint from earlier panels and each other.

| Added experience | Correct without search | Test log loss | Correct with search |
|---|---:|---:|---:|
| None | 810 | 0.4360 | 820 |
| Only replay | 814 | 0.4356 | 822 |
| Random rejected moves | 818 | 0.4339 | 818 |
| Worst-looking rejected moves | 817 | 0.4313 | 821 |

Validation loss chose two passes over the worst-looking alternatives. Differences were small. Random rejections won by one on test accuracy without search. The browser experiment is separate and uses a cheaper three-step teacher.

## Does a larger language model teach a smaller one?

[Offline replay](results/transfer.json) of [paired Qwen3 runs](../latent-coordination/cogito/live/when/experts/adaptive/engine.py) uses 2,000 training questions across five known problem types. A writer records how often the direct answer beats an 88-token continuation and vice versa when they disagree. Five smoothed log odds become a shared policy. Each reader uses only its own two answers and the problem type at inference. This comparison assumes availability of the direct probe in addition to the continuation. It does not measure inference savings.

| Reader | Direct | Continued | 8B-trained policy | 14B-trained policy | Joint policy |
|---|---:|---:|---:|---:|---:|
| 8B · original wording | 379 | 401 | 421 | 407 | 416 |
| 8B · new wording | 401 | 402 | 415 | 403 | 404 |
| 14B · original wording | 409 | 419 | 415 | 435 | 430 |
| 14B · new wording | 422 | 411 | 406 | 422 | 412 |

Each row has 800 questions. Across both panels, 8B improved from 803 to 820 with the joint policy and reached 836 with its own. 14B likewise did best with its own policy. The two writers often prefer different strategies. The results argue for retaining separate policies and measuring transfer per reader. This retrospective test uses existing synthetic tasks and previously studied splits.

## Sharing and reproduction

The writer publishes little-endian float32 files under their SHA-256 digests. Readers check the schema, feature source digest, file length, hash and finite values. A local atomic manifest replacement selects a version. Earlier published files remain available for rollback. One game pins one snapshot. [inspect.cjs](inspect.cjs) replays the held-out paths, recomputes search labels and tests 1,024 separate game instances in one Node process. Each currently copies the parameters into private Fari arrays. [evaluate.py](evaluate.py) cross-checks the compiled scores against NumPy.

This pilot uses one writer and local files. It has no distributed multi-writer commit protocol, cross-machine cache test or FUSE deployment. The snapshots support inference. To resume Adam exactly, replay the deterministic training stream. At fleet scale, writers could submit independently verified observations tagged with a task, schema and version. A single publisher per task could consolidate them, retain specialized versions and update the manifest after a held-out check. Models of different shapes can use the same task scorer without merging unrelated internal tensors.

To repeat the experiment use Node, Go, Bash and Python 3.12 with NumPy 2.5.5. Set `GAME` as above and run `bash run.sh`. Optional `PY` selects the Python executable. It rebuilds in `build/` and reuses the saved Qwen values keyed to board and move order. To regenerate them instead, set `QWEN_DIR` to a local copy of the pinned revision with config, tokenizer, tokenizer config, weight index and safetensors. The original run used MLX 0.33.0 and mlx-lm 0.32.2. Numeric results may vary with platform and library versions. The saved test scores, learning curve and data hashes are in [report.json](results/report.json).

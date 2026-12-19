# Cogitamus · A lesson before the questions

**Four signed examples let a frozen 2,459-parameter listener apply a familiar kind of rule in a new setting.** It chose the correct route 1,152 times out of 1,152 on each of three runs. Silence gave 384. A fixed teaching rule and a symbolic decoder also got everything right. The experiment demonstrates temporary adaptation to useful information. It leaves the case for learned teaching open.

[Original design](DESIGN.md) · [Full results](results.json) · [Interaction experiment](interaction.json) · [Saved weights](models/) · [Reproduce both pilots](../verify.sh)

## What crossed the wire

Each world routes a pair of numbers to one of three destinations. Each input can change the route once as it increases. The original family combines those changes by addition modulo three. One teacher can see only the first input vary. The other sees only the second vary. They have seven observations each. Each 678-parameter selector learns to find the boundary between two adjacent labels. The programmed renderer copies the two actual observations on either side of its predicted boundary.

Here is the first recorded example from seed 109.

| Teacher | First example | Second example | What changed |
|---|---|---|---|
| A | (1, 0) → 0 | (2, 0) → 1 | The first coordinate crossed 2 |
| B | (0, 6) → 0 | (0, 7) → 1 | The second coordinate crossed 7 |

Neither teacher gets (3, 7). The listener receives four triples and chooses route 2 for that combination. Its only persistent knowledge is the model fitted before this test. Taking away the four examples returns performance to the silence baseline.

The [teacher and listener implementation](model.py) uses separate optimizers and shuffled private observations. Each selector trains on the 36 distinct single-axis patterns in its domain. The listener trains separately with both boundary and random examples, sometimes with individual teachers absent. Its shared encoder sees the signed distance from each example to the query and the observed categorical labels. It sums two learned representations and decodes three scores. The feature layout, pairing of examples and symmetry are supplied by the designer. This is a feed-forward context window. The examples remain available for every query.

[Replay](replay.py) pairs each student with selectors from two other runs. Two private [Fari v1 conversations](../wire/README.md) carry two signed teach frames each. The listener receives only the opened triples and presence bits. It gets no world IDs, message metadata or hidden rule variables. We verify the four triples before sampling a common panel of 16 distinct questions. The 49-point sweep covers the entire positive grid and includes that panel. The wire processed 3,456 frames across all seeds and conditions, including 864 in the aligned condition. The one-teacher and silence controls mask input after verification.

| What the listener received | Correct out of 1,152 per seed |
|---|---:|
| Nothing, or context cleared | 384 |
| Four examples from another world | 397 |
| A alone | 476–564 |
| B alone | 406–468 |
| Four random examples from the right world | 715–724 |
| Four examples selected by the trained teachers | 1,152 |
| Four examples selected by a fixed boundary finder | 1,152 |
| Known symbolic rule applied to the fixed examples | 1,152 |

Training spans 360 worlds. The six held-out threshold pairs with sum nine yield 72 worlds by varying the initial route and two changes. The listener had already encountered each component. Its teachers had seen the individual axis patterns. Every teacher pair chose exactly the fixed rule's examples on all 72 worlds. All three listeners passed 3,528/3,528 on the full grid. The three runs reuse the same questions. They measure sensitivity to training seeds, and do not multiply the number of independent environments.

## The limit of four lessons

In the [follow-up](INTERACTION.md), three worlds agree on every single-axis observation. They differ only when both conditions hold. Each one adds a different extra offset in that region. The four lessons are byte-identical across these alternatives at the token level. Even a perfect listener must choose the same answer for all three.

We introduced a third source. Once per world it answers a **fixed** question about (7,7) through a separate [signed say, which and clarify exchange](../probe/main.go). This one probe is guaranteed to cross both thresholds. The choice of question is programmed. There is no adaptive probing claim. The probe itself is excluded from all 48 scored queries per world.

A [new 963-parameter decoder](interaction.py) trains only on the training threshold pairs, across all interaction offsets. It sees the original listener's choices at the query and calibration point, the received calibration answer and distances to the two upper examples. The decoder and original models are frozen for evaluation. No weight update or optimizer state crosses episodes. The experiment has three runs, each with 216 worlds and 10,368 queries.

| Condition | Both conditions hold | Elsewhere | All inputs |
|---|---:|---:|---:|
| Original listener with four lessons | 600 / 1,800 | 8,568 / 8,568 | 88.43% |
| Additional decoder with one correct answer per world | 1,800 / 1,800 | 8,568 / 8,568 | 100% |
| Same decoder with another world's answer | 0 / 1,800 | 8,568 / 8,568 | 82.64% |
| Symbolic reconstruction with a correct answer | 1,800 / 1,800 | 8,568 / 8,568 | 100% |

All runs agreed. The wrong-answer control swaps the observed label after verification to measure causal dependence. It does not simulate an invalid signature. A wrong answer changed outcomes precisely where the extra information mattered. Because adding the probe also adds a decoder, compare the correct and substituted answers within the same decoder to isolate information use.

**Decision.** Keep the exact solver on this family. Next test whether a model can discover *which* joint example to request when the interaction varies and no universal probe exists. Charge it for asking, and include a fixed policy with the same information. This is the bridge to [Cogito's one-question task](../patch/README.md).

## Refit graph readers with Go and Fari

The three graph readers share the frozen seed-109 listener encoder. Each reader compressed 4,096 branch visits into 28 [cells](explorer_memory.json). Run the [native refit](../../../../internal/cogitamus/explore_refit_test.go) from the repository root.

```sh
CGO_ENABLED=0 go test -count=1 -v ./internal/cogitamus -run '^TestExplorerRefit$'
```

The fit uses only the counts and total reward for each pair of degree and known neighbors. It checks all 300 readout bytes against the embedded checkpoint, then compares each reader's choices with signed Fari replies on every ordered pair of cells, including ties. It separately rebuilds the [three shadow candidates and first-pass acceptance model](shadow_round2.json) without deploying them. Append `-args -explorer-out="$PWD/candidate.f32"` to save the three verified reader weights to a new file. The command refuses to replace an existing file.

This checks the saved observations. The [original study](train_explorers.py) also generates synthetic graphs and measures held-out coverage.

## Reproduce the original lesson pilots

Run `./verify.sh` from the parent folder with Go dependencies, Python 3.12 and uv packages cached. The script trains clean copies in a temporary directory, checks weight digests, runs the signed exchanges and diffs every result. It uses one CPU thread for training. [Training metadata](train.jsonl) and the per-run hashes in the result files pin the network states. Only local, synthetic data and temporary identities were used. No phone, network, API or commercial service was benchmarked.

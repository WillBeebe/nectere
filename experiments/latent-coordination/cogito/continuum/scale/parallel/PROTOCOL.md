# Parallel interpretation and graph search

**Exploratory, offline study.** [Initial design](PLAN.md), [measurements](results.json), [replay instructions](README.md). Use the same authorized catalog of six interchangeable kinds as the [previous study](../reconsider/PROTOCOL.md). No model receives speaker permissions, a live Memoria snapshot or the reference answer during inference. A client must separately authorize interchangeable-item search. No writes or live changes are part of this test.

## Multiple interpretations

1. Keep the previous 1,735-weight text gate frozen. Fit a contextual binary classifier and a conditional model that scores all mentioned items against declining. Give both the same [12,288 generated examples](../corpus/parallel.go), seed 97591, separate training vocabulary and no evaluation prompts. The [two models](../../../../../../cogitamus/reconsider/experts.go) receive the recognized words. Both can recover long names split across two words using conservative spelling and consonant matching. The curriculum and candidate recovery differ from the historical gate.
2. Compare each model, a majority of three and unanimous agreement. An empty prediction counts toward declining. Test that consulting the original gate only when the two new votes differ reproduces every full majority decision. The [Fari rule](../../../../../../cogitamus/parallel/policy.fari) settles one item or abstains before any graph reads. A failed proof never licenses a different item's search.
3. Use the historical 42 requests and 96 harder requests as diagnostics. Keep [96 new utterances](fresh.md) as a transfer panel. Score clean and synthetic recognized speech. Count intended targets, wrong items, declined positives, and searches selected on negatives. A correct graph proof for the wrong item is a task failure.

## Path competition

Keep the existing 145-weight ranker, the 16-hop bound, and the independent ordered-fact verifier. A request may have 24 candidates. Width is the number of different paths that may advance one edge each in the same round. Compare widths 1, 2, 4, 8, 12 and 24 at 32, 64, 128 and 192 total reads. Count missing edges and every issued read, including other reads made in the winning round. A tie goes to the highest pre-read priority and then original order. Fail on unsupported proofs, budget excess or divergence from the matched baseline.

Calibrate on 512 simulated wide journals across four seeds starting at 830157. At each budget choose the fewest total rounds among widths within one percentage point of the best verified fraction. Break ties by reads and width. Evaluate on 1,024 other journals using four seeds starting at 579231. All 24 roots remain eligible even at width one. Accuracy replay executes each wave in one worker and checks worker parity separately. A round is a dependency count, not a time unit.

For speech replay use 32 ordinary rooms per new prompt (seed 99731) and 32 wide rooms (seed 730115) shared across phrasings. Use the prior wide rooms (seed 642571) for historical controls. Count logical costs even on memoized identical scoring calls. Compare widths 1, 4, 24 and calibrated. Include an oracle supplied only the correct kind. Primary accuracy is the fraction of solvable positive requests with a complete verified route to the right kind. The repeated measurements on catalogs are correlated.

## System measurements

Measure Go CPU latency on an Apple M4 with six Go execution threads. Start with recognized requests, with model loading, speech processing, journal generation and indexing outside timing. Use independent scratch state on every call, with no result caching. Check each proof against the generator and every repeated output against the warm run. Record burst medians and the 95th percentile of burst durations. Allocation counts are cumulative allocated bytes per request, excluding prebuilt indexes, with the scratch pool warmed. They do not measure total resident memory.

The [timing harness](../parallel_time.go) covers individual model configurations across 96 prompts for 51 trials, graph-only lookup across 192 questions for 21 trials and 100 or 1,000 submissions from the original voice pool for 21 trials. Compare one versus six request workers, logical batching and concurrent reads. Repeat after optimizing normalization, proof storage and priority scoring. As a follow-up, the [load harness](../parallel_load.go) uses 10,000 distinct pairs of 96 new transcripts and 128 fresh wide rooms at seed 399817 for 21 trials. Use 192 total reads throughout timing. Each worker processes multiple independent requests. Record false replies to negatives separately. Check these machine-specific files alongside the deterministic replay.

```text
ad5ba4daea4c64673d8b7addb85eb592470266e1673b8e8af0f59605ebf39cb6  timing.json
528294e79e0911b846d08fa4ae295c28d71b70dd4c64a611f8a1733cc68340a8  before.json
517f2c7d8f182b1173c3f976a4ec34572e2fd2ed29226973ff3af23bfde28bc3  load.json
```

**Decision.** Keep all 24 candidates available, choose the number of in-flight reads to match the budget, and keep the language policies opt-in. The joint classifier beat majority voting on fresh speech. Full-width rounds exhausted small budgets without a single proof in the long-path test. Prioritize more independent requests on local memory. The effect of a remote mesh remains unmeasured.

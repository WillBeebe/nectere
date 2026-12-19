# Three small query models and 24 competing memory paths

**Keep 24 paths available. Choose how many to advance together according to the total read budget.** With a 192-read allowance, the graph search resolved all 822 solvable journals even at full width. With 64 reads, advancing all 24 at once resolved none. On independent synthetic speech the best single classifier also beat a three-way vote.

[Protocol](PROTOCOL.md) · [Deterministic results](results.json) · [Every vote](votes.json) · [Fresh speech panel](fresh.md) · [Burst timings](load.json) · [Go API](../../../../../../cogitamus/parallel)

## A 10,000-request burst on one Apple M4

Six Go workers served 10,000 different pairings of 96 recognized utterances and 128 simulated catalogs. The model saw each recognized string and an authorized list of six item kinds. Each kind had 24 paths. We recomputed the decision and search for every request, including repetitions of a transcript on different graphs. The burst contained 6,251 positive requests, of which 4,979 were solvable, and 3,749 negatives. The cap was 192 total edge reads per request.

| Query and search strategy | Median burst | p95 burst | Correct proofs / 4,979 | Wrong item | Replies on negatives | Allocated per request |
|---|---:|---:|---:|---:|---:|---:|
| Joint classifier, 24 paths batched | **49.81 ms** | 54.05 ms | **3,241** | 170 | **84** | 5,162 B |
| Conditional vote, one edge at a time | 57.66 ms | 65.06 ms | 2,745 | 170 | 245 | 12,080 B |
| Conditional vote, 24 paths batched | 59.63 ms | 65.51 ms | 2,745 | 170 | 245 | 12,623 B |
| All three classifiers concurrent, 24 paths with six inner workers | 79.45 ms | 86.05 ms | 2,745 | 170 | 245 | 17,656 B |

The fastest configuration processed roughly 201,000 requests per second at its median burst time, including declines. It produced about 65,100 correct positive answers per second. Its 773 coefficients score competing interpretations together. The same 145-weight ranker served every graph method. The reported rates cover tokenization of already recognized speech, classification, scheduling, graph reads and proof construction. Speech capture, transcription, remote transport, ground-truth scoring and initial indexing are excluded. These are bursts with a bounded worker pool. Repeated prompts and catalogs limit what the test says about real users.

The two conditional-vote rows isolate the search trade-off. Batching all paths cut sequential rounds from 278,668 to 25,134 and increased reads from 278,668 to 511,364. On local memory the additional work outweighed the fewer rounds. A remote store that accepts concurrent reads could behave differently.

## When to advance a path

The [lane scheduler](../../../../../../cogitamus/lookahead/lanes.go) keeps unfinished paths in contention. It chooses the best remaining paths by predicted chance of finishing a proof, allows each selected path one lookup and charges all started reads. The next round uses only information already read. When two paths finish in the same round, the pre-read ranking breaks the tie. The graph has authority only to return a supported location for the chosen item.

The following counts use the right item as input, independent of speech. Of 1,024 new wide journals, 822 had a proof. Width counts reads initiated per round. All widths have the same total allowance.

| Read limit | Width 1 | Width 2 | Width 4 | Width 8 | Width 12 | Width 24 | Calibrated width |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 | 317 | 282 | 223 | 37 | 0 | 0 | 1 |
| 64 | 578 | 559 | 515 | 417 | 291 | 0 | 1 |
| 128 | 792 | 787 | 784 | 770 | 762 | 550 | 1 |
| 192 | 822 | 822 | 822 | 822 | 822 | 822 | 24 |

These simulated chains require four to eight hops. With 64 reads, two complete waves of 24 leave only 16 reads for a third wave. Every path is still short of its fourth hop. At 192 reads there is room to finish all 24. [Calibration](widths.json) used 512 separate journals and chose the fewest rounds within one percentage point of the best proof rate. This criterion targets dependency rounds. Recheck it against wall time on the intended storage system.

## What the models understood

The two new Go classifiers trained on the same 12,288 generated examples with 33 different training item names. The contextual classifier independently scores a binary decision per candidate. The smaller joint classifier compares all mentioned items and declining together. Its features distinguish words before and after a competing item. Both models can recover a long name split into two recognized words. The curriculum, features and token recovery changed together relative to the old model.

On the fresh synthetic recordings, 52 of 96 transcripts were exact. Of 60 positive prompts, 36 mentioned competing items. The other 36 recordings required declining this kind of search.

| Classifier or rule | Right / 60 | Wrong item | Declined positives | Inappropriate searches / 36 |
|---|---:|---:|---:|---:|
| Prior gate, 1,735 weights | 30 | 4 | 26 | 9 |
| Contextual, 3,360 weights | 26 | 0 | 34 | 2 |
| Joint, 773 weights | **39** | 2 | 19 | 1 |
| Majority | 33 | 2 | 25 | 3 |
| Unanimous | 19 | 0 | 41 | 0 |

The [Fari decision](../../../../../../cogitamus/parallel/policy.fari) can leave the original gate idle on agreement, including agreement to decline. It skipped the third classifier on 74 of 96 fresh recordings and preserved every majority decision. On the earlier, easier 42 recordings, majority answered 40 correctly. With the original wide graphs at 192 reads that yielded 1,082/1,134 verified answers (95.4%). On the earlier harder recordings it reached 1,194/1,620 (73.7%). On fresh wide rooms it reached 829/1,510 (54.9%), compared with 989/1,510 (65.5%) for the joint classifier. Different panels have different wording and denominators. A proof can still concern the wrong object. Keep the classifiers offline and use the simpler one as the next baseline.

## What changed in the implementation

- Reuse scores while the observed path and effective remaining horizon are unchanged. If all active paths get a read, postpone scoring until there are competing proofs.
- Give each concurrent request its own Go scratch workspace, clear references before returning it to the pool and copy out the winning proof. Fast-path canonical ASCII names while preserving the existing normalization for other names.
- Across six workers, 1,000 submissions from the earlier 42 recordings with conditional voting and 24 batched paths went from [39.77 ms](before.json) to [9.46 ms](timing.json) and from 119,399 to 8,317 allocated bytes per request. Both returned the same 754 verified answers. Allocation metrics measure total bytes allocated during the timed section per submission. Pools, graph indexes and the model itself also use memory. The larger mixed burst has a different input distribution.

## Native replay

From the [scale directory](../), use a fresh output directory. No GPU, external service, Python runtime or billion-parameter checkpoint is required. The saved [two classifiers](experts.json) pair with the [original text gate](../reconsider/text.json) and [graph ranker](../../lookahead/future.json).

```sh
out=$(mktemp -d)
go run . -task parallel-paths -dir "$out"
go run . -task parallel-score -dir "$out"
cmp "$out/results.json" parallel/results.json
go test -count=1 -run TestParallelReplay .
GOMAXPROCS=6 go run . -task parallel-time -dir "$out"
GOMAXPROCS=6 go run . -task parallel-load -dir "$out"
```

From the Nectere root, `go test -race ./cogitamus/{parallel,lookahead,recall,reconsider}` checks concurrent use. The full cross-repository check is `./cogitamus/verify.sh --full`. The [shared API](../../../../../../cogitamus/parallel/panel.go) requires the caller to supply permitted kinds and explicit permission to look for any instance. This study did not change the live search or voice defaults.

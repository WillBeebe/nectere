# When should an inline Cogito keep looking?

**With 48 reads shared among eight searches, the readers found 215 of 256 held-out routes. Giving each reader six reads found 189.** The additional 26 successes cost 213 more reads and 59 more sequential rounds across 32 groups. With misleading evidence the advantage fell to one route.

This is a Go experiment in allocating inquiry work. It changes no live turn, authority, verification or model policy. The sibling Cogitos are deterministic search controllers using recorded Qwen3 8B rankings. They do not call a model.

[Initial protocol](protocol.md) · [Additional controls](follow-up.md) · [Main results](results.csv) · [Held-out results](holdout.csv) · [Go scheduler](inquiry/parent.go)

## What the parent controls

Each child must follow three links in a 4,096-card graph. It ranks clues with archived scores. Independent simulated shipping receipts provide noisy checks on the lanes of the intended cards. A matching lane is 49 times as likely as any particular mismatch under the generator. A mismatch reduces the score. A missing receipt contributes nothing.

1. Reserve three one-read rounds for every child before admitting the group.
2. Give a child up to three more single reads while an unopened prefix could still tie or beat its best complete route.
3. If that remains true, resume its own search with up to three reads in each of three more rounds. Keep its completed routes and unfinished prefixes. Stop when the budget, deadline or competitive alternatives run out.

The [parent](inquiry/parent.go) reserves a whole round before opening records. It rotates the starting child and gives each sibling a first slot before allocating second slots. Only the parent grants reads. A child can spend at most 15 reads in nine rounds, even with a larger parent budget. This bounds record access. It does not bound elapsed time in an external service.

The [reader](search.go) keeps the top 24 continuations per expanded prefix. Unobserved penalties and future log probabilities cannot improve a prefix's score, so its current score is an optimistic bound. A winner can be safe among retained alternatives and still be wrong. Only the independent scorer knows the target route. It requires all three addresses in order.

## Results under the same ceiling

The primary comparison used reworded clues and 16 new draws of receipts and sibling groupings on the original 64 roots in both directions. In each draw, four root pairs form one parent. These are 2,048 attempts on 128 repeated questions. Each group has at most 48 reads and nine rounds. Equal shares therefore stop at six reads, before widening is possible.

| Policy | Exact routes | All eight correct | Reads | Parent rounds | Children widened |
|---|---:|---:|---:|---:|---:|
| Initial proposal | 992 | 2 | 6,144 | 768 | 0 |
| Bounded local retries | 1,480 | 23 | 8,839 | 1,503 | 0 |
| Equal shares | 1,480 | 23 | 8,839 | 1,503 | 0 |
| Shared budget | **1,713** | **83** | 10,314 | 1,842 | 442 |
| Ignore stopping evidence | 1,480 | 23 | 12,288 | 1,536 | 0 |
| Rotate the shared grants | 1,238 | 3 | 10,314 | 1,842 | 442 |

Sharing recovered 233 routes and lost none versus equal shares on these reworded clues. The shared reader used 16.7% more actual reads and 22.6% more parent rounds. With the original wording it gained 154 and lost six, moving from 978 to 1,126 exact routes.

**Where the work went mattered.** After seeing the first results we reassigned each shared reader's entire sequence of grants to the next root in the same direction. Each recipient ranked its own evidence. This kept reads, parent rounds and child rounds identical. Accuracy fell from 83.6% to 60.4%. This retrospective check uses a schedule supplied by the treatment and is not a deployable alternative.

## New target paths

We froze the controller before selecting 128 additional root pairs. Their 640 target cards exclude all targets from the earlier five panels. This changes the routes but retains the graph, vocabulary and recorded scores. The [holdout](holdout.csv) uses one new observation draw. These rows use reworded clues with correctly associated, noisy receipts.

| Parent read cap | Equal exact / 256 | Shared exact / 256 | Shared reads | Shared parent rounds | All eight correct / 32 |
|---:|---:|---:|---:|---:|---:|
| 32 | 143 | 168 | 1,014 | 183 | 2 |
| 48 | 189 | 215 | 1,295 | 249 | 6 |
| 64 | 203 | 216 | 1,345 | 255 | 6 |
| 120 | 216 | 216 | 1,348 | 256 | 6 |

With 48 reads the shared reader recovered 26 routes and lost none. Equal shares used 1,082 reads and 190 parent rounds. The rotated control recovered 152 routes at exactly the shared cost. With original clues, equal and shared scored 114 and 132. At 64 reads, imposing a six-round deadline dropped the reworded shared result from 216 to 189. A larger read budget cannot buy another sequential step after the deadline.

## Where sharing failed

- **Misdirected checks.** Shifting receipts to an unrelated root at 48 reads changed the primary comparison from 1,023 to 1,021 exact routes. At 64 reads it changed 1,025 to 1,004 despite reducing unresolved decisions from 955 to 610. On the holdout at 48 reads, equal and shared scored 128 and 129.
- **Missing checks.** On the original archived reworded panel with no receipts, both policies found 65 of 128 routes at 48 reads. More inquiry needs useful information.
- **The earlier 80.9% saving.** The [published comparison](https://github.com/WillBeebe/memoria/blob/9e3f37e7c65404e649cb95715be3ed46c4cfa02c/beam/conditional/README.md) used a restart. Both restart and width twelve found 108/128, using 881 and 4,608 reads. On those same archived reworded clues, resuming under 64 parent reads found 107/128 with 664 reads. Summed child rounds fell from 668 to 597 at the cost of one correct route. These are different policies.

**Keep this experimental.** Test trusted signals and elapsed deadlines on real Nectere tasks before considering a live change. A search round represents concurrent record opens followed by a barrier. It is neither a model reasoning pass nor a latency measurement. Reads exclude ranking, storage, CPU and network overhead. No result validates changing the live two-pass deliberation limit.

## Reproduce offline

From the Nectere root with Go 1.26 or newer, run the following. The Go replay, data generator and tests use only the standard library and local packages.

```sh
go test -race -count=1 ./experiments/inline-inquiry/...
go vet ./experiments/inline-inquiry/...
go run ./experiments/inline-inquiry | cmp - experiments/inline-inquiry/results.csv
go run ./experiments/inline-inquiry -holdout | cmp - experiments/inline-inquiry/holdout.csv
```

The suite checks all 30 [archived controls](testdata/conditional.csv), all 250 main and 100 holdout rows, disjoint targets, admission, round grants, receipt timing, ties and the matched-cost control. The CSV records total reads, parent rounds, summed child rounds and paired changes. The shared reference always has the nine-round ceiling. An unresolved winner counts toward exact accuracy only when its route is correct.

To rebuild the [integer score table](internal/panel/scores_gen.go), use a local checkout of [Memoria at 9e3f37e7](https://github.com/WillBeebe/memoria/tree/9e3f37e7c65404e649cb95715be3ed46c4cfa02c). From `experiments/inline-inquiry/internal/panel` run `go run generate.go /path/to/memoria`. The generator verifies the four input digests, 96 field prompts and all four direction decisions. It reads the historical vocabulary as data. No JavaScript runtime, credentials, weights or inference service are required.

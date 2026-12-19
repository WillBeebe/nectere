# Can Cogitamus learn to plan unfamiliar work?

**The draft was fast. The corrections did not reliably transfer.** A local graph student scored **27.10%** against 32 fresh, independently authored coordinator plans. Its warm p95 was **0.596 ms**. The complete signed swarm initialization took **211.39 ms** at p95. The [locked target](PROTOCOL.md) required at least 75% structural agreement and warm p95 below 100 ms. This candidate stays in the lab.

[Explore every graph offline](graph-lab.html) · [Original requests and references](holdout.json) · [Forecasts and scores](evidence/results.json) · [Blind judgments](evidence/review.json) · [Reproduce](#reproduce)

## The primary test

| Planner | Role F1 | Direct edge F1 | Mean | Exact |
| --- | ---: | ---: | ---: | ---: |
| Prior from training graphs, fixed across requests | 43.72% | 5.38% | 24.55% | 0/32 |
| Release planner with empty local history | 42.50% | 9.00% | 25.75% | 0/32 |
| Student using only 64 demonstrations | 45.78% | 13.89% | 29.84% | 0/32 |
| **Student with 44 additional corrected drafts** | **46.27%** | **7.93%** | **27.10%** | **0/32** |
| [Second independent coordinator](evidence/independent.json) | 76.23% | 43.65% | 59.94% | 4/32 |

Role and edge F1 each pool matches across all requests, with a penalty for extra and missing work. The [scorer](scoring/scoring.go) matches equal roles one to one, using word overlap in the purpose to break ties without looking at edges. It then counts direct dependencies between the paired tasks. A different decomposition can still be useful. Agreement between two independent plans gives a sense of the variability of this metric. It sets no upper bound.

The full student closed **1.82% of the release planner’s gap to 100%**. Its 95% bootstrap interval for the pooled score was 21.67–32.61%. The paired change from the release was +1.35 percentage points (−3.78 to +6.08). Adding corrections to the demonstrations changed the score by −2.73 points (−7.91 to +2.51). The intervals use 5,000 resamples of requests. Both differences are compatible with zero. These are synthetic cases from a single author. The intervals cannot capture all variation between authors or future users.

One separate coordinator reviewed anonymized pairs in balanced random order. It preferred the student 8 times and the release 13 times, with 11 ties. Nine pairs were identical. The reviewer credited 17 of 119 reference assignments to the student and 18 to the release under a small-edits standard. This subjective check includes the acceptance criteria. Wording may reveal authorship. No workers executed the tasks.

### Where the student missed

Request 2 asked why an archive merged two speakers with the same name, then split a third across recordings. The reference traced the identity bug and existing links, proposed a repair and checked it. The student offered design, explanation and synthesis. All three roles missed. The full text is available in [the inspector](graph-lab.html).

Across the panel, the student matched 59 of 119 reference roles from 136 predictions. It proposed 25 scoping tasks and one repair, against 10 and 6 in the reference. **Just 15 of 95 direct links had both endpoints represented under the fixed alignment**, even allowing tasks to be reordered. It recovered 9 and proposed 132 links. It missed every reference link on 25 requests. An edge-only adjustment would leave most of the problem intact.

Every training goal was shorter than every test goal, counting consecutive letters and digits as words (12–33 versus 43–65). All 136 student purposes and 114 of 121 release purposes clipped the quoted request to fit the assignment field. The host retains the complete request. All goals were distinct after normalization. Maximum training-to-test word-set Jaccard similarity was approximately 0.172. This checks text reuse, without guaranteeing that every underlying concept is novel.

## What the model learned

The [Go student](../../../../../internal/cogitamus/freeform/model.go) takes the release draft and features of the new request. Kernel ridge regression and similarity-weighted examples predict the incidence of each role occurrence and each directed role pair. A [Fari policy](../../../../../internal/cogitamus/freeform/policy/transfer.fari) controls how much evidence to take from the release graph, routes reserved requests and checks dependency order. The decoder ranks connected structures and tries up to two role or link edits. It can retain the original draft. A closed set of read-only assignment templates binds the current subject and constraints.

The fit learns structure from final teacher plans. It uses hand-authored intent features and phrasing. It does not learn to write free-form briefs, train on the edit sequence, or update the live planner. There is no remote model call at inference. Replaying the [64 demonstrations](training/school.json) and [44 corrections](training/corrections.json) rebuilds the fitted coefficients locally.

The correction author saw requests and actual release drafts reconstructed by [preparation](preparation/main.go) from two earlier panels. A separate author wrote the 32 test goals and full reference plans without seeing those examples, model outputs or source. The [protocol](PROTOCOL.md) preceded training. Commit `31d0ac8` froze the planner, scorer, source hash of the unopened panel, timing harness and review assignment before scoring. No held-out outcome selected a model. The original [36 development references](evidence/development.json) remained outside the fit. An earlier development candidate overwrote strong drafts. Combining the release forecast with the new one and allowing graph edits brought the development score to 65.13%, versus 64.51% for the release.

## Two exploratory checks

- **Do nearby corrections help?** On the [44 earlier requests](evidence/families.json), the demonstrations alone scored 44.56%. Including corrections from other families scored 47.74%. Holding out only the request itself scored 61.67%. The latter gain was 13.93 points (paired interval +6.08 to +22.14). Design improved from 40.12% to 80.46%, while comparison fell from 65.21% to 58.92%. Each fit excluded its target. The folds overlap and differ in size, and the unrelated group mixes several subjects. This development check cannot establish broad transfer.
- **Does shorter wording help?** A separate coordinator saw only the requests and [shortened them](evidence/short.json), retaining all constraint fields. On those same 32 requests, the unchanged student scored [30.96%](evidence/sensitivity.json) against the original references. The change was +3.86 points (−1.57 to +9.66). Paraphrasing also changes which facts stand out and can omit context. These are additional views of the same requests.

A useful next experiment would predict the requested deliverable, supporting evidence and acceptance check for each task before choosing roles and links. Collect short and long variants across families and reserve whole families plus independent authors for the next test. Score usable assignments alongside graph agreement.

## Latency on one Apple silicon Mac

| Path | Calls | Median | p95 |
| --- | ---: | ---: | ---: |
| [In-process Go](evidence/local.json) | 640 | 0.508 ms | 0.596 ms |
| [Signed initialization](evidence/signed.json) | 96 | 115.31 ms | 211.39 ms |

Fitting took 25.06 ms in a fresh process. Its first call took 0.57 ms. Local timing covers goal and limits to task IDs, purposes, acceptance and dependencies. The 20 shuffled passes exclude fitting, storage and scoring. The [signed harness](../../../../../internal/mcp/cogitamus_freeform_test.go) substitutes the fitted planner at build time in a disposable daemon. It bypasses live lesson lookup. It times authentication, `nex_swarm_init`, graph signing, readiness and response decoding over loopback. Three shuffled passes yielded **31/96 under 100 ms**. Every graph matched its forecast and every proof verified after the timer stopped. Both measurements exclude process startup, worker execution and UI paint. Percentiles use nearest rank. Machine load and storage latency can vary.

## Reproduce

From the repository root, run the following commands. Use a new output directory for a fresh run. Tests replay the locked plans, compare the scores and room pins, and check the measured sample counts and percentiles. The signed run starts a temporary daemon and needs loopback and local socket access.

```sh
export CGO_ENABLED=0
lab=experiments/latent-coordination/cogito/lessons/freeform
go test -count=1 ./internal/cogitamus/... ./"$lab"/...
out=$(mktemp -d /tmp/cogitamus-freeform.XXXXXXXX)
(
  cd "$lab"
  go run . -dev -out "$out"
  go run . -time -out "$out"
  go run . -out "$out" -blind "$out/reading"
  go run ./preparation ../corrections/challenge.json ../corrections/blind.json > "$out/initial.json"
)
cmp "$lab/evidence/results.json" "$out/results.json"
TMPDIR=/tmp FREEFORM_FORECAST="$out/results.json" FREEFORM_SIGNED="$out/signed.json" \
  go test -count=1 -timeout 6m -run '^TestFreeformSignedLatency$' -v ./internal/mcp
```

To regenerate the development diagnostic, unblind the supplied judgments and render the report with the recorded timings, run these commands from the root. The HTML is self-contained and works offline. The coordinator fixtures are fixed inputs to the replay.

```sh
cd experiments/latent-coordination/cogito/lessons/freeform
CGO_ENABLED=0 go run ./families
CGO_ENABLED=0 go run . -out evidence -report
```

The [Memoria rooms](evidence/rooms/) hold only observed comparisons. Each prompt contributes 12 events. Outcomes 0, 1 and 2 mean under, equal and over the reference count. For B = 0, A groups scope/survey/measure/diagnose, design/repair/validate, and compare/explain/synthesize. For B = 1, A = 0 counts tasks and A = 1 counts links. The development and held-out room digests are pinned in their respective result files. The fitted model never reads either room.

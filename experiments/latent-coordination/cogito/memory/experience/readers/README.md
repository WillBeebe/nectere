# Conditional graph readers in 100 coding swarms

**The new reader used one third fewer signed calls. Both groups retried repairs 19 times.** On 45 repairs both groups completed, the new swarms finished 1.04 seconds sooner on average. The paired 95% interval runs from 2.62 seconds slower to 4.73 seconds faster. Keep the advice experimental. The evidence supports a cheaper vote count, with no reliable end-to-end improvement yet.

[Protocol](PROTOCOL.md) · [Paired report](report.json) · [Assignments](rows.json) · [Stage measurements](details.json) · [Extra tests](secondary.json) · [Replay](RUN.md)

## What ran

Fifty Go functions from 44 source files had two seeded edits each. Each task ran in two real local Nectere swarms with separate workspaces, identical model settings, independent inspection and test-design workers, a coder and a witness. A four-swarm pilot was excluded. Workers submitted Go declarations as artifacts. The tests ran under a restricted judge. There were no repository writes by the workers. The corpus was previously published and the work was at function scale.

The coordinator used [resident graph readers](../../../../../../internal/cogitamus/explore.go) and [the Fari voting rule](../../../../../../cogitamus/parallel/policy.fari) on a [graph of code sites](frontier/frontier.go) before assigning the repair. Each swarm had three tasks. Graph width counts review candidates inside those tasks. The readers see degree and overlap features. The coordinator maps the result to concrete checks. This measures guidance before a claim. It does not measure automatic production routing, switching models mid-task or cross-swarm learning.

Both upstream artifacts had to pass review before the repair could start. In all 100 roots the audit found the two pinned outputs, expected purpose, coder claim and subsequent report. All 400 plan and handoff checks passed. All 750 signed replies had distinct frame IDs and all 100 decisions replayed. This establishes delivery. The coder could still ignore a hint.

## Paired outcomes

| Measure | Original | Conditional |
|---|---:|---:|
| Assigned and exposed | 50 | 50 |
| Accepted | 46 | 47 |
| Accepted without any retry | 30 | 35 |
| Swarms with any retry | 20 | 15 |
| All additional rounds | 26 | 21 |
| Inspection and test-design retries | 7 | 2 |
| Repair retries | 19 | 19 |
| First patch passing original tests | 44 | 44 |
| First patch passing extended tests | 43 | 42 |
| Accepted and passing extended tests | 45 | 45 |
| Mean seconds with 300 s charged per failure | 89.96 | 86.47 |
| Mean seconds on 45 matched completions | 70.61 | 69.57 |
| Mean seconds after repair claim on those pairs | 32.20 | 31.56 |
| Signed reader calls | 450 | 300 |
| Median time for the whole local reader call sequence | 2.55 ms | 1.98 ms |
| Reported language model calls | 342 | 339 |

The primary charged time fell 3.88%. The paired 95% interval for time saved spans −8.29 to +15.65 seconds. In matched completions the new arm was faster on 23 of 45 pairs. The three pairs with different completion statuses all received identical selected checks. A single additional completion changes the charged mean substantially. All seven noncompletions reached the three-attempt repair limit.

Overall rework was 19.2% lower, entirely from earlier tasks that the reader could not influence. The exact paired test for any rework gave p = 0.125. For repair retries alone the observed difference was zero, with a paired 95% interval of −0.12 to +0.12 rounds per assignment. The [analysis](analyze/README.md) uses 10,000 paired bootstrap draws. The ten waves shared service capacity, which can correlate timings.

| Consecutive pairs | Accepted old / new | Extra rounds old / new | Charged seconds old / new |
|---|---:|---:|---:|
| 1–10 | 10 / 10 | 2 / 0 | 66.59 / 63.31 |
| 11–20 | 10 / 10 | 7 / 4 | 73.81 / 70.91 |
| 21–30 | 8 / 9 | 6 / 7 | 119.77 / 109.30 |
| 31–40 | 9 / 10 | 5 / 2 | 86.39 / 64.07 |
| 41–50 | 9 / 8 | 6 / 8 | 103.22 / 124.75 |

All 100 usage reports were available with no partial flags. Old and new recorded 28,670,900 and 28,335,707 input-plus-output tokens, including 26,527,757 and 26,328,048 cached input tokens. The token totals include cache hits and do not estimate cost. The new panel stopped after the first two votes in all 150 rounds. A [separate regression test](../../../../../../internal/cogitamus/review_receipt_test.go) exercises the third vote on disagreement.

## Where the reader changed the work

The six-site control produced identical priorities on all 25 pairs. On the 12-site graphs the original arm could consider eight candidates and the new arm all twelve. Priorities changed on 17 pairs. Among the 16 such pairs both arms completed, post-claim time fell from 29.92 to 26.33 seconds and retries fell from three to one. The interval for time saved spans −0.35 to +8.62 seconds. On 29 matched completions with unchanged priorities, post-claim time rose from 33.46 to 34.45 seconds and retries rose from seven to nine. These are exploratory groups selected by task and completion. Upstream notes were generated independently even when priorities matched.

An [offline comparison with the seeded edits](localization/README.md) found 40 of 99 changed lines among the new priorities and 36 among the old ones. Equal-budget random selections would reach about 28 lines in either arm. The full candidate lists covered just 64 lines. A check can point to a relevant line without identifying its defect.

## What caught defects

All 138 submitted patches were rechecked unchanged using the [extended panel](../adaptive/probes/README.md) after settlement. Workers could receive original test diagnostics on retries. They never received extended results. Of the 45 accepted repairs in each group that passed both suites, 43 were on the same tasks. Each group had two successes the other missed. Both accepted heading parsers missed the expected handling of leading whitespace in case 21, where the brief is ambiguous. One accepted conditional patch put the continuation on the wrong line after a terminal quote in case 49. An earlier rejected patch in case 29 differed on escaping backspace and passed after revision. Primary results remain unchanged.

Of 45 rejected patch submissions, 28 passed the original tests but drew witness dissent, 11 failed tests alone and six failed both checks. These include the final submission on abandoned tasks. A disagreement is not proof of a defect. For example, the final original-arm patch in case 44 passed both suites. Its witness flagged prose containing a recognized field without a colon. A separate targeted check reproduced this objection in the sandbox. The reference passed and this submission failed. This example was chosen after seeing the dissent and is excluded from the metrics.

```go
func TestReportedMissingColon(t *testing.T) {
	if _, found, err := extractJSONSpecFromText("Run {\"argv\"}"); !found || err == nil {
		t.Fatal("missing recognized-field error")
	}
}
```

## Next experiment

Use fresh repository repairs. Freeze identical upstream notes for each pair and randomize only the selected checks. Compare a wider candidate generator against the current one at a fixed budget of three checks. Include a uniform-selection control and keep a separate set of tests hidden through all retries. Measure accepted repairs passing those tests, post-claim time and repair retries. Keep the cheaper voting policy fixed to isolate how the candidate list affects outcomes.

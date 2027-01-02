# Receipt routing pilot

See [the production study](research.md) for the later comparison, telemetry and recovery counterexample.
This read-only Go replay tests where to ask an extra question. See [the design](../../docs/decision-dag.md) for proposed live behavior. The executable scores historical final actions. It never reconstructs pass one, dispatches, or simulates downstream progress.

Run from the Nectere root with a local turnloop database. Use a consistent backup for longitudinal comparisons. The historical source contains private runtime data and is excluded. Sequence numbers apply only to the source store. The outputs here are aggregates.

```sh
go test -mod=readonly ./experiments/decisiondag
go run -mod=readonly ./experiments/decisiondag -last 1017 "$DB"
go run -mod=readonly ./experiments/decisiondag -first 1018 -last 1034 "$DB"
go run -mod=readonly ./experiments/decisiondag -last 1034 "$DB"
```

## Protocol

Filter to cogitamus-deliberative/v1. Include decisions with no actions in depth counts. Validate recorded outbox actions with the Nectere contract. Use snapshot observation time as the cutoff. For each action, look up the latest matching outbox update strictly before that time within the selected window. Ignore updates at or before their own observation. Assume comparable host clocks. Match swarm, plan, workforce revision, action kind, subject, parameters and authority mode. Group targets can resolve to different workers. A prior rejection within 30 seconds for pin_protected suggests checking eligibility. An unknown_result suggests checking what happened. Success, stale or other reasons do not trigger either route. A route is a question only.

Compare this rule gated on recorded depth two against the same rule available at either depth. The relaxed control drops plan and workforce matching. Count how often a flagged action actually applied and classify the remaining receipts. The router sees only earlier results. The rule was chosen after inspecting the first five roots, so this is exploratory. The later root appeared during development and was included in the first execution. It is a separate descriptive slice, not a blind test.

| Window | Roots | Decisions | Actions | Gated flags / checks | Independent flags / checks | Relaxed flags |
|---|---:|---:|---:|---:|---:|---:|
| [Initial](discovery.json) | 5 | 178 | 160 | 14 / 53 | 29 / 160 | 67 |
| [Later](followup.json) | 1 | 17 | 20 | 5 / 6 | 7 / 20 | 14 |
| [Both](results.json) | 6 | 195 | 180 | 19 / 59 | 36 / 180 | 81 |

The broader gate added 17 flags in 121 extra lookups. All 17 had unknown_result. At 32.2% versus 20.0% flags per lookup, the gated approach was more efficient. Neither arm flagged an applied action. All 136 taper actions were rejected or stale and all 44 other actions applied. Action kind alone separates those labels in this sample. No inference about successful tapering, live latency, saved calls or verified progress follows. The recovery counterexample in main_test.go makes the danger of vetoing a previously rejected intent executable. Other controls cover revision, plan, swarm, intent, stale time, future receipt and reset after success.

Source checkout ba28802a with existing local edits, Go 1.27.4. No external model calls. Keep results out of training.

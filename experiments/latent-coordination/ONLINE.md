# Does a learned suggestion improve a Nectere handoff?

Proposed experiments only. No flag, handler, schedule, live trial or rollout is installed by this plan. Start with **one question before work begins**. A model that guesses the next frame may still ask an unhelpful question. Measure whether the answer helps a worker produce a correct result.

## Three independent comparisons

Use fresh, disposable swarms on a dedicated study runner. Give each one a single scored task, a worker, an independent verifier and a sealed behavioral test. Use unique fixtures with solutions withheld from the worker and model. Pin the worker, verifier, instructions, task limits, quota policy and test version across arms. Keep reviewers blind to arm and suggestion.

| Proposed ID and flag | Control | Treatment | What would explain a gain? |
|---|---|---|---|
| `lc-question-v1` / `lc_question` | Ask about the first unresolved field in a fixed order. | Rank the unresolved fields using the speaker and ask about the top one. | The question covers the field that changes the correct implementation more often. |
| `lc-warning-v1` / `lc_warning` | A logistic model on task tier, role and prior workload picks when to show a fixed preflight checklist. | A small model of the event history picks when to show the identical checklist. | More potential repairs caught at the same alert budget. |
| `lc-example-v1` / `lc_example` | Retrieve one prior repair by lexical overlap with the task brief. | Retrieve one by similarity of pre-work representations. | More relevant fixes transfer across unrelated projects. |

**Question.** The four-field exercise has an exact solution when there is one mismatch. Keep that solver as a positive control. Extend the task to two plausible mismatches with only one question allowed. For example, the worker sees competing timeout units and output formats. The task may concern time accounting or serialization. Vary which distinction matters, balance the slot order and hold out combinations of task family and slot. The speaker needs a task cue and training on this extension before this trial. Compare offline against a simple cue-to-slot rule and use the stronger control if it beats fixed order on validation. If an exact rule solves the extension, keep the rule.

The enrolled owner sends a literal `say`. Allow one [Fari `which` and `clarify` pair](../../docs/fari.md#ask-for-clarification) before work. The owner looks up the literal answer. Construct IDs, field values and references in code. Check the cited turn, field and answer against the fixture. Keep unresolved differences explicit. A `refer` cannot accept work, override dissent or authorize an action.

**Warning.** Freeze both thresholds at a 20% alert rate on validation. Score actual alert rates and each extra check. If rates differ by more than 3 percentage points, report a policy comparison and withhold the equal-budget claim. No warning goes to the verifier. No quota, model, witness or review rule changes.

**Example.** Use the same approved archive, permissions, one-example limit and 128-token cap in each arm. Exclude the target project, fixture lineage, later records, copied text and identifiers. Expose only a sanitized repair note. Independently label relevance before viewing outcomes. Include a shuffled-neighbor control in replay to detect gains from generic advice.

## Gates before exposure

1. **Replay.** Split by time and hold out entire projects and swarm families. Freeze normalizers, candidate archive, thresholds and checkpoints on earlier data. Infer from an actual pre-work snapshot. Terminal trial fields can include reassignment and retries. For warning precision, use independently recorded rework and compare against the simple control. For questions and retrieval, score useful field and relevant top result respectively. Shuffle event order and rename actors as separate sensitivity checks.
2. **Shadow.** On 100 new cases per comparison, record both suggestions privately and expose neither. Require at least 98 matched outcomes, zero permission or reference failures and a positive lower bound on the paired 95% bootstrap interval for improvement in the relevant score. Resample independent fixture families. If evidence is sparse or a baseline wins, keep the candidate offline.
3. **A/A.** On 100 more cases run the control on both randomly assigned arms. Confirm persisted assignment, exact payload parity for identical inputs, one terminal outcome per completed unit, restart stickiness, harmless fallback and the kill switch. Resolve mismatches before fresh enrollment. Exclude all pilot cases from confirmation.

## Nectere implementation contract

Use the [experiment registry](../../docs/experiments.md) on an isolated runner. This example would create a draft once the first comparison is ready. The command upserts, so use a fresh ID.

```sh
dag-ctl exp create --id lc-question-v1 --flag lc_question \
  --state draft --pct 50 --layer latent_coordination --layer-mode exclusive \
  --bucket-start 0 --bucket-end 100 --primary-metric gen1_accept_rate \
  --require-approval=true
dag-ctl exp status lc-question-v1 --json
dag-ctl exp evaluate --id lc-question-v1 --json
```

The [claim tracker](../../internal/swarm/experiments.go) enrolls active experiments automatically. **A trial row alone cannot prove delivery.** A future pre-work adapter must do the following.

- Enroll the first claim with `Manager.EvalExperiment(ctx, flag, swarmID + ":" + taskName)` outside the swarm lock. Check the expected ID, running state and slice. Reuse the persisted arm across retries and restarts. Deliver at most once. Prevent arm shopping by fixing fixtures and task names before assignment and using fresh swarm IDs.
- Log a private study record keyed by experiment and unit. Include stage, epoch, schedule digest, model and input digests, scores, selected action, delivered or fallback status, time and independent test result. Keep raw conversations, code and embeddings local. On missing assignment, incompatible schema or timeout, follow the baseline and record the reason.
- Use a fixed 50% split, one comparison at a time. Disable adaptive assignment, automatic ramping and concurrent interventions. Do not apply evaluation recommendations. Review [sticky assignment and terminal trial behavior](../../internal/swarm/experiments_test.go) after daemon restart. Pausing preserves prior assignments. In an emergency disable the adapter, kill the experiment and verify zero further exposures.

## Score once on fresh swarms

**Primary outcome** is the fraction of assigned tasks accepted on generation one without dissent, passing the hidden test and completed within 60 minutes of first claim. Left join assignments to [terminal trials](../../internal/decisions/experiment_trials.go) by experiment, unit and original arm, then join test results. Count retries once. Score fallbacks by actual outcome in the assigned arm. Count task timeouts, cancellations and missing results as failures. Report missingness by arm and best/worst-case bounds. The dashboard's `gen1_accept_rate` omits the extra test, deadline and unfinished assignments.

For a planning baseline of 70% and target of 80%, two-sided familywise 5% across three tests and 80% power give about **392 independent tasks per arm** by the two-proportion normal approximation. A five-point gain requires about 1,669 per arm. Lock the target and total sample before launch using pilot rates. If fixtures repeat within families, randomize by family in a separate harness and power the study on independent clusters. A small pilot estimates feasibility only.

Report the treatment-minus-control difference and a two-sided 98.33% score interval for each comparison. Require a positive lower bound and no breached guardrail for replication on a fresh host. Track final acceptance, false confirmations, unresolved disputes, p95 elapsed time, provider errors, extra calls and weighted tokens per verified success. Sum worker and verifier usage across all assignments with valid version-1 coverage. Report coverage and inference compute separately. Withhold savings claims if usage is incomplete.

**Stop immediately** on a lost objection, invalid reference reaching a participant, private disclosure or changed authorization. After each 100 assignments reach their 60-minute deadline, check for allocation mismatch (p < 0.001), over 2% missing study records, a 10-point final acceptance drop, an 8-point error increase or a 25% p95 delay increase. Suspend on any breach. Safety checks cannot declare an early win. Preserve assignment and independent outcome records even if killing prevents late trial writes.

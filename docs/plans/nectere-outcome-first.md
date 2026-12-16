# Nectere · Give every specialist a chance to help

The live graph and chat now open together. The outcome-first screens below document an earlier design. See the [current interface](../graph-preview.png) and [implementation and pilot guide](../outcomes-and-specialists.md) for the shipped workflow and the specialist experiments.

**Implementation proposal · 14 December 2026 · Baseline `b35e380`**

A person should be able to return to a task and answer three questions in 30 seconds. What changed? How do we know? What still needs me?

Keep Worker and Verifier as the two starting roles. Give every installed profile an opportunity to qualify before assignment. Explain a specialist when it changes the plan. Let an expert inspect the whole decision or name an agent directly. Measure whether taking the suggestion made the work better.

[Try the proposed release handoff](outcome/index.html#opportunity) · [Explore the 48 screens](outcome/index.html#welcome) · [Read the test cases and model selections](outcome/pilot.json) · [Jump to delivery order](#delivery-order)

The walkthrough is an offline design prototype. Each screen is a sample state. The controls change only this preview. The date examples include alternate branches. The extension example shows the distinction between registry, source and app at the earlier release. It makes no claim about what is installed today.

![An optional release planner, the proposed handoff, and the observed pilot result](outcome/16.png)

## What the tests changed

The useful distinction is between **described**, **discovered**, **eligible**, **recommended**, **selected**, **started** and **helpful**. Each needs its own evidence. A member list only describes part of that sequence.

| Check on this checkout | Observation | Consequence |
|---|---|---|
| Load the canonical registry and look up each entry | 42 of 42 resolved. Six main profiles, 26 hidden language-model specialists and 10 hidden executables. Seven descriptors had capability tags. | Keep the six main manifests intact. Matching solely on tags would overlook most profiles. |
| Run the same directory loader on each generated agents folder | 10 executables in each of Codex, Claude, Cursor and OpenCode. The runner separately reads flat Markdown or TOML instructions. | Generate one complete discovery inventory. A directory listing alone cannot tell us which prompts a host can run. |
| Put each hidden profile’s name and description into a brief and supply its role, omitting `agent` | 36 isolated manager enrollments produced 27 Worker profiles, 7 Verifier profiles and 2 Healer profiles. One exact match, the role’s built-in deadlock healer. | The manager does not select a matching profile from prose. This test bypasses the model and does not launch executables. |
| Supply the identifier explicitly for each hidden language-model specialist | 26 of 26 enrolled with the requested profile in the test harness. A generic worker could not claim a task reserved for the CI responder. The named responder could. | Preserve exact identifiers, typed requirements, permissions and the final claim checks. Enrollment alone says nothing about result quality. |
| Count prior records visible to the local Antigravity daemon, excluding this design swarm | 17 swarms, 148 non-coordinator member records. 55 Worker, 93 Verifier. | A local convenience sample. No information about eligible opportunities, considered candidates, other daemons or inline specialist work. |

The [manager probe](outcome/probe_test.go.txt) uses the existing no-language-server harness. Run it from the repo root without adding a test to the production package.

```sh
tmpdir="$(mktemp -d)"
cp docs/plans/outcome/probe_test.go.txt "$tmpdir/probe.go"
printf '{"Replace":{"%s/internal/swarm/outcome_probe_test.go":"%s/probe.go"}}\n' "$PWD" "$tmpdir" > "$tmpdir/overlay.json"
go test -overlay "$tmpdir/overlay.json" -short -count=1 -v \
  -run '^Test(OutcomeCatalogProbe|AgentCatalog_MatchesShippedRegistry|LoadAgentRegistry_ShippedAgents|P07_RequiredAgentAndCapabilityTagsPreventTaskHijack|SpecialistGuards_TransportExecZeroTokenDispatchAndBrokeredTaskKind|ShippedAgentConfigsAndPipelines|BB21_VerifierForkFromRejectedFailClosed)$' \
  ./internal/swarm ./internal/schema
```

These seven focused tests passed. This was a design investigation. The full Go suite and actual specialist execution were outside this check.

### Can clearer recommendations change the choice?

I gave Model A (high effort) ten fictional assignments in three separate no-tool classification prompts. Each used the same case order and a short excerpt from [the current skill](../../skills/nectere/SKILL.md). One condition added all 42 rows from the [catalog](../agent-catalog.md). Another included a single hand-selected row on six specialist cases and two deliberately poor matches on routine cases. The remaining two cases had no added row.

| Information supplied | Intended specialist selected | Routine cases kept generic | Input characters for the batch |
|---|---:|---:|---:|
| Current excerpts | 5/6 | 4/4 | 3,395 |
| Excerpts plus the entire catalog | 6/6 | 4/4 | 17,483 |
| Excerpts plus contextual rows | 6/6 | 4/4 | 5,926 |

The only changed answer was a three-repository handoff. Model A picked `nexum-worker` from the excerpts and `cross-repo-conductor` with either catalog treatment. The conductor was absent from the excerpt’s shortlist. Both enhanced conditions kept a single review out of the batch reviewer and a two-file task out of the context compactor.

These were ten choices per prompt, one completed batch per condition, with a timed-out baseline retried once. The cases share context. We supplied the matches manually. Characters measure input size. This cannot establish model reliability, an automatic matcher’s recall, actual starts, cost savings or a causal improvement in results. **The experiment justifies testing a recommendation at the point of assignment.** It gives no reason to start all 42 or paste the whole catalog into every turn.

## The first implementation

### 1. Make discovery complete and keep authority separate

**Build one versioned inventory.** Generate a sorted display record for each canonical [agent descriptor](../../internal/swarm/agent_registry.go) and signed staged package. Use the same input for the catalog, host packaging, the coordinator’s compact reference and the interface. Include stable ID, label, role, support status, purpose, positive signals, exclusions, limitations, permitted fallback, source version and expected host file. Add test fixtures for all 42. Validate a rule or an explicit manual-only reason per entry. Reject conflicting IDs. Keep custom profiles nameable under the existing trust policy.

**Check what is installed.** The [runner](../../cmd/dag-runner/main.go) resolves directories, flat Markdown and Codex TOML differently. At startup compare the packaged inventory with actual host files, resolved extension pins and executable availability. Keep “listed”, “present” and “allowed for this task” distinct. Expose the inventory as a companion read-only endpoint or versioned resource. Preserve existing `/api/agents` consumers. An index can describe a profile. Only the trusted loader and runtime can grant execution, witness or remote access.

**Keep selection predictable.** The following rules run in order.

1. Honor the signed plan, explicit profile, project requirements, witness list and capability constraints. An incompatible pair produces an actionable conflict. A missing required profile blocks that assignment. A missing optional suggestion leaves the ordinary path available. A named request gets an explanation before any substitution.
2. On planning, task readiness, changed constraints or a concrete recovery event, take a bounded snapshot of decision inputs. Filter all entries for role, allowed operations, independence, host availability, source trust, cost ceiling, path scope and consent. Exclude unsafe matches before ranking. A verifier cannot be the worker or an ineligible fork. A broker remains an advisor. A profile recommendation grants no permissions.
3. Score using explicit task facts. Prefer exact policy matches, then multiple corroborating signals over one weak signal. Use a deterministic ID tie-break only among equivalent choices. Abstain on ambiguous or conflicting evidence. Explain the strongest qualifying optional choice in one sentence. Record the others for inspection. Avoid re-offering a declined choice until its reason materially changes.
4. Pass an accepted selection as the existing explicit `agent` value. Leave omitted values omitted. [Enrollment](../../internal/swarm/member_enrollment.go) reads explicit descriptor permissions, quota and tags before applying the ordinary role default. Injecting an explicit default can change behavior.
5. Recheck live conditions at enrollment and claim. [Dispatch](../../internal/swarm/task_dispatch.go) matches eligible members already enrolled. Add selection **before spawning**, alongside plan and assignment advice. Never turn a failed dispatch into a silent automatic spawn. Keep auto-dispatch, claim-next and direct claims consistent with the same hard constraints.

| Observable condition | Best next step | Negative control |
|---|---|---|
| Multiple named repositories, dependency edges and a handoff to plan | Suggest `cross-repo-conductor` for a read-only plan. Hand it to the worker. | Several paths in one checkout |
| Two active swarms contend for the same write path | Offer `workspace-conflict-arbiter`. Keep the lease until its owner releases it. | Two readers sharing a file |
| 4–8 routine pending reviews | Consider `batch-fast-witness` if independence and policy permit. | A single review or any critical review |
| More than eight inputs or over 32 KiB of material to condense | Suggest `context-compactor-reducer` with source references. | Two small inputs |
| Formal vote design requested | Offer `accord-stage-architect` for the blueprint only. | An ordinary user choice |
| Locked-rule audit required | Resolve the specified eligible reviewer and show a blocker if missing. | An incidental mention of a rule |
| Exact known digest and permitted executable witness | Offer the deterministic check for that digest only. | Any judgment about behavior or intent |

**Two starting roles are not a cap.** For an ordinary local change use one worker and an independently enrolled verifier where policy permits it. Explicitly bind reviewers for the guided path. Check required count, family diversity, tree separation and eligibility at assignment and again before reporting acceptance. [Automatic selection](../../internal/swarm/task_claim_witness.go) has fallback paths. Show a missing quorum when the guided path cannot meet its promise. Preserve stronger configured policies, healer recovery, signed helpers, explicit specialist pipelines, and research or read-only tasks with their own completion rules.

Update the [quick start](../../README.md), [first run](../first-swarm.md), [skill](../../skills/nectere/SKILL.md) and [scaling reference](../../skills/nectere/references/specialist-agents-and-scale.md) together. Resolve competing “prefer specialists”, fixed witness-count and generic quick-start instructions. Generate the host variants and test the packaged archives. Keep native host menus, existing slugs, saved prompts, tool schemas and protocol versions compatible.

### 2. Learn from opportunities, including the passes

Propose three independent modes for optional routing. **Observe** records matches without changing a prompt or assignment. **Suggest** supplies one reason and one candidate in the coordinator brief. **Delegate** can later automate a proven, explicitly allowed low-risk role. Required and explicitly chosen profiles follow existing rules in all modes. Manual discovery stays open.

Use a local decision ID keyed to swarm, task, generation, role, policy revision and a fingerprint of relevant facts. Make repeat polls idempotent. Recompute when a lease, requirement, evidence input or availability changes. Record the catalog version, eligible set, bounded exclusion codes, suggested ID, whether the coordinator received it, selected ID, decline reason if given, start result, handoff used, review result, corrections, elapsed time and measured cost. Unknown stays unknown. Record the assignment source separately for explicit requests, policy, coordinator choices and recovery.

* Keep the decision record scoped to the workspace with a proposed seven-day detail retention window. Store reason codes and local references. Exclude prompt bodies, source text, private paths, messages and peer addresses. Limit exported metrics to aggregate counts. Avoid per-task identifiers in metric labels. Cap record growth and surface dropped observations.
* Track eligible opportunities → suggested → chosen → successfully started → output consumed → accepted without rework. Separate unavailable, filtered, ignored, declined and failed-to-start. Only count “considered” when the engine actually evaluated the entry. A supplied prompt cannot prove what a model thought.
* Use held-out examples with two independent reviewers to label expected role or abstention. Build positive and near-miss cases for every supported profile, including deterministic exclusions for manual-only roles. Record mistakes before tuning. Compare ranking to the full catalog offline.
* Randomize eligible low-risk swarms by stable assignment within task type and host. Keep the entire run in its assigned arm. Compare existing behavior with one suggestion. Preserve explicit choices in both and analyze all eligible runs by assigned arm. Log pre-treatment eligibility in both. Exclude mandatory choices from the experiment.
* The first target is **fewer missed dependencies or corrective handoffs per multi-repo release**. Monitor time to accepted work, independent review defects, reopen rate, token use, cost, and human interruptions per eligible run. Adoption measures discoverability. A specialist that gets clicked more but adds delay without improving results stays optional.
* Set a minimum useful effect and sample size after measuring baseline variance. Treat scarce cases as descriptive. Require a reproducible improvement on the primary measure without material harm to cost or latency before delegating automatically. Stop immediately on a policy mismatch, duplicate side effect or incorrect approval. Keep a visible “Why this team?” trail.


### 3. Give every surface the same answer

Add a pure `BuildOutcome` beside [effective progress](../../internal/swarm/views/progress/progress.go) and [summary construction](../../internal/swarm/views/progress/summary.go). Use a thin [manager facade](../../internal/swarm/progress.go). Read one detached snapshot and the effective task statistics computed from that same snapshot. Use a bounded, authorized index of evidence references for the same revision. Keep stored snapshots, board history and signed bytes unchanged.

First ship a read-only summary from fields that exist today. Show task descriptions, latest disposition, current review and outstanding attention. If change, execution or delivery records are absent, show “reported”, “unknown” or omit an inapplicable row. Avoid a summarizing model on the refresh path. Render human text from typed facts and bounded, escaped excerpts with provenance. No runner, filesystem scan or peer request belongs in a status read.

**Proposed additive `outcome` object** on [MCP status](../../internal/mcp/dispatch_swarm.go), [HTTP detail](../../internal/server/server.go) and [conversation lookup and mutation responses](../../internal/server/swarm_handlers.go). Keep the raw init response and current fields. Return the same summary as text on hosts without cards. Add only a compact summary to list rows. Example with illustrative identifiers and a fully bound check follows.

```json
{
  "outcome": {
    "version": 1,
    "view_revision": 27,
    "goal": "Preserve printed dates",
    "work": "completed",
    "acceptance": "accepted",
    "verification": "current",
    "summary": "Invoice and export now use one formatter.",
    "subject": {"task": "format", "generation": 2, "report_ref": "r2", "tree_ref": "t2"},
    "evidence": [{"kind": "test", "scope": "calendar", "state": "passed", "ref": "check2"}],
    "deliveries": [{"target": "working_tree", "required": true, "state": "observed"}],
    "attention": [],
    "actions": ["inspect_changes", "inspect_review"]
  }
}
```

| Fact | Rule for the headline | Failure case to test |
|---|---|---|
| Work lifecycle | Use effective lineage and actual terminal reason. Keep counts of excluded, cancelled and failed work visible in detail. | Empty, all skipped, bypassed, superseded, forced finish, reopened task or unfinished child cannot turn into “all passed”. |
| Acceptance | Use current-generation disposition, required gates, current report and valid reviewer set. Preserve recorded dissent even if policy permits acceptance. | Split reviews, missing quorum, unresolved required Accord, or rework displace a clean verdict. |
| Evidence | Report only what the evidence covers. Separate review approval from execution and proof verification. | A passing signature alone cannot imply current tests. An old review remains historical after a change. |
| Delivery | List requested destinations independently, with required versus optional scope, last observation, revision and evidence. | Registry live and app pin unchanged are compatible. A missing installation observation means “unknown”. |
| Attention | Lead with a pending human question and its consequence. Otherwise show blocked work, unresolved effects, failed checks or the result. | Read-only viewers see a reason without an active control. A background retry is progress. |

A human decision takes the first action position, even after partial completion. If the view is stale, show the last confirmed time, disable writes and refresh before acting. Show one highest-priority action and a count of additional decisions. Keep urgent exceptions visible with the graph collapsed. A green headline requires all required work, checks and requested destinations to be satisfied for the same inputs. For a research task the artifact and independent review may be sufficient. Do not invent a code diff or test requirement.

**Evidence and delivery follow the subject.**

* Capture a before/after patch relative to the task’s isolated baseline. Leases in `owned_paths` describe permission. Under overlapping uncommitted work, use an attributable artifact or mark attribution unknown. Never present a whole dirty checkout as the worker’s diff. Keep large patches behind scoped, paginated reads.
* A [build receipt](../../internal/buildbroker/receipt.go) already carries runner and input information. Introduce a verifiable link between a trusted runner’s measured input digest, command, output, exit, task, generation and immutable report. Bind the receipt digest into the report and reference both from a separate validated association to avoid a hash cycle. Verify the runner against the allowed identity, recompute the executed scope, and verify review and acceptance refer to that report. An arbitrary `execution_receipt` slot is a claim until checked.
* Anchor every result to a revision. Re-evaluate freshness on new report, changed files, new plan, changed policy or explicit recheck. If no current tree reading exists, say “checked on revision 2” with freshness unknown. Do not imply continuous Git monitoring. Use [Vestigium](../VESTIGIUM.md) for explicit rechecks where configured. Keep unaffected evidence when a narrower dependency changes.
* Record delivery targets explicitly during planning and use existing effect receipts or trusted observations. Distinguish planned, attempted, observed, failed and unknown. A later change to the requested target set needs an explicit plan revision. Never retry an uncertain external effect from a status view. An answered question records intent, not a publication receipt.

**Update consistently.** Keep `board_seq`, `after_seq`, `wait_seconds` and `latest_card_gen` compatible. Attention and delivery can change independently of board posts. Increment a per-run view revision on relevant changes, issue a lightweight invalidation and refetch the authorized snapshot. Include a restart epoch or opaque validator to avoid ordering across restarts. Discard late responses. Until all producers invalidate reliably, refresh on foreground, reconnect and bounded wait timeout. Preserve card size under 100 KiB, member scoping, text fallback and existing SSE behavior. Never expose private votes, tokens, raw paths, transcripts or peer metadata through broader status access.

### 4. Interrupt only when a person can help

Split the decision into three independent outputs. Persist the event, decide whether to wake a member, then decide whether a person needs an interruption. Keep unrecognized cases on the existing delivery path.

| Event | Member behavior | Human experience |
|---|---|---|
| Known informational broadcast, untargeted, no explicit wake | Store once, spend no wake quota | Available in activity |
| Direct request, assignment, required review, lease or handoff | Wake the right recipient promptly | Progress unless a decision is required |
| Dissent with a safe correction available | Wake the worker under existing rework policy | “Restoring the original time zone” |
| Required permission, unresolved scope, exhausted safe recovery or quarantined effect | Hold the affected action and continue independent work | One specific question with consequences |
| Watchdog, required ballot, expiry, cancellation, terminal fan-in | Preserve existing liveness and settlement behavior | Explain impact or deliver the result once |

Start with the asymmetry between [solo workspace events](../../internal/swarm/workspace/events.go) and [swarm delivery](../../internal/swarm/workspace_bus.go). Carry explicit wake intent end-to-end, including its presence on the wire. Filter only proven untargeted informational broadcasts **before** spending quota. Preserve directed, hazardous, urgent, opt-in, legacy and unknown messages. Some urgent producers use FYI. A global FYI filter would lose work.

Classify before the external callback in [wake routing](../../internal/swarm/wake.go). Test both local and remote delivery. Keep explicit mention and notify semantics. Persist silence for eligible chat records so a future park cannot rediscover them. Keep adaptive coalescing, cancellation, pending work reconstruction and terminal guards. In shadow mode compare proposed decisions with actual deliveries by cause. Start with a fake clock and 100 FYIs followed by one direct request. Require 100 visible records, zero FYI turns, unchanged quota and immediate delivery of the request. Repeat across park, restart, remote delivery and old peers.

For people, use pending state plus [escalation eligibility](../../internal/swarm/comlink_hooks.go) and authorization. Key each interruption by event, generation, material content revision and destination. Retry failed delivery with the same key. Reopen only for changed or reopened questions. Keep pending work accessible after dismissing a presentation. Use [attention commands](../../internal/swarm/attention_commands.go) and the existing POST route for authority. Add an expected revision and request ID to the new interactive flow. Reject stale answers atomically, return the latest state, and make a duplicate identical answer idempotent. Bind approvals to the exact act, peer and input. An older client lacking these guarantees should hand off to an authorized current view.

### 5. Activate advanced machinery on demand

* **Local work.** Avoid unconditional federation discovery from [boot refresh](../../internal/server/assets/js/07_boot.js). Use a cheap configuration signal, then query when explicitly opened, when placement requires it, or when existing remote work is affected. Local-only status refresh must cause zero peer queries. Preserve existing configured placement defaults.
* **Remote work.** Comlink transports work. A signed peer description establishes provenance of that description. Check actual authorization, freshness, required host kind, available tools, quota, isolation and transfer scope separately. An eligible Linux builder cannot be assumed to host an authenticated model. Show precisely what leaves the machine. Expose reverse sync, cooperative isolation and missing capabilities when they matter.
* **Failure handling.** If an attempt might have started, keep its lease and query the durable attempt before any replay. Explicit mesh-only or host-pinned requests stay blocked on incompatible capacity. Automatic local fallback is valid only when policy permits and the old attempt is known safe to replace. Keep infrastructure retry budget separate from rework budget. Preserve reviewed inputs on remote-to-local transfer. See [compute](../../deploy/fleet/compute.md) and [peer sessions](../../internal/comlinkbridge/peer_sessions.go).
* **Governance.** Only surface a vote when a task depends on one or the user is participating. Show the question, required participation and effect of resolution. Put quorum math, proof bytes and protocol detail behind disclosure. Honor sealed visibility and observer permissions. Authorization and method checks always execute, even when hidden.
* **Graph and details.** Keep the [inline card](../../internal/mcp/assets/swarm-card.html) and [AuxPane](../../internal/server/assets/js/05_swarm.js) focused on the same work. Defer graph data, layout and drawing until expansion. Keep existing task deep links, workspace mode, orientation, keyboard traversal, list alternative, history, transcripts, activity, blackboard, proof, member, cost and lifecycle controls. Preserve focus and user expansion across updates. An operator may pin the graph open.

### 6. Prove additions outside the core

Publish a short contribution rule. A new optional behavior begins as a signed profile, helper, skill or pipeline component under [the extension contract](../EXTENSIONS.md). Require a responsible owner, narrow capability declaration, negative cases, pinned version, cost data, offline behavior, rollback and a clear stop condition. Promote only a shared primitive when multiple independent uses need the same guarantee and an extension cannot enforce it. Document that decision and the maintenance cost. Keep assignment authority, signing, permission checks, leases, replay protection, settlement and evidence validation in core.

**Concordia is the extraction candidate.** Keep the existing built-in method fully operational during this work. The present extension format cannot replace [server-side method acceptance](../../internal/swarm/required_method.go). A helper producing a plausible result is insufficient.

1. Put the current [aggregation implementation](../../internal/aggregation/aggregation.go) behind a narrow internal interface. Preserve `dag-ctl aggregate`, `aggregation_sha256`, the `nectere/concordia/v1` binding, policy digest, proof slots, acceptance bytes and replacement behavior. Add replay fixtures before touching dependencies.
2. If measured demand supports extraction, trial one signed, pinned offline provider on saved fixtures. Compare proof bytes and verdicts for valid, stale, corrupt, missing and superseded cases, restart, auto-settlement and legacy jobs. Run external work outside swarm locks. Recheck task generation, policy and report after reacquiring authority.
3. Require parity and an independently trusted verifier before moving new tasks. Keep legacy verification available for every outstanding pin. Missing required code blocks acceptance. Restore the built-in path for eligible versions on rollback. If this adds more coupling than it removes, leave the small adapter in core.


## Delivery order

Start with one end-to-end example from the README. The user asks to consolidate a date formatter. Capture current behavior, review a midnight regression, correct it, show the resulting patch and its review, then change one input to see the old check lose freshness. A second branch introduces conflicting requirements and a real human choice. A third follows delivery of the extension release. This gives engineering three fixtures that expose overclaims immediately.

| Change | Ship independently when | Rollback |
|---|---|---|
| 1 · Snapshot current behavior and add the complete inventory | All five staged hosts account for every profile or an explicit availability reason. Existing IDs, role checks, helper consent, tool shapes, saved pipelines and signed fixtures pass unchanged. | Stop serving the new inventory. Existing resolution remains authoritative. |
| 2 · Add the read-only outcome and text fallback | HTTP, MCP, CLI and TUI agree on golden fixtures. Old clients ignore the new field. Old servers show an honest legacy summary. | Omit the additive field. No migration of stored records. |
| 3 · Open the new work view to volunteers | Users can identify outcome, proof scope and next action within 30 seconds on a phone and desktop. No eager graph or local peer calls. Text and keyboard paths work. | Restore the previous default view and deep links. |
| 4 · Record optional matches and proposed wake changes | No changed prompts, starts or deliveries in observation mode. The routing log explains passes and unknowns. Quota and latency baselines are recorded. | Turn observers off and expire local detail. |
| 5 · Pilot the release planner and quiet broadcasts separately | Independent cohorts show fewer missed handoffs and fewer idle turns. No missed actionable events, duplicate writes, hidden gates or verification regressions. | Disable each policy independently. Keep explicit specialist selection and original routing. |
| 6 · Bind proof, delivery and cross-device actions | Stale revisions, lost replies, restarts, duplicate answers and mismatched runner or task bindings all fail safely. | Restore read-only actions, legacy evidence wording and original attention UI. |
| 7 · Expand proven defaults and evaluate one extraction | Prespecified benefit across representative workloads. Existing forced policies and legacy proofs continue to pass on all supported versions. | Revert optional defaults independently and retain pinned verification implementations. |

**Checks before changing defaults**

- Unit fixtures cover empty, running, partial, rejected, superseded, cancelled, forced, advisory dissent, missing quorum, unresolved effect, stale proof, accepted local, published subset and a read-only viewer. Repeat across MCP status and wait, HTTP detail and conversation lookup, and both text formatters. Use the same normalized expected facts in each.
- Generate every host archive in a clean directory. Verify every slug, pinpoint missing flat files, deny an altered extension, test custom profiles and enforce deterministic checks versus independent judgment. Test both no-match and explicit overrides for each supported capability. Extend [schema tests](../../internal/schema/agent_configs_test.go) and [specialist guards](../../internal/swarm/specialist_guards_test.go).
- Fake-clock tests cover full audit retention, zero safe broadcast wakes, no lost urgent work, retries and recovery. Measure wake-to-useful-step p95, blocked minutes, turns, tokens and human alerts per completed run. Partition by task class and host. Proposed rollback threshold is a greater than 10% p95 increase against a matched control, or any lost required wake.
- Run `make test-swarm-fast` for edits, targeted race tests for policy changes and full standard-key cryptographic, release and host packaging suites before rollout. Use authorized Hetzner Linux compute for reproducible builds and high-cost tests with pinned inputs. Keep native Mac and host smoke tests on their own platforms. Check every remote agent host for a functioning model driver separately. Never infer a green build from available capacity.
- Test 320 px through desktop, large text, long IDs, reduced motion, screen reader announcements, keyboard navigation, reconnect and collapsed details. For the first comprehension round, give ten people the three fixtures without coaching. Proposed gate is nine of ten correctly identifying outcome, evidence scope and next action within 30 seconds on each fixture. Any mistaken claim of publication or authority triggers review.

**Responsibility in the ecosystem.** Nectere coordinates work and displays the result. Nexum remains the authority for signed obligations and review. Comlink transports messages and actions. The build runner reports execution. Vestigium can recheck scoped claims. Each supplies a specific fact. The dashboard consumes them without acquiring a second authority to approve work.

## Screen guide

[Open the interactive walkthrough](outcome/index.html) locally. Each chapter has three screens. Select a chapter, use Previous and Next, or follow actions inside the mock. The inline images below also work in repository viewers that display HTML as source. Host-owned dialogs are represented by the Nectere handoff and resulting state. The screens illustrate distinct interaction surfaces and failure paths, rather than every host’s native chrome.

### Start and assign

[First run](outcome/index.html#welcome) · [Installation](outcome/index.html#setup) · [Chat](outcome/index.html#launch)

The website, README and empty dashboard share a single example. Keep the chat handoff truthful. A prefilled command still requires the host to submit it.

![First run, host readiness and a two-role chat request](outcome/01.png)

[Catalog](outcome/index.html#catalogue) · [Recommended](outcome/index.html#suggest) · [Required](outcome/index.html#locked)

Search all 42 identifiers. Distinguish advisory help from a binding requirement. Only eligible profiles may start. A suggested broker does not take a worker’s lease.

![Full profile discovery, an optional broker and a missing mandatory reviewer](outcome/02.png)

### Follow work and check evidence

[Inline swarm card](outcome/index.html#live) · [Browser](outcome/index.html#work) · [IDE pane](outcome/index.html#panel)

The examples show different points in a run. The same revision must produce the same verdict everywhere. A routine correction should remain visible without interrupting the user.

![A live chat card, browser outcome and a correction in the IDE](outcome/03.png)

[Patch](outcome/index.html#diff) · [Task review](outcome/index.html#review) · [Proof card](outcome/index.html#proof)

Keep raw proofs, recursive verification and export under evidence. Tie every green check to its scope.

![Scoped patch, accepted review and revision-bound proof](outcome/04.png)

### Decide and return

[Phone](outcome/index.html#notify) · [Answer](outcome/index.html#decision) · [Conflict](outcome/index.html#changed)

The worker handles an unambiguous regression. In this alternate branch, existing behavior conflicts and the user must choose. Recheck authority on the device that submits the answer.

![Handset alert, decision form and a newer answer from another device](outcome/05.png)

[Release](outcome/index.html#release) · [Stale check](outcome/index.html#stale) · [Offline](outcome/index.html#offline)

Keep observations separate by destination and date. When freshness is uncertain, identify exactly what was last known.

![Extension release status, a changed input and a saved disconnected view](outcome/06.png)

### Inspect and navigate

[Graph](outcome/index.html#graph) · [Board](outcome/index.html#board) · [Blackboard](outcome/index.html#notes)

Graph answers “what depended on this?” Activity answers “what happened?” Shared findings answer “what should we remember?” Preserve targeted filters, original sources, ancestor visibility and existing layout controls on expansion.

![Expandable dependency graph, activity board and inherited shared findings](outcome/07.png)

[Switcher](outcome/index.html#history) · [Team](outcome/index.html#members) · [Transcript](outcome/index.html#transcript)

Keep follow-chat mode and pinned run distinct. A link to one run must never apply an action to another.

![History, current members and a worker transcript](outcome/08.png)

### Place and authorize

[Mesh card](outcome/index.html#placement) · [Build](outcome/index.html#build) · [Agent](outcome/index.html#remote)

Show a known result for compute and a separate uncertain start for agent work. An unknown attempt offers status reconciliation.

![Remote capacity, finished Linux tests and a held agent attempt](outcome/09.png)

[Permission](outcome/index.html#consent) · [Accord](outcome/index.html#accord) · [Required check](outcome/index.html#method)

Keep execution permission, eligible voting and required proof distinct. The voting screen depicts an observer. A voter sees only authorized choices and confirms the exact proposal revision before submission.

![Scoped remote permission, sealed vote and missing required method](outcome/10.png)

### Operate and recover

[Shared leases](outcome/index.html#workspace) · [Steering](outcome/index.html#steer) · [Stop guard](outcome/index.html#controls)

Retain explicit request and informational modes. Confirm hold, skip, cancel, kill, prune and forced finish with the affected run or branch and consequences.

![Shared path, guidance and stop confirmation](outcome/11.png)

[CLI](outcome/index.html#cli) · [Claude TUI](outcome/index.html#tui) · [Pipeline](outcome/index.html#pipeline)

Extend [swarm pretty output](../../cmd/dag-ctl/swarm.go) and the [TUI inspector](../../claude/tui/internal/tui/views.go). Preserve `dag-ctl status` for DAG runs, `dag-ctl swarm status` for swarms, machine output, text-only terminals and keyboard controls.

![Terminal summary, TUI question and a repeatable pipeline](outcome/12.png)

[Host recovery](outcome/index.html#identity) · [Connector](outcome/index.html#relay) · [Edit advisory](outcome/index.html#advisory)

Explain whether setup, identity or access is missing. Keep the 1,500-line cleanup reminder private to the worker and retain workspace warning priority.

![Hook recovery, restricted connector and worker-only cleanup reminder](outcome/13.png)

### Tune, extend and measure

[Notifications](outcome/index.html#quiet) · [Model and cost](outcome/index.html#budget) · [Routing log](outcome/index.html#routing)

Keep operator controls available on demand. User notification preferences do not change agent liveness or waive required decisions.

![Notification settings, model and usage detail, and a routing explanation](outcome/14.png)

[Extension version](outcome/index.html#extension) · [Authoring](outcome/index.html#publish) · [Text fallback](outcome/index.html#fallback)

A publisher can inspect trust and staging before release. Every host receives the same useful result even if it cannot display a card.

![Source pins, author staging and a text-only result](outcome/15.png)

[Release opportunity](outcome/index.html#opportunity) · [Handoff](outcome/index.html#handoff) · [Measurement](outcome/index.html#pilot)

The opening triptych shows this last chapter. The conductor supplies an ordered plan. The worker, verifier and release authority retain their jobs.

## Review record

The Nectere swarm `swm-20261215-000045-bec8c412` completed two read-only assignments on user surfaces and fleet behavior. Two local Model A (high effort) workers contributed findings. A separate Claude Sonnet 5.5 High verifier reviewed both reports and both were accepted. The verifier spot-checked repository anchors and placement behavior. These verdicts cover those research reports only. The mockups, measurements and proposed changes require their own evaluation.

The standalone walkthrough was exercised in local Chrome at 320, 390, 768 and 1,248 px. Checks covered all screen IDs, 42 exact profile searches, a decision, a conflicting response, graph expansion, messaging and capture of all sixteen sheets. These are prototype checks, separate from production UI, accessibility and rollout testing.

# Follow a task and understand the team

Start with a worker and an independent verifier. The coordinator can assign other profiles by name when the task or policy calls for them. The default roles describe the first workflow. Starting a swarm alone does not launch two billable sessions.

## Start a reviewed task

On first launch, select a step in the **Example plan** to read a sample message. This runs locally and starts no workers. Enter a goal or use the example. **Specialists** loads the profile catalog on demand. **Review request** shows the exact text that will go to your coding host.

**Start plan** requests a new conversation in a connected standalone dashboard. **Send to chat** hands the request to your coding host in an embedded pane. When disconnected, **Copy request** puts it on the clipboard. Check your coding chat before retrying a delivery that could not be confirmed.

The local walkthrough sets `guided_review: true` on `nex_swarm_init`. Direct MCP callers can opt in per swarm. The setting persists across restart and local child creation. A retry retains pinned reviewers even when the worker is busy. If the initial assignment is missing a named reviewer, an independent verifier or a required profile, the outcome explains the gap. The live claim still checks eligibility, independence and policy.

`NECTERE_GUIDED_REVIEW=1` covers the daemon even when the request omits the field or passes false. Keep the coordinator local for this workflow. A remote root or remote child cannot yet confirm guided enforcement. The coordinator can still arrange remote workers under its own review policy.

## Read the result

The dashboard and inline swarm card open on the graph. Dependencies run in the direction of the arrows. On narrow screens a connection can run around a sibling step. Select a step to inspect its assignment, review and dependencies. The model icon identifies who is working. A separate symbol and text show the state.

Type in **Chat** to message the plan’s coordinator. The chat shows recent team messages and available coordinator replies. Select a linked task to inspect it in the graph. **Ask about this step** adds its name and attempt to your editable draft. It waits for you to send. Some hosts supply only the latest reply. Drafts stay in memory for the selected plan and coordinator. If the coordinator is unavailable, **Copy** puts the message on the clipboard. Sending a message does not approve a pending decision. On phones, tap **Chat** to expand the conversation.

**Progress** or **Result** opens the same versioned `outcome` available through the command line, Claude TUI and swarm status. Review records remain accessible from evidence. Existing links to team, review and shared notes open over the plan. Older board links expand chat. Open **Why this team?** to inspect matches, count exclusions or search installed profiles. Opening this panel reads metadata. Use **Discuss in chat** in a connected host or **Copy profile request** in a browser. Opening the panel never launches an agent.

* **Acceptance** records settlement of the work. Incomplete, superseded, rejected or forced results retain their own dispositions.
* **Evidence** distinguishes reported work, signed handoffs, artifact digests and recorded execution. A recorded exit code applies to the recorded input. It makes no statement about an edited working tree. Proof and execution indexes are bounded in memory. A missing entry can require another explicit verification.
* **Read submitted patch** pages through a checked, signed patch or diff artifact, up to 8 MiB of UTF-8 text in 16 KiB pages. The operator must still have the same task, generation, report and artifact. No checkout scrape is involved.
* **Delivery** describes the destinations for which an attempt or receipt is known. A merge, release or remote run needs its own evidence. A closed swarm with a reported task can still have unfinished review.
* **Human decisions** refer to a particular revision. Look up the current decision again if it has changed. An uncertain response can require reconciliation. See [quiet broadcasts and decision retries](quiet-runtime.md).

### Declare delivery intent

A local root coordinator can supply `delivery_targets` to `nex_swarm_init`. Each of up to eight entries has an exact `target` and one of `release`, `git_push`, `ci` or `webhook` as its `namespace`. Required defaults to true. For example, the following fragment tracks a required release and optional CI attempt.

```json
{
  "delivery_targets": [
    {"namespace":"release", "target":"example/library/v2.0.0"},
    {"namespace":"ci", "target":"example/library/test", "required":false}
  ]
}
```

Use exactly the destination string the effect will use. The stored checklist hashes the target. Keep credentials out of inputs. Pin `expected_input_sha256` to the digest of the canonical JSON effect payload when the bytes matter. Without that pin an observation means activity at the destination. Only the coordinator's local cache of the latest 64 attempts is consulted. A mismatched newer input is stale. Missing evidence stays unknown. Planning a target grants no authority and starts no effect.

## Inspect profiles in a terminal

```sh
dag-ctl agents
dag-ctl agents --search release
dag-ctl agents --all
dag-ctl agents --json
dag-ctl swarm routing <swarm_id>
dag-ctl swarm routing <swarm_id> --decline <decision_id>
```

The short view lists role defaults. Search, `--all` and unfiltered JSON include specialists. Routing reads are local and require operator access. Only the last command changes a decision. It applies to an optional suggestion with those exact inputs. A stale decision, requirement or observation is never dismissed.

## Choose a pilot

Set environment variables on the daemon before starting it. Change one policy at a time. Direct callers that omit the per-swarm flag retain legacy review behavior when the daemon guard is unset.

| Variable | Default | Opt-in |
| --- | --- | --- |
| `NECTERE_SPECIALIST_ROUTING` | `observe` records local opportunities without adding a coordinator prompt | `suggest` keeps one applicable suggestion on the card and emits its coordinator prompt once per retained decision. `pilot` assigns entire swarms to observation or release-planning advice by stable hash. `off` stops new routing observation and advice. |
| `NECTERE_GUIDED_REVIEW` | Unset | `1` blocks silent coordinator fallback, loss of named witnesses, reduction of requested review count and weaker strict-family review. Enroll eligible verifiers before retrying. |
| `NECTERE_WORKSPACE_WAKE_POLICY` | `shadow` | `quiet` suppresses eligible informational broadcasts. `legacy` restores the original routing policy. Direct requests and required decisions remain actionable. |

The [catalog](agent-catalog.md) has 42 packaged profiles. All are considered when the advisory rules run. Seven have positive matching rules. The remainder provide a reason for explicit selection. Cross-repository release planning can appear while dependencies are pending. Claim readiness stays unchanged. A match needs the right task facts, available host files and applicable policy checks. A descriptor can never confer execution permissions. Required assignments, consent, path reservations and independent review remain live checks. Declining an optional suggestion suppresses it for that decision. Changing generation, applicable evidence or policy can produce a fresh decision.

The default observer keeps up to 1,024 records for seven days in `routing-observations-v1.json` in plugin data, with hashed run and task keys. It coalesces board changes, so it can miss brief transitions. The detail view reports queue drops and evictions. The file contains limited profile, model, timing, review and rework information. It excludes prompts, paths and message bodies. Treat it as local operational data. Turning observation off stops collection, including the background expiry pass. Remove the file separately if existing records must be erased immediately.

Use `GET /api/agents/inventory` to inspect host availability and `GET /api/swarms/{id}/routing` for the operator view. Use `POST /api/swarms/{id}/routing/decline` with the current decision `id` for a voluntary dismissal. A stale ID returns HTTP 409. Existing `GET /api/agents` clients can continue to read the original descriptor format.

### Measure the result

Run `python3 benchmarks/specialist-routing/summarize.py PATH_TO_LEDGER` locally. It counts the first eligible cross-repository planning opportunity in each retained pilot swarm, including passes and declines, by assigned arm. Advice rendered means the coordinator text was produced. A claim is evidence of assigned work. Neither measures whether a downstream worker used the result. Review sample size, dropped records, corrective handoffs, cost and delay before drawing conclusions. Use the [model interface checks](../benchmarks/specialist-routing/README.md) for provider diagnostics.

Automatic specialist delegation remains gated on evidence of benefit and authorization. The [design and mock screens](https://github.com/WillBeebe/catena-docs/blob/main/nectere/plans/nectere-outcome-first.md) also describe later evaluation and extension experiments. Concordia still verifies using its built-in method. Optional features follow the [extension contribution criteria](EXTENSIONS.md).

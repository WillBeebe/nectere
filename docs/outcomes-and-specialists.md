# Follow a task and understand the team

Start with a worker and an independent verifier. The coordinator can assign other profiles by name when the task or policy calls for them. The default roles describe the first workflow. Starting a swarm alone does not launch two billable sessions.

## Read the result

The dashboard, inline card, command line, Claude TUI and swarm status share a versioned `outcome`. The goal and current result come first. Open **Task graph** to inspect dependencies or work through a task link. Open **Why this team?** to see the current members, inspect matches, count exclusions or search installed profiles. Opening this panel reads metadata. **Discuss in chat** hands the choice to the coordinator. It never launches an agent by itself.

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

## Choose a pilot

Set environment variables on the daemon before starting it. Change one policy at a time. Leaving them unset preserves existing enrollment, verification and wake behavior.

| Variable | Default | Opt-in |
| --- | --- | --- |
| `NECTERE_SPECIALIST_ROUTING` | `observe` records local opportunities without adding a coordinator prompt | `suggest` offers one applicable suggestion. `pilot` assigns entire swarms to observation or release-planning advice by stable hash. `off` stops new routing observation and advice. |
| `NECTERE_GUIDED_REVIEW` | Unset | `1` blocks silent coordinator fallback, loss of named witnesses, reduction of requested review count and weaker strict-family review. Enroll eligible verifiers before retrying. |
| `NECTERE_WORKSPACE_WAKE_POLICY` | `shadow` | `quiet` suppresses eligible informational broadcasts. `legacy` restores the original routing policy. Direct requests and required decisions remain actionable. |

The [catalog](agent-catalog.md) has 42 packaged profiles. All are considered when the advisory rules run. Seven have positive matching rules. The remainder provide a reason for explicit selection. A match needs the right task facts, available host files and applicable policy checks. A descriptor can never confer execution permissions. Required assignments, consent, path reservations and independent review remain live checks. Declining an optional suggestion suppresses it for that decision. Changing generation, applicable evidence or policy can produce a fresh decision.

The default observer keeps up to 1,024 records for seven days in `routing-observations-v1.json` in plugin data, with hashed run and task keys. It coalesces board changes, so it can miss brief transitions. The detail view reports queue drops and evictions. The file contains limited profile, model, timing, review and rework information. It excludes prompts, paths and message bodies. Treat it as local operational data. Turning observation off stops collection, including the background expiry pass. Remove the file separately if existing records must be erased immediately.

Use `GET /api/agents/inventory` to inspect host availability and `GET /api/swarms/{id}/routing` for the operator view. Use `POST /api/swarms/{id}/routing/decline` with the current decision `id` for a voluntary dismissal. A stale ID returns HTTP 409. Existing `GET /api/agents` clients can continue to read the original descriptor format.

### Measure the result

Run `python3 benchmarks/specialist-routing/summarize.py PATH_TO_LEDGER` locally. It counts the first eligible cross-repository planning opportunity in each retained pilot swarm, including passes and declines, by assigned arm. Advice rendered means the coordinator text was produced. A claim is evidence of assigned work. Neither measures whether a downstream worker used the result. Review sample size, dropped records, corrective handoffs, cost and delay before drawing conclusions. Use the [model interface checks](../benchmarks/specialist-routing/README.md) for provider diagnostics.

Automatic specialist delegation remains gated on evidence of benefit and authorization. The [design and mock screens](plans/nectere-outcome-first.md) also describe later evaluation and extension experiments. Concordia still verifies using its built-in method. Optional features follow the [extension contribution criteria](EXTENSIONS.md).

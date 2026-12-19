# Run a task with an independent witness

Start an ordinary local task with two roles when policy allows. A **worker** makes the change. A separately enrolled **verifier** reviews it and cannot be the worker. Your coordinator conversation assigns the task, names the verifier as its witness, and settles the result.

Specialists are optional. All shipped profiles are listed in the [agent catalog](agent-catalog.md), and you can name any of them explicitly with `agent`. Add one when a task fact matches its row, such as a digest to check or several repositories to sequence. A requirement you pin, such as `required_agent`, explicit `witnesses` or a strict cross-family rule, never falls back to a generic member. If it cannot be met, the task waits and status shows what is missing.

## Choose how to start

On a new local root, `nex_swarm_init` uses Cogitamus by default. Give it a `goal_purpose` and any `constraints`. The coordinator signs a graph of read-only tasks. Planning alone does not enroll workers or authorize edits.

Check `nex_swarm_status` for task names, dependencies and acceptance criteria. Enroll the worker and verifier, then claim an existing ready task by name with `nex_task_claim` and pin its `witnesses`. Use `nex_task_create` only for missing work, including any edits you want to authorize. Repeating the initialization call keeps the current plan.

Set `planner: "manual"` on the **first** call when you already have a task list. This starts an empty graph. Remote and child swarms also use manual planning. Both walkthroughs below use manual planning so you can see exactly which tasks and reviews the coordinator creates.

## Guided first task: consolidate a date formatter

Open the plan graph from the swarm card. Before you have a swarm, you can select steps on the example graph without running anything. During a run, check the status on each step and use chat to steer the coordinator. Select a step for details, or open **Progress** for the review record.

This walkthrough follows the request from the README. The verifier finds a midnight regression. The worker corrects it and the verifier approves the second attempt.

```text
/nectere Find a repeated date formatter, consolidate it and add tests for the current output.
```

1. **Start the two roles.** The coordinator calls `nex_swarm_init` with `planner: "manual"` and `guided_review: true` for this local swarm, then `nex_worker_spawn` with one `worker` (`nexum-worker`) and one `verifier` (`nexum-verifier`, read-only, `start_parked: true`). Leave `agent` omitted to use the role defaults. Enroll the verifier independently. Follow any stronger witness count and cross-family requirements.
2. **Pin the review.** The coordinator calls `nex_task_create` for a task named `format`. The acceptance criteria say that invoice and export use one formatter, existing printed output stays the same (including times at midnight), and tests capture the current output first. `witnesses` is set to `["verifier"]`. This pins the reviewer. For stricter projects, name the full required set. Guided review blocks implicit coordinator fallback and silent quorum reductions. Set `NECTERE_GUIDED_REVIEW=1` to apply it across the daemon.
3. **Capture, then change.** The worker claims `format`. It adds tests for the output that exists today, consolidates the two formatters, and calls `nex_work_report` with the patch summary and the test output.
4. **Review finds a regression.** The verifier reads the report with `nex_artifact_read`. A timestamp at local midnight now prints the previous day, because the shared formatter converts to UTC. The verifier submits `nex_witness_review` with `dissent: true` and an assessment naming the case.
5. **Correct on a new generation.** With `auto_settle` the dissent opens generation 2 automatically. Otherwise the coordinator calls `nex_task_resolve` with `outcome: "reject"`, a reason and `auto_reclaim: true`. The worker restores the original time zone, adds a midnight test, and reports again.
6. **Accept the current report.** The verifier reviews generation 2 and approves. The coordinator accepts it, or automatic settlement does. `nex_swarm_status` shows `format` accepted at generation 2. The earlier dissent stays in the history.

**What the review covers.** The approval applies to the generation 2 report. Test output in a report is the worker's claim unless an executable check, such as `nex_verify_run`, ran it. If the code changes later, request a new report and review. An earlier approval does not cover later edits.

| What you observe | What to do |
| --- | --- |
| No review arrives, or the only candidate is the worker | Enroll an independent verifier and name it in `witnesses`. A worker cannot review its own task. |
| Status reports a missing reviewer or quorum | Keep the task waiting. Add an eligible reviewer, or change the policy deliberately. Do not accept around the gap. |
| The task requires a specialist (`required_agent` or `capability_tags`) that no member provides | The task stays unclaimed and `nexum-worker` cannot take it. Enroll a member with that profile, or change the requirement deliberately. |

## Advanced: check an exact digest

In this example, the worker submits a line of release text. The witness checks its digital fingerprint (a SHA-256 digest) against the one you specified. Even a missing final newline changes the fingerprint.

![The worker submits the text, the witness checks its digest, and the coordinator accepts a match. A mismatch sends the task back for another attempt.](images/task-review.svg)

The witness checks the exact text. It cannot tell you whether the release is ready to ship.

### Try the review in Antigravity

Use the native plugin bundle and an Antigravity workspace with Nectere enabled. Start a coordinator conversation. The host supplies each caller's identity. Keep the swarm ID from the first call. The example uses one text artifact and requires no model choice for the verifier.

1. Call `nex_swarm_init` with a title, a `goal_purpose`, `planner: "manual"`, and both `auto_dispatch` and `auto_settle` set to false.
2. Call `nex_worker_spawn` with two members. Give `worker` the role `worker` and brief “Prepare release text.” Give `witness` the role `verifier`, agent `zero-token-gate-witness`, and brief “Check the release digest.” Set `start_parked` on both. The sidecar starts the witness from the installed bundle.
3. Call `nex_task_create` with `name` set to `candidate`, `purpose` set to “Produce the release text,” and `witnesses` set to `["witness"]`. Pass the following JSON as the **string** value of `acceptance_criteria`. It pins the UTF-8 bytes of `release candidate` followed by one newline.

   ```json
   {"artifact_sha256":"cad010577b3105c0634dddc5c37f2ee41e412a89fa1471f96aeeeb0339247854"}
   ```

4. Call `nex_task_claim` with `task_name` set to `candidate` and `assignee` set to `worker`. From the worker conversation, call `nex_work_report` with these arguments.

   ```json
   {"task_name":"candidate","content":"release candidate\n","summary":"Release text for digest verification"}
   ```

5. Inspect `nex_swarm_status`. The witness reads the reported artifact through the sidecar and signs a review for the current report hash. Expect one review by `witness` with `dissent: false`. From the coordinator, call `nex_task_resolve` with `task_name: "candidate"`, `outcome: "accept"` and a reason. The task becomes `accepted`. Run `bin/dag-ctl swarm verify <swarm-id> --pretty` from the installed plugin to verify the signed handoff.

## Recover a review

| What you observe | What to do |
| --- | --- |
| The witness dissents | Read its assessment and check `nex_artifact_read` for the reported slot. Reject the task with `auto_reclaim: true` to assign the next generation. Report the corrected bytes on the new lease and inspect the new review before accepting. |
| The task stays reported | Check the assigned witness and its enrollment in swarm status. The packaged gate witness expects exactly one SHA-256 criterion. For a journaled report, restore the executable and restart the sidecar on the same data directory. It resumes the pending witness review. Confirm one signed review for the original report before settling. |
| A rework task waits on paths | Inspect workspace leases and the owning task. Finish or release the conflicting work, then inspect the rework lease and generation. |
| The sidecar restarted | Open the same data directory. Check swarm status, board sequence, report hash and signed review before resubmitting any operation. Preserve the vault key with its data backup. A missing or corrupt existing key requires restoration from that backup. |
| A remote effect has an unknown outcome | Query the destination using its original operation ID. Keep the allocation and receipt until reconciliation establishes the outcome. |

## Exercise the packaged workflow from source

On the native build host with Go, Python 3 and the Antigravity CLI installed, run `make smoke-package TARGET_OS="$(go env GOOS)" TARGET_ARCH="$(go env GOARCH)"`. This builds the native bundle, validates its public plugin manifest, then drives the packaged witness through authenticated loopback MCP using temporary swarm data. The host conversation identities in this check are test fixtures. The smoke builds a failing Git fixture in a temporary worker worktree. A dissent keeps the dependent task waiting. A corrected generation passes review, unlocks the dependent task, and preserves its pinned input across a daemon restart. The check verifies the signed handoff and finishes the swarm. A successful run prints `ok` for the MCP package.

## Inspect and recover journaled operations

Journaled execution is opt-in. Before enabling it, keep a copy of the guard-capable reader from revision `e2fcc41` and record the SHA-256 of that trusted binary. Run `dag-runner --state-compatibility` on each binary. The rollback reader reports reader version 1, writer version 0, and rollback epoch 1. The journal writer reports writer version 1.

Configure the sidecar with these values, replacing the path and digest with the ones for your installation.

```sh
export NECTERE_OPERATION_JOURNAL=1
export NECTERE_ROLLBACK_GUARD_BINARY=/opt/nectere/rollback/dag-runner
export NECTERE_ROLLBACK_GUARD_SHA256='replace-with-trusted-64-digit-sha256'
```

The writer checks the pinned binary before opening the data directory for updates. After the first versioned operation, writable startup requires a compatible writer. A deployment launcher must enforce the rollback floor if it can select binaries that predate the guard.

Stop the sidecar before taking a filesystem backup. Copy the whole data directory, including the journal, artifacts, vault keys, board files and SQLite files with their WALs. Per-tree SQLite layouts also need the root database and child ownership markers. For a PostgreSQL deployment, capture a consistent database backup at the same stopped checkpoint and retain its connection configuration. Restore to a separate directory first.

Run the current package's inspector against your copy.

```sh
sidecars/dag_runner/dag-runner --inspect-operations /path/to/copied-data
```

Each row identifies the operation, swarm, task, last durable stage and outcome. A confirmed record has the required receipt and projection for its operation kind. For an unknown or quarantined operation, keep its original ID, allocation and supporting data. Compare the signed protocol or destination receipt before authorizing further work. A restarted writer can adopt matching receipts. Keep the newer writer available while outstanding records require it. The guard-only binary refuses writable startup on this data. Restoring an earlier backup also requires reconciling external work performed after that backup.

## Executable member scope

The sidecar launches commands from the installed plugin's `bin` directory with a minimal environment. They run with the sidecar's operating-system permissions in the member worktree or workspace. A token scopes sidecar calls to the live enrollment. The gate witness accepts a single pinned artifact digest for automated task review. General board notices can wake observational members. Proof verification and actuation require their own structured requests and authority checks.

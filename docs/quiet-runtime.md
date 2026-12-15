# Workspace wake policy and human decisions

A workspace broadcast is recorded even when it does not wake a coordinator. A member wake and a request for human attention are independent decisions.

## Pilot quiet broadcasts

Set `NECTERE_WORKSPACE_WAKE_POLICY` in the daemon environment and restart the daemon. An unset or unrecognized value selects `shadow`.

| Value | What happens |
| --- | --- |
| `shadow` | Keep current routing and count candidates that reach the wake router or are already suppressed. |
| `quiet` | Record eligible workspace FYIs on the board with silent metadata and spend no wake quota. |
| `legacy` | Keep original routing without collecting candidate counts. |

An eligible message declares `intent=fyi`, targets all sessions, has no member target or mention, and carries a known false wake flag. A new local producer includes the flag for declared intents. Peers negotiate `comlink/workspace-wake-v1` before signing this field. Missing wake metadata retains legacy behavior. Explicit wake requests, opt-in `any` recipients, direct messages, hazards, handoffs, leases, reviews and ballots retain their existing handling. An explicit silence request or exhausted thread lifetime still wins.

Inspect `wake.workspace_decisions` in the telemetry snapshot. The shadow counters `shadow.broadcast_fyi.routed` and `shadow.broadcast_fyi.already_suppressed` measure routing eligibility. Compare them with `quiet.broadcast_fyi.board_only` during a pilot. Use existing dispatch outcomes and wake-to-step timings to measure actual delivery. Roll back to `legacy` if required work goes missing or the time to progress worsens.

## Dashboard and workspace refresh

When a swarm supplies its shared note count, the dashboard can update the badge without downloading the blackboard. Open the tab to load the notes. Reopening a question retains the draft only for the same swarm, decision and revision. A revised question starts empty.

Periodic workspace refresh batches unchanged repository fingerprints for each eligible peer. A new or changed repository still sends a full announcement. These refreshes do not request a model turn. See the [local measurement and scale proposal](scaling-cooperation.md).

## Answer a pending decision

Use the authenticated dashboard or a current client. A notification can be hidden while the underlying decision remains pending. An explicit acknowledgement of a non-permission human escalation (`budget_threshold`, `effect_quarantined`, or `custom`) closes that escalation; coordinator-only outcomes (`rework_exhausted`, `accord_deadlocked`, `spec_defect*`, `accord_refused`/`hold`/`renegotiate`) stay with `@coordinator`. A permission can only be granted for the observed host step and input. Verification runs again immediately before reserving the action.

Interactive clients post to `/api/swarms/{id}/attention/{eventId}`. Copy `expected_revision` from the displayed event's `revision`, generate a unique `request_id` for that action, and include the existing `allow` and `answer` fields or structured `answers`. An explicit `false` denies a permission. Never infer a response from a missing field.

* Reuse the same request ID and identical payload if the HTTP acknowledgement is lost. A completed request returns success again while its receipt remains in attention history.
* HTTP 409 includes the current swarm and outcome. Refresh the decision before acting. Never attach an old answer to a newly fetched revision.
* A pending event marked `decision_state=submitting` may already have reached its host. Check the originating host if it remains unresolved. Nectere holds uncertain submissions across restart and will not repeat the host action automatically.
* If a client lacks revision support, use the current dashboard. Signed Comlink action cards use their nonce to bind a reply to one revision. Transient prompt delivery failures are retried up to three times using the same card. Failed delivery never resolves the pending request.

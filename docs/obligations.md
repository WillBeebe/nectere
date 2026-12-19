# Carry signed obligations into Nectere scheduling

The swarm manager can reserve work for the person or agent who agreed to perform it. A model change keeps the worker public ID and its obligations. A signed delegation can change the performer while the original owner stays liable. The operator binds each local swarm identity to a ledger member. A model name, conversation ID or task request cannot supply this binding.

## Claim rules

The gate runs on new claims in the listed swarms. Directed assignments, batch requests, next-ready queues, automatic dispatch, retries and witness swaps that issue a fresh lease all use it. The ordinary witness, capability, quota and path checks still apply. Existing leases and recovery of previously committed claims keep their original authorization.

| Verified state | Effect on a new claim |
| --- | --- |
| Worker absent from the protected roster | Deny |
| Outstanding capacity charge | Deny all work for that member until every charge has a referee-signed forfeiture |
| Open or broken duty | Reserve matching terms for its current performer. That performer can take only their highest priority duties. Equal priorities remain eligible |
| Pending delegation or transfer | Freeze the task and retain its priority against the current performer until the proposal resolves |
| Delivered or reviewed | Keep the task unavailable while the outcome is pending. Release the performer's priority reservation for that duty |
| Completed, forgiven or abandoned | Release the reservation. The ledger retains the outcome |
| No reserved task and no priority or capacity restriction | Apply normal scheduling |

Priority runs from 1 to 100. The maximum is taken over the member's full admitted history across protected swarms. A high-priority task with unsatisfied dependencies can deliberately hold lower priorities. Check reachability and worker capabilities before admission. A failed delivery can return as repair work with its original terms.

A false confirmation costs the confirming creditor a slot when an independent referee signs a failing assessment. Only the referee can attest to a specific lost slot using a distinct evidence digest. A denied claim, retry or local task result never generates a forfeiture, repair or ledger signature. Keep the evidence and independent review process available to the signers.

## Prepare a snapshot

Use Linux or macOS with a private local data directory supporting locks and durable rename. Drain the existing manager before activating protection. Scope the ledger to work that this scheduler should honor. Leave both environment variables unset on data roots that have never used this feature to preserve normal scheduling.

Use the bundled `bin/nectere-obligations` or build it from the Nectere checkout. Use the normalized task record from the swarm snapshot after task creation.

```sh
umask 077
# For a source checkout
go build -o bin/nectere-obligations ./cmd/nectere-obligations
bin/nectere-obligations --version
bin/nectere-obligations terms -swarm "$SWARM_ID" < task.json
```

The returned `terms` digest binds the swarm, task name, purpose, acceptance criteria, scope, verification method pins, cost tier, required agent, capabilities, path permissions, outputs, declared dependencies, gates and context references. It survives changes to claim generation, model, assignee, witness selection and effective dissent policy. The Nexum task protocol governs witness and review policy independently. An edited declaration can change the digest.

Have the responsible member sign `Originate` with those terms and a priority through the Nexum obligation store. Keep signing keys with their owners. Independently approve the expected head and prepare a private `trust.json` with these fields.

| Field | Source |
| --- | --- |
| `spec` | Exact Nexum `obligation.Spec` with nonce, policy commitment, ordered public members and independent referee ID |
| `head` | Trusted nonempty final entry ID from the independently checked history |
| `bindings` | Array of objects containing `swarm_id`, `worker_id` from that swarm member's `public_id`, and `member_id` from the ledger public identity |

One worker maps to one member per swarm. A referee cannot claim work. List every worker who may claim in each protected swarm. Check the exact swarm IDs against the manager's data root. Unlisted swarms, including child swarms, retain normal scheduling. Bind each child explicitly when it must participate.

```sh
bin/nectere-obligations build -store "$LEDGER_DIR" -trust trust.json -out admission-001.json
```

Build reads a verified Nexum store and checks the expected head, signatures, authority, bindings and uniqueness of active task terms. It creates a fresh private file and prints the head, entry and binding counts, and SHA-256 pin. Keep the pin in independently managed runner configuration. The trust file limit is 8 MiB, the manifest limit is 64 MiB, and task input is limited to 1 MiB.

## Verify and activate

Use the independently approved pin with the absolute manifest path.

```sh
export NECTERE_OBLIGATIONS="$PWD/admission-001.json"
export NECTERE_OBLIGATIONS_SHA256="$APPROVED_PIN"
bin/nectere-obligations verify
bin/nectere-obligations due -swarm "$SWARM_ID" -worker "$WORKER_PUBLIC_ID"
bin/nectere-obligations check -swarm "$SWARM_ID" -worker "$WORKER_PUBLIC_ID" < task.json
```

Use `due` when a new worker arrives or a claim is blocked. It selects the member through the named swarm and reports that member's ledger-wide priorities, open roles and exact unpaid ruling IDs. Each ID in `unpaid` names the ruling a referee must cite in `Forfeit` after independently verifying a lost slot. A closed or forgiven duty can still leave a cost. The output excludes other identities, task descriptions and evidence. Keep this metadata private.

For `check`, inspect the JSON `eligible` boolean and any `reason`. A successful command means the check ran. The offline commands neither consult nor advance the manager's admitted head. They can explain a candidate snapshot before a restart.

Set both variables (or `NECTERE_OBLIGATIONS_CONFIG` pointing to an independently managed private JSON file containing `{"path":"/abs/admission-001.json","sha256":"<pin>"}`) on the actual `dag-runner` process and start it with the intended `NECTERE_DATA_DIR`. First admission durably records the count, head and bindings under `obligations.v1/frontier.json` in that root. One manager holds the directory lock for its lifetime. A missing pin, invalid history, missing frontier, fork, rollback or removed or reassigned binding stops startup. New bindings may be added. Keep the same public worker identity across model changes.

**Refresh is explicit (live `SIGHUP` hot-reload or restart).** After a delivery, repair, ruling, forfeiture or other change, update the trusted head, build a fresh snapshot file, and verify it with the new SHA-256 pin:

- **Live `SIGHUP` hot-reload (no daemon restart):** When `dag-runner` runs with `NECTERE_OBLIGATIONS_CONFIG=/path/to/obligations-pin.json`, atomically replace that private pointer file with the new `{"path": "...", "sha256": "..."}` and send `SIGHUP` (`kill -HUP <dag-runner-pid>`). `dag-runner` keeps holding the `obligations.v1` directory lock, verifies the new manifest and full history against the pin, durably advances `obligations.v1/frontier.json`, and atomically swaps the active policy only after the frontier commit succeeds. If the reload fails (bad pin, invalid signature, fork, rollback, or removed/reassigned binding), `dag-runner` logs the error and retains the previous verified snapshot.
- **Cold restart:** When using `NECTERE_OBLIGATIONS` and `NECTERE_OBLIGATIONS_SHA256` directly in process environment, drain and stop the runner, update both values, and restart.

Changes to the source store or a received Comlink packet alone cannot change scheduling. Replaying the identical prefix is safe.

Back up the frontier, manifest, independent pin and authoritative ledger together. Restore them against a separately retained checkpoint. Replacing the entire data root and its trusted configuration with older copies can defeat local rollback detection. A local lock protects one data root. It provides no distributed coordination between hosts with separate roots.

## Exercise the complete handoff

Run this from the repository root on Linux or macOS with Go 1.26 or newer.
The exercise uses temporary data directories, disposable signers and two
encrypted in-process calls. It never contacts a model or an existing swarm.

```sh
go test -race -count=1 -v -run 'TestInitiativeAcrossComlinkAndNectere|TestObligationClaimAfterRestart' ./cmd/nectere-obligations ./internal/swarm
```

The [two-way example](https://github.com/WillBeebe/nectere/blob/main/cmd/nectere-obligations/roundtrip_test.go) takes a
private question through owner approval, delegated delivery, an incorrect
confirmation, independent verification, an enforced capacity cost, a repair
and the return call. The [manager test](https://github.com/WillBeebe/nectere/blob/main/internal/swarm/obligations_test.go)
exercises real claims, restart, retry and lease release. See the
[Nexum rules](https://github.com/WillBeebe/nexum/tree/main/obligation) and
[Comlink transfer protocol](https://github.com/WillBeebe/comlink/tree/main/obligations)
for signing and transport boundaries.

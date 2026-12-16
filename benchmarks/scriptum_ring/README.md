# Codex and Scriptum ring trial

Run one closed round of simultaneous edits with [Codex](../../docs/codex.md) for storage and [Scriptum](../../docs/scriptum.md) for the edit protocol. Each of 20 local OS processes has its own heap, Comlink handset, storage key and 50 synthetic signing agents. The parent process owns a disposable checkout and never reads a writer's private key. The trial uses private Unix sockets on one machine. It needs no model, real phone identity, external exchange or Fari checkout.

## Run and verify

From the Nectere root, on a host that allows private Unix sockets, run

```sh
go run ./benchmarks/scriptum_ring -nodes 20 -agents 1000
```

The command prints a fresh output directory and revision. Keep the printed revision independently. Use them in place of `DIR` and `REVISION` below.

```sh
go run ./benchmarks/scriptum_ring -verify DIR -revision REVISION
git -C DIR apply --reverse --check tokens.diff
git -C DIR apply --stat tokens.diff
```

The directory contains the published `tokens.go`, one `tokens.diff` and a `proof.json` with the public plan, signed decisions, quorum certificates, writer confirmations and accepted Nexum handoff. The verifier regenerates the known original fixture and expected result and checks both artifacts and the current file. It never writes. The revision is specific to that run. Fresh nonces and keys change the proof even when the diff is identical.

## What the test exercises

1. Enroll hosts and writers over private parent pipes. Pin the exact base, task generation, integrator, witness, writer list and host keys. Each node constructs the same [4,096-partition ring](../../codex/ring.go). Assign each author stream to three distinct logical failure domains. The trial treats processes as distinct domains for placement only.
2. Connect a single answered binary v2 Comlink call per host pair. The supervisor waits until every writer goroutine is ready before releasing the round. Each writer replaces a different literal on the same base with a Fari text token in the range `0xfd00` through `0xfdff`. Every proposal binds the signed reason and exact preimage to a Nexum decision.
3. [Replicate](../../codex/replicate.go) in bounded batches. Two pinned owners must sign the exact record digest and two must confirm installation of the certificate. The healthy trial additionally requires all three copies. A store rejects a different proposal for an occupied writer slot. Identical retries can complete a partial replication.
4. All nodes [gather](../../codex/node.go) certified records over Comlink, with fallback to alternate owners. Each [reviews](../../internal/scriptum/ring_draft.go) every signature and independently computes the same ordered revision, text, provenance and patch. Intersecting byte ranges or two inserts at one gap hold their connected group. Other edits stay visible in the preview. Any unresolved conflict, missing author or missing final signature blocks sealing.
5. The integrator gathers signatures over the reviewed revision via Comlink. A distinct synthetic witness key approves after artifact replay using a [test-only Nexum task](../../internal/scriptum/ringtest/handoff.go) on the integrator process. The parent stops and checks every child, replays the submission without any live node, verifies the handoff and exact artifact digests, checks Go syntax and compares against an independent expected result. It publishes with a same-directory rename and checks that a second apply fails. The temporary directory is exclusive to the supervisor. Production callers must hold the checkout lease.

## Observed single-round run

One local run with 1,000 agents, 20 processes and 190 encrypted calls produced 3,000 certified copies, 20 matching reviews, 1,000 writer signatures and one file replacement. The measured phases were as follows.

| Phase | Elapsed |
| --- | ---: |
| Enroll, listen, connect and arm | 258 ms |
| Sign and replicate | 474 ms |
| Fetch and review on all nodes | 998 ms |
| Confirm | 11 ms |
| Seal, witness, shut down, replay and publish | 599 ms |

The measured phases totaled 2.34 s, excluding compilation, initial process launch and final proof export. The patch was 48,100 bytes and the exported proof was 1,809,367 bytes. Git reported 1,000 additions and 1,000 deletions. The patch SHA-256 was `7145280d8a883040dee1941d7cf129d8dae81cf4f4ac2dd20c583bf28c994b90`. A separate 20-process race-enabled trial also passed. These timings describe a single synchronous burst on one machine. They do not estimate sustained throughput or WAN latency.

## Boundaries and follow-up tests

The Go API accepts 3–100 host identities and up to 4,096 writers subject to a 16 KiB encoded proposal limit and an 8 MiB total evidence limit. The first milestone uses one immutable signed decision per writer. It requires a complete roster at closure and fetches the full round for every reviewer. Production membership, continuous streams, background repair, conflict resolution across rounds, remote MCP admission, persistent fencing and automatic failover remain in the [design](../../docs/plans/scriptum-ring.md). Never rejoin an empty store to a lost live session. Start with new keys and a fresh plan after a total loss.

```sh
go test -race ./codex ./internal/scriptum/... ./benchmarks/scriptum_ring
go run -race ./benchmarks/scriptum_ring -nodes 20 -agents 1000
python3 benchmarks/scriptum_ring/model.py
python3 -B -m unittest discover -s benchmarks/scriptum_ring
```

The Python model estimates ten-minute capacity with synthetic 4 KiB payloads. Its decimal fixture keys and traffic assumptions differ from the live Go trial.

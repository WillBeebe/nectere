# Scaling cooperation across independent sites

The first useful question for a large network is “Can someone I trust reproduce this build?” The person asking should get an outcome, a link to the evidence and a decision if something went wrong. Finding a second machine should never require joining a global swarm.

## What runs today

A local coordinator owns the task and review. The [cooperation CLI](COOPERATION_CLI.md) can match signed Forum listings against approved, online Comlink peers. Its live snapshot has a 256-peer cap and explicitly reports incomplete coverage. Treat that as a local view.

Periodic workspace refresh now groups the digests of unchanged repositories by eligible peer. New or changed state still travels as a full announcement. If a receiver lacks one digest, it can request just that repository. Peers that omit or ignore the selector retain full recovery. Prefix filtering and peer eligibility still apply. A digest updates neither task authority nor the evidence for a release.

The local fake-handset test compares the same warm circuits with 32 repositories and 64 approved peers. Each fingerprint has 24 hexadecimal digits. The measurement excludes initial announcements, responses and transport overhead.

| Refresh path | Messages | JSON payload |
| --- | ---: | ---: |
| One digest per repository per peer | 2,048 | 423,936 bytes |
| Grouped by peer | 64 | 199,744 bytes |

Reproduce with `go test -count=1 -v -run '^TestWorkspaceRefreshTraffic$' ./internal/comlinkbridge`. The test checks the recipient and the complete fingerprint-to-digest map. Larger batches split at the frame budget. The result measures message overhead in a local fixture. The number of digest entries still grows with peers times repositories.

## What I would build next

Keep the machine list, graph, transcripts and prompts at the owning site. Expand the ecosystem by exchanging narrowly scoped work and receipts. The following steps are proposed.

1. **Find a candidate.** Publish short-lived, signed regional summaries of capabilities and available capacity. Query a bounded number of trusted directories for a small shortlist. If a rare capability is absent, return an explicit partial result and allow a second bounded search. Cache revisions so an older listing cannot silently replace a newer one.
2. **Admit the work locally.** Each side checks allowed counterparties, approved inputs, data location, cost and time limits. A listing grants no execution permission. Bind the [offer](../internal/exchange/offer.go) to an input digest, task generation, provider and expiry. Use the [existing admission path](../internal/fabricaadmit/admitter.go) for the lease and budget record. Keep the coordinator and settlement local.
3. **Move only what is needed.** Use content digests and resumable transfer for approved inputs. Reuse prior receipts only when the source, recipe, toolchain, platform and policy match, the proof verifies and the task permits reuse. A fresh independent reproduction must still run independently.
4. **Return a verifiable outcome.** Have the second site build from the pinned inputs and return the signed result. Compare outputs through the [reproduction workflow](COOPERATION_CLI.md#reproduce-a-build). Separate acceptance, transfer and publication on the card. A disconnected site leaves a visible pending result. Reconcile the durable attempt before retrying an uncertain side effect.

## Pilot and stop conditions

Start with a local owner, one Hetzner site and an intermittently connected witness. Use public fixtures. Disconnect a peer after it accepts a job, drop a receipt, expire a listing and change one input. Verify that the owner stays usable, mismatches block acceptance, stale results cannot settle a new generation and retries never duplicate a charge or publication.

Increase simulated sites tenfold per round while holding the per-request fan-out budget fixed. Measure candidate recall against an exhaustive offline reference, bytes per accepted result, time to first eligible answer, p95 settlement time, idle model turns and cost. Report rare capabilities separately. Stop expansion on a missed required decision, duplicate effect, incorrect acceptance or unbounded fan-out. Keep directory access optional so disabling the pilot leaves local work intact.

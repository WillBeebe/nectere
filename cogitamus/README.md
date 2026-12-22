# Shared experiment libraries

Use the same Go calls in a trial and in its replay. The decision rules ship as Fari 4 and generated pure Go. Experimental policies are opt-in. The resident swarm readers use the shared graph traversal and voting rules by default. An experiment result alone grants no authority to deploy a route, change the planner or write to a shared memory bank.

## Find a previous result

With sibling checkouts, run the following from the Nectere root.

```sh
(cd ../memoria && go run ./cmd/lessons -room coding -find rework)
(cd ../memoria && go run ./cmd/lessons -find shortcut)
./cogitamus/verify.sh
./cogitamus/verify.sh --full
```

Set `MEMORIA` and `COGITAMUS` to use other checkout paths. The short check verifies the Memoria evidence catalog against the three working trees, checks study coverage and runs a [cross-repository test](testdata/transfer_test.go) in a temporary Go module. That test uses two historical reader records and a constructed conflict. It checks consultation, shortlist limits, withdrawal and continued reads from an older snapshot. A recommendation never becomes a bank observation.

The full check also runs the [native Nectere suite](../experiments/latent-coordination/cogito/verify.sh), the Cogitamus base and lab checks, Memoria replay, vet and the complete simulated routing panel. It builds a temporary Memoria executable from the selected checkout so Cogitamus can test publishing and recovering lessons. It compares Fari sources with their generated Go when `faric` is available. Use a populated Go module cache and the corresponding study archives. The script runs offline. A missing fixture fails verification. No model training service is required.

## Where to start

| Need | Library | Evidence and limit |
|---|---|---|
| Find a finding or a negative result | `github.com/WillBeebe/memoria/lessons` | `Find` returns scoped findings with the primary evidence path. `Check` verifies the original evidence and restricts reuse to the recorded room. A baseline applies to its named task only. |
| Speak to a local memory graph | [Meaning model](meaning/README.md), [recall operations](recall/dialogue.go) and [Fari authority](recall/policy.fari) | The [private voice preview](../experiments/latent-coordination/cogito/continuum/README.md) uses separate banks with opt-in signed transfers. Template replay measures composition after reload. Free speech has a separate error surface. |
| Compare transcript parsers | [Frozen Go inference](frames/model.go), [Fari preview](../experiments/latent-coordination/cogito/continuum/scale/policy.fari) | The [scaling study](../experiments/latent-coordination/cogito/continuum/scale/billion/README.md) replays 745K, 20M and 1B predictions. The 4 GB model requires explicit loading and has no authority to change memory. |
| Choose a memory path under a read limit | [Search](lookahead/search.go), [Go training](lookahead/learn.go) and [Fari decisions](lookahead/policy.fari) | The [spoken search study](../experiments/latent-coordination/cogito/continuum/lookahead/README.md) accepts any qualifying item explicitly. Reversed clues hurt learned ordering. Use an authorized snapshot and keep the proof. |
| Reconsider a spoken location request | [Go interpretation gate](reconsider/gate.go) and [Fari choice](reconsider/policy.fari) | In the [BF16 H100 study](../experiments/latent-coordination/cogito/continuum/scale/reconsider/README.md) a text-only control matched the combined system on the original panel. The harder speech challenge exposed confident wrong choices. Keep offline. |
| Run concurrent memory queries | [Query panel](parallel/panel.go), [Fari votes](parallel/policy.fari) and [bounded reads](lookahead/lanes.go) | The [24-path CPU study](../experiments/latent-coordination/cogito/continuum/scale/parallel/README.md) measures 10,000 requests. Small read budgets favor narrow waves. On fresh speech a single classifier beat majority voting. |
| Review dependencies in a swarm | [Bounded lookahead](lookahead/dependencies.go), [signed readers](../internal/cogitamus/explore.go), [conditional votes](parallel/votes.go) and [Fari reconsideration](reconsider/policy.fari) | [Planner and worker integration](../docs/experiments.md) uses the resident graph models. [Replay](../internal/cogitamus/explore_swarm_test.go) checks memory and rework parity on the original frontier. The [paired repair study](../experiments/latent-coordination/cogito/memory/experience/readers/README.md) records each reader call and checks what reached the coder. |
| Choose a source, adapt to drift or limit exploration | `github.com/WillBeebe/memoria/routing` | Use `Ledger` for complete, matched grades. Use `Reader` for the eight-topic simulation with selected-source feedback. Keep separate state per room. See `docs/retention.md` in Memoria. |
| Teach or check a peer | `github.com/WillBeebe/cogitamus/teaching` and `review` | Reconstruct the fixed rule, check coverage and separate independent support from repeated reports. Review inherited or expanded models on a reserved panel. See `lab/LESSONS.md` in Cogitamus. |
| Choose whether to wait or consult | [draft](draft/draft.go) and [Fari](draft/policy.fari) | Only the eight-choice [long-draft study](../experiments/latent-coordination/cogito/live/when/experts/adaptive/horizon/endurance/README.md) has this input contract. |
| Discount stale grades | [forgetting](forgetting/README.md) and the [coding trial](../experiments/latent-coordination/cogito/memory/experience/adaptive/PROTOCOL.md) | Filter up to 16 ordered independent grades per source. The coding trial uses only earlier closed waves and keeps an unassisted arm. |
| Transfer a path or predict demand | [graph](graph/paths.go), [snapshots](graph/index.go) and [shortcut learner](graph/shortcut.go) | Share the role order and vocabulary version. Missing edges, wrong answers and ambiguous source examples are distinct. |
| Budget a search or retain a lesson | [search](search/README.md) | Use stable moves, charge interrupted work, reserve independent games for adoption and keep the simple pacing control. The seven-turn pause failed replication. |
| Decide when to speak | [turn](turn/README.md) | Supports a two-number correction grammar. Only one archived input supports independent audio timing checks. |
| Forecast task time or rework | [experience](../internal/cogitamus/experience), [Memoria bridge](../internal/cogitamus/memoria) and [rework](../internal/cogitamus/rework) | These Nectere runtime adapters remain internal. On the flagged repairs rework fell from five rounds to three. [The study](../experiments/latent-coordination/cogito/memory/experience/rework/README.md) bundled two interventions. |

Import the packages in this directory under `github.com/WillBeebe/nectere/v2/cogitamus/`. The three modules keep independent release cycles. The local transfer test avoids dependencies on unpublished versions.

### Draft routing

Load the pinned [weights](../experiments/latent-coordination/cogito/live/when/experts/adaptive/horizon/endurance/weights.json) with `draft.Load(weights, "history")` or `"snapshot"`. Feed `Step` only observed checkpoints in order, starting at 1,024, 2,048 and 4,096 tokens. An early stop can have fewer probes. A wait grants one further milestone up to 32,768. Stop on a call or finish. The caller owns external budget limits, any actual model call and validation of the answer. The [test](draft/draft_test.go) compares both policies to 120 archived cases. A simpler low-confidence rule matched the best score after the fact. Include it on a new panel before drawing a model-selection conclusion.

### Graph memory

[The scale experiment](../experiments/latent-coordination/cogito/generics/scale) now uses the [path codec](graph/paths.go) and [resolution rule](graph/policy.fari). Four roles through nine hops give 349,524 possible nonempty programs. Accepting a unique candidate still requires a compatible vocabulary and independent checks. Indexing a known edge and discovering an arbitrary relation have different costs.

Use one `graph.ShortcutLearner` per agent for a stable mapping of 128 local routes. Take `plan := learner.Plan()` before reading this round. Map `plan.Keys(graph.ShortcutLearned)` to paths on the current snapshot. After the round, call `learner.Observe(plan.Round, requests, changed)` once. Each changed route must be invalidated independently of the prediction. `Snapshot.Revise` copies the index and starts a fresh bounded FIFO cache. Existing readers can finish on the previous snapshot. Batch revisions to amortize the copy.

The [shortcut replay](graph/shortcut_test.go) scores dedicated eight-slot caches against identical requests, charging fills and refreshes. The learned policy saved 45.09% of traversals and the exploratory selector saved 47.17% on those same traces. These are simulated traversal savings. The selector needs fresh validation. Always compare a complete destination table when it fits.

## Carrying the next result forward

Update the [protocol register](../experiments/latent-coordination/cogito/PROMOTIONS.md) for new Nectere protocols. Keep prior archives intact and add a scoped record to `lessons/records.json` in Memoria. Include the counterexample, the primary evidence digest and any implementation. Separate measured outcomes from forecast votes, fitting examples and evaluation cases. Add a regression case for the expected decision and for a case where the intervention should stay off. Then run the full check.

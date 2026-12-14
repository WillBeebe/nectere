# Nectere consolidation after P25

**Design recorded on 2026-12-14.** Hold dependency versions steady, establish a fast local test loop and start with four independent code changes. Simplify the first-run experience in parallel. Keep every shipped interface working through these changes. Review feature retirement separately so a decision about a rarely used capability never blocks a useful refactor.

The [P25 checkpoint](swarm-p25-checkpoint.md) established who owns mutable records and how operations survive restart. The next goal is to make common changes local. A change to tier aliases should touch one policy package. A new executable role should have one launch contract. A new host bundle should reuse an existing set of binaries.

## Implementation checkpoint

The working tree based on `2186dbb` includes the signed extension migration. The sections below record the original proposal and its acceptance criteria. The current implementation differs from those estimates in these ways.

| Area | What changed |
| --- | --- |
| File growth | The [hook](../../cmd/nectere-hook/file_length.go) and worker instructions apply across projects. [PR reporting](../../.github/workflows/structure.yml) uses the same [source filter](../../internal/activeconv/source_lines.go). An oversized file does not fail CI. |
| Compatibility | The [API check](../../cmd/internal/repocheck/main.go) compares compiled method sets against the merge base. All 269 previous exported Manager methods are present. Eight additional methods expose Decisions policy, isolation and telemetry. |
| Swarm | Placement owns tier rules and selection, routing owns ranking, and views owns graph calculations. Lifecycle holds surgery and effect transitions. Lineage checks delegation and pruning. Commitment owns proposal policy, cache eviction and proof assembly. The manager still owns locking, external calls and persistence. |
| Size | Hand-written production Go files of at least 1,500 lines under `cmd` and `internal` went from 50 to zero. Root swarm production code went from 70,672 lines in 93 files to 69,355 lines in 130 files. The executor is 958 lines, Accords 544 and lineage 1,120. The two remaining advisory entries are the unchanged dashboard stylesheet and site script. |
| Hosts | [Shared rendering](../../cmd/internal/plugingen/plugingen.go) serves Claude and OpenCode. Both use the [agent catalog](../agent-catalog.md). The [ecosystem guide](../ecosystem.md) covers optional services. |
| Build | The migration leaves 14 Go commands per command set and one nested TUI build. The six native targets need 29 Go builds together, compared with 85 separately. Eight built-in descriptors use typed `nectere-exec` roles. Two signed helpers keep their own commands. Compatibility binaries remain available. |
| Wakes and dashboard | A single hub decorates the client during startup. [Generation](../../internal/server/wakegen/generate.go) preserves 512 capability combinations in a separate file, leaving 814 hand-written lines in the wake implementation. The dashboard serves 22 ordered modules with live reload. |
| Dependencies | The [review schedule](../dependencies.md) covers ten sibling modules, including the extension module. CI verifies both module graphs and checks the extension compatibility window. The release job depends on these checks and live cryptography. |

### Local measurements

These counts compare a clean export of `2186dbb` with the integrated checkout, including the concurrent extension work. They count physical lines, including comments and blanks, and exclude `testdata`. The changes make individual files smaller. Total Go source grew.

| Scope | Before | After |
| --- | ---: | ---: |
| Production Go under `cmd` and `internal`, including generated code | 313,115 | 320,069 |
| Generated Go in that total | 0 | 4,926 |
| Test Go under `cmd` and `internal` | 194,720 | 208,761 |
| Claude TUI production Go, separate module | 7,391 | 7,411 |
| Claude TUI tests | 2,321 | 2,321 |
| Dashboard JavaScript | 19,322 | 19,591 |

Two 832-line generator implementations became one 834-line shared implementation. The Comlink virtual mesh moved to a [479-line test file](../../internal/comlinkbridge/packet_router_virtual_mesh_test.go). The generated wake table preserves the optional driver interfaces. Product features and legacy role entry points were retained.

Darwin/arm64 checks covered the six host archives and all their executable inventories. A parallel build of the 14 shared commands matched the serial binaries byte for byte. For Darwin and Linux on arm64 and amd64, the standalone and combined dry runs emitted the same commands before and after replacing the repeated recipes with one Make rule. The 29-build count measures invocations. Wall time and installed size depend on the cache, toolchain and signed helper payloads.

| Darwin/arm64 host | Archive MiB | Staged files MiB | Executables |
| --- | ---: | ---: | ---: |
| Antigravity | 91.81 | 211.78 | 16 |
| Codex | 67.21 | 176.18 | 16 |
| Cursor | 67.22 | 176.23 | 16 |
| Claude | 70.35 | 184.27 | 17 |
| Claude Desktop MCPB | 67.26 | 176.22 | 16 |
| OpenCode | 67.23 | 176.27 | 16 |

The clean-cache run resolved 37 root and 35 TUI dependencies. Both modules passed verification and tidy checks. All six consumer suites passed, including signed handoff and extension integration. The root graph gained only the extension module. The TUI graph was unchanged.

The repository-wide short race run reported no data races. The hook import check failed and the supervisor upgrade test timed out. Both packages passed separate race reruns after moving the line counter to the existing hook dependency. The dispatch, stop-guard, read-only worker and watchdog fixtures each passed 25 focused runs and five race-enabled runs. These tests now control lease delivery and observation order explicitly.

The native soak passed all six checks in 141 seconds. It covered 257 members, 252 tasks, 12 swarms, depth eight and 252 verified handoffs. All eight engines in the soak ran 20 turns each through the packaged commands. The slowest command's 95th percentile was 9.373 ms. Separate non-short tests passed for fresh 3,072-bit key generation, all three two-of-three authority subsets and sealed voting with restart and offline verification.

Use `make test-swarm-fast` for eight policy packages. The timing helper's original five-package preset had a 0.96 second median over three warm-build runs.

The final root swarm run passed 623 top-level tests in 108.8 seconds with `-short -count=1`. Only the separate scale soak was skipped. Three successful runs during stabilization took 203.2, 128.6 and 108.8 seconds, with a median of 128.6 seconds. Two intervening runs exposed ordering failures in the read-only worker and watchdog tests, which were fixed before the last run. The reference run stopped before completion, test fixtures changed and machine load varied. These measurements cannot establish a percentage improvement.

### Signed prompt transition

Three native profiles are signed mirrors. Editing the mirrors breaks registry verification. The four generated hosts and overlays use [reviewed profile text](../../internal/profiletext/proposed) only for the exact signed input digests. A changed input goes through unchanged and must pass the prompt checks. The native Antigravity copies retain the release wording and the old concierge limits until the companion packages are republished.

The [companion patch](nectere-extensions-profiles.patch) applies to `nectere-extensions` at `27ebb9b` and contains the three reviewed source edits. Follow [the signed publishing process](../EXTENSIONS.md), refresh the lock and mirrors, then remove the temporary [render adapter](../../internal/profiletext/profiletext.go) and regenerate the four bundles. Verify the extension snapshots, registry, overlay and package checks together.

### Release integration

The v1.9.0 merge includes upstream changes through `468ffdb`. The measurements above describe the consolidation checkpoint before that merge. The release keeps the signed extension migration from `ceb9de2` and the subsequent Comlink routing, cost accounting and DAG changes. Parent coordinators can adjust models during remote tasks. The safe-step and minimum-rank checks still apply.

Upstream reduced the Decisions surface to seven hooks. It removed `ask_question`, `goal_gate`, `wake_router` and `perm_triage` from Decisions evaluation. The corresponding user-facing question, goal, wake and permission operations remain available.

### Decisions and test modes

Dissent triage defaults to shadow evaluation. To opt into active notices, include `dissent_triage` in the active hook list, for example `NECTERE_JEV_ACTIVE_HOOKS=cost_router,dag_reflex,dissent_triage`. Changing the trial flag alone cannot enable a hook excluded by the local runner. Monitor evaluations and notices per eligible dissent with `Manager.DecisionsTelemetry()`. Only explicitly identified synthetic traffic should be isolated. HTTP replay has an independent runner and does not consume the live queue.

The [timing helper](../../scripts/swarm-timing.py) captures repeated uncached samples. Short tests keep the 3,072-bit floor, real small ballot fixtures, public and negative paths, cache rehydration, pool isolation and restart checks. The [live suite](../../.github/workflows/crypto.yml) covers full ballot sets, threshold generation and subsets, proofs and recovery. Scale soak runs separately. No median speedup is assumed.

To compare a local checkout with a base, export the base to an empty directory and run the following from the candidate root.

```sh
base_dir=$(mktemp -d)
git archive "$(git merge-base origin/main HEAD)" | tar -x -C "$base_dir"
go run -mod=readonly ./cmd/internal/repocheck -base "$base_dir"
```

## Before moving code

### Give dependency upgrades their own schedule

At `d60e24d`, the [root module](../../go.mod) selects **nine sibling modules**. Eight use pseudo-versions from December 13–14. Fabrica is tagged `v0.1.0`. Nexum is pinned to `v3.4.1-0.20261214060003-fcae66aee440`, a revision after v3.4.0. New commits upstream do not change the pinned build. The risks are losing access to a pinned revision on a clean build and accepting several incompatible upgrades together.

**Recheck after the extension migration.** The concurrent change adds `nectere-extensions` as a tenth sibling and a ninth pseudo-version. Include the extension and its required Nectere version in the compatibility check. Run the consumer tests with the published pin and no local replacement, then update the executable inventory and build counts before PR 3.

1. Hold this version set steady through the first four PRs. Give the release maintainer a weekly review of pending upgrades. Prefer tested tags. For each remaining pseudo-version, record the required capability, revision, owner and next review date. Allow urgent fixes in their own PR.
2. Upgrade one dependency per PR or document the smallest group that has to move together. Review the selected module graph as well as the direct changes. For example, Testis depends on Speculum and both depend on Nexum. Test candidate sibling checkouts with a [temporary module file](../COOPERATION_CLI.md#test-both-repositories-locally). Keep local replacements out of releases.
3. On dependency changes and release candidates, download into an empty module cache with `GOWORK=off` in both the root and [TUI](../../claude/tui/go.mod) modules. Run `go mod verify`, `go mod tidy -diff` and `go list -mod=readonly -m all`. Compare with the last green build and save the resolved lists with the release. Run the signed handoff integration test below plus Fides, reproduction and aggregation tests. Revert the upgrade and its dependent changes together if compatibility fails.

### Shorten the feedback loop

The reported eight-minute local run needs a repeatable baseline. The [CI workflow](../../.github/workflows/release.yml) uses a 45-minute per-package timeout with `-race -short`. Measure elapsed time for three uncached test runs with warm builds, capture `go test -json` output, and rank the slowest top-level tests. Report race and non-race runs separately.

| When | Scope and acceptance |
| --- | --- |
| While editing | Run the five small swarm packages below and the tests for the change. The five-package command took **0.41 s median** across three warm-build runs on Darwin/arm64 with Go 1.27.4. It excludes the root swarm suite. |
| Before merge | Keep the full race-enabled short suite. Aim to halve the median time of `go test -short -count=1 ./internal/swarm` on the same machine. Report which cases moved and retain negative, concurrency and isolation coverage. |
| Live cryptography | Add a required non-short job for affected PRs and releases **before** shifting expensive cases out of the short suite. Exercise fresh distinct keys, live threshold key generation, every two-of-three authority subset, sealed voting, recovery and proof verification. Run the scale soak separately. |

Keep the 3,072-bit minimum. The [threshold tests](../../internal/swarm/v3_accords_threshold_test.go) explicitly require rejection of 2,048 bits. [Existing fixtures](../../internal/swarm/test_crypto_fixtures_test.go) already restore a regular key and share one threshold distribution per process. Use fresh isolated copies for scheduling tests, preserve the parallel wipe check, and move repeated live key generation out of pool bookkeeping tests. Use fixed public proof examples where signing is unnecessary. Compare results and timings before reducing any other workload.

## First four pull requests

Each row can land and revert independently. Start with PR 1. PRs 2 and 3 can proceed in parallel once their baselines are recorded. Capture the API comparison before moving swarm code. Keep the launcher migration out of the packaging change.

| PR | Change | Evidence for merging |
| --- | --- | --- |
| 1. Share the generator | Move the byte-identical 832-line Claude and OpenCode `plugingen.go` implementations to `cmd/internal/plugingen` so only packages under `cmd` can import it. Update the two commands and their tests. | Generate twice into fresh directories. Compare relative paths, modes and bytes against the base, including removals. All four host checks and the overlay fixtures pass. Leave host-specific rendering in each command. |
| 2. Extract tier policy (P26a) | Move the alias table, normalization, rank, weight and rank clamping from [cost.go](../../internal/swarm/cost.go) to [placement](../../internal/swarm/placement/policy.go). Keep public constants and functions reachable through `swarm`. | Freeze outputs before moving. Cover mixed case, whitespace, `auto`, unknown strings, weights and out-of-range ranks. Placement tests run without a manager, environment, host or store. |
| 3. Build common commands once | Share one build of each identical command per target and flag set across Codex, Cursor, Claude, Claude MCPB and OpenCode. Keep Antigravity's distinct flags and sidecar layout, and the Claude tarball's separate TUI. | Target **91 → 31** Go build invocations per platform. Compare clean and warm elapsed time, archive sizes, unpacked inventories and binary metadata. Verify each standalone distribution target from empty staging and the combined build. |
| 4. Split MCP dispatch | Move worker dispatch functions and their parsing helpers from [executor.go](../../internal/mcp/executor.go) into a sibling file. Keep `Execute`, identity, argument normalization, remote forwarding and error serialization in their original order. | Compare declarations and function bodies before and after. Exercise local and remote spawn, pinning, invalid inputs and scoped callers. Repeat for tasks, Accords and board reads only after the first move is easy to review. |

**Checkpoint.** Record the before and after measurements in each PR. Continue an extraction when it removes duplicate decisions, gives a rule a single owner or makes it independently testable. If the result adds pass-through interfaces and every change still crosses both packages, stop at the cohesive file split.

**Two moves tested in isolation.** In a temporary export of v1.8.0, the Claude and OpenCode test suites and both `-check` commands passed with one shared copy. Moving the 471-line virtual mesh section of [packet_router.go](../../internal/comlinkbridge/packet_router.go) to a sibling `_test.go` file also passed a production package build and three routing, streaming and subscription tests. These paths are unchanged at `d60e24d`. Both experiments were discarded. Only the first removes a duplicate implementation.

### Make dispatch navigable by tool

The 6,510-line executor contains multiple switches. The primary dispatch has **30 tool cases** and handles `nex_verify_run` separately before requiring a swarm manager. Keep a short routing switch and move the bodies to sibling files by tool group. Start with `dispatch_workers.go`, then tasks and reviews, Accords, board and artifacts, swarm and workspace, and operations. Keep remote forwarding and normalization in separate shared files. Avoid a second registry.

Compare the route set to [ToolDefinitions](../../internal/mcp/tools.go) in a table-driven test. Cover the separate [dashboard link](../../internal/mcp/mcp_apps.go), unknown tool errors, batch calls, missing swarm context and locally versus remotely routed calls. Move the large Accord and lineage handlers into sibling files by operation before transferring ownership in P27 and P28. Keep the wake migration separate.

## Make the first run understandable

**Start alongside PR 1.** Lead the [README](../../README.md) and [skill](../../skills/nectere/SKILL.md) with the [first task](../first-swarm.md), how a worker and verifier cooperate and how to see the result. Move the ecosystem list to an optional reference organized by job, with a sentence saying when an extra service is needed. A first-time user should be able to complete a local task without choosing an agent from the entire catalog or installing sibling projects individually.

- **Separate role from maturity.** The catalog has six core profiles, 26 specialists and ten executables. Show plain-language labels such as “Check project rules” beside stable identifiers such as `constitutional-invariant-guardian`. Keep the slugs used by pipelines and saved tasks. List optional specialists by task and mark experimental capabilities explicitly with their limits and fallback. Give executable helpers the same treatment. Check display labels and support status against the [shipped registry](../../internal/swarm/agent_registry_test.go).
- **Fix prompts after sharing the generator.** At the baseline, 27 of 32 `agents/*/agent.md` files mention Nexum v2.4.0. All five generators rewrite it to v3.1.0. Remove both the version claims and the rewriting rules in one change. Describe supported behavior in prompts, derive build versions from the resolved module list, and preserve independent [wire protocol versions](../../internal/comlinkbridge/federation.go).
- **Keep device limits in code.** The [mobile concierge](../../agents/mobile-accord-concierge/agent.md) should summarize the blocker, options and evidence for the human owner. Preserve its read-only role. Remove handset internals and duplicated byte budgets. The [card encoder](../../internal/comlinkbridge/action_card.go) limits serialized cards and replies to 3,500 bytes each. The handset's 4,096-byte plain text limit is separate. Test escaped and multibyte content at the encoded boundary and one byte over. Share a compatibility fixture with Comlink.
- **Check behavior and generated output.** Extend the [prompt contract tests](../../internal/schema/agent_configs_test.go) beyond the core profiles to all canonical prompts, generated host bundles and an overlay fixture. Reject obsolete release strings and copied transport constants, check referenced tools and preserve role permissions. Regenerate once and verify a clean diff. Matching stale source and output can pass `-check` today.

## What the baseline supports

Use **`d60e24d`** as the planning baseline. It includes the taper fix from `b5afedd` and the multi-peer compute and exchange work that was in progress when the original plan was drafted. Recheck the base and working tree before implementation. Preserve concurrent edits and keep changes to compute, exchange, admission, leaseworker and Fides separate from structural moves.

| Tracked source | v1.8.0 (`25367c1`) | `d60e24d` |
| --- | ---: | ---: |
| Root Go module, non-test lines including Fides | 313,446 | 313,854 |
| Root Go module, test lines | 194,759 | 195,339 |
| Direct files in `internal/swarm`, non-test lines | 70,613 in 93 files | 70,672 in 93 files |
| Non-test files of at least 1,500 lines under `cmd` and `internal` | 50 | 50 |
| Exported production methods on `*swarm.Manager` | 269 | 269 |

Count physical lines including comments and blanks, exclude `*_test.go` from production, and report the nested `claude/tui` module separately. The eight sidecar modules under `internal/server/assets/js` total 19,322 lines. Report moved, generated, test-only and deleted code separately. The original P26–P31 estimates total 41,714 lines, leaving **28,958** at `d60e24d` even before accounting for overlap or new adapters. Retire the 14k target and the projected repository-wide reduction.

### Keep the 1,500-line limit advisory

The [edit hook](../../cmd/nectere-hook/file_length.go) and [worker instructions](../../internal/swarm/member_kickoff.go) share [one rule](../../internal/activeconv/file_length.go) across projects. When an edit grows production source to at least **1,500 lines**, try one cleanup pass within the task and owned paths. Remove duplication or extract a cohesive unit and run focused tests. Move on when a safe split needs broader work. Avoid formatting tricks and mechanical splits. The [README](../../README.md#keeping-source-files-manageable) describes the local comparison with Git `HEAD`, fallback and opt-out.

For refactoring PRs, report new crossings and growth against the merge base so reviewers can see cumulative changes across commits. Keep the report informational. Prioritize files that change often and house several responsibilities. In the last 100 non-merge commits through `d60e24d`, `executor.go` changed 11 times, `federation.go` 10 and `peer_sessions_inbound.go` 9. The 512-case wake table's file changed once.

## Architecture and compatibility

- **Guard actual consumers.** Compare exported method signatures, including variadic arguments and results, against the chosen base using production Go types. Review additions and block unplanned removals or incompatible changes. Compile consumers and retain [type alias and decoder tests](../../internal/swarm/model_alias_test.go), JSON fixtures and signed proof examples. P25's 224 methods were a historical count.
- **Enforce dependencies where they live.** Extend [the architecture test](../../internal/swarm/model/architecture_test.go) to discover real subpackages, including `modelprofile`, and require an explicit dependency policy for each new one. Remove the stale internal `chargeledger` permission. Preserve the external Nexum dependency. Keep I/O out of placement, lifecycle and views.
- **Keep one writer.** The facade captures detached inputs under the live lock, reserves the operation, performs slow work outside the lock, then rechecks the reservation, task generation/version and member identity before applying the result through `lifecycle.Aggregate`. Preserve existing persistence points and post-unlock effects. Lower packages return values or proposed changes. They may not retain a manager, acquire its locks through callbacks or create another mutable record store.

### Swarm work in recommended order

The phase IDs map to the original proposal. Each row is a sequence of small changes. Keep mechanical moves, ownership transfers and behavior changes in separate reviews.

| Phase | Boundary | Regression to demonstrate |
| --- | --- | --- |
| P26b · Catalog and selection | Pass resolved profile, host and quota facts to placement. Keep environment and catalog loading in `modelprofile` and host adapters. Extend the existing `resources.FamilyAdmission` and `BucketAdmission` owners. | Same candidate order, strict pins, spillover, verifier diversity and quota outcomes. A duplicate release or stale host observation cannot change capacity or a replacement worker. |
| P31a · Graph views | Move topology and aggregation from [graph_metrics.go](../../internal/swarm/graph_metrics.go) to `views`. Keep SQLite and flat-file reads outside views. Move the [import assertion](../../internal/swarm/graph_metrics_test.go) with the reader. | Identical graph output for cycles, mid-flight edits, legacy files and SQLite. Auxiliary consumers still avoid a direct SQLite driver import. |
| P30 · Routing | Extract pure ranking and outcome calculations first. The [controller](../../internal/swarm/model_taper.go) holds a manager even when a method has a different receiver. Keep observation, RPC, switch commit and correlation in the coordinator. | Check off, shadow, A/B and active modes. Preserve the minimum rank, recorded start switch, stale enrollment rejection, rollback and no self-credit for an unapplied prediction. |
| P29 · DAG surgery | Extend [existing surgery commands](../../internal/swarm/lifecycle/surgery.go) and checkpoints. Keep signature and receipt verification with commitment. | Dry runs leave state untouched. Reserved downstream tasks block edits. Rollback preserves already committed chunks. |
| P28 · Lineage | Extract delegation checks, prune decisions and budget projections. Keep parent/child locking, worktree I/O and post-unlock dispatch in the facade. | Restart adopts the original grant. Stale prune and merge results cannot affect a replacement child. Exercise the depth-8 soak. |
| P27 · Accords | Extract proposal validation and policy hashing first. Preserve the [pin and lock order](../../internal/swarm/accords.go). Consolidate mirrored spec and proposal caches under [AccordSupport](../../internal/swarm/commitment/v3/accord_support.go) only after testing eviction and rehydration. Review actuation separately. | Open proposals survive cache pressure. Reconciliation respects reserved tasks. Modified bindings fail verification. Public, sealed and threshold cases survive restart and verify offline. |
| P31b, then P31c · Proofs and effects | Move detached proof assembly separately from authority persistence. Last, isolate outbox payload and receipt logic while keeping delivery and reconciliation together. | Fides verifies exported proofs. Crash, retry and concurrent reconciliation retain the same operation ID and never repeat an effect. Unknown outcomes remain held. |

## Three changes that need a migration

### Release builds and executable roles

The [Makefile](../../Makefile) and [release workflow](../../.github/workflows/release.yml) produce **six bundles per platform and 24 archives overall**. A dry run shows 15 commands × 6 bundles plus one Claude TUI build per platform. PR 3 keeps two sets of 15 plus the TUI. Use a common Make prerequisite scoped to this invocation, revision, platform, toolchain and flags. Copy binaries into separate staging directories. A warmed Go cache can absorb repeated work, so measure elapsed time before claiming a speedup. Sharing builds alone should leave installed sizes unchanged.

Converting the eight wrapper commands to [multicall](../../cmd/nectere-exec/main.go) is a separate size optimization. Three of ten executable manifests already specify `--role` and `ndjson`, but [prepareExecutable](../../internal/swarm/executable_members.go) rejects arguments and protocol. [Pool.Start](../../internal/execruntime/process.go) resolves symlinks and launches the resolved path, losing role selection by alias. The CLI parity tests alone cannot prove managed launch.

1. Add a failing managed-launch test using the shipped [verify worker](../../agents/brokered-verify-worker/agent.json). Support only a known agent's canonical role and protocol through a typed launch specification. Keep legacy descriptors working. Reject mismatched roles, extra flags and unsupported overrides. Preserve the packaged path, minimal environment, identity handshake and enrollment checks on initial launch and restart.
2. Migrate one descriptor at a time. Test actual ping, initialization, turn and shutdown. Run [packaged witness recovery](../../internal/mcp/managed_witness_test.go) with a missing executable, restore it and restart twice. Also load a pending pre-migration report with the new package. Expect exactly one signed review for the original generation.
3. Keep old paths through a compatibility release. Migrate generated manifests, the [hybrid liveness prompt](../../internal/swarm/member_kickoff.go), overlay, fleet instructions, CLI parity tests, soak fixtures and [archive verifier](../../.github/scripts/verify-bundles.py). Require the candidate binaries in package tests so an installed copy cannot mask a missing role. Retire wrappers only after old callers have a migration path. Measure compressed and installed bytes separately.

### Interactive wakes

1. [Runner startup](../../cmd/dag-runner/main.go) swaps the mutable targets once, after server construction. Create one wake hub before constructing the managers, inject it into the server, and share the decorated client. Check offline Antigravity on the raw driver first so a nil execution client stays nil. Give the server ownership of hub shutdown and close the driver once. Remove the mutable wrappers once the six driver fixtures pass.
2. Preserve the [wake wrapper's exact optional interfaces](../../internal/server/interactive_wakes.go). Generate the 512 combinations deterministically from the nine capabilities with a regeneration check if that removes manual upkeep. Count generated code separately. A generic unwrap can return a raw `harness.Driver` and bypass intercepted sends and cancellations.
3. Retire the table only after migrating named, anonymous and reflective probes in MCP, server transcripts, host models and Comlink to narrow capabilities. Keep commands on the decorated client. Cover missing capabilities, tail fallback, double wrapping, rate-limit callbacks, SSE acknowledgement, disconnect, timeout, cancellation and exactly one fallback delivery. Retain [subset](../../internal/server/interactive_wakes_test.go) and [driver](../../cmd/dag-runner/driver_test.go) coverage during the transition.

### Dashboard and other large files

The [server](../../internal/server/server.go) concatenates eight scripts using `appJSModules`. Above ten, `statLiveAsset` returns false and the server silently falls back to embedded assets. First derive the signature storage capacity from the module list and test an edit to module eleven. Verify live reload, ETag changes, gzip and 304 responses. Then split store, graph and swarm scripts one family at a time. Share the ordered list with runtime tests and keep an independent check for missing, duplicate or misordered modules.

For Comlink, land the tested simulator move independently. Keep transport contracts in production. Split federation and inbound operations by protocol family next. Isolate workspace cache handling from room persistence and leases while preserving epoch invalidation. Schedule the remaining engine, worktree, harness, build broker, backend, CLI, compute, TUI and site splits when their responsibilities change.

## Feature decisions

**Preserve product capabilities during structural work.** The [Decisions audit](decisions-shadow-audit-2026-12-14.md) describes a local sample. Deployment, CLI, persisted state and peer compatibility each need separate evidence.

| Area | Recommendation and next decision |
| --- | --- |
| Vertex MaaS | First retirement candidate. The runner omits it, but [registry aliases and environment detection](../../internal/harness/registry.go), `itest-live` and [ZDR policy](../../internal/swarm/zdr_policy_test.go) exist. Confirm support intent. If retired, test explicit unsupported-host errors without silent fallback and preserve policy enforcement. |
| Fleet supervisor and publisher | Keep. The [fleet runbook](../../deploy/fleet/README.md) builds both commands, [compute deployment](../../deploy/fleet/compute.md) uses the supervisor, and custody imports release code. Check actual installations before deprecation. |
| Custody, v3 and executable engines | Keep. Audit by role across the registry, hybrid prompts, [inbound peer operations](../../internal/comlinkbridge/peer_sessions_inbound.go), outbox, proof readers and threshold tests. Require mixed-version replay and recovery evidence before retiring a protocol. |
| Relay | Keep the [documented deployment](../RELAY.md) in the root module. Its [Comlink upstream](../../internal/relay/upstream_comlink.go) imports MCP, swarm and bridge code. Revisit a module split only with an independent release need and dedicated CI. |
| Replay and low-volume hooks | Preserve HTTP replay, `dag-ctl jev replay` and `dag-runner --jev-replay`. [Coordinator](../../internal/coordinator/supervisor.go) and [swarm](../../internal/swarm/jev_hooks.go) producers exist for the proposed cuts. Check eligible events and missing outcome labels before retiring any hook. |

For Decisions, isolate stress and replay traffic **before** it consumes live queue, quota or circuit-breaker capacity. Track eligible, submitted, applied and labeled events by source. The [review path](../../internal/swarm/task_review.go) already suppresses duplicate dissent dispatch with a local runner and [tests](../../internal/swarm/review_decision_dedup_test.go) protect remote-only fallback. `jevRouteCostTiers` is already gone. Preserve the exported `CanJevRouteCostTier` and [taper suppression](../../internal/swarm/task_declaration_taper_guard_test.go).

In a separate behavior PR, trial shadow-only dissent triage by default and suppress routine rework notices consistently. The audit's 43 labeled live cases support caution, with 41.9% accuracy against 46.5% for the baseline. Keep explicit overrides and validate local, remote-only and disabled modes. Measure evaluation calls and coordinator notices per eligible dissent. Keep cost routing upward-only on untagged tasks. DAG suggestions still require coordinator action.

Any retirement needs an explicit decision, affected callers and owners, a replacement or deprecation notice, a recoverable revision and a tested rollback. A git tag recovers source. For durable state, follow the [journal recovery procedure](../first-swarm.md#inspect-and-recover-journaled-operations) with a compatible writer, pinned reader and backup. Reconcile outstanding operations before retrying.

## Verification

**Known macOS baseline issue at `d60e24d`.** `TestCLIMultiPeerRouting` and `TestMultiPeerConfigValidationAndResolve` failed with the default temporary path under `/var`, a symlink to `/private/var`. Both passed with `TMPDIR=/private/tmp`. In a separate test-only fix, resolve the fixture root with `filepath.EvalSymlinks(t.TempDir())` before deriving either directory, as in [run_test.go](../../cmd/nectere-compute/run_test.go) and [service_test.go](../../internal/exchange/service_test.go). Keep production path validation intact. Rerun the two tests with the default environment to close this issue.

Run affected tests first. Run these root-module checks before merging implementation changes. Include the signature comparison and file-size report in the PR.

```sh
go test -count=1 ./internal/swarm/model -run '^TestExtractedPackageBoundaries$'
go test -count=1 ./internal/swarm -run '^Test(LiveSwarmRetainsOnlyScopedOwners|RecordsOwnedOnlyByAggregate|ModelAliasesRetainCustomDecoders)$'
go vet ./...
go test -count=1 -race -short -timeout 45m ./...
```

Use the matching additional checks for each change. Record skipped cases and required host validation.

```sh
# Local feedback and dependency compatibility
go test -count=1 -race ./cmd/nectere-hook ./internal/activeconv
go test -short -count=1 ./internal/swarm -run '^TestFileLengthWorkerKickoff$'
go test -short -count=1 ./internal/swarm/model ./internal/swarm/placement ./internal/swarm/reviewpolicy ./internal/swarm/lifecycle ./internal/swarm/resources
GOWORK=off go test -mod=readonly -tags=nexum_integration -count=1 ./internal/swarm -run '^TestNexumRequiredMethods$'
GOWORK=off go test -mod=readonly -count=1 ./fides ./internal/reproduction ./internal/aggregation

# Prompts, generators and release inputs
go test -count=1 ./internal/schema ./internal/mcp ./internal/comlinkbridge -run '^Test(ShippedAgentConfigsAndPipelines|PromptAndSkillSchemaContracts|ToolDefinitions_PromptAndSkillContract|CL4_.*)$'
go test -count=1 ./cmd/claude-gen ./cmd/opencode-gen ./cmd/codex-gen ./cmd/cursor-gen ./cmd/plugin-gen
make version-check cursor-check claude-check opencode-check
go run ./cmd/codex-gen -check
make -n dist dist-codex dist-cursor dist-claude dist-claude-mcpb dist-opencode | grep -c 'go build '

# Dashboard, wake delivery and driver capabilities
node --version
go test -count=1 -race -v ./internal/server ./cmd/dag-runner

# Task boundaries, threshold protocols and lineage, each on its own
go test ./internal/swarm -run '^$' -bench '^BenchmarkTaskBoundary$' -benchmem -benchtime=20x -count=3
go test ./internal/swarm -count=1 -timeout 45m -run '^Test(V3(Threshold)?Accord_.*|Accord_LockFreePaillierKeygenAndPreGenerator|PaillierPool_PreWarmFourKeys_ConcurrentAcquireRelease)$'
go test ./internal/swarm -count=1 -timeout 45m -run '^TestWave2SoakGate_250Members_Depth8_All6SLOs$'

# Packaging from a clean candidate checkout with the native Antigravity CLI
make smoke-package TARGET_OS="$(go env GOOS)" TARGET_ARCH="$(go env GOARCH)"
GITHUB_SHA="$(git rev-parse HEAD)" make dist-all
(cd claude/tui && go test ./...)
```

For allocation-sensitive changes use the median of three 20-iteration runs on the same host, toolchain and fixture. Investigate a repeatable increase over 10% in bytes or allocations per operation. These planning measurements used `d60e24d` with Go 1.27.4 on Darwin/arm64. Rerun on the actual merge base.

| Metric | Claim | Report | Review | Resolve |
| --- | ---: | ---: | ---: | ---: |
| Bytes per operation | 201,070 | 150,795 | 163,241 | 379,350 |
| Allocations per operation | 1,449 | 792 | 785 | 2,175 |

For packaging, verify all 24 checksums and the Linux extracted-package workflow, including Fides examples. Check the Claude TUI explicitly because the shared verifier omits it. For UI changes, exercise an isolated candidate sidecar in both live and embedded modes and check board updates, graph rendering, transcript access and workspace navigation.

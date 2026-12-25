# Continuity, Unified Inbox, Eager Mesh Scheduling, and 3-Layer `.f32` Weights

This guide documents Nectere's four continuity and mesh-scheduling pillars plus the two engine reliability hardening fixes implemented across `nectere/`. Backend services, decision policies, and stylesheets are implemented in Go and Fari; the AuxPane UI uses a small safe-DOM JavaScript client (`internal/server/assets/js/05_question_inbox.js`), and verification additionally relies on standard external test prerequisites (`git` for repo-merge and worktree drills, plus `node` or `gjs` for JS runtime harness tests).

## 1. Architecture Overview

```text
+-----------------------------------------------------------------------------+
| External Surfaces (Pillar 3)                                                |
|  HTTP API (/api/inbox/*, /api/continuity/handoffs, /api/swarms/*/wait-for,  |
|            /api/mesh/saturation)   |   MCP (nex_inbox, nex_continuity)      |
|  CLI (dag-ctl inbox list|show|answer) | AuxPane UI (05_question_inbox.js +  |
|                                         question_inbox.fari -> faricss CSS) |
+--------------------------------------+--------------------------------------+
                                       |
                                       v
+-----------------------------------------------------------------------------+
| Swarm Manager (internal/swarm/)                                             |
|  - Unified Inbox & Graph Weaver (question_inbox.go, graph_weaver.go,        |
|    graph_weaver.fari -> internal/weaverw5/weaverw5_gen.go)                  |
|  - Memoria Handoff & Chaining (memoria_handoff.go,                          |
|    memoria_handoff_policy.fari -> internal/handoffw5, followup_chainer.go)  |
|  - Verified Repo Merge Pipeline (repo_merge_pipeline.go)                    |
|  - Swarm Wait Queue (wait_for_swarms.go)                                    |
|  - Multi-Swarm Mesh Scheduler (multiswarm_scheduler.go,                     |
|    turnloop_mesh_eager.go; read-only PreviewMultiSwarmTurn1 vs publishing   |
|    PlanMultiSwarmTurn1; speculative hedging & hedge-first Space-Maker)      |
|  - Engine Guards (v3_swarm_proofs.go, commitment/proof/v3_assembly.go,      |
|    quota_turn_guard.go)                                                     |
+--------------------+-------------------------------------+------------------+
                     |                                     |
                     v                                     v
+---------------------------------------+  +----------------------------------+
| 3-Layer .f32 Weights (Pillar 1)       |  | Daemon Watchdog (Pillar 4)       |
|  L1: Frozen bootstrap .f32 in git     |  |  cmd/dag-runner/                 |
|  L2: models.lock.json +               |  |   shutdown_watchdog.go           |
|      cmd/nectere-modelpack +          |  |   (hard deadline + bounded stack |
|      go build -overlay (schedgen)     |  |    dump on hung drain)           |
|  L3: $NECTERE_MODEL_DIR signed/pinned |  +----------------------------------+
|      overrides + SIGHUP reload        |
+---------------------------------------+
```

---

## 2. Pillar 1 — 3-Layer `.f32` Model Weight Packaging

Model weights are separated into three layers so git stays free of churning binary weights while builds remain reproducible and offline-safe:

1. **Layer 1 — Frozen synthetic bootstrap (in git):** Deterministic baseline `.f32` weights are checked into git and embedded via `//go:embed`. `models.lock.json` (`schema_version: 1`) pins 16 `bootstrap-v1` entries (`arbiter.f32`, `context_admission_v1.f32`, `context_affinity_v1.f32`, `context_arbiter_v2.f32`, `context_restore_v1.f32`, `context_taper_v1.f32`, `context_value_v1.f32`, `cost_v2.f32`, `difficulty/difficulty_v1.f32`, `explorers.f32`, `graph.f32`, `listener.f32`, `plan.f32`, `start.f32`, `start_v2.f32`, `taper_v2.f32`).
   - `internal/cogitamus/meshbalance/meshbalance_v1.f32` is embedded directly via `//go:embed meshbalance_v1.f32` and updated through Layer 3 runtime overrides; it is not listed in `models.lock.json`.
   - When an override directory is absent or the `builtin` kill-switch is active, runtime loaders return verified embedded weights (`overlay.SourceEmbeddedPinned`).
2. **Layer 2 — Build-time lockfile & `go build -overlay`:** `internal/cogitamus/modelpack/` (`LoadLockfile`, `Validate`, `VerifyBootstrap`, `Resolve`, `MergeOverlay`, `WriteOverlay`) and `cmd/nectere-modelpack` resolve non-bootstrap entries into a local cache (`<cache>/<sha256>.f32`), verify exact SHA-256 and byte length (rejecting `ErrChecksumMismatch`, `ErrSizeMismatch`, `ErrOverlayConflict`, and `ErrSymlinkNotAllowed` without silent fallback on digest mismatch), and merge replacements with `internal/mcp/schedgen/overlay.json`.
   - CLI subcommands:
     - `go run ./cmd/nectere-modelpack verify [-lock models.lock.json] [-root .]`
     - `go run ./cmd/nectere-modelpack resolve [-lock models.lock.json] [-root .] [-cache .cache/models] [-base-overlay internal/mcp/schedgen/overlay.json] [-out .cache/models/overlay.json] [-offline] [-allow-offline-fallback] [-json]`
   - `Makefile` wiring: `MODELPACK_LOCK ?= models.lock.json`, `MODELPACK_CACHE ?= dist/.cache/models`, `MODELPACK_OVERLAY := $(MODELPACK_CACHE)/overlay.json`, `MODELPACK_OFFLINE ?=`, `FARI_OVERLAY := -overlay=$(MODELPACK_OVERLAY)`. Targets: `prepare-model-overlay` (alias `prepare-models`) and `verify-model-lock` (alias `verify-models`). `NECTERE_MODELPACK_OFFLINE=1|true` sets the default for `-offline`.
   - `.github/workflows/release.yml` runs `nectere-modelpack verify -lock models.lock.json` and tests `./internal/cogitamus/modelpack/... ./cmd/nectere-modelpack/...`.
3. **Layer 3 — Signed/pinned local runtime overrides:** `internal/cogitamus/overlay/f32.go` loads optional `.f32` overrides at runtime from `NECTERE_MODEL_DIR` (default `~/.config/nectere/models`).
   - **Kill-switch:** Set `NECTERE_MODEL_DIR=builtin`, `NECTERE_COGITO_OVERLAY=builtin`, `NECTERE_MODEL_PIN_SHA256=builtin`, or `NECTERE_COGITO_OVERLAY_PIN_SHA256=builtin` to ignore external weights and force embedded baselines immediately (`fallback_reason: "forced_builtin"`; the first three also override explicit `VerifyOption` calls via `IsModelDirForcedBuiltin`/`IsForcedBuiltin`, while `NECTERE_COGITO_OVERLAY_PIN_SHA256=builtin` applies when loading options from env via `DefaultTrustOptionsFromEnv`).
   - **Trust & integrity (`DefaultTrustOptionsFromEnv`, `overlay/f32.go`):** `NECTERE_COGITO_TRUST_PUBKEY` (with optional `NECTERE_COGITO_TRUST_KEY_ID`) configures trusted Ed25519 keys; `NECTERE_MODEL_PINS` (comma-separated `name=<sha256>`) configures per-model pins (`ModelPins`); `NECTERE_MODEL_PIN_SHA256` and `NECTERE_COGITO_OVERLAY_PIN_SHA256` both map into the same global `PinnedDigests` list via `WithPinnedDigest`.
     - *Without `manifest.json` (`verifyRawF32Pins`):* A per-name pin in `NECTERE_MODEL_PINS` takes precedence (it must be valid 64-char hex after trimming and lowercasing, matching the file SHA-256; a mismatch rejects without falling back to global pins). Otherwise, any matching global digest in `PinnedDigests` from either `NECTERE_MODEL_PIN_SHA256` or `NECTERE_COGITO_OVERLAY_PIN_SHA256` admits the raw `.f32` file (`SourcePinnedLocalOverlay`, `Signed: false`).
     - *With `manifest.json` (`nectere/f32-manifest/v1`, `verifyProvenance`):* Requires schema/digest validity, compatibility-env match, non-expiry (and optional `MaxAge`), and at least one trust anchor (trusted key, global pin, or per-model pin). Every configured trust check is enforced conjunctionally (`ModelPins[name]` must match `modelSHA`; `PinnedDigests` must match `PayloadSHA256`, `modelSHA`, or `CanonicalManifestSHA256`; and configured trusted public keys must verify the signature). A `.f32` file not listed in `manifest.json` is admitted only if also explicitly matched by `ModelPins[name]`.
     - *Signed vs. pin-only manifests:* Manifests with `source == "signed-local-overlay"` (`SourceSignedLocalOverlay`) always require non-empty `key_id` and `signature_ed25519`. Whenever trusted public keys are configured, the Ed25519 signature is verified over domain `nectere/f32-manifest/sig/v1\x00` (against `TrustedKeys[key_id]` when mapped, otherwise `TrustedPublicKeys` when present, else rejected). When no trusted public keys are configured (pin-only mode), matching pins alone admit the manifest without verifying the signature against a key; if `signature_ed25519` is present, it is still checked to be valid base64 of `ed25519.SignatureSize` bytes.
   - **Filesystem & size guards:** `os.Lstat` and `os.OpenRoot` (`readRegularRootFile`) reject symlinked directories, symlinked manifests, symlinked `.f32` files (`symlink_rejected`), and path traversal. Caps: `MaxF32ModelBytes = 16 MiB`, `MaxF32ManifestBytes = 1 MiB`, `MaxF32ManifestEntries = 64`.
   - **Reloading & `SIGHUP`:** `internal/cogitamus/f32override.go` exposes `ReloadRuntimeModels`, `RuntimeModelStatuses`, and `WatchRuntimeModelsSIGHUP`. Slot reloaders register via `overlay.RegisterF32Reloader` (including `difficulty_v1.f32` in `internal/cogitamus/difficulty/difficulty.go` and `meshbalance_v1.f32`). `cmd/dag-runner/main.go` handles `SIGHUP` via `runComlinkSIGHUPWatcher` -> `reloadCogitoRuntime` -> `overlay.Reload` -> `reloadRegisteredF32Models`. Call `(*swarm.Manager).ReloadMeshBalanceRuntime` to reload `meshbalance_v1.f32` directly and `swarm.ActiveMeshRuntimeStatus()` to inspect provenance. Any verification failure fails closed and reverts to embedded weights.
   - **Local training without mutating git:** `go run ./internal/cogitamus/cmd/train-difficulty -local-runtime` writes `difficulty_v1.f32` to the Layer 3 runtime directory (`-local-runtime` cannot be combined with `-out`). Add `-sign-key <keyfile> -key-id <slug> -expires-days <n>` to emit a signed `manifest.json` (other flags: `-bootstrap`, `-json`, `-db`, `-seed`, `-epochs`, `-verify`).

---

## 3. Pillar 2 — Memoria Handoff, Follow-Up Chaining & `wait_for_swarm_ids`

- **End-of-swarm handoff ledger:** `internal/cogitamus/memoria/handoff_room.go` defines `SwarmHandoffRecord` (`schema: "swarm-handoff-record-v1"`, default room `swarm-handoffs`), containing `HandoffQuestion`, `HandoffFollowUp`, and `RepoReceipt` entries. `internal/swarm/memoria_handoff.go` exposes `RegisterSwarmFollowUps`, `RegisterSwarmRepoReceipts`, `PublishSwarmHandoff`, `BuildSwarmHandoffRecord`, `SwarmHandoff`, `ListSwarmHandoffs`, `ListImmediateFollowUps`, and `ListWeavingFollowUps`.
- **Fari 5 classification policy:** `internal/swarm/memoria_handoff_policy.fari` (`handoffw5_app`, compiled to `internal/swarm/internal/handoffw5`) classifies each follow-up deterministically (bounded loops, `allow_float64 false`) without blocking independent work on unrelated unresolved questions:
  - Classifications: `immediate_chain`, `park_weaving`, `completed`, `blocked_invalid`.
  - Statuses: `pending`, `ready_to_chain`, `parked`, `chained`, `completed`, `cancelled`.
- **Autonomous follow-up chaining:** `internal/swarm/followup_chainer.go` provides `EnableAutoFollowUpChaining`, `AutoFollowUpChainingEnabled`, `ChainFollowUp`, and `ChainReadyFollowUps`. Outcomes are `chained`, `already_chained`, `parked`, `terminal`, and `blocked_invalid`. Sentinels: `ErrFollowUpNotFound`, `ErrFollowUpChainBusy`, `ErrFollowUpAmbiguousReservation`. Re-chaining an already-chained follow-up deduplicates cleanly (`already_chained`).
- **Verified multi-repo merge pipeline:** `internal/swarm/repo_merge_pipeline.go` (`RunVerifiedRepoMergePipeline`) integrates witness-accepted tasks across multiple repositories via either disjoint child worktree merges (`ChildWorktree`) or isolated-index scoped commits (`SourceFiles`), preserving unrelated dirty peer files and staged index entries. Conflicting branches (`worktree.ErrMergeConflict`) and dirty overlapping owned files fail closed without advancing `HEAD` or altering working-tree files. Unrelated open questions do not block merging unless listed in `DependsOnQuestions`. Sentinels: `ErrMergeUnapprovedTask`, `ErrMergePathUnsafe`, `ErrMergePathOverlap`, `ErrMergeBlockedByQuestion`.
- **Native swarm wait dependencies:** `internal/swarm/wait_for_swarms.go` provides `RegisterWaitForSwarms`, `WaitForSwarmStatus`, and `ListWaitingSwarms`. Registering `wait_for_swarm_ids` deduplicates upstream IDs in order, pauses the downstream swarm while any upstream remains active, and automatically unpauses/resumes it once all upstreams complete (status transitions: `waiting`, `resuming`, `resumed`, `blocked_upstream_failed`, `cleared`). Sentinels: `ErrWaitSelfDependency`, `ErrWaitCycleDetected`, `ErrWaitUpstreamFailed`.

---

## 4. Pillar 3 — Unified Cross-Swarm Question Inbox & Graph Weaver

### Core Aggregation, Deduplication & Weaving
- `internal/swarm/question_inbox.go` (`ListUnifiedQuestionInbox`, `GetUnifiedQuestion`) aggregates open (and optionally resolved) human questions across active live `EscalationKindPendingQuestion` attention events (`live_attention`) and durable Memoria handoff records (`memoria_handoff`).
- Within a swarm, live and Memoria entries sharing the same `(swarm_id, dedup_key)` are merged into one `unified` entry (`HasLiveAttention && HasMemoriaRecord`) with a deterministic composite CAS token from `ComputeUnifiedQuestionRevision` (`u1:<32-hex>`). Across swarms, `UnifiedQuestionInboxFilter{DedupKey: ...}` selects sibling entries sharing a `dedup_key`.
- `internal/swarm/graph_weaver.go` (`AnswerQuestionAndWeave`, `AnswerUnifiedQuestion`) evaluates `internal/swarm/graph_weaver.fari` (`weaverw5_app`, compiled to `internal/swarm/internal/weaverw5/weaverw5_gen.go`) to guard optimistic revisions (`ErrQuestionNotFound`, `ErrQuestionRevisionConflict`, `ErrQuestionAlreadyAnswered`) and choose weaving actions (`noop`, `park_blocked`, `weave_in_place`, `spawn_continuation`, `park_ready`):
  - **Active swarm with disjoint owned paths:** weaves the newly unblocked follow-up directly into the live DAG (`weave_in_place`), binding the answer into task `Purpose` and `AcceptanceCriteria`.
  - **Completed swarm (or active path conflict):** spawns and links a continuation swarm (`spawn_continuation`), binding the answer into `GoalPurpose` and updating the Memoria handoff follow-up status to `chained`.

### HTTP API (`internal/server/question_inbox_api.go`, routes in `server.go:814-819`)

| Method & Path | Query / Body | Behavior & Key Status Codes |
| --- | --- | --- |
| `GET /api/inbox/questions` | Query: `swarm_id`, `dedup_key`, `status` (`unresolved\|answered\|dismissed\|superseded\|all`), `include_answered` (or `include_resolved`), `limit` | Calls `ListUnifiedQuestionInbox`. `400` on invalid `status` or negative `limit`. |
| `GET /api/inbox/questions/{id}` | Query: optional `swarm_id` | Calls `GetUnifiedQuestion`. `400` missing ID, `404` not found, `409` ambiguous/revision conflict. |
| `POST /api/inbox/questions/{id}/answer` | JSON: `AnswerQuestionAndWeaveRequest` (plus optional `revision` alias; `request_id` defaults to `http:<rand>`) | Calls `AnswerQuestionAndWeave`. `400` malformed/missing revision or empty answer, `401` invalid conv signature or standalone member headers, `403` exec token / cross-origin / unauthorized caller / `match_all_by_dedup_key` by verified conv caller, `404` not found, `409` conflict/already answered (returns `error`, `conflict`, `already_answered`, plus `current`, `current_revision`, `current_status` when present). |
| `GET /api/continuity/handoffs` | Query: optional `swarm_id` | Returns `ListSwarmHandoffs`, `ListImmediateFollowUps`, `ListWeavingFollowUps`, and `ListWaitingSwarms`. |
| `POST /api/swarms/{id}/wait-for` | JSON: `{"wait_for_swarm_ids": [...]}` | Calls `RegisterWaitForSwarms` using verified caller conversation identity (never blindly spoofable). `400` invalid input or self-dependency (`ErrWaitSelfDependency`), `401` invalid conv signature or standalone member headers, `403` exec token / cross-origin / unauthorized caller, `404` missing swarm, `409` cycle/failed upstream/inactive/conflict or missing coordinator conv ID. |
| `GET /api/mesh/saturation` | Query: optional `swarm_id`, `max_turn1_fanout` (positive integer, default `16`, capped at `64`) | Strictly read-only. Returns node capacity, `waiting_swarms`, `swarm.ActiveMeshRuntimeStatus()`, and (when `swarm_id` is passed) `turn1_plan` from `PreviewMultiSwarmTurn1` (never mutates scheduler maps or `lastTurn1`). |

**Auth & CSRF invariants on HTTP mutations:**
- Exec tokens are rejected (`403`). Cross-site `Sec-Fetch-Site: cross-site`, non-loopback `Origin`, and `Origin` values not matching `scheme + Host` are rejected (`403`).
- Any `X-Nectere-Swarm-ID`, `X-Nectere-Member`, or `X-Nectere-Member-Sig` header is rejected (`401`), even without `X-Nectere-Conv-ID`.
- Optional signed `X-Nectere-Conv-ID` / `X-Nectere-Conv-Sig` headers are verified (`401` on invalid). When a verified conversation caller is present on `POST /api/inbox/questions/{id}/answer`:
  - `match_all_by_dedup_key: true` returns `403 Forbidden` (cross-swarm fanout bypasses per-sibling revision checks and is restricted to unscoped sidecar-token operator requests, preventing cross-swarm auth bypass and TOCTOU).
  - The caller must be authorized as coordinator or planner for the resolved swarm (`403` otherwise), and `req.SwarmID` / `req.QuestionID` are pinned to the resolved question before invoking `AnswerQuestionAndWeave`.

### MCP Tools (`internal/mcp/handoff_tools.go`, `internal/mcp/tools.go`)
`ToolDefinitions()` exposes **38** total tools, adding two compact tools:
- `nex_inbox`: `action` in `list`, `get`, `answer`. Read actions work unverified (and exec-token scoped). `answer` requires a verified non-empty coordinator/planner `callerConvID`, ignores spoofed `answered_by`, auto-generates `mcp:<rand>` when `request_id` is omitted, and does not expose cross-swarm `match_all_by_dedup_key` fanout.
- `nex_continuity`: `action` in `handoffs`, `handoff_get`, `wait_for`, `wait_status`, `wait_list`, `mesh_status`. Read actions work unverified; `wait_for` requires verified coordinator/planner identity. `mesh_status` calls strictly read-only `PreviewMultiSwarmTurn1`.

### CLI (`cmd/dag-ctl/inbox.go`)
```bash
dag-ctl inbox list [--swarm ID] [--status S] [--include-answered] [--json]
dag-ctl inbox show <id> [--swarm ID] [--json]
dag-ctl inbox answer <id> --swarm ID --revision R --answer TEXT [--status answered|dismissed] [--request-id ID] [--json]
```
When `--request-id` is omitted, the CLI generates `cli:<rand>`.

### AuxPane UI & Fari 4 CSS Workflow
- Stylesheet source: `internal/server/assets/question_inbox.fari` (uses `00_tokens.fari` tokens), compiled via `faricss` (wired in `Makefile` `run-faricss`) to `internal/server/assets/question_inbox.css` with exact first-line header:
  ```css
  /* Code generated by faricss. Sources: question_inbox.fari. DO NOT EDIT. */
  ```
- Client script: `internal/server/assets/js/05_question_inbox.js` renders the All-Swarms Inbox, Continuity Chain, and Mesh Saturation bar using safe DOM APIs only (no `innerHTML`), mounted from `internal/server/assets/index.html` and embedded via `internal/server/assets.go` (`/question_inbox.css` route in `server.go:567`).
- Manifest parity: run `go run ./internal/faribuild/cmd/farimanifest` after updating Fari UI assets so `fariui/manifest.json` stays synchronized (verified with `-check -v`).

---

## 5. Pillar 4 — Eager Mesh Scheduling, Hedging, Space-Maker & Shutdown Watchdog

- **Mesh Balancing Cogito (`internal/cogitamus/meshbalance/`):** Compact pure-Go + `.f32` 3-head MLP (`16 -> 24 -> 16`, binary magic `NECMSH01`, `meshbalance_v1.f32`) paired with Fari 5 guard policy `internal/cogitamus/meshbalance/internal/meshbalancef5/meshbalance.fari`:
  1. **Eager Capacity Filler** (`skip` / `local_fill` / `remote_mesh_fill`).
  2. **Speculative Speed-Hedge** (combines `difficulty.Predict` and Fari 5 hedge policy).
  3. **Conflict-Aware Space-Maker** (`SlotUniquePrimary` / `retain_unique`, `SlotLowPrioSaturation` / `shed_low_prio_saturation`, `SlotDuplicateHedge` / `shed_duplicate_hedge`).
  - Trainer: `go run ./internal/cogitamus/cmd/train-meshbalance` (flags: `-bootstrap`, `-json`, `-out`, `-local-runtime`, `-runtime-dir`, `-sign-key`, `-key-id`, `-expires-days`, `-seed`, `-epochs`, `-verify`).
- **Multi-swarm scheduler (`internal/swarm/multiswarm_scheduler.go`):**
  - `CollectMeshNodes` aggregates local and online verified Comlink peer capacity.
  - `CheckCrossSwarmPathConflict` checks symmetric `**` and rune glob overlap across `DisjointPathEnvelope` entries.
  - `PreviewMultiSwarmTurn1` computes a strictly read-only Turn-1 plan via `peekMeshSchedulerState` and `snapshotActiveEnvelopesReadOnly` (private live-envelope snapshot + copied pending reservations; never swaps `swarmEnvelopes`, deletes `pendingEnvs`, advances `nextPendingToken`, or overwrites `lastTurn1`).
  - `PlanMultiSwarmTurn1` refreshes the shared envelope index, prunes shadowed/terminal authorizer reservations, routes heavy/constrained/light tasks across healthy nodes, and publishes `lastTurn1`.
  - `MakeSpaceForNonConflictingGraph` fails closed (0 evictions) when the incoming envelope conflicts with active work; for non-conflicting incoming graphs, it sheds duplicate speculative hedges first (`SlotDuplicateHedge`), then low-priority saturation slots (`SlotLowPrioSaturation`, tagged `low_prio_saturation` / `MarkTaskSaturationSlot`), using atomic conditional cancellation checking generation, group, and a surviving active primary so unique in-flight work is never aborted.
- **Turn-loop integration (`internal/swarm/turnloop_mesh_eager.go`):** Provides `DispatchTurn1EagerMesh`, `ReserveMeshEnvelope`, `ReleaseMeshEnvelope`, `HandoffMeshEnvelope` (restricted to matching nonzero dispatch tokens), `DispatchSpeculativeSpeedHedges`, and `ResolveSpeculativeWinner` (verifies an accepted winner before cancelling losing siblings).
- **Shutdown watchdog (`cmd/dag-runner/shutdown_watchdog.go`):** Wired into `initiateShutdown` in `cmd/dag-runner/main.go`. Default hard deadline is `max(drainTimeout + 5s, 10s)` (`defaultShutdownWatchdogGrace = 5s`, `minShutdownWatchdogDeadline = 10s`); override via `NECTERE_SHUTDOWN_WATCHDOG_TIMEOUT`. When a drain hangs past the deadline, log and stack-dump goroutines (buffer starting at `256 KiB`, growing up to `4 MiB`) run independently under `defaultShutdownDiagnosticGrace = 1s` so a blocked writer cannot prevent forced exit (`exitCode = 1`).

---

## 6. Engine Reliability Hardening

1. **Causal SoD ordering & skipped parents (`internal/swarm/v3_swarm_proofs.go`, `internal/swarm/commitment/proof/v3_assembly.go`):**
   - `proof.ExtractCausalSoDInputs` filters `PendingDeps` against emitted stage IDs (dropping skipped/unexecuted parents so they do not reference missing stages) and deterministically topologically sorts stages using a min-heap (preserving any cyclic nodes so downstream verification still rejects cycles).
   - `BuildSwarmCausalSoD` registers stages in two passes: pass 1 calls `EnsureStage` for all extracted stages before pass 2 admits reviewers and records outcomes, so out-of-order `TaskOrder` entries (such as an earlier task rewired onto a newer parent) pass `VerifyProofBundle` and `VerifySwarmWithV3` (`CausalSoDVerified: true`) without `unknown parent stage`.
2. **Verifier same-provider-family guard (`internal/swarm/quota_turn_guard.go`):**
   - `verifierAllowsCandidateFamily` runs during candidate selection (`selectFallbackCandidatesLocked`) and as defense-in-depth inside `applyPoolSwitchPreservingHistoryLocked` (covering `GuardPreTurnDispatch`, `HandleMemberQuota429AndFailover`, and `EvaluateStallWatchdog`).
   - A `RoleVerifier` member is never switched across provider families (and fails closed when its provider family is unknown), escalating with `QuotaGuardActionEscalate` when only cross-family pools are healthy so `sod.HasMemberFamilyDrift` remains `false`. Healthy same-family backups remain allowed unless blocked by `strict_model_pin`; `RoleWorker` cross-family spillover is unchanged.

---

## 7. Verification Commands & Known Pre-Existing Baselines

Run all commands from the `nectere/` repository root with `GOWORK=off`:

```bash
# Layer 1-2 lockfile verification
GOWORK=off go run ./cmd/nectere-modelpack verify -lock models.lock.json

# Go vet on swarm & daemon packages
GOWORK=off go vet ./internal/swarm ./cmd/dag-runner

# Wave 3 end-to-end -race drill suite (all 4 pillars + engine fixes)
GOWORK=off go test -v -race -count=1 -run '^TestContinuityMeshE2E_' ./internal/swarm

# Daemon hung-drain shutdown watchdog -race tests (package main; run separately)
GOWORK=off go test -v -race -count=1 -run '^(TestShutdownWatchdog|TestResolveShutdownHardDeadline)' ./cmd/dag-runner

# Pillar 3 external surface suites (separate packages to avoid import cycles)
GOWORK=off go test -race -count=1 -timeout 25m -run '^TestQuestionInbox' ./internal/server
GOWORK=off go test -race -count=1 -run '^TestMCPInboxAndContinuity_' ./internal/mcp
GOWORK=off go test -race -count=1 -run '^TestInboxCLI_' ./cmd/dag-ctl

# Fari 4 CSS and UI manifest parity checks
GOWORK=off go run ./internal/faribuild/cmd/faricss -check -o internal/server/assets/question_inbox.css internal/server/assets/question_inbox.fari
GOWORK=off go run ./internal/faribuild/cmd/farimanifest -check -v
```

### Known Pre-Existing Baselines
- **`internal/mcp/schedgen` native Fari test:** `TestDescriptionsComeFromFari/native` expects `FARI_WIRE` to point at a `fari/wire` checkout (matching `Makefile`'s `FARI_WIRE ?= ../fari/wire`).
- **Full `internal/server/...` `-race` duration:** Running the entire `internal/server/...` suite with `-race` can exceed Go's default 10-minute test timeout; pass `-timeout 25m` (or longer).
- **External test prerequisites:** `TestContinuityMeshE2E_MemoriaHandoffChainingAndWaitFor` and `TestContinuityMeshE2E_EagerMeshHedgeAndSpaceMaker` invoke `git` against temporary `t.TempDir()` repositories (skipping if `git` is absent from `PATH`). `internal/server`'s `runJSHarness` runs with `node` or falls back to `gjs` when `node` is not installed.

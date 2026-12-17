# Fari Decisions Wave 1 Tally (`docs/fari-decisions/wave1.md`)

Verified at `nectere-fari-decisions` branch `fari-decisions` HEAD `0202457a` (`wave_plan` tally across the 3 accepted pilots and 12 accepted `wave_*` tasks declared in Board `#355`).

> This ledger records the original port. Current policies use named decisions for independent rules, typed inputs and a shared compiler and runtime. See [Fari in Nectere](../fari.md) for regeneration, the model-pin replay and the current delivery contract.

## Executive Summary & 10% Target Verdict

- **Master Decision Ledger Denominator:** `1,598` Go decision sites (`docs/fari-decisions.md`)
- **10% Success Bar Target (`ceil(0.10 * 1,598)`):** **160** ported decision sites
- **Confirmed Ported Unique Sites (Pilots + Wave 1):** **173** (`10` across 3 pilots + `163` across 12 `wave_*` tasks = **`10.83%`** of `1,598`)
- **Target Met?** **YES — TARGET MET (`173 >= 160`, `+13` sites above target).**
- **Pre-Existing `.fari` Programs (Outside the 1,598 Go Rows):** `2` (`internal/swarm/state_dirty_projection.fari`, `internal/mcp/node_sched_desc.fari`), both remaining `ported` (`175` total `.fari`-backed sites/programs on `fari-decisions`).
- **Top-Up Batches:** **Not required** because confirmed ported sites (`173`) already exceed the `160`-site target by `13` rows. For reference, `35` `fari-ready: yes` rows remain `not ported` in `docs/fari-decisions.md` (`8` skipped below due to multi-arg integer arithmetic/pass-through bounds, >2048B unbounded free-form text wrappers, or redundant delegation + `27` unscheduled `fari-ready: yes` candidates).

## Per-Task Breakdown (3 Pilots + 12 `wave_*` Tasks)

| Task | Assigned Rows | Confirmed Ported | Skipped (Feasibility / Wrapper) | Skipped (Pilot Overlap) | Landed Commit(s) |
| --- | ---: | ---: | ---: | ---: | --- |
| `pilot_pin` | 4 | 4 | 0 | 0 | `b4b2ada0` |
| `pilot_tier` | 5 | 5 | 0 | 0 | `ca7e6a5c` |
| `pilot_threshold` | 1 | 1 | 0 | 0 | `3ad6c2da` |
| `wave_placement` | 14 | 14 | 0 | 0 | `9bd12d9f` |
| `wave_routing` | 12 | 8 | 3 | 1 | `1df58837` |
| `wave_reviewpolicy` | 9 | 7 | 2 | 0 | `54adac2f` |
| `wave_swarm_sub` | 22 | 22 | 0 | 0 | `4e3d1d2b` |
| `wave_swarm_a` | 11 | 11 | 0 | 0 | `33d77d2a` |
| `wave_swarm_b` | 11 | 11 | 0 | 0 | `a0a1419f` |
| `wave_swarm_c` | 13 | 9 | 2 | 2 | `53ac88de` |
| `wave_swarm_d` | 17 | 16 | 1 | 0 | `ef7a3eb6`, `64f01c51`, `0202457a` |
| `wave_bridge_a` | 12 | 12 | 0 | 0 | `464df33c` |
| `wave_bridge_b` | 19 | 19 | 0 | 0 | `bad75e88` |
| `wave_harness_cmd` | 16 | 16 | 0 | 0 | `fe83bccd` |
| `wave_misc` | 18 | 18 | 0 | 0 | `752c4822` |
| **Total** | **184** (`181` unique) | **173** | **8** | **3** | — |

## Skipped Sites Summary (`8` Unique + `3` Pilot Overlaps)

1. **Multi-argument runtime integer comparisons (`wave_routing`):** `PassesRankFloor`, `AllowsStartTransition`, and `AllowsThinkingTransition` compare dynamic runtime integers (`targetRank >= curRank`, `targetRank >= floorRank`, `targetIdx > curIdx`) outside Fari's finite static input domain.
2. **Unbounded dynamic scalar fallback / range clamping (`wave_swarm_c`):** `normalizePositiveInt(v, def int) int` and `clampIntRange(v, lo, hi int) int` compare runtime ints against dynamic bounds and return unbounded runtime `v` pass-throughs.
3. **Wrapper compositions over already-ported classifiers with >2048B text (`wave_reviewpolicy`):** `IsQuotaExhaustedReview` and `IsQuotaExhaustedWorkReport` delegate directly to already-ported Fari helpers (`isInfraRemoteExecutionText`, `isInfraTimeoutText`, `hasQuotaExhaustedText`) while checking prefixes on free-form dissent/report bodies that can exceed Fari's 2,048-byte string limit.
4. **1-line delegating wrapper (`wave_swarm_d`):** `NormalizePlacementPolicy` (`internal/swarm/types.go:337`) is a 1-line delegation to `placement.NormalizePolicy`, which already executes the ported `placement_policy.fari` program (`wave_placement`).
5. **Already-ported pilot overlaps (`3` wave rows):** `ShouldEmitGraphSplitHint` (`wave_routing` -> already ported in `pilot_threshold`), and `validateMemberModelPinFlags` & `(memberPinPolicy).persistedAllowSpillover` (`wave_swarm_c` -> already ported in `pilot_pin`).

## Direct Tally Confirmation & Parity Test Evidence (at HEAD `0202457a`)

Every `'ported'` row was verified directly at `fari-decisions` HEAD `0202457a` without copying report assertions:

- **Source & `.fari` verification:** All `173` Go functions exist at the cited `file:line`, invoke their generated Fari entrypoints (directly or via documented package wrappers), and every referenced `.fari` and `*_gen.go` file exists on disk.
- **Full build & `go vet`:** `go -C ~/repos/nectere-fari-decisions build ./... && go -C ~/repos/nectere-fari-decisions/runtime build ./...` exited `0`; `go vet ./...` on both modules exited `0`.
- **Codegen manifest check (`farigen -check`):** `47` of `48` decision manifests passed `farigen -v -faric .../bin/faric -manifest <manifest> -check` (`45/45` wave manifests + `internal/swarm/fari.gen.json` + `internal/swarm/routing/fari.gen.json`). Only `internal/swarm/placement/fari.gen.json` (`pilot_tier`, landed at `ca7e6a5c`) reported out-of-date codegen relative to the newer Wave-1 `faric` revision while passing all Go parity and oracle tests.
- **Parity & Oracle Tests (`41/41` packages PASS, `0` failures, `0` skips):** Every `Test*` function across all `67` pilot/wave parity and oracle test files ran and passed cleanly at HEAD `0202457a`.

```bash
go -C ~/repos/nectere-fari-decisions test -count=1 -v \
  ./cmd/codex-gen ./cmd/cursor-gen ./cmd/nectere-relay ./cmd/plugin-gen \
  ./internal/activeconv ./internal/comlinkbridge ./internal/decisions ./internal/engine \
  ./internal/exchange ./internal/execruntime ./internal/harness ./internal/harness/claude \
  ./internal/harness/codex ./internal/harness/cursor ./internal/harness/opencode \
  ./internal/hygiene ./internal/leaseworker ./internal/lsclient ./internal/mcp \
  ./internal/nodesched ./internal/release ./internal/server ./internal/swarm \
  ./internal/swarm/collaboration ./internal/swarm/collaboration/boardpolicy \
  ./internal/swarm/commitment/proof ./internal/swarm/commitment/v3 \
  ./internal/swarm/lifecycle ./internal/swarm/lineage ./internal/swarm/model \
  ./internal/swarm/placement ./internal/swarm/resources ./internal/swarm/reviewpolicy \
  ./internal/swarm/routing ./internal/swarm/runtime ./internal/swarm/state/backend \
  ./internal/swarm/views ./internal/swarm/views/progress ./internal/swarm/workspace \
  ./internal/telemetry -run 'Oracle|Parity|SharedTables|Constants'
# exit=0 (40/40 packages ok)
ok  	github.com/WillBeebe/nectere/cmd/codex-gen	0.198s
ok  	github.com/WillBeebe/nectere/cmd/cursor-gen	0.288s
ok  	github.com/WillBeebe/nectere/cmd/nectere-relay	0.268s
ok  	github.com/WillBeebe/nectere/cmd/plugin-gen	0.242s
ok  	github.com/WillBeebe/nectere/internal/activeconv	0.242s
ok  	github.com/WillBeebe/nectere/internal/comlinkbridge	1.002s
ok  	github.com/WillBeebe/nectere/internal/decisions	0.242s
ok  	github.com/WillBeebe/nectere/internal/engine	0.171s
ok  	github.com/WillBeebe/nectere/internal/exchange	0.222s
ok  	github.com/WillBeebe/nectere/internal/execruntime	0.198s
ok  	github.com/WillBeebe/nectere/internal/harness	0.198s
ok  	github.com/WillBeebe/nectere/internal/harness/claude	0.198s
ok  	github.com/WillBeebe/nectere/internal/harness/codex	0.104s
ok  	github.com/WillBeebe/nectere/internal/harness/cursor	0.104s
ok  	github.com/WillBeebe/nectere/internal/harness/opencode	0.146s
ok  	github.com/WillBeebe/nectere/internal/hygiene	0.056s
ok  	github.com/WillBeebe/nectere/internal/leaseworker	0.070s
ok  	github.com/WillBeebe/nectere/internal/lsclient	0.077s
ok  	github.com/WillBeebe/nectere/internal/mcp	0.347s
ok  	github.com/WillBeebe/nectere/internal/nodesched	0.347s
ok  	github.com/WillBeebe/nectere/internal/release	0.347s
ok  	github.com/WillBeebe/nectere/internal/server	4.875s
ok  	github.com/WillBeebe/nectere/internal/swarm	5.950s
ok  	github.com/WillBeebe/nectere/internal/swarm/collaboration	0.346s
ok  	github.com/WillBeebe/nectere/internal/swarm/collaboration/boardpolicy	0.345s
ok  	github.com/WillBeebe/nectere/internal/swarm/commitment/proof	0.345s
ok  	github.com/WillBeebe/nectere/internal/swarm/commitment/v3	0.342s
ok  	github.com/WillBeebe/nectere/internal/swarm/lifecycle	0.343s
ok  	github.com/WillBeebe/nectere/internal/swarm/lineage	0.341s
ok  	github.com/WillBeebe/nectere/internal/swarm/model	0.340s
ok  	github.com/WillBeebe/nectere/internal/swarm/placement	0.960s
ok  	github.com/WillBeebe/nectere/internal/swarm/resources	0.336s
ok  	github.com/WillBeebe/nectere/internal/swarm/reviewpolicy	0.805s
ok  	github.com/WillBeebe/nectere/internal/swarm/routing	0.340s
ok  	github.com/WillBeebe/nectere/internal/swarm/runtime	0.336s
ok  	github.com/WillBeebe/nectere/internal/swarm/state/backend	0.335s
ok  	github.com/WillBeebe/nectere/internal/swarm/views	0.057s
ok  	github.com/WillBeebe/nectere/internal/swarm/views/progress	0.073s
ok  	github.com/WillBeebe/nectere/internal/swarm/workspace	0.073s
ok  	github.com/WillBeebe/nectere/internal/telemetry	0.043s

go -C ~/repos/nectere-fari-decisions/runtime test -count=1 -v ./taskpoll -run 'Oracle|Parity'
# exit=0 (1/1 package ok)
ok  	github.com/WillBeebe/nectere/runtime/taskpoll	0.019s
```

## Complete Site Tally (184 Assignments: 3 Pilots + 12 `wave_*` Tasks)

| # | Task | File | Function | Outcome | .fari File | Parity Test Name | Landed Commit |
| ---: | --- | --- | --- | --- | --- | --- | --- |
| 1 | `pilot_pin` | `internal/swarm/member_pin_policy.go:80` | `validateMemberModelPinFlags` | ported | `internal/swarm/member_pin_policy.fari` | `member_pin_policy_parity_test.go`: TestMemberPinPolicyFariParityFullSpace; `member_pin_policy_oracle_test.go`: TestMemberPinPolicyOracle | b4b2ada0 |
| 2 | `pilot_pin` | `internal/swarm/member_pin_policy.go:96` | `resolveMemberPinPolicy` | ported | `internal/swarm/member_pin_policy.fari` | `member_pin_policy_parity_test.go`: TestMemberPinPolicyFariParityFullSpace; `member_pin_policy_oracle_test.go`: TestMemberPinPolicyOracle | b4b2ada0 |
| 3 | `pilot_pin` | `internal/swarm/member_pin_policy.go:126` | `(memberPinPolicy).persistedAllowSpillover` | ported | `internal/swarm/member_pin_policy.fari` | `member_pin_policy_parity_test.go`: TestMemberPinPolicyFariParityFullSpace; `member_pin_policy_oracle_test.go`: TestMemberPinPolicyOracle | b4b2ada0 |
| 4 | `pilot_pin` | `internal/swarm/member_pin_policy.go:139` | `resolveSpawnAllowSpillover` | ported | `internal/swarm/member_pin_policy.fari` | `member_pin_policy_parity_test.go`: TestMemberPinPolicyFariParityFullSpace; `member_pin_policy_oracle_test.go`: TestMemberPinPolicyOracle | b4b2ada0 |
| 5 | `pilot_tier` | `internal/swarm/placement/task_tier.go:33` | `HasMultiFileOwnedScope` | ported | `internal/swarm/placement/task_tier.fari` | `task_tier_parity_test.go`: TestTaskTierParityGoldenAndGenerated, TestTaskTierParityAdversarialAndChunking; `task_tier_oracle_test.go`: TestTaskTierOracle | ca7e6a5c |
| 6 | `pilot_tier` | `internal/swarm/placement/task_tier.go:41` | `HasConcurrencySignal` | ported | `internal/swarm/placement/task_tier.fari` | `task_tier_parity_test.go`: TestTaskTierParityGoldenAndGenerated, TestTaskTierParityAdversarialAndChunking; `task_tier_oracle_test.go`: TestTaskTierOracle | ca7e6a5c |
| 7 | `pilot_tier` | `internal/swarm/placement/task_tier.go:56` | `IsMultiFileConcurrencyTask` | ported | `internal/swarm/placement/task_tier.fari` | `task_tier_parity_test.go`: TestTaskTierParityGoldenAndGenerated, TestTaskTierParityAdversarialAndChunking; `task_tier_oracle_test.go`: TestTaskTierOracle | ca7e6a5c |
| 8 | `pilot_tier` | `internal/swarm/placement/task_tier.go:71` | `SuggestLiteCostTier` | ported | `internal/swarm/placement/task_tier.fari` | `task_tier_parity_test.go`: TestTaskTierParityGoldenAndGenerated, TestTaskTierParityAdversarialAndChunking; `task_tier_oracle_test.go`: TestTaskTierOracle | ca7e6a5c |
| 9 | `pilot_tier` | `internal/swarm/placement/task_tier.go:78` | `SuggestAutoTaskCostTier` | ported | `internal/swarm/placement/task_tier.fari` | `task_tier_parity_test.go`: TestTaskTierParityGoldenAndGenerated, TestTaskTierParityAdversarialAndChunking; `task_tier_oracle_test.go`: TestTaskTierOracle | ca7e6a5c |
| 10 | `pilot_threshold` | `internal/swarm/routing/policy.go:506` | `ShouldEmitGraphSplitHint` | ported | `internal/swarm/routing/split_hint.fari` | `split_hint_parity_test.go`: TestSplitHintOracle, TestSplitHintParityBoundariesAndGenerated | 3ad6c2da |
| 11 | `wave_bridge_a` | `internal/comlinkbridge/chunker.go:112` | `isValidChunkKind` | ported | `internal/comlinkbridge/bridge_a_chunker.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 12 | `wave_bridge_a` | `internal/comlinkbridge/client.go:58` | `normalizeDisconnectReason` | ported | `internal/comlinkbridge/bridge_a_client.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 13 | `wave_bridge_a` | `internal/comlinkbridge/client.go:70` | `normalizeRedialReason` | ported | `internal/comlinkbridge/bridge_a_client.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 14 | `wave_bridge_a` | `internal/comlinkbridge/client.go:82` | `normalizeNectereOp` | ported | `internal/comlinkbridge/bridge_a_client.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 15 | `wave_bridge_a` | `internal/comlinkbridge/client_event_ring.go:46` | `isTelemetryOp` | ported | `internal/comlinkbridge/bridge_a_client_event_ring.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 16 | `wave_bridge_a` | `internal/comlinkbridge/compute_ops.go:52` | `IsComputeOp` | ported | `internal/comlinkbridge/bridge_a_compute_ops.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 17 | `wave_bridge_a` | `internal/comlinkbridge/compute_ops.go:60` | `isComputeScopedAllowedOp` | ported | `internal/comlinkbridge/bridge_a_compute_ops.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 18 | `wave_bridge_a` | `internal/comlinkbridge/data_lanes.go:103` | `isDataLaneOp` | ported | `internal/comlinkbridge/bridge_a_data_lanes.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 19 | `wave_bridge_a` | `internal/comlinkbridge/fabrica_ops.go:47` | `IsFabricaOp` | ported | `internal/comlinkbridge/bridge_a_fabrica_ops.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 20 | `wave_bridge_a` | `internal/comlinkbridge/federation.go:137` | `IsKnownFederationOp` | ported | `internal/comlinkbridge/bridge_a_federation.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 21 | `wave_bridge_a` | `internal/comlinkbridge/federation.go:145` | `parseEnvTruthy` | ported | `internal/comlinkbridge/bridge_a_federation.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 22 | `wave_bridge_a` | `internal/comlinkbridge/federation_scoring.go:161` | `NormalizePlacementPolicy` | ported | `internal/comlinkbridge/bridge_a_federation_scoring.fari` | `bridge_a_parity_test.go`: TestBridgeAOracle, TestBridgeAParityGenerated, TestBridgeAConstantsAndDelegation | 464df33c |
| 23 | `wave_bridge_b` | `internal/comlinkbridge/git_ref_cooldown.go:44` | `isLocalFilesystemGitURL` | ported | `internal/comlinkbridge/git_ref_cooldown.fari` | `git_ref_cooldown_parity_test.go`: TestGitRefCooldownOracle, TestGitRefCooldownParity | bad75e88 |
| 24 | `wave_bridge_b` | `internal/comlinkbridge/git_ref_cooldown.go:333` | `isPeerGitRefFetchFailureText` | ported | `internal/comlinkbridge/git_ref_cooldown.fari` | `git_ref_cooldown_parity_test.go`: TestGitRefCooldownOracle, TestGitRefCooldownParity | bad75e88 |
| 25 | `wave_bridge_b` | `internal/comlinkbridge/handset_error.go:70` | `(*HandsetError).IsLiveHandsetConflict` | ported | `internal/comlinkbridge/handset_error.fari` | `handset_error_parity_test.go`: TestHandsetErrorOracle, TestHandsetErrorParity | bad75e88 |
| 26 | `wave_bridge_b` | `internal/comlinkbridge/handset_error.go:82` | `(*HandsetError).IsPermanent` | ported | `internal/comlinkbridge/handset_error.fari` | `handset_error_parity_test.go`: TestHandsetErrorOracle, TestHandsetErrorParity | bad75e88 |
| 27 | `wave_bridge_b` | `internal/comlinkbridge/handset_error.go:94` | `(*HandsetError).IsTransient` | ported | `internal/comlinkbridge/handset_error.fari` | `handset_error_parity_test.go`: TestHandsetErrorOracle, TestHandsetErrorParity | bad75e88 |
| 28 | `wave_bridge_b` | `internal/comlinkbridge/host_metrics.go:885` | `clampIntRange` | ported | `internal/comlinkbridge/host_metrics_clamp.fari` | `host_metrics_clamp_parity_test.go`: TestHostMetricsClampOracle, TestHostMetricsClampParity | bad75e88 |
| 29 | `wave_bridge_b` | `internal/comlinkbridge/inbound_auth_packets.go:383` | `IsRemoteArtifactPacketKind` | ported | `internal/comlinkbridge/inbound_auth_packets.fari` | `inbound_auth_packets_parity_test.go`: TestInboundAuthPacketsOracle, TestInboundAuthPacketsParity | bad75e88 |
| 30 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:19` | `hasModelEnumMarker` | ported | `internal/comlinkbridge/inbound_runner_model.fari` | `inbound_runner_model_parity_test.go`: TestInboundRunnerModelOracle, TestInboundRunnerModelParity | bad75e88 |
| 31 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:36` | `isComposerHostModelID` | ported | `internal/comlinkbridge/inbound_runner_model.fari` | `inbound_runner_model_parity_test.go`: TestInboundRunnerModelOracle, TestInboundRunnerModelParity | bad75e88 |
| 32 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:404` | `permissionPolicyRank` | ported | `internal/comlinkbridge/inbound_runner_model.fari` | `inbound_runner_model_parity_test.go`: TestInboundRunnerModelOracle, TestInboundRunnerModelParity | bad75e88 |
| 33 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:424` | `permissionPolicyFromRank` | ported | `internal/comlinkbridge/inbound_runner_model.fari` | `inbound_runner_model_parity_test.go`: TestInboundRunnerModelOracle, TestInboundRunnerModelParity | bad75e88 |
| 34 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:443` | `clampInboundPermissionPolicy` | ported | `internal/comlinkbridge/inbound_runner_model.fari` | `inbound_runner_model_parity_test.go`: TestInboundRunnerModelOracle, TestInboundRunnerModelParity | bad75e88 |
| 35 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_prompts.go:308` | `isStructuralNoiseLine` | ported | `internal/comlinkbridge/inbound_runner_prompts.fari` | `inbound_runner_prompts_parity_test.go`: TestInboundRunnerPromptsOracle, TestInboundRunnerPromptsParity | bad75e88 |
| 36 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_taper.go:184` | `isTerminalCascadeStatus` | ported | `internal/comlinkbridge/inbound_runner_taper.fari` | `inbound_runner_taper_parity_test.go`: TestInboundRunnerTaperOracle, TestInboundRunnerTaperParity | bad75e88 |
| 37 | `wave_bridge_b` | `internal/comlinkbridge/node_labels.go:271` | `nodeSizeClass` | ported | `internal/comlinkbridge/node_labels_size.fari` | `node_labels_size_parity_test.go`: TestNodeLabelsSizeOracle, TestNodeLabelsSizeParity | bad75e88 |
| 38 | `wave_bridge_b` | `internal/comlinkbridge/packet_ops.go:117` | `IsPacketOp` | ported | `internal/comlinkbridge/packet_ops.fari` | `packet_ops_parity_test.go`: TestPacketOpsOracle, TestPacketOpsParity | bad75e88 |
| 39 | `wave_bridge_b` | `internal/comlinkbridge/packet_types.go:87` | `(PacketKind).Valid` | ported | `internal/comlinkbridge/packet_types.fari` | `packet_types_parity_test.go`: TestPacketTypesOracle, TestPacketTypesParity | bad75e88 |
| 40 | `wave_bridge_b` | `internal/comlinkbridge/packet_types.go:96` | `IsDarkPacketKind` | ported | `internal/comlinkbridge/packet_types.fari` | `packet_types_parity_test.go`: TestPacketTypesOracle, TestPacketTypesParity | bad75e88 |
| 41 | `wave_bridge_b` | `internal/comlinkbridge/remote_control_ops.go:70` | `IsRemoteControlOp` | ported | `internal/comlinkbridge/remote_control_ops.fari` | `remote_control_ops_parity_test.go`: TestRemoteControlOpsOracle, TestRemoteControlOpsParity | bad75e88 |
| 42 | `wave_harness_cmd` | `cmd/codex-gen/main.go:626` | `inferDefaultRole` | ported | `cmd/codex-gen/decisions/codex_gen_decisions.fari` | `codex_gen_parity_test.go`: TestCodexGenOracle, TestCodexGenParityGenerated | fe83bccd |
| 43 | `wave_harness_cmd` | `cmd/codex-gen/main.go:673` | `codexSandboxMode` | ported | `cmd/codex-gen/decisions/codex_gen_decisions.fari` | `codex_gen_parity_test.go`: TestCodexGenOracle, TestCodexGenParityGenerated | fe83bccd |
| 44 | `wave_harness_cmd` | `cmd/cursor-gen/main.go:583` | `inferDefaultRole` | ported | `cmd/cursor-gen/decisions/cursor_gen_decisions.fari` | `cursor_gen_parity_test.go`: TestCursorGenOracle, TestCursorGenParityGenerated | fe83bccd |
| 45 | `wave_harness_cmd` | `cmd/nectere-relay/main.go:402` | `upstreamModeLabel` | ported | `cmd/nectere-relay/decisions/relay_decisions.fari` | `relay_parity_test.go`: TestRelayOracleAndParity | fe83bccd |
| 46 | `wave_harness_cmd` | `cmd/plugin-gen/main.go:486` | `inferDefaultRole` | ported | `cmd/plugin-gen/decisions/plugin_gen_decisions.fari` | `plugin_gen_parity_test.go`: TestPluginGenOracle, TestPluginGenParityGenerated | fe83bccd |
| 47 | `wave_harness_cmd` | `cmd/plugin-gen/targets.go:741` | `codexSandboxForAgent` | ported | `cmd/plugin-gen/decisions/plugin_gen_decisions.fari` | `plugin_gen_parity_test.go`: TestPluginGenOracle, TestPluginGenParityGenerated | fe83bccd |
| 48 | `wave_harness_cmd` | `internal/harness/claude/driver.go:478` | `isStrictPolicy` | ported | `internal/harness/claude/claude_decisions.fari` | `claude_parity_test.go`: TestClaudeOracle, TestClaudeParityGenerated | fe83bccd |
| 49 | `wave_harness_cmd` | `internal/harness/codex/threads_events.go:616` | `approvalDecisionForMethod` | ported | `internal/harness/codex/codex_decisions.fari` | `codex_parity_test.go`: TestCodexOracle, TestCodexParityGenerated | fe83bccd |
| 50 | `wave_harness_cmd` | `internal/harness/cursor/driver.go:489` | `isStrictPolicy` | ported | `internal/harness/cursor/cursor_decisions.fari` | `cursor_parity_test.go`: TestCursorOracle, TestCursorParityGenerated | fe83bccd |
| 51 | `wave_harness_cmd` | `internal/harness/cursor/models.go:385` | `supportsCursorReasoningEffort` | ported | `internal/harness/cursor/cursor_decisions.fari` | `cursor_parity_test.go`: TestCursorOracle, TestCursorParityGenerated | fe83bccd |
| 52 | `wave_harness_cmd` | `internal/harness/cursor/transport.go:104` | `isRateLimitText` | ported | `internal/harness/cursor/cursor_decisions.fari` | `cursor_parity_test.go`: TestCursorOracle, TestCursorParityGenerated | fe83bccd |
| 53 | `wave_harness_cmd` | `internal/harness/driver.go:588` | `inferRoleFromKind` | ported | `internal/harness/driver_decisions.fari` | `driver_parity_test.go`: TestDriverOracle, TestDriverParityGenerated | fe83bccd |
| 54 | `wave_harness_cmd` | `internal/harness/opencode/driver.go:523` | `isStrictPolicy` | ported | `internal/harness/opencode/opencode_decisions.fari` | `opencode_parity_test.go`: TestOpenCodeOracle, TestOpenCodeParityGenerated | fe83bccd |
| 55 | `wave_harness_cmd` | `internal/harness/opencode/driver.go:535` | `isAskPolicy` | ported | `internal/harness/opencode/opencode_decisions.fari` | `opencode_parity_test.go`: TestOpenCodeOracle, TestOpenCodeParityGenerated | fe83bccd |
| 56 | `wave_harness_cmd` | `internal/harness/opencode/sessions.go:67` | `isDeferredCLISessionID` | ported | `internal/harness/opencode/opencode_decisions.fari` | `opencode_parity_test.go`: TestOpenCodeOracle, TestOpenCodeParityGenerated | fe83bccd |
| 57 | `wave_harness_cmd` | `internal/harness/opencode/transport.go:107` | `isRateLimitText` | ported | `internal/harness/opencode/opencode_decisions.fari` | `opencode_parity_test.go`: TestOpenCodeOracle, TestOpenCodeParityGenerated | fe83bccd |
| 58 | `wave_misc` | `internal/activeconv/advisory_experiment.go:57` | `(AdvisoryMode).EmitsAdvisory` | ported | `internal/activeconv/advisory_mode.fari` | `advisory_mode_parity_test.go`: TestAdvisoryModeOracleAndParity | 752c4822 |
| 59 | `wave_misc` | `internal/activeconv/advisory_experiment.go:70` | `(AdvisoryMode).AllowsAuto` | ported | `internal/activeconv/advisory_mode.fari` | `advisory_mode_parity_test.go`: TestAdvisoryModeOracleAndParity | 752c4822 |
| 60 | `wave_misc` | `internal/decisions/taper_store.go:369` | `isModelTierGroup` | ported | `internal/decisions/model_tier_group.fari` | `model_tier_group_parity_test.go`: TestModelTierGroupOracleAndParity | 752c4822 |
| 61 | `wave_misc` | `internal/engine/run_state.go:281` | `isTerminalRunStatus` | ported | `internal/engine/terminal_run_status.fari` | `terminal_run_status_parity_test.go`: TestTerminalRunStatusOracleAndParity | 752c4822 |
| 62 | `wave_misc` | `internal/exchange/config.go:370` | `systemdUserFlagUnsupported` | ported | `internal/exchange/systemd_user_flag.fari` | `systemd_user_flag_parity_test.go`: TestSystemdUserFlagOracleAndParity | 752c4822 |
| 63 | `wave_misc` | `internal/execruntime/process.go:49` | `(BuiltinRole).Valid` | ported | `internal/execruntime/builtin_role_valid.fari` | `builtin_role_valid_parity_test.go`: TestBuiltinRoleValidOracleAndParity | 752c4822 |
| 64 | `wave_misc` | `internal/hygiene/policy.go:144` | `modeRank` | ported | `internal/hygiene/hygiene_mode_rank.fari` | `hygiene_mode_rank_parity_test.go`: TestHygieneModeRankOracleAndParity | 752c4822 |
| 65 | `wave_misc` | `internal/leaseworker/verify.go:281` | `systemdUnitInactive` | ported | `internal/leaseworker/systemd_unit_inactive.fari` | `systemd_unit_inactive_parity_test.go`: TestSystemdUnitInactiveOracleAndParity | 752c4822 |
| 66 | `wave_misc` | `internal/lsclient/session_state.go:324` | `isReadOnlyMCPStepType` | ported | `internal/lsclient/readonly_mcp_step.fari` | `readonly_mcp_step_parity_test.go`: TestReadOnlyMCPStepOracleAndParity | 752c4822 |
| 67 | `wave_misc` | `internal/mcp/prefs.go:217` | `IsValidPlasmaBrightness` | ported | `internal/mcp/plasma_brightness.fari` | `plasma_brightness_parity_test.go`: TestPlasmaBrightnessOracleAndParity | 752c4822 |
| 68 | `wave_misc` | `internal/mcp/prefs.go:227` | `NormalizePlasmaBrightness` | ported | `internal/mcp/plasma_brightness.fari` | `plasma_brightness_parity_test.go`: TestPlasmaBrightnessOracleAndParity | 752c4822 |
| 69 | `wave_misc` | `internal/nodesched/nodesched.go:411` | `NormalizeTaintEffect` | ported | `internal/nodesched/taint_effect.fari` | `taint_effect_parity_test.go`: TestTaintEffectOracleAndParity | 752c4822 |
| 70 | `wave_misc` | `internal/release/rollout.go:455` | `eligibleForWave` | ported | `internal/release/wave_eligibility.fari` | `wave_eligibility_parity_test.go`: TestWaveEligibilityOracleAndParity | 752c4822 |
| 71 | `wave_misc` | `internal/server/conv_meta_cache.go:78` | `isTerminalStatus` | ported | `internal/server/conv_terminal_status.fari` | `wave_misc_parity_test.go`: TestServerWaveMiscOracleAndParity | 752c4822 |
| 72 | `wave_misc` | `internal/server/jev_replay_cases.go:562` | `escalateCostTier` | ported | `internal/server/escalate_cost_tier.fari` | `wave_misc_parity_test.go`: TestServerWaveMiscOracleAndParity | 752c4822 |
| 73 | `wave_misc` | `internal/server/telemetry.go:809` | `isTerminalSwarmStatus` | ported | `internal/server/terminal_swarm_status.fari` | `wave_misc_parity_test.go`: TestServerWaveMiscOracleAndParity | 752c4822 |
| 74 | `wave_misc` | `internal/telemetry/usage.go:15` | `usageKey` | ported | `internal/telemetry/usage_key.fari` | `usage_key_parity_test.go`: TestUsageKeyOracleAndParity | 752c4822 |
| 75 | `wave_misc` | `runtime/taskpoll/poll.go:15` | `(Progress).Live` | ported | `runtime/taskpoll/progress_live.fari` | `progress_live_parity_test.go`: TestProgressLiveOracleAndParity | 752c4822 |
| 76 | `wave_placement` | `internal/swarm/placement/policy.go:94` | `CostTierRank` | ported | `internal/swarm/placement/policy_tiers.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveSharedTablesAgreeWithFari, TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 77 | `wave_placement` | `internal/swarm/placement/policy.go:117` | `CostTierWeight` | ported | `internal/swarm/placement/policy_tiers.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveSharedTablesAgreeWithFari, TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 78 | `wave_placement` | `internal/swarm/placement/policy.go:138` | `ClampCostTierRank` | ported | `internal/swarm/placement/policy_tiers.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 79 | `wave_placement` | `internal/swarm/placement/policy.go:159` | `CostTierFromRank` | ported | `internal/swarm/placement/policy_tiers.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveSharedTablesAgreeWithFari, TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 80 | `wave_placement` | `internal/swarm/placement/policy.go:194` | `QuotaClassDefaultTier` | ported | `internal/swarm/placement/policy_tiers.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 81 | `wave_placement` | `internal/swarm/placement/policy.go:217` | `NormalizeAnnealingMode` | ported | `internal/swarm/placement/policy_anneal_family.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 82 | `wave_placement` | `internal/swarm/placement/policy.go:242` | `IsLiteCascadeQuery` | ported | `internal/swarm/placement/policy_anneal_family.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 83 | `wave_placement` | `internal/swarm/placement/policy.go:271` | `ShouldUseStrictPin` | ported | `internal/swarm/placement/policy_anneal_family.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 84 | `wave_placement` | `internal/swarm/placement/policy.go:284` | `NormalizeCrossFamily` | ported | `internal/swarm/placement/policy_anneal_family.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveSharedTablesAgreeWithFari, TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 85 | `wave_placement` | `internal/swarm/placement/policy.go:300` | `CrossFamilyOpposite` | ported | `internal/swarm/placement/policy_anneal_family.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveSharedTablesAgreeWithFari, TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 86 | `wave_placement` | `internal/swarm/placement/policy.go:447` | `LocalUnderPressure` | ported | `internal/swarm/placement/local_pressure.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 87 | `wave_placement` | `internal/swarm/placement/policy.go:464` | `NormalizePolicy` | ported | `internal/swarm/placement/placement_policy.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 88 | `wave_placement` | `internal/swarm/placement/policy.go:475` | `ResolvePolicy` | ported | `internal/swarm/placement/placement_policy.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 89 | `wave_placement` | `internal/swarm/placement/select.go:111` | `CandidateHealthy` | ported | `internal/swarm/placement/candidate_healthy.fari` | `placement_wave_oracle_test.go`: TestPlacementWaveOracle; `placement_wave_parity_test.go`: TestPlacementWaveParityAll14Sites | 9bd12d9f |
| 90 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:15` | `BlockingDissentPolicy` | ported | `internal/swarm/reviewpolicy/blocking_dissent.fari` | `policy_oracle_test.go`: TestBlockingDissentPolicyOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityGeneratedCorpus, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 91 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:133` | `isInfraFailureText` | ported | `internal/swarm/reviewpolicy/infra_text.fari` | `policy_oracle_test.go`: TestIsInfraFailureTextOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 92 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:139` | `isInfraCredentialText` | ported | `internal/swarm/reviewpolicy/infra_text.fari` | `policy_oracle_test.go`: TestIsInfraCredentialTextOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 93 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:144` | `isInfraTimeoutText` | ported | `internal/swarm/reviewpolicy/infra_text.fari` | `policy_oracle_test.go`: TestIsInfraTimeoutTextOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 94 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:149` | `isInfraCodeSyncOrWorktreeText` | ported | `internal/swarm/reviewpolicy/infra_text.fari` | `policy_oracle_test.go`: TestIsInfraCodeSyncOrWorktreeTextOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 95 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:154` | `isInfraRemoteExecutionText` | ported | `internal/swarm/reviewpolicy/infra_text.fari` | `policy_oracle_test.go`: TestIsInfraRemoteExecutionTextOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 96 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:161` | `hasQuotaExhaustedText` | ported | `internal/swarm/reviewpolicy/infra_text.fari` | `policy_oracle_test.go`: TestHasQuotaExhaustedTextOracle; `policy_parity_test.go`: TestReviewPolicyParityGoldenSecondOracle, TestReviewPolicyParityAdversarialAndBoundary | 54adac2f |
| 97 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go` | `IsQuotaExhaustedReview` | skipped: Thin Go composition over `HasPrefix`/`Contains` and ported Fari helpers (`isInfraRemoteExecutionText`, `isInfraTimeoutText`, `hasQuotaExhaustedText`); arbitrary text can exceed 2048B limit | — | — | — |
| 98 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go` | `IsQuotaExhaustedWorkReport` | skipped: Thin Go loop over `summary`/`content` delegating to ported Fari helpers; arbitrary report text can exceed 2048B limit | — | — | — |
| 99 | `wave_routing` | `internal/swarm/routing/outcomes.go:199` | `IsNonWorkTerminalOutcome` | ported | `internal/swarm/routing/outcomes.fari` | `outcomes_parity_test.go`: TestOutcomesOracle, TestIsNonWorkTerminalOutcomeParityAndConstants | 1df58837 |
| 100 | `wave_routing` | `internal/swarm/routing/policy.go:133` | `IsEnabledMode` | ported | `internal/swarm/routing/routing_gates.fari` | `policy_parity_test.go`: TestRoutingGatesOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 101 | `wave_routing` | `internal/swarm/routing/policy.go:138` | `IsActuatingMode` | ported | `internal/swarm/routing/routing_gates.fari` | `policy_parity_test.go`: TestRoutingGatesOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 102 | `wave_routing` | `internal/swarm/routing/policy.go:144` | `ShouldActuate` | ported | `internal/swarm/routing/routing_gates.fari` | `policy_parity_test.go`: TestRoutingGatesOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 103 | `wave_routing` | `internal/swarm/routing/policy.go:149` | `StrategyForCategory` | ported | `internal/swarm/routing/routing_gates.fari` | `policy_parity_test.go`: TestRoutingGatesOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 104 | `wave_routing` | `internal/swarm/routing/policy.go:162` | `IsStartEvalClaimableStatus` | ported | `internal/swarm/routing/routing_gates.fari` | `policy_parity_test.go`: TestRoutingGatesOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 105 | `wave_routing` | `internal/swarm/routing/policy.go` | `PassesRankFloor` | skipped: Cross-parameter runtime integer comparison (`floorRank/targetRank/curRank`) outside finite Fari domain | — | — | — |
| 106 | `wave_routing` | `internal/swarm/routing/policy.go` | `AllowsStartTransition` | skipped: Cross-parameter runtime integer comparison (`targetRank < curRank`) delegating to `PassesRankFloor` | — | — | — |
| 107 | `wave_routing` | `internal/swarm/routing/policy.go` | `AllowsThinkingTransition` | skipped: Cross-parameter runtime integer comparison (`targetIdx > curIdx`) outside finite Fari domain | — | — | — |
| 108 | `wave_routing` | `internal/swarm/routing/policy.go:365` | `IsMidTaskTaperDownBlocked` | ported | `internal/swarm/routing/taper_commit.fari` | `policy_parity_test.go`: TestTaperCommitOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 109 | `wave_routing` | `internal/swarm/routing/policy.go:379` | `CanCommitMidTaskAction` | ported | `internal/swarm/routing/taper_commit.fari` | `policy_parity_test.go`: TestTaperCommitOracle, TestRoutingPolicyParityGeneratedAndSharedConstants | 1df58837 |
| 110 | `wave_routing` | `internal/swarm/routing/policy.go` | `ShouldEmitGraphSplitHint` | skipped: Duplicate of pilot_threshold (already ported) | — | — | — |
| 111 | `wave_swarm_a` | `internal/swarm/accords.go:518` | `mapDisposition` | ported | `internal/swarm/accords_disposition.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_MapDisposition_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 112 | `wave_swarm_a` | `internal/swarm/accords_resolve.go:500` | `isFallbackReanchorCandidateStatus` | ported | `internal/swarm/accords_reanchor_status.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_IsFallbackReanchorCandidateStatus_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 113 | `wave_swarm_a` | `internal/swarm/agent_registry.go:532` | `InferDefaultRoleForAgent` | ported | `internal/swarm/agent_default_role.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_InferDefaultRoleForAgent_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 114 | `wave_swarm_a` | `internal/swarm/comlink_hooks.go:36` | `IsCoordinatorOnlyAttentionKind` | ported | `internal/swarm/comlink_hooks_policy.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_IsCoordinatorOnlyAttentionKind_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 115 | `wave_swarm_a` | `internal/swarm/comlink_hooks.go:47` | `IsEscalatableAttentionKind` | ported | `internal/swarm/comlink_hooks_policy.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_IsEscalatableAttentionKind_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 116 | `wave_swarm_a` | `internal/swarm/compact_history.go:77` | `compactTrialState.canLearn` | ported | `internal/swarm/compact_can_learn.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_CompactCanLearn_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 117 | `wave_swarm_a` | `internal/swarm/compact_policy.go:186` | `ContextCompactPolicy.minCtxForMetering` | ported | `internal/swarm/compact_metering_min_ctx.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_MinCtxForMetering_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 118 | `wave_swarm_a` | `internal/swarm/congestion.go:896` | `isDegradedStatus` | ported | `internal/swarm/congestion_degraded.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_IsDegradedStatus_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 119 | `wave_swarm_a` | `internal/swarm/cost.go:466` | `inferUnitFromBucketID` | ported | `internal/swarm/cost_bucket_unit.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_InferUnitFromBucketID_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 120 | `wave_swarm_a` | `internal/swarm/cost.go:681` | `isSingleBucketReserveFamily` | ported | `internal/swarm/cost_reserve_family.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_IsSingleBucketReserveFamily_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 121 | `wave_swarm_a` | `internal/swarm/cost_profile.go:1091` | `isLiteralLiteToken` | ported | `internal/swarm/cost_literal_lite.fari` | `wave_swarm_a_parity_test.go`: TestWaveSwarmA_IsLiteralLiteToken_Parity, TestWaveSwarmA_SharedConstantsAgree | 33d77d2a |
| 122 | `wave_swarm_b` | `internal/swarm/decisions_bridge.go:1032` | `isCanonicalCostTier` | ported | `internal/swarm/decisions_cost_tier.fari` | `decisions_cost_tier_parity_test.go`: TestIsCanonicalCostTierParityAndOracle | a0a1419f |
| 123 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:230` | `NormalizeDecisionTrafficSource` | ported | `internal/swarm/decisions_traffic_source.fari` | `decisions_traffic_source_parity_test.go`: TestDecisionTrafficSourceParityAndOracle | a0a1419f |
| 124 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:241` | `normalizeDecisionTrafficSource` | ported | `internal/swarm/decisions_traffic_source.fari` | `decisions_traffic_source_parity_test.go`: TestDecisionTrafficSourceParityAndOracle | a0a1419f |
| 125 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:252` | `isNonLiveDecisionSource` | ported | `internal/swarm/decisions_traffic_source.fari` | `decisions_traffic_source_parity_test.go`: TestDecisionTrafficSourceParityAndOracle | a0a1419f |
| 126 | `wave_swarm_b` | `internal/swarm/exec_auth.go:19` | `isStyle3ExecutableAgent` | ported | `internal/swarm/exec_auth_policy.fari` | `exec_auth_policy_parity_test.go`: TestIsStyle3ExecutableAgentParityAndOracle | a0a1419f |
| 127 | `wave_swarm_b` | `internal/swarm/host_models.go:393` | `hasAntigravityModelMarker` | ported | `internal/swarm/host_model_markers.fari` | `host_model_markers_parity_test.go`: TestHostModelMarkersParityAndOracle | a0a1419f |
| 128 | `wave_swarm_b` | `internal/swarm/host_models_claude.go:32` | `isBareClaudeCLIAlias` | ported | `internal/swarm/host_model_markers.fari` | `host_model_markers_parity_test.go`: TestHostModelMarkersParityAndOracle | a0a1419f |
| 129 | `wave_swarm_b` | `internal/swarm/host_models_cursor.go:40` | `isCursorAutoModelInfo` | ported | `internal/swarm/host_model_markers.fari` | `host_model_markers_parity_test.go`: TestHostModelMarkersParityAndOracle | a0a1419f |
| 130 | `wave_swarm_b` | `internal/swarm/host_models_opencode.go:78` | `hasNonOpenCodeInternalMarker` | ported | `internal/swarm/host_model_markers.fari` | `host_model_markers_parity_test.go`: TestHostModelMarkersParityAndOracle | a0a1419f |
| 131 | `wave_swarm_b` | `internal/swarm/lineage.go:371` | `isReadOnlyToolAction` | ported | `internal/swarm/lineage_tool_policy.fari` | `lineage_tool_policy_parity_test.go`: TestLineageToolPolicyParityAndOracle | a0a1419f |
| 132 | `wave_swarm_b` | `internal/swarm/lineage.go:375` | `isCoordinatorOnlyToolAction` | ported | `internal/swarm/lineage_tool_policy.fari` | `lineage_tool_policy_parity_test.go`: TestLineageToolPolicyParityAndOracle | a0a1419f |
| 133 | `wave_swarm_c` | `internal/swarm/member_model_selection.go:495` | `isTrivialReadOnlyScoutMemberOrTask` | ported | `internal/swarm/member_model_selection_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 134 | `wave_swarm_c` | `internal/swarm/member_model_selection.go:1219` | `annealMinRank` | ported | `internal/swarm/member_model_selection_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 135 | `wave_swarm_c` | `internal/swarm/member_pin_policy.go` | `validateMemberModelPinFlags` | skipped: Duplicate of pilot_pin (already ported) | — | — | — |
| 136 | `wave_swarm_c` | `internal/swarm/member_pin_policy.go` | `(memberPinPolicy).persistedAllowSpillover` | skipped: Duplicate of pilot_pin (already ported) | — | — | — |
| 137 | `wave_swarm_c` | `internal/swarm/member_placement.go:398` | `isComposerModelID` | ported | `internal/swarm/member_placement_composer.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 138 | `wave_swarm_c` | `internal/swarm/model_taper.go:467` | `isMemberHardPinnedFromTaper` | ported | `internal/swarm/model_taper_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 139 | `wave_swarm_c` | `internal/swarm/model_taper.go:491` | `isMemberProtectedFromStartTaper` | ported | `internal/swarm/model_taper_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 140 | `wave_swarm_c` | `internal/swarm/model_taper.go:519` | `isMemberProtectedFromTaper` | ported | `internal/swarm/model_taper_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 141 | `wave_swarm_c` | `internal/swarm/model_taper_policy.go:76` | `DefaultTreatmentPctForMode` | ported | `internal/swarm/model_taper_policy_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 142 | `wave_swarm_c` | `internal/swarm/model_taper_policy.go:115` | `NormalizeTaperMode` | ported | `internal/swarm/model_taper_policy_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 143 | `wave_swarm_c` | `internal/swarm/model_taper_policy.go` | `normalizePositiveInt` | skipped: Unbounded dynamic scalar fallback (returns runtime `v` when `v > 0`) | — | — | — |
| 144 | `wave_swarm_c` | `internal/swarm/model_taper_policy.go` | `clampIntRange` | skipped: Cross-parameter runtime bounds clamp `[lo, hi]` with unbounded scalar pass-through | — | — | — |
| 145 | `wave_swarm_c` | `internal/swarm/model_taper_remote.go:330` | `remoteProgressRunnableForTaper` | ported | `internal/swarm/model_taper_remote_decisions.fari` | `wave_swarm_c_parity_test.go`: TestWaveSwarmCOracle, TestWaveSwarmCParityGenerated | 53ac88de |
| 146 | `wave_swarm_d` | `internal/swarm/remote_delivery.go:20` | `isActionableSystemHazardAction` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 147 | `wave_swarm_d` | `internal/swarm/restart_recovery.go:200` | `isRestartWakeableLocalBase` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 148 | `wave_swarm_d` | `internal/swarm/restart_recovery.go:215` | `isRestartWakeableLocalAssignee` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 149 | `wave_swarm_d` | `internal/swarm/routing_observe.go:268` | `routingOpen` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 150 | `wave_swarm_d` | `internal/swarm/steering_ledger.go:105` | `canOperateBudgetTransfer` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 151 | `wave_swarm_d` | `internal/swarm/swarm_values.go:17` | `normalizePolicy` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 152 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:32` | `memberBypassesLocalPathIndex` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 153 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:46` | `memberUsesLocalAIMDQuota` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 154 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:110` | `isZeroTokenExecMember` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 155 | `wave_swarm_d` | `internal/swarm/task_claim_witness.go:203` | `witnessMinimum` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6, 64f01c51, 0202457a |
| 156 | `wave_swarm_d` | `internal/swarm/task_declaration.go:117` | `upwardCostTierOverride` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6, 0202457a |
| 157 | `wave_swarm_d` | `internal/swarm/telemetry_state.go:9` | `isTerminalTelemetryPhase` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 158 | `wave_swarm_d` | `internal/swarm/types.go:302` | `NormalizeQuotaClass` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 159 | `wave_swarm_d` | `internal/swarm/types.go:314` | `EffectiveQuotaClass` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 160 | `wave_swarm_d` | `internal/swarm/types.go:327` | `UsesVerifierReserve` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 161 | `wave_swarm_d` | `internal/swarm/types.go` | `NormalizePlacementPolicy` | skipped: 1-line wrapper delegating to `placement.NormalizePolicy` (already ported in `wave_placement` -> `placement_policy.fari`) | — | — | — |
| 162 | `wave_swarm_d` | `internal/swarm/waitfor.go:326` | `isWaitForTerminalTaskStatus` | ported | `internal/swarm/wave_swarm_d.fari` | `wave_swarm_d_parity_test.go`: TestWaveSwarmDOracle, TestWaveSwarmDParity, TestWaveSwarmDSharedTablesAgree | ef7a3eb6 |
| 163 | `wave_swarm_sub` | `internal/swarm/collaboration/blackboard.go:56` | `IsValidBlackboardKind` | ported | `internal/swarm/collaboration/blackboard.fari` | `blackboard_parity_test.go`: TestBlackboardDecisionOracle, TestBlackboardDecisionParity | 4e3d1d2b |
| 164 | `wave_swarm_sub` | `internal/swarm/collaboration/blackboard.go:64` | `IsValidBlackboardStatus` | ported | `internal/swarm/collaboration/blackboard.fari` | `blackboard_parity_test.go`: TestBlackboardDecisionOracle, TestBlackboardDecisionParity | 4e3d1d2b |
| 165 | `wave_swarm_sub` | `internal/swarm/collaboration/boardpolicy/channels.go:65` | `IsTerminalTaskStatus` | ported | `internal/swarm/collaboration/boardpolicy/channels.fari` | `channels_parity_test.go`: TestChannelsDecisionOracle, TestChannelsDecisionParity | 4e3d1d2b |
| 166 | `wave_swarm_sub` | `internal/swarm/commitment/proof/v3_assembly.go:28` | `IsV3AccordPrivacy` | ported | `internal/swarm/commitment/proof/v3_assembly.fari` | `v3_assembly_parity_test.go`: TestV3AssemblyOracle, TestV3AssemblyParity | 4e3d1d2b |
| 167 | `wave_swarm_sub` | `internal/swarm/commitment/proof/v3_assembly.go:92` | `NormalizeReviewSeverity` | ported | `internal/swarm/commitment/proof/v3_assembly.fari` | `v3_assembly_parity_test.go`: TestV3AssemblyOracle, TestV3AssemblyParity | 4e3d1d2b |
| 168 | `wave_swarm_sub` | `internal/swarm/commitment/v3/paillier.go:46` | `clampPaillierPoolSize` | ported | `internal/swarm/commitment/v3/paillier.fari` | `paillier_parity_test.go`: TestPaillierPoolSizeOracle, TestPaillierPoolSizeParity | 4e3d1d2b |
| 169 | `wave_swarm_sub` | `internal/swarm/lifecycle/dependencies.go:93` | `IsTaskTerminalStatus` | ported | `internal/swarm/lifecycle/dependencies.fari` | `dependencies_parity_test.go`: TestDependenciesDecisionOracle, TestDependenciesDecisionParity | 4e3d1d2b |
| 170 | `wave_swarm_sub` | `internal/swarm/lifecycle/dependencies.go:101` | `IsTaskOmittedFromActiveTotal` | ported | `internal/swarm/lifecycle/dependencies.fari` | `dependencies_parity_test.go`: TestDependenciesDecisionOracle, TestDependenciesDecisionParity | 4e3d1d2b |
| 171 | `wave_swarm_sub` | `internal/swarm/lifecycle/effect_outbox.go:146` | `IsValidEffectNamespace` | ported | `internal/swarm/lifecycle/effect_outbox.fari` | `effect_outbox_parity_test.go`: TestEffectOutboxDecisionOracle, TestEffectOutboxDecisionParity | 4e3d1d2b |
| 172 | `wave_swarm_sub` | `internal/swarm/lifecycle/surgery_validation.go:16` | `IsSurgeryEditableStatus` | ported | `internal/swarm/lifecycle/surgery_validation.fari` | `surgery_validation_parity_test.go`: TestSurgeryValidationOracle, TestSurgeryValidationParity | 4e3d1d2b |
| 173 | `wave_swarm_sub` | `internal/swarm/lifecycle/surgery_validation.go:26` | `CanPerformDagSurgery` | ported | `internal/swarm/lifecycle/surgery_validation.fari` | `surgery_validation_parity_test.go`: TestSurgeryValidationOracle, TestSurgeryValidationParity | 4e3d1d2b |
| 174 | `wave_swarm_sub` | `internal/swarm/lineage/pruning.go:68` | `IsPurelyAdmissionQueued` | ported | `internal/swarm/lineage/pruning.fari` | `pruning_parity_test.go`: TestPruningDecisionOracle, TestPruningDecisionParity | 4e3d1d2b |
| 175 | `wave_swarm_sub` | `internal/swarm/lineage/pruning.go:205` | `ResolveMultiSwarmWakeMode` | ported | `internal/swarm/lineage/pruning.fari` | `pruning_parity_test.go`: TestPruningDecisionOracle, TestPruningDecisionParity | 4e3d1d2b |
| 176 | `wave_swarm_sub` | `internal/swarm/model/names.go:7` | `InferModelFamily` | ported | `internal/swarm/model/names.fari` | `names_parity_test.go`: TestNamesModelFamilyOracle, TestNamesModelFamilyParity | 4e3d1d2b |
| 177 | `wave_swarm_sub` | `internal/swarm/resources/admission.go:402` | `NormalizeFamily` | ported | `internal/swarm/resources/admission.fari` | `admission_parity_test.go`: TestAdmissionDecisionOracle, TestAdmissionDecisionParity | 4e3d1d2b |
| 178 | `wave_swarm_sub` | `internal/swarm/resources/admission.go:520` | `inferUnitFromBucketID` | ported | `internal/swarm/resources/admission.fari` | `admission_parity_test.go`: TestAdmissionDecisionOracle, TestAdmissionDecisionParity | 4e3d1d2b |
| 179 | `wave_swarm_sub` | `internal/swarm/runtime/watchdog.go:271` | `closedPermissionPolicy` | ported | `internal/swarm/runtime/watchdog_perm.fari` | `watchdog_perm_parity_test.go`: TestWatchdogClosedPermissionPolicyOracle, TestWatchdogClosedPermissionPolicyParity | 4e3d1d2b |
| 180 | `wave_swarm_sub` | `internal/swarm/state/backend/sql_backend.go:164` | `sqliteCachePagesForDepth` | ported | `internal/swarm/state/backend/sql_backend_cache.fari` | `sql_backend_cache_parity_test.go`: TestSQLiteCachePagesForDepthOracle, TestSQLiteCachePagesForDepthParity | 4e3d1d2b |
| 181 | `wave_swarm_sub` | `internal/swarm/views/graph_metrics.go:484` | `isSurgeryBoardAction` | ported | `internal/swarm/views/graph_metrics.fari` | `graph_metrics_parity_test.go`: TestGraphMetricsDecisionOracle, TestGraphMetricsDecisionParity | 4e3d1d2b |
| 182 | `wave_swarm_sub` | `internal/swarm/views/progress/summary.go:35` | `IsUserActionableAttentionKind` | ported | `internal/swarm/views/progress/summary.fari` | `summary_parity_test.go`: TestSummaryDecisionOracle, TestSummaryDecisionParity | 4e3d1d2b |
| 183 | `wave_swarm_sub` | `internal/swarm/workspace/events.go:22` | `isTerminalNoteResolveStatus` | ported | `internal/swarm/workspace/events.fari` | `events_parity_test.go`: TestWorkspaceEventsDecisionOracle, TestWorkspaceEventsDecisionParity | 4e3d1d2b |
| 184 | `wave_swarm_sub` | `internal/swarm/workspace/events.go:30` | `isArchivableWorkspaceNoteKind` | ported | `internal/swarm/workspace/events.fari` | `events_parity_test.go`: TestWorkspaceEventsDecisionOracle, TestWorkspaceEventsDecisionParity | 4e3d1d2b |

## Benchmark Summary (`ns/op` Old vs New) & Sites > 1 us/call

Measured at `fari-decisions` HEAD `0202457a` (`goarch: amd64`, `Intel(R) Xeon(R) CPU @ 2.20GHz`, `-benchmem -benchtime=150ms -count=1`) across all **163** ported `wave_*` sites. Note: the **10** pilot sites (`pilot_pin`, `pilot_tier`, `pilot_threshold`) predate `wave_rules.md` Rule 5 and have no `Benchmark*` functions in their `*_parity_test.go` files.

- **Measured `wave_*` sites:** `163` (`Old`: min `0.3873` ns/op, median `23.93` ns/op, max `6836` ns/op; `New`: min `32.54` ns/op, median `422.3` ns/op, max `16228` ns/op)
- **Sites slower than 1 microsecond per call (`> 1,000 ns/op`):** **`42` Fari (`New`) sites** (of which `7` sites also exceed `1,000 ns/op` in Go `Old`; total unique sites with `Old` or `New` `> 1,000 ns/op`: `42`). Notably, `upwardCostTierOverride` improved from `6836 ns/op` (Old) to `2781 ns/op` (New, `0.41x`).

### Sites Slower Than 1 Microsecond per Call (`> 1,000 ns/op`)

| # | Task | File | Function | Old ns/op | New ns/op | Ratio (New/Old) | Note |
| ---: | --- | --- | --- | ---: | ---: | ---: | --- |
| 1 | `wave_bridge_b` | `internal/comlinkbridge/git_ref_cooldown.go:333` | `isPeerGitRefFetchFailureText` | 286.9 | 2808 | 9.8x | New > 1 us/call |
| 2 | `wave_harness_cmd` | `cmd/codex-gen/main.go:626` | `inferDefaultRole` | 260.8 | 1539 | 5.9x | New > 1 us/call |
| 3 | `wave_harness_cmd` | `cmd/cursor-gen/main.go:583` | `inferDefaultRole` | 232.9 | 1417 | 6.1x | New > 1 us/call |
| 4 | `wave_harness_cmd` | `cmd/plugin-gen/main.go:486` | `inferDefaultRole` | 207.4 | 1436 | 6.9x | New > 1 us/call |
| 5 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:133` | `isInfraFailureText` | 4652 | 16228 | 3.5x | Both Old & New > 1 us/call |
| 6 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:139` | `isInfraCredentialText` | 342.6 | 13834 | 40.4x | New > 1 us/call |
| 7 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:144` | `isInfraTimeoutText` | 1091 | 15235 | 14.0x | Both Old & New > 1 us/call |
| 8 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:149` | `isInfraCodeSyncOrWorktreeText` | 2188 | 14093 | 6.4x | Both Old & New > 1 us/call |
| 9 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:154` | `isInfraRemoteExecutionText` | 19.55 | 14269 | 729.9x | New > 1 us/call |
| 10 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:161` | `hasQuotaExhaustedText` | 235.7 | 14553 | 61.7x | New > 1 us/call |
| 11 | `wave_swarm_a` | `internal/swarm/accords.go:518` | `mapDisposition` | 195.8 | 1038 | 5.3x | New > 1 us/call |
| 12 | `wave_swarm_a` | `internal/swarm/agent_registry.go:532` | `InferDefaultRoleForAgent` | 450.0 | 1324 | 2.9x | New > 1 us/call |
| 13 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:241` | `normalizeDecisionTrafficSource` | 26.39 | 1030 | 39.0x | New > 1 us/call |
| 14 | `wave_swarm_b` | `internal/swarm/host_models.go:393` | `hasAntigravityModelMarker` | 284.3 | 1689 | 5.9x | New > 1 us/call |
| 15 | `wave_swarm_b` | `internal/swarm/host_models_claude.go:32` | `isBareClaudeCLIAlias` | 2.422 | 1120 | 462.4x | New > 1 us/call |
| 16 | `wave_swarm_b` | `internal/swarm/host_models_cursor.go:40` | `isCursorAutoModelInfo` | 121.2 | 1438 | 11.9x | New > 1 us/call |
| 17 | `wave_swarm_b` | `internal/swarm/host_models_opencode.go:78` | `hasNonOpenCodeInternalMarker` | 240.5 | 1607 | 6.7x | New > 1 us/call |
| 18 | `wave_swarm_b` | `internal/swarm/lineage.go:371` | `isReadOnlyToolAction` | 44.58 | 1195 | 26.8x | New > 1 us/call |
| 19 | `wave_swarm_b` | `internal/swarm/lineage.go:375` | `isCoordinatorOnlyToolAction` | 52.28 | 1257 | 24.0x | New > 1 us/call |
| 20 | `wave_swarm_c` | `internal/swarm/member_model_selection.go:495` | `isTrivialReadOnlyScoutMemberOrTask` | 35.28 | 1474 | 41.8x | New > 1 us/call |
| 21 | `wave_swarm_c` | `internal/swarm/model_taper.go:491` | `isMemberProtectedFromStartTaper` | 2806 | 3426 | 1.2x | Both Old & New > 1 us/call |
| 22 | `wave_swarm_c` | `internal/swarm/model_taper.go:519` | `isMemberProtectedFromTaper` | 3021 | 3326 | 1.1x | Both Old & New > 1 us/call |
| 23 | `wave_swarm_d` | `internal/swarm/remote_delivery.go:20` | `isActionableSystemHazardAction` | 1.948 | 1509 | 774.6x | New > 1 us/call |
| 24 | `wave_swarm_d` | `internal/swarm/restart_recovery.go:200` | `isRestartWakeableLocalBase` | 21.30 | 1214 | 57.0x | New > 1 us/call |
| 25 | `wave_swarm_d` | `internal/swarm/routing_observe.go:268` | `routingOpen` | 2.865 | 1349 | 470.9x | New > 1 us/call |
| 26 | `wave_swarm_d` | `internal/swarm/steering_ledger.go:105` | `canOperateBudgetTransfer` | 39.28 | 1732 | 44.1x | New > 1 us/call |
| 27 | `wave_swarm_d` | `internal/swarm/swarm_values.go:17` | `normalizePolicy` | 32.71 | 1354 | 41.4x | New > 1 us/call |
| 28 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:32` | `memberBypassesLocalPathIndex` | 11.80 | 1811 | 153.5x | New > 1 us/call |
| 29 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:46` | `memberUsesLocalAIMDQuota` | 148.5 | 1497 | 10.1x | New > 1 us/call |
| 30 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:110` | `isZeroTokenExecMember` | 1778 | 3261 | 1.8x | Both Old & New > 1 us/call |
| 31 | `wave_swarm_d` | `internal/swarm/task_claim_witness.go:203` | `witnessMinimum` | 62.32 | 1908 | 30.6x | New > 1 us/call |
| 32 | `wave_swarm_d` | `internal/swarm/task_declaration.go:117` | `upwardCostTierOverride` | 6836 | 2781 | 0.4x | Both Old & New > 1 us/call (Fari faster) |
| 33 | `wave_swarm_d` | `internal/swarm/telemetry_state.go:9` | `isTerminalTelemetryPhase` | 3.059 | 2784 | 910.1x | New > 1 us/call |
| 34 | `wave_swarm_d` | `internal/swarm/types.go:302` | `NormalizeQuotaClass` | 63.82 | 2972 | 46.6x | New > 1 us/call |
| 35 | `wave_swarm_d` | `internal/swarm/types.go:314` | `EffectiveQuotaClass` | 106.2 | 2730 | 25.7x | New > 1 us/call |
| 36 | `wave_swarm_d` | `internal/swarm/types.go:327` | `UsesVerifierReserve` | 158.2 | 3038 | 19.2x | New > 1 us/call |
| 37 | `wave_swarm_d` | `internal/swarm/waitfor.go:326` | `isWaitForTerminalTaskStatus` | 45.49 | 2221 | 48.8x | New > 1 us/call |
| 38 | `wave_swarm_sub` | `internal/swarm/commitment/proof/v3_assembly.go:28` | `IsV3AccordPrivacy` | 5.988 | 2307 | 385.3x | New > 1 us/call |
| 39 | `wave_swarm_sub` | `internal/swarm/commitment/proof/v3_assembly.go:92` | `NormalizeReviewSeverity` | 2.007 | 2050 | 1021.4x | New > 1 us/call |
| 40 | `wave_swarm_sub` | `internal/swarm/lineage/pruning.go:68` | `IsPurelyAdmissionQueued` | 0.8377 | 3421 | 4083.8x | New > 1 us/call |
| 41 | `wave_swarm_sub` | `internal/swarm/lineage/pruning.go:205` | `ResolveMultiSwarmWakeMode` | 1.701 | 2638 | 1550.9x | New > 1 us/call |
| 42 | `wave_swarm_sub` | `internal/swarm/model/names.go:7` | `InferModelFamily` | 796.4 | 4507 | 5.7x | New > 1 us/call |

### Full Benchmark Comparison (`Old` vs `New` per Site)

| # | Task | File | Function | Old ns/op | Old B/op | Old allocs | New ns/op | New B/op | New allocs | Ratio (New/Old) | > 1 us/call |
| ---: | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 | `pilot_pin` | `internal/swarm/member_pin_policy.go:80` | `validateMemberModelPinFlags` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 2 | `pilot_pin` | `internal/swarm/member_pin_policy.go:96` | `resolveMemberPinPolicy` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 3 | `pilot_pin` | `internal/swarm/member_pin_policy.go:126` | `(memberPinPolicy).persistedAllowSpillover` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 4 | `pilot_pin` | `internal/swarm/member_pin_policy.go:139` | `resolveSpawnAllowSpillover` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 5 | `pilot_tier` | `internal/swarm/placement/task_tier.go:33` | `HasMultiFileOwnedScope` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 6 | `pilot_tier` | `internal/swarm/placement/task_tier.go:41` | `HasConcurrencySignal` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 7 | `pilot_tier` | `internal/swarm/placement/task_tier.go:56` | `IsMultiFileConcurrencyTask` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 8 | `pilot_tier` | `internal/swarm/placement/task_tier.go:71` | `SuggestLiteCostTier` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 9 | `pilot_tier` | `internal/swarm/placement/task_tier.go:78` | `SuggestAutoTaskCostTier` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 10 | `pilot_threshold` | `internal/swarm/routing/policy.go:506` | `ShouldEmitGraphSplitHint` | — | — | — | — | — | — | — | n/a (pilot predates Rule 5; no `Benchmark*`) |
| 11 | `wave_bridge_a` | `internal/comlinkbridge/chunker.go:112` | `isValidChunkKind` | 13.74 | 0 | 0 | 121.3 | 31 | 1 | 8.8x | no |
| 12 | `wave_bridge_a` | `internal/comlinkbridge/client.go:58` | `normalizeDisconnectReason` | 52.29 | 2 | 0 | 403.1 | 84 | 3 | 7.7x | no |
| 13 | `wave_bridge_a` | `internal/comlinkbridge/client.go:70` | `normalizeRedialReason` | 73.24 | 4 | 0 | 243.9 | 32 | 2 | 3.3x | no |
| 14 | `wave_bridge_a` | `internal/comlinkbridge/client.go:82` | `normalizeNectereOp` | 15.57 | 0 | 0 | 362.1 | 140 | 4 | 23.3x | no |
| 15 | `wave_bridge_a` | `internal/comlinkbridge/client_event_ring.go:46` | `isTelemetryOp` | 13.69 | 0 | 0 | 229.0 | 78 | 3 | 16.7x | no |
| 16 | `wave_bridge_a` | `internal/comlinkbridge/compute_ops.go:52` | `IsComputeOp` | 13.71 | 0 | 0 | 214.9 | 52 | 2 | 15.7x | no |
| 17 | `wave_bridge_a` | `internal/comlinkbridge/compute_ops.go:60` | `isComputeScopedAllowedOp` | 13.58 | 0 | 0 | 254.6 | 56 | 2 | 18.7x | no |
| 18 | `wave_bridge_a` | `internal/comlinkbridge/data_lanes.go:103` | `isDataLaneOp` | 15.16 | 0 | 0 | 214.6 | 72 | 3 | 14.2x | no |
| 19 | `wave_bridge_a` | `internal/comlinkbridge/fabrica_ops.go:47` | `IsFabricaOp` | 13.66 | 0 | 0 | 216.3 | 60 | 2 | 15.8x | no |
| 20 | `wave_bridge_a` | `internal/comlinkbridge/federation.go:137` | `IsKnownFederationOp` | 277.4 | 76 | 3 | 255.6 | 64 | 3 | 0.9x | no |
| 21 | `wave_bridge_a` | `internal/comlinkbridge/federation.go:145` | `parseEnvTruthy` | 37.49 | 1 | 0 | 234.1 | 56 | 2 | 6.2x | no |
| 22 | `wave_bridge_a` | `internal/comlinkbridge/federation_scoring.go:161` | `NormalizePlacementPolicy` | 45.64 | 2 | 0 | 203.2 | 34 | 1 | 4.5x | no |
| 23 | `wave_bridge_b` | `internal/comlinkbridge/git_ref_cooldown.go:44` | `isLocalFilesystemGitURL` | 36.18 | 0 | 0 | 779.7 | 456 | 6 | 21.6x | no |
| 24 | `wave_bridge_b` | `internal/comlinkbridge/git_ref_cooldown.go:333` | `isPeerGitRefFetchFailureText` | 286.9 | 21 | 0 | 2808 | 997 | 15 | 9.8x | YES (New) |
| 25 | `wave_bridge_b` | `internal/comlinkbridge/handset_error.go:70` | `(*HandsetError).IsLiveHandsetConflict` | 25.88 | 0 | 0 | 892.3 | 301 | 6 | 34.5x | no |
| 26 | `wave_bridge_b` | `internal/comlinkbridge/handset_error.go:82` | `(*HandsetError).IsPermanent` | 19.32 | 0 | 0 | 983.9 | 302 | 7 | 50.9x | no |
| 27 | `wave_bridge_b` | `internal/comlinkbridge/handset_error.go:94` | `(*HandsetError).IsTransient` | 18.29 | 0 | 0 | 751.5 | 300 | 6 | 41.1x | no |
| 28 | `wave_bridge_b` | `internal/comlinkbridge/host_metrics.go:885` | `clampIntRange` | 4.657 | 0 | 0 | 364.8 | 97 | 3 | 78.3x | no |
| 29 | `wave_bridge_b` | `internal/comlinkbridge/inbound_auth_packets.go:383` | `IsRemoteArtifactPacketKind` | 7.071 | 0 | 0 | 185.7 | 16 | 2 | 26.3x | no |
| 30 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:19` | `hasModelEnumMarker` | 113.0 | 13 | 0 | 846.2 | 442 | 6 | 7.5x | no |
| 31 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:36` | `isComposerHostModelID` | 62.10 | 5 | 0 | 910.2 | 405 | 5 | 14.7x | no |
| 32 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:404` | `permissionPolicyRank` | 50.11 | 1 | 0 | 634.3 | 364 | 3 | 12.7x | no |
| 33 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:424` | `permissionPolicyFromRank` | 2.736 | 0 | 0 | 618.1 | 428 | 5 | 225.9x | no |
| 34 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_model.go:443` | `clampInboundPermissionPolicy` | 41.02 | 0 | 0 | 824.5 | 416 | 5 | 20.1x | no |
| 35 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_prompts.go:308` | `isStructuralNoiseLine` | 6.640 | 0 | 0 | 138.6 | 25 | 2 | 20.9x | no |
| 36 | `wave_bridge_b` | `internal/comlinkbridge/inbound_runner_taper.go:184` | `isTerminalCascadeStatus` | 84.76 | 2 | 0 | 287.6 | 74 | 2 | 3.4x | no |
| 37 | `wave_bridge_b` | `internal/comlinkbridge/node_labels.go:271` | `nodeSizeClass` | 3.538 | 0 | 0 | 76.52 | 12 | 1 | 21.6x | no |
| 38 | `wave_bridge_b` | `internal/comlinkbridge/packet_ops.go:117` | `IsPacketOp` | 3.718 | 0 | 0 | 197.0 | 58 | 2 | 53.0x | no |
| 39 | `wave_bridge_b` | `internal/comlinkbridge/packet_types.go:87` | `(PacketKind).Valid` | 3.968 | 0 | 0 | 639.0 | 371 | 6 | 161.0x | no |
| 40 | `wave_bridge_b` | `internal/comlinkbridge/packet_types.go:96` | `IsDarkPacketKind` | 3.763 | 0 | 0 | 626.8 | 371 | 6 | 166.6x | no |
| 41 | `wave_bridge_b` | `internal/comlinkbridge/remote_control_ops.go:70` | `IsRemoteControlOp` | 4.383 | 0 | 0 | 154.4 | 44 | 2 | 35.2x | no |
| 42 | `wave_harness_cmd` | `cmd/codex-gen/main.go:626` | `inferDefaultRole` | 260.8 | 0 | 0 | 1539 | 320 | 11 | 5.9x | YES (New) |
| 43 | `wave_harness_cmd` | `cmd/codex-gen/main.go:673` | `codexSandboxMode` | 1.876 | 0 | 0 | 138.8 | 16 | 1 | 74.0x | no |
| 44 | `wave_harness_cmd` | `cmd/cursor-gen/main.go:583` | `inferDefaultRole` | 232.9 | 0 | 0 | 1417 | 320 | 11 | 6.1x | YES (New) |
| 45 | `wave_harness_cmd` | `cmd/nectere-relay/main.go:402` | `upstreamModeLabel` | 2.051 | 0 | 0 | 69.09 | 16 | 1 | 33.7x | no |
| 46 | `wave_harness_cmd` | `cmd/plugin-gen/main.go:486` | `inferDefaultRole` | 207.4 | 0 | 0 | 1436 | 320 | 11 | 6.9x | YES (New) |
| 47 | `wave_harness_cmd` | `cmd/plugin-gen/targets.go:741` | `codexSandboxForAgent` | 1.819 | 0 | 0 | 135.2 | 16 | 1 | 74.3x | no |
| 48 | `wave_harness_cmd` | `internal/harness/claude/driver.go:478` | `isStrictPolicy` | 21.20 | 0 | 0 | 186.6 | 64 | 3 | 8.8x | no |
| 49 | `wave_harness_cmd` | `internal/harness/codex/threads_events.go:616` | `approvalDecisionForMethod` | 88.06 | 8 | 1 | 614.0 | 168 | 6 | 7.0x | no |
| 50 | `wave_harness_cmd` | `internal/harness/cursor/driver.go:489` | `isStrictPolicy` | 20.76 | 0 | 0 | 336.5 | 128 | 4 | 16.2x | no |
| 51 | `wave_harness_cmd` | `internal/harness/cursor/models.go:385` | `supportsCursorReasoningEffort` | 29.50 | 0 | 0 | 311.8 | 70 | 3 | 10.6x | no |
| 52 | `wave_harness_cmd` | `internal/harness/cursor/transport.go:104` | `isRateLimitText` | 133.3 | 0 | 0 | 672.1 | 307 | 5 | 5.0x | no |
| 53 | `wave_harness_cmd` | `internal/harness/driver.go:588` | `inferRoleFromKind` | 57.98 | 0 | 0 | 512.1 | 128 | 5 | 8.8x | no |
| 54 | `wave_harness_cmd` | `internal/harness/opencode/driver.go:523` | `isStrictPolicy` | 21.59 | 0 | 0 | 291.5 | 128 | 4 | 13.5x | no |
| 55 | `wave_harness_cmd` | `internal/harness/opencode/driver.go:535` | `isAskPolicy` | 22.15 | 0 | 0 | 302.4 | 112 | 4 | 13.7x | no |
| 56 | `wave_harness_cmd` | `internal/harness/opencode/sessions.go:67` | `isDeferredCLISessionID` | 5.108 | 0 | 0 | 323.7 | 147 | 4 | 63.4x | no |
| 57 | `wave_harness_cmd` | `internal/harness/opencode/transport.go:107` | `isRateLimitText` | 261.4 | 48 | 1 | 855.6 | 371 | 6 | 3.3x | no |
| 58 | `wave_misc` | `internal/activeconv/advisory_experiment.go:57` | `(AdvisoryMode).EmitsAdvisory` | 0.3975 | 0 | 0 | 82.56 | 3 | 1 | 207.7x | no |
| 59 | `wave_misc` | `internal/activeconv/advisory_experiment.go:70` | `(AdvisoryMode).AllowsAuto` | 0.4002 | 0 | 0 | 131.6 | 51 | 2 | 328.8x | no |
| 60 | `wave_misc` | `internal/decisions/taper_store.go:369` | `isModelTierGroup` | 53.02 | 0 | 0 | 312.7 | 80 | 4 | 5.9x | no |
| 61 | `wave_misc` | `internal/engine/run_state.go:281` | `isTerminalRunStatus` | 0.4994 | 0 | 0 | 309.0 | 64 | 3 | 618.7x | no |
| 62 | `wave_misc` | `internal/exchange/config.go:370` | `systemdUserFlagUnsupported` | 32.34 | 0 | 0 | 839.2 | 275 | 4 | 25.9x | no |
| 63 | `wave_misc` | `internal/execruntime/process.go:49` | `(BuiltinRole).Valid` | 0.3937 | 0 | 0 | 173.5 | 80 | 3 | 440.7x | no |
| 64 | `wave_misc` | `internal/hygiene/policy.go:144` | `modeRank` | 0.3971 | 0 | 0 | 32.54 | 0 | 0 | 81.9x | no |
| 65 | `wave_misc` | `internal/leaseworker/verify.go:281` | `systemdUnitInactive` | 2.389 | 0 | 0 | 163.9 | 3 | 1 | 68.6x | no |
| 66 | `wave_misc` | `internal/lsclient/session_state.go:324` | `isReadOnlyMCPStepType` | 0.3883 | 0 | 0 | 217.6 | 107 | 3 | 560.4x | no |
| 67 | `wave_misc` | `internal/mcp/prefs.go:217` | `IsValidPlasmaBrightness` | 0.3972 | 0 | 0 | 124.1 | 16 | 2 | 312.4x | no |
| 68 | `wave_misc` | `internal/mcp/prefs.go:227` | `NormalizePlasmaBrightness` | 0.4075 | 0 | 0 | 235.0 | 64 | 3 | 576.7x | no |
| 69 | `wave_misc` | `internal/nodesched/nodesched.go:411` | `NormalizeTaintEffect` | 79.96 | 16 | 1 | 274.3 | 80 | 3 | 3.4x | no |
| 70 | `wave_misc` | `internal/release/rollout.go:455` | `eligibleForWave` | 0.3996 | 0 | 0 | 144.5 | 24 | 3 | 361.6x | no |
| 71 | `wave_misc` | `internal/server/conv_meta_cache.go:78` | `isTerminalStatus` | 0.3883 | 0 | 0 | 176.4 | 64 | 3 | 454.3x | no |
| 72 | `wave_misc` | `internal/server/jev_replay_cases.go:562` | `escalateCostTier` | 0.3909 | 0 | 0 | 93.61 | 8 | 1 | 239.5x | no |
| 73 | `wave_misc` | `internal/server/telemetry.go:809` | `isTerminalSwarmStatus` | 0.3934 | 0 | 0 | 106.8 | 51 | 2 | 271.5x | no |
| 74 | `wave_misc` | `internal/telemetry/usage.go:15` | `usageKey` | 8.410 | 0 | 0 | 210.1 | 107 | 3 | 25.0x | no |
| 75 | `wave_misc` | `runtime/taskpoll/poll.go:15` | `(Progress).Live` | 0.7620 | 0 | 0 | 133.6 | 83 | 2 | 175.3x | no |
| 76 | `wave_placement` | `internal/swarm/placement/policy.go:94` | `CostTierRank` | 125.9 | 0 | 0 | 514.2 | 17 | 2 | 4.1x | no |
| 77 | `wave_placement` | `internal/swarm/placement/policy.go:117` | `CostTierWeight` | 141.9 | 0 | 0 | 545.7 | 17 | 2 | 3.8x | no |
| 78 | `wave_placement` | `internal/swarm/placement/policy.go:138` | `ClampCostTierRank` | 13.51 | 0 | 0 | 406.1 | 54 | 1 | 30.1x | no |
| 79 | `wave_placement` | `internal/swarm/placement/policy.go:159` | `CostTierFromRank` | 15.82 | 0 | 0 | 354.9 | 61 | 2 | 22.4x | no |
| 80 | `wave_placement` | `internal/swarm/placement/policy.go:194` | `QuotaClassDefaultTier` | 44.47 | 0 | 0 | 235.5 | 54 | 2 | 5.3x | no |
| 81 | `wave_placement` | `internal/swarm/placement/policy.go:217` | `NormalizeAnnealingMode` | 28.66 | 0 | 0 | 298.4 | 33 | 3 | 10.4x | no |
| 82 | `wave_placement` | `internal/swarm/placement/policy.go:242` | `IsLiteCascadeQuery` | 37.38 | 0 | 0 | 287.7 | 86 | 3 | 7.7x | no |
| 83 | `wave_placement` | `internal/swarm/placement/policy.go:271` | `ShouldUseStrictPin` | 38.07 | 0 | 0 | 324.6 | 68 | 2 | 8.5x | no |
| 84 | `wave_placement` | `internal/swarm/placement/policy.go:284` | `NormalizeCrossFamily` | 29.77 | 0 | 0 | 350.8 | 69 | 4 | 11.8x | no |
| 85 | `wave_placement` | `internal/swarm/placement/policy.go:300` | `CrossFamilyOpposite` | 42.42 | 0 | 0 | 430.6 | 117 | 4 | 10.2x | no |
| 86 | `wave_placement` | `internal/swarm/placement/policy.go:447` | `LocalUnderPressure` | 15.12 | 0 | 0 | 306.0 | 36 | 4 | 20.2x | no |
| 87 | `wave_placement` | `internal/swarm/placement/policy.go:464` | `NormalizePolicy` | 30.68 | 0 | 0 | 353.9 | 106 | 4 | 11.5x | no |
| 88 | `wave_placement` | `internal/swarm/placement/policy.go:475` | `ResolvePolicy` | 33.56 | 0 | 0 | 468.5 | 128 | 4 | 14.0x | no |
| 89 | `wave_placement` | `internal/swarm/placement/select.go:111` | `CandidateHealthy` | 11.65 | 0 | 0 | 90.91 | 8 | 1 | 7.8x | no |
| 90 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:15` | `BlockingDissentPolicy` | 1.932 | 0 | 0 | 167.1 | 64 | 3 | 86.5x | no |
| 91 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:133` | `isInfraFailureText` | 4652 | 128 | 1 | 16228 | 5917 | 71 | 3.5x | YES (Old & New) |
| 92 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:139` | `isInfraCredentialText` | 342.6 | 0 | 0 | 13834 | 5789 | 70 | 40.4x | YES (New) |
| 93 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:144` | `isInfraTimeoutText` | 1091 | 0 | 0 | 15235 | 5789 | 70 | 14.0x | YES (Old & New) |
| 94 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:149` | `isInfraCodeSyncOrWorktreeText` | 2188 | 0 | 0 | 14093 | 5789 | 70 | 6.4x | YES (Old & New) |
| 95 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:154` | `isInfraRemoteExecutionText` | 19.55 | 0 | 0 | 14269 | 5789 | 70 | 729.9x | YES (New) |
| 96 | `wave_reviewpolicy` | `internal/swarm/reviewpolicy/policy.go:161` | `hasQuotaExhaustedText` | 235.7 | 0 | 0 | 14553 | 5789 | 70 | 61.7x | YES (New) |
| 97 | `wave_routing` | `internal/swarm/routing/outcomes.go:199` | `IsNonWorkTerminalOutcome` | 11.36 | 0 | 0 | 72.42 | 10 | 1 | 6.4x | no |
| 98 | `wave_routing` | `internal/swarm/routing/policy.go:133` | `IsEnabledMode` | 37.22 | 1 | 0 | 173.0 | 4 | 1 | 4.6x | no |
| 99 | `wave_routing` | `internal/swarm/routing/policy.go:138` | `IsActuatingMode` | 38.21 | 1 | 0 | 252.9 | 52 | 2 | 6.6x | no |
| 100 | `wave_routing` | `internal/swarm/routing/policy.go:144` | `ShouldActuate` | 37.50 | 0 | 0 | 237.8 | 26 | 1 | 6.3x | no |
| 101 | `wave_routing` | `internal/swarm/routing/policy.go:149` | `StrategyForCategory` | 11.74 | 0 | 0 | 207.5 | 37 | 1 | 17.7x | no |
| 102 | `wave_routing` | `internal/swarm/routing/policy.go:162` | `IsStartEvalClaimableStatus` | 52.19 | 4 | 0 | 286.5 | 82 | 2 | 5.5x | no |
| 103 | `wave_routing` | `internal/swarm/routing/policy.go:365` | `IsMidTaskTaperDownBlocked` | 13.13 | 0 | 0 | 221.2 | 18 | 2 | 16.8x | no |
| 104 | `wave_routing` | `internal/swarm/routing/policy.go:379` | `CanCommitMidTaskAction` | 15.53 | 0 | 0 | 343.4 | 48 | 3 | 22.1x | no |
| 105 | `wave_swarm_a` | `internal/swarm/accords.go:518` | `mapDisposition` | 195.8 | 0 | 0 | 1038 | 216 | 7 | 5.3x | YES (New) |
| 106 | `wave_swarm_a` | `internal/swarm/accords_resolve.go:500` | `isFallbackReanchorCandidateStatus` | 0.4289 | 0 | 0 | 193.0 | 64 | 3 | 450.0x | no |
| 107 | `wave_swarm_a` | `internal/swarm/agent_registry.go:532` | `InferDefaultRoleForAgent` | 450.0 | 0 | 0 | 1324 | 208 | 12 | 2.9x | YES (New) |
| 108 | `wave_swarm_a` | `internal/swarm/comlink_hooks.go:36` | `IsCoordinatorOnlyAttentionKind` | 24.04 | 0 | 0 | 424.6 | 128 | 4 | 17.7x | no |
| 109 | `wave_swarm_a` | `internal/swarm/comlink_hooks.go:47` | `IsEscalatableAttentionKind` | 60.65 | 0 | 0 | 566.3 | 147 | 5 | 9.3x | no |
| 110 | `wave_swarm_a` | `internal/swarm/compact_history.go:77` | `compactTrialState.canLearn` | 3.835 | 0 | 0 | 422.3 | 32 | 5 | 110.1x | no |
| 111 | `wave_swarm_a` | `internal/swarm/compact_policy.go:186` | `ContextCompactPolicy.minCtxForMetering` | 19.36 | 0 | 0 | 69.70 | 4 | 1 | 3.6x | no |
| 112 | `wave_swarm_a` | `internal/swarm/congestion.go:896` | `isDegradedStatus` | 23.93 | 0 | 0 | 103.6 | 3 | 1 | 4.3x | no |
| 113 | `wave_swarm_a` | `internal/swarm/cost.go:466` | `inferUnitFromBucketID` | 49.41 | 0 | 0 | 362.5 | 107 | 3 | 7.3x | no |
| 114 | `wave_swarm_a` | `internal/swarm/cost.go:681` | `isSingleBucketReserveFamily` | 23.70 | 0 | 0 | 220.6 | 64 | 3 | 9.3x | no |
| 115 | `wave_swarm_a` | `internal/swarm/cost_profile.go:1091` | `isLiteralLiteToken` | 13.98 | 0 | 0 | 549.3 | 131 | 5 | 39.3x | no |
| 116 | `wave_swarm_b` | `internal/swarm/decisions_bridge.go:1032` | `isCanonicalCostTier` | 2.018 | 0 | 0 | 540.6 | 368 | 5 | 267.9x | no |
| 117 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:230` | `NormalizeDecisionTrafficSource` | 26.39 | 1 | 0 | 987.5 | 470 | 10 | 37.4x | no |
| 118 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:241` | `normalizeDecisionTrafficSource` | 26.39 | 1 | 0 | 1030 | 502 | 10 | 39.0x | YES (New) |
| 119 | `wave_swarm_b` | `internal/swarm/decisions_policy.go:252` | `isNonLiveDecisionSource` | 29.57 | 1 | 0 | 891.5 | 412 | 9 | 30.1x | no |
| 120 | `wave_swarm_b` | `internal/swarm/exec_auth.go:19` | `isStyle3ExecutableAgent` | 48.06 | 4 | 0 | 736.6 | 448 | 5 | 15.3x | no |
| 121 | `wave_swarm_b` | `internal/swarm/host_models.go:393` | `hasAntigravityModelMarker` | 284.3 | 26 | 1 | 1689 | 681 | 12 | 5.9x | YES (New) |
| 122 | `wave_swarm_b` | `internal/swarm/host_models_claude.go:32` | `isBareClaudeCLIAlias` | 2.422 | 0 | 0 | 1120 | 480 | 10 | 462.4x | YES (New) |
| 123 | `wave_swarm_b` | `internal/swarm/host_models_cursor.go:40` | `isCursorAutoModelInfo` | 121.2 | 12 | 0 | 1438 | 548 | 11 | 11.9x | YES (New) |
| 124 | `wave_swarm_b` | `internal/swarm/host_models_opencode.go:78` | `hasNonOpenCodeInternalMarker` | 240.5 | 12 | 0 | 1607 | 592 | 12 | 6.7x | YES (New) |
| 125 | `wave_swarm_b` | `internal/swarm/lineage.go:371` | `isReadOnlyToolAction` | 44.58 | 0 | 0 | 1195 | 520 | 9 | 26.8x | YES (New) |
| 126 | `wave_swarm_b` | `internal/swarm/lineage.go:375` | `isCoordinatorOnlyToolAction` | 52.28 | 0 | 0 | 1257 | 534 | 8 | 24.0x | YES (New) |
| 127 | `wave_swarm_c` | `internal/swarm/member_model_selection.go:495` | `isTrivialReadOnlyScoutMemberOrTask` | 35.28 | 0 | 0 | 1474 | 184 | 10 | 41.8x | YES (New) |
| 128 | `wave_swarm_c` | `internal/swarm/member_model_selection.go:1219` | `annealMinRank` | 335.6 | 24 | 3 | 717.4 | 96 | 5 | 2.1x | no |
| 129 | `wave_swarm_c` | `internal/swarm/member_placement.go:398` | `isComposerModelID` | 35.97 | 0 | 0 | 259.5 | 80 | 4 | 7.2x | no |
| 130 | `wave_swarm_c` | `internal/swarm/model_taper.go:467` | `isMemberHardPinnedFromTaper` | 1.920 | 0 | 0 | 197.6 | 51 | 2 | 102.9x | no |
| 131 | `wave_swarm_c` | `internal/swarm/model_taper.go:491` | `isMemberProtectedFromStartTaper` | 2806 | 208 | 12 | 3426 | 272 | 14 | 1.2x | YES (Old & New) |
| 132 | `wave_swarm_c` | `internal/swarm/model_taper.go:519` | `isMemberProtectedFromTaper` | 3021 | 208 | 12 | 3326 | 344 | 16 | 1.1x | YES (Old & New) |
| 133 | `wave_swarm_c` | `internal/swarm/model_taper_policy.go:76` | `DefaultTreatmentPctForMode` | 18.46 | 0 | 0 | 274.1 | 106 | 3 | 14.8x | no |
| 134 | `wave_swarm_c` | `internal/swarm/model_taper_policy.go:115` | `NormalizeTaperMode` | 20.71 | 0 | 0 | 325.5 | 88 | 4 | 15.7x | no |
| 135 | `wave_swarm_c` | `internal/swarm/model_taper_remote.go:330` | `remoteProgressRunnableForTaper` | 29.50 | 0 | 0 | 170.8 | 16 | 2 | 5.8x | no |
| 136 | `wave_swarm_d` | `internal/swarm/remote_delivery.go:20` | `isActionableSystemHazardAction` | 1.948 | 0 | 0 | 1509 | 150 | 5 | 774.6x | YES (New) |
| 137 | `wave_swarm_d` | `internal/swarm/restart_recovery.go:200` | `isRestartWakeableLocalBase` | 21.30 | 0 | 0 | 1214 | 54 | 3 | 57.0x | YES (New) |
| 138 | `wave_swarm_d` | `internal/swarm/restart_recovery.go:215` | `isRestartWakeableLocalAssignee` | 24.57 | 0 | 0 | 966.3 | 70 | 3 | 39.3x | no |
| 139 | `wave_swarm_d` | `internal/swarm/routing_observe.go:268` | `routingOpen` | 2.865 | 0 | 0 | 1349 | 112 | 5 | 470.9x | YES (New) |
| 140 | `wave_swarm_d` | `internal/swarm/steering_ledger.go:105` | `canOperateBudgetTransfer` | 39.28 | 0 | 0 | 1732 | 128 | 5 | 44.1x | YES (New) |
| 141 | `wave_swarm_d` | `internal/swarm/swarm_values.go:17` | `normalizePolicy` | 32.71 | 0 | 0 | 1354 | 80 | 4 | 41.4x | YES (New) |
| 142 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:32` | `memberBypassesLocalPathIndex` | 11.80 | 0 | 0 | 1811 | 84 | 3 | 153.5x | YES (New) |
| 143 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:46` | `memberUsesLocalAIMDQuota` | 148.5 | 0 | 0 | 1497 | 70 | 3 | 10.1x | YES (New) |
| 144 | `wave_swarm_d` | `internal/swarm/task_claim_readiness.go:110` | `isZeroTokenExecMember` | 1778 | 352 | 4 | 3261 | 440 | 8 | 1.8x | YES (Old & New) |
| 145 | `wave_swarm_d` | `internal/swarm/task_claim_witness.go:203` | `witnessMinimum` | 62.32 | 0 | 0 | 1908 | 102 | 4 | 30.6x | YES (New) |
| 146 | `wave_swarm_d` | `internal/swarm/task_declaration.go:117` | `upwardCostTierOverride` | 6836 | 408 | 10 | 2781 | 128 | 5 | 0.4x | YES (Old & New) |
| 147 | `wave_swarm_d` | `internal/swarm/telemetry_state.go:9` | `isTerminalTelemetryPhase` | 3.059 | 0 | 0 | 2784 | 128 | 5 | 910.1x | YES (New) |
| 148 | `wave_swarm_d` | `internal/swarm/types.go:302` | `NormalizeQuotaClass` | 63.82 | 0 | 0 | 2972 | 128 | 10 | 46.6x | YES (New) |
| 149 | `wave_swarm_d` | `internal/swarm/types.go:314` | `EffectiveQuotaClass` | 106.2 | 0 | 0 | 2730 | 80 | 5 | 25.7x | YES (New) |
| 150 | `wave_swarm_d` | `internal/swarm/types.go:327` | `UsesVerifierReserve` | 158.2 | 0 | 0 | 3038 | 144 | 5 | 19.2x | YES (New) |
| 151 | `wave_swarm_d` | `internal/swarm/waitfor.go:326` | `isWaitForTerminalTaskStatus` | 45.49 | 0 | 0 | 2221 | 112 | 5 | 48.8x | YES (New) |
| 152 | `wave_swarm_sub` | `internal/swarm/collaboration/blackboard.go:56` | `IsValidBlackboardKind` | 22.67 | 0 | 0 | 625.2 | 38 | 2 | 27.6x | no |
| 153 | `wave_swarm_sub` | `internal/swarm/collaboration/blackboard.go:64` | `IsValidBlackboardStatus` | 17.27 | 0 | 0 | 543.2 | 8 | 1 | 31.5x | no |
| 154 | `wave_swarm_sub` | `internal/swarm/collaboration/boardpolicy/channels.go:65` | `IsTerminalTaskStatus` | 1.799 | 0 | 0 | 357.5 | 20 | 2 | 198.7x | no |
| 155 | `wave_swarm_sub` | `internal/swarm/commitment/proof/v3_assembly.go:28` | `IsV3AccordPrivacy` | 5.988 | 0 | 0 | 2307 | 407 | 6 | 385.3x | YES (New) |
| 156 | `wave_swarm_sub` | `internal/swarm/commitment/proof/v3_assembly.go:92` | `NormalizeReviewSeverity` | 2.007 | 0 | 0 | 2050 | 372 | 5 | 1021.4x | YES (New) |
| 157 | `wave_swarm_sub` | `internal/swarm/commitment/v3/paillier.go:46` | `clampPaillierPoolSize` | 1.552 | 0 | 0 | 251.9 | 5 | 0 | 162.3x | no |
| 158 | `wave_swarm_sub` | `internal/swarm/lifecycle/dependencies.go:93` | `IsTaskTerminalStatus` | 43.74 | 0 | 0 | 749.6 | 9 | 1 | 17.1x | no |
| 159 | `wave_swarm_sub` | `internal/swarm/lifecycle/dependencies.go:101` | `IsTaskOmittedFromActiveTotal` | 45.23 | 0 | 0 | 468.2 | 8 | 1 | 10.4x | no |
| 160 | `wave_swarm_sub` | `internal/swarm/lifecycle/effect_outbox.go:146` | `IsValidEffectNamespace` | 157.1 | 2 | 0 | 842.8 | 16 | 2 | 5.4x | no |
| 161 | `wave_swarm_sub` | `internal/swarm/lifecycle/surgery_validation.go:16` | `IsSurgeryEditableStatus` | 4.587 | 0 | 0 | 723.3 | 36 | 2 | 157.7x | no |
| 162 | `wave_swarm_sub` | `internal/swarm/lifecycle/surgery_validation.go:26` | `CanPerformDagSurgery` | 1.117 | 0 | 0 | 691.9 | 34 | 2 | 619.4x | no |
| 163 | `wave_swarm_sub` | `internal/swarm/lineage/pruning.go:68` | `IsPurelyAdmissionQueued` | 0.8377 | 0 | 0 | 3421 | 400 | 7 | 4083.8x | YES (New) |
| 164 | `wave_swarm_sub` | `internal/swarm/lineage/pruning.go:205` | `ResolveMultiSwarmWakeMode` | 1.701 | 0 | 0 | 2638 | 476 | 8 | 1550.9x | YES (New) |
| 165 | `wave_swarm_sub` | `internal/swarm/model/names.go:7` | `InferModelFamily` | 796.4 | 18 | 0 | 4507 | 566 | 14 | 5.7x | YES (New) |
| 166 | `wave_swarm_sub` | `internal/swarm/resources/admission.go:402` | `NormalizeFamily` | 32.46 | 4 | 0 | 697.4 | 400 | 7 | 21.5x | no |
| 167 | `wave_swarm_sub` | `internal/swarm/resources/admission.go:520` | `inferUnitFromBucketID` | 43.97 | 2 | 0 | 728.4 | 418 | 7 | 16.6x | no |
| 168 | `wave_swarm_sub` | `internal/swarm/runtime/watchdog.go:271` | `closedPermissionPolicy` | 1.928 | 0 | 0 | 106.9 | 24 | 1 | 55.4x | no |
| 169 | `wave_swarm_sub` | `internal/swarm/state/backend/sql_backend.go:164` | `sqliteCachePagesForDepth` | 0.3873 | 0 | 0 | 56.99 | 10 | 1 | 147.1x | no |
| 170 | `wave_swarm_sub` | `internal/swarm/views/graph_metrics.go:484` | `isSurgeryBoardAction` | 2.881 | 0 | 0 | 155.0 | 52 | 2 | 53.8x | no |
| 171 | `wave_swarm_sub` | `internal/swarm/views/progress/summary.go:35` | `IsUserActionableAttentionKind` | 31.05 | 0 | 0 | 752.0 | 484 | 7 | 24.2x | no |
| 172 | `wave_swarm_sub` | `internal/swarm/workspace/events.go:22` | `isTerminalNoteResolveStatus` | 18.06 | 0 | 0 | 261.1 | 100 | 3 | 14.5x | no |
| 173 | `wave_swarm_sub` | `internal/swarm/workspace/events.go:30` | `isArchivableWorkspaceNoteKind` | 18.55 | 0 | 0 | 266.4 | 74 | 2 | 14.4x | no |

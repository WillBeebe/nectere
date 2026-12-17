# Decision Site Inventory — `internal/comlinkbridge/[a-o]*.go` (`inv_bridge_ao`)

Scope: all **54** top-level non-test Go files matching `internal/comlinkbridge/[a-o]*.go` on branch `fari-decisions` (only subdirectory `internal/comlinkbridge/testdata` contains `action_card_v1_compat.json` and 0 `.go` files; 32,526 total lines across the 54 files).

`fari-ready` obeys `#66` (`@coordinator` / `@ver-a-1` `#50` strict as-written rule): `yes` only when purity is `pure` and every input is a passed-in scalar/word fact expressible using named inputs, numeric comparisons (`< <= > >= == !=`), word sets (`in` / `any` / `starts`), and `match` rows; otherwise `needs arithmetic`, `no: reads state`, `no: substring`, `no: side effects`, or a specific `no: <reason>`.

## Decision Sites

| file:line | function | inputs (facts) | outputs | shape | purity | lines | existing test file | fari-ready |
| --- | --- | --- | --- | --- | --- | ---: | --- | --- |
| `internal/comlinkbridge/action_card.go:318` | `defaultActionOptionsForKind` | `kind string` (normalized attention kind) | `[]ActionOption` (approve/deny/reply variants or `nil` for coordinator-only) | table | pure | 19 | `action_card_boundary_test.go`, `action_card_test.go` | no: calls swarm helper and allocates struct slice |
| `internal/comlinkbridge/action_card.go:338` | `commandHintForEvent` | `kind string`, `eventID string` | command hint string or `""` for coordinator-only kinds | table | pure | 6 | `action_card_test.go` | no: calls swarm helper and fmt.Sprintf |
| `internal/comlinkbridge/chunker.go:57` | `ChunkSendConcurrencyFromEnv` | `NECTERE_COMLINK_CHUNK_CONCURRENCY` env | clamped concurrency `int` in `[1, 64]` (default `DefaultChunkSendConcurrency`) | threshold | reads state | 3 | none | no: reads state |
| `internal/comlinkbridge/chunker.go:61` | `MaxConcurrentTransfersPerPeerFromEnv` | `NECTERE_COMLINK_MAX_CONCURRENT_TRANSFERS_PER_PEER` env | clamped per-peer cap `int` in `[1, 32]` | threshold | reads state | 3 | none | no: reads state |
| `internal/comlinkbridge/chunker.go:72` | `MaxInFlightTransfersFromEnv` | `NECTERE_COMLINK_MAX_INFLIGHT_TRANSFERS` env | clamped in-flight cap `int` in `[16, 4096]` | threshold | reads state | 3 | `scale_1000x_test.go` | no: reads state |
| `internal/comlinkbridge/chunker.go:102` | `MaxTransferBytesFromEnv` | `NECTERE_COMLINK_MAX_TRANSFER_MB` env | max transfer limit `int64` bytes (default `DefaultMaxTransferMB << 20`) | threshold | reads state | 7 | `data_channel_v2_test.go` (indirect via `effectiveMaxTransferBytes`) | no: reads state |
| `internal/comlinkbridge/chunker.go:110` | `ShouldChunkFrame` | `marshaled []byte` (`len > FrameChunkTriggerBytes`) | `bool` | threshold | pure | 1 | `bridge_test.go` | no: takes byte slice instead of byte count |
| `internal/comlinkbridge/chunker.go:112` | `isValidChunkKind` | `kind string` | `bool` (`artifact`, `git_bundle`, `proof_archive`) | keywords | pure | 3 | none | yes |
| `internal/comlinkbridge/chunker_outbound_cache.go:292` | `(*outboundTransferCache).TakeRetransmitFrames` | `transferID`, `peerNumber`, `receivedUpTo int`, `missing []int`, cache entry & clock | `frames []ChunkFrame`, metadata, `ok bool` (respects TTL, `sendDone`, `highestReceived`, cooldown) | threshold | side effects | 64 | `bridge_test.go`, `opt7_mesh_hardening_test.go` | no: side effects |
| `internal/comlinkbridge/client.go:58` | `normalizeDisconnectReason` | `raw string` | canonical metric disconnect reason constant or `other` | table | pure | 26 | `telemetry_test.go` (indirect) | yes |
| `internal/comlinkbridge/client.go:85` | `normalizeRedialReason` | `raw string` | canonical redial reason (`restored` or normalized disconnect reason) | table | pure | 6 | none | yes |
| `internal/comlinkbridge/client.go:92` | `normalizeNectereOp` | `raw string` | bounded metric `Op*` label or `other` | table | pure | 60 | `fabrica_ops_test.go`, `midtask_taper_test.go`, `portus_artifacts_test.go` | yes |
| `internal/comlinkbridge/client.go:212` | `EventRingCapFromEnv` | `NECTERE_COMLINK_EVENT_RING_CAP` env | clamped ring capacity `int` in `[256, 65536]` | threshold | reads state | 17 | `scale_1000x_test.go` | no: reads state |
| `internal/comlinkbridge/client.go:294` | `comlinkInProcessFromEnv` | `NECTERE_COMLINK_MODE`, `NECTERE_COMLINK_INPROCESS` env | `bool` (`inproc` vs `subprocess` carrier mode) | keywords | reads state | 13 | none | no: reads state |
| `internal/comlinkbridge/client_event_ring.go:46` | `isTelemetryOp` | `op string` | `bool` (heartbeat/capacity/board/workspace telemetry ops) | keywords | pure | 8 | `scale_1000x_test.go`, `telemetry_test.go` (indirect) | yes |
| `internal/comlinkbridge/client_event_ring.go:58` | `isTelemetryEvent` | `ev Event` (`Type`, `Text`, `parsedOp`) | `bool` | keywords | pure | 25 | `bridge_test.go`, `perf_bench_test.go`, `workspace_mesh_test.go` | no: substring |
| `internal/comlinkbridge/client_tools.go:359` | `(*Client).parsePacketOutcome` | `raw json.RawMessage`, `callErr error`, `expectCall string` | `(DeliveryEnvelope, error)` (maps transport/daemon/outcome failure classes) | keywords | pure | 49 | `carrier_inproc_test.go`, `cl2_cl3_cl4_wave2_test.go`, `escalation_test.go` (indirect via `DialWithOutcome`/`SayWithOutcome`) | no: substring |
| `internal/comlinkbridge/client_tools.go:526` | `classifyInboundSayEvent` | `ev *Event` | mutates `ev.parsedOp` & emits frame telemetry if `say` contains `nectere_op` | keywords | side effects | 12 | `bridge_test.go`, `auto_routing_test.go` (indirect via `readLoop`) | no: side effects |
| `internal/comlinkbridge/client_tools.go:539` | `resolveApprovedContact` | `peer string`, `contacts []Contact` | `(peerNumber string, error)` (name match, `CommunicationApproved`, base36 check) | keywords | pure | 14 | none | no: iterates dynamic slice and regex |
| `internal/comlinkbridge/compute_ops.go:52` | `IsComputeOp` | `op string` | `bool` (`OpComputeReq` or `OpComputeResp`) | keywords | pure | 3 | `compute_ops_test.go` | yes |
| `internal/comlinkbridge/compute_ops.go:56` | `isComputeScopedAllowedOp` | `op string` | `bool` (5-op allowlist for compute-scoped peers) | table | pure | 8 | `portus_artifacts_test.go` | yes |
| `internal/comlinkbridge/compute_ops.go:215` | `(*PeerSessions).liveComputeQuoteLocked` | `c *hostCircuit`, `peerNum`, `callID`, `now time.Time`, circuit validity | `*compute.Quote` or `nil` (freshness + circuit auth check) | threshold | reads state | 19 | none | no: reads state |
| `internal/comlinkbridge/compute_ops.go:239` | `(*PeerSessions).applyIncomingComputeQuoteLocked` | `c *hostCircuit`, `peerNum`, `callID`, `incoming *HostCapacity`, `now time.Time`, `allowIncomingQuote` | updates or clears peer compute quote cache on circuit/computeState | state | side effects | 40 | none | no: side effects |
| `internal/comlinkbridge/compute_ops.go:324` | `isFreshComputeQuote` | `q compute.Quote` (`Expires`, `FreeCPU`, `FreeMemory`), `now time.Time` | `bool` | threshold | pure | 12 | none | no: time.Time arithmetic |
| `internal/comlinkbridge/compute_ops.go:337` | `isFreshAdvertisedComputeQuote` | `capInfo *HostCapacity` (`UpdatedAt`, `ComputeQuote`), `now time.Time` | `bool` | threshold | pure | 18 | none | no: time.Time arithmetic |
| `internal/comlinkbridge/compute_ops.go:455` | `(*PeerSessions).checkComputeCircuitLocked` | `peerNum`, `requiredCallID`, `expectedClient`, `observeMetrics`, `PeerSessions` maps/circuits | `(callID string, protoVer int, client Carrier, err error)` (fail-closed gate) | state | side effects | 63 | none | no: side effects |
| `internal/comlinkbridge/compute_ops.go:1003` | `decodeComputeWireError` | `errText string` | typed compute/context sentinel error | keywords | pure | 26 | none | no: substring |
| `internal/comlinkbridge/custody_external_custodian.go:389` | `mapCustodyRPCError` | `err error` | wrapped `swarm.ErrExternalCustodian*` sentinel error or original `err` | table | pure | 26 | none | no: checks errors.Is sentinel chain |
| `internal/comlinkbridge/custody_external_custodian.go:416` | `mapCustodianRejectError` | `errText string` | wrapped `ErrExternalCustodianUnavailable` / `ActionCard` / `Policy` error | keywords | pure | 27 | none | no: substring |
| `internal/comlinkbridge/daemon_handler_capacity.go:409` | `localHostKinds` | `ls lsclient.API` driver meta, `modelIDs []string` | prioritized supported host kinds (`codex`, `claude`, `opencode`, `composer`) | table | reads state | 79 | `claude_opencode_hostkind_test.go` | no: reads state |
| `internal/comlinkbridge/daemon_handler_capacity.go:521` | `(*InboundDaemonHandler).requireAllowedParent` | `meta InboundMessageContext`, `h.fed` parent allowlist | `error` (`ErrPeerNotAllowed` or `nil`) | state | reads state | 9 | none | no: reads state |
| `internal/comlinkbridge/daemon_handler_capacity.go:531` | `(*InboundDaemonHandler).requireWorkspacePeer` | `meta InboundMessageContext` (`ProtoVersion`, peer keys), `h.fed` workspace allowlist | `error` (`ErrRemoteParentUnsupported`, `ErrWorkspacePeerNotAllowed`, or `nil`) | state | reads state | 12 | none | no: reads state |
| `internal/comlinkbridge/daemon_handler_repos.go:500` | `isProtectedAgentConfigPath` | `dir string` | `bool` (matches `/.gemini/` subtree) | keywords | pure | 4 | none | no: substring |
| `internal/comlinkbridge/daemon_handler_repos.go:579` | `isHealthyDecisionsRunner` | `r *decisions.ShadowRunner` | `bool` (`r != nil`, non-empty transport, `QueueCap > 0`) | state | reads state | 9 | none | no: reads state |
| `internal/comlinkbridge/data_channel_v2.go:41` | `(*PeerSessions).effectiveMaxTransferBytes` | `f.maxTransferBytes`, `NECTERE_COMLINK_MAX_TRANSFER_MB` env | `int64` max transfer bytes | threshold | reads state | 6 | none | no: reads state |
| `internal/comlinkbridge/data_lanes.go:62` | `DataLanesFromEnv` | `NECTERE_COMLINK_DATA_LANES` env | clamped lane count `int` in `[0, MaxComlinkDataLanes]` | threshold | reads state | 17 | none | no: reads state |
| `internal/comlinkbridge/data_lanes.go:83` | `TaskBatchWindowFromEnv` | `NECTERE_COMLINK_TASK_BATCH_MS` env | clamped `time.Duration` in `[0, 250ms]` (default `DefaultTaskBatchWindow`) | threshold | reads state | 17 | none | no: reads state |
| `internal/comlinkbridge/data_lanes.go:103` | `isDataLaneOp` | `op string` | `bool` (routes bulk/packet ops to striped data lanes) | table | pure | 27 | `packet_cache_test.go`, `portus_artifacts_test.go` | yes |
| `internal/comlinkbridge/data_lanes.go:131` | `(*PeerSessions).desiredDataLaneCountLocked` | `f.dataLaneCount`, `NECTERE_COMLINK_DATA_LANES` env | clamped target data lane count `int` | threshold | reads state | 20 | none | no: reads state |
| `internal/comlinkbridge/data_lanes.go:152` | `(*PeerSessions).effectiveTaskBatchWindow` | `f.taskBatchWindow`, `NECTERE_COMLINK_TASK_BATCH_MS` env | clamped `time.Duration` batch window | threshold | reads state | 17 | none | no: reads state |
| `internal/comlinkbridge/data_lanes.go:170` | `(*PeerSessions).canAcceptInboundPendingLaneLocked` | `f` dual-lane config, `c *hostCircuit` (online/v2/verified/caps/lane count), `inboundCallID` | `bool` | state | reads state | 22 | none | no: reads state |
| `internal/comlinkbridge/data_lanes.go:330` | `(*PeerSessions).acquireDataLaneCall` | `peerNum`, `fallbackCallID`, `c.dataLanes` atomic loads, `dataLaneRR` | `(callID string, release func())` (least-loaded lane or fail-open fallback) | score | side effects | 37 | `data_lanes_test.go`, `data_channel_v2_test.go` (indirect) | no: side effects |
| `internal/comlinkbridge/decision_eval_ops.go:306` | `decodeDecisionEvalWireError` | `errText string` | `context.DeadlineExceeded`, `context.Canceled`, or plain error | keywords | pure | 14 | `decision_eval_ops_test.go` | no: substring |
| `internal/comlinkbridge/decision_eval_ops.go:359` | `(*PeerSessions).authorizeInboundDecisionPeer` | `peerNum`, `callID`, `PeerSessions` allowlists & `hostCircuit` | `(replyCallID, protoVer, client, err)` (fail-closed gate + telemetry) | state | side effects | 45 | none | no: side effects |
| `internal/comlinkbridge/escalation.go:322` | `isDenyEscalationVerb` | `verb string` | `bool` (`deny`, `reject`, `no`, `abort`, `halt`, `pause`) | keywords | pure | 3 | `escalation_test.go` (indirect via `HandleEvent`) | yes |
| `internal/comlinkbridge/escalation.go:333` | `(*EscalationBridge).applyOwnerDecision` | `callID`, `ev EscalationEvent`, `verb`, `rest`, `requestID` | resolves swarm attention / approval / denial and replies on call | table | side effects | 77 | `escalation_test.go` (indirect via `HandleEvent`) | no: side effects |
| `internal/comlinkbridge/fabrica_ops.go:47` | `IsFabricaOp` | `op string` | `bool` (5 Fabrica ops) | keywords | pure | 8 | `fabrica_ops_test.go` | yes |
| `internal/comlinkbridge/fabrica_ops.go:543` | `(*PeerSessions).authorizeInboundFabricaPeer` | `peerNum`, `callID`, `isResp`, `PeerSessions` allowlists & `hostCircuit` | `(replyCallID, peerPubID, protoVer, client, err)` (fail-closed gate) | state | side effects | 49 | none | no: side effects |
| `internal/comlinkbridge/fabrica_ops.go:833` | `decodeFabricaWireError` | `code string`, `errText string` | mapped `fabrica.Err*`, `ErrFabrica*`, or decoded decision-eval error | keywords | pure | 35 | none | no: substring |
| `internal/comlinkbridge/federation.go:114` | `IsDecisionEvalOp` | `op string` | `bool` (`OpDecisionEval` or `OpDecisionEvalResp`) | keywords | pure | 3 | none | yes |
| `internal/comlinkbridge/federation.go:121` | `IsKnownFederationOp` | `op string` | `bool` (canonical Comlink federation op table) | table | pure | 43 | `compute_ops_test.go`, `fabrica_ops_test.go`, `midtask_taper_test.go`, `portus_artifacts_test.go` | yes |
| `internal/comlinkbridge/federation.go:165` | `parseEnvTruthy` | `raw string` | `bool` (`1`, `true`, `yes`, `on`) | keywords | pure | 8 | none | yes |
| `internal/comlinkbridge/federation.go:174` | `comlinkDualLaneFromEnv` | `NECTERE_COMLINK_DUAL_LANE` env | `bool` | keywords | reads state | 3 | none | no: reads state |
| `internal/comlinkbridge/federation.go:1211` | `isNonQueuedDispatchError` | `err error` | `bool` (`ErrFrameTooLarge`, `ErrOutboundQueueFull`, `ErrRemoteParentUnsupported`) | table | pure | 3 | none | no: checks errors.Is sentinel chain |
| `internal/comlinkbridge/federation.go:1258` | `(CircuitSnapshot).SupportsAgreementV3` | `s CircuitSnapshot` (`AgreementProtocol`, `Capacity`, `Capabilities`, `NexumVersion`) | `bool` | keywords | pure | 7 | none | no: iterates dynamic capability slice |
| `internal/comlinkbridge/federation.go:1309` | `prioritizeOutboundQueue` | `items []queuedOutbound` (`Ephemeral`, `Op`) | reordered `[]queuedOutbound` interleaving control bursts and bulk/chunk frames | score | pure | 32 | `multi_tree_federation_test.go` | no: iterates dynamic slice |
| `internal/comlinkbridge/federation_codesync_wire.go:76` | `isValidRemoteWorkOutcome` | `o nex.WorkOutcome` | `bool` (valid work outcome enum or `""`) | table | pure | 8 | `portus_artifacts_test.go` (indirect) | yes |
| `internal/comlinkbridge/federation_scoring.go:64` | `lookupQuotaPct` | `m map[string]int`, `key string` | `(pct int, ok bool)` (exact then case-insensitive quota lookup) | table | pure | 18 | `auto_routing_test.go`, `node_labels_test.go` (indirect via `ScoreHost`) | no: iterates dynamic map |
| `internal/comlinkbridge/federation_scoring.go:161` | `NormalizePlacementPolicy` | `raw string` | canonical policy (`local_only`, `prefer_mesh`, `mesh_only`, `auto_resource`) | table | pure | 14 | `auto_routing_test.go`, `compute_ops_test.go`, `federation_auth_test.go` (indirect) | yes |
| `internal/comlinkbridge/federation_scoring.go:248` | `IsHostDegraded` | `capInfo HostCapacity` (`CPUCores`, `Load1mMilli`, `CPUPressureSomeAvg10Milli`, `SwapUsedBytes`), `localUnderPressure bool` | `bool` (`Load1mMilli > CPUCores*1500` or pressure/swap threshold) | threshold | pure | 15 | `auto_routing_test.go`, `node_labels_test.go` (indirect via `ScoreHost`) | needs arithmetic |
| `internal/comlinkbridge/federation_scoring.go:290` | `prepareScoreHostConfig` | `profile *TaskProfile`, wall clock | `scoreHostConfig` (normalizes weights, freshness windows, affinity config) | threshold | reads state | 41 | `auto_routing_test.go`, `node_labels_test.go` (indirect via `ScoreHost`) | no: reads state |
| `internal/comlinkbridge/federation_scoring.go:360` | `scoreSingleCandidate` | `h *HostCandidate`, `cfg *scoreHostConfig`, `profile *TaskProfile` | `(score int64, degraded bool, rejectReason string)` | score | pure | 206 | `auto_routing_test.go`, `modea_adapters_test.go`, `node_labels_test.go` (via `ScoreHost`) | no: iterates dynamic slice and needs arithmetic |
| `internal/comlinkbridge/federation_scoring.go:567` | `scoreHostCandidates` | `local HostCandidate`, `includeLocal`, `peers []HostCandidate`, `profile TaskProfile` | `ScoreHostResult` (policy filter, scoring, sorted ranking) | score | pure | 160 | `auto_routing_test.go`, `modea_adapters_test.go`, `node_labels_test.go` (via `ScoreHost`) | no: iterates dynamic slice and needs arithmetic |
| `internal/comlinkbridge/federation_scoring.go:728` | `hasModeBTool` | `tools []string`, `taskKind string` | `bool` (`cmd_exec` / `gate_witness` eligibility) | keywords | pure | 10 | `auto_routing_test.go`, `node_labels_test.go` (indirect via `ScoreHost`) | no: iterates dynamic slice |
| `internal/comlinkbridge/federation_scoring.go:763` | `extractHostQuotaPct` | `m map[string]int`, `explicitKey string` | `(pct int, ok bool)` (targeted model quota or best quota in map) | threshold | pure | 19 | `auto_routing_test.go`, `node_labels_test.go` (indirect via `ScoreHost`) | no: iterates dynamic map |
| `internal/comlinkbridge/federation_scoring.go:840` | `estimateDurationHistP95Ms` | `snap telemetry.DurationHistSnapshot` (`Buckets`, `Total`) | `int64` p95 bucket latency estimate in ms | threshold | pure | 33 | `auto_routing_test.go`, `scale_1000x_test.go` (indirect) | no: iterates dynamic slice and needs arithmetic |
| `internal/comlinkbridge/git_ref_cooldown.go:44` | `isLocalFilesystemGitURL` | `raw string` | `bool` (empty, `/` path, or `file://` URL) | keywords | pure | 4 | `load_1001_codesync_test.go` (indirect via cooldown) | yes |
| `internal/comlinkbridge/git_ref_cooldown.go:75` | `recordGitRefRemoteFailure` | `scopeKey`, `remote`, `remoteURL`, `now time.Time` | `(enteredCooldown bool, backoff time.Duration)` (+ global cooldown mutation) | threshold | side effects | 50 | `load_1001_codesync_test.go`, `load_1001_wave2_test.go` | no: side effects |
| `internal/comlinkbridge/git_ref_cooldown.go:144` | `isGitRefRemoteHealthyAt` | `scopeKey`, `remote`, `now time.Time`, global `gitRefCooldownEntries` | `bool` | threshold | reads state | 27 | `load_1001_codesync_test.go` | no: reads state |
| `internal/comlinkbridge/git_ref_cooldown.go:189` | `recordPeerGitRefFetchFailure` | `peerNum string`, `now time.Time`, global peer cooldown map | `(enteredCooldown bool, backoff time.Duration)` (+ map mutation) | threshold | side effects | 40 | `load_1001_wave2_test.go` | no: side effects |
| `internal/comlinkbridge/git_ref_cooldown.go:234` | `isPeerGitRefHealthyAt` | `peerNum string`, `now time.Time`, `peerGitRefCooldownEntries` | `bool` | state | reads state | 10 | `load_1001_wave2_test.go` | no: reads state |
| `internal/comlinkbridge/git_ref_cooldown.go:248` | `acquirePeerGitRefProbe` | `peerNum`, `probeKey`, `now time.Time`, `peerGitRefCooldownEntries` | `bool` (admits half-open recovery probe & updates map) | state | side effects | 24 | `load_1001_wave2_test.go` | no: side effects |
| `internal/comlinkbridge/git_ref_cooldown.go:329` | `isPeerGitRefFetchFailureText` | `text string` | `bool` (14 auth/repo/remote failure error phrases) | keywords | pure | 30 | `load_1001_wave2_test.go` | no: substring |
| `internal/comlinkbridge/git_sync.go:184` | `GitRefThresholdBytesFromEnv` | `NECTERE_COMLINK_GIT_REF_THRESHOLD_KB` env | `int64` byte promotion threshold | threshold | reads state | 11 | `gen_seed_test.go`, `scale_1000x_test.go` (indirect via env) | no: reads state |
| `internal/comlinkbridge/git_sync.go:199` | `MaxRepoSyncTipsFromEnv` | `NECTERE_COMLINK_MAX_REPO_TIPS` env | clamped tip count `int` in `[MaxRepoSyncTips, 128]` | threshold | reads state | 17 | `scale_1000x_test.go` | no: reads state |
| `internal/comlinkbridge/git_sync.go:529` | `allowPublicGitRefRemoteFromEnv` | `NECTERE_COMLINK_ALLOW_PUBLIC_GIT_REMOTE` env | `bool` | keywords | reads state | 8 | `git_sync_hygiene_test.go` (indirect via `ValidateGitRefPushRemote`) | no: reads state |
| `internal/comlinkbridge/git_sync.go:538` | `isPublicGitHostURL` | `rawURL string` | `bool` (`github.com`, `gitlab.com`, `bitbucket.org`, `codeberg.org`) | keywords | pure | 30 | `git_sync_hygiene_test.go` (indirect via `ValidateGitRefPushRemote`) | no: substring |
| `internal/comlinkbridge/git_sync.go:572` | `ValidateGitRefPushRemote` | `ctx`, `repoDir`, `remote string`, git config + env override | `error` (rejects public hosting remotes unless allowed) | state | reads state | 16 | `git_sync_hygiene_test.go` | no: reads state |
| `internal/comlinkbridge/git_sync.go:594` | `isInteractiveAuthGitRemote` | `ctx`, `repoDir`, `remote`, `NECTERE_COMLINK_INTERACTIVE_GIT_SCHEMES` env | `bool` (`corp-auth://` or custom interactive scheme) | keywords | reads state | 24 | `git_sync_hygiene_test.go` | no: reads state |
| `internal/comlinkbridge/git_sync_codesync.go:162` | `PrepareCodeSync` | `req PrepareCodeSyncRequest`, repo dirty state, bundle size, `git_ref` health | `(*PreparedCodeSync, error)` (selects bundle/git_ref/packet_mesh & promotes over threshold) | state | side effects | 246 | `bridge_test.go`, `daemon_handler_test.go`, `gen_seed_test.go`, `inbound_hol_test.go` (+4) | no: side effects |
| `internal/comlinkbridge/git_sync_codesync.go:457` | `ApplyCodeSync` | `req ApplyCodeSyncRequest` (`Mode`, `TransferID`, `BundleBytes`, `RefName`) | `error` (dispatches zero-commit, `git_ref`, `git_bundle`, or `packet_mesh` apply) | table | side effects | 154 | `bridge_test.go`, `gen_seed_test.go`, `inbound_hol_test.go`, `packet_codesync_test.go` (+2) | no: side effects |
| `internal/comlinkbridge/git_sync_gowork.go:307` | `isLocalGoModReplaceTarget` | `target string` | `bool` (`/`, `./`, `../`, `.\`, `..\`, `IsAbs`, or `[A-Za-z]:` drive) | keywords | pure | 14 | `remote_coding_test.go` (indirect via `WriteTransientGoWork`) | no: calls filepath.IsAbs and byte indexing |
| `internal/comlinkbridge/git_sync_gowork.go:393` | `compareGoVersions` | `a string`, `b string` | `int` (`-1`, `0`, `1` over 3-part Go semver) | threshold | pure | 13 | `remote_coding_test.go` (indirect via `WriteTransientGoWork`) | no: string parsing via strconv.Atoi |
| `internal/comlinkbridge/git_sync_packet_mesh.go:525` | `syncPathsOverlap` | `a string`, `b string` | `bool` (exact, `.`, or parent/child path prefix overlap) | keywords | pure | 9 | `remote_coding_test.go` (indirect) | no: string concatenation in prefix check |
| `internal/comlinkbridge/git_sync_packet_mesh.go:605` | `snapshotScopeForFilteredDirty` | `cleanScoped`, `matchedDirty`, `cleanExcluded []string` | narrowed `[]string` path scope (falls back if dirty paths contain glob chars) | table | pure | 12 | `remote_coding_test.go` (indirect) | no: iterates dynamic slice |
| `internal/comlinkbridge/handset_error.go:70` | `(*HandsetError).IsLiveHandsetConflict` | `e *HandsetError` (`e == nil`, `e.Code`) | `bool` (`live_handset_conflict`) | keywords | pure | 6 | `carrier_inproc_test.go`, `handset_error_test.go` | yes |
| `internal/comlinkbridge/handset_error.go:79` | `(*HandsetError).IsPermanent` | `e *HandsetError` (`e == nil`, `e.Code`) | `bool` (5 permanent error codes) | keywords | pure | 15 | `carrier_inproc_google3_test.go`, `carrier_inproc_test.go`, `handset_error_test.go` | yes |
| `internal/comlinkbridge/handset_error.go:97` | `(*HandsetError).IsTransient` | `e *HandsetError` (`e == nil`, `e.Code`) | `bool` (4 transient error codes) | keywords | pure | 14 | `carrier_inproc_test.go`, `handset_error_test.go` | yes |
| `internal/comlinkbridge/host_metrics.go:679` | `collectAvailableTools` | `goMinorTag`, `permPolicy`, `worktree.ResolveBackendMode`, overlay probe | `[]string` (`go1.x`, `gate_witness`, conditional `cmd_exec` / `fuse_overlayfs`) | table | reads state | 17 | `remote_overlay_test.go` | no: reads state |
| `internal/comlinkbridge/host_metrics.go:885` | `clampIntRange` | `v int`, `lo int`, `hi int` | clamped `int` in `[lo, hi]` | threshold | pure | 9 | `host_metrics_test.go` (indirect via `Collect`) | yes |
| `internal/comlinkbridge/host_metrics_linux.go:84` | `isProcOptionalErr` | `err error` | `bool` (`IsNotExist`, `IsPermission`, `ENOTSUP`, `EOPNOTSUPP`) | keywords | pure | 3 | `host_metrics_test.go` (indirect) | no: checks errors.Is sentinel chain |
| `internal/comlinkbridge/inbound_auth_packets.go:158` | `isNonExecTransportRotateErr` | `err error` | `bool` (non-executable / ineligible member token rotate error) | keywords | pure | 8 | none | no: substring |
| `internal/comlinkbridge/inbound_auth_packets.go:383` | `IsRemoteArtifactPacketKind` | `kind PacketKind` | `bool` (`PacketKindWork`, `Review`, `Bundle`, `ReplLog`) | table | pure | 8 | `inbound_auth_packets_test.go`, `packet_cache_test.go` (indirect) | yes |
| `internal/comlinkbridge/inbound_runner.go:964` | `isRunningCascadeStatus` | `status string` | `bool` (`RUNNING` or `WAITING`) | keywords | pure | 4 | none | no: substring |
| `internal/comlinkbridge/inbound_runner.go:969` | `buildAutonomousQuestionAnswers` | `questions []lsclient.AskQuestionEntry` (`Options`, `ID`, `Text`) | `[]lsclient.AskQuestionEntry` (prefers `"recommended"` option else first option / fallback write-in) | score | pure | 23 | none | no: iterates dynamic slice and substring |
| `internal/comlinkbridge/inbound_runner_model.go:19` | `hasModelEnumMarker` | `s string` | `bool` (contains `"MODEL_"`) | keywords | pure | 3 | none | no: substring |
| `internal/comlinkbridge/inbound_runner_model.go:23` | `isComposerHostModelID` | `s string` | `bool` (`"composer"` or `"composer-"` prefix) | keywords | pure | 4 | none | yes |
| `internal/comlinkbridge/inbound_runner_model.go:28` | `hasNonCodexInboundMarker` | `s string` | `bool` (18 non-Codex model family markers or `"pro"`) | keywords | pure | 17 | none | no: substring |
| `internal/comlinkbridge/inbound_runner_model.go:46` | `isClaudeInboundModelID` | `s string` | `bool` (strips qualifier suffix, delegates to `swarm.IsClaudeModelID`) | keywords | pure | 7 | none | no: calls swarm helper and string slicing |
| `internal/comlinkbridge/inbound_runner_model.go:54` | `receivingHostKind` | `ls lsclient.API`, `models []lsclient.ModelInfo` | normalized host kind string or `""` | table | reads state | 23 | none | no: reads state |
| `internal/comlinkbridge/inbound_runner_model.go:78` | `catalogContainsModel` | `models []lsclient.ModelInfo`, `query string` | `bool` | keywords | pure | 12 | none | no: iterates dynamic slice |
| `internal/comlinkbridge/inbound_runner_model.go:91` | `catalogContainsEnabledEnum` | `models []lsclient.ModelInfo`, `enum string` | `bool` | keywords | pure | 8 | none | no: iterates dynamic slice |
| `internal/comlinkbridge/inbound_runner_model.go:109` | `isModelCandidateCompatibleWithHost` | `hostKind`, `cand string`, `models []lsclient.ModelInfo` | `bool` (host-family / catalog compatibility check) | table | pure | 50 | `composable_mesh_e2e_test.go`, `cross_host_inbound_test.go` (indirect via `resolveInboundModel`) | no: iterates dynamic slice |
| `internal/comlinkbridge/inbound_runner_model.go:160` | `isResolvedModelCompatibleWithHost` | `hostKind string`, `res lsclient.ResolvedModel`, `models []lsclient.ModelInfo` | `bool` (rejects `auto:*`, gates `auto` & candidate compatibility) | table | pure | 20 | `composable_mesh_e2e_test.go`, `cross_host_inbound_test.go` (indirect) | no: iterates dynamic slice |
| `internal/comlinkbridge/inbound_runner_model.go:181` | `pickDefaultEnabledModel` | `models []lsclient.ModelInfo`, `hostKind string` | `(lsclient.ResolvedModel, bool)` (prefers compatible default else first enabled) | score | pure | 20 | none | no: iterates dynamic slice |
| `internal/comlinkbridge/inbound_runner_model.go:207` | `resolveInboundModel` | `ctx`, `ls lsclient.API`, `op remoteOpMessage`, `isVerifier bool` | `lsclient.ResolvedModel` (model cascade: explicit, hints, default, fallback) | table | reads state | 94 | `composable_mesh_e2e_test.go`, `cross_host_inbound_test.go` | no: reads state |
| `internal/comlinkbridge/inbound_runner_model.go:302` | `inferInboundProviderFamily` | `label`, `enum`, `requested string` | provider family (`anthropic`, `google`, `openai`, `composer`, `auto`, `""`) | table | pure | 47 | none | no: substring |
| `internal/comlinkbridge/inbound_runner_model.go:369` | `permissionPolicyRank` | `policy string`, `defaultIfEmpty int` | `int` rank (`0`=strict, `1`=bounded_research, `2`=yolo; fail closed `0`) | table | pure | 15 | `inbound_runner_test.go` (indirect via `clampInboundPermissionPolicy`) | yes |
| `internal/comlinkbridge/inbound_runner_model.go:385` | `permissionPolicyFromRank` | `rank int` | `schema.PermissionPolicy*` string | table | pure | 10 | `inbound_runner_test.go` (indirect via `clampInboundPermissionPolicy`) | yes |
| `internal/comlinkbridge/inbound_runner_model.go:401` | `clampInboundPermissionPolicy` | `requested`, `hostPolicy string`, `readOnly`, `isVerifier bool` | effective permission policy (min rank; capped `<= bounded_research` for RO/verifier) | threshold | pure | 11 | `inbound_runner_test.go` | yes |
| `internal/comlinkbridge/inbound_runner_prompts.go:244` | `parseWorkerOutcome` | `raw string` | `(nex.WorkOutcome, bool)` (`completed` on empty, or valid outcome enum) | table | pure | 16 | `fuzz_memopt_test.go`, `opt7_mesh_hardening_test.go` (indirect) | yes |
| `internal/comlinkbridge/inbound_runner_prompts.go:308` | `isStructuralNoiseLine` | `line string` | `bool` (empty, fence prefix ```` ``` ```` / `~~~`, structural punctuation) | keywords | pure | 13 | none | yes |
| `internal/comlinkbridge/inbound_runner_prompts.go:343` | `tryParseWorkerReportEnvelope` | `cand string`, `fullTrimmed string` | `(content, summary string, outcome nex.WorkOutcome, ok bool)` | table | pure | 29 | none | no: JSON parsing and string sanitization |
| `internal/comlinkbridge/inbound_runner_prompts.go:376` | `parseWorkerReportReply` | `lastReply string` | `(content, summary string, outcome nex.WorkOutcome)` (5-tier extraction & fallback) | state | pure | 52 | `fuzz_memopt_test.go`, `opt7_mesh_hardening_test.go` | no: JSON parsing and regex |
| `internal/comlinkbridge/inbound_runner_prompts.go:579` | `parseReviewVerdictReply` | `lastReply string` | `(dissent bool, assessment string)` (fail-closed across JSON/fences/inline objects) | state | pure | 124 | `inbound_runner_test.go` | no: JSON parsing and regex |
| `internal/comlinkbridge/inbound_runner_taper.go:172` | `isInboundSessionUnsafeToInterrupt` | `ss *lsclient.SessionState` (`ReportingWork`, `WaitingStepCount`, `ActiveMutatingTool`, `Status`) | `(reporting bool, unsafe bool)` | state | pure | 11 | `midtask_taper_test.go` (indirect via `HandleMidTaskTaper`) | no: substring |
| `internal/comlinkbridge/inbound_runner_taper.go:184` | `isTerminalCascadeStatus` | `status string` | `bool` (`IDLE`, `DONE`, `COMPLETE`, `FAIL`, `CANCEL`, `ERROR`) | keywords | pure | 9 | `midtask_taper_test.go` | no: substring |
| `internal/comlinkbridge/inbound_runner_taper.go:223` | `(*InboundDaemonHandler).isRunActiveForTaper` | `key inboundExecKey`, `run *inboundRunHandle`, handler map & contexts | `bool` | state | reads state | 15 | `midtask_taper_test.go` (indirect via `HandleMidTaskTaper`) | no: reads state |
| `internal/comlinkbridge/inbound_runner_worktree.go:44` | `inboundTaskSeed` | `op remoteOpMessage` (`ReadOnly`, `SwarmID`, `TaskName`), `spec *CodeSyncSpec`, `gen int` | `(seedRef string, seedGen int)` (gen+1 seed eligibility gate) | table | pure | 12 | `gen_seed_test.go` | no: calls git/seed validators |
| `internal/comlinkbridge/manager.go:786` | `shardForCall` | `callID string`, `numShards int` | shard index in `[0, numShards)` via FNV-32a modulo | other | pure | 8 | `bridge_test.go` | no: computes FNV-32a hash and modulo |
| `internal/comlinkbridge/manager.go:882` | `(*Bridge).reconnectClient` | `b *Bridge` (`restartFn`, delays, `wakeCh`, `ctx`), `HandsetError.IsPermanent` | `bool` (park on permanent error vs exponential backoff redial loop) | state | side effects | 149 | `bridge_reconnect_test.go`, `telemetry_test.go` | no: side effects |
| `internal/comlinkbridge/node_labels.go:185` | `(*operatorNodeConfig).lookup` | `c *operatorNodeConfig`, `peerID string`, `hostLabel string` | `(map[string]string, []NodeTaint)` | table | pure | 23 | `escalation_test.go`, `inbound_auth_packets_test.go`, `load_1001_wave1_test.go`, `modea_adapters_test.go` (+2) | no: iterates dynamic map |
| `internal/comlinkbridge/node_labels.go:271` | `nodeSizeClass` | `cores int` | `"unknown"`, `"small"` (`<16`), `"medium"` (`<48`), or `"large"` | threshold | pure | 12 | `node_labels_test.go` (indirect via `SystemNodeLabels`/`nectere.io/size`) | yes |
| `internal/comlinkbridge/node_labels.go:285` | `SystemNodeLabels` | `capInfo *HostCapacity`, `isLocal bool` | `map[string]string` of `nectere.io/*` trusted node labels | table | pure | 47 | `node_labels_test.go` (indirect via `EffectiveNode`) | no: builds map and iterates slices |
| `internal/comlinkbridge/node_labels.go:335` | `EffectiveNode` | `peerID`, `capInfo *HostCapacity`, `isLocal`, `now time.Time`, operator config file | `(map[string]string, []NodeTaint)` (system + operator overrides + drain taint) | table | reads state | 35 | `node_labels_test.go` | no: reads state |
| `internal/comlinkbridge/node_labels.go:409` | `evaluateNodePlacement` | `h *HostCandidate`, `placement *nodePlacement`, `now time.Time`, operator config | `(affinityScore int64, rejectReason string)` | score | reads state | 38 | `node_labels_test.go` (indirect via `ScoreHost`) | no: reads state |

## Scope Coverage & Exclusions

- **34 `[a-o]*.go` files with decision sites (126 sites above):** `action_card.go`, `chunker.go`, `chunker_outbound_cache.go`, `client.go`, `client_event_ring.go`, `client_tools.go`, `compute_ops.go`, `custody_external_custodian.go`, `daemon_handler_capacity.go`, `daemon_handler_repos.go`, `data_channel_v2.go`, `data_lanes.go`, `decision_eval_ops.go`, `escalation.go`, `fabrica_ops.go`, `federation.go`, `federation_codesync_wire.go`, `federation_scoring.go`, `git_ref_cooldown.go`, `git_sync.go`, `git_sync_codesync.go`, `git_sync_gowork.go`, `git_sync_packet_mesh.go`, `handset_error.go`, `host_metrics.go`, `host_metrics_linux.go`, `inbound_auth_packets.go`, `inbound_runner.go`, `inbound_runner_model.go`, `inbound_runner_prompts.go`, `inbound_runner_taper.go`, `inbound_runner_worktree.go`, `manager.go`, `node_labels.go`.
- **20 `[a-o]*.go` files with zero decision sites (pure RPC/transport/persistence/facade/worktree/stub plumbing, 34 + 20 = 54 files):**
  - `carrier.go`, `carrier_inproc.go`, `carrier_inproc_google3.go`: Comlink `Carrier` interface, in-process dial/ring/answer/say router, google3 build stub.
  - `chunker_reassembler.go`: Lock-free chunk decoding, base64/SHA-256 verification, slab/temp-file byte reassembly.
  - `custody_rpc.go`, `custody_rpc_transport.go`: Ed25519 signing/verification, custody manifest serialization, Comlink custody RPC transport.
  - `daemon_handler.go`, `daemon_handler_dispatch.go`, `daemon_handler_taper.go`: Daemon lifecycle wiring, inbound RPC dispatch/dedup/rollup plumbing, remote taper state translation.
  - `escalation_delivery.go`: Pending escalation prompt dial/retry delivery queue.
  - `federation_compatibility.go`, `federation_facade.go`, `federation_persistence.go`, `federation_store.go`, `federation_taper_wire.go`, `federation_workspace_wire.go`: Durability checks, 96 pass-through mutex facade wrappers, JSON/SQLite persistence, wire cloning/packing.
  - `git_sync_multirepo.go`: Multi-repo git worktree checkout/teardown plumbing.
  - `host_metrics_other.go`: Non-Linux OS metrics platform stub.
  - `inbound_runner_lifecycle.go`, `inbound_runner_ro_cache.go`: Execution mutex/cancel tracking and shared read-only worktree reference-count cache.
- **Excluded helpers inside active files:** schema/rune validators (`isDisallowedActionRune`, `validActionRunes`, `ValidateGitSHA`, `ValidateGitRefName`, `ValidateGitRemoteName`, `ValidateNodePlacement`, `isTwoHexName`), trivial string/math utilities (`boolLabel`, `nonEmptyString`, `minInt`, `maxInt`, `sanitizeLabelName`, EMA smoothing `emaInt64`/`applyCapacityEMA`), measurement parsers (`parseProcLoadavg`, `parseProcMeminfo`, `parseProcStatCPU`, `computeProcCPUIdlePct`, `parseProcPressureCPU`), JSON/env builders (`ConfigFromEnv`, `BuildEscalationActionCard`, `mcpArgs`), repo lookup chains (`resolveRepoDir`, `resolveRepoDirForSwarm`), and high-level I/O event/cascade drivers (`readLoop`, `HandleEvent`, `handleOwnerReply`, `driveInboundCascade`, `HandleMidTaskTaper`).

## Summary Counts

- **Total decision sites:** 126

### By shape
- `table`: 32
- `keywords`: 41
- `threshold`: 28
- `score`: 7
- `state`: 17
- `other`: 1

### By purity
- `pure`: 80
- `reads state`: 32
- `side effects`: 14

### By fari-ready
- `yes`: 28
- `needs arithmetic`: 1
- `no: reads state`: 32
- `no: substring`: 16
- `no: side effects`: 14
- `no: <other reason>` (subtotal): 35
  - `no: iterates dynamic slice`: 8
  - `no: checks errors.Is sentinel chain`: 3
  - `no: iterates dynamic map`: 3
  - `no: iterates dynamic slice and needs arithmetic`: 3
  - `no: time.Time arithmetic`: 2
  - `no: JSON parsing and regex`: 2
  - `no: calls swarm helper and allocates struct slice`: 1
  - `no: calls swarm helper and fmt.Sprintf`: 1
  - `no: takes byte slice instead of byte count`: 1
  - `no: iterates dynamic slice and regex`: 1
  - `no: iterates dynamic capability slice`: 1
  - `no: calls filepath.IsAbs and byte indexing`: 1
  - `no: string parsing via strconv.Atoi`: 1
  - `no: string concatenation in prefix check`: 1
  - `no: iterates dynamic slice and substring`: 1
  - `no: calls swarm helper and string slicing`: 1
  - `no: JSON parsing and string sanitization`: 1
  - `no: calls git/seed validators`: 1
  - `no: computes FNV-32a hash and modulo`: 1
  - `no: builds map and iterates slices`: 1

# Inventory: `internal/comlinkbridge/[p-z]*.go` Decision Sites

Scope: all 54 non-test Go source files matching `internal/comlinkbridge/[p-z]*.go` (`packet_*`, `peer_*`, `portus_*`, `remote_*`, `review_*`, `task_*`, `workspace_*`, 31,201 lines total): 28 files contain decision sites and 26 contain only I/O, storage, serialization, or transport plumbing (`packet_merkle.go`, `packet_nex_bridge.go`, `packet_router_control.go`, `packet_router_data.go`, `packet_stream.go`, `packet_swarm.go`, `packet_swarm_live.go`, `peer_sessions_codesync.go`, `peer_sessions_delivery.go`, `peer_sessions_inbound.go`, `peer_sessions_inbound_handshake.go`, `peer_sessions_inbound_transfers.go`, `peer_sessions_operations.go`, `peer_sessions_remote_control_inbound.go`, `peer_sessions_state.go`, `peer_sessions_taper.go`, `remote_capacity_journal.go`, `remote_child_journal.go`, `remote_inbound_journal.go`, `remote_journal.go`, `remote_journal_lock_other.go`, `remote_journal_lock_unix.go`, `remote_journal_sql.go`, `review_overflow.go`, `task_progress_coalescer.go`, `workspace_digest_batch.go`).
No Go files were modified.

Note on strict `fari-ready` classification (Board #22, #50, #66, #82): `yes` is assigned only when every input is a passed-in fact and the function AS WRITTEN uses only planned Fari forms (named inputs, numeric `< <= > >=`, sets with `in` / `any-in` / `starts` / `contains` on fixed phrases, match rows). Functions reading live controller/config/map/env/clock/runtime state are marked `no: reads state`; computed/token-boundary pattern matchers (`containsStandaloneStatusCode`, `IsAuthFailureError` with `ToLower` + boundary-checked `401`/`403`) are marked `no: regex`.

file:line | function | inputs (facts) | outputs | shape (table, keywords, threshold, score, state, other) | purity (pure, reads state, side effects) | lines | existing test file | fari-ready (yes / needs arithmetic / no: reason)
--- | --- | --- | --- | --- | --- | --- | --- | ---
packet_cache.go:119 | CalibratePacketCacheMemoryLimit | requestedMax int64, processMemLimit int64, runtime debug.SetMemoryLimit | int64 RAM byte cap | threshold | reads state | 23 | packet_cache_test.go | no: reads state
packet_cache.go:387 | (*PacketCache).checkAccessLocked | swarmID, streamID, authorID string, pub ed25519.PublicKey, cache ACL maps, swarmAuthorizer | error (nil or ErrPacketCacheACL) | table | side effects | 25 | packet_cache_test.go | no: reads cache ACL maps/callback and increments aclRejections
packet_ops.go:52 | IsPacketOp | op string | bool | table | pure | 13 | packet_cache_test.go | yes
packet_router.go:878 | (*PacketRouter).effectiveHopTTL | ttl int, r.cfg.DefaultHopTTL int | int clamped TTL in [1, MaxMeshHopTTL] | threshold | reads state | 9 | packet_mesh_test.go | no: reads state
packet_router_policy.go:94 | (*PacketRouter).FilterAllowedPeers | kind PacketKind, peers []string, router default/peer kind policies | []string allowed peer IDs | table | reads state | 21 | packet_custody_filter_test.go | no: reads state
packet_router_policy.go:116 | (*PacketRouter).filterAllowedPeersForStream | sk routerStreamKey, peers []string, router streamKinds and kind policies | []string allowed peer IDs for stream | table | reads state | 36 | none | no: reads state
packet_router_policy.go:153 | intersectKindPolicies | a PacketKindPolicy, b PacketKindPolicy | PacketKindPolicy strictest intersection | table | pure | 39 | packet_custody_filter_test.go | no: loops over variable AllowedKinds and DeniedKinds slices
packet_router_policy.go:193 | (*PacketRouter).effectiveKindPolicyLocked | peerID string, r.defaultKindPolicy, r.peerKindPolicies | *PacketKindPolicy effective policy or nil | table | reads state | 26 | none | no: reads state
packet_router_want.go:309 | (*PacketRouter).pickUpstreamPeersLocked | sk routerStreamKey, seq uint64, streamKind, hasKind, neighbors, routePath, router maps | []string ranked upstream peer IDs | score | reads state | 63 | packet_mesh_test.go | no: reads state
packet_router_want.go:373 | (*PacketRouter).forwardTargetsForKind | kind PacketKind, fromPeer, routePath, targetPeer, already map | []string kind-permitted forward peers | table | reads state | 6 | packet_custody_filter_test.go | no: reads state
packet_router_want.go:380 | (*PacketRouter).forwardTargets | fromPeer, routePath, targetPeer, already map, transport peers, peerHealth | []string next-hop peer IDs | table | reads state | 20 | packet_mesh_test.go | no: reads state
packet_scheduler.go:64 | (PacketSchedulerConfig).normalized | PacketSchedulerConfig raw timeout, cwnd, RTT, EWMA, and backoff bounds | PacketSchedulerConfig normalized defaults and bounds | threshold | pure | 82 | packet_cache_test.go | no: sets time.Now func pointer and normalizes float64/Duration struct
packet_scheduler.go:394 | (*MultipathPacketScheduler).computeRTOLocked | srtt, rttvar time.Duration, s.cfg.{InitialRTT, HedgeRTTMultiplier, MinRTO, MaxRTO} | time.Duration clamped RTO | threshold | reads state | 16 | packet_scheduler_test.go | no: reads state
packet_scheduler_dispatch.go:16 | (*MultipathPacketScheduler).isLaneEligibleLocked | p *schedulerPeer, l *schedulerLane, now time.Time | bool | threshold | pure | 12 | packet_scheduler_test.go | needs arithmetic
packet_scheduler_dispatch.go:29 | (*MultipathPacketScheduler).scoreLaneLocked | p *schedulerPeer, l *schedulerLane, now time.Time, s.cfg.{DefaultChunkBytes, HedgeRTTMultiplier} | float64 composite lane score | score | reads state | 24 | packet_scheduler_test.go | no: reads state
packet_scheduler_dispatch.go:54 | (*MultipathPacketScheduler).selectBestCandidateLocked | now time.Time, excludeAttempts []*schedulerAttempt, preferDistinctPeer bool, scheduler peers | (*schedulerPeer, *schedulerLane, bool) | score | reads state | 82 | packet_scheduler_test.go | no: reads state
packet_scheduler_dispatch.go:192 | (*MultipathPacketScheduler).NextAssignments | now time.Time, maxCount int, pendingHeap, inFlightChunks, peer/lane states | []PacketAssignment scheduled chunks/hedges | score | side effects | 75 | packet_scheduler_test.go | no: mutates pending heap and attempt maps while scoring lanes
packet_scheduler_dispatch.go:277 | (*MultipathPacketScheduler).allAttemptsExceededSelfHedgeLocked | ch *schedulerChunk, now time.Time, s.cfg.{InitialRTT, HedgeRTTMultiplier} | bool | threshold | reads state | 16 | packet_scheduler_test.go | no: reads state
packet_scheduler_dispatch.go:294 | (*MultipathPacketScheduler).eligibleForFastTailStealLocked | ch *schedulerChunk, candLane *schedulerLane, now time.Time, s.cfg.{InitialRTT, HedgeRTTMultiplier} | bool | threshold | reads state | 24 | packet_scheduler_test.go | no: reads state
packet_scheduler_feedback.go:152 | (*MultipathPacketScheduler).recordPathSuccessLocked | p *schedulerPeer, l *schedulerLane, ackBytes int, rtt, now time.Time, s.cfg | updates SRTT, RTTVAR, RTO, AIMD cwnd, EWMA throughput, health | state | side effects | 67 | packet_scheduler_test.go | no: mutates peer/lane state and uses RFC 6298/AIMD/EWMA float arithmetic
packet_scheduler_feedback.go:220 | (*MultipathPacketScheduler).computePeerHealthLocked | p *schedulerPeer (quarantined, totalInvalidSigs, lossRateEWMA, consecutiveLosses, healthScore), recover bool | float64 health score in [0.0, 1.0] | score | pure | 21 | packet_scheduler_test.go | needs arithmetic
packet_scheduler_feedback.go:242 | (*MultipathPacketScheduler).applyHedgeLossPenaltyLocked | dup *schedulerAttempt, now time.Time, s.{peers, cfg} | multiplicative cwnd/ssthresh decay, conditional loss and backoff | state | side effects | 46 | packet_scheduler_test.go | no: mutates peer/lane state and uses float/EWMA arithmetic
packet_scheduler_feedback.go:289 | (*MultipathPacketScheduler).computeBackoffLocked | exponent int, s.cfg.{BaseBackoff, MaxBackoff} | time.Duration capped exponential backoff | threshold | reads state | 4 | packet_scheduler_test.go | no: reads state
packet_scheduler_feedback.go:303 | (*MultipathPacketScheduler).markLossLocked | attemptID uint64, now time.Time, timedOut bool, scheduler maps/heap/cfg | LossResult and mutates cwnd, backoff, heap | state | side effects | 72 | packet_scheduler_test.go | no: mutates scheduler maps/heap and uses AIMD float arithmetic
packet_scheduler_feedback.go:381 | (*MultipathPacketScheduler).MarkInvalidSignature | peerID string, lane int, attemptID uint64, now time.Time, reason string | InvalidSignatureResult and optional peer quarantine | state | side effects | 105 | packet_scheduler_test.go | no: locks scheduler, mutates peer/attempts/heap, and uses arithmetic
packet_swarm_fetch.go:55 | validateFetchStreamKind | req FetchStreamRequest, kind PacketKind, source string | error (kind mismatch or policy denial) | table | pure | 17 | none | no: delegates to PacketKindPolicy.Allows with variable slices
packet_swarm_fetch.go:73 | effectiveFetchKindPolicy | reqPolicy *PacketKindPolicy, routerDefault *PacketKindPolicy | *PacketKindPolicy effective policy or nil | table | pure | 21 | none | no: delegates to intersectKindPolicies with variable slices
packet_swarm_fetch.go:947 | (*fetchCoordinator).selectBestPeerForSeq | seq uint64, tried map[string]bool, now time.Time, router peerHave, schedulers | (peerID string, isHedge bool, ok bool) | score | side effects | 80 | packet_mesh_test.go | no: scans router/coordinator maps and rebuilds peer schedulers
packet_swarm_fetch.go:1028 | (*fetchCoordinator).pickHighestScorePeer | candidates []string, now time.Time, coordinator schedulers | (peerID string, ok bool) | score | side effects | 20 | packet_mesh_test.go | no: loops over variable candidates slice and ensures peer schedulers
packet_swarm_fetch.go:1049 | peerAvailableCwnd | ps PeerSnapshot (Lanes slice) | int free cwnd slots | threshold | pure | 12 | packet_mesh_test.go | no: loops over variable Lanes slice and uses float math.Floor
packet_swarm_fetch.go:1062 | bestPeerSRTT | ps PeerSnapshot (Lanes slice), fallback time.Duration | time.Duration min active SRTT | score | pure | 14 | packet_mesh_test.go | no: loops over variable Lanes slice and compares durations
packet_swarm_fetch.go:1077 | scorePeerFromSnapshot | ps PeerSnapshot, cfg PacketSchedulerConfig, now time.Time | float64 composite peer score | score | pure | 26 | packet_mesh_test.go | no: loops over variable Lanes slice and uses float64 arithmetic
packet_swarm_subscribe.go:179 | matchesPacketFilter | filter PacketSubscriptionFilter, swarmID, streamID string, kind PacketKind | bool | table | pure | 12 | packet_mesh_test.go | no: scans variable filter.Kinds slice
packet_types.go:87 | (PacketKind).Valid | k PacketKind | bool | table | pure | 15 | packet_cache_test.go | yes
packet_types.go:105 | IsDarkPacketKind | k PacketKind | bool | table | pure | 3 | packet_custody_filter_test.go | yes
packet_types.go:169 | (PacketKindPolicy).Allows | p PacketKindPolicy (AllowedKinds, DeniedKinds), k PacketKind | error (nil, ErrInvalidPacket, or ErrPacketKindDenied) | table | pure | 12 | packet_custody_filter_test.go | no: scans variable AllowedKinds and DeniedKinds slices
peer_directory.go:492 | effectiveCapacityForEntry | ent *peerDirCircuitEntry, now time.Time | HostCapacity adjusted for virtual slot reservations | threshold | pure | 31 | auto_routing_test.go | no: loops over variable reservations slice and adjusts slot counts
peer_directory.go:1021 | fedPeerInfoLess | a, b *swarm.FederationPeerInfo (Eligible, Online, Score, ProfileVerified, PeerNumber) | bool | score | pure | 15 | auto_routing_test.go | no: compares string ordering (< on PeerNumber) and struct pointers
peer_directory.go:1089 | evaluateEntryEligibilityWithConfig | ent *peerDirCircuitEntry, capInfo HostCapacity, cfg *scoreHostConfig, profile *TaskProfile | (eligible bool, reason string, score int64) | score | pure | 43 | auto_routing_test.go | no: delegates to scoreSingleCandidate with dynamic slices and scoring
peer_directory.go:1133 | evaluateEntryEligibility | ent *peerDirCircuitEntry, minFree, maxStale, targetFamily, targetBucket, prefRole, requireGitRef, now | (eligible bool, reason string, score int64) | score | pure | 25 | auto_routing_test.go | no: delegates to scoreSingleCandidate with dynamic slices and scoring
peer_policy.go:89 | (PeerInboundPolicy).ChildSwarmsAllowed | p.AllowChildSwarms *bool | bool (true when nil) | table | pure | 3 | peer_policy_test.go | no: dereferences nullable *bool pointer field
peer_policy.go:183 | (*PeerPolicySet).LocalReservedForTotal | s.LocalReservedSlots int, s.LocalReservedFraction float64, totalCap int | int reserved local slots | threshold | pure | 23 | peer_policy_test.go | needs arithmetic
peer_policy.go:209 | (PeerInboundPolicy).EffectiveMaxSlots | p.MaxSlots int, p.MaxSlotFraction float64, totalCap int | int effective max slots | threshold | pure | 30 | peer_policy_test.go | needs arithmetic
peer_policy.go:414 | allowCrossOwnerDispatchFromEnv | NECTERE_ALLOW_CROSS_OWNER_DISPATCH env var | bool | table | reads state | 3 | peer_policy_test.go | no: reads state
peer_policy.go:420 | clampInboundPermissionPolicyWithPeer | requested, hostPolicy, peerMaxPolicy string, readOnly, isVerifier bool | string clamped policy (strict/bounded_research/yolo) | table | pure | 16 | peer_policy_test.go | no: delegates to helper functions and normalizes strings.TrimSpace
peer_policy.go:439 | ApplyPeerPolicyToCapacity | policySet *PeerPolicySet, peerNum string, allowCrossOwner bool, totalCap, peerActive, crossOwnerActive int, baseCap HostCapacity | HostCapacity clamped by policy | threshold | pure | 81 | peer_policy_test.go | no: indexes Peers map and computes slot bounds
peer_policy.go:521 | (*InboundDaemonHandler).crossOwnerDispatchAllowed | h.allowCrossOwner *bool, env NECTERE_ALLOW_CROSS_OWNER_DISPATCH | bool | table | reads state | 6 | peer_policy_test.go | no: reads state
peer_policy.go:599 | (*InboundDaemonHandler).checkInboundPolicyPreflight | ctx, peerNum, swarmID, taskName, opRepoFP, codeSync, codeSyncs, workspaceURIs, explicitRepoDir, isChildSwarm | error | table | reads state | 26 | peer_policy_test.go | no: reads state
peer_policy.go:626 | (*InboundDaemonHandler).checkPeerAllowedRepos | ctx, peerNum, allowedRepos []string, swarmID, taskName, opRepoFP, codeSync, codeSyncs, workspaceURIs, explicitRepoDir | error | keywords | reads state | 118 | peer_policy_test.go | no: reads state
peer_policy.go:745 | (*InboundDaemonHandler).acquirePeerExecutionSlot | peerNum string, handler active slot counters and PeerPolicySet | (func() release, error) | threshold | side effects | 62 | peer_policy_test.go | no: mutates handler slot counters and emits async backpressure
peer_sessions.go:125 | (*PeerSessions).IsAllowedParent | peerNumber, peerPubID string, f.{allowedParents, circuits} | bool | table | reads state | 27 | auto_routing_test.go | no: reads state
peer_sessions.go:230 | (*PeerSessions).IsAllowedWorker | peerNumber, peerPubID string, f.{allowedWorkers, allowedParents, circuits} | bool | table | reads state | 28 | auto_routing_test.go | no: reads state
peer_sessions.go:1118 | (*PeerSessions).isPeerAllowedForOutboundLocked | peerNum string, c *hostCircuit, f.{allowedWorkers, allowedParents, workspacePeers} | bool | table | reads state | 20 | none | no: reads state
peer_sessions_auth_breaker.go:127 | nextAuthBreakerBackoff | cur, base, maxDelay time.Duration | time.Duration exponential backoff | threshold | pure | 10 | federation_auth_test.go | needs arithmetic
peer_sessions_auth_breaker.go:141 | (*PeerAuthBreaker).RecordFailure | peer string, breaker map/config, now clock | transitions breaker to open/exponential backoff | state | side effects | 41 | federation_auth_test.go | no: mutates breaker map, reads clock, and uses duration arithmetic
peer_sessions_auth_breaker.go:209 | (*PeerAuthBreaker).Allow | peer string, breaker map, now clock | bool (admits closed or single halfOpen probe) | state | side effects | 31 | federation_auth_test.go | no: mutates halfOpen state, reads map and clock
peer_sessions_auth_breaker.go:249 | (*PeerAuthBreaker).IsQuarantinedAt | peer string, now time.Time, breaker map | bool | state | reads state | 29 | federation_auth_test.go | no: reads state
peer_sessions_auth_breaker.go:356 | isPeerAuthHealthy | capInfo *HostCapacity (AuthOK, AuthCheckedAt, AuthExpiresAt), now time.Time | (healthy bool, reason string) | threshold | pure | 15 | none | needs arithmetic
peer_sessions_auth_breaker.go:395 | IsAuthFailureError | errMsg string | bool | keywords | pure | 15 | federation_auth_test.go | no: regex
peer_sessions_auth_breaker.go:411 | containsStandaloneStatusCode | s, code string | bool | keywords | pure | 17 | none | no: regex
peer_sessions_inbound_work.go:18 | (*PeerSessions).resolveAuthorizedStreamLocked | peerNum string, op remoteOpMessage, f.{circuits, authorizedStreams} | (swarmID, memberName string, ok bool) | table | reads state | 29 | none | no: reads state
peer_sessions_redial.go:16 | (*PeerSessions).shouldKeepOutboundOnGlareLocked | existing *hostCircuit, peerNum, inboundCallID string, f.selfNumber | bool | table | reads state | 9 | auto_routing_test.go | no: reads state
peer_sessions_redial.go:29 | (*PeerSessions).canAcceptInboundBulkLaneLocked | c *hostCircuit, inboundCallID string, f.{dualLane, desiredDataLaneCount} | bool | table | reads state | 18 | auto_routing_test.go | no: reads state
peer_sessions_redial.go:50 | (*PeerSessions).shouldKeepOutboundBulkOnGlareLocked | c *hostCircuit, peerNum, inboundCallID string, f.selfNumber | bool | table | reads state | 6 | auto_routing_test.go | no: reads state
peer_sessions_remote_control.go:237 | (*PeerSessions).IsAllowedOperator | peerNumber, peerPubID string, remote control allowlists, circuits | bool | table | reads state | 20 | remote_control_test.go | no: reads state
peer_sessions_selection.go:42 | (*PeerSessions).PickHostForTask | modelFamily string, peerDirSnapshot, compute quotes, auth breaker | (peerID string, cap HostCapacity, ok bool) | score | reads state | 66 | auto_routing_test.go | no: reads state
peer_sessions_selection.go:113 | virtualSlotRetiredByCapacity | res virtualSlotReservation (CreatedAt), capUpdatedAt time.Time | bool | threshold | pure | 3 | none | needs arithmetic
peer_sessions_selection.go:244 | (*PeerSessions).SelectHostForProfile | profile TaskProfile, local & remote capacities, sticky hysteresis, reservations | ScoreHostResult | score | side effects | 187 | auto_routing_test.go | no: mutates stickyHosts/slotReservations maps and scores dynamic candidates
peer_sessions_selection.go:435 | (*PeerSessions).SelectHostForTaskProfile | req swarm.RemoteHostProfileRequest | swarm.RemoteHostProfileSelection | table | side effects | 74 | modea_adapters_test.go | no: delegates to stateful SelectHostForProfile and maps outcome reason
peer_sessions_selection.go:513 | (*PeerSessions).SelectBestRemotePeer | req PeerSelectionRequest, lock-free peerDirSnapshot, sticky hysteresis | (peerID string, ok bool) | score | reads state | 97 | auto_routing_test.go | no: reads state
peer_sessions_transport.go:812 | (*PeerSessions).circuitCallForOpLocked | c *hostCircuit, op string, dualLane enabled | string call ID (bulkCallID or control callID) | table | reads state | 9 | auto_routing_test.go | no: reads state
peer_sessions_workspace.go:19 | (*PeerSessions).IsWorkspacePeer | peerNumber, peerPubID string, f.{workspacePeers, circuits} | bool | table | reads state | 28 | workspace_mesh_test.go | no: reads state
peer_sessions_workspace.go:364 | (*PeerSessions).resolveWorkspacePeerByPrefixLocked | peerPrefix string, f.workspacePeers map | (peerNum string, err error) | keywords | reads state | 29 | none | no: reads state
portus_artifacts.go:83 | PortusThresholdBytesFromEnv | NECTERE_COMLINK_PORTUS_THRESHOLD_BYTES env var | int64 byte threshold (default 262144) | threshold | reads state | 11 | portus_artifacts_test.go | no: reads state
portus_artifacts.go:287 | (*PeerSessions).effectivePortusThresholdBytes | per-instance portus thresholdBytes override, env threshold | int64 byte threshold | threshold | reads state | 11 | portus_artifacts_test.go | no: reads state
portus_artifacts.go:793 | (*PeerSessions).preparePortusWorkReport | peerNum, swarmID, memberName, taskName, generation, slot, summary, outcome, att, report, signed, content | (*SignedWorkReportManifest, shaHex string, usedPortus bool, err error) | threshold | side effects | 74 | portus_artifacts_test.go | no: reads threshold/circuit state and stages files to disk
remote_control_ops.go:70 | IsRemoteControlOp | op string | bool | table | pure | 13 | none | yes
remote_control_ops.go:96 | parseEnvFlag | raw string | bool | keywords | pure | 8 | none | no: normalizes whitespace and case via TrimSpace and ToLower
remote_control_ops.go:438 | IsAllowedOperatorRead | method string, params json.RawMessage | bool | keywords | pure | 17 | operator_read_test.go | no: unmarshals JSON params map via extractOperatorReadAction
remote_delivery_journal.go:16 | durableRemoteKind | kind string | bool | table | pure | 7 | none | yes
remote_delivery_journal.go:329 | remoteOperationUnresolved | r RemoteOperationRecord (Phase, CompletedStages) | bool | state | pure | 11 | remote_journal_test.go | no: loops over variable CompletedStages slice
remote_operation_delivery.go:462 | reviewCodeSyncRetryBackoff | attempt int | time.Duration (attempt^2 * 250ms) | threshold | pure | 6 | none | needs arithmetic
remote_operation_delivery.go:470 | isPermanentReviewCodeSyncError | err error | bool | table | pure | 7 | bridge_test.go | no: matches sentinel error chain via errors.Is
remote_operation_state.go:159 | (*RemoteOperations).expireDispatches | now time.Time, timeout time.Duration, circuits map[string]remoteCircuitLiveness, held | []RemoteDispatchRecord expired dispatches | threshold | side effects | 28 | bridge_test.go | no: mutates activeDispatches map and compares timestamps
remote_operations.go:279 | (*RemoteOperations).authorizeWorkReportCodeSync | swarmID, memberName, taskName string, wireGen uint64, csSpec *CodeSyncSpec | (canonicalTask string, liveGen uint64, err error) | table | reads state | 91 | remote_coding_test.go | no: reads state
workspace_digest.go:47 | pathMatchesAnyPrefix | p string, prefixes []string | bool | keywords | pure | 6 | workspace_digest_batch_test.go | no: loops over variable prefixes slice and normalizes path

## Counts by `shape` (total: 86)

shape | count
--- | ---
table | 34
keywords | 7
threshold | 22
score | 15
state | 8
other | 0
total | 86

## Counts by `fari-ready` (total: 86)

fari-ready | count
--- | ---
yes | 5
needs arithmetic | 8
no | 73
total | 86

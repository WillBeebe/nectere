# Nectere Revision 5 Native Reasoning Loop & Fabrica Commons — Bounded Offline Replay & Stress Audit (`j_replay`)

> [!IMPORTANT]
> **Pre-Integration Evidence Only — Not a Production Go/No-Go:** This suite exercises the real compiled Go APIs of `internal/turnloop/contract`, `internal/turnloop/cogito`, `internal/turnloop/collective`, `internal/turnloop/revision`, `internal/turnloop/elastic`, `internal/turnloop/commons`, `internal/turnloop/supervisor`, `internal/turnloop/evidence`, `internal/turnloop/runtime`, and `internal/turnloop/admission` using offline fake drivers (`contract.FakeClock`, `supervisor.TestDoubleBackend` under `EnforcementTestDouble`, `replay.FakeStateProvider`, and the frozen deterministic `collective.LocalLinearModel`). No live daemon traffic, host cgroup v2 / `bwrap` execution, or unmerged integration packages (`i_manager`, `i_manager_hooks`, `i_broker`, `i_bootstrap`) are executed.

---

## 1. Test Environment & Compiled Schema/Policy Digests

All measurements below were captured via `nex_verify_run` (BuildBroker with `GOMAXPROCS=4` and `-p 2`, Go code tree `48a61a7cca5e`) on `linux/amd64` (`CPUs=24`, `Intel(R) Xeon(R) CPU @ 2.20GHz`, Go 1.26.0):

- **Harness package:** [internal/turnloop/replay](../internal/turnloop/replay/doc.go)
- **Schema version:** `nectere/turnloop-contract/v1`
- **Fari vocabulary:** `nectere/turnloop-fari/v1` (`e54df92a325105f80219a68f06bae7e4a779c29d8ff59f93746071e83313020d`)
- **Compiled Fari policy SHA-256 digests:**
  - Contract policy: `fc98ca470c9f0e1a0ef1fc43ae2062f0104d1984b5d68faa2b2057df67dd4c6b`
  - Collective policy: `f5df6a2153071251ed69c7becdad6a8fe928430ae5a6bc52e6b67326e65e9189`
  - Elastic policy: `42a2cfb645440029d76fc6cba02aaae0692ff6ad75ba0c18a0954da11788a069`

---

## 2. Scale Tiers (`5`, `65`, `256` Logical Members) vs Proposed Targets

Revision 5 proposes:
- **§8.6:** `CogitamusEvaluator` hot-path evaluation **p95 <= 5 ms** at 65 active members (0 extra LLM calls).
- **§8.5:** Uncontended admission latency **p95 < 50 ms** (excluding launch).

Both non-race (production-compiled timing) and `-race` (race-detector instrumentation) runs are reported separately. Notice the explicit split between sequential **uncontended `Submit`** (20 sequential operations at tiers 65/256, 5 at tier 5) and **16-goroutine contended `RunLeaseWorker`** (`Contended Submit`, where concurrent callers serialize on the single-owner SQLite `synchronous=FULL` mutex).

### 2.1 Non-Race Measured Latencies (`go test -p 2 -v -count=1 ./internal/turnloop/replay/...`, 27.313s pkg / 29.550s BuildBroker, sig `164047cab1abe229`)

| Members | Cogitamus Hot-Path p50 / p95 / p99 (ms) | Deterministic p95 (ms) | FixedPlan p95 (ms) | §8.6 <=5ms | `runtime.Service` Turn p50 / p95 / p99 (ms) | Uncontended Submit p50 / p95 (ms) | §8.5 <50ms | Contended Submit p50 / p95 (ms) | Launches / Closed / Charges / HeldAfter | Extra LLM Calls |
|---:|---:|---:|---:|:---:|---:|---:|:---:|---:|---:|---:|
| **5** | `0.362 / 1.310 / 7.119` | `0.999` | `1.133` | PASS | `157.637 / 249.742 / 249.742` | `22.039 / 29.790` | PASS | `45.336 / 73.495` | `5 / 5 / 5 / 0` | `0` |
| **65** | `1.302 / 4.521 / 10.199` | `5.515` | `3.621` | **PASS** | `185.679 / 322.886 / 357.996` | `8.467 / 11.538` | **PASS** | `144.661 / 197.659` | `65 / 65 / 65 / 0` | `0` |
| **256** | `2.270 / 2.970 / 3.267` | `3.296` | `2.036` | PASS | `85.023 / 213.086 / 254.825` | `7.728 / 9.080` | PASS | `136.571 / 214.262` | `256 / 256 / 256 / 0` | `0` |

*Sample counts per tier:* Hot-path samples = `100` (tiers 5, 65), `60` (tier 256); `ServiceTurn` = `5 / 65 / 256`; Uncontended Submit = `5 / 20 / 20`; Contended `RunLeaseWorker` = `5 / 65 / 256` (`min(members, 16)` concurrent goroutines, verifying dynamic `ExecClosed` receipt count matches `members`). End-to-end `RunLeaseWorker` latencies (non-race): tier 5 `p50=154.705 / p95=163.115 ms`; tier 65 `p50=461.927 / p95=526.265 ms`; tier 256 `p50=431.442 / p95=644.968 ms`. Dispositions verified: `800` (tier 5), `800` (tier 65), `480` (tier 256); `fallback_count = 0` at every tier.

### 2.2 Race-Enabled Measured Latencies (`go test -p 2 -race -v -count=1 ./internal/turnloop/replay/...`, 140.613s pkg / 142.203s BuildBroker, sig `ea728a2c5e2bab2e`)

| Members | Cogitamus Hot-Path p50 / p95 / p99 (ms) | Deterministic p95 (ms) | FixedPlan p95 (ms) | <=5ms under `-race` | `runtime.Service` Turn p50 / p95 / p99 (ms) | Uncontended Submit p50 / p95 (ms) | <50ms under `-race` | Contended Submit p50 / p95 (ms) | HeapAllocDelta (hot / turn / adm bytes) | Hot Allocs/Op |
|---:|---:|---:|---:|:---:|---:|---:|:---:|---:|---:|---:|
| **5** | `1.555 / 1.878 / 2.455` | `1.735` | `0.865` | PASS | `386.307 / 642.592 / 642.592` | `38.162 / 39.204` | PASS | `117.050 / 204.173` | `1,646,696 / 2,123,208 / 1,229,192` | `545.1` |
| **65** | `5.255 / 6.725 / 7.978` | `6.789` | `3.592` | FAIL (`-race` overhead) | `389.483 / 788.188 / 821.824` | `40.229 / 48.377` | PASS | `552.759 / 782.585` | `405,208 / 2,025,576 / 1,875,288` | `700.1` |
| **256** | `15.231 / 18.624 / 21.881` | `18.106` | `11.136` | FAIL | `384.849 / 524.664 / 667.745` | `38.927 / 41.024` | PASS | `769.880 / 1214.162` | `399,200 / 2,478,480 / 4,014,184` | `747.5` |

Non-race hot-path allocation rates (`hot_path_memory`): 5 members = `421.9 allocs/op` (`113,007 B/op`); 65 members = `567.1 allocs/op` (`746,084 B/op`); 256 members = `619.6 allocs/op` (`2,522,115 B/op`). Additionally, standalone `TestScaleTiers5_65_256AndConcurrentDuplicates` with `-race` completed all 3 tiers (`5/65/256`) plus concurrent duplicate stress in `73.785s` (`75.262s` BuildBroker, sig `ad0486c11ac482a4`), and `-race -short` completed the reduced `{5, 65}` tier smoke suite in `77.302s` (`80.150s` BuildBroker, sig `29fdfcc9987b2f81`).

### 2.3 Pure Go Microbenchmarks (`go test -p 2 -run=^$ -bench=. -benchmem ./internal/turnloop/replay/...`, 4.079s pkg / 5.368s BuildBroker, sig `8a6bea19efd05683`)

```text
BenchmarkCogitamusHotPath_5Members-4     	    6307	    220513 ns/op	   40354 B/op	     150 allocs/op
BenchmarkCogitamusHotPath_65Members-4    	    1592	    638353 ns/op	  238602 B/op	     187 allocs/op
BenchmarkCogitamusHotPath_256Members-4   	     654	   1944563 ns/op	  843188 B/op	     205 allocs/op
```

Measured single-call `CogitamusEvaluator.Evaluate` mean cost at **65 active members** is **`0.638 ms/op`** (`238.6 KB/op`, `187 allocs/op`), and at **256 members** is **`1.945 ms/op`**.

---

## 3. Baseline Policy Replay Comparisons (Frozen & Held-Out Corpora)

Four policies were replayed identically across three deterministic corpora (`20` repeats per snapshot):

| Corpus | Policy | Turns | TargetActiveSum | PlannedStarts | Actions | Fallbacks | NoChange | MissedParallelism (task-s) | Extra Provider Calls | Non-Race p50 / p95 (ms) | `-race` p95 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `five_plus_sixty_corpus` | `fixed-plan/v1` | 5 | 33 | 8 | 2 | 0 | 3 | `1490.0` | 0 | `0.176 / 0.379` | `2.096` |
| `five_plus_sixty_corpus` | `deterministic-elastic/v1` | 5 | 182 | 157 | 7 | 0 | 1 | `0.0` | 0 | `0.242 / 0.644` | `2.609` |
| `five_plus_sixty_corpus` | `cogitamus-collective/v1` | 5 | 182 | 157 | 7 | 0 | 1 | `0.0` | 0 | `0.223 / 0.621` | `2.645` |
| `five_plus_sixty_corpus` | `cogitamus-degraded-fallback/v1` | 5 | 182 | 157 | 7 | 5 | 1 | `0.0` | 0 | `0.229 / 0.626` | `2.899` |
| `heldout_elastic_and_cooperation` | `fixed-plan/v1` | 4 | 30 | 10 | 3 | 0 | 1 | `60.0` | 0 | `0.071 / 0.187` | `0.947` |
| `heldout_elastic_and_cooperation` | `deterministic-elastic/v1` | 4 | 36 | 16 | 7 | 0 | 0 | `0.0` | 0 | `0.096 / 0.376` | `1.276` |
| `heldout_elastic_and_cooperation` | `cogitamus-collective/v1` | 4 | 36 | 16 | 7 | 0 | 0 | `0.0` | 0 | `0.099 / 0.150` | `1.137` |
| `heldout_elastic_and_cooperation` | `cogitamus-degraded-fallback/v1` | 4 | 36 | 16 | 7 | 4 | 0 | `0.0` | 0 | `0.092 / 0.170` | `1.304` |
| `heldout_adversarial_traps` | `fixed-plan/v1` | 4 | 28 | 8 | 2 | 0 | 2 | `1720.0` | 0 | `0.182 / 0.458` | `2.359` |
| `heldout_adversarial_traps` | `deterministic-elastic/v1` | 4 | 140 | 120 | 4 | 0 | 2 | `600.0` | 0 | `0.246 / 0.690` | `2.736` |
| `heldout_adversarial_traps` | `cogitamus-collective/v1` | 4 | 140 | 120 | 4 | 0 | 2 | `600.0` | 0 | `0.224 / 0.551` | `2.092` |
| `heldout_adversarial_traps` | `cogitamus-degraded-fallback/v1` | 4 | 140 | 120 | 4 | 4 | 2 | `600.0` | 0 | `0.225 / 0.576` | `2.569` |

*Key baseline observation:* `deterministic-elastic/v1`, `cogitamus-collective/v1`, and `cogitamus-degraded-fallback/v1` eliminate `fixed-plan/v1`'s artificial missed parallelism (`1490.0 -> 0.0` task-seconds on `five_plus_sixty_corpus`, `60.0 -> 0.0` on `heldout_elastic_and_cooperation`, and `1720.0 -> 600.0` on `heldout_adversarial_traps`), and the harness asserts `evidence.ComparePolicyReplays(...).Promote == true` against `fixed-plan/v1` across all 9 candidate evaluations (`baseline.go`). In `heldout_adversarial_traps`, the remaining `600.0` missed task-seconds stems specifically from `trap-quota-zero-4` (`60` fitting ready tasks held back legitimately by exhausted `QuotaRemainingPct=0` over the `10s` interval), whereas `trap-serial-1` sets `ReadyTasks=nil` (`0` feasible ready tasks under serial restraint). When `cogitamus-degraded-fallback/v1` injects model timeouts/errors on every turn, `FallbackCount == TurnsEvaluated` and decisions stay identical to deterministic safe policy with zero extra provider calls.

---

## 4. Conformance, Concurrency, Pressure & Recovery Results

All 20 scenarios in `ReplayAuditReport.Scenarios` passed in both `-race` (`140.613s` pkg / `142.203s` BuildBroker) and non-race (`27.313s` pkg / `29.550s` BuildBroker) runs on Go code tree `48a61a7cca5e` after the `commons` multi-GPU identity correction (`fix_gpu_identity`):

| Scenario | Section Ref | Result | Measured Counts / Sub-Latencies |
|---|---|---:|---|
| `fari_policy_digests_and_transitions` | §§2, 4, 5 | PASS | `priority_bands_checked=5`, `verified_digests=4` |
| `five_plus_sixty_conformance` | §§1.1, 8.5 | PASS | `cases_passed=5` (`full_expansion=60`, `bottleneck_12=12`, `serial=5`, `mixed=30`); `service_turn` non-race `p50=23.579 / p95=42.192ms` (`-race`: `138.315 / 297.337ms`) |
| `sixty_four_to_ten_contraction` | §§1.5, 5, 8.5 | PASS | `swarm_a_initial=64`, `swarm_a_contracted_target=10`, `swarm_b_progressive_reused=54` (`20+34`), `stale_replay_rejected=1`; non-race `submit p50=8.815 / p95=12.274ms`, `contract_to_release p50=5.909 / p95=9.760ms` |
| `parked_progress_and_no_withholding` | §§3, 5, 8.5 | PASS | `4c/6g` queued on `memory_mib` while `2c/4g` reviewer ran; `EventBridge` woke parked `swarm-b` (`non_turn_triggers_processed=4`, `model_turns_spent=0`, `extra_inference_calls=0`) |
| `runtime_adapter_parity_all_6` | §§8.5, 8.6 | PASS | `adapters_tested=7` (6 drivers + interactive hooks), `emitted_turns=32`, `suppressed_noise_events=6` |
| `graph_integrity_nexum_split_join` | §§1.4, 8.5 | PASS | Real signed Nexum `GoalStore` 4-way split/join (`split_children=4`, `negative_guards_passed=4`, `stale_writer_rejected=1`) |
| `concurrent_duplicate_event_and_request_stress` | §§4, 5, 8.5, 8.6 | PASS | `concurrent_turn_deliveries=32`, `duplicates_suppressed=28`, `missing_events_detected=3–5` (non-race `3–4`, `-race` `4–5`), `conflict_rejections=4`, `physical_launches=0`; non-race `p50=134.544 / p95=149.529ms` (`-race`: `682.991 / 1004.479ms`) |
| `multidimensional_cpu_ram_gpu_pressure` | §§3, 5, 8.5, 8.6 | PASS | CPU + RAM + exact `nvidia-l4` + wildcard VRAM (`>=16GiB`) enforced concurrently; `PauseStarts` paused new starts without enlarging envelope |
| `heterogeneous_multigpu_zero_withholding_regression` | §§3, 6 (`#317`) | PASS | **Mandatory post-fix regression:** `post_fix_hetero_l4_admitted=1`, `pre_fix_waiting_cleanup_repro=0` |
| `anti_monopoly_aging_and_child_abuse` | §§5, 8.5 | PASS | Compute-blocked swarm promoted via `30s/band` aging; 8-child dilution, priority inflation, stalled incumbent, and `InputBlocked` aging blocked (`ranked=3`, `unfit=2`, `selected=2`) |
| `buildbroker_single_flight_and_revocation` | §§4, 8.5 | PASS | 8 concurrent callers coalesced into 1 execution (`coalesced_followers=7`); zero-reservation cache hit; cross-runner isolation; sponsor revocation wakes followers cleanly |
| `two_runner_uds_isolation_and_sole_lock` | §§3, 4, 8.5 | PASS | `0600` UDS `SO_PEERCRED` isolation, sole-owner flock rejection (`sole_lock_rejected=1`), `cross_runner_cancel_denied=1` |
| `clock_jumps_suspend_and_reboot_recovery` | §§6, 8.5 | PASS | `-2h` UTC NTP jump, zero-UTC `ErrClockJumpDetected`, `61s` suspend expiry, reboot invalidation (`reboot_sealed_holds=1`) |
| `visibility_boundary_crashes_and_quarantine` | §§6, 8.5 | PASS | Pre/post-commit SQLite crashes, `OutboxUnknown` fail-closed on `ErrLookupUnsupported`, quarantine hold + `ClearEscapedProcs` recovery, orphan scope cordon (`orphan_cordon_enforced=1`) |
| `storage_high_water_rotation_and_memoria_recovery` | §§6, 8.3, 8.5 | PASS | `MaxFabricaReservations=6` high-water cutoff (`archived_reservations=6`, `retained_dedupe_keys=7`), `Watch` `GapSnapshot`, `Memoria` pre-rename crash recovery (`memoria_exported_records=1`) |
| `single_gate_cutover_and_deliberate_rollback` | §§8.4, 8.5 | PASS | `cutover_preflight_rejected=1`, `rollback_fail_closed=1`, `rollback_clean_restored=1` (`pause,drain,restore` strictly ordered) |
| `cogito_inaccurate_estimates_and_zero_peak_ram` | §8.5 | PASS | `unknown_ram_refused_shrink=1`, `known_ram_suggested_smaller=1` (+25% headroom) |
| `memoria_abstention_and_degraded_fallback` | §§8.3, 8.5 | PASS | `abstained_pins=5` (nil, untrusted, stale, future, tied); `extra_provider_calls=0` |
| `eight_core_synthetic_trace_arithmetic` | §5:290–298 | PASS | FIFO `(30s, 90s, 140)`, fit-now `(55s, 75s, 20)`, protected-backfill `(30s, 80s, 60)` exact match |
| `missed_parallelism_and_shared_pool_packing` | §§8.1, 8.5 | PASS | 3 golden cases, shared-pool joint packing `20.0 task-s`, unknown gap isolation, `IsLowerBound=true` above `DefaultExactPackingLimit=16` |

---

## 5. Defect Caught During Pre-Fix Replay & Pre-Fix vs Post-Fix Distinction (`#317`)

During initial offline multidimensional pressure replay on a heterogeneous accelerator pool (`nvidia-l4` x2 + `nvidia-a100` x1):
- **Pre-fix failure (confirmed before `fix_gpu_identity` landed):** Holding the sole `nvidia-a100` (`fabrica` model-local `DeviceID [0]`) populated `Grant.VisibleDevices = [0]`. A subsequent disjoint `nvidia-l4` request passed `contract.CheckAdmissionFit` and `fabrica.Reserve` (getting `nvidia-l4` `DeviceID [0]`), after which `internal/turnloop/commons/admission.go` `hasVisibleDeviceOverlap` compared untyped integer IDs across all `unsettled` rows (ignoring accelerator model and active non-expired state), falsely blocking `nvidia-l4` with `ReasonWaitingCleanup`. Strict reproduction (`go test -race -v -count=1 -run TestHeterogeneousMultiGPURegression ./internal/turnloop/replay/... -enforce-hetero-gpu`) exited **`1`** pre-fix.
- **Post-fix verification:** After `@pool-owner` updated `commons` under `fix_gpu_identity`, the exact same command exits **`0`** (`POST-FIX: disjoint nvidia-l4 admitted concurrently while nvidia-a100 held and A100 waiter queued`, `post_fix_hetero_l4_admitted=1, pre_fix_waiting_cleanup_repro=0`), and `enforce-hetero-gpu` is now enabled by default (`true`) in both [runner.go](../internal/turnloop/replay/runner.go) and [replay_test.go](../internal/turnloop/replay/replay_test.go).

---

## 6. Reproduction Commands

From `nectere/`:

```bash
# Static checks
go vet ./internal/turnloop/replay/...

# Full offline stress, conformance, baseline, and failure-recovery suite (race-enabled)
go test -p 2 -race -v -count=1 ./internal/turnloop/replay/...

# Bounded -race smoke run (executes 5 and 65 member tiers, skips 256-member full DB stress)
go test -p 2 -race -short -v -count=1 ./internal/turnloop/replay/...

# Standalone scale tiers (5/65/256) + concurrent duplicate stress (race-enabled)
go test -p 2 -race -v -count=1 -run TestScaleTiers5_65_256AndConcurrentDuplicates ./internal/turnloop/replay/...

# Full non-race run (uninstrumented production latency comparison vs <=5ms / <50ms targets)
go test -p 2 -v -count=1 ./internal/turnloop/replay/...

# Mandatory heterogeneous multi-GPU #317 regression invocation (explicit flag retained for scripts)
go test -race -v -count=1 -run TestHeterogeneousMultiGPURegression ./internal/turnloop/replay/... -enforce-hetero-gpu

# Hot-path microbenchmarks (5 / 65 / 256 members, allocations/op)
go test -p 2 -run='^$' -bench=. -benchmem ./internal/turnloop/replay/...
```

---

## 7. Material Gaps, Limitations & Non-Goals

1. **Unmerged host integration tasks:** Downstream integration work (`i_manager`, `i_manager_hooks`, `i_broker` Gen 2, `i_bootstrap`) and final witness acceptance on `fix_gpu_identity`, `fix_strict_gpu_launch`, and `j_gpu_recheck` were still active/pending in the swarm during this run; cross-module end-to-end daemon startup and live `Manager`/`BuildBroker` wiring are outside this pre-integration packet.
2. **Simulated isolation backend (`TestDoubleBackend`):** Physical workload isolation ran under `EnforcementTestDouble`. Live Linux `systemd-run --user` transient units, cgroup v2 `CPUQuota`/`MemoryMax`/`TasksMax`/`cgroup.kill`, `bwrap` namespaces, and `pidfd` teardown are not executed offline. Additionally, per `#336` (`fix_strict_gpu_launch`), production `LinuxSystemdBackend` rejects accelerator grants/workloads pre-execution because `/dev/nvidia*` passthrough is not implemented.
3. **`cogito.HonestCoverageStatus` driver & hook gaps:** `CoverageMatrix` reports `coverage_gap=true` across interactive CLI hook mode (`coordinator` role across all 5 model runtimes: missing `supports_pre_turn` and `supports_cancel`) and across all 3 roles of the `antigravity` driver (`supports_failure=false` without native mid-turn error streaming).
4. **Inference model scope:** `CogitamusEvaluator` exercised the compiled deterministic `LocalLinearModel` and injected fault/timeout fallbacks (`FallbackCount`). External learned checkpoints and offline Memoria training loops were excluded from critical-path evaluation. On the tested synthetic corpora, `cogitamus-collective/v1` matches `deterministic-elastic/v1` action/start counts identically (`0.0` missed task-seconds on `five_plus_sixty_corpus` and `heldout_elastic_and_cooperation`), validating safety equivalence rather than learned policy uplift.
5. **SQLite `synchronous=FULL` concurrency ceiling:** Single-owner WAL persistence (`synchronous=FULL`) sustains `< 15 ms` p95 uncontended admission latency (`11.538 ms` at tier 65 non-race, `48.377 ms` `-race`), while 16 concurrent goroutines calling `RunLeaseWorker` experience `197.659–214.262 ms` p95 non-race (`782.585–1214.162 ms` `-race`) due to serialized single-writer `fsync` commits.
6. **Offline synthetic workload limits:** No live multi-process daemon saturation, remote peer federation, or real model inference traffic was injected; `-race` instrumentation slows `CogitamusEvaluator` @ 65 members to `p95=6.725 ms`, whereas uninstrumented execution measures `p95=4.521 ms` (`0.638 ms/op` in `BenchmarkCogitamusHotPath_65Members`).

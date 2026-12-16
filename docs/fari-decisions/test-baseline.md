# `./internal/swarm` Test Baseline Comparison (`cd04e2b1` vs `8f96580c`)

This report settles whether the 13 failing tests reported by `pilot_pin` under `go test -short -count=1 -timeout 5m ./internal/swarm` are pre-existing at the branch base (`cd04e2b1`) or introduced by commits on `fari-decisions`.

## Verdict Summary

1. **Failures only at branch head (`8f96580c` / `ca7e6a5c`):** **None (`0`).** Every failing test observed on `fari-decisions` also fails at base commit `cd04e2b1`.
2. **Failures at both commits (deterministic across all runs):** **12 tests** across `claude_quota_guard_test.go`, `cost_cascade_test.go`, `model_taper_policy_test.go`, `nc1_test.go`, and `review_decision_dedup_test.go`. All 12 are caused by three host `NECTERE_*` environment variables overriding default test expectations.
3. **Flaky failures (pass in one run, fail in another at the same commit):** **1 test** (`TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock`, `perf_bench_test.go:908`), which passed Run 1 and failed Run 2 at **both** `cd04e2b1` and `8f96580c`.
4. **Introducing commit for branch-head-only failures:** **Not applicable (`0` branch-head-only failures).** `pilot_pin`'s claim that all 13 failures are pre-existing and unrelated to the Fari ports is **confirmed**. No code or tests were modified.

---

## Commits & Worktree Isolation

- **Base commit:** `cd04e2b14415e2749b09bfa9f853c50bbb352693` (`cd04e2b1`, `tag: v1.14.0`, `main`)
- **Branch head tested (`fari-decisions`):** `8f96580c5c88ca619a181eb9d59647fe127b2408` (`8f96580c`, `faribuild: accept <name>.fari.gen.json manifests per package`)
  - Note: When `verify_swarm_tests` was dispatched, `fari-decisions` pointed at `ca7e6a5c4592fb75d426ae52598114a9b83bfa1f` (`pilot_tier`), and had uncommitted peer work in `internal/swarm/routing/`. After `3ad6c2da` (`pilot_threshold`, modifying `internal/swarm/routing/`, which `internal/swarm` imports) and `8f96580c` landed, both full branch-head baseline runs were executed cleanly at `8f96580c` in `/tmp/verify_swarm_head`. An initial run completed on `ca7e6a5c` is also recorded below for completeness.
- **Temporary detached worktrees (both removed after verification):**
  ```bash
  git -C /usr/local/google/home/wbeebe/repos/nectere-fari-decisions worktree add --detach /tmp/verify_swarm_base cd04e2b1
  git -C /usr/local/google/home/wbeebe/repos/nectere-fari-decisions worktree add --detach /tmp/verify_swarm_head 8f96580c
  ```

---

## Commands & Failing Tests per Run

Each run executed the exact command in the inherited host environment (`GOOS=linux`):

```bash
# Base commit runs (Run 1 & Run 2)
cd /tmp/verify_swarm_base && go test -short -count=1 -timeout 5m ./internal/swarm

# Branch head runs at 8f96580c (Run 1 & Run 2)
cd /tmp/verify_swarm_head && go test -short -count=1 -timeout 5m ./internal/swarm
```

| Commit | Run | Duration | Exit | Fail Count | Failing Tests vs Deterministic 12 |
| --- | --- | ---: | ---: | ---: | --- |
| `cd04e2b1` (base) | Base Run 1 | `196.807s` | `1` | `12` | Deterministic 12 only |
| `cd04e2b1` (base) | Base Run 2 | `196.511s` | `1` | `13` | Deterministic 12 + `TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock` |
| `ca7e6a5c` (prior head) | Head (`ca7e6a5c`) Run 1 | `166.650s` | `1` | `12` | Deterministic 12 only |
| `8f96580c` (branch head) | Head Run 1 | `162.873s` | `1` | `12` | Deterministic 12 only |
| `8f96580c` (branch head) | Head Run 2 | `154.795s` | `1` | `13` | Deterministic 12 + `TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock` |

### Base Commit `cd04e2b1` — Run 1 (`196.807s`, exit `1`, 12 failures)

1. `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve` (`0.06s`, `claude_quota_guard_test.go:62`)
2. `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides` (`0.01s`, `claude_quota_guard_test.go:89`)
3. `TestBucketQuotaControllerReserveAIMDAndExpiry` (`0.00s`, `cost_cascade_test.go:443`)
4. `TestCascadeOpBWTUSoftThrottleAndNoUpweight` (`0.01s`, `cost_cascade_test.go:612`)
5. `TestCascadeOpDDisabledAndFullOpusOutage` (`0.00s`, `cost_cascade_test.go:630`)
6. `TestCascadeOpCCongestionAndOverlapRejection` (`0.00s`, `cost_cascade_test.go:686`)
7. `TestCascadeMidLeaseStickinessAndBypass` (`0.01s`, `cost_cascade_test.go:729`)
8. `TestWTUSoftOffload_QuotaAndContextGate` (`0.00s`, `cost_cascade_test.go:964`)
9. `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards` (`0.07s`, `model_taper_policy_test.go:479`)
10. `TestNC1_QuotaClassRoutingAndVerifierReserve` (`0.00s`, `nc1_test.go:122`)
11. `TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil` (`2.14s`, `review_decision_dedup_test.go:244`)
12. `TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil` (`0.16s`, `review_decision_dedup_test.go:408`)

### Base Commit `cd04e2b1` — Run 2 (`196.511s`, exit `1`, 13 failures)

1. `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve` (`0.07s`, `claude_quota_guard_test.go:62`)
2. `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides` (`0.01s`, `claude_quota_guard_test.go:89`)
3. `TestBucketQuotaControllerReserveAIMDAndExpiry` (`0.01s`, `cost_cascade_test.go:443`)
4. `TestCascadeOpBWTUSoftThrottleAndNoUpweight` (`0.03s`, `cost_cascade_test.go:612`)
5. `TestCascadeOpDDisabledAndFullOpusOutage` (`0.07s`, `cost_cascade_test.go:630`)
6. `TestCascadeOpCCongestionAndOverlapRejection` (`0.02s`, `cost_cascade_test.go:686`)
7. `TestCascadeMidLeaseStickinessAndBypass` (`0.01s`, `cost_cascade_test.go:729`)
8. `TestWTUSoftOffload_QuotaAndContextGate` (`0.01s`, `cost_cascade_test.go:964`)
9. `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards` (`0.08s`, `model_taper_policy_test.go:479`)
10. `TestNC1_QuotaClassRoutingAndVerifierReserve` (`0.00s`, `nc1_test.go:122`)
11. `TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock` (`0.29s`, `perf_bench_test.go:908`)
12. `TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil` (`2.08s`, `review_decision_dedup_test.go:244`)
13. `TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil` (`0.09s`, `review_decision_dedup_test.go:408`)

### Branch Head `8f96580c` — Run 1 (`162.873s`, exit `1`, 12 failures)

1. `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve` (`0.06s`, `claude_quota_guard_test.go:62`)
2. `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides` (`0.01s`, `claude_quota_guard_test.go:89`)
3. `TestBucketQuotaControllerReserveAIMDAndExpiry` (`0.00s`, `cost_cascade_test.go:443`)
4. `TestCascadeOpBWTUSoftThrottleAndNoUpweight` (`0.01s`, `cost_cascade_test.go:612`)
5. `TestCascadeOpDDisabledAndFullOpusOutage` (`0.00s`, `cost_cascade_test.go:630`)
6. `TestCascadeOpCCongestionAndOverlapRejection` (`0.01s`, `cost_cascade_test.go:686`)
7. `TestCascadeMidLeaseStickinessAndBypass` (`0.01s`, `cost_cascade_test.go:729`)
8. `TestWTUSoftOffload_QuotaAndContextGate` (`0.00s`, `cost_cascade_test.go:964`)
9. `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards` (`0.07s`, `model_taper_policy_test.go:479`)
10. `TestNC1_QuotaClassRoutingAndVerifierReserve` (`0.00s`, `nc1_test.go:122`)
11. `TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil` (`2.09s`, `review_decision_dedup_test.go:244`)
12. `TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil` (`0.08s`, `review_decision_dedup_test.go:408`)

### Branch Head `8f96580c` — Run 2 (`154.795s`, exit `1`, 13 failures)

1. `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve` (`0.08s`, `claude_quota_guard_test.go:62`)
2. `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides` (`0.01s`, `claude_quota_guard_test.go:89`)
3. `TestBucketQuotaControllerReserveAIMDAndExpiry` (`0.00s`, `cost_cascade_test.go:443`)
4. `TestCascadeOpBWTUSoftThrottleAndNoUpweight` (`0.01s`, `cost_cascade_test.go:612`)
5. `TestCascadeOpDDisabledAndFullOpusOutage` (`0.01s`, `cost_cascade_test.go:630`)
6. `TestCascadeOpCCongestionAndOverlapRejection` (`0.00s`, `cost_cascade_test.go:686`)
7. `TestCascadeMidLeaseStickinessAndBypass` (`0.01s`, `cost_cascade_test.go:729`)
8. `TestWTUSoftOffload_QuotaAndContextGate` (`0.00s`, `cost_cascade_test.go:964`)
9. `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards` (`0.05s`, `model_taper_policy_test.go:479`)
10. `TestNC1_QuotaClassRoutingAndVerifierReserve` (`0.00s`, `nc1_test.go:122`)
11. `TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock` (`0.26s`, `perf_bench_test.go:908`)
12. `TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil` (`2.10s`, `review_decision_dedup_test.go:244`)
13. `TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil` (`0.09s`, `review_decision_dedup_test.go:408`)

*(Supplemental intermediate run on dispatched commit `ca7e6a5c`: `cd /tmp/verify_swarm_head && go test -short -count=1 -timeout 5m ./internal/swarm` finished in `166.650s`, exit `1`, failing the same 12 deterministic tests: `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve (0.07s)`, `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides (0.01s)`, `TestBucketQuotaControllerReserveAIMDAndExpiry (0.00s)`, `TestCascadeOpBWTUSoftThrottleAndNoUpweight (0.01s)`, `TestCascadeOpDDisabledAndFullOpusOutage (0.01s)`, `TestCascadeOpCCongestionAndOverlapRejection (0.01s)`, `TestCascadeMidLeaseStickinessAndBypass (0.01s)`, `TestWTUSoftOffload_QuotaAndContextGate (0.00s)`, `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards (0.06s)`, `TestNC1_QuotaClassRoutingAndVerifierReserve (0.00s)`, `TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil (2.09s)`, `TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil (0.10s)`.)*

---

## Classification: Branch-Head-Only vs Both vs Flaky

| Test Name | Base `cd04e2b1` (R1 / R2) | Head `8f96580c` (R1 / R2) | Classification |
| --- | --- | --- | --- |
| `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestBucketQuotaControllerReserveAIMDAndExpiry` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestCascadeOpBWTUSoftThrottleAndNoUpweight` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestCascadeOpDDisabledAndFullOpusOutage` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestCascadeOpCCongestionAndOverlapRejection` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestCascadeMidLeaseStickinessAndBypass` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestWTUSoftOffload_QuotaAndContextGate` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestNC1_QuotaClassRoutingAndVerifierReserve` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil` | FAIL / FAIL | FAIL / FAIL | **Both (deterministic)** |
| `TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock` | PASS / FAIL | PASS / FAIL | **Both (flaky)** |
| *(Any test failing only on `8f96580c`)* | — | — | **None (`0` branch-head-only)** |

### Criterion 3 Check (Branch-Head-Only Regression Attribution)

- **Zero branch-head-only failures were observed.**
- Additionally, `git diff --stat cd04e2b1..8f96580c` across all 6 test files (`claude_quota_guard_test.go`, `cost_cascade_test.go`, `model_taper_policy_test.go`, `nc1_test.go`, `perf_bench_test.go`, `review_decision_dedup_test.go`) and all 5 underlying production files (`internal/swarm/cost.go`, `internal/swarm/cost_cascade.go`, `internal/swarm/model_taper_policy.go`, `internal/swarm/decisions_policy.go`, `internal/swarm/resources/admission.go`) is completely empty (`DIFF_EXIT=0`, 0 lines changed).
- Therefore, `pilot_pin`'s attribution of all 13 failures as pre-existing and unrelated to Fari 2 ports is corroborated end-to-end.

---

## Root-Cause Evidence for the Pre-Existing Failures

### 1. Deterministic 12 failures: Host `NECTERE_*` environment overrides

Three environment variables set in the live host shell override package defaults expected by those 12 tests:

1. **`NECTERE_3P_VERIFIER_FLOOR_PCT=30`** (overrides `Default3PVerifierFloorPct = 15.0` at `internal/swarm/cost.go:34,129-131`):
   - `aggregateModelBucketsWithProfile` (`internal/swarm/cost.go:744,756-760`) raises `freezeFloor = max(DefaultHardQuotaFloorPct, verifier3PFloor)` to `30.0` for multi-family Anthropic buckets, setting `bv.frozen = true` whenever `quotaPct <= 30.0`.
   - Causes 7 failures expecting Anthropic to remain unfrozen above the 15% default floor (`20%`–`30%`):
     - `TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve` (`claude_quota_guard_test.go:46-62`, tests 30%)
     - `TestBucketQuotaControllerReserveAIMDAndExpiry` (`cost_cascade_test.go:443`, `resources/admission.go:312,722-724`)
     - `TestCascadeOpBWTUSoftThrottleAndNoUpweight` (`cost_cascade_test.go:611-612`, `synthBucket3P: 20` -> `3p_google_fallback`)
     - `TestCascadeOpDDisabledAndFullOpusOutage` (`cost_cascade_test.go:629-630`, `synthBucket3P: 25`, `!primBV.frozen` false at `cost_cascade.go:706` -> `3p_google_fallback`)
     - `TestCascadeMidLeaseStickinessAndBypass` (`cost_cascade_test.go:726,729`, `warm_3p_25_keeps` at `25%` -> `3p_google_fallback` at `cost_cascade.go:622,664`)
     - `TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards` (`model_taper_policy_test.go:476-479`, `25%` -> `ok=false` via `model_taper_policy.go:508,543`)
     - `TestNC1_QuotaClassRoutingAndVerifierReserve` (`nc1_test.go:111,122`, `30.0%` frozen -> `TryAcquireForQuotaClass` returns `false` at `resources/admission.go:312`)

2. **`NECTERE_WTU_OP_B_FLOOR_PCT=40`** (overrides `DefaultWTUOpBFloorPct = 35.0` at `internal/swarm/cost.go:31,128`):
   - `cost_cascade.go:855-866` triggers `op_b` soft throttling whenever a WTU bucket is `<= 40.0%` instead of `<= 35.0%`.
   - Causes 3 failures testing `36%`, `38%`, and `40%`:
     - `TestVerifier3PFloorAndWTUOpBFloorEnvOverrides` (`claude_quota_guard_test.go:89`, `custom_30_floor_36` at `36.0% <= 40%` triggers `op_b` instead of `primary`)
     - `TestCascadeOpCCongestionAndOverlapRejection` (`cost_cascade_test.go:683,686`, `opus_no_upweight_3p_38` at `38.0% <= 40%` triggers `op_b`)
     - `TestWTUSoftOffload_QuotaAndContextGate` (`cost_cascade_test.go:964`, `above_10_promotes_next_when_next_healthy` at `40.0% <= 40%` triggers `op_b` before score offload)

3. **`NECTERE_JEV_ACTIVE_HOOKS=cost_router,dag_reflex`** (omits `dissent_triage`):
   - Unlike sibling tests at `review_decision_dedup_test.go:35,129,252` (which explicitly call `t.Setenv(decisions.EnvActiveHooks, "cost_router,dag_reflex,dissent_triage")`), the two failing fallback tests (`review_decision_dedup_test.go:193-249,339-409`) inherit `NECTERE_JEV_ACTIVE_HOOKS` from the shell.
   - `readActiveHooksEnv()` (`internal/swarm/decisions_policy.go:759-775`) returns `set: true, dissentActive: false`, causing `defaultDissentTriageTrialConfig()` (`decisions_policy.go:523-532`) and `resolveDissentTriageMode()` (`decisions_policy.go:801-804`) to force `dissent_triage` into `shadow_only` mode and suppress `[decision:dissent_triage]` board notices.

**Experimental Confirmation (unsetting only those 3 env vars):**
Running all 12 deterministic failing tests with `env -u NECTERE_3P_VERIFIER_FLOOR_PCT -u NECTERE_WTU_OP_B_FLOOR_PCT -u NECTERE_JEV_ACTIVE_HOOKS` passes cleanly at both commits:

```text
cd /tmp/verify_swarm_base && env -u NECTERE_3P_VERIFIER_FLOOR_PCT -u NECTERE_WTU_OP_B_FLOOR_PCT -u NECTERE_JEV_ACTIVE_HOOKS go test -short -count=1 ./internal/swarm -run '^(TestAutoVerifier_GatesTwoToOneAnthropicUnderVerifierReserve|TestVerifier3PFloorAndWTUOpBFloorEnvOverrides|TestBucketQuotaControllerReserveAIMDAndExpiry|TestCascadeOpBWTUSoftThrottleAndNoUpweight|TestCascadeOpDDisabledAndFullOpusOutage|TestCascadeOpCCongestionAndOverlapRejection|TestCascadeMidLeaseStickinessAndBypass|TestWTUSoftOffload_QuotaAndContextGate|TestSelectNextAndPrevThinkingRung_IntraCheckpointAndGuards|TestNC1_QuotaClassRoutingAndVerifierReserve|TestReviewDecisionDedup_LocalDecisionsFallbackWhenJevRunnerNil|TestReviewDecisionDedup_BatchFallbackWhenJevRunnerNil)$'
-> ok  github.com/WillBeebe/nectere/internal/swarm  0.810s

cd /tmp/verify_swarm_head && ... (same command at 8f96580c)
-> ok  github.com/WillBeebe/nectere/internal/swarm  0.840s
```

### 2. Flaky 1 failure (`TestPerf_SpawnMembersMixed_Over64WorkersNoDeadlock`)

In both Base Run 2 (`0.29s`) and Head Run 2 (`0.26s`), `perf_bench_test.go:908` failed with:

```text
expected task_00 claimed by exp-00, got &{Name:task_00 ... Status:unclaimed ... Assignee: ...}
```

while passing in Base Run 1, Head (`ca7e6a5c`) Run 1, and Head (`8f96580c`) Run 1. This is an existing asynchronous claim-timing race in `perf_bench_test.go:834-910` unrelated to Fari 2 ports.

---

## Hygiene Verification

- Both temporary detached worktrees (`/tmp/verify_swarm_base`, `/tmp/verify_swarm_head`) were removed with `git worktree remove` and verified absent via `git worktree list`.
- Only `docs/fari-decisions/test-baseline.md` was created and committed on `fari-decisions`; no source/test files were modified and nothing was pushed.

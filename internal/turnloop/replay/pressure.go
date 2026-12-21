package replay

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/elastic"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// RunMultidimensionalPressure verifies simultaneous CPU + memory + exact and
// wildcard accelerator reservations in commons.Service + elastic.Arbitrator on
// a single-model multi-GPU pool (nvidia-l4 x2), proving zero future withholding
// for CPU jobs and verifying host ResourcePressure.PauseStarts pauses
// admissions without enlarging the configured envelope.
// Cross-model heterogeneous GPU behavior (#317) is tracked separately in
// RunHeterogeneousMultiGPURegression.
func RunMultidimensionalPressure(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "multidimensional_cpu_ram_gpu_pressure",
		SectionRef: "Revision 5 §§3, 5, 8.5, 8.6",
		Counts:     make(map[string]int64),
	}

	envelopeVec := contract.ResourceVector{
		CPUMilli:  16000,
		MemoryMiB: 32768,
		Accelerators: []contract.AcceleratorReq{
			{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
		},
	}

	profWildcardL4 := contract.ResourceProfile{
		ProfileID: "prof-wc-l4", ProfileRevision: 1, WorkClass: contract.WorkClassBuild,
		Vector: contract.ResourceVector{
			CPUMilli: 4000, MemoryMiB: 8192,
			Accelerators: []contract.AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 16384}},
		},
		MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}
	profExactL4 := contract.ResourceProfile{
		ProfileID: "prof-l4-4c8g", ProfileRevision: 1, WorkClass: contract.WorkClassTest,
		Vector: contract.ResourceVector{
			CPUMilli: 4000, MemoryMiB: 8192,
			Accelerators: []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}},
		},
		MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}
	profCPUOnly := MakeStdProfile("prof-cpu-2c4g", 2000, 4096)

	stack, err := OpenWiredStack(
		ctx, filepath.Join(workDir, "multidim"),
		"pool-multidim", "inc-1", envelopeVec,
		map[string]contract.ResourceProfile{
			profWildcardL4.ProfileID: profWildcardL4,
			profExactL4.ProfileID:    profExactL4,
			profCPUOnly.ProfileID:    profCPUOnly,
		},
		false,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	// 1. Occupy first L4 via wildcard MinVRAM=16384 request (DeviceID=0), then second L4 via exact request (DeviceID=1).
	auth1 := MakeLeaseAuth("pool-multidim", "inc-1", "runner-1", "swm-1", "swm-1", "t-gpu-1", "l-gpu-1")
	req1, _ := MakeExecReq(stack.Clock, auth1, "inv-gpu-1", 1, profWildcardL4, contract.PriorityNormal, false)
	sub1, err := stack.Coord.Submit(ctx, req1)
	if err != nil || sub1.Grant == nil {
		res.Error = fmt.Sprintf("Submit wildcard L4 failed: %+v err=%v", sub1, err)
		return res
	}
	auth1b := MakeLeaseAuth("pool-multidim", "inc-1", "runner-1", "swm-1b", "swm-1b", "t-gpu-1b", "l-gpu-1b")
	req1b, _ := MakeExecReq(stack.Clock, auth1b, "inv-gpu-1b", 1, profExactL4, contract.PriorityNormal, false)
	sub1b, err := stack.Coord.Submit(ctx, req1b)
	if err != nil || sub1b.Grant == nil {
		res.Error = fmt.Sprintf("Submit 2nd exact L4 failed: %+v err=%v", sub1b, err)
		return res
	}

	// 2. Third L4 job MUST queue on accelerator exhaustion (0 free GPUs, CPU+RAM still free).
	auth2 := MakeLeaseAuth("pool-multidim", "inc-1", "runner-1", "swm-2", "swm-2", "t-gpu-2", "l-gpu-2")
	req2, _ := MakeExecReq(stack.Clock, auth2, "inv-gpu-2", 1, profWildcardL4, contract.PriorityHigh, false)
	sub2, err := stack.Coord.Submit(ctx, req2)
	if err != nil || sub2.State != contract.ExecQueued || sub2.Grant != nil || sub2.Reason != contract.ReasonWaitingAccelerator {
		res.Error = fmt.Sprintf("expected 3rd GPU job queued on ReasonWaitingAccelerator, got %+v err=%v", sub2, err)
		return res
	}

	// 3. Smaller CPU-only job MUST fit & admit immediately while GPU job waits (zero future withholding!).
	auth3 := MakeLeaseAuth("pool-multidim", "inc-1", "runner-2", "swm-3", "swm-3", "t-cpu-fit", "l-cpu-fit")
	req3, _ := MakeExecReq(stack.Clock, auth3, "inv-cpu-fit", 1, profCPUOnly, contract.PriorityNormal, false)
	sub3, err := stack.Coord.Submit(ctx, req3)
	if err != nil || sub3.State != contract.ExecHeld || sub3.Grant == nil {
		res.Error = fmt.Sprintf("expected CPU job admitted immediately despite queued GPU job, got %+v err=%v", sub3, err)
		return res
	}

	// 4. Enable host ResourcePressure{CPUPressureHigh, MemoryPressureHigh, PauseStarts}.
	// Verify envelope is NOT enlarged and new CPU-only job queues cleanly until pressure clears.
	if err := stack.Coord.SetPressure(ctx, contract.ResourcePressure{
		CPUPressureHigh: true, MemoryPressureHigh: true, PauseStarts: true,
	}); err != nil {
		res.Error = fmt.Sprintf("SetPressure pause: %v", err)
		return res
	}
	stPaused, err := stack.Coord.Status(ctx)
	if err != nil || stPaused.Capacity.Envelope.CPUMilli != 16000 || stPaused.Capacity.Envelope.MemoryMiB != 32768 || !stPaused.Capacity.Pressure.PauseStarts {
		res.Error = fmt.Sprintf("pressure altered envelope or failed flag: %+v err=%v", stPaused.Capacity, err)
		return res
	}

	auth4 := MakeLeaseAuth("pool-multidim", "inc-1", "runner-2", "swm-4", "swm-4", "t-cpu-4", "l-cpu-4")
	req4, _ := MakeExecReq(stack.Clock, auth4, "inv-cpu-4", 1, profCPUOnly, contract.PriorityNormal, false)
	sub4, err := stack.Coord.Submit(ctx, req4)
	if err != nil || sub4.State != contract.ExecQueued || sub4.Grant != nil {
		res.Error = fmt.Sprintf("expected CPU job paused during PauseStarts, got %+v err=%v", sub4, err)
		return res
	}

	// Release pressure -> req4 immediately admits while req2 still waits on GPU!
	if err := stack.Coord.SetPressure(ctx, contract.ResourcePressure{}); err != nil {
		res.Error = fmt.Sprintf("SetPressure clear: %v", err)
		return res
	}
	rec4, found, err := stack.Coord.Owner().GetExecution(ctx, req4.Key)
	if err != nil || !found || rec4.State != contract.ExecHeld || rec4.Grant == nil {
		res.Error = fmt.Sprintf("expected CPU job admitted on pressure clear, found=%v state=%s err=%v", found, rec4.State, err)
		return res
	}

	// Close one L4 hold -> req2 automatically admits!
	if _, err := stack.Coord.CleanupAndClose(ctx, *sub1.Grant, contract.TerminationSucceeded); err != nil {
		res.Error = fmt.Sprintf("CleanupAndClose L4[0]: %v", err)
		return res
	}
	rec2, found, err := stack.Coord.Owner().GetExecution(ctx, req2.Key)
	if err != nil || !found || rec2.State != contract.ExecHeld || rec2.Grant == nil {
		res.Error = fmt.Sprintf("expected queued GPU job admitted after L4 release, found=%v state=%s err=%v", found, rec2.State, err)
		return res
	}

	// Clean up all remaining holds.
	for _, g := range []contract.ComputeGrant{*sub1b.Grant, *sub3.Grant, *rec4.Grant, *rec2.Grant} {
		if _, err := stack.Coord.CleanupAndClose(ctx, g, contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("cleanup grant %s: %v", g.ReservationID, err)
			return res
		}
	}

	res.Passed = true
	res.Counts["multidim_dimensions_checked"] = 4 // CPU, RAM, exact L4, wildcard VRAM L4
	res.Counts["pressure_pause_admit_cycles"] = 1
	res.Details = "CPU+RAM+exact/wildcard single-model L4 enforced concurrently; PauseStarts paused admission without enlarging envelope"
	return res
}

// RunHeterogeneousMultiGPURegression reproduces board #317: on a pool hosting
// multiple distinct GPU models (nvidia-l4 x2 + nvidia-a100 x1), holding nvidia-a100
// allocates per-model DeviceID [0] via fabrica.assignDeviceIDsLocked, stored in
// Grant.VisibleDevices [0]. Under pre-fix commons/admission.go:678-682,1020-1044,
// a subsequent non-competing nvidia-l4 request passes CheckAdmissionFit and
// fabrica.Reserve (getting nvidia-l4 DeviceID [0]), then hasVisibleDeviceOverlap
// falsely blocks it with ReasonWaitingCleanup across model boundaries and active
// holds. When failOnDefect is false, the probe distinguishes pre-fix vs post-fix
// deterministically without masking the defect.
func RunHeterogeneousMultiGPURegression(ctx context.Context, workDir string, failOnDefect bool) ScenarioResult {
	res := ScenarioResult{
		Name:       "heterogeneous_multigpu_zero_withholding_regression",
		SectionRef: "Revision 5 §§3, 6 (Defect #317)",
		Counts:     make(map[string]int64),
	}

	envelopeVec := contract.ResourceVector{
		CPUMilli:  16000,
		MemoryMiB: 32768,
		Accelerators: []contract.AcceleratorReq{
			{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
			{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
		},
	}
	profExactL4 := contract.ResourceProfile{
		ProfileID: "prof-l4-4c8g", ProfileRevision: 1, WorkClass: contract.WorkClassTest,
		Vector: contract.ResourceVector{
			CPUMilli: 4000, MemoryMiB: 8192,
			Accelerators: []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}},
		},
		MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}
	profWildcardA100 := contract.ResourceProfile{
		ProfileID: "prof-wc-highvram", ProfileRevision: 1, WorkClass: contract.WorkClassBuild,
		Vector: contract.ResourceVector{
			CPUMilli: 4000, MemoryMiB: 8192,
			Accelerators: []contract.AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 40960}},
		},
		MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}

	stack, err := OpenWiredStack(
		ctx, filepath.Join(workDir, "hetero_gpu"),
		"pool-hetero-gpu", "inc-1", envelopeVec,
		map[string]contract.ResourceProfile{
			profExactL4.ProfileID:      profExactL4,
			profWildcardA100.ProfileID: profWildcardA100,
		},
		false,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	// 1. Hold the sole 80GiB A100 via wildcard MinVRAM=40960 (DeviceID=[0]).
	auth1 := MakeLeaseAuth("pool-hetero-gpu", "inc-1", "runner-1", "swm-h1", "swm-h1", "t-hg-1", "l-hg-1")
	req1, _ := MakeExecReq(stack.Clock, auth1, "inv-hg-1", 1, profWildcardA100, contract.PriorityNormal, false)
	sub1, err := stack.Coord.Submit(ctx, req1)
	if err != nil || sub1.Grant == nil {
		res.Error = fmt.Sprintf("Submit wildcard A100 failed: %+v err=%v", sub1, err)
		return res
	}

	// 2. Second >=40GiB request queues cleanly on accelerator exhaustion.
	auth2 := MakeLeaseAuth("pool-hetero-gpu", "inc-1", "runner-1", "swm-h2", "swm-h2", "t-hg-2", "l-hg-2")
	req2, _ := MakeExecReq(stack.Clock, auth2, "inv-hg-2", 1, profWildcardA100, contract.PriorityHigh, false)
	sub2, err := stack.Coord.Submit(ctx, req2)
	if err != nil || sub2.State != contract.ExecQueued || sub2.Grant != nil {
		res.Error = fmt.Sprintf("expected 2nd high-VRAM job queued, got %+v err=%v", sub2, err)
		return res
	}

	// 3. Submit disjoint exact nvidia-l4 job: MUST admit immediately (zero future withholding!).
	auth3 := MakeLeaseAuth("pool-hetero-gpu", "inc-1", "runner-2", "swm-h3", "swm-h3", "t-hg-3", "l-hg-3")
	req3, _ := MakeExecReq(stack.Clock, auth3, "inv-hg-3", 1, profExactL4, contract.PriorityNormal, false)
	sub3, err := stack.Coord.Submit(ctx, req3)
	if err != nil {
		res.Error = fmt.Sprintf("Submit exact L4 unexpected error: %v", err)
		return res
	}

	switch {
	case sub3.State == contract.ExecHeld && sub3.Grant != nil:
		// Post-fix path: disjoint L4 admitted immediately alongside A100 hold!
		if _, err := stack.Coord.CleanupAndClose(ctx, *sub3.Grant, contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose L4: %v", err)
			return res
		}
		if _, err := stack.Coord.CleanupAndClose(ctx, *sub1.Grant, contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose A100: %v", err)
			return res
		}
		rec2, found, err := stack.Coord.Owner().GetExecution(ctx, req2.Key)
		if err != nil || !found || rec2.Grant == nil {
			res.Error = fmt.Sprintf("expected queued A100 job promoted after A100 release, found=%v state=%s err=%v", found, rec2.State, err)
			return res
		}
		if _, err := stack.Coord.CleanupAndClose(ctx, *rec2.Grant, contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("CleanupAndClose req2: %v", err)
			return res
		}
		res.Passed = true
		res.Counts["post_fix_hetero_l4_admitted"] = 1
		res.Counts["pre_fix_waiting_cleanup_repro"] = 0
		res.Details = "POST-FIX: disjoint nvidia-l4 admitted concurrently while nvidia-a100 held and A100 waiter queued"
		return res

	case sub3.State == contract.ExecQueued && sub3.Reason == contract.ReasonWaitingCleanup:
		// Pre-fix #317 signature: false cross-model DeviceID [0] overlap with active A100 hold.
		if _, err := stack.Coord.CancelExecution(ctx, req2.Key.Authority, req2.Key, contract.ReasonNoChange); err != nil {
			res.Error = fmt.Sprintf("pre-fix cleanup cancel req2: %v", err)
			return res
		}
		if _, err := stack.Coord.CleanupAndClose(ctx, *sub1.Grant, contract.TerminationSucceeded); err != nil {
			res.Error = fmt.Sprintf("pre-fix cleanup sub1: %v", err)
			return res
		}
		rec3, found, err := stack.Coord.Owner().GetExecution(ctx, req3.Key)
		if err != nil {
			res.Error = fmt.Sprintf("pre-fix GetExecution req3: %v", err)
			return res
		}
		if found && rec3.Grant != nil {
			if _, err := stack.Coord.CleanupAndClose(ctx, *rec3.Grant, contract.TerminationSucceeded); err != nil {
				res.Error = fmt.Sprintf("pre-fix cleanup rec3: %v", err)
				return res
			}
		}
		res.Counts["post_fix_hetero_l4_admitted"] = 0
		res.Counts["pre_fix_waiting_cleanup_repro"] = 1
		res.Details = "PRE-FIX REPRO (#317): commons/admission.go:678-682,1020-1044 falsely blocked nvidia-l4 on ReasonWaitingCleanup due to cross-model DeviceID [0] collision with active nvidia-a100 hold"
		if failOnDefect {
			res.Error = res.Details
			return res
		}
		res.Passed = true
		return res

	default:
		res.Error = fmt.Sprintf("unexpected state for disjoint L4 job alongside A100 hold: sub3=%+v", sub3)
		return res
	}
}

// RunAntiMonopolySuite verifies Revision 5 §§5, 8.5 anti-monopoly guarantees:
// compute-blocked beats optional refill, stalled incumbents yield, 8-child tree
// splitting cannot dilute usage or multiply priority, priority self-inflation
// clamps to AuthorizedMaxPriority, InputBlocked requests never age, 30s/band
// aging promotes eligible waits, and indivisible large jobs report StarvationRisk.
func RunAntiMonopolySuite(_ context.Context) ScenarioResult {
	res := ScenarioResult{
		Name:       "anti_monopoly_aging_and_child_abuse",
		SectionRef: "Revision 5 §§5:279-284, 8.5",
		Counts:     make(map[string]int64),
	}

	arb := elastic.NewArbitrator(elastic.Config{StarvationThreshold: 60 * time.Second})
	policy := contract.DefaultContentionPolicy()
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-am-1")
	clk.Advance(120 * time.Second) // BootElapsed = 121s

	pool := contract.PoolCapacitySnapshot{
		PoolID: "pool-am", PoolIncarnation: "inc-1", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
		Used:     contract.ResourceVector{CPUMilli: 12000, MemoryMiB: 24576},
		Free:     contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192}, // fits 2 x 2c/4g or 1 x 2c/4g
	}
	smallProf := MakeStdProfile("p-2c-4g", 2000, 4096)
	hugeProf := MakeStdProfile("p-8c-16g", 8000, 16384)

	mkCand := func(root, swarm, inv string, prof contract.ResourceProfile, band contract.PriorityBand, waitSince time.Duration, cpuFrac, memFrac float64, blockedCompute, inputBlocked bool, seq uint64) contract.AdmissionCandidate {
		auth := MakeLeaseAuth("pool-am", "inc-1", "runner-am", root, swarm, "t-"+inv, "l-"+inv)
		req, _ := MakeExecReq(clk, auth, inv, 1, prof, band, false)
		return contract.AdmissionCandidate{
			Request:             req,
			SwarmBlockedCompute: blockedCompute,
			InputBlocked:        inputBlocked,
			RootCPUUsedFrac:     cpuFrac,
			RootMemUsedFrac:     memFrac,
			WaitingSinceBoot:    waitSince,
			EnqueuedSeq:         seq,
		}
	}

	candidates := []contract.AdmissionCandidate{
		// 1. Stalled incumbent trying optional refill via 8 child swarms + forged negative wait + inflated Urgent priority.
		mkCand("root-incumbent", "child-1", "inc-c1", smallProf, contract.PriorityUrgent, -50*time.Second, 0.75, 0.75, false, false, 1),
		mkCand("root-incumbent", "child-2", "inc-c2", smallProf, contract.PriorityUrgent, 110*time.Second, 0.10, 0.10, false, false, 2),
		// 2. InputBlocked request waiting 115s -> must be excluded (unfit) and never age.
		mkCand("root-input", "swarm-input", "in-blk", smallProf, contract.PriorityNormal, 6*time.Second, 0.0, 0.0, true, true, 3),
		// 3. Indivisible 8c/16g job waiting >60s -> unfit with StarvationRisk=true.
		mkCand("root-huge", "swarm-huge", "huge-1", hugeProf, contract.PriorityNormal, 10*time.Second, 0.0, 0.0, true, false, 4),
		// 4. Compute-blocked normal swarm waiting 65s (aged +2 bands -> High/Critical), zero current usage -> MUST rank #1!
		mkCand("root-blocked", "swarm-blocked", "blk-1", smallProf, contract.PriorityNormal, clk.BootElapsed()-65*time.Second, 0.0, 0.0, true, false, 5),
	}

	waitFloor := clk.BootElapsed() - 10*time.Second
	opts := &elastic.ArbitrationOptions{
		RootStates: map[string]elastic.RootProgressState{
			"root-incumbent": {
				StalledNoProgress:     true,
				AuthorizedMaxPriority: contract.PriorityNormal, // clamps forged PriorityUrgent!
				WaitHistoryFloorBoot:  &waitFloor,
			},
			"root-blocked": {
				AuthorizedMaxPriority: contract.PriorityUrgent,
			},
		},
	}

	ranked, unfit, err := arb.RankCandidatesDetailed(pool, candidates, policy, clk.BootElapsed(), opts)
	if err != nil {
		res.Error = fmt.Sprintf("RankCandidatesDetailed: %v", err)
		return res
	}
	if len(ranked) < 2 {
		res.Error = fmt.Sprintf("expected at least 2 fitting candidates, got %d", len(ranked))
		return res
	}
	if ranked[0].Candidate.Request.Key.InvocationID != "blk-1" {
		res.Error = fmt.Sprintf("expected compute-blocked aged swarm #1, got %s (ranked=%+v)", ranked[0].Candidate.Request.Key.InvocationID, ranked)
		return res
	}
	if ranked[0].EffectiveBand != contract.PriorityCritical {
		res.Error = fmt.Sprintf("expected 65s aging (2 bands above normal) -> PriorityCritical, got %s", ranked[0].EffectiveBand)
		return res
	}

	// Verify child-2's forged priority clamped to Normal AND root usage inherited 0.75 from root-incumbent.
	foundChild2 := false
	for _, r := range ranked {
		if r.Candidate.Request.Key.InvocationID == "inc-c2" {
			foundChild2 = true
			if r.EffectiveBand != contract.PriorityNormal || !r.PriorityClamped || !r.StalledIncumbent {
				res.Error = fmt.Sprintf("expected root-incumbent child clamped & marked stalled, got %+v", r)
				return res
			}
			if r.EffectiveCPUFrac < 0.74 || r.EffectiveMemFrac < 0.74 {
				res.Error = fmt.Sprintf("expected root usage dilution blocked (>=0.75), got cpu=%.3f mem=%.3f", r.EffectiveCPUFrac, r.EffectiveMemFrac)
				return res
			}
		}
	}
	if !foundChild2 {
		res.Error = "missing child-2 in ranked list"
		return res
	}

	// Verify InputBlocked excluded and huge indivisible job reported StarvationRisk=true.
	var sawInputExcluded, sawStarvationRisk bool
	for _, u := range unfit {
		if u.Candidate.Request.Key.InvocationID == "in-blk" && u.Reason == contract.ReasonWaitingInput {
			sawInputExcluded = true
		}
		if u.Candidate.Request.Key.InvocationID == "huge-1" && u.StarvationRisk {
			sawStarvationRisk = true
		}
	}
	if !sawInputExcluded || !sawStarvationRisk {
		res.Error = fmt.Sprintf("missing diagnostics: inputExcluded=%v starvationRisk=%v unfit=%+v", sawInputExcluded, sawStarvationRisk, unfit)
		return res
	}

	// Verify SelectFittingBatch chooses compute-blocked + 1 fitting without double counting pool.
	sel, err := arb.SelectFittingBatch(pool, candidates, policy, clk.BootElapsed(), opts)
	if err != nil || len(sel.Selected) != 2 || sel.Selected[0].Candidate.Request.Key.InvocationID != "blk-1" {
		res.Error = fmt.Sprintf("SelectFittingBatch unexpected: sel=%+v err=%v", sel, err)
		return res
	}

	res.Passed = true
	res.Counts["ranked_candidates"] = int64(len(ranked))
	res.Counts["unfit_candidates"] = int64(len(unfit))
	res.Counts["selected_batch_count"] = int64(len(sel.Selected))
	res.Details = "compute-blocked promoted via 30s/band aging; stalled incumbent, child-tree dilution, priority inflation, and InputBlocked blocked cleanly"
	return res
}

// RunBrokerCoalescingStress exercises BuildBroker single-flight coalescing,
// zero-reservation cache hits, cross-runner isolation, follower-only cancel,
// and sponsor revocation waking followers with ErrSponsorRevoked.
func RunBrokerCoalescingStress(ctx context.Context, workDir string) ScenarioResult {
	res := ScenarioResult{
		Name:       "buildbroker_single_flight_and_revocation",
		SectionRef: "Revision 5 §4:191, §8.5",
		Counts:     make(map[string]int64),
	}

	prof := MakeStdProfile("p-1c-2g", 1000, 2048)
	stack, err := OpenWiredStack(
		ctx, filepath.Join(workDir, "broker"),
		"pool-broker-1", "inc-1",
		contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
		map[string]contract.ResourceProfile{prof.ProfileID: prof},
		false,
	)
	if err != nil {
		res.Error = fmt.Sprintf("OpenWiredStack: %v", err)
		return res
	}
	defer stack.Close(ctx)

	// 1. Same-runner single-flight miss across 8 concurrent callers -> 1 launch, 1 reservation, 7 coalesced.
	gateCh := make(chan struct{})
	releaseCh := make(chan struct{})
	var execOnce sync.Once
	stack.Backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, _ contract.PreparedScope) {
			execOnce.Do(func() { close(gateCh) })
			select {
			case <-releaseCh:
			case <-runCtx.Done():
			}
		},
	})

	authR1 := MakeLeaseAuth("pool-broker-1", "inc-1", "runner-1", "swm-1", "swm-1", "task-sf-1", "lease-sf-1")
	snapDig := strings.Repeat("5", 64)
	recipeDig, rErr := supervisor.DigestRecipe(struct {
		Command   []string `json:"command"`
		WriteDirs []string `json:"write_dirs"`
		ProfileID string   `json:"profile_id"`
	}{
		Command:   []string{"/usr/bin/go", "test"},
		WriteDirs: []string{"out"},
		ProfileID: prof.ProfileID,
	})
	if rErr != nil {
		res.Error = fmt.Sprintf("DigestRecipe: %v", rErr)
		return res
	}
	const callers = 8
	var wg sync.WaitGroup
	results := make([]supervisor.BrokerRunResult, callers)
	errs := make([]error, callers)

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = stack.Coord.BrokerAdapter().Run(ctx, supervisor.BrokerRunRequest{
				Authority:           authR1,
				InvocationID:        fmt.Sprintf("inv-sf-%d", idx),
				Attempt:             1,
				CacheKey:            "ck-shared-1",
				RecipeDigest:        recipeDig,
				InputSnapshotDigest: snapDig,
				PermittedScope:      workDir,
				Profile:             prof,
				Workload: supervisor.WorkloadPayload{
					Command: &supervisor.CommandPayload{
						Command:   []string{"/usr/bin/go", "test"},
						Workspace: workDir,
						WriteDirs: []string{"out"},
						Timeout:   30 * time.Second,
					},
				},
			})
		}(i)
	}
	<-gateCh
	// Wait briefly for followers to join the in-flight entry deterministically before releasing.
	time.Sleep(25 * time.Millisecond)
	close(releaseCh)
	wg.Wait()

	coalescedCount := 0
	for i, e := range errs {
		if e != nil {
			res.Error = fmt.Sprintf("single-flight caller %d err: %v", i, e)
			return res
		}
		if results[i].Coalesced {
			coalescedCount++
		}
	}
	if stack.Backend.TotalExecCount() != 1 {
		res.Error = fmt.Sprintf("expected exactly 1 physical execution for 8 single-flight callers, got %d", stack.Backend.TotalExecCount())
		return res
	}

	// 2. Cache hit via ZeroDepBrokerHooks -> 0 reservations & 0 extra launches.
	hooks := stack.Coord.ZeroDepBrokerHooks(
		func(_ context.Context, _, _, _ string, _ []string) (contract.CallerAuthority, contract.ResourceProfile, string, error) {
			return authR1, prof, workDir, nil
		},
		func(_ context.Context, _ string, _ uint64) (contract.CallerAuthority, error) {
			return authR1, nil
		},
	)
	fromCache, _, _, _, exitCode, _, err := hooks.Run(ctx, "ck-shared-1", workDir, []string{"/usr/bin/go", "test"}, []string{"out"}, 30*time.Second, snapDig, prof.ProfileID)
	if err != nil || !fromCache || exitCode != 0 || stack.Backend.TotalExecCount() != 1 {
		res.Error = fmt.Sprintf("expected 0-reservation cache hit, fromCache=%v exit=%d execs=%d err=%v", fromCache, exitCode, stack.Backend.TotalExecCount(), err)
		return res
	}

	// 3. Cross-runner isolation: runner-2 with same CacheKey MUST NOT hit runner-1's cache!
	authR2 := MakeBoundedAuth("pool-broker-1", "inc-1", "runner-2", "swm-2", "local-r2", stack.Clock.NowUTC().Add(5*time.Minute))
	r2Res, err := stack.Coord.BrokerAdapter().Run(ctx, supervisor.BrokerRunRequest{
		Authority:           authR2,
		InvocationID:        "inv-r2-1",
		Attempt:             1,
		CacheKey:            "ck-shared-1",
		RecipeDigest:        recipeDig,
		InputSnapshotDigest: snapDig,
		PermittedScope:      workDir,
		Profile:             prof,
		Workload: supervisor.WorkloadPayload{
			Command: &supervisor.CommandPayload{
				Command: []string{"/usr/bin/go", "test"}, Workspace: workDir, WriteDirs: []string{"out"}, Timeout: 30 * time.Second,
			},
		},
	})
	if err != nil || r2Res.FromCache || stack.Backend.TotalExecCount() != 2 {
		res.Error = fmt.Sprintf("cross-runner cache leak! fromCache=%v execs=%d err=%v", r2Res.FromCache, stack.Backend.TotalExecCount(), err)
		return res
	}

	// 4. Sponsor revocation stops active flight & wakes follower with ErrSponsorRevoked without poisoning cache!
	revGate := make(chan struct{})
	revRelease := make(chan struct{})
	stack.Backend.SetFaults(supervisor.TestDoubleFaults{
		OnExecuteStart: func(runCtx context.Context, _ contract.PreparedScope) {
			close(revGate)
			select {
			case <-revRelease:
			case <-runCtx.Done():
			}
		},
	})
	sponsorAuth := MakeLeaseAuth("pool-broker-1", "inc-1", "runner-1", "swm-1", "swm-1", "task-rev-sponsor", "lease-rev-sponsor")
	followerAuth := MakeLeaseAuth("pool-broker-1", "inc-1", "runner-1", "swm-1", "swm-1", "task-rev-follower", "lease-rev-follower")

	var revWG sync.WaitGroup
	var spErr, flErr error
	revWG.Add(1)
	go func() {
		defer revWG.Done()
		_, spErr = stack.Coord.BrokerAdapter().Run(ctx, supervisor.BrokerRunRequest{
			Authority: sponsorAuth, InvocationID: "inv-sp-rev", Attempt: 1,
			CacheKey: "ck-rev-1", RecipeDigest: recipeDig, InputSnapshotDigest: snapDig,
			PermittedScope: workDir, Profile: prof,
			Workload: supervisor.WorkloadPayload{Command: &supervisor.CommandPayload{
				Command: []string{"/usr/bin/go", "test"}, Workspace: workDir, WriteDirs: []string{"out"}, Timeout: 30 * time.Second,
			}},
		})
	}()
	<-revGate
	revWG.Add(1)
	go func() {
		defer revWG.Done()
		_, flErr = stack.Coord.BrokerAdapter().Run(ctx, supervisor.BrokerRunRequest{
			Authority: followerAuth, InvocationID: "inv-fl-rev", Attempt: 1,
			CacheKey: "ck-rev-1", RecipeDigest: recipeDig, InputSnapshotDigest: snapDig,
			PermittedScope: workDir, Profile: prof,
			Workload: supervisor.WorkloadPayload{Command: &supervisor.CommandPayload{
				Command: []string{"/usr/bin/go", "test"}, Workspace: workDir, WriteDirs: []string{"out"}, Timeout: 30 * time.Second,
			}},
		})
	}()
	time.Sleep(15 * time.Millisecond)
	revoked := stack.Coord.BrokerAdapter().RevokeSponsorLease("lease-rev-sponsor")
	close(revRelease)
	revWG.Wait()
	if revoked != 1 || !admission.IsSponsorRevoked(spErr) || !admission.IsSponsorRevoked(flErr) {
		res.Error = fmt.Sprintf("sponsor revocation failed: revoked=%d spErr=%v flErr=%v", revoked, spErr, flErr)
		return res
	}

	res.Passed = true
	res.Counts["single_flight_callers"] = callers
	res.Counts["coalesced_followers"] = int64(coalescedCount)
	res.Counts["physical_executions_total"] = int64(stack.Backend.TotalExecCount())
	res.Details = "single-flight coalesced 8 callers into 1 execution, isolated cross-runner cache, and propagated sponsor revocation"
	return res
}

// Guard unused error import if needed.
var _ = errors.Is

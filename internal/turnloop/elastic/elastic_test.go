package elastic

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func loadFixtures(t *testing.T) contract.GoldenFixtures {
	t.Helper()
	fx, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	return fx
}

func makeExecReq(
	poolID, inc, rootID, swarmID, taskID, invID string,
	cpuMilli, memMiB int64,
	accels []contract.AcceleratorReq,
	workClass contract.WorkClass,
	band contract.PriorityBand,
	depUnlock bool,
) contract.ExecutionRequest {
	baseUTC := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	d := strings.Repeat("a", 64)
	return contract.ExecutionRequest{
		SchemaVersion: contract.SchemaVersion,
		Key: contract.ExecutionKey{
			Authority: contract.CallerAuthority{
				PoolID: poolID, PoolIncarnation: inc,
				RunnerID: "runner-" + rootID, OperatorPrincipal: "principal-local",
				RootSwarmID: rootID, SwarmID: swarmID, AuthKind: contract.AuthTaskLease,
				TaskID: taskID, LeaseID: "lease-" + taskID, LeaseGeneration: 1,
				ProtocolID: "proto-1", WorkerID: "worker-" + taskID, GrantDigest: d,
			},
			InvocationID: invID,
			Attempt:      1,
		},
		RecipeDigest:         strings.Repeat("1", 64),
		InputSnapshotDigest:  strings.Repeat("2", 64),
		ProfileID:            fmt.Sprintf("prof-%dc-%dm", cpuMilli/1000, memMiB),
		ProfileRevision:      1,
		ProfileDigest:        strings.Repeat("3", 64),
		Vector:               contract.ResourceVector{CPUMilli: cpuMilli, MemoryMiB: memMiB, Accelerators: accels},
		MaxRuntime:           5 * time.Minute,
		HardStopUTC:          baseUTC.Add(10 * time.Minute),
		BootDeadline:         10 * time.Minute,
		PermittedScopeDigest: d,
		WorkClass:            workClass,
		PriorityBand:         band,
		DependencyUnlocking:  depUnlock,
	}
}

// 1. Five + Sixty Suite: ALL FIVE Revision 5 §1.1 fixtures in one batch,
// including wake-before-spawn, mixed work+reviews, serial restraint, memory
// bottleneck (12), and concurrent turn rebasing (total <= 60).
func TestFivePlusSixtyGoldenFixtures(t *testing.T) {
	fx := loadFixtures(t)
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	// 1a: 5 busy, 60 openings, 60 ready fitting, 4 parked -> target 65 in ONE batch (wake 4, spawn 56).
	c1a := fx.FivePlusSixty.Cases[0]
	eval1a, err := arb.EvaluateWorkforce(c1a.Snapshot, pol, nil)
	if err != nil {
		t.Fatalf("1a EvaluateWorkforce: %v", err)
	}
	if eval1a.Mode != "expand" {
		t.Fatalf("1a mode=%q want expand", eval1a.Mode)
	}
	if eval1a.Plan.TargetActive != 65 {
		t.Fatalf("1a TargetActive=%d want 65", eval1a.Plan.TargetActive)
	}
	if eval1a.WakeParkedCount != 4 || eval1a.Plan.SpawnMissingWorkers != 56 || eval1a.Plan.SpawnMissingReviewers != 0 {
		t.Fatalf("1a wake=%d spawnW=%d spawnR=%d want 4/56/0", eval1a.WakeParkedCount, eval1a.Plan.SpawnMissingWorkers, eval1a.Plan.SpawnMissingReviewers)
	}
	if len(eval1a.Plan.Actions) != 2 || eval1a.Plan.Actions[0].Kind != contract.ActionWakeMember || eval1a.Plan.Actions[1].Kind != contract.ActionExpand {
		t.Fatalf("1a actions=%+v want [wake_member, expand]", eval1a.Plan.Actions)
	}
	if eval1a.Plan.Actions[1].Params.DeltaSlots != 60 || eval1a.Plan.Actions[1].Params.ReuseIdleCount != 4 || eval1a.Plan.Actions[1].Params.SpawnBatchCount != 56 {
		t.Fatalf("1a expand params=%+v want delta=60 reuse=4 spawn=56", eval1a.Plan.Actions[1].Params)
	}
	if len(eval1a.Plan.Actions[1].DependsOnActions) != 1 || eval1a.Plan.Actions[1].DependsOnActions[0] != eval1a.Plan.Actions[0].ActionID {
		t.Fatalf("1a expand must depend on wake action: %+v", eval1a.Plan.Actions[1].DependsOnActions)
	}

	// 1b: 24 independent work (5 active + 19 ready) + 6 eligible reviews + 4 unapproved split candidates -> 30 active, explain 35 unused.
	c1b := fx.FivePlusSixty.Cases[1]
	eval1b, err := arb.EvaluateWorkforce(c1b.Snapshot, pol, nil)
	if err != nil {
		t.Fatalf("1b EvaluateWorkforce: %v", err)
	}
	if eval1b.Plan.TargetActive != 30 {
		t.Fatalf("1b TargetActive=%d want 30 (split candidates must not be counted before commit)", eval1b.Plan.TargetActive)
	}
	if eval1b.Plan.SpawnMissingWorkers != 19 || eval1b.Plan.SpawnMissingReviewers != 6 {
		t.Fatalf("1b spawnW=%d spawnR=%d want 19/6", eval1b.Plan.SpawnMissingWorkers, eval1b.Plan.SpawnMissingReviewers)
	}
	if len(eval1b.Plan.Actions) != 2 || eval1b.Plan.Actions[0].Kind != contract.ActionStartVerification || eval1b.Plan.Actions[1].Kind != contract.ActionExpand {
		t.Fatalf("1b actions=%+v want [start_verification (phase 3), expand (phase 5)]", eval1b.Plan.Actions)
	}
	if eval1b.Plan.UnusedSlotsExplanation == "" || !strings.Contains(eval1b.Plan.UnusedSlotsExplanation, "35") {
		t.Fatalf("1b missing 35-slot explanation: %q", eval1b.Plan.UnusedSlotsExplanation)
	}
	if eval1b.VerificationDisposition.Status != contract.DispositionAct {
		t.Fatalf("1b verification disposition=%+v want act", eval1b.VerificationDisposition)
	}

	// 1c: 5 serial tasks -> stay at 5 with serial_frontier explanation.
	c1c := fx.FivePlusSixty.Cases[2]
	eval1c, err := arb.EvaluateWorkforce(c1c.Snapshot, pol, nil)
	if err != nil {
		t.Fatalf("1c EvaluateWorkforce: %v", err)
	}
	if eval1c.Plan.TargetActive != 5 || len(eval1c.Plan.Actions) != 0 {
		t.Fatalf("1c must stay at 5 with 0 actions, got target=%d actions=%d", eval1c.Plan.TargetActive, len(eval1c.Plan.Actions))
	}
	if eval1c.WorkforceDisposition.Reason != contract.ReasonSerialFrontier || eval1c.Plan.UnusedSlotsExplanation == "" {
		t.Fatalf("1c unexpected disposition/explanation: %+v / %q", eval1c.WorkforceDisposition, eval1c.Plan.UnusedSlotsExplanation)
	}

	// 1d: 60 openings, only 12 fit memory_mib -> target 17, record limiting memory_mib.
	c1d := fx.FivePlusSixty.Cases[3]
	eval1d, err := arb.EvaluateWorkforce(c1d.Snapshot, pol, nil)
	if err != nil {
		t.Fatalf("1d EvaluateWorkforce: %v", err)
	}
	if eval1d.Plan.TargetActive != 17 || eval1d.Plan.SpawnMissingWorkers != 12 {
		t.Fatalf("1d target=%d spawnW=%d want 17/12", eval1d.Plan.TargetActive, eval1d.Plan.SpawnMissingWorkers)
	}
	if eval1d.LimitingDimension != "memory_mib" || eval1d.ResourcesDisposition.Status != contract.DispositionBlocked || eval1d.ResourcesDisposition.Reason != contract.ReasonWaitingMemory {
		t.Fatalf("1d resources=%+v limit=%q want blocked memory_mib", eval1d.ResourcesDisposition, eval1d.LimitingDimension)
	}
	if eval1d.Plan.Actions[0].Reason != contract.ReasonWaitingMemory {
		t.Fatalf("1d expand action reason=%q want waiting_memory", eval1d.Plan.Actions[0].Reason)
	}

	// 1e: two concurrent turns see the same 5+60 opening -> apply once, second fails stale rev and rebases to 0 extra starts (total <= 60).
	c1e := fx.FivePlusSixty.Cases[4]
	env65, _ := contract.DerivePoolEnvelope(c1e.Snapshot.Pool.PoolID, c1e.Snapshot.Pool.PoolIncarnation,
		c1e.Snapshot.Pool.Envelope, c1e.Snapshot.Pool.Envelope)
	stdProf := contract.ResourceProfile{
		ProfileID: "profile-std-1c2g", ProfileRevision: 1, WorkClass: contract.WorkClassTest,
		Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}, MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}
	ctrl, err := NewElasticController(env65, stdProf, pol, arb)
	if err != nil {
		t.Fatalf("NewElasticController: %v", err)
	}
	if err := ctrl.SeedSwarm(SwarmSlotState{
		SwarmID: c1e.Snapshot.SwarmID, RootSwarmID: c1e.Snapshot.RootSwarmID,
		WorkforceRev: c1e.Snapshot.WorkforceRev, DemandRev: c1e.Snapshot.DemandRev,
		TargetSlots: 5, LiveActive: 5,
	}, c1e.Snapshot.PoolRev); err != nil {
		t.Fatalf("SeedSwarm: %v", err)
	}

	planA, err := arb.PlanWorkforce(c1e.Snapshot, pol)
	if err != nil {
		t.Fatalf("1e turn A plan: %v", err)
	}
	planB, err := arb.PlanWorkforce(c1e.Snapshot, pol)
	if err != nil {
		t.Fatalf("1e turn B plan: %v", err)
	}

	// Turn A commits 60 pending starts.
	resA, err := ctrl.CommitWorkforcePlan("dec-1e-turn-a", c1e.Snapshot, planA)
	if err != nil {
		t.Fatalf("1e commit turn A: %v", err)
	}
	if resA.NewPendingStarts != 60 || resA.Swarm.Starting != 60 || resA.Swarm.LiveActive != 5 {
		t.Fatalf("1e turn A commit=%+v want 60 pending starts", resA)
	}

	// Turn B tries to commit its stale plan -> MUST fail with stale rev.
	if _, err := ctrl.CommitWorkforcePlan("dec-1e-turn-b", c1e.Snapshot, planB); !errors.Is(err, contract.ErrStaleWorkforceRevision) && !errors.Is(err, contract.ErrStaleDemandRevision) {
		t.Fatalf("1e stale turn B commit must fail with stale revision error, got %v", err)
	}

	// Turn B rebases against live revisions + 60 pending starts -> 0 new starts.
	live := ctrl.LiveRevisionState(c1e.Snapshot.SwarmID, c1e.Snapshot.PlanHead)
	rebasedB, wasStale, err := arb.RebasePlan(c1e.Snapshot, live, resA.NewPendingStarts, pol, nil)
	if err != nil {
		t.Fatalf("1e RebasePlan: %v", err)
	}
	if !wasStale {
		t.Fatal("1e expected wasStale=true on rebase")
	}
	if rebasedB.Plan.TargetActive != 65 || len(rebasedB.Plan.Actions) != 0 || rebasedB.Plan.SpawnMissingWorkers != 0 {
		t.Fatalf("1e rebased turn B must emit 0 new starts: %+v", rebasedB.Plan)
	}
	totalNewStarts := resA.NewPendingStarts + rebasedB.Plan.SpawnMissingWorkers + rebasedB.WakeParkedCount
	if totalNewStarts != 60 || totalNewStarts > c1e.MaxTotalNewStarts {
		t.Fatalf("1e totalNewStarts=%d want 60 (<= %d)", totalNewStarts, c1e.MaxTotalNewStarts)
	}
}

// 2. Mixed resource contention + No future holds:
// - Parked reviewer golden fixture (16c/32GiB, 12c/28GiB held, 4c/6GiB waits on memory_mib while 2c/4GiB reviewer starts immediately)
// - 8-core synthetic trace exact arithmetic (55s large start / 75s batch end / 20 idle core-seconds)
// - Exact + wildcard accelerator joint fit backtracking
// - Rejects AllowFutureWithholding, AllowReviewerCarveOut, AllowForcedPreemption
func TestMixedResourceContentionAndNoFutureHolds(t *testing.T) {
	fx := loadFixtures(t)
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	// Verify forbidden v1 flags fail closed.
	for _, bad := range []contract.ContentionPolicy{
		{PolicyVersion: "v1", WaitAgingInterval: 30 * time.Second, MaxPromotedBand: contract.PriorityUrgent, AllowFutureWithholding: true},
		{PolicyVersion: "v1", WaitAgingInterval: 30 * time.Second, MaxPromotedBand: contract.PriorityUrgent, AllowReviewerCarveOut: true},
		{PolicyVersion: "v1", WaitAgingInterval: 30 * time.Second, MaxPromotedBand: contract.PriorityUrgent, AllowForcedPreemption: true},
	} {
		if _, err := arb.PlanWorkforce(fx.FivePlusSixty.Cases[0].Snapshot, bad); !errors.Is(err, contract.ErrInvalidDecision) {
			t.Fatalf("expected invalid policy %+v to fail closed, got %v", bad, err)
		}
		if got := arb.RankEligibleRequests(fx.FivePlusSixty.Cases[0].Snapshot.Pool, nil, bad, time.Minute); got != nil {
			t.Fatalf("RankEligibleRequests must fail closed on invalid policy %+v", bad)
		}
	}

	// 2a. Parked reviewer fixture: older 4c/6GiB waits on memory_mib; younger 2c/4GiB reviewer starts now!
	pr := fx.ParkedReviewer
	pool16 := contract.PoolCapacitySnapshot{
		PoolID: pr.PoolEnvelope.PoolID, PoolIncarnation: pr.PoolEnvelope.PoolIncarnation, OwnerEpoch: 1,
		Envelope: pr.PoolEnvelope.Effective,
		Used:     pr.IncumbentHeld[0].Vector,
		Free:     contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 4096},
	}
	cands := []contract.AdmissionCandidate{
		{Request: pr.WaitingLargeJob, WaitingSinceBoot: 5 * time.Second, EnqueuedSeq: 1},
		{Request: pr.ParkedReviewerJob, SwarmBlockedCompute: true, WaitingSinceBoot: 30 * time.Second, EnqueuedSeq: 2},
	}
	sel, err := arb.SelectFittingBatch(pool16, cands, pol, 70*time.Second, nil)
	if err != nil {
		t.Fatalf("SelectFittingBatch parked_reviewer: %v", err)
	}
	if len(sel.Selected) != 1 || sel.Selected[0].Candidate.Request.Key.InvocationID != pr.ParkedReviewerJob.Key.InvocationID {
		t.Fatalf("expected parked reviewer to start immediately without withholding, got %+v", sel.Selected)
	}
	if len(sel.Unfit) != 1 || sel.Unfit[0].Reason != contract.ReasonWaitingMemory || sel.Unfit[0].LimitingDimension != "memory_mib" || !sel.Unfit[0].StarvationRisk {
		t.Fatalf("expected waiting large job unfit on memory_mib with starvation_risk=true (waited 65s >= 60s), got %+v", sel.Unfit)
	}

	// 2b. Exact + wildcard accelerator joint fit via SelectFittingBatch.
	poolGPU := contract.PoolCapacitySnapshot{
		PoolID: "pool-gpu", PoolIncarnation: "inc-gpu-1", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{
			CPUMilli: 16000, MemoryMiB: 65536,
			Accelerators: []contract.AcceleratorReq{
				{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
				{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			},
		},
		Free: contract.ResourceVector{
			CPUMilli: 16000, MemoryMiB: 65536,
			Accelerators: []contract.AcceleratorReq{
				{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
				{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
			},
		},
	}
	gpuWild := makeExecReq("pool-gpu", "inc-gpu-1", "root-a", "swarm-a", "t-wild", "inv-wild",
		2000, 8192, []contract.AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 16384}},
		contract.WorkClassTest, contract.PriorityHigh, false)
	gpuExactL4 := makeExecReq("pool-gpu", "inc-gpu-1", "root-b", "swarm-b", "t-l4", "inv-l4",
		2000, 8192, []contract.AcceleratorReq{{Model: "nvidia-l4", Count: 1}},
		contract.WorkClassTest, contract.PriorityNormal, false)
	gpuTooBig := makeExecReq("pool-gpu", "inc-gpu-1", "root-c", "swarm-c", "t-big", "inv-big",
		2000, 8192, []contract.AcceleratorReq{{Model: "nvidia-a100", Count: 2}},
		contract.WorkClassTest, contract.PriorityCritical, false)

	gpuSel, err := arb.SelectFittingBatch(poolGPU, []contract.AdmissionCandidate{
		{Request: gpuTooBig, WaitingSinceBoot: 1 * time.Second, EnqueuedSeq: 1},
		{Request: gpuWild, WaitingSinceBoot: 2 * time.Second, EnqueuedSeq: 2},
		{Request: gpuExactL4, WaitingSinceBoot: 3 * time.Second, EnqueuedSeq: 3},
	}, pol, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("SelectFittingBatch gpu: %v", err)
	}
	if len(gpuSel.Selected) != 2 {
		t.Fatalf("expected wildcard + exact L4 to fit jointly across L4+A100, got %d selected", len(gpuSel.Selected))
	}
	if len(gpuSel.Unfit) != 1 || gpuSel.Unfit[0].Reason != contract.ReasonImpossibleProfile || gpuSel.Unfit[0].LimitingDimension != "accelerator:nvidia-a100" {
		t.Fatalf("expected 2xA100 to be impossible_profile on accelerator:nvidia-a100, got %+v", gpuSel.Unfit)
	}

	// 2c. Reproduce Revision 5 §5:290-298 8-core trace through Arbitrator.SelectFittingBatch!
	trace := fx.EightCoreTrace
	type activeJob struct {
		job    contract.SyntheticJob
		endSec int
	}
	var running []activeJob
	var waiting []contract.SyntheticJob
	for _, j := range trace.Jobs {
		if j.AlreadyRunning {
			running = append(running, activeJob{job: j, endSec: j.DurationSeconds})
		} else {
			waiting = append(waiting, j)
		}
	}
	nowSec := 0
	largeStart := -1
	idleCoreSec := 0
	poolEnv8 := contract.ResourceVector{CPUMilli: int64(trace.TotalCores) * 1000, MemoryMiB: 65536}
	admitNow := func() {
		usedCores := 0
		for _, r := range running {
			usedCores += r.job.Cores
		}
		freeCores := trace.TotalCores - usedCores
		if freeCores <= 0 || len(waiting) == 0 {
			return
		}
		poolSnap := contract.PoolCapacitySnapshot{
			PoolID: "pool-8c", PoolIncarnation: "inc-8c", OwnerEpoch: 1,
			Envelope: poolEnv8,
			Used:     contract.ResourceVector{CPUMilli: int64(usedCores) * 1000, MemoryMiB: int64(usedCores) * 1024},
			Free:     contract.ResourceVector{CPUMilli: int64(freeCores) * 1000, MemoryMiB: 65536 - int64(usedCores)*1024},
		}
		// Build candidates preserving arrival order; root-2 is FIFO so only its head job is ready.
		var batchCands []contract.AdmissionCandidate
		root2Added := false
		byInv := make(map[string]int)
		for idx, w := range waiting {
			if w.RootID == "root-2" {
				if root2Added {
					continue
				}
				root2Added = true
			}
			req := makeExecReq("pool-8c", "inc-8c", w.RootID, w.RootID, w.ID, w.ID,
				int64(w.Cores)*1000, 1024, nil, contract.WorkClassTest, contract.PriorityNormal, false)
			batchCands = append(batchCands, contract.AdmissionCandidate{
				Request:          req,
				WaitingSinceBoot: time.Duration(w.ArrivalOrder) * time.Second,
				EnqueuedSeq:      uint64(w.ArrivalOrder + 1),
			})
			byInv[w.ID] = idx
		}
		picked, pErr := arb.SelectFittingBatch(poolSnap, batchCands, pol, time.Duration(nowSec+10)*time.Second, nil)
		if pErr != nil {
			t.Fatalf("8-core trace SelectFittingBatch at t=%d: %v", nowSec, pErr)
		}
		if len(picked.Selected) == 0 {
			return
		}
		removed := make(map[string]bool)
		for _, s := range picked.Selected {
			id := s.Candidate.Request.Key.InvocationID
			j := waiting[byInv[id]]
			removed[id] = true
			if j.ID == "large-8c" {
				largeStart = nowSec
			}
			running = append(running, activeJob{job: j, endSec: nowSec + j.DurationSeconds})
		}
		var nextWait []contract.SyntheticJob
		for _, w := range waiting {
			if !removed[w.ID] {
				nextWait = append(nextWait, w)
			}
		}
		waiting = nextWait
	}
	admitNow()
	for len(running) > 0 {
		nextEnd := running[0].endSec
		for _, r := range running[1:] {
			if r.endSec < nextEnd {
				nextEnd = r.endSec
			}
		}
		used := 0
		for _, r := range running {
			used += r.job.Cores
		}
		idleCoreSec += (trace.TotalCores - used) * (nextEnd - nowSec)
		nowSec = nextEnd
		var still []activeJob
		for _, r := range running {
			if r.endSec > nowSec {
				still = append(still, r)
			}
		}
		running = still
		admitNow()
	}
	wantFitNow := trace.Expected[1] // use_available_capacity_now: 55s / 75s / 20
	if largeStart != wantFitNow.LargeJobStartS || nowSec != wantFitNow.BatchEndS || idleCoreSec != wantFitNow.IdleCoreSeconds {
		t.Fatalf("8-core trace via SelectFittingBatch got (%ds, %ds, %d idle), want (%ds, %ds, %d idle)",
			largeStart, nowSec, idleCoreSec, wantFitNow.LargeJobStartS, wantFitNow.BatchEndS, wantFitNow.IdleCoreSeconds)
	}

	// 2d. Revision 5 §5:286 worked contention example: 64 cores, 128 GiB.
	// Stage 1: A holds 62x(1c,1g), 2 cores/66GiB free; B arrives with 2 compute-blocked planning steps -> B gets both over A's optional refills!
	pool64 := contract.PoolCapacitySnapshot{
		PoolID: "pool-64", PoolIncarnation: "inc-64", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 64000, MemoryMiB: 131072},
		Used:     contract.ResourceVector{CPUMilli: 62000, MemoryMiB: 63488},
		Free:     contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 67584},
	}
	stage1Cands := []contract.AdmissionCandidate{
		{
			Request:         makeExecReq("pool-64", "inc-64", "root-a", "swarm-a", "a-refill-1", "inv-a-r1", 1000, 1024, nil, contract.WorkClassTest, contract.PriorityNormal, false),
			RootCPUUsedFrac: 62.0 / 64.0, RootMemUsedFrac: 62.0 / 128.0, WaitingSinceBoot: 1 * time.Second, EnqueuedSeq: 1,
		},
		{
			Request:         makeExecReq("pool-64", "inc-64", "root-a", "swarm-a", "a-refill-2", "inv-a-r2", 1000, 1024, nil, contract.WorkClassTest, contract.PriorityNormal, false),
			RootCPUUsedFrac: 62.0 / 64.0, RootMemUsedFrac: 62.0 / 128.0, WaitingSinceBoot: 1 * time.Second, EnqueuedSeq: 2,
		},
		{
			Request:             makeExecReq("pool-64", "inc-64", "root-b", "swarm-b", "b-plan-1", "inv-b-p1", 1000, 1024, nil, contract.WorkClassTest, contract.PriorityNormal, true),
			SwarmBlockedCompute: true, WaitingSinceBoot: 5 * time.Second, EnqueuedSeq: 3,
		},
		{
			Request:             makeExecReq("pool-64", "inc-64", "root-b", "swarm-b", "b-plan-2", "inv-b-p2", 1000, 1024, nil, contract.WorkClassTest, contract.PriorityNormal, true),
			SwarmBlockedCompute: true, WaitingSinceBoot: 5 * time.Second, EnqueuedSeq: 4,
		},
	}
	s1, err := arb.SelectFittingBatch(pool64, stage1Cands, pol, 10*time.Second, nil)
	if err != nil {
		t.Fatalf("§5:286 stage 1: %v", err)
	}
	if len(s1.Selected) != 2 || s1.Selected[0].RootSwarmID != "root-b" || s1.Selected[1].RootSwarmID != "root-b" {
		t.Fatalf("§5:286 stage 1: expected B's 2 planning steps to beat A's refills, got %+v", s1.Selected)
	}

	// Stage 2: After releases, 16 cores & 80 GiB free (A holds 48c/48g). B has 8x(2c,8g) high-priority execution steps -> B gets all 8 (16c/64g), leaving 16 GiB unreserved!
	pool64Stage2 := contract.PoolCapacitySnapshot{
		PoolID: "pool-64", PoolIncarnation: "inc-64", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 64000, MemoryMiB: 131072},
		Used:     contract.ResourceVector{CPUMilli: 48000, MemoryMiB: 49152},
		Free:     contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 81920},
	}
	var stage2Cands []contract.AdmissionCandidate
	for i := 0; i < 8; i++ {
		stage2Cands = append(stage2Cands, contract.AdmissionCandidate{
			Request:         makeExecReq("pool-64", "inc-64", "root-a", "swarm-a", fmt.Sprintf("a-opt-%d", i), fmt.Sprintf("inv-a-o%d", i), 1000, 1024, nil, contract.WorkClassTest, contract.PriorityNormal, false),
			RootCPUUsedFrac: 48.0 / 64.0, RootMemUsedFrac: 48.0 / 128.0, WaitingSinceBoot: 10 * time.Second, EnqueuedSeq: uint64(i + 1),
		})
		stage2Cands = append(stage2Cands, contract.AdmissionCandidate{
			Request:         makeExecReq("pool-64", "inc-64", "root-b", "swarm-b", fmt.Sprintf("b-exec-%d", i), fmt.Sprintf("inv-b-e%d", i), 2000, 8192, nil, contract.WorkClassTest, contract.PriorityHigh, false),
			RootCPUUsedFrac: 0.0, RootMemUsedFrac: 0.0, WaitingSinceBoot: 12 * time.Second, EnqueuedSeq: uint64(100 + i),
		})
	}
	s2, err := arb.SelectFittingBatch(pool64Stage2, stage2Cands, pol, 20*time.Second, nil)
	if err != nil {
		t.Fatalf("§5:286 stage 2: %v", err)
	}
	bCount := 0
	for _, picked := range s2.Selected {
		if picked.RootSwarmID == "root-b" {
			bCount++
		}
	}
	if bCount != 8 || s2.RemainingFree.MemoryMiB != 16384 {
		t.Fatalf("§5:286 stage 2: expected B to claim all 8 (2c/8g) steps leaving 16384 MiB unreserved, got bCount=%d remFree=%+v", bCount, s2.RemainingFree)
	}
}

// 3. Stalled incumbent vs optional refill:
//   - Compute-blocked swarm (even with an active unrelated job!) beats incumbent's optional refill.
//   - Stalled incumbent making no verified progress does NOT get extra optional parallelism
//     and ranks behind healthy parallel work.
func TestStalledIncumbentVsOptionalRefill(t *testing.T) {
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	pool := contract.PoolCapacitySnapshot{
		PoolID: "pool-1", PoolIncarnation: "inc-1", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
		Used:     contract.ResourceVector{CPUMilli: 14000, MemoryMiB: 28672},
		Free:     contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
	}

	// Incumbent A has optional refill; Swarm B has an active unrelated job (RootCPUUsedFrac=0.125)
	// AND a compute-blocked critical path; Swarm C has a healthy optional task.
	incumbentRefill := contract.AdmissionCandidate{
		Request:             makeExecReq("pool-1", "inc-1", "root-a", "swarm-a", "opt-refill", "inv-a", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityHigh, false),
		SwarmBlockedCompute: false,
		RootCPUUsedFrac:     0.75,
		RootMemUsedFrac:     0.75,
		WaitingSinceBoot:    10 * time.Second,
		EnqueuedSeq:         1,
	}
	blockedSwarmB := contract.AdmissionCandidate{
		Request:             makeExecReq("pool-1", "inc-1", "root-b", "swarm-b", "unblock-b", "inv-b", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityNormal, false),
		SwarmBlockedCompute: true,
		RootCPUUsedFrac:     0.125, // active unrelated job does NOT disqualify blocked path!
		RootMemUsedFrac:     0.125,
		WaitingSinceBoot:    25 * time.Second,
		EnqueuedSeq:         2,
	}
	healthyOptionalC := contract.AdmissionCandidate{
		Request:             makeExecReq("pool-1", "inc-1", "root-c", "swarm-c", "healthy-c", "inv-c", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityNormal, false),
		SwarmBlockedCompute: false,
		RootCPUUsedFrac:     0.75, // same usage as stalled A, lower base band than A!
		RootMemUsedFrac:     0.75,
		WaitingSinceBoot:    25 * time.Second,
		EnqueuedSeq:         3,
	}

	// Standard RankEligibleRequests: compute-blocked B MUST rank #1 ahead of incumbent A's high-priority optional refill.
	ranked := arb.RankEligibleRequests(pool, []contract.AdmissionCandidate{incumbentRefill, blockedSwarmB}, pol, 30*time.Second)
	if len(ranked) != 2 || ranked[0].Request.Key.InvocationID != "inv-b" {
		t.Fatalf("compute-blocked swarm B must beat incumbent optional refill, got %+v", ranked)
	}

	// Extended RankCandidatesDetailed with StalledNoProgress=true on root-a:
	// healthyOptionalC (tier 3) MUST beat stalled incumbent A's optional refill (tier 4), even though A has PriorityHigh!
	detailed, _, err := arb.RankCandidatesDetailed(pool, []contract.AdmissionCandidate{incumbentRefill, healthyOptionalC, blockedSwarmB}, pol, 30*time.Second, &ArbitrationOptions{
		RootStates: map[string]RootProgressState{
			"root-a": {StalledNoProgress: true},
		},
	})
	if err != nil {
		t.Fatalf("RankCandidatesDetailed: %v", err)
	}
	if len(detailed) != 3 ||
		detailed[0].Candidate.Request.Key.InvocationID != "inv-b" ||
		detailed[1].Candidate.Request.Key.InvocationID != "inv-c" ||
		detailed[2].Candidate.Request.Key.InvocationID != "inv-a" ||
		!detailed[2].StalledIncumbent {
		t.Fatalf("unexpected order for blocked vs healthy vs stalled incumbent: %+v", detailed)
	}

	// PlanWorkforce with StalledNoProgress=true on optional ready tasks: NEVER add parallelism solely because stuck.
	fx := loadFixtures(t)
	stalledSnap := fx.FivePlusSixty.Cases[0].Snapshot.Clone()
	for i := range stalledSnap.Frontier.ReadyTasks {
		stalledSnap.Frontier.ReadyTasks[i].DependencyUnlocking = false
	}
	evalStalled, err := arb.EvaluateWorkforce(stalledSnap, pol, &PlanOptions{StalledNoProgress: true})
	if err != nil {
		t.Fatalf("EvaluateWorkforce stalled: %v", err)
	}
	if evalStalled.Mode != "keep_stalled" || len(evalStalled.Plan.Actions) != 0 || evalStalled.Plan.TargetActive != 5 {
		t.Fatalf("stalled incumbent must not expand optional parallelism: mode=%q target=%d actions=%d", evalStalled.Mode, evalStalled.Plan.TargetActive, len(evalStalled.Plan.Actions))
	}
}

// 4. Pins and witnesses:
// - Never override strict model pin (placement.ShouldUseStrictPin + Quota.PinnedMembers).
// - Never assign task author as its own reviewer.
// - Never convert independent verifier into task implementer.
// - Enforce cross-family witness selection (placement.CrossFamilyOpposite).
// - Never lower witness quorum or merge independent witnesses.
func TestPinsAndWitnessIndependence(t *testing.T) {
	fx := loadFixtures(t)
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	snap := fx.FivePlusSixty.Cases[1].Snapshot.Clone()
	snap.Frontier.ReadyTasks = snap.Frontier.ReadyTasks[:3] // work_item_01, work_item_02, work_item_03
	snap.Frontier.ReadyTasks[0].CostTier = "trivial"
	snap.Frontier.ReadyTasks[1].CostTier = "complex"
	snap.Frontier.ReadyTasks[2].CostTier = "standard"
	snap.Frontier.EligibleReviews = snap.Frontier.EligibleReviews[:2] // rev_01 (author worker-01), rev_02 (author worker-02)
	snap.Quota.PinnedMembers = []string{"worker-pinned"}

	opts := &PlanOptions{
		RequireStrictCrossFamily: true,
		ReviewAuthorFamilies: map[string]string{
			"worker-01": "google",
			"worker-02": "anthropic",
		},
		TaskMeta: map[string]TaskMetadata{
			"work_item_02": {RequiredModel: "gemini-pro-next"},
		},
		Members: []MemberCandidate{
			// Strictly pinned worker on claude-opus: MUST be skipped for work_item_02 requiring gemini-pro-next!
			{Name: "worker-pinned", Role: contract.RoleWorker, State: MemberStateIdle, ModelRequested: "claude-opus-4-6", StrictModelPin: true, CostTier: "complex"},
			// Idle trivial worker: MUST match work_item_01 (trivial) before expensive workers!
			{Name: "worker-cheap-idle", Role: contract.RoleWorker, State: MemberStateIdle, ModelRequested: "auto:trivial", IsAuto: true, CostTier: "trivial"},
			// Parked complex worker matching gemini-pro-next: MUST be woken for work_item_02!
			{Name: "worker-pro-parked", Role: contract.RoleWorker, State: MemberStateParked, ModelRequested: "gemini-pro-next", AllowSpillover: true, CostTier: "complex"},
			// Idle verifier who is actually the author of rev_01 (worker-01): MUST be rejected for rev_01!
			{Name: "worker-01", Role: contract.RoleVerifier, State: MemberStateIdle, ModelFamily: "anthropic"},
			// Idle verifier with SAME family as worker-01 (google): MUST be rejected for rev_01 under strict cross-family, but eligible for rev_02 (author anthropic)!
			{Name: "verifier-google-idle", Role: contract.RoleVerifier, State: MemberStateIdle, ModelFamily: "google"},
			// Parked verifier with OPPOSITE family (anthropic): MUST be woken for rev_01 (author google)!
			{Name: "verifier-anth-parked", Role: contract.RoleVerifier, State: MemberStateParked, ModelFamily: "anthropic"},
			// Extra idle verifier (alphabetically after verifier-google-idle): MUST NEVER be converted to implementer for work_item_03!
			{Name: "verifier-z-spare-idle", Role: contract.RoleVerifier, State: MemberStateIdle, ModelFamily: "google"},
		},
	}

	eval, err := arb.EvaluateWorkforce(snap, pol, opts)
	if err != nil {
		t.Fatalf("EvaluateWorkforce pins/witnesses: %v", err)
	}
	// Verify worker-pinned was protected and skipped.
	if !containsStr(eval.SkippedPinnedMembers, "worker-pinned") {
		t.Fatalf("expected worker-pinned in SkippedPinnedMembers, got %+v", eval.SkippedPinnedMembers)
	}
	// Verify worker-01 was blocked from reviewing own task.
	if !containsStr(eval.SkippedAuthorReviewers, "worker-01") {
		t.Fatalf("expected worker-01 in SkippedAuthorReviewers, got %+v", eval.SkippedAuthorReviewers)
	}
	// Verify verifier-z-spare-idle was NEVER converted to a worker implementer for work_item_03!
	if containsStr(eval.Plan.ReuseIdleMembers, "verifier-z-spare-idle") {
		t.Fatalf("verifier-z-spare-idle must never be converted to implementer: %+v", eval.Plan.ReuseIdleMembers)
	}
	// Verify cross-family verifiers were chosen: verifier-google-idle reused for rev_02, verifier-anth-parked woken for rev_01!
	if !containsStr(eval.Plan.ReuseIdleMembers, "verifier-google-idle") || !containsStr(eval.Plan.WakeParkedMembers, "verifier-anth-parked") {
		t.Fatalf("expected cross-family verifier reuse/wake, got reuse=%+v wake=%+v", eval.Plan.ReuseIdleMembers, eval.Plan.WakeParkedMembers)
	}
	// Verify worker-cheap-idle reused, worker-pro-parked woken, and worker-pinned is NOT used for work_item_02.
	if !containsStr(eval.Plan.ReuseIdleMembers, "worker-cheap-idle") || !containsStr(eval.Plan.WakeParkedMembers, "worker-pro-parked") {
		t.Fatalf("expected wake-before-spawn worker reuse/wake, got reuse=%+v wake=%+v", eval.Plan.ReuseIdleMembers, eval.Plan.WakeParkedMembers)
	}
	// Notice: work_item_03 has no ModelRequested constraint, so worker-pinned CAN run work_item_03 without overriding its pin (no model change!).
	// Add a 4th worker task (work_item_04) if we want to also verify 1 worker spawned instead of converting verifier-z-spare-idle!
	if eval.Plan.SpawnMissingReviewers != 0 {
		t.Fatalf("all 2 reviews covered by eligible cross-family verifiers, want 0 reviewer spawns, got %d", eval.Plan.SpawnMissingReviewers)
	}

	// Prove explicitly:
	// (a) When 4 tasks are ALL "standard" and a qualifying worker exists, the trivial idle worker
	//     (worker-cheap-idle) is NOT assigned to a standard task (preserving placement cost-tier guard),
	//     and spare idle verifier verifier-z-spare-idle is NEVER converted into an implementer.
	snap4Std := snap.Clone()
	snap4Std.Frontier.ReadyTasks = append([]contract.ReadyTaskView(nil), fx.FivePlusSixty.Cases[1].Snapshot.Frontier.ReadyTasks[:4]...)
	eval4Std, err := arb.EvaluateWorkforce(snap4Std, pol, opts)
	if err != nil {
		t.Fatalf("EvaluateWorkforce 4-standard cost-tier guard: %v", err)
	}
	if containsStr(eval4Std.Plan.ReuseIdleMembers, "worker-cheap-idle") {
		t.Fatalf("trivial worker-cheap-idle must not take standard task when qualifying workers exist: %+v", eval4Std.Plan.ReuseIdleMembers)
	}
	if containsStr(eval4Std.Plan.ReuseIdleMembers, "verifier-z-spare-idle") || eval4Std.Plan.SpawnMissingWorkers != 2 {
		t.Fatalf("must spawn 2 workers rather than convert spare verifier or misuse trivial worker: spawnW=%d reuse=%+v",
			eval4Std.Plan.SpawnMissingWorkers, eval4Std.Plan.ReuseIdleMembers)
	}

	// (b) When work_item_01 is trivial + 3 non-trivial tasks exist with 3 matching workers + 1 spare idle verifier,
	//     we reuse/wake all 3 workers, spawn 1 missing worker, and NEVER convert verifier-z-spare-idle!
	snap4Mixed := snap4Std.Clone()
	snap4Mixed.Frontier.ReadyTasks[0].CostTier = "trivial"
	snap4Mixed.Frontier.ReadyTasks[1].CostTier = "complex"
	eval4Mixed, err := arb.EvaluateWorkforce(snap4Mixed, pol, opts)
	if err != nil {
		t.Fatalf("EvaluateWorkforce 4-mixed verifier guard: %v", err)
	}
	if containsStr(eval4Mixed.Plan.ReuseIdleMembers, "verifier-z-spare-idle") || eval4Mixed.Plan.SpawnMissingWorkers != 1 {
		t.Fatalf("must spawn 1 worker rather than convert spare verifier: spawnW=%d reuse=%+v",
			eval4Mixed.Plan.SpawnMissingWorkers, eval4Mixed.Plan.ReuseIdleMembers)
	}
}

// 5. Child abuse (anti-monopoly):
// - Spawning 8 child swarms under root-a cannot dilute root-a's CPU/RAM usage fraction.
// - Spawning 8 compute-blocked children under root-a cannot starve root-b's 1 blocked step.
// - Children cannot self-inflate priority above root's AuthorizedMaxPriority ceiling.
// - Negative or future WaitingSinceBoot cannot forge infinite wait aging.
func TestChildAbuseAntiMonopoly(t *testing.T) {
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	pool := contract.PoolCapacitySnapshot{
		PoolID: "pool-anti", PoolIncarnation: "inc-anti", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
		Free:     contract.ResourceVector{CPUMilli: 4000, MemoryMiB: 8192}, // fits 4 x 1c/2g slots
	}

	// 5a. Tree-splitting usage dilution + multi-slot batch fairness.
	var cands []contract.AdmissionCandidate
	for i := 0; i < 8; i++ {
		frac := 0.01 // child lies/under-reports its own tiny fraction
		if i == 0 {
			frac = 0.50 // root-a actually uses 50% of the pool
		}
		cands = append(cands, contract.AdmissionCandidate{
			Request: makeExecReq("pool-anti", "inc-anti", "root-a", fmt.Sprintf("child-a-%d", i),
				fmt.Sprintf("t-a-%d", i), fmt.Sprintf("inv-a-%d", i),
				1000, 2048, nil, contract.WorkClassTest, contract.PriorityNormal, false),
			RootCPUUsedFrac:  frac,
			RootMemUsedFrac:  frac,
			WaitingSinceBoot: 10 * time.Second,
			EnqueuedSeq:      uint64(i + 1),
		})
	}
	for i := 0; i < 2; i++ {
		cands = append(cands, contract.AdmissionCandidate{
			Request: makeExecReq("pool-anti", "inc-anti", "root-b", "swarm-b",
				fmt.Sprintf("t-b-%d", i), fmt.Sprintf("inv-b-%d", i),
				1000, 2048, nil, contract.WorkClassTest, contract.PriorityNormal, false),
			RootCPUUsedFrac:  0.0,
			RootMemUsedFrac:  0.0,
			WaitingSinceBoot: 15 * time.Second, // newer than root-a!
			EnqueuedSeq:      uint64(100 + i),
		})
	}
	sel, err := arb.SelectFittingBatch(pool, cands, pol, 20*time.Second, nil)
	if err != nil {
		t.Fatalf("SelectFittingBatch child dilution: %v", err)
	}
	if len(sel.Selected) != 4 {
		t.Fatalf("expected 4 fitting slots selected, got %d", len(sel.Selected))
	}
	// BOTH root-b tasks MUST be selected FIRST (root-b starts at 0.0 -> 0.0625, strictly < root-a's grouped 0.50!).
	if sel.Selected[0].RootSwarmID != "root-b" || sel.Selected[1].RootSwarmID != "root-b" {
		t.Fatalf("root-b must win first 2 slots over root-a's 8 diluted children, got [%s, %s, %s, %s]",
			sel.Selected[0].RootSwarmID, sel.Selected[1].RootSwarmID, sel.Selected[2].RootSwarmID, sel.Selected[3].RootSwarmID)
	}

	// 5b. Blocked-child flood + priority inflation + wait-time forgery.
	var floodCands []contract.AdmissionCandidate
	for i := 0; i < 6; i++ {
		floodCands = append(floodCands, contract.AdmissionCandidate{
			Request: makeExecReq("pool-anti", "inc-anti", "root-a", fmt.Sprintf("child-a-%d", i),
				fmt.Sprintf("tb-a-%d", i), fmt.Sprintf("invb-a-%d", i),
				1000, 2048, nil, contract.WorkClassTest, contract.PriorityUrgent, false), // tries to self-inflate to urgent!
			SwarmBlockedCompute: true,
			WaitingSinceBoot:    -10 * time.Hour, // tries to forge negative ancient wait!
			EnqueuedSeq:         uint64(i + 1),
		})
	}
	floodCands = append(floodCands, contract.AdmissionCandidate{
		Request: makeExecReq("pool-anti", "inc-anti", "root-b", "swarm-b",
			"tb-b-1", "invb-b-1", 1000, 2048, nil, contract.WorkClassTest, contract.PriorityHigh, false),
		SwarmBlockedCompute: true,
		WaitingSinceBoot:    5 * time.Second,
		EnqueuedSeq:         99,
	})
	floodSel, err := arb.SelectFittingBatch(pool, floodCands, pol, 40*time.Second, &ArbitrationOptions{
		RootStates: map[string]RootProgressState{
			"root-a": {AuthorizedMaxPriority: contract.PriorityNormal}, // clamp child inflation!
			"root-b": {AuthorizedMaxPriority: contract.PriorityHigh},
		},
	})
	if err != nil {
		t.Fatalf("SelectFittingBatch blocked flood: %v", err)
	}
	// root-b (High aged to Critical after 35s wait) MUST beat ALL 6 of root-a's clamped, wait-forged children!
	if floodSel.Selected[0].RootSwarmID != "root-b" {
		t.Fatalf("root-b must win #1 against priority-inflated wait-forged root-a children, got %+v", floodSel.Selected[0])
	}
	if !floodSel.Selected[1].PriorityClamped || floodSel.Selected[1].RunnableWait != 0 {
		t.Fatalf("root-a child must be priority-clamped and have forged negative wait zeroed, got %+v", floodSel.Selected[1])
	}
}

// 6. Voluntary yield:
// - Yields optional refill when another swarm is compute-blocked without lowering long-term TargetActive.
// - Never pairs ActionYield with ActionExpand on workers-main.
// - Never forces interruption when no safe yield boundary exists.
// - Yields optional workers while still running independent reviews on disjoint reviewers-main.
func TestVoluntaryYieldSemantics(t *testing.T) {
	fx := loadFixtures(t)
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	// 6a. Incumbent has 5 active + 10 optional non-dep-unlocking ready tasks; another swarm is compute-blocked -> voluntary Yield!
	snap := fx.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.Workforce.Desired = 15
	snap.Frontier.ReadyTasks = snap.Frontier.ReadyTasks[:10]
	for i := range snap.Frontier.ReadyTasks {
		snap.Frontier.ReadyTasks[i].DependencyUnlocking = false
	}
	snap.Pool.Contention = contract.DemandPressureSummary{
		WaitingSwarmCount:  1,
		BlockedSwarmCount:  1,
		OldestEligibleWait: 20 * time.Second,
		HighestWaitingBand: contract.PriorityNormal,
	}

	eval, err := arb.EvaluateWorkforce(snap, pol, nil)
	if err != nil {
		t.Fatalf("EvaluateWorkforce yield: %v", err)
	}
	if eval.Mode != "yield" {
		t.Fatalf("mode=%q want yield", eval.Mode)
	}
	// Long-term target preserved (15), NOT contracted!
	if eval.Plan.TargetActive != 15 || eval.Plan.DrainExcessCount != 0 {
		t.Fatalf("voluntary yield must preserve long-term target (15) and not force-drain, got target=%d drain=%d", eval.Plan.TargetActive, eval.Plan.DrainExcessCount)
	}
	if len(eval.Plan.Actions) != 1 || eval.Plan.Actions[0].Kind != contract.ActionYield {
		t.Fatalf("expected single ActionYield, got %+v", eval.Plan.Actions)
	}
	if err := contract.ValidateActionCompatibility(eval.Plan.Actions); err != nil {
		t.Fatalf("yield action compatibility failed: %v", err)
	}

	// 6b. No ready tasks and NO SafeYieldPoint on running leases -> must NOT force-stop running jobs!
	noSafeSnap := snap.Clone()
	noSafeSnap.Workforce.Desired = 5
	noSafeSnap.Frontier.ReadyTasks = nil
	for i := range noSafeSnap.Frontier.ActiveLeases {
		noSafeSnap.Frontier.ActiveLeases[i].SafeYieldPoint = false
	}
	evalNoSafe, err := arb.EvaluateWorkforce(noSafeSnap, pol, nil)
	if err != nil {
		t.Fatalf("EvaluateWorkforce no safe yield: %v", err)
	}
	if evalNoSafe.Mode == "yield" || evalNoSafe.Mode == "contract" {
		t.Fatalf("must not force-yield/preempt running jobs lacking SafeYieldPoint, got mode=%q", evalNoSafe.Mode)
	}

	// 6c. Running lease reaches SafeYieldPoint -> voluntary yield at safe boundary!
	safeLeaseSnap := noSafeSnap.Clone()
	safeLeaseSnap.Frontier.ActiveLeases[0].SafeYieldPoint = true
	evalSafe, err := arb.EvaluateWorkforce(safeLeaseSnap, pol, nil)
	if err != nil {
		t.Fatalf("EvaluateWorkforce safe yield lease: %v", err)
	}
	if evalSafe.Mode != "yield" || !containsStr(evalSafe.YieldedMembers, "worker-01") {
		t.Fatalf("expected safe-boundary yield on worker-01, got mode=%q yielded=%+v", evalSafe.Mode, evalSafe.YieldedMembers)
	}

	// 6d. Optional workers + eligible independent reviews while peer is blocked -> yield workers-main AND start reviewers-main compatibly!
	mixedSnap := fx.FivePlusSixty.Cases[1].Snapshot.Clone()
	for i := range mixedSnap.Frontier.ReadyTasks {
		mixedSnap.Frontier.ReadyTasks[i].DependencyUnlocking = false
	}
	mixedSnap.Pool.Contention.BlockedSwarmCount = 1
	evalMixed, err := arb.EvaluateWorkforce(mixedSnap, pol, nil)
	if err != nil {
		t.Fatalf("EvaluateWorkforce mixed yield+review: %v", err)
	}
	if evalMixed.Plan.SpawnMissingWorkers != 0 || evalMixed.Plan.SpawnMissingReviewers != 6 {
		t.Fatalf("expected 0 worker spawns (yielded) + 6 independent reviews, got W=%d R=%d",
			evalMixed.Plan.SpawnMissingWorkers, evalMixed.Plan.SpawnMissingReviewers)
	}
	if err := contract.ValidateActionCompatibility(evalMixed.Plan.Actions); err != nil {
		t.Fatalf("mixed yield + review actions must be compatible: %v", err)
	}
}

// 7. Eligible wait aging:
// - Continuously waiting runnable low-priority request promotes +1 band per 30s up to Urgent and beats fresh High.
// - Input-blocked request NEVER ages and is excluded from compute admission.
// - Equal max-promoted band breaks ties oldest-eligible-first.
// - Wait history floor preserves legitimate wait age across retries.
func TestEligibleWaitAgingAndInputBlockedExclusion(t *testing.T) {
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy() // 30s per band, MaxPromotedBand=urgent

	pool := contract.PoolCapacitySnapshot{
		PoolID: "pool-age", PoolIncarnation: "inc-age", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
		Used:     contract.ResourceVector{CPUMilli: 6000, MemoryMiB: 12288},
		Free:     contract.ResourceVector{CPUMilli: 2000, MemoryMiB: 4096},
	}

	lowAged := contract.AdmissionCandidate{
		Request:          makeExecReq("pool-age", "inc-age", "root-low", "s-low", "t-low", "inv-low", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityLow, true),
		WaitingSinceBoot: 10 * time.Second, // waited 130s -> 4 steps -> PriorityUrgent!
		EnqueuedSeq:      2,
	}
	lowAgedOlder := contract.AdmissionCandidate{
		Request:          makeExecReq("pool-age", "inc-age", "root-older", "s-older", "t-older", "inv-older", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityLow, true),
		WaitingSinceBoot: 5 * time.Second, // waited 135s -> PriorityUrgent AND older!
		EnqueuedSeq:      3,
	}
	freshHigh := contract.AdmissionCandidate{
		Request:          makeExecReq("pool-age", "inc-age", "root-high", "s-high", "t-high", "inv-high", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityHigh, true),
		WaitingSinceBoot: 135 * time.Second, // waited 5s -> stays High
		EnqueuedSeq:      1,
	}
	inputBlocked := contract.AdmissionCandidate{
		Request:             makeExecReq("pool-age", "inc-age", "root-in", "s-in", "t-in", "inv-in", 2000, 2048, nil, contract.WorkClassTest, contract.PriorityUrgent, true),
		SwarmBlockedCompute: true,
		InputBlocked:        true, // MUST NEVER consume slot or age!
		WaitingSinceBoot:    1 * time.Second,
		EnqueuedSeq:         0,
	}

	detailed, unfit, err := arb.RankCandidatesDetailed(pool, []contract.AdmissionCandidate{freshHigh, inputBlocked, lowAged, lowAgedOlder}, pol, 140*time.Second, nil)
	if err != nil {
		t.Fatalf("RankCandidatesDetailed aging: %v", err)
	}
	if len(unfit) != 1 || unfit[0].Candidate.Request.Key.InvocationID != "inv-in" || unfit[0].Reason != contract.ReasonWaitingInput || unfit[0].RunnableWait != 0 {
		t.Fatalf("input-blocked candidate must be excluded with waiting_input and 0 wait, got %+v", unfit)
	}
	if len(detailed) != 3 {
		t.Fatalf("expected 3 runnable candidates, got %d", len(detailed))
	}
	if detailed[0].Candidate.Request.Key.InvocationID != "inv-older" || detailed[0].EffectiveBand != contract.PriorityUrgent {
		t.Fatalf("expected oldest aged Urgent (inv-older) first, got %+v", detailed[0])
	}
	if detailed[1].Candidate.Request.Key.InvocationID != "inv-low" || detailed[1].EffectiveBand != contract.PriorityUrgent {
		t.Fatalf("expected second aged Urgent (inv-low) second, got %+v", detailed[1])
	}
	if detailed[2].Candidate.Request.Key.InvocationID != "inv-high" || detailed[2].EffectiveBand != contract.PriorityHigh {
		t.Fatalf("expected fresh High third, got %+v", detailed[2])
	}

	// Reissued request with WaitHistoryFloorBoot preserves legitimate wait age!
	floor := 10 * time.Second
	reissued := lowAged
	reissued.WaitingSinceBoot = 139 * time.Second // reset by retry
	detFloor, _, err := arb.RankCandidatesDetailed(pool, []contract.AdmissionCandidate{freshHigh, reissued}, pol, 140*time.Second, &ArbitrationOptions{
		RootStates: map[string]RootProgressState{
			"root-low": {WaitHistoryFloorBoot: &floor},
		},
	})
	if err != nil {
		t.Fatalf("RankCandidatesDetailed wait floor: %v", err)
	}
	if detFloor[0].Candidate.Request.Key.InvocationID != "inv-low" || detFloor[0].EffectiveBand != contract.PriorityUrgent {
		t.Fatalf("wait history floor must preserve aging across legitimate retry, got %+v", detFloor[0])
	}
}

// 8. Wake before spawn + Pending starts + Contraction cancelling pending starts before draining running.
func TestWakeBeforeSpawnAndPendingStarts(t *testing.T) {
	fx := loadFixtures(t)
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()

	// 8a. 5 active, 10 pending starts already issued (Desired=15), 15 ready tasks -> only 5 uncovered ready tasks!
	// 2 idle + 2 parked + 1 missing worker = 5 new (TargetActive = 5 + 10 + 5 = 20).
	snap := fx.FivePlusSixty.Cases[0].Snapshot.Clone()
	snap.Workforce.Desired = 15
	snap.Workforce.Active = 5
	snap.Workforce.Starting = 10
	snap.Frontier.PendingLaunches = 10
	snap.Workforce.AdditionalOpenings = 50
	snap.Workforce.MaxMemberSlots = 65
	snap.Frontier.ReadyTasks = snap.Frontier.ReadyTasks[:15]

	opts := &PlanOptions{
		Members: []MemberCandidate{
			{Name: "w-idle-1", Role: contract.RoleWorker, State: MemberStateIdle, CostTier: "standard"},
			{Name: "w-idle-2", Role: contract.RoleWorker, State: MemberStateIdle, CostTier: "standard"},
			{Name: "w-parked-1", Role: contract.RoleWorker, State: MemberStateParked, CostTier: "standard"},
			{Name: "w-parked-2", Role: contract.RoleWorker, State: MemberStateParked, CostTier: "standard"},
		},
	}
	eval, err := arb.EvaluateWorkforce(snap, pol, opts)
	if err != nil {
		t.Fatalf("EvaluateWorkforce pending+wake: %v", err)
	}
	if eval.PendingStartsAccounted != 10 {
		t.Fatalf("PendingStartsAccounted=%d want 10", eval.PendingStartsAccounted)
	}
	if eval.ReuseIdleCount != 2 || eval.WakeParkedCount != 2 || eval.Plan.SpawnMissingWorkers != 1 || eval.Plan.TargetActive != 20 {
		t.Fatalf("want reuse=2 wake=2 spawn=1 target=20, got reuse=%d wake=%d spawn=%d target=%d",
			eval.ReuseIdleCount, eval.WakeParkedCount, eval.Plan.SpawnMissingWorkers, eval.Plan.TargetActive)
	}
	// Phase order check: assign/wake (phase 4) MUST precede expand (phase 5).
	if len(eval.Plan.Actions) != 3 ||
		eval.Plan.Actions[0].Kind != contract.ActionAssignMember ||
		eval.Plan.Actions[1].Kind != contract.ActionWakeMember ||
		eval.Plan.Actions[2].Kind != contract.ActionExpand {
		t.Fatalf("expected [assign_member, wake_member, expand], got %+v", eval.Plan.Actions)
	}

	// 8b. Contraction with 50 active + 14 pending starts -> target 10 cancels 14 pending FIRST and drains 40 running!
	contractSnap := snap.Clone()
	contractSnap.Workforce.Active = 50
	contractSnap.Workforce.Starting = 14
	contractSnap.Frontier.PendingLaunches = 14
	contractSnap.Workforce.Desired = 10
	contractSnap.Workforce.AdditionalOpenings = 0
	contractSnap.Workforce.MaxMemberSlots = 64
	evalC, err := arb.EvaluateWorkforce(contractSnap, pol, nil)
	if err != nil {
		t.Fatalf("EvaluateWorkforce contract pending: %v", err)
	}
	if evalC.Mode != "contract" || evalC.Plan.TargetActive != 10 || evalC.CancelPendingCount != 14 || evalC.DrainRunningCount != 40 || evalC.Plan.DrainExcessCount != 40 {
		t.Fatalf("want contract target=10 cancelPending=14 drainRunning=40, got %+v", evalC)
	}
}

// 9. 64 -> 10 progressive reuse golden fixture (with stale DemandRev=1 rejection and no excess refills).
func TestSixtyFourToTenProgressiveReuseGolden(t *testing.T) {
	fx := loadFixtures(t)
	f := fx.SixtyFourToTen
	pol := contract.DefaultContentionPolicy()
	arb := NewArbitrator(Config{})

	ctrl, err := NewElasticController(f.PoolEnvelope, f.SlotProfile, pol, arb)
	if err != nil {
		t.Fatalf("NewElasticController: %v", err)
	}

	swarmBClaimed := 0
	for _, step := range f.Steps {
		availableNow := 0
		if step.Demand != nil {
			tr, err := ctrl.ApplyDemand(*step.Demand)
			if tr.Outcome.Status != step.ExpectedDemandStatus {
				t.Fatalf("step %s: demand status=%s want=%s (err=%v)", step.StepName, tr.Outcome.Status, step.ExpectedDemandStatus, err)
			}
			if tr.Outcome.Status == contract.DemandApplied && step.Demand.DesiredSlots == 64 {
				admitted, _, admErr := ctrl.AdmitAvailableForSwarm("swarm-a", "swarm-a", 64, false)
				if admErr != nil || admitted != 64 {
					t.Fatalf("step %s: admit 64 failed: admitted=%d err=%v", step.StepName, admitted, admErr)
				}
			}
		}
		if step.ReleasedCount > 0 {
			rel, err := ctrl.RecordRelease("swarm-a", step.ReleasedCount)
			if err != nil {
				t.Fatalf("step %s: RecordRelease: %v", step.StepName, err)
			}
			availableNow = rel.AvailablePoolSlots
			// Swarm A MUST NOT refill any of the released excess slots!
			refillA, _, err := ctrl.AdmitAvailableForSwarm("swarm-a", "swarm-a", availableNow, false)
			if err != nil || refillA != 0 {
				t.Fatalf("step %s: contracted swarm-a must not refill excess, got %d (err=%v)", step.StepName, refillA, err)
			}
			// Swarm B claims the exact released slots immediately!
			gotB, _, err := ctrl.AdmitAvailableForSwarm("swarm-b", "swarm-b", 64, false)
			if err != nil {
				t.Fatalf("step %s: swarm-b admit: %v", step.StepName, err)
			}
			swarmBClaimed += gotB
		}
		snap := ctrl.Snapshot()
		swA := snap.Swarms["swarm-a"]
		if swA.LiveActive != step.ExpectedLiveActive || swA.Draining != step.ExpectedDraining ||
			availableNow != step.ExpectedAvailablePool || swarmBClaimed != step.ExpectedSwarmBClaimed {
			t.Fatalf("step %s mismatch: got active=%d draining=%d avail=%d swarmB=%d, want active=%d draining=%d avail=%d swarmB=%d",
				step.StepName, swA.LiveActive, swA.Draining, availableNow, swarmBClaimed,
				step.ExpectedLiveActive, step.ExpectedDraining, step.ExpectedAvailablePool, step.ExpectedSwarmBClaimed)
		}
	}
}

// 10. Consolidation & Bounded Speculation guards.
func TestConsolidationAndBoundedSpeculation(t *testing.T) {
	fx := loadFixtures(t)
	arb := NewArbitrator(Config{})
	snap := fx.FivePlusSixty.Cases[1].Snapshot.Clone()

	// 10a. Consolidation rejects merging an active lease or independent witness.
	if _, err := arb.PlanConsolidation(snap, ConsolidationRequest{
		Merges: []contract.MergeSpec{{
			SourceTaskNames:          []string{"active_task_01", "work_item_01"},
			MergedTaskName:           "merged_bad",
			PreservesAllChecks:       true,
			PreservesProvenanceLinks: true,
		}},
	}); !errors.Is(err, contract.ErrActiveLeaseRewrite) {
		t.Fatalf("merging active lease must return ErrActiveLeaseRewrite, got %v", err)
	}
	if _, err := arb.PlanConsolidation(snap, ConsolidationRequest{
		Merges: []contract.MergeSpec{{
			SourceTaskNames:          []string{"reported_task_01", "work_item_01"},
			MergedTaskName:           "merged_witness_bad",
			PreservesAllChecks:       true,
			PreservesProvenanceLinks: true,
		}},
	}); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("merging independent witness must return ErrAuthorityDenied, got %v", err)
	}

	// 10b. Valid consolidation without changing TargetActive, retiring ONLY accounted unpinned idle workers.
	cons, err := arb.PlanConsolidation(snap, ConsolidationRequest{
		KeepTargetActive: true,
		Merges: []contract.MergeSpec{{
			SourceTaskNames:          []string{"work_item_01", "work_item_02"},
			MergedTaskName:           "work_merged_01",
			PreservesAllChecks:       true,
			PreservesProvenanceLinks: true,
		}},
		RetireCandidates: []MemberCandidate{
			{Name: "w-accounted-idle", Role: contract.RoleWorker, State: MemberStateIdle, StateAccounted: true},
			{Name: "w-unaccounted-idle", Role: contract.RoleWorker, State: MemberStateIdle, StateAccounted: false},
			{Name: "v-independent", Role: contract.RoleVerifier, State: MemberStateIdle, StateAccounted: true},
			{Name: "worker-01", Role: contract.RoleWorker, State: MemberStateActive, StateAccounted: true},
		},
	})
	if err != nil {
		t.Fatalf("PlanConsolidation valid: %v", err)
	}
	if cons.TargetActive != 5 || len(cons.RetiredMembers) != 1 || cons.RetiredMembers[0] != "w-accounted-idle" {
		t.Fatalf("unexpected consolidation result: %+v", cons)
	}
	if len(cons.SkippedMembers) != 3 {
		t.Fatalf("expected 3 skipped candidates (unaccounted, verifier, active), got %+v", cons.SkippedMembers)
	}

	// 10c. Bounded speculation: rejects duplicate external effects; allows valid bounded group; drains losers on winner.
	badSpec := contract.SpeculationSpec{
		GroupID: "spec-1", BudgetLimitUnits: 10, Hypothesis: "h1", EvidenceTarget: "test",
		StopRule: "first_pass", SafeCancellation: true, DuplicateExternalEffects: true,
	}
	if _, err := arb.PlanSpeculation(snap, SpeculationRequest{
		Spec: badSpec, EstimatedCostUnits: 4,
		Branches: []SpeculationBranch{
			{BranchID: "b1", TaskName: "t1", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{BranchID: "b2", TaskName: "t2", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		},
	}); err == nil {
		t.Fatal("duplicate external effects speculation must be rejected")
	}

	goodSpec := badSpec
	goodSpec.DuplicateExternalEffects = false
	allowPlan, err := arb.PlanSpeculation(snap, SpeculationRequest{
		Spec: goodSpec, EstimatedCostUnits: 6,
		Branches: []SpeculationBranch{
			{BranchID: "b1", TaskName: "t1", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{BranchID: "b2", TaskName: "t2", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		},
	})
	if err != nil || allowPlan.Ruling != "allow" || len(allowPlan.AdmittedBranches) != 2 {
		t.Fatalf("valid speculation should be allowed: %+v err=%v", allowPlan, err)
	}

	// Unknown disposition must deny speculation cleanly.
	unkPlan, err := arb.PlanSpeculation(snap, SpeculationRequest{
		Spec: goodSpec, EstimatedCostUnits: 6, HasUnknownDisposition: true,
		Branches: []SpeculationBranch{
			{BranchID: "b1", TaskName: "t1", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
			{BranchID: "b2", TaskName: "t2", Vector: contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 2048}},
		},
	})
	if err != nil || unkPlan.Ruling != "deny" || unkPlan.Reason != contract.ReasonMissingEvidence {
		t.Fatalf("unknown disposition must deny speculation with missing_evidence: %+v err=%v", unkPlan, err)
	}

	// Winner selected -> preserve winner evidence and drain losing branches.
	winPlan, err := arb.PlanSpeculation(snap, SpeculationRequest{
		Spec: goodSpec, WinnerBranchID: "b1",
		Branches: []SpeculationBranch{
			{BranchID: "b1", TaskName: "t1", Active: true},
			{BranchID: "b2", TaskName: "t2", Active: true},
			{BranchID: "b3", TaskName: "t3", Active: true},
		},
	})
	if err != nil || winPlan.Ruling != "drain_losers" || winPlan.PreserveEvidenceBranchID != "b1" || len(winPlan.DrainBranches) != 2 {
		t.Fatalf("winner must preserve b1 and drain 2 losers: %+v err=%v", winPlan, err)
	}
}

// 11. Visibility-boundary interruption tests (Model Guide):
// Test interruption on EACH side of the atomic visibility point (BeforeVisible
// vs AfterVisible) and verify recovery leaves ONE consistent state.
func TestVisibilityBoundaryInterruptionAndRecovery(t *testing.T) {
	fx := loadFixtures(t)
	f := fx.SixtyFourToTen
	pol := contract.DefaultContentionPolicy()
	arb := NewArbitrator(Config{})

	ctrl, err := NewElasticController(f.PoolEnvelope, f.SlotProfile, pol, arb)
	if err != nil {
		t.Fatalf("NewElasticController: %v", err)
	}
	errInjected := errors.New("injected interruption")

	// Side A: Interruption BEFORE state becomes visible on ApplyDemand(64).
	ctrl.SetCommitHooks(CommitHooks{
		BeforeVisible: func(op string) error { return errInjected },
	})
	dem64 := *f.Steps[0].Demand
	if _, err := ctrl.ApplyDemand(dem64); !errors.Is(err, errInjected) {
		t.Fatalf("expected injected BeforeVisible error, got %v", err)
	}
	// Visible state MUST be completely unchanged!
	snapBefore := ctrl.Snapshot()
	if snapBefore.PoolRev != 1 || len(snapBefore.Swarms) != 0 || snapBefore.AvailableSlots != 64 {
		t.Fatalf("BeforeVisible interruption leaked partial state: %+v", snapBefore)
	}
	// Retry after clearing fault -> succeeds cleanly with ONE consistent result.
	ctrl.SetCommitHooks(CommitHooks{})
	tr64, err := ctrl.ApplyDemand(dem64)
	if err != nil || tr64.Outcome.Status != contract.DemandApplied || tr64.Swarm.TargetSlots != 64 {
		t.Fatalf("retry after BeforeVisible interruption failed: %+v err=%v", tr64, err)
	}
	if _, _, err := ctrl.AdmitAvailableForSwarm("swarm-a", "swarm-a", 64, false); err != nil {
		t.Fatalf("admit 64: %v", err)
	}

	// Side B: Interruption AFTER state becomes visible (lost reply) on Contract 64 -> 10.
	ctrl.SetCommitHooks(CommitHooks{
		AfterVisible: func(op string) error { return errInjected },
	})
	dem10 := *f.Steps[1].Demand
	if _, err := ctrl.ApplyDemand(dem10); !errors.Is(err, errInjected) {
		t.Fatalf("expected injected AfterVisible error, got %v", err)
	}
	// State IS already visible (10 active, 54 draining).
	ctrl.SetCommitHooks(CommitHooks{})
	// Caller retries identical DemandSpec after lost reply -> MUST replay idempotently without double-draining!
	trReplay, err := ctrl.ApplyDemand(dem10)
	if err != nil || trReplay.Outcome.Status != contract.DemandIdempotentReplay {
		t.Fatalf("retry after AfterVisible lost reply must be idempotent_replay, got %+v err=%v", trReplay, err)
	}
	snapAfter := ctrl.Snapshot()
	swA := snapAfter.Swarms["swarm-a"]
	if swA.TargetSlots != 10 || swA.LiveActive != 10 || swA.Draining != 54 || snapAfter.AvailableSlots != 0 {
		t.Fatalf("AfterVisible recovery left inconsistent state: %+v", swA)
	}

	// Side B on CommitWorkforcePlan (lost reply after committing 60 pending starts -> idempotent replay returns same result, zero double starts).
	c1a := fx.FivePlusSixty.Cases[0]
	env65, _ := contract.DerivePoolEnvelope(c1a.Snapshot.Pool.PoolID, c1a.Snapshot.Pool.PoolIncarnation,
		c1a.Snapshot.Pool.Envelope, c1a.Snapshot.Pool.Envelope)
	ctrlPlan, err := NewElasticController(env65, f.SlotProfile, pol, arb)
	if err != nil {
		t.Fatalf("NewElasticController plan: %v", err)
	}
	_ = ctrlPlan.SeedSwarm(SwarmSlotState{
		SwarmID: c1a.Snapshot.SwarmID, RootSwarmID: c1a.Snapshot.RootSwarmID,
		WorkforceRev: c1a.Snapshot.WorkforceRev, DemandRev: c1a.Snapshot.DemandRev,
		TargetSlots: 5, LiveActive: 5,
	}, c1a.Snapshot.PoolRev)
	plan, err := arb.PlanWorkforce(c1a.Snapshot, pol)
	if err != nil {
		t.Fatalf("PlanWorkforce: %v", err)
	}
	ctrlPlan.SetCommitHooks(CommitHooks{AfterVisible: func(op string) error { return errInjected }})
	if _, err := ctrlPlan.CommitWorkforcePlan("dec-lost-reply", c1a.Snapshot, plan); !errors.Is(err, errInjected) {
		t.Fatalf("expected injected AfterVisible error, got %v", err)
	}
	ctrlPlan.SetCommitHooks(CommitHooks{})
	replayRes, err := ctrlPlan.CommitWorkforcePlan("dec-lost-reply", c1a.Snapshot, plan)
	if err != nil || !replayRes.IdempotentReplay || replayRes.Swarm.Starting != 60 || replayRes.NewPendingStarts != 60 {
		t.Fatalf("lost-reply CommitWorkforcePlan recovery failed: %+v err=%v", replayRes, err)
	}
	if ctrlPlan.Snapshot().Swarms[c1a.Snapshot.SwarmID].Starting != 60 {
		t.Fatalf("duplicate pending starts after lost-reply recovery: %+v", ctrlPlan.Snapshot())
	}
}

// 12. Concurrency safety under -race: 16 concurrent goroutines racing to commit
// the same 5+60 opening -> EXACTLY ONE succeeds and total new starts == 60.
func TestConcurrentCommitRaceSafety(t *testing.T) {
	fx := loadFixtures(t)
	c1a := fx.FivePlusSixty.Cases[0]
	pol := contract.DefaultContentionPolicy()
	arb := NewArbitrator(Config{})

	env65, _ := contract.DerivePoolEnvelope(c1a.Snapshot.Pool.PoolID, c1a.Snapshot.Pool.PoolIncarnation,
		c1a.Snapshot.Pool.Envelope, c1a.Snapshot.Pool.Envelope)
	ctrl, err := NewElasticController(env65, fx.SixtyFourToTen.SlotProfile, pol, arb)
	if err != nil {
		t.Fatalf("NewElasticController: %v", err)
	}
	_ = ctrl.SeedSwarm(SwarmSlotState{
		SwarmID: c1a.Snapshot.SwarmID, RootSwarmID: c1a.Snapshot.RootSwarmID,
		WorkforceRev: c1a.Snapshot.WorkforceRev, DemandRev: c1a.Snapshot.DemandRev,
		TargetSlots: 5, LiveActive: 5,
	}, c1a.Snapshot.PoolRev)

	plan, err := arb.PlanWorkforce(c1a.Snapshot, pol)
	if err != nil {
		t.Fatalf("PlanWorkforce: %v", err)
	}

	const racers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	stales := 0
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := ctrl.CommitWorkforcePlan(fmt.Sprintf("dec-race-%d", idx), c1a.Snapshot, plan)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else if errors.Is(err, contract.ErrStaleWorkforceRevision) || errors.Is(err, contract.ErrStaleDemandRevision) || errors.Is(err, contract.ErrStalePoolRevision) {
				stales++
			} else {
				t.Errorf("unexpected race error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if wins != 1 || stales != racers-1 {
		t.Fatalf("expected exactly 1 win and %d stale rejections, got wins=%d stales=%d", racers-1, wins, stales)
	}
	sw := ctrl.Snapshot().Swarms[c1a.Snapshot.SwarmID]
	if sw.LiveActive != 5 || sw.Starting != 60 {
		t.Fatalf("expected 5 active + 60 starting after race, got %+v", sw)
	}
}

// 13. Hot-path latency benchmark at 65 active/ready members (Revision 5 §8.6 target: p95 <= 5ms).
func BenchmarkPlanWorkforce65(b *testing.B) {
	fx, err := contract.LoadGoldenFixtures()
	if err != nil {
		b.Fatalf("LoadGoldenFixtures: %v", err)
	}
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()
	snap := fx.FivePlusSixty.Cases[0].Snapshot
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := arb.PlanWorkforce(snap, pol); err != nil {
			b.Fatalf("PlanWorkforce: %v", err)
		}
	}
}

func BenchmarkSelectFittingBatch64(b *testing.B) {
	arb := NewArbitrator(Config{})
	pol := contract.DefaultContentionPolicy()
	pool := contract.PoolCapacitySnapshot{
		PoolID: "pool-bench", PoolIncarnation: "inc-bench", OwnerEpoch: 1,
		Envelope: contract.ResourceVector{CPUMilli: 64000, MemoryMiB: 131072},
		Free:     contract.ResourceVector{CPUMilli: 64000, MemoryMiB: 131072},
	}
	cands := make([]contract.AdmissionCandidate, 64)
	for i := 0; i < 64; i++ {
		root := fmt.Sprintf("root-%d", i%4)
		cands[i] = contract.AdmissionCandidate{
			Request: makeExecReq("pool-bench", "inc-bench", root, fmt.Sprintf("%s-s%d", root, i),
				fmt.Sprintf("task-%d", i), fmt.Sprintf("inv-%d", i),
				1000, 2048, nil, contract.WorkClassTest, contract.PriorityNormal, i%8 == 0),
			SwarmBlockedCompute: i < 2,
			WaitingSinceBoot:    time.Duration(i) * time.Second,
			EnqueuedSeq:         uint64(i + 1),
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := arb.SelectFittingBatch(pool, cands, pol, 120*time.Second, nil); err != nil {
			b.Fatalf("SelectFittingBatch: %v", err)
		}
	}
}

func containsStr(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}

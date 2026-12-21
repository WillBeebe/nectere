package contract

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
)

// Compile-time guarantee that FakeClock directly satisfies pinned fabrica.Clock.
var _ fabrica.Clock = (*FakeClock)(nil)

func TestPoolEnvelopeAndVectorBounds(t *testing.T) {
	// Effective envelope must be min(operatorCaps, parentLimits).
	env, err := DerivePoolEnvelope(
		"pool-1", "inc-1",
		ResourceVector{CPUMilli: 16000, MemoryMiB: 65536, Accelerators: []AcceleratorReq{{Model: "gpu-a", Count: 4, MinVRAMMiB: 24576}}},
		ResourceVector{CPUMilli: 12000, MemoryMiB: 32768, Accelerators: []AcceleratorReq{{Model: "gpu-a", Count: 2, MinVRAMMiB: 16384}}},
	)
	if err != nil {
		t.Fatalf("DerivePoolEnvelope: %v", err)
	}
	if env.Effective.CPUMilli != 12000 || env.Effective.MemoryMiB != 32768 || len(env.Effective.Accelerators) != 1 || env.Effective.Accelerators[0].Count != 2 {
		t.Fatalf("unexpected effective envelope: %+v", env.Effective)
	}

	// Unbounded caps (0 CPU or 0 RAM) must be rejected.
	if _, err := DerivePoolEnvelope("pool-1", "inc-1", ResourceVector{CPUMilli: 0, MemoryMiB: 8192}, ResourceVector{CPUMilli: 8000, MemoryMiB: 8192}); !errors.Is(err, ErrUnboundedEnvelope) {
		t.Fatalf("expected ErrUnboundedEnvelope for zero CPU cap, got %v", err)
	}
	if _, err := DerivePoolEnvelope("pool-1", "inc-1", ResourceVector{CPUMilli: 8000, MemoryMiB: 8192}, ResourceVector{CPUMilli: 8000, MemoryMiB: 0}); !errors.Is(err, ErrUnboundedEnvelope) {
		t.Fatalf("expected ErrUnboundedEnvelope for zero parent memory limit, got %v", err)
	}

	// Overflow protection in ResourceVector.Add.
	if _, err := (ResourceVector{CPUMilli: math.MaxInt64, MemoryMiB: 100}).Add(ResourceVector{CPUMilli: 1, MemoryMiB: 0}); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected ErrOverflow, got %v", err)
	}

	// Binding dimension identification.
	avail := ResourceVector{CPUMilli: 4000, MemoryMiB: 4096}
	if fits, dim := (ResourceVector{CPUMilli: 4000, MemoryMiB: 6144}).FitsIn(avail); fits || dim != "memory_mib" {
		t.Fatalf("expected memory_mib binding, got (%v, %q)", fits, dim)
	}
	if fits, dim := (ResourceVector{CPUMilli: 5000, MemoryMiB: 2048}).FitsIn(avail); fits || dim != "cpu_milli" {
		t.Fatalf("expected cpu_milli binding, got (%v, %q)", fits, dim)
	}

	// Regression #2A: wildcard accelerator matching (Model == "") against named pool meeting MinVRAMMiB.
	gpuAvail := ResourceVector{
		CPUMilli:     4000,
		MemoryMiB:    8192,
		Accelerators: []AcceleratorReq{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576}},
	}
	wildReq := ResourceVector{
		CPUMilli:     1000,
		MemoryMiB:    2048,
		Accelerators: []AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 16384}},
	}
	if fits, dim := wildReq.FitsIn(gpuAvail); !fits || dim != "" {
		t.Fatalf("wildcard accelerator should match nvidia-l4 pool meeting MinVRAMMiB, got fits=%v dim=%q", fits, dim)
	}
	// Wildcard demanding more VRAM than available must fail.
	tooBigVRAM := ResourceVector{
		CPUMilli:     1000,
		MemoryMiB:    2048,
		Accelerators: []AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 40960}},
	}
	if fits, dim := tooBigVRAM.FitsIn(gpuAvail); fits || dim != "accelerator" {
		t.Fatalf("wildcard exceeding VRAM must fail on accelerator, got fits=%v dim=%q", fits, dim)
	}

	// Regression #2B: Validate allows multiple wildcard entries (Model == "") with distinct MinVRAMMiB,
	// and FitsIn deducts matched units across heterogeneous pools via backtracking.
	multiWild := ResourceVector{
		CPUMilli:  2000,
		MemoryMiB: 4096,
		Accelerators: []AcceleratorReq{
			{Model: "", Count: 1, MinVRAMMiB: 16384},
			{Model: "", Count: 1, MinVRAMMiB: 40960},
		},
	}
	if err := multiWild.Validate(); err != nil {
		t.Fatalf("multiple wildcard accelerator entries must be valid: %v", err)
	}
	heteroAvail := ResourceVector{
		CPUMilli:  8000,
		MemoryMiB: 16384,
		Accelerators: []AcceleratorReq{
			{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576},
			{Model: "nvidia-a100", Count: 1, MinVRAMMiB: 81920},
		},
	}
	if fits, dim := multiWild.FitsIn(heteroAvail); !fits || dim != "" {
		t.Fatalf("two distinct-VRAM wildcards should fit heterogeneous pools, got fits=%v dim=%q", fits, dim)
	}
	// Exact + wildcard exhausting the same pool must fail.
	exactPlusWild := ResourceVector{
		CPUMilli:  2000,
		MemoryMiB: 4096,
		Accelerators: []AcceleratorReq{
			{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576},
			{Model: "", Count: 1, MinVRAMMiB: 16384},
		},
	}
	if fits, dim := exactPlusWild.FitsIn(gpuAvail); fits || dim != "accelerator" {
		t.Fatalf("exact(2) + wildcard(1) on 2-unit pool must fail on accelerator, got fits=%v dim=%q", fits, dim)
	}
	// Add preserves distinct wildcard MinVRAMMiB tiers without over-collapsing.
	sumWild, err := (ResourceVector{CPUMilli: 1000, MemoryMiB: 2048, Accelerators: []AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 16384}}}).
		Add(ResourceVector{CPUMilli: 1000, MemoryMiB: 2048, Accelerators: []AcceleratorReq{{Model: "", Count: 1, MinVRAMMiB: 40960}}})
	if err != nil {
		t.Fatalf("Add distinct wildcards: %v", err)
	}
	if len(sumWild.Accelerators) != 2 {
		t.Fatalf("expected 2 preserved wildcard tiers after Add, got %+v", sumWild.Accelerators)
	}
	if fits, dim := sumWild.FitsIn(heteroAvail); !fits || dim != "" {
		t.Fatalf("summed distinct wildcards should still fit heteroAvail, got fits=%v dim=%q", fits, dim)
	}
}

func TestExecutionLifecycleTransitions(t *testing.T) {
	// Legal path: queued -> held -> starting -> running -> draining -> closed.
	legal := []struct {
		from, to ExecutionState
		ev       TransitionEvidence
	}{
		{ExecQueued, ExecHeld, TransitionEvidence{}},
		{ExecQueued, ExecClosed, TransitionEvidence{}},
		{ExecHeld, ExecStarting, TransitionEvidence{}},
		{ExecHeld, ExecDraining, TransitionEvidence{GateSealed: true}},
		{ExecHeld, ExecClosed, TransitionEvidence{GateSealed: true, ScopeEmpty: true}},
		{ExecStarting, ExecRunning, TransitionEvidence{}},
		{ExecStarting, ExecDraining, TransitionEvidence{GateSealed: true}},
		{ExecRunning, ExecDraining, TransitionEvidence{GateSealed: true}},
		{ExecDraining, ExecClosed, TransitionEvidence{GateSealed: true, ScopeEmpty: true}},
		{ExecHeld, ExecQuarantined, TransitionEvidence{UnresolvedHold: true}},
		{ExecDraining, ExecQuarantined, TransitionEvidence{UnresolvedHold: true}},
		{ExecQuarantined, ExecClosed, TransitionEvidence{GateSealed: true, ScopeEmpty: true}},
	}
	for _, tc := range legal {
		if err := ValidateExecutionTransition(tc.from, tc.to, tc.ev); err != nil {
			t.Errorf("legal transition %s -> %s (%+v) failed: %v", tc.from, tc.to, tc.ev, err)
		}
	}

	// Illegal transitions (skipping gate, closing without empty scope, mutating closed).
	illegal := []struct {
		from, to ExecutionState
		ev       TransitionEvidence
		wantErr  error
	}{
		{ExecHeld, ExecRunning, TransitionEvidence{}, ErrIllegalTransition},
		{ExecRunning, ExecClosed, TransitionEvidence{GateSealed: true, ScopeEmpty: true}, ErrIllegalTransition},
		{ExecDraining, ExecClosed, TransitionEvidence{GateSealed: false, ScopeEmpty: true}, ErrScopeNotEmpty},
		{ExecDraining, ExecClosed, TransitionEvidence{GateSealed: true, ScopeEmpty: false}, ErrScopeNotEmpty},
		{ExecHeld, ExecClosed, TransitionEvidence{GateSealed: false, ScopeEmpty: true}, ErrScopeNotEmpty},
		{ExecClosed, ExecQueued, TransitionEvidence{}, ErrIllegalTransition},
		{ExecClosed, ExecRunning, TransitionEvidence{}, ErrIllegalTransition},
	}
	for _, tc := range illegal {
		if err := ValidateExecutionTransition(tc.from, tc.to, tc.ev); !errors.Is(err, tc.wantErr) {
			t.Errorf("illegal transition %s -> %s (%+v): got %v, want %v", tc.from, tc.to, tc.ev, err, tc.wantErr)
		}
	}
}

func TestHeldUnionAdmissionInvariant(t *testing.T) {
	envelope := ResourceVector{CPUMilli: 16000, MemoryMiB: 32768}

	// Same reservation in both live Fabrica and unsettled holds counts ONCE.
	live := []HeldEntry{
		{ReservationID: "res-1", ScopeName: "scope-1", OwnerKnown: true, ScopeRecognized: true, Vector: ResourceVector{CPUMilli: 8000, MemoryMiB: 16384}},
	}
	unsettled := []HeldEntry{
		{ReservationID: "res-1", ScopeName: "scope-1", OwnerKnown: true, ScopeRecognized: true, Vector: ResourceVector{CPUMilli: 8000, MemoryMiB: 16384}},
		// Expired in Fabrica, still running / unsettled -> MUST stay in the union!
		{ReservationID: "res-expired-still-running", ScopeName: "scope-2", OwnerKnown: true, ScopeRecognized: true, FabricaExpired: true, ExecutionSettled: false, Vector: ResourceVector{CPUMilli: 4000, MemoryMiB: 8192}},
	}
	fits, lim, held, err := CheckAdmissionFit(envelope, live, unsettled, ResourceVector{CPUMilli: 4000, MemoryMiB: 8192})
	if err != nil {
		t.Fatalf("CheckAdmissionFit: %v", err)
	}
	if held.CPUMilli != 12000 || held.MemoryMiB != 24576 {
		t.Fatalf("unexpected held union (expected 12000 mCPU / 24576 MiB): %+v", held)
	}
	if !fits || lim != "" {
		t.Fatalf("expected 4c/8GiB to fit remaining 4c/8GiB, got fits=%v lim=%q", fits, lim)
	}

	// Requesting 5 cores must fail on cpu_milli because expired-yet-running hold still occupies 4 cores.
	fits2, lim2, _, err := CheckAdmissionFit(envelope, live, unsettled, ResourceVector{CPUMilli: 5000, MemoryMiB: 4096})
	if err != nil || fits2 || lim2 != "cpu_milli" {
		t.Fatalf("expected cpu_milli block, got fits=%v lim=%q err=%v", fits2, lim2, err)
	}

	// Unknown ownership or unrecognized scope freezes admission (ErrPoolCordoned).
	badScope := []HeldEntry{{ReservationID: "res-orphan", OwnerKnown: false, ScopeRecognized: false, Vector: ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}}}
	if _, _, _, err := CheckAdmissionFit(envelope, live, badScope, ResourceVector{CPUMilli: 1000, MemoryMiB: 1024}); !errors.Is(err, ErrPoolCordoned) {
		t.Fatalf("expected ErrPoolCordoned on unknown owner/scope, got %v", err)
	}

	// Regression #2C: ComputeHeldUnion must detect accelerator mismatches on duplicate ReservationID.
	accelLive := []HeldEntry{{
		ReservationID: "res-gpu-1", ScopeName: "scope-gpu-1", OwnerKnown: true, ScopeRecognized: true,
		Vector: ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: []AcceleratorReq{{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 24576}}},
	}}
	accelUnsettledMismatch := []HeldEntry{{
		ReservationID: "res-gpu-1", ScopeName: "scope-gpu-1", OwnerKnown: true, ScopeRecognized: true,
		Vector: ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: []AcceleratorReq{{Model: "nvidia-l4", Count: 2, MinVRAMMiB: 24576}}},
	}}
	if _, err := ComputeHeldUnion(accelLive, accelUnsettledMismatch); !errors.Is(err, ErrPoolCordoned) {
		t.Fatalf("expected ErrPoolCordoned on accelerator mismatch for same reservation_id, got %v", err)
	}
	// Matching accelerators in different slice order must deduplicate cleanly.
	accelOrderA := []HeldEntry{{
		ReservationID: "res-gpu-2", ScopeName: "scope-gpu-2", OwnerKnown: true, ScopeRecognized: true,
		Vector: ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: []AcceleratorReq{
			{Model: "gpu-b", Count: 1, MinVRAMMiB: 16384},
			{Model: "gpu-a", Count: 1, MinVRAMMiB: 24576},
		}},
	}}
	accelOrderB := []HeldEntry{{
		ReservationID: "res-gpu-2", ScopeName: "scope-gpu-2", OwnerKnown: true, ScopeRecognized: true,
		Vector: ResourceVector{CPUMilli: 4000, MemoryMiB: 8192, Accelerators: []AcceleratorReq{
			{Model: "gpu-a", Count: 1, MinVRAMMiB: 24576},
			{Model: "gpu-b", Count: 1, MinVRAMMiB: 16384},
		}},
	}}
	if gotUnion, err := ComputeHeldUnion(accelOrderA, accelOrderB); err != nil || len(gotUnion.Accelerators) != 2 {
		t.Fatalf("matching accelerators in reordered slices should deduplicate cleanly: union=%+v err=%v", gotUnion, err)
	}
}

func TestDemandRevisionAndContentionPolicy(t *testing.T) {
	base := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	d1 := DemandSpec{
		PoolID: "p1", SwarmID: "s1", RootSwarmID: "s1",
		DemandRev: 1, DesiredSlots: 64, PriorityBand: PriorityNormal, UpdatedAt: base,
	}
	// First publish applies.
	out, err := CheckDemandRevision(nil, d1)
	if err != nil || out.Status != DemandApplied {
		t.Fatalf("initial demand failed: %+v err=%v", out, err)
	}
	// Identical replay at same rev (even newer timestamp) is idempotent.
	d1Replay := d1
	d1Replay.UpdatedAt = base.Add(5 * time.Second)
	out, err = CheckDemandRevision(&d1, d1Replay)
	if err != nil || out.Status != DemandIdempotentReplay {
		t.Fatalf("identical replay failed: %+v err=%v", out, err)
	}
	// Changed desired slots at same rev conflicts.
	d1Conflict := d1
	d1Conflict.DesiredSlots = 32
	out, err = CheckDemandRevision(&d1, d1Conflict)
	if !errors.Is(err, ErrRequestConflict) || out.Status != DemandConflict {
		t.Fatalf("same-rev conflict should fail with ErrRequestConflict, got %+v err=%v", out, err)
	}
	// Newer rev applies; older rev is rejected as stale.
	d2 := d1
	d2.DemandRev = 2
	d2.DesiredSlots = 10
	out, err = CheckDemandRevision(&d1, d2)
	if err != nil || out.Status != DemandApplied {
		t.Fatalf("rev 2 should apply: %+v err=%v", out, err)
	}
	out, err = CheckDemandRevision(&d2, d1)
	if !errors.Is(err, ErrStaleDemandRevision) || out.Status != DemandStaleRejected {
		t.Fatalf("stale rev 1 should fail, got %+v err=%v", out, err)
	}

	// Contention policy aging and expansion score.
	pol := DefaultContentionPolicy()
	if err := pol.Validate(); err != nil {
		t.Fatalf("default contention policy invalid: %v", err)
	}
	// Input-blocked swarm never ages.
	band, err := pol.EffectiveBand(PriorityLow, 10*time.Minute, true)
	if err != nil || band != PriorityLow {
		t.Fatalf("input-blocked request must not age: got %q err=%v", band, err)
	}
	// Runnable wait promotes 1 band per 30s, capped at urgent.
	band, err = pol.EffectiveBand(PriorityLow, 65*time.Second, false)
	if err != nil || band != PriorityHigh {
		t.Fatalf("expected promotion low->high after 65s, got %q err=%v", band, err)
	}
	band, err = pol.EffectiveBand(PriorityNormal, 10*time.Minute, false)
	if err != nil || band != PriorityUrgent {
		t.Fatalf("expected promotion capped at urgent, got %q err=%v", band, err)
	}
	// Regression #3A: EffectiveBand must never demote base > MaxPromotedBand.
	cappedPol := pol
	cappedPol.MaxPromotedBand = PriorityHigh
	band, err = cappedPol.EffectiveBand(PriorityUrgent, 30*time.Second, false)
	if err != nil || band != PriorityUrgent {
		t.Fatalf("EffectiveBand must not demote urgent when MaxPromotedBand=high, got %q err=%v", band, err)
	}
	// Regression #3B: EffectiveBand must not overflow or panic on huge wait / 1ns interval.
	tinyPol := pol
	tinyPol.WaitAgingInterval = time.Nanosecond
	band, err = tinyPol.EffectiveBand(PriorityNormal, time.Duration(math.MaxInt64), false)
	if err != nil || band != PriorityUrgent {
		t.Fatalf("EffectiveBand overflow regression: got %q err=%v", band, err)
	}
	// Higher priority weight yields lower expansion score (ranked earlier).
	scoreHigh, err := pol.ExpansionScore(0.5, 0.25, PriorityHigh) // 0.5 / 4 = 0.125
	if err != nil {
		t.Fatalf("ExpansionScore high: %v", err)
	}
	scoreNorm, err := pol.ExpansionScore(0.5, 0.25, PriorityNormal) // 0.5 / 2 = 0.25
	if err != nil {
		t.Fatalf("ExpansionScore normal: %v", err)
	}
	if !(scoreHigh < scoreNorm) {
		t.Fatalf("expected high priority score (%f) < normal score (%f)", scoreHigh, scoreNorm)
	}

	// Forbidden v1 contention flags fail validation.
	for name, mutate := range map[string]func(*ContentionPolicy){
		"withholding": func(p *ContentionPolicy) { p.AllowFutureWithholding = true },
		"carveout":    func(p *ContentionPolicy) { p.AllowReviewerCarveOut = true },
		"preemption":  func(p *ContentionPolicy) { p.AllowForcedPreemption = true },
	} {
		bad := pol
		mutate(&bad)
		if err := bad.Validate(); err == nil {
			t.Errorf("%s must be rejected in v1", name)
		}
	}
}

func TestRequestAuthTerminalReceiptAndGrantTuple(t *testing.T) {
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	rr := fixtures.RaceAndReplay

	// Both AuthTaskLease (runner-a) and AuthBoundedLocalRun (runner-b) validate.
	if err := rr.RunnerARequest.Validate(); err != nil {
		t.Fatalf("runner-a task_lease request failed: %v", err)
	}
	if err := rr.RunnerBRequest.Validate(); err != nil {
		t.Fatalf("runner-b bounded_local_run request failed: %v", err)
	}
	// Missing auth kind fails closed.
	unauth := rr.RunnerBRequest
	unauth.Key.Authority.AuthKind = ""
	if err := unauth.Validate(); !errors.Is(err, ErrInvalidExecutionKey) {
		t.Fatalf("unauthorized caller must fail closed, got %v", err)
	}

	// Same ExecutionKey with changed digest conflicts.
	digA, err := rr.RunnerARequest.NormalizedDigest()
	if err != nil {
		t.Fatalf("NormalizedDigest: %v", err)
	}
	if err := rr.RunnerARequest.CheckIdempotentOrConflict(digA); err != nil {
		t.Fatalf("identical retry should pass: %v", err)
	}
	if err := rr.RunnerAConflictReq.CheckIdempotentOrConflict(digA); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflicting digest under same key must return ErrRequestConflict, got %v", err)
	}

	// Grant authority tuple rejects bare reservation ID matching if epoch/fence differs.
	g2 := rr.InitialGrantA
	g2.OwnerEpoch = 2
	if rr.InitialGrantA.MatchesAuthorityTuple(g2) {
		t.Fatal("grant with different owner_epoch must not match authority tuple")
	}
	// Regression #4B: ComputeGrant.CheckStartWindow must reject zero UTC timestamp.
	if err := rr.InitialGrantA.CheckStartWindow(time.Time{}, rr.InitialGrantA.BootID, time.Second); !errors.Is(err, ErrClockJumpDetected) {
		t.Fatalf("CheckStartWindow with zero nowUTC must return ErrClockJumpDetected, got %v", err)
	}

	// Valid terminal receipt validates; missing scope-empty or TaskAcceptanceSeparate=false fails.
	rcpt := rr.ValidClosedReceiptA
	if err := rcpt.Validate(); err != nil {
		t.Fatalf("valid terminal receipt failed: %v", err)
	}
	badAccept := rcpt
	badAccept.TaskAcceptanceSeparate = false
	if err := badAccept.Validate(); !errors.Is(err, ErrInvalidReceipt) {
		t.Fatalf("receipt with task_acceptance_separate=false must fail, got %v", err)
	}
	unsealed := rcpt
	evCopy := *rcpt.ScopeEvidence
	evCopy.LaunchGateSealed = false
	unsealed.ScopeEvidence = &evCopy
	if err := unsealed.Validate(); !errors.Is(err, ErrScopeNotEmpty) {
		t.Fatalf("closed grant without sealed gate must fail with ErrScopeNotEmpty, got %v", err)
	}
	// Fabrica ReserveRequest field conversion smoke check against pinned fabrica.
	fabReq := fabrica.ReserveRequest{
		RequestID:       strings.Repeat("a", 32),
		Owner:           rr.RunnerARequest.Key.Authority.RootSwarmID,
		CPUMilli:        rr.RunnerARequest.Vector.CPUMilli,
		MemoryMiB:       rr.RunnerARequest.Vector.MemoryMiB,
		DurationSeconds: int64(rr.RunnerARequest.MaxRuntime.Seconds()),
	}
	if err := fabrica.ValidateReserveRequest(fabReq); err != nil {
		t.Fatalf("converted fabrica.ReserveRequest invalid against pinned fabrica: %v", err)
	}
}

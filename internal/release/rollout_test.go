package release

import (
	"fmt"
	"hash/fnv"
	"sync"
	"testing"
	"time"
)

func findHostInBucketRange(minIncl, maxExcl int) (string, int) {
	for i := 0; i < 10000; i++ {
		lbl := fmt.Sprintf("host-%d", i)
		h := fnv.New32a()
		_, _ = h.Write([]byte(lbl))
		b := int(h.Sum32() % 100)
		if b >= minIncl && b < maxExcl {
			return lbl, b
		}
	}
	panic("unreachable bucket search")
}

func TestDeterministicCanaryAndFNV32aCohorts(t *testing.T) {
	if b, canary := ComputeCohortBucket("worker-99", "edge", nil); !canary || b != 0 {
		t.Fatalf("role=edge got (%d, %v), want (0, true)", b, canary)
	}
	if b, canary := ComputeCohortBucket("worker-99", "worker", []string{"gpu", "Canary"}); !canary || b != 0 {
		t.Fatalf("canary tag got (%d, %v), want (0, true)", b, canary)
	}

	lbl, wantBucket := findHostInBucketRange(25, 50)
	b, canary := ComputeCohortBucket(lbl, "worker", nil)
	if canary || b != wantBucket {
		t.Fatalf("ComputeCohortBucket(%q) = (%d, %v), want (%d, false)", lbl, b, canary, wantBucket)
	}
}

func TestRolloutControllerSoakWavesQuorumAndFreeze(t *testing.T) {
	now := time.Date(2026, 12, 12, 23, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	ctrl, err := NewRolloutController(RolloutControllerConfig{
		TargetVersion: "v1.3.0",
		Policy: RolloutPolicy{
			Waves:           []int{1, 25, 50, 100},
			SoakSeconds:     300,
			Mode:            RolloutModeGracefulThenRequeue,
			DrainTimeoutSec: 180,
		},
		Now: clock,
	})
	if err != nil {
		t.Fatalf("NewRolloutController: %v", err)
	}

	healthyFleet := []PeerStatus{
		{HostLabel: "n1", Online: true},
		{HostLabel: "n2", Online: true},
		{HostLabel: "n3", Online: false},
		{HostLabel: "n4", Online: true, Draining: true},
	}

	// 2/4 online non-draining == 50% -> quorum met!
	canary := LocalWorkState{HostLabel: "edge-1", Role: "edge", CurrentVersion: "v1.2.3"}
	dCanary := ctrl.Evaluate(canary, healthyFleet)
	if dCanary.Action != ActionSwapNow || !dCanary.QuorumMet || !dCanary.IsCanary || dCanary.WavePct != 1 {
		t.Fatalf("canary decision = %+v, want ActionSwapNow at wave 1%%", dCanary)
	}

	// Host in bucket [25,50) must wait at wave 1% and 25%.
	midHost, _ := findHostInBucketRange(25, 50)
	midState := LocalWorkState{HostLabel: midHost, Role: "worker", CurrentVersion: "v1.2.3"}
	dMid := ctrl.Evaluate(midState, healthyFleet)
	if dMid.Action != ActionWaitCohort || dMid.WavePct != 1 {
		t.Fatalf("expected ActionWaitCohort at 1%%, got %+v", dMid)
	}

	// Quorum < 50% (1/4 online non-draining) blocks wave progression even after soak time.
	degradedFleet := []PeerStatus{
		{HostLabel: "n1", Online: true},
		{HostLabel: "n2", Online: true, Draining: true},
		{HostLabel: "n3", Online: false},
		{HostLabel: "n4", Online: false},
	}
	advance(301 * time.Second)
	dQuorumFail := ctrl.Evaluate(midState, degradedFleet)
	if dQuorumFail.Action != ActionWaitQuorum || dQuorumFail.QuorumMet {
		t.Fatalf("expected ActionWaitQuorum, got %+v", dQuorumFail)
	}

	// Restore quorum: advances wave 0 (1%) -> wave 1 (25%). Bucket in [25,50) still waits.
	dMidW1 := ctrl.Evaluate(midState, healthyFleet)
	if dMidW1.WavePct != 25 || dMidW1.Action != ActionWaitCohort {
		t.Fatalf("expected wave 25%% ActionWaitCohort, got %+v", dMidW1)
	}

	// Before soak expires, wave remains 25%.
	advance(100 * time.Second)
	dMidWait := ctrl.Evaluate(midState, healthyFleet)
	if dMidWait.WavePct != 25 || dMidWait.SoakRemaining != 200*time.Second {
		t.Fatalf("expected wave 25%% with 200s remaining, got %+v", dMidWait)
	}

	// After soak window (200s more -> 300s), advances to wave 2 (50%), opening midHost!
	advance(200 * time.Second)
	dMidOpen := ctrl.Evaluate(midState, healthyFleet)
	if dMidOpen.WavePct != 50 || dMidOpen.Action != ActionSwapNow {
		t.Fatalf("expected wave 50%% ActionSwapNow for bucket [25,50), got %+v", dMidOpen)
	}

	// Peer with RollbackCount > 0 triggers automatic persistent freeze.
	rollbackFleet := []PeerStatus{
		{HostLabel: "n1", Online: true},
		{HostLabel: "n2", Online: true, RollbackCount: 1},
	}
	dFrozen := ctrl.Evaluate(midState, rollbackFleet)
	if dFrozen.Action != ActionFreeze || !dFrozen.Frozen {
		t.Fatalf("expected ActionFreeze on RollbackCount>0, got %+v", dFrozen)
	}

	// Freeze persists even once peer clears or leaves snapshot, until Unfreeze().
	dStillFrozen := ctrl.Evaluate(midState, healthyFleet)
	if dStillFrozen.Action != ActionFreeze || !dStillFrozen.Frozen {
		t.Fatalf("expected freeze to persist until Unfreeze, got %+v", dStillFrozen)
	}
	ctrl.Unfreeze("operator verified")
	dResumed := ctrl.Evaluate(midState, healthyFleet)
	if dResumed.Action != ActionSwapNow || dResumed.Frozen {
		t.Fatalf("expected ActionSwapNow after Unfreeze, got %+v", dResumed)
	}
}

func TestRolloutControllerDrainModesAndConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 12, 23, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	fleet := []PeerStatus{{HostLabel: "n1", Online: true}}

	// 1. Default mode: graceful_then_requeue with default 180s drain timeout.
	ctrl, err := NewRolloutController(RolloutControllerConfig{
		TargetVersion: "v1.3.0",
		Now:           clock,
	})
	if err != nil {
		t.Fatalf("NewRolloutController: %v", err)
	}
	if st := ctrl.State(); st.Policy.Mode != RolloutModeGracefulThenRequeue || st.Policy.DrainTimeoutSec != 180 {
		t.Fatalf("unexpected defaults: %+v", st.Policy)
	}

	busy := LocalWorkState{HostLabel: "n1", CurrentVersion: "v1.2.3", ActiveTasks: 2}
	d1 := ctrl.Evaluate(busy, fleet)
	if d1.Action != ActionDrain || d1.DrainTimeout != 180*time.Second {
		t.Fatalf("expected ActionDrain (180s), got %+v", d1)
	}

	busy.DrainingSince = now
	advance(60 * time.Second)
	d2 := ctrl.Evaluate(busy, fleet)
	if d2.Action != ActionWaitDrain || d2.DrainRemaining != 120*time.Second {
		t.Fatalf("expected ActionWaitDrain (120s left), got %+v", d2)
	}

	// Tasks finish during drain -> SwapNow!
	idle := busy
	idle.ActiveTasks = 0
	if dIdle := ctrl.Evaluate(idle, fleet); dIdle.Action != ActionSwapNow {
		t.Fatalf("expected ActionSwapNow when tasks finish, got %+v", dIdle)
	}

	// Drain timeout expires with remaining tasks -> RequeueAndSwap!
	advance(120 * time.Second)
	if dExpired := ctrl.Evaluate(busy, fleet); dExpired.Action != ActionRequeueAndSwap {
		t.Fatalf("expected ActionRequeueAndSwap after 180s drain timeout, got %+v", dExpired)
	}

	// 2. opportunistic_idle mode.
	if err := ctrl.SetTarget("v1.3.1", RolloutPolicy{Mode: RolloutModeOpportunisticIdle}); err != nil {
		t.Fatalf("SetTarget opportunistic_idle: %v", err)
	}
	if d := ctrl.Evaluate(busy, fleet); d.Action != ActionDeferBusy {
		t.Fatalf("expected ActionDeferBusy in opportunistic_idle, got %+v", d)
	}
	if d := ctrl.Evaluate(idle, fleet); d.Action != ActionSwapNow {
		t.Fatalf("expected ActionSwapNow when idle in opportunistic_idle, got %+v", d)
	}

	// 3. fast_requeue mode.
	if err := ctrl.SetTarget("v1.3.2", RolloutPolicy{Mode: RolloutModeFastRequeue}); err != nil {
		t.Fatalf("SetTarget fast_requeue: %v", err)
	}
	if d := ctrl.Evaluate(busy, fleet); d.Action != ActionRequeueAndSwap {
		t.Fatalf("expected ActionRequeueAndSwap immediately in fast_requeue, got %+v", d)
	}

	// 4. Empty fleet standalone gate.
	if d := ctrl.Evaluate(idle, nil); d.Action != ActionWaitQuorum {
		t.Fatalf("expected ActionWaitQuorum on empty fleet without AllowStandalone, got %+v", d)
	}
	standaloneCtrl, err := NewRolloutController(RolloutControllerConfig{
		TargetVersion:   "v1.3.2",
		AllowStandalone: true,
		Now:             clock,
	})
	if err != nil {
		t.Fatalf("NewRolloutController standalone: %v", err)
	}
	if d := standaloneCtrl.Evaluate(idle, nil); d.Action != ActionSwapNow {
		t.Fatalf("expected ActionSwapNow with AllowStandalone=true, got %+v", d)
	}

	// 5. Concurrent Evaluate + State under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			st := idle
			if idx%2 == 0 {
				st = busy
			}
			_ = ctrl.Evaluate(st, fleet)
			_ = ctrl.State()
		}(i)
	}
	wg.Wait()
}

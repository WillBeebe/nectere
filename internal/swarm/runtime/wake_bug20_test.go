package runtime

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestWakeBug20_StepProbesCapTTLAndConcurrentStopDrain(t *testing.T) {
	clk := newFakeClock()
	host := &wakeHostFake{status: "IDLE"}
	w := NewWakeRouter(host, 20*time.Millisecond, nil, 64, clk)

	// Populate stepProbes with stale entries past wakeStepProbeTTL up to maxWakeStepProbes.
	staleTime := clk.Now().Add(-wakeStepProbeTTL - time.Minute)
	w.stepProbeMu.Lock()
	for i := range maxWakeStepProbes {
		w.stepProbes[fmt.Sprintf("stale-%04d", i)] = wakeStepProbe{
			deliveredAt:   staleTime,
			baseStepCount: 1,
			hasBase:       true,
		}
	}
	w.stepProbeMu.Unlock()

	// Recording one fresh step probe must prune stale entries and admit the new probe within cap.
	w.recordWakeDelivered("fresh-conv", clk.Now(), 2, true)
	w.stepProbeMu.Lock()
	_, hasFresh := w.stepProbes["fresh-conv"]
	probeCount := len(w.stepProbes)
	w.stepProbeMu.Unlock()
	if !hasFresh || probeCount != 1 {
		t.Fatalf("expected stale stepProbes evicted leaving only fresh-conv (count=1), got hasFresh=%v count=%d", hasFresh, probeCount)
	}

	// Hammer ScheduleEvent concurrently against Stop() without races or deadlocks.
	var racers sync.WaitGroup
	for i := range 8 {
		racers.Add(1)
		go func(worker int) {
			defer racers.Done()
			for j := range 20 {
				w.ScheduleEvent(WakeRequest{
					SwarmID:      "swm-bug20-race",
					MemberName:   fmt.Sprintf("w%d", worker),
					ConvID:       fmt.Sprintf("conv-%d", worker),
					Seq:          uint64(j + 1),
					Reason:       fmt.Sprintf("reason-%d-%d", worker, j),
					ActionPrompt: fmt.Sprintf("prompt-%d-%d", worker, j),
				})
			}
		}(i)
	}
	w.Stop()
	racers.Wait()

	w.trajMu.Lock()
	tc := w.trajCache
	w.trajMu.Unlock()
	w.stepProbeMu.Lock()
	spLen := len(w.stepProbes)
	w.stepProbeMu.Unlock()
	w.mu.Lock()
	pendingLen := len(w.pending)
	timersLen := len(w.timers)
	w.mu.Unlock()
	if tc != nil || spLen != 0 || pendingLen != 0 || timersLen != 0 {
		t.Fatalf("expected all WakeRouter caches/maps empty after Stop, got trajCache=%v stepProbes=%d pending=%d timers=%d",
			tc != nil, spLen, pendingLen, timersLen)
	}
}

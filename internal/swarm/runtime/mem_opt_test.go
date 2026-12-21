package runtime

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestBug20_WakeStopClearsTrajCacheAndCapsReasons(t *testing.T) {
	clk := newFakeClock()
	w := NewWakeRouter(&wakeHostFake{status: "IDLE"}, 5*time.Second, nil, 64, clk)

	for i := 0; i < 40; i++ {
		w.ScheduleEvent(WakeRequest{
			SwarmID:      "swm-b20",
			MemberName:   "w1",
			ConvID:       "conv-b20",
			Seq:          uint64(i + 1),
			Reason:       fmt.Sprintf("reason-%d", i),
			ActionPrompt: fmt.Sprintf("action-%d", i),
		})
	}
	w.mu.Lock()
	target := w.pending["swm-b20:w1"]
	rLen, aLen := len(target.reasons), len(target.actionPrompts)
	w.mu.Unlock()
	if rLen != maxWakeTargetReasons || aLen != maxWakeTargetReasons {
		t.Fatalf("expected reasons/actionPrompts capped at %d, got reasons=%d actionPrompts=%d", maxWakeTargetReasons, rLen, aLen)
	}

	w.trajMu.Lock()
	w.trajCache = map[string]lsclient.TrajectorySummary{"conv-b20": {StepCount: 3}}
	w.trajAt = clk.Now()
	w.trajMu.Unlock()
	w.stepProbeMu.Lock()
	w.stepProbes["conv-b20"] = wakeStepProbe{deliveredAt: clk.Now(), baseStepCount: 1}
	w.stepProbeMu.Unlock()

	w.Stop()

	w.trajMu.Lock()
	tc := w.trajCache
	w.trajMu.Unlock()
	w.stepProbeMu.Lock()
	spLen := len(w.stepProbes)
	w.stepProbeMu.Unlock()
	if tc != nil || spLen != 0 {
		t.Fatalf("expected trajCache=nil and stepProbes empty after Stop, got trajCache=%v stepProbes=%d", tc != nil, spLen)
	}
}

func TestClearOrShrinkMap(t *testing.T) {
	// Verify clearOrShrinkMap preserves small maps and reallocates >256 maps.
	small := make(map[string]int, 16)
	for i := range 32 {
		small[fmt.Sprintf("s-%d", i)] = i
	}
	smallPtr := reflect.ValueOf(small).Pointer()
	if after := clearOrShrinkMap(small); len(after) != 0 || reflect.ValueOf(after).Pointer() != smallPtr {
		t.Fatal("expected small map (<=256) cleared in-place")
	}
	large := make(map[string]int, 512)
	for i := range 300 {
		large[fmt.Sprintf("l-%d", i)] = i
	}
	largePtr := reflect.ValueOf(large).Pointer()
	if after := clearOrShrinkMap(large); len(after) != 0 || reflect.ValueOf(after).Pointer() == largePtr {
		t.Fatal("expected oversized map (>256) reallocated")
	}
}

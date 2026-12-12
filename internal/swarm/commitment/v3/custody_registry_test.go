package v3

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestLocalAuthoritySharesOwnWipeAndScope(t *testing.T) {
	owner := NewLocalAuthorityShares()
	var wipes atomic.Int32
	a := &ThresholdAuthorityCustodian{actor: "a", wipeFn: func() { wipes.Add(1) }}
	b := &ThresholdAuthorityCustodian{actor: "b", wipeFn: func() { wipes.Add(1) }}
	owner.Store("s", "one", map[string]*ThresholdAuthorityCustodian{"@Alice": a})
	owner.Store("s", "two", map[string]*ThresholdAuthorityCustodian{"alice": b})
	if got, ok := owner.Get("s", "one", "alice"); !ok || got != a {
		t.Fatal("normalized member lookup failed")
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); owner.Wipe("s", "one") }()
	}
	wg.Wait()
	if wipes.Load() != 1 {
		t.Fatalf("wipes=%d", wipes.Load())
	}
	if _, ok := owner.Get("s", "one", "alice"); ok {
		t.Fatal("wiped share retained")
	}
	if got, ok := owner.Get("s", "two", "alice"); !ok || got != b {
		t.Fatal("unrelated gate lost custody")
	}
	owner.Wipe("s", "two")
	if wipes.Load() != 2 {
		t.Fatalf("wipes=%d", wipes.Load())
	}
}

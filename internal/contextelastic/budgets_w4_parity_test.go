package contextelastic

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
)

func TestBudgetW4F5_BoundariesAndAtomicRollback(t *testing.T) {
	// 1. Multi-hop settlement (m1 -> m2 -> m3) and atomic rollback on invalid transitions.
	rootCfg := BudgetNodeConfig{
		NodeID: "root_w4", ScopeID: "scope_w4", Level: BudgetLevelRoot,
		AllocatedUnits: 1000, HardWindowTokens: 10000, ElasticTargetTokens: 8000, AllowLend: true,
	}
	l, err := NewBudgetLedger(rootCfg)
	if err != nil {
		t.Fatalf("NewBudgetLedger: %v", err)
	}
	poolCfg := func(id string, alloc int64) BudgetNodeConfig {
		return BudgetNodeConfig{
			NodeID: id, ParentID: "root_w4", ScopeID: "scope_" + id, Level: BudgetLevelWorkerPool,
			AllocatedUnits: alloc, SoftBorrowLimit: 500, HardWindowTokens: 10000, ElasticTargetTokens: 8000, AllowLend: true,
		}
	}
	for _, c := range []BudgetNodeConfig{poolCfg("p1", 300), poolCfg("p2", 300), poolCfg("p3", 300)} {
		if _, err := l.AllocateChild(c); err != nil {
			t.Fatalf("AllocateChild(%s): %v", c.NodeID, err)
		}
	}
	if _, err := l.BorrowSoft("p2", "p1", "b12", 200); err != nil {
		t.Fatalf("BorrowSoft p2<-p1: %v", err)
	}
	if _, err := l.BorrowSoft("p3", "p2", "b23", 250); err != nil {
		t.Fatalf("BorrowSoft p3<-p2: %v", err)
	}
	// Circular borrow must fail closed with ErrPolicyDenied.
	if _, err := l.BorrowSoft("p1", "p3", "b_cyc", 10); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expected ErrPolicyDenied for circular borrow, got %v", err)
	}
	// Cancel root must fail closed with ErrInvalidTransition and leave revision unchanged.
	revBefore := l.Revision()
	if err := l.CancelNode("root_w4"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition canceling root, got %v", err)
	}
	if l.Revision() != revBefore {
		t.Fatalf("revision mutated on rejected root cancel: %d -> %d", revBefore, l.Revision())
	}
	// Spend on p2 (leaving 150 base free) and on p3 (550 > 300 base) so returning b23 pulls upstream from p1 via p2.
	if _, err := l.RecordSpend(SpendInput{
		RequestID: "req_p2", NodeID: "p2", Usage: UsageCounters{InputTokens: 150},
	}); err != nil {
		t.Fatalf("RecordSpend p2: %v", err)
	}
	if _, err := l.RecordSpend(SpendInput{
		RequestID: "req_p3", NodeID: "p3", Usage: UsageCounters{InputTokens: 550},
	}); err != nil {
		t.Fatalf("RecordSpend p3: %v", err)
	}
	if err := l.ReturnBorrow("b23"); err != nil {
		t.Fatalf("ReturnBorrow b23: %v", err)
	}
	if err := l.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation after multi-hop return: %v", err)
	}
	// Restart p2 and complete p3, verifying conservation at every step.
	if err := l.RestartNode("p2"); err != nil {
		t.Fatalf("RestartNode p2: %v", err)
	}
	p2Snap, _ := l.Node("p2")
	if p2Snap.State != BudgetNodeRestarted || p2Snap.RestartCount != 1 {
		t.Fatalf("unexpected p2 state after restart: %+v", p2Snap)
	}
	if err := l.CompleteNode("p3"); err != nil {
		t.Fatalf("CompleteNode p3: %v", err)
	}
	if err := l.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation final: %v", err)
	}

	// 2. Boundary cap=512 vs cap+1=513 fail-closed check on Fari budget graph helper.
	nodes512 := make([]F5W4BudgetNodeState, 512)
	for i := range nodes512 {
		pIdx := int64(0)
		if i == 0 {
			pIdx = -1
		}
		nodes512[i] = F5W4BudgetNodeState{NodeIdx: int64(i), ParentIdx: pIdx, IsRoot: i == 0}
	}
	if _, err := TryF5W4BudgetCheckBorrowGraph(nodes512, nil, 1, 2); err != nil {
		t.Fatalf("cap=512 must succeed, got %v", err)
	}
	nodes513 := append(nodes512, F5W4BudgetNodeState{NodeIdx: 512, ParentIdx: 0})
	if _, err := TryF5W4BudgetCheckBorrowGraph(nodes513, nil, 1, 2); err == nil {
		t.Fatalf("cap+1=513 must fail closed")
	}
}

func TestBudgetW4F5_RandomizedConservationFuzz(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 2026))
	for trial := 0; trial < 30; trial++ {
		l, err := NewBudgetLedger(BudgetNodeConfig{
			NodeID: "r", ScopeID: "sr", Level: BudgetLevelRoot,
			AllocatedUnits: 2000, HardWindowTokens: 20000, ElasticTargetTokens: 16000, AllowLend: true,
		})
		if err != nil {
			t.Fatalf("trial %d init: %v", trial, err)
		}
		ids := []string{"p0", "p1", "p2", "p3"}
		for i, id := range ids {
			if _, err := l.AllocateChild(BudgetNodeConfig{
				NodeID: id, ParentID: "r", ScopeID: "s_" + id, Level: BudgetLevelWorkerPool,
				AllocatedUnits: 400, SoftBorrowLimit: 400, HardWindowTokens: 20000, ElasticTargetTokens: 16000, AllowLend: true,
			}); err != nil {
				t.Fatalf("trial %d alloc %d: %v", trial, i, err)
			}
		}
		// Add a child member under p0 so subtree cascade is exercised.
		if _, err := l.AllocateChild(BudgetNodeConfig{
			NodeID: "m0", ParentID: "p0", ScopeID: "s_m0", Level: BudgetLevelMember,
			AllocatedUnits: 150, SoftBorrowLimit: 200, HardWindowTokens: 20000, ElasticTargetTokens: 16000, AllowLend: true,
		}); err != nil {
			t.Fatalf("trial %d alloc m0: %v", trial, err)
		}
		all := []string{"p0", "p1", "p2", "p3", "m0"}
		var borrowIDs []string
		for step := 0; step < 25; step++ {
			switch rng.IntN(5) {
			case 0: // soft borrow
				b := all[rng.IntN(len(all))]
				d := all[rng.IntN(len(all))]
				bid := fmt.Sprintf("b_%d_%d", trial, step)
				if _, err := l.BorrowSoft(b, d, bid, int64(20+rng.IntN(100))); err == nil {
					borrowIDs = append(borrowIDs, bid)
				}
			case 1: // spend
				nid := all[rng.IntN(len(all))]
				_, _ = l.RecordSpend(SpendInput{
					RequestID: fmt.Sprintf("req_%d_%d", trial, step),
					NodeID:    nid,
					Usage:     UsageCounters{InputTokens: int64(10 + rng.IntN(120))},
				})
			case 2: // return borrow
				if len(borrowIDs) > 0 {
					_ = l.ReturnBorrow(borrowIDs[rng.IntN(len(borrowIDs))])
				}
			case 3: // complete leaf
				_ = l.CompleteNode(all[rng.IntN(len(all))])
			case 4: // cancel or restart
				nid := all[rng.IntN(len(all))]
				if rng.IntN(2) == 0 {
					_ = l.CancelNode(nid)
				} else {
					_ = l.RestartNode(nid)
				}
			}
			if err := l.VerifyConservation(); err != nil {
				t.Fatalf("trial %d step %d VerifyConservation failed: %v", trial, step, err)
			}
		}
	}
}

func TestBudgetW4F5_LargeLedgerAndOver128ChildrenLifecycle(t *testing.T) {
	// 1. >128 simultaneous active children + >512 lifetime nodes/borrows on one root.
	l, err := NewBudgetLedger(BudgetNodeConfig{
		NodeID: "r_big", ScopeID: "sr_big", Level: BudgetLevelRoot,
		AllocatedUnits: 100000, HardWindowTokens: 500000, ElasticTargetTokens: 400000, AllowLend: true,
	})
	if err != nil {
		t.Fatalf("NewBudgetLedger: %v", err)
	}
	for i := 0; i < 140; i++ {
		cid := fmt.Sprintf("c_%03d", i)
		if _, err := l.AllocateChild(BudgetNodeConfig{
			NodeID: cid, ParentID: "r_big", ScopeID: "s_" + cid, Level: BudgetLevelWorkerPool,
			AllocatedUnits: 50, SoftBorrowLimit: 100, HardWindowTokens: 500000, ElasticTargetTokens: 400000, AllowLend: true,
		}); err != nil {
			t.Fatalf("AllocateChild %s: %v", cid, err)
		}
	}
	if _, err := l.BorrowSoft("c_138", "c_139", "b_sim", 20); err != nil {
		t.Fatalf("BorrowSoft past 128 children: %v", err)
	}
	if err := l.ReturnBorrow("b_sim"); err != nil {
		t.Fatalf("ReturnBorrow past 128 children: %v", err)
	}
	if err := l.CancelNode("c_139"); err != nil {
		t.Fatalf("CancelNode past 128 children: %v", err)
	}
	if err := l.CompleteNode("c_138"); err != nil {
		t.Fatalf("CompleteNode past 128 children: %v", err)
	}
	if err := l.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation with >128 simultaneous children: %v", err)
	}

	// 2. Push lifetime nodes and borrows strictly past 512 and keep operating cleanly.
	for i := 140; i < 530; i++ {
		cid := fmt.Sprintf("c_%03d", i)
		if _, err := l.AllocateChild(BudgetNodeConfig{
			NodeID: cid, ParentID: "r_big", ScopeID: "s_" + cid, Level: BudgetLevelWorkerPool,
			AllocatedUnits: 50, SoftBorrowLimit: 100, HardWindowTokens: 500000, ElasticTargetTokens: 400000, AllowLend: true,
		}); err != nil {
			t.Fatalf("AllocateChild %s: %v", cid, err)
		}
		bid := fmt.Sprintf("br_%03d", i)
		if _, err := l.BorrowSoft(cid, "c_000", bid, 1); err != nil {
			t.Fatalf("BorrowSoft %s: %v", bid, err)
		}
		if err := l.ReturnBorrow(bid); err != nil {
			t.Fatalf("ReturnBorrow %s: %v", bid, err)
		}
		if err := l.CompleteNode(cid); err != nil {
			t.Fatalf("CompleteNode %s: %v", cid, err)
		}
	}
	if err := l.RestartNode("c_001"); err != nil {
		t.Fatalf("RestartNode past 512 nodes: %v", err)
	}
	if err := l.VerifyConservation(); err != nil {
		t.Fatalf("VerifyConservation past 512 lifetime nodes & borrows: %v", err)
	}
}

package swarm

import (
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"testing"
	"time"
)

func TestBudgetProjectionRejectsOutOfOrderReceipt(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor())
	root := h.initSwarm("conv-budget-projection-root", "Projection root", "Do not regress installed signed-ledger snapshots")
	target := h.initSwarm("conv-budget-projection-target", "Projection target", "Observe a scope budget")
	older := chargeledger.ScopeSnapshot{Seq: 10, Scopes: map[string]chargeledger.ScopeAccount{target.id: {Available: 80, Reserved: 10, Spent: 10}}}
	newer := chargeledger.ScopeSnapshot{Seq: 11, Scopes: map[string]chargeledger.ScopeAccount{target.id: {Available: 180, Reserved: 20, Spent: 30}}}
	now := time.Now().UTC()
	h.mgr.syncBudgetSnapshotTargets(root.id, root.id, target.id, newer, 230, "head-11", "root-11", now)
	// A transfer that completed first can reach aggregate publication second.
	h.mgr.syncBudgetSnapshotTargets(root.id, root.id, target.id, older, 100, "head-10", "root-10", now.Add(time.Second))
	for _, f := range []*swarmFixture{root, target} {
		st := f.state()
		if st.Budget == nil || st.Budget.LedgerSeq != 11 || st.Budget.LedgerReceiptHead != "head-11" || st.Budget.LedgerStateRoot != "root-11" {
			t.Fatalf("regressed snapshot for %s: %+v", f.id, st.Budget)
		}
		if !st.UpdatedAt.Equal(now) {
			t.Fatalf("stale receipt advanced update time: %s", st.UpdatedAt)
		}
	}
	if got := root.state().Budget.AllocatedTokens; got != 230 {
		t.Fatalf("root allocated=%d", got)
	}
	if got := target.state().Budget; got.OptionalCapTokens != 230 || got.AllocatedTokens != 180 {
		t.Fatalf("target projection=%+v", got)
	}
	newer.Seq = 12
	newer.Scopes[target.id] = chargeledger.ScopeAccount{Available: 150, Reserved: 20, Spent: 30}
	h.mgr.syncBudgetSnapshotTargets(root.id, root.id, target.id, newer, 200, "head-12", "root-12", now.Add(2*time.Second))
	if got := target.state().Budget; got.LedgerSeq != 12 || got.OptionalCapTokens != 200 || got.AllocatedTokens != 150 {
		t.Fatalf("newer receipt was not installed: %+v", got)
	}
}

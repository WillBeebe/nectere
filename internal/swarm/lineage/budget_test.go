package lineage

import (
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestProjectChildBudget(t *testing.T) {
	now := time.Unix(10_000, 0).UTC()
	parentDL := now.Add(5 * time.Minute)
	rootBudget := model.TreeBudget{MaxTokens: 100_000, MaxWeightedUnits: 40}
	parentPol := model.RecursionPolicy{DefaultChildShareBps: 2500}
	childPol := model.RecursionPolicy{IdleTTLSeconds: 180, TTLSeconds: 600}

	// Default share from parent policy; parent deadline (5m) tighter than child TTL (10m).
	b := ProjectChildBudget(ChildBudgetInput{
		RootBudget:          rootBudget,
		ParentBudget:        &model.TreeBudget{DeadlineAtUTC: parentDL.Format(time.RFC3339Nano)},
		ParentPolicy:        parentPol,
		ChildPolicy:         childPol,
		CoordBaselineTokens: 1200,
		Now:                 now,
	})
	if b.IdleTTLSeconds != 180 || b.OptionalCapTokens != 25_000 || b.OptionalCapUnits != 10 || b.BaselineTokens != 1200 {
		t.Fatalf("unexpected default-share child budget: %+v", b)
	}
	if b.DeadlineAtUTC != parentDL.Format(time.RFC3339Nano) {
		t.Fatalf("deadline=%q want parent deadline %q", b.DeadlineAtUTC, parentDL.Format(time.RFC3339Nano))
	}

	// Tiny share rounds up to minimum 1 token/unit; tighter child TTL overrides parent deadline;
	// explicit RequestedBudget narrows further.
	childPolTight := model.RecursionPolicy{IdleTTLSeconds: 60, TTLSeconds: 30}
	b2 := ProjectChildBudget(ChildBudgetInput{
		RootBudget:          model.TreeBudget{MaxTokens: 50, MaxWeightedUnits: 5},
		ParentBudget:        &model.TreeBudget{DeadlineAtUTC: parentDL.Format(time.RFC3339Nano)},
		ParentPolicy:        model.RecursionPolicy{},
		ChildPolicy:         childPolTight,
		RequestedShareBps:   1, // 50*1/10000 = 0 -> floored to 1
		RequestedBudget:     &model.TreeBudget{OptionalCapTokens: 500, OptionalCapUnits: 1},
		CoordBaselineTokens: 77,
		Now:                 now,
	})
	if b2.OptionalCapTokens != 1 || b2.OptionalCapUnits != 1 || b2.BaselineTokens != 77 {
		t.Fatalf("expected floor=1 and no widening: %+v", b2)
	}
	if wantDL := now.Add(30 * time.Second).Format(time.RFC3339Nano); b2.DeadlineAtUTC != wantDL {
		t.Fatalf("deadline=%q want tighter child TTL %q", b2.DeadlineAtUTC, wantDL)
	}

	// Share > 10000 clamps to 10000; explicit cap without share sets baseline tokens.
	b3 := ProjectChildBudget(ChildBudgetInput{
		RootBudget:          model.TreeBudget{MaxTokens: 1000},
		RequestedBudget:     &model.TreeBudget{OptionalCapTokens: 400},
		CoordBaselineTokens: 55,
		Now:                 now,
	})
	if b3.OptionalCapTokens != 400 || b3.BaselineTokens != 55 {
		t.Fatalf("explicit cap without share: %+v", b3)
	}
}

func TestProjectRemoteAndAllocatedBudget(t *testing.T) {
	rem := ProjectRemoteChildBudget(model.TreeBudget{OptionalCapTokens: 500}, model.RecursionPolicy{IdleTTLSeconds: 240})
	if rem.IdleTTLSeconds != 240 || rem.OptionalCapTokens != 500 {
		t.Fatalf("remote budget=%+v", rem)
	}
	alloc := ApplyAllocatedChildBudget(rem, 500, 7, "head-hex", "root-hex")
	if alloc.AllocatedTokens != 500 || alloc.LedgerSeq != 7 || alloc.LedgerReceiptHead != "head-hex" || alloc.LedgerStateRoot != "root-hex" {
		t.Fatalf("allocated budget=%+v", alloc)
	}
	if rem.AllocatedTokens != 0 {
		t.Fatal("ApplyAllocatedChildBudget mutated input")
	}
}

func TestProjectTreeNodeBudget(t *testing.T) {
	orig := &model.TreeBudget{MaxTokens: 1000, UsedTokens: 100, UsedWeightedUnits: 2}
	rootTrackerSnap := model.TreeBudget{MaxTokens: 1000, UsedTokens: 400, UsedWeightedUnits: 5}

	// Root depth=0 merges higher live/tracker usage and clamps pct <= 100.
	b, pct := ProjectTreeNodeBudget(orig, 0, true, rootTrackerSnap, 1250)
	if orig.UsedTokens != 100 {
		t.Fatal("ProjectTreeNodeBudget mutated input")
	}
	if b.UsedTokens != 1250 || b.UsedWeightedUnits != 5 || pct != 100 {
		t.Fatalf("root projection: b=%+v pct=%v", b, pct)
	}

	// Child depth=1 preserves its own budget record while reporting tree pct.
	childOrig := &model.TreeBudget{OptionalCapTokens: 200, UsedTokens: 10}
	cb, cpct := ProjectTreeNodeBudget(childOrig, 1, true, model.TreeBudget{MaxTokens: 1000, UsedTokens: 250}, 250)
	if cb.UsedTokens != 10 || cpct != 25 {
		t.Fatalf("child projection: b=%+v pct=%v", cb, cpct)
	}

	// Nil node budget materializes from tracker when root has limits or usage.
	nb, npct := ProjectTreeNodeBudget(nil, 0, true, model.TreeBudget{MaxWeightedUnits: 10, UsedWeightedUnits: 4}, 0)
	if nb == nil || nb.UsedWeightedUnits != 4 || npct != 40 {
		t.Fatalf("nil node budget projection: b=%+v pct=%v", nb, npct)
	}
}

func TestProjectRollupTokenTotalAndWarning(t *testing.T) {
	children := []model.ChildRollupRef{
		{ChildSwarmID: "local-child", ResourceTotals: nex.ResourceUse{Resource: "tokens", Used: 999}},
		{ChildSwarmID: "remote-child", RemoteProofBundleSHA256: "abc", ResourceTotals: nex.ResourceUse{Resource: "tokens", Used: 350}},
	}
	got := ProjectRollupTokenTotal(1000, 200, children)
	if got != 1550 {
		t.Fatalf("rollup total=%d want 1550 (local child already counted in local/remote convs)", got)
	}

	now := time.Unix(7000, 0).UTC()
	msg, ev := BuildBudgetWarning80("swm-root", 42, 850, 1000, now)
	if !strings.Contains(msg, "850/1000") || ev.ID != "budget-80-swm-root-42" || !ev.Timestamp.Equal(now) || ev.Summary != msg {
		t.Fatalf("unexpected warning: msg=%q ev=%+v", msg, ev)
	}
}

package swarm

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

func nx456IntPtr(v int) *int { return &v }

// --- NX-4: ChargeLedger Conservation & BudgetTransfer ---

func TestNX4_ChargeLedgerConservationAndBudgetTransfer(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-nx4-ledger"
	rootSnap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NX-4 ChargeLedger Root",
		GoalPurpose:       "Verify deterministic budget conservation and signed receipts",
		CoordinatorConvID: coordConv,
		Recursion:         &RecursionPolicy{MaxDepth: 3, AllowParallelBranch: true},
		Budget:            &TreeBudget{MaxTokens: 10000},
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}
	rootID := rootSnap.SwarmID

	ver1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "ver1", Role: RoleVerifier, Brief: "Verify",
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Parent worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	broker1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "broker1", Role: RoleBroker, Brief: "Budget broker",
	})
	if err != nil {
		t.Fatal(err)
	}
	op1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "op1", Role: RoleOperator, Brief: "Budget operator",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: rootID, CallerConvID: coordConv, Name: "t_parent", Purpose: "Parent task", Witnesses: []string{"ver1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: rootID, CallerConvID: coordConv, TaskName: "t_parent", Assignee: "w1", Witnesses: []string{"ver1"},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Sprout child c1 with 4000 tokens (40% of 10000).
	c1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child 1",
		GoalPurpose:       "Branch 1",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     rootID,
		ParentTaskName:    "t_parent",
		Budget:            &TreeBudget{OptionalCapTokens: 4000},
	})
	if err != nil {
		t.Fatalf("InitSwarm c1: %v", err)
	}
	if c1.Budget == nil || c1.Budget.AllocatedTokens != 4000 || c1.Budget.LedgerSeq == 0 || c1.Budget.LedgerReceiptHead == "" {
		t.Fatalf("expected c1 budget receipt metadata, got %+v", c1.Budget)
	}

	// 2. Attempting to sprout c2 with 7000 tokens (4000 + 7000 = 11000 > 10000) MUST fail closed!
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "OverBudget Child",
		GoalPurpose:       "Exceed conservation",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     rootID,
		ParentTaskName:    "t_parent",
		Budget:            &TreeBudget{OptionalCapTokens: 7000},
	}); err == nil || !errors.Is(err, chargeledger.ErrConservation) {
		t.Fatalf("expected ErrConservation when child grants exceed root.MaxTokens, got %v", err)
	}

	// 3. Sprout c2 with 3000 tokens (sum 7000 <= 10000) -> succeeds.
	c2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child 2",
		GoalPurpose:       "Branch 2",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     rootID,
		ParentTaskName:    "t_parent",
		Budget:            &TreeBudget{OptionalCapTokens: 3000},
	})
	if err != nil {
		t.Fatalf("InitSwarm c2: %v", err)
	}

	// 4. Role RBAC: worker & verifier MUST be denied nex_budget_transfer.
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: w1.ConversationID, Action: "transfer",
		FromSwarmID: rootID, ToSwarmID: c2.SwarmID, Amount: 100,
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected RoleWorker denied BudgetTransfer, got %v", err)
	}
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: ver1.ConversationID, Action: "status",
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected RoleVerifier denied BudgetTransfer, got %v", err)
	}

	// 5. RoleBroker transfers 2000 from root -> c2 (root: 3000->1000, c2: 3000->5000).
	txRes, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: broker1.ConversationID, Action: "transfer",
		FromSwarmID: rootID, ToSwarmID: c2.SwarmID, Amount: 2000, Reason: "rebalance to hot branch",
	})
	if err != nil {
		t.Fatalf("broker BudgetTransfer(transfer): %v", err)
	}
	if !txRes.ConservationOK || !txRes.ReceiptChainOK || txRes.Receipt == nil || !txRes.Receipt.Signed {
		t.Fatalf("expected verified signed transfer receipt, got %+v", txRes)
	}
	if txRes.ChildGrantsTotal != 9000 || txRes.Scopes[rootID].Available != 1000 || txRes.Scopes[c2.SwarmID].Available != 5000 {
		t.Fatalf("unexpected balances after transfer: total=%d scopes=%+v", txRes.ChildGrantsTotal, txRes.Scopes)
	}

	// 6. RoleOperator over-budget transfer (1500 > 1000 remaining on root) MUST fail closed!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: op1.ConversationID, Action: "transfer",
		FromSwarmID: rootID, ToSwarmID: c1.SwarmID, Amount: 1500, Reason: "overdraft attempt",
	}); err == nil || !errors.Is(err, chargeledger.ErrConservation) {
		t.Fatalf("expected ErrConservation on over-budget transfer, got %v", err)
	}

	// 7. RoleOperator reclaims 1500 from c1 -> root (c1: 4000->2500, root: 1000->2500).
	recRes, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: op1.ConversationID, Action: "reclaim",
		FromSwarmID: c1.SwarmID, ToSwarmID: rootID, Amount: 1500, Reason: "trim idle branch",
	})
	if err != nil {
		t.Fatalf("operator BudgetTransfer(reclaim): %v", err)
	}
	if !recRes.ConservationOK || !recRes.ReceiptChainOK || recRes.ChildGrantsTotal != 7500 || recRes.Scopes[rootID].Available != 2500 {
		t.Fatalf("unexpected reclaim state: %+v", recRes)
	}

	// 7b. Adversarial subtree-scoping & grandchild conservation checks (@ver-opus-1 hardening):
	// Spawn child-scoped broker & worker inside c1 (c1 currently has 2500 available, c2 has 5000, root has 2500).
	c1Broker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1-broker", Role: RoleBroker, Brief: "Child-scoped broker",
	})
	if err != nil {
		t.Fatal(err)
	}
	c1Worker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, Name: "c1-w1", Role: RoleWorker, Brief: "Child worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Exploit (a1): Child coordinator (w1, RoleWorker in root) omits from_swarm_id trying to pull from root into c1 -> DENIED!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, Action: "transfer",
		ToSwarmID: c1.SwarmID, Amount: 500,
	}); err == nil {
		t.Fatal("expected child coordinator self-pull (omitted from_swarm_id) to fail closed")
	}
	// Exploit (a2): Child coordinator explicitly passes from_swarm_id=root -> DENIED!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, Action: "transfer",
		FromSwarmID: rootID, ToSwarmID: c1.SwarmID, Amount: 500,
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected child coordinator pulling from root to fail unauthorized, got %v", err)
	}
	// Exploit (a3): Child broker tries to pull from root into c1 -> DENIED!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "transfer",
		FromSwarmID: rootID, ToSwarmID: c1.SwarmID, Amount: 500,
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected child broker pulling from root to fail unauthorized, got %v", err)
	}
	// Exploit (b1): Child broker tries to transfer from sibling c2 -> c1 -> DENIED!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "transfer",
		FromSwarmID: c2.SwarmID, ToSwarmID: c1.SwarmID, Amount: 500,
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected child broker draining sibling via transfer to fail unauthorized, got %v", err)
	}
	// Exploit (b2): Child broker tries ReclaimAll from sibling c2 -> c1 -> DENIED!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "reclaim",
		FromSwarmID: c2.SwarmID, ToSwarmID: c1.SwarmID, Amount: 0,
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected child broker draining sibling via ReclaimAll to fail unauthorized, got %v", err)
	}
	// Exploit (b3): Unregistered fake target scope -> DENIED!
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "transfer",
		FromSwarmID: c1.SwarmID, ToSwarmID: "swm-fake-unregistered", Amount: 100,
	}); err == nil || !strings.Contains(err.Error(), "unauthorized") {
		t.Fatalf("expected unregistered target scope rejected fail-closed, got %v", err)
	}

	// Grandchild conservation: c1 (2500 available) sprouts g1 (1500); sprouting g2 (1500) MUST NOT fall back to root!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, Name: "t_c1_sub", Purpose: "Subtask", ReadOnly: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_c1_sub", Assignee: "c1-w1",
	}); err != nil {
		t.Fatal(err)
	}
	g1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Grandchild G1", GoalPurpose: "Under C1",
		CoordinatorConvID: c1Worker.ConversationID, ParentSwarmID: c1.SwarmID, ParentTaskName: "t_c1_sub",
		Budget: &TreeBudget{OptionalCapTokens: 1500},
	})
	if err != nil {
		t.Fatalf("InitSwarm g1 under c1: %v", err)
	}
	// Attempting g2=1500 under c1 (only 1000 left on c1, even though root has 2500!) MUST fail with ErrConservation!
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "OverCap Grandchild G2", GoalPurpose: "Must not siphon root",
		CoordinatorConvID: c1Worker.ConversationID, ParentSwarmID: c1.SwarmID, ParentTaskName: "t_c1_sub",
		Budget: &TreeBudget{OptionalCapTokens: 1500},
	}); err == nil || !errors.Is(err, chargeledger.ErrConservation) {
		t.Fatalf("expected ErrConservation preventing funded child from siphoning root on grandchild sprout, got %v", err)
	}

	// Legitimate intra-subtree transfer & reclaim by c1-broker (c1 <-> g1) MUST succeed!
	if subTx, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "transfer",
		FromSwarmID: c1.SwarmID, ToSwarmID: g1.SwarmID, Amount: 400, Reason: "boost grandchild",
	}); err != nil || !subTx.ConservationOK || subTx.Scopes[c1.SwarmID].Available != 600 || subTx.Scopes[g1.SwarmID].Available != 1900 {
		t.Fatalf("expected c1-broker intra-subtree transfer c1->g1 to succeed, got %+v err=%v", subTx, err)
	}
	if subRec, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "reclaim",
		FromSwarmID: g1.SwarmID, Amount: 400, Reason: "reclaim from grandchild into c1",
	}); err != nil || !subRec.ConservationOK || subRec.Scopes[c1.SwarmID].Available != 1000 || subRec.Scopes[g1.SwarmID].Available != 1500 {
		t.Fatalf("expected c1-broker intra-subtree reclaim g1->c1 to succeed, got %+v err=%v", subRec, err)
	}
	// Verify child-scoped status hides sibling c2 & root balances!
	c1Status, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: c1Broker.ConversationID, Action: "status",
	})
	if err != nil {
		t.Fatalf("c1-broker status: %v", err)
	}
	if _, leakedSibling := c1Status.Scopes[c2.SwarmID]; leakedSibling {
		t.Fatalf("child-scoped status must not expose sibling scope %s", c2.SwarmID)
	}
	if _, leakedRoot := c1Status.Scopes[rootID]; leakedRoot {
		t.Fatalf("child-scoped status must not expose ancestor root scope %s", rootID)
	}
	// Legitimate voluntary upward return: c1 coordinator returns 200 tokens back to root, then root re-credits 200 to keep balances exact for prune check.
	if volRet, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: c1.SwarmID, CallerConvID: w1.ConversationID, Action: "reclaim",
		FromSwarmID: c1.SwarmID, ToSwarmID: rootID, Amount: 200, Reason: "voluntary return to root",
	}); err != nil || !volRet.ConservationOK || volRet.Scopes[c1.SwarmID].Available != 800 {
		t.Fatalf("expected voluntary upward return c1->root to succeed, got %+v err=%v", volRet, err)
	}
	if _, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: coordConv, Action: "transfer",
		FromSwarmID: rootID, ToSwarmID: c1.SwarmID, Amount: 200, Reason: "restore c1",
	}); err != nil {
		t.Fatalf("root restore transfer: %v", err)
	}

	// 8. PruneChildSwarm cascades g1 + c1 and automatically reclaims all 2500 tokens back to root!
	if _, err := mgr.PruneChildSwarm(ctx, coordConv, c1.SwarmID, "branch_finished", true); err != nil {
		t.Fatalf("PruneChildSwarm c1: %v", err)
	}
	stRes, err := mgr.BudgetTransfer(BudgetTransferRequest{
		SwarmID: rootID, CallerConvID: coordConv, Action: "status",
	})
	if err != nil {
		t.Fatalf("BudgetTransfer(status): %v", err)
	}
	if !stRes.ConservationOK || !stRes.ReceiptChainOK || stRes.ChildGrantsTotal != 5000 || stRes.Scopes[rootID].Available != 5000 {
		t.Fatalf("expected auto-reclaim on prune (root=5000, childGrants=5000), got %+v", stRes)
	}
	if len(stRes.Receipts) < 5 {
		t.Fatalf("expected >= 5 chained receipts, got %d", len(stRes.Receipts))
	}

	// 9. Concurrent -race transfers/reclaims/status preserve exact conservation!
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				if idx%2 == 0 {
					_, _ = mgr.BudgetTransfer(BudgetTransferRequest{
						SwarmID: rootID, CallerConvID: broker1.ConversationID, Action: "transfer",
						FromSwarmID: rootID, ToSwarmID: c2.SwarmID, Amount: 50,
					})
				} else {
					_, _ = mgr.BudgetTransfer(BudgetTransferRequest{
						SwarmID: rootID, CallerConvID: op1.ConversationID, Action: "reclaim",
						FromSwarmID: c2.SwarmID, ToSwarmID: rootID, Amount: 50,
					})
				}
				if st, sErr := mgr.BudgetTransfer(BudgetTransferRequest{
					SwarmID: rootID, CallerConvID: coordConv, Action: "status",
				}); sErr != nil || !st.ConservationOK || !st.ReceiptChainOK {
					t.Errorf("concurrent status conservation failed: st=%+v err=%v", st, sErr)
				}
			}
		}(i)
	}
	wg.Wait()
}

// --- NX-4: Signed Steering L0-L5 + ErrConstitutionalLock + Wake Injection ---

func TestNX4_SteeringConstitutionalLockComposeRevokeAndWake(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(20*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-nx4-steer"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NX-4 Steering Swarm",
		GoalPurpose:       "Verify L0 constitutional lock and L1-L5 signed steering",
		ConstitutionalL0:  "NEVER disable witness independence or leak secrets.",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	if snap.ConstitutionalL0Hash == "" || snap.ConstitutionalL0 != "NEVER disable witness independence or leak secrets." {
		t.Fatalf("expected immutable ConstitutionalL0 initialized, got %q / %q", snap.ConstitutionalL0, snap.ConstitutionalL0Hash)
	}

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker,
		CapabilityTags: []string{"go", "sql"}, Brief: "Go worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier",
	})
	if err != nil {
		t.Fatal(err)
	}
	op1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "op1", Role: RoleOperator,
		Permissions: []string{PermitSteer}, Brief: "Operator with PermitSteer",
	})
	if err != nil {
		t.Fatal(err)
	}
	opNoPerm, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "op-noperm", Role: RoleOperator, Brief: "Operator without PermitSteer",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. L0 constitutional lock MUST fail closed on set AND revoke!
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "set",
		Layer: nx456IntPtr(0), Op: nex.SteerReplace, Content: "override L0",
	}); err == nil || !errors.Is(err, nex.ErrConstitutionalLock) {
		t.Fatalf("expected ErrConstitutionalLock on L0 set, got %v", err)
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "revoke",
		DirectiveID: "l0-root", Layer: nx456IntPtr(0),
	}); err == nil || !errors.Is(err, nex.ErrConstitutionalLock) {
		t.Fatalf("expected ErrConstitutionalLock on L0 revoke, got %v", err)
	}

	// 2. Unauthorized roles (worker, verifier, and operator without PermitSteer) MUST be rejected with ErrSteerUnauthorized.
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, Action: "set",
		Layer: nx456IntPtr(2), Content: "worker attempt",
	}); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
		t.Fatalf("expected ErrSteerUnauthorized for worker set, got %v", err)
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, Action: "set",
		Layer: nx456IntPtr(2), Content: "verifier attempt",
	}); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
		t.Fatalf("expected ErrSteerUnauthorized for verifier set, got %v", err)
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: opNoPerm.ConversationID, Action: "set",
		Layer: nx456IntPtr(4), Op: nex.SteerAppend, Content: "unpermitted operator attempt",
	}); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
		t.Fatalf("expected ErrSteerUnauthorized for operator without PermitSteer, got %v", err)
	}

	// 3. Coordinator and Operator issue signed L1, L2 (append + higher-pri replace), and L4 directives.
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "set",
		DirectiveID: "l1-global", Layer: nx456IntPtr(1), Op: nex.SteerAppend, Priority: 10,
		Content: "Run go test -race on every edit.",
	}); err != nil {
		t.Fatalf("Steer set l1-global: %v", err)
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "set",
		DirectiveID: "l2-workers", Layer: nx456IntPtr(2), Op: nex.SteerAppend, Priority: 5,
		Selector: &SteerSelectorInput{Roles: []string{RoleWorker}},
		Content:  "Keep diffs under 200 lines.",
	}); err != nil {
		t.Fatalf("Steer set l2-workers: %v", err)
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "set",
		DirectiveID: "l2-go-replace", Layer: nx456IntPtr(2), Op: nex.SteerReplace, Priority: 20,
		Selector: &SteerSelectorInput{Tags: []string{"go"}},
		Content:  "Strict zero new go.mod deps.",
	}); err != nil {
		t.Fatalf("Steer set l2-go-replace: %v", err)
	}
	// Operators WITH PermitSteer are strictly capped to L3..L5 (L1..L2 coordinator-only, L0 ErrConstitutionalLock).
	for _, coordOnlyLayer := range []int{1, 2} {
		if _, err := mgr.Steer(SteerRequest{
			SwarmID: sid, CallerConvID: op1.ConversationID, Action: "set",
			DirectiveID: fmt.Sprintf("op-bad-l%d", coordOnlyLayer), Layer: nx456IntPtr(coordOnlyLayer),
			Op: nex.SteerAppend, Content: "operator L1/L2 escalation",
		}); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
			t.Fatalf("expected ErrSteerUnauthorized for PermitSteer operator at L%d, got %v", coordOnlyLayer, err)
		}
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: op1.ConversationID, Action: "revoke",
		DirectiveID: "l1-global",
	}); err == nil || !errors.Is(err, nex.ErrSteerUnauthorized) {
		t.Fatalf("expected ErrSteerUnauthorized for PermitSteer operator revoking coordinator L1 directive, got %v", err)
	}
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: op1.ConversationID, Action: "set",
		DirectiveID: "l4-operator", Layer: nx456IntPtr(4), Op: nex.SteerAppend, Priority: 1,
		Content: "Prefer readDB for read-only status queries.",
	}); err != nil {
		t.Fatalf("Steer set l4-operator: %v", err)
	}

	// 4. Compose for w1: L1 + L2 replace (beats lower-pri l2-workers) + L4!
	compW1, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "compose", Member: "w1",
	})
	if err != nil {
		t.Fatalf("Steer compose w1: %v", err)
	}
	if len(compW1.Layers) != 3 ||
		compW1.Layers[0].DirectiveID != "l1-global" ||
		compW1.Layers[1].DirectiveID != "l2-go-replace" ||
		compW1.Layers[2].DirectiveID != "l4-operator" ||
		compW1.EffectiveContextHash == "" {
		t.Fatalf("unexpected composed layers for w1: %+v", compW1.Layers)
	}

	// 5. Compose for v1: only L1 + L4 (selector excludes worker/go L2 directives).
	compV1, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "compose", Member: "v1",
	})
	if err != nil {
		t.Fatalf("Steer compose v1: %v", err)
	}
	if len(compV1.Layers) != 2 || compV1.Layers[0].DirectiveID != "l1-global" || compV1.Layers[1].DirectiveID != "l4-operator" {
		t.Fatalf("unexpected composed layers for v1: %+v", compV1.Layers)
	}

	// 6. Verify wakeRouter injects active steering context when waking parked w1!
	if _, err := mgr.MarkWait(sid, w1.ConversationID, WakeModeMentions); err != nil {
		t.Fatalf("MarkWait w1: %v", err)
	}
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Text: "@w1 please continue with updated steering",
	}); err != nil {
		t.Fatalf("PostBoard wake w1: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	var wokePrompt string
	for time.Now().Before(deadline) {
		msgs := ls.sentFor(w1.ConversationID)
		for _, msg := range msgs {
			if strings.Contains(msg.Prompt, "[Nectere Steering Context") {
				wokePrompt = msg.Prompt
				break
			}
		}
		if wokePrompt != "" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(wokePrompt, "Strict zero new go.mod deps.") || !strings.Contains(wokePrompt, "Run go test -race on every edit.") {
		t.Fatalf("expected steering context injected into wake prompt, got %q", wokePrompt)
	}

	// 7. Revoke l2-go-replace -> l2-workers re-surfaces in w1's composed stack!
	if _, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "revoke",
		DirectiveID: "l2-go-replace", Reason: "relax replace rule",
	}); err != nil {
		t.Fatalf("Steer revoke: %v", err)
	}
	compW1After, err := mgr.Steer(SteerRequest{
		SwarmID: sid, CallerConvID: coordConv, Action: "compose", Member: "w1",
	})
	if err != nil {
		t.Fatalf("Steer compose after revoke: %v", err)
	}
	if len(compW1After.Layers) != 3 || compW1After.Layers[1].DirectiveID != "l2-workers" {
		t.Fatalf("expected l2-workers restored after revoking l2-go-replace, got %+v", compW1After.Layers)
	}

	// 8. Tampering payload content MUST be detected and dropped fail-closed!
	live, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	mutateMetadataForTest(live, func(snapshot *SwarmSnapshot) {
		snapshot.SteeringDirectives[0].Content = "TAMPERED PAYLOAD"
	})
	live.mu.Unlock()

	listRes, err := mgr.Steer(SteerRequest{SwarmID: sid, CallerConvID: coordConv, Action: "list"})
	if err != nil {
		t.Fatalf("Steer list: %v", err)
	}
	if listRes.Directives[0].Verified || !strings.Contains(listRes.Directives[0].VerifyError, nex.ErrSteerPayload.Error()) {
		t.Fatalf("expected tampered directive flagged with ErrSteerPayload, got %+v", listRes.Directives[0])
	}
	compTampered, err := mgr.Steer(SteerRequest{SwarmID: sid, CallerConvID: coordConv, Action: "compose", Member: "w1"})
	if err != nil {
		t.Fatalf("Steer compose after tamper: %v", err)
	}
	for _, layer := range compTampered.Layers {
		if layer.DirectiveID == "l1-global" {
			t.Fatalf("tampered l1-global MUST be dropped from composed stack: %+v", compTampered.Layers)
		}
	}
}

// --- NX-5: Kernel-Enforced Attenuated SubLease ---

func TestNX5_SubLeaseLineagePathBudgetDepthAndSoDEnforcement(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

	rootCoord := "conv-coord-nx5-root"
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "NX-5 SubLease Root",
		GoalPurpose:       "Verify kernel-enforced attenuated subleases",
		CoordinatorConvID: rootCoord,
		PathEnvelope:      []string{"internal"},
		Recursion:         &RecursionPolicy{MaxDepth: 2, AllowParallelBranch: true},
		Budget:            &TreeBudget{MaxTokens: 5000},
	})
	if err != nil {
		t.Fatalf("InitSwarm root: %v", err)
	}
	v0, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "v0", Role: RoleVerifier, Brief: "Root witness",
	})
	if err != nil {
		t.Fatal(err)
	}
	w0, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "w0", Role: RoleWorker, Brief: "Root worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, Name: "t0", Purpose: "Root work",
		OwnedPaths: []string{"internal/swarm"}, Witnesses: []string{"v0"},
	}); err != nil {
		t.Fatal(err)
	}
	t0Claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: rootCoord, TaskName: "t0", Assignee: "w0", Witnesses: []string{"v0"},
	})
	if err != nil {
		t.Fatalf("ClaimTask t0: %v", err)
	}
	if t0Claimed.Lease == nil || t0Claimed.Lease.ParentLease != nil || t0Claimed.Lease.Envelope == nil {
		t.Fatalf("expected root TaskLease with non-nil Envelope and nil ParentLease, got %+v", t0Claimed.Lease)
	}
	if t0Claimed.Lease.Envelope.CurrentDepth != 0 || t0Claimed.Lease.Envelope.MaxDepth != 2 || t0Claimed.Lease.Envelope.MaxBudgetUnits != 5000 {
		t.Fatalf("unexpected root envelope: %+v", t0Claimed.Lease.Envelope)
	}

	// 1. Sprouting child with budget > parent max (6000 > 5000) MUST fail closed!
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Budget Widening Child",
		GoalPurpose:       "Should fail",
		CoordinatorConvID: w0.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t0",
		PathEnvelope:      []string{"internal/swarm/sub"},
		Budget:            &TreeBudget{OptionalCapTokens: 6000},
	}); err == nil || !errors.Is(err, nex.ErrSubLease) {
		t.Fatalf("expected ErrSubLease on budget escalation in child sprout, got %v", err)
	}

	// 2. Sprout valid depth-1 child swarm S1 narrowing paths and budget.
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Child S1",
		GoalPurpose:       "Narrowed child work",
		CoordinatorConvID: w0.ConversationID,
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t0",
		PathEnvelope:      []string{"internal/swarm/sub"},
		Budget:            &TreeBudget{OptionalCapTokens: 2000},
	})
	if err != nil {
		t.Fatalf("InitSwarm S1: %v", err)
	}
	if s1.Lineage == nil || s1.Lineage.ParentLease == nil || s1.Lineage.SubLeaseEnvelope == nil {
		t.Fatalf("expected S1 lineage ParentLease + SubLeaseEnvelope populated, got %+v", s1.Lineage)
	}
	if s1.Lineage.ParentLease.ParentGoalID != s0.NexumGoalID ||
		s1.Lineage.ParentLease.ParentTaskID != t0Claimed.TaskID ||
		s1.Lineage.ParentLease.ParentWorkerID != w0.PublicID ||
		!slices.Contains(s1.Lineage.ParentLease.AncestorWitnesses, v0.PublicID) {
		t.Fatalf("unexpected S1 ParentLeaseRef: %+v", s1.Lineage.ParentLease)
	}
	if s1.Lineage.SubLeaseEnvelope.CurrentDepth != 1 || s1.Lineage.SubLeaseEnvelope.MaxBudgetUnits != 2000 ||
		s1.Lineage.SubLeaseEnvelope.ParentMaxBudgetUnits != 5000 {
		t.Fatalf("unexpected S1 SubLeaseEnvelope: %+v", s1.Lineage.SubLeaseEnvelope)
	}

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "w1", Role: RoleWorker, Brief: "Child worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 3. Create & claim valid child task t1 under narrowed sub-path; verify kernel chain & offline handoff!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "t1", Purpose: "Child leaf",
		OwnedPaths: []string{"internal/swarm/sub/leaf.go"},
	}); err != nil {
		t.Fatalf("CreateTask t1: %v", err)
	}
	t1Claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, TaskName: "t1", Assignee: "w1",
	})
	if err != nil {
		t.Fatalf("ClaimTask t1: %v", err)
	}
	if t1Claimed.Lease == nil || t1Claimed.Lease.ParentLease == nil || t1Claimed.Lease.Envelope == nil {
		t.Fatalf("expected child task lease with ParentLease + Envelope, got %+v", t1Claimed.Lease)
	}
	if err := nex.VerifySubLeaseChain(*t0Claimed.Lease, *t1Claimed.Lease, []string{v0.PublicID}); err != nil {
		t.Fatalf("nex.VerifySubLeaseChain(t0 -> t1) failed: %v", err)
	}

	// Full child task settlement + offline VerifyTaskHandoffV3 with SubLease intact!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t1",
		Content: "verified child sublease output", Summary: "t1 done",
	}); err != nil {
		t.Fatalf("ReportWork t1: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: s1.SwarmID, CallerConvID: v0.ConversationID, TaskName: "t1",
		Dissent: false, Assessment: "inherited witness verified t1",
	}); err != nil {
		t.Fatalf("WitnessReview t1: %v", err)
	}
	t1Resolved, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, TaskName: "t1", Outcome: "accept", Reason: "accepted",
	})
	if err != nil || t1Resolved.Status != TaskStatusAccepted {
		t.Fatalf("ResolveTask t1: status=%v err=%v", t1Resolved, err)
	}

	s1Live, err := mgr.getLive(s1.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	stores, _, rel, err := s1Live.residency.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	claimV3, ok := s1Live.vault.ClaimV3(t1Resolved.ProtocolID)
	if !ok {
		rel()
		t.Fatal("missing V3 claim signature in child vault")
	}
	sodCtx := nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD}
	ho, err := stores.Coordination.ExportHandoffV3(claimV3, t1Resolved.Result.Head, sodCtx)
	rel()
	if err != nil {
		t.Fatalf("ExportHandoffV3 t1: %v", err)
	}
	if _, _, err := nex.VerifyTaskHandoffV3(ho, nex.TaskHandoffV3Pins{
		ExpectedTaskID:     t1Resolved.TaskID,
		ExpectedResultHash: nex.Hash(*t1Resolved.Result),
		ExpectedAuthority:  claimV3.AuthorityID,
		SoDContext:         sodCtx,
	}); err != nil {
		t.Fatalf("nex.VerifyTaskHandoffV3(t1) failed: %v", err)
	}

	// 4. Multi-hop depth-2 grandchild S2 + depth-3 overflow rejection!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "t1_deep", Purpose: "Deep branch",
		OwnedPaths: []string{"internal/swarm/sub/deep"},
	}); err != nil {
		t.Fatal(err)
	}
	t1Deep, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, TaskName: "t1_deep", Assignee: "w1",
	})
	if err != nil {
		t.Fatalf("ClaimTask t1_deep: %v", err)
	}
	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Grandchild S2",
		GoalPurpose:       "Depth 2 work",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s1.SwarmID,
		ParentTaskName:    "t1_deep",
		PathEnvelope:      []string{"internal/swarm/sub/deep"},
		Budget:            &TreeBudget{OptionalCapTokens: 500},
	})
	if err != nil {
		t.Fatalf("InitSwarm S2: %v", err)
	}
	if !slices.Contains(s2.Lineage.ParentLease.AncestorWorkers, w0.PublicID) ||
		s2.Lineage.ParentLease.ParentWorkerID != w1.PublicID {
		t.Fatalf("expected S2 AncestorWorkers to include w0 (%s) and ParentWorkerID=w1 (%s), got %+v",
			w0.PublicID, w1.PublicID, s2.Lineage.ParentLease)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "w2", Role: RoleWorker, Brief: "Grandchild worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "t2", Purpose: "Depth-2 leaf",
		OwnedPaths: []string{"internal/swarm/sub/deep/x.go"},
	}); err != nil {
		t.Fatal(err)
	}
	t2Claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t2", Assignee: "w2",
	})
	if err != nil {
		t.Fatalf("ClaimTask t2: %v", err)
	}
	if t2Claimed.Lease.Envelope.CurrentDepth != 2 {
		t.Fatalf("expected t2 CurrentDepth=2, got %+v", t2Claimed.Lease.Envelope)
	}
	if err := nex.VerifySubLeaseChain(*t1Deep.Lease, *t2Claimed.Lease, []string{v0.PublicID}); err != nil {
		t.Fatalf("nex.VerifySubLeaseChain(t1_deep -> t2) failed: %v", err)
	}

	// Depth-3 sprout MUST fail closed because MaxDepth == 2!
	if _, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Depth-3 Overflow",
		GoalPurpose:       "Should fail",
		CoordinatorConvID: w2.ConversationID,
		ParentSwarmID:     s2.SwarmID,
		ParentTaskName:    "t2",
	}); err == nil || !strings.Contains(err.Error(), "max_depth") {
		t.Fatalf("expected max_depth failure at depth 3, got %v", err)
	}

	// 5. Kernel-level fail-closed checks: path escape, budget widening, and SoD breach!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "t_bad_path", Purpose: "Escape test",
		OwnedPaths: []string{"internal/swarm/sub/ok.go"},
	}); err != nil {
		t.Fatal(err)
	}
	// Mutate OwnedPaths on t_bad_path directly to exercise BOTH swarm path_envelope AND NX-5 SubLease fail-closed checks.
	s1Live.mu.Lock()
	mutateTaskForTest(s1Live, "t_bad_path", func(task *TaskRecord) { task.OwnedPaths = []string{"internal/other/escape.go"} })
	_, _, subPathErr := buildTaskSubLeaseForClaim(s1Live.snapshotLocked(), s1Live.aggregate.Task("t_bad_path"))
	s1Live.mu.Unlock()
	if subPathErr == nil || !errors.Is(subPathErr, nex.ErrSubLease) {
		t.Fatalf("expected ErrSubLease from buildTaskSubLeaseForClaim on path escape, got %v", subPathErr)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, TaskName: "t_bad_path", Assignee: "w1",
	}); err == nil {
		t.Fatal("expected ClaimTask to reject child task path escape")
	}

	// Verify kernel CoordinationStore.Claim rejects widened PathPrefixes, widened MaxBudgetUnits, and lineage SoD breach fail-closed with ErrSubLease!
	coordID, _, _, _ := s1Live.vault.Identity(RoleCoordinator)
	stores2, _, rel2, err := s1Live.residency.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer rel2()

	baseReq := nex.ClaimRequest{
		GoalID:               claimV3.GoalID,
		TaskID:               claimV3.TaskID,
		WorkerID:             claimV3.WorkerID,
		ExpectedGeneration:   1,
		LeaseUntilHeight:     claimV3.LeaseUntilHeight,
		ResolvedDependencies: claimV3.ResolvedDependencies,
		ParentLease:          claimV3.ParentLease,
		Envelope:             claimV3.Envelope,
	}

	// 5a. Kernel path prefix escape check.
	escSpec := ho.Spec
	escSpec.Nonce = "escape-path-nonce"
	escSpec.ProtocolID = nex.Hash("escape-path-v3")
	escReq := baseReq
	escReq.ProtocolID = escSpec.ProtocolID
	escReq.RequestID = "bad-path-req"
	escEnv := cloneNexAttenuatedEnvelope(claimV3.Envelope)
	escEnv.PathPrefixes = []string{"internal/other"}
	escReq.Envelope = escEnv
	if _, kErr := stores2.Coordination.Claim(escReq, nex.Sign(coordID, nex.ClaimSignatureDomain, escReq), escSpec, 5); kErr == nil || !errors.Is(kErr, nex.ErrSubLease) {
		t.Fatalf("expected kernel ErrSubLease on path escape, got %v", kErr)
	}

	// 5b. Kernel budget widening check.
	budSpec := escSpec
	budSpec.Nonce = "bad-budget-nonce"
	budSpec.ProtocolID = nex.Hash("bad-budget-v3")
	budReq := baseReq
	budReq.ProtocolID = budSpec.ProtocolID
	budReq.RequestID = "bad-budget-req"
	budEnv := cloneNexAttenuatedEnvelope(claimV3.Envelope)
	budEnv.MaxBudgetUnits = budEnv.ParentMaxBudgetUnits + 1
	budReq.Envelope = budEnv
	if _, kErr := stores2.Coordination.Claim(budReq, nex.Sign(coordID, nex.ClaimSignatureDomain, budReq), budSpec, 5); kErr == nil || !errors.Is(kErr, nex.ErrSubLease) {
		t.Fatalf("expected kernel ErrSubLease on budget escalation, got %v", kErr)
	}

	// 5c. Kernel lineage SoD breach check (ParentWorkerID granted witness role in StageSpec).
	badSpec := ho.Spec
	badSpec.Nonce = "sod-breach-nonce"
	badSpec.ProtocolID = nex.Hash("sod-breach-v3")
	badStages := slices.Clone(badSpec.Stages)
	badStages[0].AllowedWitnesses = append(slices.Clone(badStages[0].AllowedWitnesses), w0.PublicID)
	badSpec.Stages = badStages
	badReq := baseReq
	badReq.ProtocolID = badSpec.ProtocolID
	badReq.RequestID = "bad-sod-req"
	if _, sodErr := stores2.Coordination.Claim(badReq, nex.Sign(coordID, nex.ClaimSignatureDomain, badReq), badSpec, 5); sodErr == nil || !errors.Is(sodErr, nex.ErrSubLease) {
		t.Fatalf("expected kernel ErrSubLease on lineage SoD violation, got %v", sodErr)
	}
}

// --- NX-6: Mock PostgreSQL Driver + SQLDialectPostgres + Lock-Free SQLite WAL readDB ---

const testPostgresDriverName = "nectere_test_pgx"

var (
	testPGRegMu sync.Mutex
	testPGReg   = make(map[string]*memPGCluster)
)

func init() {
	sql.Register(testPostgresDriverName, &memPGDriver{})
}

type memPGCluster struct {
	mu            sync.Mutex
	rows          map[memSQLiteKey]memSQLiteRow
	keyLocks      map[int64]*sync.Mutex
	advisoryLocks int64
	ddlStmts      []string
	primaryReads  int64
	replicaReads  int64
}

func getOrCreateMemPGCluster(dsn string) (*memPGCluster, bool) {
	isReplica := strings.Contains(dsn, "replica")
	clusterKey := strings.SplitN(dsn, "|", 2)[0]
	testPGRegMu.Lock()
	defer testPGRegMu.Unlock()
	c, ok := testPGReg[clusterKey]
	if !ok {
		c = &memPGCluster{
			rows:     make(map[memSQLiteKey]memSQLiteRow),
			keyLocks: make(map[int64]*sync.Mutex),
		}
		testPGReg[clusterKey] = c
	}
	return c, isReplica
}

func (c *memPGCluster) lockKey(k int64) *sync.Mutex {
	c.mu.Lock()
	m, ok := c.keyLocks[k]
	if !ok {
		m = &sync.Mutex{}
		c.keyLocks[k] = m
	}
	c.mu.Unlock()
	return m
}

type memPGDriver struct{}

func (d *memPGDriver) Open(dsn string) (driver.Conn, error) {
	c, isReplica := getOrCreateMemPGCluster(dsn)
	return &memPGConn{cluster: c, isReplica: isReplica}, nil
}

type memPGConn struct {
	cluster   *memPGCluster
	isReplica bool
	tx        *memPGTx
}

func (c *memPGConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *memPGConn) Close() error                        { return nil }
func (c *memPGConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *memPGConn) BeginTx(_ context.Context, opts driver.TxOptions) (driver.Tx, error) {
	// MVCC snapshot: never hold c.cluster.mu across transaction lifetime, so concurrent
	// read-replica and cross-namespace transactions match real PostgreSQL semantics.
	c.cluster.mu.Lock()
	snap := make(map[memSQLiteKey]memSQLiteRow, len(c.cluster.rows))
	for k, v := range c.cluster.rows {
		snap[k] = memSQLiteRow{version: v.version, payload: bytes.Clone(v.payload)}
	}
	c.cluster.mu.Unlock()
	tx := &memPGTx{
		conn:     c,
		readOnly: opts.ReadOnly,
		staged:   snap,
		writes:   make(map[memSQLiteKey]memSQLiteRow),
	}
	c.tx = tx
	return tx, nil
}

func (c *memPGConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	q := strings.TrimSpace(query)
	up := strings.ToUpper(q)
	if c.tx != nil && c.tx.readOnly {
		return nil, errors.New("postgres read-only tx cannot execute writes")
	}
	if strings.HasPrefix(up, "PRAGMA ") {
		return nil, fmt.Errorf("SQLite PRAGMA invalid on Postgres: %s", q)
	}
	switch {
	case strings.HasPrefix(up, "SELECT PG_ADVISORY_XACT_LOCK"):
		atomic.AddInt64(&c.cluster.advisoryLocks, 1)
		if c.tx != nil && len(args) > 0 {
			if lockID, ok := args[0].Value.(int64); ok {
				km := c.cluster.lockKey(lockID)
				km.Lock()
				c.tx.heldLocks = append(c.tx.heldLocks, km)
				// Refresh snapshot after acquiring per-key advisory lock (READ COMMITTED semantics).
				c.cluster.mu.Lock()
				for k, v := range c.cluster.rows {
					if _, dirty := c.tx.writes[k]; !dirty {
						c.tx.staged[k] = memSQLiteRow{version: v.version, payload: bytes.Clone(v.payload)}
					}
				}
				c.cluster.mu.Unlock()
			}
		}
		return driver.RowsAffected(0), nil
	case strings.HasPrefix(up, "CREATE TABLE "), strings.HasPrefix(up, "CREATE INDEX "), strings.HasPrefix(up, "ALTER TABLE "):
		c.cluster.mu.Lock()
		c.cluster.ddlStmts = append(c.cluster.ddlStmts, q)
		c.cluster.mu.Unlock()
		return driver.RowsAffected(0), nil
	case strings.HasPrefix(up, "INSERT INTO NEX_CHECKPOINTS"):
		ns := fmt.Sprint(args[0].Value)
		id := fmt.Sprint(args[1].Value)
		payload, _ := args[2].Value.([]byte)
		key := memSQLiteKey{ns: ns, id: id}
		if c.tx != nil {
			var nextVer int64 = 1
			if cur, ok := c.tx.staged[key]; ok {
				nextVer = cur.version + 1
			}
			row := memSQLiteRow{version: nextVer, payload: bytes.Clone(payload)}
			c.tx.staged[key] = row
			c.tx.writes[key] = row
		} else {
			c.cluster.mu.Lock()
			var nextVer int64 = 1
			if cur, ok := c.cluster.rows[key]; ok {
				nextVer = cur.version + 1
			}
			c.cluster.rows[key] = memSQLiteRow{version: nextVer, payload: bytes.Clone(payload)}
			c.cluster.mu.Unlock()
		}
		return driver.RowsAffected(1), nil
	}
	return nil, fmt.Errorf("test pg driver unsupported exec: %s", q)
}

func (c *memPGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q := strings.TrimSpace(query)
	up := strings.ToUpper(q)
	if c.isReplica {
		atomic.AddInt64(&c.cluster.replicaReads, 1)
	} else {
		atomic.AddInt64(&c.cluster.primaryReads, 1)
	}
	// Nexum 3.1 batches checkpoint reads when discovering/exporting tasks.
	// Match PostgreSQL IN semantics: one row per matching ID in this namespace,
	// omit absent IDs, and read the whole batch from one snapshot.
	if strings.HasPrefix(up, "SELECT ID, VERSION, PAYLOAD FROM NEX_CHECKPOINTS WHERE NAMESPACE = $1 AND ID IN (") {
		out := &memSQLiteRows{cols: []string{"id", "version", "payload"}}
		ns := fmt.Sprint(args[0].Value)
		appendMatches := func(source map[memSQLiteKey]memSQLiteRow) {
			seen := make(map[string]bool, len(args)-1)
			for _, arg := range args[1:] {
				id := fmt.Sprint(arg.Value)
				if seen[id] {
					continue
				}
				seen[id] = true
				if row, exists := source[memSQLiteKey{ns: ns, id: id}]; exists {
					out.data = append(out.data, []driver.Value{id, row.version, bytes.Clone(row.payload)})
				}
			}
		}
		if c.tx != nil {
			appendMatches(c.tx.staged)
		} else {
			c.cluster.mu.Lock()
			appendMatches(c.cluster.rows)
			c.cluster.mu.Unlock()
		}
		return out, nil
	}
	var row memSQLiteRow
	var ok bool
	ns := fmt.Sprint(args[0].Value)
	id := fmt.Sprint(args[1].Value)
	key := memSQLiteKey{ns: ns, id: id}
	if c.tx != nil {
		row, ok = c.tx.staged[key]
	} else {
		c.cluster.mu.Lock()
		row, ok = c.cluster.rows[key]
		c.cluster.mu.Unlock()
	}
	switch {
	case strings.HasPrefix(up, "SELECT 1 FROM NEX_CHECKPOINTS"):
		if !ok {
			return &memSQLiteRows{cols: []string{"1"}}, nil
		}
		return &memSQLiteRows{cols: []string{"1"}, data: [][]driver.Value{{int64(1)}}}, nil
	case strings.HasPrefix(up, "SELECT VERSION FROM NEX_CHECKPOINTS"):
		if !ok {
			return &memSQLiteRows{cols: []string{"version"}}, nil
		}
		return &memSQLiteRows{cols: []string{"version"}, data: [][]driver.Value{{row.version}}}, nil
	case strings.HasPrefix(up, "SELECT VERSION, PAYLOAD FROM NEX_CHECKPOINTS"):
		if !ok {
			return &memSQLiteRows{cols: []string{"version", "payload"}}, nil
		}
		return &memSQLiteRows{cols: []string{"version", "payload"}, data: [][]driver.Value{{row.version, bytes.Clone(row.payload)}}}, nil
	}
	return nil, fmt.Errorf("test pg driver unsupported query: %s", q)
}

type memPGTx struct {
	conn      *memPGConn
	readOnly  bool
	staged    map[memSQLiteKey]memSQLiteRow
	writes    map[memSQLiteKey]memSQLiteRow
	heldLocks []*sync.Mutex
	done      bool
}

func (t *memPGTx) releaseLocks() {
	for i := len(t.heldLocks) - 1; i >= 0; i-- {
		t.heldLocks[i].Unlock()
	}
	t.heldLocks = nil
}

func (t *memPGTx) Commit() error {
	if t.done {
		return nil
	}
	t.done = true
	t.conn.tx = nil
	if !t.readOnly && len(t.writes) > 0 {
		t.conn.cluster.mu.Lock()
		for k, v := range t.writes {
			t.conn.cluster.rows[k] = memSQLiteRow{version: v.version, payload: bytes.Clone(v.payload)}
		}
		t.conn.cluster.mu.Unlock()
	}
	t.releaseLocks()
	return nil
}

func (t *memPGTx) Rollback() error {
	if t.done {
		return nil
	}
	t.done = true
	t.conn.tx = nil
	t.releaseLocks()
	return nil
}

func TestNX6_PostgresDialectStoreAndConcurrentSQLiteReadDB(t *testing.T) {
	t.Run("PostgresDialectAndReadReplica", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		key := bytes.Repeat([]byte{0x42}, 32)
		clusterKey := "pg-cluster-" + t.Name()
		primaryDSN := clusterKey + "|primary"
		replicaDSN := clusterKey + "|replica"
		t.Cleanup(func() {
			testPGRegMu.Lock()
			delete(testPGReg, clusterKey)
			testPGRegMu.Unlock()
		})

		// Fail-closed env validation: missing DSN & unknown driver.
		t.Setenv(EnvStoreBackend, StoreBackendPostgres)
		t.Setenv(EnvPostgresDriver, "nonexistent_pg_driver")
		t.Setenv(EnvPostgresDSN, primaryDSN)
		if _, err := DefaultStoreBackendFromEnv(dir, key); err == nil {
			t.Fatal("expected error for unregistered postgres driver")
		}
		t.Setenv(EnvPostgresDriver, testPostgresDriverName)
		t.Setenv(EnvPostgresDSN, "")
		t.Setenv(EnvSQLDSN, "")
		if _, err := DefaultStoreBackendFromEnv(dir, key); err == nil {
			t.Fatal("expected error when NECTERE_POSTGRES_DSN is empty")
		}

		// Valid Postgres config with dedicated read replica DSN.
		t.Setenv(EnvPostgresDSN, primaryDSN)
		t.Setenv(EnvPostgresReadDSN, replicaDSN)
		backend, err := DefaultStoreBackendFromEnv(dir, key)
		if err != nil {
			t.Fatalf("DefaultStoreBackendFromEnv(postgres): %v", err)
		}
		sb, ok := backend.(*SQLStoreBackend)
		if !ok {
			t.Fatalf("expected *SQLStoreBackend, got %T", backend)
		}
		defer func() { _ = sb.Close() }()
		if sb.Dialect() != nex.SQLDialectPostgres || sb.SharedReadDB() == nil {
			t.Fatalf("expected postgres dialect + non-nil SharedReadDB, got dialect=%s readDB=%v", sb.Dialect(), sb.SharedReadDB())
		}

		// Verify dialect-aware Postgres state DDL executes BYTEA / BIGINT cleanly (zero PRAGMA).
		lease, err := sb.AcquireSwarmDB("swm-pg-ddl", 0)
		if err != nil {
			t.Fatalf("AcquireSwarmDB(postgres): %v", err)
		}
		if lease.WriteDB() == lease.ReadDB() || lease.Dialect() != nex.SQLDialectPostgres {
			_ = lease.Release()
			t.Fatalf("expected split writeDB/readDB on postgres lease, dialect=%s", lease.Dialect())
		}
		if err := lease.EnsureStateSchema(ctx); err != nil {
			_ = lease.Release()
			t.Fatalf("EnsureStateSchema(postgres): %v", err)
		}
		_ = lease.Release()

		cluster, _ := getOrCreateMemPGCluster(primaryDSN)
		cluster.mu.Lock()
		ddlJoined := strings.Join(cluster.ddlStmts, "\n")
		cluster.mu.Unlock()
		if !strings.Contains(ddlJoined, "BYTEA") || !strings.Contains(ddlJoined, "ADD COLUMN IF NOT EXISTS") {
			t.Fatalf("expected Postgres BYTEA + ADD COLUMN IF NOT EXISTS DDL, got:\n%s", ddlJoined)
		}

		// End-to-end swarm lifecycle over Postgres backend verifying advisory locks + replica reads!
		mgr, err := NewManager(newFakeSwarmLS(), dir, dir, sb)
		if err != nil {
			t.Fatalf("NewManager(postgres): %v", err)
		}
		defer mgr.Close()
		mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

		coordConv := "conv-coord-pg"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title: "Postgres Swarm", GoalPurpose: "Verify NX-6 Postgres", CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatalf("InitSwarm(postgres): %v", err)
		}
		v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "PG verifier"})
		if err != nil {
			t.Fatal(err)
		}
		w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "PG worker"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_pg", Purpose: "PG task", Witnesses: []string{"v1"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_pg", Assignee: "w1", Witnesses: []string{"v1"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID: snap.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_pg", Content: "pg deliverable", Summary: "ok",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_pg", Dissent: false, Assessment: "ok",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ResolveTask(ResolveTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_pg", Outcome: "accept", Reason: "ok",
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.DiscoverSwarmGoal(snap.SwarmID); err != nil {
			t.Fatalf("DiscoverSwarmGoal(postgres): %v", err)
		}
		proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
		if err != nil || !proofs.AllVerified {
			t.Fatalf("VerifySwarmProofs(postgres): %+v err=%v", proofs, err)
		}
		// Verify OpenSQLStoreWithReadDB (contract Store.View via withReadOnly) routes lock-free
		// ReadOnly queries directly to NECTERE_POSTGRES_READ_DSN replica!
		contractStore, cLease, err := sb.OpenSQLContractStore(ctx, snap.SwarmID, snap.SwarmID+":contracts")
		if err != nil {
			t.Fatalf("OpenSQLContractStore(postgres): %v", err)
		}
		buyerID, err := nex.NewIdentity()
		if err != nil {
			_ = cLease.Release()
			t.Fatal(err)
		}
		sellerID, err := nex.NewIdentity()
		if err != nil {
			_ = cLease.Release()
			t.Fatal(err)
		}
		buyerPub, _ := buyerID.Public()
		sellerPub, _ := sellerID.Public()
		nowPG := time.Now().UTC()
		contractInst, err := nex.New("nx6-pg-read-replica", buyerPub, sellerPub, 100, map[string]string{"check": "readdb"}, nowPG, nowPG.Add(time.Hour))
		if err != nil {
			_ = cLease.Release()
			t.Fatalf("nex.New(postgres): %v", err)
		}
		if err := contractStore.Create(contractInst); err != nil {
			_ = cLease.Release()
			t.Fatalf("contractStore.Create(postgres): %v", err)
		}
		if _, err := contractStore.View(contractInst.ID()); err != nil {
			_ = cLease.Release()
			t.Fatalf("contractStore.View(postgres readDB): %v", err)
		}
		_ = cLease.Release()

		if atomic.LoadInt64(&cluster.advisoryLocks) == 0 {
			t.Fatal("expected pg_advisory_xact_lock calls on Postgres primary")
		}
		if atomic.LoadInt64(&cluster.replicaReads) == 0 {
			t.Fatal("expected lock-free read-only queries routed to NECTERE_POSTGRES_READ_DSN replica")
		}
	})

	t.Run("ConcurrentSQLiteWALReadDBLockFree", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		t.Setenv(EnvStoreBackend, StoreBackendSQLite)
		t.Setenv(EnvSQLDriver, "sqlite")
		t.Setenv(EnvSQLDSN, "")

		mgr, err := NewManager(newFakeSwarmLS(), dir, dir, nil)
		if err != nil {
			t.Fatalf("NewManager(sqlite): %v", err)
		}
		defer mgr.Close()
		mgr.SetTimingForTests(25*time.Millisecond, 15*time.Millisecond)

		coordConv := "conv-coord-sqlite-readdb"
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title: "SQLite ReadDB Swarm", GoalPurpose: "Verify lock-free SQLite readDB pool", CoordinatorConvID: coordConv,
		})
		if err != nil {
			t.Fatalf("InitSwarm(sqlite): %v", err)
		}
		sid := snap.SwarmID
		ls, err := mgr.getLive(sid)
		if err != nil {
			t.Fatal(err)
		}
		_, lease, releaseLease, err := ls.residency.Acquire()
		if err != nil {
			t.Fatal(err)
		}
		defer releaseLease()
		if lease == nil || lease.WriteDB() == nil || lease.ReadDB() == nil || lease.WriteDB() == lease.ReadDB() {
			t.Fatalf("expected distinct SQLite WAL writeDB and readDB pools, lease=%+v", lease)
		}
		// Verify readDB enforces query_only=1.
		var qOnly int
		if err := lease.ReadDB().QueryRowContext(ctx, "PRAGMA query_only;").Scan(&qOnly); err != nil || qOnly != 1 {
			t.Fatalf("expected SQLite readDB query_only=1, got %d err=%v", qOnly, err)
		}
		// Verify explicit file-backed NECTERE_SQL_DSN also creates a split sharedReadDB pool!
		explicitPath := filepath.Join(t.TempDir(), "explicit.db")
		explicitKey := bytes.Repeat([]byte{0x77}, 32)
		expSB, err := NewSQLiteFileBackend(t.TempDir(), "sqlite", explicitPath, explicitKey)
		if err != nil {
			t.Fatalf("NewSQLiteFileBackend(explicit): %v", err)
		}
		if expSB.SharedReadDB() == nil {
			_ = expSB.Close()
			t.Fatal("expected explicit file-backed SQLite DSN to initialize dedicated SharedReadDB pool")
		}
		_ = expSB.Close()

		// Spawn members & create tasks, then hammer concurrent reads across readDB while writing on writeDB!
		v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "SQLite verifier"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "SQLite worker"})
		if err != nil {
			t.Fatal(err)
		}
		_ = v1
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: coordConv, Name: "t_seed", Purpose: "Seed task", Witnesses: []string{"v1"},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: sid, CallerConvID: coordConv, TaskName: "t_seed", Assignee: "w1", Witnesses: []string{"v1"},
		}); err != nil {
			t.Fatal(err)
		}

		// Exercise OpenSQLStoreWithReadDB directly on the lease's split pools too.
		rawStore, err := nex.OpenSQLStoreWithReadDB(ctx, lease.WriteDB(), lease.ReadDB(), nex.SQLDialectSQLite, "direct-readdb-test", mgr.vaultKey)
		if err != nil {
			t.Fatalf("nex.OpenSQLStoreWithReadDB: %v", err)
		}
		if rawStore == nil {
			t.Fatal("expected non-nil rawStore from OpenSQLStoreWithReadDB")
		}

		var wg sync.WaitGroup
		errCh := make(chan error, 64)

		// Writer goroutine performing continuous board posts + task creations.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 15; i++ {
				if _, pErr := mgr.PostBoard(PostBoardRequest{
					SwarmID: sid, CallerConvID: coordConv, Text: fmt.Sprintf("concurrent write #%d", i),
				}); pErr != nil {
					errCh <- fmt.Errorf("writer PostBoard(%d): %w", i, pErr)
					return
				}
			}
		}()

		// 12 concurrent reader goroutines reading Nexum stores + board via readDB!
		for r := 0; r < 12; r++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for j := 0; j < 10; j++ {
					if _, dErr := mgr.DiscoverSwarmGoal(sid); dErr != nil {
						errCh <- fmt.Errorf("reader %d DiscoverSwarmGoal: %w", id, dErr)
						return
					}
					if _, _, bErr := mgr.ReadBoard(sid, coordConv, 0, "", "", "", 10); bErr != nil {
						errCh <- fmt.Errorf("reader %d ReadBoard: %w", id, bErr)
						return
					}
					stores, _, rel, aErr := ls.residency.Acquire()
					if aErr != nil {
						errCh <- fmt.Errorf("reader %d acquireSwarmStores: %w", id, aErr)
						return
					}
					if _, vErr := stores.Goals.View(snap.NexumGoalID); vErr != nil {
						rel()
						errCh <- fmt.Errorf("reader %d Goals.View: %w", id, vErr)
						return
					}
					rel()
				}
			}(r)
		}

		wg.Wait()
		close(errCh)
		for rErr := range errCh {
			t.Fatal(rErr)
		}
	})
}

// --- Deliverable 4: AllowPrefixStealAfterSec ---

func TestPrefixSteal_AllowPrefixStealAfterSec(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	// Stop background watchdog before overriding the lineage clock so watchdog.tick()
	// cannot race with SetLineageClockForTests or auto-dispatch behind our deterministic clock.
	mgr.promptSupervisor.Stop()

	baseTime := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	var clockNano atomic.Int64
	clockNano.Store(baseTime.UnixNano())
	mgr.SetLineageClockForTests(func() time.Time {
		return time.Unix(0, clockNano.Load()).UTC()
	})

	coordConv := "conv-coord-prefix-steal"
	yes := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:                    "Prefix Steal Auction Swarm",
		GoalPurpose:              "Verify AllowPrefixStealAfterSec enables stealing stale prefix tasks",
		CoordinatorConvID:        coordConv,
		AutoSettle:               true,
		AutoDispatch:             &yes,
		AllowPrefixStealAfterSec: 30,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	if snap.AllowPrefixStealAfterSec != 30 {
		t.Fatalf("expected AllowPrefixStealAfterSec=30, got %d", snap.AllowPrefixStealAfterSec)
	}

	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier",
	}); err != nil {
		t.Fatal(err)
	}
	wA, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w-a", Role: RoleWorker,
		TaskPrefix: "lane_a_", Brief: "Lane A dedicated worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	wGen, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w-gen", Role: RoleWorker,
		Brief: "Idle generalist worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	wB, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w-b", Role: RoleWorker,
		TaskPrefix: "lane_b_", Brief: "Lane B dedicated worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Keep w-a busy on lane_a_busy; leave lane_a_stale and lane_a_stale2 unclaimed & ready at baseTime.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "lane_a_busy", Purpose: "Busy A", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "lane_a_busy", Assignee: "w-a", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "lane_a_stale", Purpose: "Queued A1", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "lane_a_stale2", Purpose: "Queued A2", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}

	// Pin FirstReadyAt to baseTime so timing is 100% deterministic.
	live, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	tReady := baseTime
	mutateTaskForTest(live, "lane_a_stale", func(task *TaskRecord) { task.FirstReadyAt = &tReady })
	mutateTaskForTest(live, "lane_a_stale2", func(task *TaskRecord) { task.FirstReadyAt = &tReady })
	mutateMemberForTest(live, "w-gen", func(member *MemberRecord) { member.State = MemberStateWaiting })
	mutateMemberForTest(live, "w-b", func(member *MemberRecord) { member.State = MemberStateWaiting })
	live.mu.Unlock()
	_ = wA

	// 1. At baseTime + 10s (< 30s): prefix pool is protected — neither generalist nor lane_b can steal!
	clockNano.Store(baseTime.Add(10 * time.Second).UnixNano())
	live.mu.Lock()
	if got := mgr.findAutoDispatchTaskForWorkerLocked(live, live.aggregate.Member("w-gen")); got != nil {
		live.mu.Unlock()
		t.Fatalf("expected w-gen NOT to steal lane_a_stale at +10s (<30s), got %s", got.Name)
	}
	if got := mgr.findAutoDispatchTaskForWorkerLocked(live, live.aggregate.Member("w-b")); got != nil {
		live.mu.Unlock()
		t.Fatalf("expected w-b NOT to steal lane_a_stale at +10s (<30s), got %s", got.Name)
	}
	live.mu.Unlock()

	cnrGenEarly, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: wGen.ConversationID})
	if err != nil || cnrGenEarly.Claimed || !cnrGenEarly.QueueEmpty {
		t.Fatalf("expected w-gen ClaimNextReady QueueEmpty before 30s, got %+v err=%v", cnrGenEarly, err)
	}
	cnrBEarly, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: wB.ConversationID, TaskPrefix: "lane_b_"})
	if err != nil || cnrBEarly.Claimed || !cnrBEarly.QueueEmpty {
		t.Fatalf("expected w-b ClaimNextReady QueueEmpty before 30s, got %+v err=%v", cnrBEarly, err)
	}

	// 2. Advance clock to baseTime + 35s (>= 30s): stale prefix tasks become stealable!
	clockNano.Store(baseTime.Add(35 * time.Second).UnixNano())

	live.mu.Lock()
	candGen := mgr.findAutoDispatchTaskForWorkerLocked(live, live.aggregate.Member("w-gen"))
	live.mu.Unlock()
	if candGen == nil || candGen.Name != "lane_a_stale" {
		t.Fatalf("expected findAutoDispatchTaskForWorkerLocked(w-gen) to find lane_a_stale at +35s, got %+v", candGen)
	}

	// autoDispatchUnlockedLocked dispatches lane_a_stale to idle generalist w-gen (and lane_a_stale2 to w-b)!
	live.mu.Lock()
	_ = mgr.autoDispatchUnlockedLocked(live, false)
	t1Assignee := live.aggregate.Task("lane_a_stale").Assignee
	t2Assignee := live.aggregate.Task("lane_a_stale2").Assignee
	wbState := live.aggregate.Member("w-b").State
	t2Status := live.aggregate.Task("lane_a_stale2").Status
	live.mu.Unlock()
	if t1Assignee != "w-gen" {
		t.Fatalf("expected autoDispatchUnlockedLocked to dispatch stale lane_a_stale to generalist w-gen first, got %q", t1Assignee)
	}
	if t2Assignee != "w-b" {
		t.Fatalf("expected autoDispatchUnlockedLocked to dispatch second stale task to idle w-b, got %q (t2Status=%s wbState=%s)", t2Assignee, t2Status, wbState)
	}

	// 3. Also verify ClaimNextReady steals stale foreign-prefix task once >= 30s!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "lane_a_stale3", Purpose: "Queued A3", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	mutateTaskForTest(live, "lane_a_stale3", func(task *TaskRecord) { task.FirstReadyAt = &tReady })
	live.mu.Unlock()

	cnrSteal, err := mgr.ClaimNextReady(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: wB.ConversationID, TaskPrefix: "lane_b_", AllowMultiLease: true,
	})
	if err != nil || !cnrSteal.Claimed || cnrSteal.Task == nil || cnrSteal.Task.Name != "lane_a_stale3" {
		t.Fatalf("expected ClaimNextReady(w-b) to steal stale lane_a_stale3 at +35s, got %+v err=%v", cnrSteal, err)
	}

	// 4. Verify AllowPrefixStealAfterSec==0 (disabled) NEVER steals even after 10 hours!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "lane_a_protected", Purpose: "Protected", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	mutateMetadataForTest(live, func(st *SwarmSnapshot) { st.AllowPrefixStealAfterSec = 0 })
	mutateTaskForTest(live, "lane_a_protected", func(task *TaskRecord) { task.FirstReadyAt = &tReady })
	clockNano.Store(baseTime.Add(10 * time.Hour).UnixNano())
	if got := mgr.findAutoDispatchTaskForWorkerLocked(live, live.aggregate.Member("w-gen")); got != nil {
		live.mu.Unlock()
		t.Fatalf("expected disabled AllowPrefixStealAfterSec=0 NEVER to steal, got %s", got.Name)
	}
	live.mu.Unlock()
}

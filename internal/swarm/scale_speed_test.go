package swarm

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

func newSpeedTestManager(t *testing.T) (*Manager, *fakeSwarmLS) {
	t.Helper()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetTimingForTests(15*time.Millisecond, 10*time.Millisecond)
	return mgr, ls
}

func sentPromptsFor(ls *fakeSwarmLS, convID string) []string {
	msgs := ls.sentFor(convID)
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.Prompt)
	}
	return out
}

func TestAutoSettleUnanimousApproveAndAutoDispatch(t *testing.T) {
	mgr, ls := newSpeedTestManager(t)
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Auto-Settle Pipeline Test",
		GoalPurpose:       "Verify zero-coordinator auto-settlement and prefix-routed auto-dispatch",
		CoordinatorConvID: "coord-auto-1",
		AutoSettle:        true,
		MaxAutoRework:     2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if !snap.AutoSettle || !snap.AutoDispatch || snap.MaxAutoRework != 2 {
		t.Fatalf("unexpected auto_settle config: %+v", snap)
	}

	_, err = mgr.CreateTasksBatch(snap.SwarmID, "coord-auto-1", []CreateTaskRequest{
		{Name: "m1", Purpose: "Build m1", AcceptanceCriteria: "m1 done", Witnesses: []string{"ver-1"}},
		{Name: "m2", Purpose: "Build m2", AcceptanceCriteria: "m2 done", Witnesses: []string{"ver-1"}},
		{
			Name:               "integ_a",
			Purpose:            "Integrate m1+m2",
			AcceptanceCriteria: "integ_a done",
			Witnesses:          []string{"ver-1"},
			DependsOn:          []PendingTaskDep{{TaskName: "m1"}, {TaskName: "m2"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	_, err = mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-auto-1",
		Members: []SpawnMemberRequest{
			{Name: "ver-1", Role: RoleVerifier, Brief: "Verify", StartParked: true},
			{Name: "w1", Role: RoleWorker, Brief: "Build m1", TaskName: "m1"},
			{Name: "w2", Role: RoleWorker, Brief: "Build m2", TaskName: "m2"},
			{Name: "integ-1", Role: RoleWorker, Brief: "Integrate", TaskPrefix: "integ_", StartParked: true},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}

	mems := mgr.GetSwarmOrNil(snap.SwarmID)
	w1Conv := mems.Members["w1"].ConversationID
	w2Conv := mems.Members["w2"].ConversationID
	v1Conv := mems.Members["ver-1"].ConversationID
	integConv := mems.Members["integ-1"].ConversationID

	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w1Conv, TaskName: "m1", Content: "m1 output", Summary: "m1 ok"}); err != nil {
		t.Fatalf("ReportWork m1: %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w2Conv, TaskName: "m2", Content: "m2 output", Summary: "m2 ok"}); err != nil {
		t.Fatalf("ReportWork m2: %v", err)
	}
	// Park w1 so we verify integ_a prefers TaskPrefix="integ_" over unprefixed idle w1!
	if _, err := mgr.MarkWait(snap.SwarmID, w1Conv, WakeModeMentions); err != nil {
		t.Fatalf("MarkWait w1: %v", err)
	}

	// Single batch witness review approves m1 & m2 -> auto-settles BOTH, unlocks integ_a, and auto-dispatches integ_a to @integ-1!
	batchRes, err := mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1Conv,
		Reviews: []WitnessReviewRequest{
			{TaskName: "m1", Dissent: false, Assessment: "verified m1"},
			{TaskName: "m2", Dissent: false, Assessment: "verified m2"},
		},
	})
	if err != nil {
		t.Fatalf("WitnessReviewBatch: %v", err)
	}
	if len(batchRes.Reviewed) != 2 {
		t.Fatalf("expected 2 reviewed, got %d (errors=%v)", len(batchRes.Reviewed), batchRes.Errors)
	}

	st, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("swarm missing")
	}
	if st.Tasks["m1"].Status != TaskStatusAccepted || st.Tasks["m2"].Status != TaskStatusAccepted {
		t.Fatalf("expected m1 & m2 auto-accepted, got m1=%s m2=%s", st.Tasks["m1"].Status, st.Tasks["m2"].Status)
	}
	if st.Tasks["integ_a"].Status != TaskStatusActive || st.Tasks["integ_a"].Assignee != "integ-1" {
		t.Fatalf("expected integ_a auto-dispatched to @integ-1, got status=%s assignee=%s", st.Tasks["integ_a"].Status, st.Tasks["integ_a"].Assignee)
	}

	// Coordinator must NOT have been woken yet (swarm is not complete!).
	time.Sleep(60 * time.Millisecond)
	coordSent := sentPromptsFor(ls, "coord-auto-1")
	if len(coordSent) != 0 {
		t.Fatalf("expected 0 coordinator wakes before swarm completion, got %d: %v", len(coordSent), coordSent)
	}
	// @integ-1 MUST have been woken with its auto-dispatched lease!
	var integSent []string
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		integSent = sentPromptsFor(ls, integConv)
		if len(integSent) > 0 && strings.Contains(integSent[len(integSent)-1], "integ_a") {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(integSent) == 0 || !strings.Contains(integSent[len(integSent)-1], "integ_a") {
		t.Fatalf("expected @integ-1 woken for integ_a, got: %v", integSent)
	}

	// Finish integ_a -> auto-accepts integ_a AND wakes @coordinator with SWARM COMPLETE!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: integConv, TaskName: "integ_a", Content: "integ_a output", Summary: "integ ok"}); err != nil {
		t.Fatalf("ReportWork integ_a: %v", err)
	}
	revRec, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: v1Conv, TaskName: "integ_a", Dissent: false, Assessment: "verified integ_a"})
	if err != nil {
		t.Fatalf("WitnessReview integ_a: %v", err)
	}
	if revRec.Status != TaskStatusAccepted {
		t.Fatalf("expected integ_a auto-accepted, got %s", revRec.Status)
	}

	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		coordSent = sentPromptsFor(ls, "coord-auto-1")
		if len(coordSent) >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(coordSent) != 1 || !strings.Contains(coordSent[0], "SWARM COMPLETE") {
		t.Fatalf("expected exactly 1 SWARM COMPLETE coordinator wake, got %d: %v", len(coordSent), coordSent)
	}

	// Verify all 3 Nexum TaskHandoffs cryptographically offline!
	proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmProofs: %v", err)
	}
	if !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 4 {
		t.Fatalf("expected 4/4 proofs verified offline, got %+v", proofs)
	}
}

func TestAutoSettleDualWitnessDissentAutoReworkAndEscalation(t *testing.T) {
	mgr, ls := newSpeedTestManager(t)
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Auto-Rework Dual Witness Test",
		GoalPurpose:       "Verify dual-witness auto-rework up to max_auto_rework and escalation beyond",
		CoordinatorConvID: "coord-auto-2",
		AutoSettle:        true,
		MaxAutoRework:     1, // gen 1 auto-reclaims to gen 2; gen 2 dissent escalates to coordinator!
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	_, err = mgr.CreateTask(CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       "coord-auto-2",
		Name:               "t1",
		Purpose:            "Build t1",
		AcceptanceCriteria: "Zero bugs",
		Witnesses:          []string{"ver-a", "ver-b"},
		DissentPolicy:      "block",
	})
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	_, err = mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-auto-2",
		Members: []SpawnMemberRequest{
			{Name: "ver-a", Role: RoleVerifier, Brief: "Anthropic reviewer", StartParked: true},
			{Name: "ver-b", Role: RoleVerifier, Brief: "Google reviewer", StartParked: true},
			{Name: "w1", Role: RoleWorker, Brief: "Build t1", TaskName: "t1"},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	st := mgr.GetSwarmOrNil(snap.SwarmID)
	w1Conv := st.Members["w1"].ConversationID
	vaConv := st.Members["ver-a"].ConversationID
	vbConv := st.Members["ver-b"].ConversationID

	// Gen 1 report -> ver-a dissents (1/2: must NOT resolve yet!), ver-b approves (2/2: auto-rejects & reclaims gen=2!).
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w1Conv, TaskName: "t1", Content: "buggy v1", Summary: "v1"}); err != nil {
		t.Fatalf("ReportWork gen1: %v", err)
	}
	r1, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: vaConv, TaskName: "t1", Dissent: true, Assessment: "bug in v1"})
	if err != nil {
		t.Fatalf("WitnessReview ver-a gen1: %v", err)
	}
	if r1.Status != TaskStatusReported || r1.Generation != 1 {
		t.Fatalf("1/2 dissent should stay reported gen=1, got status=%s gen=%d", r1.Status, r1.Generation)
	}
	r2, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: vbConv, TaskName: "t1", Dissent: false, Assessment: "looks ok to me"})
	if err != nil {
		t.Fatalf("WitnessReview ver-b gen1: %v", err)
	}
	if r2.Status != TaskStatusActive || r2.Generation != 2 {
		t.Fatalf("2/2 with blocking dissent should auto-reclaim gen=2 active, got status=%s gen=%d", r2.Status, r2.Generation)
	}
	time.Sleep(60 * time.Millisecond)
	if len(sentPromptsFor(ls, "coord-auto-2")) != 0 {
		t.Fatalf("expected 0 coordinator wakes on gen=1 auto-rework, got %v", sentPromptsFor(ls, "coord-auto-2"))
	}

	// Gen 2 report -> BOTH dissent -> generation 2 > max_auto_rework(1) -> must escalate to @coordinator!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: w1Conv, TaskName: "t1", Content: "still buggy v2", Summary: "v2"}); err != nil {
		t.Fatalf("ReportWork gen2: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: vaConv, TaskName: "t1", Dissent: true, Assessment: "still buggy"}); err != nil {
		t.Fatalf("WitnessReview ver-a gen2: %v", err)
	}
	r3, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: vbConv, TaskName: "t1", Dissent: true, Assessment: "confirmed bug"})
	if err != nil {
		t.Fatalf("WitnessReview ver-b gen2: %v", err)
	}
	if r3.Status != TaskStatusReviewed || r3.Generation != 2 {
		t.Fatalf("expected gen=2 dissent past max_auto_rework to remain reviewed for escalation, got status=%s gen=%d", r3.Status, r3.Generation)
	}
	var coordSent []string
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		coordSent = sentPromptsFor(ls, "coord-auto-2")
		if len(coordSent) >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(coordSent) != 1 || !strings.Contains(coordSent[0], "ESCALATED BLOCKING DISSENT") {
		t.Fatalf("expected urgent coordinator escalation on gen=2 dissent, got %v", coordSent)
	}
}

func (m *Manager) GetSwarmOrNil(swarmID string) *SwarmSnapshot {
	st, _ := m.GetSwarm(swarmID)
	return st
}

func TestCrossFamilyWitnessSelectionAndAutoModelTiering(t *testing.T) {
	mgr, ls := newSpeedTestManager(t)
	defer mgr.Close()
	catNow := time.Now()
	cat := makeFullCascadeTestCatalog(catNow)
	cat = append(cat, lsclient.ModelInfo{
		Label:         "Gemini Flash Next",
		ModelEnum:     "MODEL_TEST_FLASH_NEXT",
		BucketID:      BucketGeminiFlashNext,
		QuotaUnit:     "calls",
		QuotaCapacity: 20000,
		QuotaKnown:    true,
		QuotaPct:      95,
		AliasHints:    []string{"flash-next", "gemini-flash-next"},
		ResetTime:     catNow.Add(10 * time.Hour).UTC().Format(time.RFC3339),
	})
	setBucketQuota(cat, BucketGeminiFlash, 95.0, catNow.Add(10*time.Hour))
	ls.setModels(cat)

	// 1. Verify cross-family witness selection guarantees >=1 Anthropic + >=1 Google least-loaded across a 4-verifier pool!
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:                  "Cross-Family & Auto-Tier Test",
		GoalPurpose:            "Test cross-family dual witness pooling and width-aware auto model tiering",
		CoordinatorConvID:      "coord-xfam",
		AutoSettle:             true,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	_, err = mgr.CreateTasksBatch(snap.SwarmID, "coord-xfam", []CreateTaskRequest{
		{Name: "t1", Purpose: "Task 1", AcceptanceCriteria: "ok"},
		{Name: "t2", Purpose: "Task 2", AcceptanceCriteria: "ok"},
		{Name: "t3", Purpose: "Task 3", AcceptanceCriteria: "ok"},
		{Name: "t4", Purpose: "Task 4", AcceptanceCriteria: "ok"},
		{Name: "t5", Purpose: "Task 5", AcceptanceCriteria: "ok"},
		{Name: "t6", Purpose: "Task 6", AcceptanceCriteria: "ok"},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	// Spawn 4 verifiers with model="auto" (should alternate opus-high / hydrogen-high -> 2 Anthropic + 2 Google)
	// + 6 workers with model="auto" on untagged tasks (should ALL route to flash-next!).
	mems, err := mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-xfam",
		Members: []SpawnMemberRequest{
			{Name: "v1", Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true},
			{Name: "v2", Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true},
			{Name: "v3", Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true},
			{Name: "v4", Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true},
			{Name: "w1", Role: RoleWorker, Model: "auto", Brief: "Do t1", TaskName: "t1"},
			{Name: "w2", Role: RoleWorker, Model: "auto", Brief: "Do t2", TaskName: "t2"},
			{Name: "w3", Role: RoleWorker, Model: "auto", Brief: "Do t3", TaskName: "t3"},
			{Name: "w4", Role: RoleWorker, Model: "auto", Brief: "Do t4", TaskName: "t4"},
			{Name: "w5", Role: RoleWorker, Model: "auto", Brief: "Do t5", TaskName: "t5"},
			{Name: "w6", Role: RoleWorker, Model: "auto", Brief: "Do t6", TaskName: "t6"},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	if len(mems) != 10 {
		t.Fatalf("expected 10 spawned members, got %d", len(mems))
	}

	st := mgr.GetSwarmOrNil(snap.SwarmID)
	// Verify alternating verifier families (2 Anthropic + 2 Google).
	if st.Members["v1"].ModelFamily != "anthropic" || st.Members["v2"].ModelFamily != "google" ||
		st.Members["v3"].ModelFamily != "anthropic" || st.Members["v4"].ModelFamily != "google" {
		t.Fatalf("expected alternating anthropic/google verifiers, got v1=%s v2=%s v3=%s v4=%s",
			st.Members["v1"].ModelFamily, st.Members["v2"].ModelFamily, st.Members["v3"].ModelFamily, st.Members["v4"].ModelFamily)
	}
	// Verify untagged workers on untagged tasks default to flash-next regardless of width!
	for _, wn := range []string{"w1", "w2", "w3", "w4", "w5", "w6"} {
		if st.Members[wn].ModelRequested != "flash-next" {
			t.Fatalf("expected untagged wide worker @%s auto-tiered to flash-next, got %q", wn, st.Members[wn].ModelRequested)
		}
	}
	// Verify EVERY task got 2 witnesses: 1 Anthropic AND 1 Google, load-balanced across v1/v3 and v2/v4!
	loads := map[string]int{}
	for _, tn := range []string{"t1", "t2", "t3", "t4", "t5", "t6"} {
		wits := st.Tasks[tn].RequiredWitnesses
		if len(wits) != 2 {
			t.Fatalf("task %s expected 2 cross-family witnesses, got %v", tn, wits)
		}
		fams := map[string]bool{}
		for _, w := range wits {
			fams[st.Members[w].ModelFamily] = true
			loads[w]++
		}
		if !fams["anthropic"] || !fams["google"] {
			t.Fatalf("task %s missing dual-family coverage: wits=%v fams=%v", tn, wits, fams)
		}
	}
	for _, vn := range []string{"v1", "v2", "v3", "v4"} {
		if loads[vn] != 3 {
			t.Fatalf("expected perfectly balanced 3 tasks per verifier across 6 tasks, got loads=%v", loads)
		}
	}

	// 2. Verify narrow untagged batch (<=5 workers) defaults to flash-next!
	snap2, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:             "Narrow Auto-Tier Test",
		GoalPurpose:       "Test narrow <=5 untagged auto-tiering to flash-next",
		CoordinatorConvID: "coord-narrow",
	})
	if err != nil {
		t.Fatalf("InitSwarm narrow: %v", err)
	}
	narrowMems, err := mgr.SpawnMemberBatch(context.Background(), SpawnMemberBatchRequest{
		SwarmID:      snap2.SwarmID,
		CallerConvID: "coord-narrow",
		Name:         "deep",
		N:            3,
		Model:        "auto",
		Brief:        "Deep work",
	})
	if err != nil {
		t.Fatalf("SpawnMemberBatch narrow: %v", err)
	}
	for _, m := range narrowMems {
		if m.ModelRequested != "flash-next" {
			t.Fatalf("expected untagged narrow worker @%s auto-tiered to flash-next, got %q", m.Name, m.ModelRequested)
		}
	}
}

func TestOwnedPathsConflictGuardAndAutoRelease(t *testing.T) {
	mgr, ls := newSpeedTestManager(t)
	defer mgr.Close()

	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:                  "Owned Paths Shared-FS Test",
		GoalPurpose:            "Verify 5 parallel integrators share a filesystem safely via owned_paths leases",
		CoordinatorConvID:      "coord-paths",
		AutoSettle:             true,
		DefaultWitnessStrategy: "least_loaded",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	_, err = mgr.CreateTasksBatch(snap.SwarmID, "coord-paths", []CreateTaskRequest{
		{Name: "integ_1", Purpose: "Edit a.py", OwnedPaths: []string{"integ/a.py"}},
		{Name: "integ_2", Purpose: "Edit registry.json first", OwnedPaths: []string{"integ/registry.json"}},
		{Name: "integ_3", Purpose: "Audit registry.json second", OwnedPaths: []string{"integ/registry.json", "integ/report.md"}},
		{Name: "integ_4", Purpose: "Edit dir subtree", OwnedPaths: []string{"integ/sub/**"}},
		{Name: "integ_5", Purpose: "Edit file inside sub", OwnedPaths: []string{"integ/sub/x.py"}},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}
	_, err = mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "coord-paths",
		Members: []SpawnMemberRequest{
			{Name: "ver-1", Role: RoleVerifier, Brief: "Verify", StartParked: true},
			{Name: "i1", Role: RoleWorker, Brief: "Int 1", TaskPrefix: "integ_", TaskName: "integ_1"},
			{Name: "i2", Role: RoleWorker, Brief: "Int 2", TaskPrefix: "integ_", TaskName: "integ_2"},
			{Name: "i3", Role: RoleWorker, Brief: "Int 3", TaskPrefix: "integ_", StartParked: true},
			{Name: "i4", Role: RoleWorker, Brief: "Int 4", TaskPrefix: "integ_", TaskName: "integ_4"},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}

	st := mgr.GetSwarmOrNil(snap.SwarmID)
	i2Conv := st.Members["i2"].ConversationID
	i3Conv := st.Members["i3"].ConversationID
	v1Conv := st.Members["ver-1"].ConversationID

	// Explicit claim of overlapping integ_3 while integ_2 holds integ/registry.json MUST be rejected!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: i3Conv, TaskName: "integ_3"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		t.Fatalf("expected owned_paths conflict error for integ_3, got: %v", err)
	}
	// Explicit claim of integ_5 (integ/sub/x.py) while integ_4 holds integ/sub/** MUST also be rejected!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: i3Conv, TaskName: "integ_5"}); err == nil || !strings.Contains(err.Error(), "owned_paths lease conflict") {
		t.Fatalf("expected directory-prefix owned_paths conflict error for integ_5, got: %v", err)
	}
	// Work-stealing NextReady by @i3 must return queue_empty while only conflicting tasks remain!
	nr, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: i3Conv, NextReady: true, TaskPrefix: "integ_"})
	if err != nil || nr.Claimed || !nr.QueueEmpty {
		t.Fatalf("expected NextReady to skip conflicting integ_3/integ_5 and return queue_empty, got res=%+v err=%v", nr, err)
	}

	// Report + approve integ_2 -> auto-settles integ_2, RELEASES integ/registry.json, and IMMEDIATELY auto-dispatches integ_3 to parked @i3!
	if _, err := mgr.ReportWork(ReportWorkRequest{SwarmID: snap.SwarmID, CallerConvID: i2Conv, TaskName: "integ_2", Content: "reg v1", Summary: "done"}); err != nil {
		t.Fatalf("ReportWork integ_2: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: snap.SwarmID, CallerConvID: v1Conv, TaskName: "integ_2", Dissent: false, Assessment: "ok"}); err != nil {
		t.Fatalf("WitnessReview integ_2: %v", err)
	}

	st = mgr.GetSwarmOrNil(snap.SwarmID)
	if st.Tasks["integ_2"].Status != TaskStatusAccepted {
		t.Fatalf("expected integ_2 accepted, got %s", st.Tasks["integ_2"].Status)
	}
	if st.Tasks["integ_3"].Status != TaskStatusActive || st.Tasks["integ_3"].Assignee != "i3" {
		t.Fatalf("expected integ_3 auto-dispatched to @i3 immediately on path release, got status=%s assignee=%s",
			st.Tasks["integ_3"].Status, st.Tasks["integ_3"].Assignee)
	}
	var prompts []string
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		prompts = sentPromptsFor(ls, i3Conv)
		if len(prompts) > 0 && strings.Contains(prompts[len(prompts)-1], "integ_3") {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(prompts) == 0 || !strings.Contains(prompts[len(prompts)-1], "integ_3") {
		t.Fatalf("expected @i3 woken for integ_3, got %v", prompts)
	}
}

func TestScaleAutoSettle100TasksDualFamilyAndParallelIntegrators(t *testing.T) {
	mgr, _ := newSpeedTestManager(t)
	defer mgr.Close()

	buildTasks, integTasks := 60, 40
	numVerifiers, numWorkers, numIntegrators := 6, 15, 5
	if testing.Short() {
		// Keep all 5 shared-FS path buckets and dual-family verification active while leaving
		// generous CI headroom under -race -short on slower runners.
		buildTasks, integTasks = 18, 12
		numVerifiers, numWorkers, numIntegrators = 4, 6, 3
	}
	totalTasks := buildTasks + integTasks

	start := time.Now()
	snap, err := mgr.InitSwarm(context.Background(), InitSwarmRequest{
		Title:                  "100-Task Auto-Settle Dual-Family Scale Test",
		GoalPurpose:            "Prove build tasks + shared-FS integration tasks across workers, parallel integrators, and dual-family verifiers with zero coordinator resolves",
		CoordinatorConvID:      "coord-scale-100",
		AutoSettle:             true,
		MaxAutoRework:          2,
		DefaultWitnessStrategy: "cross_family",
		DefaultWitnessCount:    2,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Build independent build shards + integration shards across 5 shared-FS path buckets
	// (bucket_0..bucket_4) so parallel integrators share 1 filesystem safely!
	tasks := make([]CreateTaskRequest, 0, totalTasks)
	for i := 1; i <= buildTasks; i++ {
		tasks = append(tasks, CreateTaskRequest{
			Name:               "b" + pad2(i),
			Purpose:            "Build shard",
			AcceptanceCriteria: "Shard ok",
			OwnedPaths:         []string{"modules/m" + pad2(i) + ".py"},
		})
	}
	for i := 1; i <= integTasks; i++ {
		dep1 := "b" + pad2(((i-1)%buildTasks)+1)
		dep2 := "b" + pad2((i%buildTasks)+1)
		bucket := i % 5
		tasks = append(tasks, CreateTaskRequest{
			Name:               "integ_" + pad2(i),
			Purpose:            "Integrate shard",
			AcceptanceCriteria: "Integration ok",
			DependsOn:          []PendingTaskDep{{TaskName: dep1}, {TaskName: dep2}},
			OwnedPaths:         []string{"integ/bucket_" + pad2(bucket) + ".json"},
		})
	}
	if _, err := mgr.CreateTasksBatch(snap.SwarmID, "coord-scale-100", tasks); err != nil {
		t.Fatalf("CreateTasksBatch(%d): %v", totalTasks, err)
	}

	// Spawn dual-family verifiers, wide workers, and parallel shared-filesystem integrators (task_prefix="integ_").
	roster := make([]SpawnMemberRequest, 0, numVerifiers+numWorkers+numIntegrators)
	for i := 1; i <= numVerifiers; i++ {
		roster = append(roster, SpawnMemberRequest{
			Name: "ver-" + pad2(i), Role: RoleVerifier, Model: "auto", Brief: "Verify", StartParked: true,
		})
	}
	for i := 1; i <= numWorkers; i++ {
		roster = append(roster, SpawnMemberRequest{
			Name: "w-" + pad2(i), Role: RoleWorker, Model: "auto", Brief: "Build", TaskName: "b" + pad2(i),
		})
	}
	for i := 1; i <= numIntegrators; i++ {
		roster = append(roster, SpawnMemberRequest{
			Name: "integ-" + pad2(i), Role: RoleWorker, Model: "auto", Brief: "Integrate", TaskPrefix: "integ_", StartParked: true,
		})
	}
	if _, err := mgr.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID: snap.SwarmID, CallerConvID: "coord-scale-100", Members: roster,
	}); err != nil {
		t.Fatalf("SpawnMembersMixed(%d): %v", len(roster), err)
	}

	// Simulate workers & verifiers pumping all tasks to completion with ZERO coordinator ResolveTask calls!
	for iter := 0; iter < 400; iter++ {
		st := mgr.GetSwarmOrNil(snap.SwarmID)
		accepted := 0
		activeFound := 0
		reportedFound := 0
		// Verify invariant: NO two simultaneously active/reported/reviewed tasks share the same OwnedPath!
		heldPaths := make(map[string]string)
		for _, tn := range st.TaskOrder {
			tk := st.Tasks[tn]
			switch tk.Status {
			case TaskStatusAccepted:
				accepted++
			case TaskStatusActive, TaskStatusReported, TaskStatusReviewed:
				for _, p := range tk.OwnedPaths {
					if prev, dup := heldPaths[p]; dup {
						t.Fatalf("PATH CONFLICT VIOLATION: %q held simultaneously by %s and %s", p, prev, tk.Name)
					}
					heldPaths[p] = tk.Name
				}
			}
			if tk.Status == TaskStatusActive {
				activeFound++
				wConv := st.Members[tk.Assignee].ConversationID
				if _, err := mgr.ReportWork(ReportWorkRequest{
					SwarmID: snap.SwarmID, CallerConvID: wConv, TaskName: tk.Name,
					Content: "verified output for " + tk.Name, Summary: "done " + tk.Name,
				}); err != nil {
					t.Fatalf("ReportWork(%s): %v", tk.Name, err)
				}
				// Worker calls MarkWait -> AutoDispatch steals next ready task immediately if one exists!
				_, _ = mgr.MarkWait(snap.SwarmID, wConv, WakeModeMentions)
			} else if tk.Status == TaskStatusReported {
				reportedFound++
				// Confirm dual-family witnesses (1 Anthropic + 1 Google) on EVERY task!
				if len(tk.RequiredWitnesses) != 2 {
					t.Fatalf("task %s expected 2 cross-family witnesses, got %v", tk.Name, tk.RequiredWitnesses)
				}
				fams := map[string]bool{}
				for _, wn := range tk.RequiredWitnesses {
					fams[st.Members[wn].ModelFamily] = true
					already := false
					for _, rv := range tk.Reviews {
						if rv.Witness == wn {
							already = true
							break
						}
					}
					if !already {
						vConv := st.Members[wn].ConversationID
						if _, err := mgr.WitnessReview(WitnessReviewRequest{
							SwarmID: snap.SwarmID, CallerConvID: vConv, TaskName: tk.Name,
							Dissent: false, Assessment: "verified " + tk.Name,
						}); err != nil {
							t.Fatalf("WitnessReview(%s by %s): %v", tk.Name, wn, err)
						}
					}
				}
				if !fams["anthropic"] || !fams["google"] {
					t.Fatalf("task %s lacked dual-family witnesses: %v (%v)", tk.Name, tk.RequiredWitnesses, fams)
				}
			}
		}
		if accepted == totalTasks {
			break
		}
		if activeFound == 0 && reportedFound == 0 {
			t.Fatalf("stalled at iter=%d accepted=%d/%d", iter, accepted, totalTasks)
		}
	}

	finalSt := mgr.GetSwarmOrNil(snap.SwarmID)
	accepted := 0
	for _, tk := range finalSt.Tasks {
		if tk.Status == TaskStatusAccepted {
			accepted++
		}
	}
	if accepted != totalTasks {
		t.Fatalf("expected %d/%d auto-settled accepted tasks, got %d", totalTasks, totalTasks, accepted)
	}
	proofs, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmProofs(%d): %v", totalTasks, err)
	}
	if !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != totalTasks+1 {
		t.Fatalf("expected %d/%d verified proofs, got %+v", totalTasks+1, totalTasks+1, proofs)
	}
	t.Logf("%d tasks (%d build + %d shared-FS integration across 5 buckets, %d dual-family reviews, 0 coordinator resolves) verified offline in %s",
		totalTasks, buildTasks, integTasks, totalTasks*2, time.Since(start).Round(time.Millisecond))
}

func pad2(n int) string {
	if n < 10 {
		return "0" + string(rune('0'+n))
	}
	return string(rune('0'+n/10)) + string(rune('0'+n%10))
}

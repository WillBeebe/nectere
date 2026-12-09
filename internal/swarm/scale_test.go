package swarm

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nexum/v2/nex"
)

type scaleMockLS struct {
	mu           sync.Mutex
	nextID       int
	started      map[string]lsclient.StartCascadeParams
	sent         []lsclient.SendMessageParams
	statuses     map[string]string
	waitingSteps map[string][]lsclient.WaitingStep
	permAllowed  int
	qAnswered    int
	trajCalls    atomic.Int64
	sendCalls    atomic.Int64
	inFlightSend atomic.Int64
	maxInFlight  atomic.Int64
}

func newScaleMockLS() *scaleMockLS {
	return &scaleMockLS{
		started:      make(map[string]lsclient.StartCascadeParams),
		statuses:     make(map[string]string),
		waitingSteps: make(map[string][]lsclient.WaitingStep),
	}
}

func (f *scaleMockLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return []lsclient.ModelInfo{
		{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_TEST_NEON_XHIGH"},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED"},
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE"},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH"},
	}, nil
}

func (f *scaleMockLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(q)
	switch {
	case strings.Contains(low, "neon"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)"}, nil
	case strings.Contains(low, "lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_FLASH_LITE", Label: "Gemini 4 Flash Lite"}, nil
	case strings.Contains(low, "medium"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_MED", Label: "Gemini 4 Hydrogen (Medium)"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
	}
}

func (f *scaleMockLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	cid := fmt.Sprintf("conv-%s-%03d", sanitizeName(p.AgentName), f.nextID)
	f.started[cid] = p
	f.statuses[cid] = "CASCADE_RUN_STATUS_IDLE"
	return cid, nil
}

func (f *scaleMockLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	cur := f.inFlightSend.Add(1)
	for {
		prev := f.maxInFlight.Load()
		if cur <= prev || f.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	time.Sleep(2 * time.Millisecond)
	f.inFlightSend.Add(-1)
	f.sendCalls.Add(1)

	f.mu.Lock()
	f.sent = append(f.sent, p)
	f.mu.Unlock()
	return nil
}

func (f *scaleMockLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}

func (f *scaleMockLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.trajCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary, len(f.statuses))
	for cid, st := range f.statuses {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID:    cid,
			TrajectoryID: "traj-" + cid,
			Status:       st,
			WaitingSteps: slices.Clone(f.waitingSteps[cid]),
		}
	}
	return out, nil
}

func (f *scaleMockLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: 3,
		LastReply: `{"answers":[{"question_index":0,"selected_option_ids":["opt1"],"write_in_response":"Proceed autonomously"}]}`,
	}, nil
}

func (f *scaleMockLS) HandleAskQuestion(_ context.Context, cid, _ string, _ uint32, _ []lsclient.AskQuestionEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.qAnswered++
	delete(f.waitingSteps, cid)
	return nil
}

func (f *scaleMockLS) HandlePermission(_ context.Context, cid, _ string, _ uint32, _ bool, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.permAllowed++
	delete(f.waitingSteps, cid)
	return nil
}

func (f *scaleMockLS) CancelCascadeInvocation(context.Context, string, bool) error { return nil }

func dirSizeBytes(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

func TestScale50Members100Tasks(t *testing.T) {
	t.Setenv(EnvMaxLocalActive, "64")
	ctx := context.Background()
	ls := newScaleMockLS()
	dir := t.TempDir()

	t0 := time.Now()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(50*time.Millisecond, 25*time.Millisecond)
	mgr.watchdog.mu.Lock()
	mgr.watchdog.lastPeriodicAt = time.Now()
	mgr.watchdog.periodicInterval = time.Hour // keep fixed verifier-1..4 roster intact across 100 tasks + 50-voter Accord
	mgr.watchdog.mu.Unlock()

	coordConv := "conv-coord-scale"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Scale 50 Members / 100 Tasks Benchmark",
		GoalPurpose:       "Verify Nectere + Nexum v2.3.1 at 50 active members, 100 tasks, and 50-voter Public & Sealed Paillier Accords",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	swarmID := snap.SwarmID

	// 1. Spawn 50 active members: 1 planner + 45 workers + 4 independent verifiers.
	tSpawn := time.Now()
	planner, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		Name:         "lead-planner",
		Role:         RolePlanner,
		Model:        "neon-xhigh",
		Brief:        "Plan and assign 100 tasks across 45 workers",
	})
	if err != nil {
		t.Fatalf("SpawnMember(planner): %v", err)
	}
	workers, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID:      swarmID,
		CallerConvID: planner.ConversationID,
		Name:         "worker",
		N:            45,
		Role:         RoleWorker,
		Model:        "hydrogen-medium",
		Brief:        "Execute assigned micro-tasks with SHA-256 evidence",
	})
	if err != nil {
		t.Fatalf("SpawnMemberBatch(45 workers): %v", err)
	}
	verifiers, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		Name:         "verifier",
		N:            4,
		Role:         RoleVerifier,
		Model:        "neon-xhigh",
		Brief:        "Independently verify reported artifacts",
	})
	if err != nil {
		t.Fatalf("SpawnMemberBatch(4 verifiers): %v", err)
	}
	if len(workers) != 45 || len(verifiers) != 4 {
		t.Fatalf("expected 45 workers + 4 verifiers, got %d + %d", len(workers), len(verifiers))
	}
	t.Logf("Spawned 50 members (1 planner + 45 workers + 4 verifiers) in %v", time.Since(tSpawn))

	// Build voter list of all 50 non-coordinator members.
	allVoters := make([]string, 0, 50)
	memberConvs := map[string]string{planner.Name: planner.ConversationID}
	allVoters = append(allVoters, planner.Name)
	for _, w := range workers {
		allVoters = append(allVoters, w.Name)
		memberConvs[w.Name] = w.ConversationID
	}
	for _, v := range verifiers {
		allVoters = append(allVoters, v.Name)
		memberConvs[v.Name] = v.ConversationID
	}
	if len(allVoters) != 50 {
		t.Fatalf("expected 50 voters, got %d", len(allVoters))
	}

	// 2. @lead-planner batch-creates 100 tasks (testing automatic <=64-task PlanRevision chunking!).
	//    - t001..t080: 80 root tasks
	//    - t081..t085: 5 root tasks closed honestly as incomplete
	//    - t086..t090: 5 upfront waiting_deps recovery tasks depending on t081..t085 (outcome=incomplete)
	//    - t091..t100: 10 upfront waiting_deps synthesis tasks depending on t001..t010 (outcome=accepted)
	tCreate := time.Now()
	batchReqs := make([]CreateTaskRequest, 0, 100)
	for i := 1; i <= 85; i++ {
		wName := fmt.Sprintf("verifier-%d", ((i-1)%4)+1)
		batchReqs = append(batchReqs, CreateTaskRequest{
			Name:               fmt.Sprintf("t%03d", i),
			Purpose:            fmt.Sprintf("Verify invariant #%03d across codebase", i),
			AcceptanceCriteria: "Concrete symbol citation and verified output",
			Witnesses:          []string{wName},
			DissentPolicy:      "block",
		})
	}
	for i := 86; i <= 90; i++ {
		up := fmt.Sprintf("t%03d", i-5)
		wName := fmt.Sprintf("verifier-%d", ((i-1)%4)+1)
		batchReqs = append(batchReqs, CreateTaskRequest{
			Name:               fmt.Sprintf("t%03d", i),
			Purpose:            fmt.Sprintf("Incomplete fallback remediation for %s", up),
			AcceptanceCriteria: "Incorporate partial artifact and produce fallback plan",
			Witnesses:          []string{wName},
			DependsOn:          []PendingTaskDep{{TaskName: up, Outcome: nex.TaskIncomplete, Slot: "partial"}},
		})
	}
	for i := 91; i <= 100; i++ {
		up := fmt.Sprintf("t%03d", i-90)
		wName := fmt.Sprintf("verifier-%d", ((i-1)%4)+1)
		batchReqs = append(batchReqs, CreateTaskRequest{
			Name:               fmt.Sprintf("t%03d", i),
			Purpose:            fmt.Sprintf("Downstream synthesis pinned to %s", up),
			AcceptanceCriteria: "Consume exact pinned SHA-256 handoff",
			Witnesses:          []string{wName},
			DependsOn:          []PendingTaskDep{{TaskName: up, Outcome: nex.TaskAccepted}},
		})
	}
	created, err := mgr.CreateTasksBatch(swarmID, planner.ConversationID, batchReqs)
	if err != nil {
		t.Fatalf("CreateTasksBatch(100): %v", err)
	}
	if len(created) != 100 {
		t.Fatalf("expected 100 tasks created, got %d", len(created))
	}
	t.Logf("Batch-created 100 Nexum tasks (85 anchored across 2 PlanRevisions, 15 waiting_deps) in %v", time.Since(tCreate))

	// 3. @lead-planner claims all 85 root tasks simultaneously for workers 1..45!
	tClaim := time.Now()
	for i := 1; i <= 85; i++ {
		tName := fmt.Sprintf("t%03d", i)
		assignee := fmt.Sprintf("worker-%d", ((i-1)%45)+1)
		wit := fmt.Sprintf("verifier-%d", ((i-1)%4)+1)
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: planner.ConversationID,
			TaskName:     tName,
			Assignee:     assignee,
			Witness:      wit,
		}); err != nil {
			t.Fatalf("planner ClaimTask(%s -> %s): %v", tName, assignee, err)
		}
	}
	t.Logf("Planner claimed 85 concurrent leases in %v", time.Since(tClaim))

	// 4. Close t081..t085 honestly as incomplete -> verify NO active task t001..t080 expires in ReadyTasks,
	//    AND verify t086..t090 auto-unlock cleanly!
	for i := 81; i <= 85; i++ {
		tName := fmt.Sprintf("t%03d", i)
		if _, err := mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: coordConv,
			TaskName:     tName,
			Outcome:      "incomplete",
			Reason:       "External dependency unavailable; closing honestly with partial evidence",
			PartialNote:  fmt.Sprintf("Partial observations recorded for %s before external block.", tName),
		}); err != nil {
			t.Fatalf("ResolveTask(incomplete %s): %v", tName, err)
		}
	}
	readyAfterIncomplete, err := mgr.ReadyTasks(swarmID)
	if err != nil {
		t.Fatalf("ReadyTasks: %v", err)
	}
	for i := 1; i <= 80; i++ {
		tName := fmt.Sprintf("t%03d", i)
		if slices.Contains(readyAfterIncomplete, tName) {
			t.Fatalf("REGRESSION: active task %s was falsely marked expired/reclaimable in ReadyTasks after 85 claims + 5 incomplete closeouts!", tName)
		}
	}
	for i := 86; i <= 90; i++ {
		tName := fmt.Sprintf("t%03d", i)
		if !slices.Contains(readyAfterIncomplete, tName) {
			t.Fatalf("expected incomplete-fallback task %s to auto-unlock in ReadyTasks; got %v", tName, readyAfterIncomplete)
		}
	}

	// 5. Exercise blocking witness dissent + gen=2 re-lease on t001.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      swarmID,
		CallerConvID: memberConvs["worker-1"],
		TaskName:     "t001",
		Content:      "Initial draft for t001 (missing invariant check)",
		Summary:      "Draft v1",
	}); err != nil {
		t.Fatalf("ReportWork(t001 gen1): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      swarmID,
		CallerConvID: memberConvs["verifier-1"],
		TaskName:     "t001",
		Dissent:      true,
		Assessment:   "Blocking dissent: missing line citation",
	}); err != nil {
		t.Fatalf("WitnessReview(t001 dissent): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		TaskName:     "t001",
		Outcome:      "accept",
		Reason:       "Attempt illegal accept over blocking dissent",
	}); err == nil {
		t.Fatal("expected Nexum kernel to block accept under blocking witness dissent")
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		TaskName:     "t001",
		Outcome:      "reject",
		Reason:       "Rejected due to witness dissent; re-leasing gen=2",
	}); err != nil {
		t.Fatalf("ResolveTask(t001 reject): %v", err)
	}
	if rec, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      swarmID,
		CallerConvID: planner.ConversationID,
		TaskName:     "t001",
		Assignee:     "worker-1",
		Witness:      "verifier-1",
	}); err != nil || rec.Generation != 2 {
		t.Fatalf("ClaimTask(t001 gen=2): rec=%+v err=%v", rec, err)
	}

	// 6. Complete all 80 Stage-1 tasks (t001..t080) concurrently (report -> approve -> accept).
	tExec := time.Now()
	completeTask := func(tName, assignee, wit string) error {
		if _, err := mgr.ReportWork(ReportWorkRequest{
			SwarmID:      swarmID,
			CallerConvID: memberConvs[assignee],
			TaskName:     tName,
			Content:      fmt.Sprintf("# Deliverable %s\nVerified primary evidence by @%s.\n", tName, assignee),
			Summary:      "Verified deliverable for " + tName,
		}); err != nil {
			return fmt.Errorf("report %s: %w", tName, err)
		}
		if _, err := mgr.WitnessReview(WitnessReviewRequest{
			SwarmID:      swarmID,
			CallerConvID: memberConvs[wit],
			TaskName:     tName,
			Dissent:      false,
			Assessment:   fmt.Sprintf("Verified %s SHA-256 artifact", tName),
		}); err != nil {
			return fmt.Errorf("review %s: %w", tName, err)
		}
		if _, err := mgr.ResolveTask(ResolveTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: coordConv,
			TaskName:     tName,
			Outcome:      "accept",
			Reason:       "Witness approved",
		}); err != nil {
			return fmt.Errorf("resolve %s: %w", tName, err)
		}
		return nil
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 100)
	sem := make(chan struct{}, 12)
	for i := 1; i <= 80; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			tName := fmt.Sprintf("t%03d", idx)
			assignee := fmt.Sprintf("worker-%d", ((idx-1)%45)+1)
			wit := fmt.Sprintf("verifier-%d", ((idx-1)%4)+1)
			if err := completeTask(tName, assignee, wit); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("Stage-1 execution error: %v", err)
	}

	// Complete Stage-3 (t086..t090 incomplete fallbacks) & Stage-4 (t091..t100 pinned syntheses).
	for i := 86; i <= 100; i++ {
		tName := fmt.Sprintf("t%03d", i)
		assignee := fmt.Sprintf("worker-%d", ((i-1)%45)+1)
		wit := fmt.Sprintf("verifier-%d", ((i-1)%4)+1)
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: planner.ConversationID,
			TaskName:     tName,
			Assignee:     assignee,
			Witness:      wit,
		}); err != nil {
			t.Fatalf("ClaimTask(%s): %v", tName, err)
		}
		if err := completeTask(tName, assignee, wit); err != nil {
			t.Fatalf("completeTask(%s): %v", tName, err)
		}
	}
	t.Logf("Completed all 100 Nexum tasks (95 accepted + 5 incomplete, incl. gen=2 dissent re-lease & upfront auto-unlocks) in %v", time.Since(tExec))

	// 7. 50-Voter PUBLIC Accord (dynamic proposal + veto + 2 attested evidence tasks).
	tPub := time.Now()
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:        swarmID,
		CallerConvID:   coordConv,
		GateID:         "pub_50_voters",
		Purpose:        "50-voter public decision with dynamic proposal and veto",
		Privacy:        nex.BallotPrivacyPublic,
		AllowProposals: true,
		AllowVeto:      true,
		Voters:         allVoters,
		EvidenceTasks:  []string{"t001", "t002"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Baseline option A"},
			{ID: "opt_vetoed", Title: "Risky option"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(public 50): %v", err)
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID:      swarmID,
		CallerConvID: memberConvs["worker-1"],
		GateID:       "pub_50_voters",
		Option:       AccordOptionSpec{ID: "opt_dynamic", Title: "Dynamic proposal from @worker-1"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption: %v", err)
	}
	for idx, voter := range allVoters {
		req := CastBallotRequest{
			SwarmID:      swarmID,
			CallerConvID: memberConvs[voter],
			GateID:       "pub_50_voters",
			OptionID:     "opt_dynamic",
			Position:     nex.BallotApprove,
			Rationale:    fmt.Sprintf("Voter %d supports opt_dynamic", idx+1),
		}
		if idx == 3 {
			req.VetoOptionID = "opt_vetoed"
			req.VetoEvidenceIDs = []string{"t001"}
		}
		if _, err := mgr.CastAccordBallot(req); err != nil {
			t.Fatalf("CastAccordBallot(public voter #%d @%s): %v", idx+1, voter, err)
		}
	}
	pubSnap, _ := mgr.GetSwarm(swarmID)
	pubRec := pubSnap.Accords["pub_50_voters"]
	if pubRec.Phase != nex.AccordPhaseDecided || pubRec.Outcome == nil || pubRec.Outcome.WinningOptionID != "opt_dynamic" {
		t.Fatalf("expected pub_50_voters decided on opt_dynamic, got phase=%s outcome=%+v", pubRec.Phase, pubRec.Outcome)
	}
	t.Logf("Resolved 50-voter PUBLIC Accord (with dynamic proposal + veto) in %v", time.Since(tPub))

	// 8. SEALED PAILLIER Accord with option guard disqualification + evidence-cited VETO + MID-ACCORD RESTART!
	//    Full mode tests all 50 voters; -short mode tests 10 sealed voters so -race CI stays fast.
	tSeal := time.Now()
	sealedVoters := allVoters
	if testing.Short() {
		sealedVoters = allVoters[:10]
	}
	splitIdx := len(sealedVoters) / 2
	autoRes := false
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:       swarmID,
		CallerConvID:  coordConv,
		GateID:        "sealed_50_voters",
		Purpose:       fmt.Sprintf("%d-voter Paillier sealed decision across simulated sidecar restart", len(sealedVoters)),
		Privacy:       nex.BallotPrivacySealedPaillier,
		AllowVeto:     true,
		AutoResolve:   &autoRes,
		Voters:        sealedVoters,
		EvidenceTasks: []string{"t001", "t081"},
		Options: []AccordOptionSpec{
			{ID: "opt_guarded_fail", Title: "Requires incomplete t081 accepted", RequireEvidenceTasks: []string{"t081"}, RequireAccepted: true},
			{ID: "opt_vetoed_sealed", Title: "Will be vetoed with non-equivocation opening"},
			{ID: "opt_winner_sealed", Title: "Verified clean choice", RequireEvidenceTasks: []string{"t001"}, RequireAccepted: true},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(sealed %d): %v", len(sealedVoters), err)
	}
	// First half of sealed ballots concurrently before restart (voter #5 vetoes opt_vetoed_sealed).
	castSealedRange := func(m *Manager, startIdx, endIdx int, label string) {
		var swg sync.WaitGroup
		sErrCh := make(chan error, endIdx-startIdx)
		for idx := startIdx; idx < endIdx; idx++ {
			swg.Add(1)
			go func(i int) {
				defer swg.Done()
				voter := sealedVoters[i]
				req := CastBallotRequest{
					SwarmID:      swarmID,
					CallerConvID: memberConvs[voter],
					GateID:       "sealed_50_voters",
					OptionID:     "opt_winner_sealed",
					Position:     nex.BallotApprove,
					Rationale:    fmt.Sprintf("%s sealed ballot #%d", label, i+1),
				}
				if i == 4 {
					req.VetoOptionID = "opt_vetoed_sealed"
					req.VetoEvidenceIDs = []string{"t001"}
				}
				if _, err := m.CastAccordBallot(req); err != nil {
					sErrCh <- fmt.Errorf("CastAccordBallot(sealed %s #%d @%s): %w", label, i+1, voter, err)
				}
			}(idx)
		}
		swg.Wait()
		close(sErrCh)
		for err := range sErrCh {
			t.Fatalf("%v", err)
		}
	}
	castSealedRange(mgr, 0, splitIdx, "pre-restart")

	// SIMULATE FULL SIDECAR PROCESS RESTART MID-ACCORD!
	mgr.Close()
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(restart): %v", err)
	}
	defer mgr2.Close()
	mgr2.SetTimingForTests(50*time.Millisecond, 25*time.Millisecond)
	mgr2.watchdog.mu.Lock()
	mgr2.watchdog.lastPeriodicAt = time.Now()
	mgr2.watchdog.periodicInterval = time.Hour
	mgr2.watchdog.mu.Unlock()

	// Remaining sealed ballots concurrently after restart!
	castSealedRange(mgr2, splitIdx, len(sealedVoters), "post-restart")
	resolvedSealed, err := mgr2.ResolveAccord(ResolveAccordRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		GateID:       "sealed_50_voters",
		Reason:       "Homomorphic Paillier tally after mid-Accord sidecar restart",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(sealed 50 after restart): %v", err)
	}
	if resolvedSealed.Phase != nex.AccordPhaseDecided || !resolvedSealed.SealedProofOK || resolvedSealed.Outcome.WinningOptionID != "opt_winner_sealed" {
		t.Fatalf("unexpected sealed outcome: phase=%s proofOK=%v outcome=%+v", resolvedSealed.Phase, resolvedSealed.SealedProofOK, resolvedSealed.Outcome)
	}
	// Confirm opt_guarded_fail failed guard AND opt_vetoed_sealed was vetoed!
	var sawGuardFail, sawVetoed bool
	for _, tl := range resolvedSealed.Outcome.Tallies {
		if tl.OptionID == "opt_guarded_fail" && !tl.GuardPassed {
			sawGuardFail = true
		}
		if tl.OptionID == "opt_vetoed_sealed" && tl.VetoEffective {
			sawVetoed = true
		}
	}
	if !sawGuardFail || !sawVetoed {
		t.Fatalf("expected guard failure (%v) and blocking veto (%v) in sealed tallies: %+v", sawGuardFail, sawVetoed, resolvedSealed.Outcome.Tallies)
	}
	t.Logf("Resolved 50-voter SEALED PAILLIER Accord across simulated restart (RestoreSealedTallyKey + GMR proof + guard fail + veto) in %v", time.Since(tSeal))

	// 9. Verify board tail & incremental cursor pagination across 500+ entries!
	tailEntries, headSeq, err := mgr2.ReadBoardWindow(swarmID, "", 0, "", "", "", 50, true)
	if err != nil {
		t.Fatalf("ReadBoardWindow(tail=true): %v", err)
	}
	if headSeq < 400 {
		t.Fatalf("expected board head >= 400 entries, got %d", headSeq)
	}
	if len(tailEntries) != 50 || tailEntries[len(tailEntries)-1].Seq != headSeq || tailEntries[0].Seq != headSeq-49 {
		t.Fatalf("tail window mismatch: head=%d got len=%d first=%d last=%d", headSeq, len(tailEntries), tailEntries[0].Seq, tailEntries[len(tailEntries)-1].Seq)
	}
	// Verify incremental cursor stitching reaches exact headSeq with zero gaps.
	var stitched []BoardEntry
	var cursor uint64
	for {
		chunk, h, err := mgr2.ReadBoardWindow(swarmID, "", cursor, "", "", "", 120, false)
		if err != nil {
			t.Fatalf("ReadBoardWindow(since=%d): %v", cursor, err)
		}
		if len(chunk) == 0 {
			break
		}
		stitched = append(stitched, chunk...)
		cursor = chunk[len(chunk)-1].Seq
		if cursor >= h {
			break
		}
	}
	if uint64(len(stitched)) != headSeq {
		t.Fatalf("incremental stitching count mismatch: got %d want %d", len(stitched), headSeq)
	}

	// 10. Verify wakeRouter shared trajectory cache & concurrency semaphore during @all broadcast to 50 members!
	// Pause the 50ms test watchdog briefly so trajCalls isolates wakeRouter RPCs cleanly.
	mgr2.watchdog.Stop()
	beforeTraj := ls.trajCalls.Load()
	beforeSend := ls.sendCalls.Load()
	if _, err := mgr2.PostBoard(PostBoardRequest{
		SwarmID:      swarmID,
		CallerConvID: coordConv,
		Text:         "@all Scale checkpoint complete — stand by for final proof verification.",
	}); err != nil {
		t.Fatalf("PostBoard(@all): %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ls.sendCalls.Load()-beforeSend >= 50 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	sentDelta := ls.sendCalls.Load() - beforeSend
	trajDelta := ls.trajCalls.Load() - beforeTraj
	if sentDelta < 50 {
		t.Fatalf("expected >=50 wake sends on @all broadcast, got %d", sentDelta)
	}
	if trajDelta > 10 {
		t.Fatalf("expected wakeRouter trajectory cache to collapse 50 polls into <=10 RPCs, got %d", trajDelta)
	}
	semCap := int64(cap(mgr2.waker.sem))
	if maxConc := ls.maxInFlight.Load(); maxConc > semCap {
		t.Fatalf("expected wakeRouter semaphore to cap concurrent LS wake RPCs <= %d, saw %d", semCap, maxConc)
	}
	t.Logf("wakeRouter @all broadcast to 50 members: sends=%d, trajRPCs=%d (cached!), peakInFlight=%d/%d", sentDelta, trajDelta, ls.maxInFlight.Load(), semCap)

	// 11. Full offline cryptographic proof replay across all 100 TaskHandoffs + 2 50-voter Accords!
	tVerify := time.Now()
	proofRep, err := mgr2.VerifySwarmProofs(swarmID, false)
	if err != nil {
		t.Fatalf("VerifySwarmProofs: %v", err)
	}
	if !proofRep.AllVerified || !proofRep.GoalPlanVerified || proofRep.TotalChecked != 103 {
		t.Fatalf("VerifySwarmProofs failed: all_verified=%v total=%d items=%d", proofRep.AllVerified, proofRep.TotalChecked, len(proofRep.Items))
	}

	swarmDir := filepath.Join(dir, "swarms", swarmID)
	stInfo, _ := os.Stat(filepath.Join(swarmDir, "state.json"))
	bdInfo, _ := os.Stat(filepath.Join(swarmDir, "board.jsonl"))
	dbInfo, _ := os.Stat(filepath.Join(swarmDir, "nexum.db"))
	totalBytes := dirSizeBytes(swarmDir)
	t.Logf("Offline VerifySwarmProofs (100 TaskHandoffs + 2x 50-voter Accords, incl. Paillier GMR): ALL VERIFIED in %v", time.Since(tVerify))
	switch {
	case dbInfo != nil:
		t.Logf("Disk footprint: total=%.2f MiB (nexum.db=%.1f KiB across %d entries); end-to-end=%v",
			float64(totalBytes)/(1024*1024), float64(dbInfo.Size())/1024, headSeq, time.Since(t0))
	case stInfo != nil && bdInfo != nil:
		t.Logf("Disk footprint: total=%.2f MiB (state.json=%.1f KiB, board.jsonl=%.1f KiB across %d entries); end-to-end=%v",
			float64(totalBytes)/(1024*1024), float64(stInfo.Size())/1024, float64(bdInfo.Size())/1024, headSeq, time.Since(t0))
	default:
		t.Logf("Disk footprint: total=%.2f MiB across %d entries; end-to-end=%v",
			float64(totalBytes)/(1024*1024), headSeq, time.Since(t0))
	}
}

func TestLiveDogfoodRegressions(t *testing.T) {
	ctx := context.Background()
	ls := newScaleMockLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(50*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-reg"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Live Dogfood Regressions",
		GoalPurpose:       "Verify fork_from 0-based index, latest-8 delta, kickoff task purpose, and Accord wake options",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	// 1. Spawn worker with atomic task claim -> kickoff includes Purpose & AcceptanceCriteria.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:            sid,
		CallerConvID:       coordConv,
		Name:               "t_kickoff",
		Purpose:            "Unique task purpose marker XYZ-999",
		AcceptanceCriteria: "Unique acceptance marker ABC-777",
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "w1",
		Brief:        "Complete assigned task",
		TaskName:     "t_kickoff",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	ls.mu.Lock()
	var sawPurpose, sawAccept bool
	for _, msg := range ls.sent {
		if msg.CascadeID == w1.ConversationID && strings.Contains(msg.Prompt, "XYZ-999") && strings.Contains(msg.Prompt, "ABC-777") {
			sawPurpose, sawAccept = true, true
		}
	}
	ls.mu.Unlock()
	if !sawPurpose || !sawAccept {
		t.Fatalf("expected SpawnMember kickoff prompt to include task Purpose and AcceptanceCriteria")
	}

	// 2. fork_from must pass ForkStepIndex == StepCount - 1 (scaleMockLS returns StepCount=3 -> want ForkStepIndex=2).
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "v1",
		Role:         RoleVerifier,
		ForkFrom:     "w1",
		Brief:        "Forked verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember(fork_from): %v", err)
	}
	ls.mu.Lock()
	forkParams := ls.started[v1.ConversationID]
	ls.mu.Unlock()
	if forkParams.ForkFromID != w1.ConversationID || forkParams.ForkStepIndex != 2 {
		t.Fatalf("expected ForkFromID=%s ForkStepIndex=2 (StepCount-1), got id=%s idx=%d", w1.ConversationID, forkParams.ForkFromID, forkParams.ForkStepIndex)
	}

	// 3. Emit 20 subscribed-channel chat posts, then open an Accord -> BuildPreInvocationDelta must include the LATEST 8 entries
	//    AND include options=[opt_alpha, opt_beta] in both [BALLOT NEEDED] and the wake prompt!
	for i := 1; i <= 20; i++ {
		if _, err := mgr.PostBoard(PostBoardRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			Channel:      DefaultChannelContracts,
			Text:         fmt.Sprintf("Chatter message #%02d", i),
		}); err != nil {
			t.Fatalf("PostBoard(%d): %v", i, err)
		}
	}
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_opts",
		Purpose:      "Pick alpha or beta",
		Voters:       []string{"w1", "v1"},
		Options: []AccordOptionSpec{
			{ID: "opt_alpha", Title: "Alpha"},
			{ID: "opt_beta", Title: "Beta"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	delta := mgr.BuildPreInvocationDelta(v1.ConversationID)
	if !strings.Contains(delta, "Chatter message #20") || strings.Contains(delta, "Chatter message #01") {
		t.Fatalf("expected BuildPreInvocationDelta to show LATEST 8 unread entries, got:\n%s", delta)
	}
	if !strings.Contains(delta, "options=[opt_alpha, opt_beta]") {
		t.Fatalf("expected BuildPreInvocationDelta [BALLOT NEEDED] to include option IDs, got:\n%s", delta)
	}
	var sawWakeOpts bool
	wakeDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(wakeDeadline) && !sawWakeOpts {
		ls.mu.Lock()
		for _, msg := range ls.sent {
			if msg.CascadeID == v1.ConversationID && strings.Contains(msg.Prompt, "options=[opt_alpha, opt_beta]") {
				sawWakeOpts = true
				break
			}
		}
		ls.mu.Unlock()
		if !sawWakeOpts {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if !sawWakeOpts {
		t.Fatalf("expected OpenAccord wake prompt to include options=[opt_alpha, opt_beta]")
	}
}

func TestBoardReadHardening_CursorsAndMetadata(t *testing.T) {
	ctx := context.Background()
	ls := newScaleMockLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(50*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-hardening"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Board Read Hardening",
		GoalPurpose:       "Verify unfiltered-only cursor advancement, forward non-skipping, tail fallback, and truncation metadata",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	wA, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "worker-a",
		Brief:        "Active worker A",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker-a): %v", err)
	}
	wB, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "worker-b",
		Brief:        "Active worker B",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker-b): %v", err)
	}
	wC, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "worker-c",
		Brief:        "Active worker C",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker-c): %v", err)
	}

	// Populate 520 chat entries across authors, tasks, and accords so total > 520.
	const totalPosts = 520
	wantWorkerAPosts := 0
	wantTaskPosts := 0
	wantAccordPosts := 0
	for i := 1; i <= totalPosts; i++ {
		caller := coordConv
		if i%3 == 0 {
			caller = wA.ConversationID
			wantWorkerAPosts++
		}
		taskName := ""
		if i%10 == 0 {
			taskName = "task-alpha"
			wantTaskPosts++
		}
		accordGate := ""
		if i%25 == 0 {
			accordGate = "gate-beta"
			wantAccordPosts++
		}
		postChannel := ""
		if i%10 == 0 {
			postChannel = DefaultChannelContracts
		}
		if _, err := mgr.PostBoard(PostBoardRequest{
			SwarmID:      sid,
			CallerConvID: caller,
			Text:         fmt.Sprintf("Hardening post #%03d", i),
			TaskName:     taskName,
			AccordGateID: accordGate,
			Channel:      postChannel,
		}); err != nil {
			t.Fatalf("PostBoard(%d): %v", i, err)
		}
	}

	curSnap, ok := mgr.GetSwarm(sid)
	if !ok {
		t.Fatalf("GetSwarm failed")
	}
	headSeq := curSnap.BoardSeq
	if headSeq < 524 {
		t.Fatalf("expected headSeq >= 524, got %d", headSeq)
	}

	getMemberCursors := func(name string) (uint64, uint64) {
		t.Helper()
		s, ok := mgr.GetSwarm(sid)
		if !ok {
			t.Fatalf("GetSwarm(%s) failed", sid)
		}
		m := s.Members[name]
		if m == nil {
			t.Fatalf("member %q missing", name)
		}
		return m.LastReadSeq, m.LastSeenPromptSeq
	}

	initLR, initLSP := getMemberCursors("worker-b")

	// 1. Filtered reads (author, task, accord) MUST NEVER advance LastReadSeq or LastSeenPromptSeq.
	resAuthor, err := mgr.ReadBoardWindowMeta(sid, wB.ConversationID, 0, "worker-a", "", "", 50, true)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(author filter): %v", err)
	}
	if resAuthor.Mode != "tail" || !resAuthor.TailRequested || resAuthor.CursorAdvanced {
		t.Fatalf("unexpected author filter mode/cursor: %+v", resAuthor)
	}
	if resAuthor.TotalMatching != wantWorkerAPosts || len(resAuthor.Entries) != 50 {
		t.Fatalf("author filter count mismatch: total=%d want=%d returned=%d", resAuthor.TotalMatching, wantWorkerAPosts, len(resAuthor.Entries))
	}
	if !resAuthor.Truncated || resAuthor.HasMore || resAuthor.OmittedCount != wantWorkerAPosts-50 || resAuthor.OmittedBeforeSeq != resAuthor.Entries[0].Seq || resAuthor.NextSinceSeq != resAuthor.Entries[49].Seq {
		t.Fatalf("author filter truncation metadata mismatch: %+v", resAuthor)
	}
	if lr, lsp := getMemberCursors("worker-b"); lr != initLR || lsp != initLSP {
		t.Fatalf("author-filtered read advanced worker-b cursors: last_read=%d (want %d) last_seen_prompt=%d (want %d)", lr, initLR, lsp, initLSP)
	}

	resTask, err := mgr.ReadBoardWindowMeta(sid, wB.ConversationID, 0, "", "task-alpha", "", 20, false)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(task filter): %v", err)
	}
	if resTask.Mode != "forward" || resTask.TailRequested || resTask.CursorAdvanced {
		t.Fatalf("unexpected task filter mode/cursor: %+v", resTask)
	}
	if resTask.TotalMatching != wantTaskPosts || len(resTask.Entries) != 20 || !resTask.Truncated || !resTask.HasMore || resTask.OmittedCount != wantTaskPosts-20 || resTask.OmittedBeforeSeq != 0 || resTask.NextSinceSeq != resTask.Entries[19].Seq {
		t.Fatalf("task filter metadata mismatch: %+v", resTask)
	}
	if lr, lsp := getMemberCursors("worker-b"); lr != initLR || lsp != initLSP {
		t.Fatalf("task-filtered read advanced worker-b cursors: last_read=%d (want %d) last_seen_prompt=%d (want %d)", lr, initLR, lsp, initLSP)
	}

	resAccord, err := mgr.ReadBoardWindowMeta(sid, wB.ConversationID, 0, "", "", "gate-beta", 200, true)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(accord filter): %v", err)
	}
	if resAccord.CursorAdvanced || resAccord.TotalMatching != wantAccordPosts || len(resAccord.Entries) != wantAccordPosts || resAccord.Truncated || resAccord.HasMore || resAccord.OmittedCount != 0 || resAccord.OmittedBeforeSeq != 0 {
		t.Fatalf("accord filter metadata mismatch: %+v", resAccord)
	}
	if lr, lsp := getMemberCursors("worker-b"); lr != initLR || lsp != initLSP {
		t.Fatalf("accord-filtered read advanced worker-b cursors: last_read=%d (want %d) last_seen_prompt=%d (want %d)", lr, initLR, lsp, initLSP)
	}

	// Filtered read by coordinator must also leave CheckStopGuard blocking!
	if resCoordFilt, err := mgr.ReadBoardWindowMeta(sid, coordConv, 0, "worker-a", "", "", 200, true); err != nil || resCoordFilt.CursorAdvanced {
		t.Fatalf("coordinator filtered read should not advance cursor: res=%+v err=%v", resCoordFilt, err)
	}
	if block, _ := mgr.CheckStopGuard(coordConv); !block {
		t.Fatalf("expected CheckStopGuard to keep blocking coordinator after filtered read")
	}

	// 2. Explicit forward pagination MUST advance cursor ONLY to page end, so BuildPreInvocationDelta
	//    and CheckStopGuard still see remaining unseen entries!
	page1Coord, err := mgr.ReadBoardWindowMeta(sid, coordConv, 0, "", "", "", 100, false)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(coord page 1): %v", err)
	}
	if page1Coord.Mode != "forward" || page1Coord.TailRequested || !page1Coord.CursorAdvanced {
		t.Fatalf("unexpected page1Coord flags: %+v", page1Coord)
	}
	if len(page1Coord.Entries) != 100 || page1Coord.Entries[0].Seq != 1 || page1Coord.Entries[99].Seq != 100 {
		t.Fatalf("unexpected page1Coord range: len=%d first=%d last=%d", len(page1Coord.Entries), page1Coord.Entries[0].Seq, page1Coord.Entries[99].Seq)
	}
	if page1Coord.TotalMatching != int(headSeq) || !page1Coord.Truncated || !page1Coord.HasMore || page1Coord.OmittedCount != int(headSeq)-100 || page1Coord.OmittedBeforeSeq != 0 || page1Coord.NextSinceSeq != 100 {
		t.Fatalf("unexpected page1Coord truncation metadata: %+v", page1Coord)
	}
	if lr, lsp := getMemberCursors(RoleCoordinator); lr != 100 || lsp != 100 {
		t.Fatalf("expected coordinator cursors=(100,100), got (%d,%d)", lr, lsp)
	}
	if block, reason := mgr.CheckStopGuard(coordConv); !block {
		t.Fatalf("expected CheckStopGuard to remain active while unread entries exist beyond page 1 (100 < %d)", headSeq)
	} else if !strings.Contains(reason, fmt.Sprintf("#%d", headSeq)) {
		t.Fatalf("expected CheckStopGuard reason to reference head #%d, got %q", headSeq, reason)
	}

	// Verify BuildPreInvocationDelta for worker-b after forward page 1 still sees remaining unread entries!
	page1WB, err := mgr.ReadBoardWindowMeta(sid, wB.ConversationID, 0, "", "", "", 100, false)
	if err != nil || !page1WB.CursorAdvanced || page1WB.NextSinceSeq != 100 {
		t.Fatalf("worker-b page 1 failed: res=%+v err=%v", page1WB, err)
	}
	if lr, lsp := getMemberCursors("worker-b"); lr != 100 || lsp != 100 {
		t.Fatalf("expected worker-b cursors=(100,100), got (%d,%d)", lr, lsp)
	}
	deltaWB := mgr.BuildPreInvocationDelta(wB.ConversationID)
	if !strings.Contains(deltaWB, "Hardening post #520") {
		t.Fatalf("expected BuildPreInvocationDelta to still surface unread latest entries after forward page 1, got:\n%s", deltaWB)
	}

	// Re-reading an older page must not regress cursor or mark CursorAdvanced.
	reRead, err := mgr.ReadBoardWindowMeta(sid, coordConv, 0, "", "", "", 50, false)
	if err != nil || reRead.CursorAdvanced {
		t.Fatalf("expected older page re-read to have CursorAdvanced=false, got res=%+v err=%v", reRead, err)
	}
	if lr, lsp := getMemberCursors(RoleCoordinator); lr != 100 || lsp != 100 {
		t.Fatalf("cursor regressed on older re-read: got (%d,%d)", lr, lsp)
	}

	// 3. tail=true with since_seq>0 MUST fall back to forward mode and report TailRequested=true, Mode="forward".
	page2Coord, err := mgr.ReadBoardWindowMeta(sid, coordConv, 100, "", "", "", 150, true)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(tail=true since=100): %v", err)
	}
	if page2Coord.Mode != "forward" || !page2Coord.TailRequested || !page2Coord.CursorAdvanced {
		t.Fatalf("expected mode=forward, tail_requested=true, cursor_advanced=true: %+v", page2Coord)
	}
	if len(page2Coord.Entries) != 150 || page2Coord.Entries[0].Seq != 101 || page2Coord.Entries[149].Seq != 250 {
		t.Fatalf("unexpected page2Coord entries: len=%d first=%d last=%d", len(page2Coord.Entries), page2Coord.Entries[0].Seq, page2Coord.Entries[149].Seq)
	}
	if page2Coord.TotalMatching != int(headSeq)-100 || !page2Coord.Truncated || !page2Coord.HasMore || page2Coord.OmittedCount != int(headSeq)-250 || page2Coord.OmittedBeforeSeq != 0 || page2Coord.NextSinceSeq != 250 {
		t.Fatalf("unexpected page2Coord metadata: %+v", page2Coord)
	}
	if lr, lsp := getMemberCursors(RoleCoordinator); lr != 250 || lsp != 250 {
		t.Fatalf("expected coordinator cursors=(250,250), got (%d,%d)", lr, lsp)
	}
	if block, _ := mgr.CheckStopGuard(coordConv); !block {
		t.Fatalf("expected CheckStopGuard still blocking at cursor 250 < %d", headSeq)
	}

	// Page to end of board (also verifies limit>1000 clamps cleanly to 1000).
	page3Coord, err := mgr.ReadBoardWindowMeta(sid, coordConv, 250, "", "", "", 5000, false)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(page 3): %v", err)
	}
	if page3Coord.Mode != "forward" || page3Coord.Truncated || page3Coord.HasMore || page3Coord.OmittedCount != 0 || page3Coord.OmittedBeforeSeq != 0 || page3Coord.NextSinceSeq != headSeq || !page3Coord.CursorAdvanced {
		t.Fatalf("unexpected page3Coord metadata: %+v", page3Coord)
	}
	if lr, lsp := getMemberCursors(RoleCoordinator); lr != headSeq || lsp != headSeq {
		t.Fatalf("expected coordinator cursors=(%d,%d), got (%d,%d)", headSeq, headSeq, lr, lsp)
	}
	if block, reason := mgr.CheckStopGuard(coordConv); block {
		t.Fatalf("expected CheckStopGuard cleared once coordinator paged to head #%d, got %q", headSeq, reason)
	}

	// 4. Empty forward read with sinceSeq >= headSeq advances cursor to headSeq without skipping unseen entries.
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID:      sid,
		CallerConvID: wA.ConversationID,
		Text:         "Post after coordinator caught up",
	}); err != nil {
		t.Fatalf("PostBoard(extra): %v", err)
	}
	newHead := headSeq + 1
	caughtUp, err := mgr.ReadBoardWindowMeta(sid, coordConv, newHead, "", "", "", 200, false)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(since=newHead): %v", err)
	}
	if len(caughtUp.Entries) != 0 || caughtUp.NextSinceSeq != newHead || !caughtUp.CursorAdvanced || caughtUp.Truncated || caughtUp.HasMore {
		t.Fatalf("unexpected empty caughtUp result: %+v", caughtUp)
	}
	if lr, lsp := getMemberCursors(RoleCoordinator); lr != newHead || lsp != newHead {
		t.Fatalf("expected coordinator cursors advanced to %d, got (%d,%d)", newHead, lr, lsp)
	}

	// 5. 500+ entry default tail read (limit=0 -> 200, tail=true) advances cursor to head_seq and sets OmittedBeforeSeq.
	tailWC, err := mgr.ReadBoardWindowMeta(sid, wC.ConversationID, 0, "", "", "", 0, true)
	if err != nil {
		t.Fatalf("ReadBoardWindowMeta(worker-c default tail): %v", err)
	}
	if tailWC.Mode != "tail" || !tailWC.TailRequested || !tailWC.CursorAdvanced {
		t.Fatalf("unexpected tailWC flags: %+v", tailWC)
	}
	if len(tailWC.Entries) != 200 || tailWC.Entries[0].Seq != newHead-199 || tailWC.Entries[199].Seq != newHead {
		t.Fatalf("unexpected tailWC window: len=%d first=%d last=%d head=%d", len(tailWC.Entries), tailWC.Entries[0].Seq, tailWC.Entries[199].Seq, newHead)
	}
	if tailWC.TotalMatching != int(newHead) || !tailWC.Truncated || tailWC.HasMore || tailWC.OmittedCount != int(newHead)-200 || tailWC.OmittedBeforeSeq != newHead-199 || tailWC.NextSinceSeq != newHead {
		t.Fatalf("unexpected tailWC metadata: %+v", tailWC)
	}
	if lr, lsp := getMemberCursors("worker-c"); lr != newHead || lsp != newHead {
		t.Fatalf("expected worker-c cursors=(%d,%d), got (%d,%d)", newHead, newHead, lr, lsp)
	}
	// Repeating identical tail read when already at head reports CursorAdvanced=false.
	tailWC2, err := mgr.ReadBoardWindowMeta(sid, wC.ConversationID, 0, "", "", "", 0, true)
	if err != nil || tailWC2.CursorAdvanced {
		t.Fatalf("expected second tail read at head to report CursorAdvanced=false: %+v err=%v", tailWC2, err)
	}

	// 6. Backward-compatible ReadBoardWindow wrapper returns identical entries and headSeq.
	compatEntries, compatHead, err := mgr.ReadBoardWindow(sid, "", 0, "", "", "", 200, true)
	if err != nil || compatHead != newHead || len(compatEntries) != 200 || compatEntries[0].Seq != tailWC.Entries[0].Seq {
		t.Fatalf("ReadBoardWindow wrapper mismatch: head=%d len=%d err=%v", compatHead, len(compatEntries), err)
	}
}

package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeSwarmLS struct {
	mu                sync.Mutex
	nextID            int
	started           map[string]lsclient.StartCascadeParams
	sent              []lsclient.SendMessageParams
	statuses          map[string]string
	killed            map[string]bool
	waitingSteps      map[string][]lsclient.WaitingStep
	permAllowed       []bool
	qAnswered         []lsclient.AskQuestionEntry
	cancelled         []string
	resolveModelCalls []string
	resolveErrs       map[string]error
	failNextSend      map[string]int
	models            []lsclient.ModelInfo
	modelsErr         error
	replyQueue        map[string][]string
}

func newFakeSwarmLS() *fakeSwarmLS {
	return &fakeSwarmLS{
		started:      make(map[string]lsclient.StartCascadeParams),
		statuses:     make(map[string]string),
		killed:       make(map[string]bool),
		waitingSteps: make(map[string][]lsclient.WaitingStep),
		failNextSend: make(map[string]int),
	}
}

func (f *fakeSwarmLS) sentFor(convID string) []lsclient.SendMessageParams {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []lsclient.SendMessageParams
	for _, s := range f.sent {
		if s.CascadeID == convID {
			out = append(out, s)
		}
	}
	return out
}

func (f *fakeSwarmLS) setStatus(convID, status string) {
	f.mu.Lock()
	f.statuses[convID] = status
	f.mu.Unlock()
}

func (f *fakeSwarmLS) setKilled(convID string, killed bool) {
	f.mu.Lock()
	f.killed[convID] = killed
	f.mu.Unlock()
}

func (f *fakeSwarmLS) setModels(models []lsclient.ModelInfo) {
	f.mu.Lock()
	f.models = slices.Clone(models)
	f.mu.Unlock()
}

func (f *fakeSwarmLS) setModelsErr(err error) {
	f.mu.Lock()
	f.modelsErr = err
	f.mu.Unlock()
}

func (f *fakeSwarmLS) setResolveErr(query string, err error) {
	f.mu.Lock()
	if f.resolveErrs == nil {
		f.resolveErrs = make(map[string]error)
	}
	key := strings.ToLower(strings.TrimSpace(query))
	if err == nil {
		delete(f.resolveErrs, key)
	} else {
		f.resolveErrs[key] = err
	}
	f.mu.Unlock()
}

func (f *fakeSwarmLS) resolveCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.resolveModelCalls)
}

func (f *fakeSwarmLS) enqueueReplies(cid string, replies ...string) {
	f.mu.Lock()
	if f.replyQueue == nil {
		f.replyQueue = make(map[string][]string)
	}
	f.replyQueue[cid] = append(f.replyQueue[cid], replies...)
	f.mu.Unlock()
}

func (f *fakeSwarmLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.modelsErr != nil {
		return nil, f.modelsErr
	}
	if f.models != nil {
		return slices.Clone(f.models), nil
	}
	return []lsclient.ModelInfo{
		{Label: "Gemini 4 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE"},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_TEST_FLASH_NEXT"},
		{Label: "Gemini 4 Hydrogen (Low)", ModelEnum: "MODEL_TEST_HYDROGEN_LOW"},
		{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MED"},
		{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", IsDefault: true},
		{Label: "Gemini 4 Hydrogen (XHigh)", ModelEnum: "MODEL_TEST_HYDROGEN_XHIGH"},
		{Label: "Gemini 4 Neon (High)", ModelEnum: "MODEL_TEST_NEON_HIGH"},
		{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_TEST_NEON_XHIGH"},
		{Label: "Claude Opus 5.5 (Low)", ModelEnum: "MODEL_TEST_OPUS_LOW"},
		{Label: "Claude Opus 5.5 (Medium)", ModelEnum: "MODEL_TEST_OPUS_MED"},
		{Label: "Claude Opus 5.5 (High)", ModelEnum: "MODEL_TEST_OPUS_HIGH"},
	}, nil
}

func (f *fakeSwarmLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(q))
	f.mu.Lock()
	f.resolveModelCalls = append(f.resolveModelCalls, q)
	if err := f.resolveErrs[low]; err != nil {
		f.mu.Unlock()
		return lsclient.ResolvedModel{}, err
	}
	if err := f.resolveErrs["*"]; err != nil {
		f.mu.Unlock()
		return lsclient.ResolvedModel{}, err
	}
	f.mu.Unlock()
	switch {
	case low == "lite" || strings.Contains(low, "flash-lite") || strings.Contains(low, "flash lite") || strings.Contains(low, "model_test_flash_lite"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_FLASH_LITE", Label: "Gemini 4 Flash Lite"}, nil
	case strings.Contains(low, "hydrogen-low") || strings.Contains(low, "hydrogen (low)") || strings.Contains(low, "model_test_hydrogen_low"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_LOW", Label: "Gemini 4 Hydrogen (Low)"}, nil
	case strings.Contains(low, "hydrogen-medium") || strings.Contains(low, "hydrogen (medium)") || strings.Contains(low, "model_test_hydrogen_med"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_MED", Label: "Gemini 4 Hydrogen (Medium)"}, nil
	case strings.Contains(low, "hydrogen-xhigh") || strings.Contains(low, "hydrogen (xhigh)") || strings.Contains(low, "model_test_hydrogen_xhigh"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_XHIGH", Label: "Gemini 4 Hydrogen (XHigh)"}, nil
	case strings.Contains(low, "hydrogen-high") || strings.Contains(low, "hydrogen (high)") || strings.Contains(low, "model_test_hydrogen_high"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
	case strings.Contains(low, "flash") || strings.Contains(low, "model_test_flash_next"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_FLASH_NEXT", Label: "Gemini Flash Next"}, nil
	case strings.Contains(low, "opus-low") || strings.Contains(low, "opus 5.5 (low)") || strings.Contains(low, "opus (low)") || strings.Contains(low, "model_test_opus_low"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_OPUS_LOW", Label: "Claude Opus 5.5 (Low)"}, nil
	case strings.Contains(low, "opus-medium") || strings.Contains(low, "opus 5.5 (medium)") || strings.Contains(low, "opus (medium)") || strings.Contains(low, "opus-med") || strings.Contains(low, "model_test_opus_med"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_OPUS_MED", Label: "Claude Opus 5.5 (Medium)"}, nil
	case strings.Contains(low, "opus") || strings.Contains(low, "model_test_opus_high"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_OPUS_HIGH", Label: "Claude Opus 5.5 (High)"}, nil
	case strings.Contains(low, "neon-high") || strings.Contains(low, "neon (high)") || strings.Contains(low, "model_test_neon_high"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_NEON_HIGH", Label: "Gemini 4 Neon (High)"}, nil
	case strings.Contains(low, "neon") || strings.Contains(low, "model_test_neon_xhigh"):
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_NEON_XHIGH", Label: "Gemini 4 Neon (XHigh)"}, nil
	default:
		return lsclient.ResolvedModel{Enum: "MODEL_TEST_HYDROGEN_HIGH", Label: "Gemini 4 Hydrogen (High)"}, nil
	}
}

func (f *fakeSwarmLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	cid := "conv-" + sanitizeName(p.AgentName) + "-" + string(rune('0'+f.nextID))
	f.started[cid] = p
	f.statuses[cid] = "CASCADE_RUN_STATUS_IDLE"
	return cid, nil
}

func (f *fakeSwarmLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNextSend[p.CascadeID] > 0 {
		f.failNextSend[p.CascadeID]--
		return errors.New("simulated transient LS send failure")
	}
	f.sent = append(f.sent, p)
	return nil
}

func (f *fakeSwarmLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}

func (f *fakeSwarmLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]lsclient.TrajectorySummary)
	for cid, st := range f.statuses {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID:    cid,
			TrajectoryID: "traj-" + cid,
			Status:       st,
			Killed:       f.killed[cid],
			WaitingSteps: slices.Clone(f.waitingSteps[cid]),
		}
	}
	return out, nil
}

func (f *fakeSwarmLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	reply := `{"answers":[{"question_index":0,"selected_option_ids":["opt1"],"write_in_response":"Proceed autonomously"}]}`
	f.mu.Lock()
	if q := f.replyQueue[cid]; len(q) > 0 {
		reply = q[0]
		f.replyQueue[cid] = q[1:]
	} else if q := f.replyQueue["*"]; len(q) > 0 {
		reply = q[0]
		f.replyQueue["*"] = q[1:]
	}
	f.mu.Unlock()
	return &lsclient.TrajectorySnapshot{
		CascadeID: cid,
		StepCount: 4,
		LastReply: reply,
	}, nil
}

func (f *fakeSwarmLS) HandleAskQuestion(_ context.Context, cid, _ string, _ uint32, responses []lsclient.AskQuestionEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.qAnswered = append(f.qAnswered, responses...)
	delete(f.waitingSteps, cid)
	return nil
}

func (f *fakeSwarmLS) HandlePermission(_ context.Context, cid, _ string, _ uint32, allow bool, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.permAllowed = append(f.permAllowed, allow)
	delete(f.waitingSteps, cid)
	return nil
}

func (f *fakeSwarmLS) CancelCascadeInvocation(_ context.Context, cid string, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelled = append(f.cancelled, cid)
	return nil
}

func TestSwarm_TwoPlaneLifecycleIndependenceAndDissent(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(25*time.Millisecond, 20*time.Millisecond)

	// 1. Init Swarm as @coordinator
	coordConv := "conv-coord-main"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Cache Architecture Swarm",
		GoalPurpose:       "Design and verify caching layer",
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// 2. Spawn @coder and read-only @verifier
	coder, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "coder",
		Role:         RoleWorker,
		Model:        "neon-xhigh",
		Brief:        "Implement caching design doc",
	})
	if err != nil {
		t.Fatalf("SpawnMember coder: %v", err)
	}
	verifier, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "verifier",
		Role:         RoleVerifier,
		Model:        "hydrogen-high",
		Brief:        "Audit @coder's deliverable independently",
	})
	if err != nil {
		t.Fatalf("SpawnMember verifier: %v", err)
	}

	// 3. Create task t1 (dissent_policy=block) and downstream t2 depending on t1:accepted
	t1, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       coordConv,
		Name:               "t1_design",
		Purpose:            "Draft cache specification",
		AcceptanceCriteria: "Includes eviction policy and memory bounds",
		Witnesses:          []string{"verifier"},
		DissentPolicy:      "block",
	})
	if err != nil || !t1.PlanRegistered || t1.Status != TaskStatusUnclaimed {
		t.Fatalf("CreateTask t1: %+v err=%v", t1, err)
	}
	t2, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "t2_synthesis",
		Purpose:      "Finalize executive memo from verified t1",
		DependsOn:    []PendingTaskDep{{Input: "design", TaskName: "t1_design", Outcome: nex.TaskAccepted, Slot: "output"}},
	})
	if err != nil || !t2.PlanRegistered || t2.TaskID == "" || len(t2.PinnedDeps) != 0 || t2.Status != TaskStatusWaitingDeps {
		t.Fatalf("CreateTask t2 expected upfront PlannedDependencies waiting_deps: %+v err=%v", t2, err)
	}

	// 4. Worker self-witness attempt MUST fail closed!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1_design",
		Assignee:     "coder",
		Witness:      "coder",
	}); err == nil {
		t.Fatalf("expected Nexum independence error when worker == witness")
	}

	// 5. Claim t1 generation 1 for @coder with @verifier witness
	claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1_design",
		Assignee:     "coder",
		Witness:      "verifier",
	})
	if err != nil || claimed.Generation != 1 || claimed.Status != TaskStatusActive {
		t.Fatalf("ClaimTask gen 1: %+v err=%v", claimed, err)
	}

	// Stop guard must block @coder from stopping while holding an unreported active lease.
	if shouldCont, reason := mgr.CheckStopGuard(coder.ConversationID); !shouldCont || !strings.Contains(reason, "t1_design") {
		t.Fatalf("expected Stop guard to block @coder, got cont=%v reason=%q", shouldCont, reason)
	}

	// 6. @coder reports initial draft -> @verifier blocks with Dissent=true!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coder.ConversationID,
		TaskName:     "t1_design",
		Content:      "# Draft v1\nUse LRU cache without memory cap.",
		Summary:      "Initial draft",
	}); err != nil {
		t.Fatalf("ReportWork g1: %v", err)
	}

	// Worker trying to witness-review its own work MUST fail!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coder.ConversationID,
		TaskName:     "t1_design",
		Dissent:      false,
		Assessment:   "Looks great to me!",
	}); err == nil {
		t.Fatalf("expected worker self-review to be rejected")
	}

	// @verifier issues blocking dissent!
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: verifier.ConversationID,
		TaskName:     "t1_design",
		Dissent:      true,
		Assessment:   "Missing explicit memory cap; violates acceptance criteria",
	}); err != nil {
		t.Fatalf("WitnessReview dissent: %v", err)
	}

	// @coordinator trying to ACCEPT despite blocking witness dissent MUST fail in Nexum kernel!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1_design",
		Outcome:      "accept",
		Reason:       "Try to bypass witness dissent",
	}); err == nil {
		t.Fatalf("expected Nexum kernel to block accept under witness dissent")
	}

	// @coordinator rejects gen 1 -> re-claims gen 2 -> @coder fixes -> @verifier approves -> accept!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1_design",
		Outcome:      "reject",
		Reason:       "Revising per witness dissent",
	}); err != nil {
		t.Fatalf("ResolveTask reject g1: %v", err)
	}

	claimed2, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1_design",
		Assignee:     "coder",
		Witness:      "verifier",
	})
	if err != nil || claimed2.Generation != 2 {
		t.Fatalf("ClaimTask g2: %+v err=%v", claimed2, err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coder.ConversationID,
		TaskName:     "t1_design",
		Content:      "# Draft v2\nLRU cache with strict 256 MiB memory cap and eviction metrics.",
		Summary:      "Added 256 MiB memory cap",
	}); err != nil {
		t.Fatalf("ReportWork g2: %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: verifier.ConversationID,
		TaskName:     "t1_design",
		Dissent:      false,
		Assessment:   "Verified memory cap and eviction metrics satisfy criteria.",
	}); err != nil {
		t.Fatalf("WitnessReview approve g2: %v", err)
	}
	fin1, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t1_design",
		Outcome:      "accept",
		Reason:       "Verified by witness",
	})
	if err != nil || fin1.Outcome != nex.TaskAccepted {
		t.Fatalf("ResolveTask accept g2: %+v err=%v", fin1, err)
	}

	// Downstream t2 must now be automatically anchored into GoalPlan with exact pinned SHA-256 digest!
	updated, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm missing")
	}
	t2Now := updated.Tasks["t2_synthesis"]
	if !t2Now.PlanRegistered || t2Now.Status != TaskStatusUnclaimed || len(t2Now.PinnedDeps) != 1 {
		t.Fatalf("expected t2 automatically anchored with pinned dep: %+v", t2Now)
	}
	if t2Now.PinnedDeps[0].Digest != fin1.Result.Artifacts[0].Digest {
		t.Fatalf("pinned digest mismatch: got %s want %s", t2Now.PinnedDeps[0].Digest, fin1.Result.Artifacts[0].Digest)
	}

	// Verify offline proofs across the swarm!
	proofReport, err := mgr.VerifySwarmProofs(snap.SwarmID, true)
	if err != nil || !proofReport.AllVerified || !proofReport.GoalPlanVerified || proofReport.TotalChecked != 2 {
		t.Fatalf("VerifySwarmProofs failed: %+v err=%v", proofReport, err)
	}
}

func TestSwarm_PaillierSealedAccordAcrossRestartAndVeto(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	coordConv := "conv-coord-sealed"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Cross-Model Sealed Consensus",
		GoalPurpose:       "Select rollout strategy via sealed Paillier ballots",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	vHydrogen, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "hydrogen-rev", Role: RoleVerifier, Model: "hydrogen-high", Brief: "Review independently",
	})
	if err != nil {
		t.Fatal(err)
	}
	vOpus, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "opus-rev", Role: RoleVerifier, Model: "opus-high", Brief: "Review independently",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Complete an upstream evidence task so veto can cite verified TaskHandoff evidence.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "safety_check", Purpose: "Check rollout safety", Witnesses: []string{"hydrogen-rev"},
	}); err != nil {
		t.Fatal(err)
	}
	worker, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "bench", Role: RoleWorker, Brief: "Run safety check", TaskName: "safety_check", Witness: "hydrogen-rev",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: worker.ConversationID,
		TaskName: "safety_check", Content: "Canary safe; full rollout needs soak.",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: vHydrogen.ConversationID,
		TaskName: "safety_check", Dissent: false, Assessment: "Confirmed soak needed.",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		TaskName: "safety_check", Outcome: "accept", Reason: "Verified",
	}); err != nil {
		t.Fatal(err)
	}

	// Open a Paillier SEALED Accord (auto_resolve=false so we can simulate a sidecar restart BEFORE tally!).
	autoFalse := false
	ac, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:       snap.SwarmID,
		CallerConvID:  coordConv,
		GateID:        "rollout_gate",
		Purpose:       "Choose safe rollout strategy without anchoring bias",
		Privacy:       nex.BallotPrivacySealedPaillier,
		AllowVeto:     true,
		AutoResolve:   &autoFalse,
		Voters:        []string{"hydrogen-rev", "opus-rev"},
		EvidenceTasks: []string{"safety_check"},
		Options: []AccordOptionSpec{
			{ID: "full_rollout", Title: "100% Rollout", RequireEvidenceTasks: []string{"safety_check"}, RequireAccepted: true, RequireNoWitnessDissent: true},
			{ID: "canary", Title: "5% Canary Rollout", RequireEvidenceTasks: []string{"safety_check"}, RequireAccepted: true},
		},
		Quorum:       2,
		MinApprovalW: 2,
	})
	if err != nil || ac.Privacy != nex.BallotPrivacySealedPaillier {
		t.Fatalf("OpenAccord sealed: %+v err=%v", ac, err)
	}

	// Voter 1 (Hydrogen) casts sealed ballot approving canary and dissenting on full_rollout, PLUS issues blocking veto on full_rollout!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: vHydrogen.ConversationID,
		GateID:       "rollout_gate",
		Choices: map[string]nex.BallotPosition{
			"canary":       nex.BallotApprove,
			"full_rollout": nex.BallotDissent,
		},
		VetoOptionID:    "full_rollout",
		VetoEvidenceIDs: []string{"safety_check"},
		Rationale:       "Soak evidence blocks immediate 100% rollout",
	}); err != nil {
		t.Fatalf("CastAccordBallot hydrogen sealed + veto: %v", err)
	}

	// Verify ballot position is NOT leaked on board before tally!
	entries, _, err := mgr.ReadBoard(snap.SwarmID, "", 0, "", "", "rollout_gate", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Action == "accord_ballot_sealed" && strings.Contains(e.Text, "canary") {
			t.Fatalf("sealed ballot board entry leaked chosen option: %s", e.Text)
		}
	}

	// Voter 2 (Opus) casts sealed ballot approving canary.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: vOpus.ConversationID,
		GateID:       "rollout_gate",
		OptionID:     "canary",
		Position:     nex.BallotApprove,
		Rationale:    "Independent confirmation of canary",
	}); err != nil {
		t.Fatalf("CastAccordBallot opus sealed: %v", err)
	}

	// SIMULATE SIDECAR RESTART: close manager and reopen completely fresh from disk!
	mgr.Close()
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager after restart: %v", err)
	}
	defer mgr2.Close()

	// Resolve sealed Accord after restart using vaulted SealedTallyKey + GMR homomorphic proof!
	resolved, err := mgr2.ResolveAccord(ResolveAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		GateID:       "rollout_gate",
		Reason:       "Homomorphic tally after restart",
	})
	if err != nil {
		t.Fatalf("ResolveAccord after restart: %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningOptionID != "canary" || !resolved.SealedProofOK {
		t.Fatalf("unexpected sealed Accord outcome: %+v", resolved)
	}

	// Create two downstream gated tasks: canary_deploy should be ready; full_deploy must remain blocked!
	if _, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name:             "canary_deploy",
		Purpose:          "Execute 5% canary",
		GateDependencies: []TaskGateDepSpec{{GateID: "rollout_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "canary"}},
	}); err != nil {
		t.Fatalf("CreateTask canary_deploy: %v", err)
	}
	if _, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name:             "full_deploy",
		Purpose:          "Execute 100% rollout",
		GateDependencies: []TaskGateDepSpec{{GateID: "rollout_gate", RequiredPhase: nex.AccordPhaseDecided, OptionID: "full_rollout"}},
	}); err != nil {
		t.Fatalf("CreateTask full_deploy: %v", err)
	}

	ready, err := mgr2.ReadyTasks(snap.SwarmID)
	if err != nil {
		t.Fatalf("ReadyTasks: %v", err)
	}
	if len(ready) != 1 || ready[0] != "canary_deploy" {
		t.Fatalf("expected only canary_deploy unlocked by AccordGate, got %v", ready)
	}

	// Offline proof verification across TaskHandoff, sealed AccordBundle, and GoalPlan!
	proofs, err := mgr2.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 3 {
		t.Fatalf("VerifySwarmProofs after restart failed: %+v err=%v", proofs, err)
	}
}

func TestSwarm_WatchdogZeroHITLAndIncompleteCloseout(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(15*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-hitl"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Watchdog & Incomplete Test",
		GoalPurpose:       "Verify autonomous watchdog and honest incomplete closeout",
		PermissionPolicy:  schema.PermissionPolicyYOLO,
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "worker1", Role: RoleWorker, Brief: "Run tests",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Inject waiting permission + ask_question on worker1 and verify Zero-HITL watchdog solves both!
	ls.mu.Lock()
	ls.statuses[w.ConversationID] = "CASCADE_RUN_STATUS_RUNNING"
	ls.waitingSteps[w.ConversationID] = []lsclient.WaitingStep{
		{
			ConversationID: w.ConversationID,
			TrajectoryID:   "traj-" + w.ConversationID,
			StepIndex:      1,
			Kind:           "permission",
			PermissionSpec: map[string]any{"command": "go test ./..."},
		},
		{
			ConversationID: w.ConversationID,
			TrajectoryID:   "traj-" + w.ConversationID,
			StepIndex:      2,
			Kind:           "ask_question",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Run race detector?",
				Options:  []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}},
			}},
		},
	}
	ls.mu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ls.mu.Lock()
		pCount, qCount := len(ls.permAllowed), len(ls.qAnswered)
		ls.mu.Unlock()
		if pCount >= 1 && qCount >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	ls.mu.Lock()
	if len(ls.permAllowed) != 1 || !ls.permAllowed[0] || len(ls.qAnswered) != 1 {
		t.Fatalf("watchdog did not resolve perm/question: perms=%v qs=%v", ls.permAllowed, ls.qAnswered)
	}
	ls.mu.Unlock()

	// Honest incomplete closeout preserving partial evidence.
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		Name: "partial_work", Purpose: "Gather incomplete telemetry",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		TaskName: "partial_work", Assignee: "worker1",
	}); err != nil {
		t.Fatal(err)
	}
	inc, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv,
		TaskName:    "partial_work",
		Outcome:     "incomplete",
		Reason:      "Upstream service unreachable at deadline",
		PartialNote: "Collected 2 of 3 metrics before timeout.",
	})
	if err != nil || inc.Outcome != nex.TaskIncomplete || len(inc.MissingObligations) == 0 {
		t.Fatalf("expected honest incomplete closeout with missing obligations: %+v err=%v", inc, err)
	}
}

func TestMarkWaitRefusesParkWithPendingReviewOrMention_AndCheckStopGuardPostWait(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(30*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-waitguard"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Wait Guard Swarm", GoalPurpose: "Verify atomic MarkWait & post-wait StopGuard", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier 1"})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "Verifier 2"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. B1: Active lease is advisory — worker holding an active lease CAN park via MarkWait when blocked
	//    on a teammate (setting WaitingExplicit=true and returning advisory ActiveTasks), while stopping
	//    WITHOUT calling MarkWait is still blocked by CheckStopGuard!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_guard", Purpose: "Test wait guard", Witnesses: []string{"v1", "v2"}, DissentPolicy: "block",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_guard", Assignee: "w1",
	}); err != nil {
		t.Fatal(err)
	}
	if cont, reason := mgr.CheckStopGuard(w1.ConversationID); !cont || !strings.Contains(reason, "t_guard") {
		t.Fatalf("expected CheckStopGuard to block unparked lease holder w1, got cont=%v reason=%q", cont, reason)
	}
	wrActive, err := mgr.MarkWait(sid, w1.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatal(err)
	}
	if !wrActive.Parked || !wrActive.WaitingExplicit || wrActive.PendingWork == nil || !slices.Contains(wrActive.PendingWork.ActiveTasks, "t_guard") || !strings.Contains(wrActive.Reason, "t_guard") {
		t.Fatalf("expected MarkWait to allow blocked lease holder w1 to park with advisory ActiveTasks, got %+v", wrActive)
	}
	if cont, reason := mgr.CheckStopGuard(w1.ConversationID); cont {
		t.Fatalf("expected CheckStopGuard to allow parked lease holder w1 to reach 0 tokens, got cont=%v reason=%q", cont, reason)
	}

	// 2. Report work -> v1 & v2 MUST be refused by MarkWait with PendingReviews!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_guard", Content: "Deliverable body", Summary: "Ready",
	}); err != nil {
		t.Fatal(err)
	}
	wrV1, err := mgr.MarkWait(sid, v1.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatal(err)
	}
	if wrV1.Parked || wrV1.WaitingExplicit || wrV1.PendingWork == nil || len(wrV1.PendingWork.PendingReviews) != 1 || wrV1.PendingWork.PendingReviews[0].Digest == "" {
		t.Fatalf("expected MarkWait to refuse parking v1 with pending review + digest, got %+v", wrV1)
	}

	// 3. B2: 2 witnesses (v1, v2), v1 submits blocking dissent while v2 is still pending ->
	//    Nexum Protocol.Apply("resolve") requires EVERY RequiredWitness before resolve succeeds!
	//    Therefore status MUST remain TaskStatusReported, coordinator receives an informational
	//    escalation naming @v2 (NOT a reject hint!), coordinator CAN still park (not livelocked in
	//    PendingResolves), AND v2 is still caught by MarkWait/PreInvocationDelta/CheckStopGuard.
	beforeCoordDissent := len(ls.sentFor(coordConv))
	revDissent, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_guard", Dissent: true, Assessment: "Needs evidence",
	})
	if err != nil {
		t.Fatal(err)
	}
	if revDissent.Status != TaskStatusReported {
		t.Fatalf("B2: expected status to remain TaskStatusReported on 1/2 partial blocking dissent, got %s", revDissent.Status)
	}
	waitEscDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(waitEscDeadline) && len(ls.sentFor(coordConv)) == beforeCoordDissent {
		time.Sleep(15 * time.Millisecond)
	}
	sentCoord := ls.sentFor(coordConv)
	if len(sentCoord) <= beforeCoordDissent {
		t.Fatalf("B2: expected informational early blocking dissent escalation to @coordinator")
	}
	escPrompt := sentCoord[len(sentCoord)-1].Prompt
	if !strings.Contains(escPrompt, "@v2") || !strings.Contains(escPrompt, "incomplete") || strings.Contains(escPrompt, `auto_reclaim=true`) {
		t.Fatalf("B2: expected early dissent escalation naming @v2 without unexecutable reject+auto_reclaim hint, got:\n%s", escPrompt)
	}
	// Coordinator MUST be able to park while waiting on v2 (not livelocked in PendingResolves!).
	wrCoordPartial, err := mgr.MarkWait(sid, coordConv, WakeModeEvents)
	if err != nil {
		t.Fatal(err)
	}
	if !wrCoordPartial.Parked || (wrCoordPartial.PendingWork != nil && slices.Contains(wrCoordPartial.PendingWork.PendingResolves, "t_guard")) {
		t.Fatalf("B2: coordinator must be able to park while 1/2 witness is still pending, got %+v", wrCoordPartial)
	}
	wrV2, err := mgr.MarkWait(sid, v2.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatal(err)
	}
	if wrV2.Parked || wrV2.WaitingExplicit || wrV2.PendingWork == nil || len(wrV2.PendingWork.PendingReviews) != 1 {
		t.Fatalf("expected MarkWait to refuse parking unreviewed v2 on partially-reviewed task, got %+v", wrV2)
	}
	if delta := mgr.BuildPreInvocationDelta(v2.ConversationID); !strings.Contains(delta, "[ACTION NEEDED]") || !strings.Contains(delta, "t_guard") {
		t.Fatalf("expected BuildPreInvocationDelta to alert unreviewed v2, got:\n%s", delta)
	}
	if cont, reason := mgr.CheckStopGuard(v2.ConversationID); !cont || !strings.Contains(reason, "t_guard") {
		t.Fatalf("expected CheckStopGuard to block unreviewed v2, got cont=%v reason=%q", cont, reason)
	}

	// 4. B2 completion: v2 reviews (approving) -> NOW all 2/2 witnesses reviewed!
	//    Status flips to TaskStatusReviewed, coordinator wake carries reject+auto_reclaim hint (due to v1's dissent),
	//    coordinator MarkWait is NOW refused with PendingResolves=["t_guard"], AND ResolveTask(reject + auto_reclaim) succeeds!
	beforeCoordAll := len(ls.sentFor(coordConv))
	revAll, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, TaskName: "t_guard", Dissent: false, Assessment: "Reviewed",
	})
	if err != nil {
		t.Fatal(err)
	}
	if revAll.Status != TaskStatusReviewed {
		t.Fatalf("B2: expected status to flip to TaskStatusReviewed once all 2/2 witnesses reviewed, got %s", revAll.Status)
	}
	waitAllDeadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(waitAllDeadline) && len(ls.sentFor(coordConv)) == beforeCoordAll {
		time.Sleep(15 * time.Millisecond)
	}
	sentCoordAll := ls.sentFor(coordConv)
	if len(sentCoordAll) <= beforeCoordAll || !strings.Contains(sentCoordAll[len(sentCoordAll)-1].Prompt, `outcome="reject"`) {
		t.Fatalf("B2: expected 2/2 completion wake after earlier blocking dissent to carry reject hint, got %+v", sentCoordAll)
	}
	wrCoord, err := mgr.MarkWait(sid, coordConv, WakeModeEvents)
	if err != nil {
		t.Fatal(err)
	}
	if wrCoord.Parked || wrCoord.PendingWork == nil || !slices.Contains(wrCoord.PendingWork.PendingResolves, "t_guard") {
		t.Fatalf("expected MarkWait to refuse parking coordinator once all witnesses reviewed, got %+v", wrCoord)
	}
	reclaimedGuard, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_guard",
		Outcome:      "reject",
		Reason:       "Fix missing evidence flagged by @v1",
		AutoReclaim:  true,
	})
	if err != nil {
		t.Fatalf("B2: ResolveTask(reject + auto_reclaim) after 2/2 witness reviews failed: %v", err)
	}
	if reclaimedGuard.Generation != 2 || reclaimedGuard.Status != TaskStatusActive {
		t.Fatalf("B2: expected gen 2 active task after reject+auto_reclaim, got %+v", reclaimedGuard)
	}

	// Open an Accord -> MarkWait MUST refuse with OpenAccords!
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_wait", Purpose: "Vote check",
		Voters: []string{"v1", "v2"}, Options: []AccordOptionSpec{{ID: "yes", Title: "Yes"}},
	}); err != nil {
		t.Fatal(err)
	}
	wrAccord, err := mgr.MarkWait(sid, v2.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatal(err)
	}
	if wrAccord.Parked || wrAccord.PendingWork == nil || len(wrAccord.PendingWork.OpenAccords) != 1 || wrAccord.PendingWork.OpenAccords[0].GateID != "g_wait" {
		t.Fatalf("expected MarkWait to refuse parking voter with open Accord, got %+v", wrAccord)
	}

	// 4. Unread direct @w1 chat mention refuses MarkWait, returns the mention, and advances cursor only to mention seq;
	//    next MarkWait parks cleanly!
	mentionEntry, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Text: "@w1 please confirm schema edge case",
	})
	if err != nil {
		t.Fatal(err)
	}
	wrMent, err := mgr.MarkWait(sid, w1.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatal(err)
	}
	if wrMent.Parked || wrMent.WaitingExplicit || wrMent.PendingWork == nil || len(wrMent.PendingWork.UnreadMentions) != 1 || wrMent.PendingWork.UnreadMentions[0].Seq != mentionEntry.Seq {
		t.Fatalf("expected MarkWait to refuse parking w1 with unread @w1 mention, got %+v", wrMent)
	}
	wrParked, err := mgr.MarkWait(sid, w1.ConversationID, WakeModeMentions)
	if err != nil {
		t.Fatal(err)
	}
	if !wrParked.Parked || !wrParked.WaitingExplicit || wrParked.State != MemberStateWaiting {
		t.Fatalf("expected second MarkWait to park w1 cleanly, got %+v", wrParked)
	}

	// 5. CheckStopGuard post-wait race: while w1 has WaitingExplicit==true, a new @w1 mention arrives ->
	//    CheckStopGuard MUST clear WaitingExplicit and return continue=true!
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Text: "@w1 urgent follow-up right after nex_wait",
	}); err != nil {
		t.Fatal(err)
	}
	cont, reason := mgr.CheckStopGuard(w1.ConversationID)
	if !cont || !strings.Contains(reason, "after nex_wait") {
		t.Fatalf("expected CheckStopGuard to catch post-wait @w1 mention, got cont=%v reason=%q", cont, reason)
	}
	curSnap, _ := mgr.GetSwarm(sid)
	if curSnap.Members["w1"].WaitingExplicit || curSnap.Members["w1"].State != MemberStateWorking {
		t.Fatalf("expected CheckStopGuard to clear WaitingExplicit and restore working state, got %+v", curSnap.Members["w1"])
	}
}

func TestMultiWitnessPreservedOnSingularClaimAndStatusFlipAndStrategies(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(40*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-multiwit"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Multi-Witness Swarm", GoalPurpose: "Verify multi-witness preservation & least-loaded strategy", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Model: "opus-medium", Brief: "Verifier 1"})
	v2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Model: "opus-medium", Brief: "Verifier 2"})
	v3, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v3", Role: RoleVerifier, Model: "opus-medium", Brief: "Verifier 3"})

	// 1. Live 164533 regression: task declared with 2 witnesses [v1, v2], claimed with singular Witness="v1" ->
	//    MUST preserve BOTH [v1, v2] (never clobber v2!).
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_multi", Purpose: "Dual witness task", Witnesses: []string{"v1", "v2"},
	}); err != nil {
		t.Fatal(err)
	}
	claimed, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_multi", Assignee: "w1", Witness: "v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(claimed.RequiredWitnesses, "v1") || !slices.Contains(claimed.RequiredWitnesses, "v2") || len(claimed.RequiredWitnesses) != 2 {
		t.Fatalf("singular Witness clobbered multi-witness RequiredWitnesses: got %v", claimed.RequiredWitnesses)
	}

	// ReportWork -> only v1 and v2 woken, NOT coordinator!
	beforeCoord := len(ls.sentFor(coordConv))
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_multi", Content: "Dual-verified work", Summary: "Done",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if len(ls.sentFor(coordConv)) != beforeCoord {
		t.Fatalf("expected ReportWork with independent witnesses to suppress @coordinator wake")
	}

	// Witness #1 (v1) approves -> status MUST STAY TaskStatusReported and @coordinator MUST NOT be woken yet!
	rev1, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_multi", Dissent: false, Assessment: "v1 approved",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rev1.Status != TaskStatusReported {
		t.Fatalf("expected status to remain TaskStatusReported after 1/2 reviews, got %s", rev1.Status)
	}
	// N2: Partial approval witness_reviewed board card MUST NOT @mention @coordinator!
	partBoard, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, Actions: []string{"witness_reviewed"}, TaskName: "t_multi", Limit: 10})
	if err != nil || len(partBoard.Entries) != 1 {
		t.Fatalf("expected 1 partial witness_reviewed entry, got %+v err=%v", partBoard, err)
	}
	if slices.Contains(partBoard.Entries[0].Mentions, RoleCoordinator) {
		t.Fatalf("N2: partial approval witness_reviewed must NOT @mention @coordinator, got mentions=%v", partBoard.Entries[0].Mentions)
	}
	time.Sleep(50 * time.Millisecond)
	if len(ls.sentFor(coordConv)) != beforeCoord {
		t.Fatalf("expected @coordinator NOT to be woken after only 1/2 witness approvals")
	}

	// Witness #2 (v2) approves -> NOW status flips to TaskStatusReviewed and @coordinator IS woken!
	rev2, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, TaskName: "t_multi", Dissent: false, Assessment: "v2 approved",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rev2.Status != TaskStatusReviewed {
		t.Fatalf("expected status to flip to TaskStatusReviewed after 2/2 reviews, got %s", rev2.Status)
	}
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(coordConv)) == beforeCoord {
		time.Sleep(15 * time.Millisecond)
	}
	if len(ls.sentFor(coordConv)) == beforeCoord {
		t.Fatalf("expected @coordinator to be woken once all 2/2 witnesses reviewed")
	}

	// 2. Default least_loaded witness strategy picks single least-loaded verifier (v3 has 0 active tasks!).
	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{Name: "t_ll_1", Purpose: "Least loaded 1"},
		{Name: "t_ll_2", Purpose: "Least loaded 2"},
		{Name: "t_allv", Purpose: "All verifiers"},
	}); err != nil {
		t.Fatal(err)
	}
	c1, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_ll_1", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(c1.RequiredWitnesses) != 1 || c1.RequiredWitnesses[0] != "v1" {
		// t_multi is already Reviewed (both v1 & v2 reviewed it), so loads are v1=0, v2=0, v3=0 -> alphabetical tie-break picks v1!
		t.Fatalf("expected least_loaded to pick single verifier v1 on 0-load tie, got %v", c1.RequiredWitnesses)
	}
	c2, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_ll_2", Assignee: "w1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(c2.RequiredWitnesses) != 1 || c2.RequiredWitnesses[0] != "v2" {
		t.Fatalf("expected least_loaded to balance next task to v2 (load 0 vs v1 load 1), got %v", c2.RequiredWitnesses)
	}
	// Explicit all_verifiers strategy assigns all 3!
	c3, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_allv", Assignee: "w1", WitnessStrategy: "all_verifiers"})
	if err != nil {
		t.Fatal(err)
	}
	if len(c3.RequiredWitnesses) != 3 || !slices.Contains(c3.RequiredWitnesses, v3.Name) {
		t.Fatalf("expected all_verifiers strategy to assign all 3 verifiers, got %v", c3.RequiredWitnesses)
	}
}

func TestSelectiveReportWorkWake_RunningRetryBackoff_WatchdogLivenessAndFlashSupervisor(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(20*time.Millisecond, 15*time.Millisecond)
	mgr.SetWakeRetryBackoffsForTests([]time.Duration{25 * time.Millisecond, 25 * time.Millisecond, 25 * time.Millisecond})
	mgr.SetWitnessStallTimeoutForTests(45 * time.Millisecond)

	coordConv := "conv-coord-liveness"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Liveness & Retry Swarm", GoalPurpose: "Verify RUNNING retry, IDLE reconciliation, 90s witness fallback & Flash Next supervisor", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier 1"})
	_, _ = mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "vdead", Role: RoleVerifier, Brief: "Verifier dead"})

	// 1. RUNNING-target retry backoff + PendingWakeSeq: set v1 RUNNING when work is reported!
	ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_retry", Purpose: "Retry wake test", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_retry", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	beforeV1 := len(ls.sentFor(v1.ConversationID))
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_retry", Content: "Retry artifact content", Summary: "Ready for v1",
	}); err != nil {
		t.Fatal(err)
	}

	// Wait for first flush while RUNNING -> PendingWakeSeq MUST be set and no send yet.
	time.Sleep(35 * time.Millisecond)
	sNow, _ := mgr.GetSwarm(sid)
	if sNow.Members["v1"].PendingWakeSeq == 0 {
		t.Fatalf("expected PendingWakeSeq > 0 while v1 is RUNNING")
	}
	if len(ls.sentFor(v1.ConversationID)) != beforeV1 {
		t.Fatalf("should not send wake while v1 is RUNNING")
	}

	// Flip v1 to IDLE -> retry backoff (or watchdog IDLE reconciliation) MUST deliver the wake and clear PendingWakeSeq!
	ls.setStatus(v1.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(v1.ConversationID)) == beforeV1 {
		time.Sleep(15 * time.Millisecond)
	}
	sentV1 := ls.sentFor(v1.ConversationID)
	if len(sentV1) <= beforeV1 {
		t.Fatalf("expected RUNNING retry / IDLE reconciliation to deliver wake to v1")
	}
	lastPrompt := sentV1[len(sentV1)-1].Prompt
	if !strings.Contains(lastPrompt, "t_retry") || !strings.Contains(lastPrompt, "nex_witness_review") {
		t.Fatalf("expected actionable wake prompt with task_name and nex_witness_review, got:\n%s", lastPrompt)
	}

	// 2. Watchdog liveness fallback on killed witness: report t_dead with witness vdead, then kill vdead ->
	//    watchdog MUST escalate to @coordinator!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_dead", Purpose: "Killed witness fallback", Witnesses: []string{"vdead"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_dead", Assignee: "w1"}); err != nil {
		t.Fatal(err)
	}
	beforeCoord := len(ls.sentFor(coordConv))
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_dead", Content: "Orphaned deliverable", Summary: "Waiting for dead witness",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.KillMember(ctx, sid, coordConv, "vdead", true); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(1500 * time.Millisecond)
	var escalated bool
	for time.Now().Before(deadline) {
		for _, m := range ls.sentFor(coordConv)[beforeCoord:] {
			if strings.Contains(m.Prompt, "WITNESS LIVENESS ESCALATION") && strings.Contains(m.Prompt, "t_dead") {
				escalated = true
				break
			}
		}
		if escalated {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !escalated {
		t.Fatalf("expected watchdog liveness fallback to escalate killed witness on t_dead to @coordinator")
	}

	// 3. Watchdog ask_question supervisor MUST default to Flash Lite (defaultWatchdogSupervisorModel="flash-lite")!
	ls.mu.Lock()
	ls.statuses[w1.ConversationID] = "CASCADE_RUN_STATUS_RUNNING"
	ls.waitingSteps[w1.ConversationID] = []lsclient.WaitingStep{{
		ConversationID: w1.ConversationID,
		TrajectoryID:   "traj-q",
		StepIndex:      7,
		Kind:           "ask_question",
		Questions:      []lsclient.AskQuestionEntry{{Question: "Proceed?", Options: []lsclient.AskQuestionOption{{ID: "opt1", Text: "Yes"}}}},
	}}
	ls.mu.Unlock()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ls.mu.Lock()
		n := len(ls.qAnswered)
		ls.mu.Unlock()
		if n >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mgr.watchdog.coordMu.Lock()
	supConv := mgr.watchdog.coordConvs[sid]
	mgr.watchdog.coordMu.Unlock()
	if supConv == "" {
		t.Fatalf("expected watchdog supervisor conversation to be started for swarm %s", sid)
	}
	ls.mu.Lock()
	startedSup := ls.started[supConv]
	ls.mu.Unlock()
	supSent := ls.sentFor(supConv)
	if startedSup.RequestedModel != "MODEL_TEST_FLASH_LITE" || len(supSent) == 0 || supSent[0].PlanModel != "MODEL_TEST_FLASH_LITE" {
		t.Fatalf("expected watchdog supervisor to use Gemini Flash Lite (MODEL_TEST_FLASH_LITE), got started=%q sent=%+v", startedSup.RequestedModel, supSent)
	}
}

func TestDissentNoPrematureWorkerWake_AutoReclaim_ReassignTo_AndSuppressSpawnWake(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(40*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-dissent"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Dissent & AutoReclaim Swarm", GoalPurpose: "Verify dissent routing & auto_reclaim", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Audit thoroughly"})
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "t_fix", Purpose: "Implement feature", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}

	// Spawn w1 with TaskName -> SuppressWake: true must prevent any duplicate post-spawn wake!
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Build feature", TaskName: "t_fix",
	})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Backup worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	sentW1 := ls.sentFor(w1.ConversationID)
	if len(sentW1) != 1 {
		t.Fatalf("expected exactly 1 kickoff send to w1 (no duplicate post-spawn wake!), got %d", len(sentW1))
	}
	// Verify role-specific worker kickoff contains exact MCP hints and output budget.
	if !strings.Contains(sentW1[0].Prompt, "nex_work_report") || !strings.Contains(sentW1[0].Prompt, "<=200 lines") {
		t.Fatalf("expected role-specific worker kickoff prompt, got:\n%s", sentW1[0].Prompt)
	}

	// Report work -> v1 dissents -> w1 MUST NOT be woken prematurely! Only @coordinator is woken.
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_fix", Content: "Draft v1", Summary: "Initial",
	}); err != nil {
		t.Fatal(err)
	}
	beforeW1 := len(ls.sentFor(w1.ConversationID))
	beforeCoord := len(ls.sentFor(coordConv))
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_fix", Dissent: true, Assessment: "Missing unit test coverage",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if len(ls.sentFor(w1.ConversationID)) != beforeW1 {
		t.Fatalf("REGRESSION: WitnessReview(dissent=true) prematurely woke worker @w1 before coordinator rejected!")
	}
	if len(ls.sentFor(coordConv)) <= beforeCoord {
		t.Fatalf("expected WitnessReview(dissent=true) to escalate immediately to @coordinator")
	}

	// ResolveTask(outcome="reject", AutoReclaim=true, ReassignTo="w2") -> atomically claims gen 2 for w2 and wakes w2!
	beforeW2 := len(ls.sentFor(w2.ConversationID))
	reclaimed, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fix",
		Outcome:      "reject",
		Reason:       "Add unit tests per dissent",
		AutoReclaim:  true,
		ReassignTo:   "w2",
	})
	if err != nil {
		t.Fatalf("ResolveTask(reject + AutoReclaim): %v", err)
	}
	if reclaimed.Generation != 2 || reclaimed.Status != TaskStatusActive || reclaimed.Assignee != "w2" {
		t.Fatalf("expected gen 2 active task reassigned to w2, got %+v", reclaimed)
	}
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(w2.ConversationID)) == beforeW2 {
		time.Sleep(15 * time.Millisecond)
	}
	sentW2 := ls.sentFor(w2.ConversationID)
	if len(sentW2) <= beforeW2 || !strings.Contains(sentW2[len(sentW2)-1].Prompt, "Add unit tests per dissent") {
		t.Fatalf("expected AutoReclaim to wake @w2 with rejection reason, got %+v", sentW2)
	}

	// N1: AutoReclaim pre-validation & witness re-selection when ReassignTo equals the ONLY prior witness!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w2.ConversationID, TaskName: "t_fix", Content: "Draft v2", Summary: "Second attempt",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_fix", Dissent: true, Assessment: "Still missing edge case",
	}); err != nil {
		t.Fatal(err)
	}
	// Invalid ReassignTo MUST fail BEFORE finalizing reject (task stays TaskStatusReviewed!).
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_fix", Outcome: "reject",
		Reason: "Bad target", AutoReclaim: true, ReassignTo: "nonexistent",
	}); err == nil {
		t.Fatalf("N1: expected error for nonexistent auto_reclaim reassign_to")
	}
	afterBad, _ := mgr.GetSwarm(sid)
	if afterBad.Tasks["t_fix"].Status != TaskStatusReviewed {
		t.Fatalf("N1: failed AutoReclaim pre-validation must NOT finalize reject, got status=%s", afterBad.Tasks["t_fix"].Status)
	}
	// Reassigning to v1 (the ONLY prior witness!) MUST clear stale RequiredWitnesses and select an independent witness (@coordinator)!
	reclaimedToV1, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		TaskName:     "t_fix",
		Outcome:      "reject",
		Reason:       "Have @v1 fix directly",
		AutoReclaim:  true,
		ReassignTo:   "v1",
	})
	if err != nil {
		t.Fatalf("N1: ResolveTask(reject + AutoReclaim ReassignTo=only prior witness v1) failed: %v", err)
	}
	if reclaimedToV1.Generation != 3 || reclaimedToV1.Assignee != "v1" || slices.Contains(reclaimedToV1.RequiredWitnesses, "v1") || len(reclaimedToV1.RequiredWitnesses) == 0 {
		t.Fatalf("N1: expected gen 3 assigned to v1 with fresh independent witness (not v1), got assignee=%s witnesses=%v",
			reclaimedToV1.Assignee, reclaimedToV1.RequiredWitnesses)
	}
}

func TestStartParkedVerifierAndHeterogeneousSpawnMixedAndWitnessPool(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(40*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-mixed"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Mixed Spawn Swarm", GoalPurpose: "Verify start_parked verifiers & SpawnMembersMixed", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{Name: "t_mix_1", Purpose: "Task 1"},
		{Name: "t_mix_2", Purpose: "Task 2"},
	}); err != nil {
		t.Fatal(err)
	}

	// List workers BEFORE verifiers in members[] -> SpawnMembersMixed MUST enroll verifiers FIRST
	// so workers can immediately claim tasks using WitnessPool=["ver-a", "ver-b"] in ONE call!
	mems, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		WitnessPool:  []string{"ver-a", "ver-b"},
		Members: []SpawnMemberRequest{
			{Name: "work-a", Role: RoleWorker, Brief: "Do task 1", TaskName: "t_mix_1"},
			{Name: "work-b", Role: RoleWorker, Brief: "Do task 2", TaskName: "t_mix_2"},
			{Name: "ver-a", Role: RoleVerifier, Brief: "Independent verifier A brief marker"},
			{Name: "ver-b", Role: RoleVerifier, Brief: "Independent verifier B brief marker"},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	if len(mems) != 4 || mems[0].Name != "work-a" || mems[2].Name != "ver-a" {
		t.Fatalf("unexpected mixed spawn order: %+v", mems)
	}
	// Verifiers MUST default to StartParked=true, State=waiting, WaitingExplicit=true, ZERO cold kickoff LLM sends!
	verA := mems[2]
	if !verA.StartParked || verA.State != MemberStateWaiting || !verA.WaitingExplicit || verA.KickoffDelivered {
		t.Fatalf("expected ver-a to enroll start_parked, got %+v", verA)
	}
	if len(ls.sentFor(verA.ConversationID)) != 0 {
		t.Fatalf("expected ZERO cold kickoff sends to start_parked ver-a, got %d", len(ls.sentFor(verA.ConversationID)))
	}
	// WitnessPool must have distributed ver-a and ver-b across t_mix_1 and t_mix_2!
	curSnap, _ := mgr.GetSwarm(sid)
	if !slices.Contains(curSnap.Tasks["t_mix_1"].RequiredWitnesses, "ver-a") || !slices.Contains(curSnap.Tasks["t_mix_2"].RequiredWitnesses, "ver-b") {
		t.Fatalf("expected WitnessPool distribution ver-a/ver-b, got t1=%v t2=%v",
			curSnap.Tasks["t_mix_1"].RequiredWitnesses, curSnap.Tasks["t_mix_2"].RequiredWitnesses)
	}

	// Report work on t_mix_1 -> FIRST wake to ver-a MUST combine ver-a's full brief + verifier rules + review prompt!
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: mems[0].ConversationID, TaskName: "t_mix_1", Content: "Work 1 output", Summary: "Work 1 done",
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(verA.ConversationID)) == 0 {
		time.Sleep(15 * time.Millisecond)
	}
	verASent := ls.sentFor(verA.ConversationID)
	if len(verASent) != 1 {
		t.Fatalf("expected 1 combined brief+review wake to start_parked ver-a, got %d", len(verASent))
	}
	if !strings.Contains(verASent[0].Prompt, "Independent verifier A brief marker") ||
		!strings.Contains(verASent[0].Prompt, "nex_witness_review") ||
		!strings.Contains(verASent[0].Prompt, "t_mix_1") {
		t.Fatalf("first wake for start_parked verifier missing brief or review prompt:\n%s", verASent[0].Prompt)
	}
	curSnap2, _ := mgr.GetSwarm(sid)
	if !curSnap2.Members["ver-a"].KickoffDelivered {
		t.Fatalf("expected KickoffDelivered=true after first wake of start_parked verifier")
	}

	// Verify explicit JSON `"start_parked": false` overrides verifier start_parked default!
	var explicitReq SpawnMemberRequest
	if err := json.Unmarshal([]byte(`{"name":"ver-imm","role":"verifier","brief":"Immediate verifier","start_parked":false}`), &explicitReq); err != nil {
		t.Fatal(err)
	}
	explicitReq.SwarmID = sid
	explicitReq.CallerConvID = coordConv
	verImm, err := mgr.SpawnMember(ctx, explicitReq)
	if err != nil {
		t.Fatal(err)
	}
	if verImm.StartParked || len(ls.sentFor(verImm.ConversationID)) != 1 {
		t.Fatalf("expected start_parked:false JSON to deliver immediate kickoff, got parked=%v sends=%d", verImm.StartParked, len(ls.sentFor(verImm.ConversationID)))
	}
}

func TestClaimNextReadyWorkStealing_BatchPrimitives_TranscriptArchival_AndFinishKill(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	brainDir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetBrainDirForTests(brainDir)
	mgr.SetTimingForTests(40*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-batch"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Work-Steal & Batch Swarm", GoalPurpose: "Verify next_ready, batch review/resolve/kill & transcript archive", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verify"})
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	w2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Worker 2"})

	// Open an Accord that stays open so gated tasks MUST stay in TaskStatusWaitingGate (never unclaimed!).
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_open", Purpose: "Still open",
		Voters: []string{"v1", "w1"}, Options: []AccordOptionSpec{{ID: "go", Title: "Go"}},
	}); err != nil {
		t.Fatal(err)
	}

	// CreateTasksBatch with reverse-order depends_on (t_down listed BEFORE lane_a_1!) + waiting_gate + 3 ready tasks.
	created, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{Name: "t_down", Purpose: "Depends on lane_a_1", DependsOn: []PendingTaskDep{{TaskName: "lane_a_1", Outcome: nex.TaskAccepted}}},
		{Name: "lane_a_gated", Purpose: "Gated on open Accord", GateDependencies: []TaskGateDepSpec{{GateID: "g_open", RequiredPhase: nex.AccordPhaseDecided, OptionID: "go"}}},
		{Name: "lane_a_1", Purpose: "Ready lane A 1", Witnesses: []string{"v1"}},
		{Name: "lane_a_2", Purpose: "Ready lane A 2", Witnesses: []string{"v1"}},
		{Name: "lane_b_1", Purpose: "Ready lane B 1", Witnesses: []string{"v1"}},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch (reverse-order deps): %v", err)
	}
	if len(created) != 5 {
		t.Fatalf("expected 5 tasks created, got %d", len(created))
	}
	cur, _ := mgr.GetSwarm(sid)
	if cur.Tasks["t_down"].Status != TaskStatusWaitingDeps {
		t.Fatalf("expected t_down waiting_deps, got %s", cur.Tasks["t_down"].Status)
	}
	if cur.Tasks["lane_a_gated"].Status != TaskStatusWaitingGate {
		t.Fatalf("expected lane_a_gated to stay TaskStatusWaitingGate (never unclaimed!), got %s", cur.Tasks["lane_a_gated"].Status)
	}

	// Cycle detection in CreateTasksBatch MUST reject cleanly before mutating state!
	if _, err := mgr.CreateTasksBatch(sid, coordConv, []CreateTaskRequest{
		{Name: "cyc_a", Purpose: "Cycle A", DependsOn: []PendingTaskDep{{TaskName: "cyc_b"}}},
		{Name: "cyc_b", Purpose: "Cycle B", DependsOn: []PendingTaskDep{{TaskName: "cyc_a"}}},
	}); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected cycle error in CreateTasksBatch, got %v", err)
	}

	// Dynamic work-stealing with TaskPrefix="lane_a": MUST skip lane_a_gated & t_down & lane_b_1!
	c1, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskPrefix: "lane_a"})
	if err != nil || !c1.Claimed || c1.QueueEmpty || c1.Task.Name != "lane_a_1" || c1.RemainingReady != 1 {
		t.Fatalf("ClaimNextReady #1 mismatch: %+v err=%v", c1, err)
	}
	c2, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskPrefix: "lane_a"})
	if err != nil || !c2.Claimed || c2.QueueEmpty || c2.Task.Name != "lane_a_2" || c2.RemainingReady != 0 {
		t.Fatalf("ClaimNextReady #2 mismatch: %+v err=%v", c2, err)
	}
	c3, err := mgr.ClaimNextReady(ClaimTaskRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskPrefix: "lane_a"})
	if err != nil || c3.Claimed || !c3.QueueEmpty {
		t.Fatalf("expected ClaimNextReady #3 to return Claimed=false, QueueEmpty=true (skipping waiting_gate!), got %+v err=%v", c3, err)
	}

	// ClaimTasksBatch for lane_b_1!
	cb, err := mgr.ClaimTasksBatch(sid, coordConv, []ClaimTaskRequest{
		{TaskName: "lane_b_1", Assignee: "w2"},
	})
	if err != nil || len(cb.Claimed) != 1 || cb.Claimed[0].Name != "lane_b_1" {
		t.Fatalf("ClaimTasksBatch failed: %+v err=%v", cb, err)
	}

	// Report all 3 tasks, then batch-review all 3 with WitnessReviewBatch (2 approvals + 1 dissent on lane_b_1)!
	_, _ = mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "lane_a_1", Content: "A1 output"})
	_, _ = mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "lane_a_2", Content: "A2 output"})
	_, _ = mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w2.ConversationID, TaskName: "lane_b_1", Content: "B1 output"})

	revBatch, err := mgr.WitnessReviewBatch(WitnessReviewBatchRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID,
		Reviews: []WitnessReviewRequest{
			{TaskName: "lane_a_1", Dissent: false, Assessment: "A1 verified"},
			{TaskName: "lane_a_2", Dissent: false, Assessment: "A2 verified"},
			{TaskName: "lane_b_1", Dissent: true, Assessment: "B1 blocking dissent"},
		},
	})
	if err != nil || len(revBatch.Reviewed) != 3 || len(revBatch.Errors) != 0 {
		t.Fatalf("WitnessReviewBatch failed: %+v err=%v", revBatch, err)
	}

	// ResolveTasksBatch(AcceptAllReviewed=true) MUST accept lane_a_1 + lane_a_2, SKIP dissented lane_b_1,
	// and unlock t_down in a single batch!
	resBatch, err := mgr.ResolveTasksBatch(ResolveTasksBatchRequest{
		SwarmID: sid, CallerConvID: coordConv, AcceptAllReviewed: true, Reason: "Batch accept clean tasks",
	})
	if err != nil {
		t.Fatalf("ResolveTasksBatch: %v", err)
	}
	if len(resBatch.Resolved) != 2 || !slices.Contains(resBatch.UnlockedTasks, "t_down") {
		t.Fatalf("expected 2 accepted tasks and t_down unlocked, got %+v", resBatch)
	}

	// Best-effort transcript.jsonl archival on KillMembersBatch + FinishSwarmWithOptions(killMembers=true)!
	transcriptContent := "{\"step\":1,\"msg\":\"hello from w1\"}\n"
	w1LogDir := filepath.Join(brainDir, w1.ConversationID, ".system_generated", "logs")
	if err := os.MkdirAll(w1LogDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(w1LogDir, "transcript.jsonl"), []byte(transcriptContent), 0o600); err != nil {
		t.Fatal(err)
	}

	killBatch, err := mgr.KillMembersBatch(ctx, KillMembersBatchRequest{
		SwarmID: sid, CallerConvID: coordConv, KillRole: RoleWorker, Force: true,
	})
	if err != nil || len(killBatch.Killed) != 2 {
		t.Fatalf("KillMembersBatch(worker) failed: %+v err=%v", killBatch, err)
	}
	archivedPath := filepath.Join(dir, "swarms", sid, "transcripts", "w1.jsonl.gz")
	if _, err := os.Stat(archivedPath); err != nil {
		t.Fatalf("expected gzip archived transcript at %s: %v", archivedPath, err)
	}
	rawArchive, err := ReadTranscriptFile(archivedPath)
	if err != nil || string(rawArchive) != transcriptContent {
		t.Fatalf("expected archived transcript at %s with exact content, got %q err=%v", archivedPath, string(rawArchive), err)
	}

	// Unforced completed finish rejects while non-terminal tasks/open accords remain without killing v1.
	if _, err := mgr.FinishSwarmWithOptions(ctx, sid, coordConv, SwarmStatusCompleted, true); err == nil {
		t.Fatal("expected unforced FinishSwarmWithOptions(completed) to reject non-terminal tasks/open accord")
	}
	if cur, ok := mgr.GetSwarm(sid); !ok || cur.Members["v1"].State == MemberStateKilled {
		t.Fatalf("expected v1 untouched after rejected unforced finish, got ok=%v v1=%+v", ok, cur.Members["v1"])
	}
	// FinishSwarmWithForce(force=true, killMembers=true) kills remaining verifier v1 cleanly!
	finSnap, err := mgr.FinishSwarmWithForce(ctx, sid, coordConv, SwarmStatusCompleted, true, true, true)
	if err != nil {
		t.Fatalf("FinishSwarmWithForce: %v", err)
	}
	if finSnap.Status != SwarmStatusCompleted || finSnap.Members["v1"].State != MemberStateKilled {
		t.Fatalf("expected swarm completed and v1 killed, got status=%s v1=%+v", finSnap.Status, finSnap.Members["v1"])
	}
}

func TestBoardOverhaul_PrefixLookup_Delta_O1_Watermarks_AndLazyHistoricalBoot(t *testing.T) {
	t.Setenv(EnvStoreBackend, StoreBackendLocal)
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetTimingForTests(40*time.Millisecond, 15*time.Millisecond)

	coordConv := "conv-coord-board"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Board Overhaul Swarm", GoalPurpose: "Verify board filters, silent/notify, prefix lookup, O(1) helpers & lazy boot", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	// O(1) SwarmIDForConversation, ListSwarmSummaries, SwarmCounts.
	if gotID, ok := mgr.SwarmIDForConversation(coordConv); !ok || gotID != sid {
		t.Fatalf("SwarmIDForConversation failed: got (%q, %v) want %q", gotID, ok, sid)
	}
	counts := mgr.SwarmCounts()
	if counts.Active != 1 || counts.Total != 1 {
		t.Fatalf("unexpected SwarmCounts: %+v", counts)
	}
	sums := mgr.ListSwarmSummaries()
	if len(sums) != 1 || sums[0].SwarmID != sid {
		t.Fatalf("unexpected ListSwarmSummaries: %+v", sums)
	}

	// Capped member_spawned (<=240 chars) preserving full MemberRecord.Brief.
	longBrief := strings.Repeat("Detailed brief sentence. ", 25) // >600 chars
	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: longBrief})
	w2, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "Worker 2"})
	v1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Verifier 1"})
	if w1.Brief != longBrief {
		t.Fatalf("expected full Brief preserved on MemberRecord")
	}

	// Verify sharded active_convs/<sha256>.json has BoardSeq/LastSeenSeq/HasPendingAction watermarks!
	meta, ok, err := activeconv.ReadConvMeta(dir, w1.ConversationID)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || meta.BoardSeq == 0 || meta.SwarmID != sid {
		t.Fatalf("expected active_convs shard watermarks for w1, got ok=%v meta=%+v", ok, meta)
	}

	// PostBoard(Silent=true) with @w1 in prose -> MUST NOT wake w1!
	beforeW1 := len(ls.sentFor(w1.ConversationID))
	beforeW2 := len(ls.sentFor(w2.ConversationID))
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Text: "@w1 silent informational note", Silent: true,
	}); err != nil {
		t.Fatal(err)
	}
	// PostBoard(Notify=["w2"]) mentioning @w1 in prose -> MUST wake ONLY w2, NOT w1!
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Text: "Cross-referencing @w1 output for @w2", Notify: []string{"w2"},
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if len(ls.sentFor(w1.ConversationID)) != beforeW1 {
		t.Fatalf("Silent / Notify=[w2] post unexpectedly woke @w1!")
	}
	if len(ls.sentFor(w2.ConversationID)) <= beforeW2 {
		t.Fatalf("Notify=[w2] post failed to wake @w2!")
	}

	// Report artifact -> test 12-char hex prefix lookup, TaskArtifactDigest deterministic slot, and IncludePreview!
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: sid, CallerConvID: coordConv, Name: "t_art", Purpose: "Artifact test", Witnesses: []string{"v1"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_art", Assignee: "w1"})
	artBody := "# Verified Artifact Payload\nLine 2 of deterministic output."
	repTask, err := mgr.ReportWork(ReportWorkRequest{SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_art", Content: artBody, Summary: "Art ready"})
	if err != nil {
		t.Fatal(err)
	}
	fullDig, resolvedSlot, ok := mgr.TaskArtifactDigest(sid, "t_art", "")
	if !ok || resolvedSlot != "output" || fullDig != repTask.Artifacts["output"].Digest {
		t.Fatalf("TaskArtifactDigest mismatch: (%s, %s, %v)", fullDig, resolvedSlot, ok)
	}
	// 12-char prefix lookup with optional sha256: prefix!
	resDig, rawBytes, err := mgr.GetArtifactResolved(sid, "sha256:"+fullDig[:12])
	if err != nil || resDig != fullDig || string(rawBytes) != artBody {
		t.Fatalf("12-char prefix GetArtifactResolved failed: dig=%q err=%v", resDig, err)
	}
	// Too-short prefix (<12 hex) must fail!
	if _, err := mgr.GetArtifact(sid, fullDig[:8]); err == nil {
		t.Fatalf("expected <12 char hex prefix lookup to fail")
	}

	// Capped witness_reviewed board text (<=400 chars) preserving full ReviewRecord.Assessment.
	longAssess := strings.Repeat("Primary source verification detail. ", 25) // >900 chars
	revTask, err := mgr.WitnessReview(WitnessReviewRequest{SwarmID: sid, CallerConvID: v1.ConversationID, TaskName: "t_art", Dissent: false, Assessment: longAssess})
	if err != nil {
		t.Fatal(err)
	}
	if revTask.Reviews[0].Assessment != longAssess {
		t.Fatalf("expected full Assessment preserved in TaskRecord.Reviews")
	}

	// Verify board entry caps on member_spawned & witness_reviewed!
	fullRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, Format: "full", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range fullRes.Entries {
		if e.Action == "member_spawned" && len(e.Text) > maxSpawnBoardTextLen {
			t.Fatalf("member_spawned board text exceeded %d chars: len=%d", maxSpawnBoardTextLen, len(e.Text))
		}
		if e.Action == "witness_reviewed" && len(e.Text) > maxReviewBoardTextLen {
			t.Fatalf("witness_reviewed board text exceeded %d chars: len=%d", maxReviewBoardTextLen, len(e.Text))
		}
	}

	// ReadBoardWithOptions: IncludePreview on work_reported, Actions filter, Format=digest, and UnreadOnly default!
	prevRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: w2.ConversationID, Actions: []string{"work_reported"}, Format: "compact", IncludePreview: 32,
	})
	if err != nil || len(prevRes.Entries) != 1 || !strings.HasPrefix(prevRes.Entries[0].Meta["artifact_preview"], "# Verified Artifact") {
		t.Fatalf("expected artifact_preview on work_reported, got %+v err=%v", prevRes, err)
	}
	digRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: w2.ConversationID, Format: "digest",
	})
	if err != nil || digRes.Digest == nil || digRes.Digest.KindCounts[BoardKindCommitment] == 0 {
		t.Fatalf("expected populated BoardDigest, got %+v err=%v", digRes, err)
	}
	// Advance w2 cursor via unfiltered compact read, then post 1 new message ->
	// subsequent ReadBoardWithOptions with no since_seq/tail MUST default to unread_only=true and return ONLY that 1 new message!
	if _, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: w2.ConversationID}); err != nil {
		t.Fatal(err)
	}
	newPost, _ := mgr.PostBoard(PostBoardRequest{SwarmID: sid, CallerConvID: coordConv, Text: "Single unread post after cursor"})
	unreadRes, err := mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: w2.ConversationID})
	if err != nil || !unreadRes.UnreadOnly || len(unreadRes.Entries) != 1 || unreadRes.Entries[0].Seq != newPost.Seq {
		t.Fatalf("expected default unread_only=true to return only #%d, got %+v err=%v", newPost.Seq, unreadRes, err)
	}

	// Attention cap at 200 in onMemberWoken!
	for i := 0; i < 230; i++ {
		mgr.onMemberWoken(sid, "w2", uint64(i+1), "stress wake")
	}
	attSnap, _ := mgr.GetSwarm(sid)
	if len(attSnap.Attention) > maxAttentionEvents {
		t.Fatalf("expected Attention capped at %d in onMemberWoken, got %d", maxAttentionEvents, len(attSnap.Attention))
	}

	// Finalize task + finish swarm -> close manager -> reboot -> verify LAZY HISTORICAL BOOT!
	if _, err := mgr.ResolveTask(ResolveTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_art", Outcome: "accept", Reason: "ok"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.FinishSwarmWithOptions(ctx, sid, coordConv, SwarmStatusCompleted, true); err != nil {
		t.Fatal(err)
	}

	// Verify state.json is compact JSON (no indentation newlines) and sharded active_convs excludes completed swarm!
	rawState, err := os.ReadFile(filepath.Join(dir, "swarms", sid, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawState), "\n  ") {
		t.Fatalf("expected compact JSON in state.json (no MarshalIndent whitespace)")
	}
	if meta2, ok2, err2 := activeconv.ReadConvMeta(dir, w1.ConversationID); err2 != nil || ok2 {
		t.Fatalf("expected completed swarm excluded from active_convs shards, got ok=%v meta=%+v err=%v", ok2, meta2, err2)
	}
	if metaC, okC, errC := activeconv.ReadConvMeta(dir, coordConv); errC != nil || okC {
		t.Fatalf("expected completed swarm coordinator excluded from active_convs shards, got ok=%v meta=%+v err=%v", okC, metaC, errC)
	}

	mgr.Close()
	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(lazy boot): %v", err)
	}
	defer mgr2.Close()

	// Historical completed swarm MUST NOT open NexumStores/KeyVault at boot or during GetSwarm/ListSwarmSummaries/ReadBoard!
	lsHist, err := mgr2.getLiveShallow(sid)
	if err != nil {
		t.Fatal(err)
	}
	lsHist.mu.Lock()
	if lsHist.stores != nil || lsHist.vault != nil || lsHist.artifacts != nil {
		lsHist.mu.Unlock()
		t.Fatalf("expected completed historical swarm to boot LAZILY without opening stores/vault/artifacts")
	}
	lsHist.mu.Unlock()

	_, _ = mgr2.GetSwarm(sid)
	_ = mgr2.ListSwarmSummaries()
	_, _ = mgr2.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, Limit: 10})
	lsHist.mu.Lock()
	if lsHist.stores != nil || lsHist.vault != nil {
		lsHist.mu.Unlock()
		t.Fatalf("expected read-only GetSwarm/ListSwarmSummaries/ReadBoard NOT to hydrate historical Nexum stores")
	}
	lsHist.mu.Unlock()

	// Calling VerifySwarmProofs (in accords.go) MUST hydrate lazily on demand and verify 100%!
	proofs, err := mgr2.VerifySwarmProofs(sid, false)
	if err != nil || !proofs.AllVerified || !proofs.GoalPlanVerified || proofs.TotalChecked != 2 {
		t.Fatalf("VerifySwarmProofs lazy hydration failed: %+v err=%v", proofs, err)
	}
}

func TestPhase1To4EdgeCases_Debounce_IdleWitnessRewake_DeltaPriority_ChunkRollback_Clones(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// 1. Verify default adaptive debounces (50ms urgent / 200ms normal / 800ms fan-in) BEFORE overriding for tests!
	mgr.waker.mu.Lock()
	gotUrgent := mgr.waker.resolveDebounceLocked(wakeRequest{urgent: true})
	gotNormal := mgr.waker.resolveDebounceLocked(wakeRequest{})
	gotFanIn := mgr.waker.resolveDebounceLocked(wakeRequest{fanIn: true})
	mgr.waker.mu.Unlock()
	if gotUrgent != 50*time.Millisecond || gotNormal != 200*time.Millisecond || gotFanIn != 800*time.Millisecond {
		t.Fatalf("unexpected adaptive debounces: urgent=%v normal=%v fanIn=%v", gotUrgent, gotNormal, gotFanIn)
	}

	mgr.SetTimingForTests(20*time.Millisecond, 15*time.Millisecond)
	mgr.SetWakeRetryBackoffsForTests(nil) // disable wakeRouter retries to test watchdog IDLE reconciliation directly!
	mgr.SetWitnessStallTimeoutForTests(45 * time.Millisecond)

	coordConv := "conv-coord-edges"
	ls.setStatus(coordConv, "CASCADE_RUN_STATUS_IDLE")
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Edge Cases Swarm", GoalPurpose: "Verify IDLE witness rewake+escalation, watchdog reconcile, delta priority, chunk rollback, prefix ambiguity & clones", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	sid := snap.SwarmID

	w1, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "Worker 1"})
	vIdle, _ := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "vidle", Role: RoleVerifier, Brief: "Idle verifier"})

	// 2. Watchdog IDLE reconciliation when wakeRouter has 0 retries left!
	ls.setStatus(vIdle.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	_, _ = mgr.CreateTask(CreateTaskRequest{SwarmID: sid, CallerConvID: coordConv, Name: "t_idle_wit", Purpose: "Test idle witness rewake & escalation", Witnesses: []string{"vidle"}})
	_, _ = mgr.ClaimTask(ClaimTaskRequest{SwarmID: sid, CallerConvID: coordConv, TaskName: "t_idle_wit", Assignee: "w1"})
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: w1.ConversationID, TaskName: "t_idle_wit", Content: "Idle witness check output", Summary: "Needs review",
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	if len(ls.sentFor(vIdle.ConversationID)) != 0 {
		t.Fatalf("expected 0 sends while vidle is RUNNING")
	}
	// Flip vidle to IDLE -> watchdog MUST reconcile PendingWakeSeq AND later trigger liveness re-wake + escalation to @coordinator!
	beforeCoord := len(ls.sentFor(coordConv))
	ls.setStatus(vIdle.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	deadline := time.Now().Add(2 * time.Second)
	var sawRewake, sawCoordEscalation bool
	for time.Now().Before(deadline) {
		for _, m := range ls.sentFor(vIdle.ConversationID) {
			if strings.Contains(m.Prompt, "LIVENESS RE-WAKE") || strings.Contains(m.Prompt, "reconciled missed wake") {
				sawRewake = true
			}
		}
		for _, m := range ls.sentFor(coordConv)[beforeCoord:] {
			if strings.Contains(m.Prompt, "WITNESS LIVENESS ESCALATION") && strings.Contains(m.Prompt, "t_idle_wit") {
				sawCoordEscalation = true
			}
		}
		if sawRewake && sawCoordEscalation {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !sawRewake || !sawCoordEscalation {
		t.Fatalf("expected watchdog IDLE reconciliation/rewake (%v) AND escalation to @coordinator (%v)", sawRewake, sawCoordEscalation)
	}

	// 3. Recipient-routed BuildPreInvocationDelta: unsubscribed silent post skipped, unrelated task_created
	//    cards filtered out, and >8 relevant subscribed-channel entries emit an explicit omission footer with since_seq!
	_, _ = mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: sid, CallerConvID: w1.ConversationID})
	_, _ = mgr.PostBoard(PostBoardRequest{SwarmID: sid, CallerConvID: coordConv, Text: "SILENT-MARKER-DO-NOT-SHOW @w1", Silent: true})
	_, _ = mgr.PostBoard(PostBoardRequest{SwarmID: sid, CallerConvID: coordConv, Text: "@w1 PRIORITY-MENTION-MARKER check interface"})
	// Generate 10 unrelated task_created cards -> must be filtered out of w1's recipient-routed delta.
	for i := 0; i < 10; i++ {
		_, _ = mgr.CreateTask(CreateTaskRequest{
			SwarmID: sid, CallerConvID: coordConv, Name: "noise_" + string(rune('a'+i)), Purpose: "Low priority noise card",
		})
	}
	delta := mgr.BuildPreInvocationDelta(w1.ConversationID)
	if strings.Contains(delta, "SILENT-MARKER-DO-NOT-SHOW") {
		t.Fatalf("expected unsubscribed silent post excluded from BuildPreInvocationDelta, got:\n%s", delta)
	}
	if !strings.Contains(delta, "PRIORITY-MENTION-MARKER") {
		t.Fatalf("expected direct @w1 mention in recipient-routed delta, got:\n%s", delta)
	}
	if strings.Contains(delta, "noise_a") {
		t.Fatalf("expected unrelated task_created cards filtered out of recipient-routed delta, got:\n%s", delta)
	}
	// Now emit 10 relevant entries on auto-subscribed "contracts" channel (passive silent:true) -> >8 triggers omission footer with since_seq=.
	for i := 0; i < 10; i++ {
		_, _ = mgr.PostBoard(PostBoardRequest{
			SwarmID: sid, CallerConvID: coordConv, Channel: DefaultChannelContracts, Silent: true,
			Text: fmt.Sprintf("CONTRACT-DELTA-%02d schema update", i),
		})
	}
	deltaOverflow := mgr.BuildPreInvocationDelta(w1.ConversationID)
	if !strings.Contains(deltaOverflow, "relevant omitted") || !strings.Contains(deltaOverflow, "since_seq=") {
		t.Fatalf("expected omission footer with exact since_seq cursor when >8 relevant entries exist, got:\n%s", deltaOverflow)
	}

	// 4. Chunk-safe CreateTasksBatch rollback: (maxNexumPlanRevisionTasks+2) tasks where chunk 1 succeeds in GoalStore
	//    and chunk 2 fails Nexum validation (invalid Outputs slot name on final task) ->
	//    chunk 1 tasks MUST remain in ls.state.Tasks & TaskOrder (state.json <-> GoalStore parity!), chunk 2 rolled back!
	chunkCap := maxNexumPlanRevisionTasks
	chunkReqs := make([]CreateTaskRequest, chunkCap+2)
	for i := 0; i < len(chunkReqs); i++ {
		var outs []string
		if i == chunkCap+1 {
			outs = []string{"dup", "dup"} // triggers nex.ErrTaskSpec (uniqueStrings) in chunk 2 GoalStore.Apply!
		}
		chunkReqs[i] = CreateTaskRequest{
			Name:    fmt.Sprintf("chk_%03d", i),
			Purpose: "Chunk rollback test task",
			Outputs: outs,
		}
	}
	if _, err := mgr.CreateTasksBatch(sid, coordConv, chunkReqs); err == nil {
		t.Fatalf("expected chunk 2 GoalStore.Apply validation error for invalid Outputs slot name")
	}
	afterChunk, _ := mgr.GetSwarm(sid)
	if _, ok := afterChunk.Tasks[chunkReqs[0].Name]; !ok {
		t.Fatalf("expected committed chunk-1 task %q preserved in state after chunk-2 failure", chunkReqs[0].Name)
	}
	if _, ok := afterChunk.Tasks[chunkReqs[chunkCap-1].Name]; !ok {
		t.Fatalf("expected committed chunk-1 task %q preserved in state after chunk-2 failure", chunkReqs[chunkCap-1].Name)
	}
	if _, ok := afterChunk.Tasks[chunkReqs[chunkCap].Name]; ok {
		t.Fatalf("expected uncommitted chunk-2 task %q rolled back from state", chunkReqs[chunkCap].Name)
	}
	if _, ok := afterChunk.Tasks[chunkReqs[chunkCap+1].Name]; ok {
		t.Fatalf("expected failed chunk-2 task %q rolled back from state", chunkReqs[chunkCap+1].Name)
	}

	// 5. Ambiguous 12-char hex prefix rejection in ArtifactStore.ResolveDigest / GetByDigest!
	artDir := t.TempDir()
	as, err := OpenArtifactStore(artDir)
	if err != nil {
		t.Fatal(err)
	}
	h1 := "abcdef012345" + strings.Repeat("1", 52)
	h2 := "abcdef012345" + strings.Repeat("2", 52)
	_ = os.WriteFile(filepath.Join(artDir, h1), []byte("a"), 0o600)
	_ = os.WriteFile(filepath.Join(artDir, h2), []byte("b"), 0o600)
	if _, err := as.ResolveDigest("abcdef012345"); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguous prefix error, got %v", err)
	}

	// 6. Explicit struct clone deep-copy isolation!
	snapCopy, ok := mgr.GetSwarm(sid)
	if !ok {
		t.Fatal("GetSwarm missing")
	}
	snapCopy.Members["w1"].Brief = "MUTATED"
	snapCopy.Tasks["t_idle_wit"].RequiredWitnesses[0] = "MUTATED"
	snapCopy.Tasks["t_idle_wit"].Artifacts["output"] = nex.ArtifactRef{Digest: "MUTATED"}
	snapFresh, _ := mgr.GetSwarm(sid)
	if snapFresh.Members["w1"].Brief == "MUTATED" ||
		snapFresh.Tasks["t_idle_wit"].RequiredWitnesses[0] == "MUTATED" ||
		snapFresh.Tasks["t_idle_wit"].Artifacts["output"].Digest == "MUTATED" {
		t.Fatalf("explicit struct clone leaked mutable reference back into live swarm state!")
	}

	// 7. Verify sharded active_convs resyncs on CreateTask (sync) AND OpenAccord (async via appendBoardLocked -> idxSyncCh).
	readActiveMeta := func(cid string) activeconv.Meta {
		meta, ok, err := activeconv.ReadConvMeta(dir, cid)
		if err != nil {
			t.Fatalf("ReadConvMeta(%s): %v", cid, err)
		}
		if !ok {
			t.Fatalf("expected active_convs shard for %s", cid)
		}
		return meta
	}
	w1Conv := snapFresh.Members["w1"].ConversationID
	beforeTaskSeq := readActiveMeta(w1Conv).BoardSeq
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "t_sync_check",
		Purpose:      "verify CreateTask syncs active_convs shard board_seq for relevant member",
		Witnesses:    []string{"w1"},
	}); err != nil {
		t.Fatal(err)
	}
	afterTaskIdx := readActiveMeta(w1Conv)
	if afterTaskIdx.BoardSeq <= beforeTaskSeq {
		t.Fatalf("expected CreateTask targeting w1 to immediately advance active_convs shard board_seq (%d -> %d)", beforeTaskSeq, afterTaskIdx.BoardSeq)
	}
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "idx_sync_gate",
		Purpose:      "Verify appendBoardLocked idxSyncCh resync updates active_convs shard",
		Privacy:      nex.BallotPrivacyPublic,
		Voters:       []string{"w1", "vidle"},
		Options: []AccordOptionSpec{
			{ID: "yes", Title: "Yes"},
			{ID: "no", Title: "No"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	idxDeadline := time.Now().Add(2 * time.Second)
	for {
		cur := readActiveMeta(w1Conv)
		if cur.BoardSeq > afterTaskIdx.BoardSeq && cur.HasPendingAction {
			break
		}
		if time.Now().After(idxDeadline) {
			t.Fatalf("expected OpenAccord appendBoardLocked -> idxSyncCh to update active_convs shard board_seq & has_pending_action, got %+v (prev seq=%d)", cur, afterTaskIdx.BoardSeq)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 8. N4: SendUserCascadeMessage failure MUST record PendingWakeSeq so watchdog reconciles on next IDLE tick!
	beforeFailW1 := len(ls.sentFor(w1Conv))
	ls.mu.Lock()
	ls.failNextSend[w1Conv] = 1
	ls.statuses[w1Conv] = "CASCADE_RUN_STATUS_IDLE"
	ls.mu.Unlock()
	if _, err := mgr.PostBoard(PostBoardRequest{
		SwarmID: sid, CallerConvID: coordConv, Text: "@w1 please check send-error recovery",
	}); err != nil {
		t.Fatal(err)
	}
	recDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(recDeadline) && len(ls.sentFor(w1Conv)) == beforeFailW1 {
		time.Sleep(15 * time.Millisecond)
	}
	if len(ls.sentFor(w1Conv)) <= beforeFailW1 {
		t.Fatalf("N4: expected watchdog IDLE reconciliation to retry wake after transient SendUserCascadeMessage failure")
	}

	// 9. N5: Watchdog prunes witnessRewoken / witnessEscalated / reconcileCooldown / handledSteps once swarm finishes!
	if _, err := mgr.FinishSwarmWithOptions(ctx, sid, coordConv, SwarmStatusCancelled, true); err != nil {
		t.Fatal(err)
	}
	mgr.watchdog.tick()
	mgr.watchdog.mu.Lock()
	rewokenN := len(mgr.watchdog.witnessRewoken)
	escalatedN := len(mgr.watchdog.witnessEscalated)
	handledN := len(mgr.watchdog.handledSteps)
	mgr.watchdog.mu.Unlock()
	if rewokenN != 0 || escalatedN != 0 || handledN != 0 {
		t.Fatalf("N5: expected watchdog tracking maps pruned after swarm completion, got rewoken=%d escalated=%d handled=%d",
			rewokenN, escalatedN, handledN)
	}
}

func TestFinishSwarm_RejectsNonCoordinator(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-fin"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Finish Auth Test", GoalPurpose: "Reject non-coordinator FinishSwarm", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "worker1", Role: RoleWorker, Brief: "work",
	})
	if err != nil {
		t.Fatal(err)
	}
	v, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "ver1", Role: RoleVerifier, Brief: "verify",
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, badConv := range []string{w.ConversationID, v.ConversationID} {
		if _, err := mgr.FinishSwarmWithOptions(ctx, snap.SwarmID, badConv, SwarmStatusCompleted, true); err == nil {
			t.Fatalf("expected non-coordinator %q FinishSwarmWithOptions to fail", badConv)
		}
		if _, err := mgr.FinishSwarm(snap.SwarmID, badConv, SwarmStatusCancelled); err == nil {
			t.Fatalf("expected non-coordinator %q FinishSwarm to fail", badConv)
		}
	}

	after, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || after.Status != SwarmStatusActive {
		t.Fatalf("expected swarm to remain active after unauthorized FinishSwarm, got %+v", after)
	}
	if after.Members["worker1"].State == MemberStateKilled || after.Members["ver1"].State == MemberStateKilled {
		t.Fatalf("expected members untouched after rejected FinishSwarmWithOptions(killMembers=true)")
	}

	fin, err := mgr.FinishSwarmWithOptions(ctx, snap.SwarmID, coordConv, SwarmStatusCompleted, true)
	if err != nil || fin.Status != SwarmStatusCompleted {
		t.Fatalf("expected coordinator FinishSwarmWithOptions to succeed, got %+v err=%v", fin, err)
	}
}

func TestResolveSwarmAndMember_RejectsEmptyCallerConvID(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-empty"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Empty Caller Guard", GoalPurpose: "Fail closed on empty callerConvID", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := mgr.resolveSwarmAndMember(snap.SwarmID, ""); err == nil {
		t.Fatal("expected resolveSwarmAndMember with empty callerConvID to fail closed")
	}
	if _, _, err := mgr.resolveSwarmAndMember(snap.SwarmID, "   "); err == nil {
		t.Fatal("expected resolveSwarmAndMember with whitespace callerConvID to fail closed")
	}
	if _, err := mgr.PostBoard(PostBoardRequest{SwarmID: snap.SwarmID, CallerConvID: "", Text: "spoof"}); err == nil {
		t.Fatal("expected PostBoard with empty callerConvID to fail closed")
	}
	if _, err := mgr.FinishSwarm(snap.SwarmID, "", SwarmStatusCancelled); err == nil {
		t.Fatal("expected FinishSwarm with empty callerConvID to fail closed")
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{SwarmID: snap.SwarmID, CallerConvID: "", Name: "t_spoof", Purpose: "spoof"}); err == nil {
		t.Fatal("expected CreateTask with empty callerConvID to fail closed")
	}
}

func TestSpawnBatch_RejectsWorkerBeforeVaultWrite(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-vault"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Pre-Vault Auth Test", GoalPurpose: "Reject worker batch spawn before KeyVault write", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.SpawnMemberBatch(ctx, SpawnMemberBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, Name: "rogue", N: 3, Role: RoleWorker, Brief: "unauthorized",
	}); err == nil {
		t.Fatal("expected worker SpawnMemberBatch to fail")
	}
	if _, err := mgr.SpawnMembersMixed(ctx, SpawnMembersMixedRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID,
		Members: []SpawnMemberRequest{{Name: "rogue-mix-1", Role: RoleWorker, Brief: "unauthorized"}},
	}); err == nil {
		t.Fatal("expected worker SpawnMembersMixed to fail")
	}

	live, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"rogue-1", "rogue-2", "rogue-3", "rogue-mix-1"} {
		if _, _, ok, _ := live.vault.Identity(id); ok {
			t.Fatalf("expected no KeyVault identity minted for %q when unauthorized spawn was rejected", id)
		}
	}
}

func TestResolveTasksBatch_SkipsBlockFastDissent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-bf"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "BlockFast Batch Resolve", GoalPurpose: "Ensure AcceptAllReviewed skips block_fast dissent", CoordinatorConvID: coordConv,
		AutoSettle: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verify 1",
	})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "verify 2",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_bf", Purpose: "Test block_fast",
		Witnesses: []string{"v1", "v2"}, DissentPolicy: "block_fast",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_bf", Witnesses: []string{"v1", "v2"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_bf",
		Content: "deliverable", Summary: "done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatal(err)
	}
	// First witness approves, second witness dissents -> block_fast transitions to reviewed with blocking dissent.
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_bf", Dissent: false, Assessment: "looks ok",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v2.ConversationID, TaskName: "t_bf", Dissent: true, Assessment: "blocking defect",
	}); err != nil {
		t.Fatal(err)
	}

	res, err := mgr.ResolveTasksBatch(ResolveTasksBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, AcceptAllReviewed: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Resolved) != 0 {
		t.Fatalf("expected ResolveTasksBatch(AcceptAllReviewed) to skip block_fast dissented task, got %+v", res.Resolved)
	}
	cur, _ := mgr.GetSwarm(snap.SwarmID)
	if cur.Tasks["t_bf"].Status != TaskStatusReviewed {
		t.Fatalf("expected t_bf to stay TaskStatusReviewed, got %s", cur.Tasks["t_bf"].Status)
	}
}

func TestWitnessReview_EmptyDissentPolicyBlocksAutoSettle(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-empty-pol"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Empty Dissent Policy", GoalPurpose: "Ensure legacy empty DissentPolicy blocks AutoSettle", CoordinatorConvID: coordConv,
		AutoSettle: true, MaxAutoRework: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verify",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_legacy", Purpose: "Legacy task",
		Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_legacy", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	// Simulate a legacy state.json task with empty DissentPolicy.
	live, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	live.state.Tasks["t_legacy"].DissentPolicy = ""
	live.mu.Unlock()

	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_legacy",
		Content: "deliverable", Summary: "done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatal(err)
	}
	revTask, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_legacy", Dissent: true, Assessment: "defect found",
	})
	if err != nil {
		t.Fatal(err)
	}
	if revTask.Status == TaskStatusAccepted {
		t.Fatalf("expected empty DissentPolicy dissent NOT to auto-accept under AutoSettle, got %s", revTask.Status)
	}
	if revTask.Generation != 2 || revTask.Status != TaskStatusActive {
		t.Fatalf("expected auto-rework gen=2 active after blocking dissent, got gen=%d status=%s", revTask.Generation, revTask.Status)
	}
}

func TestSwitchModel_EnforcesRankAndWitnessFamily(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Verify cost rank cap helper directly (maxCostTierRankLocked hook returns 0 until t6a wires Recursion.MaxCostTierRank).
	if err := checkModelRankCap(4, 3); err == nil {
		t.Fatal("expected checkModelRankCap(4, 3) to reject rank exceeding cap")
	}
	if err := checkModelRankCap(3, 3); err != nil {
		t.Fatalf("expected checkModelRankCap(3, 3) to pass, got %v", err)
	}
	if err := checkModelRankCap(4, 0); err != nil {
		t.Fatalf("expected uncapped checkModelRankCap(4, 0) to pass, got %v", err)
	}

	coordConv := "conv-coord-switch"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "SwitchModel Guard Test", GoalPurpose: "Guard active witness family switch and cost rank", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	live, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	if got := live.maxCostTierRankLocked(); got != 0 {
		live.mu.Unlock()
		t.Fatalf("expected default maxCostTierRankLocked=0, got %d", got)
	}
	live.mu.Unlock()

	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Model: "hydrogen-high", Brief: "work",
	})
	if err != nil {
		t.Fatal(err)
	}
	vGoogle, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v_goog", Role: RoleVerifier, Model: "hydrogen-high", Brief: "verify google",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_fam", Purpose: "Dual family test",
		Witnesses: []string{"v_goog"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_fam", Witnesses: []string{"v_goog"},
	}); err != nil {
		t.Fatal(err)
	}

	// Non-coordinator witness switching to DIFFERENT ModelFamily (google -> anthropic) MUST fail while active witness!
	if _, err := mgr.SwitchModel(ctx, snap.SwarmID, vGoogle.ConversationID, "v_goog", "opus"); err == nil {
		t.Fatal("expected active witness non-coordinator cross-family SwitchModel to fail")
	}
	// Non-coordinator witness switching within SAME ModelFamily (google -> google) MUST succeed!
	if mem, err := mgr.SwitchModel(ctx, snap.SwarmID, vGoogle.ConversationID, "v_goog", "flash-lite"); err != nil || mem.ModelFamily != "google" {
		t.Fatalf("expected same-family SwitchModel to succeed, got mem=%+v err=%v", mem, err)
	}
	// Coordinator switching witness's model family IS allowed.
	if mem, err := mgr.SwitchModel(ctx, snap.SwarmID, coordConv, "v_goog", "opus"); err != nil || mem.ModelFamily != "anthropic" {
		t.Fatalf("expected coordinator SwitchModel to succeed, got mem=%+v err=%v", mem, err)
	}
	// Once task becomes terminal, witness may switch family freely.
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_fam", Outcome: "incomplete", Reason: "done testing",
	}); err != nil {
		t.Fatal(err)
	}
	if mem, err := mgr.SwitchModel(ctx, snap.SwarmID, vGoogle.ConversationID, "v_goog", "hydrogen-high"); err != nil || mem.ModelFamily != "google" {
		t.Fatalf("expected witness SwitchModel after terminal task to succeed, got mem=%+v err=%v", mem, err)
	}
}

type mockFedDispatcher struct {
	mu     sync.Mutex
	closed []string
}

func (d *mockFedDispatcher) RegisterRemoteMember(_ context.Context, _ string, mem *MemberRecord) (string, error) {
	return "call-" + mem.Name, nil
}
func (d *mockFedDispatcher) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	return nil
}
func (d *mockFedDispatcher) DispatchRemoteReview(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ string, _ []byte) error {
	return nil
}
func (d *mockFedDispatcher) CloseRemoteMember(_ context.Context, _ string, mem *MemberRecord) error {
	d.mu.Lock()
	d.closed = append(d.closed, mem.Name)
	d.mu.Unlock()
	return nil
}

func TestKillMembersBatch_ClosesRemoteComlink(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	fed := &mockFedDispatcher{}
	mgr.SetFederationDispatcher(fed)

	coordConv := "conv-coord-kill-batch"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "KillBatch Comlink", GoalPurpose: "Verify KillMembersBatch closes TransportComlink members", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "rem-w1", Role: RoleWorker,
		Transport: TransportComlink, ComlinkPeer: "peer-remote", Brief: "remote work",
	}); err != nil {
		t.Fatal(err)
	}
	localMem, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "loc-w1", Role: RoleWorker, Brief: "local work",
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := mgr.KillMembersBatch(ctx, KillMembersBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, KillAll: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Killed) != 2 {
		t.Fatalf("expected 2 killed members, got %d (%+v)", len(res.Killed), res)
	}
	fed.mu.Lock()
	closedCopy := slices.Clone(fed.closed)
	fed.mu.Unlock()
	if len(closedCopy) != 1 || closedCopy[0] != "rem-w1" {
		t.Fatalf("expected CloseRemoteMember called for rem-w1 only, got %v", closedCopy)
	}
	ls.mu.Lock()
	cancelledCopy := slices.Clone(ls.cancelled)
	ls.mu.Unlock()
	if !slices.Contains(cancelledCopy, localMem.ConversationID) {
		t.Fatalf("expected CancelCascadeInvocation for local member %q, got %v", localMem.ConversationID, cancelledCopy)
	}
}

func TestVerifySwarmProofs_DetectsTamperedGoalPlan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-tamper"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "GoalPlan Verification", GoalPurpose: "Verify GoalPlan signature & anchors", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	w, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "work",
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verify",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "t_anchor", Purpose: "Anchored task",
		Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_anchor", Witnesses: []string{"v1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, TaskName: "t_anchor",
		Content: "ok", Summary: "done", Outcome: nex.WorkCompleted,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: snap.SwarmID, CallerConvID: v1.ConversationID, TaskName: "t_anchor", Dissent: false, Assessment: "approved",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_anchor", Outcome: "accept", Reason: "ok",
	}); err != nil {
		t.Fatal(err)
	}
	// Also test ProposeAccordOption rejects non-voters (including @coordinator) upfront!
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, GateID: "g_anchor", Purpose: "Anchor check",
		AllowProposals: true, Voters: []string{"v1"}, Options: []AccordOptionSpec{{ID: "opt1", Title: "Opt 1"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: snap.SwarmID, CallerConvID: w.ConversationID, GateID: "g_anchor", Option: AccordOptionSpec{ID: "bad_w", Title: "Non-voter"},
	}); err == nil {
		t.Fatal("expected ProposeAccordOption from non-voter worker to fail upfront")
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, GateID: "g_anchor", Option: AccordOptionSpec{ID: "bad_c", Title: "Coordinator"},
	}); err == nil {
		t.Fatal("expected ProposeAccordOption from @coordinator to fail upfront")
	}

	// Clean verification passes and appends goal_plan at END of report.Items.
	rep, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || !rep.AllVerified || !rep.GoalPlanVerified || rep.TotalChecked != 2 {
		t.Fatalf("expected clean VerifySwarmProofs with GoalPlanVerified=true, TotalChecked=2: %+v err=%v", rep, err)
	}
	if rep.Items[0].Kind != "task_handoff" || rep.Items[len(rep.Items)-1].Kind != "goal_plan" || !rep.Items[len(rep.Items)-1].Verified {
		t.Fatalf("expected Items[0]=task_handoff and last=goal_plan(verified), got %+v", rep.Items)
	}

	live, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Tamper NexumPlanHead -> fails VerifyGoalPlan.
	live.mu.Lock()
	origPlanHead := live.state.NexumPlanHead
	live.state.NexumPlanHead = strings.Repeat("0", len(origPlanHead))
	live.mu.Unlock()
	badHeadRep, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || badHeadRep.AllVerified || badHeadRep.GoalPlanVerified {
		t.Fatalf("expected tampered NexumPlanHead to fail GoalPlan verification: %+v err=%v", badHeadRep, err)
	}

	// 2. Empty NexumGoalID -> fails closed.
	live.mu.Lock()
	live.state.NexumPlanHead = origPlanHead
	origGoalID := live.state.NexumGoalID
	live.state.NexumGoalID = ""
	live.mu.Unlock()
	emptyGoalRep, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || emptyGoalRep.AllVerified || emptyGoalRep.GoalPlanVerified {
		t.Fatalf("expected empty NexumGoalID to fail closed: %+v err=%v", emptyGoalRep, err)
	}

	// 3. Unregistered AccordID in snapshot -> fails anchor check.
	live.mu.Lock()
	live.state.NexumGoalID = origGoalID
	origAccordID := live.state.Accords["g_anchor"].AccordID
	live.state.Accords["g_anchor"].AccordID = "forged-accord-id"
	live.mu.Unlock()
	forgedAccRep, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || forgedAccRep.AllVerified || forgedAccRep.GoalPlanVerified {
		t.Fatalf("expected unregistered AccordID to fail GoalPlan anchor check: %+v err=%v", forgedAccRep, err)
	}

	// 4. Forged coordinator PublicID -> fails Planners check.
	live.mu.Lock()
	live.state.Accords["g_anchor"].AccordID = origAccordID
	origCoordPub := live.state.Members[RoleCoordinator].PublicID
	live.state.Members[RoleCoordinator].PublicID = "forged-pub"
	live.mu.Unlock()
	forgedPlannerRep, err := mgr.VerifySwarmProofs(snap.SwarmID, false)
	if err != nil || forgedPlannerRep.AllVerified || forgedPlannerRep.GoalPlanVerified {
		t.Fatalf("expected forged coordinator PublicID to fail Planners check: %+v err=%v", forgedPlannerRep, err)
	}

	live.mu.Lock()
	live.state.Members[RoleCoordinator].PublicID = origCoordPub
	live.mu.Unlock()
}

func TestLateSpawnedWorkerCursorStartsAtHead(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-cursor"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Late Spawn Cursor", GoalPurpose: "Skip stale Wave-1 board entries on late spawn", CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 30; i++ {
		if _, err := mgr.PostBoard(PostBoardRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Text: fmt.Sprintf("Wave-1 chatter #%d", i), Silent: true,
		}); err != nil {
			t.Fatal(err)
		}
	}
	preSpawnSnap, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm missing")
	}
	preSeq := preSpawnSnap.BoardSeq
	if preSeq < 31 {
		t.Fatalf("expected preSeq >= 31, got %d", preSeq)
	}

	lateW, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "wave2-w1", Role: RoleWorker, Brief: "Wave 2 work",
	})
	if err != nil {
		t.Fatal(err)
	}
	if lateW.LastReadSeq != preSeq || lateW.LastSeenPromptSeq != preSeq {
		t.Fatalf("expected late-spawned worker cursors initialized to pre-spawn BoardSeq %d, got (%d, %d)",
			preSeq, lateW.LastReadSeq, lateW.LastSeenPromptSeq)
	}

	// Default first ReadBoardWithOptions MUST auto-enable unread_only=true and return ONLY entries after preSeq (1 spawn card), NOT the 30 Wave-1 entries!
	res, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: snap.SwarmID, CallerConvID: lateW.ConversationID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.UnreadOnly || res.AppliedSinceSeq != preSeq {
		t.Fatalf("expected unread_only=true applied_since_seq=%d, got %+v", preSeq, res)
	}
	if len(res.Entries) != 1 || res.Entries[0].Action != "member_spawned" || res.Entries[0].Seq != preSeq+1 {
		t.Fatalf("expected only own spawn card #%d, got %d entries: %+v", preSeq+1, len(res.Entries), res.Entries)
	}
}

func TestWatchdogSupervisor_LiteQuotaSpilloverAndRetries(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ls := newFakeSwarmLS()
	// Start with Flash Lite at 0% quota and Flash Next at 80% -> supervisor MUST spill over to flash-next!
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 3.5 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 0},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_TEST_FLASH_NEXT", QuotaKnown: true, QuotaPct: 80},
	})
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Watchdog Quota Spillover", GoalPurpose: "Verify ask_question supervisor spillover and retries",
		CoordinatorConvID: "conv-wd-coord",
	})
	if err != nil {
		t.Fatal(err)
	}
	target := watchedMember{
		swarmID: snap.SwarmID, swarmGoal: snap.GoalPurpose, memberName: "w1",
		convID: "conv-w1", permissionPolicy: schema.PermissionPolicyYOLO,
	}
	ws := lsclient.WaitingStep{
		ConversationID: "conv-w1", TrajectoryID: "traj-1", StepIndex: 1, Kind: "ask_question",
		Questions: []lsclient.AskQuestionEntry{{
			Question: "Choose mode?",
			Options:  []lsclient.AskQuestionOption{{ID: "opt1", Text: "Fast"}, {ID: "opt2", Text: "Safe"}},
		}},
	}

	// 1. 0% Flash Lite quota spills supervisor creation & turn straight to flash-next.
	answers := mgr.watchdog.answerWorkerQuestions(ctx, target, ws)
	if len(answers) != 1 || len(answers[0].SelectedOptionIDs) != 1 || answers[0].SelectedOptionIDs[0] != "opt1" {
		t.Fatalf("unexpected answers on 0%% spillover: %+v", answers)
	}
	mgr.watchdog.coordMu.Lock()
	supConv := mgr.watchdog.coordConvs[snap.SwarmID]
	mgr.watchdog.coordMu.Unlock()
	sent := ls.sentFor(supConv)
	if len(sent) != 1 || sent[0].PlanModel != "MODEL_TEST_FLASH_NEXT" {
		t.Fatalf("expected 0%% Flash Lite spillover to send PlanModel=MODEL_TEST_FLASH_NEXT, got %+v", sent)
	}

	// 2. Restore Flash Lite quota -> next turn on existing supervisor conv refreshes back to flash-lite;
	//    inject send error on flash-lite -> retries once on resolved flash-next!
	ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 3.5 Flash Lite", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaKnown: true, QuotaPct: 90},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_TEST_FLASH_NEXT", QuotaKnown: true, QuotaPct: 80},
	})
	ls.mu.Lock()
	ls.failNextSend[supConv] = 1
	ls.mu.Unlock()
	ls.enqueueReplies(supConv, `{"answers":[{"question_index":0,"selected_option_ids":["opt2"],"write_in_response":"Recovered via flash-next"}]}`)

	answers2 := mgr.watchdog.answerWorkerQuestions(ctx, target, ws)
	if len(answers2) != 1 || len(answers2[0].SelectedOptionIDs) != 1 || answers2[0].SelectedOptionIDs[0] != "opt2" {
		t.Fatalf("expected flash-next retry to return opt2, got %+v", answers2)
	}
	sent = ls.sentFor(supConv)
	if len(sent) != 2 || sent[1].PlanModel != "MODEL_TEST_FLASH_NEXT" {
		t.Fatalf("expected send-failure retry to use PlanModel=MODEL_TEST_FLASH_NEXT, got %+v", sent)
	}

	// 3. Invalid JSON reply from Flash Lite -> retries once on schema.DefaultCoordinatorModel!
	ls.enqueueReplies(supConv,
		`Sorry, I am not sure what JSON format you want.`,
		`{"answers":[{"question_index":0,"selected_option_ids":["opt2"],"write_in_response":"Coordinator JSON retry"}]}`,
	)
	answers3 := mgr.watchdog.answerWorkerQuestions(ctx, target, ws)
	if len(answers3) != 1 || answers3[0].WriteInResponse != "Coordinator JSON retry" {
		t.Fatalf("expected DefaultCoordinatorModel retry on malformed JSON, got %+v", answers3)
	}
	sent = ls.sentFor(supConv)
	if len(sent) != 4 || sent[2].PlanModel != "MODEL_TEST_FLASH_LITE" || sent[3].PlanModel != "MODEL_TEST_HYDROGEN_HIGH" {
		t.Fatalf("expected turn 3 flash-lite then retry MODEL_TEST_HYDROGEN_HIGH (%s), got sent=%+v", schema.DefaultCoordinatorModel, sent)
	}
}

func TestKillMembersBatch_SingularPluralWording(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	coordConv := "conv-coord-kill-wording"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "KillBatch Wording",
		GoalPurpose:       "Verify singular/plural batch kill and shared detach board messages",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}

	spawnWorker := func(name string, inherited bool) {
		t.Helper()
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: name, Role: RoleWorker, Brief: "work " + name,
		}); err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		if inherited {
			live, err := mgr.getLive(snap.SwarmID)
			if err != nil {
				t.Fatal(err)
			}
			live.mu.Lock()
			if m := live.state.Members[name]; m != nil {
				m.Inherited = true
			}
			live.mu.Unlock()
		}
	}

	// Case 1: 1 killed + 1 shared detached -> singular "1 member" and "1 shared member".
	spawnWorker("loc-1", false)
	spawnWorker("shr-1", true)
	if _, err := mgr.KillMembersBatch(ctx, KillMembersBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Names: []string{"loc-1", "shr-1"},
	}); err != nil {
		t.Fatal(err)
	}

	// Case 2: 2 killed + 0 detached -> plural "2 members".
	spawnWorker("loc-2", false)
	spawnWorker("loc-3", false)
	if _, err := mgr.KillMembersBatch(ctx, KillMembersBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Names: []string{"loc-2", "loc-3"},
	}); err != nil {
		t.Fatal(err)
	}

	// Case 3: 1 killed + 2 shared detached -> singular "1 member", plural "2 shared members".
	spawnWorker("loc-4", false)
	spawnWorker("shr-2", true)
	spawnWorker("shr-3", true)
	if _, err := mgr.KillMembersBatch(ctx, KillMembersBatchRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Names: []string{"loc-4", "shr-2", "shr-3"},
	}); err != nil {
		t.Fatal(err)
	}

	entries, _, err := mgr.ReadBoard(snap.SwarmID, coordConv, 0, "", "", "", 50)
	if err != nil {
		t.Fatal(err)
	}
	var batchTexts []string
	for _, e := range entries {
		if e.Action == "members_batch_killed" {
			batchTexts = append(batchTexts, e.Text)
		}
	}
	if len(batchTexts) != 3 {
		t.Fatalf("expected 3 members_batch_killed entries, got %d: %v", len(batchTexts), batchTexts)
	}
	if want := "Batch killed 1 member (@loc-1); detached 1 shared member (@shr-1, active sessions preserved)"; batchTexts[0] != want {
		t.Fatalf("case 1 mismatch:\n got: %q\nwant: %q", batchTexts[0], want)
	}
	if want := "Batch killed 2 members: @loc-2, @loc-3"; batchTexts[1] != want {
		t.Fatalf("case 2 mismatch:\n got: %q\nwant: %q", batchTexts[1], want)
	}
	if want := "Batch killed 1 member (@loc-4); detached 2 shared members (@shr-2, @shr-3, active sessions preserved)"; batchTexts[2] != want {
		t.Fatalf("case 3 mismatch:\n got: %q\nwant: %q", batchTexts[2], want)
	}
}

func TestWakePromptsPreserveLongAcceptanceCriteria(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetTimingForTests(50*time.Millisecond, 15*time.Millisecond)
	mgr.watchdog.mu.Lock()
	mgr.watchdog.lastPeriodicAt = time.Now()
	mgr.watchdog.periodicInterval = time.Hour // prevent periodic AutoDispatch from stealing t_steal before MarkWait(w2)
	mgr.watchdog.mu.Unlock()

	longPurpose := "Implement full multi-stage verification pipeline across all submodules including edge cases for singular/plural formatting, UTF-8 boundary truncation, witness calibration, and persistent state recovery without dropping any required constraints. PURPOSE_TAIL_MARKER"
	longCriteria := "(1) Fix singular/plural wording in KillMembersBatch for both killed and detached shared members. " +
		"(2) Raise Purpose and AcceptanceCriteria truncation limit to 2000 bytes with explicit truncation suffix across claim, MarkWait, WorkReport, PreInvocation, pending-work, and active-lease recovery. " +
		"(3) Add comprehensive unit tests verifying >400-char multi-criterion AcceptanceCriteria preservation end-to-end. " +
		"(4) Verify all swarm package tests pass cleanly without regressions. CRITERIA_TAIL_MARKER"
	if len(longPurpose) <= 200 || len(longCriteria) <= 400 {
		t.Fatalf("test fixture lengths too short: purpose=%d criteria=%d", len(longPurpose), len(longCriteria))
	}

	// Verify truncateWakeTaskText preserves <=2000B and appends explicit suffix above 2000B.
	if got := truncateWakeTaskText(longCriteria, maxWakeTaskTextLen); got != longCriteria {
		t.Fatalf("expected <=2000B criteria preserved verbatim, got %q", got)
	}
	overLimit := strings.Repeat("a", maxWakeTaskTextLen+150)
	trunc := truncateWakeTaskText(overLimit, maxWakeTaskTextLen)
	if len(trunc) > maxWakeTaskTextLen || !strings.HasSuffix(trunc, wakeTaskTextTruncatedSuffix) {
		t.Fatalf("expected truncated text <= %d ending with %q, got len=%d tail=%q",
			maxWakeTaskTextLen, wakeTaskTextTruncatedSuffix, len(trunc), trunc[max(0, len(trunc)-64):])
	}

	coordConv := "conv-coord-long-criteria"
	autoDispatch := true
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Long Criteria Preservation",
		GoalPurpose:       "Verify >400-char AcceptanceCriteria and Purpose survive wake/review/recovery prompts",
		CoordinatorConvID: coordConv,
		AutoDispatch:      &autoDispatch,
	})
	if err != nil {
		t.Fatal(err)
	}

	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: RoleWorker, Brief: "worker 1", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w2", Role: RoleWorker, Brief: "worker 2", StartParked: false,
	})
	if err != nil {
		t.Fatal(err)
	}
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "verifier 1", StartParked: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{
			Name:               "t_claim",
			Purpose:            longPurpose,
			AcceptanceCriteria: longCriteria,
			Witnesses:          []string{"v1"},
		},
		{
			Name:               "t_steal",
			Purpose:            longPurpose,
			AcceptanceCriteria: longCriteria,
			Witnesses:          []string{"v1"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	// 1. claimTaskLocked wake prompt preserves full Purpose & AcceptanceCriteria.
	beforeW1 := len(ls.sentFor(w1.ConversationID))
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, TaskName: "t_claim", Assignee: "w1",
	}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(w1.ConversationID)) == beforeW1 {
		time.Sleep(10 * time.Millisecond)
	}
	sentW1 := ls.sentFor(w1.ConversationID)
	if len(sentW1) <= beforeW1 {
		t.Fatalf("expected claim wake for w1")
	}
	claimMsg := sentW1[len(sentW1)-1].Prompt
	if !strings.Contains(claimMsg, "PURPOSE_TAIL_MARKER") || !strings.Contains(claimMsg, "CRITERIA_TAIL_MARKER") {
		t.Fatalf("claim wake truncated Purpose/Criteria:\n%s", claimMsg)
	}

	// 2. MarkWait auto-dispatch work-stealing Reason preserves full Purpose & AcceptanceCriteria.
	wrSteal, err := mgr.MarkWait(snap.SwarmID, w2.ConversationID, "mentions")
	if err != nil {
		t.Fatal(err)
	}
	if wrSteal.Parked {
		t.Fatalf("expected w2 to auto-dispatch t_steal instead of parking")
	}
	if !strings.Contains(wrSteal.Reason, "PURPOSE_TAIL_MARKER") || !strings.Contains(wrSteal.Reason, "CRITERIA_TAIL_MARKER") {
		t.Fatalf("MarkWait auto-dispatch reason truncated Purpose/Criteria:\n%s", wrSteal.Reason)
	}

	// 3. ReportWork witness wake, collectPendingWorkLocked, and BuildPreInvocationDelta preserve full AcceptanceCriteria.
	beforeV1 := len(ls.sentFor(v1.ConversationID))
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: w2.ConversationID,
		TaskName:     "t_steal",
		Summary:      "Completed t_steal",
		Content:      "All checks passed for t_steal.",
	}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(v1.ConversationID)) == beforeV1 {
		time.Sleep(10 * time.Millisecond)
	}
	sentV1 := ls.sentFor(v1.ConversationID)
	if len(sentV1) <= beforeV1 {
		t.Fatalf("expected WorkReport witness wake for v1")
	}
	reviewWakeMsg := sentV1[len(sentV1)-1].Prompt
	if !strings.Contains(reviewWakeMsg, "CRITERIA_TAIL_MARKER") {
		t.Fatalf("WorkReport witness wake truncated AcceptanceCriteria:\n%s", reviewWakeMsg)
	}

	live, err := mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatal(err)
	}
	live.mu.Lock()
	pw, _ := live.collectPendingWorkLocked(live.state.Members["v1"])
	live.mu.Unlock()
	if len(pw.PendingReviews) != 1 || !strings.Contains(pw.PendingReviews[0].AcceptanceCriteria, "CRITERIA_TAIL_MARKER") {
		t.Fatalf("collectPendingWorkLocked truncated AcceptanceCriteria: %+v", pw.PendingReviews)
	}

	preInv := mgr.BuildPreInvocationDelta(v1.ConversationID)
	if !strings.Contains(preInv, "CRITERIA_TAIL_MARKER") {
		t.Fatalf("BuildPreInvocationDelta truncated AcceptanceCriteria:\n%s", preInv)
	}

	// 4. recoverStalledActiveTask preserves full Purpose & AcceptanceCriteria.
	beforeRec := len(ls.sentFor(w1.ConversationID))
	mgr.recoverStalledActiveTask(stalledActiveTask{
		swarmID:        snap.SwarmID,
		taskName:       "t_claim",
		generation:     1,
		assignee:       "w1",
		assigneeConvID: w1.ConversationID,
		purpose:        longPurpose,
		criteria:       longCriteria,
	})
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(ls.sentFor(w1.ConversationID)) == beforeRec {
		time.Sleep(10 * time.Millisecond)
	}
	sentRec := ls.sentFor(w1.ConversationID)
	if len(sentRec) <= beforeRec {
		t.Fatalf("expected recovery wake for w1")
	}
	recMsg := sentRec[len(sentRec)-1].Prompt
	if !strings.Contains(recMsg, "PURPOSE_TAIL_MARKER") || !strings.Contains(recMsg, "CRITERIA_TAIL_MARKER") {
		t.Fatalf("recoverStalledActiveTask truncated Purpose/Criteria:\n%s", recMsg)
	}
}

func TestSubmitRemoteWorkReport_ParksWorkerToWaiting(t *testing.T) {
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	fed := &mockFedDispatcher{}
	mgr.SetFederationDispatcher(fed)

	coordConv := "coord-remote-park"
	autoDisp := false
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Remote Park Test",
		GoalPurpose:       "Verify remote Comlink worker returns to waiting after report",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		AutoDispatch:      &autoDisp,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "ver-r",
		Role:         RoleVerifier,
		Transport:    TransportComlink,
		ComlinkPeer:  "peer-ver",
		StartParked:  true,
		Brief:        "remote verifier",
	}); err != nil {
		t.Fatalf("SpawnMember ver-r: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "t_remote_1",
		Purpose:      "run remotely",
		Witnesses:    []string{"ver-r"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w-r",
		Role:         RoleWorker,
		Transport:    TransportComlink,
		ComlinkPeer:  "peer-w1",
		StartParked:  true,
		Brief:        "remote worker",
	}); err != nil {
		t.Fatalf("SpawnMember w-r: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		TaskName:     "t_remote_1",
		Assignee:     "w-r",
		Witnesses:    []string{"ver-r"},
	}); err != nil {
		t.Fatalf("ClaimTask: %v", err)
	}
	gotSnap, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok || gotSnap.Members["w-r"].State != MemberStateWorking {
		t.Fatalf("expected w-r state=working after remote ClaimTask, got %+v", gotSnap.Members["w-r"])
	}

	if _, err := mgr.SubmitRemoteWorkReportForGeneration(snap.SwarmID, "w-r", "t_remote_1", "done payload", "done summary", "output", nex.WorkCompleted, nil, 1); err != nil {
		t.Fatalf("SubmitRemoteWorkReportForGeneration: %v", err)
	}
	gotSnap, ok = mgr.GetSwarm(snap.SwarmID)
	if !ok || gotSnap.Members["w-r"].State != MemberStateWaiting || !gotSnap.Members["w-r"].WaitingExplicit {
		t.Fatalf("expected w-r state=waiting (explicit=true) after remote report, got state=%q explicit=%v",
			gotSnap.Members["w-r"].State, gotSnap.Members["w-r"].WaitingExplicit)
	}
}

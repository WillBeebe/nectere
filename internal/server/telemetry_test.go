package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func assertNoPIILeaks(t *testing.T, raw string, forbidden ...string) {
	t.Helper()
	for _, s := range forbidden {
		if strings.Contains(raw, s) {
			t.Fatalf("PII leaked (%q) in response: %s", s, raw)
		}
	}
}

func TestServer_TelemetryEndpointsAuth(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = "secret-tel-token" })
	for _, path := range []string{"/api/telemetry", "/api/swarms/swm-123/telemetry"} {
		for _, tc := range []struct {
			method, tok string
			want        int
		}{
			{http.MethodGet, "", http.StatusUnauthorized},
			{http.MethodGet, "wrong-token", http.StatusUnauthorized},
			{http.MethodPost, h.Token, http.StatusMethodNotAllowed},
		} {
			if rec := h.doRec(tc.method, path, nil, tc.tok); rec.Code != tc.want {
				t.Fatalf("%s %s tok=%q: want %d, got %d", tc.method, path, tc.tok, tc.want, rec.Code)
			}
		}
	}
	var snap telemetry.Snapshot
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry", nil, &snap); code != http.StatusOK || snap.CollectedAt.IsZero() {
		t.Fatalf("GET /api/telemetry status=%d snap=%+v", code, snap)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/telemetry", nil)
	req.Header.Set("Authorization", "Bearer "+h.Token)
	rec := httptest.NewRecorder()
	h.Handler.ServeHTTP(rec, req)
	snap = telemetry.Snapshot{}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &snap) != nil || snap.CollectedAt.IsZero() {
		t.Fatalf("GET /api/telemetry (Bearer) status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec := h.doRec(http.MethodGet, "/api/swarms/swm-123/telemetry", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/swarms/swm-123/telemetry with nil Swarms: want 503, got %d", rec.Code)
	}
}

func TestBuildSwarmTelemetryRollup_AllFieldsAndCanaryPII(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
	tEntered, tSample, now := t0.Add(10*time.Second), t0.Add(20*time.Second), t0.Add(30*time.Second)

	snap := &swarm.SwarmSnapshot{
		SwarmID: "swm-20261207-150000-deadbeef", Title: "CANARY_TITLE", GoalPurpose: "CANARY_PURPOSE",
		Constraints: "CANARY_CONSTRAINTS", Status: swarm.SwarmStatusActive,
		PruneReason: "pruned by alice@example.com for CANARY_PRUNE", WorkspaceURIs: []string{"/home/user/CANARY_REPO"},
		CoordinatorConvID: "11111111-2222-3333-4444-555555555555", SupervisorConvID: "22222222-3333-4444-5555-666666666666",
		NexumGoalID: "CANARY_GOAL_ID", NexumPlanHead: "CANARY_PLAN_HEAD", CreatedAt: t0, UpdatedAt: tSample,
		Lineage:        &swarm.SwarmLineage{Depth: 2, ParentSwarmID: "swm-20261207-140000-cafebabe", ParentTaskName: "CANARY_PARENT_TASK", ChildSwarmIDs: []string{"swm-child-1", "swm-child-2"}},
		Recursion:      &swarm.RecursionPolicy{MaxDepth: 4, MaxChildrenPerNode: 5, MaxActiveSwarms: 20, MaxTreeMembers: 50, MaxConcurrentActive: 16, AllowParallelBranch: true},
		Budget:         &swarm.TreeBudget{MaxTokens: 1000, UsedTokens: 850, Warned80: true},
		RuntimeMetrics: &swarm.SwarmRuntimeMetrics{PeakConcurrentWorking: 2, PeakConcurrentWaiting: 1, PeakTotalMembers: 3, WorkingMemberMs: 12000, WaitingMemberMs: 4000, LastSampleAt: &tSample},
		Members: map[string]*swarm.MemberRecord{
			"coordinator":      {Name: "coordinator", Role: swarm.RoleCoordinator, ConversationID: "11111111-2222-3333-4444-555555555555", Transport: swarm.TransportLocal, WorkspaceMode: swarm.WorkspaceInherit, State: swarm.MemberStateWorking, Brief: "CANARY_COORD_BRIEF"},
			"CANARY_MEMBER_W1": {Name: "CANARY_MEMBER_W1", Role: swarm.RoleWorker, ConversationID: "33333333-4444-5555-6666-777777777777", Transport: swarm.TransportComlink, ComlinkPeer: "15551234567", WorkspaceMode: swarm.WorkspaceWorktree, State: swarm.MemberStateWaiting, Brief: "CANARY_WORKER_BRIEF"},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"CANARY_TASK_1": {
				Name: "CANARY_TASK_1", Purpose: "CANARY_TASK_PURPOSE", AcceptanceCriteria: "CANARY_TASK_AC", Scope: "CANARY_SCOPE",
				OwnedPaths: []string{"secret/CANARY_PATH.go"}, Assignee: "CANARY_MEMBER_W1", ReportSummary: "CANARY_REPORT_SUMMARY",
				Status: swarm.TaskStatusActive, Generation: 2, ChallengeCount: 1, PhaseEnteredAt: &tEntered,
				PhaseDurationsMs:   map[string]int64{swarm.TaskStatusUnclaimed: 1000, swarm.TaskStatusActive: 5000},
				Reviews:            []swarm.ReviewRecord{{Witness: "CANARY_WITNESS", Dissent: true, Assessment: "CANARY_ASSESSMENT", ChallengeAssessment: "CANARY_CHALLENGE"}, {Witness: "CANARY_WITNESS_2", Dissent: false, Assessment: "CANARY_OK"}},
				MissingObligations: []string{"CANARY_OBLIGATION_1", "CANARY_OBLIGATION_2"},
				PendingReclaim:     &swarm.PendingReclaimSpec{Caller: "CANARY_CALLER", Assignee: "CANARY_ASSIGNEE", Reason: "CANARY_RECLAIM_REASON"},
			},
			"CANARY_TASK_2": {
				Name: "CANARY_TASK_2", Status: swarm.TaskStatusAccepted, Generation: 1,
				PhaseDurationsMs: map[string]int64{swarm.TaskStatusUnclaimed: 3500, swarm.TaskStatusActive: 8000},
				Reviews:          []swarm.ReviewRecord{{Witness: "CANARY_WITNESS", Dissent: true, Assessment: "CANARY_ASSESSMENT_2"}},
			},
		},
		Accords: map[string]*swarm.AccordRecord{
			"CANARY_GATE": {
				GateID: "CANARY_GATE", AccordID: "CANARY_ACCORD_ID", Purpose: "CANARY_ACCORD_PURPOSE",
				Privacy: swarm.BallotPrivacyTwoPhaseSealed, Phase: nex.AccordPhaseDecided, TamperedRationales: 1,
				Ballots: []swarm.AccordBallotRecord{{Voter: "CANARY_VOTER_1", Rationale: "CANARY_RATIONALE_1"}, {Voter: "CANARY_VOTER_2", Rationale: "CANARY_RATIONALE_2"}},
				Vetoes:  []swarm.AccordVetoRecord{{Voter: "CANARY_VOTER_1", OptionID: "CANARY_OPT", Reason: "CANARY_VETO_REASON"}},
			},
		},
		Attention: []swarm.AttentionEvent{
			{ID: "CANARY_ATT_1", MemberName: "CANARY_MEMBER_W1", Kind: "wake", Summary: "CANARY_ATT_SUMMARY", Detail: "CANARY_ATT_DETAIL"},
			{ID: "CANARY_ATT_2", MemberName: "CANARY_MEMBER_W1", Kind: "wake"},
			{ID: "CANARY_ATT_3", MemberName: "CANARY_MEMBER_W1", Kind: "permission_resolved"},
		},
	}
	boardEntries := []swarm.BoardEntry{
		{Seq: 1, Kind: swarm.BoardKindChat, Action: "post", Intent: swarm.BoardIntentContract, Author: "CANARY_AUTHOR", Text: "CANARY_BOARD_TEXT"},
		{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Intent: swarm.BoardIntentFYI, Author: "CANARY_AUTHOR", Text: "CANARY_BOARD_TEXT_2"},
		{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: "CANARY_AUTHOR", Text: "CANARY_BOARD_TEXT_3"},
	}

	r := buildSwarmTelemetryRollup(snap, boardEntries, now)
	if r.Depth != 2 || r.DirectChildren != 2 || r.MemberCount != 2 ||
		r.RoleCounts[swarm.RoleCoordinator] != 1 || r.RoleCounts[swarm.RoleWorker] != 1 ||
		r.TransportCounts[swarm.TransportLocal] != 1 || r.TransportCounts[swarm.TransportComlink] != 1 ||
		r.WorkspaceCounts[swarm.WorkspaceInherit] != 1 || r.WorkspaceCounts[swarm.WorkspaceWorktree] != 1 ||
		r.RecursionPolicy == nil || r.RecursionPolicy.MaxDepth != 4 || !r.RecursionPolicy.AllowParallelBranch ||
		r.Status != swarm.SwarmStatusActive || r.PruneReason != "other" || r.WallClockMs != 30000 ||
		r.RuntimeMetrics == nil || r.RuntimeMetrics.WorkingMemberMs != 22000 || r.RuntimeMetrics.WaitingMemberMs != 14000 ||
		r.TaskCount != 2 || r.TaskStatusCounts[swarm.TaskStatusActive] != 1 || r.TaskStatusCounts[swarm.TaskStatusAccepted] != 1 ||
		r.TaskPhaseDurationsSumMs[swarm.TaskStatusActive] != 33000 || r.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 25000 ||
		r.TaskPhaseDurationsSumMs[swarm.TaskStatusUnclaimed] != 4500 || r.TaskPhaseDurationsMaxMs[swarm.TaskStatusUnclaimed] != 3500 ||
		r.TotalGenerations != 3 || r.TotalChallenges != 1 || r.TotalDissents != 2 ||
		r.MissingObligationsCount != 2 || r.PendingReclaimCount != 1 ||
		r.AccordCount != 1 || r.AccordPrivacyCounts[string(swarm.BallotPrivacyTwoPhaseSealed)] != 1 || r.AccordPhaseCounts[string(nex.AccordPhaseDecided)] != 1 ||
		r.TotalBallots != 2 || r.TotalVetoes != 1 || r.TamperedRationales != 1 ||
		r.BoardKindCounts[swarm.BoardKindChat] != 1 || r.BoardKindCounts[swarm.BoardKindCommitment] != 2 ||
		r.BoardActionCounts["post"] != 1 || r.BoardActionCounts["task_claimed"] != 2 ||
		r.BoardIntentCounts[swarm.BoardIntentContract] != 1 || r.BoardIntentCounts[swarm.BoardIntentFYI] != 1 ||
		r.AttentionKindCounts["wake"] != 2 || r.AttentionKindCounts["permission_resolved"] != 1 ||
		r.BudgetPct == nil || *r.BudgetPct != 85.0 || r.Warned80 == nil || !*r.Warned80 ||
		r.DAGTopology == nil || r.DAGTopology.FinalNodes != 2 || r.DAGTopology.DAGDepth != 1 ||
		r.DAGTopology.RootCount != 2 || r.DAGTopology.LeafCount != 2 {
		t.Fatalf("rollup assertion mismatch: %+v", r)
	}
	rawBytes := tryV(json.Marshal(r))(t, "marshal rollup")
	assertNoPIILeaks(t, string(rawBytes), "CANARY_", "swm-", "alice", "example.com", "15551234567",
		"11111111-2222-3333-4444-555555555555", "22222222-3333-4444-5555-666666666666", "33333333-4444-5555-6666-777777777777", "/home/")

	// Mid-flight DAG topology & mutation rollup checks (no PII leaks on surgery counts/depths).
	mutSnap := &swarm.SwarmSnapshot{
		SwarmID:   "swm-20261212-100000-cafebabe",
		Title:     "CANARY_MUT_TITLE",
		Status:    swarm.SwarmStatusCompleted,
		CreatedAt: t0,
		UpdatedAt: tSample,
		TaskOrder: []string{"CANARY_T1", "CANARY_T2", "CANARY_T3"},
		Tasks: map[string]*swarm.TaskRecord{
			"CANARY_T1": {Name: "CANARY_T1", Status: swarm.TaskStatusAccepted},
			"CANARY_T2": {Name: "CANARY_T2", Status: swarm.TaskStatusSkipped, PendingDeps: []swarm.PendingTaskDep{{TaskName: "CANARY_T1"}}},
			"CANARY_T3": {Name: "CANARY_T3", Status: swarm.TaskStatusAccepted, PendingDeps: []swarm.PendingTaskDep{{TaskName: "CANARY_T1"}}},
		},
		Members: map[string]*swarm.MemberRecord{
			swarm.RoleCoordinator: {Name: swarm.RoleCoordinator, Role: swarm.RoleCoordinator},
		},
	}
	mutBoard := []swarm.BoardEntry{
		{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Head: "h1", Meta: map[string]string{"count": "2"}},
		{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: swarm.RoleCoordinator, TaskName: "CANARY_T1"},
		{Seq: 3, Kind: swarm.BoardKindChat, Action: "post", Author: swarm.RoleCoordinator, Text: "CANARY_COORD_STEER"},
		{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "task_created", Author: swarm.RoleCoordinator, TaskName: "CANARY_T3", Head: "h2"},
		{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "task_skipped", Author: swarm.RoleCoordinator, TaskName: "CANARY_T2"},
		{Seq: 6, Kind: swarm.BoardKindSystem, Action: "swarm_completed", Author: swarm.RoleCoordinator},
	}
	mutRollup := buildSwarmTelemetryRollup(mutSnap, mutBoard, now)
	if mutRollup.DAGTopology == nil || mutRollup.DAGTopology.InitialNodes != 2 || mutRollup.DAGTopology.FinalNodes != 3 ||
		mutRollup.DAGTopology.NodesAddedMidFlight != 1 || mutRollup.DAGTopology.NodesRemovedMidFlight != 1 ||
		mutRollup.DAGTopology.SurgeryCounts["task_skipped"] != 1 || mutRollup.DAGTopology.CoordinatorMidRunActions != 3 ||
		mutRollup.DAGTopology.DAGDepth != 2 || mutRollup.DAGTopology.DAGEdges != 2 {
		t.Fatalf("unexpected mutRollup.DAGTopology: %+v", mutRollup.DAGTopology)
	}
	mutRaw := tryV(json.Marshal(mutRollup))(t, "marshal mutRollup")
	assertNoPIILeaks(t, string(mutRaw), "CANARY_", "swm-", "cafebabe")

	snap.PruneReason = "idle_ttl_exceeded"
	for _, termStatus := range []string{swarm.SwarmStatusPruned, swarm.SwarmStatusCompleted, swarm.SwarmStatusCancelled} {
		snap.Status = termStatus
		r1, r2 := buildSwarmTelemetryRollup(snap, nil, now.Add(time.Hour)), buildSwarmTelemetryRollup(snap, nil, now.Add(24*time.Hour))
		if (termStatus == swarm.SwarmStatusPruned && r1.PruneReason != "idle_ttl_exceeded") ||
			r1.WallClockMs != 20000 || r2.WallClockMs != 20000 ||
			r1.TaskPhaseDurationsSumMs[swarm.TaskStatusActive] != 23000 || r1.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 15000 ||
			r2.TaskPhaseDurationsSumMs[swarm.TaskStatusActive] != 23000 || r2.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 15000 {
			t.Fatalf("terminal freeze drift for status=%s: r1=%+v r2=%+v", termStatus, r1, r2)
		}
	}
	tPruned := t0.Add(15 * time.Second)
	snap.Status, snap.PrunedAt = swarm.SwarmStatusPruned, &tPruned
	if p := buildSwarmTelemetryRollup(snap, nil, now.Add(time.Hour)); p.WallClockMs != 15000 || p.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 10000 {
		t.Fatalf("expected PrunedAt freeze (15000/10000), got %+v", p)
	}
	zeroTerm := &swarm.SwarmSnapshot{
		Status: swarm.SwarmStatusCancelled,
		Tasks:  map[string]*swarm.TaskRecord{"t_open": {Status: swarm.TaskStatusWaitingDeps, PhaseEnteredAt: &tEntered, PhaseDurationsMs: map[string]int64{swarm.TaskStatusWaitingDeps: 420, swarm.TaskStatusUnclaimed: -5}}},
	}
	if zr := buildSwarmTelemetryRollup(zeroTerm, nil, now.Add(24*time.Hour)); zr.WallClockMs != 0 ||
		zr.TaskPhaseDurationsSumMs[swarm.TaskStatusWaitingDeps] != 420 || zr.TaskPhaseDurationsSumMs[swarm.TaskStatusUnclaimed] != 0 {
		t.Fatalf("unexpected zero-timestamp terminal rollup: %+v", zr)
	}
}

func TestServer_SwarmTelemetryRollupAndPIILeakage(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "secret-tel-token" })
	const (
		piiTitle, piiPurpose, piiConstraints = "PII_TITLE_SECRET_PROJECT", "PII_PURPOSE_ALICE_CONFIDENTIAL", "PII_CONSTRAINT_DO_NOT_LEAK"
		piiBrief, piiTaskName, piiTaskPurp   = "PII_BRIEF_SECRET_NOTES", "secret_task_alpha", "PII_TASK_PURPOSE_BOB"
		piiWorkspace, piiEmail, piiCoordConv = "/home/user/secret-repo-name", "alice@example.com", "11111111-2222-3333-4444-555555555555"
	)
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: piiTitle, GoalPurpose: piiPurpose, Constraints: piiConstraints, CoordinatorConvID: piiCoordConv, WorkspaceURIs: []string{piiWorkspace}})
	mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: piiCoordConv, Name: "worker_alice", Role: swarm.RoleWorker, Brief: piiBrief, StartParked: true})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{
		SwarmID: snap.SwarmID, CallerConvID: piiCoordConv, Name: piiTaskName, Purpose: piiTaskPurp,
		AcceptanceCriteria: "must pass " + piiEmail, Scope: "internal/secret", OwnedPaths: []string{"secret-repo-name/file.go"},
	}))(t, "CreateTask")
	h.Swarms.UsageTracker().PutCachedReport("swarm:"+snap.SwarmID+":"+snap.Status, swarm.UsageReport{
		Total: lsclient.TokenUsage{InputTokens: 500, OutputTokens: 100, ModelCalls: 2}, Conversations: 3,
		DirectSeedCount: 2, TransitiveSubagentCount: 1, EffectiveMaxDepth: 2, EffectiveMaxWidth: 2, EffectiveMaxBranching: 1,
		Breakdown: []swarm.UsageBreakdownRow{{Label: "@PII_BREAKDOWN_LABEL", Conversations: 1}},
	}, false)

	if rec404 := h.doRec(http.MethodGet, "/api/swarms/swm-does-not-exist/telemetry", nil); rec404.Code != http.StatusNotFound {
		t.Fatalf("missing swarm: want 404, got %d", rec404.Code)
	}
	recOK := h.doRec(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/telemetry", nil)
	if recOK.Code != http.StatusOK {
		t.Fatalf("GET /api/swarms/{id}/telemetry: want 200, got %d (%s)", recOK.Code, recOK.Body.String())
	}
	assertNoPIILeaks(t, recOK.Body.String(), snap.SwarmID, piiTitle, piiPurpose, piiConstraints, piiBrief, piiTaskName, piiTaskPurp,
		piiWorkspace, piiEmail, piiCoordConv, "worker_alice", "secret-repo-name", "PII_BREAKDOWN_LABEL")

	var rollup SwarmTelemetryRollup
	if err := json.Unmarshal(recOK.Body.Bytes(), &rollup); err != nil || rollup.Status != swarm.SwarmStatusActive || rollup.MemberCount < 2 || rollup.TaskCount != 1 ||
		rollup.BoardKindCounts[swarm.BoardKindChat]+rollup.BoardKindCounts[swarm.BoardKindCommitment] == 0 ||
		rollup.RuntimeMetrics == nil || rollup.RuntimeMetrics.PeakTotalMembers < 2 ||
		rollup.UsageTopology == nil || rollup.UsageTopology.EffectiveMaxDepth != 2 || rollup.UsageTopology.TransitiveSubagentCount != 1 ||
		rollup.DAGTopology == nil || rollup.DAGTopology.FinalNodes != 1 || rollup.DAGTopology.DAGDepth != 1 {
		t.Fatalf("unexpected live SwarmTelemetryRollup (err=%v): %+v", err, rollup)
	}
}

type telMockDecisionTransport struct {
	calls atomic.Int64
	fn    func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error)
}

func (m *telMockDecisionTransport) Name() string { return "tel-mock" }
func (m *telMockDecisionTransport) CreateDecision(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
	m.calls.Add(1)
	if m.fn != nil {
		return m.fn(ctx, req)
	}
	return defaultTestDecisionResponse(req), nil
}

func defaultTestDecisionResponse(req decisions.CreateDecisionRequest) decisions.CreateDecisionResponse {
	answers := make(map[string]decisions.Answer, len(req.Questions))
	for qid, q := range req.Questions {
		switch {
		case q.Noul != nil:
			val := true
			if strings.Contains(strings.ToLower(fmtInputText(req.Input)), "surgery") ||
				strings.Contains(strings.ToLower(fmtInputText(req.Input)), "cycle") {
				val = false
			}
			prob := 0.90
			if !val {
				prob = 0.10
			}
			answers[qid] = decisions.Answer{
				Confidence:    0.90,
				Applicability: 1.0,
				Noul: &decisions.NoulAnswer{
					Value:            val,
					Noul:             prob,
					TrueProbability:  prob,
					FalseProbability: 1.0 - prob,
				},
			}
		case q.Choice != nil:
			choice := "normal"
			for _, id := range q.Choice.OrderedIDs {
				choice = id
				break
			}
			if choice == "" {
				for id := range q.Choice.Criteria {
					choice = id
					break
				}
			}
			switch qid {
			case "cost_tier":
				txt := strings.ToLower(fmtInputText(req.Input))
				switch {
				case strings.Contains(txt, "read_only: true"):
					choice = swarm.CostTierTrivial
				case strings.Contains(txt, "bb_overlaps=") && !strings.Contains(txt, "bb_overlaps=0"):
					choice = swarm.CostTierComplex
				default:
					choice = swarm.CostTierStandard
				}
			case "triage_action":
				choice = "rework"
				if strings.Contains(strings.ToLower(fmtInputText(req.Input)), "dissent_policy: record") {
					choice = "override_accept"
				}
			case "action":
				choice = "retry"
			}
			answers[qid] = decisions.Answer{
				Confidence:    0.90,
				Applicability: 1.0,
				Choice: &decisions.ChoiceAnswer{
					Choice:        choice,
					Probabilities: map[string]float64{choice: 0.90},
				},
			}
		case q.Score != nil:
			answers[qid] = decisions.Answer{
				Confidence:    0.85,
				Applicability: 1.0,
				Score: &decisions.ScoreAnswer{
					Score:           2.0,
					MostLikelyLevel: 2,
				},
			}
		}
	}
	return decisions.CreateDecisionResponse{
		Answers: answers,
		Usage:   &decisions.Usage{TotalInputTokens: 64},
	}
}

func fmtInputText(in []decisions.Content) string {
	var b strings.Builder
	for _, c := range in {
		if c.Text != nil {
			b.WriteString(c.Text.Text)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

func TestTelemetryGraphsEndpoint_LeaderboardTTLCacheAndMutations(t *testing.T) {
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendSQLite)
	t.Setenv(swarm.EnvSQLDriver, "sqlite")
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "graphs-tok" })

	// Auth and method validation.
	if rec := h.doRec(http.MethodGet, "/api/telemetry/graphs", nil, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/telemetry/graphs want 401, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/graphs", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/telemetry/graphs want 405, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/graphs?top=-1", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("negative top want 400, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/graphs?mutations=bogus", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad mutations param want 400, got %d", rec.Code)
	}

	// Empty swarms directory returns valid 0-count leaderboard.
	var emptyLB swarm.GraphMetricsLeaderboard
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graphs", nil, &emptyLB); code != http.StatusOK || emptyLB.SwarmCount != 0 {
		t.Fatalf("empty /api/telemetry/graphs code=%d lb=%+v", code, emptyLB)
	}

	// Seed 2 SQLite swarms via Manager (one mutated with skipped task, one linear 2-deep).
	s1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "S1 Mutated", GoalPurpose: "Mut", CoordinatorConvID: "c-g1"})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: "c-g1", Name: "t1", Purpose: "root"}))(t, "t1")
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: "c-g1", Name: "t2", Purpose: "skip", DependsOn: []swarm.PendingTaskDep{{TaskName: "t1", Outcome: nex.TaskAccepted}}}))(t, "t2")
	tryV(h.Swarms.SkipTask(swarm.SkipTaskRequest{SwarmID: s1.SwarmID, CallerConvID: "c-g1", TaskName: "t2", Reason: "unneeded"}))(t, "SkipTask")

	s2 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "S2 Deep", GoalPurpose: "Deep", CoordinatorConvID: "c-g2"})
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s2.SwarmID, CallerConvID: "c-g2", Name: "a", Purpose: "p1"}))(t, "a")
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s2.SwarmID, CallerConvID: "c-g2", Name: "b", Purpose: "p2", DependsOn: []swarm.PendingTaskDep{{TaskName: "a", Outcome: nex.TaskAccepted}}}))(t, "b")
	tryV(h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s2.SwarmID, CallerConvID: "c-g2", Name: "c", Purpose: "p3", DependsOn: []swarm.PendingTaskDep{{TaskName: "b", Outcome: nex.TaskAccepted}}}))(t, "c")
	h.Swarms.Close()

	var clk atomic.Int64
	t0 := time.Date(2026, 12, 12, 23, 0, 0, 0, time.UTC)
	clk.Store(t0.UnixNano())
	h.Srv.graphsNow = func() time.Time { return time.Unix(0, clk.Load()) }

	var lb1 swarm.GraphMetricsLeaderboard
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graphs?top=1", nil, &lb1); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/graphs status=%d", code)
	}
	if lb1.SwarmCount != 2 || len(lb1.TopLargest) != 1 || len(lb1.TopDeepest) != 1 || len(lb1.TopMostMutated) != 1 ||
		lb1.TopDeepest[0].SwarmID != s2.SwarmID || lb1.TopMostMutated[0].SwarmID != s1.SwarmID ||
		lb1.Percentiles.DAGDepth.Max != 3 || lb1.TotalSurgeryActions < 1 {
		t.Fatalf("unexpected leaderboard: %+v", lb1)
	}

	// Write a 3rd legacy swarm on disk; within TTL cache returns SwarmCount=2.
	s3Dir := filepath.Join(h.DataDir, "swarms", "swm-legacy-3")
	if err := os.MkdirAll(s3Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	s3Raw, _ := json.Marshal(&swarm.SwarmSnapshot{
		SwarmID: "swm-legacy-3", Status: swarm.SwarmStatusCompleted,
		Tasks: map[string]*swarm.TaskRecord{"x": {Name: "x", Status: swarm.TaskStatusAccepted}},
	})
	if err := os.WriteFile(filepath.Join(s3Dir, "state.json"), s3Raw, 0o600); err != nil {
		t.Fatal(err)
	}

	clk.Store(t0.Add(2 * time.Second).UnixNano())
	var lbCached swarm.GraphMetricsLeaderboard
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graphs?top=1&mutations=false", nil, &lbCached); code != http.StatusOK {
		t.Fatalf("cached GET status=%d", code)
	}
	if lbCached.SwarmCount != 2 || len(lbCached.TopMostMutated) != 0 {
		t.Fatalf("expected TTL hit (SwarmCount=2) and mutations=false empty TopMostMutated, got count=%d mutated=%d",
			lbCached.SwarmCount, len(lbCached.TopMostMutated))
	}
	// Verify mutations=false did NOT mutate cached TopMostMutated slice.
	var lbCachedMut swarm.GraphMetricsLeaderboard
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graphs?top=1", nil, &lbCachedMut); code != http.StatusOK || len(lbCachedMut.TopMostMutated) != 1 {
		t.Fatalf("expected unmutated cached TopMostMutated len=1, got code=%d len=%d", code, len(lbCachedMut.TopMostMutated))
	}

	// Advance clock past defaultGraphsCacheTTL -> rescans and picks up swm-legacy-3.
	clk.Store(t0.Add(defaultGraphsCacheTTL + time.Second).UnixNano())
	var lbFresh swarm.GraphMetricsLeaderboard
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graphs?top=5", nil, &lbFresh); code != http.StatusOK || lbFresh.SwarmCount != 3 {
		t.Fatalf("expected TTL expiry rescan SwarmCount=3, got code=%d count=%d", code, lbFresh.SwarmCount)
	}
}

func TestJevAndReplayEndpoints_ScorecardSourceFilterAndReplay(t *testing.T) {
	tr := &telMockDecisionTransport{}
	dataDir := t.TempDir()
	cfg := decisions.DefaultConfig(dataDir)
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	// Seed 1 live observation with disagreement + 1 replay observation with agreement.
	ctx := context.Background()
	if !runner.SubmitPrompt(decisions.BuildCostRouterPrompt(decisions.CostRouterInput{
		TaskName: "live_task", Purpose: "implement auth",
	}), decisions.ShadowMeta{
		DecisionID:    "live-cost-1",
		SwarmID:       "swm-live-1",
		TaskName:      "live_task",
		RunID:         "run-live-1",
		BaselineLabel: swarm.CostTierStandard,
	}) {
		t.Fatal("SubmitPrompt live failed")
	}
	if err := runner.Flush(ctx); err != nil {
		t.Fatalf("Flush live: %v", err)
	}
	if err := runner.RecordOutcome(ctx, decisions.Outcome{
		DecisionID:    "live-cost-1",
		Hook:          decisions.HookCostRouter,
		BaselineLabel: swarm.CostTierStandard,
		ActualLabel:   swarm.CostTierComplex, // disagreement with standard prediction!
	}); err != nil {
		t.Fatalf("RecordOutcome live: %v", err)
	}

	// Test nil Jev behavior first.
	hNil := newServerTestHarness(t, false, func(c *Config) { c.Token = "jev-tok" })
	if rec := hNil.doRec(http.MethodGet, "/api/telemetry/jev", nil, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth /api/telemetry/jev want 401, got %d", rec.Code)
	}
	if rec := hNil.doRec(http.MethodPost, "/api/telemetry/jev", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/telemetry/jev want 405, got %d", rec.Code)
	}
	var nilRep JevReportResponse
	if code := hNil.recJSON(t, http.MethodGet, "/api/telemetry/jev", nil, &nilRep); code != http.StatusOK ||
		nilRep.Scorecard.Verdict != decisions.VerdictInsufficientData || len(nilRep.Experiments) != len(decisions.AllHooks) {
		t.Fatalf("nil Jev GET /api/telemetry/jev got code=%d rep=%+v", code, nilRep)
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(hNil.DataDir)); !os.IsNotExist(statErr) {
		t.Fatalf("GET /api/telemetry/jev with nil Jev must not create jev_shadow.db, statErr=%v", statErr)
	}
	if rec := hNil.doRec(http.MethodPost, "/api/telemetry/jev/replay", map[string]any{"dry_run": false}); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST /api/telemetry/jev/replay with nil Jev and dry_run=false want 503, got %d", rec.Code)
	}

	// Seed 1 persisted swarm under hNil.DataDir/swarms to verify dry_run=true works even with nil Jev!
	swDir := filepath.Join(hNil.DataDir, "swarms", "swm-dry-1")
	if err := os.MkdirAll(swDir, 0o700); err != nil {
		t.Fatal(err)
	}
	drySnap, _ := json.Marshal(&swarm.SwarmSnapshot{
		SwarmID: "swm-dry-1", Title: "Dry Run Swarm", GoalPurpose: "Verify dry run", Status: swarm.SwarmStatusCompleted,
		CoordinatorConvID: "c1",
		Tasks: map[string]*swarm.TaskRecord{
			"t1": {Name: "t1", Status: swarm.TaskStatusAccepted, AcceptanceCriteria: "ok", Generation: 1, ReadOnly: true},
		},
	})
	if err := os.WriteFile(filepath.Join(swDir, "state.json"), drySnap, 0o600); err != nil {
		t.Fatal(err)
	}
	var dryRes ReplayResult
	if code := hNil.recJSON(t, http.MethodPost, "/api/telemetry/jev/replay", map[string]any{"dry_run": true}, &dryRes); code != http.StatusOK ||
		!dryRes.DryRun || dryRes.SwarmsReplayed != 1 || dryRes.DecisionsEvaluated == 0 {
		t.Fatalf("dry_run POST /api/telemetry/jev/replay code=%d res=%+v", code, dryRes)
	}

	// Now wire real ShadowRunner into Server via Config.Jev and verify replay + live/replay source filtering!
	h := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "jev-tok"
		c.DataDir = dataDir
		c.Jev = runner
	})

	// Seed persisted swarm under dataDir/swarms.
	liveReplayDir := filepath.Join(dataDir, "swarms", "swm-replay-srv-1")
	if err := os.MkdirAll(liveReplayDir, 0o700); err != nil {
		t.Fatal(err)
	}
	srvSnap, _ := json.Marshal(&swarm.SwarmSnapshot{
		SwarmID: "swm-replay-srv-1", Title: "Server Replay Swarm", GoalPurpose: "Verify live HTTP replay",
		Status: swarm.SwarmStatusCompleted, CoordinatorConvID: "c1",
		Tasks: map[string]*swarm.TaskRecord{
			"t1": {Name: "t1", Status: swarm.TaskStatusAccepted, AcceptanceCriteria: "ok", Generation: 1, ReadOnly: true},
		},
	})
	if err := os.WriteFile(filepath.Join(liveReplayDir, "state.json"), srvSnap, 0o600); err != nil {
		t.Fatal(err)
	}

	// Bad replay requests fail 400.
	if rec := h.doRec(http.MethodPost, "/api/telemetry/jev/replay", "{bad-json"); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad JSON replay want 400, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/jev/replay", map[string]any{"limit": -1}); rec.Code != http.StatusBadRequest {
		t.Fatalf("negative limit replay want 400, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/jev/replay", map[string]any{"experiments": []string{"not_a_hook"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid experiment replay want 400, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/jev/replay", map[string]any{"experiments": []string{"wake_router"}}); rec.Code != http.StatusBadRequest {
		t.Fatalf("pruned wake_router replay want 400, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodPost, "/api/telemetry/jev/replay", map[string]any{"swarms_dir": filepath.Join(dataDir, "missing")}); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing swarms_dir replay want 400, got %d", rec.Code)
	}

	// Valid POST /api/telemetry/jev/replay persists replay rows in jev_shadow.db.
	var replayOut ReplayResult
	if code := h.recJSON(t, http.MethodPost, "/api/telemetry/jev/replay", map[string]any{
		"experiments": []string{decisions.HookCostRouter, decisions.HookPlanLint},
	}, &replayOut); code != http.StatusOK {
		t.Fatalf("POST /api/telemetry/jev/replay status=%d", code)
	}
	if replayOut.SwarmsScanned != 1 || replayOut.SwarmsReplayed != 1 || replayOut.DecisionsEvaluated != 2 ||
		replayOut.DryRun || len(replayOut.Experiments) != 2 || replayOut.Scorecard.N != 2 {
		t.Fatalf("unexpected replayOut: %+v", replayOut)
	}

	// Verify GET /api/telemetry/jev source filtering (all vs live vs replay) and experiment filtering.
	// HTTP replay runs on an isolated ShadowRunner, so live RunnerStats.Completed remains 1
	// while jev_shadow.db contains 3 joined rows (1 live + 2 replay).
	var allRep, liveRep, replayRep, expRep JevReportResponse
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev", nil, &allRep); code != http.StatusOK ||
		allRep.Source != "all" || allRep.Scorecard.N != 3 || len(allRep.Disagreements) != 1 || allRep.RunnerStats.Completed != 1 {
		t.Fatalf("GET /api/telemetry/jev?source=all code=%d rep=%+v", code, allRep)
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev?source=live", nil, &liveRep); code != http.StatusOK ||
		liveRep.Source != "live" || liveRep.Scorecard.N != 1 || len(liveRep.Disagreements) != 1 {
		t.Fatalf("GET /api/telemetry/jev?source=live code=%d rep=%+v", code, liveRep)
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev?source=replay", nil, &replayRep); code != http.StatusOK ||
		replayRep.Source != "replay" || replayRep.Scorecard.N != 2 || len(replayRep.Disagreements) != 0 {
		t.Fatalf("GET /api/telemetry/jev?source=replay code=%d rep=%+v", code, replayRep)
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/jev?experiment=cost_router&disagreements=0", nil, &expRep); code != http.StatusOK ||
		expRep.Experiment != decisions.HookCostRouter || expRep.Scorecard.N != 2 || len(expRep.Experiments) != 1 || len(expRep.Disagreements) != 0 {
		t.Fatalf("GET /api/telemetry/jev?experiment=cost_router&disagreements=0 code=%d rep=%+v", code, expRep)
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/jev?source=unknown", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad source want 400, got %d", rec.Code)
	}
	if rec := h.doRec(http.MethodGet, "/api/telemetry/jev?disagreements=-1", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("negative disagreements want 400, got %d", rec.Code)
	}

	// Verify concurrent GET /api/telemetry/graphs and /api/telemetry/jev under -race.
	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r1 := h.doRec(http.MethodGet, "/api/telemetry/graphs", nil); r1.Code != http.StatusOK {
				t.Errorf("concurrent /api/telemetry/graphs code=%d", r1.Code)
			}
			if r2 := h.doRec(http.MethodGet, "/api/telemetry/jev?source=replay", nil); r2.Code != http.StatusOK {
				t.Errorf("concurrent /api/telemetry/jev code=%d", r2.Code)
			}
		}()
	}
	wg.Wait()
	_ = slices.Contains(decisions.AllHooks, decisions.HookCostRouter)
}

func TestJevCompactionEndpoint_FiltersMeteringIsolationAndFallback(t *testing.T) {
	// 1. Auth, method, validation, and nil-Jev behavior.
	hNil := newServerTestHarness(t, false, func(c *Config) { c.Token = "cmp-tok" })
	if rec := hNil.doRec(http.MethodGet, "/api/telemetry/jev/compaction", nil, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth GET /api/telemetry/jev/compaction want 401, got %d", rec.Code)
	}
	if rec := hNil.doRec(http.MethodPost, "/api/telemetry/jev/compaction", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/telemetry/jev/compaction want 405, got %d", rec.Code)
	}
	if rec := hNil.doRec(http.MethodGet, "/api/telemetry/jev/compaction?since=not-a-timestamp", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad since want 400, got %d", rec.Code)
	}
	if rec := hNil.doRec(http.MethodGet, "/api/telemetry/jev/compaction?limit=-1", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("negative limit want 400, got %d", rec.Code)
	}
	var emptyRep decisions.CompactExperimentReport
	if code := hNil.recJSON(t, http.MethodGet, "/api/telemetry/jev/compaction", nil, &emptyRep); code != http.StatusOK ||
		!emptyRep.MeteringIsolated || emptyRep.TotalTrials != 0 || emptyRep.Cohorts == nil || len(emptyRep.MeteringCounts) != 0 {
		t.Fatalf("nil Jev GET /api/telemetry/jev/compaction code=%d rep=%+v", code, emptyRep)
	}
	if _, statErr := os.Stat(decisions.ResolveShadowDBPath(hNil.DataDir)); !os.IsNotExist(statErr) {
		t.Fatalf("nil Jev GET /api/telemetry/jev/compaction must not create jev_shadow.db, statErr=%v", statErr)
	}

	// 2. Seed ShadowRunner with WTU (control + treatment) and Call (treatment) trials.
	dataDir := t.TempDir()
	cfg := decisions.DefaultConfig(dataDir)
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = &telMockDecisionTransport{}
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	ctx := context.Background()
	tOld := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	tNew := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	seedTrials := []decisions.CompactTrial{
		{
			TrialID:         "cmp-wtu-ctrl",
			ExperimentID:    swarm.DefaultCompactExperimentID,
			MeteringClass:   decisions.MeteringClassWTU,
			Role:            swarm.RoleWorker,
			Arm:             swarm.TaperArmControl,
			Mode:            swarm.TaperModeAB,
			SwarmID:         "swm-cmp-1",
			TaskName:        "t_ctrl",
			PeakCtxTokens:   140_000,
			CostEstimateUSD: 1.20,
			Accepted:        true,
			Gen1Accepted:    true,
			CreatedAt:       tOld,
		},
		{
			TrialID:                   "cmp-wtu-treat",
			ExperimentID:              swarm.DefaultCompactExperimentID,
			MeteringClass:             decisions.MeteringClassWTU,
			Role:                      swarm.RoleWorker,
			Arm:                       swarm.TaperArmTreatment,
			Mode:                      swarm.TaperModeAB,
			SwarmID:                   "swm-cmp-1",
			TaskName:                  "t_treat",
			AppliedCompactCount:       1,
			PeakCtxTokens:             180_000,
			CostEstimateUSD:           0.85,
			CounterfactualSavedUSD:    0.35,
			CounterfactualSavedTokens: 90_000,
			Accepted:                  true,
			Gen1Accepted:              true,
			CreatedAt:                 tNew,
		},
		{
			TrialID:            "cmp-call-treat",
			ExperimentID:       swarm.DefaultCompactExperimentID,
			MeteringClass:      decisions.MeteringClassCall,
			Role:               swarm.RoleCoordinator,
			Arm:                swarm.TaperArmTreatment,
			Mode:               swarm.TaperModeShadow,
			SwarmID:            "swm-cmp-2",
			TaskName:           "t_call",
			ShadowCompactCount: 1,
			PeakCtxTokens:      220_000,
			CostEstimateUSD:    0.40,
			Accepted:           true,
			Gen1Accepted:       true,
			CreatedAt:          tNew,
		},
	}
	for _, tr := range seedTrials {
		if err := runner.RecordCompactTrial(ctx, tr); err != nil {
			t.Fatalf("RecordCompactTrial(%s): %v", tr.TrialID, err)
		}
	}

	// 3. Test via Config.Swarms (attached JevRunner) as well as filter combinations.
	hSwarm := newServerTestHarness(t, true, func(c *Config) {
		c.Token = "cmp-tok"
		c.DataDir = dataDir
		c.Jev = runner
	})
	hSwarm.Swarms.SetJevRunner(runner)

	var fullRep decisions.CompactExperimentReport
	if code := hSwarm.recJSON(t, http.MethodGet, "/api/telemetry/jev/compaction", nil, &fullRep); code != http.StatusOK ||
		!fullRep.MeteringIsolated || fullRep.TotalTrials != 3 ||
		fullRep.MeteringCounts[decisions.MeteringClassWTU] != 2 ||
		fullRep.MeteringCounts[decisions.MeteringClassCall] != 1 ||
		len(fullRep.Cohorts) != 2 {
		t.Fatalf("unfiltered compaction report code=%d rep=%+v", code, fullRep)
	}

	var wtuRep decisions.CompactExperimentReport
	if code := hSwarm.recJSON(t, http.MethodGet, "/api/telemetry/jev/compaction?metering_class=WTU&swarm_id=swm-cmp-1&mode=ab", nil, &wtuRep); code != http.StatusOK ||
		wtuRep.TotalTrials != 2 || len(wtuRep.Cohorts) != 1 ||
		wtuRep.Cohorts[0].Control.N != 1 || len(wtuRep.Cohorts[0].Treatments) != 1 ||
		wtuRep.Cohorts[0].Treatments[0].TotalAppliedCompacts != 1 {
		t.Fatalf("filtered WTU compaction report code=%d rep=%+v", code, wtuRep)
	}

	var sinceRep decisions.CompactExperimentReport
	if code := hSwarm.recJSON(t, http.MethodGet, "/api/telemetry/jev/compaction?arm=treatment&role=worker&since="+tNew.Format(time.RFC3339Nano)+"&limit=1", nil, &sinceRep); code != http.StatusOK ||
		sinceRep.TotalTrials != 1 || len(sinceRep.Cohorts) != 1 || sinceRep.Cohorts[0].MeteringClass != decisions.MeteringClassWTU {
		t.Fatalf("since+arm+role+limit compaction report code=%d rep=%+v", code, sinceRep)
	}

	// 4. Test DataDir SQLite fallback when both Swarms and Jev are nil, plus concurrent GET under -race.
	hDisk := newServerTestHarness(t, false, func(c *Config) {
		c.Token = "cmp-tok"
		c.DataDir = dataDir
	})
	var diskRep decisions.CompactExperimentReport
	if code := hDisk.recJSON(t, http.MethodGet, "/api/telemetry/jev/compaction?experiment_id="+swarm.DefaultCompactExperimentID, nil, &diskRep); code != http.StatusOK ||
		diskRep.TotalTrials != 3 || !diskRep.MeteringIsolated {
		t.Fatalf("disk fallback compaction report code=%d rep=%+v", code, diskRep)
	}

	var wg sync.WaitGroup
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := hSwarm.doRec(http.MethodGet, "/api/telemetry/jev/compaction?metering_class=call", nil); r.Code != http.StatusOK {
				t.Errorf("concurrent GET /api/telemetry/jev/compaction code=%d", r.Code)
			}
		}()
	}
	wg.Wait()
}

func TestTelemetry_FlushDirtyAndSwarmRollupHTTPContract(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.Token = "tel-tok" })
	telemetry.Default().Nexum.ObserveFlushDirty(5*time.Millisecond, nil)
	telemetry.Default().Nexum.ObserveFlushDirty(12*time.Millisecond, context.DeadlineExceeded)
	telemetry.Default().Wake.ObserveWakeToStep(8 * time.Millisecond)
	telemetry.Default().Watchdog.ObserveWitnessRewoke()
	telemetry.Default().Watchdog.ObserveWitnessEscalation()

	var snap telemetry.Snapshot
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry", nil, &snap); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry code=%d", code)
	}
	if snap.Nexum.FlushDirty.Count < 2 || snap.Nexum.FlushDirtyErrors < 1 {
		t.Fatalf("expected FlushDirty telemetry populated, got %+v", snap.Nexum)
	}
	if snap.Wake.WakeToStep.Count < 1 || snap.Watchdog.WitnessRewokes < 1 || snap.Watchdog.WitnessEscalations < 1 {
		t.Fatalf("expected wake/watchdog telemetry populated, got wake=%+v watchdog=%+v", snap.Wake, snap.Watchdog)
	}
}

func TestTelemetryDrawer_LazyFetchSlowPollAndMetrics_JSRuntime(t *testing.T) {
	idxBytes, err := embeddedAssets.ReadFile("assets/index.html")
	if err != nil {
		t.Fatalf("read index.html: %v", err)
	}
	idx := string(idxBytes)
	for _, needle := range []string{`id="menu-swarm-telemetry"`, `id="swarm-telemetry-drawer"`} {
		if !strings.Contains(idx, needle) {
			t.Fatalf("index.html missing %s", needle)
		}
	}

	prelude := `
const telemetryCalls = [];
const activeIntervals = new Map();
let nextTimerId = 1;
globalThis.setInterval = (fn, ms) => {
  const id = nextTimerId++;
  activeIntervals.set(id, { fn, ms });
  return id;
};
globalThis.clearInterval = (id) => { activeIntervals.delete(id); };
globalThis.requestAnimationFrame = (cb) => setTimeout(cb, 0);
globalThis.cancelAnimationFrame = clearTimeout;
globalThis.CSS = { escape: String };
globalThis.localStorage = { getItem: () => null, setItem() {}, removeItem() {} };
globalThis.matchMedia = () => ({ matches: false, addEventListener() {}, removeEventListener() {} });
globalThis.location = { search: '', pathname: '/', hash: '', origin: 'http://127.0.0.1:0', href: 'http://127.0.0.1:0/' };
globalThis.history = { replaceState() {} };
globalThis.performance = { now: () => Date.now() };

function mkEl(tagName, id = '', cls = '') {
  const listeners = new Map();
  const attrs = {};
  const classSet = new Set(String(cls || '').split(/\s+/).filter(Boolean));
  const el = {
    tagName: String(tagName || 'div').toUpperCase(),
    id,
    children: [],
    dataset: {},
    _html: '',
    _text: '',
    style: {},
    get className() { return Array.from(classSet).join(' '); },
    set className(v) { classSet.clear(); for (const c of String(v || '').split(/\s+/).filter(Boolean)) classSet.add(c); },
    classList: {
      add: (...xs) => xs.forEach((x) => classSet.add(x)),
      remove: (...xs) => xs.forEach((x) => classSet.delete(x)),
      toggle: (x, f) => (f === undefined ? (classSet.has(x) ? classSet.delete(x) : classSet.add(x)) : (f ? classSet.add(x) : classSet.delete(x))),
      contains: (x) => classSet.has(x),
    },
    get innerHTML() { return el._html; },
    set innerHTML(v) { el._html = String(v ?? ''); },
    get textContent() { return el._text; },
    set textContent(v) { el._text = String(v ?? ''); },
    setAttribute(k, v) { attrs[k] = String(v); },
    getAttribute(k) { return attrs[k] ?? null; },
    removeAttribute(k) { delete attrs[k]; },
    addEventListener(ev, fn) { if (!listeners.has(ev)) listeners.set(ev, []); listeners.get(ev).push(fn); },
    removeEventListener(ev, fn) { const arr = listeners.get(ev); if (arr) { const i = arr.indexOf(fn); if (i >= 0) arr.splice(i, 1); } },
    dispatchEvent(e = {}) {
      const evObj = { type: e.type || 'click', target: e.target || el, stopPropagation() {}, preventDefault() {}, ...e };
      for (const fn of (listeners.get(evObj.type) || [])) fn(evObj);
      if (evObj.type === 'click' && typeof el.onclick === 'function') el.onclick(evObj);
    },
    click() { el.dispatchEvent({ type: 'click', target: el }); },
    closest() { return null; },
    querySelectorAll() { return []; },
    querySelector() { return null; },
    appendChild(c) { el.children.push(c); return c; },
    contains(c) { return c === el || el.children.includes(c); },
  };
  return el;
}

const byId = new Map([
  ['menu-swarm-telemetry', mkEl('button', 'menu-swarm-telemetry', 'menu-item')],
  ['menu-swarm-details', mkEl('button', 'menu-swarm-details', 'menu-item')],
  ['swarm-details-drawer', mkEl('div', 'swarm-details-drawer', 'details-drawer hidden')],
  ['swarm-telemetry-drawer', mkEl('div', 'swarm-telemetry-drawer', 'details-drawer hidden')],
  ['swarm-more-menu', mkEl('div', 'swarm-more-menu', 'popover menu-popover hidden')],
  ['btn-swarm-more', mkEl('button', 'btn-swarm-more', 'btn-ghost')],
]);
const docListeners = new Map();
globalThis.document = {
  hidden: false,
  body: mkEl('body'),
  documentElement: mkEl('html'),
  title: 'Nectere',
  getElementById: (id) => byId.get(id) || null,
  querySelector: () => null,
  querySelectorAll: () => [],
  createElement: (t) => mkEl(t),
  addEventListener(ev, fn) { if (!docListeners.has(ev)) docListeners.set(ev, []); docListeners.get(ev).push(fn); },
  removeEventListener(ev, fn) { const arr = docListeners.get(ev); if (arr) { const i = arr.indexOf(fn); if (i >= 0) arr.splice(i, 1); } },
  dispatchEvent(e = {}) { for (const fn of (docListeners.get(e.type) || [])) fn(e); },
};
globalThis.addEventListener = () => {};
globalThis.removeEventListener = () => {};

globalThis.fetch = async (url) => {
  const u = String(url || '');
  if (u.includes('/telemetry')) telemetryCalls.push(u);
  if (u === '/api/telemetry') {
    return {
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      async json() {
        return {
          watchdog: { witness_rewokes: 7, witness_escalations: 2, active_recoveries: 1, active_escalations: 0 },
          wake: {
            wake_to_step: {
              count: 20, sum_ns: 180000000, max_ns: 40000000,
              buckets: { '<=5ms': 10, '<=25ms': 9, '<=100ms': 1 },
            },
          },
          nexum: {
            flush_dirty: {
              count: 14, sum_ns: 32000000, max_ns: 12000000,
              buckets: { '<=1ms': 4, '<=5ms': 9, '<=25ms': 1 },
            },
            flush_dirty_errors: 1,
            wal_flush: {
              count: 30, sum_ns: 45000000, max_ns: 9000000,
              buckets: { '<=5ms': 29, '<=25ms': 1 },
            },
          },
        };
      },
    };
  }
  if (u === '/api/swarms/swm-tel-ui-1/telemetry') {
    return {
      ok: true, status: 200,
      headers: { get: () => 'application/json' },
      async json() {
        return {
          swarm_id: 'swm-tel-ui-1',
          pending_reclaim_count: 3,
          task_phase_durations_sum_ms: { executing: 15000, reviewing: 4200, planning: 900, queued: 120 },
          task_phase_durations_max_ms: { executing: 6000, reviewing: 1800, planning: 400, queued: 60 },
        };
      },
    };
  }
  return { ok: true, status: 200, headers: { get: () => 'application/json' }, async json() { return {}; } };
};
`
	body := `
runPromise((async () => {
  const flushMicrotasks = async () => { for (let i = 0; i < 20; i++) await Promise.resolve(); };
  const N = window.__nectere;
  const sw = { swarm_id: 'swm-tel-ui-1', title: 'Telemetry UI Test', status: 'active' };
  if (N.store && N.actions?.swarmsLoaded) {
    N.store.dispatch(N.actions.swarmsLoaded({ swarms: [sw] }));
    N.store.dispatch(N.actions.swarmSelected('swm-tel-ui-1'));
  } else {
    N._swarmInternals.S.swarms = [sw];
    N._swarmInternals.S.selectedSwarmId = 'swm-tel-ui-1';
    N._swarmInternals.S.activeSwarm = sw;
  }

  // 1. Collapsed by default: repeated chrome renders must execute ZERO telemetry fetches and ZERO poll timers.
  N._swarmInternals.renderSwarmChrome();
  N._swarmInternals.renderSwarmChrome();
  await flushMicrotasks();
  assert(telemetryCalls.length === 0, 'collapsed drawer must execute 0 telemetry fetches, got ' + JSON.stringify(telemetryCalls));
  assert(activeIntervals.size === 0, 'collapsed drawer must not register background poll timers, got ' + activeIntervals.size);

  // 2. Expand via menu click: lazy-fetches both endpoints immediately and renders all 5 metrics + top-3 phases only.
  const menuBtn = byId.get('menu-swarm-telemetry');
  const drawer = byId.get('swarm-telemetry-drawer');
  menuBtn.click();
  await flushMicrotasks();

  assert(telemetryCalls.includes('/api/telemetry'), 'expand must fetch /api/telemetry');
  assert(telemetryCalls.includes('/api/swarms/swm-tel-ui-1/telemetry'), 'expand must fetch /api/swarms/{id}/telemetry');
  assert(!drawer.classList.contains('hidden'), 'expanded drawer must remove hidden class');
  assert(menuBtn.getAttribute('aria-expanded') === 'true', 'menu button aria-expanded must be true when open');
  assert(activeIntervals.size === 1, 'expanded drawer must start exactly 1 poll timer');
  const [{ fn: pollFn, ms: pollMs }] = Array.from(activeIntervals.values());
  assert(pollMs === 15000, 'slow poll interval must be 15000ms, got ' + pollMs);

  const html = drawer.innerHTML;
  for (const expected of [
    'executing', 'reviewing', 'planning',
    'PendingReclaimCount', '>3<',
    '7 rewokes', '2 escalations',
    '&lt;=25ms', 'n=20', 'max 40ms',
    '14 flushes', '1 err', 'wal_flush 30 ops',
  ]) {
    assert(html.includes(expected), 'telemetry drawer HTML missing "' + expected + '": ' + html);
  }
  assert(!html.includes('queued'), 'top-3 slowest phases must exclude 4th phase "queued": ' + html);

  // 3. Slow poll while visible vs paused when hidden/occluded.
  const countAfterExpand = telemetryCalls.length;
  pollFn();
  await flushMicrotasks();
  assert(telemetryCalls.length === countAfterExpand + 2, '15s poll tick while visible must refresh both endpoints');

  document.hidden = true;
  pollFn();
  await flushMicrotasks();
  assert(telemetryCalls.length === countAfterExpand + 2, '15s poll tick while hidden must skip fetches');
  document.hidden = false;

  // 4. Collapse via Escape clears timer, hides drawer, and subsequent renders make zero telemetry fetches.
  document.dispatchEvent({ type: 'keydown', key: 'Escape' });
  await flushMicrotasks();
  assert(drawer.classList.contains('hidden'), 'collapsed drawer must be hidden');
  assert(drawer.innerHTML === '', 'collapsed drawer DOM must clear cleanly');
  assert(activeIntervals.size === 0, 'collapsed drawer must clear 15s poll timer');
  assert(menuBtn.getAttribute('aria-expanded') === 'false', 'menu button aria-expanded must reset on close');

  // 5. Re-open and close via Close button delegation, then confirm zero fetches on subsequent renders.
  menuBtn.click();
  await flushMicrotasks();
  assert(activeIntervals.size === 1, 're-open starts 15s poll timer');
  drawer.dispatchEvent({ type: 'click', target: { dataset: { telAction: 'close' }, closest: () => null } });
  await flushMicrotasks();
  assert(drawer.classList.contains('hidden') && activeIntervals.size === 0, 'close action button collapses drawer and clears timer');

  const countAfterClose = telemetryCalls.length;
  N._swarmInternals.renderSwarmChrome();
  await flushMicrotasks();
  assert(telemetryCalls.length === countAfterClose, 'post-collapse chrome render must make 0 telemetry fetches');
})());
`
	assets := appJSFixtureAssets(
		"store", "format", "api", "ui",
		"assets/js/05_swarm.js",
		"assets/js/05_swarm_chrome.js",
		"assets/js/05_swarm_overview.js",
		"assets/js/05_swarm_timeline.js",
		"assets/js/05_swarm_telemetry.js",
		"assets/js/05_swarm_events.js",
	)
	runJSHarness(t, "telemetry_drawer_lazy_poll", assets, true, prelude, body)
}

func TestServer_MCPCallRawSignedIngressAndTelemetryRollup(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) {
		c.MCP = &mcp.Executor{
			DataDir:         c.DataDir,
			LS:              c.LS,
			AllowUnverified: true,
		}
	})

	callMCP := func(rawBody string) (int, mcp.CallResult, string) {
		rec := h.doRec(http.MethodPost, "/api/mcp/call", rawBody)
		var out mcp.CallResult
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out, rec.Body.String()
	}

	// 1. Live HTTP /api/mcp/call rejects duplicate envelope keys, duplicate argument keys, duplicate signed payload keys, >2^53 ints, and legacy sealed_paillier before any map[string]any normalization.
	codeEnv, _, bodyEnv := callMCP(`{"name":"nex_accord_resolve","arguments":{"swarm_id":"swm-x"},"arguments":{"swarm_id":"swm-y"}}`)
	if codeEnv != http.StatusBadRequest || !strings.Contains(bodyEnv, "duplicate") {
		t.Fatalf("expected 400 on duplicate outer envelope arguments key, got %d body=%s", codeEnv, bodyEnv)
	}
	code, _, body := callMCP(`{"name":"nex_accord_resolve","arguments":{"swarm_id":"swm-x","swarm_id":"swm-y"}}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "duplicate") {
		t.Fatalf("expected 400 on duplicate top-level arguments key, got %d body=%s", code, body)
	}
	code, resDup, _ := callMCP(`{"name":"nex_accord_resolve","arguments":{"swarm_id":"swm-x","gate_id":"g1","threshold_partial":{"accord_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","accord_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}}`)
	if code != http.StatusOK || !resDup.IsError || len(resDup.Content) == 0 || !strings.Contains(strings.ToLower(resDup.Content[0].Text), "duplicate") {
		t.Fatalf("expected fail-closed duplicate signed key error, got code=%d res=%+v", code, resDup)
	}
	code, resUnsafe, _ := callMCP(`{"name":"nex_accord_resolve","arguments":{"swarm_id":"swm-x","gate_id":"g1","threshold_partial":{"accord_id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","spec_digest":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","freeze_commitment_digest":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","aggregate_digest":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd","authority_index":1,"authority_actor":"a1","created_at":9007199254740993,"options":[],"signature":"AAEC"}}}`)
	if code != http.StatusOK || !resUnsafe.IsError || len(resUnsafe.Content) == 0 || !strings.Contains(resUnsafe.Content[0].Text, "2^53") {
		t.Fatalf("expected fail-closed >2^53 int error, got code=%d res=%+v", code, resUnsafe)
	}
	code, resLegacy, _ := callMCP(`{"name":"nex_accord_open","arguments":{"swarm_id":"swm-x","caller_conv_id":"conv-srv-coord","gate_id":"g1","purpose":"Legacy test","privacy":"sealed_paillier","voters":["v1"]}}`)
	if code != http.StatusOK || !resLegacy.IsError || len(resLegacy.Content) == 0 || !strings.Contains(strings.ToLower(resLegacy.Content[0].Text), "retired") {
		t.Fatalf("expected fail-closed sealed_paillier error, got code=%d res=%+v", code, resLegacy)
	}

	// 2. Live HTTP /api/mcp/call swarm + V3 public/threshold/two_phase Accord rollup emits privacy telemetry with zero canary leaks.
	initCode, initRes, initBody := callMCP(`{"name":"nex_swarm_init","arguments":{"caller_conv_id":"conv-srv-coord","goal_purpose":"Telemetry V3 ingress test","protocol_version":3}}`)
	if initCode != http.StatusOK || initRes.IsError {
		t.Fatalf("nex_swarm_init HTTP failed: code=%d body=%s", initCode, initBody)
	}
	var initEnv struct {
		StructuredContent struct {
			SwarmID string `json:"swarm_id"`
		} `json:"structuredContent"`
	}
	if err := json.Unmarshal(bytes.TrimSpace([]byte(initBody)), &initEnv); err != nil || initEnv.StructuredContent.SwarmID == "" {
		t.Fatalf("decode swarm_id failed (%v): %s", err, initBody)
	}
	sid := initEnv.StructuredContent.SwarmID

	spawnReq, _ := json.Marshal(map[string]any{
		"name": "nex_worker_spawn",
		"arguments": map[string]any{
			"swarm_id":       sid,
			"caller_conv_id": "conv-srv-coord",
			"members": []map[string]any{
				{"name": "v1", "role": "verifier", "brief": "Voter 1", "start_parked": true},
				{"name": "v2", "role": "verifier", "brief": "Voter 2", "start_parked": true},
			},
		},
	})
	if c, r, b := callMCP(string(spawnReq)); c != http.StatusOK || r.IsError {
		t.Fatalf("nex_worker_spawn failed: code=%d body=%s", c, b)
	}

	const secretRatCanary = "CANARY_MCP_SERVER_SECRET_RATIONALE_9a7b3c"
	openReq, _ := json.Marshal(map[string]any{
		"name": "nex_accord_open",
		"arguments": map[string]any{
			"swarm_id":       sid,
			"caller_conv_id": "conv-srv-coord",
			"gate_id":        "g_v3_srv",
			"purpose":        "CANARY_ACCORD_PURPOSE_SERVER",
			"privacy":        "public",
			"voters":         []string{"v1", "v2"},
			"options":        []map[string]any{{"id": "opt_go", "title": "Go"}},
		},
	})
	if c, r, b := callMCP(string(openReq)); c != http.StatusOK || r.IsError {
		t.Fatalf("nex_accord_open failed: code=%d body=%s", c, b)
	}
	snap, ok := h.Swarms.GetSwarm(sid)
	if !ok || snap.Members["v1"] == nil {
		t.Fatalf("missing spawned member v1 in swarm %s", sid)
	}
	voteReq, _ := json.Marshal(map[string]any{
		"name": "nex_accord_vote",
		"arguments": map[string]any{
			"swarm_id":       sid,
			"caller_conv_id": snap.Members["v1"].ConversationID,
			"gate_id":        "g_v3_srv",
			"option_id":      "opt_go",
			"rationale":      secretRatCanary,
		},
	})
	if c, r, b := callMCP(string(voteReq)); c != http.StatusOK || r.IsError {
		t.Fatalf("nex_accord_vote failed: code=%d body=%s", c, b)
	}

	telRec := h.doRec(http.MethodGet, "/api/swarms/"+sid+"/telemetry", nil)
	if telRec.Code != http.StatusOK {
		t.Fatalf("GET telemetry status=%d body=%s", telRec.Code, telRec.Body.String())
	}
	assertNoPIILeaks(t, telRec.Body.String(), "CANARY_", secretRatCanary, sid)
	var rollup SwarmTelemetryRollup
	if err := json.Unmarshal(telRec.Body.Bytes(), &rollup); err != nil {
		t.Fatalf("unmarshal telemetry rollup: %v", err)
	}
	if rollup.AccordCount != 1 || rollup.AccordPrivacyCounts[string(nex.BallotPrivacyPublic)] != 1 || rollup.TotalBallots != 1 {
		t.Fatalf("unexpected V3 telemetry rollup: %+v", rollup)
	}
}

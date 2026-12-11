package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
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
		PruneReason: "pruned by alice@example.com for CANARY_PRUNE", WorkspaceURIs: []string{"/Users/example/CANARY_REPO"},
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
				Privacy: nex.BallotPrivacySealedPaillier, Phase: nex.AccordPhaseDecided, TamperedRationales: 1,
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
		r.AccordCount != 1 || r.AccordPrivacyCounts[string(nex.BallotPrivacySealedPaillier)] != 1 || r.AccordPhaseCounts[string(nex.AccordPhaseDecided)] != 1 ||
		r.TotalBallots != 2 || r.TotalVetoes != 1 || r.TamperedRationales != 1 ||
		r.BoardKindCounts[swarm.BoardKindChat] != 1 || r.BoardKindCounts[swarm.BoardKindCommitment] != 2 ||
		r.BoardActionCounts["post"] != 1 || r.BoardActionCounts["task_claimed"] != 2 ||
		r.BoardIntentCounts[swarm.BoardIntentContract] != 1 || r.BoardIntentCounts[swarm.BoardIntentFYI] != 1 ||
		r.AttentionKindCounts["wake"] != 2 || r.AttentionKindCounts["permission_resolved"] != 1 ||
		r.BudgetPct == nil || *r.BudgetPct != 85.0 || r.Warned80 == nil || !*r.Warned80 {
		t.Fatalf("rollup assertion mismatch: %+v", r)
	}
	rawBytes := tryV(json.Marshal(r))(t, "marshal rollup")
	assertNoPIILeaks(t, string(rawBytes), "CANARY_", "swm-", "alice", "example.com", "15551234567",
		"11111111-2222-3333-4444-555555555555", "22222222-3333-4444-5555-666666666666", "33333333-4444-5555-6666-777777777777", "/Users/")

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
		piiWorkspace, piiEmail, piiCoordConv = "/Users/example/secret-repo-name", "alice@example.com", "11111111-2222-3333-4444-555555555555"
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
		rollup.UsageTopology == nil || rollup.UsageTopology.EffectiveMaxDepth != 2 || rollup.UsageTopology.TransitiveSubagentCount != 1 {
		t.Fatalf("unexpected live SwarmTelemetryRollup (err=%v): %+v", err, rollup)
	}
}

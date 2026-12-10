package server

import (
	"context"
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

func TestServer_TelemetryEndpointsAuth(t *testing.T) {
	srv := New(Config{
		DataDir: t.TempDir(),
		Token:   "secret-tel-token",
		LS:      stubLS{},
	})

	for _, path := range []string{"/api/telemetry", "/api/swarms/swm-123/telemetry"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("GET %s without token: want 401, got %d", path, rec.Code)
		}

		reqBad := httptest.NewRequest(http.MethodGet, path, nil)
		reqBad.Header.Set("X-Sidecar-Token", "wrong-token")
		recBad := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recBad, reqBad)
		if recBad.Code != http.StatusUnauthorized {
			t.Fatalf("GET %s with wrong token: want 401, got %d", path, recBad.Code)
		}

		reqPost := httptest.NewRequest(http.MethodPost, path, nil)
		reqPost.Header.Set("X-Sidecar-Token", "secret-tel-token")
		recPost := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recPost, reqPost)
		if recPost.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST %s: want 405, got %d", path, recPost.Code)
		}
	}

	// Authenticated GET /api/telemetry succeeds with both X-Sidecar-Token and Bearer header.
	for _, hdr := range [][2]string{
		{"X-Sidecar-Token", "secret-tel-token"},
		{"Authorization", "Bearer secret-tel-token"},
	} {
		reqOK := httptest.NewRequest(http.MethodGet, "/api/telemetry", nil)
		reqOK.Header.Set(hdr[0], hdr[1])
		recOK := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recOK, reqOK)
		if recOK.Code != http.StatusOK {
			t.Fatalf("GET /api/telemetry (%s): want 200, got %d (%s)", hdr[0], recOK.Code, recOK.Body.String())
		}
		var snap telemetry.Snapshot
		if err := json.Unmarshal(recOK.Body.Bytes(), &snap); err != nil {
			t.Fatalf("unmarshal /api/telemetry: %v", err)
		}
		if snap.CollectedAt.IsZero() {
			t.Fatalf("expected non-zero CollectedAt in /api/telemetry snapshot")
		}
	}

	// Authenticated GET /api/swarms/{id}/telemetry with nil Swarms -> 503.
	req503 := httptest.NewRequest(http.MethodGet, "/api/swarms/swm-123/telemetry", nil)
	req503.Header.Set("X-Sidecar-Token", "secret-tel-token")
	rec503 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec503, req503)
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/swarms/swm-123/telemetry with nil Swarms: want 503, got %d", rec503.Code)
	}
}

func TestBuildSwarmTelemetryRollup_AllFieldsAndCanaryPII(t *testing.T) {
	t0 := time.Date(2026, 12, 7, 15, 0, 0, 0, time.UTC)
	tEntered := t0.Add(10 * time.Second)
	tSample := t0.Add(20 * time.Second)
	now := t0.Add(30 * time.Second)

	snap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-20261207-150000-deadbeef",
		Title:             "CANARY_TITLE",
		GoalPurpose:       "CANARY_PURPOSE",
		Constraints:       "CANARY_CONSTRAINTS",
		Status:            swarm.SwarmStatusActive,
		PruneReason:       "pruned by alice@example.com for CANARY_PRUNE",
		WorkspaceURIs:     []string{"/Users/example/CANARY_REPO"},
		CoordinatorConvID: "11111111-2222-3333-4444-555555555555",
		SupervisorConvID:  "22222222-3333-4444-5555-666666666666",
		NexumGoalID:       "CANARY_GOAL_ID",
		NexumPlanHead:     "CANARY_PLAN_HEAD",
		CreatedAt:         t0,
		UpdatedAt:         tSample,
		Lineage: &swarm.SwarmLineage{
			Depth:          2,
			ParentSwarmID:  "swm-20261207-140000-cafebabe",
			ParentTaskName: "CANARY_PARENT_TASK",
			ChildSwarmIDs:  []string{"swm-child-1", "swm-child-2"},
		},
		Recursion: &swarm.RecursionPolicy{
			MaxDepth:            4,
			MaxChildrenPerNode:  5,
			MaxActiveSwarms:     20,
			MaxTreeMembers:      50,
			MaxConcurrentActive: 16,
			AllowParallelBranch: true,
		},
		Budget: &swarm.TreeBudget{
			MaxTokens:  1000,
			UsedTokens: 850,
			Warned80:   true,
		},
		RuntimeMetrics: &swarm.SwarmRuntimeMetrics{
			PeakConcurrentWorking: 2,
			PeakConcurrentWaiting: 1,
			PeakTotalMembers:      3,
			WorkingMemberMs:       12000,
			WaitingMemberMs:       4000,
			LastSampleAt:          &tSample,
		},
		Members: map[string]*swarm.MemberRecord{
			"coordinator": {
				Name:           "coordinator",
				Role:           swarm.RoleCoordinator,
				ConversationID: "11111111-2222-3333-4444-555555555555",
				Transport:      swarm.TransportLocal,
				WorkspaceMode:  swarm.WorkspaceInherit,
				State:          swarm.MemberStateWorking,
				Brief:          "CANARY_COORD_BRIEF",
			},
			"CANARY_MEMBER_W1": {
				Name:           "CANARY_MEMBER_W1",
				Role:           swarm.RoleWorker,
				ConversationID: "33333333-4444-5555-6666-777777777777",
				Transport:      swarm.TransportComlink,
				ComlinkPeer:    "15551234567",
				WorkspaceMode:  swarm.WorkspaceWorktree,
				State:          swarm.MemberStateWaiting,
				Brief:          "CANARY_WORKER_BRIEF",
			},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"CANARY_TASK_1": {
				Name:               "CANARY_TASK_1",
				Purpose:            "CANARY_TASK_PURPOSE",
				AcceptanceCriteria: "CANARY_TASK_AC",
				Scope:              "CANARY_SCOPE",
				OwnedPaths:         []string{"secret/CANARY_PATH.go"},
				Assignee:           "CANARY_MEMBER_W1",
				ReportSummary:      "CANARY_REPORT_SUMMARY",
				Status:             swarm.TaskStatusActive,
				Generation:         2,
				ChallengeCount:     1,
				PhaseEnteredAt:     &tEntered,
				PhaseDurationsMs: map[string]int64{
					swarm.TaskStatusUnclaimed: 1000,
					swarm.TaskStatusActive:    5000,
				},
				Reviews: []swarm.ReviewRecord{
					{Witness: "CANARY_WITNESS", Dissent: true, Assessment: "CANARY_ASSESSMENT", ChallengeAssessment: "CANARY_CHALLENGE"},
					{Witness: "CANARY_WITNESS_2", Dissent: false, Assessment: "CANARY_OK"},
				},
				MissingObligations: []string{"CANARY_OBLIGATION_1", "CANARY_OBLIGATION_2"},
				PendingReclaim:     &swarm.PendingReclaimSpec{Caller: "CANARY_CALLER", Assignee: "CANARY_ASSIGNEE", Reason: "CANARY_RECLAIM_REASON"},
			},
			"CANARY_TASK_2": {
				Name:       "CANARY_TASK_2",
				Status:     swarm.TaskStatusAccepted,
				Generation: 1,
				PhaseDurationsMs: map[string]int64{
					swarm.TaskStatusUnclaimed: 3500,
					swarm.TaskStatusActive:    8000,
				},
				Reviews: []swarm.ReviewRecord{
					{Witness: "CANARY_WITNESS", Dissent: true, Assessment: "CANARY_ASSESSMENT_2"},
				},
			},
		},
		Accords: map[string]*swarm.AccordRecord{
			"CANARY_GATE": {
				GateID:             "CANARY_GATE",
				AccordID:           "CANARY_ACCORD_ID",
				Purpose:            "CANARY_ACCORD_PURPOSE",
				Privacy:            nex.BallotPrivacySealedPaillier,
				Phase:              nex.AccordPhaseDecided,
				TamperedRationales: 1,
				Ballots: []swarm.AccordBallotRecord{
					{Voter: "CANARY_VOTER_1", Rationale: "CANARY_RATIONALE_1"},
					{Voter: "CANARY_VOTER_2", Rationale: "CANARY_RATIONALE_2"},
				},
				Vetoes: []swarm.AccordVetoRecord{
					{Voter: "CANARY_VOTER_1", OptionID: "CANARY_OPT", Reason: "CANARY_VETO_REASON"},
				},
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

	rollup := buildSwarmTelemetryRollup(snap, boardEntries, now)

	if rollup.Depth != 2 || rollup.DirectChildren != 2 {
		t.Fatalf("unexpected lineage counts: depth=%d direct_children=%d", rollup.Depth, rollup.DirectChildren)
	}
	if rollup.MemberCount != 2 || rollup.RoleCounts[swarm.RoleCoordinator] != 1 || rollup.RoleCounts[swarm.RoleWorker] != 1 {
		t.Fatalf("unexpected member/role counts: count=%d roles=%v", rollup.MemberCount, rollup.RoleCounts)
	}
	if rollup.TransportCounts[swarm.TransportLocal] != 1 || rollup.TransportCounts[swarm.TransportComlink] != 1 {
		t.Fatalf("unexpected transport_counts: %v", rollup.TransportCounts)
	}
	if rollup.WorkspaceCounts[swarm.WorkspaceInherit] != 1 || rollup.WorkspaceCounts[swarm.WorkspaceWorktree] != 1 {
		t.Fatalf("unexpected workspace_counts: %v", rollup.WorkspaceCounts)
	}
	if rollup.RecursionPolicy == nil || rollup.RecursionPolicy.MaxDepth != 4 || !rollup.RecursionPolicy.AllowParallelBranch {
		t.Fatalf("unexpected recursion_policy: %+v", rollup.RecursionPolicy)
	}
	if rollup.Status != swarm.SwarmStatusActive {
		t.Fatalf("unexpected status: %q", rollup.Status)
	}
	if rollup.PruneReason != "other" {
		t.Fatalf("expected free-text PII prune_reason sanitized to 'other', got %q", rollup.PruneReason)
	}
	if rollup.WallClockMs != 30000 {
		t.Fatalf("expected wall_clock_ms=30000, got %d", rollup.WallClockMs)
	}
	// Working: 12000 + 1*10000 = 22000; Waiting: 4000 + 1*10000 = 14000.
	if rollup.RuntimeMetrics == nil || rollup.RuntimeMetrics.WorkingMemberMs != 22000 || rollup.RuntimeMetrics.WaitingMemberMs != 14000 {
		t.Fatalf("unexpected runtime_metrics: %+v", rollup.RuntimeMetrics)
	}
	// Task 1 active = 5000 + 20000 in-flight = 25000; Task 2 active = 8000 -> sum=33000, max=25000.
	if rollup.TaskCount != 2 || rollup.TaskStatusCounts[swarm.TaskStatusActive] != 1 || rollup.TaskStatusCounts[swarm.TaskStatusAccepted] != 1 {
		t.Fatalf("unexpected task counts: count=%d statuses=%v", rollup.TaskCount, rollup.TaskStatusCounts)
	}
	if rollup.TaskPhaseDurationsSumMs[swarm.TaskStatusActive] != 33000 || rollup.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 25000 {
		t.Fatalf("unexpected active phase rollups: sum=%v max=%v", rollup.TaskPhaseDurationsSumMs, rollup.TaskPhaseDurationsMaxMs)
	}
	if rollup.TaskPhaseDurationsSumMs[swarm.TaskStatusUnclaimed] != 4500 || rollup.TaskPhaseDurationsMaxMs[swarm.TaskStatusUnclaimed] != 3500 {
		t.Fatalf("unexpected unclaimed phase rollups: sum=%v max=%v", rollup.TaskPhaseDurationsSumMs, rollup.TaskPhaseDurationsMaxMs)
	}
	if rollup.TotalGenerations != 3 || rollup.TotalChallenges != 1 || rollup.TotalDissents != 2 {
		t.Fatalf("unexpected review/gen totals: gen=%d chal=%d dissents=%d", rollup.TotalGenerations, rollup.TotalChallenges, rollup.TotalDissents)
	}
	if rollup.MissingObligationsCount != 2 || rollup.PendingReclaimCount != 1 {
		t.Fatalf("unexpected obligation/reclaim counts: missing=%d reclaim=%d", rollup.MissingObligationsCount, rollup.PendingReclaimCount)
	}
	if rollup.AccordCount != 1 || rollup.AccordPrivacyCounts[string(nex.BallotPrivacySealedPaillier)] != 1 || rollup.AccordPhaseCounts[string(nex.AccordPhaseDecided)] != 1 {
		t.Fatalf("unexpected accord counts: count=%d privacy=%v phase=%v", rollup.AccordCount, rollup.AccordPrivacyCounts, rollup.AccordPhaseCounts)
	}
	if rollup.TotalBallots != 2 || rollup.TotalVetoes != 1 || rollup.TamperedRationales != 1 {
		t.Fatalf("unexpected accord detail totals: ballots=%d vetoes=%d tampered=%d", rollup.TotalBallots, rollup.TotalVetoes, rollup.TamperedRationales)
	}
	if rollup.BoardKindCounts[swarm.BoardKindChat] != 1 || rollup.BoardKindCounts[swarm.BoardKindCommitment] != 2 {
		t.Fatalf("unexpected board_kind_counts: %v", rollup.BoardKindCounts)
	}
	if rollup.BoardActionCounts["post"] != 1 || rollup.BoardActionCounts["task_claimed"] != 2 {
		t.Fatalf("unexpected board_action_counts: %v", rollup.BoardActionCounts)
	}
	if rollup.BoardIntentCounts[swarm.BoardIntentContract] != 1 || rollup.BoardIntentCounts[swarm.BoardIntentFYI] != 1 {
		t.Fatalf("unexpected board_intent_counts: %v", rollup.BoardIntentCounts)
	}
	if rollup.AttentionKindCounts["wake"] != 2 || rollup.AttentionKindCounts["permission_resolved"] != 1 {
		t.Fatalf("unexpected attention_kind_counts: %v", rollup.AttentionKindCounts)
	}
	if rollup.BudgetPct == nil || *rollup.BudgetPct != 85.0 || rollup.Warned80 == nil || !*rollup.Warned80 {
		t.Fatalf("unexpected budget rollup: pct=%v warned80=%v", rollup.BudgetPct, rollup.Warned80)
	}

	rawBytes, err := json.Marshal(rollup)
	if err != nil {
		t.Fatalf("marshal rollup: %v", err)
	}
	raw := string(rawBytes)
	for _, forbidden := range []string{
		"CANARY_",
		"swm-",
		"alice",
		"example.com",
		"15551234567",
		"11111111-2222-3333-4444-555555555555",
		"22222222-3333-4444-5555-666666666666",
		"33333333-4444-5555-6666-777777777777",
		"/Users/",
	} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("canary PII leaked (%q) in rollup JSON: %s", forbidden, raw)
		}
	}

	// Verify closed-vocabulary prune_reason passes through and terminal swarms freeze
	// both wall_clock_ms and in-flight non-terminal task phase durations.
	snap.PruneReason = "idle_ttl_exceeded"
	for _, termStatus := range []string{swarm.SwarmStatusPruned, swarm.SwarmStatusCompleted, swarm.SwarmStatusCancelled} {
		snap.Status = termStatus
		r1 := buildSwarmTelemetryRollup(snap, nil, now.Add(time.Hour))
		r2 := buildSwarmTelemetryRollup(snap, nil, now.Add(24*time.Hour))
		if termStatus == swarm.SwarmStatusPruned && r1.PruneReason != "idle_ttl_exceeded" {
			t.Fatalf("expected valid token prune_reason preserved, got %q", r1.PruneReason)
		}
		if r1.WallClockMs != 20000 || r2.WallClockMs != 20000 {
			t.Fatalf("status=%s: expected terminal wall_clock_ms=20000, got %d / %d", termStatus, r1.WallClockMs, r2.WallClockMs)
		}
		// Task 1 active frozen at UpdatedAt (tSample): 5000 + (20s - 10s) = 15000; Task 2 accepted: 8000.
		if r1.TaskPhaseDurationsSumMs[swarm.TaskStatusActive] != 23000 || r1.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 15000 {
			t.Fatalf("status=%s: expected frozen active durations sum=23000 max=15000, got sum=%v max=%v", termStatus, r1.TaskPhaseDurationsSumMs, r1.TaskPhaseDurationsMaxMs)
		}
		if r2.TaskPhaseDurationsSumMs[swarm.TaskStatusActive] != 23000 || r2.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 15000 {
			t.Fatalf("status=%s: task phase durations drifted after 24h: sum=%v max=%v", termStatus, r2.TaskPhaseDurationsSumMs, r2.TaskPhaseDurationsMaxMs)
		}
	}

	// Pruned swarm with explicit PrunedAt freezes at PrunedAt even if UpdatedAt is later.
	tPruned := t0.Add(15 * time.Second)
	snap.Status = swarm.SwarmStatusPruned
	snap.PrunedAt = &tPruned
	prunedAtRollup := buildSwarmTelemetryRollup(snap, nil, now.Add(time.Hour))
	if prunedAtRollup.WallClockMs != 15000 || prunedAtRollup.TaskPhaseDurationsMaxMs[swarm.TaskStatusActive] != 10000 {
		t.Fatalf("expected freeze at PrunedAt (wall=15000, max_active=10000), got wall=%d max=%v", prunedAtRollup.WallClockMs, prunedAtRollup.TaskPhaseDurationsMaxMs)
	}

	// Terminal swarm with zero timestamps returns stored phase durations without falling back to time.Now().
	zeroTerm := &swarm.SwarmSnapshot{
		Status: swarm.SwarmStatusCancelled,
		Tasks: map[string]*swarm.TaskRecord{
			"t_open": {
				Status:           swarm.TaskStatusWaitingDeps,
				PhaseEnteredAt:   &tEntered,
				PhaseDurationsMs: map[string]int64{swarm.TaskStatusWaitingDeps: 420, swarm.TaskStatusUnclaimed: -5},
			},
		},
	}
	zeroRollup := buildSwarmTelemetryRollup(zeroTerm, nil, now.Add(24*time.Hour))
	if zeroRollup.WallClockMs != 0 || zeroRollup.TaskPhaseDurationsSumMs[swarm.TaskStatusWaitingDeps] != 420 || zeroRollup.TaskPhaseDurationsSumMs[swarm.TaskStatusUnclaimed] != 0 {
		t.Fatalf("unexpected zero-timestamp terminal rollup: wall=%d sum=%v", zeroRollup.WallClockMs, zeroRollup.TaskPhaseDurationsSumMs)
	}
}

func TestServer_SwarmTelemetryRollupAndPIILeakage(t *testing.T) {
	dataDir := t.TempDir()
	swMgr, err := swarm.NewManager(stubLS{}, dataDir, dataDir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer swMgr.Close()

	piiTitle := "PII_TITLE_SECRET_PROJECT"
	piiPurpose := "PII_PURPOSE_ALICE_CONFIDENTIAL"
	piiConstraints := "PII_CONSTRAINT_DO_NOT_LEAK"
	piiBrief := "PII_BRIEF_SECRET_NOTES"
	piiTaskName := "secret_task_alpha"
	piiTaskPurpose := "PII_TASK_PURPOSE_BOB"
	piiWorkspace := "/Users/example/secret-repo-name"
	piiEmail := "alice@example.com"
	piiCoordConv := "11111111-2222-3333-4444-555555555555"

	snap, err := swMgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
		Title:             piiTitle,
		GoalPurpose:       piiPurpose,
		Constraints:       piiConstraints,
		CoordinatorConvID: piiCoordConv,
		WorkspaceURIs:     []string{piiWorkspace},
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	if _, err := swMgr.SpawnMember(context.Background(), swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: piiCoordConv,
		Name:         "worker_alice",
		Role:         swarm.RoleWorker,
		Brief:        piiBrief,
		StartParked:  true,
	}); err != nil {
		t.Fatalf("SpawnMember: %v", err)
	}
	if _, err := swMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:            snap.SwarmID,
		CallerConvID:       piiCoordConv,
		Name:               piiTaskName,
		Purpose:            piiTaskPurpose,
		AcceptanceCriteria: "must pass " + piiEmail,
		Scope:              "internal/secret",
		OwnedPaths:         []string{"secret-repo-name/file.go"},
	}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	// Seed cached UsageReport containing a PII breakdown label to ensure it is stripped.
	swMgr.UsageTracker().PutCachedReport("swarm:"+snap.SwarmID+":"+snap.Status, swarm.UsageReport{
		Total:                   lsclient.TokenUsage{InputTokens: 500, OutputTokens: 100, ModelCalls: 2},
		Conversations:           3,
		DirectSeedCount:         2,
		TransitiveSubagentCount: 1,
		EffectiveMaxDepth:       2,
		EffectiveMaxWidth:       2,
		EffectiveMaxBranching:   1,
		Breakdown:               []swarm.UsageBreakdownRow{{Label: "@PII_BREAKDOWN_LABEL", Conversations: 1}},
	}, false)

	srv := New(Config{
		DataDir: dataDir,
		Token:   "secret-tel-token",
		LS:      stubLS{},
		Swarms:  swMgr,
	})

	// Missing swarm -> 404.
	req404 := httptest.NewRequest(http.MethodGet, "/api/swarms/swm-does-not-exist/telemetry", nil)
	req404.Header.Set("X-Sidecar-Token", "secret-tel-token")
	rec404 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec404, req404)
	if rec404.Code != http.StatusNotFound {
		t.Fatalf("missing swarm: want 404, got %d", rec404.Code)
	}

	// Valid swarm -> 200 sanitized rollup.
	reqOK := httptest.NewRequest(http.MethodGet, "/api/swarms/"+snap.SwarmID+"/telemetry", nil)
	reqOK.Header.Set("X-Sidecar-Token", "secret-tel-token")
	recOK := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("GET /api/swarms/{id}/telemetry: want 200, got %d (%s)", recOK.Code, recOK.Body.String())
	}

	body := recOK.Body.String()
	for _, forbidden := range []string{
		snap.SwarmID,
		piiTitle,
		piiPurpose,
		piiConstraints,
		piiBrief,
		piiTaskName,
		piiTaskPurpose,
		piiWorkspace,
		piiEmail,
		piiCoordConv,
		"worker_alice",
		"secret-repo-name",
		"PII_BREAKDOWN_LABEL",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("PII leakage detected: %q appeared in /api/swarms/{id}/telemetry response: %s", forbidden, body)
		}
	}

	var rollup SwarmTelemetryRollup
	if err := json.Unmarshal(recOK.Body.Bytes(), &rollup); err != nil {
		t.Fatalf("unmarshal SwarmTelemetryRollup: %v", err)
	}
	if rollup.Status != swarm.SwarmStatusActive {
		t.Fatalf("want status %q, got %q", swarm.SwarmStatusActive, rollup.Status)
	}
	if rollup.MemberCount < 2 {
		t.Fatalf("want member_count >= 2, got %d", rollup.MemberCount)
	}
	if rollup.TaskCount != 1 {
		t.Fatalf("want task_count=1, got %d", rollup.TaskCount)
	}
	if rollup.BoardKindCounts[swarm.BoardKindChat]+rollup.BoardKindCounts[swarm.BoardKindCommitment] == 0 {
		t.Fatalf("expected non-empty board_kind_counts from live swarm board, got %v", rollup.BoardKindCounts)
	}
	if rollup.RuntimeMetrics == nil || rollup.RuntimeMetrics.PeakTotalMembers < 2 {
		t.Fatalf("expected runtime_metrics with PeakTotalMembers >= 2, got %+v", rollup.RuntimeMetrics)
	}
	if rollup.UsageTopology == nil || rollup.UsageTopology.EffectiveMaxDepth != 2 || rollup.UsageTopology.TransitiveSubagentCount != 1 {
		t.Fatalf("unexpected usage_topology: %+v", rollup.UsageTopology)
	}
}

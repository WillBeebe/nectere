package server

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestJevReplay_DissentTriagePrecedenceRejectOrAbortNotMaskedByRework(t *testing.T) {
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	type taskCase struct {
		swarmID string
		task    *swarm.TaskRecord
		board   []swarm.BoardEntry
		wantAct string
		wantOk  bool
	}

	cases := []taskCase{
		{
			swarmID: "swm-dt-gen1-reject",
			task: &swarm.TaskRecord{
				Name:          "t_gen1_reject",
				Purpose:       "Rejected without rework",
				Status:        swarm.TaskStatusRejected,
				Generation:    1,
				Assignee:      "w1",
				DissentPolicy: "block",
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: true, ReviewSeverity: nex.SeverityBlocking, Assessment: "fatal flaw"}},
			},
			board: []swarm.BoardEntry{
				{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t_gen1_reject", Timestamp: baseT},
				{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "witness_reviewed", Author: "v1", TaskName: "t_gen1_reject", Text: "DISSENT: fatal flaw", Meta: map[string]string{"dissent": "true"}, Timestamp: baseT.Add(time.Second)},
				{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_gen1_reject", Timestamp: baseT.Add(2 * time.Second)},
			},
			wantAct: "reject_or_abort",
			wantOk:  false,
		},
		{
			swarmID: "swm-dt-gen2-reject",
			task: &swarm.TaskRecord{
				Name:          "t_gen2_reject",
				Purpose:       "Reworked then terminally rejected",
				Status:        swarm.TaskStatusRejected,
				Generation:    2,
				Assignee:      "w1",
				DissentPolicy: "block_fast",
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: true, ReviewSeverity: nex.SeverityBlocking, Assessment: "still broken"}},
			},
			board: []swarm.BoardEntry{
				{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t_gen2_reject", Timestamp: baseT},
				{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_gen2_reject", Timestamp: baseT.Add(time.Second)},
				{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t_gen2_reject", Timestamp: baseT.Add(2 * time.Second)},
				{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "witness_reviewed", Author: "v1", TaskName: "t_gen2_reject", Text: "DISSENT: still broken", Meta: map[string]string{"dissent": "true"}, Timestamp: baseT.Add(3 * time.Second)},
				{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_gen2_reject", Timestamp: baseT.Add(4 * time.Second)},
			},
			wantAct: "reject_or_abort",
			wantOk:  false,
		},
		{
			swarmID: "swm-dt-gen2-incomplete",
			task: &swarm.TaskRecord{
				Name:          "t_gen2_incomplete",
				Purpose:       "Aborted after rework",
				Status:        swarm.TaskStatusIncomplete,
				Generation:    2,
				Assignee:      "w1",
				DissentPolicy: "block",
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: true, Assessment: "timed out"}},
			},
			board: []swarm.BoardEntry{
				{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_gen2_incomplete", Timestamp: baseT},
			},
			wantAct: "reject_or_abort",
			wantOk:  false,
		},
		{
			swarmID: "swm-dt-gatedep-cancelled",
			task: &swarm.TaskRecord{
				Name:          "t_gate_cancel",
				Purpose:       "Gate-dependent task cancelled after dissent",
				Status:        swarm.TaskStatusCancelled,
				Generation:    2,
				Assignee:      "w1",
				DissentPolicy: "block",
				GateDeps:      []swarm.TaskGateDepSpec{{GateID: "g1", RequiredPhase: nex.AccordPhaseDecided}},
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: true, Assessment: "aborted"}},
			},
			wantAct: "reject_or_abort",
			wantOk:  false,
		},
		{
			swarmID: "swm-dt-spec-refuse",
			task: &swarm.TaskRecord{
				Name:                  "t_spec_refuse",
				Purpose:               "Spec defect refused terminally",
				Status:                swarm.TaskStatusRejected,
				ResolutionDisposition: "refuse",
				Generation:            1,
				Assignee:              "w1",
				DissentPolicy:         "block",
				Reviews:               []swarm.ReviewRecord{{Witness: "v1", Dissent: true, Assessment: "impossible spec"}},
			},
			board: []swarm.BoardEntry{
				{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "spec_defect_routed", Author: swarm.RoleCoordinator, TaskName: "t_spec_refuse", Timestamp: baseT},
			},
			wantAct: "reject_or_abort",
			wantOk:  false,
		},
		{
			swarmID: "swm-dt-spec-renegotiate",
			task: &swarm.TaskRecord{
				Name:                  "t_spec_reneg",
				Purpose:               "Spec defect renegotiated",
				Status:                swarm.TaskStatusRejected,
				ResolutionDisposition: "renegotiate",
				Generation:            1,
				Assignee:              "w1",
				DissentPolicy:         "block",
				Reviews:               []swarm.ReviewRecord{{Witness: "v1", Dissent: true, Assessment: "needs renegotiation"}},
			},
			board: []swarm.BoardEntry{
				{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "spec_defect_routed", Author: swarm.RoleCoordinator, TaskName: "t_spec_reneg", Timestamp: baseT},
			},
			wantAct: "escalate_witness",
			wantOk:  false,
		},
		{
			swarmID: "swm-dt-gen2-accept-rework",
			task: &swarm.TaskRecord{
				Name:          "t_gen2_accept",
				Purpose:       "Fixed in gen 2",
				Status:        swarm.TaskStatusAccepted,
				Generation:    2,
				Assignee:      "w1",
				DissentPolicy: "block",
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: false, Assessment: "gen-2 ok"}},
			},
			board: []swarm.BoardEntry{
				{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t_gen2_accept", Timestamp: baseT},
				{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "witness_reviewed", Author: "v1", TaskName: "t_gen2_accept", Text: "DISSENT: missing test", Meta: map[string]string{"dissent": "true"}, Timestamp: baseT.Add(time.Second)},
				{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_gen2_accept", Timestamp: baseT.Add(2 * time.Second)},
			},
			wantAct: "rework",
			wantOk:  true,
		},
		{
			swarmID: "swm-dt-gen1-override",
			task: &swarm.TaskRecord{
				Name:          "t_gen1_override",
				Purpose:       "Recorded minor dissent accepted",
				Status:        swarm.TaskStatusAccepted,
				Generation:    1,
				Assignee:      "w1",
				DissentPolicy: "record",
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: true, ReviewSeverity: nex.SeverityMinor, Assessment: "nit"}},
			},
			wantAct: "override_accept",
			wantOk:  true,
		},
	}

	for i, tc := range cases {
		snap := &swarm.SwarmSnapshot{
			SwarmID:           tc.swarmID,
			Title:             tc.swarmID,
			GoalPurpose:       "Verify dissent_triage label precedence",
			Status:            swarm.SwarmStatusCompleted,
			CoordinatorConvID: "coord-" + tc.swarmID,
			CreatedAt:         baseT.Add(time.Duration(i) * time.Minute),
			TaskOrder:         []string{tc.task.Name},
			Tasks:             map[string]*swarm.TaskRecord{tc.task.Name: tc.task},
			Members: map[string]*swarm.MemberRecord{
				"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
				"w1":          {Name: "w1", Role: swarm.RoleWorker},
				"v1":          {Name: "v1", Role: swarm.RoleVerifier},
			},
		}
		writeReplayTestFlatSwarm(t, swarmsDir, tc.swarmID, snap, tc.board, nil)
	}

	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = &telMockDecisionTransport{}
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	res, err := ReplayHistoricalSwarms(context.Background(), swarmsDir, runner, ReplayOptions{
		Experiments: []string{decisions.HookDissentTriage},
		Limit:       len(cases) + 2,
	})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms: %v", err)
	}
	if res.SwarmsReplayed != len(cases) {
		t.Fatalf("expected %d swarms replayed, got %d", len(cases), res.SwarmsReplayed)
	}

	joined, err := runner.Store().ListJoinedEvaluations(context.Background(), decisions.ScorecardFilter{Hook: decisions.HookDissentTriage})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}

	gotBySwarm := make(map[string]decisions.JoinedEvaluation)
	for _, ev := range joined {
		if ev.Observation.SwarmID == "swm-dt-gen2-reject" {
			// Ensure all dissents on swm-dt-gen2-reject resolve to reject_or_abort.
			if ev.Outcome == nil || ev.Outcome.ActualLabel != "reject_or_abort" {
				t.Fatalf("swm-dt-gen2-reject expected ActualLabel=reject_or_abort, got %+v", ev.Outcome)
			}
		}
		gotBySwarm[ev.Observation.SwarmID] = ev
	}

	for _, tc := range cases {
		ev, ok := gotBySwarm[tc.swarmID]
		if !ok || ev.Outcome == nil {
			t.Fatalf("missing joined evaluation for %s", tc.swarmID)
		}
		if ev.Outcome.ActualLabel != tc.wantAct {
			t.Fatalf("%s: ActualLabel=%q, want %q", tc.swarmID, ev.Outcome.ActualLabel, tc.wantAct)
		}
		if ev.Outcome.OutcomeSuccess == nil || *ev.Outcome.OutcomeSuccess != tc.wantOk {
			t.Fatalf("%s: OutcomeSuccess=%v, want %v", tc.swarmID, ev.Outcome.OutcomeSuccess, tc.wantOk)
		}
	}
}

func TestJevReplay_DissentTriageStripsPostReworkHindsightLeak(t *testing.T) {
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 14, 12, 30, 0, 0, time.UTC)

	snap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-dt-leak",
		Title:             "Dissent Hindsight Check",
		GoalPurpose:       "Ensure gen-1 dissent does not leak gen-2 report or superseded status",
		Status:            swarm.SwarmStatusCompleted,
		CoordinatorConvID: "coord-dt-leak",
		CreatedAt:         baseT,
		TaskOrder:         []string{"t_rework"},
		Members: map[string]*swarm.MemberRecord{
			"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
			"w1_orig":     {Name: "w1_orig", Role: swarm.RoleWorker},
			"w2_reworker": {Name: "w2_reworker", Role: swarm.RoleWorker},
			"v1":          {Name: "v1", Role: swarm.RoleVerifier},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"t_rework": {
				Name:          "t_rework",
				Purpose:       "Protect shared map",
				Status:        swarm.TaskStatusAccepted,
				Generation:    2,
				Assignee:      "w2_reworker",
				DissentPolicy: "block_fast",
				ReportSummary: "post-rework gen-2 mutex added",
				ReportOutcome: nex.WorkSpecDefect, // later report outcome must NOT taint gen-1 dissent baseline
				Reviews:       []swarm.ReviewRecord{{Witness: "v1", Dissent: false, Assessment: "gen-2 approved"}},
			},
		},
	}
	board := []swarm.BoardEntry{
		{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1_orig", TaskName: "t_rework", Text: "gen-1 draft missing mutex", Timestamp: baseT.Add(time.Second)},
		{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "witness_reviewed", Author: "v1", TaskName: "t_rework", Text: "DISSENT: missing mutex", Meta: map[string]string{"dissent": "true", "review_severity": "blocking"}, Timestamp: baseT.Add(2 * time.Second)},
		{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "task_rejected", Author: swarm.RoleCoordinator, TaskName: "t_rework", Timestamp: baseT.Add(3 * time.Second)},
		{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w2_reworker", TaskName: "t_rework", Text: "post-rework gen-2 mutex added", Timestamp: baseT.Add(4 * time.Second)},
		{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "spec_defect_routed", Author: swarm.RoleCoordinator, TaskName: "t_rework", Timestamp: baseT.Add(5 * time.Second)},
	}
	writeReplayTestFlatSwarm(t, swarmsDir, snap.SwarmID, snap, board, nil)

	loaded, _, err := scanPersistedSwarmsForReplay(context.Background(), swarmsDir)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("scanPersistedSwarmsForReplay: len=%d err=%v", len(loaded), err)
	}
	cases := extractSwarmReplayCases(loaded[0], map[string]bool{decisions.HookDissentTriage: true})
	if len(cases) != 2 {
		t.Fatalf("expected 2 dissent_triage cases (gen-1 witness_reviewed + gen-2 spec_defect_routed), got %d", len(cases))
	}
	rc := cases[0]
	prompt := rc.Spec.Request.Input[0].Text.Text
	if !strings.Contains(prompt, "generation: 1") {
		t.Fatalf("gen-1 board dissent must prompt generation: 1, got:\n%s", prompt)
	}
	if strings.Contains(prompt, "generation: 2") {
		t.Fatalf("gen-1 board dissent leaked post-rework generation: 2:\n%s", prompt)
	}
	if strings.Contains(prompt, "post-rework gen-2 mutex added") {
		t.Fatalf("gen-1 board dissent leaked post-rework gen-2 report_summary:\n%s", prompt)
	}
	if !strings.Contains(prompt, "gen-1 draft missing mutex") {
		t.Fatalf("expected gen-1 work_reported summary in prompt, got:\n%s", prompt)
	}
	if !strings.Contains(prompt, "worker: w1_orig") || strings.Contains(prompt, "w2_reworker") {
		t.Fatalf("expected causal worker w1_orig without leaking post-reclaim w2_reworker:\n%s", prompt)
	}
	if rc.BaselineLabel != "rework" {
		t.Fatalf("later spec_defect_routed after gen-1 dissent must not leak into baseline, got %q", rc.BaselineLabel)
	}
	if cases[1].BaselineLabel != "escalate_witness" {
		t.Fatalf("gen-2 spec_defect_routed case expected baseline escalate_witness, got %q", cases[1].BaselineLabel)
	}
}

func TestJevReplay_CostRouterStripsHindsightAndRuntimeOverlaps(t *testing.T) {
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC)

	snap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-cr-leak",
		Title:             "Cost Router Hindsight Check",
		GoalPurpose:       "Ensure cost_router prompts have zero post-creation hindsight",
		Status:            swarm.SwarmStatusCancelled,
		CoordinatorConvID: "coord-cr",
		CreatedAt:         baseT,
		TaskOrder:         []string{"t_dep", "t_target"},
		Members: map[string]*swarm.MemberRecord{
			"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
			"w1": {
				Name:           "w1",
				Role:           swarm.RoleWorker,
				Agent:          "post-claim-agent-leak",
				InitialModel:   "flash-next",
				ModelLabel:     "pro-max",
				ModelEnum:      "MODEL_PRO_MAX",
				EscalationRung: 2,
			},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"t_dep": {
				Name:               "t_dep",
				Purpose:            "Dependency",
				AcceptanceCriteria: "ok",
				Status:             swarm.TaskStatusAccepted,
				Generation:         1,
				Assignee:           "w1",
			},
			"t_target": {
				Name:               "t_target",
				Purpose:            "Build handler",
				AcceptanceCriteria: "tests pass",
				Status:             swarm.TaskStatusRejected,
				Generation:         3,
				Assignee:           "w1",
				OwnedPaths:         []string{"internal/server/handler.go"},
				PendingDeps:        []swarm.PendingTaskDep{{TaskName: "t_dep"}},
				PinnedDeps:         []nex.TaskDependency{{TaskID: "tid-dep", Input: "t_dep"}},
			},
		},
	}
	// Runtime blackboard entry created AFTER task creation must affect ground-truth ActualLabel
	// but MUST NOT leak into CostRouter prompt ContextSummary!
	bb := []swarm.BlackboardEntry{
		{
			SwarmID:   snap.SwarmID,
			Seq:       1,
			ID:        "bb-runtime-1",
			Kind:      swarm.BlackboardKindHazard,
			Domain:    "server",
			Files:     []string{"internal/server/handler.go"},
			Title:     "Runtime contention",
			Body:      "Discovered mid-run",
			Author:    "w1",
			CreatedAt: baseT.Add(30 * time.Second),
		},
	}
	writeReplayTestFlatSwarm(t, swarmsDir, snap.SwarmID, snap, nil, bb)

	var mu sync.Mutex
	capturedPrompts := make([]string, 0)
	tr := &telMockDecisionTransport{
		fn: func(ctx context.Context, req decisions.CreateDecisionRequest) (decisions.CreateDecisionResponse, error) {
			mu.Lock()
			capturedPrompts = append(capturedPrompts, fmtInputText(req.Input))
			mu.Unlock()
			return defaultTestDecisionResponse(req), nil
		},
	}
	cfg := decisions.DefaultConfig(t.TempDir())
	cfg.Mode = decisions.ModeShadow
	cfg.Transport = tr
	cfg.MaxQPS = -1
	runner, err := decisions.NewShadowRunner(cfg)
	if err != nil {
		t.Fatalf("NewShadowRunner: %v", err)
	}
	defer func() { _ = runner.Close() }()

	_, err = ReplayHistoricalSwarms(context.Background(), swarmsDir, runner, ReplayOptions{
		Experiments: []string{decisions.HookCostRouter},
		Limit:       5,
	})
	if err != nil {
		t.Fatalf("ReplayHistoricalSwarms: %v", err)
	}

	joined, err := runner.Store().ListJoinedEvaluations(context.Background(), decisions.ScorecardFilter{Hook: decisions.HookCostRouter})
	if err != nil {
		t.Fatalf("ListJoinedEvaluations: %v", err)
	}
	var targetEval *decisions.JoinedEvaluation
	for i := range joined {
		if joined[i].Observation.TaskName == "t_target" {
			targetEval = &joined[i]
			break
		}
	}
	if targetEval == nil || targetEval.Outcome == nil {
		t.Fatalf("missing joined cost_router evaluation for t_target: %+v", joined)
	}
	// Baseline inferred from InitialModel ("flash-next" -> standard), NOT escalated ModelEnum ("pro-max" -> critical).
	if targetEval.Outcome.BaselineLabel != swarm.CostTierStandard {
		t.Fatalf("expected BaselineLabel=%q from InitialModel, got %q", swarm.CostTierStandard, targetEval.Outcome.BaselineLabel)
	}
	// Ground-truth ActualLabel still reflects failure/escalation/runtime overlap -> complex.
	if targetEval.Outcome.ActualLabel != swarm.CostTierComplex {
		t.Fatalf("expected ActualLabel=%q from ground truth, got %q", swarm.CostTierComplex, targetEval.Outcome.ActualLabel)
	}

	mu.Lock()
	prompts := slices.Clone(capturedPrompts)
	mu.Unlock()
	for _, p := range prompts {
		for _, forbidden := range []string{"gen=3", "gen=", "status=rejected", "status=", "post-claim-agent-leak", "bb_overlaps=1", "deps=2"} {
			if strings.Contains(p, forbidden) {
				t.Fatalf("cost_router prompt leaked post-decision token %q:\n%s", forbidden, p)
			}
		}
	}
	if !slices.ContainsFunc(prompts, func(p string) bool {
		return strings.Contains(p, "task_name: t_target") && strings.Contains(p, "deps=1 bb_overlaps=0")
	}) {
		t.Fatalf("expected t_target cost_router prompt with deps=1 bb_overlaps=0, got %v", prompts)
	}
}

func TestJevReplay_PlanLintWakeRouterAndDAGReflexStripHindsight(t *testing.T) {
	swarmsDir := t.TempDir()
	baseT := time.Date(2026, 12, 14, 14, 0, 0, 0, time.UTC)

	snap := &swarm.SwarmSnapshot{
		SwarmID:           "swm-multi-leak",
		Title:             "Multi-Hook Hindsight Check",
		GoalPurpose:       "Verify plan_lint, wake_router, and dag_reflex strip post-decision fields",
		Status:            swarm.SwarmStatusCancelled,
		CoordinatorConvID: "coord-multi",
		CreatedAt:         baseT,
		TaskOrder:         []string{"t1", "t2", "t2_a", "t2_b", "t3_followup"},
		Members: map[string]*swarm.MemberRecord{
			"coordinator": {Name: "coordinator", Role: swarm.RoleCoordinator},
			"w1": {
				Name:         "w1",
				Role:         swarm.RoleWorker,
				InitialModel: "flash-next",
				ModelLabel:   "pro-max",
			},
		},
		Tasks: map[string]*swarm.TaskRecord{
			"t1": {
				Name: "t1", Purpose: "Initial task 1", AcceptanceCriteria: "ok",
				Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1,
				OwnedPaths: []string{"pkg/t1.go"}, RequiredWitnesses: []string{"v1"},
				CreatedAt: baseT,
			},
			"t2": {
				Name: "t2", Purpose: "Initial task 2 split later", AcceptanceCriteria: "ok",
				Status: swarm.TaskStatusSuperseded, Assignee: "w1", Generation: 1,
				SupersededBy: []string{"t2_a", "t2_b"}, RequiredWitnesses: []string{"v1"},
				CreatedAt: baseT,
			},
			"t2_a": {
				Name: "t2_a", Purpose: "Split child A", AcceptanceCriteria: "",
				Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1,
				SupersededFrom: "t2", CreatedAt: baseT.Add(20 * time.Second),
			},
			"t2_b": {
				Name: "t2_b", Purpose: "Split child B", AcceptanceCriteria: "",
				Status: swarm.TaskStatusAccepted, Assignee: "w1", Generation: 1,
				SupersededFrom: "t2", CreatedAt: baseT.Add(20 * time.Second),
			},
			"t3_followup": {
				Name: "t3_followup", Purpose: "Mid-flight follow-up", AcceptanceCriteria: "",
				Status: swarm.TaskStatusRejected, Assignee: "w1", Generation: 1,
				PendingDeps: []swarm.PendingTaskDep{{TaskName: "t1"}},
				CreatedAt:   baseT.Add(30 * time.Second),
			},
		},
	}
	board := []swarm.BoardEntry{
		{Seq: 1, Kind: swarm.BoardKindCommitment, Action: "tasks_batch_created", Author: swarm.RoleCoordinator, Meta: map[string]string{"count": "2"}, Timestamp: baseT},
		{Seq: 2, Kind: swarm.BoardKindCommitment, Action: "task_claimed", Author: swarm.RoleCoordinator, TaskName: "t1", Timestamp: baseT.Add(time.Second)},
		{Seq: 3, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t1", Text: "t1 report 1", Timestamp: baseT.Add(2 * time.Second)},
		{Seq: 4, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t2", Text: "t2 report 2", Timestamp: baseT.Add(3 * time.Second)},
		{Seq: 5, Kind: swarm.BoardKindCommitment, Action: "work_reported", Author: "w1", TaskName: "t2_a", Text: "t2_a report 3", Timestamp: baseT.Add(4 * time.Second)},
		{Seq: 6, Kind: swarm.BoardKindCommitment, Action: "task_split", Author: swarm.RoleCoordinator, TaskName: "t2", Meta: map[string]string{"superseded_by": "t2_a,t2_b"}, Timestamp: baseT.Add(5 * time.Second)},
		{Seq: 7, Kind: swarm.BoardKindCommitment, Action: "task_created", Author: swarm.RoleCoordinator, TaskName: "t3_followup", Timestamp: baseT.Add(30 * time.Second)},
	}
	bb := []swarm.BlackboardEntry{
		{
			SwarmID: snap.SwarmID, Seq: 1, ID: "bb-runtime-t1",
			Kind: swarm.BlackboardKindHazard, Files: []string{"pkg/t1.go"},
			Title: "Runtime overlap", Author: "w1", CreatedAt: baseT.Add(10 * time.Second),
		},
	}
	writeReplayTestFlatSwarm(t, swarmsDir, snap.SwarmID, snap, board, bb)

	loaded, _, err := scanPersistedSwarmsForReplay(context.Background(), swarmsDir)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("scanPersistedSwarmsForReplay: len=%d err=%v", len(loaded), err)
	}

	allCases := extractSwarmReplayCases(loaded[0], map[string]bool{
		decisions.HookPlanLint:   true,
		decisions.HookWakeRouter: true,
		decisions.HookDAGReflex:  true,
	})

	var planCases, wakeCases, reflexCases []replayCase
	for _, c := range allCases {
		switch c.Hook {
		case decisions.HookPlanLint:
			planCases = append(planCases, c)
		case decisions.HookWakeRouter:
			wakeCases = append(wakeCases, c)
		case decisions.HookDAGReflex:
			reflexCases = append(reflexCases, c)
		}
	}

	// 1) plan_lint: no final_nodes, node_count=2, no runtime overlap or mid-flight missing-criteria warnings, ground truth actual=false.
	if len(planCases) != 1 {
		t.Fatalf("expected 1 plan_lint case, got %d", len(planCases))
	}
	plPrompt := planCases[0].Spec.Request.Input[0].Text.Text
	if strings.Contains(plPrompt, "final_nodes=") {
		t.Fatalf("plan_lint prompt leaked final_nodes:\n%s", plPrompt)
	}
	if !strings.Contains(plPrompt, "node_count: 2") {
		t.Fatalf("plan_lint expected initial node_count: 2, got:\n%s", plPrompt)
	}
	if strings.Contains(plPrompt, "missing acceptance_criteria") || strings.Contains(plPrompt, "overlap blackboard") {
		t.Fatalf("plan_lint leaked mid-flight task/runtime-blackboard warnings:\n%s", plPrompt)
	}
	if planCases[0].BaselineLabel != "true" || planCases[0].ActualLabel != "false" {
		t.Fatalf("plan_lint expected baseline=true actual=false, got baseline=%s actual=%s", planCases[0].BaselineLabel, planCases[0].ActualLabel)
	}

	// 2) wake_router: no terminal status=<swarm.Status>, causal lookback only for sibling_burst.
	if len(wakeCases) == 0 {
		t.Fatalf("expected wake_router cases")
	}
	var sawFirstReport, sawThirdReport bool
	for _, wc := range wakeCases {
		wp := wc.Spec.Request.Input[0].Text.Text
		if strings.Contains(wp, "status=cancelled") || strings.Contains(wp, "status=completed") {
			t.Fatalf("wake_router prompt leaked terminal swarm status:\n%s", wp)
		}
		if wc.NodeID == "seq-3" {
			sawFirstReport = true
			if !strings.Contains(wp, "sibling_burst: 0") || wc.BaselineLabel != "normal" {
				t.Fatalf("wake_router seq-3 leaked future burst (baseline=%s):\n%s", wc.BaselineLabel, wp)
			}
		}
		if wc.NodeID == "seq-5" {
			sawThirdReport = true
			if !strings.Contains(wp, "sibling_burst: 2") || wc.BaselineLabel != "fan_in" {
				t.Fatalf("wake_router seq-5 expected causal sibling_burst=2 and baseline=fan_in (got %s):\n%s", wc.BaselineLabel, wp)
			}
		}
	}
	if !sawFirstReport || !sawThirdReport {
		t.Fatalf("expected seq-3 (%v) and seq-5 (%v) wake_router cases", sawFirstReport, sawThirdReport)
	}

	// 3) dag_reflex: no task_progress trigger, no future split/followup tasks in siblings/downstream/total_nodes.
	if len(reflexCases) == 0 {
		t.Fatalf("expected dag_reflex cases")
	}
	var sawT1, sawT2 bool
	for _, dc := range reflexCases {
		dp := dc.Spec.Request.Input[0].Text.Text
		if strings.Contains(dp, "trigger: task_progress") {
			t.Fatalf("dag_reflex leaked synthetic trigger task_progress:\n%s", dp)
		}
		if strings.Contains(dp, "pro-max") {
			t.Fatalf("dag_reflex leaked post-escalation ModelLabel pro-max:\n%s", dp)
		}
		if dc.TaskName == "t1" {
			sawT1 = true
			if dc.ActualLabel != "add_followup" {
				t.Fatalf("t1 expected ActualLabel=add_followup, got %q", dc.ActualLabel)
			}
			if strings.Contains(dp, "t3_followup") || strings.Contains(dp, "t2_a") || strings.Contains(dp, "t2_b") {
				t.Fatalf("dag_reflex t1 leaked future tasks in siblings:\n%s", dp)
			}
			if !strings.Contains(dp, "downstream_dependents: 0") {
				t.Fatalf("dag_reflex t1 leaked future follow-up into downstream_dependents:\n%s", dp)
			}
			if !strings.Contains(dp, "total=2") {
				t.Fatalf("dag_reflex t1 expected causal initial total=2:\n%s", dp)
			}
		}
		if dc.TaskName == "t2" {
			sawT2 = true
			if dc.ActualLabel != "split_task" {
				t.Fatalf("t2 expected ActualLabel=split_task, got %q", dc.ActualLabel)
			}
			if strings.Contains(dp, "t2_a") || strings.Contains(dp, "t2_b") {
				t.Fatalf("dag_reflex t2 leaked split children into siblings:\n%s", dp)
			}
		}
	}
	if !sawT1 || !sawT2 {
		t.Fatalf("expected t1 (%v) and t2 (%v) dag_reflex cases", sawT1, sawT2)
	}
}

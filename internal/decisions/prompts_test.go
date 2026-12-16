package decisions

import (
	"fmt"
	"strings"
	"testing"
)

func TestAll7PromptBuilders_ContrastiveCriteriaAndValidTextproto(t *testing.T) {
	if len(AllHooks) != 8 {
		t.Fatalf("expected 8 canonical hooks in AllHooks, got %d (%v)", len(AllHooks), AllHooks)
	}

	secretBlob := strings.Join([]string{
		"Authorization: Bearer super_secret_bearer_token_123456",
		"api_key=AIzaSyDummyKeyValue1234567890abcdef",
		"exec=nexexec1.signed_payload_abc123",
		"password=\"hunter2_secret\"",
		"-----BEGIN RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAtest\n-----END RSA PRIVATE KEY-----",
	}, "\n")

	specs := []PromptSpec{
		BuildDAGReflexPrompt(DAGReflexInput{
			RunID:                "run-1",
			NodeID:               "n1",
			NodeName:             "Build",
			Agent:                "nexum-worker",
			Model:                "flash-next",
			Attempt:              1,
			MaxRetries:           2,
			OnFailure:            "continue",
			DownstreamCount:      2,
			ActiveNodes:          1,
			TotalNodes:           4,
			DAGDepth:             0,
			KahnDepth:            3,
			GraphDifficultyPrior: 1,
			ErrorMessage:         "context deadline exceeded " + secretBlob,
			PartialOutput:        strings.Repeat("log line ", 300),
		}),
		BuildPlanLintPrompt(PlanLintInput{
			PipelineName:       "deploy-check",
			Description:        "Check plan " + secretBlob,
			CoordinatorEnabled: true,
			PermissionPolicy:   "bounded_research",
			NodeCount:          4,
			GateCount:          1,
			Warnings:           "node n2 has high timeout",
			Summary:            strings.Repeat("node step ", 300),
		}),
		BuildCostRouterPrompt(CostRouterInput{
			TaskName:           "t1_decisions",
			Purpose:            "Implement decisions core " + secretBlob,
			AcceptanceCriteria: "go test -race passes",
			OwnedPaths:         []string{"internal/decisions"},
			ReadOnly:           false,
			Agent:              "nexum-worker",
			CurrentTier:        "standard",
			ContextSummary:     strings.Repeat("ctx ", 300),
		}),
		BuildDissentTriagePrompt(DissentTriageInput{
			SwarmID:             "swm-1",
			TaskName:            "t1",
			Generation:          1,
			DissentPolicy:       "block_fast",
			Witness:             "v1_flash",
			Worker:              "w1",
			ReviewSeverity:      "blocking",
			Assessment:          "Defect at scorecard.go " + secretBlob,
			ChallengeAssessment: "Verified against test fixture",
			ReportSummary:       "Submitted report",
		}),
		BuildBranchPrunePrompt(BranchPruneInput{
			ParentSwarmID:      "swm-parent",
			ChildSwarmID:       "swm-child-2",
			Depth:              1,
			ElapsedSeconds:     95,
			TokensSpent:        14000,
			TasksDone:          1,
			TasksTotal:         4,
			SiblingWinnerFound: true,
			Hypothesis:         "Hypothesis B " + secretBlob,
			LatestSummary:      "Falsified by unit benchmark",
		}),
		BuildTaskStartRouterPrompt(TaskStartRouterInput{
			SwarmID:              "swm-taper-1",
			TaskName:             "t1_loc_decisions_taper",
			Purpose:              "Route start profile " + secretBlob,
			AcceptanceCriteria:   "go test -race passes",
			Role:                 "worker",
			DefaultModel:         "pro-max",
			ExperimentCategory:   CategoryThinkingEffort,
			CheckpointGroup:      "alpha",
			CostTier:             "complex",
			OwnedPaths:           []string{"internal/decisions/sync_eval.go"},
			GraphDifficultyPrior: 1,
			Generation:           1,
			BudgetRemainingPct:   82.5,
			UpstreamContext:      strings.Repeat("ctx ", 300),
		}),
		BuildModelTaperPrompt(ModelTaperInput{
			SwarmID:            "swm-taper-1",
			TaskName:           "t1_loc_decisions_taper",
			Purpose:            "Evaluate mid-task taper " + secretBlob,
			AcceptanceCriteria: "go test -race passes",
			CurrentModel:       "pro-max",
			CurrentModelLabel:  "Gemini Pro Max",
			ExperimentCategory: CategoryThinkingEffort,
			CheckpointGroup:    "alpha",
			Strategy:           "thinking_only",
			PhaseSummary:       strings.Repeat("step summary ", 200),
			RecentTools:        []string{"edit_file", "run_command"},
			StepCount:          14,
			ModelCalls:         6,
			EditCount:          3,
			TestRunCount:       2,
			ThinkingTokens:     4200,
			TotalTokens:        18500,
			CanTaperThinking:   true,
			CanEscalate:        false,
		}),
		BuildContextCompactPrompt(ContextCompactInput{
			SwarmID:             "swm-compact-1",
			TaskName:            "t2_compact",
			MemberName:          "w1",
			Role:                "worker",
			CurrentModel:        "MODEL_SYNTH_ALPHA_HIGH",
			CurrentModelLabel:   "Synth Alpha High",
			MeteringClass:       MeteringClassWTU,
			TriggerPoint:        "mid_task",
			Purpose:             "Evaluate compaction timing " + secretBlob,
			AcceptanceCriteria:  "go test -race passes",
			PhaseSummary:        strings.Repeat("phase detail ", 120),
			RecentTools:         []string{"read_file", "run_command"},
			ModelRank:           4,
			LastCallCtxTokens:   180000,
			CumulativeInTokens:  40000,
			CumulativeCacheRead: 1600000,
			ModelCalls:          14,
			StepCount:           36,
			StepsSinceCheckpt:   36,
			CacheHitRatioPct:    91.2,
			IdleSeconds:         420,
			CacheCold:           true,
		}),
	}

	if len(specs) != len(AllHooks) {
		t.Fatalf("expected %d specs, got %d", len(AllHooks), len(specs))
	}

	seenHooks := make(map[string]bool, len(AllHooks))
	for i, spec := range specs {
		wantHook := AllHooks[i]
		if spec.Hook != wantHook {
			t.Fatalf("spec %d hook=%q want %q", i, spec.Hook, wantHook)
		}
		seenHooks[spec.Hook] = true

		if spec.PrimaryQuestionID == "" {
			t.Fatalf("hook %q missing PrimaryQuestionID", spec.Hook)
		}
		if _, ok := spec.Request.Questions[spec.PrimaryQuestionID]; !ok {
			t.Fatalf("hook %q missing primary question %q", spec.Hook, spec.PrimaryQuestionID)
		}
		if len(spec.Request.Input) != 1 || spec.Request.Input[0].Text == nil {
			t.Fatalf("hook %q missing text input", spec.Hook)
		}
		inputText := spec.Request.Input[0].Text.Text
		if len(inputText) > DefaultCompactInputBytes {
			t.Fatalf("hook %q input length %d exceeds compact bound %d", spec.Hook, len(inputText), DefaultCompactInputBytes)
		}
		for _, leaked := range []string{"super_secret_bearer_token", "AIzaSyDummy", "signed_payload_abc123", "hunter2_secret", "MIIEowIBAAKCAQEAtest"} {
			if strings.Contains(inputText, leaked) {
				t.Fatalf("hook %q leaked secret %q in redacted input:\n%s", spec.Hook, leaked, inputText)
			}
		}

		var hasNoul, hasChoice, hasScore bool
		for qid, q := range spec.Request.Questions {
			switch q.Type() {
			case QuestionTypeNoul:
				hasNoul = true
				if q.Noul.Criteria == nil || strings.TrimSpace(q.Noul.Criteria.TrueDescription) == "" || strings.TrimSpace(q.Noul.Criteria.FalseDescription) == "" {
					t.Fatalf("hook %q noul question %q missing contrastive true/false criteria", spec.Hook, qid)
				}
			case QuestionTypeChoice:
				hasChoice = true
				if len(q.Choice.Criteria) < 2 || len(q.Choice.Criteria) >= 64 {
					t.Fatalf("hook %q choice question %q invalid option count %d", spec.Hook, qid, len(q.Choice.Criteria))
				}
				for optID, desc := range q.Choice.Criteria {
					if strings.TrimSpace(desc) == "" {
						t.Fatalf("hook %q choice %q option %q has empty description", spec.Hook, qid, optID)
					}
				}
			case QuestionTypeScore:
				hasScore = true
				if len(q.Score.Criteria) < 2 {
					t.Fatalf("hook %q score question %q requires >=2 levels", spec.Hook, qid)
				}
			default:
				t.Fatalf("hook %q question %q has unknown type", spec.Hook, qid)
			}
		}
		if !hasNoul || !hasChoice || !hasScore {
			t.Fatalf("hook %q must cover noul/choice/score (%v/%v/%v)", spec.Hook, hasNoul, hasChoice, hasScore)
		}

		if _, err := MarshalCreateDecisionTextproto(spec.Request); err != nil {
			t.Fatalf("hook %q MarshalCreateDecisionTextproto failed: %v", spec.Hook, err)
		}
	}
	if len(seenHooks) != len(AllHooks) {
		t.Fatalf("expected all %d distinct hooks, got %d", len(AllHooks), len(seenHooks))
	}
}

func TestSanitizeChoiceCriteria_LargeAndWeirdOptionSets(t *testing.T) {
	criteria := make(map[string]string, 72)
	order := make([]string, 0, 72)
	weirdID := "weird 🚀 " + strings.Repeat("z", 140)
	criteria[weirdID] = "Tests 128-char ASCII truncation"
	order = append(order, weirdID)
	for i := 0; i < 71; i++ {
		id := fmt.Sprintf("opt_%02d", i)
		criteria[id] = fmt.Sprintf("Desc %d", i)
		order = append(order, id)
	}

	sanitized, sanOrder, reverse := SanitizeChoiceCriteria(criteria, order)
	if len(sanitized) != MaxChoiceOptions || len(sanOrder) != MaxChoiceOptions {
		t.Fatalf("expected %d sanitized options, got map=%d order=%d", MaxChoiceOptions, len(sanitized), len(sanOrder))
	}
	for _, id := range sanOrder {
		if len(id) < 1 || len(id) > MaxOptionIDLen {
			t.Fatalf("invalid option length %d for %q", len(id), id)
		}
		if _, ok := reverse[id]; !ok {
			t.Fatalf("missing reverse mapping for %q", id)
		}
	}
	if reverse[sanOrder[0]] != weirdID {
		t.Fatalf("expected first sanitized key %q to map back to weirdID, got %q", sanOrder[0], reverse[sanOrder[0]])
	}
}

func TestBuildPlanLintPrompt_OmittedOptionalFieldsAndContrastiveCriteria(t *testing.T) {
	spec := BuildPlanLintPrompt(PlanLintInput{
		PipelineName:       "auth-refactor",
		Description:        "Refactor verifier and add unit tests",
		CoordinatorEnabled: true,
		NodeCount:          3,
		GateCount:          0,
		Summary:            "initial_nodes=3 final_nodes=3 dag_depth=2 max_width=2",
	})
	if spec.Hook != HookPlanLint || spec.PrimaryQuestionID != "plan_sound" {
		t.Fatalf("unexpected header: hook=%q primary=%q", spec.Hook, spec.PrimaryQuestionID)
	}
	inputText := spec.Request.Input[0].Text.Text
	for _, want := range []string{
		"permission_policy: default",
		"gate_count: 0 (optional)",
		"warnings: none",
	} {
		if !strings.Contains(inputText, want) {
			t.Fatalf("expected omitted optional field marker %q in input:\n%s", want, inputText)
		}
	}

	ps := spec.Request.Questions["plan_sound"]
	if ps.Noul == nil || ps.Noul.Criteria == nil || len(ps.Instructions) == 0 || ps.Instructions[0].Text == nil {
		t.Fatalf("plan_sound missing Noul instructions/criteria")
	}
	instrLow := strings.ToLower(ps.Instructions[0].Text.Text)
	trueLow := strings.ToLower(ps.Noul.Criteria.TrueDescription)
	falseLow := strings.ToLower(ps.Noul.Criteria.FalseDescription)
	if !strings.Contains(instrLow, "omitted optional fields") || !strings.Contains(instrLow, "must not be treated as defects") {
		t.Fatalf("plan_sound instruction must guard omitted optional fields: %q", ps.Instructions[0].Text.Text)
	}
	if !strings.Contains(trueLow, "omitted") || !strings.Contains(trueLow, "gate_count=0") {
		t.Fatalf("plan_sound TrueDescription must explicitly allow omitted optional fields and gate_count=0: %q", ps.Noul.Criteria.TrueDescription)
	}
	if !strings.Contains(falseLow, "explicitly evidence") || !strings.Contains(falseLow, "not false merely because optional fields are omitted") {
		t.Fatalf("plan_sound FalseDescription must require explicitly evidenced defects and reject omitted-field collapse: %q", ps.Noul.Criteria.FalseDescription)
	}

	cat := spec.Request.Questions["issue_category"]
	if cat.Choice == nil || !strings.Contains(strings.ToLower(cat.Choice.Criteria["none"]), "not defects") {
		t.Fatalf("issue_category 'none' must state omitted optional fields are not defects: %+v", cat.Choice)
	}

	withWarnings := BuildPlanLintPrompt(PlanLintInput{
		PipelineName:     "cyclic-plan",
		Description:      "Broken DAG",
		PermissionPolicy: "bounded_research",
		NodeCount:        2,
		GateCount:        1,
		Warnings:         "cycle detected in task dependency graph",
	})
	warnText := withWarnings.Request.Input[0].Text.Text
	if !strings.Contains(warnText, "gate_count: 1\n") || !strings.Contains(warnText, "warnings: cycle detected") {
		t.Fatalf("explicit gate_count and warnings should be preserved verbatim:\n%s", warnText)
	}
}

func TestBuildDAGReflexPrompt_KahnDepthAndGraphDifficultyPrior(t *testing.T) {
	spec := BuildDAGReflexPrompt(DAGReflexInput{
		RunID:                "swm-kahn",
		NodeID:               "t2",
		NodeName:             "t2",
		TriggerEvent:         "witness_dissent",
		ActiveNodes:          1,
		TotalNodes:           4,
		DAGDepth:             0,
		KahnDepth:            4,
		GraphDifficultyPrior: 2,
	})
	txt := spec.Request.Input[0].Text.Text
	if !strings.Contains(txt, "topology: active=1 total=4 depth=0 kahn_depth=4") {
		t.Fatalf("expected kahn_depth=4 in topology line, got:\n%s", txt)
	}
	if !strings.Contains(txt, "ddp_prior: +2") {
		t.Fatalf("expected ddp_prior: +2 in prompt, got:\n%s", txt)
	}
	if _, err := MarshalCreateDecisionTextproto(spec.Request); err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto failed: %v", err)
	}

	negSpec := BuildDAGReflexPrompt(DAGReflexInput{
		RunID:                "swm-neg",
		NodeID:               "t1",
		ActiveNodes:          1,
		TotalNodes:           2,
		DAGDepth:             1,
		KahnDepth:            0,
		GraphDifficultyPrior: -1,
	})
	negTxt := negSpec.Request.Input[0].Text.Text
	if strings.Contains(negTxt, "kahn_depth=") {
		t.Fatalf("expected zero KahnDepth omitted from topology line, got:\n%s", negTxt)
	}
	if !strings.Contains(negTxt, "ddp_prior: -1") {
		t.Fatalf("expected ddp_prior: -1 in prompt, got:\n%s", negTxt)
	}

	zeroSpec := BuildDAGReflexPrompt(DAGReflexInput{RunID: "swm-zero", NodeID: "t0", KahnDepth: 2})
	zeroTxt := zeroSpec.Request.Input[0].Text.Text
	if !strings.Contains(zeroTxt, "topology: active=0 total=0 depth=0 kahn_depth=2") {
		t.Fatalf("expected topology line when only KahnDepth>0, got:\n%s", zeroTxt)
	}
	if !strings.Contains(zeroTxt, "ddp_prior: +0") {
		t.Fatalf("expected ddp_prior: +0 in prompt, got:\n%s", zeroTxt)
	}
}

func TestBuildModelTaperPrompt_CacheBustAndEscalationGuidance(t *testing.T) {
	spec := BuildModelTaperPrompt(ModelTaperInput{
		SwarmID:              "swm-v2",
		TaskName:             "t_cache",
		Purpose:              "Fix subtle race condition",
		AcceptanceCriteria:   "go test -race passes",
		CurrentModel:         "MODEL_SYNTH_ALPHA_XHIGH",
		CurrentModelLabel:    "Gemini Alpha (XHigh)",
		ExperimentCategory:   CategoryThinkingEffort,
		CheckpointGroup:      "alpha",
		Strategy:             "thinking_only",
		PhaseSummary:         "reads=4 edits=2 cmds=3",
		RecentErrors:         "WARNING: DATA RACE in controller.go",
		CacheBustWarning:     "WARM KV-CACHE BUST: ctx=120000 est_bust=$0.0540 vs est_savings=$0.0050",
		ThinkingTokens:       300,
		TotalTokens:          900,
		ContextTokens:        120000,
		ModelCalls:           5,
		StepCount:            12,
		ErrorCount:           2,
		RecentErrorCount:     2,
		CanTaperThinking:     true,
		CanEscalate:          true,
		CanCrossTierEscalate: true,
	})
	txt := spec.Request.Input[0].Text.Text
	if len(txt) > DefaultCompactInputBytes {
		t.Fatalf("prompt length %d exceeds DefaultCompactInputBytes %d", len(txt), DefaultCompactInputBytes)
	}
	for _, want := range []string{
		"can_escalate: true",
		"cross_tier_escalate=true",
		"tokens: thinking=300 total=900",
		"ctx_tokens: 120000",
		"cache_bust_warning: WARM KV-CACHE BUST",
		"recent_errors: count=2; WARNING: DATA RACE",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("missing %q in ModelTaperPrompt:\n%s", want, txt)
		}
	}
	escDesc := spec.Request.Questions["taper_action"].Choice.Criteria["escalate"]
	if !strings.Contains(escDesc, "low->medium->high->xhigh") || !strings.Contains(escDesc, "cross-tier") {
		t.Fatalf("expected bidirectional upward-climb guidance in escalate criteria, got %q", escDesc)
	}
	if _, err := MarshalCreateDecisionTextproto(spec.Request); err != nil {
		t.Fatalf("MarshalCreateDecisionTextproto failed: %v", err)
	}

	coldSpec := BuildModelTaperPrompt(ModelTaperInput{
		SwarmID:       "swm-v2",
		TaskName:      "t_cold",
		ContextTokens: 80000,
		CacheCold:     true,
		CanEscalate:   false,
	})
	coldTxt := coldSpec.Request.Input[0].Text.Text
	if !strings.Contains(coldTxt, "ctx_tokens: 80000 (cache_cold)") || !strings.Contains(coldTxt, "can_escalate: false") {
		t.Fatalf("expected cold ctx_tokens and can_escalate=false, got:\n%s", coldTxt)
	}
}

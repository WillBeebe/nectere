package decisions

import (
	"fmt"
	"strings"
	"testing"
)

func TestAll9PromptBuilders_ContrastiveCriteriaAndValidTextproto(t *testing.T) {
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
		BuildAskQuestionPrompt(AskQuestionInput{
			PipelineName:       "p1",
			PipelineGoal:       "Fix bug",
			NodeID:             "n2",
			NodeName:           "Investigate",
			NodeGoal:           "Resolve ambiguity",
			AcceptanceCriteria: "Tests green",
			QuestionPrompt:     "Which option should proceed? " + secretBlob,
			Options: []AskQuestionOption{
				{ID: "opt_a", Label: "Option A", Description: "Use fast path"},
				{ID: "opt_b", Label: "Option B", Description: "Use safe path"},
			},
		}),
		BuildGoalGatePrompt(GoalGateInput{
			PipelineName:       "p1",
			PipelineGoal:       "Ship package",
			NodeID:             "n1",
			NodeName:           "Worker",
			Turn:               1,
			MaxTurns:           5,
			NodeGoal:           "Complete implementation",
			AcceptanceCriteria: "100% pass",
			AgentOutput:        "Done! " + secretBlob + "\n" + strings.Repeat("detail ", 400),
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
		BuildWakeRouterPrompt(WakeRouterInput{
			SwarmID:       "swm-1",
			MemberName:    "w1",
			HasCommitment: true,
			PendingSeq:    12,
			SiblingCount:  3,
			Reason:        "blocking dissent rework " + secretBlob,
			ActionPrompt:  "Re-claim gen 2",
			Context:       "urgent handoff",
		}),
		BuildPermTriagePrompt(PermTriageInput{
			Policy:                "bounded_research",
			NodeID:                "n1",
			ConversationID:        "conv-1",
			ToolName:              "run_command",
			Command:               "go test -race ./internal/decisions",
			ActionSummary:         "Run unit tests " + secretBlob,
			PermissionSpecSummary: "read+test",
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

func TestBuildAskQuestionPrompt_SanitizesLargeAndWeirdOptionSets(t *testing.T) {
	opts := make([]AskQuestionOption, 0, 72)
	opts = append(opts, AskQuestionOption{
		ID:          "weird 🚀 " + strings.Repeat("z", 140),
		Label:       "Weird long option",
		Description: "Tests 128-char ASCII truncation",
	})
	for i := 0; i < 71; i++ {
		opts = append(opts, AskQuestionOption{
			ID:          fmt.Sprintf("opt_%02d", i),
			Label:       fmt.Sprintf("Option %d", i),
			Description: fmt.Sprintf("Desc %d", i),
		})
	}

	spec := BuildAskQuestionPrompt(AskQuestionInput{
		PipelineName:   "test",
		NodeID:         "n1",
		QuestionPrompt: "Pick one of 72 options",
		Options:        opts,
	})
	q := spec.Request.Questions[spec.PrimaryQuestionID]
	if q.Choice == nil {
		t.Fatalf("expected choice question")
	}
	if len(q.Choice.Criteria) >= 64 {
		t.Fatalf("expected <64 options, got %d", len(q.Choice.Criteria))
	}
	for id := range q.Choice.Criteria {
		if len(id) < 1 || len(id) > MaxOptionIDLen {
			t.Fatalf("invalid option length %d for %q", len(id), id)
		}
	}

	// Fallback when <2 options provided.
	fb := BuildAskQuestionPrompt(AskQuestionInput{
		PipelineName:   "test",
		NodeID:         "n1",
		QuestionPrompt: "Open ended question?",
	})
	fbQ := fb.Request.Questions[fb.PrimaryQuestionID]
	if fbQ.Choice == nil || len(fbQ.Choice.Criteria) < 2 {
		t.Fatalf("expected >=2 fallback options for open-ended question")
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

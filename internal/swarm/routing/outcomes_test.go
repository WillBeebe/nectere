package routing_test

import (
	"math"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/routing"
)

func TestCorrelateStartOutcome(t *testing.T) {
	cases := []struct {
		name string
		in   routing.StartOutcomeInput
		want routing.DecisionOutcome
	}{
		{
			name: "unapplied shadow or control prediction never self-credits StartProfile",
			in: routing.StartOutcomeInput{
				DecisionID: "dec-unacted", StartProfile: routing.ProfileFastStandard,
				BaselineProfile: routing.ProfileFrontierHeavy, Outcome: "accept",
				Generation: 1, StartSwitched: false, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "dec-unacted", BaselineLabel: routing.ProfileFrontierHeavy,
				ActualLabel: routing.ProfileFrontierHeavy, Success: true,
				Notes: "outcome=accept gen=1 switches=0 start_switched=false",
			},
		},
		{
			name: "applied start switch preserves lite_mechanical without mid-task switches",
			in: routing.StartOutcomeInput{
				DecisionID: "dec-start-sw", StartProfile: routing.ProfileLiteMechanical,
				BaselineProfile: routing.ProfileFastStandard, Outcome: "accept",
				Generation: 1, StartSwitched: true, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "dec-start-sw", BaselineLabel: routing.ProfileFastStandard,
				ActualLabel: routing.ProfileLiteMechanical, Success: true,
				Notes: "outcome=accept gen=1 switches=0 start_switched=true",
			},
		},
		{
			name: "clean gen-1 accept with mid-task taper labels fast_standard",
			in: routing.StartOutcomeInput{
				DecisionID: "dec-mid", StartProfile: routing.ProfileFrontierHeavy,
				BaselineProfile: routing.ProfileFrontierHeavy, Outcome: "accept",
				Generation: 1, MidSwitchCount: 1, StartSwitched: false, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "dec-mid", BaselineLabel: routing.ProfileFrontierHeavy,
				ActualLabel: routing.ProfileFastStandard, Success: true,
				Notes: "outcome=accept gen=1 switches=1 start_switched=false",
			},
		},
		{
			name: "escalation or rework labels frontier_heavy and fails",
			in: routing.StartOutcomeInput{
				DecisionID: "dec-esc", StartProfile: routing.ProfileFastStandard,
				BaselineProfile: routing.ProfileFrontierHeavy, Outcome: "accept",
				Generation: 2, EscalationCount: 1, StartSwitched: true, Accepted: true, Gen1Accepted: false,
			},
			want: routing.DecisionOutcome{
				DecisionID: "dec-esc", BaselineLabel: routing.ProfileFrontierHeavy,
				ActualLabel: routing.ProfileFrontierHeavy, Success: false,
				Notes: "outcome=accept gen=2 switches=0 start_switched=true",
			},
		},
		{
			name: "non-work terminal clears ActualLabel and fails",
			in: routing.StartOutcomeInput{
				DecisionID: "dec-cancel", StartProfile: routing.ProfileFastStandard,
				BaselineProfile: "", Outcome: "cancel",
				Generation: 1, IsNonWorkTerminal: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "dec-cancel", BaselineLabel: routing.ProfileReasoningHigh,
				ActualLabel: "", Success: false,
				Notes: "outcome=cancel gen=1 switches=0 start_switched=false",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.CorrelateStartOutcome(tc.in)
			if got != tc.want {
				t.Fatalf("CorrelateStartOutcome() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestCorrelateMidTaperOutcome(t *testing.T) {
	cases := []struct {
		name string
		in   routing.MidTaperOutcomeInput
		want routing.DecisionOutcome
	}{
		{
			name: "keep clean gen-1 accept",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m1", Action: routing.ActionKeep, FromModel: "PRO", ToModel: "PRO",
				Outcome: "accept", Generation: 1, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m1", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionKeep,
				Success: true, Notes: "outcome=accept gen=1 PRO->PRO actuated=false",
			},
		},
		{
			name: "keep rejected becomes escalate failure",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m2", Action: routing.ActionKeep, FromModel: "PRO", ToModel: "PRO",
				Outcome: "reject", Generation: 1, Accepted: false, Gen1Accepted: false,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m2", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionEscalate,
				Success: false, Notes: "outcome=reject gen=1 PRO->PRO actuated=false",
			},
		},
		{
			name: "keep before later actuated step-down and escalation stays unlabeled",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m2b", Action: routing.ActionKeep, FromModel: "HIGH", ToModel: "HIGH",
				Outcome: "accept", Generation: 1, EscalationCount: 1, SubsequentActuatedTaper: true,
				Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m2b", BaselineLabel: routing.ActionKeep, ActualLabel: "",
				Success: false, Notes: "outcome=accept gen=1 HIGH->HIGH actuated=false subsequent_taper=true",
			},
		},
		{
			name: "keep before later actuated step-down with clean gen-1 stays keep",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m2c", Action: routing.ActionKeep, FromModel: "HIGH", ToModel: "HIGH",
				Outcome: "accept", Generation: 1, SubsequentActuatedTaper: true,
				Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m2c", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionKeep,
				Success: true, Notes: "outcome=accept gen=1 HIGH->HIGH actuated=false subsequent_taper=true",
			},
		},
		{
			name: "actuated taper_model clean accept succeeds",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m3", Action: routing.ActionTaperModel, FromModel: "PRO", ToModel: "FLASH",
				Outcome: "accept", Generation: 1, Actuated: true, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m3", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionTaperModel,
				Success: true, Notes: "outcome=accept gen=1 PRO->FLASH actuated=true",
			},
		},
		{
			name: "unacted taper_model clean accept does not self-credit",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m3b", Action: routing.ActionTaperModel, FromModel: "PRO", ToModel: "FLASH",
				Outcome: "accept", Generation: 1, Actuated: false, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m3b", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionKeep,
				Success: true, Notes: "outcome=accept gen=1 PRO->FLASH actuated=false",
			},
		},
		{
			name: "taper_thinking followed by escalation becomes escalate failure",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m4", Action: routing.ActionTaperThinking, FromModel: "HIGH", ToModel: "MED",
				Outcome: "accept", Generation: 1, EscalationCount: 1, Actuated: true, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m4", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionEscalate,
				Success: false, Notes: "outcome=accept gen=1 HIGH->MED actuated=true",
			},
		},
		{
			name: "actuated escalate accepted succeeds",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m5", Action: routing.ActionEscalate, FromModel: "FLASH", ToModel: "PRO",
				Outcome: "accept", Generation: 2, EscalationCount: 1, Actuated: true, Accepted: true, Gen1Accepted: false,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m5", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionEscalate,
				Success: true, Notes: "outcome=accept gen=2 FLASH->PRO actuated=true",
			},
		},
		{
			name: "unacted escalate on clean gen-1 does not self-credit",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m5b", Action: routing.ActionEscalate, FromModel: "FLASH", ToModel: "PRO",
				Outcome: "accept", Generation: 1, Actuated: false, Accepted: true, Gen1Accepted: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m5b", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionKeep,
				Success: true, Notes: "outcome=accept gen=1 FLASH->PRO actuated=false",
			},
		},
		{
			name: "unacted escalate on later failure confirms escalate",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m5c", Action: routing.ActionEscalate, FromModel: "FLASH", ToModel: "PRO",
				Outcome: "accept", Generation: 2, EscalationCount: 1, Actuated: false, Accepted: true, Gen1Accepted: false,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m5c", BaselineLabel: routing.ActionKeep, ActualLabel: routing.ActionEscalate,
				Success: false, Notes: "outcome=accept gen=2 FLASH->PRO actuated=false",
			},
		},
		{
			name: "non-work terminal clears ActualLabel",
			in: routing.MidTaperOutcomeInput{
				DecisionID: "m6", Action: routing.ActionTaperModel, FromModel: "PRO", ToModel: "FLASH",
				Outcome: "skip", Generation: 1, IsNonWorkTerminal: true,
			},
			want: routing.DecisionOutcome{
				DecisionID: "m6", BaselineLabel: routing.ActionKeep, ActualLabel: "",
				Success: false, Notes: "outcome=skip gen=1 PRO->FLASH actuated=false",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := routing.CorrelateMidTaperOutcome(tc.in)
			if got != tc.want {
				t.Fatalf("CorrelateMidTaperOutcome() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestOutcomeStatusAndNonWorkTerminal(t *testing.T) {
	statusCases := map[string]string{
		"accept":     routing.StatusAccepted,
		" ACCEPT ":   routing.StatusAccepted,
		"reject":     routing.StatusRejected,
		"incomplete": routing.StatusIncomplete,
		"skip":       routing.StatusSkipped,
		"supersede":  routing.StatusSuperseded,
		"cancel":     routing.StatusCancelled,
		"custom":     "custom",
	}
	for in, want := range statusCases {
		if got := routing.OutcomeToTrialStatus(in); got != want {
			t.Errorf("OutcomeToTrialStatus(%q) = %q, want %q", in, got, want)
		}
	}
	if routing.IsNonWorkTerminalOutcome("accept") || routing.IsNonWorkTerminalOutcome("reject") || routing.IsNonWorkTerminalOutcome("incomplete") {
		t.Error("accept/reject/incomplete are work outcomes, not non-work terminals")
	}
	if !routing.IsNonWorkTerminalOutcome("skip") || !routing.IsNonWorkTerminalOutcome("cancel") || !routing.IsNonWorkTerminalOutcome("supersede") {
		t.Error("skip/cancel/supersede must be non-work terminals")
	}
}

func TestUsageDeltaAndSegmentCost(t *testing.T) {
	// Rank pricing and per-call floor fallback.
	if got := routing.EstimateSegmentCostUSD(4, 1_000_000, 0, 0, 0, 0, 1); math.Abs(got-10.0) > 1e-9 {
		t.Fatalf("rank 4 input cost = %v, want 10.0", got)
	}
	if got := routing.EstimateSegmentCostUSD(3, 0, 0, 0, 0, 0, 2); math.Abs(got-0.002) > 1e-9 {
		t.Fatalf("rank 3 per-call floor = %v, want 0.002", got)
	}
	if got := routing.EstimateSegmentCostUSD(1, 1_000_000, 1_000_000, 0, 1_000_000, 0, 1); math.Abs(got-0.51) > 1e-9 {
		t.Fatalf("rank 1 cost = %v, want 0.51", got)
	}

	cacheOnly := routing.ComputeUsageDelta(routing.TokenUsage{}, routing.TokenUsage{CacheWriteTokens: 1_000_000}, 3, true)
	if cacheOnly.AggregateOnlyRemote || math.Abs(cacheOnly.CostUSD-3.75) > 1e-9 {
		t.Fatalf("rank 3 cache-write cost = %+v, want 3.75", cacheOnly)
	}

	// Local split tokens produce positive cost and heavy/light call attribution.
	prev := routing.TokenUsage{InputTokens: 4000, OutputTokens: 1200, CacheReadTokens: 800, ThinkingTokens: 500, ModelCalls: 3}
	cur := routing.TokenUsage{InputTokens: 8000, OutputTokens: 2400, CacheReadTokens: 1600, ThinkingTokens: 1000, ModelCalls: 6}
	localDelta := routing.ComputeUsageDelta(prev, cur, 3, false)
	if !localDelta.HasDelta || localDelta.AggregateOnlyRemote {
		t.Fatalf("unexpected local delta flags: %+v", localDelta)
	}
	if localDelta.HeavyCalls != 3 || localDelta.LightCalls != 0 {
		t.Fatalf("expected 3 heavy calls, got heavy=%d light=%d", localDelta.HeavyCalls, localDelta.LightCalls)
	}
	if localDelta.CostUSD <= 0 {
		t.Fatalf("expected positive local cost, got %v", localDelta.CostUSD)
	}

	// Remote aggregate-only tokens keep CostUSD == 0 and flag AggregateOnlyRemote.
	remDelta := routing.ComputeUsageDelta(
		routing.TokenUsage{InputTokens: 10000},
		routing.TokenUsage{InputTokens: 52000},
		2, true,
	)
	if !remDelta.HasDelta || !remDelta.AggregateOnlyRemote {
		t.Fatalf("expected AggregateOnlyRemote delta, got %+v", remDelta)
	}
	if remDelta.Delta.InputTokens != 42000 || remDelta.CostUSD != 0 {
		t.Fatalf("remote aggregate delta = %+v, want input=42000 cost=0", remDelta)
	}

	// Counter decrease clamps monotonically and produces no delta.
	regressed := routing.ComputeUsageDelta(cur, prev, 2, false)
	if regressed.HasDelta || regressed.NextLastAccounted != cur {
		t.Fatalf("regressed usage must produce zero delta and retain prev high-water: %+v", regressed)
	}
}

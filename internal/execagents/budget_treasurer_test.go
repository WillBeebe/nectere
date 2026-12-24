package execagents

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nexum/v3/chargeledger"
)

func int64Ptr(v int64) *int64 { return &v }

func TestBudgetTreasurer_ComputeCreditsThresholdsAndDepletion(t *testing.T) {
	eng := NewBudgetTreasurerEngine()
	cli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-cc"}

	if !slices.Contains(eng.Capabilities(), "compute_credit_accounting") {
		t.Fatalf("expected compute_credit_accounting capability, got %v", eng.Capabilities())
	}

	// 1. Healthy compute credits keep status "ok" with zero credit actions.
	rOK := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-cc",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC:                  "2026-12-23T20:00:00Z",
			Budget:                  TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 10000},
			ComputeCreditsRemaining: int64Ptr(500),
			ComputeCreditsTotal:     1000,
			MinComputeCredit:        100,
			PeerCredits:             map[string]int64{"peer-a": 400, "peer-b": 250},
		}),
	}).Data.(BudgetTreasurerReport)
	if rOK.Status != "ok" || rOK.ComputeCreditsDepleted || rOK.ComputeCreditsRemaining == nil || *rOK.ComputeCreditsRemaining != 500 || rOK.ComputeUtilizationPct != 50.0 || len(rOK.DepletedPeers) != 0 {
		t.Fatalf("unexpected healthy compute credit report: %+v", rOK)
	}

	// 2. Warning threshold (>= 80% compute credit utilization) escalates "ok" -> "warn_80".
	rWarn := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-cc",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC:                  "2026-12-23T20:01:00Z",
			Budget:                  TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 10000},
			ComputeCreditsRemaining: int64Ptr(150),
			ComputeCreditsTotal:     1000,
		}),
	}).Data.(BudgetTreasurerReport)
	if rWarn.Status != "warn_80" || rWarn.ComputeUtilizationPct != 85.0 || !slices.ContainsFunc(rWarn.RecommendedActions, func(a BudgetAction) bool { return a.Kind == "warn_compute_credit" }) {
		t.Fatalf("expected warn_80 + warn_compute_credit, got %+v", rWarn)
	}

	// 3. Critical threshold (>= 95% compute credit utilization) escalates -> "critical_95".
	rCrit := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-cc",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC:                  "2026-12-23T20:02:00Z",
			Budget:                  TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 10000},
			ComputeCreditsRemaining: int64Ptr(40),
			ComputeCreditsTotal:     1000,
		}),
	}).Data.(BudgetTreasurerReport)
	if rCrit.Status != "critical_95" || rCrit.ComputeUtilizationPct != 96.0 || !slices.ContainsFunc(rCrit.RecommendedActions, func(a BudgetAction) bool { return a.Kind == "throttle_remote_compute" }) {
		t.Fatalf("expected critical_95 + throttle_remote_compute, got %+v", rCrit)
	}

	// 4. Depleted local compute credits (< MinComputeCredit or <= 0) escalates -> "exceeded",
	// emits insufficient_compute_credit, and posts hazard advisory when EmitAdvisory=true.
	turnDepleted := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-cc",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC:                  "2026-12-23T20:03:00Z",
			Budget:                  TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 10000},
			ComputeCreditsRemaining: int64Ptr(25),
			ComputeCreditsTotal:     1000,
			MinComputeCredit:        50,
			EmitAdvisory:            true,
		}),
	})
	rDep := turnDepleted.Data.(BudgetTreasurerReport)
	if rDep.Status != "exceeded" || !rDep.ComputeCreditsDepleted || !rDep.AdvisoryPosted {
		t.Fatalf("expected exceeded + ComputeCreditsDepleted + AdvisoryPosted, got %+v", rDep)
	}
	if !slices.ContainsFunc(rDep.RecommendedActions, func(a BudgetAction) bool {
		return a.Kind == "insufficient_compute_credit" && a.Severity == "critical" && a.Target == "swm-cc"
	}) {
		t.Fatalf("expected critical insufficient_compute_credit action, got %+v", rDep.RecommendedActions)
	}
	if !strings.Contains(turnDepleted.Summary, "compute_credits=25") {
		t.Fatalf("expected compute_credits in summary, got %q", turnDepleted.Summary)
	}

	// 5. Never downgrade deadline_exceeded when credits are also depleted.
	rDL := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-cc-dl",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC:                  "2026-12-23T20:05:00Z",
			Budget:                  TreeBudgetSnapshot{DeadlineAtUTC: "2026-12-23T20:04:00Z"},
			ComputeCreditsRemaining: int64Ptr(0),
		}),
	}).Data.(BudgetTreasurerReport)
	if rDL.Status != "deadline_exceeded" || !rDL.DeadlineExceeded || !rDL.ComputeCreditsDepleted {
		t.Fatalf("expected deadline_exceeded preserved alongside ComputeCreditsDepleted, got %+v", rDL)
	}
}

func TestBudgetTreasurer_ChargeLedgerReciprocityAndProviderIntegration(t *testing.T) {
	netID := chargeledger.ChargeDigest("test/net", []byte("n1"))
	resID := chargeledger.ChargeDigest("test/res", []byte("compute"))
	sl, err := chargeledger.NewScopeLedger("swm-root", 1000, netID, resID)
	if err != nil {
		t.Fatalf("NewScopeLedger: %v", err)
	}
	if _, err := sl.Reserve("swm-root", "job-1", 850, nil); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if _, err := sl.Commit("job-1", 850, nil); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	snap := sl.Snapshot()

	balances := []compute.ReciprocityBalance{
		{PeerParty: "peer-z", LocalAvailable: 0, PeerAvailable: 500},
		{PeerParty: "peer-a", LocalAvailable: 30, PeerAvailable: 470},
		{PeerParty: "peer-m", LocalAvailable: 200, PeerAvailable: 300},
	}

	eng := NewBudgetTreasurerEngine()
	eng.SetComputeCreditProvider(func(_ context.Context, swarmID string) (*ComputeCreditSnapshot, error) {
		return &ComputeCreditSnapshot{
			ScopeName:           "swm-root",
			MinRequired:         50,
			ChargeLedger:        &snap,
			ReciprocityBalances: balances,
		}, nil
	})

	cli := &mockSidecarClient{}
	auth := activeconv.ExecAuthEnvelope{SwarmID: "swm-prov"}

	// Inline optimistic PeerCredits/ComputeCreditsRemaining are conservatively clamped
	// against authoritative ChargeLedger + ReciprocityBalances from provider.
	rep := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-prov",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC:                  "2026-12-23T20:10:00Z",
			Budget:                  TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 5000},
			ComputeCreditsRemaining: int64Ptr(900), // stale optimistic value; ChargeLedger says 150!
			PeerCredits:             map[string]int64{"peer-m": 120, "peer-a": 500},
		}),
	}).Data.(BudgetTreasurerReport)

	if rep.ComputeCreditsRemaining == nil || *rep.ComputeCreditsRemaining != 150 {
		t.Fatalf("expected conservatively reconciled ComputeCreditsRemaining=150, got %+v", rep.ComputeCreditsRemaining)
	}
	if rep.ComputeUtilizationPct != 85.0 || rep.Status != "warn_80" {
		t.Fatalf("expected 85.0%% warn_80 from chargeledger, got status=%s util=%.1f", rep.Status, rep.ComputeUtilizationPct)
	}
	// PeerCredits: peer-a clamped to 30 (<50), peer-m clamped to 120 (inline < 200), peer-z = 0 (<50).
	if rep.PeerCredits["peer-a"] != 30 || rep.PeerCredits["peer-m"] != 120 || rep.PeerCredits["peer-z"] != 0 {
		t.Fatalf("unexpected PeerCredits: %+v", rep.PeerCredits)
	}
	if !slices.Equal(rep.DepletedPeers, []string{"peer-a", "peer-z"}) {
		t.Fatalf("expected deterministic sorted DepletedPeers=[peer-a peer-z], got %v", rep.DepletedPeers)
	}
	if !slices.ContainsFunc(rep.RecommendedActions, func(a BudgetAction) bool { return a.Kind == "insufficient_compute_credit" && a.Target == "peer-a" }) ||
		!slices.ContainsFunc(rep.RecommendedActions, func(a BudgetAction) bool { return a.Kind == "insufficient_compute_credit" && a.Target == "peer-z" }) {
		t.Fatalf("expected per-peer insufficient_compute_credit actions, got %+v", rep.RecommendedActions)
	}

	// Clearing provider and omitting compute credit inputs preserves zero-field backward compatibility.
	eng.SetComputeCreditProvider(nil)
	rLegacy := mustTurn(t, eng, cli, auth, TurnRequest{
		SwarmID: "swm-legacy",
		Payload: mustJSON(t, BudgetTreasurerInput{
			NowUTC: "2026-12-23T20:11:00Z",
			Budget: TreeBudgetSnapshot{MaxTokens: 100000, UsedTokens: 10000},
		}),
	}).Data.(BudgetTreasurerReport)
	if rLegacy.Status != "ok" || rLegacy.ComputeCreditsRemaining != nil || len(rLegacy.PeerCredits) != 0 || len(rLegacy.DepletedPeers) != 0 {
		t.Fatalf("expected clean legacy report without compute fields, got %+v", rLegacy)
	}
}

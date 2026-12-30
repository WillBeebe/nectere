package replay_test

import (
	"context"
	"errors"
	"go/parser"
	"go/token"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/replay"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/replay/ablation"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
)

type stubProber struct {
	mu    sync.Mutex
	calls int
	fn    func(snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error)
}

func (p *stubProber) ProbeEligibility(_ context.Context, snap contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
	p.mu.Lock()
	p.calls++
	fn := p.fn
	p.mu.Unlock()
	if fn != nil {
		return fn(snap, taskNames)
	}
	return nil, nil
}

func (p *stubProber) Calls() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

func TestAdaptiveReasoningPairedAblationsAllPass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	rep, err := ablation.RunSuite(ctx, ablation.DefaultConfig())
	if err != nil {
		t.Fatalf("ablation.RunSuite failed: %v", err)
	}
	if !rep.AllPassed {
		t.Fatalf("expected all 4 ablations to pass:\n%s", rep.RenderMarkdown())
	}
	if len(rep.DepthVsWidth.Arms) != 4 || !rep.DepthVsWidth.Passed {
		t.Fatalf("Ablation A (depth vs width) failed: %+v", rep.DepthVsWidth)
	}
	if len(rep.StarterMemoria.Arms) != 5 || len(rep.StarterMemoria.NegativeControls) < 5 || !rep.StarterMemoria.Passed {
		t.Fatalf("Ablation B (starter memoria) failed: %+v", rep.StarterMemoria)
	}
	if !rep.TargetedCogitos.Passed || rep.TargetedCogitos.ReworkV2.BootstrapLogLoss.Resamples != 5000 || rep.TargetedCogitos.Critic.BootstrapLogLoss.Resamples != 5000 {
		t.Fatalf("Ablation C (targeted cogitos) failed: %+v", rep.TargetedCogitos)
	}
	if rep.TargetedCogitos.Critic.PanelVsChecklistLogLoss.ObservedDelta >= 0 || rep.TargetedCogitos.Critic.PanelVsChecklistAccuracy.ObservedDelta <= 0 {
		t.Fatalf("expected conditional 2-of-3 panel to beat checklist baseline on replay cohort: %+v", rep.TargetedCogitos.Critic)
	}
	if rep.TargetedCogitos.TrainerReference.ReworkLogLoss.Resamples != 5000 || rep.TargetedCogitos.TrainerReference.CriticLogLoss.Resamples != 5000 {
		t.Fatalf("expected trainer OOF reference bootstraps populated separately: %+v", rep.TargetedCogitos.TrainerReference)
	}
	if len(rep.Invariants.Checks) < 7 || !rep.Invariants.Passed {
		t.Fatalf("Ablation D (invariants) failed: %+v", rep.Invariants)
	}
	d := rep.Digests
	for label, hex := range map[string]string{
		"contract_deliberation_fari": d.ContractDeliberationFariSHA256,
		"starter_memoria_fari":       d.StarterMemoriaFariSHA256,
		"starter_embedded_bundle":    d.StarterEmbeddedBundleSHA256,
		"rework_v2_fari":             d.ReworkV2FariSHA256,
		"rework_v2_weights":          d.ReworkV2WeightsSHA256,
		"critic_fari":                d.CriticFariSHA256,
		"critic_weights":             d.CriticWeightsSHA256,
		"training_fari":              d.TrainingFariSHA256,
	} {
		if len(hex) != 64 {
			t.Fatalf("digest pin %s missing/invalid: %q", label, hex)
		}
	}
	t.Logf("\n%s", rep.RenderMarkdown())
}

func TestAdaptiveDeliberationRuntimeServiceSQLiteOutboxAndZeroDuplicates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	clk := contract.NewFakeClock(time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC), "boot-adaptive-rt")
	h := replay.NewFakeStateProvider(clk)
	dbPath := filepath.Join(t.TempDir(), "adaptive_rt.sqlite")

	env, err := contract.DerivePoolEnvelope("pool-adap-1", "inc-adap-1",
		contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
		contract.ResourceVector{CPUMilli: 8000, MemoryMiB: 16384},
	)
	if err != nil {
		t.Fatalf("DerivePoolEnvelope: %v", err)
	}
	planHead := strings.Repeat("e", 64)
	snap := contract.DecisionSnapshot{
		SchemaVersion:     contract.SchemaVersion,
		VocabularyVersion: contract.VocabularyVersion,
		VocabularyDigest:  contract.VocabularyDigest(),
		SnapshotID:        "snap-adap-rt-1",
		TriggerEventID:    "ev-adap-rt-1",
		TriggerPhase:      contract.PhasePostTurn,
		ObservedAt:        clk.NowUTC(),
		BootID:            clk.BootID(),
		BootElapsed:       time.Second,
		SwarmID:           "swm-adap-rt-1",
		RootSwarmID:       "swm-adap-rt-1",
		PlanHead:          planHead,
		TaskGenerations:   map[string]uint64{"t_agent": 1},
		WorkforceRev:      1,
		DemandRev:         1,
		PolicyVersion:     collective.DefaultDeliberativePolicyVersion,
		PoolRev:           1,
		CapabilityRev:     1,
		QuotaRev:          1,
		Workforce: contract.WorkforceCounts{
			Desired: 1, Admitted: 0, Active: 0, Parked: 1, AdditionalOpenings: 1, MaxMemberSlots: 1,
		},
		Frontier: contract.FrontierSummary{
			ReadyTasks: []contract.ReadyTaskView{{
				TaskName:     "t_agent",
				Generation:   1,
				RequiredRole: contract.RoleWorker,
				ProfileID:    "local-worker-default",
				Vector:       contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
				CostTier:     "standard",
			}},
		},
		Pool: contract.PoolCapacitySnapshot{
			PoolID:          "pool-adap-1",
			PoolIncarnation: "inc-adap-1",
			OwnerEpoch:      1,
			Envelope:        env.Effective,
			Used:            contract.ResourceVector{CPUMilli: 1000, MemoryMiB: 1024},
			Free:            contract.ResourceVector{CPUMilli: 7000, MemoryMiB: 15360},
		},
		Quota: contract.QuotaSnapshot{
			QuotaRev:           1,
			BudgetRemainingPct: 100,
			QuotaRemainingPct:  100,
		},
		TrustedSource: true,
	}
	h.SeedFromSnapshot(snap)

	h.SetExecuteHook(func(swarmID, decisionID string, action contract.Action, _ *runtime.LiveSwarmState) (contract.ActionResult, bool, error) {
		if action.Kind == contract.ActionWakeMember || action.Kind == contract.ActionAssignMember {
			return contract.ActionResult{
				DecisionID:         decisionID,
				ActionID:           action.ActionID,
				Status:             contract.ApplyApplied,
				Reason:             contract.ReasonNoChange,
				ReceiptRef:         "assign-idle:0:noop",
				ActualClaimedCount: contract.ClaimCountPtr(0),
				ZeroClaimNoOp:      true,
				RejectionReasons: []contract.PairRejection{{
					TaskName:   "t_agent",
					MemberName: "parked-w1",
					Reason:     contract.EligibilityRejectAgentMismatch,
					Detail:     "agent mismatch",
				}},
				RecordedAt: clk.NowUTC(),
			}, true, nil
		}
		return contract.ActionResult{}, false, nil
	})

	prober := &stubProber{
		fn: func(_ contract.DecisionSnapshot, taskNames []string) ([]contract.CandidateEligibility, error) {
			out := make([]contract.CandidateEligibility, 0, len(taskNames))
			for _, tn := range taskNames {
				out = append(out, contract.CandidateEligibility{
					TaskName: tn,
					TaskGen:  1,
					RejectedPairs: []contract.PairRejection{{
						TaskName:   tn,
						MemberName: "parked-w1",
						Reason:     contract.EligibilityRejectAgentMismatch,
						Detail:     "agent mismatch",
					}},
				})
			}
			return out, nil
		},
	}

	svc1, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:            dbPath,
		StateProvider:     h,
		Actuator:          h,
		EligibilityProber: prober,
		Clock:             clk,
		ChallengeDeadline: 30 * time.Second, // wall clock; the race detector on CI is slow
		DisableCoalescing: true,
	})
	if err != nil {
		t.Fatalf("OpenService(svc1): %v", err)
	}

	ev1 := contract.TurnEvent{
		SchemaVersion:      contract.SchemaVersion,
		EventID:            "ev-adap-1",
		Source:             contract.SourceDriver,
		Runtime:            contract.RuntimeCodex,
		SessionIncarnation: "inc-adap-1",
		SwarmID:            "swm-adap-rt-1",
		RootSwarmID:        "swm-adap-rt-1",
		MemberName:         "coordinator",
		MemberRole:         contract.RoleCoordinator,
		LogicalTurnID:      "lt-adap-1",
		Phase:              contract.PhasePostTurn,
		MonotonicSeq:       1,
		ObservedAt:         clk.NowUTC(),
		BootElapsed:        time.Second,
	}
	res1, err := svc1.ObserveTurnWithResult(ctx, ev1)
	if err != nil {
		t.Fatalf("Turn 1 ObserveTurnWithResult: %v", err)
	}
	if res1.Batch.Deliberation == nil || res1.Batch.Deliberation.Depth != 1 || prober.Calls() != 0 {
		t.Fatalf("Turn 1 expected fast 1-pass with 0 probes, got delib=%+v probes=%d", res1.Batch.Deliberation, prober.Calls())
	}
	// Duplicate identical event MUST be suppressed cleanly with 0 duplicate dispatches.
	dupRes1, err := svc1.ObserveTurnWithResult(ctx, ev1)
	if err != nil {
		t.Fatalf("Duplicate Turn 1 ObserveTurnWithResult: %v", err)
	}
	if !dupRes1.Duplicate {
		t.Fatalf("expected Duplicate=true on replayed ev1, got %+v", dupRes1)
	}
	for _, a := range res1.Batch.Actions {
		if cnt := h.ExecutionCount("swm-adap-rt-1", res1.Batch.DecisionID, a.ActionID); cnt != 1 {
			t.Fatalf("expected exact 1 ExecuteAction for (%s, %s), got %d", res1.Batch.DecisionID, a.ActionID, cnt)
		}
	}
	st1 := svc1.Stats()
	if st1.DuplicatesSuppressed != 1 || st1.ExtraInferenceCalls != 0 || st1.DeliberationPasses != 1 || st1.StaleRebases != 0 {
		t.Fatalf("unexpected svc1 stats: %+v", st1)
	}
	if err := svc1.Close(); err != nil {
		t.Fatalf("Close(svc1): %v", err)
	}

	// Verify Turn 2a with unchanged WorkforceRev dampens cleanly in 1 pass (0 probes, 0 actions),
	// then bump WorkforceRev to represent a newly parked peer and inject a pre-commit fault on Turn 2b.
	var crashOnce bool
	svc2, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:            dbPath,
		StateProvider:     h,
		Actuator:          h,
		EligibilityProber: prober,
		Clock:             clk,
		ChallengeDeadline: 30 * time.Second, // wall clock; the race detector on CI is slow
		DisableCoalescing: true,
		Faults: &runtime.FaultHooks{
			BeforeDecisionCommit: func(_ context.Context, _ contract.DecisionSnapshot, _ contract.DecisionBatch) error {
				if crashOnce {
					crashOnce = false
					return errors.New("injected pre-commit fault")
				}
				return nil
			},
		},
	})
	if err != nil {
		t.Fatalf("OpenService(svc2): %v", err)
	}
	defer svc2.Close()

	if _, hasPrior := svc2.FrontierIndex().HasPriorZeroClaimWake("swm-adap-rt-1", planHead, map[string]uint64{"t_agent": 1}); !hasPrior {
		t.Fatal("expected FrontierIndex to rehydrate prior ZeroClaimNoOp from SQLite WAL on restart")
	}

	clk.Advance(time.Second)
	ev2a := ev1
	ev2a.EventID = "ev-adap-2a"
	ev2a.LogicalTurnID = "lt-adap-2a"
	ev2a.MonotonicSeq = 2
	ev2a.ObservedAt = clk.NowUTC()
	ev2a.BootElapsed = 2 * time.Second
	res2a, err := svc2.ObserveTurnWithResult(ctx, ev2a)
	if err != nil {
		t.Fatalf("Turn 2a ObserveTurnWithResult: %v", err)
	}
	if len(res2a.Batch.Actions) != 0 || prober.Calls() != 0 {
		t.Fatalf("expected unchanged state after ZeroClaimNoOp to be dampened with 0 actions/0 probes, got actions=%+v probes=%d", res2a.Batch.Actions, prober.Calls())
	}

	if err := h.UpdateLiveState("swm-adap-rt-1", func(st *runtime.LiveSwarmState) {
		st.WorkforceRev++
	}); err != nil {
		t.Fatalf("UpdateLiveState WorkforceRev: %v", err)
	}
	crashOnce = true

	clk.Advance(time.Second)
	ev2 := ev1
	ev2.EventID = "ev-adap-2b"
	ev2.LogicalTurnID = "lt-adap-2b"
	ev2.MonotonicSeq = 3
	ev2.ObservedAt = clk.NowUTC()
	ev2.BootElapsed = 3 * time.Second

	passesBeforeFault := svc2.Stats().DeliberationPasses
	if _, err := svc2.ObserveTurnWithResult(ctx, ev2); !errors.Is(err, runtime.ErrInterruptedPreVisible) {
		t.Fatalf("expected ErrInterruptedPreVisible on Turn 2b fault, got %v", err)
	}
	decsBeforeRetry, err := svc2.Outbox().LoadAllDecisions(ctx)
	if err != nil || len(decsBeforeRetry) != 2 {
		t.Fatalf("pre-commit fault must leave exact 2 SQLite outbox rows, got %d err=%v", len(decsBeforeRetry), err)
	}

	// Retry Turn 2b cleanly: FrontierIndex rehydrated prior ZeroClaimNoOp -> Pass 2 Challenge runs once and commits cleanly.
	res2, err := svc2.ObserveTurnWithResult(ctx, ev2)
	if err != nil {
		t.Fatalf("Retry Turn 2b ObserveTurnWithResult: %v", err)
	}
	if res2.Batch.Deliberation == nil || res2.Batch.Deliberation.Depth != 2 || !res2.Batch.Deliberation.ChallengeChanged {
		t.Fatalf("expected Depth=2 ChallengeChanged=true on Turn 2b after SQLite recovery, got %+v", res2.Batch.Deliberation)
	}
	if len(res2.Batch.Actions) != 0 {
		t.Fatalf("expected Pass 2 challenge to suppress redundant zero-claim wake, got %+v", res2.Batch.Actions)
	}
	if prober.Calls() == 0 {
		t.Fatal("expected EligibilityProber invoked on Turn 2b Challenge")
	}
	decsAfterRetry, err := svc2.Outbox().LoadAllDecisions(ctx)
	if err != nil || len(decsAfterRetry) != 3 {
		t.Fatalf("expected exact 3 single atomic commits in SQLite outbox (0 duplicates), got %d err=%v", len(decsAfterRetry), err)
	}
	if err := svc2.Evidence().AuditAllPublicViews(); err != nil {
		t.Fatalf("AuditAllPublicViews on runtime service failed: %v", err)
	}
	st2 := svc2.Stats()
	if st2.ExtraInferenceCalls != 0 || st2.StaleRebases != 0 || st2.DeliberationPasses != passesBeforeFault+2 {
		t.Fatalf("unexpected svc2 stats (must separate deliberationPasses from staleRebases): %+v", st2)
	}
}

func TestAdaptiveReplaySubpackageZeroSQLiteAndNoUnsafe(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", "github.com/WillBeebe/nectere/v2/internal/turnloop/replay/ablation", "github.com/WillBeebe/nectere/v2/cmd/adaptive-reasoning-replay")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps failed: %v\n%s", err, string(out))
	}
	banned := []string{"database/sql", "sqlite", "internal/turnloop/admission", "internal/swarm", "internal/server", "internal/daemon"}
	for _, dep := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		dep = strings.TrimSpace(dep)
		for _, b := range banned {
			if dep == b || strings.Contains(strings.ToLower(dep), b) {
				t.Fatalf("zero-SQLite pure ablation package/CLI imported forbidden %q (matched %q)", dep, b)
			}
		}
	}

	fset := token.NewFileSet()
	for _, dir := range []string{"ablation", filepath.Join("..", "..", "..", "cmd", "adaptive-reasoning-replay")} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir %s: %v", dir, err)
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") {
				continue
			}
			f, err := parser.ParseFile(fset, filepath.Join(dir, ent.Name()), nil, parser.ImportsOnly)
			if err != nil {
				t.Fatalf("ParseFile %s: %v", ent.Name(), err)
			}
			for _, imp := range f.Imports {
				p := strings.Trim(imp.Path.Value, `"`)
				if p == "unsafe" || p == "C" || p == "net/http" {
					t.Fatalf("forbidden direct import %q in %s/%s", p, dir, ent.Name())
				}
			}
		}
	}
}

func TestAdaptiveReasoningAblationCPerturbationShiftsMeasuredDelta(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Use 200 resamples here so paired replay sensitivity runs fast under -race.
	baseCfg := ablation.Config{Resamples: 200, Seed: 20261222}
	baseRep, err := ablation.RunSuite(ctx, baseCfg)
	if err != nil {
		t.Fatalf("baseline RunSuite failed: %v", err)
	}
	if !baseRep.TargetedCogitos.Passed {
		t.Fatalf("expected baseline Ablation C to pass, got %+v", baseRep.TargetedCogitos)
	}

	// Perturb Rework v2 weights/bias and Critic learned heads (inverting learned predictions).
	badRW := rework.DefaultModelV2()
	for i := range badRW.Weights {
		badRW.Weights[i] = -badRW.Weights[i]
	}
	badRW.CalibrationBias = -2.0

	badCR := critic.DefaultModel()
	for i := range badCR.Primary.Weights {
		badCR.Primary.Weights[i] = -badCR.Primary.Weights[i]
	}
	badCR.Primary.CalibrationBias = -1.5
	for i := range badCR.TieBreaker.Weights {
		badCR.TieBreaker.Weights[i] = -badCR.TieBreaker.Weights[i]
	}
	badCR.TieBreaker.CalibrationBias = -1.5

	pertCfg := baseCfg
	pertCfg.ReworkModel = &badRW
	pertCfg.CriticModel = &badCR
	pertRep, err := ablation.RunSuite(ctx, pertCfg)
	if err != nil {
		t.Fatalf("perturbed RunSuite failed: %v", err)
	}

	// Verify evaluated replay deltas shift sharply and fail acceptance when predictions degrade,
	// proving Ablation C bootstraps evaluated replay predictions rather than TrainerReference.
	rwDeltaShift := math.Abs(pertRep.TargetedCogitos.ReworkV2.BootstrapLogLoss.ObservedDelta - baseRep.TargetedCogitos.ReworkV2.BootstrapLogLoss.ObservedDelta)
	if rwDeltaShift < 0.25 {
		t.Fatalf("expected Rework v2 BootstrapLogLoss delta to shift on perturbed model (base=%.4f, pert=%.4f)",
			baseRep.TargetedCogitos.ReworkV2.BootstrapLogLoss.ObservedDelta,
			pertRep.TargetedCogitos.ReworkV2.BootstrapLogLoss.ObservedDelta)
	}
	if pertRep.TargetedCogitos.ReworkV2.Passed {
		t.Fatalf("expected perturbed Rework v2 model to fail Ablation C gate, got Passed=true (delta=%.4f)",
			pertRep.TargetedCogitos.ReworkV2.BootstrapLogLoss.ObservedDelta)
	}

	crDeltaShift := math.Abs(pertRep.TargetedCogitos.Critic.BootstrapLogLoss.ObservedDelta - baseRep.TargetedCogitos.Critic.BootstrapLogLoss.ObservedDelta)
	crPanelShift := math.Abs(pertRep.TargetedCogitos.Critic.PanelVsChecklistLogLoss.ObservedDelta - baseRep.TargetedCogitos.Critic.PanelVsChecklistLogLoss.ObservedDelta)
	if crDeltaShift < 0.20 || crPanelShift < 0.20 {
		t.Fatalf("expected Critic BootstrapLogLoss & PanelVsChecklistLogLoss deltas to shift on perturbed model (base=[%.4f, %.4f], pert=[%.4f, %.4f])",
			baseRep.TargetedCogitos.Critic.BootstrapLogLoss.ObservedDelta,
			baseRep.TargetedCogitos.Critic.PanelVsChecklistLogLoss.ObservedDelta,
			pertRep.TargetedCogitos.Critic.BootstrapLogLoss.ObservedDelta,
			pertRep.TargetedCogitos.Critic.PanelVsChecklistLogLoss.ObservedDelta)
	}
	if pertRep.TargetedCogitos.Critic.Passed || pertRep.TargetedCogitos.Passed {
		t.Fatalf("expected perturbed Critic/TargetedCogitos to fail Ablation C gate, got Critic.Passed=%t TargetedCogitos.Passed=%t",
			pertRep.TargetedCogitos.Critic.Passed, pertRep.TargetedCogitos.Passed)
	}

	// TrainerReference OOF numbers come from TrainCleanTargetedCogitos and stay invariant under runtime policy overrides.
	if pertRep.TargetedCogitos.TrainerReference.ReworkLogLoss.ObservedDelta != baseRep.TargetedCogitos.TrainerReference.ReworkLogLoss.ObservedDelta ||
		pertRep.TargetedCogitos.TrainerReference.CriticLogLoss.ObservedDelta != baseRep.TargetedCogitos.TrainerReference.CriticLogLoss.ObservedDelta {
		t.Fatalf("expected TrainerReference to stay separated from runtime replay evaluation")
	}
}

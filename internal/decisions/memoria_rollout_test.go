package decisions

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
)

func makeEligibleD2Report(t *testing.T, protoID string, starterMode, starterBundle string) experience.TrialEvaluationReport {
	t.Helper()
	dir := t.TempDir()
	s := experience.NewStore(dir)
	frozenAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	spec := experience.ProtocolSpec{
		ProtocolID:         protoID,
		PolicyDigest:       "policy-d3-test-digest",
		BinaryCohort:       "2.6.2+d3test",
		HostCohort:         "test-host",
		ModelCatalogDigest: "catalog-d3-test-digest",
		StarterMode:        starterMode,
		StarterDisabled:    starterMode == "off",
		ExperimentSeed:     "seed-" + protoID,
		HorizonSeconds:     experience.TrialEvalDefaultHorizonSeconds,
		TargetSampleSize:   200,
		RolloutScope:       "resident_live_roots",
	}
	if starterMode != "off" {
		spec.StarterBundleSHA256 = starterBundle
		blend := experience.DefaultStarterBlendSpec()
		spec.StarterBlend = &blend
	}
	st := experience.ProtocolState{
		Protocol:      spec,
		FrozenAtUnix:  frozenAt.Unix(),
		Stopped:       true,
		StoppedAtUnix: frozenAt.Add(time.Hour).Unix(),
		StopReason:    "target_sample_size_reached",
	}
	st.Protocol.Digest = st.Protocol.CanonicalDigest()
	protoRaw, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, protoID+".protocol.json"), protoRaw, 0600); err != nil {
		t.Fatal(err)
	}

	type testRow struct {
		Key     string                        `json:"Key"`
		Arm     string                        `json:"Arm"`
		Started time.Time                     `json:"Started"`
		Samples int                           `json:"Samples"`
		Members map[string]experience.Outcome `json:"Members"`
	}
	start := frozenAt.Add(time.Minute)
	rows := make([]testRow, 0, 200)
	for i := range 100 {
		ts := start.Add(time.Duration(i) * time.Second)
		kf := HashMemoriaRolloutRoot(fmt.Sprintf("f-%03d", i))
		ka := HashMemoriaRolloutRoot(fmt.Sprintf("a-%03d", i))
		rows = append(rows,
			testRow{
				Key: kf, Arm: experience.ForecastArm, Started: ts, Samples: 30,
				Members: map[string]experience.Outcome{
					kf: {Finished: ts.Add(1000 * time.Second), Completed: true, Tasks: 4, Accepted: 4, FirstPass: 4, Evaluated: 1, WouldRaise: 1, CostKnown: true, CostUnit: "usd", CostValue: 1.0},
				},
			},
			testRow{
				Key: ka, Arm: experience.AssistArm, Started: ts, Samples: 30,
				Members: map[string]experience.Outcome{
					ka: {Finished: ts.Add(900 * time.Second), Completed: true, Tasks: 4, Accepted: 4, FirstPass: 4, Evaluated: 1, WouldRaise: 1, Raised: 1, Switched: 1, CostKnown: true, CostUnit: "usd", CostValue: 1.0},
				},
			},
		)
	}
	rowsRaw, _ := json.Marshal(rows)
	if err := os.WriteFile(filepath.Join(dir, protoID+".json"), rowsRaw, 0600); err != nil {
		t.Fatal(err)
	}
	rep, err := s.EvaluateTrial(protoID, experience.TrialEvalOptions{
		Now: start.Add(3 * time.Hour),
		SignOff: &experience.TrialSignOff{
			ProtocolID:             protoID,
			ProtocolDigest:         st.Protocol.Digest,
			Reviewer:               "secret-d2-reviewer",
			SignedAtUnix:           frozenAt.Unix(),
			CohortApproved:         true,
			BudgetApproved:         true,
			MeterCoverageApproved:  true,
			FrozenAnalysisApproved: true,
			Independent:            true,
			CostSource:             "meter-d3-v1",
		},
	})
	if err != nil || rep.Verdict != experience.TrialVerdictEligibleForReview {
		t.Fatalf("expected eligible D2 report, err=%v verdict=%s reasons=%v", err, rep.Verdict, rep.Reasons)
	}
	return rep
}

func matchingRolloutContext(cfg MemoriaRolloutConfig) MemoriaRolloutContext {
	return MemoriaRolloutContext{
		HostCohort:          cfg.HostCohort,
		BinaryCohort:        cfg.BinaryCohort,
		ModelCatalogDigest:  cfg.ModelCatalogDigest,
		PolicyDigest:        cfg.PolicyDigest,
		StarterMode:         cfg.StarterMode,
		StarterBundleSHA256: cfg.StarterBundleSHA256,
	}
}

func makePassingRolloutBase(t *testing.T) (MemoriaRolloutConfig, experience.TrialEvaluationReport, time.Time) {
	t.Helper()
	rep := makeEligibleD2Report(t, "memoria-duration-up-d3", "active", strings.Repeat("c", 64))
	approvedAt := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)
	rev := MemoriaRolloutReview{
		Reviewer:       "secret-rollout-reviewer",
		ReviewRef:      "secret-review-ref-42",
		CostSource:     "meter-d3-v1",
		ApprovedAtUnix: approvedAt.Unix(),
		Independent:    true,
	}
	cfg, err := NewMemoriaRolloutFromD2Report("rollout-duration-up-d3", rep, rev)
	if err != nil {
		t.Fatalf("NewMemoriaRolloutFromD2Report: %v", err)
	}
	return cfg, rep, approvedAt
}

func TestMemoriaRolloutDefaultsAndExplicitOverride(t *testing.T) {
	def := DefaultMemoriaRolloutConfig()
	if def.Enabled || def.Stage != MemoriaRolloutStageOff || def.PolicyKind != MemoriaRolloutPolicyDurationUp {
		t.Fatalf("unexpected default config: %+v", def)
	}
	if dec := (*MemoriaRolloutConfig)(nil).EvaluateRoot(MemoriaRolloutContext{}, "root-1"); dec.Mode != MemoriaRolloutDefaultMode || dec.Treat || dec.Holdback {
		t.Fatalf("nil config must default to forecast: %+v", dec)
	}
	if dec := def.EvaluateRoot(MemoriaRolloutContext{}, "root-1"); dec.Mode != MemoriaRolloutDefaultMode || dec.Treat {
		t.Fatalf("disabled default must remain forecast: %+v", dec)
	}
	if cfg, err := LoadMemoriaRolloutConfigFromEnv(func(string) string { return "" }); err != nil || cfg != nil {
		t.Fatalf("empty env should return (nil, nil), got (%+v, %v)", cfg, err)
	}

	// Active canary_5 is still overridden by ANY non-empty explicit mode.
	cfg, _, t0 := makePassingRolloutBase(t)
	c5, err := cfg.Advance(MemoriaRolloutAck{
		RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-op",
		FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5,
		AckAtUnix: t0.Unix(), Acknowledged: true,
	}, MemoriaRolloutStageEvidence{}, t0)
	if err != nil {
		t.Fatal(err)
	}
	c5.Enabled = true
	ctx := matchingRolloutContext(c5)
	for _, explicit := range []string{"forecast", "off", "assist", "trial", "rework-trial", "adaptive-trial", "duration-up-trial", "unknown-mode"} {
		dec := ResolveMemoriaMode(explicit, &c5, ctx, "root-any")
		if !dec.OverriddenByExplicitMode || dec.Mode != explicit || dec.Treat || dec.Role != MemoriaRolloutRoleExplicitOverride {
			t.Fatalf("explicit %q did not override rollout: %+v", explicit, dec)
		}
	}
}

func TestMemoriaRolloutStagesFloorsAndRollback(t *testing.T) {
	cfg, rep, t0 := makePassingRolloutBase(t)
	if cfg.Enabled || cfg.Stage != MemoriaRolloutStageOff {
		t.Fatalf("newly constructed rollout must start off & disabled: %+v", cfg)
	}
	if err := cfg.BindD2Report(rep); err != nil {
		t.Fatalf("BindD2Report: %v", err)
	}

	// Cannot advance without explicit acknowledgment or before review approval or skipping stage.
	for _, badAck := range []MemoriaRolloutAck{
		{RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op", FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5, AckAtUnix: t0.Unix(), Acknowledged: false},
		{RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "", FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5, AckAtUnix: t0.Unix(), Acknowledged: true},
		{RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op", FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5, AckAtUnix: t0.Unix() - 1, Acknowledged: true},
		{RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op", FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary25, AckAtUnix: t0.Unix(), Acknowledged: true},
		{RolloutID: "wrong-id", ProtocolDigest: cfg.ProtocolDigest, Operator: "op", FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5, AckAtUnix: t0.Unix(), Acknowledged: true},
	} {
		if _, err := cfg.Advance(badAck, MemoriaRolloutStageEvidence{}, t0); !errors.Is(err, ErrMemoriaRolloutTransition) {
			t.Fatalf("expected transition error for %+v, got %v", badAck, err)
		}
	}

	// Future ack in Advance rejected.
	if _, err := cfg.Advance(MemoriaRolloutAck{
		RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op",
		FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5,
		AckAtUnix: t0.Unix() + 1, Acknowledged: true,
	}, MemoriaRolloutStageEvidence{}, t0); !errors.Is(err, ErrMemoriaRolloutTransition) {
		t.Fatalf("expected future ack rejection in Advance, got %v", err)
	}

	// off -> canary_5.
	c5, err := cfg.Advance(MemoriaRolloutAck{
		RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-op-1",
		FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5,
		AckAtUnix: t0.Unix(), Acknowledged: true,
	}, MemoriaRolloutStageEvidence{}, t0)
	if err != nil || c5.Stage != MemoriaRolloutStageCanary5 || c5.HoldbackPct != 5 || c5.FinalApproved {
		t.Fatalf("canary_5 failed: err=%v cfg=%+v", err, c5)
	}
	if cfg.Stage != MemoriaRolloutStageOff {
		t.Fatal("Advance must not mutate receiver")
	}

	// canary_5 -> canary_25 rejects short duration, low count, zero/low holdback, incomplete metrics, unmonitored holdback, fault/breach, future now.
	t24 := t0.Add(24 * time.Hour)
	goodEv := MemoriaRolloutStageEvidence{
		ElapsedSeconds:         MemoriaRolloutMinStageDurationSeconds,
		NewTreatedRoots:        MemoriaRolloutMinNewTreatedRoots,
		HoldbackRootsMonitored: MemoriaRolloutMinHoldbackRoots,
		HoldbackMonitored:      true,
		MetricsComplete:        true,
	}
	ack25 := MemoriaRolloutAck{
		RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-op-2",
		FromStage: MemoriaRolloutStageCanary5, ToStage: MemoriaRolloutStageCanary25,
		AckAtUnix: t24.Unix(), Acknowledged: true,
	}
	// Reject future ack25 when evaluated at t0 (cannot skip 24h soak).
	if _, err := c5.Advance(ack25, goodEv, t0); !errors.Is(err, ErrMemoriaRolloutTransition) {
		t.Fatalf("expected future canary_25 rejection at t0, got %v", err)
	}
	for _, mutate := range []func(*MemoriaRolloutAck, *MemoriaRolloutStageEvidence){
		func(a *MemoriaRolloutAck, _ *MemoriaRolloutStageEvidence) { a.AckAtUnix-- },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.ElapsedSeconds-- },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.NewTreatedRoots = 29 },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.HoldbackRootsMonitored = 0 },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.HoldbackRootsMonitored = 29 },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.MetricsComplete = false },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.HoldbackMonitored = false },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.SafetyFault = true },
		func(_ *MemoriaRolloutAck, e *MemoriaRolloutStageEvidence) { e.GuardrailBreach = true },
	} {
		a, e := ack25, goodEv
		mutate(&a, &e)
		if _, err := c5.Advance(a, e, t24); !errors.Is(err, ErrMemoriaRolloutTransition) {
			t.Fatalf("expected canary_25 gate rejection, got %v", err)
		}
	}

	c25, err := c5.Advance(ack25, goodEv, t24)
	if err != nil || c25.Stage != MemoriaRolloutStageCanary25 || c25.HoldbackPct != 25 || c25.FinalApproved {
		t.Fatalf("canary_25 failed: err=%v cfg=%+v", err, c25)
	}

	// canary_25 -> full_100 requires FinalApproval=true.
	t48 := t24.Add(24 * time.Hour)
	ack100 := MemoriaRolloutAck{
		RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "secret-op-3",
		FromStage: MemoriaRolloutStageCanary25, ToStage: MemoriaRolloutStageFull100,
		AckAtUnix: t48.Unix(), Acknowledged: true, FinalApproval: false,
	}
	if _, err := c25.Advance(ack100, goodEv, t48); !errors.Is(err, ErrMemoriaRolloutTransition) {
		t.Fatalf("expected final_approval rejection, got %v", err)
	}
	ack100.FinalApproval = true
	c100, err := c25.Advance(ack100, goodEv, t48)
	if err != nil || c100.Stage != MemoriaRolloutStageFull100 || c100.HoldbackPct != 0 || !c100.FinalApproved {
		t.Fatalf("full_100 failed: err=%v cfg=%+v", err, c100)
	}

	// Stable monotonic root-based bucketing across 1,000 roots.
	c5.Enabled, c25.Enabled, c100.Enabled = true, true, true
	ctx := matchingRolloutContext(c5)
	var t5, h5, t25, h25, t100 int
	for i := range 1000 {
		id := fmt.Sprintf("root-monotonic-%04d", i)
		d5 := c5.EvaluateRoot(ctx, id)
		d5Again := c5.EvaluateRoot(ctx, id)
		d25 := c25.EvaluateRoot(ctx, id)
		d100 := c100.EvaluateRoot(ctx, id)
		if d5 != d5Again {
			t.Fatalf("unstable bucketing for %s", id)
		}
		if d5.Treat && !d25.Treat {
			t.Fatalf("root %s dropped from canary_5 to canary_25", id)
		}
		if d5.Treat && (d5.Holdback || d25.Holdback) {
			t.Fatalf("root %s overlapped treatment and holdback", id)
		}
		if d5.Holdback && !d25.Holdback {
			t.Fatalf("holdback root %s lost holdback before final approval", id)
		}
		if !d100.Treat || d100.Holdback {
			t.Fatalf("full_100 must treat all in-cohort roots: %+v", d100)
		}
		if d5.Treat {
			t5++
		}
		if d5.Holdback {
			h5++
		}
		if d25.Treat {
			t25++
		}
		if d25.Holdback {
			h25++
		}
		if d100.Treat {
			t100++
		}
	}
	if t5 == 0 || h5 == 0 || t25 <= t5 || h25 <= h5 || t100 != 1000 {
		t.Fatalf("unexpected bucket distribution: t5=%d h5=%d t25=%d h25=%d t100=%d", t5, h5, t25, h25, t100)
	}

	// Cohort mismatches and runtime faults fail closed to forecast.
	for _, mutateCtx := range []func(*MemoriaRolloutContext){
		func(x *MemoriaRolloutContext) { x.HostCohort = "other-host" },
		func(x *MemoriaRolloutContext) { x.BinaryCohort = "9.9.9" },
		func(x *MemoriaRolloutContext) { x.ModelCatalogDigest = "other-cat" },
		func(x *MemoriaRolloutContext) { x.PolicyDigest = "other-pol" },
		func(x *MemoriaRolloutContext) { x.StarterMode = "off" },
		func(x *MemoriaRolloutContext) { x.StarterBundleSHA256 = strings.Repeat("d", 64) },
		func(x *MemoriaRolloutContext) { x.SafetyFault = true },
		func(x *MemoriaRolloutContext) { x.GuardrailBreach = true },
	} {
		bad := ctx
		mutateCtx(&bad)
		if dec := c100.EvaluateRoot(bad, "root-1"); dec.Treat || dec.Mode != MemoriaRolloutDefaultMode {
			t.Fatalf("expected fail-closed forecast for mutated context, got %+v", dec)
		}
	}

	// Rollback stops treatment permanently and preserves history.
	rb := c25.Rollback("secret-actor", "guardrail_alert", t48, false, true)
	if err := rb.Validate(); err != nil {
		t.Fatalf("rolled-back config invalid: %v", err)
	}
	if rb.Enabled || rb.Stage != MemoriaRolloutStageRolledBack || len(rb.Transitions) != 2 {
		t.Fatalf("unexpected rollback config: %+v", rb)
	}
	if dec := rb.EvaluateRoot(ctx, "root-monotonic-0000"); dec.Treat || dec.Reason != "rolled_back" {
		t.Fatalf("rolled back config treated root: %+v", dec)
	}
	if _, err := rb.Advance(ack100, goodEv, t48); !errors.Is(err, ErrMemoriaRolloutTransition) {
		t.Fatalf("rolled back config must not advance: %v", err)
	}
	// Rollback is idempotent and preserves original from_stage and reason.
	rb2 := rb.Rollback("second-actor", "second_reason", t48.Add(time.Hour), true, false)
	if rb2.RollbackInfo.FromStage != MemoriaRolloutStageCanary25 || rb2.RollbackInfo.Reason != "guardrail_alert" || rb2.RollbackInfo.RolledBackAtUnix != t48.Unix() {
		t.Fatalf("second Rollback overwrote original metadata: %+v", rb2.RollbackInfo)
	}
	// Redacted summary leaks no identities or review refs.
	sumRaw, _ := json.Marshal(rb.RedactedSummary())
	for _, secret := range []string{"secret-rollout-reviewer", "secret-review-ref", "secret-op", "secret-actor", "secret-d2-reviewer"} {
		if strings.Contains(string(sumRaw), secret) {
			t.Fatalf("summary leaked %q", secret)
		}
	}
}

func TestMemoriaRolloutValidationAndStrictFileLoading(t *testing.T) {
	cfg, rep, t0 := makePassingRolloutBase(t)
	c5, err := cfg.Advance(MemoriaRolloutAck{
		RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op",
		FromStage: MemoriaRolloutStageOff, ToStage: MemoriaRolloutStageCanary5,
		AckAtUnix: t0.Unix(), Acknowledged: true,
	}, MemoriaRolloutStageEvidence{}, t0)
	if err != nil {
		t.Fatal(err)
	}
	// Future-dated T, T+24h, T+48h chain rejected by loader and EvaluateRoot at T (and T+47h).
	ev := MemoriaRolloutStageEvidence{ElapsedSeconds: 86400, NewTreatedRoots: 30, HoldbackRootsMonitored: 30, HoldbackMonitored: true, MetricsComplete: true}
	c25, err := c5.Advance(MemoriaRolloutAck{RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op", FromStage: MemoriaRolloutStageCanary5, ToStage: MemoriaRolloutStageCanary25, AckAtUnix: t0.Add(24 * time.Hour).Unix(), Acknowledged: true}, ev, t0.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	c100, err := c25.Advance(MemoriaRolloutAck{RolloutID: cfg.RolloutID, ProtocolDigest: cfg.ProtocolDigest, Operator: "op", FromStage: MemoriaRolloutStageCanary25, ToStage: MemoriaRolloutStageFull100, AckAtUnix: t0.Add(48 * time.Hour).Unix(), Acknowledged: true, FinalApproval: true}, ev, t0.Add(48*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	c100.Enabled = true
	c100Raw, _ := json.Marshal(c100)
	if _, err := ParseMemoriaRolloutConfigJSONAt(c100Raw, t0); !errors.Is(err, ErrInvalidMemoriaRollout) {
		t.Fatalf("expected future-dated chain rejected at t0, got %v", err)
	}
	if _, err := ParseMemoriaRolloutConfigJSONAt(c100Raw, t0.Add(47*time.Hour)); !errors.Is(err, ErrInvalidMemoriaRollout) {
		t.Fatalf("expected future-dated chain rejected at t0+47h, got %v", err)
	}
	if _, err := ParseMemoriaRolloutConfigJSONAt(c100Raw, t0.Add(48*time.Hour)); err != nil {
		t.Fatalf("expected chain accepted at t0+48h, got %v", err)
	}
	futCtx := matchingRolloutContext(c100)
	futCtx.NowUnix = t0.Unix()
	if dec := c100.EvaluateRoot(futCtx, "root-1"); dec.Treat || dec.Reason != "invalid_rollout_config" {
		t.Fatalf("expected future-dated EvaluateRoot fail-closed, got %+v", dec)
	}
	// Future review timestamp rejected.
	c5Raw, _ := json.Marshal(c5)
	if _, err := ParseMemoriaRolloutConfigJSONAt(c5Raw, t0.Add(-time.Second)); !errors.Is(err, ErrInvalidMemoriaRollout) {
		t.Fatalf("expected future review rejected, got %v", err)
	}

	// Reject non-duration-up policies, forged stages, dropped holdback, fixture/pilot, non-independent review.
	for _, bad := range []func(*MemoriaRolloutConfig){
		func(c *MemoriaRolloutConfig) { c.PolicyKind = "two-sided" },
		func(c *MemoriaRolloutConfig) { c.PolicyKind = "rework" },
		func(c *MemoriaRolloutConfig) { c.PolicyKind = "taper" },
		func(c *MemoriaRolloutConfig) { c.PolicyKind = "partner" },
		func(c *MemoriaRolloutConfig) { c.ProtocolID = experience.TrialID },
		func(c *MemoriaRolloutConfig) { c.D2Verdict = experience.TrialVerdictInsufficient },
		func(c *MemoriaRolloutConfig) { c.D2FixtureOnly = true },
		func(c *MemoriaRolloutConfig) { c.D2PilotOnly = true },
		func(c *MemoriaRolloutConfig) { c.HoldbackPct = 0 },
		func(c *MemoriaRolloutConfig) { c.Stage = MemoriaRolloutStageCanary25; c.HoldbackPct = 25 },
		func(c *MemoriaRolloutConfig) { c.Transitions = nil },
		func(c *MemoriaRolloutConfig) {
			c.Stage = MemoriaRolloutStageRolledBack
			c.Enabled = true
			c.HoldbackPct = 0
		},
		func(c *MemoriaRolloutConfig) {
			r := *c.IndependentReview
			r.Independent = false
			c.IndependentReview = &r
		},
		func(c *MemoriaRolloutConfig) {
			r := *c.IndependentReview
			r.CostSource = "unspecified"
			c.IndependentReview = &r
		},
	} {
		cp := c5
		bad(&cp)
		if err := cp.Validate(); !errors.Is(err, ErrInvalidMemoriaRollout) {
			t.Fatalf("expected ErrInvalidMemoriaRollout, got %v", err)
		}
	}

	// NewMemoriaRolloutFromD2Report rejects non-eligible report.
	badRep := rep
	badRep.FixtureOnly = true
	if _, err := NewMemoriaRolloutFromD2Report("r", badRep, *cfg.IndependentReview); !errors.Is(err, ErrInvalidMemoriaRollout) {
		t.Fatalf("expected error on fixture D2 report, got %v", err)
	}
	// BindD2Report rejects mismatched cohort.
	mis := c5
	mis.HostCohort = "other-host"
	if err := mis.BindD2Report(rep); !errors.Is(err, ErrInvalidMemoriaRollout) {
		t.Fatalf("expected BindD2Report mismatch error, got %v", err)
	}

	// Strict file loader: valid file passes; symlink, unknown field, duplicate key, trailing JSON fail.
	dir := t.TempDir()
	raw, _ := json.Marshal(c5)
	goodPath := filepath.Join(dir, "rollout.json")
	if err := os.WriteFile(goodPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if loaded, err := LoadMemoriaRolloutConfigFile(goodPath); err != nil || loaded.RolloutID != c5.RolloutID {
		t.Fatalf("LoadMemoriaRolloutConfigFile: err=%v loaded=%+v", err, loaded)
	}
	linkPath := filepath.Join(dir, "link.json")
	if err := os.Symlink(goodPath, linkPath); err != nil {
		t.Fatal(err)
	}
	unkPath := filepath.Join(dir, "unk.json")
	_ = os.WriteFile(unkPath, []byte(`{"schema_version":"memoria-duration-up-rollout-v1","extra":1}`), 0600)
	dupPath := filepath.Join(dir, "dup.json")
	_ = os.WriteFile(dupPath, []byte(strings.Replace(string(raw), `"enabled":false`, `"enabled":true,"enabled":false`, 1)), 0600)
	trailPath := filepath.Join(dir, "trail.json")
	_ = os.WriteFile(trailPath, append(raw, []byte(" {}")...), 0600)
	for _, p := range []string{linkPath, unkPath, dupPath, trailPath, filepath.Join(dir, "missing.json")} {
		if _, err := LoadMemoriaRolloutConfigFile(p); !errors.Is(err, ErrInvalidMemoriaRollout) {
			t.Fatalf("expected error loading %s, got %v", p, err)
		}
	}
}

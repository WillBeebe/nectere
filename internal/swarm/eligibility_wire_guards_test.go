package swarm

import (
	"context"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type wireGuardHostLS struct {
	lsclient.API
}

func (w wireGuardHostLS) DriverMeta() harness.Meta {
	return harness.Meta{Name: harness.HostAntigravity, Connected: true}
}

func wireGuardGoogleOpenAIModels(googlePct, openaiPct int) []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{ModelEnum: "gemini-2-5-pro", Label: "Gemini 2.5 Pro", BucketID: "b-goog", QuotaKnown: true, QuotaPct: float64(googlePct)},
		{ModelEnum: "flash-lite", Label: "Flash Lite", BucketID: "b-goog-lite", QuotaKnown: true, QuotaPct: float64(googlePct)},
		{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", BucketID: "b-oai", QuotaKnown: true, QuotaPct: float64(openaiPct)},
		{ModelEnum: "gpt-6-1-terra", Label: "GPT-6.1 Terra", BucketID: "b-oai-lite", QuotaKnown: true, QuotaPct: float64(openaiPct)},
	}
}

func TestEligibilityWireGuards_GateWorkerBucketHardPinAndFallback(t *testing.T) {
	t.Run("hard_pinned_skips_secondary_spillover", func(t *testing.T) {
		h := newCascadeHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		h.mgr.ls = wireGuardHostLS{API: h.mgr.ls}
		models := wireGuardGoogleOpenAIModels(100, 0)
		h.ls.setModels(models)
		h.mgr.bucketCtrl.UpdateFromModels(models)
		h.mgr.quotaCtrl.UpdateFromModels(models)

		f := h.initSwarm("coord-wg-pin", "wire guard pin", "edit package", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := f.spawn("w-pin", RoleWorker, "gpt-6-3-astra", parked)
		f.task("t_pin", "edit file", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/a.go"} })

		ls := f.live()
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.ModelEnum = "gpt-6-3-astra"
			m.ModelLabel = "GPT-6.3 Astra"
			m.ModelRequested = "gpt-6-3-astra"
			m.ModelFamily = "openai"
			m.ProviderFamily = "openai"
			m.BucketID = "b-oai"
			m.ExplicitModelPin = true
			m.AllowSpillover = false
		})
		chosen := ls.aggregate.Member(w.Name)
		if h.mgr.isCodexMember(chosen) {
			t.Fatal("expected non-Codex member so hard-pin guard is exercised")
		}
		_, _, switched, blocked := h.mgr.gateWorkerBucketForDispatchLocked(ls, chosen, "t_pin")
		gotEnum := chosen.ModelEnum
		ls.mu.Unlock()

		if !h.mgr.bucketCtrl.IsBucketFrozen("b-oai") && !h.mgr.quotaCtrl.IsFrozen("openai") {
			t.Fatal("expected openai bucket or family frozen for non-vacuous test")
		}
		if !blocked || switched || gotEnum != "gpt-6-3-astra" {
			t.Fatalf("hard-pinned worker must stay blocked without spillover: blocked=%v switched=%v enum=%q", blocked, switched, gotEnum)
		}
	})

	t.Run("eligible_spillover_emits_identity_meta", func(t *testing.T) {
		h := newCascadeHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		h.mgr.ls = wireGuardHostLS{API: h.mgr.ls}
		seed := wireGuardGoogleOpenAIModels(100, 0)
		h.mgr.quotaCtrl.UpdateFromModels(seed)
		spillAlias := SpilloverModel("gpt-6-3-astra", "", h.mgr.quotaCtrl)
		if spillAlias == "" {
			t.Skip("active model profile exposes no spillover alias for openai -> google")
		}
		sEnum, sLabel, _, _, sOK := CanonicalModelSpec(spillAlias)
		if !sOK {
			t.Fatalf("CanonicalModelSpec(%q) failed", spillAlias)
		}
		models := append(seed, lsclient.ModelInfo{
			ModelEnum: sEnum, Label: sLabel, AliasHints: []string{spillAlias},
			BucketID: "b-goog", QuotaKnown: true, QuotaPct: 100,
		})
		h.ls.setModels(models)
		h.mgr.bucketCtrl.UpdateFromModels(models)
		h.mgr.quotaCtrl.UpdateFromModels(models)

		f := h.initSwarm("coord-wg-meta", "wire guard meta", "edit package", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := f.spawn("w-meta", RoleWorker, "gpt-6-3-astra", parked)
		f.task("t_meta", "edit file", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/m.go"} })

		ls := f.live()
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.ModelEnum = "gpt-6-3-astra"
			m.ModelLabel = "GPT-6.3 Astra"
			m.ModelRequested = "gpt-6-3-astra"
			m.ModelFamily = "openai"
			m.ProviderFamily = "openai"
			m.BucketID = "b-oai"
			m.ExplicitModelPin = false
			m.AllowSpillover = true
		})
		chosen := ls.aggregate.Member(w.Name)
		if h.mgr.isCodexMember(chosen) {
			t.Fatal("expected non-Codex member so secondary spillover is exercised")
		}
		bid, fam, switched, blocked := h.mgr.gateWorkerBucketForDispatchLocked(ls, chosen, "t_meta")
		ls.mu.Unlock()

		if blocked || !switched {
			t.Fatalf("expected eligible spillover switch: blocked=%v switched=%v bid=%q fam=%q", blocked, switched, bid, fam)
		}
		entries, _, rErr := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
		noErr(t, rErr, "ReadBoard")
		foundMeta := false
		for _, e := range entries {
			if e.Action == "model_cascaded" && e.TaskName == "t_meta" {
				if e.Meta["from_enum"] != "gpt-6-3-astra" || e.Meta["member_public_id"] == "" || e.Meta["member_conv_id"] == "" {
					t.Fatalf("model_cascaded missing identity metadata: %+v", e.Meta)
				}
				foundMeta = true
				break
			}
		}
		if !foundMeta {
			t.Fatalf("expected model_cascaded board entry with identity metadata (entries=%d)", len(entries))
		}
	})

	t.Run("ineligible_fallback_spillover_rejected", func(t *testing.T) {
		h := newCascadeHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		h.mgr.ls = wireGuardHostLS{API: h.mgr.ls}
		// Live catalog exposes only explorer-only / review-specialist as alternatives so
		// any fallback resolution fails write-worker eligibility (isFallback=true).
		models := []lsclient.ModelInfo{
			{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", BucketID: "b-oai", QuotaKnown: true, QuotaPct: 0},
			{ModelEnum: "gemini-2-5-pro", Label: "Gemini 2.5 Pro", BucketID: "b-goog", QuotaKnown: true, QuotaPct: 0},
			{ModelEnum: "review-specialist", Label: "Review Specialist", BucketID: "b-rev", QuotaKnown: true, QuotaPct: 100},
			{ModelEnum: "explorer-only", Label: "Explorer Only", BucketID: "b-exp", QuotaKnown: true, QuotaPct: 100},
		}
		h.ls.setModels(models)
		h.mgr.bucketCtrl.UpdateFromModels(models)
		h.mgr.quotaCtrl.UpdateFromModels(models)
		h.mgr.quotaCtrl.Record429("openai")
		h.mgr.quotaCtrl.Record429("openai")

		f := h.initSwarm("coord-wg-fb", "wire guard fallback", "edit package", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		w := f.spawn("w-fb", RoleWorker, "gpt-6-3-astra", parked)
		f.task("t_fb", "write package code", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/b.go"} })

		ls := f.live()
		ls.mu.Lock()
		editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
			m.ModelEnum = "gpt-6-3-astra"
			m.ModelLabel = "GPT-6.3 Astra"
			m.ModelRequested = "gpt-6-3-astra"
			m.ModelFamily = "openai"
			m.ProviderFamily = "openai"
			m.BucketID = "b-oai"
			m.ExplicitModelPin = false
			m.AllowSpillover = true
		})
		chosen := ls.aggregate.Member(w.Name)
		if h.mgr.isCodexMember(chosen) {
			t.Fatal("expected non-Codex member so fallback eligibility check is exercised")
		}
		_, _, switched, blocked := h.mgr.gateWorkerBucketForDispatchLocked(ls, chosen, "t_fb")
		gotEnum := chosen.ModelEnum
		ls.mu.Unlock()

		if !blocked || switched || gotEnum != "gpt-6-3-astra" {
			t.Fatalf("ineligible spillover fallback must be rejected: blocked=%v switched=%v enum=%q", blocked, switched, gotEnum)
		}
	})
}

func TestEligibilityWireGuards_LineageDispatchAndPoolEligibility(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	// Use non-Codex driver so triggerDeferredDispatches exercises the 3P restore path.
	h.mgr.ls = wireGuardHostLS{API: h.mgr.ls}
	f := h.initSwarm("coord-wg-lin", "wire guard lineage", "edit package", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w-lin", RoleWorker, "gpt-6-3-astra", parked)
	vDenied := f.spawn("v-denied", RoleVerifier, "gemini-2-5-pro", parked)
	vAllow := f.spawn("v-allow", RoleVerifier, "gemini-2-5-pro", parked)
	f.task("t_lin", "review code change", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/lin.go"} })

	// Mixed catalog: healthy eligible OpenAI model alongside prohibited explorer-only
	// so neither autoscale nor deferred restore exits early on an empty filtered catalog.
	mixedModels := []lsclient.ModelInfo{
		{ModelEnum: "explorer-only", Label: "Explorer Only", BucketID: "b-exp", QuotaKnown: true, QuotaPct: 90},
		{ModelEnum: "gpt-6-3-astra", Label: "GPT-6.3 Astra", AliasHints: []string{"gpt-6-3-astra"}, BucketID: "b-oai", QuotaKnown: true, QuotaPct: 90},
	}
	h.ls.setModels(mixedModels)
	h.mgr.bucketCtrl.UpdateFromModels(mixedModels)

	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, vDenied.Name, func(m *MemberRecord) {
		m.FallbackFrom3P = true
		m.OriginalModel = "explorer-only"
		m.State = MemberStateWaiting
	})
	editMemberFixtureLocked(ls, vAllow.Name, func(m *MemberRecord) {
		m.FallbackFrom3P = true
		m.OriginalModel = "gpt-6-3-astra"
		m.State = MemberStateWaiting
	})
	eligOpts := ls.eligibilityOptionsLocked(nil)
	reviewWork := modelGuideWork(RoleVerifier, "", true)
	reqAuto := h.mgr.buildLocalVerifierAutoScaleCascadeRequest("explorer-only", reviewWork, eligOpts)
	reqRestore := h.mgr.buildDeferredRestoreCascadeRequestLocked(ls, ls.aggregate.Member(vDenied.Name), h.mgr.CongestionSnapshot())
	if h.mgr.isCodexMember(ls.aggregate.Member(vAllow.Name)) {
		ls.mu.Unlock()
		t.Fatal("expected non-Codex driver so deferred restore runs")
	}
	ls.mu.Unlock()

	// 0. Both extracted request builders set ModelsExplicit and GuideAllowed rejecting prohibited aliases.
	if !reqAuto.ModelsExplicit || reqAuto.GuideAllowed == nil {
		t.Fatalf("autoscale request missing ModelsExplicit/GuideAllowed: explicit=%v hasGuide=%v", reqAuto.ModelsExplicit, reqAuto.GuideAllowed != nil)
	}
	if reqAuto.GuideAllowed("explorer-only", "Explorer Only", "explorer-only") {
		t.Fatal("autoscale GuideAllowed must reject explorer-only")
	}
	if !reqAuto.GuideAllowed("gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra") {
		t.Fatal("autoscale GuideAllowed must allow eligible gpt-6-3-astra")
	}
	if !reqRestore.ModelsExplicit || reqRestore.GuideAllowed == nil {
		t.Fatalf("deferred restore request missing ModelsExplicit/GuideAllowed: explicit=%v hasGuide=%v", reqRestore.ModelsExplicit, reqRestore.GuideAllowed != nil)
	}
	if reqRestore.GuideAllowed("explorer-only", "Explorer Only", "explorer-only") {
		t.Fatal("deferred restore GuideAllowed must reject explorer-only")
	}
	if !reqRestore.GuideAllowed("gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra") {
		t.Fatal("deferred restore GuideAllowed must allow eligible gpt-6-3-astra")
	}

	// 1. isLocalVerifierAutoScaleBlockedForSwarm on mixed catalog:
	//    - eligible OpenAI verifier is unblocked (positive control),
	//    - prohibited alias is blocked,
	//    - unmatched/erroring alias fails closed (blocked on any resolver error/empty result).
	if h.mgr.isLocalVerifierAutoScaleBlockedForSwarm(ls, "openai", "gpt-6-3-astra", "b-oai", mixedModels) {
		t.Fatal("expected auto-scale allowed for eligible openai model in mixed catalog")
	}
	if !h.mgr.isLocalVerifierAutoScaleBlockedForSwarm(ls, "google", "explorer-only", "b-exp", mixedModels) {
		t.Fatal("expected auto-scale blocked for prohibited explorer-only model in mixed catalog")
	}
	if !h.mgr.isLocalVerifierAutoScaleBlockedForSwarm(ls, "openai", "nonexistent-model-alias", "b-oai", mixedModels) {
		t.Fatal("expected auto-scale to fail closed for unknown alias in mixed catalog")
	}

	// 2. triggerDeferredDispatches on mixed catalog with non-Codex driver:
	//    - positive control restores eligible gpt-6-3-astra,
	//    - denied explorer-only stays on fallback without restoring.
	h.mgr.triggerDeferredDispatches(context.Background())
	st := f.state()
	vAllowAfter := st.Members[vAllow.Name]
	if vAllowAfter.FallbackFrom3P || vAllowAfter.ModelEnum != "gpt-6-3-astra" {
		t.Fatalf("triggerDeferredDispatches failed positive restore control for eligible openai model: %+v", vAllowAfter)
	}
	vDeniedAfter := st.Members[vDenied.Name]
	if !vDeniedAfter.FallbackFrom3P || vDeniedAfter.ModelEnum != vDenied.ModelEnum || vDeniedAfter.OriginalModel != "explorer-only" {
		t.Fatalf("triggerDeferredDispatches restored ineligible original model: beforeEnum=%q after=%+v", vDenied.ModelEnum, vDeniedAfter)
	}

	// 3. attachLazyPoolVerifiersLocked excludes ineligible pool verifier for target task.
	tracker := newRootTreeTracker(f.id, RecursionPolicy{}, TreeBudget{MaxTokens: 100000}, time.Now().UTC())
	tracker.UpsertPoolVerifier("pool-wg", poolVerifierInfo{
		Name: "pv-inelig", ConvID: "conv-pv-inelig", PublicID: "pub-pv-inelig",
		ModelEnum: "explorer-only", ModelLabel: "Explorer Only", ModelFamily: "google",
	})
	tracker.UpsertPoolVerifier("pool-wg", poolVerifierInfo{
		Name: "pv-elig", ConvID: "conv-pv-elig", PublicID: "pub-pv-elig",
		ModelEnum: "gpt-6-3-astra", ModelLabel: "GPT-6.3 Astra", ModelFamily: "openai",
	})
	ls.mu.Lock()
	ls.treeTracker = tracker
	ls.aggregate.InstallChildLineage(&SwarmLineage{RootSwarmID: f.id, VerifierPoolSwarmID: "pool-wg"})
	picked := h.mgr.attachLazyPoolVerifiersLocked(ls, w.Name, ls.aggregate.Member(w.Name), ClaimTaskRequest{TaskName: "t_lin", WitnessCount: 2})
	badEnrolled := ls.aggregate.Member("pv-inelig")
	ls.mu.Unlock()
	if badEnrolled != nil || len(picked) != 1 || picked[0] != "pv-elig" {
		t.Fatalf("attachLazyPoolVerifiersLocked enrolled ineligible verifier: picked=%v bad=%v", picked, badEnrolled)
	}
}

func TestEligibilityWireGuards_LifecycleGuardsAndRestoreRollback(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	models := wireGuardGoogleOpenAIModels(100, 100)
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	f := h.initSwarm("coord-wg-lc", "wire guard lifecycle", "edit package", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w-lc", RoleWorker, "gpt-6-3-astra", parked)
	f.task("t_lc", "implement helper", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/lc.go"} })
	ls := f.live()
	now := time.Now().UTC()

	ls.mu.Lock()
	defer ls.mu.Unlock()
	cur := ls.aggregate.Member(w.Name)
	tk := ls.aggregate.Task("t_lc")
	policySHA := modelguide.EligibilityPolicySHA()
	if policySHA == "" {
		t.Fatal("expected active eligibility policy SHA")
	}

	// Missing ModelGuide rejected.
	if _, err := ls.aggregate.AdaptMemberModel(lifecycle.AutomaticModelChange{
		Expected:           lifecycle.ObserveMemberModel(cur),
		Kind:               lifecycle.ModelCascade,
		Requested:          "gemini-2-5-pro",
		Enum:               "gemini-2-5-pro",
		Label:              "Gemini 2.5 Pro",
		Family:             "google",
		EnforceEligibility: true,
		ExpectedPolicySHA:  policySHA,
		PolicySHA:          policySHA,
		Now:                now,
	}); err == nil {
		t.Fatal("expected AdaptMemberModel to reject missing ModelGuide when EnforceEligibility=true")
	}

	// Denied ModelGuide rejected.
	denied := modelguide.Advice{Allowed: false, Reason: "denied_by_test"}
	if _, err := ls.aggregate.SwitchMemberModel(lifecycle.MemberModelSwitch{
		Expected:           lifecycle.ObserveEnrollment(cur),
		Requested:          "gemini-2-5-pro",
		Enum:               "gemini-2-5-pro",
		Label:              "Gemini 2.5 Pro",
		Family:             "google",
		ModelGuide:         &denied,
		PolicySHA:          policySHA,
		ExpectedPolicySHA:  policySHA,
		EnforceEligibility: true,
		Now:                now,
	}); err == nil {
		t.Fatal("expected SwitchMemberModel to reject denied ModelGuide when EnforceEligibility=true")
	}

	// Mismatched PolicySHA rejected.
	mismatchCh := lifecycle.AutomaticModelChange{
		Expected:          lifecycle.ObserveMemberModel(cur),
		Kind:              lifecycle.ModelCascade,
		Requested:         "gemini-2-5-pro",
		Enum:              "gemini-2-5-pro",
		Label:             "Gemini 2.5 Pro",
		Family:            "google",
		ExpectedPolicySHA: "deadbeef",
		Now:               now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, cur, tk, &mismatchCh); err == nil {
		t.Fatal("expected prepareAutomaticModelChangeGuardLocked to reject PolicySHA mismatch")
	}

	// Valid verified guard accepted.
	validCh := lifecycle.AutomaticModelChange{
		Expected:  lifecycle.ObserveMemberModel(cur),
		Kind:      lifecycle.ModelCascade,
		Requested: "gemini-2-5-pro",
		Enum:      "gemini-2-5-pro",
		Label:     "Gemini 2.5 Pro",
		Family:    "google",
		CostTier:  CostTierComplex,
		BucketID:  "b-goog",
		Now:       now,
	}
	if err := prepareAutomaticModelChangeGuardLocked(ls, cur, tk, &validCh); err != nil {
		t.Fatalf("prepareAutomaticModelChangeGuardLocked unexpected error: %v", err)
	}
	if !validCh.EnforceEligibility || validCh.ModelGuide == nil || !validCh.ModelGuide.Allowed || validCh.PolicySHA != policySHA {
		t.Fatalf("unexpected prepared guard: %+v", validCh)
	}
	if _, err := ls.aggregate.AdaptMemberModel(validCh); err != nil {
		t.Fatalf("AdaptMemberModel rejected valid prepared guard: %v", err)
	}

	// restoreMemberModelLocked refuses ineligible prior model and preserves current model.
	ls.dirtySet.Reset()
	ineligPrev := cloneMember(cur)
	ineligPrev.ModelEnum = "explorer-only"
	ineligPrev.ModelLabel = "Explorer Only"
	ineligPrev.ModelRequested = "explorer-only"
	ineligPrev.ModelFamily = "google"
	ineligPrev.ProviderFamily = "google"
	afterRefused := restoreMemberModelLocked(ls, ineligPrev, now.Add(time.Second))
	if afterRefused == nil || afterRefused.ModelEnum != "gemini-2-5-pro" {
		t.Fatalf("restoreMemberModelLocked must refuse ineligible prior model, got %+v", afterRefused)
	}
	if len(ls.dirtySet.Members) != 0 {
		t.Fatalf("restoreMemberModelLocked must not mark dirtySet when refusing ineligible rollback: %v", ls.dirtySet.Members)
	}

	// restoreMemberModelLocked accepts eligible prior model and marks member dirty.
	eligPrev := cloneMember(cur)
	eligPrev.ModelEnum = "gpt-6-3-astra"
	eligPrev.ModelLabel = "GPT-6.3 Astra"
	eligPrev.ModelRequested = "gpt-6-3-astra"
	eligPrev.ModelFamily = "openai"
	eligPrev.ProviderFamily = "openai"
	eligPrev.BucketID = "b-oai"
	afterOK := restoreMemberModelLocked(ls, eligPrev, now.Add(2*time.Second))
	if afterOK == nil || afterOK.ModelEnum != "gpt-6-3-astra" {
		t.Fatalf("restoreMemberModelLocked failed to restore eligible prior model, got %+v", afterOK)
	}
	if _, marked := ls.dirtySet.Members[w.Name]; !marked {
		t.Fatalf("restoreMemberModelLocked should mark member dirty on successful rollback: %v", ls.dirtySet.Members)
	}
}

func TestEligibilityWireGuards_TurnLoopEscalationAndExplicitCatalog(t *testing.T) {
	t0 := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(t0), withStoppedPromptSupervisor(), withStoppedWaker())
	ctrl, err := h.mgr.EnableTurnLoop(context.Background(), TurnLoopConfig{
		DBPath:           filepath.Join(t.TempDir(), "tl-wg.sqlite"),
		Clock:            contract.NewFakeClock(t0, "boot"),
		HostRuntime:      contract.RuntimeCodex,
		DriverHooksWired: true,
		DisableAutoHooks: true,
	})
	noErr(t, err, "EnableTurnLoop")

	models := wireGuardGoogleOpenAIModels(100, 100)
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	f := h.initSwarm("coord-wg-tl", "wire guard turnloop", "edit package", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w-tl", RoleWorker, "gpt-6-3-astra", parked)
	f.task("t_tl", "write code", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/tl.go"} })
	f.claim("t_tl", w.Name)

	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum = "review-specialist"
		m.ModelLabel = "Review Specialist"
		m.ModelRequested = "review-specialist"
		m.ModelFamily = "google"
		m.ProviderFamily = "google"
		m.State = MemberStateWorking
	})
	ls.mu.Unlock()

	// GuardMemberTurn with explicit empty catalog must return non-Keep escalation without reloading.
	gRes := h.mgr.GuardMemberTurn(context.Background(), f.id, w.Name, "t_tl", WithGuardModelsExplicit([]lsclient.ModelInfo{}))
	if gRes.Action == QuotaGuardActionKeep || gRes.Action == QuotaGuardActionSwitchPool {
		t.Fatalf("expected non-Keep escalation on prohibited model with empty explicit catalog, got %+v", gRes)
	}

	// EvaluateStallWatchdog returns Action=Escalate, ShouldEscalate=true, Stalled=false on prohibited current model.
	wd := h.mgr.EvaluateStallWatchdog(context.Background(), StallWatchdogRequest{
		SwarmID:        f.id,
		MemberName:     w.Name,
		TaskName:       "t_tl",
		Models:         []lsclient.ModelInfo{},
		ModelsExplicit: true,
		Now:            t0,
		SkipAutoSwitch: true,
	})
	if wd.Stalled || !wd.ShouldEscalate || wd.Action != QuotaGuardActionEscalate {
		t.Fatalf("expected non-stalled escalation for prohibited model, got %+v", wd)
	}

	// CheckAndRaceStalledTasks must handle non-OK/ShouldEscalate watchdog results (not ignore because Stalled=false).
	tasksBefore := len(f.state().Tasks)
	ctrl.CheckAndRaceStalledTasks(context.Background(), f.id, f.coordConv)
	stAfter := f.state()
	entries, _, rErr := f.mgr.ReadBoard(f.id, f.coordConv, 0, "", "", "", 100)
	noErr(t, rErr, "ReadBoard")
	triggered := len(stAfter.Tasks) > tasksBefore
	for _, e := range entries {
		if strings.Contains(e.Action, "racer") || strings.Contains(e.Action, "stall") {
			triggered = true
			break
		}
	}
	if !triggered {
		t.Fatalf("CheckAndRaceStalledTasks ignored non-stalled escalation watchdog result (tasks=%d -> %d, board=%d)", tasksBefore, len(stAfter.Tasks), len(entries))
	}
}

func TestEligibilityWireGuards_LockedRemoteProgressNoTryRLockMiss(t *testing.T) {
	now := time.Date(2026, 12, 29, 12, 30, 0, 0, time.UTC)
	h := newCascadeHarness(t, withStoppedPromptSupervisor(), withTiming(time.Hour, time.Hour))
	h.mgr.SetLineageClockForTests(func() time.Time { return now })
	models := wireGuardGoogleOpenAIModels(100, 100)
	h.ls.setModels(models)
	h.mgr.bucketCtrl.UpdateFromModels(models)

	f := h.initSwarm("coord-wg-rp", "wire guard remote", "edit package", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w-rem", RoleWorker, "gpt-6-3-astra", parked)
	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, w.Name, func(m *MemberRecord) {
		m.Transport = TransportComlink
		m.ComlinkPeer = "peer-wg"
	})
	ls.mu.Unlock()
	f.task("t_rp", "edit remote package", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/rp.go"} })
	f.claim("t_rp", w.Name, func(r *ClaimTaskRequest) { r.SuppressWake = true })

	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID: f.id, MemberName: w.Name, TaskName: "t_rp", Generation: 1,
		Peer: "peer-wg", Status: "CASCADE_RUN_STATUS_RUNNING",
		CurrentModelEnum: "gpt-6-3-astra", PolicySHA: modelguide.EligibilityPolicySHA(),
		ModelAttestation: "att-wg-1", StepCount: 2, ObservedAt: now, ReceivedAt: now,
		Usage: &lsclient.TokenUsage{InputTokens: 50},
	})

	// Hold ls.mu.RLock concurrently from two goroutines; locked helpers must succeed without TryRLock miss.
	var wg sync.WaitGroup
	errs := make(chan string, 4)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ls.mu.RLock()
			defer ls.mu.RUnlock()
			if !h.mgr.dynamicModel.hasFreshRemoteProgressLocked(ls, f.id, w.Name) {
				errs <- "hasFreshRemoteProgressLocked returned false under concurrent RLock"
			}
			if _, ok := h.mgr.dynamicModel.latestFreshRemoteProgressForTaskLocked(ls, f.id, w.Name, "t_rp", 1); !ok {
				errs <- "latestFreshRemoteProgressForTaskLocked returned false under concurrent RLock"
			}
		}()
	}
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Fatal(msg)
	}
}

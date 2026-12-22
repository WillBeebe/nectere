package swarm

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestEscalationJump_MultiFileConcurrencyClassifier(t *testing.T) {
	if HasMultiFileOwnedScope([]string{"a.go", "b.go"}) {
		t.Fatal("2 distinct paths without dir glob must not satisfy HasMultiFileOwnedScope")
	}
	if !HasMultiFileOwnedScope([]string{"a.go", "b.go", "c.go"}) {
		t.Fatal("3 distinct paths must satisfy HasMultiFileOwnedScope")
	}
	if !HasMultiFileOwnedScope([]string{"internal/swarm/**"}) {
		t.Fatal("recursive dir glob /** must satisfy HasMultiFileOwnedScope")
	}
	if !HasMultiFileOwnedScope([]string{"."}) {
		t.Fatal("sanitized root glob '.' must satisfy HasMultiFileOwnedScope")
	}
	if HasMultiFileOwnedScope([]string{"a.go", "./a.go", "b.go"}) {
		t.Fatal("duplicate normalized paths < 3 must not satisfy HasMultiFileOwnedScope")
	}

	for _, sig := range []struct {
		name, purpose string
	}{
		{"t1", "Improve Go concurrency scheduling"},
		{"t2", "Implement lock-free ring buffer"},
		{"t3", "Fix data race in state cache"},
		{"t4", "Protect map with mutex"},
		{"t5", "Use atomic counter for leases"},
		{"t6", "Add HA leader failover"},
		{"t7", "Verify Raft consensus commit"},
		{"t8", "Wire WAL replication pipeline"},
		{"t9", "Port multi-lane comlink bridge"},
		{"t10", "Harden cross-host federation"},
	} {
		if !HasConcurrencySignal(sig.name, sig.purpose, "") {
			t.Fatalf("expected HasConcurrencySignal(%q, %q) = true", sig.name, sig.purpose)
		}
		if !IsMultiFileConcurrencyTask(sig.name, sig.purpose, "", []string{"pkg/sub/**"}, nil) {
			t.Fatalf("expected IsMultiFileConcurrencyTask(%q, dir/**) = true", sig.name)
		}
		if IsMultiFileConcurrencyTask(sig.name, sig.purpose, "", []string{"pkg/one.go", "pkg/two.go"}, nil) {
			t.Fatalf("expected IsMultiFileConcurrencyTask(%q, 2 files) = false", sig.name)
		}
	}

	for _, nonSig := range []struct {
		name, purpose string
	}{
		{"trace_ui", "Trace button alignment and share state"},
		{"hash_doc", "Document phase transitions cleanly"},
		{"refactor_cli", "Refactor flag parsing across modules"},
	} {
		if HasConcurrencySignal(nonSig.name, nonSig.purpose, "") {
			t.Fatalf("expected HasConcurrencySignal(%q, %q) = false", nonSig.name, nonSig.purpose)
		}
		if IsMultiFileConcurrencyTask(nonSig.name, nonSig.purpose, "", []string{"a.go", "b.go", "c.go"}, nil) {
			t.Fatalf("expected IsMultiFileConcurrencyTask(%q, non-concurrency) = false", nonSig.name)
		}
	}

	// Read-only / scout tasks remain trivial, standard mutating stay standard, mutating concurrency stays unset for CreateTask classification.
	wantEq(t, SuggestAutoTaskCostTier("scout_comlink", "Audit comlink peers", false), CostTierTrivial, "scout_comlink")
	wantEq(t, SuggestAutoTaskCostTier("fix_race", "Fix atomic race", true), CostTierTrivial, "readonly concurrency")
	wantEq(t, SuggestAutoTaskCostTier("impl_ha", "Implement HA replication", false), "", "mutating HA replication")
	wantEq(t, SuggestAutoTaskCostTier("port_comlink", "Port comlink lanes", false), "", "mutating comlink")
	wantEq(t, SuggestAutoTaskCostTier("patch_helper", "Patch formatting helper", false), CostTierStandard, "ordinary mutating")
}

func TestEscalationJump_SelectNextVerticalRung_JumpToCeiling(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)

	t.Run("public_default_catalog", func(t *testing.T) {
		cat := makePublicDefaultTestCatalog(now)
		catBC := newBucketCtrlAt(now, cat)
		// R1 -> R4 Pro Max ceiling directly.
		al, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentRequested: "flash-lite", CurrentEnum: "flash-lite", Role: RoleWorker,
			JumpToCeiling: true, Models: cat, Buckets: catBC,
		})
		wantTrue(t, ok && al == "pro-max" && en == "pro-max" && fam == "google",
			"R1->ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

		// R2 -> R4 Pro Max ceiling directly.
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentRequested: "flash", CurrentEnum: "flash", Role: RoleWorker,
			JumpToCeiling: true, Models: cat, Buckets: catBC,
		})
		wantTrue(t, ok && al == "pro-max" && en == "pro-max" && fam == "google",
			"R2->ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

		// MaxRank=3 caps jump-to-ceiling at R3 Pro.
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentRequested: "flash-lite", CurrentEnum: "flash-lite", Role: RoleWorker,
			MaxRank: 3, JumpToCeiling: true, Models: cat, Buckets: catBC,
		})
		wantTrue(t, ok && al == "pro" && en == "pro" && fam == "google",
			"MaxRank=3 got (%q,%q,%q,%v)", al, en, fam, ok)

		// Verifier Google jumps R2 -> R4 Pro Max.
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentRequested: "flash", CurrentEnum: "flash", Role: RoleVerifier, QuotaClass: QuotaClassVerifier,
			JumpToCeiling: true, Models: cat, Buckets: catBC,
		})
		wantTrue(t, ok && al == "pro-max" && en == "pro-max" && fam == "google",
			"verifier Google R2->ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

		// Verifier Anthropic jumps opus-low -> opus-max ceiling in public_default.
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentRequested: "opus-low", CurrentEnum: "opus-low", Role: RoleVerifier, QuotaClass: QuotaClassVerifier,
			JumpToCeiling: true, Models: cat, Buckets: catBC,
		})
		wantTrue(t, ok && al == "opus-max" && en == "opus-max" && fam == "anthropic",
			"verifier Anth R2->ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

		// Offline (Models=nil) still jumps directly to pro-max.
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentRequested: "flash-lite", Role: RoleWorker, JumpToCeiling: true,
		})
		wantTrue(t, ok && al == "pro-max" && en == "pro-max" && fam == "google",
			"offline public_default jump got (%q,%q,%q,%v)", al, en, fam, ok)
	})

	t.Run("synthetic_profile_quota_health_and_custom_ladder", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)

		// Healthy catalog: R1 -> R4 Pro Max/Pro Next directly, vs JumpToCeiling=false single step -> R2 Flash Next.
		healthy := makeFullCascadeTestCatalog(now)
		healthyBC := newBucketCtrlAt(now, healthy)
		al, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, JumpToCeiling: true, Models: healthy, Buckets: healthyBC,
		})
		wantTrue(t, ok && al == "pro-next" && en == synthCodeProNext && fam == "google", "synth R1->ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

		alStep, enStep, _, _, _, _, okStep := SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, JumpToCeiling: false, Models: healthy, Buckets: healthyBC,
		})
		wantTrue(t, okStep && alStep == "flash-next" && enStep == synthCodeFlashNext, "single-step control got (%q,%q,%v)", alStep, enStep, okStep)

		// Google R4 exhausted/disabled with 3P > 40% overflows to R4 Anthropic ceiling; with 3P <= 40% reserve falls back to healthy R3 Google Alpha High.
		noR4With3POverflow := makeCatalogWith(now, map[string]float64{synthBucketProNext: 0, synthBucket3P: 50}, synthCodeAlphaXHigh, synthCodeBetaXHigh)
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, JumpToCeiling: true, Models: noR4With3POverflow, Buckets: newBucketCtrlAt(now, noR4With3POverflow),
		})
		wantTrue(t, ok && al == "opus-high" && en == synthCodeOpusHigh && fam == "anthropic",
			"R4 3P overflow fallback got (%q,%q,%q,%v)", al, en, fam, ok)

		noR4 := makeCatalogWith(now, map[string]float64{synthBucketProNext: 0, synthBucket3P: 35}, synthCodeAlphaXHigh, synthCodeBetaXHigh)
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, JumpToCeiling: true, Models: noR4, Buckets: newBucketCtrlAt(now, noR4),
		})
		wantTrue(t, ok && al == "alpha-high" && en == synthCodeAlphaHigh && fam == "google",
			"quota fallback got (%q,%q,%q,%v)", al, en, fam, ok)

		// R4 Google congested/degraded (with 3P <= 40% reserve) while R3 Alpha High is healthy -> healthy-first picks R3 Alpha High over degraded R4.
		degradedR4Cat := makeCatalogWith(now, map[string]float64{synthBucket3P: 35}, synthCodeAlphaXHigh, synthCodeBetaXHigh)
		congR4 := mkCong(false,
			poolRow{enum: synthCodeProNext, pool: synthBucketProNext, bucket: synthBucketProNext, deg: 0.9},
			poolRow{enum: synthCodeProOrch, pool: synthBucketProNext, bucket: synthBucketProNext, deg: 0.9},
		)
		al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, JumpToCeiling: true, Models: degradedR4Cat, Buckets: newBucketCtrlAt(now, degradedR4Cat), Congestion: congR4,
		})
		wantTrue(t, ok && al == "alpha-high" && en == synthCodeAlphaHigh,
			"healthy-first R3 over degraded R4 got (%q,%q,%v)", al, en, ok)

		// All R4/R3/R2 healthy Google unavailable, only degraded R4 -> degraded fallback still picks R4 Pro Next.
		onlyDegradedR4 := []lsclient.ModelInfo{
			{Label: "Gemini 3.5 Flash Lite", ModelEnum: synthCodeLite, BucketID: synthBucketLite, QuotaKnown: true, QuotaPct: 90},
			{Label: "Gemini Pro Next", ModelEnum: synthCodeProNext, BucketID: synthBucketProNext, QuotaKnown: true, QuotaPct: 70},
		}
		al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, JumpToCeiling: true, Models: onlyDegradedR4, Buckets: newBucketCtrlAt(now, onlyDegradedR4), Congestion: congR4,
		})
		wantTrue(t, ok && al == "pro-next" && en == synthCodeProNext,
			"degraded R4 fallback got (%q,%q,%v)", al, en, ok)

		// MaxRank=3 caps jump-to-ceiling at R3 even when Pro Next is healthy.
		al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, Role: RoleWorker, MaxRank: 3, JumpToCeiling: true, Models: healthy, Buckets: healthyBC,
		})
		wantTrue(t, ok && al == "alpha-high" && en == synthCodeAlphaHigh,
			"synth MaxRank=3 got (%q,%q,%v)", al, en, ok)

		// Anthropic verifier opus-low jumps to opus-max ceiling.
		al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeOpusLow, Role: RoleVerifier, QuotaClass: QuotaClassVerifier,
			JumpToCeiling: true, Models: healthy, Buckets: healthyBC,
		})
		wantTrue(t, ok && al == "opus-max" && en == synthCodeOpusMax && fam == "anthropic",
			"synth Anth verifier ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

		// CustomLadder jump-to-ceiling picks highest healthy rung <= MaxRank.
		ladder := []string{"flash-lite", "flash-next", "alpha-high", "pro-next"}
		al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, CustomLadder: ladder, JumpToCeiling: true, Models: healthy, Buckets: healthyBC,
		})
		wantTrue(t, ok && al == "pro-next" && en == synthCodeProNext, "custom ladder ceiling got (%q,%q,%v)", al, en, ok)

		al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, CustomLadder: ladder, MaxRank: 3, JumpToCeiling: true, Models: healthy, Buckets: healthyBC,
		})
		wantTrue(t, ok && al == "alpha-high" && en == synthCodeAlphaHigh, "custom ladder MaxRank=3 got (%q,%q,%v)", al, en, ok)

		al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
			CurrentEnum: synthCodeLite, CustomLadder: ladder, JumpToCeiling: true, Models: healthy, Buckets: healthyBC, Congestion: congR4,
		})
		wantTrue(t, ok && al == "alpha-high" && en == synthCodeAlphaHigh, "custom ladder healthy-first got (%q,%q,%v)", al, en, ok)
	})
}

func TestEscalationJump_Codex_JumpToCeilingAndWidthNoDowngrade(t *testing.T) {
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	models := makeCodexTestCatalog(now)
	bc := newBucketCtrlAt(now, models)

	// R1 -> R4 gpt-5.4 ceiling directly.
	al, en, _, fam, _, _, ok := SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "gpt-5.1-codex-mini", Role: RoleWorker, JumpToCeiling: true, Models: models, Buckets: bc,
	})
	wantTrue(t, ok && al == "gpt-5.4" && en == "gpt-5.4" && fam == "openai",
		"codex R1->ceiling got (%q,%q,%q,%v)", al, en, fam, ok)

	// MaxRank=3 caps at gpt-5.3-codex.
	al, en, _, fam, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "gpt-5.1-codex-mini", Role: RoleWorker, MaxRank: 3, JumpToCeiling: true, Models: models, Buckets: bc,
	})
	wantTrue(t, ok && al == "gpt-5.3-codex" && en == "gpt-5.3-codex" && fam == "openai",
		"codex MaxRank=3 got (%q,%q,%q,%v)", al, en, fam, ok)

	// Degraded gpt-5.4 falls back to healthy R3 gpt-5.3-codex.
	cong := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"GPT-5.4": {ServingPool: "openai", DegradedArmShare: 0.9},
		},
	}
	al, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentEnum: "gpt-5.1-codex-mini", Role: RoleWorker, JumpToCeiling: true, Models: models, Buckets: bc, Congestion: cong,
	})
	wantTrue(t, ok && al == "gpt-5.3-codex" && en == "gpt-5.3-codex",
		"codex healthy-first over degraded R4 got (%q,%q,%v)", al, en, ok)

	// Offline Codex (Models=nil) declines escalation rather than relying on hardcoded model pins.
	_, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentRequested: "gpt-5.1-codex-mini", Role: RoleWorker, JumpToCeiling: true,
	})
	wantTrue(t, !ok, "offline codex ceiling unexpectedly selected %q", en)
	_, en, _, _, _, _, ok = SelectNextVerticalRung(VerticalEscalationRequest{
		CurrentRequested: "gpt-5.1-codex-mini", Role: RoleWorker, MaxRank: 3, JumpToCeiling: true,
	})
	wantTrue(t, !ok, "offline codex MaxRank=3 unexpectedly selected %q", en)

	// Width >= 6 downgrade vs NoWidthDowngrade protection on Codex ResolveModelWithCascadeFromModels.
	decDown, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "pro", Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 6, NoWidthDowngrade: false, AllowSpillover: true, Now: now,
	})
	noErr(t, err, "codex width=6 downgrade")
	wantEq(t, decDown.Resolved.Enum, "gpt-5.2-codex", "non-concurrency complex width>=6")

	decKeep, err := ResolveModelWithCascadeFromModels(models, CascadeRequest{
		Requested: "pro", Role: RoleWorker, CostTier: CostTierComplex, WorkerWidth: 6, NoWidthDowngrade: true, AllowSpillover: true, Now: now,
	})
	noErr(t, err, "codex width=6 NoWidthDowngrade")
	wantEq(t, decKeep.Resolved.Enum, "gpt-5.3-codex", "concurrency NoWidthDowngrade width>=6")
}

func TestEscalationJump_Gen1ToGen2BlockingDissentAutoRework(t *testing.T) {
	t.Run("public_default_complex_jumps_to_pro_max_and_blocks_gen2_anneal", func(t *testing.T) {
		h := newCascadeHarness(t)
		h.ls.setModels(makePublicDefaultTestCatalog(time.Now()))
		f := h.initSwarm("conv-esc-pub", "Jump Ceiling Public", "Complex dissent jump", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoEscalate, r.MaxAutoRework = true, boolPtr(true), 2
			r.AutoDispatch = boolPtr(false)
			r.AnnealingMode = AnnealingModeBalanced
		})
		spawnParked(f, "w1", RoleWorker, "flash-lite", func(r *SpawnMemberRequest) { r.AnnealingMode = AnnealingModeBalanced })
		spawnParked(f, "v1", RoleVerifier, "opus-high")
		f.task("t_cplx", "Implement complex scheduler change", func(r *CreateTaskRequest) {
			r.CostTier = CostTierComplex
			r.Witnesses = []string{"v1"}
		})
		f.claim("t_cplx", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		f.report("w1", "t_cplx", "gen1 output")
		rev := f.review("v1", "t_cplx", true, "blocking dissent on gen 1")
		wantTrue(t, rev.Generation == 2 && rev.Status == TaskStatusActive, "expected gen=2 active, got gen=%d status=%s", rev.Generation, rev.Status)

		w1 := f.state().Members["w1"]
		wantEq(t, w1.ModelEnum, "pro-max", "complex gen1->gen2 jump to pro-max")
		wantEq(t, w1.ModelRequested, "pro-max", "complex gen1->gen2 alias")
		wantEq(t, w1.AnnealBlockedGen, uint64(2), "AnnealBlockedGen protects gen 2")

		expectSysEntry(t, f, "model_escalated", func(e BoardEntry) bool {
			return e.Meta["to_alias"] == "pro-max" && e.Meta["jump_to_ceiling"] == "true"
		}, "expected jump_to_ceiling=true model_escalated entry")

		ls := f.live()
		pastCooldown(ls, "w1")
		ls.mu.Lock()
		if m := ls.aggregate.Member("w1"); m != nil {
			m.TasksCompleted = 2
			m.ContractPosted = true
		}
		annealed, _ := h.mgr.tryAnnealMemberModelLocked(ls, ls.aggregate.Member("w1"), "t_cplx", "post_jump_check")
		ls.mu.Unlock()
		wantTrue(t, !annealed, "expected AnnealBlockedGen=2 and concurrency/complex block to prevent gen-2 anneal")
	})

	t.Run("multifile_concurrency_max_rank_cap_and_quota_fallback", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		h := newCascadeHarness(t)
		// MaxRank=3 caps jump-to-ceiling to alpha-high even when pro-next is healthy.
		h.ls.setModels(makeCatalogWith(time.Now(), nil))
		f := h.initSwarm("conv-esc-cap", "Jump MaxRank", "Concurrency dissent jump", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoEscalate, r.MaxAutoRework = true, boolPtr(true), 2
			r.AutoDispatch = boolPtr(false)
			r.Recursion = &RecursionPolicy{MaxCostTierRank: 3}
		})
		spawnParked(f, "w1", RoleWorker, "flash-lite")
		spawnParked(f, "v1", RoleVerifier, "opus-medium")
		// OwnedPaths with /** gets stripped by SanitizePathPattern, so recordSwarmDirGlobTask must retain dir glob classification.
		rec := f.task("t_conc_glob", "Fix federation race condition", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/comlinkbridge/**"}
			r.Witnesses = []string{"v1"}
		})
		wantEq(t, rec.CostTier, CostTierComplex, "dir glob concurrency task auto-classified complex")
		f.claim("t_conc_glob", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		f.report("w1", "t_conc_glob", "gen1 output")
		rev := f.review("v1", "t_conc_glob", true, "race remained")
		wantTrue(t, rev.Generation == 2 && rev.Status == TaskStatusActive, "expected gen=2 active")
		w1 := f.state().Members["w1"]
		wantEq(t, w1.ModelEnum, synthCodeAlphaHigh, "MaxRank=3 capped jump to alpha-high")

		// Quota fallback without MaxRank cap: pro-next exhausted + 3P <= 40% reserve -> falls back to healthy R3 alpha-high.
		hQ := newCascadeHarness(t)
		hQ.ls.setModels(makeCatalogWith(time.Now(), map[string]float64{synthBucketProNext: 0, synthBucket3P: 35}, synthCodeAlphaXHigh, synthCodeBetaXHigh))
		fQ := hQ.initSwarm("conv-esc-qf", "Quota Fallback", "Quota fallback on dissent", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoEscalate, r.MaxAutoRework = true, boolPtr(true), 2
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(fQ, "w1", RoleWorker, "flash-lite")
		spawnParked(fQ, "v1", RoleVerifier, "opus-high")
		fQ.task("t_crit", "Critical HA consensus task", func(r *CreateTaskRequest) {
			r.CostTier = CostTierCritical
			r.Witnesses = []string{"v1"}
		})
		fQ.claim("t_crit", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		fQ.report("w1", "t_crit", "gen1")
		fQ.review("v1", "t_crit", true, "critical dissent")
		wantEq(t, fQ.state().Members["w1"].ModelEnum, synthCodeAlphaHigh, "exhausted pro-next fell back to R3 alpha-high")
	})

	t.Run("annealed_worker_reheats_and_jumps_to_ceiling_on_complex_dissent", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		h := newCascadeHarness(t)
		h.ls.setModels(makeCatalogWith(time.Now(), nil))
		f := h.initSwarm("conv-esc-reheat", "Reheat And Jump", "Reheat then ceiling", func(r *InitSwarmRequest) {
			r.DynamicModelPolicy = &DynamicModelPolicy{Mode: TaperModeOff} // Exercise legacy annealing.
			r.AutoSettle, r.AutoEscalate, r.MaxAutoRework = true, boolPtr(true), 2
			r.AutoDispatch = boolPtr(false)
			r.AnnealingMode = AnnealingModeBalanced
		})
		ls := f.live()
		spawnParked(f, "w1", RoleWorker, "auto", func(r *SpawnMemberRequest) {
			r.QuotaClass = QuotaClassComplex
			r.AnnealingMode = AnnealingModeBalanced
		})
		spawnParked(f, "v1", RoleVerifier, "opus-high")
		f.task("t_rh_cplx", "Complex non-conc task", func(r *CreateTaskRequest) {
			r.CostTier = CostTierComplex
			r.Witnesses = []string{"v1"}
		})
		f.claim("t_rh_cplx", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		pastCooldown(ls, "w1")
		ls.mu.Lock()
		editMemberFixtureLocked(ls, "w1", func(m *MemberRecord) { m.ContractPosted = true })
		ls.mu.Unlock()
		annealed, _, wMid := mustTryAnneal(h.mgr, ls, "w1", "t_rh_cplx", "contract_posted")
		wantTrue(t, annealed && wMid.AnnealStep == 1, "expected R3->R2 anneal: annealed=%v mem=%+v", annealed, wMid)
		f.report("w1", "t_rh_cplx", "annealed gen1")
		f.review("v1", "t_rh_cplx", true, "blocking dissent after anneal")
		wAfter := f.state().Members["w1"]
		wantTrue(t, wAfter.AnnealStep == 0 && wAfter.ModelEnum == synthCodeProNext && wAfter.AnnealBlockedGen == 2,
			"expected symmetric reheat + jump to R4 pro-next, got %+v", wAfter)
	})

	t.Run("control_trivial_and_untagged_tasks_step_one_rung_only", func(t *testing.T) {
		h := newCascadeHarness(t, withNoLS())
		f := h.initSwarm("conv-esc-ctrl", "Control Step", "Non-complex step one rung", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoEscalate, r.MaxAutoRework = true, boolPtr(true), 2
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(f, "w1", RoleWorker, "flash-lite")
		spawnParked(f, "w2", RoleWorker, "flash-lite")
		spawnParked(f, "v1", RoleVerifier, "opus-high")

		f.task("t_triv_ctrl", "Trivial docs check", func(r *CreateTaskRequest) {
			r.CostTier = CostTierTrivial
			r.Witnesses = []string{"v1"}
		})
		f.claim("t_triv_ctrl", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		f.report("w1", "t_triv_ctrl", "gen1")
		f.review("v1", "t_triv_ctrl", true, "needs fix")
		wantEq(t, f.state().Members["w1"].ModelRequested, ModelForCostTier(CostTierStandard), "trivial task steps 1 rung")

		f.task("t_untagged_ctrl", "Critical single helper", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"pkg/one.go"}
			r.Witnesses = []string{"v1"}
		})
		f.claim("t_untagged_ctrl", "w2", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v1"} })
		f.report("w2", "t_untagged_ctrl", "gen1")
		f.review("v1", "t_untagged_ctrl", true, "needs fix")
		wantEq(t, f.state().Members["w2"].ModelRequested, ModelForCostTier(CostTierStandard), "untagged single-file task steps 1 rung")
	})
}

func TestSpawn_MultiFileConcurrencyR3R4AndWidthNoDowngrade(t *testing.T) {
	runProfileSuite := func(t *testing.T, name string, catalog []lsclient.ModelInfo, wantConcurrencyEnums, wantDowngradedEnums, wantLiteEnums []string) {
		t.Run(name, func(t *testing.T) {
			h := newCascadeHarness(t)
			h.ls.setModels(catalog)
			f := h.initSwarm("conv-spawn-"+name, "Spawn "+name, "Spawn width>=6 concurrency test", func(r *InitSwarmRequest) {
				r.AutoSettle = true
				r.AutoDispatch = boolPtr(false)
				// Test static spawn-cascade width>=6 downgrade without Q8 task_start_router claim step-up.
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false })
			})
			f.tasks(
				CreateTaskRequest{
					Name: "conc_glob", Purpose: "Implement lock-free consensus",
					OwnedPaths: []string{"internal/consensus/**"},
				},
				CreateTaskRequest{
					Name: "conc_files", Purpose: "Fix atomic HA replication",
					OwnedPaths: []string{"pkg/a.go", "pkg/b.go", "pkg/c.go"},
				},
				CreateTaskRequest{
					Name: "conc_ro", Purpose: "Audit comlink federation",
					ReadPaths: []string{"internal/comlinkbridge/**"}, ReadOnly: true,
				},
				CreateTaskRequest{
					Name: "cplx_nonconc", Purpose: "Redesign UI layout",
					CostTier: CostTierComplex, OwnedPaths: []string{"internal/ui/**"},
				},
				CreateTaskRequest{
					Name: "single_race", Purpose: "Fix race in one file",
					OwnedPaths: []string{"pkg/single.go"},
				},
				CreateTaskRequest{Name: "batch_c1", Purpose: "Port comlink mutex lane 1", OwnedPaths: []string{"internal/comlinkbridge/**"}},
				CreateTaskRequest{Name: "batch_c2", Purpose: "Port comlink mutex lane 2", OwnedPaths: []string{"internal/comlinkbridge/**"}},
				CreateTaskRequest{Name: "batch_c3", Purpose: "Port comlink mutex lane 3", OwnedPaths: []string{"internal/comlinkbridge/**"}},
				CreateTaskRequest{Name: "batch_c4", Purpose: "Port comlink mutex lane 4", OwnedPaths: []string{"internal/comlinkbridge/**"}},
				CreateTaskRequest{Name: "batch_c5", Purpose: "Port comlink mutex lane 5", OwnedPaths: []string{"internal/comlinkbridge/**"}},
				CreateTaskRequest{Name: "batch_c6", Purpose: "Port comlink mutex lane 6", OwnedPaths: []string{"internal/comlinkbridge/**"}},
				CreateTaskRequest{Name: "mixed_c1", Purpose: "Harden federation quorum", OwnedPaths: []string{"a.go", "b.go", "c.go"}},
				CreateTaskRequest{Name: "mixed_nc", Purpose: "Redesign forms", CostTier: CostTierComplex, OwnedPaths: []string{"forms/**"}},
			)
			if st := f.state(); st.Tasks["conc_glob"].CostTier != CostTierComplex || st.Tasks["conc_files"].CostTier != CostTierComplex || st.Tasks["conc_ro"].ReadOnly != true {
				t.Fatalf("unexpected task classification: glob=%+v files=%+v ro=%+v", st.Tasks["conc_glob"], st.Tasks["conc_files"], st.Tasks["conc_ro"])
			}

			// 1. SpawnMemberBatch with width >= 6 using Model="" (empty) AND multi-file concurrency tasks -> stays >= R3.
			batchConc, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
				SwarmID: f.id, CallerConvID: f.coordConv, Name: "bc", Tasks: []string{"batch_c1", "batch_c2", "batch_c3", "batch_c4", "batch_c5", "batch_c6"},
				Role: RoleWorker, Model: "", Brief: "batch conc", StartParked: true,
			})
			noErr(t, err, "SpawnMemberBatch concurrency")
			for _, mem := range batchConc {
				wantTrue(t, slices.Contains(wantConcurrencyEnums, mem.ModelEnum), "batch conc %s got %q (%q), want one of %v", mem.Name, mem.ModelEnum, mem.ModelRequested, wantConcurrencyEnums)
			}

			// 2. Real SpawnMember at width >= 6 (already 6 live workers):
			//    - conc_glob (Model="auto") & conc_files (Model="") keep R3/R4
			//    - scopedPaths + brief multi-file concurrency keeps R3/R4
			//    - cplx_nonconc (Model="auto") downgrades to R2
			//    - conc_ro keeps R1 lite
			wConcGlob := spawnParked(f, "w-conc-glob", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.TaskName = "conc_glob" })
			wConcFiles := spawnParked(f, "w-conc-files", RoleWorker, "", func(r *SpawnMemberRequest) { r.TaskName = "conc_files" })
			wConcScoped := spawnParked(f, "w-conc-scoped", RoleWorker, "auto", func(r *SpawnMemberRequest) {
				r.Brief = "Implement deadlock-free atomic WAL replication"
				r.ScopedPaths = []string{"wal/a.go", "wal/b.go", "wal/c.go"}
			})
			wNonConc := spawnParked(f, "w-nonconc", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.TaskName = "cplx_nonconc" })
			wSingle := spawnParked(f, "w-single", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.TaskName = "single_race" })
			wRO := spawnParked(f, "w-ro", RoleWorker, "auto", func(r *SpawnMemberRequest) { r.TaskName = "conc_ro" })

			wantTrue(t, slices.Contains(wantConcurrencyEnums, wConcGlob.ModelEnum), "SpawnMember conc_glob got %q (%q)", wConcGlob.ModelEnum, wConcGlob.ModelRequested)
			wantTrue(t, slices.Contains(wantConcurrencyEnums, wConcFiles.ModelEnum), "SpawnMember conc_files got %q (%q)", wConcFiles.ModelEnum, wConcFiles.ModelRequested)
			wantTrue(t, slices.Contains(wantConcurrencyEnums, wConcScoped.ModelEnum), "SpawnMember scoped got %q (%q)", wConcScoped.ModelEnum, wConcScoped.ModelRequested)
			wantTrue(t, slices.Contains(wantDowngradedEnums, wNonConc.ModelEnum), "SpawnMember non-conc complex width>=6 got %q (%q)", wNonConc.ModelEnum, wNonConc.ModelRequested)
			wantTrue(t, slices.Contains(wantDowngradedEnums, wSingle.ModelEnum), "SpawnMember single-file got %q (%q)", wSingle.ModelEnum, wSingle.ModelRequested)
			wantTrue(t, slices.Contains(wantLiteEnums, wRO.ModelEnum), "SpawnMember read-only got %q (%q)", wRO.ModelEnum, wRO.ModelRequested)

			// 3. SpawnMembersMixed at width >= 6 mixing multi-file concurrency (both Model="" and Model="auto"), non-conc complex, and read-only.
			mixed, err := h.mgr.SpawnMembersMixed(h.ctx, SpawnMembersMixedRequest{
				SwarmID: f.id, CallerConvID: f.coordConv,
				Members: []SpawnMemberRequest{
					{Name: "mx-conc-auto", Role: RoleWorker, Model: "auto", TaskName: "mixed_c1", Brief: "mx1", StartParked: true},
					{Name: "mx-conc-empty", Role: RoleWorker, Model: "", TaskName: "conc_glob", Brief: "mx2", StartParked: true},
					{Name: "mx-nonconc", Role: RoleWorker, Model: "auto", TaskName: "mixed_nc", Brief: "mx3", StartParked: true},
					{Name: "mx-ro", Role: RoleWorker, Model: "", TaskName: "conc_ro", Brief: "mx4", StartParked: true},
				},
			})
			noErr(t, err, "SpawnMembersMixed")
			wantTrue(t, slices.Contains(wantConcurrencyEnums, mixed[0].ModelEnum), "mixed conc auto got %q", mixed[0].ModelEnum)
			wantTrue(t, slices.Contains(wantConcurrencyEnums, mixed[1].ModelEnum), "mixed conc empty got %q", mixed[1].ModelEnum)
			wantTrue(t, slices.Contains(wantDowngradedEnums, mixed[2].ModelEnum), "mixed non-conc complex got %q", mixed[2].ModelEnum)
			wantTrue(t, slices.Contains(wantLiteEnums, mixed[3].ModelEnum), "mixed read-only got %q", mixed[3].ModelEnum)

			// 4. SpawnMemberBatch non-concurrency complex control downgrades to R2 at width >= 6, while TaskPrefix concurrency stays R3/R4.
			f2 := h.initSwarm("conv-spawn-ctl-"+name, "Spawn Ctl "+name, "Batch control", func(r *InitSwarmRequest) {
				r.AutoSettle = true
				r.AutoDispatch = boolPtr(false)
				r.DynamicModelPolicy = testTaperPolicy(func(p *DynamicModelPolicy) { p.StartRoutingEnabled = false })
			})
			f2.tasks(
				CreateTaskRequest{Name: "pconc_1", Purpose: "Consensus lock-free batch 1", OwnedPaths: []string{"pkg/c/**"}},
				CreateTaskRequest{Name: "pconc_2", Purpose: "Consensus lock-free batch 2", OwnedPaths: []string{"pkg/c/**"}},
				CreateTaskRequest{Name: "pnon_1", Purpose: "Complex non-conc 1", CostTier: CostTierComplex, OwnedPaths: []string{"pkg/ui/**"}},
				CreateTaskRequest{Name: "pnon_2", Purpose: "Complex non-conc 2", CostTier: CostTierComplex, OwnedPaths: []string{"pkg/ui/**"}},
				CreateTaskRequest{Name: "pnon_3", Purpose: "Complex non-conc 3", CostTier: CostTierComplex, OwnedPaths: []string{"pkg/ui/**"}},
				CreateTaskRequest{Name: "pnon_4", Purpose: "Complex non-conc 4", CostTier: CostTierComplex, OwnedPaths: []string{"pkg/ui/**"}},
				CreateTaskRequest{Name: "pnon_5", Purpose: "Complex non-conc 5", CostTier: CostTierComplex, OwnedPaths: []string{"pkg/ui/**"}},
				CreateTaskRequest{Name: "pnon_6", Purpose: "Complex non-conc 6", CostTier: CostTierComplex, OwnedPaths: []string{"pkg/ui/**"}},
			)
			batchPrefixConc, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
				SwarmID: f2.id, CallerConvID: f2.coordConv, Name: "pc", N: 6, TaskPrefix: "pconc_",
				Role: RoleWorker, Model: "auto", Brief: "prefix conc", StartParked: true,
			})
			noErr(t, err, "SpawnMemberBatch prefix conc")
			for _, mem := range batchPrefixConc {
				wantTrue(t, slices.Contains(wantConcurrencyEnums, mem.ModelEnum), "batch prefix conc %s got %q", mem.Name, mem.ModelEnum)
			}

			f3 := h.initSwarm("conv-spawn-nonc-"+name, "Spawn NonC "+name, "Batch non-conc", func(r *InitSwarmRequest) {
				r.AutoSettle = true
				r.AutoDispatch = boolPtr(false)
			})
			f3.tasks(
				CreateTaskRequest{Name: "nconc_1", Purpose: "Redesign dashboard 1", CostTier: CostTierComplex, OwnedPaths: []string{"ui/**"}},
				CreateTaskRequest{Name: "nconc_2", Purpose: "Redesign dashboard 2", CostTier: CostTierComplex, OwnedPaths: []string{"ui/**"}},
				CreateTaskRequest{Name: "nconc_3", Purpose: "Redesign dashboard 3", CostTier: CostTierComplex, OwnedPaths: []string{"ui/**"}},
				CreateTaskRequest{Name: "nconc_4", Purpose: "Redesign dashboard 4", CostTier: CostTierComplex, OwnedPaths: []string{"ui/**"}},
				CreateTaskRequest{Name: "nconc_5", Purpose: "Redesign dashboard 5", CostTier: CostTierComplex, OwnedPaths: []string{"ui/**"}},
				CreateTaskRequest{Name: "nconc_6", Purpose: "Redesign dashboard 6", CostTier: CostTierComplex, OwnedPaths: []string{"ui/**"}},
			)
			batchNonConc, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
				SwarmID: f3.id, CallerConvID: f3.coordConv, Name: "nc", N: 6, TaskPrefix: "nconc_",
				Role: RoleWorker, Model: "auto", Brief: "prefix nonconc", StartParked: true,
			})
			noErr(t, err, "SpawnMemberBatch non-conc")
			for _, mem := range batchNonConc {
				wantTrue(t, slices.Contains(wantDowngradedEnums, mem.ModelEnum), "batch non-conc %s got %q, want width>=6 downgrade %v", mem.Name, mem.ModelEnum, wantDowngradedEnums)
			}
		})
	}

	now := time.Now()
	runProfileSuite(t, "public_default", makePublicDefaultTestCatalog(now), []string{"pro", "pro-max"}, []string{"flash"}, []string{"flash-lite"})

	t.Run("synthetic_profile", func(t *testing.T) {
		withSyntheticMultiBucketProfile(t)
		runProfileSuite(t, "synth", makeCatalogWith(now, nil), []string{synthCodeProNext, synthCodeAlphaHigh}, []string{synthCodeFlashNext}, []string{synthCodeLite})
	})

	runProfileSuite(t, "codex", makeCodexTestCatalog(now), []string{"gpt-5.3-codex", "gpt-5.4"}, []string{"gpt-5.2-codex"}, []string{"gpt-5.1-codex-mini"})

	// Verify Thermostat does not anneal a multi-file concurrency worker below R3.
	h := newCascadeHarness(t)
	h.ls.setModels(makePublicDefaultTestCatalog(now))
	f := h.initSwarm("conv-anneal-guard", "No Anneal Below R3", "Guard multi-file conc", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.AnnealingMode = AnnealingModeBalanced
	})
	ls := f.live()
	f.task("conc_guard", "Fix consensus mutex lock-free queue", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/swarm/**"}
	})
	w := spawnParked(f, "w-guard", RoleWorker, "auto", func(r *SpawnMemberRequest) {
		r.TaskName = "conc_guard"
		r.AnnealingMode = AnnealingModeBalanced
	})
	wantTrue(t, w.ModelEnum == "pro" || w.ModelEnum == "pro-max", "expected R3/R4 start, got %q", w.ModelEnum)
	pastCooldown(ls, "w-guard")
	ls.mu.Lock()
	editMemberFixtureLocked(ls, "w-guard", func(m *MemberRecord) {
		m.TasksCompleted = 3
		m.ContractPosted = true
	})
	annealed, _ := h.mgr.maybeAnnealEligibleWorkerLocked(ls, ls.aggregate.Member("w-guard"), "conc_guard", annealMinRank(CostTierComplex))
	after := cloneMember(ls.aggregate.Member("w-guard"))
	ls.mu.Unlock()
	wantTrue(t, !annealed && !strings.EqualFold(after.ModelEnum, "flash"), "multi-file concurrency worker must not anneal to flash: annealed=%v mem=%+v", annealed, after)
}

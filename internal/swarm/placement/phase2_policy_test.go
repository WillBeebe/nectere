package placement

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestPhase2Policy_StructLayout(t *testing.T) {
	var hasPtr func(reflect.Type) bool
	hasPtr = func(typ reflect.Type) bool {
		switch typ.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.Slice, reflect.Map, reflect.String, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return hasPtr(typ.Elem())
		case reflect.Struct:
			for i := range typ.NumField() {
				if hasPtr(typ.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	types := []reflect.Type{
		reflect.TypeOf(Phase2WindowPolicyConfig{}),
		reflect.TypeOf(Phase2WindowArmAssignment{}),
		reflect.TypeOf(E1ReliefInput{}),
		reflect.TypeOf(E1ReliefDecision{}),
	}
	for _, rt := range types {
		seenScalar := false
		for i := range rt.NumField() {
			f := rt.Field(i)
			if !hasPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("%s field %s (%s) contains pointer after scalar field", rt.Name(), f.Name, f.Type)
			}
		}
	}
}

func TestLoadPhase2WindowPolicyConfigWithLookup(t *testing.T) {
	mapLookup := func(vals map[string]string) func(string) string {
		return func(k string) string { return vals[k] }
	}

	t.Run("default off", func(t *testing.T) {
		cfg := LoadPhase2WindowPolicyConfigWithLookup(mapLookup(map[string]string{}))
		if cfg.Mode != Phase2WindowModeOff || cfg.CanaryPct != 0 {
			t.Fatalf("expected default off/0, got %+v", cfg)
		}
		if cfg.MaxOwnedPaths != DefaultPhase2MaxOwnedPaths || cfg.MaxPkgs != DefaultPhase2MaxPkgs {
			t.Fatalf("unexpected default relief caps: %+v", cfg)
		}
	})

	t.Run("nil lookup fails closed", func(t *testing.T) {
		cfg := LoadPhase2WindowPolicyConfigWithLookup(nil)
		if cfg.Mode != Phase2WindowModeOff || cfg.CanaryPct != 0 {
			t.Fatalf("expected nil lookup off/0, got %+v", cfg)
		}
	})

	t.Run("canary hard capped at 50", func(t *testing.T) {
		cfg := LoadPhase2WindowPolicyConfigWithLookup(mapLookup(map[string]string{
			EnvPhase2WindowPolicyMode: "CANARY",
			EnvPhase2WindowCanaryPct:  "85",
		}))
		if cfg.Mode != Phase2WindowModeCanary || cfg.CanaryPct != 50 {
			t.Fatalf("expected canary capped at 50, got %+v", cfg)
		}
		if cfg.ExperimentID != DefaultPhase2FlashNextLiftExperimentID {
			t.Fatalf("expected default canary experiment ID, got %q", cfg.ExperimentID)
		}
	})

	t.Run("aa and shadow default experiment ID", func(t *testing.T) {
		aaCfg := LoadPhase2WindowPolicyConfigWithLookup(mapLookup(map[string]string{
			EnvPhase2WindowPolicyMode: "aa",
			EnvPhase2WindowCanaryPct:  "50",
		}))
		if aaCfg.Mode != Phase2WindowModeAA || aaCfg.ExperimentID != DefaultPhase2WindowExposureExperimentID {
			t.Fatalf("unexpected aa config: %+v", aaCfg)
		}

		shCfg := LoadPhase2WindowPolicyConfigWithLookup(mapLookup(map[string]string{
			EnvPhase2WindowPolicyMode:   "shadow",
			EnvPhase2WindowExperimentID: "custom-exp",
		}))
		if shCfg.Mode != Phase2WindowModeShadow || shCfg.ExperimentID != "custom-exp" {
			t.Fatalf("unexpected shadow config: %+v", shCfg)
		}
	})

	t.Run("invalid values fail closed to off/0", func(t *testing.T) {
		badCases := []map[string]string{
			{EnvPhase2WindowPolicyMode: "enabled", EnvPhase2WindowCanaryPct: "25"},
			{EnvPhase2WindowPolicyMode: "canary", EnvPhase2WindowCanaryPct: "abc"},
			{EnvPhase2WindowPolicyMode: "canary", EnvPhase2WindowCanaryPct: "-10"},
			{EnvPhase2WindowPolicyMode: "canary", EnvPhase2WindowCanaryPct: "20", EnvPhase2MaxOwnedPathsForRelief: "0"},
			{EnvPhase2WindowPolicyMode: "canary", EnvPhase2WindowCanaryPct: "20", EnvPhase2MaxPkgsForRelief: "nan"},
		}
		for i, env := range badCases {
			cfg := LoadPhase2WindowPolicyConfigWithLookup(mapLookup(env))
			if cfg.Mode != Phase2WindowModeOff || cfg.CanaryPct != 0 {
				t.Fatalf("case %d: expected fail-closed off/0, got %+v", i, cfg)
			}
		}
	})
}

func TestAssignPhase2WindowArm(t *testing.T) {
	t.Run("deterministic sticky on rootSwarmID:taskName", func(t *testing.T) {
		a := AssignPhase2WindowArm(DefaultPhase2FlashNextLiftExperimentID, "swm-1", "task-alpha", 50)
		b := AssignPhase2WindowArm(DefaultPhase2FlashNextLiftExperimentID, "swm-1", "task-alpha", 50)
		if a != b {
			t.Fatalf("expected deterministic assignment, got %+v vs %+v", a, b)
		}
		if a.Provisional || a.StickyKey != "swm-1:task-alpha" {
			t.Fatalf("expected non-provisional sticky key swm-1:task-alpha, got %+v", a)
		}
	})

	t.Run("provisional fallback when taskName empty", func(t *testing.T) {
		a := AssignPhase2WindowArm(DefaultPhase2FlashNextLiftExperimentID, "swm-1", "", 50)
		if !a.Provisional || a.StickyKey != "swm-1" {
			t.Fatalf("expected provisional swm-1 fallback, got %+v", a)
		}
	})

	t.Run("zero pct and off or shadow mode yield 0 percent treatment", func(t *testing.T) {
		for i := range 200 {
			task := fmt.Sprintf("task-%03d", i)
			a := AssignPhase2WindowArm(DefaultPhase2WindowExposureExperimentID, "swm-z", task, 0)
			if a.Arm != Phase2WindowArmControl {
				t.Fatalf("expected control at 0%%, got %+v", a)
			}
			offCfg := Phase2WindowPolicyConfig{Mode: Phase2WindowModeOff, ExperimentID: "exp", CanaryPct: 50}
			if got := offCfg.AssignArm("swm-z", task); got.Arm != Phase2WindowArmControl {
				t.Fatalf("expected control in off mode, got %+v", got)
			}
			shCfg := Phase2WindowPolicyConfig{Mode: Phase2WindowModeShadow, ExperimentID: "exp", CanaryPct: 50}
			if got := shCfg.AssignArm("swm-z", task); got.Arm != Phase2WindowArmControl {
				t.Fatalf("expected control in shadow mode, got %+v", got)
			}
		}
	})

	t.Run("uniform 50 pct split and hard cap over 50", func(t *testing.T) {
		treat50 := 0
		for i := range 1000 {
			task := fmt.Sprintf("t-%04d", i)
			a := AssignPhase2WindowArm(DefaultPhase2FlashNextLiftExperimentID, "swm-u", task, 50)
			b := AssignPhase2WindowArm(DefaultPhase2FlashNextLiftExperimentID, "swm-u", task, 100)
			if a.Arm != b.Arm || b.EffectivePct != 50 {
				t.Fatalf("expected canaryPct=100 capped identically to 50, got %+v vs %+v", a, b)
			}
			if a.Arm == Phase2WindowArmTreatment {
				treat50++
			}
		}
		if treat50 < 430 || treat50 > 570 {
			t.Fatalf("expected roughly 50%% treatment out of 1000 tasks, got %d", treat50)
		}
	})
}

func makeValidE1ReliefInput(now time.Time) E1ReliefInput {
	return E1ReliefInput{
		Config: Phase2WindowPolicyConfig{
			Mode:          Phase2WindowModeCanary,
			ExperimentID:  DefaultPhase2FlashNextLiftExperimentID,
			CanaryPct:     50,
			MaxOwnedPaths: 6,
			MaxPkgs:       4,
		},
		Arm:                 Phase2WindowArmTreatment,
		DeclaredCostTier:    "standard",
		Generation:          1,
		OwnedPathCount:      2,
		DistinctPkgCount:    1,
		StartV2Profile:      "fast_standard",
		ProNextModel:        "pro-next",
		FlashNextModel:      "flash-next",
		FlashNextBucket:     "google-flash",
		ProNextResetAt:      now.Add(10 * time.Hour),
		Now:                 now,
		ProNextQuotaKnown:   true,
		ProNextQuotaPct:     75,
		ProNextHardFloorPct: 5,
		FlashNextQuotaKnown: true,
		FlashNextQuotaPct:   60,
		FlashNextHardFloorPct: 2,
		Shadow: ShadowWindowInput{
			Now:            now,
			BaselineModel:  "pro-next",
			BaselineBucket: "google-pro",
			Buckets: map[string]ShadowBucketState{
				"google-flash": {
					BucketID:       "google-flash",
					Unit:           "calls",
					RemainingUnits: 200,
					ResetAt:        now.Add(6 * time.Hour),
					WindowHours:    10,
					Fresh:          true,
					KnownDeadline:  true,
				},
			},
			Candidates: []ShadowCandidate{
				{ModelEnum: "pro-next", BucketID: "google-pro", QualityEligible: true},
				{ModelEnum: "flash-next", BucketID: "google-flash", QualityEligible: true, SameWindow: true, Rank: 2},
			},
			ForecastByBucket: map[string]DemandForecast{
				"google-flash": {
					NaturalCallsLow:  10,
					NaturalCallsMid:  20,
					NaturalCallsHigh: 40,
				},
			},
		},
	}
}

func TestEvaluateE1FlashNextRelief(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	t.Run("grants flash next surplus relief when all guardrails hold", func(t *testing.T) {
		dec := EvaluateE1FlashNextRelief(makeValidE1ReliefInput(now))
		if !dec.Granted || !dec.RetainFastStandard || !dec.Phase2E1FlashSurplusGrant {
			t.Fatalf("expected E1 grant, got %+v", dec)
		}
		if dec.RankFloorReason != Phase2E1RankFloorReason {
			t.Fatalf("expected rank floor reason %q, got %q", Phase2E1RankFloorReason, dec.RankFloorReason)
		}
		if dec.RecommendedModel != "flash-next" || dec.RecommendedBucket != "google-flash" {
			t.Fatalf("unexpected target: %+v", dec)
		}
	})

	t.Run("enforces every safety guardrail", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*E1ReliefInput)
		}{
			{"mode off", func(in *E1ReliefInput) { in.Config.Mode = Phase2WindowModeOff }},
			{"mode aa", func(in *E1ReliefInput) { in.Config.Mode = Phase2WindowModeAA }},
			{"mode shadow", func(in *E1ReliefInput) { in.Config.Mode = Phase2WindowModeShadow }},
			{"arm control", func(in *E1ReliefInput) { in.Arm = Phase2WindowArmControl }},
			{"cost tier complex", func(in *E1ReliefInput) { in.DeclaredCostTier = "complex" }},
			{"gen > 1", func(in *E1ReliefInput) { in.Generation = 2 }},
			{"rework", func(in *E1ReliefInput) { in.Rework = true }},
			{"hard pinned", func(in *E1ReliefInput) { in.HardPinned = true }},
			{"strict family blocked", func(in *E1ReliefInput) { in.StrictFamilyBlocked = true }},
			{"no width downgrade", func(in *E1ReliefInput) { in.NoWidthDowngrade = true }},
			{"ddp >= 1", func(in *E1ReliefInput) { in.GraphDifficultyPrior = 1 }},
			{"tech signal nonzero", func(in *E1ReliefInput) { in.TechSignalMatches = 1 }},
			{"critical cut vertex", func(in *E1ReliefInput) { in.OnCriticalCutVertex = true }},
			{"owned paths exceeded", func(in *E1ReliefInput) { in.OwnedPathCount = 7 }},
			{"distinct pkgs exceeded", func(in *E1ReliefInput) { in.DistinctPkgCount = 5 }},
			{"wrong start_v2 profile", func(in *E1ReliefInput) { in.StartV2Profile = "standard" }},
			{"pro near reset exact 3h boundary", func(in *E1ReliefInput) { in.ProNextResetAt = now.Add(3 * time.Hour) }},
			{"pro near reset 2h", func(in *E1ReliefInput) { in.ProNextResetAt = now.Add(2 * time.Hour) }},
			{"flash degraded", func(in *E1ReliefInput) { in.FlashNextDegraded = true }},
			{"flash below hard floor", func(in *E1ReliefInput) { in.FlashNextQuotaPct = 2.0 }},
			{"shadow stale bucket", func(in *E1ReliefInput) {
				b := in.Shadow.Buckets["google-flash"]
				b.Fresh = false
				in.Shadow.Buckets["google-flash"] = b
			}},
			{"shadow unknown deadline", func(in *E1ReliefInput) {
				b := in.Shadow.Buckets["google-flash"]
				b.KnownDeadline = false
				in.Shadow.Buckets["google-flash"] = b
			}},
			{"shadow expired deadline", func(in *E1ReliefInput) {
				b := in.Shadow.Buckets["google-flash"]
				b.ResetAt = now.Add(-1 * time.Minute)
				in.Shadow.Buckets["google-flash"] = b
			}},
			{"shadow non-calls unit", func(in *E1ReliefInput) {
				b := in.Shadow.Buckets["google-flash"]
				b.Unit = "tokens"
				in.Shadow.Buckets["google-flash"] = b
			}},
			{"shadow not above NaturalCallsHigh", func(in *E1ReliefInput) {
				in.Shadow.ForecastByBucket["google-flash"] = DemandForecast{NaturalCallsHigh: 200}
			}},
			{"shadow grants different model", func(in *E1ReliefInput) {
				in.FlashNextModel = "flash-next"
				in.Shadow.Candidates[1].ModelEnum = "other-flash"
			}},
			{"empty FlashNextModel still rejects non-flash model sharing google-flash bucket", func(in *E1ReliefInput) {
				in.FlashNextModel = ""
				in.FlashNextBucket = "google-flash"
				in.Shadow.Candidates[1].ModelEnum = "other-flash"
			}},
			{"in.Now overrides stale Shadow.Now when flash deadline expired", func(in *E1ReliefInput) {
				in.ProNextResetAt = now.Add(12 * time.Hour)
				in.Now = now.Add(7 * time.Hour)
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				in := makeValidE1ReliefInput(now)
				tc.mutate(&in)
				dec := EvaluateE1FlashNextRelief(in)
				if dec.Granted || dec.RetainFastStandard || dec.Phase2E1FlashSurplusGrant {
					t.Fatalf("expected denial for %s, got %+v", tc.name, dec)
				}
				if dec.Reason == "" {
					t.Fatalf("expected non-empty denial reason for %s", tc.name)
				}
			})
		}
	})

	t.Run("exact denial reasons for shadow time override and same-bucket non-flash model", func(t *testing.T) {
		expiredNow := makeValidE1ReliefInput(now)
		expiredNow.ProNextResetAt = now.Add(12 * time.Hour)
		expiredNow.Now = now.Add(7 * time.Hour)
		decTime := EvaluateE1FlashNextRelief(expiredNow)
		if decTime.Granted || decTime.Shadow.GuardRuling != "deny" || decTime.Reason == "pro_near_reset_protected" {
			t.Fatalf("expected shadow time expiry denial using in.Now, got %+v", decTime)
		}

		nonFlash := makeValidE1ReliefInput(now)
		nonFlash.FlashNextModel = ""
		nonFlash.FlashNextBucket = "google-flash"
		nonFlash.Shadow.Candidates[1].ModelEnum = "other-flash"
		decModel := EvaluateE1FlashNextRelief(nonFlash)
		if decModel.Granted || decModel.Reason != "shadow_target_not_flash_next" {
			t.Fatalf("expected shadow_target_not_flash_next denial, got %+v", decModel)
		}
	})

	t.Run("boundary accepts max owned paths, max pkgs, and pro reset > 3h", func(t *testing.T) {
		in := makeValidE1ReliefInput(now)
		in.OwnedPathCount = 6
		in.DistinctPkgCount = 4
		in.GraphDifficultyPrior = 0
		in.ProNextResetAt = now.Add(3*time.Hour + time.Minute)
		dec := EvaluateE1FlashNextRelief(in)
		if !dec.Granted {
			t.Fatalf("expected boundary pass, got %+v", dec)
		}
	})
}

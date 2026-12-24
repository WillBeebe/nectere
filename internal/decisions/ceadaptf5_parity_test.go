package decisions

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/decisions/internal/ceadaptf5"
)

func TestCEAdaptF5_BoundariesUTF8AndNaNInf(t *testing.T) {
	// 1. ValidateCountsAndFloats: cap=16 passes, cap+1=17 fails closed; NaN/+Inf/-Inf/negative rejected.
	c16 := make([]int64, 16)
	f16 := make([]float64, 16)
	if code, err := ceadaptf5.TryValidateCountsAndFloats(c16, f16); err != nil || code != 0 {
		t.Fatalf("cap=16 expected (0, nil), got (%d, %v)", code, err)
	}
	if _, err := ceadaptf5.TryValidateCountsAndFloats(make([]int64, 17), nil); err == nil {
		t.Fatalf("cap+1=17 counts must fail closed")
	}
	if _, err := ceadaptf5.TryValidateCountsAndFloats(nil, make([]float64, 17)); err == nil {
		t.Fatalf("cap+1=17 floats must fail closed")
	}
	for _, tc := range []struct {
		name string
		v    float64
	}{
		{"nan", math.NaN()},
		{"pos_inf", math.Inf(1)},
		{"neg_inf", math.Inf(-1)},
		{"neg", -1e-9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, err := ceadaptf5.TryValidateCountsAndFloats(nil, []float64{0.5, tc.v})
			if err != nil || code != 2 {
				t.Fatalf("expected float reject code=2, got (%d, %v)", code, err)
			}
		})
	}

	// 2. Non-ASCII UTF-8 digest comparison in AdmissionFeatIn (exact equality & inequality).
	utf8Dig := "catēna — résumé 日本語 🚀"
	eqOut, err := ceadaptf5.TryEncodeAdmissionFeatures(ceadaptf5.AdmissionFeatIn{
		ReqKind: "unchanged_read", ReqKindValid: true, PriorVer: 3, CurrVer: 3,
		PriorDig: utf8Dig, CurrDig: utf8Dig, StillVisible: true, OrigTokens: 2048,
	})
	if err != nil || !eqOut.IsDuplicateVersion || !eqOut.HasValidRef || eqOut.SizeBin != 1 {
		t.Fatalf("unexpected UTF-8 equal digest result: %+v err=%v", eqOut, err)
	}
	neqOut, err := ceadaptf5.TryEncodeAdmissionFeatures(ceadaptf5.AdmissionFeatIn{
		ReqKind: "unchanged_read", ReqKindValid: true, PriorVer: 3, CurrVer: 3,
		PriorDig: utf8Dig, CurrDig: utf8Dig + "!", StillVisible: true, OrigTokens: 2049,
	})
	if err != nil || neqOut.IsDuplicateVersion || neqOut.SizeBin != 2 {
		t.Fatalf("unexpected UTF-8 unequal digest result: %+v err=%v", neqOut, err)
	}

	// 3. AdaptValueScore NaN/Inf clamping parity (NaN certainty must NOT trigger uncertain_benefit, matching Go IEEE-754).
	valOut, err := ceadaptf5.TryAdaptValueScore(ceadaptf5.AdaptValueIn{
		R1: math.NaN(), R4: math.Inf(1), R16: -0.5, MissRisk: math.Inf(-1),
		Certainty: math.NaN(), InventoryComplete: true, Liveness: "dormant",
		RestoreAvailable: true, SizeTokens: 16000, ReconCostTokens: 1000,
	})
	if err != nil {
		t.Fatalf("TryAdaptValueScore NaN/Inf: %v", err)
	}
	if valOut.P1 != 0.0 || valOut.P4 != 1.0 || valOut.P16 != 1.0 || valOut.Miss != 0.0 || valOut.Keep || valOut.Reason != "ok" {
		t.Fatalf("unexpected NaN/Inf adapt value score: %+v", valOut)
	}

	// 4. Arbiter break-even +Inf vs NaN vs -Inf parity.
	arbPosInf, err := ceadaptf5.TryEncodeArbiterFeatures(ceadaptf5.ArbiterFeatIn{
		HasJointNonkeep: true, JointBeRatio: math.Inf(1), ObservedCovPct: 100,
	})
	if err != nil || !arbPosInf.Ok || arbPosInf.KvBin != 4 {
		t.Fatalf("+Inf break-even expected kv_bin=4, got %+v err=%v", arbPosInf, err)
	}
	arbNaN, err := ceadaptf5.TryEncodeArbiterFeatures(ceadaptf5.ArbiterFeatIn{
		HasJointNonkeep: true, JointBeRatio: math.NaN(), ObservedCovPct: 100,
	})
	if err != nil || !arbNaN.Ok || arbNaN.KvBin != 1 {
		t.Fatalf("NaN break-even expected kv_bin=1 (net loss default), got %+v err=%v", arbNaN, err)
	}
}

func TestCEAdaptF5_FuzzParityAgainstReference(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 777))
	refBin := func(v, c0, c1, c2 int64) int64 {
		switch {
		case v <= c0:
			return 0
		case v <= c1:
			return 1
		case v <= c2:
			return 2
		default:
			return 3
		}
	}
	for i := 0; i < 200; i++ {
		v := rng.Int64N(25000) - 500
		got, err := ceadaptf5.TryBinI643(v, 512, 2048, 8192)
		if err != nil || got != refBin(v, 512, 2048, 8192) {
			t.Fatalf("iter %d bin_i64_3(%d) = %d (err=%v), want %d", i, v, got, err, refBin(v, 512, 2048, 8192))
		}
		// Fuzz batch limit resolution against reference.
		opt := rng.Int64N(700) - 50
		bk := rng.Int64N(700) - 50
		want := opt
		if want <= 0 {
			want = bk
		}
		if want <= 0 {
			want = 64
		}
		if want > 512 {
			want = 512
		}
		gotLim, err := ceadaptf5.TryResolveBatchLimit(opt, bk, 64, 512)
		if err != nil || gotLim != want {
			t.Fatalf("iter %d resolve_batch_limit(%d,%d) = %d (err=%v), want %d", i, opt, bk, gotLim, err, want)
		}
	}
}

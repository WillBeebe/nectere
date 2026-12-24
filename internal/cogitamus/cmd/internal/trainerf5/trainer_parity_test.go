package trainerf5

import (
	"math"
	"testing"
)

func TestTrainerF5_SplitMix64AndOraclesBoundariesAndFuzz(t *testing.T) {
	// 1. Verify SplitMix64 matches reference Go formula bit-for-bit across 200 steps.
	var ref uint64 = 10901
	var f5State uint64 = 10901
	for i := 0; i < 200; i++ {
		ref += 0x9e3779b97f4a7c15
		z := ref
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		wantVal := z ^ (z >> 31)
		wantF64 := float64(wantVal>>11) / (1 << 53)

		got, err := TrySplitmix64Next(f5State)
		if err != nil {
			t.Fatalf("step %d TrySplitmix64Next: %v", i, err)
		}
		if got.State != ref || got.Val != wantVal || got.F64 != wantF64 {
			t.Fatalf("step %d SplitMix64 mismatch: got=%+v want=(%d,%d,%g)", i, got, ref, wantVal, wantF64)
		}
		f5State = got.State
	}

	// 2. Cap=16 vs Cap+1=17 boundary checks (fail-closed at cap+1).
	v16 := make([]float64, 16)
	v16[15] = 42.0
	if idx, err := TryArgmaxF64(v16); err != nil || idx != 15 {
		t.Fatalf("cap=16 argmax expected (15, nil), got (%d, %v)", idx, err)
	}
	if _, err := TryArgmaxF64(make([]float64, 17)); err == nil {
		t.Fatalf("cap+1=17 argmax must fail closed")
	}
	t16 := make([]uint16, 16)
	if _, err := TryTaperOracle(t16); err != nil {
		t.Fatalf("cap=16 taper_oracle must succeed, got %v", err)
	}
	if _, err := TryTaperOracle(make([]uint16, 17)); err == nil {
		t.Fatalf("cap+1=17 taper_oracle must fail closed")
	}

	// 3. NaN/Inf handling in ArgmaxF64 (NaN must not beat finite values).
	idx, err := TryArgmaxF64([]float64{1.0, math.NaN(), 2.5, math.Inf(-1)})
	if err != nil || idx != 2 {
		t.Fatalf("argmax with NaN/-Inf expected (2, nil), got (%d, %v)", idx, err)
	}

	// 4. ValueOracle exact monotonicity & bounds across all 11 discrete d values.
	for kind := int64(0); kind <= 9; kind++ {
		st := uint64(20260 + kind)
		for i := 0; i < 40; i++ {
			g, err := TryGenSampleTokens(kind, st, int64(i), 40)
			if err != nil {
				t.Fatalf("kind %d iter %d gen: %v", kind, i, err)
			}
			st = g.State
			switch kind {
			case 0:
				o, err := TryTaperOracle(g.Tokens)
				if err != nil || o.Action < 0 || o.Action > 3 || o.RemDiff < 0 || o.RemDiff > 4 {
					t.Fatalf("taper_oracle invalid: %+v err=%v", o, err)
				}
			case 1:
				o, err := TryStartOracle(g.Tokens)
				if err != nil || o.Prof < 0 || o.Prof > 3 || o.InitDiff < 0 || o.InitDiff > 4 {
					t.Fatalf("start_oracle invalid: %+v err=%v", o, err)
				}
			case 2:
				o, err := TryCostOracle(g.Tokens)
				if err != nil || o.Cls < 0 || o.Cls > 3 || o.Complexity < 0 || o.Complexity > 4 {
					t.Fatalf("cost_oracle invalid: %+v err=%v", o, err)
				}
				sum := o.D0 + o.D1 + o.D2 + o.D3
				if math.Abs(sum-1.0) > 1e-9 {
					t.Fatalf("cost_oracle dist sum=%g != 1", sum)
				}
			case 3:
				o, err := TryArbiterOracle(g.Tokens)
				if err != nil || o.Directive < 0 || o.Directive > 3 || o.TierCapIdx < 0 || o.TierCapIdx > 3 {
					t.Fatalf("arbiter_oracle invalid: %+v err=%v", o, err)
				}
			case 4:
				o, err := TryAdmissionOracle(g.Tokens)
				if err != nil || o.Act < 0 || o.Act > 3 || o.SizeClass < 0 || o.SizeClass > 3 {
					t.Fatalf("admission_oracle invalid: %+v err=%v", o, err)
				}
			case 5:
				o, err := TryValueOracle(g.Tokens)
				if err != nil || o.R1 < 0 || o.R4 < o.R1 || o.R16 < o.R4 || o.R16 > 1 || o.Miss < 0 || o.Miss > 1 {
					t.Fatalf("value_oracle invalid: %+v err=%v", o, err)
				}
			case 6:
				o, err := TryContextTaperOracle(g.Tokens)
				if err != nil || o.Act < 0 || o.Act > 4 || o.Urgency < 0 || o.Urgency > 3 {
					t.Fatalf("context_taper_oracle invalid: %+v err=%v", o, err)
				}
			case 7:
				o, err := TryRestoreOracle(g.Tokens)
				if err != nil || o.Act < 0 || o.Act > 3 || o.Rank < 0 || o.Rank > 3 {
					t.Fatalf("restore_oracle invalid: %+v err=%v", o, err)
				}
			case 8:
				o, err := TryAffinityOracle(g.Tokens)
				if err != nil || o.Choice < 0 || o.Choice > 3 || o.SavingsBin < 0 || o.SavingsBin > 3 {
					t.Fatalf("affinity_oracle invalid: %+v err=%v", o, err)
				}
			case 9:
				o, err := TryContextArbiterV2Oracle(g.Tokens)
				if err != nil || o.Dir < 0 || o.Dir > 6 || o.CapIdx < 0 || o.CapIdx > 3 || o.EffCap < 0 || o.EffCap > 3 {
					t.Fatalf("context_arbiter_v2_oracle invalid: %+v err=%v", o, err)
				}
			}
		}
	}
}

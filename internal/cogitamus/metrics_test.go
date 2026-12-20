package cogitamus

import "testing"

func TestResidentTelemetry(t *testing.T) {
	before := Stats()
	if _, _, _, err := Taper(4, 1); err != nil {
		t.Fatal(err)
	}
	ObserveNativeKeep("taper_thinking")
	after := Stats()
	a, b := after.Operations["taper"], before.Operations["taper"]
	if a.SignedRoundTrip.Count-b.SignedRoundTrip.Count != 1 || a.Inference.Count-b.Inference.Count != 1 || after.NativeKeepComparisons["taper_thinking"] != before.NativeKeepComparisons["taper_thinking"]+1 ||
		after.ListenerWeightBytes != 9836 || after.GraphReadoutBytes != 300 || after.InFlight != 0 || after.PeakInFlight < 1 {
		t.Fatalf("unexpected snapshot %+v", after)
	}
}

func TestContextElasticTelemetry(t *testing.T) {
	before := Stats()

	if _, err := ContextAdmission(ContextAdmissionInput{Kind: ContextAdmissionKindBuildOK, SizeBin: 2, Allowlisted: true, HasValidRef: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := ContextValue(ContextValueInput{Tier: 1, Kind: 2, Recoverable: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := ContextTaper(ContextTaperInput{ContextBin: 2, HasRecoverablePath: true, IsCleanBoundary: true, CanPrune: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := ContextRestore(ContextRestoreInput{Authorized: true, VersionExact: true, ExplicitRequest: true, BudgetHeadroomBin: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := ContextAffinity(ContextAffinityInput{Eligible: true, HasCoverage: true, ModelPinMatch: true, OverlapBin: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := ContextArbitrateV2(ContextArbiterV2Input{ArmMask: ContextArmMaskM | ContextArmMaskC | ContextArmMaskA, IsCleanBoundary: true}); err != nil {
		t.Fatal(err)
	}

	after := Stats()
	if after.ContextAdmissionWeightBytes != 9636 ||
		after.ContextValueWeightBytes != 16160 ||
		after.ContextTaperWeightBytes != 16100 ||
		after.ContextRestoreWeightBytes != 7140 ||
		after.ContextAffinityWeightBytes != 7524 ||
		after.ContextArbiterV2WeightBytes != 16892 {
		t.Fatalf("unexpected context weight bytes: %+v", after)
	}
	for _, opName := range []string{
		"context_admission_v1",
		"context_value_v1",
		"context_taper_v1",
		"context_restore_v1",
		"context_affinity_v1",
		"context_arbiter_v2",
	} {
		a, b := after.Operations[opName], before.Operations[opName]
		if a.SignedRoundTrip.Count-b.SignedRoundTrip.Count != 1 || a.Inference.Count-b.Inference.Count != 1 || a.Errors != b.Errors {
			t.Fatalf("op %q telemetry mismatch: before=%+v after=%+v", opName, b, a)
		}
	}
}

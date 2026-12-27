package wholeturnf5

import "testing"

func TestWholeTurnF5Policies(t *testing.T) {
	if len(FariSourceDigest) != 64 {
		t.Fatalf("unexpected FariSourceDigest length %d", len(FariSourceDigest))
	}
	if !SpecWholeturnf5Smoke(1) {
		t.Fatal("SpecWholeturnf5Smoke(1) returned false")
	}

	rg, err := TryCheckPinAndCoalesce(true, true, true, true, false, true, false, false)
	if err != nil || !rg.Ok || !rg.CoalesceEligible || !rg.StoreBatchEligible || !rg.StoreDimsEligible {
		t.Fatalf("unexpected clean read gate: %+v err=%v", rg, err)
	}
	rgNoIdx, err := TryCheckPinAndCoalesce(true, true, true, true, false, false, false, false)
	if err != nil || !rgNoIdx.Ok || rgNoIdx.CoalesceEligible || rgNoIdx.StoreBatchEligible || rgNoIdx.StoreDimsEligible {
		t.Fatalf("no-index read gate must disable batch/dim caching: %+v err=%v", rgNoIdx, err)
	}
	rgBadDigest, err := TryCheckPinAndCoalesce(true, false, true, true, false, true, false, false)
	if err != nil || rgBadDigest.Ok || rgBadDigest.DenyReason != "snapshot_digest_mismatch" {
		t.Fatalf("expected snapshot_digest_mismatch, got %+v err=%v", rgBadDigest, err)
	}
	rgBadPin, err := TryCheckPinAndCoalesce(true, true, true, false, false, true, false, false)
	if err != nil || rgBadPin.Ok || rgBadPin.DenyReason != "policy_pin_mismatch" {
		t.Fatalf("expected policy_pin_mismatch, got %+v err=%v", rgBadPin, err)
	}

	unkPre, err := TryClassifyUnknownCascade(true, false, false, false, false, false, false, false, false)
	if err != nil || !unkPre.HasUnknownPreGraph || !unkPre.HasUnknownPostGraph || !unkPre.StripDegraded {
		t.Fatalf("unexpected pre-graph unknown cascade: %+v err=%v", unkPre, err)
	}
	unkGraph, err := TryClassifyUnknownCascade(false, false, false, false, false, false, true, false, false)
	if err != nil || unkGraph.HasUnknownPreGraph || !unkGraph.HasUnknownPostGraph || !unkGraph.StripDegraded {
		t.Fatalf("unexpected graph unknown cascade: %+v err=%v", unkGraph, err)
	}

	gateOK, err := TryClassifyWholeTurnGate(true, "", "coordinator", true)
	if err != nil || gateOK.Deny || !gateOK.RoleValid || !gateOK.EmitsEightDispositions || gateOK.MaxEffectSlots != 0 {
		t.Fatalf("unexpected coordinator gate: %+v err=%v", gateOK, err)
	}
	gateRogue, err := TryClassifyWholeTurnGate(true, "", "rogue", true)
	if err != nil || !gateRogue.Deny || gateRogue.RoleValid || gateRogue.DenyReason != "authority_exceeded" || gateRogue.MaxEffectSlots != 0 {
		t.Fatalf("unexpected rogue gate: %+v err=%v", gateRogue, err)
	}
	gateBound, err := TryClassifyWholeTurnGate(true, "", "coordinator", false)
	if err != nil || !gateBound.Deny || gateBound.DenyReason != "action_bound_exceeded" || gateBound.MaxEffectSlots != 0 {
		t.Fatalf("unexpected bound gate: %+v err=%v", gateBound, err)
	}

	for _, tc := range []struct {
		name      string
		enabled   bool
		closed    bool
		supported bool
		delib     bool
		depth     int64
		cap       int64
		priorGap  bool
		wantAct   string
		wantGap   bool
	}{
		{"disabled", false, false, true, false, 0, 8, false, "disabled", false},
		{"closed", true, true, true, false, 0, 8, false, "drop_closed", true},
		{"deliberated", true, false, true, true, 0, 8, false, "skip_deliberated", true},
		{"unsupported", true, false, false, false, 0, 8, false, "skip_unsupported", true},
		{"full", true, false, true, false, 8, 8, false, "drop_queue_full", true},
		{"zero_cap", true, false, true, false, 0, 0, false, "drop_queue_full", true},
		{"admit_clean", true, false, true, false, 3, 8, false, "admit", false},
		{"admit_after_gap", true, false, true, false, 3, 8, true, "admit", true},
	} {
		out, err := TryClassifyRuntimeShadowAdmission(tc.enabled, tc.closed, tc.supported, tc.delib, tc.depth, tc.cap, tc.priorGap)
		if err != nil || out.Action != tc.wantAct || out.RecordGap != tc.wantGap || out.AllowPromote {
			t.Fatalf("%s: got %+v err=%v, want action=%s gap=%v allow_promote=false", tc.name, out, err, tc.wantAct, tc.wantGap)
		}
	}

	trBad, err := TryTransitionComparisonState("matched", "diverged", false)
	if err != nil || trBad.Valid || trBad.NextState != "matched" || trBad.AllowPromote {
		t.Fatalf("expected invalid transition from terminal state, got %+v err=%v", trBad, err)
	}
	trUnknownEv, err := TryTransitionComparisonState("pending", "bogus", false)
	if err != nil || trUnknownEv.Valid || trUnknownEv.NextState != "unknown_dropped" || !trUnknownEv.IsGap || trUnknownEv.AllowPromote {
		t.Fatalf("expected unknown_dropped on unknown event, got %+v err=%v", trUnknownEv, err)
	}
}

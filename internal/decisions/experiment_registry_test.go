package decisions

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func openTestExperimentStore(t *testing.T) *Store {
	t.Helper()
	st, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func expIntPtr(v int) *int    { return &v }
func expBoolPtr(v bool) *bool { return &v }

func TestExperimentFiles_NoSQLiteImportAndStructLayout(t *testing.T) {
	fset := token.NewFileSet()
	for _, name := range []string{"experiment_assign.go", "experiment_registry.go"} {
		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range file.Imports {
			p := strings.ToLower(strings.Trim(imp.Path.Value, `"`))
			if strings.Contains(p, "sqlite") {
				t.Fatalf("production file %s must not import sqlite driver %q", name, p)
			}
		}
	}

	var hasPtr func(reflect.Type) bool
	hasPtr = func(rt reflect.Type) bool {
		switch rt.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
			return true
		case reflect.Array:
			return rt.Len() > 0 && hasPtr(rt.Elem())
		case reflect.Struct:
			for i := range rt.NumField() {
				if hasPtr(rt.Field(i).Type) {
					return true
				}
			}
		}
		return false
	}

	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"ExperimentConfig", reflect.TypeOf(ExperimentConfig{})},
		{"ExperimentSpec", reflect.TypeOf(ExperimentSpec{})},
		{"ExperimentFilter", reflect.TypeOf(ExperimentFilter{})},
		{"ExperimentAssignment", reflect.TypeOf(ExperimentAssignment{})},
		{"RuntimeEpoch", reflect.TypeOf(RuntimeEpoch{})},
		{"ExperimentEvalResult", reflect.TypeOf(ExperimentEvalResult{})},
	} {
		seenScalar := false
		for i := range tc.typ.NumField() {
			f := tc.typ.Field(i)
			if !hasPtr(f.Type) {
				seenScalar = true
			} else if seenScalar {
				t.Fatalf("struct %s has pointer-containing field %s (%s) after scalar field", tc.name, f.Name, f.Type)
			}
		}
	}
}

func TestHashExperimentBucketAndAssignment(t *testing.T) {
	salts := []string{"exp-a", "dynamic-model-taper-v1", "layer:routing", ""}
	units := []string{"swm-1:t1", "swm-2:t2", "unit-xyz", "  swm-1:t1  "}
	for _, salt := range salts {
		for _, unit := range units {
			ts := strings.TrimSpace(salt)
			tu := strings.TrimSpace(unit)
			payload := "nectere.taper.arm.v2\x00" + strconv.Itoa(len(ts)) + ":" + ts + "\x00" + tu
			sum := sha256.Sum256([]byte(payload))
			want := int(binary.BigEndian.Uint64(sum[:8]) % 100)
			if got := HashExperimentBucket(salt, unit); got != want {
				t.Fatalf("HashExperimentBucket(%q, %q) = %d, want %d", salt, unit, got, want)
			}
		}
	}
	if HashExperimentBucket("  exp-a ", " u1 ") != HashExperimentBucket("exp-a", "u1") {
		t.Fatal("HashExperimentBucket must trim salt and unitKey")
	}
	if arm, b := AssignExperimentArm("exp-a", "u1", -10); arm != ArmControl || b < 0 || b >= 100 {
		t.Fatalf("negative pct arm=%q bucket=%d", arm, b)
	}
	if arm, _ := AssignExperimentArm("exp-a", "u1", 0); arm != ArmControl {
		t.Fatalf("0 pct arm=%q, want control", arm)
	}
	if arm, _ := AssignExperimentArm("exp-a", "u1", 100); arm != ArmTreatment {
		t.Fatalf("100 pct arm=%q, want treatment", arm)
	}
	if arm, _ := AssignExperimentArm("exp-a", "u1", 250); arm != ArmTreatment {
		t.Fatalf("250 pct arm=%q, want treatment", arm)
	}

	// Exclusive slice allocation and sub-bucket split via exp.ID + ":arm".
	exp50 := ExperimentSpec{ID: "ex-1", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 0, BucketEnd: 50, TreatmentPct: 50}
	exp100 := ExperimentSpec{ID: "ex-1", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 0, BucketEnd: 50, TreatmentPct: 100}
	expEmpty := ExperimentSpec{ID: "ex-empty", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 20, BucketEnd: 20, TreatmentPct: 100}
	inSliceCount, treatCount := 0, 0
	for i := range 2000 {
		u := fmt.Sprintf("unit-%d", i)
		armE, _, inE, assE := AssignExperimentForSpec(expEmpty, u)
		if armE != ArmControl || inE || assE {
			t.Fatalf("empty slice assigned unit %s: arm=%q in=%v assigned=%v", u, armE, inE, assE)
		}
		arm50, bucket, inSlice, assigned := AssignExperimentForSpec(exp50, u)
		if bucket < 50 {
			if !inSlice || !assigned {
				t.Fatalf("bucket %d should be in slice [0,50)", bucket)
			}
			inSliceCount++
			if arm50 == ArmTreatment {
				treatCount++
			}
			arm100, _, in100, ass100 := AssignExperimentForSpec(exp100, u)
			if arm100 != ArmTreatment || !in100 || !ass100 {
				t.Fatalf("100%% exclusive slice should assign treatment, got arm=%q in=%v ass=%v", arm100, in100, ass100)
			}
		} else if inSlice || assigned || arm50 != ArmControl {
			t.Fatalf("bucket %d should be outside slice [0,50), got arm=%q in=%v ass=%v", bucket, arm50, inSlice, assigned)
		}
	}
	if inSliceCount < 850 || inSliceCount > 1150 {
		t.Fatalf("unexpected exclusive slice count %d / 2000", inSliceCount)
	}
	if treatCount < inSliceCount/3 || treatCount > (2*inSliceCount)/3 {
		t.Fatalf("unexpected 50%% sub-bucket treatment count %d / %d", treatCount, inSliceCount)
	}
}

func TestExperimentConfigNormalize(t *testing.T) {
	inSteps := []int{100, 10, 50, 10, 0, 150, 25}
	cfg := (ExperimentConfig{
		RampSteps:                  inSteps,
		RequireApprovalForGraduate: expBoolPtr(false),
	}).Normalize()
	if !slices.Equal(cfg.RampSteps, []int{10, 25, 50, 100}) {
		t.Fatalf("RampSteps = %v, want [10 25 50 100]", cfg.RampSteps)
	}
	if cfg.RequireApproval() {
		t.Fatal("explicit RequireApprovalForGraduate=false should stay false")
	}
	if cfg.CooldownSec != 1800 || cfg.BakeHours != 6 || cfg.BakeMinTrials != 20 || cfg.MinTrialsPerArm != 20 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.SRMAlpha != 0.001 || cfg.MSPRTAlpha != 0.05 || cfg.MSPRTTau != 0.1 || cfg.HardAcceptDropPP != 0.10 || cfg.HardErrorSpikePP != 0.08 {
		t.Fatalf("unexpected stat defaults: %+v", cfg)
	}

	def := DefaultExperimentConfig()
	if !def.RequireApproval() || !slices.Equal(def.RampSteps, []int{10, 25, 50, 75, 100}) {
		t.Fatalf("unexpected DefaultExperimentConfig: %+v", def)
	}
}

func TestExperimentRegistry_CRUDValidationAndEpochs(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Runtime epochs seeded lazily at 1.
	ep1, err := st.CurrentRuntimeEpoch(ctx)
	if err != nil {
		t.Fatalf("CurrentRuntimeEpoch: %v", err)
	}
	if ep1.Epoch != 1 || ep1.Reason != "initial" {
		t.Fatalf("unexpected initial epoch: %+v", ep1)
	}
	ep2, err := st.BumpRuntimeEpoch(ctx, RuntimeEpoch{RuntimeVersion: "v1.14.0", GitSHA: "abc123", Reason: "release", Actor: "ops"})
	if err != nil || ep2.Epoch != 2 || ep2.Reason != "release" {
		t.Fatalf("BumpRuntimeEpoch: ep=%+v err=%v", ep2, err)
	}
	epochs, err := st.ListRuntimeEpochs(ctx)
	if err != nil || len(epochs) != 2 || epochs[0].Epoch != 2 || epochs[1].Epoch != 1 {
		t.Fatalf("ListRuntimeEpochs: %+v err=%v", epochs, err)
	}

	// Empty list returns non-nil slice.
	empty, err := st.ListExperiments(ctx, ExperimentFilter{})
	if err != nil || empty == nil || len(empty) != 0 {
		t.Fatalf("ListExperiments empty: %v err=%v", empty, err)
	}

	// Invalid specs rejected.
	longID := strings.Repeat("a", MaxExperimentIDLen+1)
	for i, bad := range []ExperimentSpec{
		{FlagKey: "f"},
		{ID: "e"},
		{ID: longID, FlagKey: "f"},
		{ID: "e\nbad", FlagKey: "f"},
		{ID: "e", FlagKey: "f\x00"},
		{ID: "e", FlagKey: "f", Layer: "l\x07"},
		{ID: "e", FlagKey: "f", LayerMode: "bogus"},
		{ID: "e", FlagKey: "f", State: "bogus"},
		{ID: "e", FlagKey: "f", TreatmentPct: -1},
		{ID: "e", FlagKey: "f", TreatmentPct: 101},
		{ID: "e", FlagKey: "f", LayerMode: LayerModeExclusive, BucketStart: -1, BucketEnd: 50},
		{ID: "e", FlagKey: "f", LayerMode: LayerModeExclusive, BucketStart: 60, BucketEnd: 50},
		{ID: "e", FlagKey: "f", LayerMode: LayerModeExclusive, BucketStart: 0, BucketEnd: 101},
	} {
		if _, err := st.UpsertExperiment(ctx, bad); !errors.Is(err, ErrInvalidExperiment) {
			t.Fatalf("case %d: expected ErrInvalidExperiment for %+v, got %v", i, bad, err)
		}
	}

	if _, err := st.GetExperiment(ctx, "missing"); !errors.Is(err, ErrExperimentNotFound) {
		t.Fatalf("expected ErrExperimentNotFound, got %v", err)
	}

	// Defaults & epoch inheritance.
	created, err := st.UpsertExperiment(ctx, ExperimentSpec{ID: " exp-1 ", FlagKey: " flag-a "})
	if err != nil {
		t.Fatalf("UpsertExperiment: %v", err)
	}
	if created.ID != "exp-1" || created.FlagKey != "flag-a" || created.Layer != DefaultExperimentLayer ||
		created.LayerMode != LayerModeOrthogonal || created.BucketStart != 0 || created.BucketEnd != 100 ||
		created.State != ExperimentStateDraft || created.RuntimeEpoch != 2 || created.PrimaryMetric != DefaultExperimentPrimaryMetric {
		t.Fatalf("unexpected defaults: %+v", created)
	}

	// Update preserves created_at_ns and sets last_transition_at_ns on pct change.
	updated, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID:           "exp-1",
		FlagKey:      "flag-a",
		TreatmentPct: 25,
		State:        ExperimentStateRunning,
		Config:       ExperimentConfig{RequireApprovalForGraduate: expBoolPtr(false), RampSteps: []int{25, 100}},
	})
	if err != nil {
		t.Fatalf("UpsertExperiment update: %v", err)
	}
	if updated.CreatedAtNs != created.CreatedAtNs || updated.LastTransitionAtNs == 0 || updated.Config.RequireApproval() {
		t.Fatalf("unexpected update: %+v", updated)
	}

	// Round-trip & filter.
	got, err := st.GetExperiment(ctx, "exp-1")
	if err != nil || got.TreatmentPct != 25 || got.Config.RequireApproval() || !slices.Equal(got.Config.RampSteps, []int{25, 100}) {
		t.Fatalf("GetExperiment: %+v err=%v", got, err)
	}
	listed, err := st.ListExperiments(ctx, ExperimentFilter{State: ExperimentStateRunning, FlagKey: "flag-a", Layer: DefaultExperimentLayer})
	if err != nil || len(listed) != 1 || listed[0].ID != "exp-1" {
		t.Fatalf("ListExperiments filtered: %+v err=%v", listed, err)
	}

	// SetExperimentState baking initializes bake_started_at_ns.
	baking, err := st.SetExperimentState(ctx, "exp-1", ExperimentStateBaking)
	if err != nil || baking.BakeStartedAtNs == 0 || baking.State != ExperimentStateBaking {
		t.Fatalf("SetExperimentState baking: %+v err=%v", baking, err)
	}
}

func TestExperimentRegistry_ExclusiveOverlapAndLayerModeConflict(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Orthogonal and exclusive cannot mix in the same layer.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "orth-1", FlagKey: "f1", Layer: "mix", LayerMode: LayerModeOrthogonal, State: ExperimentStateDraft,
	}); err != nil {
		t.Fatalf("create orth-1: %v", err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "excl-1", FlagKey: "f2", Layer: "mix", LayerMode: LayerModeExclusive, BucketStart: 0, BucketEnd: 50, State: ExperimentStateDraft,
	}); !errors.Is(err, ErrExperimentLayerModeConflict) {
		t.Fatalf("expected ErrExperimentLayerModeConflict, got %v", err)
	}

	// Exclusive non-overlapping adjacent slices [0, 50) and [50, 100).
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e1", FlagKey: "fa", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 0, BucketEnd: 50, TreatmentPct: 50, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatalf("create e1: %v", err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e2", FlagKey: "fb", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 50, BucketEnd: 100, TreatmentPct: 50, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatalf("create adjacent e2: %v", err)
	}

	// Overlapping occupying states rejected.
	for _, state := range []ExperimentState{
		ExperimentStateRunning, ExperimentStatePaused, ExperimentStateBaking, ExperimentStateAwaitingGraduationApproval,
	} {
		if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
			ID: "bad-" + state, FlagKey: "fc", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 49, BucketEnd: 60, State: state,
		}); !errors.Is(err, ErrExperimentBucketOverlap) {
			t.Fatalf("state %s: expected ErrExperimentBucketOverlap, got %v", state, err)
		}
	}

	// Draft/killed/rolled_back/graduated do not occupy, so creating overlapping draft succeeds,
	// but promoting to running fails until occupant is killed.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "e3", FlagKey: "fc", Layer: "routing", LayerMode: LayerModeExclusive, BucketStart: 10, BucketEnd: 40, State: ExperimentStateDraft,
	}); err != nil {
		t.Fatalf("create overlapping draft e3: %v", err)
	}
	if _, err := st.SetExperimentState(ctx, "e3", ExperimentStateRunning); !errors.Is(err, ErrExperimentBucketOverlap) {
		t.Fatalf("promote overlapping draft: expected ErrExperimentBucketOverlap, got %v", err)
	}

	// SetExperimentPercentage widening into e1 rejected; updating pct with nil bounds preserves slice.
	if _, err := st.SetExperimentPercentage(ctx, "e2", 80, expIntPtr(40), nil); !errors.Is(err, ErrExperimentBucketOverlap) {
		t.Fatalf("widen e2: expected ErrExperimentBucketOverlap, got %v", err)
	}
	e2Upd, err := st.SetExperimentPercentage(ctx, "e2", 80, nil, nil)
	if err != nil || e2Upd.TreatmentPct != 80 || e2Upd.BucketStart != 50 || e2Upd.BucketEnd != 100 {
		t.Fatalf("SetExperimentPercentage preserve bounds: %+v err=%v", e2Upd, err)
	}

	// Killing e1 frees [0, 50) so e3 can start.
	if _, err := st.SetExperimentState(ctx, "e1", ExperimentStateKilled); err != nil {
		t.Fatalf("kill e1: %v", err)
	}
	if _, err := st.SetExperimentState(ctx, "e3", ExperimentStateRunning); err != nil {
		t.Fatalf("promote e3 after kill: %v", err)
	}

	// Concurrent overlapping UpsertExperiment allows exactly one winner.
	var wins, overlaps atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 12 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			_, err := st.UpsertExperiment(ctx, ExperimentSpec{
				ID: fmt.Sprintf("race-%d", idx), FlagKey: "fr", Layer: "race-layer",
				LayerMode: LayerModeExclusive, BucketStart: 0, BucketEnd: 100, State: ExperimentStateRunning,
			})
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrExperimentBucketOverlap):
				overlaps.Add(1)
			default:
				t.Errorf("race-%d unexpected err: %v", idx, err)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	if wins.Load() != 1 || overlaps.Load() != 11 {
		t.Fatalf("concurrent overlap: wins=%d overlaps=%d, want 1/11", wins.Load(), overlaps.Load())
	}
}

func TestExperimentRegistry_StickyEvalKillGraduateAndConcurrency(t *testing.T) {
	ctx := context.Background()
	st := openTestExperimentStore(t)

	// Missing and empty fail closed without persisting.
	for _, pair := range [][2]string{{"missing", "u1"}, {"", "u1"}, {"flag", ""}} {
		res, err := st.EvalExperiment(ctx, pair[0], pair[1])
		if err != nil || res.Arm != ArmControl || res.Enabled || res.Sticky {
			t.Fatalf("EvalExperiment(%q, %q) = %+v err=%v", pair[0], pair[1], res, err)
		}
	}

	// Draft and paused (unassigned) fail closed without persisting.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-draft", FlagKey: "f-draft", TreatmentPct: 100, State: ExperimentStateDraft,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-paused", FlagKey: "f-paused", TreatmentPct: 100, State: ExperimentStatePaused,
	}); err != nil {
		t.Fatal(err)
	}
	if res, err := st.EvalExperiment(ctx, "f-draft", "u1"); err != nil || res.Enabled || res.Arm != ArmControl {
		t.Fatalf("draft eval: %+v err=%v", res, err)
	}
	if res, err := st.EvalExperiment(ctx, "f-paused", "u1"); err != nil || res.Enabled || res.Arm != ArmControl {
		t.Fatalf("paused eval: %+v err=%v", res, err)
	}
	if list, err := st.ListAssignmentsForUnit(ctx, "u1"); err != nil || len(list) != 0 {
		t.Fatalf("draft/paused must not persist assignments, got %+v err=%v", list, err)
	}

	// Running experiment persists sticky assignment; survives pct drop and pause.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-sticky", FlagKey: "f-sticky", TreatmentPct: 100, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	r1, err := st.EvalExperiment(ctx, "f-sticky", "u-stick")
	if err != nil || r1.Arm != ArmTreatment || !r1.Enabled || r1.Sticky || !r1.InSlice || r1.RuntimeEpoch != 1 {
		t.Fatalf("first eval: %+v err=%v", r1, err)
	}
	if _, err := st.SetExperimentPercentage(ctx, "exp-sticky", 0, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SetExperimentState(ctx, "exp-sticky", ExperimentStatePaused); err != nil {
		t.Fatal(err)
	}
	r2, err := st.EvalExperiment(ctx, "f-sticky", "u-stick")
	if err != nil || r2.Arm != ArmTreatment || !r2.Enabled || !r2.Sticky {
		t.Fatalf("sticky eval across pct=0+pause: %+v err=%v", r2, err)
	}

	// New unit while paused does not get enrolled.
	rNew, err := st.EvalExperiment(ctx, "f-sticky", "u-new")
	if err != nil || rNew.Enabled || rNew.Arm != ArmControl || rNew.Sticky {
		t.Fatalf("new unit while paused: %+v err=%v", rNew, err)
	}

	// Kill and rolled_back immediately override sticky treatment arm.
	if _, err := st.SetExperimentState(ctx, "exp-sticky", ExperimentStateKilled); err != nil {
		t.Fatal(err)
	}
	rKill, err := st.EvalExperiment(ctx, "f-sticky", "u-stick")
	if err != nil || rKill.Arm != ArmControl || rKill.Enabled || rKill.Sticky || rKill.State != ExperimentStateKilled {
		t.Fatalf("killed eval must fail closed: %+v err=%v", rKill, err)
	}
	if _, err := st.SetExperimentState(ctx, "exp-sticky", ExperimentStateRolledBack); err != nil {
		t.Fatal(err)
	}
	rRB, err := st.EvalExperiment(ctx, "f-sticky", "u-stick")
	if err != nil || rRB.Arm != ArmControl || rRB.Enabled || rRB.Sticky {
		t.Fatalf("rolled_back eval must fail closed: %+v err=%v", rRB, err)
	}

	// Graduated enables treatment even for a unit with sticky control assignment.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-grad", FlagKey: "f-grad", TreatmentPct: 0, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if rc, err := st.EvalExperiment(ctx, "f-grad", "u-ctrl"); err != nil || rc.Arm != ArmControl || rc.Enabled {
		t.Fatalf("initial control eval: %+v err=%v", rc, err)
	}
	if _, err := st.SetExperimentState(ctx, "exp-grad", ExperimentStateGraduated); err != nil {
		t.Fatal(err)
	}
	if rg, err := st.EvalExperiment(ctx, "f-grad", "u-ctrl"); err != nil || rg.Arm != ArmTreatment || !rg.Enabled {
		t.Fatalf("graduated eval must enable treatment: %+v err=%v", rg, err)
	}

	// Exclusive disjoint experiments on the same flag_key route cleanly without persisting out-of-slice rows.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "ex-low", FlagKey: "f-excl", Layer: "excl-flag", LayerMode: LayerModeExclusive,
		BucketStart: 0, BucketEnd: 50, TreatmentPct: 100, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "ex-high", FlagKey: "f-excl", Layer: "excl-flag", LayerMode: LayerModeExclusive,
		BucketStart: 50, BucketEnd: 100, TreatmentPct: 0, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	var lowUnit, highUnit string
	for i := range 200 {
		u := fmt.Sprintf("exu-%d", i)
		b := HashExperimentBucket("layer:excl-flag", u)
		if b < 50 && lowUnit == "" {
			lowUnit = u
		} else if b >= 50 && highUnit == "" {
			highUnit = u
		}
	}
	if lowUnit == "" || highUnit == "" {
		t.Fatal("failed to locate low and high exclusive units")
	}
	rl, err := st.EvalExperiment(ctx, "f-excl", lowUnit)
	if err != nil || rl.ExperimentID != "ex-low" || !rl.Enabled || !rl.InSlice {
		t.Fatalf("low exclusive unit: %+v err=%v", rl, err)
	}
	rh, err := st.EvalExperiment(ctx, "f-excl", highUnit)
	if err != nil || rh.ExperimentID != "ex-high" || rh.Enabled || !rh.InSlice {
		t.Fatalf("high exclusive unit: %+v err=%v", rh, err)
	}

	// ActiveArmVector & EvalAllExperiments.
	vec, err := st.ActiveArmVector(ctx, lowUnit)
	if err != nil || len(vec) != 1 || vec["ex-low"] != ArmTreatment {
		t.Fatalf("ActiveArmVector: %+v err=%v", vec, err)
	}
	emptyVec, err := st.ActiveArmVector(ctx, "nobody")
	if err != nil || emptyVec == nil || len(emptyVec) != 0 {
		t.Fatalf("empty ActiveArmVector: %+v err=%v", emptyVec, err)
	}
	rawVec, _ := json.Marshal(emptyVec)
	if string(rawVec) != "{}" {
		t.Fatalf("empty ActiveArmVector JSON = %s, want {}", rawVec)
	}
	all, err := st.EvalAllExperiments(ctx, "u-all")
	if err != nil || len(all) != 6 {
		t.Fatalf("EvalAllExperiments len=%d err=%v", len(all), err)
	}

	// Concurrent EvalExperiment converges to a single sticky winner.
	if _, err := st.UpsertExperiment(ctx, ExperimentSpec{
		ID: "exp-conc", FlagKey: "f-conc", TreatmentPct: 50, State: ExperimentStateRunning,
	}); err != nil {
		t.Fatal(err)
	}
	results := make([]ExperimentEvalResult, 24)
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := range results {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			res, err := st.EvalExperiment(ctx, "f-conc", "u-conc")
			if err != nil {
				t.Errorf("conc eval %d: %v", idx, err)
				return
			}
			results[idx] = res
		}(i)
	}
	close(gate)
	wg.Wait()
	for i := 1; i < len(results); i++ {
		if results[i].Arm != results[0].Arm || results[i].Bucket != results[0].Bucket || results[i].RuntimeEpoch != results[0].RuntimeEpoch {
			t.Fatalf("concurrent eval mismatch: [0]=%+v [%d]=%+v", results[0], i, results[i])
		}
	}
	concRows, err := st.ListAssignmentsForUnit(ctx, "u-conc")
	if err != nil || len(concRows) != 1 {
		t.Fatalf("expected 1 persisted row for u-conc, got %d err=%v", len(concRows), err)
	}
}

func TestExperimentRegistry_FacadeAndNilFailClosed(t *testing.T) {
	ctx := context.Background()
	if NewExperimentRegistry(nil) != nil {
		t.Fatal("NewExperimentRegistry(nil) must return nil")
	}
	var nilReg *ExperimentRegistry
	if res, err := nilReg.EvalExperiment(ctx, "f", "u"); err == nil || res.Arm != ArmControl || res.Enabled {
		t.Fatalf("nil registry EvalExperiment: %+v err=%v", res, err)
	}
	if vec, err := nilReg.ActiveArmVector(ctx, "u"); err == nil || len(vec) != 0 {
		t.Fatalf("nil registry ActiveArmVector: %+v err=%v", vec, err)
	}
	if nilReg.Store() != nil {
		t.Fatal("nil registry Store must be nil")
	}

	st := openTestExperimentStore(t)
	reg := NewExperimentRegistry(st)
	if reg == nil || reg.Store() != st {
		t.Fatal("NewExperimentRegistry failed to wrap store")
	}
	if _, err := reg.UpsertExperiment(ctx, ExperimentSpec{ID: "e-reg", FlagKey: "f-reg", TreatmentPct: 100, State: ExperimentStateRunning}); err != nil {
		t.Fatal(err)
	}
	if res, err := reg.EvalExperiment(ctx, "f-reg", "u-reg"); err != nil || !res.Enabled {
		t.Fatalf("registry EvalExperiment: %+v err=%v", res, err)
	}
	if ep, err := reg.CurrentRuntimeEpoch(ctx); err != nil || ep.Epoch != 1 {
		t.Fatalf("registry CurrentRuntimeEpoch: %+v err=%v", ep, err)
	}
}

package contextelastic

import (
	"errors"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

func TestFariPolicyDigestMatchesSource(t *testing.T) {
	targets, err := faribuild.LoadManifest("fari.gen.json")
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("expected 1 manifest target, got %d", len(targets))
	}
	if err := faribuild.VerifyDigest(targets[0]); err != nil {
		t.Fatalf("VerifyDigest failed (regenerate with faric): %v", err)
	}
	if got := PolicySourceSHA256(); len(got) != 64 {
		t.Fatalf("unexpected PolicySourceSHA256 %q", got)
	}
}

func TestZeroInternalDepsInProductionCode(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Clean(name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2") {
				t.Fatalf("%s must remain a pure-stdlib leaf package with zero internal nectere deps, found %q", name, p)
			}
			if strings.Contains(p, "modernc.org/sqlite") || p == "unsafe" || p == "C" {
				t.Fatalf("%s must not import %q", name, p)
			}
		}
	}
}

func TestPublicHygieneNoWorkstationPathsOrMCodes(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	forbidden := []*regexp.Regexp{
		regexp.MustCompile(`/usr/local/[^/]+/home/`),
		regexp.MustCompile(`~/repos/`),
		regexp.MustCompile(`/Users/`),
		regexp.MustCompile(`MODEL_PLACEHOLDER_`),
		regexp.MustCompile(`\b(?:Elora|Hestia|Luna)\b`),
		regexp.MustCompile(`\bM[0-9]{3,4}\b`),
	}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			continue
		}
		if name == "privacy_test.go" || name == "policy_parity_test.go" {
			// Test files construct adversarial rejection inputs like /Users/example/project.
			continue
		}
		raw, err := os.ReadFile(filepath.Clean(name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		text := string(raw)
		for _, re := range forbidden {
			if loc := re.FindString(text); loc != "" {
				t.Errorf("%s contains forbidden public-hygiene token %q", name, loc)
			}
		}
	}
}

func TestVocabularyDigestAndVersionCompatibility(t *testing.T) {
	d1 := VocabularyDigest()
	d2 := VocabularyDigest()
	if len(d1) != 64 || d1 != d2 {
		t.Fatalf("non-deterministic or malformed VocabularyDigest: %q vs %q", d1, d2)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, d1, true); err != nil {
		t.Fatalf("valid compatibility check failed: %v", err)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, "", false); err != nil {
		t.Fatalf("optional digest rejected: %v", err)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, "", true); !errors.Is(err, ErrIncompatibleVersion) {
		t.Fatalf("missing required digest must fail with ErrIncompatibleVersion, got %v", err)
	}
	if err := CheckVersionCompatibility("nectere/contextelastic/v99", VocabularyVersion, d1, true); !errors.Is(err, ErrIncompatibleVersion) {
		t.Fatalf("mismatched schema must fail, got %v", err)
	}
	if err := CheckVersionCompatibility(SchemaVersion, "nectere/contextelastic-fari/v99", d1, true); !errors.Is(err, ErrIncompatibleVersion) {
		t.Fatalf("mismatched vocabulary version must fail, got %v", err)
	}
	if err := CheckVersionCompatibility(SchemaVersion, VocabularyVersion, strings.Repeat("0", 64), true); !errors.Is(err, ErrIncompatibleVersion) {
		t.Fatalf("mismatched vocabulary digest must fail, got %v", err)
	}
}

func TestFariVocabulariesAndAdversarialInputs(t *testing.T) {
	if DefaultMode() != ModeOff {
		t.Fatalf("DefaultMode() = %q, want %q", DefaultMode(), ModeOff)
	}
	if Mode("").OrDefault() != ModeOff {
		t.Fatalf("empty Mode.OrDefault() = %q, want %q", Mode("").OrDefault(), ModeOff)
	}
	if ModeShadow.OrDefault() != ModeShadow {
		t.Fatalf("ModeShadow.OrDefault() = %q, want %q", ModeShadow.OrDefault(), ModeShadow)
	}

	for i, m := range AllModes() {
		if !m.Valid() {
			t.Errorf("mode %q should be valid", m)
		}
		if m.Rank() != i {
			t.Errorf("mode %q rank = %d, want %d", m, m.Rank(), i)
		}
		wantMut := m == ModeExperiment || m == ModeCanary || m == ModeActive
		if m.CanMutate() != wantMut {
			t.Errorf("mode %q CanMutate() = %v, want %v", m, m.CanMutate(), wantMut)
		}
	}
	for i, tier := range AllTiers() {
		if !tier.Valid() || tier.Rank() != i || tier.Label() == "" {
			t.Errorf("tier %q invalid (rank=%d, label=%q)", tier, tier.Rank(), tier.Label())
		}
	}
	for _, l := range AllLivenessStates() {
		if !l.Valid() {
			t.Errorf("liveness %q should be valid", l)
		}
	}
	for _, tc := range AllTrustClasses() {
		if !tc.Valid() {
			t.Errorf("trust class %q should be valid", tc)
		}
	}
	for _, mc := range AllMeteringClasses() {
		if !mc.Valid() {
			t.Errorf("metering class %q should be valid", mc)
		}
	}
	if NormalizeMeteringClass("WTU") != MeteringToken || NormalizeMeteringClass("call_metered") != MeteringCall || NormalizeMeteringClass("other") != MeteringUnknown {
		t.Fatal("NormalizeMeteringClass failed expected mapping")
	}
	for _, arm := range AllArmIDs() {
		if !arm.Valid() {
			t.Errorf("arm %q should be valid", arm)
		}
	}
	for _, tp := range AllTriggerPoints() {
		if !tp.Valid() {
			t.Errorf("trigger %q should be valid", tp)
		}
	}
	for _, a := range AllActionKinds() {
		if !a.Valid() {
			t.Errorf("action %q should be valid", a)
		}
	}
	for _, op := range AllBlockOpKinds() {
		if !op.Valid() {
			t.Errorf("block_op %q should be valid", op)
		}
	}
	for _, prov := range AllTokenProvenances() {
		if !prov.Valid() {
			t.Errorf("token provenance %q should be valid", prov)
		}
	}
	for _, rc := range AllReasonCodes() {
		if !rc.Valid() {
			t.Errorf("reason code %q should be valid", rc)
		}
	}
	for _, es := range AllEffectStates() {
		if !es.Valid() {
			t.Errorf("effect state %q should be valid", es)
		}
	}
	for _, hs := range AllHostSurfaces() {
		if !hs.Valid() {
			t.Errorf("host surface %q should be valid", hs)
		}
	}
	for _, cf := range AllCapabilityFlags() {
		if !cf.Valid() {
			t.Errorf("capability flag %q should be valid", cf)
		}
	}

	adversarial := []string{
		"", " ", "\t", "OFF", "L1 ", " keep", "unknown_item",
		"keep\x00", "keep\n", "\xff\xfe",
		strings.Repeat("a", MaxFariTextBytes),
		strings.Repeat("a", MaxFariTextBytes+1),
	}
	for _, bad := range adversarial {
		if Mode(bad).Valid() || Tier(bad).Valid() || Liveness(bad).Valid() ||
			TrustClass(bad).Valid() || MeteringClass(bad).Valid() || ArmID(bad).Valid() ||
			TriggerPoint(bad).Valid() || ActionKind(bad).Valid() || BlockOpKind(bad).Valid() ||
			TokenProvenance(bad).Valid() || ReasonCode(bad).Valid() || EffectState(bad).Valid() ||
			HostSurface(bad).Valid() || CapabilityFlag(bad).Valid() || checkRoleValid(bad) {
			t.Errorf("adversarial string %q accepted by closed Fari vocabulary", bad)
		}
	}
}

func TestFariArmMasksAndFactorialMatrix(t *testing.T) {
	expectedMasks := map[ArmID][4]bool{
		ArmA:             {false, false, false, false},
		ArmB:             {true, false, false, false},
		ArmC:             {false, true, false, false},
		ArmD:             {false, false, true, false},
		ArmE:             {true, true, false, false},
		ArmF:             {true, false, true, false},
		ArmG:             {false, true, true, false},
		ArmH:             {true, true, true, false},
		ArmProductionRef: {false, false, false, true},
	}
	for _, arm := range AllArmIDs() {
		mask, err := ArmMaskFor(arm)
		if err != nil {
			t.Fatalf("ArmMaskFor(%s): %v", arm, err)
		}
		if err := mask.Validate(); err != nil {
			t.Fatalf("mask.Validate(%s): %v", arm, err)
		}
		want := expectedMasks[arm]
		if [4]bool{mask.ModelTaper, mask.ContextManage, mask.Admission, mask.ProductionRef} != want {
			t.Fatalf("arm %s bits mismatch: got %+v", arm, mask)
		}
		// Flipping any switch must fail Fari validation.
		flipped := mask
		flipped.Admission = !flipped.Admission
		if err := flipped.Validate(); err == nil {
			t.Errorf("corrupted mask for arm %s passed validation", arm)
		}
	}
	if _, err := ArmMaskFor("Z"); err == nil {
		t.Fatal("ArmMaskFor invalid arm must fail")
	}

	// Exhaustive 9x13 ArmID x ActionKind parity check.
	for _, arm := range AllArmIDs() {
		mask, _ := ArmMaskFor(arm)
		for _, act := range AllActionKinds() {
			got := mask.AllowsAction(act)
			var want bool
			switch act {
			case ActionKeep, ActionDefer, ActionRestore, ActionEscalate, ActionBlock:
				want = true
			case ActionAdmit:
				want = !mask.ProductionRef && mask.Admission
			case ActionDemote, ActionProject, ActionRotate:
				want = !mask.ProductionRef && mask.ContextManage
			case ActionCompact:
				want = mask.ProductionRef || mask.ContextManage
			case ActionChangeEffort, ActionChangeModel:
				want = mask.ProductionRef || mask.ModelTaper
			case ActionJointTransition:
				want = !mask.ProductionRef && (arm == ArmE || arm == ArmF || arm == ArmG || arm == ArmH)
			}
			if got != want {
				t.Errorf("arm %s AllowsAction(%s) = %v, want %v", arm, act, got, want)
			}
		}
	}
}

func TestFariEffectTransitionsPinAndSafetyGates(t *testing.T) {
	allowedTransitions := map[[2]EffectState]bool{
		{EffectProposed, EffectEligible}:       true,
		{EffectProposed, EffectUnchanged}:      true,
		{EffectProposed, EffectStale}:          true,
		{EffectProposed, EffectFailed}:         true,
		{EffectProposed, EffectUnknown}:        true,
		{EffectEligible, EffectDispatched}:     true,
		{EffectEligible, EffectUnchanged}:      true,
		{EffectEligible, EffectStale}:          true,
		{EffectEligible, EffectFailed}:         true,
		{EffectEligible, EffectUnknown}:        true,
		{EffectDispatched, EffectAcknowledged}: true,
		{EffectDispatched, EffectConfirmed}:    true,
		{EffectDispatched, EffectUnchanged}:    true,
		{EffectDispatched, EffectStale}:        true,
		{EffectDispatched, EffectFailed}:       true,
		{EffectDispatched, EffectUnknown}:      true,
		{EffectAcknowledged, EffectConfirmed}:  true,
		{EffectAcknowledged, EffectUnchanged}:  true,
		{EffectAcknowledged, EffectStale}:      true,
		{EffectAcknowledged, EffectFailed}:     true,
		{EffectAcknowledged, EffectUnknown}:    true,
	}
	for _, from := range AllEffectStates() {
		for _, to := range AllEffectStates() {
			err := CheckEffectTransition(from, to)
			want := allowedTransitions[[2]EffectState{from, to}]
			if (err == nil) != want {
				t.Errorf("CheckEffectTransition(%s -> %s): err=%v, wantAllowed=%v", from, to, err, want)
			}
		}
	}

	if err := CheckPinTierAllowed(true, TierL0); err != nil {
		t.Fatalf("pinned L0 must be allowed: %v", err)
	}
	for _, lower := range []Tier{TierL1, TierL2, TierL3, TierL4} {
		if err := CheckPinTierAllowed(true, lower); !errors.Is(err, ErrPolicyDenied) {
			t.Errorf("pinned block in %s must fail with ErrPolicyDenied, got %v", lower, err)
		}
	}

	// Role & MutationSafetyGate checks.
	armH, _ := ArmMaskFor(ArmH)
	// Verifier cannot mutate working set even in active mode.
	if _, err := CheckMutationSafetyGate(MutationGateInput{
		Mode: ModeActive, Arm: armH, Role: "verifier", Action: ActionProject, RestoreAvailable: true,
	}); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("verifier project must fail authority, got %v", err)
	}
	// Verifier can still restore original evidence.
	if ruling, err := CheckMutationSafetyGate(MutationGateInput{
		Mode: ModeOff, Arm: armH, Role: "verifier", Action: ActionRestore,
	}); err != nil || ruling != "allowed" {
		t.Fatalf("verifier restore failed: ruling=%q err=%v", ruling, err)
	}
	// ModeOff blocks optimization mutations; ModeShadow returns shadow_only.
	if _, err := CheckMutationSafetyGate(MutationGateInput{
		Mode: ModeOff, Arm: armH, Role: "worker", Action: ActionProject, RestoreAvailable: true,
	}); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("mode off must deny project, got %v", err)
	}
	if ruling, err := CheckMutationSafetyGate(MutationGateInput{
		Mode: ModeShadow, Arm: armH, Role: "worker", Action: ActionProject, RestoreAvailable: true,
	}); err != nil || ruling != "shadow_only" {
		t.Fatalf("mode shadow expected shadow_only, got ruling=%q err=%v", ruling, err)
	}
	// Unsafe boundary checks block mutations in experiment mode.
	unsafeCases := []struct {
		name string
		in   MutationGateInput
	}{
		{"streaming", MutationGateInput{Mode: ModeExperiment, Arm: armH, Role: "worker", Action: ActionProject, Streaming: true, RestoreAvailable: true}},
		{"pending_review", MutationGateInput{Mode: ModeExperiment, Arm: armH, Role: "worker", Action: ActionProject, PendingReview: true, RestoreAvailable: true}},
		{"incomplete_group", MutationGateInput{Mode: ModeExperiment, Arm: armH, Role: "worker", Action: ActionProject, IncompleteGroup: true, RestoreAvailable: true}},
		{"coverage_gap", MutationGateInput{Mode: ModeExperiment, Arm: armH, Role: "worker", Action: ActionProject, CoverageGap: true, RestoreAvailable: true}},
		{"admit_no_restore", MutationGateInput{Mode: ModeExperiment, Arm: armH, Role: "worker", Action: ActionAdmit, RestoreAvailable: false}},
		{"demote_no_restore", MutationGateInput{Mode: ModeExperiment, Arm: armH, Role: "worker", Action: ActionDemote, RestoreAvailable: false}},
	}
	for _, tc := range unsafeCases {
		if _, err := CheckMutationSafetyGate(tc.in); !errors.Is(err, ErrPolicyDenied) {
			t.Errorf("%s: expected ErrPolicyDenied, got %v", tc.name, err)
		}
	}
}

func TestHostCapabilitiesDefaultFalseRevokeAndBaselineMatrix(t *testing.T) {
	if len(AllCapabilityFlags()) != 9 {
		t.Fatalf("expected 9 capability flags, got %d", len(AllCapabilityFlags()))
	}
	var zeroCaps HostCapabilities
	newCaps := NewHostCapabilities(HostDirectBuilder, "worker")
	for _, f := range AllCapabilityFlags() {
		if zeroCaps.Has(f) {
			t.Errorf("zero HostCapabilities has %q=true; must default false", f)
		}
		if newCaps.Has(f) {
			t.Errorf("NewHostCapabilities has %q=true; must default false", f)
		}
	}

	// Independent enable, unknown distinction, and revocation.
	newCaps.AdmitOwned = true
	newCaps.RestoreRef = true
	if !newCaps.SupportsAction(ActionAdmit) {
		t.Fatal("ActionAdmit should succeed when AdmitOwned and RestoreRef are true")
	}
	if newCaps.SupportsAction(ActionProject) {
		t.Fatal("ActionProject must not succeed without ProjectMessages, VerifyEffect, and RestoreRef")
	}
	if err := newCaps.MarkUnknown(CapProjectMessages); err != nil {
		t.Fatalf("MarkUnknown: %v", err)
	}
	if newCaps.Has(CapProjectMessages) || !newCaps.IsUnknown(CapProjectMessages) {
		t.Fatal("unknown flag must report IsUnknown=true and Has=false")
	}
	if err := newCaps.CheckAction(ActionProject); !errors.Is(err, ErrInvalidCapability) {
		t.Fatalf("expected ErrInvalidCapability on unknown ProjectMessages, got %v", err)
	}
	// ActionProject must still fail if ProjectMessages and VerifyEffect are true but RestoreRef is false.
	projNoRestore := NewHostCapabilities(HostDirectBuilder, "worker")
	projNoRestore.ProjectMessages = true
	projNoRestore.VerifyEffect = true
	if err := projNoRestore.CheckAction(ActionProject); !errors.Is(err, ErrInvalidCapability) {
		t.Fatalf("ActionProject without CapRestoreRef must fail with ErrInvalidCapability, got %v", err)
	}
	if err := newCaps.Revoke(CapAdmitOwned, "driver_error"); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if newCaps.Has(CapAdmitOwned) || newCaps.SupportsAction(ActionAdmit) {
		t.Fatal("revoked AdmitOwned must immediately disable ActionAdmit")
	}
	if newCaps.CapabilityRev < 3 {
		t.Fatalf("expected CapabilityRev >= 3 after MarkUnknown+Revoke, got %d", newCaps.CapabilityRev)
	}

	// Contradictory true + unknown or true + revoked fails Validate().
	badUnknown := NewHostCapabilities(HostFake, "worker")
	badUnknown.ObserveTurn = true
	badUnknown.Unknown = []CapabilityFlag{CapObserveTurn}
	if err := badUnknown.Validate(); !errors.Is(err, ErrInvalidCapability) {
		t.Fatalf("contradictory true+unknown must fail validation, got %v", err)
	}

	// Clone isolation and digest determinism.
	d1, err := newCaps.CanonicalDigest()
	if err != nil {
		t.Fatalf("newCaps.CanonicalDigest: %v", err)
	}
	clonedCaps := newCaps.Clone()
	clonedCaps.Revoked[CapAdmitOwned] = "mutated"
	clonedCaps.Unknown[0] = CapVerifyEffect
	d2, _ := newCaps.CanonicalDigest()
	if d1 != d2 {
		t.Fatal("mutating cloned HostCapabilities altered original digest")
	}

	// BaselineCapabilityMatrix covers every host surface cleanly.
	matrix := BaselineCapabilityMatrix()
	if err := CheckCapabilityMatrix(matrix); err != nil {
		t.Fatalf("CheckCapabilityMatrix: %v", err)
	}
	list := BaselineCapabilityList()
	if len(list) != len(AllHostSurfaces()) {
		t.Fatalf("BaselineCapabilityList length = %d, want %d", len(list), len(AllHostSurfaces()))
	}
	if matrix[HostVerifier].SupportsAction(ActionProject) || matrix[HostCoordinator].SupportsAction(ActionCompact) {
		t.Fatal("baseline verifier/coordinator must not support mutating actions")
	}
	if !matrix[HostAntigravity].IsUnknown(CapVerifyEffect) {
		t.Fatal("baseline antigravity must mark verify_effect unknown")
	}
}

func TestFrozenRecordsValidateDigestCloneAndExecutability(t *testing.T) {
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)

	// 1. ScopeHandle reauthorization & clone/digest.
	hdl := validTestBlock(now).Scope
	if err := hdl.CanMaterialize(now, "scope_01", "worker", "implementation"); err != nil {
		t.Fatalf("valid ScopeHandle materialization rejected: %v", err)
	}
	if err := hdl.CanMaterialize(now, "scope_other", "worker", "implementation"); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("cross-scope materialization must fail, got %v", err)
	}
	if err := hdl.CanMaterialize(now.Add(2*time.Hour), "scope_01", "worker", "implementation"); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("expired handle materialization must fail, got %v", err)
	}
	revHdl := hdl.Clone()
	revHdl.Revoked = true
	if err := revHdl.CanMaterialize(now, "scope_01", "worker", "implementation"); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("revoked handle materialization must fail, got %v", err)
	}

	// 2. BlockMeta validate, digest, clone isolation.
	blk := validTestBlock(now)
	bd1, err := blk.CanonicalDigest()
	if err != nil {
		t.Fatalf("BlockMeta.CanonicalDigest: %v", err)
	}
	blkClone := blk.Clone()
	blkClone.ReferenceIDs[0] = "mutated_ref"
	blkClone.PinReasons[0] = "mutated_pin"
	bd2, _ := blk.CanonicalDigest()
	if bd1 != bd2 {
		t.Fatal("mutating cloned BlockMeta altered original digest")
	}
	badPinned := blk.Clone()
	badPinned.Tier = TierL2
	if err := badPinned.Validate(); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("pinned BlockMeta in L2 must fail, got %v", err)
	}

	// 3. BlockOp validate, digest, clone + L0 demote rejection.
	op := BlockOp{
		Op:              BlockOpDemote,
		BlockID:         "blk_warm_01",
		ProtocolGroupID: "grp_01",
		FromTier:        TierL1,
		ToTier:          TierL2,
		SourceVersion:   1,
		BeforeTokens:    1200,
		AfterTokens:     300,
		PreservesGroup:  true,
		RestoreHandleID: "hdl_01",
		Shortened:       true,
	}
	if _, err := op.CanonicalDigest(); err != nil {
		t.Fatalf("valid BlockOp failed digest: %v", err)
	}
	badOp := op.Clone()
	badOp.FromTier = TierL0
	if err := badOp.Validate(); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("demoting L0 BlockOp must fail, got %v", err)
	}
	splitOp := op.Clone()
	splitOp.PreservesGroup = false
	if err := splitOp.Validate(); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("group-splitting demote BlockOp must fail, got %v", err)
	}

	// 4. ContextSnapshot validate, digest, clone, untrusted rejection.
	snap := validTestSnapshot(now)
	sd1, err := snap.CanonicalDigest()
	if err != nil {
		t.Fatalf("ContextSnapshot.CanonicalDigest: %v", err)
	}
	snapClone := snap.Clone()
	snapClone.CoverageGaps = append(snapClone.CoverageGaps, "extra_gap")
	snapClone.UnknownFields = append(snapClone.UnknownFields, "extra_unk")
	sd2, _ := snap.CanonicalDigest()
	if sd1 != sd2 {
		t.Fatal("mutating cloned ContextSnapshot altered original digest")
	}
	untrustedSnap := snap.Clone()
	untrustedSnap.TrustedSource = false
	if err := untrustedSnap.Validate(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("untrusted ContextSnapshot must fail, got %v", err)
	}

	// 5. Candidate validate, digest, clone, NaN/Inf rejection.
	cand := validTestCandidate()
	cd1, err := cand.CanonicalDigest()
	if err != nil {
		t.Fatalf("Candidate.CanonicalDigest: %v", err)
	}
	candClone := cand.Clone()
	candClone.BlockOps[0].AfterTokens = 999
	candClone.RequiredCaps[0] = CapNativeCompact
	cd2, _ := cand.CanonicalDigest()
	if cd1 != cd2 {
		t.Fatal("mutating cloned Candidate altered original digest")
	}
	nanCand := cand.Clone()
	nanCand.EstimatedCost.TotalUnits = math.NaN()
	if err := nanCand.Validate(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("NaN cost Candidate must fail, got %v", err)
	}

	// 6. Decision idempotent ID, digest, clone, and live executability checks.
	dec := validTestDecision(now, snap)
	id2, err := ComputeDecisionID(snap.ScopeID, snap.EventID, sd1, snap.PolicyRevision, snap.Arm.Arm)
	if err != nil || id2 != dec.DecisionID {
		t.Fatalf("ComputeDecisionID not idempotent: %q vs %q (err=%v)", id2, dec.DecisionID, err)
	}
	dd1, err := dec.CanonicalDigest()
	if err != nil {
		t.Fatalf("Decision.CanonicalDigest: %v", err)
	}
	decClone := dec.Clone()
	decClone.ReasonCodes[0] = ReasonWindowLimit
	decClone.Telemetry.ObservedFields[0] = "mutated"
	decClone.RequiredCaps[0] = CapAtomicRebind
	dd2, _ := dec.CanonicalDigest()
	if dd1 != dd2 {
		t.Fatal("mutating cloned Decision altered original digest")
	}

	// Disallowed arm action fails Decision.Validate().
	armADec := dec.Clone()
	armADec.Arm, _ = ArmMaskFor(ArmA)
	if err := armADec.Validate(); !errors.Is(err, ErrUnsupportedAction) {
		t.Fatalf("arm A allowing ActionProject must fail, got %v", err)
	}

	// ModeOff forbids non-restore ShadowOnly=false.
	offActuate := dec.Clone()
	offActuate.Mode = ModeOff
	offActuate.ShadowOnly = false
	if err := offActuate.Validate(); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("ModeOff non-restore ShadowOnly=false must fail, got %v", err)
	}

	// Executable live revalidation passes when capabilities and revisions match.
	caps := NewHostCapabilities(HostDirectBuilder, "worker")
	caps.ObserveTurn = true
	caps.ProjectMessages = true
	caps.VerifyEffect = true
	caps.RestoreRef = true
	live := LiveContextState{
		Now:                now.Add(10 * time.Second),
		PolicyRevision:     dec.PolicyRevision,
		Mode:               dec.Mode,
		Arm:                dec.Arm.Arm,
		PlanHead:           snap.PlanHead,
		AuthorityEpoch:     snap.AuthorityEpoch,
		TaskGeneration:     snap.TaskGeneration,
		WorkingSetRevision: snap.WorkingSetRevision,
		BudgetRevision:     snap.BudgetRevision,
		RestoreAvailable:   true,
	}
	if err := CheckDecisionExecutable(snap, dec, caps, live); err != nil {
		t.Fatalf("CheckDecisionExecutable failed on valid state: %v", err)
	}
	// Stale plan head, expired deadline, streaming, missing capability all fail closed.
	stalePlan := live
	stalePlan.PlanHead = "plan_head_newer"
	if err := CheckDecisionExecutable(snap, dec, caps, stalePlan); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("stale plan_head must fail, got %v", err)
	}
	expired := live
	expired.Now = dec.Deadline.Add(time.Second)
	if err := CheckDecisionExecutable(snap, dec, caps, expired); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("expired decision must fail, got %v", err)
	}
	streaming := live
	streaming.Streaming = true
	if err := CheckDecisionExecutable(snap, dec, caps, streaming); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("streaming state must fail, got %v", err)
	}
	capsNoProj := caps.Clone()
	_ = capsNoProj.Revoke(CapProjectMessages, "session_drift")
	if err := CheckDecisionExecutable(snap, dec, capsNoProj, live); !errors.Is(err, ErrInvalidCapability) {
		t.Fatalf("revoked ProjectMessages must fail, got %v", err)
	}

	// Restore remains permitted even when ModeOff disables optimization.
	restoreSnap := snap.Clone()
	restoreSnap.Mode = ModeOff
	restoreDigest, err := restoreSnap.CanonicalDigest()
	if err != nil {
		t.Fatalf("restoreSnap.CanonicalDigest: %v", err)
	}
	restoreDec := dec.Clone()
	restoreDec.Mode = ModeOff
	restoreDec.SnapshotDigest = restoreDigest
	restoreDec.ShadowOnly = false
	restoreDec.RequiredCaps = []CapabilityFlag{CapRestoreRef}
	restoreDec.SelectedCandidate.Action = ActionRestore
	restoreDec.SelectedCandidate.BlockOps = []BlockOp{{
		Op: BlockOpRestore, BlockID: "blk_01", SourceVersion: 1,
		BeforeTokens: 200, AfterTokens: 1200, PreservesGroup: true, RestoreHandleID: "hdl_01",
	}}
	restoreLive := live
	restoreLive.Mode = ModeOff
	if err := CheckDecisionExecutable(restoreSnap, restoreDec, caps, restoreLive); err != nil {
		t.Fatalf("authorized ActionRestore in ModeOff must remain allowed, got %v", err)
	}

	// Regression tests for witness-identified fail-closed invariants.
	// A) ScopeHandle.CanMaterialize must fail closed on zero now (when expiring) and empty purpose for non-verifier.
	if err := hdl.CanMaterialize(time.Time{}, "scope_01", "worker", "implementation"); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("zero now on expiring ScopeHandle must fail, got %v", err)
	}
	if err := hdl.CanMaterialize(now, "scope_01", "worker", ""); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("empty callerPurpose for non-verifier must fail, got %v", err)
	}
	if err := hdl.CanMaterialize(now, "scope_01", "verifier", ""); err != nil {
		t.Fatalf("verifier with empty callerPurpose should be allowed, got %v", err)
	}

	// B) BlockMeta.Shortened requires OriginalTokens > 0 and >= TokenEstimate.
	shortZero := blk.Clone()
	shortZero.Shortened = true
	shortZero.OriginalTokens = 0
	if err := shortZero.Validate(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("shortened BlockMeta with OriginalTokens=0 must fail, got %v", err)
	}
	shortSmaller := blk.Clone()
	shortSmaller.Shortened = true
	shortSmaller.OriginalTokens = 100
	if err := shortSmaller.Validate(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("shortened BlockMeta with OriginalTokens < TokenEstimate must fail, got %v", err)
	}

	// C) BlockOp reduces/moves must reject L0 pins and group splits across all reducing ops, plus invalid demote tiers.
	for _, kind := range []BlockOpKind{BlockOpDemote, BlockOpProject, BlockOpAdmitView, BlockOpDedupe} {
		pinOp := BlockOp{Op: kind, BlockID: "blk_pin", FromTier: TierL0, ToTier: TierL3, SourceVersion: 1, PreservesGroup: true}
		if err := pinOp.Validate(); !errors.Is(err, ErrPolicyDenied) {
			t.Errorf("%s on L0 pin must fail ErrPolicyDenied, got %v", kind, err)
		}
		splitGroupOp := BlockOp{Op: kind, BlockID: "blk_g", FromTier: TierL1, ToTier: TierL2, SourceVersion: 1, PreservesGroup: false}
		if err := splitGroupOp.Validate(); !errors.Is(err, ErrPolicyDenied) {
			t.Errorf("%s with PreservesGroup=false must fail ErrPolicyDenied, got %v", kind, err)
		}
	}
	emptyFromDemote := BlockOp{Op: BlockOpDemote, BlockID: "blk_d", ToTier: TierL2, SourceVersion: 1, PreservesGroup: true}
	if err := emptyFromDemote.Validate(); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("demote with empty FromTier must fail, got %v", err)
	}
	sameTierDemote := BlockOp{Op: BlockOpDemote, BlockID: "blk_d", FromTier: TierL2, ToTier: TierL2, SourceVersion: 1, PreservesGroup: true}
	if err := sameTierDemote.Validate(); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("demote to same/warmer tier must fail, got %v", err)
	}

	// D) CheckDecisionExecutable must fail closed on sparse LiveContextState, digest/event mismatch, and idle/clean-lease gates.
	if err := CheckDecisionExecutable(snap, dec, caps, LiveContextState{RestoreAvailable: true}); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("sparse LiveContextState missing Now/revisions must fail ErrPolicyDenied, got %v", err)
	}
	missingPlanLive := live
	missingPlanLive.PlanHead = ""
	if err := CheckDecisionExecutable(snap, dec, caps, missingPlanLive); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("empty live.PlanHead when ExpectedPlanHead pinned must fail, got %v", err)
	}
	missingEpochLive := live
	missingEpochLive.AuthorityEpoch = 0
	if err := CheckDecisionExecutable(snap, dec, caps, missingEpochLive); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("zero live.AuthorityEpoch when pinned must fail, got %v", err)
	}
	badDigestDec := dec.Clone()
	badDigestDec.SnapshotDigest = strings.Repeat("b", 64)
	if err := CheckDecisionExecutable(snap, badDigestDec, caps, live); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("mismatched dec.SnapshotDigest must fail, got %v", err)
	}
	badEventDec := dec.Clone()
	badEventDec.EventID = "ev_other"
	if err := CheckDecisionExecutable(snap, badEventDec, caps, live); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("mismatched dec.EventID must fail, got %v", err)
	}

	// Idle boundary and clean lease preconditions for ActionRotate.
	rotCaps := caps.Clone()
	rotCaps.FreshSession = true
	rotCaps.AtomicRebind = true
	rotDec := dec.Clone()
	rotDec.SelectedCandidate.Action = ActionRotate
	rotDec.SelectedCandidate.BlockOps = nil
	rotDec.SelectedCandidate.Preconditions.RequiresIdleBoundary = true
	rotDec.SelectedCandidate.Preconditions.RequiresCleanLease = true
	rotDec.RequiredCaps = []CapabilityFlag{CapFreshSession, CapAtomicRebind}
	if err := CheckDecisionExecutable(snap, rotDec, rotCaps, live); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("ActionRotate without AtIdleBoundary must fail, got %v", err)
	}
	rotLiveIdle := live
	rotLiveIdle.AtIdleBoundary = true
	if err := CheckDecisionExecutable(snap, rotDec, rotCaps, rotLiveIdle); !errors.Is(err, ErrPolicyDenied) {
		t.Fatalf("ActionRotate without CleanLease must fail, got %v", err)
	}
	rotLiveClean := rotLiveIdle
	rotLiveClean.CleanLease = true
	if err := CheckDecisionExecutable(snap, rotDec, rotCaps, rotLiveClean); err != nil {
		t.Fatalf("ActionRotate with AtIdleBoundary and CleanLease should succeed, got %v", err)
	}

	// 7. EffectReceipt local confirmation without pretending provider cache hit.
	rec := validTestReceipt(now, dec)
	rd1, err := rec.CanonicalDigest()
	if err != nil {
		t.Fatalf("EffectReceipt.CanonicalDigest: %v", err)
	}
	recClone := rec.Clone()
	recClone.ActualUsage.CacheReadTokens = 9999
	*recClone.Accepted = false
	rd2, _ := rec.CanonicalDigest()
	if rd1 != rd2 {
		t.Fatal("mutating cloned EffectReceipt altered original digest")
	}
	if !rec.LocalProjected || rec.ActualUsage.ProviderCacheObserved {
		t.Fatal("expected local projection confirmation without fake provider cache observation")
	}
}

func validTestBlock(now time.Time) BlockMeta {
	return BlockMeta{
		BlockID: "blk_01",
		Scope: ScopeHandle{
			HandleID:      "hdl_01",
			ScopeID:       "scope_01",
			SourceKind:    "test_result",
			SourceVersion: 1,
			OriginRole:    "worker",
			Purpose:       "implementation",
			Trust:         TrustObserved,
			ExpiresAt:     now.Add(time.Hour),
		},
		SourceKind:       "test_result",
		SourceVersion:    1,
		Role:             "tool",
		OriginalPosition: 3,
		ProtocolGroupID:  "grp_01",
		TokenEstimate:    1200,
		TokenProvenance:  TokenProvExactProvider,
		FirstSeenTurn:    1,
		LastSeenTurn:     4,
		LastExplicitUse:  4,
		FirstSeenAt:      now.Add(-5 * time.Minute),
		LastSeenAt:       now,
		ReferenceIDs:     []string{"ref_01"},
		PinReasons:       []string{"active_obligation"},
		Tier:             TierL0,
		Liveness:         LivenessPinned,
		Freshness:        1,
		ExpiresAt:        now.Add(time.Hour),
		RestoreAvailable: true,
		Trust:            TrustObserved,
	}
}

func validTestSnapshot(now time.Time) ContextSnapshot {
	return ContextSnapshot{
		SchemaVersion:          SchemaVersion,
		VocabularyVersion:      VocabularyVersion,
		VocabularyDigest:       VocabularyDigest(),
		SnapshotID:             "snap_01",
		TriggerPoint:           TriggerPostTurn,
		EventID:                "ev_01",
		StreamSeq:              1,
		SessionIncarnation:     "sess_01",
		ScopeID:                "scope_01",
		TaskID:                 "task_01",
		TaskGeneration:         1,
		LogicalTurn:            4,
		ToolRound:              2,
		NodePhase:              "execute",
		PlanHead:               "plan_01",
		AuthorityEpoch:         1,
		PolicyRevision:         "pol_v1",
		ModelRevision:          "cat_std_v1",
		PriceRevision:          "price_v1",
		CapabilityRevision:     1,
		WorkingSetRevision:     3,
		BudgetRevision:         2,
		Mode:                   ModeExperiment,
		Arm:                    ArmMask{Arm: ArmH, ModelTaper: true, ContextManage: true, Admission: true},
		Metering:               MeteringToken,
		HostSurface:            HostDirectBuilder,
		Role:                   "worker",
		TurnDecisionSnapshotID: "td_snap_01",
		TurnDecisionDigest:     strings.Repeat("a", 64),
		ObservedCoveragePct:    100,
		CoverageGaps:           []string{},
		UnknownFields:          []string{"cache_ttl"},
		ActiveBlockCount:       8,
		ActiveTokensEstimate:   14000,
		HardWindowTokens:       200000,
		ElasticTargetTokens:    48000,
		ObservedAt:             now,
		TrustedSource:          true,
	}
}

func validTestCandidate() Candidate {
	return Candidate{
		CandidateID:          "cand_proj_01",
		Action:               ActionProject,
		RetainedPrefix:       Int64Range{Min: 8000, Max: 10000},
		PredictedFutureCalls: Int64Range{Min: 3, Max: 8},
		PredictedReuse:       Int64Range{Min: 16000, Max: 40000},
		BlockOps: []BlockOp{{
			Op:              BlockOpProject,
			BlockID:         "blk_warm_01",
			ProtocolGroupID: "grp_02",
			FromTier:        TierL1,
			ToTier:          TierL2,
			SourceVersion:   1,
			BeforeTokens:    4000,
			AfterTokens:     600,
			PreservesGroup:  true,
			RestoreHandleID: "hdl_02",
			Shortened:       true,
		}},
		EstimatedCost: CostEstimate{
			InferenceUnits:   1.2,
			CacheUnits:       0.4,
			RetrievalUnits:   0.1,
			TotalUnits:       1.7,
			FirstCallUnits:   0.7,
			WarmFollowUnits:  1.0,
			ConservativeSave: 3.0,
			ConservativeCost: 1.5,
		},
		Confidence: 0.85,
		Preconditions: SafetyPreconditions{
			ExpectedPlanHead:           "plan_01",
			ExpectedAuthorityEpoch:     1,
			ExpectedTaskGeneration:     1,
			ExpectedWorkingSetRevision: 3,
			ExpectedBudgetRevision:     2,
			RequiresNonStreaming:       true,
			RequiresCompleteToolGroups: true,
		},
		FallbackAction: ActionKeep,
		RequiredCaps:   []CapabilityFlag{CapProjectMessages, CapVerifyEffect},
	}
}

func validTestDecision(now time.Time, snap ContextSnapshot) Decision {
	snapDigest, _ := snap.CanonicalDigest()
	decID, _ := ComputeDecisionID(snap.ScopeID, snap.EventID, snapDigest, snap.PolicyRevision, snap.Arm.Arm)
	return Decision{
		SchemaVersion:       SchemaVersion,
		VocabularyVersion:   VocabularyVersion,
		VocabularyDigest:    VocabularyDigest(),
		DecisionID:          decID,
		ScopeID:             snap.ScopeID,
		EventID:             snap.EventID,
		SnapshotID:          snap.SnapshotID,
		SnapshotDigest:      snapDigest,
		TriggerPoint:        snap.TriggerPoint,
		Mode:                snap.Mode,
		Arm:                 snap.Arm,
		PolicyRevision:      snap.PolicyRevision,
		SelectedCandidate:   validTestCandidate(),
		ReasonCodes:         []ReasonCode{ReasonBreakEvenWin},
		Telemetry:           ObservedEstimateSplit{ObservedInputTokens: 14000, EstimatedSavingsTokens: 3400, EstimatedSavingsUnits: 1.5, EstimatedIncrementalCost: 0.5, ObservedFields: []string{"input_tokens"}, EstimatedFields: []string{"savings_tokens"}},
		TargetWorkingSetRev: 4,
		Deadline:            now.Add(time.Minute),
		RequiredCaps:        []CapabilityFlag{CapProjectMessages, CapVerifyEffect},
		ShadowOnly:          false,
		Summary:             "projected dormant test group grp_02 with verified restore handle",
		CreatedAt:           now,
	}
}

func validTestReceipt(now time.Time, dec Decision) EffectReceipt {
	acc := true
	return EffectReceipt{
		SchemaVersion:      SchemaVersion,
		ReceiptID:          "rcpt_01",
		DecisionID:         dec.DecisionID,
		ScopeID:            dec.ScopeID,
		Action:             dec.SelectedCandidate.Action,
		State:              EffectConfirmed,
		Reason:             ReasonBreakEvenWin,
		Mode:               dec.Mode,
		Arm:                dec.Arm.Arm,
		HostSurface:        HostDirectBuilder,
		BeforeProjectionID: "proj_03",
		AfterProjectionID:  "proj_04",
		BeforeTokens:       14000,
		AfterTokens:        10600,
		BeforeBytes:        56000,
		AfterBytes:         42400,
		LocalProjected:     true,
		ActualUsage: &UsageCounters{
			InputTokens:           10600,
			UncachedInputTokens:   10600,
			OutputTokens:          420,
			ProviderCacheObserved: false,
			TotalsIncludeCached:   true,
			TotalsIncludeThinking: true,
		},
		Metering:           MeteringToken,
		Latency:            2 * time.Millisecond,
		Model:              "tier-std",
		RetriedActions:     0,
		RestoreCount:       0,
		DissentCount:       0,
		Accepted:           &acc,
		Source:             "direct_builder",
		ObservationHorizon: "local_projection",
		Summary:            "local projection confirmed; provider cache unconfirmed",
		RecordedAt:         now.Add(5 * time.Second),
	}
}

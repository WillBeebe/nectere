package revision

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision/internal/revw5"
)

func TestWave5StatusKindDissentBoundaries(t *testing.T) {
	editable := []TaskStatus{StatusUnclaimed, StatusWaitingDeps, StatusWaitingGate, StatusWaitingPaths, StatusWaitingHold}
	for _, st := range editable {
		if !st.IsEditable() {
			t.Fatalf("expected %q editable", st)
		}
		if st.IsTerminal() {
			t.Fatalf("expected %q non-terminal", st)
		}
	}
	terminal := []TaskStatus{StatusAccepted, StatusFailed, StatusCancelled, StatusSkipped, StatusSuperseded, StatusBypassed}
	for _, st := range terminal {
		if !st.IsTerminal() {
			t.Fatalf("expected %q terminal", st)
		}
		if st.IsEditable() {
			t.Fatalf("expected %q non-editable", st)
		}
	}
	// Oversized and invalid UTF-8 statuses must return false without panicking.
	for _, bad := range []TaskStatus{"", StatusLeased, TaskStatus(strings.Repeat("x", 64)), TaskStatus("\xff\xfe")} {
		if bad.IsEditable() || bad.IsTerminal() {
			t.Fatalf("expected bad status %q non-editable and non-terminal", bad)
		}
	}

	if !TaskKindReview.IsVerificationLike() || !TaskKindVerification.IsVerificationLike() {
		t.Fatalf("expected review and verification kinds to be verification-like")
	}
	for _, bad := range []TaskKind{"", TaskKindImplementation, TaskKind(strings.Repeat("v", 64)), TaskKind("\xff")} {
		if bad.IsVerificationLike() {
			t.Fatalf("expected %q not verification-like", bad)
		}
	}

	if DissentPolicyBlockFast.strength() != 3 || DissentPolicyMajority.strength() != 2 ||
		DissentPolicyRecord.strength() != 1 || DissentPolicy("").strength() != 1 ||
		DissentPolicy("custom").strength() != 0 ||
		DissentPolicy(strings.Repeat("z", 64)).strength() != 0 ||
		DissentPolicy("\xff\xfe").strength() != 0 {
		t.Fatalf("unexpected dissent policy strengths")
	}

	vp := VerificationPolicy{MinWitnessCount: -2, RequiredWitnesses: []string{"w1", "w2"}}
	if got := vp.EffectiveMinWitnessCount(); got != 2 {
		t.Fatalf("EffectiveMinWitnessCount = %d, want 2", got)
	}
	if got := vp.EffectiveDissentPolicy(); got != DissentPolicyBlockFast {
		t.Fatalf("EffectiveDissentPolicy = %q, want block_fast", got)
	}
	customLong := DissentPolicy(strings.Repeat("c", 48))
	if got := (VerificationPolicy{DissentPolicy: customLong}).EffectiveDissentPolicy(); got != customLong {
		t.Fatalf("expected explicit long dissent policy preserved")
	}

	var nilMem *MemberDescriptor
	if nilMem.IsAttenuatedOrPlanner() {
		t.Fatalf("nil member must not be attenuated/planner")
	}
	for _, sr := range []string{"PLANNER", " attenuated_scout ", "micro-shard-scout", "attenuated_" + strings.Repeat("a", 200)} {
		if !(&MemberDescriptor{SubRole: sr}).IsAttenuatedOrPlanner() {
			t.Fatalf("expected %q attenuated/planner", sr)
		}
	}
	for _, sr := range []string{"", "worker", "\xff\xfe", strings.Repeat("w", 200)} {
		if (&MemberDescriptor{SubRole: sr}).IsAttenuatedOrPlanner() {
			t.Fatalf("expected %q not attenuated/planner", sr)
		}
	}
}

func TestWave5BudgetAndHexSlotBoundaries(t *testing.T) {
	if got := (BudgetState{TotalUnits: 100, SpentUnits: 30, ReservedUnits: 25}).RemainingUnits(); got != 45 {
		t.Fatalf("RemainingUnits = %d, want 45", got)
	}
	if got := (BudgetState{TotalUnits: 100, SpentUnits: 120, ReservedUnits: 0}).RemainingUnits(); got != 0 {
		t.Fatalf("RemainingUnits overspent = %d, want 0", got)
	}
	if got := (BudgetState{TotalUnits: 100, SpentUnits: math.MaxUint64, ReservedUnits: 10}).RemainingUnits(); got != 0 {
		t.Fatalf("RemainingUnits overflow = %d, want 0", got)
	}

	validHex := strings.Repeat("0a", 32)
	if !isLowerHex64(validHex) {
		t.Fatalf("expected valid hex64")
	}
	for _, bad := range []string{"", strings.Repeat("a", 63), strings.Repeat("a", 65), strings.Repeat("A", 64), strings.Repeat("a", 200), "\xff" + strings.Repeat("a", 63)} {
		if isLowerHex64(bad) {
			t.Fatalf("expected invalid hex64 for len=%d", len(bad))
		}
	}

	if !isValidNexumSlotName("slot_A-1.2:out") || !isValidNexumSlotName(strings.Repeat("a", 64)) {
		t.Fatalf("expected valid slot names")
	}
	for _, bad := range []string{"", strings.Repeat("a", 65), "bad/slot", "bad slot", strings.Repeat("a", 200), "slot\xff"} {
		if isValidNexumSlotName(bad) {
			t.Fatalf("expected invalid slot name %q", bad)
		}
	}
}

func TestWave5SanitizeNexumNameAndShortTag(t *testing.T) {
	cases := []string{
		"",
		"   ",
		"---___---",
		"Hello-World.v2:Task/1 2",
		strings.Repeat("a", 63) + "_",
		strings.Repeat("a", 63) + "_b",
		strings.Repeat("a", 63) + "_   " + strings.Repeat("!", 600) + "z",
		strings.Repeat(" ", 600) + "Shard-Alpha",
		strings.Repeat("\u0130", 128),
		"foo\xff\xfe-bar/baz",
		strings.Repeat("A-1/", 500),
	}
	for _, raw := range cases {
		got := sanitizeNexumName(raw)
		want := sanitizeNexumNameFallback(raw)
		if got != want {
			t.Fatalf("sanitizeNexumName(%q) = %q, want %q", raw[:min(len(raw), 32)], got, want)
		}
	}

	if got := shortDigestTag("abcdef123456", "fallback"); got != "abcdef12" {
		t.Fatalf("shortDigestTag long = %q", got)
	}
	if got := shortDigestTag("abc", "fallback"); got != "abc" {
		t.Fatalf("shortDigestTag short = %q", got)
	}
	if got := shortDigestTag("!!!", "fallback_1234"); got != "fallback" {
		t.Fatalf("shortDigestTag fallback = %q", got)
	}
	if got := shortDigestTag("!!!", "\xff\xfe"); got != "rev" {
		t.Fatalf("shortDigestTag default = %q, want rev", got)
	}
}

func TestWave5NormalizePathAndContainment(t *testing.T) {
	cases := []string{
		"",
		"   ",
		"./",
		"./.",
		"././a\\b//c/",
		".\\a",
		".//a",
		"/./a",
		"///a\\\\//b///",
		"é\\café//日本語\\",
		"dir/" + strings.Repeat("seg/", 350) + "file.go",
		"bad/\xff\xfe//path",
	}
	for _, raw := range cases {
		got := normalizePath(raw)
		want := normalizePathFallback(strings.TrimSpace(raw))
		if got != want {
			t.Fatalf("normalizePath(%q) = %q, want %q", raw[:min(len(raw), 32)], got, want)
		}
	}

	if !pathWithin("pkg/sub/file.go", "pkg") || pathWithin("pkg2/file.go", "pkg") || pathWithin("", "pkg") {
		t.Fatalf("unexpected pathWithin result")
	}
	if !pathsOverlap("pkg/a", "pkg") || !pathsOverlap("pkg", "pkg/a") || pathsOverlap("pkg/a", "pkg/b") {
		t.Fatalf("unexpected pathsOverlap result")
	}

	for _, badPath := range []string{"", "..", "../escape", "a/../b", "a/..", strings.Repeat("a/", 600) + ".."} {
		err := validateWritePathsWithinParent("t1", []string{badPath}, false, nil, nil)
		if !errors.Is(err, ErrScopeWidened) {
			t.Fatalf("expected ErrScopeWidened for %q, got %v", badPath[:min(len(badPath), 32)], err)
		}
	}
}

func TestWave5CostBenefitAndFloatBoundaries(t *testing.T) {
	// NaN minSpeedup must preserve Go semantics (NaN <= 0 is false).
	cbNaN := EstimateSplitCostBenefit(100, []uint64{40, 40}, 5, 5, math.NaN())
	if !math.IsNaN(cbNaN.MinSpeedupThreshold) || cbNaN.EstimatedSpeedupFactor != 2.0 {
		t.Fatalf("unexpected NaN cost-benefit: %+v", cbNaN)
	}
	// >128 children hits parity fallback cleanly.
	many := make([]uint64, 150)
	for i := range many {
		many[i] = 2
	}
	cbMany := EstimateSplitCostBenefit(300, many, 1, 1, 0)
	if cbMany.ChildrenEstimatedUnits != 300 || cbMany.MinSpeedupThreshold != DefaultMinSplitSpeedup || cbMany.EstimatedSpeedupFactor != 75.0 {
		t.Fatalf("unexpected >128 children cost-benefit: %+v", cbMany)
	}

	// NaN estimated speedup / threshold in validateSplitCostBenefit must not spuriously trigger totalOrder trap.
	if err := validateSplitCostBenefit(100, 40, SplitCostBenefit{
		JoinOverheadUnits:         5,
		CoordinationOverheadUnits: 5,
		EstimatedSpeedupFactor:    math.NaN(),
		MinSpeedupThreshold:       1.2,
	}, DefaultMinSplitSpeedup); err != nil {
		t.Fatalf("expected NaN speedup to match Go semantics (no error), got %v", err)
	}

	// Overhead >= parent triggers ErrSplitNotCostEffective.
	if err := validateSplitCostBenefit(50, 10, SplitCostBenefit{JoinOverheadUnits: 30, CoordinationOverheadUnits: 20}, DefaultMinSplitSpeedup); !errors.Is(err, ErrSplitNotCostEffective) {
		t.Fatalf("expected ErrSplitNotCostEffective on high overhead, got %v", err)
	}

	// Validator config helpers with NaN / negative / oversized values.
	vNaN := NewValidator(ValidatorConfig{MinSplitSpeedup: math.NaN(), MaxRevisionChunkTasks: -1})
	if vNaN.minSpeedup() != DefaultMinSplitSpeedup || vNaN.maxChunkTasks() != DefaultMaxRevisionChunkTasks {
		t.Fatalf("unexpected validator defaults: minSpeedup=%v maxChunk=%d", vNaN.minSpeedup(), vNaN.maxChunkTasks())
	}
	vOver := NewValidator(ValidatorConfig{MinSplitSpeedup: 2.5, MaxRevisionChunkTasks: DefaultMaxRevisionChunkTasks + 10})
	if vOver.minSpeedup() != 2.5 || vOver.maxChunkTasks() != DefaultMaxRevisionChunkTasks {
		t.Fatalf("unexpected validator overrides: minSpeedup=%v maxChunk=%d", vOver.minSpeedup(), vOver.maxChunkTasks())
	}

	// Checked uint64 overflow in split budget delta check.
	ovRes, err := revw5.TryCheckSplitBudgetDelta(100, math.MaxUint64, 1, 0, 50)
	if err != nil || !ovRes.Overflow {
		t.Fatalf("expected overflow=true from TryCheckSplitBudgetDelta, got %+v err=%v", ovRes, err)
	}
	mbRes, err := revw5.TryCheckMergeBudgetDelta(50, 60, 15)
	if err != nil || !mbRes.Duplicated || mbRes.MaxExpectedDelta != 10 {
		t.Fatalf("expected duplicated merge delta, got %+v err=%v", mbRes, err)
	}
}

func TestWave5VerificationPolicyAndAuthorityOrder(t *testing.T) {
	// Preserve custom >32B dissent string verbatim in error message.
	longDissent := DissentPolicy(strings.Repeat("custom_dissent_", 4))
	err := verificationPolicyPreserved(
		VerificationPolicy{MinWitnessCount: 1, DissentPolicy: DissentPolicyBlockFast},
		VerificationPolicy{MinWitnessCount: 1, DissentPolicy: longDissent},
	)
	if !errors.Is(err, ErrReviewPolicyWeakened) || !strings.Contains(err.Error(), string(longDissent)) {
		t.Fatalf("expected ErrReviewPolicyWeakened with custom dissent verbatim, got %v", err)
	}

	// Strongest policy across >128 sources exercises parity fallback cleanly.
	sources := make([]*TaskNode, 135)
	for i := range sources {
		sources[i] = &TaskNode{Name: fmt.Sprintf("t%d", i)}
	}
	sources[130].Verification = VerificationPolicy{
		MinWitnessCount:        3,
		RequiredWitnesses:      []string{"w1", "w2"},
		RequireReproduction:    true,
		ReproductionMethodHash: "repro_hash_130",
	}
	gotStrong := strongestVerificationPolicy(sources)
	gotSmall := strongestVerificationPolicy([]*TaskNode{sources[0], sources[130]})
	if gotStrong.MinWitnessCount != 3 || gotStrong.EffectiveDissentPolicy() != DissentPolicyBlockFast || gotStrong.DissentPolicy != gotSmall.DissentPolicy || gotStrong.ReproductionMethodHash != "repro_hash_130" {
		t.Fatalf("unexpected strongest policy >128 sources: got=%+v small=%+v", gotStrong, gotSmall)
	}

	// EvaluateAuthority error ordering & coordinator approval unlock.
	v := NewValidator(ValidatorConfig{})
	gs := GraphState{
		Budget: BudgetState{TotalUnits: 100, SpentUnits: 90, MaxSingleRevisionUnits: 20},
		Members: map[string]*MemberDescriptor{
			"coord": {Name: "coord", Role: contract.RoleCoordinator},
			"scout": {Name: "scout", Role: contract.RoleWorker, SubRole: "attenuated_scout"},
		},
	}
	if _, err := v.EvaluateAuthority(gs, ActorContext{MemberName: "scout", Role: contract.RoleWorker}, contract.ActionSplitTask, 5, true, false, "dig"); !errors.Is(err, contract.ErrAuthorityDenied) {
		t.Fatalf("expected attenuated denial, got %v", err)
	}
	if _, err := v.EvaluateAuthority(gs, ActorContext{MemberName: "coord", Role: contract.RoleCoordinator}, contract.ActionSplitTask, 50, true, false, "dig"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected budget exceeded without approval, got %v", err)
	}
	dec, err := v.EvaluateAuthority(gs, ActorContext{
		MemberName: "coord",
		Role:       contract.RoleCoordinator,
		Approval: &ApprovalAttestation{
			ApprovalID:     "app-1",
			ApprovedBy:     "human",
			ProposalDigest: "dig",
			ApprovedAt:     time.Now().UTC(),
		},
	}, contract.ActionSplitTask, 50, true, false, "dig")
	if err != nil || dec.Mode != contract.AuthorityAutoApply || dec.Reason != contract.ReasonOK {
		t.Fatalf("expected coordinator approval unlock to auto_apply, got dec=%+v err=%v", dec, err)
	}

	// Precondition check ordering: plan head before height before epoch before workforce/demand/pool.
	st := GraphState{PlanHead: "h1", PlanHeight: 2, SteeringEpoch: 3, WorkforceRev: 4, DemandRev: 5, PoolRev: 6}
	if err := validatePreconditions(st, RevisionPreconditions{ExpectedPlanHead: "h1", ExpectedWorkforceRev: 9, ExpectedDemandRev: 9}, nil); !errors.Is(err, contract.ErrStaleWorkforceRevision) {
		t.Fatalf("expected ErrStaleWorkforceRevision first, got %v", err)
	}
	// Task editable check ordering with oversized invalid status.
	if err := validateTaskEditable(&TaskNode{Name: "t1", Status: TaskStatus(strings.Repeat("x", 64))}, "target"); !errors.Is(err, ErrInvalidProposal) {
		t.Fatalf("expected ErrInvalidProposal for oversized status, got %v", err)
	}
}

func TestWave5DetectGraphCycleParity(t *testing.T) {
	// Acyclic diamond.
	diamond := map[string][]string{
		"a": {"b", "c"},
		"b": {"d"},
		"c": {"d"},
		"d": {"external_ignored"},
	}
	if err := detectGraphCycle(diamond); err != nil {
		t.Fatalf("expected acyclic diamond, got %v", err)
	}

	// Self-loop and 3-cycle.
	if err := detectGraphCycle(map[string][]string{"a": {"a"}}); !errors.Is(err, ErrGraphCycle) || !strings.Contains(err.Error(), `"a"`) {
		t.Fatalf("expected cycle on a, got %v", err)
	}
	if err := detectGraphCycle(map[string][]string{"a": {"b"}, "b": {"c"}, "c": {"b"}}); !errors.Is(err, ErrGraphCycle) || !strings.Contains(err.Error(), `"b"`) {
		t.Fatalf("expected cycle on b, got %v", err)
	}

	// Large graph (>64 nodes) exercises parity fallback for both acyclic and cyclic cases.
	large := make(map[string][]string, 70)
	names := make([]string, 70)
	for i := 0; i < 70; i++ {
		names[i] = fmt.Sprintf("n%03d", i)
	}
	slices.Sort(names)
	for i := 0; i < 69; i++ {
		large[names[i]] = []string{names[i+1]}
	}
	large[names[69]] = nil
	if err := detectGraphCycle(large); err != nil {
		t.Fatalf("expected large acyclic graph ok, got %v", err)
	}
	large[names[69]] = []string{names[10]}
	if err := detectGraphCycle(large); !errors.Is(err, ErrGraphCycle) || !strings.Contains(err.Error(), names[10]) {
		t.Fatalf("expected large graph cycle involving %s, got %v", names[10], err)
	}
}

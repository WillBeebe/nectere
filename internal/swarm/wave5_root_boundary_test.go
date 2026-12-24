package swarm

import (
	"math"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/hostw5"
	"github.com/WillBeebe/nectere/v2/internal/swarm/internal/polw5"
)

func TestWave5Polw5AndHostw5Boundaries(t *testing.T) {
	// 1. polw5 string/slice/float boundaries.
	if res, err := polw5.TryAppParseCongestionEnvBool(strings.Repeat("1", 64)); err != nil || res.Ok {
		t.Fatalf("TryAppParseCongestionEnvBool(64) = (%+v, %v), want ok=false err=nil", res, err)
	}
	if _, err := polw5.TryAppParseCongestionEnvBool(strings.Repeat("1", 65)); err == nil {
		t.Fatal("TryAppParseCongestionEnvBool(65) expected bound error, got nil")
	}
	if _, err := polw5.TryAppParseCongestionEnvBool("bad\xff"); err == nil {
		t.Fatal("TryAppParseCongestionEnvBool(invalid utf8) expected error, got nil")
	}

	if res, err := polw5.TryAppParsePickerEnv("  " + strings.Repeat("a", 400) + " : " + strings.Repeat("b", 400) + "  "); err != nil || res.SplitErr || len(res.RoPath) != 400 || len(res.RwPath) != 400 {
		t.Fatalf("TryAppParsePickerEnv(split) = (%+v, %v)", res, err)
	}
	if _, err := polw5.TryAppParsePickerEnv(strings.Repeat("a", 1025)); err == nil {
		t.Fatal("TryAppParsePickerEnv(1025) expected bound error, got nil")
	}

	// MODEL_PLACEHOLDER_ bare prefix must not re-prefix itself.
	if plan, err := polw5.TryAppEvalLookupAliasPlan("MODEL_PLACEHOLDER_"); err != nil || plan.HasShort || plan.HasMPrefixed {
		t.Fatalf("TryAppEvalLookupAliasPlan(bare prefix) = (%+v, %v), want no short and no re-prefix", plan, err)
	}
	if plan, err := polw5.TryAppEvalLookupAliasPlan(testPlaceholderEnum("M7")); err != nil || !plan.HasShort || plan.ShortUpper != "M7" || plan.HasMPrefixed {
		t.Fatalf("TryAppEvalLookupAliasPlan(M7) = (%+v, %v)", plan, err)
	}
	if plan, err := polw5.TryAppEvalLookupAliasPlan("M7"); err != nil || !plan.HasMPrefixed || plan.MPrefixed != testPlaceholderEnum("M7") {
		t.Fatalf("TryAppEvalLookupAliasPlan(short M7) = (%+v, %v)", plan, err)
	}

	// Non-finite floats must be rejected by polw5 Float64<reject, reject>.
	if _, err := polw5.TryAppIsPoolDegraded(true, math.NaN(), 0.5); err == nil {
		t.Fatal("TryAppIsPoolDegraded(NaN) expected trap error, got nil")
	}
	if _, err := polw5.TryAppIsPoolDegraded(true, math.Inf(1), 0.5); err == nil {
		t.Fatal("TryAppIsPoolDegraded(+Inf) expected trap error, got nil")
	}

	// 128 composite arms OK; 129 rejected.
	arms128 := make([]polw5.F5CompositeArmIn, 128)
	for i := range arms128 {
		arms128[i] = polw5.F5CompositeArmIn{Weight: 1, Degraded: i%2 == 0}
	}
	if agg, err := polw5.TryAppAggregateCompositeArms(arms128); err != nil || !agg.Valid || len(agg.NormWeights) != 128 || math.Abs(agg.DegradedShare-0.5) > 1e-9 {
		t.Fatalf("TryAppAggregateCompositeArms(128) = (%+v, %v)", agg, err)
	}
	if _, err := polw5.TryAppAggregateCompositeArms(make([]polw5.F5CompositeArmIn, 129)); err == nil {
		t.Fatal("TryAppAggregateCompositeArms(129) expected bound error, got nil")
	}

	// Default dynamic policy threshold bounds (<50 keeps fallback, 50..99 divides by 100)
	// and exact ef4a68e7 fallback defaults (2, 6, 2, 6, 30, 2, 2500).
	defPol, err := polw5.TryAppEvalDefaultDynamicPolicy(polw5.F5DefaultDynParamsIn{
		ThinkPct: 49, ModelPct: 50, EscPct: 99, DefThink: 0.68, DefModel: 0.75, DefEsc: 0.75,
		MinCalls: 0, MinSteps: -3, ChkCalls: 4, ChkSteps: 0, CooldownS: 0, MaxSw: -1, TimeoutMs: 0, TreatmentPct: 150,
	})
	if err != nil {
		t.Fatalf("TryAppEvalDefaultDynamicPolicy unexpected err: %v", err)
	}
	if defPol.MinConfThinking != 0.68 || defPol.MinConfModel != 0.50 || defPol.MinConfEscalate != 0.99 ||
		defPol.MinModelCalls != DefaultTaperMinModelCalls || defPol.MinSteps != DefaultTaperMinSteps ||
		defPol.CheckIntervalCalls != 4 || defPol.CheckIntervalSteps != DefaultTaperCheckIntervalSteps ||
		defPol.SwitchCooldownSec != DefaultTaperSwitchCooldownSec || defPol.MaxSwitchesPerGen != DefaultTaperMaxSwitchesPerGen ||
		defPol.SyncTimeoutMs != DefaultTaperSyncDecisionTimeoutMs || defPol.TreatmentPct != 100 {
		t.Fatalf("TryAppEvalDefaultDynamicPolicy mismatch: %+v", defPol)
	}
	defZeroPol, err := polw5.TryAppEvalDefaultDynamicPolicy(polw5.F5DefaultDynParamsIn{
		DefThink: DefaultTaperMinConfThinking, DefModel: DefaultTaperMinConfModel, DefEsc: DefaultTaperMinConfEscalate,
		TreatmentPct: DefaultTaperActiveTreatmentPct,
	})
	if err != nil {
		t.Fatalf("TryAppEvalDefaultDynamicPolicy(all-zero ints) unexpected err: %v", err)
	}
	if defZeroPol.MinModelCalls != 2 || defZeroPol.MinSteps != 6 ||
		defZeroPol.CheckIntervalCalls != 2 || defZeroPol.CheckIntervalSteps != 6 ||
		defZeroPol.SwitchCooldownSec != 30 || defZeroPol.MaxSwitchesPerGen != 2 ||
		defZeroPol.SyncTimeoutMs != 2500 || defZeroPol.TreatmentPct != 100 {
		t.Fatalf("TryAppEvalDefaultDynamicPolicy(all-zero ints) mismatch: %+v", defZeroPol)
	}
	// End-to-end DefaultDynamicModelPolicy parity when modeltaper.Params has zeroed ints.
	zeroParamsPol := defaultDynamicModelPolicyFromParams(modeltaper.Params{})
	if zeroParamsPol.MinConfThinking != DefaultTaperMinConfThinking ||
		zeroParamsPol.MinConfModel != DefaultTaperMinConfModel ||
		zeroParamsPol.MinConfEscalate != DefaultTaperMinConfEscalate ||
		zeroParamsPol.MinModelCallsBeforeTaper != DefaultTaperMinModelCalls ||
		zeroParamsPol.MinStepsBeforeTaper != DefaultTaperMinSteps ||
		zeroParamsPol.CheckIntervalCalls != DefaultTaperCheckIntervalCalls ||
		zeroParamsPol.CheckIntervalSteps != DefaultTaperCheckIntervalSteps ||
		zeroParamsPol.SwitchCooldownSec != DefaultTaperSwitchCooldownSec ||
		zeroParamsPol.MaxSwitchesPerGen != DefaultTaperMaxSwitchesPerGen ||
		zeroParamsPol.SyncDecisionTimeoutMs != DefaultTaperSyncDecisionTimeoutMs ||
		zeroParamsPol.TreatmentPct != DefaultTaperActiveTreatmentPct {
		t.Fatalf("defaultDynamicModelPolicyFromParams(zero) mismatch: %+v", zeroParamsPol)
	}

	// Rung selection and model tier step boundaries (64 OK, 65 rejected).
	mask64 := make([]bool, 64)
	mask64[63] = true
	if got, err := polw5.TryAppPickThinkingRungIdx(true, 0, mask64); err != nil || got != 63 {
		t.Fatalf("TryAppPickThinkingRungIdx(64) = (%d, %v), want 63", got, err)
	}
	if _, err := polw5.TryAppPickThinkingRungIdx(true, 0, make([]bool, 65)); err == nil {
		t.Fatal("TryAppPickThinkingRungIdx(65) expected bound error, got nil")
	}
	if step, err := polw5.TryAppEvalModelTierStep(true, 0, 2, true, []bool{false, false}, []bool{false, true}); err != nil || step.Kind != "lite" || step.Idx != 1 {
		t.Fatalf("TryAppEvalModelTierStep(lite tail) = (%+v, %v)", step, err)
	}

	// 2. hostw5 string/rune/prefix boundaries.
	if res, err := hostw5.TryAppStripClaudeEffortSuffix("claude-sonnet-4-5-HIGH"); err != nil || res != "claude-sonnet-4-5" {
		t.Fatalf("TryAppStripClaudeEffortSuffix = (%q, %v)", res, err)
	}
	// Oversized input falls back cleanly to exact Go behavior without truncation.
	overClaude := strings.Repeat("a", 300) + "-high"
	if _, err := hostw5.TryAppStripClaudeEffortSuffix(overClaude); err == nil {
		t.Fatal("TryAppStripClaudeEffortSuffix(305) expected bound error, got nil")
	}
	if got := stripClaudeEffortSuffix(overClaude); got != strings.Repeat("a", 300) {
		t.Fatalf("stripClaudeEffortSuffix(oversized) = len(%d), want 300", len(got))
	}
	// Unicode dotted I (2 bytes -> 3 bytes on ToLower) before ASCII effort suffix.
	if got := stripClaudeEffortSuffix("İclaude-sonnet-LOW"); got != "İclaude-sonnet" || !utf8.ValidString(got) {
		t.Fatalf("stripClaudeEffortSuffix(unicode prefix) = %q", got)
	}
}

func TestWave5CongestionRootParity(t *testing.T) {
	if ro, rw := parsePickerPathEnv(""); ro != "" || rw != "" {
		t.Fatalf("parsePickerPathEnv empty = (%q, %q)", ro, rw)
	}
	overRO := strings.Repeat("r", 1100)
	overRW := strings.Repeat("w", 1100)
	if ro, rw := parsePickerPathEnv(" " + overRO + " : " + overRW + " "); ro != overRO || rw != overRW {
		t.Fatalf("parsePickerPathEnv oversized mismatch: len=(%d,%d)", len(ro), len(rw))
	}
	t.Setenv("NECTERE_TEST_CONG_BOOL", "YES")
	if v, ok := parseCongestionEnvBool("NECTERE_TEST_CONG_BOOL"); !ok || !v {
		t.Fatalf("parseCongestionEnvBool(YES) = (%v,%v)", v, ok)
	}
	t.Setenv("NECTERE_TEST_CONG_BOOL", "off")
	if v, ok := parseCongestionEnvBool("NECTERE_TEST_CONG_BOOL"); !ok || v {
		t.Fatalf("parseCongestionEnvBool(off) = (%v,%v)", v, ok)
	}
	t.Setenv("NECTERE_TEST_CONG_BOOL", strings.Repeat("true", 30))
	if v, ok := parseCongestionEnvBool("NECTERE_TEST_CONG_BOOL"); ok || v {
		t.Fatalf("parseCongestionEnvBool(oversized) = (%v,%v)", v, ok)
	}

	// Lookup and IsDegraded edge cases: bare prefix, short M, NaN, +Inf, -Inf.
	snap := CongestionSnapshot{
		Available: true,
		ByEnum: map[string]PoolCongestion{
			"M1":                  {ServingPool: "p1", DegradedArmShare: 0.499},
			"MODEL_PLACEHOLDER_M": {ServingPool: "p_bare", DegradedArmShare: 0.50},
			"M_NAN":               {ServingPool: "p_nan", DegradedArmShare: math.NaN()},
			"M_PINF":              {ServingPool: "p_pinf", DegradedArmShare: math.Inf(1)},
			"M_NINF":              {ServingPool: "p_ninf", DegradedArmShare: math.Inf(-1)},
		},
		ByLabel: map[string]PoolCongestion{},
	}
	if snap.IsDegraded("M1", "") {
		t.Fatal("0.499 must not be degraded")
	}
	if !snap.IsDegraded("MODEL_PLACEHOLDER_M", "") {
		t.Fatal("0.50 must be degraded")
	}
	if _, ok := snap.Lookup("MODEL_PLACEHOLDER_", ""); ok {
		t.Fatal("bare MODEL_PLACEHOLDER_ must not resolve to M")
	}
	if snap.IsDegraded("M_NAN", "") {
		t.Fatal("NaN share must return false")
	}
	if !snap.IsDegraded("M_PINF", "") {
		t.Fatal("+Inf share must return true (matches IEEE >= 0.50)")
	}
	if snap.IsDegraded("M_NINF", "") {
		t.Fatal("-Inf share must return false")
	}

	// Composite arm aggregation (>128 fallback matches normalized degraded share).
	raw130 := make([]rawArm, 130)
	for i := range raw130 {
		w := 2.0
		raw130[i] = rawArm{Pool: "shared-pool", SharePct: &w, Bucket: "GREEN"}
	}
	weights, deg := resolveCompositeArms(raw130, nil, nil, nil, nil)
	if math.Abs(weights["shared-pool"]-1.0) > 1e-9 || deg != 0 {
		t.Fatalf("resolveCompositeArms(130) = (%v, %v)", weights, deg)
	}
}

func TestWave5TaperAndPlanLintRootParity(t *testing.T) {
	// Separate st429 vs bucket ResetAt timestamps must stay independent in polw5 guards.
	if pass, err := polw5.TryAppEvalCandidateBucketGuards(polw5.F5BucketGuardIn{
		HasBuckets: true, HasBid: true, Recent429: 1, QuotaKnown: true, QuotaPct: 0.5, FastFreezePct: 1.0,
		St429ResetActive: false, BucketResetActive: true, BucketFrozen: false, UsesReserve: true, AllowDegraded: true,
	}); err != nil || !pass {
		t.Fatalf("expected expired st429 reset not to inherit bucketResetActive, got pass=%v err=%v", pass, err)
	}
	if pass, err := polw5.TryAppEvalCandidateBucketGuards(polw5.F5BucketGuardIn{
		HasBuckets: true, HasBid: true, Recent429: 1, QuotaKnown: true, QuotaPct: 0.5, FastFreezePct: 1.0,
		St429ResetActive: true, BucketResetActive: false, BucketFrozen: false, UsesReserve: true, AllowDegraded: true,
	}); err != nil || pass {
		t.Fatalf("expected active st429 reset with low quota to block candidate, got pass=%v err=%v", pass, err)
	}
	if _, err := polw5.TryAppCmpLiteTailCand(polw5.F5LiteTailCandIn{QuotaPct: math.NaN()}, polw5.F5LiteTailCandIn{QuotaPct: 50}); err == nil {
		t.Fatal("TryAppCmpLiteTailCand(NaN) expected trap error, got nil")
	}

	if v := parseTaperEnvBool(false, "NECTERE_TEST_MISSING_ENV_VAR"); v {
		t.Fatal("parseTaperEnvBool default false failed")
	}
	t.Setenv("NECTERE_TEST_TAPER_ENV", "y")
	if !parseTaperEnvBool(false, "NECTERE_TEST_TAPER_ENV") {
		t.Fatal("parseTaperEnvBool(y) want true")
	}
	t.Setenv("NECTERE_TEST_TAPER_ENV", strings.Repeat("n", 80))
	if !parseTaperEnvBool(true, "NECTERE_TEST_TAPER_ENV") {
		t.Fatal("parseTaperEnvBool(oversized unknown) should keep def=true")
	}

	t.Setenv(EnvPlanLintMinWidth, "4")
	if got := PlanLintMinWidth(); got != 4 {
		t.Fatalf("PlanLintMinWidth(4) = %d, want 4", got)
	}
	t.Setenv(EnvPlanLintMinWidth, "not-an-int")
	if got := PlanLintMinWidth(); got != DefaultPlanLintMinWidth {
		t.Fatalf("PlanLintMinWidth(bad) = %d, want %d", got, DefaultPlanLintMinWidth)
	}

	// BuildActionableSplitSpecsFromLint eligibility boundaries.
	shards := buildSplitProposalShards("p1", jevTaskCreateItem{purpose: "split shards cleanly"}, []string{"pkg/a/x.go", "pkg/b/y.go"}, 1)
	baseProp := SplitProposal{
		ParentTaskName:  "p1",
		JoinTaskName:    "p1_join",
		OwnedPathsCount: 2,
		Children:        shards,
	}
	lint := DAGWidthLintResult{SplitProposals: []SplitProposal{baseProp}}
	tasksOK := map[string]*TaskRecord{
		"p1": {Name: "p1", PlanRegistered: true, Status: TaskStatusUnclaimed},
	}
	if specs := BuildActionableSplitSpecsFromLint(lint, "head", "coord", tasksOK); len(specs) != 1 {
		t.Fatalf("BuildActionableSplitSpecsFromLint(valid) = %d, want 1", len(specs))
	}
	tasksRO := map[string]*TaskRecord{
		"p1": {Name: "p1", PlanRegistered: true, Status: TaskStatusUnclaimed, ReadOnly: true},
	}
	if specs := BuildActionableSplitSpecsFromLint(lint, "head", "coord", tasksRO); len(specs) != 0 {
		t.Fatalf("BuildActionableSplitSpecsFromLint(readOnly) = %d, want 0", len(specs))
	}
}

func TestWave5HostModelsRootParity(t *testing.T) {
	// Claude boundaries: host-native aliases vs reserved ladder tokens + rank + affinity.
	if IsClaudeHostNativeModel("haiku") || IsClaudeHostNativeModel("sonnet[1m]") {
		t.Fatal("bare haiku and sonnet[1m] must not be host-native")
	}
	if !IsClaudeHostNativeModel("claude-sonnet-4-5") || !IsClaudeHostNativeModel("max1") {
		t.Fatal("expected claude-sonnet-4-5 and max1 to be host-native")
	}
	if rk, ok := InferClaudeModelRank("Claude Sonnet HIGH", "claude-sonnet-4-5-high", ""); !ok || rk != 3 {
		t.Fatalf("InferClaudeModelRank(sonnet high) = (%d, %v), want (3, true)", rk, ok)
	}
	if tag, ok := ClaudeModelRoleTag(lsclient.ModelInfo{ModelEnum: "claude-opus-4-6-max"}); !ok || tag != "critical · claude opus" {
		t.Fatalf("ClaudeModelRoleTag = (%q, %v)", tag, ok)
	}

	// OpenCode boundaries: all 29 providers including empty-family bedrock/xai.
	if fam := openCodeModelFamily("", "amazon-bedrock/anthropic.claude-sonnet", ""); fam != "anthropic" {
		t.Fatalf("openCodeModelFamily(amazon-bedrock claude) = %q, want anthropic", fam)
	}
	if fam := openCodeModelFamily("", "xai/custom-model", ""); fam != "xai" {
		t.Fatalf("openCodeModelFamily(xai/custom-model) = %q, want xai", fam)
	}
	if fam := openCodeModelFamily("", "xai/claude-sonnet", ""); fam != "anthropic" {
		t.Fatalf("openCodeModelFamily(xai/claude-sonnet) = %q, want anthropic", fam)
	}
	if fam := openCodeModelFamily("", "google-ai-studio/gemini-3-flash", ""); fam != "google" {
		t.Fatalf("openCodeModelFamily(google-ai-studio) = %q, want google", fam)
	}
	if fam := openCodeModelFamily("", "unknown-prov/model", ""); fam != "other" {
		t.Fatalf("openCodeModelFamily(unknown-prov) = %q, want other", fam)
	}
	if cp := InferOpenCodeCheckpoint("", "google/gemini-3.1-pro", ""); cp != "gemini-3.1-pro" {
		t.Fatalf("InferOpenCodeCheckpoint(gemini-3.1-pro) = %q", cp)
	}

	// Cursor boundaries: profile="cursor" must NOT accept unknown llama-3 only catalog!
	unknownCursorCat := []lsclient.ModelInfo{{ModelEnum: "llama-3-70b"}}
	if IsCursorModelCatalog(unknownCursorCat, "cursor") {
		t.Fatal("IsCursorModelCatalog(llama-3, cursor) must be false without unique cursor, codex, or auto")
	}
	if !IsCursorModelCatalog([]lsclient.ModelInfo{{ModelEnum: "gpt-5.4"}}, "cursor") {
		t.Fatal("IsCursorModelCatalog(gpt-5.4, cursor) must be true")
	}
	if rk, ok := InferCursorModelRank("", "gemini-4-pro-low", ""); !ok || rk != 3 {
		t.Fatalf("InferCursorModelRank(gemini-4-pro-low) = (%d, %v), want (3, true)", rk, ok)
	}
	if rk, ok := InferCursorModelRank("", "gemini-4-thinking-low", ""); !ok || rk != 2 {
		t.Fatalf("InferCursorModelRank(gemini-4-thinking-low) = (%d, %v), want (2, true)", rk, ok)
	}
	if cp := InferCursorCheckpoint("", "composer-2-fast", ""); cp != "composer-2" {
		t.Fatalf("InferCursorCheckpoint(composer-2-fast) = %q, want composer-2", cp)
	}
}

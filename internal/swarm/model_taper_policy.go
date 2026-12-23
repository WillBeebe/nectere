package swarm

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

const (
	// Taper modes for DynamicModelPolicy.Mode.
	TaperModeOff    = "off"
	TaperModeShadow = "shadow"
	TaperModeActive = "active"

	// Experiment categories returned by ClassifyModelExperimentCategory.
	ModelExpCategoryThinkingEffort = "thinking_effort"
	ModelExpCategoryModelTier      = "model_tier"

	// A/B experiment arm assignments returned by AssignExperimentArm.
	TaperArmControl   = "control"
	TaperArmTreatment = "treatment"

	// Default DynamicModelPolicy values.
	DefaultTaperMode                        = TaperModeActive
	DefaultTaperSafeStepGate                = true
	DefaultTaperStartRoutingEnabled         = true
	DefaultTaperGraphPropagationEnabled     = true
	DefaultTaperParentMidTaskComlinkEnabled = true
	DefaultTaperCacheBreakEvenGate          = true
	DefaultTaperSingleJumpOnCacheBust       = true
	DefaultTaperCrossTierEscalation         = true
	DefaultTaperEscalationAllRoles          = false
	DefaultTaperMinModelCalls               = 2
	DefaultTaperMinSteps                    = 6
	DefaultTaperCheckIntervalCalls          = 2
	DefaultTaperCheckIntervalSteps          = 6
	DefaultTaperSwitchCooldownSec           = 30
	DefaultTaperMaxSwitchesPerGen           = 2
	DefaultTaperSyncDecisionTimeoutMs       = 2500
	DefaultTaperTreatmentPct                = 50
	DefaultTaperActiveTreatmentPct          = 100
	DefaultTaperMinConfThinking             = 0.68
	DefaultTaperMinConfModel                = 0.75
	DefaultTaperMinConfEscalate             = 0.75

	// Environment variable keys for DynamicModelPolicyFromEnv.
	EnvTaperMode                    = "NECTERE_TAPER_MODE"
	EnvTaperExperimentID            = "NECTERE_TAPER_EXPERIMENT_ID"
	EnvTaperSafeStepGate            = "NECTERE_TAPER_SAFE_STEP_GATE"
	EnvTaperStartRoutingEnabled     = "NECTERE_TAPER_START_ROUTING_ENABLED"
	EnvTaperGraphPropagationEnabled = "NECTERE_TAPER_GRAPH_PROPAGATION_ENABLED"
	EnvTaperMinModelCalls           = "NECTERE_TAPER_MIN_MODEL_CALLS_BEFORE_TAPER"
	EnvTaperMinSteps                = "NECTERE_TAPER_MIN_STEPS_BEFORE_TAPER"
	EnvTaperCheckIntervalCalls      = "NECTERE_TAPER_CHECK_INTERVAL_CALLS"
	EnvTaperCheckIntervalSteps      = "NECTERE_TAPER_CHECK_INTERVAL_STEPS"
	EnvTaperSwitchCooldownSec       = "NECTERE_TAPER_SWITCH_COOLDOWN_SEC"
	EnvTaperMaxSwitchesPerGen       = "NECTERE_TAPER_MAX_SWITCHES_PER_GEN"
	EnvTaperSyncDecisionTimeoutMs   = "NECTERE_TAPER_SYNC_DECISION_TIMEOUT_MS"
	EnvTaperTreatmentPct            = "NECTERE_TAPER_TREATMENT_PCT"
	EnvTaperMinConfThinking         = "NECTERE_TAPER_MIN_CONF_THINKING"
	EnvTaperMinConfModel            = "NECTERE_TAPER_MIN_CONF_MODEL"
	EnvTaperMinConfEscalate         = "NECTERE_TAPER_MIN_CONF_ESCALATE"
	EnvTaperAllowLiteTail           = "NECTERE_TAPER_ALLOW_LITE_TAIL"
	EnvTaperParentMidTaskComlink    = "NECTERE_TAPER_PARENT_MIDTASK_COMLINK"
	EnvTaperCacheBreakEvenGate      = "NECTERE_TAPER_CACHE_BREAK_EVEN_GATE"
	EnvTaperSingleJumpOnCacheBust   = "NECTERE_TAPER_SINGLE_JUMP_ON_CACHE_BUST"
	EnvTaperCrossTierEscalation     = "NECTERE_TAPER_CROSS_TIER_ESCALATION"
	EnvTaperEscalationAllRoles      = "NECTERE_TAPER_ESCALATION_ALL_ROLES"

	taperArmDomainPrefix = "nectere.taper.arm.v1\x00"
)

// DefaultTreatmentPctForMode returns the default treatment percentage when
// treatment_pct is omitted: 100 for active mode, 50 for ab/shadow/off modes.
func DefaultTreatmentPctForMode(mode string) int {
	res, err := TaperPolicyDefaultTreatmentPct(TaperPolicyDefaultTreatmentPctInput{TaperMode: faritext.Keyword(mode)})
	if err == nil && res.Ruling == "grant" {
		if pct, convErr := strconv.Atoi(res.Value); convErr == nil {
			return pct
		}
	}
	return DefaultTaperTreatmentPct
}

// DefaultDynamicModelPolicy returns the default auto-taper policy seeded from
// the live Fari 2 modeltaper catalog (hot-reloadable without cutting a release):
// active mid-task tapering (100% treatment) with task_start_router enabled by
// default (Q8; supersedes external cost_router).
func DefaultDynamicModelPolicy() DynamicModelPolicy {
	fp := modeltaper.ParamsFor("default")
	minConfThink := DefaultTaperMinConfThinking
	if fp.MinConfThinking >= 50 && fp.MinConfThinking <= 99 {
		minConfThink = float64(fp.MinConfThinking) / 100.0
	}
	minConfModel := DefaultTaperMinConfModel
	if fp.MinConfModel >= 50 && fp.MinConfModel <= 99 {
		minConfModel = float64(fp.MinConfModel) / 100.0
	}
	minConfEsc := DefaultTaperMinConfEscalate
	if fp.MinConfEscalate >= 50 && fp.MinConfEscalate <= 99 {
		minConfEsc = float64(fp.MinConfEscalate) / 100.0
	}
	return DynamicModelPolicy{
		Mode:                        DefaultTaperMode,
		MinConfThinking:             minConfThink,
		MinConfModel:                minConfModel,
		MinConfEscalate:             minConfEsc,
		MinModelCallsBeforeTaper:    normalizePositiveInt(fp.MinModelCalls, DefaultTaperMinModelCalls),
		MinStepsBeforeTaper:         normalizePositiveInt(fp.MinSteps, DefaultTaperMinSteps),
		CheckIntervalCalls:          DefaultTaperCheckIntervalCalls,
		CheckIntervalSteps:          DefaultTaperCheckIntervalSteps,
		SwitchCooldownSec:           normalizePositiveInt(fp.SwitchCooldownSec, DefaultTaperSwitchCooldownSec),
		MaxSwitchesPerGen:           normalizePositiveInt(fp.MaxSwitchesPerGen, DefaultTaperMaxSwitchesPerGen),
		SyncDecisionTimeoutMs:       DefaultTaperSyncDecisionTimeoutMs,
		TreatmentPct:                DefaultTreatmentPctForMode(DefaultTaperMode),
		SafeStepGate:                DefaultTaperSafeStepGate,
		StartRoutingEnabled:         DefaultTaperStartRoutingEnabled,
		GraphPropagationEnabled:     DefaultTaperGraphPropagationEnabled,
		AllowLiteTail:               fp.AllowLiteTail,
		ParentMidTaskComlinkEnabled: DefaultTaperParentMidTaskComlinkEnabled,
		CacheBreakEvenGate:          DefaultTaperCacheBreakEvenGate,
		SingleJumpOnCacheBust:       fp.SingleJumpOnBust,
		CrossTierEscalation:         DefaultTaperCrossTierEscalation,
		EscalationAllRoles:          DefaultTaperEscalationAllRoles,
	}
}

// NormalizeTaperMode canonicalizes a taper mode string (returns "" if unknown).
func NormalizeTaperMode(raw string) string {
	res, err := TaperPolicyNormalize(TaperPolicyNormalizeInput{Raw: faritext.Keyword(raw)})
	if err != nil || res.Ruling != "grant" {
		return ""
	}
	return res.Value
}

// NormalizeDynamicModelPolicy canonicalizes mode, clamps bounds, and fills zero
// defaults via Fari 5 AppNormalizeDynamicModelPolicy.
func NormalizeDynamicModelPolicy(p DynamicModelPolicy) DynamicModelPolicy {
	res := AppNormalizeDynamicModelPolicy(F5DynModelPolicy{
		Mode:                        swarmClampUTF8(p.Mode, 32),
		ExperimentId:                swarmClampUTF8(p.ExperimentID, 256),
		MinConfThinking:             swarmFiniteFloat(p.MinConfThinking),
		MinConfModel:                swarmFiniteFloat(p.MinConfModel),
		MinConfEscalate:             swarmFiniteFloat(p.MinConfEscalate),
		MinModelCallsBeforeTaper:    int64(p.MinModelCallsBeforeTaper),
		MinStepsBeforeTaper:         int64(p.MinStepsBeforeTaper),
		CheckIntervalCalls:          int64(p.CheckIntervalCalls),
		CheckIntervalSteps:          int64(p.CheckIntervalSteps),
		SwitchCooldownSec:           int64(p.SwitchCooldownSec),
		MaxSwitchesPerGen:           int64(p.MaxSwitchesPerGen),
		SyncDecisionTimeoutMs:       int64(p.SyncDecisionTimeoutMs),
		TreatmentPct:                int64(p.TreatmentPct),
		SafeStepGate:                p.SafeStepGate,
		StartRoutingEnabled:         p.StartRoutingEnabled,
		GraphPropagationEnabled:     p.GraphPropagationEnabled,
		AllowLiteTail:               p.AllowLiteTail,
		ParentMidTaskComlinkEnabled: p.ParentMidTaskComlinkEnabled,
		CacheBreakEvenGate:          p.CacheBreakEvenGate,
		SingleJumpOnCacheBust:       p.SingleJumpOnCacheBust,
		CrossTierEscalation:         p.CrossTierEscalation,
		EscalationAllRoles:          p.EscalationAllRoles,
	}, swarmClampUTF8(NormalizeTaperMode(p.Mode), 32))
	return DynamicModelPolicy{
		Mode:                        res.Mode,
		ExperimentID:                res.ExperimentId,
		MinConfThinking:             res.MinConfThinking,
		MinConfModel:                res.MinConfModel,
		MinConfEscalate:             res.MinConfEscalate,
		MinModelCallsBeforeTaper:    int(res.MinModelCallsBeforeTaper),
		MinStepsBeforeTaper:         int(res.MinStepsBeforeTaper),
		CheckIntervalCalls:          int(res.CheckIntervalCalls),
		CheckIntervalSteps:          int(res.CheckIntervalSteps),
		SwitchCooldownSec:           int(res.SwitchCooldownSec),
		MaxSwitchesPerGen:           int(res.MaxSwitchesPerGen),
		SyncDecisionTimeoutMs:       int(res.SyncDecisionTimeoutMs),
		TreatmentPct:                int(res.TreatmentPct),
		SafeStepGate:                res.SafeStepGate,
		StartRoutingEnabled:         res.StartRoutingEnabled,
		GraphPropagationEnabled:     res.GraphPropagationEnabled,
		AllowLiteTail:               res.AllowLiteTail,
		ParentMidTaskComlinkEnabled: res.ParentMidTaskComlinkEnabled,
		CacheBreakEvenGate:          res.CacheBreakEvenGate,
		SingleJumpOnCacheBust:       res.SingleJumpOnCacheBust,
		CrossTierEscalation:         res.CrossTierEscalation,
		EscalationAllRoles:          res.EscalationAllRoles,
	}
}

func clampIntRange(v, lo, hi int) int { return min(max(v, lo), hi) }
func normalizeConfThreshold(v, def float64) float64 {
	return AppNormConfThresh(swarmFiniteFloat(v), def)
}
func normalizePositiveInt(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

// NormalizeDynamicModelPolicyPtr normalizes a non-nil policy pointer (nil stays nil).
func NormalizeDynamicModelPolicyPtr(p *DynamicModelPolicy) *DynamicModelPolicy {
	if p == nil {
		return nil
	}
	norm := NormalizeDynamicModelPolicy(*p)
	return &norm
}

// CloneDynamicModelPolicy returns a concurrency-safe copy of p (nil stays nil).
func CloneDynamicModelPolicy(p *DynamicModelPolicy) *DynamicModelPolicy {
	return model.CloneDynamicModelPolicy(p)
}

func lookupFirstEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func parseTaperEnvBool(def bool, keys ...string) bool {
	switch strings.ToLower(lookupFirstEnv(keys...)) {
	case "1", "true", "yes", "on", "y":
		return true
	case "0", "false", "no", "off", "n":
		return false
	default:
		return def
	}
}

func parseTaperEnvPositiveInt(def int, keys ...string) int {
	raw := lookupFirstEnv(keys...)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return def
	}
	return n
}

func parseTaperEnvClampedInt(def, lo, hi int, keys ...string) int {
	raw := lookupFirstEnv(keys...)
	if raw == "" {
		return def
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return clampIntRange(n, lo, hi)
}

func parseTaperEnvConf(def float64, keys ...string) float64 {
	raw := lookupFirstEnv(keys...)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return def
	}
	return normalizeConfThreshold(v, def)
}

// DynamicModelPolicyFromEnv builds a normalized DynamicModelPolicy from
// NECTERE_TAPER_* environment variables overlaid onto DefaultDynamicModelPolicy.
func DynamicModelPolicyFromEnv() DynamicModelPolicy {
	p := DefaultDynamicModelPolicy()
	if m := NormalizeTaperMode(lookupFirstEnv(EnvTaperMode)); m != "" {
		p.Mode = m
	}
	if exp := lookupFirstEnv(EnvTaperExperimentID); exp != "" {
		if clean, err := ValidateTaperExperimentID(exp); err == nil {
			p.ExperimentID = clean
		}
	}
	p.TreatmentPct = DefaultTreatmentPctForMode(p.Mode)
	p.SafeStepGate = parseTaperEnvBool(p.SafeStepGate, EnvTaperSafeStepGate)
	p.StartRoutingEnabled = parseTaperEnvBool(p.StartRoutingEnabled, EnvTaperStartRoutingEnabled, "NECTERE_TAPER_START_ROUTING")
	p.GraphPropagationEnabled = parseTaperEnvBool(p.GraphPropagationEnabled, EnvTaperGraphPropagationEnabled, "NECTERE_TAPER_GRAPH_PROPAGATION")
	p.AllowLiteTail = parseTaperEnvBool(p.AllowLiteTail, EnvTaperAllowLiteTail)
	p.ParentMidTaskComlinkEnabled = parseTaperEnvBool(p.ParentMidTaskComlinkEnabled, EnvTaperParentMidTaskComlink)
	p.CacheBreakEvenGate = parseTaperEnvBool(p.CacheBreakEvenGate, EnvTaperCacheBreakEvenGate)
	p.SingleJumpOnCacheBust = parseTaperEnvBool(p.SingleJumpOnCacheBust, EnvTaperSingleJumpOnCacheBust)
	p.CrossTierEscalation = parseTaperEnvBool(p.CrossTierEscalation, EnvTaperCrossTierEscalation)
	p.EscalationAllRoles = parseTaperEnvBool(p.EscalationAllRoles, EnvTaperEscalationAllRoles)
	p.MinModelCallsBeforeTaper = parseTaperEnvPositiveInt(p.MinModelCallsBeforeTaper, EnvTaperMinModelCalls, "NECTERE_TAPER_MIN_CALLS")
	p.MinStepsBeforeTaper = parseTaperEnvPositiveInt(p.MinStepsBeforeTaper, EnvTaperMinSteps, "NECTERE_TAPER_MIN_STEPS")
	p.CheckIntervalCalls = parseTaperEnvPositiveInt(p.CheckIntervalCalls, EnvTaperCheckIntervalCalls)
	p.CheckIntervalSteps = parseTaperEnvPositiveInt(p.CheckIntervalSteps, EnvTaperCheckIntervalSteps)
	p.SwitchCooldownSec = parseTaperEnvPositiveInt(p.SwitchCooldownSec, EnvTaperSwitchCooldownSec)
	p.MaxSwitchesPerGen = parseTaperEnvPositiveInt(p.MaxSwitchesPerGen, EnvTaperMaxSwitchesPerGen)
	p.SyncDecisionTimeoutMs = parseTaperEnvPositiveInt(p.SyncDecisionTimeoutMs, EnvTaperSyncDecisionTimeoutMs, "NECTERE_TAPER_TIMEOUT_MS")
	p.TreatmentPct = parseTaperEnvClampedInt(p.TreatmentPct, 0, 100, EnvTaperTreatmentPct)
	p.MinConfThinking = parseTaperEnvConf(p.MinConfThinking, EnvTaperMinConfThinking)
	p.MinConfModel = parseTaperEnvConf(p.MinConfModel, EnvTaperMinConfModel)
	p.MinConfEscalate = parseTaperEnvConf(p.MinConfEscalate, EnvTaperMinConfEscalate)
	return NormalizeDynamicModelPolicy(p)
}

// ValidateTaperExperimentID trims raw and rejects values longer than 128 bytes
// or containing control characters. Empty string is allowed (uses default).
func ValidateTaperExperimentID(raw string) (string, error) {
	return decisions.ValidateOptionalExperimentID(raw)
}

// EffectiveExperimentID returns the trimmed ExperimentID configured on p,
// falling back to DefaultTaperExperimentID when empty.
func EffectiveExperimentID(p DynamicModelPolicy) string {
	return nonEmpty(strings.TrimSpace(p.ExperimentID), DefaultTaperExperimentID)
}

// AssignExperimentArmForExperiment deterministically maps (experimentID, unitKey)
// to a SHA-256 bucket in [0, 100) and returns TaperArmTreatment when
// bucket < clamped(treatmentPct), otherwise TaperArmControl.
// Salting with experimentID delegates to decisions.HashExperimentBucket so
// distinct experiments get independent arm buckets for the same unitKey; an
// empty experimentID hashes the legacy v1 domain prefix so AssignExperimentArm
// stays bit-for-bit identical.
func AssignExperimentArmForExperiment(experimentID, unitKey string, treatmentPct int) (arm string, bucket int) {
	exp := strings.TrimSpace(experimentID)
	uk := strings.TrimSpace(unitKey)
	if exp != "" {
		bucket = decisions.HashExperimentBucket(exp, uk)
	} else {
		sum := sha256.Sum256([]byte(taperArmDomainPrefix + uk))
		bucket = int(binary.BigEndian.Uint64(sum[:8]) % 100)
	}
	res := AppAssignArmFromBucket(int64(bucket), int64(treatmentPct))
	return res.F0, int(res.F1)
}

// AssignExperimentArm deterministically maps unitKey to a SHA-256 bucket in
// [0, 100) and returns TaperArmTreatment when bucket < clamped(treatmentPct),
// otherwise TaperArmControl.
func AssignExperimentArm(unitKey string, treatmentPct int) (arm string, bucket int) {
	return AssignExperimentArmForExperiment("", unitKey, treatmentPct)
}

// ============================================================================
// Strictly Category-Isolated Ladders (thinking_effort vs model_tier)
// Derived declaratively from the active ModelProfile.
// ============================================================================

// TaperRungRequest carries current model state and live quota/congestion/rank
// constraints for SelectNext/PrevThinkingRung and SelectNext/PrevModelTierRung.
// Pointer-containing fields are grouped first so GC skips the scalar tail.
type TaperRungRequest struct {
	CurrentEnum      string
	CurrentLabel     string
	CurrentRequested string
	Role             string
	QuotaClass       string
	ModelProfile     string
	Models           []lsclient.ModelInfo
	Buckets          *BucketQuotaController
	Congestion       CongestionSnapshot
	Now              time.Time

	MaxCostTierRank int
	ReadOnly        bool
	AllowLiteTail   bool
	AllowDegraded   bool
}

// TaperRungDecision describes the selected next or previous rung on an isolated
// thinking_effort or model_tier ladder.
type TaperRungDecision struct {
	Alias      string
	Enum       string
	Label      string
	Family     string
	Checkpoint string
	BucketID   string
	Category   string
	Note       string

	CostRank int
}

func isShortModelPlaceholderCode(s string) bool {
	return AppIsShortPlaceholderCode(swarmClampUTF8(s, 64))
}

func isLiteTailModelIdentityWithProfile(prof *compiledProfile, label, enum, requested string) bool {
	if isLiteralLiteToken(label, enum, requested) || IsLiteCascadeQuery(requested) {
		return true
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" || prof.hasExplicitNonGoogleMarker(joined) {
		return false
	}
	if prof.isLiteModel(lsclient.ModelInfo{Label: label, ModelEnum: enum, AliasHints: []string{requested}}) {
		return true
	}
	liteEnum, _, _ := prof.defaultLiteSpec()
	return containsAny(joined, "flash lite", "flash-lite") ||
		(liteEnum != "" && strings.EqualFold(strings.TrimSpace(enum), liteEnum))
}

func isInNextModelTier(prof *compiledProfile, canonEnum string) bool {
	return slices.ContainsFunc(prof.nextModelTierEnums, func(e string) bool {
		return strings.EqualFold(e, canonEnum)
	})
}

// resolveTaperModelIdentity resolves (label, enum, requested) strictly from the
// active ModelProfile without misclassifying Codex/Claude/OpenCode/Cursor slugs.
func resolveTaperModelIdentity(label, enum, requested string) (canonEnum, thinkingCheckpoint string, isLite bool) {
	return resolveTaperModelIdentityWithProfile(currentCompiledProfile(), label, enum, requested)
}

func resolveTaperModelIdentityWithProfile(prof *compiledProfile, label, enum, requested string) (canonEnum, thinkingCheckpoint string, isLite bool) {
	liteEnum, _, _ := prof.defaultLiteSpec()
	liteUpper := strings.ToUpper(strings.TrimSpace(liteEnum))
	hasPlaceholder := containsAny(strings.ToUpper(label+" "+enum+" "+requested), "MODEL_PLACEHOLDER_", "MODEL_SYNTH_")
	resolveQuery := func(raw string) (string, string, bool, bool) {
		q := strings.TrimSpace(raw)
		if q == "" {
			return "", "", false, false
		}
		if isShortModelPlaceholderCode(q) {
			q = "MODEL_PLACEHOLDER_" + strings.ToUpper(q)
		}
		if !hasPlaceholder && (IsCodexModelID(q) || IsOpenCodeModelID(q) || IsClaudeModelID(q)) {
			return "", "", false, true
		}
		if e, ok := prof.lookup(q); ok {
			upper := strings.ToUpper(strings.TrimSpace(e.enum))
			if cp, isThinking := prof.thinkingCheckpointByEnum[upper]; isThinking {
				return upper, cp, false, true
			}
			if (liteUpper != "" && upper == liteUpper) || prof.isLiteBucket(e.bucketID) {
				return upper, "", true, true
			}
			return upper, "", false, true
		}
		return "", "", false, false
	}
	for _, raw := range []string{enum, label} {
		if ce, cp, lite, decided := resolveQuery(raw); decided {
			return ce, cp, lite
		}
	}
	if isLiteTailModelIdentityWithProfile(prof, label, enum, "") {
		en := strings.ToUpper(strings.TrimSpace(enum))
		if isShortModelPlaceholderCode(en) {
			en = "MODEL_PLACEHOLDER_" + en
		}
		if en == "" {
			en = liteUpper
		}
		return en, "", true
	}
	if ce, cp, lite, decided := resolveQuery(requested); decided {
		return ce, cp, lite
	}
	if isLiteTailModelIdentityWithProfile(prof, "", "", requested) {
		return liteUpper, "", true
	}
	return "", "", false
}

// ClassifyModelExperimentCategory separates strictly isolated experiment categories:
//   - "thinking_effort": multi-effort checkpoints declared in the active ModelProfile
//   - "model_tier": Next-role models in the active ModelProfile, plus optional lite tail
//     ONLY when readOnly or allowLiteTail is true
//   - "": ineligible / unsupported models (orchestrators, single-rung checkpoints,
//     lite without lite-tail permission, Codex, Claude, OpenCode, Cursor, unknown)
func ClassifyModelExperimentCategory(label, enum, requested string, readOnly, allowLiteTail bool) string {
	prof := currentCompiledProfile()
	canonEnum, thinkingCP, isLite := resolveTaperModelIdentityWithProfile(prof, label, enum, requested)
	return AppClassifyModelExpCategory(thinkingCP != "", isInNextModelTier(prof, canonEnum), isLite, readOnly, allowLiteTail)
}

func isForeignHostCatalogForTaper(req TaperRungRequest, models []lsclient.ModelInfo, effProfile string) bool {
	p := strings.ToLower(strings.TrimSpace(effProfile))
	if p == "cursor" || p == "codex" || p == "claude" || p == "opencode" {
		return true
	}
	if IsClaudeModelCatalog(models, effProfile) || IsOpenCodeModelCatalog(models, effProfile) {
		return true
	}
	if IsCodexModelCatalog(models) {
		return true
	}
	if len(models) == 0 {
		idSeed := nonEmpty(req.CurrentEnum, nonEmpty(req.CurrentLabel, req.CurrentRequested))
		if !containsAny(strings.ToUpper(idSeed), "MODEL_PLACEHOLDER_", "MODEL_SYNTH_") &&
			(IsCodexModelID(idSeed) || IsClaudeModelID(idSeed) || IsOpenCodeModelID(idSeed)) {
			return true
		}
	}
	return false
}

func taperCatalogAndEval(req TaperRungRequest) ([]lsclient.ModelInfo, *cascadeEvalContext, bool, bool) {
	effProfile := nonEmpty(strings.TrimSpace(req.ModelProfile), bucketsModelProfile(req.Buckets))
	models := req.Models
	if len(models) == 0 && req.Buckets != nil {
		models = req.Buckets.ModelsSnapshot()
	}
	if isForeignHostCatalogForTaper(req, models, effProfile) {
		return nil, nil, false, true
	}
	hasCatalog := len(models) > 0
	if !hasCatalog {
		return nil, nil, false, false
	}
	eval := buildCascadeEvalContextWithProfile(models, req.Buckets, req.Congestion, req.Now, effProfile)
	return models, eval, true, false
}

func resolveCurrentIdentityWithCatalog(prof *compiledProfile, req TaperRungRequest, eval *cascadeEvalContext, hasCatalog bool) (canonEnum, thinkingCheckpoint string, isLite bool) {
	curLabel := req.CurrentLabel
	if hasCatalog && strings.TrimSpace(req.CurrentEnum) != "" {
		if m, ok := eval.modelByEnum(req.CurrentEnum); ok {
			curLabel = nonEmpty(curLabel, m.Label)
			ce, tcp, lite := resolveTaperModelIdentityWithProfile(prof, curLabel, req.CurrentEnum, req.CurrentRequested)
			if ce == "" && tcp == "" && !lite && prof.isLiteModel(m) {
				return strings.ToUpper(strings.TrimSpace(m.ModelEnum)), "", true
			}
			return ce, tcp, lite
		}
	}
	return resolveTaperModelIdentityWithProfile(prof, curLabel, req.CurrentEnum, req.CurrentRequested)
}

func candidatePassesTaperGuards(prof *compiledProfile, req TaperRungRequest, eval *cascadeEvalContext, hasCatalog bool, candEnum string, isLite bool, category, notePrefix string) (TaperRungDecision, bool) {
	var m lsclient.ModelInfo
	if hasCatalog {
		var found bool
		m, found = eval.modelByEnum(candEnum)
		if !found || m.Disabled {
			return TaperRungDecision{}, false
		}
	} else {
		e, known := prof.lookup(candEnum)
		if !known {
			return TaperRungDecision{}, false
		}
		m = lsclient.ModelInfo{ModelEnum: e.enum, Label: e.label}
	}

	liteEnum, _, _ := prof.defaultLiteSpec()
	alias := prof.canonicalAliasForEnum(m.ModelEnum)
	if isLite && !strings.EqualFold(strings.TrimSpace(m.ModelEnum), liteEnum) {
		for _, h := range m.AliasHints {
			if strings.TrimSpace(h) != "" {
				alias = strings.TrimSpace(h)
				break
			}
		}
	}
	rank := prof.inferCostRank(m.Label, m.ModelEnum, alias)
	if req.MaxCostTierRank > 0 && rank > req.MaxCostTierRank {
		return TaperRungDecision{}, false
	}

	fam := prof.autoEnrollModelWithCatalog(m, req.Models).family
	floorPct := HardQuotaFloorPctForFamily(fam)
	if hasCatalog {
		floorPct = eval.hardFloorForModel(m)
	}
	if isLite {
		floorPct = LiteQuotaFloorPct()
	}
	if hasCatalog && !eval.isModelAvailableForQuotaClass(m, req.QuotaClass, req.Role, floorPct, false, false) {
		return TaperRungDecision{}, false
	}

	bid := ""
	if hasCatalog {
		if bv := eval.bucketOfModel(m); bv != nil {
			bid = bv.meta.BucketID
		}
	}
	if bid == "" && req.Buckets != nil {
		bid = req.Buckets.BucketForModel(nonEmpty(m.ModelEnum, alias), m.Label)
	}
	if bid == "" {
		bid = staticOrUnmappedBucketID(prof, m.ModelEnum, m.Label, fam)
	}
	if req.Buckets != nil && bid != "" {
		recent429 := req.Buckets.Recent429Count(bid)
		if recent429 >= 2 {
			return TaperRungDecision{}, false
		}
		if recent429 >= 1 {
			if st, ok := req.Buckets.Status(bid); ok && st.QuotaKnown && st.QuotaPct <= single429FastFreezeQuotaPct {
				if req.Now.IsZero() || st.ResetAt.IsZero() || req.Now.Before(st.ResetAt) {
					return TaperRungDecision{}, false
				}
			}
		}
		resetAt := req.Buckets.ResetAt(bid)
		if req.Now.IsZero() || resetAt.IsZero() || req.Now.Before(resetAt) {
			if req.Buckets.IsBucketFrozen(bid) {
				return TaperRungDecision{}, false
			}
			if !UsesVerifierReserve(req.QuotaClass, req.Role) && req.Buckets.IsVerifierReserveActive(bid) {
				return TaperRungDecision{}, false
			}
		}
	}

	if !req.AllowDegraded && req.Congestion.IsDegraded(m.ModelEnum, m.Label) {
		return TaperRungDecision{}, false
	}

	cp := prof.inferCheckpoint(m.Label, m.ModelEnum, alias)
	return TaperRungDecision{
		Alias:      nonEmpty(alias, m.ModelEnum),
		Enum:       m.ModelEnum,
		Label:      nonEmpty(m.Label, m.ModelEnum),
		Family:     fam,
		Checkpoint: cp,
		BucketID:   bid,
		Category:   category,
		Note:       notePrefix + " -> " + nonEmpty(alias, m.ModelEnum),
		CostRank:   rank,
	}, true
}

func selectThinkingRung(req TaperRungRequest, step int) (TaperRungDecision, bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken {
		return TaperRungDecision{}, false
	}
	_, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	if foreign {
		return TaperRungDecision{}, false
	}
	prof := currentCompiledProfile()
	if eval != nil && eval.prof != nil {
		prof = eval.prof
	}
	curEnum, cp, _ := resolveCurrentIdentityWithCatalog(prof, req, eval, hasCatalog)
	if cp == "" {
		return TaperRungDecision{}, false
	}
	rungs := prof.thinkingEffortLadders[cp]
	curIdx := slices.IndexFunc(rungs, func(e string) bool { return strings.EqualFold(e, curEnum) })
	if curIdx < 0 {
		return TaperRungDecision{}, false
	}

	dirLabel := "thinking taper (" + cp + ")"
	if step < 0 {
		dirLabel = "thinking step-up (" + cp + ")"
	}
	for idx := curIdx + step; idx >= 0 && idx < len(rungs); idx += step {
		if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, rungs[idx], false, ModelExpCategoryThinkingEffort, dirLabel); ok {
			return dec, true
		}
	}
	return TaperRungDecision{}, false
}

// SelectNextThinkingRung selects the next lower-effort rung strictly inside the
// current model's thinking checkpoint from the active model profile.
// It never crosses checkpoints and returns ok=false for model-tier/unknown models.
func SelectNextThinkingRung(req TaperRungRequest) (TaperRungDecision, bool) {
	return selectThinkingRung(req, +1)
}

// SelectPrevThinkingRung selects the next higher-effort rung strictly inside the
// current model's thinking checkpoint from the active model profile.
// It never crosses checkpoints and returns ok=false for model-tier/unknown models.
func SelectPrevThinkingRung(req TaperRungRequest) (TaperRungDecision, bool) {
	return selectThinkingRung(req, -1)
}

func orderedLiteTailCandidates(prof *compiledProfile, models []lsclient.ModelInfo) []string {
	if len(models) == 0 {
		liteEnum, _, _ := prof.defaultLiteSpec()
		if liteEnum == "" {
			return nil
		}
		return []string{liteEnum}
	}
	var lites []lsclient.ModelInfo
	for _, m := range models {
		if prof.isLiteModel(m) && strings.TrimSpace(m.ModelEnum) != "" {
			lites = append(lites, m)
		}
	}
	slices.SortFunc(lites, func(a, b lsclient.ModelInfo) int {
		return cmp.Or(
			cmp.Compare(boolInt(prof.isNextGenLiteModel(b)), boolInt(prof.isNextGenLiteModel(a))),
			cmp.Compare(prof.liteFamilyGen(b), prof.liteFamilyGen(a)),
			cmp.Compare(liteThinkingScore(b.Label), liteThinkingScore(a.Label)),
			cmp.Compare(b.QuotaPct, a.QuotaPct),
			cmp.Compare(a.ModelEnum, b.ModelEnum),
		)
	})
	out := make([]string, 0, len(lites))
	for _, m := range lites {
		out = append(out, m.ModelEnum)
	}
	return out
}

func selectModelTierRung(req TaperRungRequest, down bool) (TaperRungDecision, bool) {
	if EffectiveQuotaClass(req.QuotaClass, req.Role) == QuotaClassZeroToken {
		return TaperRungDecision{}, false
	}
	models, eval, hasCatalog, foreign := taperCatalogAndEval(req)
	if foreign {
		return TaperRungDecision{}, false
	}
	prof := currentCompiledProfile()
	if eval != nil && eval.prof != nil {
		prof = eval.prof
	}
	curEnum, thinkingCP, isLite := resolveCurrentIdentityWithCatalog(prof, req, eval, hasCatalog)
	if thinkingCP != "" {
		// Strictly Next-family model_tier: never mixes thinking_effort checkpoints!
		return TaperRungDecision{}, false
	}
	nextEnums := prof.nextModelTierEnums
	allowLite := req.ReadOnly || req.AllowLiteTail
	curIdx := slices.IndexFunc(nextEnums, func(e string) bool { return strings.EqualFold(e, curEnum) })
	if curIdx < 0 {
		if isLite && allowLite {
			curIdx = len(nextEnums) // lite tail sits below the lowest next-tier model
		} else {
			return TaperRungDecision{}, false
		}
	}

	if down {
		for idx := curIdx + 1; idx < len(nextEnums); idx++ {
			if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, nextEnums[idx], false, ModelExpCategoryModelTier, "model_tier taper"); ok {
				return dec, true
			}
		}
		if allowLite && curIdx < len(nextEnums) {
			for _, liteEnum := range orderedLiteTailCandidates(prof, models) {
				if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, liteEnum, true, ModelExpCategoryModelTier, "model_tier lite tail"); ok {
					return dec, true
				}
			}
		}
		return TaperRungDecision{}, false
	}

	for idx := min(curIdx-1, len(nextEnums)-1); idx >= 0; idx-- {
		if dec, ok := candidatePassesTaperGuards(prof, req, eval, hasCatalog, nextEnums[idx], false, ModelExpCategoryModelTier, "model_tier step-up"); ok {
			return dec, true
		}
	}
	return TaperRungDecision{}, false
}

// SelectNextModelTierRung selects the next lower Next-family tier rung
// (pro-next -> flash-next, plus flash-lite tail ONLY when ReadOnly or
// AllowLiteTail is true). It never mixes thinking-effort checkpoints.
func SelectNextModelTierRung(req TaperRungRequest) (TaperRungDecision, bool) {
	return selectModelTierRung(req, true)
}

// SelectPrevModelTierRung selects the next higher Next-family tier rung
// (lite tail -> flash-next -> pro-next, with lite tail accepted ONLY when
// ReadOnly or AllowLiteTail is true). It never mixes thinking-effort checkpoints.
func SelectPrevModelTierRung(req TaperRungRequest) (TaperRungDecision, bool) {
	return selectModelTierRung(req, false)
}

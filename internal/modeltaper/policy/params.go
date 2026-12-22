package policy

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// ModelMode controls an in-process Fari neural specialist or top-level arbiter.
// Configured inside Fari 2 taper policies so operators can switch modes live
// via overlay reloads without cutting a release.
type ModelMode string

const (
	ModelModeActive ModelMode = "active"
	ModelModeShadow ModelMode = "shadow"
	ModelModeOff    ModelMode = "off"
)

// Parameter key names evaluated by `decision param` in every taper `.fari` file.
var ParamKeys = []string{
	"min_conf_thinking",
	"min_conf_model",
	"min_conf_escalate",
	"cache_margin_pct",
	"cache_ttl_sec",
	"max_switches_per_gen",
	"min_model_calls",
	"min_steps",
	"switch_cooldown_sec",
	"base_rank",
	"single_jump_on_bust",
	"allow_lite_tail",
	"kv_cache_preserved",
	"taper_model_mode",
	"cost_model_mode",
	"start_model_mode",
	"arbiter_mode",
	"budget_tight_pct",
	"budget_critical_pct",
	"quota_tight_pct",
	"quota_critical_pct",
}

// OptionalParamKeys lists optional `decision param` keys that a taper `.fari`
// file may grant (returning deny or empty when omitted) for backwards-compatible
// policy extensions such as equivalent 3P checkpoint replacements, adaptive
// Cogito thresholds, and cryptographic overlay trust anchors.
var OptionalParamKeys = []string{
	"replacement",
	"deliberation_mode",
	"starter_memoria_mode",
	"rework_v2_mode",
	"evidence_critic_mode",
	"starter_prior_weight",
	"rework_v2_checklist_bps",
	"rework_v2_effort_bps",
	"critic_check_bps",
	"max_deliberation_depth",
	"cogito_trust_pubkey_hex",
	"cogito_trust_key_id",
	"cogito_overlay_pin_sha256",
}

// Params holds bounded, integer/boolean/mode scalar taper and cost-control
// defaults encoded inside a Fari 2 taper file (`decision param`). Percentages
// use integer points (e.g. 68 means 0.68; 110 means 1.10x) and basis points
// use 0..10000 scale (e.g. 4200 means 0.4200).
type Params struct {
	KVDefault              KVStatus  `json:"kv_cache_preserved"`
	TaperModelMode         ModelMode `json:"taper_model_mode"`
	CostModelMode          ModelMode `json:"cost_model_mode"`
	StartModelMode         ModelMode `json:"start_model_mode"`
	ArbiterMode            ModelMode `json:"arbiter_mode"`
	DeliberationMode       ModelMode `json:"deliberation_mode"`
	StarterMemoriaMode     ModelMode `json:"starter_memoria_mode"`
	ReworkV2Mode           ModelMode `json:"rework_v2_mode"`
	EvidenceCriticMode     ModelMode `json:"evidence_critic_mode"`
	Replacement            string    `json:"replacement,omitempty"`
	CogitoTrustPubkeyHex   string    `json:"cogito_trust_pubkey_hex,omitempty"`
	CogitoTrustKeyID       string    `json:"cogito_trust_key_id,omitempty"`
	CogitoOverlayPinSHA256 string    `json:"cogito_overlay_pin_sha256,omitempty"`
	MinConfThinking        int       `json:"min_conf_thinking"`
	MinConfModel           int       `json:"min_conf_model"`
	MinConfEscalate        int       `json:"min_conf_escalate"`
	CacheMarginPct         int       `json:"cache_margin_pct"`
	CacheTTLSec            int       `json:"cache_ttl_sec"`
	MaxSwitchesPerGen      int       `json:"max_switches_per_gen"`
	MinModelCalls          int       `json:"min_model_calls"`
	MinSteps               int       `json:"min_steps"`
	SwitchCooldownSec      int       `json:"switch_cooldown_sec"`
	BaseRank               int       `json:"base_rank"`
	BudgetTightPct         int       `json:"budget_tight_pct"`
	BudgetCriticalPct      int       `json:"budget_critical_pct"`
	QuotaTightPct          int       `json:"quota_tight_pct"`
	QuotaCriticalPct       int       `json:"quota_critical_pct"`
	StarterPriorWeight     int       `json:"starter_prior_weight"`
	ReworkV2ChecklistBps   int       `json:"rework_v2_checklist_bps"`
	ReworkV2EffortBps      int       `json:"rework_v2_effort_bps"`
	CriticCheckBps         int       `json:"critic_check_bps"`
	MaxDeliberationDepth   int       `json:"max_deliberation_depth"`
	SingleJumpOnBust       bool      `json:"single_jump_on_bust"`
	AllowLiteTail          bool      `json:"allow_lite_tail"`
}

// DefaultParams returns the Taper v2 + in-process Fari cost-control + Cogito defaults.
// All in-process specialists and the top-level arbiter default to active so
// they run out of the box and can be tuned or disabled via Fari overlays.
func DefaultParams() Params {
	return Params{
		KVDefault:            KVBust,
		TaperModelMode:       ModelModeActive,
		CostModelMode:        ModelModeActive,
		StartModelMode:       ModelModeActive,
		ArbiterMode:          ModelModeActive,
		DeliberationMode:     ModelModeActive,
		StarterMemoriaMode:   ModelModeActive,
		ReworkV2Mode:         ModelModeActive,
		EvidenceCriticMode:   ModelModeActive,
		MinConfThinking:      68,
		MinConfModel:         75,
		MinConfEscalate:      75,
		CacheMarginPct:       110,
		CacheTTLSec:          300,
		MaxSwitchesPerGen:    2,
		MinModelCalls:        2,
		MinSteps:             6,
		SwitchCooldownSec:    30,
		BaseRank:             2,
		BudgetTightPct:       30,
		BudgetCriticalPct:    10,
		QuotaTightPct:        25,
		QuotaCriticalPct:     8,
		StarterPriorWeight:   12,
		ReworkV2ChecklistBps: 4200,
		ReworkV2EffortBps:    6800,
		CriticCheckBps:       4500,
		MaxDeliberationDepth: 2,
		SingleJumpOnBust:     true,
		AllowLiteTail:        false,
	}
}

// UnmarshalJSON fills omitted fields from DefaultParams so older operator
// overlays remain compatible when new Fari config keys are introduced.
func (p *Params) UnmarshalJSON(data []byte) error {
	type rawParams Params
	out := rawParams(DefaultParams())
	if err := json.Unmarshal(data, &out); err != nil {
		return err
	}
	*p = Params(out)
	return nil
}

// ValidModelMode reports whether m is one of active, shadow, or off.
func ValidModelMode(m ModelMode) bool {
	return validModelMode(m)
}

func validModelMode(m ModelMode) bool {
	switch m {
	case ModelModeActive, ModelModeShadow, ModelModeOff:
		return true
	default:
		return false
	}
}

var (
	validHex64      = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
	validTrustKeyID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}$`)
)

// ValidHex64 reports whether s is a 64-character hexadecimal string.
func ValidHex64(s string) bool { return validHex64.MatchString(s) }

// ValidTrustKeyID reports whether s is a safe trust key identifier slug.
func ValidTrustKeyID(s string) bool {
	return validTrustKeyID.MatchString(s) && !strings.Contains(s, "..")
}

type intParamSpec struct {
	ptr  func(*Params) *int
	key  string
	desc string
	min  int
	max  int
}

type modeParamSpec struct {
	ptr      func(*Params) *ModelMode
	key      string
	desc     string
	optional bool
}

var intParamSpecs = []intParamSpec{
	{ptr: func(p *Params) *int { return &p.MinConfThinking }, key: "min_conf_thinking", min: 50, max: 99, desc: "minimum confidence percent for same-checkpoint thinking step-down"},
	{ptr: func(p *Params) *int { return &p.MinConfModel }, key: "min_conf_model", min: 50, max: 99, desc: "minimum confidence percent for cross-model tier step-down"},
	{ptr: func(p *Params) *int { return &p.MinConfEscalate }, key: "min_conf_escalate", min: 50, max: 99, desc: "minimum confidence percent for upward escalation"},
	{ptr: func(p *Params) *int { return &p.CacheMarginPct }, key: "cache_margin_pct", min: 100, max: 300, desc: "required savings multiplier percent over warm KV-cache bust cost"},
	{ptr: func(p *Params) *int { return &p.CacheTTLSec }, key: "cache_ttl_sec", min: 30, max: 7200, desc: "observed prompt KV-cache idle expiry cliff in seconds"},
	{ptr: func(p *Params) *int { return &p.MaxSwitchesPerGen }, key: "max_switches_per_gen", min: 1, max: 8, desc: "maximum mid-task switches allowed per task generation"},
	{ptr: func(p *Params) *int { return &p.MinModelCalls }, key: "min_model_calls", min: 1, max: 32, desc: "minimum model calls before evaluating mid-task taper"},
	{ptr: func(p *Params) *int { return &p.MinSteps }, key: "min_steps", min: 1, max: 128, desc: "minimum steps before evaluating mid-task taper"},
	{ptr: func(p *Params) *int { return &p.SwitchCooldownSec }, key: "switch_cooldown_sec", min: 5, max: 600, desc: "minimum seconds between consecutive mid-task switches"},
	{ptr: func(p *Params) *int { return &p.BaseRank }, key: "base_rank", min: 1, max: 4, desc: "shared checkpoint base pricing rank (1=lite, 2=flash, 3=pro, 4=frontier)"},
	{ptr: func(p *Params) *int { return &p.BudgetTightPct }, key: "budget_tight_pct", min: 5, max: 80, desc: "remaining swarm token budget percent below which cost conservation tightens"},
	{ptr: func(p *Params) *int { return &p.BudgetCriticalPct }, key: "budget_critical_pct", min: 1, max: 50, desc: "remaining swarm token budget percent below which critical conservation activates"},
	{ptr: func(p *Params) *int { return &p.QuotaTightPct }, key: "quota_tight_pct", min: 5, max: 80, desc: "remaining bucket quota percent below which quota conservation tightens"},
	{ptr: func(p *Params) *int { return &p.QuotaCriticalPct }, key: "quota_critical_pct", min: 1, max: 50, desc: "remaining bucket quota percent below which critical quota conservation activates"},
	{ptr: func(p *Params) *int { return &p.StarterPriorWeight }, key: "starter_prior_weight", min: 1, max: 24, desc: "starter memoria cold-start prior weight capped below real local observations [1..24]"},
	{ptr: func(p *Params) *int { return &p.ReworkV2ChecklistBps }, key: "rework_v2_checklist_bps", min: 500, max: 9000, desc: "rework v2 score basis points threshold for checklist advisory verification [500..9000]"},
	{ptr: func(p *Params) *int { return &p.ReworkV2EffortBps }, key: "rework_v2_effort_bps", min: 1000, max: 9500, desc: "rework v2 score basis points threshold for adaptive deliberation effort [1000..9500]"},
	{ptr: func(p *Params) *int { return &p.CriticCheckBps }, key: "critic_check_bps", min: 500, max: 9000, desc: "evidence critic risk basis points threshold for checklist gating [500..9000]"},
	{ptr: func(p *Params) *int { return &p.MaxDeliberationDepth }, key: "max_deliberation_depth", min: 1, max: 2, desc: "maximum adaptive reasoning deliberation recursion depth [1..2]"},
}

var modeParamSpecs = []modeParamSpec{
	{ptr: func(p *Params) *ModelMode { return &p.TaperModelMode }, key: "taper_model_mode", desc: "in-process Fari mid-task taper specialist mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.CostModelMode }, key: "cost_model_mode", desc: "in-process Fari cost-tier specialist mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.StartModelMode }, key: "start_model_mode", desc: "in-process Fari task-start router specialist mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.ArbiterMode }, key: "arbiter_mode", desc: "top-level in-process Fari cost and taper arbiter mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.DeliberationMode }, key: "deliberation_mode", optional: true, desc: "in-process adaptive reasoning deliberation gate mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.StarterMemoriaMode }, key: "starter_memoria_mode", optional: true, desc: "per-specialist starter memoria cold-start prior mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.ReworkV2Mode }, key: "rework_v2_mode", optional: true, desc: "in-process Fari rework v2 predictor mode (active, shadow, or off)"},
	{ptr: func(p *Params) *ModelMode { return &p.EvidenceCriticMode }, key: "evidence_critic_mode", optional: true, desc: "in-process Fari evidence critic specialist mode (active, shadow, or off)"},
}

// Validate checks every scalar bound and trust anchor invariant on Params.
func (p Params) Validate() error {
	for _, spec := range intParamSpecs {
		v := *spec.ptr(&p)
		if v < spec.min || v > spec.max {
			return fmt.Errorf("%s %d out of [%d,%d]", spec.key, v, spec.min, spec.max)
		}
	}
	if p.BudgetCriticalPct >= p.BudgetTightPct {
		return fmt.Errorf("budget_critical_pct %d out of [1,min(50,budget_tight_pct-1)]", p.BudgetCriticalPct)
	}
	if p.QuotaCriticalPct >= p.QuotaTightPct {
		return fmt.Errorf("quota_critical_pct %d out of [1,min(50,quota_tight_pct-1)]", p.QuotaCriticalPct)
	}
	if p.ReworkV2EffortBps <= p.ReworkV2ChecklistBps {
		return fmt.Errorf("rework_v2_effort_bps %d must be > rework_v2_checklist_bps %d", p.ReworkV2EffortBps, p.ReworkV2ChecklistBps)
	}
	switch p.KVDefault {
	case KVUnknown, KVPreserve, KVBust:
	default:
		return fmt.Errorf("invalid kv_cache_preserved %q", p.KVDefault)
	}
	for _, spec := range modeParamSpecs {
		if m := *spec.ptr(&p); !validModelMode(m) {
			return fmt.Errorf("invalid %s %q", spec.key, m)
		}
	}
	if p.Replacement != "" && !ValidID(p.Replacement) {
		return fmt.Errorf("invalid replacement %q", p.Replacement)
	}
	if p.CogitoTrustPubkeyHex != "" && !ValidHex64(p.CogitoTrustPubkeyHex) {
		return fmt.Errorf("invalid cogito_trust_pubkey_hex %q", p.CogitoTrustPubkeyHex)
	}
	if p.CogitoTrustKeyID != "" && !ValidTrustKeyID(p.CogitoTrustKeyID) {
		return fmt.Errorf("invalid cogito_trust_key_id %q", p.CogitoTrustKeyID)
	}
	if p.CogitoOverlayPinSHA256 != "" && !ValidHex64(p.CogitoOverlayPinSHA256) {
		return fmt.Errorf("invalid cogito_overlay_pin_sha256 %q", p.CogitoOverlayPinSHA256)
	}
	return nil
}

// Get returns the string representation of key for Fari 2 rendering.
func (p Params) Get(key string) (string, bool) {
	for _, spec := range intParamSpecs {
		if spec.key == key {
			return strconv.Itoa(*spec.ptr(&p)), true
		}
	}
	for _, spec := range modeParamSpecs {
		if spec.key == key {
			m := *spec.ptr(&p)
			if spec.optional && m == "" {
				return "", false
			}
			return string(m), true
		}
	}
	switch key {
	case "single_jump_on_bust":
		return strconv.FormatBool(p.SingleJumpOnBust), true
	case "allow_lite_tail":
		return strconv.FormatBool(p.AllowLiteTail), true
	case "kv_cache_preserved":
		return string(p.KVDefault), true
	case "replacement":
		return p.Replacement, p.Replacement != ""
	case "cogito_trust_pubkey_hex":
		return p.CogitoTrustPubkeyHex, p.CogitoTrustPubkeyHex != ""
	case "cogito_trust_key_id":
		return p.CogitoTrustKeyID, p.CogitoTrustKeyID != ""
	case "cogito_overlay_pin_sha256":
		return p.CogitoOverlayPinSHA256, p.CogitoOverlayPinSHA256 != ""
	default:
		return "", false
	}
}

// Set parses one parameter key/value pair into p.
func (p *Params) Set(key, raw string) error {
	raw = strings.TrimSpace(raw)
	for _, spec := range intParamSpecs {
		if spec.key != key {
			continue
		}
		v, err := strconv.Atoi(raw)
		if err != nil {
			return fmt.Errorf("param %s=%q: %w", key, raw, err)
		}
		*spec.ptr(p) = v
		return nil
	}
	for _, spec := range modeParamSpecs {
		if spec.key != key {
			continue
		}
		m := ModelMode(strings.ToLower(raw))
		if !validModelMode(m) {
			return fmt.Errorf("param %s=%q: want active, shadow, or off", key, raw)
		}
		*spec.ptr(p) = m
		return nil
	}
	switch key {
	case "single_jump_on_bust", "allow_lite_tail":
		v, err := strconv.ParseBool(raw)
		if err != nil {
			return fmt.Errorf("param %s=%q: %w", key, raw, err)
		}
		if key == "single_jump_on_bust" {
			p.SingleJumpOnBust = v
		} else {
			p.AllowLiteTail = v
		}
		return nil
	case "kv_cache_preserved":
		switch KVStatus(raw) {
		case KVUnknown, KVPreserve, KVBust:
			p.KVDefault = KVStatus(raw)
			return nil
		default:
			return fmt.Errorf("param kv_cache_preserved=%q: invalid status", raw)
		}
	case "replacement":
		norm := Normalize(raw)
		if norm == "" || norm == "none" {
			p.Replacement = ""
			return nil
		}
		if !ValidID(norm) {
			return fmt.Errorf("param replacement=%q: invalid model identifier", raw)
		}
		p.Replacement = norm
		return nil
	case "cogito_trust_pubkey_hex", "cogito_overlay_pin_sha256":
		low := strings.ToLower(raw)
		if low == "" || low == "none" {
			setHexParam(p, key, "")
			return nil
		}
		if !ValidHex64(low) {
			return fmt.Errorf("param %s=%q: want 64-char hex value", key, raw)
		}
		setHexParam(p, key, low)
		return nil
	case "cogito_trust_key_id":
		if raw == "" || strings.EqualFold(raw, "none") {
			p.CogitoTrustKeyID = ""
			return nil
		}
		if !ValidTrustKeyID(raw) {
			return fmt.Errorf("param cogito_trust_key_id=%q: invalid key id slug", raw)
		}
		p.CogitoTrustKeyID = raw
		return nil
	default:
		return fmt.Errorf("unknown param %q", key)
	}
}

func setHexParam(p *Params, key, val string) {
	if key == "cogito_trust_pubkey_hex" {
		p.CogitoTrustPubkeyHex = val
	} else {
		p.CogitoOverlayPinSHA256 = val
	}
}

func paramDescription(k string) string {
	for _, spec := range intParamSpecs {
		if spec.key == k {
			return spec.desc
		}
	}
	for _, spec := range modeParamSpecs {
		if spec.key == k {
			return spec.desc
		}
	}
	switch k {
	case "single_jump_on_bust":
		return "jump directly to lowest eligible rung when a warm step-down busts KV cache"
	case "allow_lite_tail":
		return "allow downward tapering into the lite tier on writable tasks"
	case "kv_cache_preserved":
		return "default warm KV-cache survival across transitions (preserve, bust, or unknown)"
	case "replacement":
		return "equivalent substitute checkpoint identifier when this checkpoint is unavailable or substituted"
	case "cogito_trust_pubkey_hex":
		return "optional 64-hex Ed25519 public key pinning trusted local cogito overlays"
	case "cogito_trust_key_id":
		return "optional trust key identifier slug matched against signed cogito overlays"
	case "cogito_overlay_pin_sha256":
		return "optional 64-hex SHA-256 digest pinning a specific local cogito overlay payload"
	default:
		return "taper parameter"
	}
}

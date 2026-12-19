// Package policy defines the portable, finite input and output of a Fari model
// taper program. The same table is consumed by the scheduler, replay tool,
// in-process optimizer, and public catalog mirrors.
package policy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

const Schema = "fari/model-tapers/v1"

// Finite decision dimensions for each taper profile (2 * 2 * 4 * 2 * 3 = 96 cases).
var (
	Directions    = []string{"down", "up"}
	Categories    = []string{"thinking_effort", "model_tier"}
	ContextBins   = []string{"small", "medium", "large", "xlarge"}
	CacheStates   = []string{"warm", "cold"}
	RemainingBins = []string{"short", "medium", "long"}
)

// Valid taper actions returned by a compiled Fari 2 `decision taper` program.
const (
	ActionStep       = "step"        // Step down one rung when economics pass.
	ActionSingleJump = "single_jump" // Jump directly to the lowest eligible rung to avoid staircase cache busts.
	ActionPreserveKV = "preserve_kv" // Transition preserves KV cache; skip warm bust penalty.
	ActionEscalate   = "escalate"    // Step or jump upward; never blocked by KV-cache bust cost.
	ActionKeep       = "keep"        // Stay on the current rung; savings do not justify bust/overhead.
)

// KVStatus is the learned warm KV-cache survival status for a model pair.
type KVStatus string

const (
	KVUnknown  KVStatus = "unknown"
	KVPreserve KVStatus = "preserve"
	KVBust     KVStatus = "bust"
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

// Params holds bounded, integer/boolean/mode scalar taper and cost-control
// defaults encoded inside a Fari 2 taper file (`decision param`). Percentages
// use integer points (e.g. 68 means 0.68; 110 means 1.10x).
type Params struct {
	KVDefault         KVStatus  `json:"kv_cache_preserved"`
	TaperModelMode    ModelMode `json:"taper_model_mode"`
	CostModelMode     ModelMode `json:"cost_model_mode"`
	StartModelMode    ModelMode `json:"start_model_mode"`
	ArbiterMode       ModelMode `json:"arbiter_mode"`
	MinConfThinking   int       `json:"min_conf_thinking"`
	MinConfModel      int       `json:"min_conf_model"`
	MinConfEscalate   int       `json:"min_conf_escalate"`
	CacheMarginPct    int       `json:"cache_margin_pct"`
	CacheTTLSec       int       `json:"cache_ttl_sec"`
	MaxSwitchesPerGen int       `json:"max_switches_per_gen"`
	MinModelCalls     int       `json:"min_model_calls"`
	MinSteps          int       `json:"min_steps"`
	SwitchCooldownSec int       `json:"switch_cooldown_sec"`
	BaseRank          int       `json:"base_rank"`
	BudgetTightPct    int       `json:"budget_tight_pct"`
	BudgetCriticalPct int       `json:"budget_critical_pct"`
	QuotaTightPct     int       `json:"quota_tight_pct"`
	QuotaCriticalPct  int       `json:"quota_critical_pct"`
	SingleJumpOnBust  bool      `json:"single_jump_on_bust"`
	AllowLiteTail     bool      `json:"allow_lite_tail"`
}

// DefaultParams returns the Taper v2 + in-process Fari cost-control defaults.
// All in-process specialists and the top-level arbiter default to active so
// they run out of the box and can be tuned or disabled via Fari overlays.
func DefaultParams() Params {
	return Params{
		KVDefault:         KVBust,
		TaperModelMode:    ModelModeActive,
		CostModelMode:     ModelModeActive,
		StartModelMode:    ModelModeActive,
		ArbiterMode:       ModelModeActive,
		MinConfThinking:   68,
		MinConfModel:      75,
		MinConfEscalate:   75,
		CacheMarginPct:    110,
		CacheTTLSec:       300,
		MaxSwitchesPerGen: 2,
		MinModelCalls:     2,
		MinSteps:          6,
		SwitchCooldownSec: 30,
		BaseRank:          2,
		BudgetTightPct:    30,
		BudgetCriticalPct: 10,
		QuotaTightPct:     25,
		QuotaCriticalPct:  8,
		SingleJumpOnBust:  true,
		AllowLiteTail:     false,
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

func validModelMode(m ModelMode) bool {
	switch m {
	case ModelModeActive, ModelModeShadow, ModelModeOff:
		return true
	default:
		return false
	}
}

// Validate checks every scalar bound on Params.
func (p Params) Validate() error {
	if p.MinConfThinking < 50 || p.MinConfThinking > 99 {
		return fmt.Errorf("min_conf_thinking %d out of [50,99]", p.MinConfThinking)
	}
	if p.MinConfModel < 50 || p.MinConfModel > 99 {
		return fmt.Errorf("min_conf_model %d out of [50,99]", p.MinConfModel)
	}
	if p.MinConfEscalate < 50 || p.MinConfEscalate > 99 {
		return fmt.Errorf("min_conf_escalate %d out of [50,99]", p.MinConfEscalate)
	}
	if p.CacheMarginPct < 100 || p.CacheMarginPct > 300 {
		return fmt.Errorf("cache_margin_pct %d out of [100,300]", p.CacheMarginPct)
	}
	if p.CacheTTLSec < 30 || p.CacheTTLSec > 7200 {
		return fmt.Errorf("cache_ttl_sec %d out of [30,7200]", p.CacheTTLSec)
	}
	if p.MaxSwitchesPerGen < 1 || p.MaxSwitchesPerGen > 8 {
		return fmt.Errorf("max_switches_per_gen %d out of [1,8]", p.MaxSwitchesPerGen)
	}
	if p.MinModelCalls < 1 || p.MinModelCalls > 32 {
		return fmt.Errorf("min_model_calls %d out of [1,32]", p.MinModelCalls)
	}
	if p.MinSteps < 1 || p.MinSteps > 128 {
		return fmt.Errorf("min_steps %d out of [1,128]", p.MinSteps)
	}
	if p.SwitchCooldownSec < 5 || p.SwitchCooldownSec > 600 {
		return fmt.Errorf("switch_cooldown_sec %d out of [5,600]", p.SwitchCooldownSec)
	}
	if p.BaseRank < 1 || p.BaseRank > 4 {
		return fmt.Errorf("base_rank %d out of [1,4]", p.BaseRank)
	}
	switch p.KVDefault {
	case KVUnknown, KVPreserve, KVBust:
	default:
		return fmt.Errorf("invalid kv_cache_preserved %q", p.KVDefault)
	}
	if !validModelMode(p.TaperModelMode) {
		return fmt.Errorf("invalid taper_model_mode %q", p.TaperModelMode)
	}
	if !validModelMode(p.CostModelMode) {
		return fmt.Errorf("invalid cost_model_mode %q", p.CostModelMode)
	}
	if !validModelMode(p.StartModelMode) {
		return fmt.Errorf("invalid start_model_mode %q", p.StartModelMode)
	}
	if !validModelMode(p.ArbiterMode) {
		return fmt.Errorf("invalid arbiter_mode %q", p.ArbiterMode)
	}
	if p.BudgetTightPct < 5 || p.BudgetTightPct > 80 {
		return fmt.Errorf("budget_tight_pct %d out of [5,80]", p.BudgetTightPct)
	}
	if p.BudgetCriticalPct < 1 || p.BudgetCriticalPct > 50 || p.BudgetCriticalPct >= p.BudgetTightPct {
		return fmt.Errorf("budget_critical_pct %d out of [1,min(50,budget_tight_pct-1)]", p.BudgetCriticalPct)
	}
	if p.QuotaTightPct < 5 || p.QuotaTightPct > 80 {
		return fmt.Errorf("quota_tight_pct %d out of [5,80]", p.QuotaTightPct)
	}
	if p.QuotaCriticalPct < 1 || p.QuotaCriticalPct > 50 || p.QuotaCriticalPct >= p.QuotaTightPct {
		return fmt.Errorf("quota_critical_pct %d out of [1,min(50,quota_tight_pct-1)]", p.QuotaCriticalPct)
	}
	return nil
}

// Get returns the string representation of key for Fari 2 rendering.
func (p Params) Get(key string) (string, bool) {
	switch key {
	case "min_conf_thinking":
		return strconv.Itoa(p.MinConfThinking), true
	case "min_conf_model":
		return strconv.Itoa(p.MinConfModel), true
	case "min_conf_escalate":
		return strconv.Itoa(p.MinConfEscalate), true
	case "cache_margin_pct":
		return strconv.Itoa(p.CacheMarginPct), true
	case "cache_ttl_sec":
		return strconv.Itoa(p.CacheTTLSec), true
	case "max_switches_per_gen":
		return strconv.Itoa(p.MaxSwitchesPerGen), true
	case "min_model_calls":
		return strconv.Itoa(p.MinModelCalls), true
	case "min_steps":
		return strconv.Itoa(p.MinSteps), true
	case "switch_cooldown_sec":
		return strconv.Itoa(p.SwitchCooldownSec), true
	case "base_rank":
		return strconv.Itoa(p.BaseRank), true
	case "single_jump_on_bust":
		return strconv.FormatBool(p.SingleJumpOnBust), true
	case "allow_lite_tail":
		return strconv.FormatBool(p.AllowLiteTail), true
	case "kv_cache_preserved":
		return string(p.KVDefault), true
	case "taper_model_mode":
		return string(p.TaperModelMode), true
	case "cost_model_mode":
		return string(p.CostModelMode), true
	case "start_model_mode":
		return string(p.StartModelMode), true
	case "arbiter_mode":
		return string(p.ArbiterMode), true
	case "budget_tight_pct":
		return strconv.Itoa(p.BudgetTightPct), true
	case "budget_critical_pct":
		return strconv.Itoa(p.BudgetCriticalPct), true
	case "quota_tight_pct":
		return strconv.Itoa(p.QuotaTightPct), true
	case "quota_critical_pct":
		return strconv.Itoa(p.QuotaCriticalPct), true
	default:
		return "", false
	}
}

// Set parses one parameter key/value pair into p.
func (p *Params) Set(key, raw string) error {
	raw = strings.TrimSpace(raw)
	switch key {
	case "min_conf_thinking", "min_conf_model", "min_conf_escalate",
		"cache_margin_pct", "cache_ttl_sec", "max_switches_per_gen",
		"min_model_calls", "min_steps", "switch_cooldown_sec", "base_rank",
		"budget_tight_pct", "budget_critical_pct", "quota_tight_pct", "quota_critical_pct":
		v, err := strconv.Atoi(raw)
		if err != nil {
			return fmt.Errorf("param %s=%q: %w", key, raw, err)
		}
		switch key {
		case "min_conf_thinking":
			p.MinConfThinking = v
		case "min_conf_model":
			p.MinConfModel = v
		case "min_conf_escalate":
			p.MinConfEscalate = v
		case "cache_margin_pct":
			p.CacheMarginPct = v
		case "cache_ttl_sec":
			p.CacheTTLSec = v
		case "max_switches_per_gen":
			p.MaxSwitchesPerGen = v
		case "min_model_calls":
			p.MinModelCalls = v
		case "min_steps":
			p.MinSteps = v
		case "switch_cooldown_sec":
			p.SwitchCooldownSec = v
		case "base_rank":
			p.BaseRank = v
		case "budget_tight_pct":
			p.BudgetTightPct = v
		case "budget_critical_pct":
			p.BudgetCriticalPct = v
		case "quota_tight_pct":
			p.QuotaTightPct = v
		case "quota_critical_pct":
			p.QuotaCriticalPct = v
		}
		return nil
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
	case "taper_model_mode", "cost_model_mode", "start_model_mode", "arbiter_mode":
		m := ModelMode(strings.ToLower(raw))
		if !validModelMode(m) {
			return fmt.Errorf("param %s=%q: want active, shadow, or off", key, raw)
		}
		switch key {
		case "taper_model_mode":
			p.TaperModelMode = m
		case "cost_model_mode":
			p.CostModelMode = m
		case "start_model_mode":
			p.StartModelMode = m
		case "arbiter_mode":
			p.ArbiterMode = m
		}
		return nil
	default:
		return fmt.Errorf("unknown param %q", key)
	}
}

// State is the finite, binned input evaluated against a taper profile.
type State struct {
	Direction    string `json:"direction"`
	Category     string `json:"category"`
	ContextBin   string `json:"ctx_bin"`
	CacheState   string `json:"cache_state"`
	RemainingBin string `json:"remaining_bin"`
}

// Valid reports whether all fields lie within the finite taper domain.
func (s State) Valid() bool {
	return slices.Contains(Directions, s.Direction) &&
		slices.Contains(Categories, s.Category) &&
		slices.Contains(ContextBins, s.ContextBin) &&
		slices.Contains(CacheStates, s.CacheState) &&
		slices.Contains(RemainingBins, s.RemainingBin)
}

// Key returns the canonical lookup key for s.
func (s State) Key() string {
	return s.Direction + "/" + s.Category + "/" + s.ContextBin + "/" + s.CacheState + "/" + s.RemainingBin
}

// BinContext maps a live prompt/prefix token count into ContextBins.
func BinContext(tokens int64) string {
	switch {
	case tokens < 32_000:
		return "small"
	case tokens < 96_000:
		return "medium"
	case tokens < 192_000:
		return "large"
	default:
		return "xlarge"
	}
}

// BinRemaining maps expected remaining model calls into RemainingBins.
func BinRemaining(calls int) string {
	switch {
	case calls <= 3:
		return "short"
	case calls <= 8:
		return "medium"
	default:
		return "long"
	}
}

// BinCacheState maps a cacheCold boolean into CacheStates.
func BinCacheState(cacheCold bool) string {
	if cacheCold {
		return "cold"
	}
	return "warm"
}

// Cases enumerates all 96 finite states in deterministic order.
func Cases() []State {
	out := make([]State, 0, len(Directions)*len(Categories)*len(ContextBins)*len(CacheStates)*len(RemainingBins))
	for _, dir := range Directions {
		for _, cat := range Categories {
			for _, ctx := range ContextBins {
				for _, cache := range CacheStates {
					for _, rem := range RemainingBins {
						out = append(out, State{dir, cat, ctx, cache, rem})
					}
				}
			}
		}
	}
	return out
}

// Rule is the compiled outcome for one state (or wildcard group).
type Rule struct {
	Action string `json:"action,omitempty"`
	Reason string `json:"reason,omitempty"`
	Deny   string `json:"deny,omitempty"`
}

// Valid reports whether r is a well-formed grant or deny ruling.
func (r Rule) Valid() bool {
	isGrant := r.Action != "" && r.Reason != "" && r.Deny == ""
	isDeny := r.Action == "" && r.Reason == "" && r.Deny != ""
	if !isGrant && !isDeny {
		return false
	}
	if isGrant {
		switch r.Action {
		case ActionStep, ActionSingleJump, ActionPreserveKV, ActionEscalate, ActionKeep:
		default:
			return false
		}
		return len(r.Reason) <= 512 && !strings.ContainsAny(r.Reason, "\x00\r\n")
	}
	return len(r.Deny) <= 512 && !strings.ContainsAny(r.Deny, "\x00\r\n")
}

// PairRule captures the learned warm KV-cache survival status for one
// canonical directional transition pair (e.g. "opus-high->opus-medium").
type PairRule struct {
	Status KVStatus `json:"status"`
	Reason string   `json:"reason"`
}

// Valid reports whether pr is well-formed.
func (pr PairRule) Valid() bool {
	switch pr.Status {
	case KVUnknown, KVPreserve, KVBust:
	default:
		return false
	}
	return pr.Reason != "" && len(pr.Reason) <= 512 && !strings.ContainsAny(pr.Reason, "\x00\r\n")
}

// Taper is one compiled Fari 2 model taper profile inside a Bundle.
type Taper struct {
	Aliases []string            `json:"aliases"`
	Digest  string              `json:"sha256"`
	Source  string              `json:"source"`
	Rules   map[string]Rule     `json:"rules"`
	Pairs   map[string]PairRule `json:"pairs,omitempty"`
	Params  Params              `json:"params"`
}

// Bundle is the portable fari/model-tapers/v1 collection compiled from `.fari` files.
type Bundle struct {
	Schema string           `json:"schema"`
	Tapers map[string]Taper `json:"tapers"`
}

// Digest returns the lowercase hex SHA-256 of src.
func Digest(src string) string {
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:])
}

var (
	validID   = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,95}$`)
	validPair = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,95}->[a-z0-9][a-z0-9._-]{0,95}$`)
)

// ValidID reports whether s is a valid taper profile identifier.
func ValidID(s string) bool { return validID.MatchString(s) }

// ValidPair reports whether s is a valid normalized directional model pair.
func ValidPair(s string) bool { return validPair.MatchString(s) }

var aliasReplacer = strings.NewReplacer("_", "-", " ", "-")

// Normalize canonicalizes a model identifier or alias for lookup.
func Normalize(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	return strings.Trim(aliasReplacer.Replace(s), "-")
}

// NormalizePair canonicalizes a directional transition key "from->to".
func NormalizePair(from, to string) string {
	f := stripWrapper(from)
	t := stripWrapper(to)
	if f == "" || t == "" {
		return ""
	}
	return f + "->" + t
}

func stripWrapper(raw string) string {
	s := strings.TrimSpace(raw)
	if strings.HasSuffix(s, ")") {
		if i := strings.LastIndexByte(s, '('); i > 0 {
			inner := Normalize(s[i+1 : len(s)-1])
			base := Normalize(s[:i])
			if inner != "" && base != "" {
				s = base + "-" + inner
			}
		}
	}
	s = Normalize(s)
	if i := strings.LastIndexByte(s, '/'); i >= 0 {
		s = s[i+1:]
	}
	return strings.TrimPrefix(s, "model-")
}

// lookupOrder returns wildcard keys from most specific to least specific for s.
func lookupOrder(s State) []string {
	return []string{
		s.Key(),
		s.Direction + "/" + s.Category + "/" + s.ContextBin + "/" + s.CacheState + "/*",
		s.Direction + "/" + s.Category + "/*/" + s.CacheState + "/" + s.RemainingBin,
		s.Direction + "/" + s.Category + "/*/" + s.CacheState + "/*",
		s.Direction + "/" + s.Category + "/*/*/*",
		s.Direction + "/*/*/*/*",
	}
}

// allowedRuleKeys precomputes every valid exact or wildcard rule key.
func allowedRuleKeys() map[string]bool {
	m := make(map[string]bool, 160)
	for _, s := range Cases() {
		for _, k := range lookupOrder(s) {
			m[k] = true
		}
	}
	return m
}

// Rule resolves the most specific compiled ruling matching s.
func (t Taper) Rule(s State) Rule {
	for _, k := range lookupOrder(s) {
		if r, ok := t.Rules[k]; ok {
			return r
		}
	}
	return Rule{}
}

// CompactRules compresses a complete 96-entry exact rule map into canonical
// wildcard keys while preserving identical outputs for every State in Cases().
func CompactRules(exact map[string]Rule) map[string]Rule {
	out := make(map[string]Rule, len(exact))
	for _, dir := range Directions {
		if r, same := allSame(exact, func(s State) bool { return s.Direction == dir }); same {
			out[dir+"/*/*/*/*"] = r
			continue
		}
		for _, cat := range Categories {
			if r, same := allSame(exact, func(s State) bool { return s.Direction == dir && s.Category == cat }); same {
				out[dir+"/"+cat+"/*/*/*"] = r
				continue
			}
			for _, cache := range CacheStates {
				if r, same := allSame(exact, func(s State) bool {
					return s.Direction == dir && s.Category == cat && s.CacheState == cache
				}); same {
					out[dir+"/"+cat+"/*/"+cache+"/*"] = r
					continue
				}
				remSame := true
				for _, rem := range RemainingBins {
					if _, same := allSame(exact, func(s State) bool {
						return s.Direction == dir && s.Category == cat && s.CacheState == cache && s.RemainingBin == rem
					}); !same {
						remSame = false
						break
					}
				}
				if remSame {
					for _, rem := range RemainingBins {
						r, _ := allSame(exact, func(s State) bool {
							return s.Direction == dir && s.Category == cat && s.CacheState == cache && s.RemainingBin == rem
						})
						out[dir+"/"+cat+"/*/"+cache+"/"+rem] = r
					}
					continue
				}
				for _, ctx := range ContextBins {
					if r, same := allSame(exact, func(s State) bool {
						return s.Direction == dir && s.Category == cat && s.ContextBin == ctx && s.CacheState == cache
					}); same {
						out[dir+"/"+cat+"/"+ctx+"/"+cache+"/*"] = r
						continue
					}
					for _, rem := range RemainingBins {
						s := State{dir, cat, ctx, cache, rem}
						out[s.Key()] = exact[s.Key()]
					}
				}
			}
		}
	}
	return out
}

func allSame(exact map[string]Rule, pred func(State) bool) (Rule, bool) {
	var first Rule
	seen := false
	for _, s := range Cases() {
		if !pred(s) {
			continue
		}
		r, ok := exact[s.Key()]
		if !ok {
			return Rule{}, false
		}
		if !seen {
			first = r
			seen = true
			continue
		}
		if r != first {
			return Rule{}, false
		}
	}
	return first, seen
}

// ExpandRules materializes all 96 exact state keys from t.Rules.
func (t Taper) ExpandRules() map[string]Rule {
	out := make(map[string]Rule, len(Cases()))
	for _, s := range Cases() {
		out[s.Key()] = t.Rule(s)
	}
	return out
}

// Index validates every taper profile, digest, alias uniqueness, parameter
// bound, pair rule, and the upward-escalation safety invariant, returning a
// normalized alias -> primary ID lookup table.
func (b Bundle) Index() (map[string]string, error) {
	if b.Schema != Schema || len(b.Tapers) == 0 {
		return nil, fmt.Errorf("expected a nonempty %s collection", Schema)
	}
	validKeys := allowedRuleKeys()
	index := make(map[string]string)
	for id, t := range b.Tapers {
		if !ValidID(id) || t.Source == "" || t.Digest != Digest(t.Source) {
			return nil, fmt.Errorf("invalid taper name or source digest %q", id)
		}
		if err := t.Params.Validate(); err != nil {
			return nil, fmt.Errorf("%s: %w", id, err)
		}
		for _, name := range append(slices.Clone(t.Aliases), id) {
			key := Normalize(name)
			if key == "" {
				return nil, fmt.Errorf("empty alias for %s", id)
			}
			if prev, ok := index[key]; ok && prev != id {
				return nil, fmt.Errorf("%s and %s share alias %q", prev, id, name)
			}
			index[key] = id
		}
		for _, s := range Cases() {
			r := t.Rule(s)
			if !r.Valid() {
				return nil, fmt.Errorf("%s has invalid or missing rule for %s", id, s.Key())
			}
			// Safety invariant: upward escalations may never be denied by a taper profile.
			if s.Direction == "up" && r.Deny != "" {
				return nil, fmt.Errorf("%s denies upward escalation for %s", id, s.Key())
			}
		}
		for k, r := range t.Rules {
			if !validKeys[k] || !r.Valid() {
				return nil, fmt.Errorf("%s: invalid rule %q", id, k)
			}
		}
		if len(t.Pairs) > 256 {
			return nil, fmt.Errorf("%s: too many pair rules (%d)", id, len(t.Pairs))
		}
		for pair, pr := range t.Pairs {
			if !ValidPair(pair) || !pr.Valid() {
				return nil, fmt.Errorf("%s: invalid pair rule %q", id, pair)
			}
		}
	}
	return index, nil
}

// Advice is the evaluated result for one (model, State) query.
type Advice struct {
	Model   string `json:"model"`
	Digest  string `json:"sha256"`
	State   State  `json:"state"`
	Action  string `json:"action,omitempty"`
	Reason  string `json:"reason,omitempty"`
	Allowed bool   `json:"allowed"`
}

// Match resolves the first matching model identifier, stripping known provider
// and effort wrappers just like internal/modelguide/policy.Match.
func Match(index map[string]string, names ...string) string {
	for _, raw := range names {
		if id := matchName(index, raw); id != "" {
			return id
		}
		if base := withoutEffort(raw); base != "" {
			if id := matchName(index, base); id != "" {
				return id
			}
		}
	}
	return "default"
}

func matchName(index map[string]string, raw string) string {
	name := Normalize(raw)
	if id := index[name]; id != "" {
		return id
	}
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[i+1:]
	}
	return index[strings.TrimPrefix(name, "model-")]
}

func withoutEffort(raw string) string {
	raw = strings.TrimSpace(raw)
	i, end := strings.LastIndexAny(raw, ":@"), len(raw)
	if strings.HasSuffix(raw, ")") {
		i, end = strings.LastIndexByte(raw, '('), end-1
	}
	if i > 0 {
		effort := strings.TrimSpace(raw[i+1 : end])
		if effort != "" && !strings.ContainsAny(effort, " \t\r\n:@()/") {
			return raw[:i]
		}
		return ""
	}
	name := Normalize(raw)
	if i := strings.LastIndexByte(name, '-'); i > 0 {
		switch name[i+1:] {
		case "low", "medium", "high", "xhigh", "max", "minimal", "highest", "thinking":
			return name[:i]
		}
	}
	return ""
}

// RenderFari produces canonical, deterministic Fari 2 source code representing
// params, rules, and optional learned pair_kv rules. The output is valid input
// to faric and matches tapergen's schema verbatim so runtime auto-apply updates
// never need to invoke an external compiler yet stay strictly reproducible.
func RenderFari(headerComment string, params Params, rules map[string]Rule, pairs map[string]PairRule) (string, error) {
	if err := params.Validate(); err != nil {
		return "", err
	}
	var sb strings.Builder
	sb.WriteString("fari 2\n")
	if c := strings.TrimSpace(headerComment); c != "" {
		for _, line := range strings.Split(c, "\n") {
			line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "#"))
			if line != "" {
				sb.WriteString("# ")
				sb.WriteString(strings.ReplaceAll(line, "\x00", ""))
				sb.WriteByte('\n')
			}
		}
	}
	sb.WriteByte('\n')

	// Emit `decision taper` from most specific key (fewest wildcards) to least specific.
	sb.WriteString("decision taper\n")
	sb.WriteString("    input direction \"\"\n")
	sb.WriteString("    input category \"\"\n")
	sb.WriteString("    input ctx_bin \"\"\n")
	sb.WriteString("    input cache_state \"\"\n")
	sb.WriteString("    input remaining_bin \"\"\n\n")
	sb.WriteString("    match direction | category | ctx_bin | cache_state | remaining_bin\n")

	keys := make([]string, 0, len(rules))
	for k := range rules {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		wi := strings.Count(keys[i], "*")
		wj := strings.Count(keys[j], "*")
		if wi != wj {
			return wi < wj
		}
		return keys[i] < keys[j]
	})
	for _, k := range keys {
		r := rules[k]
		if !r.Valid() {
			return "", fmt.Errorf("invalid rule for %q", k)
		}
		parts := strings.Split(k, "/")
		if len(parts) != 5 {
			return "", fmt.Errorf("invalid rule key %q", k)
		}
		if parts[0] == "up" && r.Deny != "" {
			return "", fmt.Errorf("upward escalation cannot be denied (%q)", k)
		}
		pat := make([]string, 5)
		for i, p := range parts {
			if p == "*" {
				pat[i] = "_"
			} else {
				pat[i] = strconv.Quote(p)
			}
		}
		if r.Deny != "" {
			fmt.Fprintf(&sb, "        %s | %s | %s | %s | %s -> deny because %s\n",
				pat[0], pat[1], pat[2], pat[3], pat[4], strconv.Quote(r.Deny))
		} else {
			fmt.Fprintf(&sb, "        %s | %s | %s | %s | %s -> grant %s because %s\n",
				pat[0], pat[1], pat[2], pat[3], pat[4], strconv.Quote(r.Action), strconv.Quote(r.Reason))
		}
	}
	sb.WriteString("        _ | _ | _ | _ | _ -> grant \"keep\" because \"Fallback: keep current rung unless an explicit rule applies.\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n\n")

	// Emit `decision param`.
	sb.WriteString("decision param\n")
	sb.WriteString("    input key \"\"\n\n")
	sb.WriteString("    match key\n")
	for _, k := range ParamKeys {
		v, _ := params.Get(k)
		fmt.Fprintf(&sb, "        %-22s -> grant %s because %s\n",
			strconv.Quote(k), strconv.Quote(v), strconv.Quote(paramDescription(k)))
	}
	sb.WriteString("        _                      -> deny because \"unknown taper parameter\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n\n")

	// Emit `decision pair_kv`.
	sb.WriteString("decision pair_kv\n")
	sb.WriteString("    input pair \"\"\n\n")
	sb.WriteString("    match pair\n")
	pairKeys := make([]string, 0, len(pairs))
	for p := range pairs {
		pairKeys = append(pairKeys, p)
	}
	sort.Strings(pairKeys)
	for _, p := range pairKeys {
		pr := pairs[p]
		if !ValidPair(p) || !pr.Valid() {
			return "", fmt.Errorf("invalid pair rule %q", p)
		}
		fmt.Fprintf(&sb, "        %s -> grant %s because %s\n",
			strconv.Quote(p), strconv.Quote(string(pr.Status)), strconv.Quote(pr.Reason))
	}
	sb.WriteString("        _ -> grant \"unknown\" because \"No recorded warm KV-cache survival observation for this pair.\"\n")
	sb.WriteString("    end\n")
	sb.WriteString("end\n")
	return sb.String(), nil
}

func paramDescription(k string) string {
	switch k {
	case "min_conf_thinking":
		return "minimum confidence percent for same-checkpoint thinking step-down"
	case "min_conf_model":
		return "minimum confidence percent for cross-model tier step-down"
	case "min_conf_escalate":
		return "minimum confidence percent for upward escalation"
	case "cache_margin_pct":
		return "required savings multiplier percent over warm KV-cache bust cost"
	case "cache_ttl_sec":
		return "observed prompt KV-cache idle expiry cliff in seconds"
	case "max_switches_per_gen":
		return "maximum mid-task switches allowed per task generation"
	case "min_model_calls":
		return "minimum model calls before evaluating mid-task taper"
	case "min_steps":
		return "minimum steps before evaluating mid-task taper"
	case "switch_cooldown_sec":
		return "minimum seconds between consecutive mid-task switches"
	case "base_rank":
		return "shared checkpoint base pricing rank (1=lite, 2=flash, 3=pro, 4=frontier)"
	case "single_jump_on_bust":
		return "jump directly to lowest eligible rung when a warm step-down busts KV cache"
	case "allow_lite_tail":
		return "allow downward tapering into the lite tier on writable tasks"
	case "kv_cache_preserved":
		return "default warm KV-cache survival across transitions (preserve, bust, or unknown)"
	case "taper_model_mode":
		return "in-process Fari mid-task taper specialist mode (active, shadow, or off)"
	case "cost_model_mode":
		return "in-process Fari cost-tier specialist mode (active, shadow, or off)"
	case "start_model_mode":
		return "in-process Fari task-start router specialist mode (active, shadow, or off)"
	case "arbiter_mode":
		return "top-level in-process Fari cost and taper arbiter mode (active, shadow, or off)"
	case "budget_tight_pct":
		return "remaining swarm token budget percent below which cost conservation tightens"
	case "budget_critical_pct":
		return "remaining swarm token budget percent below which critical conservation activates"
	case "quota_tight_pct":
		return "remaining bucket quota percent below which quota conservation tightens"
	case "quota_critical_pct":
		return "remaining bucket quota percent below which critical quota conservation activates"
	default:
		return "taper parameter"
	}
}

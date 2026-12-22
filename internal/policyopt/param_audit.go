package policyopt

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

// ParamScope classifies whether a Fari 2 `decision param` key is consumed per
// model profile at live runtime, only on the global "default" profile, or not
// consumed at all by live routing.
type ParamScope string

const (
	ParamScopeGlobalDefaultOnly ParamScope = "global_default_only"
	ParamScopePerProfileLive    ParamScope = "per_profile_live"
	ParamScopeUnconsumed        ParamScope = "unconsumed"
)

// ParamAuditEntry documents the live consumer audit for one policy.ParamKeys entry.
type ParamAuditEntry struct {
	Key       string     `json:"key"`
	Scope     ParamScope `json:"scope"`
	Consumers []string   `json:"consumers,omitempty"`
	Rationale string     `json:"rationale,omitempty"`
}

var paramAuditEntries = []ParamAuditEntry{
	{
		Key:       "min_conf_thinking",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "min_conf_model",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "min_conf_escalate",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "cache_margin_pct",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/swarm/model_taper_cache_kv.go:evaluateSwitchCache", "internal/decisions/cogitamus.go:buildTaperV2Input"},
		Rationale: "Resolved per current model profile during KV break-even and TaperV2 feature binning.",
	},
	{
		Key:       "cache_ttl_sec",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/swarm/model_taper_cache_kv.go:evaluateSwitchCache"},
		Rationale: "Resolved per current model profile to determine KV-cache idle expiry cliff.",
	},
	{
		Key:       "max_switches_per_gen",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "min_model_calls",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "min_steps",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "switch_cooldown_sec",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "base_rank",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:buildTaperV2Input"},
		Rationale: "Resolved per current model profile as fallback pricing rank when explicit pricing rank is absent.",
	},
	{
		Key:       "single_jump_on_bust",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "allow_lite_tail",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/swarm/model_taper_policy.go:DefaultDynamicModelPolicy(ParamsFor(\"default\"))"},
		Rationale: "Seeded only from default profile into DynamicModelPolicy; non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "kv_cache_preserved",
		Scope:     ParamScopeUnconsumed,
		Consumers: nil,
		Rationale: "Never read via ParamsFor at runtime; warm KV survival uses PairKV rules and codevents.",
	},
	{
		Key:       "taper_model_mode",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/decisions/cogitamus.go:CogitamusTaperShadowOnly", "internal/decisions/cogitamus.go:UseResidentTaper"},
		Rationale: "Read only via ParamsFor(\"default\"); non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "cost_model_mode",
		Scope:     ParamScopeGlobalDefaultOnly,
		Consumers: []string{"internal/decisions/cogitamus_cost.go:CogitamusCostMode"},
		Rationale: "Read only via ParamsFor(\"default\"); non-default profile overrides are ignored at runtime.",
	},
	{
		Key:       "start_model_mode",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:TaperBackend.EvaluateStart"},
		Rationale: "Resolved per default/candidate model profile in EvaluateStart.",
	},
	{
		Key:       "arbiter_mode",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:CogitamusArbiterMode"},
		Rationale: "Resolved per model profile in start and mid-task arbitration.",
	},
	{
		Key:       "budget_tight_pct",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:EvaluateStart", "internal/decisions/cogitamus.go:buildTaperV2Input", "internal/decisions/cogitamus_cost.go:EvaluateCogitamusCost"},
		Rationale: "Resolved per model profile for start/taper budget binning (with default fallback in cost router).",
	},
	{
		Key:       "budget_critical_pct",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:EvaluateStart", "internal/decisions/cogitamus.go:buildTaperV2Input", "internal/decisions/cogitamus_cost.go:EvaluateCogitamusCost"},
		Rationale: "Resolved per model profile for start/taper critical budget binning (with default fallback in cost router).",
	},
	{
		Key:       "quota_tight_pct",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:EvaluateStart", "internal/decisions/cogitamus.go:buildTaperV2Input", "internal/decisions/cogitamus_cost.go:EvaluateCogitamusCost"},
		Rationale: "Resolved per model profile for start/taper quota pressure binning (with default fallback in cost router).",
	},
	{
		Key:       "quota_critical_pct",
		Scope:     ParamScopePerProfileLive,
		Consumers: []string{"internal/decisions/cogitamus.go:EvaluateStart", "internal/decisions/cogitamus.go:buildTaperV2Input", "internal/decisions/cogitamus_cost.go:EvaluateCogitamusCost"},
		Rationale: "Resolved per model profile for start/taper critical quota binning (with default fallback in cost router).",
	},
}

var paramAuditByKey = buildParamAuditIndex()

func buildParamAuditIndex() map[string]ParamAuditEntry {
	m := make(map[string]ParamAuditEntry, len(paramAuditEntries))
	for _, entry := range paramAuditEntries {
		m[entry.Key] = entry
	}
	return m
}

// ParamAuditCatalog returns a defensive copy of the 21-key consumer audit map
// in canonical policy.ParamKeys order.
func ParamAuditCatalog() []ParamAuditEntry {
	out := make([]ParamAuditEntry, len(paramAuditEntries))
	for i, e := range paramAuditEntries {
		e.Consumers = slices.Clone(e.Consumers)
		out[i] = e
	}
	return out
}

// LookupParamAudit returns the consumer audit entry for key, if registered.
func LookupParamAudit(key string) (ParamAuditEntry, bool) {
	e, ok := paramAuditByKey[strings.TrimSpace(key)]
	if !ok {
		return ParamAuditEntry{}, false
	}
	e.Consumers = slices.Clone(e.Consumers)
	return e, true
}

// ValidateParamAudit verifies that paramAuditEntries covers every key in
// policy.ParamKeys exactly once with a valid ParamScope.
func ValidateParamAudit() error {
	if len(paramAuditEntries) != len(policy.ParamKeys) {
		return fmt.Errorf("policyopt: param audit has %d entries, want %d", len(paramAuditEntries), len(policy.ParamKeys))
	}
	seen := make(map[string]bool, len(paramAuditEntries))
	for _, e := range paramAuditEntries {
		if e.Key == "" {
			return fmt.Errorf("policyopt: param audit entry missing key")
		}
		if seen[e.Key] {
			return fmt.Errorf("policyopt: duplicate param audit key %q", e.Key)
		}
		seen[e.Key] = true
		switch e.Scope {
		case ParamScopeGlobalDefaultOnly, ParamScopePerProfileLive, ParamScopeUnconsumed:
		default:
			return fmt.Errorf("policyopt: param %q has invalid scope %q", e.Key, e.Scope)
		}
		if !slices.Contains(policy.ParamKeys, e.Key) {
			return fmt.Errorf("policyopt: param audit contains unknown key %q", e.Key)
		}
	}
	for _, k := range policy.ParamKeys {
		if !seen[k] {
			return fmt.Errorf("policyopt: param audit missing policy.ParamKeys entry %q", k)
		}
	}
	return nil
}

// AllowsLiveProfileMutation reports whether live policy optimization may mutate
// key on profile. Protected "default" is never mutated automatically, and
// global_default_only / unconsumed knobs are blocked from non-default mutations.
func AllowsLiveProfileMutation(profile, key string) bool {
	return ValidateLiveParamMutation(profile, key) == nil
}

// ValidateLiveParamMutation enforces the 21-param consumer audit for live
// automated profile mutations.
func ValidateLiveParamMutation(profile, key string) error {
	p := strings.TrimSpace(profile)
	k := strings.TrimSpace(key)
	if p == "" || p == "default" {
		return fmt.Errorf("policyopt: cannot mutate protected or empty profile %q", profile)
	}
	entry, ok := paramAuditByKey[k]
	if !ok {
		return fmt.Errorf("policyopt: unknown param key %q", key)
	}
	if entry.Scope != ParamScopePerProfileLive {
		return fmt.Errorf("policyopt: refusing non-default live mutation of %s param %q on %s", entry.Scope, k, p)
	}
	return nil
}

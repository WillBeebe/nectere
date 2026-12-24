// Package modelprofile provides the declarative model catalog, tier routing,
// escalation ladder, congestion picker path, and overlay extension profile seam
// for Nectere. It is a pure value/loader package with zero dependency on
// internal/swarm.
package modelprofile

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile/internal/profw5"
)

func isASCIIBytes(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func canF5Str(s string, maxBytes int) bool {
	return len(s) <= maxBytes && utf8.ValidString(s)
}

func canF5ASCIIStr(s string, maxBytes int) bool {
	return len(s) <= maxBytes && isASCIIBytes(s)
}

func allF5Strs(xs []string, maxBytes int) bool {
	for _, s := range xs {
		if !canF5Str(s, maxBytes) {
			return false
		}
	}
	return true
}

func allF5ASCIIStrs(xs []string, maxBytes int) bool {
	for _, s := range xs {
		if !canF5ASCIIStr(s, maxBytes) {
			return false
		}
	}
	return true
}

const (
	// EnvModelProfileFile overrides the active Profile by loading a JSON file at
	// the specified path on first Active() access.
	EnvModelProfileFile = "NECTERE_MODEL_PROFILE_FILE"

	// EnvCongestionPickerPath overrides congestion picker paths (single path or "ro:rw").
	EnvCongestionPickerPath = "NECTERE_CONGESTION_PICKER_PATH"

	// EnvCongestionROPath overrides the read-only congestion picker path.
	EnvCongestionROPath = "NECTERE_CONGESTION_RO_PATH"

	// EnvCongestionRWPath overrides the read-write fallback congestion picker path.
	EnvCongestionRWPath = "NECTERE_CONGESTION_RW_PATH"

	// EnvCongestionAsyncSWR overrides asynchronous stale-while-revalidate caching ("true"/"false").
	EnvCongestionAsyncSWR = "NECTERE_CONGESTION_ASYNC_SWR"
)

//go:embed profiles/public_default.json
var publicDefaultJSON []byte

// ModelSpec declaratively describes a single model entry, its aliases, cost
// rank, quota bucket mapping, and cascade substitute chains.
type ModelSpec struct {
	Code            string   `json:"code"`
	Alias           string   `json:"alias"`
	Aliases         []string `json:"aliases,omitempty"`
	Label           string   `json:"label"`
	Family          string   `json:"family"`
	Checkpoint      string   `json:"checkpoint,omitempty"`
	Icon            string   `json:"icon,omitempty"`
	Rank            int      `json:"rank"`
	BucketID        string   `json:"bucket_id,omitempty"`
	OpA             []string `json:"op_a,omitempty"`
	OpB             []string `json:"op_b,omitempty"`
	OpC             []string `json:"op_c,omitempty"`
	OpD             []string `json:"op_d,omitempty"`
	OutageFallbacks []string `json:"outage_fallbacks,omitempty"`
	WTUWeight       float64  `json:"wtu_weight,omitempty"`
	Deprecated      bool     `json:"deprecated,omitempty"`
	EligibleRoles   []string `json:"eligible_roles,omitempty"`
}

// AllowsRole reports whether m allows assignment to role (empty EligibleRoles allows all roles).
func (m ModelSpec) AllowsRole(role string) bool {
	if len(m.EligibleRoles) <= 64 && canF5ASCIIStr(role, 256) && allF5ASCIIStrs(m.EligibleRoles, 256) {
		ok, err := profw5.TryAllowsRole(m.EligibleRoles, role)
		if err == nil {
			return ok
		}
	}
	if len(m.EligibleRoles) == 0 {
		return true
	}
	want := strings.ToLower(strings.TrimSpace(role))
	if want == "" {
		return true
	}
	for _, r := range m.EligibleRoles {
		if strings.EqualFold(strings.TrimSpace(r), want) {
			return true
		}
	}
	return false
}

// BucketSpec declaratively describes static quota bucket metadata hints.
// Role / Roles tag orthogonal routing properties (canonical tags: "lite",
// "flash_trust", "next", "secondary", "wtu_offload", "3p_reserve").
type BucketSpec struct {
	BucketID string   `json:"bucket_id"`
	Family   string   `json:"family,omitempty"`
	Families []string `json:"families,omitempty"`
	Unit     string   `json:"unit,omitempty"`
	Window   string   `json:"window,omitempty"`
	Capacity float64  `json:"capacity,omitempty"`
	Role     string   `json:"role,omitempty"`
	Roles    []string `json:"roles,omitempty"`
}

// AllFamilies returns all distinct lowercase families covered by b.
func (b BucketSpec) AllFamilies() []string {
	if len(b.Families) <= 64 && canF5ASCIIStr(b.Family, 256) && allF5ASCIIStrs(b.Families, 256) {
		res, err := profw5.TryBucketAllFamilies(b.Family, b.Families)
		if err == nil && res.Ok {
			if len(res.Items) == 0 {
				return nil
			}
			return res.Items
		}
	}
	var out []string
	add := func(raw string) {
		f := strings.ToLower(strings.TrimSpace(raw))
		if f != "" && !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	add(b.Family)
	for _, f := range b.Families {
		add(f)
	}
	return out
}

// HasFamily reports whether b declares coverage for fam (case-insensitive).
func (b BucketSpec) HasFamily(fam string) bool {
	if len(b.Families) <= 64 && canF5ASCIIStr(b.Family, 256) && canF5ASCIIStr(fam, 256) && allF5ASCIIStrs(b.Families, 256) {
		ok, err := profw5.TryBucketHasFamily(b.Family, b.Families, fam)
		if err == nil {
			return ok
		}
	}
	want := strings.ToLower(strings.TrimSpace(fam))
	if want == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(b.Family), want) {
		return true
	}
	for _, f := range b.Families {
		if strings.EqualFold(strings.TrimSpace(f), want) {
			return true
		}
	}
	return false
}

// HasRole reports whether b declares the given role tag (case-insensitive) via
// Roles or Role (comma-separated values in Role are also supported).
func (b BucketSpec) HasRole(role string) bool {
	if len(b.Roles) <= 64 && canF5ASCIIStr(b.Role, 512) && canF5ASCIIStr(role, 256) && allF5ASCIIStrs(b.Roles, 256) {
		ok, err := profw5.TryBucketHasRole(b.Role, b.Roles, role)
		if err == nil {
			return ok
		}
	}
	want := strings.ToLower(strings.TrimSpace(role))
	if want == "" {
		return false
	}
	for _, r := range b.Roles {
		if strings.EqualFold(strings.TrimSpace(r), want) {
			return true
		}
	}
	for _, part := range strings.Split(b.Role, ",") {
		if strings.EqualFold(strings.TrimSpace(part), want) {
			return true
		}
	}
	return false
}

// CascadeProfileSpec declaratively describes a named cascade failover profile
// (for example "standard", "complex-wide", "complex-deep", "critical", or
// "google-verifier"). Prefixing a code/alias with "!" marks it overflow-only.
type CascadeProfileSpec struct {
	DefaultPrimary string   `json:"default_primary,omitempty"`
	OpA            []string `json:"op_a,omitempty"`
	OpC            []string `json:"op_c,omitempty"`
	IsAnthropic    bool     `json:"is_anthropic,omitempty"`
	Is3P           bool     `json:"is_3p,omitempty"`
	ScoreEligible  bool     `json:"score_eligible,omitempty"`
}

// Uses3P reports whether this cascade profile targets 3P (Anthropic or OpenAI) quota.
func (c CascadeProfileSpec) Uses3P() bool {
	ok, err := profw5.TryCascadeUses3p(c.IsAnthropic, c.Is3P)
	if err == nil {
		return ok
	}
	return c.IsAnthropic || c.Is3P
}

// Profile is the declarative configuration schema for model catalogs, tier
// defaults, escalation ladders, congestion picker endpoints, host aliases, and
// overlay plugin generation metadata.
type Profile struct {
	Name                    string                        `json:"name"`
	HostBrand               string                        `json:"host_brand,omitempty"`
	HostAliases             map[string]string             `json:"host_aliases,omitempty"`
	HostDataDirs            map[string]string             `json:"host_data_dirs,omitempty"`
	CongestionROPath        string                        `json:"congestion_ro_path,omitempty"`
	CongestionRWPath        string                        `json:"congestion_rw_path,omitempty"`
	CongestionAsyncSWR      bool                          `json:"congestion_async_swr,omitempty"`
	DefaultEscalationLadder []string                      `json:"default_escalation_ladder,omitempty"`
	TierDefaults            map[string]string             `json:"tier_defaults,omitempty"`
	Models                  []ModelSpec                   `json:"models,omitempty"`
	Buckets                 []BucketSpec                  `json:"buckets,omitempty"`
	CascadeProfiles         map[string]CascadeProfileSpec `json:"cascade_profiles,omitempty"`
	LiteMatchers            []string                      `json:"lite_matchers,omitempty"`
	NextGenLiteMatchers     []string                      `json:"next_gen_lite_matchers,omitempty"`
	PromptMixins            []string                      `json:"prompt_mixins,omitempty"`
	ExtraBuiltinTools       []string                      `json:"extra_builtin_tools,omitempty"`
	MCPServerName           string                        `json:"mcp_server_name,omitempty"`
	MCPSchemaDir            string                        `json:"mcp_schema_dir,omitempty"`
	DecisionsDefaultMode    string                        `json:"decisions_default_mode,omitempty"`
	DecisionsQuotaBucket    string                        `json:"decisions_quota_bucket,omitempty"`
	DecisionsStubbyTarget   string                        `json:"decisions_stubby_target,omitempty"`
	DecisionsLocalProxyURL  string                        `json:"decisions_local_proxy_url,omitempty"`
	AgentModelOverrides     map[string]string             `json:"agent_model_overrides,omitempty"`
	IconAliases             map[string]string             `json:"icon_aliases,omitempty"`
}

type profileSource int

const (
	sourcePublicDefault profileSource = iota
	sourceRegisteredDefault
	sourceEnvFile
)

var (
	publicDefault Profile

	activeOnce        sync.Once
	activeMu          sync.RWMutex
	registeredDefault *Profile
	activeProfile     Profile
	activeSource      profileSource
	activeInitialized bool
	activeLoadErr     error
	hasTestOverride   bool
	testOverride      Profile
)

func init() {
	p, err := Parse(publicDefaultJSON)
	if err != nil {
		panic(fmt.Sprintf("modelprofile: invalid embedded public_default.json: %v", err))
	}
	publicDefault = p
}

// PublicDefault returns a deep copy of the clean embedded public default profile.
func PublicDefault() Profile {
	return publicDefault.Clone()
}

// Parse decodes, normalizes, and validates a JSON Profile document.
func Parse(rawJSON []byte) (Profile, error) {
	trimmed := bytes.TrimSpace(rawJSON)
	if len(trimmed) == 0 {
		return Profile{}, errors.New("modelprofile: empty profile JSON")
	}
	if trimmed[0] != '{' {
		return Profile{}, errors.New("modelprofile: profile JSON must be an object")
	}
	var p Profile
	if err := json.Unmarshal(trimmed, &p); err != nil {
		return Profile{}, fmt.Errorf("modelprofile: decode profile JSON: %w", err)
	}
	p = normalizeProfile(p)
	if err := p.Validate(); err != nil {
		return Profile{}, err
	}
	return p, nil
}

// LoadFile reads, parses, and validates a JSON Profile from disk.
func LoadFile(path string) (Profile, error) {
	clean := strings.TrimSpace(path)
	if clean == "" {
		return Profile{}, errors.New("modelprofile: empty profile path")
	}
	raw, err := os.ReadFile(clean)
	if err != nil {
		return Profile{}, fmt.Errorf("modelprofile: read %q: %w", clean, err)
	}
	p, err := Parse(raw)
	if err != nil {
		return Profile{}, fmt.Errorf("modelprofile: parse %q: %w", clean, err)
	}
	return p, nil
}

// RegisterDefault registers an embedded or programmatic default Profile (for
// example from a private overlay init() hook). It takes precedence over the
// embedded public default, while still yielding to NECTERE_MODEL_PROFILE_FILE
// and SetActiveForTest overrides.
func RegisterDefault(rawJSON []byte) error {
	p, err := Parse(rawJSON)
	if err != nil {
		return err
	}
	activeMu.Lock()
	cloned := p.Clone()
	registeredDefault = &cloned
	if activeInitialized && activeSource != sourceEnvFile {
		activeProfile = p.Clone()
		activeSource = sourceRegisteredDefault
	}
	activeMu.Unlock()
	return nil
}

func initActive() {
	envPath := strings.TrimSpace(os.Getenv(EnvModelProfileFile))
	var loaded Profile
	var loadErr error
	var loadedOK bool
	if envPath != "" {
		loaded, loadErr = LoadFile(envPath)
		loadedOK = loadErr == nil
	}

	activeMu.Lock()
	defer activeMu.Unlock()
	activeLoadErr = loadErr
	switch {
	case loadedOK:
		activeProfile = loaded.Clone()
		activeSource = sourceEnvFile
	case registeredDefault != nil:
		activeProfile = registeredDefault.Clone()
		activeSource = sourceRegisteredDefault
	default:
		activeProfile = publicDefault.Clone()
		activeSource = sourcePublicDefault
	}
	activeInitialized = true
}

// Active returns a deep copy of the active Profile. On first access it runs a
// sync.Once initialization with precedence:
//  1. SetActiveForTest override (when active)
//  2. NECTERE_MODEL_PROFILE_FILE JSON path
//  3. RegisterDefault profile
//  4. Embedded profiles/public_default.json
func Active() Profile {
	activeMu.RLock()
	if hasTestOverride {
		p := testOverride.Clone()
		activeMu.RUnlock()
		return p
	}
	activeMu.RUnlock()

	activeOnce.Do(initActive)

	activeMu.RLock()
	defer activeMu.RUnlock()
	if hasTestOverride {
		return testOverride.Clone()
	}
	return activeProfile.Clone()
}

// ActiveLoadError returns any error encountered while auto-loading
// NECTERE_MODEL_PROFILE_FILE during Active() initialization.
func ActiveLoadError() error {
	activeOnce.Do(initActive)
	activeMu.RLock()
	defer activeMu.RUnlock()
	return activeLoadErr
}

// SetActiveForTest temporarily overrides Active() for the duration of a test
// and returns an idempotent restore function.
func SetActiveForTest(p Profile) (restore func()) {
	norm := normalizeProfile(p)
	activeMu.Lock()
	prevHas := hasTestOverride
	prevVal := testOverride.Clone()
	hasTestOverride = true
	testOverride = norm
	activeMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			activeMu.Lock()
			hasTestOverride = prevHas
			testOverride = prevVal
			activeMu.Unlock()
		})
	}
}

// resetStateForTest resets package-level initialization state for white-box
// tests in package modelprofile.
func resetStateForTest() {
	activeMu.Lock()
	defer activeMu.Unlock()
	activeOnce = sync.Once{}
	registeredDefault = nil
	activeProfile = Profile{}
	activeSource = sourcePublicDefault
	activeInitialized = false
	activeLoadErr = nil
	hasTestOverride = false
	testOverride = Profile{}
}

func buildValidateProfileF5(p Profile) (profw5.ValidateProfileIn, bool) {
	if !canF5Str(p.Name, 512) || len(p.Models) > 128 || len(p.Buckets) > 128 {
		return profw5.ValidateProfileIn{}, false
	}
	models := make([]profw5.ValidateModelIn, len(p.Models))
	for i, m := range p.Models {
		if !canF5Str(m.Alias, 256) || !canF5Str(m.Code, 256) {
			return profw5.ValidateProfileIn{}, false
		}
		models[i] = profw5.ValidateModelIn{
			Alias:     m.Alias,
			Code:      m.Code,
			Rank:      int64(m.Rank),
			WtuWeight: m.WTUWeight,
		}
	}
	buckets := make([]profw5.ValidateBucketIn, len(p.Buckets))
	for i, b := range p.Buckets {
		if !canF5Str(b.BucketID, 256) {
			return profw5.ValidateProfileIn{}, false
		}
		buckets[i] = profw5.ValidateBucketIn{
			BucketId: b.BucketID,
			Capacity: b.Capacity,
		}
	}
	return profw5.ValidateProfileIn{
		Name:    p.Name,
		Models:  models,
		Buckets: buckets,
	}, true
}

// Validate checks structural invariants on p.
func (p Profile) Validate() error {
	if in, canF5 := buildValidateProfileF5(p); canF5 {
		res, err := profw5.TryValidateProfile(in)
		if err == nil {
			if res.Ok {
				return nil
			}
			switch res.ErrCode {
			case 1:
				return errors.New("modelprofile: profile name is required")
			case 2:
				return fmt.Errorf("modelprofile: models[%d] must specify alias or code", res.BadIndex)
			case 3:
				m := p.Models[res.BadIndex]
				return fmt.Errorf("modelprofile: model %q has rank %d outside [0..4]", firstNonEmpty(m.Alias, m.Code), m.Rank)
			case 4:
				m := p.Models[res.BadIndex]
				return fmt.Errorf("modelprofile: model %q has negative wtu_weight %v", firstNonEmpty(m.Alias, m.Code), m.WTUWeight)
			case 5:
				return fmt.Errorf("modelprofile: buckets[%d] must specify bucket_id", res.BadIndex)
			case 6:
				b := p.Buckets[res.BadIndex]
				return fmt.Errorf("modelprofile: bucket %q has negative capacity %v", b.BucketID, b.Capacity)
			}
		}
	}
	if strings.TrimSpace(p.Name) == "" {
		return errors.New("modelprofile: profile name is required")
	}
	for i, m := range p.Models {
		if strings.TrimSpace(m.Alias) == "" && strings.TrimSpace(m.Code) == "" {
			return fmt.Errorf("modelprofile: models[%d] must specify alias or code", i)
		}
		if m.Rank < 0 || m.Rank > 4 {
			return fmt.Errorf("modelprofile: model %q has rank %d outside [0..4]", firstNonEmpty(m.Alias, m.Code), m.Rank)
		}
		if m.WTUWeight < 0 {
			return fmt.Errorf("modelprofile: model %q has negative wtu_weight %v", firstNonEmpty(m.Alias, m.Code), m.WTUWeight)
		}
	}
	for i, b := range p.Buckets {
		if strings.TrimSpace(b.BucketID) == "" {
			return fmt.Errorf("modelprofile: buckets[%d] must specify bucket_id", i)
		}
		if b.Capacity < 0 {
			return fmt.Errorf("modelprofile: bucket %q has negative capacity %v", b.BucketID, b.Capacity)
		}
	}
	return nil
}

// Clone returns a deep copy of p so mutations cannot affect cached state.
func (p Profile) Clone() Profile {
	out := p
	out.HostAliases = cloneStringMap(p.HostAliases)
	out.HostDataDirs = cloneStringMap(p.HostDataDirs)
	out.DefaultEscalationLadder = slices.Clone(p.DefaultEscalationLadder)
	out.TierDefaults = cloneStringMap(p.TierDefaults)
	out.LiteMatchers = slices.Clone(p.LiteMatchers)
	out.NextGenLiteMatchers = slices.Clone(p.NextGenLiteMatchers)
	out.PromptMixins = slices.Clone(p.PromptMixins)
	out.ExtraBuiltinTools = slices.Clone(p.ExtraBuiltinTools)
	out.AgentModelOverrides = cloneStringMap(p.AgentModelOverrides)
	out.IconAliases = cloneStringMap(p.IconAliases)

	if len(p.Models) > 0 {
		out.Models = make([]ModelSpec, len(p.Models))
		for i, m := range p.Models {
			m.Aliases = slices.Clone(m.Aliases)
			m.OpA = slices.Clone(m.OpA)
			m.OpB = slices.Clone(m.OpB)
			m.OpC = slices.Clone(m.OpC)
			m.OpD = slices.Clone(m.OpD)
			m.OutageFallbacks = slices.Clone(m.OutageFallbacks)
			m.EligibleRoles = slices.Clone(m.EligibleRoles)
			out.Models[i] = m
		}
	} else {
		out.Models = nil
	}

	if len(p.Buckets) > 0 {
		out.Buckets = make([]BucketSpec, len(p.Buckets))
		for i, b := range p.Buckets {
			b.Families = slices.Clone(b.Families)
			b.Roles = slices.Clone(b.Roles)
			out.Buckets[i] = b
		}
	} else {
		out.Buckets = nil
	}

	if len(p.CascadeProfiles) > 0 {
		out.CascadeProfiles = make(map[string]CascadeProfileSpec, len(p.CascadeProfiles))
		for k, v := range p.CascadeProfiles {
			v.OpA = slices.Clone(v.OpA)
			v.OpC = slices.Clone(v.OpC)
			out.CascadeProfiles[k] = v
		}
	} else {
		out.CascadeProfiles = nil
	}
	return out
}

func buildF5MapPairs(src map[string]string, maxEntries int, asciiKeys, asciiVals bool) ([]profw5.StrPairIn, bool) {
	if len(src) > maxEntries {
		return nil, false
	}
	pairs := make([]profw5.StrPairIn, 0, len(src))
	keys := make([]string, 0, len(src))
	for k := range src {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		v := src[k]
		if !canF5Str(k, 512) || !canF5Str(v, 512) {
			return nil, false
		}
		if asciiKeys && !isASCIIBytes(k) {
			return nil, false
		}
		if asciiVals && !isASCIIBytes(v) {
			return nil, false
		}
		pairs = append(pairs, profw5.StrPairIn{Key: k, Val: v})
	}
	return pairs, true
}

func buildF5FindModels(models []ModelSpec) ([]profw5.FindModelIn, bool) {
	if len(models) > 128 {
		return nil, false
	}
	out := make([]profw5.FindModelIn, len(models))
	for i, m := range models {
		if !canF5ASCIIStr(m.Alias, 256) || !canF5ASCIIStr(m.Code, 256) || !canF5ASCIIStr(m.Label, 256) || len(m.Aliases) > 64 || !allF5ASCIIStrs(m.Aliases, 256) {
			return nil, false
		}
		out[i] = profw5.FindModelIn{
			Alias:   m.Alias,
			Code:    m.Code,
			Label:   m.Label,
			Aliases: m.Aliases,
		}
	}
	return out, true
}

// ModelForTier returns the configured default model alias for a canonical tier
// ("trivial", "standard", "complex", "critical"), or "" if unconfigured.
func (p Profile) ModelForTier(tier string) string {
	if canF5ASCIIStr(tier, 256) {
		if pairs, ok := buildF5MapPairs(p.TierDefaults, 64, true, false); ok {
			out, err := profw5.TryModelForTier(pairs, tier)
			if err == nil && out.Ok {
				if out.Found {
					return out.Val
				}
				return ""
			}
		}
	}
	key := strings.ToLower(strings.TrimSpace(tier))
	if key == "" || len(p.TierDefaults) == 0 {
		return ""
	}
	if v, ok := p.TierDefaults[key]; ok {
		return strings.TrimSpace(v)
	}
	for k, v := range p.TierDefaults {
		if strings.EqualFold(strings.TrimSpace(k), key) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// FindModel looks up a ModelSpec by alias, code, label, or secondary alias
// (case-insensitive).
func (p Profile) FindModel(query string) (ModelSpec, bool) {
	if canF5ASCIIStr(query, 256) {
		if fModels, ok := buildF5FindModels(p.Models); ok {
			idx, err := profw5.TryFindModelIndex(fModels, query)
			if err == nil {
				if idx >= 0 && int(idx) < len(p.Models) {
					return cloneModelSpec(p.Models[idx]), true
				}
				return ModelSpec{}, false
			}
		}
	}
	q := strings.TrimSpace(query)
	if q == "" {
		return ModelSpec{}, false
	}
	for _, m := range p.Models {
		if strings.EqualFold(m.Alias, q) || strings.EqualFold(m.Code, q) || strings.EqualFold(m.Label, q) {
			return cloneModelSpec(m), true
		}
		for _, alias := range m.Aliases {
			if strings.EqualFold(alias, q) {
				return cloneModelSpec(m), true
			}
		}
	}
	return ModelSpec{}, false
}

// ResolveModelRef parses a cascade/op entry (either a model Code or Alias,
// optionally prefixed with "!" for overflow-only) and resolves it via FindModel.
func (p Profile) ResolveModelRef(ref string) (spec ModelSpec, overflowOnly bool, ok bool) {
	if canF5ASCIIStr(ref, 256) {
		if fModels, canF5 := buildF5FindModels(p.Models); canF5 {
			res, err := profw5.TryResolveModelRef(fModels, ref)
			if err == nil && res.Ok {
				if res.FoundIndex >= 0 && int(res.FoundIndex) < len(p.Models) {
					return cloneModelSpec(p.Models[res.FoundIndex]), res.OverflowOnly, true
				}
				return ModelSpec{}, res.OverflowOnly, false
			}
		}
	}
	trimmed := strings.TrimSpace(ref)
	if trimmed == "" {
		return ModelSpec{}, false, false
	}
	if rest, cut := strings.CutPrefix(trimmed, "!"); cut {
		overflowOnly = true
		trimmed = strings.TrimSpace(rest)
	}
	spec, ok = p.FindModel(trimmed)
	return spec, overflowOnly, ok
}

// BucketForID looks up a static BucketSpec by bucket ID (case-insensitive).
func (p Profile) BucketForID(bucketID string) (BucketSpec, bool) {
	if len(p.Buckets) <= 128 && canF5ASCIIStr(bucketID, 256) {
		bids := make([]string, len(p.Buckets))
		canF5 := true
		for i, b := range p.Buckets {
			if !canF5ASCIIStr(b.BucketID, 256) {
				canF5 = false
				break
			}
			bids[i] = b.BucketID
		}
		if canF5 {
			idx, err := profw5.TryBucketForIdIndex(bids, bucketID)
			if err == nil {
				if idx >= 0 && int(idx) < len(p.Buckets) {
					return p.Buckets[idx], true
				}
				return BucketSpec{}, false
			}
		}
	}
	q := strings.TrimSpace(bucketID)
	if q == "" {
		return BucketSpec{}, false
	}
	for _, b := range p.Buckets {
		if strings.EqualFold(b.BucketID, q) {
			return b, true
		}
	}
	return BucketSpec{}, false
}

// EscalationLadder returns a copy of the profile's default escalation ladder,
// falling back to PublicDefault's ladder if unset.
func (p Profile) EscalationLadder() []string {
	if len(p.DefaultEscalationLadder) > 0 {
		return slices.Clone(p.DefaultEscalationLadder)
	}
	return slices.Clone(publicDefault.DefaultEscalationLadder)
}

// CongestionPaths returns the trimmed RO path, RW path, and async SWR flag.
func (p Profile) CongestionPaths() (roPath, rwPath string, asyncSWR bool) {
	if canF5Str(p.CongestionROPath, 512) && canF5Str(p.CongestionRWPath, 512) {
		out, err := profw5.TryCongestionPaths(p.CongestionROPath, p.CongestionRWPath, p.CongestionAsyncSWR)
		if err == nil {
			return out.RoPath, out.RwPath, out.AsyncSwr
		}
	}
	return strings.TrimSpace(p.CongestionROPath), strings.TrimSpace(p.CongestionRWPath), p.CongestionAsyncSWR
}

// ResolveHostAlias resolves a host alias to its canonical host name
// (case-insensitive).
func (p Profile) ResolveHostAlias(alias string) (string, bool) {
	if canF5ASCIIStr(alias, 256) {
		if pairs, ok := buildF5MapPairs(p.HostAliases, 64, true, false); ok {
			out, err := profw5.TryResolveHostAlias(pairs, alias)
			if err == nil && out.Ok {
				if out.Found {
					return out.Val, true
				}
				return "", false
			}
		}
	}
	q := strings.ToLower(strings.TrimSpace(alias))
	if q == "" || len(p.HostAliases) == 0 {
		return "", false
	}
	if v, ok := p.HostAliases[q]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), true
	}
	for k, v := range p.HostAliases {
		if strings.EqualFold(strings.TrimSpace(k), q) && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v), true
		}
	}
	return "", false
}

func normalizeProfile(p Profile) Profile {
	out := p.Clone()
	if canF5Str(out.Name, 512) &&
		canF5Str(out.HostBrand, 512) &&
		canF5Str(out.CongestionROPath, 512) &&
		canF5Str(out.CongestionRWPath, 512) &&
		canF5Str(out.MCPServerName, 512) &&
		canF5Str(out.MCPSchemaDir, 512) &&
		canF5Str(out.DecisionsDefaultMode, 512) &&
		canF5Str(out.DecisionsQuotaBucket, 512) &&
		canF5Str(out.DecisionsStubbyTarget, 512) &&
		canF5Str(out.DecisionsLocalProxyURL, 512) {
		meta, err := profw5.TryNormalizeProfileMeta(profw5.NormalizeProfileMetaIn{
			Name:                   out.Name,
			HostBrand:              out.HostBrand,
			CongestionRoPath:       out.CongestionROPath,
			CongestionRwPath:       out.CongestionRWPath,
			McpServerName:          out.MCPServerName,
			McpSchemaDir:           out.MCPSchemaDir,
			DecisionsDefaultMode:   out.DecisionsDefaultMode,
			DecisionsQuotaBucket:   out.DecisionsQuotaBucket,
			DecisionsStubbyTarget:  out.DecisionsStubbyTarget,
			DecisionsLocalProxyUrl: out.DecisionsLocalProxyURL,
		})
		if err == nil {
			out.Name = meta.Name
			out.HostBrand = meta.HostBrand
			out.CongestionROPath = meta.CongestionRoPath
			out.CongestionRWPath = meta.CongestionRwPath
			out.MCPServerName = meta.McpServerName
			out.MCPSchemaDir = meta.McpSchemaDir
			out.DecisionsDefaultMode = meta.DecisionsDefaultMode
			out.DecisionsQuotaBucket = meta.DecisionsQuotaBucket
			out.DecisionsStubbyTarget = meta.DecisionsStubbyTarget
			out.DecisionsLocalProxyURL = meta.DecisionsLocalProxyUrl
		} else {
			out = normalizeProfileMetaFallback(out)
		}
	} else {
		out = normalizeProfileMetaFallback(out)
	}
	out.HostAliases = trimStringMap(out.HostAliases)
	out.HostDataDirs = trimStringMap(out.HostDataDirs)
	out.TierDefaults = trimStringMap(out.TierDefaults)
	out.AgentModelOverrides = trimStringMap(out.AgentModelOverrides)
	out.IconAliases = normalizeLowerStringMap(out.IconAliases)
	out.DefaultEscalationLadder = trimStringSlice(out.DefaultEscalationLadder)
	out.LiteMatchers = trimStringSlice(out.LiteMatchers)
	out.NextGenLiteMatchers = trimStringSlice(out.NextGenLiteMatchers)
	out.PromptMixins = trimStringSlice(out.PromptMixins)
	out.ExtraBuiltinTools = trimStringSlice(out.ExtraBuiltinTools)

	for i := range out.Models {
		m := &out.Models[i]
		if canF5Str(m.Code, 256) && canF5Str(m.Alias, 256) && canF5Str(m.Label, 256) &&
			canF5Str(m.Family, 256) && canF5Str(m.Checkpoint, 256) && canF5ASCIIStr(m.Icon, 256) &&
			canF5Str(m.BucketID, 256) {
			ns, err := profw5.TryNormalizeModelScalars(profw5.NormalizeModelScalarsIn{
				Code:       m.Code,
				Alias:      m.Alias,
				Label:      m.Label,
				Family:     m.Family,
				Checkpoint: m.Checkpoint,
				Icon:       m.Icon,
				BucketId:   m.BucketID,
			})
			if err == nil && ns.Ok {
				m.Code = ns.Code
				m.Alias = ns.Alias
				m.Label = ns.Label
				m.Family = ns.Family
				m.Checkpoint = ns.Checkpoint
				m.Icon = ns.Icon
				m.BucketID = ns.BucketId
			} else {
				normalizeModelScalarsFallback(m)
			}
		} else {
			normalizeModelScalarsFallback(m)
		}
		m.Aliases = trimStringSlice(m.Aliases)
		m.OpA = trimStringSlice(m.OpA)
		m.OpB = trimStringSlice(m.OpB)
		m.OpC = trimStringSlice(m.OpC)
		m.OpD = trimStringSlice(m.OpD)
		m.OutageFallbacks = trimStringSlice(m.OutageFallbacks)
		m.EligibleRoles = trimStringSlice(m.EligibleRoles)
	}
	for i := range out.Buckets {
		b := &out.Buckets[i]
		if canF5Str(b.BucketID, 256) && canF5Str(b.Family, 256) && canF5Str(b.Unit, 256) &&
			canF5Str(b.Window, 256) && canF5Str(b.Role, 512) {
			nb, err := profw5.TryNormalizeBucketScalars(profw5.NormalizeBucketScalarsIn{
				BucketId: b.BucketID,
				Family:   b.Family,
				Unit:     b.Unit,
				Window:   b.Window,
				Role:     b.Role,
			})
			if err == nil {
				b.BucketID = nb.BucketId
				b.Family = nb.Family
				b.Unit = nb.Unit
				b.Window = nb.Window
				b.Role = nb.Role
			} else {
				normalizeBucketScalarsFallback(b)
			}
		} else {
			normalizeBucketScalarsFallback(b)
		}
		b.Families = trimStringSlice(b.Families)
		b.Roles = trimStringSlice(b.Roles)
	}
	if len(out.CascadeProfiles) > 0 {
		clean := make(map[string]CascadeProfileSpec, len(out.CascadeProfiles))
		for k, v := range out.CascadeProfiles {
			ck := strings.TrimSpace(k)
			if ck == "" {
				continue
			}
			v.DefaultPrimary = strings.TrimSpace(v.DefaultPrimary)
			v.OpA = trimStringSlice(v.OpA)
			v.OpC = trimStringSlice(v.OpC)
			clean[ck] = v
		}
		out.CascadeProfiles = clean
	}
	return out
}

func normalizeProfileMetaFallback(out Profile) Profile {
	out.Name = strings.TrimSpace(out.Name)
	out.HostBrand = strings.TrimSpace(out.HostBrand)
	out.CongestionROPath = strings.TrimSpace(out.CongestionROPath)
	out.CongestionRWPath = strings.TrimSpace(out.CongestionRWPath)
	out.MCPServerName = strings.TrimSpace(out.MCPServerName)
	out.MCPSchemaDir = strings.TrimSpace(out.MCPSchemaDir)
	out.DecisionsDefaultMode = strings.TrimSpace(out.DecisionsDefaultMode)
	out.DecisionsQuotaBucket = strings.TrimSpace(out.DecisionsQuotaBucket)
	out.DecisionsStubbyTarget = strings.TrimSpace(out.DecisionsStubbyTarget)
	out.DecisionsLocalProxyURL = strings.TrimSpace(out.DecisionsLocalProxyURL)
	return out
}

func normalizeModelScalarsFallback(m *ModelSpec) {
	m.Code = strings.TrimSpace(m.Code)
	m.Alias = strings.TrimSpace(m.Alias)
	m.Label = strings.TrimSpace(m.Label)
	m.Family = strings.TrimSpace(m.Family)
	m.Checkpoint = strings.TrimSpace(m.Checkpoint)
	m.Icon = strings.ToLower(strings.TrimSpace(m.Icon))
	m.BucketID = strings.TrimSpace(m.BucketID)
}

func normalizeBucketScalarsFallback(b *BucketSpec) {
	b.BucketID = strings.TrimSpace(b.BucketID)
	b.Family = strings.TrimSpace(b.Family)
	b.Unit = strings.TrimSpace(b.Unit)
	b.Window = strings.TrimSpace(b.Window)
	b.Role = strings.TrimSpace(b.Role)
}

func cloneModelSpec(m ModelSpec) ModelSpec {
	m.Aliases = slices.Clone(m.Aliases)
	m.OpA = slices.Clone(m.OpA)
	m.OpB = slices.Clone(m.OpB)
	m.OpC = slices.Clone(m.OpC)
	m.OpD = slices.Clone(m.OpD)
	m.OutageFallbacks = slices.Clone(m.OutageFallbacks)
	m.EligibleRoles = slices.Clone(m.EligibleRoles)
	return m
}

func cloneStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	return maps.Clone(src)
}

func trimStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	if pairs, ok := buildF5MapPairs(src, 128, false, false); ok {
		entries, err := profw5.TryNormalizeKvEntries(pairs, false, false)
		if err == nil {
			if len(entries) == 0 {
				return nil
			}
			out := make(map[string]string, len(entries))
			for _, e := range entries {
				out[e.Key] = e.Val
			}
			return out
		}
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		ck := strings.TrimSpace(k)
		if ck == "" {
			continue
		}
		out[ck] = strings.TrimSpace(v)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func normalizeLowerStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	if pairs, ok := buildF5MapPairs(src, 128, true, true); ok {
		entries, err := profw5.TryNormalizeKvEntries(pairs, true, true)
		if err == nil {
			allOK := true
			out := make(map[string]string, len(entries))
			for _, e := range entries {
				if !e.Ok {
					allOK = false
					break
				}
				out[e.Key] = e.Val
			}
			if allOK {
				if len(out) == 0 {
					return nil
				}
				return out
			}
		}
	}
	out := make(map[string]string, len(src))
	for k, v := range src {
		ck := strings.ToLower(strings.TrimSpace(k))
		cv := strings.ToLower(strings.TrimSpace(v))
		if ck == "" || cv == "" {
			continue
		}
		out[ck] = cv
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func trimStringSlice(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	if len(src) <= 128 && allF5Strs(src, 512) {
		res, err := profw5.TryTrimStringSlice(src)
		if err == nil && res.Ok {
			if len(res.Items) == 0 {
				return nil
			}
			return res.Items
		}
	}
	out := make([]string, 0, len(src))
	for _, s := range src {
		if ts := strings.TrimSpace(s); ts != "" {
			out = append(out, ts)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func firstNonEmpty(a, b string) string {
	if canF5Str(a, 512) && canF5Str(b, 512) {
		res, err := profw5.TryFirstNonEmpty(a, b)
		if err == nil {
			return res
		}
	}
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}

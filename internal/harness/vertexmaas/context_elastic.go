package vertexmaas

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/contextelastic"
	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const (
	defaultPolicyRevision       = "pol_vmaas_v1"
	defaultModelRevision        = "model_vmaas_v1"
	defaultPriceRevision        = "price_vmaas_v1"
	defaultHardWindowTokens     = int64(128000)
	defaultKeepRecentToolGroups = 1
	defaultHandleTTL            = 1 * time.Hour
)

// ContextElasticConfig configures Context Elasticity inside the Vertex MaaS
// direct request builder. Zero-value configuration defaults to ModeOff and
// emits byte-identical outbound requests to baseline.
type ContextElasticConfig struct {
	Mode                  contextelastic.Mode
	Arm                   contextelastic.ArmID
	Toggles               contextelastic.FeatureToggles
	ExplicitToggles       bool
	PolicyRevision        string
	ModelRevision         string
	PriceRevision         string
	ScopeID               string
	Metering              contextelastic.MeteringClass
	Pricing               *contextelastic.PriceSchedule
	HardWindowTokens      int64
	ElasticTargetTokens   int64
	KeepRecentToolGroups  int
	KeepRecentExplicit    bool
	MaxWarnings           int
	HandleTTL             time.Duration
	ZeroRetention         bool
	NoStore               bool
	MaxRequestRetries     int
	RetryableHTTPStatuses []int
	ExposeRestoreTool     bool
	Now                   func() time.Time
	OnRetryAttempt        func(convID string, turnGen uint64, round, attempt int)
}

// WithContextElasticConfig configures Context Elasticity on a Vertex MaaS Driver.
func WithContextElasticConfig(cfg ContextElasticConfig) Option {
	return func(d *Driver) { d.ceConfig = cfg }
}

func (d *Driver) contextElasticConfig() ContextElasticConfig {
	d.mu.Lock()
	cfg := d.ceConfig
	d.mu.Unlock()
	return cfg
}

// ProjectionKey keys a projected outbound view by turn, round, attempt, and sourceRev.
type ProjectionKey struct {
	TurnGen   uint64 `json:"turn_gen"`
	Round     int    `json:"round"`
	Attempt   int    `json:"attempt"`
	SourceRev uint64 `json:"source_rev"`
}

type activeRoundKey struct {
	TurnGen   uint64
	Round     int
	SourceRev uint64
}

// RoundProjection records one projected outbound view and byte/token deltas
// without retaining raw message content.
type RoundProjection struct {
	Key                  ProjectionKey                   `json:"key"`
	ProjectionID         string                          `json:"projection_id"`
	Mode                 contextelastic.Mode             `json:"mode"`
	Arm                  contextelastic.ArmID            `json:"arm"`
	ShadowOnly           bool                            `json:"shadow_only"`
	Mutated              bool                            `json:"mutated"`
	CacheReused          bool                            `json:"cache_reused"`
	ReusedFromAttempt    int                             `json:"reused_from_attempt,omitempty"`
	Invalidated          bool                            `json:"invalidated,omitempty"`
	BaselineBytes        int64                           `json:"baseline_bytes"`
	ProjectedBytes       int64                           `json:"projected_bytes"`
	BaselineTokens       int64                           `json:"baseline_tokens"`
	ProjectedTokens      int64                           `json:"projected_tokens"`
	PreviewDeltaBytes    int64                           `json:"preview_delta_bytes"`
	PreviewDeltaTokens   int64                           `json:"preview_delta_tokens"`
	AdmittedBlocks       []string                        `json:"admitted_blocks,omitempty"`
	DemotedGroupIDs      []string                        `json:"demoted_group_ids,omitempty"`
	SkippedPartialGroups []string                        `json:"skipped_partial_groups,omitempty"`
	Decision             *contextelastic.Decision        `json:"decision,omitempty"`
	Receipt              *contextelastic.EffectReceipt   `json:"receipt,omitempty"`
	ObservedUsage        *contextelastic.NormalizedUsage `json:"observed_usage,omitempty"`
}

type cachedRoundProjection struct {
	meta     RoundProjection
	messages []chatMessage
}

func (c *cachedRoundProjection) clone() *cachedRoundProjection {
	if c == nil {
		return nil
	}
	out := *c
	out.messages = cloneChatMessages(c.messages)
	out.meta.AdmittedBlocks = slices.Clone(c.meta.AdmittedBlocks)
	out.meta.DemotedGroupIDs = slices.Clone(c.meta.DemotedGroupIDs)
	out.meta.SkippedPartialGroups = slices.Clone(c.meta.SkippedPartialGroups)
	if c.meta.Decision != nil {
		d := c.meta.Decision.Clone()
		out.meta.Decision = &d
	}
	if c.meta.Receipt != nil {
		r := c.meta.Receipt.Clone()
		out.meta.Receipt = &r
	}
	if c.meta.ObservedUsage != nil {
		u := *c.meta.ObservedUsage
		out.meta.ObservedUsage = &u
	}
	return &out
}

// RestoreBlockRequest requests exact-version evidence restoration on a session.
type RestoreBlockRequest struct {
	BlockID               string
	HandleID              string
	ExpectedSourceVersion uint64
	CallerScopeID         string
	CallerRole            string
	CallerPurpose         string
	TargetModel           string
	Now                   time.Time
	Reason                contextelastic.ReasonCode
}

// ContextSessionSnapshot captures a public-safe diagnostic view of a session's
// Context Elasticity state for auditing and tests.
type ContextSessionSnapshot struct {
	SessionID         string                            `json:"session_id"`
	ScopeID           string                            `json:"scope_id"`
	Role              string                            `json:"role"`
	SourceRev         uint64                            `json:"source_rev"`
	CacheState        contextelastic.CacheContinuity    `json:"cache_state"`
	Decisions         []contextelastic.Decision         `json:"decisions,omitempty"`
	Receipts          []contextelastic.EffectReceipt    `json:"receipts,omitempty"`
	AdmissionPreviews []contextelastic.AdmissionPreview `json:"admission_previews,omitempty"`
	RoundProjections  []RoundProjection                 `json:"round_projections,omitempty"`
	NormalizedUsages  []contextelastic.NormalizedUsage  `json:"normalized_usages,omitempty"`
	InventoryRecords  []contextelastic.MemoryRecord     `json:"inventory_records,omitempty"`
	ActiveHandleIDs   []string                          `json:"active_handle_ids,omitempty"`
	CanonicalMsgCount int                               `json:"canonical_msg_count"`
}

type trackedToolGroup struct {
	GroupID      string
	AsstMsgIdx   int
	ToolMsgIdxs  []int
	ExpectedCall []string
	BlockIDs     []string
	Complete     bool
	Consumed     bool
	Demoted      bool
}

func (g *trackedToolGroup) clone() *trackedToolGroup {
	if g == nil {
		return nil
	}
	out := *g
	out.ToolMsgIdxs = slices.Clone(g.ToolMsgIdxs)
	out.ExpectedCall = slices.Clone(g.ExpectedCall)
	out.BlockIDs = slices.Clone(g.BlockIDs)
	return &out
}

type sessionContextState struct {
	scopeID          string
	incarnation      string
	role             string
	sourceRev        uint64
	streamSeq        uint64
	inventory        *contextelastic.MemoryInventory
	liveness         *contextelastic.LivenessIndex
	backing          *contextelastic.MemoryBackingStore
	normalizer       *contextelastic.UsageNormalizer
	cacheState       contextelastic.CacheContinuity
	revokedCaps      map[contextelastic.CapabilityFlag]string
	capRev           uint64
	handles          map[string]contextelastic.ScopeHandle
	sourceVersions   map[string]uint64
	sourceDigests    map[string]string
	sourceLatestBlk  map[string]string
	msgBlocks        map[int]string
	callBlocks       map[string]string
	blockMsgs        map[string]int
	admittedViews    map[string]string
	restoredBlocks   map[string]bool
	groups           map[string]*trackedToolGroup
	groupOrder       []string
	activeGroupID    string
	shadowDemoted    map[string]bool
	roundCache       map[ProjectionKey]*cachedRoundProjection
	activeRoundViews map[activeRoundKey]*cachedRoundProjection
	roundOrder       []ProjectionKey
	decisions        []contextelastic.Decision
	receipts         []contextelastic.EffectReceipt
	admitPreviews    []contextelastic.AdmissionPreview
	normalizedUsages []contextelastic.NormalizedUsage
}

func resolveContextElasticConfig(explicit ContextElasticConfig, hCfg harness.Config) (ContextElasticConfig, error) {
	cfg := explicit
	if hCfg.Options != nil {
		if raw, ok := hCfg.Options["context_elastic_config"].(ContextElasticConfig); ok {
			cfg = raw
		} else if ptr, ok := hCfg.Options["context_elastic_config"].(*ContextElasticConfig); ok && ptr != nil {
			cfg = *ptr
		}
		if mStr := optionStr(hCfg.Options, "context_elastic_mode"); mStr != "" {
			cfg.Mode = contextelastic.Mode(strings.ToLower(mStr))
		} else if m, ok := hCfg.Options["context_elastic_mode"].(contextelastic.Mode); ok && m != "" {
			cfg.Mode = m
		}
		if aStr := optionStr(hCfg.Options, "context_elastic_arm"); aStr != "" {
			cfg.Arm = contextelastic.ArmID(aStr)
		} else if a, ok := hCfg.Options["context_elastic_arm"].(contextelastic.ArmID); ok && a != "" {
			cfg.Arm = a
		}
		if tog, ok := hCfg.Options["context_elastic_toggles"].(contextelastic.FeatureToggles); ok {
			cfg.Toggles = tog
			cfg.ExplicitToggles = true
		}
		if pr := optionStr(hCfg.Options, "context_elastic_policy_revision"); pr != "" {
			cfg.PolicyRevision = pr
		}
		if sc := optionStr(hCfg.Options, "context_elastic_scope_id"); sc != "" {
			cfg.ScopeID = sc
		}
		if hw, ok := optionInt64(hCfg.Options, "context_elastic_hard_window_tokens"); ok && hw > 0 {
			cfg.HardWindowTokens = hw
		}
		if et, ok := optionInt64(hCfg.Options, "context_elastic_elastic_target_tokens"); ok && et > 0 {
			cfg.ElasticTargetTokens = et
		}
		if mr, ok := optionInt64(hCfg.Options, "context_elastic_max_retries"); ok && mr > 0 {
			cfg.MaxRequestRetries = int(mr)
		}
		cfg.ZeroRetention = cfg.ZeroRetention || boolOption(hCfg.Options, "context_elastic_zero_retention") || boolOption(hCfg.Options, "zero_retention")
		cfg.NoStore = cfg.NoStore || boolOption(hCfg.Options, "context_elastic_no_store") || boolOption(hCfg.Options, "no_store")
	}
	if cfg.Mode == "" && hCfg.ExtraEnv != nil {
		if raw := strings.TrimSpace(hCfg.ExtraEnv["NECTERE_CONTEXT_ELASTIC_MODE"]); raw != "" {
			cfg.Mode = contextelastic.Mode(strings.ToLower(raw))
		}
	}

	cfg.Mode = cfg.Mode.OrDefault()
	if !cfg.Mode.Valid() {
		return ContextElasticConfig{}, fmt.Errorf("vertexmaas: invalid context_elastic mode %q", cfg.Mode)
	}
	cfg.PolicyRevision = firstNonEmpty(cfg.PolicyRevision, defaultPolicyRevision)
	cfg.ModelRevision = firstNonEmpty(cfg.ModelRevision, defaultModelRevision)
	if cfg.PriceRevision == "" {
		if cfg.Pricing != nil && cfg.Pricing.PriceRevision != "" {
			cfg.PriceRevision = cfg.Pricing.PriceRevision
		} else {
			cfg.PriceRevision = defaultPriceRevision
		}
	}
	for name, val := range map[string]string{
		"vertexmaas.policy_revision": cfg.PolicyRevision,
		"vertexmaas.model_revision":  cfg.ModelRevision,
		"vertexmaas.price_revision":  cfg.PriceRevision,
	} {
		if err := contextelastic.ValidateOpaqueToken(name, val, true); err != nil {
			return ContextElasticConfig{}, err
		}
	}
	if cfg.Metering == "" {
		cfg.Metering = contextelastic.MeteringToken
	}
	if !cfg.Metering.Valid() {
		return ContextElasticConfig{}, fmt.Errorf("vertexmaas: invalid metering class %q", cfg.Metering)
	}
	if cfg.HardWindowTokens <= 0 {
		cfg.HardWindowTokens = defaultHardWindowTokens
	}
	if !cfg.KeepRecentExplicit && cfg.KeepRecentToolGroups == 0 {
		cfg.KeepRecentToolGroups = defaultKeepRecentToolGroups
	}
	if cfg.HandleTTL <= 0 && !cfg.ZeroRetention {
		cfg.HandleTTL = defaultHandleTTL
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}

	switch cfg.Mode {
	case contextelastic.ModeOff:
		cfg.Toggles = contextelastic.FeatureToggles{}
		if cfg.Arm == "" {
			cfg.Arm = contextelastic.ArmProductionRef
		}
	case contextelastic.ModeShadow:
		if cfg.Arm == "" {
			cfg.Arm = contextelastic.ArmH
		}
		if !cfg.ExplicitToggles && cfg.Toggles == (contextelastic.FeatureToggles{}) {
			cfg.Toggles = contextelastic.FeatureToggles{Admission: true, Projection: true, RestorationAdvice: true}
		}
	default:
		if cfg.Arm == "" {
			cfg.Arm = inferArmFromToggles(cfg.Toggles)
		} else if !cfg.ExplicitToggles && cfg.Toggles == (contextelastic.FeatureToggles{}) {
			if mask, err := contextelastic.ArmMaskFor(cfg.Arm); err == nil {
				cfg.Toggles = contextelastic.FeatureToggles{
					Admission:         mask.Admission,
					Projection:        mask.ContextManage,
					JointDecisions:    mask.ModelTaper && mask.ContextManage,
					RestorationAdvice: true,
				}
			}
		}
	}
	if !cfg.Arm.Valid() {
		return ContextElasticConfig{}, fmt.Errorf("vertexmaas: invalid context_elastic arm %q", cfg.Arm)
	}
	if _, err := contextelastic.ArmMaskFor(cfg.Arm); err != nil {
		return ContextElasticConfig{}, err
	}
	return cfg, nil
}

func inferArmFromToggles(t contextelastic.FeatureToggles) contextelastic.ArmID {
	switch {
	case t.Admission && t.Projection && t.JointDecisions:
		return contextelastic.ArmH
	case t.Admission && t.Projection:
		return contextelastic.ArmG
	case t.Admission && t.JointDecisions:
		return contextelastic.ArmF
	case t.Projection && t.JointDecisions:
		return contextelastic.ArmE
	case t.Admission:
		return contextelastic.ArmD
	case t.Projection:
		return contextelastic.ArmC
	case t.JointDecisions:
		return contextelastic.ArmB
	default:
		return contextelastic.ArmA
	}
}

func optionInt64(opts map[string]any, key string) (int64, bool) {
	if opts == nil {
		return 0, false
	}
	switch v := opts[key].(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), true
	default:
		return 0, false
	}
}

func newDriverRolloutController(cfg ContextElasticConfig) *contextelastic.RolloutController {
	rc, err := contextelastic.NewRolloutController(contextelastic.RolloutConfig{
		Mode:           cfg.Mode,
		Toggles:        cfg.Toggles,
		PolicyRevision: cfg.PolicyRevision,
		ModelRevision:  cfg.ModelRevision,
		AffectedCohort: "cohort_vertex_maas",
		CanaryHost:     contextelastic.HostDirectBuilder,
		CanaryRole:     "worker",
	})
	if err != nil {
		fallback, _ := contextelastic.NewRolloutController(contextelastic.DefaultRolloutConfig())
		return fallback
	}
	return rc
}

func (d *Driver) initContextElastic(openErrCheck bool) error {
	resolved, err := resolveContextElasticConfig(d.ceConfig, d.cfg)
	if err != nil {
		if openErrCheck {
			return err
		}
		resolved = ContextElasticConfig{
			Mode:                 contextelastic.ModeOff,
			Arm:                  contextelastic.ArmProductionRef,
			PolicyRevision:       defaultPolicyRevision,
			ModelRevision:        defaultModelRevision,
			PriceRevision:        defaultPriceRevision,
			Metering:             contextelastic.MeteringToken,
			HardWindowTokens:     defaultHardWindowTokens,
			KeepRecentToolGroups: defaultKeepRecentToolGroups,
			HandleTTL:            defaultHandleTTL,
			Now:                  time.Now,
		}
	}
	d.ceConfig = resolved
	d.ceRollout = newDriverRolloutController(resolved)
	return nil
}

// ContextCapabilities implements harness.ContextCapabilitiesProvider for
// Vertex MaaS with independent, session-specific, revocable flags.
func (d *Driver) ContextCapabilities(sessionID string) contextelastic.HostCapabilities {
	trimmed := strings.TrimSpace(sessionID)
	opaqueSess := ""
	if trimmed != "" {
		opaqueSess = contextelastic.OpaqueToken("sess", trimmed, true)
	}
	if d == nil || d.liveReady() != nil {
		caps := contextelastic.NewHostCapabilities(contextelastic.HostDirectBuilder, "worker")
		caps.SessionID = opaqueSess
		caps.LimitationNote = "vertexmaas driver offline or closed: all capabilities default false"
		return caps
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.contextCapabilitiesLocked(trimmed)
}

func (d *Driver) contextCapabilitiesLocked(sessionID string) contextelastic.HostCapabilities {
	trimmed := strings.TrimSpace(sessionID)
	opaqueSess := ""
	if trimmed != "" {
		opaqueSess = contextelastic.OpaqueToken("sess", trimmed, true)
	}
	st := d.sessions[trimmed]
	role := "worker"
	if st != nil && st.readOnly {
		role = "verifier"
	}
	caps := contextelastic.NewHostCapabilities(contextelastic.HostDirectBuilder, role)
	caps.SessionID = opaqueSess
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.RestoreRef = true
	if role != "verifier" {
		caps.AdmitOwned = true
		caps.ProjectMessages = true
		caps.VerifyEffect = true
		caps.LimitationNote = "direct request builder supports turn/usage observation, owned pre-inclusion admission, atomic message projection, and exact restore; no native compact or atomic rebind"
	} else {
		caps.LimitationNote = "independent verifier session receives original evidence; context mutations permanently disabled"
	}
	if st != nil && st.ce != nil && len(st.ce.revokedCaps) > 0 {
		keys := make([]contextelastic.CapabilityFlag, 0, len(st.ce.revokedCaps))
		for flag := range st.ce.revokedCaps {
			keys = append(keys, flag)
		}
		slices.Sort(keys)
		for _, flag := range keys {
			_ = caps.Revoke(flag, st.ce.revokedCaps[flag])
		}
		if st.ce.capRev > caps.CapabilityRev {
			caps.CapabilityRev = st.ce.capRev
		}
	}
	return caps
}

// RevokeContextCapability revokes flag on sessionID immediately, bumps
// capability revision, and invalidates cached projection views for sessionID.
func (d *Driver) RevokeContextCapability(sessionID string, flag contextelastic.CapabilityFlag, reason string) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	if !flag.Valid() {
		return fmt.Errorf("%w: unknown capability flag %q", contextelastic.ErrInvalidCapability, flag)
	}
	convID := strings.TrimSpace(sessionID)
	if convID == "" {
		return errors.New("vertexmaas: sessionID is required")
	}
	cleanReason := contextelastic.RedactSummary(reason, 256)
	if err := contextelastic.ValidateRedactedText("vertexmaas.revoke_reason", cleanReason); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return fmt.Errorf("vertexmaas: session %q not found", convID)
	}
	ce := d.ensureSessionContextStateLocked(st, nil)
	if ce.revokedCaps == nil {
		ce.revokedCaps = make(map[contextelastic.CapabilityFlag]string, 1)
	}
	ce.revokedCaps[flag] = cleanReason
	ce.capRev++
	ce.invalidateProjectionsLocked()
	return nil
}

func (d *Driver) resolveSessionScopeID(st *sessionState, tags []string) string {
	for _, raw := range tags {
		if after, ok := strings.CutPrefix(strings.TrimSpace(raw), "context-scope:"); ok && strings.TrimSpace(after) != "" {
			return contextelastic.OpaqueToken("scope", strings.TrimSpace(after), true)
		}
	}
	for _, cand := range []string{d.ceConfig.ScopeID, func() string {
		if st == nil {
			return ""
		}
		return firstNonEmpty(st.swarmID, st.rootID, st.id)
	}()} {
		if strings.TrimSpace(cand) != "" {
			return contextelastic.OpaqueToken("scope", cand, true)
		}
	}
	return "scope_vmaas_default"
}

func (d *Driver) newSessionContextStateLocked(st *sessionState, tags []string) *sessionContextState {
	role := "worker"
	if st != nil && st.readOnly {
		role = "verifier"
	}
	id := ""
	if st != nil {
		id = st.id
	}
	return &sessionContextState{
		scopeID:          d.resolveSessionScopeID(st, tags),
		incarnation:      contextelastic.OpaqueToken("sess", id, true),
		role:             role,
		sourceRev:        1,
		inventory:        contextelastic.NewMemoryInventory(contextelastic.DefaultMemoryPolicyConfig()),
		liveness:         contextelastic.NewLivenessIndex(),
		backing:          contextelastic.NewMemoryBackingStore(),
		normalizer:       contextelastic.NewUsageNormalizer(d.ceConfig.Pricing),
		cacheState:       contextelastic.CacheContinuityCold,
		revokedCaps:      make(map[contextelastic.CapabilityFlag]string),
		capRev:           1,
		handles:          make(map[string]contextelastic.ScopeHandle),
		sourceVersions:   make(map[string]uint64),
		sourceDigests:    make(map[string]string),
		sourceLatestBlk:  make(map[string]string),
		msgBlocks:        make(map[int]string),
		callBlocks:       make(map[string]string),
		blockMsgs:        make(map[string]int),
		admittedViews:    make(map[string]string),
		restoredBlocks:   make(map[string]bool),
		groups:           make(map[string]*trackedToolGroup),
		shadowDemoted:    make(map[string]bool),
		roundCache:       make(map[ProjectionKey]*cachedRoundProjection),
		activeRoundViews: make(map[activeRoundKey]*cachedRoundProjection),
	}
}

func (d *Driver) ensureSessionContextStateLocked(st *sessionState, tags []string) *sessionContextState {
	if st.ce == nil {
		st.ce = d.newSessionContextStateLocked(st, tags)
	}
	return st.ce
}

func (ce *sessionContextState) invalidateProjectionsLocked() {
	ce.sourceRev++
	for _, cached := range ce.roundCache {
		if cached != nil {
			cached.meta.Invalidated = true
		}
	}
	for _, cached := range ce.activeRoundViews {
		if cached != nil {
			cached.meta.Invalidated = true
		}
	}
}

func (d *Driver) nowUTC() time.Time {
	if d != nil && d.ceConfig.Now != nil {
		if t := d.ceConfig.Now(); !t.IsZero() {
			return t.UTC()
		}
	}
	return time.Now().UTC()
}

// InvalidateSessionProjection invalidates cached projection views for sessionID
// and bumps sourceRev so retries or subsequent rounds recompute cleanly.
func (d *Driver) InvalidateSessionProjection(sessionID, _ string) error {
	if err := d.liveReady(); err != nil {
		return err
	}
	convID := strings.TrimSpace(sessionID)
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return fmt.Errorf("vertexmaas: session %q not found", convID)
	}
	d.ensureSessionContextStateLocked(st, nil).invalidateProjectionsLocked()
	return nil
}

// inheritForkContextStateLocked copies lawful projection state up to limit
// messages without reintroducing parent evictions or crossing scope boundaries.
func (d *Driver) inheritForkContextStateLocked(parent, child *sessionState, limit int) {
	if parent == nil || parent.ce == nil || child == nil || limit <= 0 {
		return
	}
	pce := parent.ce
	cce := d.ensureSessionContextStateLocked(child, nil)
	if cce.role == "verifier" {
		d.syncCanonicalMessagesLocked(child, 1)
		return
	}
	sameScope := cce.scopeID == pce.scopeID
	now := d.nowUTC()
	zdrRestricted := d.ceConfig.ZeroRetention || d.ceConfig.NoStore

	if sameScope {
		cce.sourceVersions = maps.Clone(pce.sourceVersions)
		cce.sourceDigests = maps.Clone(pce.sourceDigests)
	}

	groupCompleteWithinLimit := make(map[string]bool, len(pce.groups))
	for _, gid := range pce.groupOrder {
		grp := pce.groups[gid]
		if grp == nil || !grp.Complete || grp.AsstMsgIdx >= limit {
			continue
		}
		if !slices.ContainsFunc(grp.ToolMsgIdxs, func(i int) bool { return i >= limit }) {
			groupCompleteWithinLimit[gid] = true
		}
	}

	for _, rec := range pce.inventory.OrderedRecords() {
		pos, hasPos := pce.blockMsgs[rec.Meta.BlockID]
		if !hasPos {
			pos = rec.Meta.OriginalPosition
		}
		if pos >= limit {
			continue
		}
		blkMeta := rec.Meta.Clone()
		inPartialGroup := blkMeta.ProtocolGroupID != "" && !groupCompleteWithinLimit[blkMeta.ProtocolGroupID]
		if inPartialGroup {
			blkMeta.ProtocolGroupID = ""
			blkMeta.Tier = contextelastic.TierL1
			blkMeta.Liveness = contextelastic.LivenessLive
		}

		// Cross-scope handles are revoked and never copied into child BackingStore.
		if !sameScope || blkMeta.Scope.ScopeID != cce.scopeID {
			blkMeta.Scope.Revoked = true
			blkMeta.RestoreAvailable = false
		} else if zdrRestricted || blkMeta.Scope.ZeroRetention || blkMeta.Scope.NoStore {
			blkMeta.RestoreAvailable = false
		} else if payload, found, err := pce.backing.FetchExact(rec.Meta.Scope, rec.Meta.SourceVersion); err == nil && found {
			authz := contextelastic.AuthzContext{
				Now: now, CallerScopeID: cce.scopeID, CallerRole: cce.role,
				CallerPurpose: blkMeta.Scope.Purpose, HostZDR: d.ceConfig.ZeroRetention, HostNoStore: d.ceConfig.NoStore,
			}
			var authzChk contextelastic.AuthzChecker
			if authzChk.CheckPersist(blkMeta.Scope, authz) == nil && cce.backing.Put(blkMeta.Scope, blkMeta.SourceVersion, payload) == nil {
				cce.handles[blkMeta.Scope.HandleID] = blkMeta.Scope.Clone()
				if d.ceRollout != nil {
					_ = d.ceRollout.RegisterHandle(blkMeta.Scope)
				}
			} else {
				blkMeta.RestoreAvailable = false
			}
		} else {
			blkMeta.RestoreAvailable = false
		}

		canInheritShortened := sameScope && !zdrRestricted && blkMeta.RestoreAvailable && !blkMeta.Scope.Revoked && !blkMeta.Scope.ZeroRetention && !blkMeta.Scope.NoStore
		if !canInheritShortened && blkMeta.Shortened {
			blkMeta.Shortened = false
			if blkMeta.OriginalTokens > 0 {
				blkMeta.TokenEstimate = blkMeta.OriginalTokens
			}
		}

		srcKey := rec.SourceKey
		if !sameScope {
			srcKey = contextelastic.OpaqueToken("src_fork", rec.Meta.BlockID, false)
		}
		if nextInv, err := cce.inventory.PutBlock(blkMeta, srcKey); err == nil {
			cce.inventory = nextInv
			_ = cce.liveness.UpsertBlock(blkMeta, srcKey, contextelastic.OpaqueToken("task", cce.incarnation, true), 1)
		}
		cce.msgBlocks[pos] = blkMeta.BlockID
		cce.blockMsgs[blkMeta.BlockID] = pos
		if pos >= 0 && pos < len(child.messages) && child.messages[pos].ToolCallID != "" {
			cce.callBlocks[child.messages[pos].ToolCallID] = blkMeta.BlockID
		}
		if !inPartialGroup {
			if canInheritShortened {
				if view, ok := pce.admittedViews[blkMeta.BlockID]; ok {
					cce.admittedViews[blkMeta.BlockID] = view
				}
			}
			if pce.restoredBlocks[blkMeta.BlockID] {
				cce.restoredBlocks[blkMeta.BlockID] = true
			}
		}
	}

	for _, gid := range pce.groupOrder {
		if !groupCompleteWithinLimit[gid] {
			continue
		}
		grp := pce.groups[gid].clone()
		cce.groups[gid] = grp
		cce.groupOrder = append(cce.groupOrder, gid)
		pg := contextelastic.ProtocolGroup{
			GroupID: gid, BlockIDs: slices.Clone(grp.BlockIDs),
			ExpectedResponses: len(grp.ExpectedCall), ReceivedResponses: len(grp.ToolMsgIdxs), Complete: true,
		}
		if nextInv, err := cce.inventory.RegisterGroup(pg); err == nil {
			cce.inventory = nextInv
		}
	}
	cce.sourceRev++
}

func (d *Driver) syncCanonicalMessagesLocked(st *sessionState, turnGen uint64) {
	ce := d.ensureSessionContextStateLocked(st, nil)
	now := d.nowUTC()
	taskID := contextelastic.OpaqueToken("task", firstNonEmpty(st.activeTurnID, "turn_"+strconv.FormatUint(turnGen, 10)), true)
	taskGen := max(uint64(1), turnGen)

	for idx, msg := range st.messages {
		if _, exists := ce.msgBlocks[idx]; exists {
			continue
		}
		blkID := fmt.Sprintf("blk_msg_%d", idx)
		tier, liveness, trust, srcKind := contextelastic.TierL1, contextelastic.LivenessLive, contextelastic.TrustObserved, "message"
		var pins []string
		switch msg.Role {
		case "system":
			tier, liveness, trust, srcKind = contextelastic.TierL0, contextelastic.LivenessPinned, contextelastic.TrustAuthoritative, "system_instructions"
			pins = []string{"system_instructions"}
		case "user":
			tier, liveness, trust, srcKind = contextelastic.TierL0, contextelastic.LivenessPinned, contextelastic.TrustAuthoritative, "user_prompt"
			pins = []string{"user_prompt"}
		case "assistant":
			srcKind = "assistant_message"
		case "tool":
			srcKind = "tool_output"
		}
		tokEst := max(int64(1), contextelastic.EstimateTokens(canonicalChatMessageText(msg)))
		hdl := d.newScopedHandle(ce, fmt.Sprintf("%s_m%d", ce.incarnation, idx), srcKind, 1, "session_message", trust, now)
		restoreAvail := false
		if payload, mErr := json.Marshal(msg); mErr == nil {
			restoreAvail = d.persistBackingPayloadLocked(ce, hdl, payload, now)
		}
		meta := contextelastic.BlockMeta{
			BlockID: blkID, Scope: hdl, SourceKind: srcKind, SourceVersion: 1, Role: ce.role, OriginalPosition: idx,
			TokenEstimate: tokEst, TokenProvenance: contextelastic.TokenProvCharHeuristic,
			FirstSeenTurn: taskGen, LastSeenTurn: taskGen, LastExplicitUse: taskGen, FirstSeenAt: now, LastSeenAt: now,
			PinReasons: pins, Tier: tier, Liveness: liveness, Freshness: 1, ExpiresAt: hdl.ExpiresAt,
			RestoreAvailable: restoreAvail, Trust: trust,
		}
		srcKey := contextelastic.OpaqueToken("src_msg", blkID, false)
		if nextInv, err := ce.inventory.PutBlock(meta, srcKey); err == nil {
			ce.inventory = nextInv
			_ = ce.liveness.UpsertBlock(meta, srcKey, taskID, taskGen)
		}
		ce.msgBlocks[idx] = blkID
		ce.blockMsgs[blkID] = idx
		if msg.ToolCallID != "" {
			ce.callBlocks[msg.ToolCallID] = blkID
		}
	}
}

func (d *Driver) newScopedHandle(ce *sessionContextState, idSeed, srcKind string, ver uint64, purpose string, trust contextelastic.TrustClass, now time.Time) contextelastic.ScopeHandle {
	hdl := contextelastic.ScopeHandle{
		HandleID:      contextelastic.OpaqueToken("hdl", idSeed, false),
		ScopeID:       ce.scopeID,
		SourceKind:    srcKind,
		SourceVersion: max(uint64(1), ver),
		OriginRole:    ce.role,
		Purpose:       purpose,
		Trust:         trust,
		ZeroRetention: d.ceConfig.ZeroRetention,
		NoStore:       d.ceConfig.NoStore,
	}
	if d.ceConfig.HandleTTL > 0 && !d.ceConfig.ZeroRetention {
		hdl.ExpiresAt = now.Add(d.ceConfig.HandleTTL)
	}
	return hdl
}

func (d *Driver) persistBackingPayloadLocked(ce *sessionContextState, hdl contextelastic.ScopeHandle, payload []byte, now time.Time) bool {
	authz := contextelastic.AuthzContext{
		Now: now, CallerScopeID: ce.scopeID, CallerRole: ce.role,
		CallerPurpose: hdl.Purpose, HostZDR: d.ceConfig.ZeroRetention, HostNoStore: d.ceConfig.NoStore,
	}
	var authzChk contextelastic.AuthzChecker
	if authzChk.CheckPersist(hdl, authz) != nil {
		return false
	}
	if ce.backing.Put(hdl, hdl.SourceVersion, payload) != nil {
		return false
	}
	ce.handles[hdl.HandleID] = hdl.Clone()
	if d.ceRollout != nil {
		_ = d.ceRollout.RegisterHandle(hdl)
	}
	return true
}

func (d *Driver) recordUserTurnLocked(st *sessionState, turnGen uint64) {
	ce := d.ensureSessionContextStateLocked(st, nil)
	d.syncCanonicalMessagesLocked(st, turnGen)
	ce.sourceRev++
}

func (d *Driver) recordAssistantMessageElasticLocked(st *sessionState, turnGen uint64, round, asstIdx int, asstMsg chatMessage) {
	ce := d.ensureSessionContextStateLocked(st, nil)
	d.syncCanonicalMessagesLocked(st, turnGen)

	taskID := contextelastic.OpaqueToken("task", firstNonEmpty(st.activeTurnID, "turn_"+strconv.FormatUint(turnGen, 10)), true)
	for _, gid := range ce.groupOrder {
		grp := ce.groups[gid]
		if grp == nil || !grp.Complete || grp.AsstMsgIdx >= asstIdx || grp.Consumed {
			continue
		}
		grp.Consumed = true
		for _, bid := range grp.BlockIDs {
			if rec, ok := ce.inventory.Get(bid); ok && rec.Meta.Liveness != contextelastic.LivenessPinned && len(rec.Meta.PinReasons) == 0 {
				rec.Meta.Liveness = contextelastic.LivenessDormant
				if nextInv, err := ce.inventory.PutBlock(rec.Meta, rec.SourceKey); err == nil {
					ce.inventory = nextInv
				}
			}
		}
		ce.liveness.FinishConsumer(taskID, max(uint64(1), turnGen))
	}

	if len(asstMsg.ToolCalls) > 0 {
		gid := fmt.Sprintf("grp_%d_%d", turnGen, round)
		expected := make([]string, 0, len(asstMsg.ToolCalls))
		for idx, tc := range asstMsg.ToolCalls {
			expected = append(expected, firstNonEmpty(tc.ID, fmt.Sprintf("call-%d-%d-%d", turnGen, round, idx)))
		}
		ce.groups[gid] = &trackedToolGroup{
			GroupID: gid, AsstMsgIdx: asstIdx, ExpectedCall: expected, BlockIDs: []string{ce.msgBlocks[asstIdx]},
		}
		ce.groupOrder = append(ce.groupOrder, gid)
		ce.activeGroupID = gid
	} else {
		ce.activeGroupID = ""
	}
	ce.sourceRev++
}

func (d *Driver) finalizeToolGroupLocked(st *sessionState) {
	ce := d.ensureSessionContextStateLocked(st, nil)
	grp := ce.groups[ce.activeGroupID]
	if grp != nil && len(grp.ToolMsgIdxs) >= len(grp.ExpectedCall) && len(grp.ExpectedCall) > 0 {
		grp.Complete = true
		pg := contextelastic.ProtocolGroup{
			GroupID: grp.GroupID, BlockIDs: slices.Clone(grp.BlockIDs),
			ExpectedResponses: len(grp.ExpectedCall), ReceivedResponses: len(grp.ToolMsgIdxs), Complete: true,
		}
		if nextInv, err := ce.inventory.RegisterGroup(pg); err == nil {
			ce.inventory = nextInv
		}
	}
	ce.activeGroupID = ""
	ce.sourceRev++
}

// admitMCPToolOutput runs deterministic pre-inclusion admission on an MCP tool
// output before first inclusion while leaving canonical st.messages untouched.
func (d *Driver) admitMCPToolOutput(convID string, turnGen uint64, round, toolIdx int, tc chatToolCall, callID string, toolMsgIdx int, toolOut string, isErr bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ceConfig.Mode.OrDefault() == contextelastic.ModeOff {
		return nil
	}

	st := d.sessions[convID]
	if st == nil || st.turnGen != turnGen || st.killed {
		return context.Canceled
	}
	ce := d.ensureSessionContextStateLocked(st, nil)
	now := d.nowUTC()
	ce.streamSeq++

	blkID := fmt.Sprintf("blk_msg_%d", toolMsgIdx)
	grpID := firstNonEmpty(ce.activeGroupID, fmt.Sprintf("grp_%d_%d", turnGen, round))
	argsMap := parseToolArgsMap(tc.Function.Arguments)
	sourceKey := contextelastic.OpaqueToken("src", extractSourceHint(tc.Function.Name, argsMap, toolOut), false)
	contentDigest := contextelastic.OpaqueDigest("vertexmaas/tool_out", toolOut)

	prevVer, prevDigest, prevBlk := ce.sourceVersions[sourceKey], ce.sourceDigests[sourceKey], ce.sourceLatestBlk[sourceKey]
	admitKind, exactReq := classifyToolOutputForAdmission(tc.Function.Name, argsMap, toolOut, isErr, prevVer, prevDigest, contentDigest)

	sourceVersion := prevVer + 1
	if admitKind == contextelastic.AdmissionKindUnchangedRead && prevVer > 0 && prevDigest == contentDigest {
		sourceVersion = prevVer
	} else if prevVer > 0 {
		ce.inventory, _ = ce.inventory.MarkSourceUpdated(sourceKey, sourceVersion)
		ce.liveness.OnFileUpdated(sourceKey, sourceVersion)
	}
	ce.sourceVersions[sourceKey] = sourceVersion
	ce.sourceDigests[sourceKey] = contentDigest

	hdl := d.newScopedHandle(ce, fmt.Sprintf("%s_%s_v%d", ce.incarnation, callID, sourceVersion), string(admitKind), sourceVersion, "tool_evidence", contextelastic.TrustObserved, now)
	restoreAvail := d.persistBackingPayloadLocked(ce, hdl, []byte(toolOut), now)

	caps := d.contextCapabilitiesLocked(convID)
	armMask, err := contextelastic.ArmMaskFor(d.ceConfig.Arm)
	if err != nil {
		return err
	}
	policy, err := contextelastic.NewAdmissionPolicy(d.ceConfig.PolicyRevision, d.ceConfig.Mode, armMask, caps)
	if err != nil {
		return err
	}
	policy.MaxWarnings = d.ceConfig.MaxWarnings

	snap := ce.buildSnapshotLocked(d.ceConfig, st, turnGen, round, contextelastic.TriggerPreInclusion,
		fmt.Sprintf("adm_%d_%d_%d", turnGen, round, toolIdx), armMask, caps, now)
	if err := snap.Validate(); err != nil {
		return err
	}

	admReq := buildAdmissionRequest(admitKind, &hdl, toolOut, exactReq, restoreAvail, blkID, grpID, prevBlk, prevVer, sourceVersion, prevDigest, contentDigest, ce.inventory, d.ceConfig.HardWindowTokens)
	preview, err := contextelastic.EvaluateAdmission(policy, snap, contextelastic.AdmissionLiveState{}, admReq)
	if err != nil {
		return err
	}
	if d.ceConfig.ZeroRetention || d.ceConfig.NoStore || hdl.ZeroRetention || hdl.NoStore {
		preview.Mutated = false
		preview.OutboundText = toolOut
		preview.Result.Shortened = false
	}
	if d.ceConfig.Mode.CanMutate() && !d.ceRollout.FeatureEnabled("admission", contextelastic.HostDirectBuilder, ce.role) {
		preview.Mutated = false
		preview.OutboundText = toolOut
	}
	if d.ceConfig.Mode.CanMutate() && preview.Mutated && d.ceRollout != nil {
		_, fenceEpoch, _ := d.ceRollout.State()
		if d.ceRollout.CheckProposalAllowed(preview.Decision, fenceEpoch) != nil {
			preview.Mutated = false
			preview.OutboundText = toolOut
		}
	}

	ce.admitPreviews = append(ce.admitPreviews, preview)
	ce.decisions = append(ce.decisions, preview.Decision)

	if d.ceConfig.Mode.CanMutate() && preview.Result.Blocked && preview.Result.HardLimit != nil {
		return fmt.Errorf("%w: %s", contextelastic.ErrPolicyDenied, preview.Result.HardLimit.Message)
	}

	tokEst := contextelastic.EstimateTokens(toolOut)
	origTok, shortened := tokEst, false
	if preview.Mutated && preview.Result.Shortened && restoreAvail && !d.ceConfig.ZeroRetention && !d.ceConfig.NoStore {
		ce.admittedViews[blkID] = preview.OutboundText
		tokEst = max(int64(1), preview.Result.ProjectedTokens)
		origTok = max(tokEst, preview.Result.OriginalExtent.Tokens)
		shortened = true
	}

	meta := contextelastic.BlockMeta{
		BlockID: blkID, Scope: hdl, SourceKind: string(admitKind), SourceVersion: sourceVersion, Role: ce.role,
		OriginalPosition: toolMsgIdx, ProtocolGroupID: grpID, TokenEstimate: tokEst, TokenProvenance: contextelastic.TokenProvCharHeuristic,
		FirstSeenTurn: max(uint64(1), turnGen), LastSeenTurn: max(uint64(1), turnGen), LastExplicitUse: max(uint64(1), turnGen),
		FirstSeenAt: now, LastSeenAt: now, Tier: contextelastic.TierL1, Liveness: contextelastic.LivenessLive,
		Freshness: 1, ExpiresAt: hdl.ExpiresAt, RestoreAvailable: restoreAvail, Trust: contextelastic.TrustObserved,
		Shortened: shortened, OriginalTokens: origTok,
	}
	taskID := contextelastic.OpaqueToken("task", firstNonEmpty(st.activeTurnID, "turn_"+strconv.FormatUint(turnGen, 10)), true)
	if nextInv, putErr := ce.inventory.PutBlock(meta, sourceKey); putErr == nil {
		ce.inventory = nextInv
		_ = ce.liveness.UpsertBlock(meta, sourceKey, taskID, max(uint64(1), turnGen))
	}

	ce.msgBlocks[toolMsgIdx] = blkID
	ce.blockMsgs[blkID] = toolMsgIdx
	ce.callBlocks[callID] = blkID
	ce.sourceLatestBlk[sourceKey] = blkID
	if grp := ce.groups[grpID]; grp != nil {
		grp.ToolMsgIdxs = append(grp.ToolMsgIdxs, toolMsgIdx)
		if !slices.Contains(grp.BlockIDs, blkID) {
			grp.BlockIDs = append(grp.BlockIDs, blkID)
		}
		pg := contextelastic.ProtocolGroup{
			GroupID: grpID, BlockIDs: slices.Clone(grp.BlockIDs),
			ExpectedResponses: len(grp.ExpectedCall), ReceivedResponses: len(grp.ToolMsgIdxs),
			HasErrorResponse: isErr, Complete: false,
		}
		if nextInv, rErr := ce.inventory.RegisterGroup(pg); rErr == nil {
			ce.inventory = nextInv
		}
	}
	ce.sourceRev++
	return nil
}

// prepareRoundProjection projects a copy of canonicalMessages immediately before
// every callChatCompletions round keyed by (turnGen, round, attempt, sourceRev).
func (d *Driver) prepareRoundProjection(
	convID string, turnGen uint64, round, attempt int, model string, canonicalMessages []chatMessage,
) ([]chatMessage, RoundProjection, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ceConfig.Mode.OrDefault() == contextelastic.ModeOff {
		return canonicalMessages, RoundProjection{
			Key: ProjectionKey{TurnGen: turnGen, Round: round, Attempt: attempt, SourceRev: 1},
			Mode: contextelastic.ModeOff, Arm: d.ceConfig.Arm, ShadowOnly: true,
		}, nil
	}

	st := d.sessions[convID]
	if st == nil || st.turnGen != turnGen || st.killed {
		return nil, RoundProjection{}, context.Canceled
	}
	ce := d.ensureSessionContextStateLocked(st, nil)
	d.syncCanonicalMessagesLocked(st, turnGen)

	key := ProjectionKey{TurnGen: turnGen, Round: round, Attempt: attempt, SourceRev: ce.sourceRev}
	if cached, ok := ce.roundCache[key]; ok && cached != nil && !cached.meta.Invalidated {
		meta := cached.meta
		meta.CacheReused = true
		return cloneChatMessages(cached.messages), meta, nil
	}
	if activeCached, ok := ce.activeRoundViews[activeRoundKey{TurnGen: turnGen, Round: round, SourceRev: ce.sourceRev}]; ok && activeCached != nil && !activeCached.meta.Invalidated {
		cloned := activeCached.clone()
		cloned.meta.Key = key
		cloned.meta.CacheReused = true
		cloned.meta.ReusedFromAttempt = activeCached.meta.Key.Attempt
		ce.roundCache[key] = cloned
		ce.roundOrder = append(ce.roundOrder, key)
		return cloneChatMessages(cloned.messages), cloned.meta, nil
	}

	now := d.nowUTC()
	ce.streamSeq++
	baselineBytes := marshalMessagesBytes(model, canonicalMessages)
	baselineTokens := estimateMessagesTokens(canonicalMessages)

	caps := d.contextCapabilitiesLocked(convID)
	armMask, err := contextelastic.ArmMaskFor(d.ceConfig.Arm)
	if err != nil {
		return nil, RoundProjection{}, err
	}

	workMsgs, admittedBlkIDs := d.applyAdmittedViewsLocked(ce, canonicalMessages, armMask, caps)
	parsedGroups, skippedPartial := parseCanonicalToolGroups(canonicalMessages)

	demotedMsgIndices, demotedGroupIDs, newlyDemotedOps, newlyDemotedGIDs := d.selectAndProjectGroupsLocked(
		st, ce, workMsgs, parsedGroups, turnGen, round, model, armMask, caps, now,
	)

	previewMsgs := filterMessagesExcluding(workMsgs, demotedMsgIndices)
	if !validateAtomicPairing(previewMsgs) {
		previewMsgs = cloneChatMessages(canonicalMessages)
		demotedGroupIDs = nil
		newlyDemotedOps = nil
	}

	meta := d.finalizeRoundProjectionLocked(st, ce, turnGen, round, attempt, model, key, armMask, caps, now,
		canonicalMessages, previewMsgs, baselineBytes, baselineTokens, admittedBlkIDs, demotedGroupIDs, newlyDemotedOps, newlyDemotedGIDs, skippedPartial)

	outboundMsgs := canonicalMessages
	if d.ceConfig.Mode.CanMutate() && ce.role != "verifier" {
		outboundMsgs = previewMsgs
		meta.Mutated = meta.ProjectedBytes != baselineBytes || len(demotedGroupIDs) > 0 || len(admittedBlkIDs) > 0
	}

	entry := &cachedRoundProjection{meta: meta, messages: cloneChatMessages(outboundMsgs)}
	ce.roundCache[key] = entry
	ce.activeRoundViews[activeRoundKey{TurnGen: turnGen, Round: round, SourceRev: ce.sourceRev}] = entry.clone()
	ce.roundOrder = append(ce.roundOrder, key)

	return cloneChatMessages(outboundMsgs), meta, nil
}

func (d *Driver) applyAdmittedViewsLocked(
	ce *sessionContextState, canonicalMessages []chatMessage, armMask contextelastic.ArmMask, caps contextelastic.HostCapabilities,
) ([]chatMessage, []string) {
	allowAdmit := d.ceConfig.Mode.CanMutate() && ce.role != "verifier" &&
		armMask.AllowsAction(contextelastic.ActionAdmit) && caps.Has(contextelastic.CapAdmitOwned) &&
		d.ceRollout != nil && d.ceRollout.FeatureEnabled("admission", contextelastic.HostDirectBuilder, ce.role)
	shadowAdmit := d.ceConfig.Mode == contextelastic.ModeShadow && ce.role != "verifier"

	out := cloneChatMessages(canonicalMessages)
	var admittedBlkIDs []string
	for idx := range out {
		blkID, ok := ce.msgBlocks[idx]
		if !ok || ce.restoredBlocks[blkID] {
			continue
		}
		if view, hasView := ce.admittedViews[blkID]; hasView && view != "" && allowAdmit {
			out[idx].Content = view
			admittedBlkIDs = append(admittedBlkIDs, blkID)
		} else if shadowAdmit {
			for _, ap := range ce.admitPreviews {
				if ap.Result.BlockMeta != nil && ap.Result.BlockMeta.BlockID == blkID && ap.Result.Shortened && ap.Result.RenderedText != "" {
					out[idx].Content = ap.Result.RenderedText
					admittedBlkIDs = append(admittedBlkIDs, blkID)
					break
				}
			}
		}
	}
	return out, admittedBlkIDs
}

func (d *Driver) selectAndProjectGroupsLocked(
	st *sessionState, ce *sessionContextState, workMsgs []chatMessage, parsedGroups []parsedToolGroup,
	turnGen uint64, round int, model string, armMask contextelastic.ArmMask, caps contextelastic.HostCapabilities, now time.Time,
) (map[int]bool, []string, []contextelastic.BlockOp, []string) {
	allowProject := d.ceConfig.Mode.CanMutate() && ce.role != "verifier" &&
		armMask.AllowsAction(contextelastic.ActionDemote) && caps.CheckAction(contextelastic.ActionDemote) == nil &&
		d.ceRollout != nil && d.ceRollout.FeatureEnabled("projection", contextelastic.HostDirectBuilder, ce.role) &&
		!d.ceConfig.ZeroRetention && !d.ceConfig.NoStore
	shadowProject := d.ceConfig.Mode == contextelastic.ModeShadow && ce.role != "verifier"

	demotedIdx := make(map[int]bool)
	var demotedGIDs, newlyDemotedGIDs []string
	var newlyDemotedOps []contextelastic.BlockOp
	var completeConsumed []int

	for gi, pg := range parsedGroups {
		if !pg.complete || !pg.consumed {
			continue
		}
		grp := firstNonNilGroup(ce.groups[pg.groupID], findGroupByAsstIdx(ce.groups, pg.asstIdx))
		alreadyDemoted := grp != nil && grp.Demoted
		if !alreadyDemoted {
			if bid, ok := ce.msgBlocks[pg.asstIdx]; ok {
				if rec, ok := ce.inventory.Get(bid); ok && rec.Meta.Tier == contextelastic.TierL3 {
					alreadyDemoted = true
				}
			}
		}
		if alreadyDemoted || (d.ceConfig.Mode == contextelastic.ModeShadow && ce.shadowDemoted[pg.groupID]) {
			for _, mi := range pg.msgIndices {
				demotedIdx[mi] = true
			}
			demotedGIDs = append(demotedGIDs, pg.groupID)
			continue
		}
		completeConsumed = append(completeConsumed, gi)
	}

	curTok := estimateMessagesExcluding(workMsgs, demotedIdx)
	keepRecent := max(0, d.ceConfig.KeepRecentToolGroups)
	underElastic := d.ceConfig.ElasticTargetTokens > 0 && curTok > d.ceConfig.ElasticTargetTokens
	underHard := d.ceConfig.HardWindowTokens > 0 && curTok > d.ceConfig.HardWindowTokens

	for pos, gi := range completeConsumed {
		pg := parsedGroups[gi]
		rem := len(completeConsumed) - pos
		if !underElastic && !underHard && rem <= keepRecent {
			continue
		}
		if d.ceConfig.ElasticTargetTokens > 0 && curTok <= d.ceConfig.ElasticTargetTokens && rem <= keepRecent {
			continue
		}
		if !allowProject && !shadowProject {
			continue
		}

		blockIDs := make([]string, 0, len(pg.msgIndices))
		missing := false
		for _, mi := range pg.msgIndices {
			bid, ok := ce.msgBlocks[mi]
			if !ok {
				missing = true
				break
			}
			blockIDs = append(blockIDs, bid)
		}
		if missing || len(blockIDs) == 0 || !ce.groupEligibleForDemotionLocked(blockIDs, turnGen) {
			continue
		}
		if allowProject && !d.jointSolverAllowsDemoteLocked(st, ce, curTok, blockIDs, model, turnGen, round, armMask, caps, now, underHard) {
			continue
		}

		if allowProject {
			ce.ensureInventoryGroupCompleteLocked(pg.groupID, blockIDs)
			nextInv, dErr := ce.inventory.DemoteGroup(blockIDs, contextelastic.TierL3, max(uint64(1), turnGen))
			if dErr != nil {
				continue
			}
			ce.inventory = nextInv
			if grp := firstNonNilGroup(ce.groups[pg.groupID], findGroupByAsstIdx(ce.groups, pg.asstIdx)); grp != nil {
				grp.Demoted = true
			}
		} else {
			invClone := ce.inventory.Clone()
			ensureCloneGroupComplete(invClone, pg.groupID, blockIDs)
			if _, dErr := invClone.DemoteGroup(blockIDs, contextelastic.TierL3, max(uint64(1), turnGen)); dErr != nil {
				continue
			}
			ce.shadowDemoted[pg.groupID] = true
		}

		for _, mi := range pg.msgIndices {
			demotedIdx[mi] = true
		}
		for _, bid := range blockIDs {
			if rec, ok := ce.inventory.Get(bid); ok {
				newlyDemotedOps = append(newlyDemotedOps, contextelastic.BlockOp{
					Op: contextelastic.BlockOpDemote, BlockID: bid, ProtocolGroupID: pg.groupID,
					FromTier: rec.Meta.Tier, ToTier: contextelastic.TierL3, SourceVersion: rec.Meta.SourceVersion,
					BeforeTokens: rec.Meta.TokenEstimate, AfterTokens: 0, PreservesGroup: true,
					RestoreHandleID: rec.Meta.Scope.HandleID, Shortened: rec.Meta.Shortened,
				})
			}
		}
		demotedGIDs = append(demotedGIDs, pg.groupID)
		newlyDemotedGIDs = append(newlyDemotedGIDs, pg.groupID)
		curTok = estimateMessagesExcluding(workMsgs, demotedIdx)
	}
	return demotedIdx, demotedGIDs, newlyDemotedOps, newlyDemotedGIDs
}

func (d *Driver) jointSolverAllowsDemoteLocked(
	st *sessionState, ce *sessionContextState, curTok int64, blockIDs []string, model string,
	turnGen uint64, round int, armMask contextelastic.ArmMask, caps contextelastic.HostCapabilities, now time.Time, hardRescue bool,
) bool {
	if d.ceConfig.Pricing == nil || ce.cacheState == contextelastic.CacheContinuityUnknown {
		return true
	}
	var removedTok int64
	ops := make([]contextelastic.BlockOp, 0, len(blockIDs))
	for _, bid := range blockIDs {
		if rec, ok := ce.inventory.Get(bid); ok {
			removedTok += rec.Meta.TokenEstimate
			ops = append(ops, contextelastic.BlockOp{
				Op: contextelastic.BlockOpDemote, BlockID: bid, ProtocolGroupID: rec.Meta.ProtocolGroupID,
				FromTier: rec.Meta.Tier, ToTier: contextelastic.TierL3, SourceVersion: rec.Meta.SourceVersion,
				BeforeTokens: rec.Meta.TokenEstimate, AfterTokens: 0, PreservesGroup: true,
				RestoreHandleID: rec.Meta.Scope.HandleID, Shortened: rec.Meta.Shortened,
			})
		}
	}
	snap := ce.buildSnapshotLocked(d.ceConfig, st, turnGen, round, contextelastic.TriggerPreRequest,
		fmt.Sprintf("jnt_%d_%d", turnGen, round), armMask, caps, now)
	res, err := contextelastic.NewJointSolver().Solve(contextelastic.JointSolveRequest{
		Snapshot: snap, Capabilities: caps, Pricing: d.ceConfig.Pricing, CurrentModel: model,
		CurrentContextTokens: curTok, Metering: d.ceConfig.Metering, CacheState: ce.cacheState,
		RemainingCalls: contextelastic.Int64Range{Min: 2, Max: 4}, NeedsHardWindowRescue: hardRescue,
		CoverageComplete: true, RestoreAvailable: true, CurrentTurn: max(uint64(1), turnGen),
		Options: []contextelastic.JointOption{{
			CandidateID: "cand_demote_group", Action: contextelastic.ActionDemote, BlockOps: ops,
			TokensRemoved: removedTok, Confidence: 1.0,
		}},
		Now: now,
	})
	return err == nil && res.Selected.Candidate.Action == contextelastic.ActionDemote
}

func (d *Driver) finalizeRoundProjectionLocked(
	st *sessionState, ce *sessionContextState, turnGen uint64, round, attempt int, model string,
	key ProjectionKey, armMask contextelastic.ArmMask, caps contextelastic.HostCapabilities, now time.Time,
	canonicalMessages, previewMsgs []chatMessage, baselineBytes, baselineTokens int64,
	admittedBlkIDs, demotedGIDs []string, newlyDemotedOps []contextelastic.BlockOp, newlyDemotedGIDs, skippedPartial []string,
) RoundProjection {
	snap := ce.buildSnapshotLocked(d.ceConfig, st, turnGen, round, contextelastic.TriggerPreRequest,
		fmt.Sprintf("pre_%d_%d_%d", turnGen, round, attempt), armMask, caps, now)
	action, reason := contextelastic.ActionKeep, contextelastic.ReasonNoChange
	if len(newlyDemotedOps) > 0 || len(demotedGIDs) > 0 {
		action, reason = contextelastic.ActionDemote, contextelastic.ReasonOK
	} else if len(admittedBlkIDs) > 0 {
		action, reason = contextelastic.ActionAdmit, contextelastic.ReasonOK
	}
	if d.ceConfig.Mode == contextelastic.ModeShadow {
		reason = contextelastic.ReasonShadowOnly
	}
	shadowOnly := !d.ceConfig.Mode.CanMutate()
	previewBytes := marshalMessagesBytes(model, previewMsgs)
	previewTokens := estimateMessagesTokens(previewMsgs)
	projID := contextelastic.OpaqueToken("proj", fmt.Sprintf("%s_t%d_r%d_s%d", ce.incarnation, turnGen, round, ce.sourceRev), false)
	beforeProjID := contextelastic.OpaqueToken("proj_base", fmt.Sprintf("%s_t%d_r%d_s%d", ce.incarnation, turnGen, round, ce.sourceRev), false)

	var decPtr *contextelastic.Decision
	var recPtr *contextelastic.EffectReceipt
	if snapDigest, sErr := snap.CanonicalDigest(); sErr == nil {
		if decID, idErr := contextelastic.ComputeDecisionID(snap.ScopeID, snap.EventID, snapDigest, snap.PolicyRevision, snap.Arm.Arm); idErr == nil {
			candAction := action
			if !armMask.AllowsAction(candAction) {
				candAction = contextelastic.ActionKeep
			}
			cand := contextelastic.Candidate{
				CandidateID: contextelastic.OpaqueToken("cand_proj", fmt.Sprintf("%d_%d", turnGen, round), false),
				Action: candAction, BlockOps: newlyDemotedOps,
				RetainedPrefix: contextelastic.Int64Range{Min: 0, Max: max(0, previewTokens)},
				PredictedFutureCalls: contextelastic.Int64Range{Min: 1, Max: 4},
				PredictedReuse: contextelastic.Int64Range{Min: 0, Max: max(0, previewTokens)},
				Confidence: 1.0,
				Preconditions: contextelastic.SafetyPreconditions{
					ExpectedPlanHead: snap.PlanHead, ExpectedAuthorityEpoch: snap.AuthorityEpoch,
					ExpectedTaskGeneration: snap.TaskGeneration, ExpectedWorkingSetRevision: snap.WorkingSetRevision,
					ExpectedBudgetRevision: snap.BudgetRevision, RequiresNonStreaming: true, RequiresCompleteToolGroups: true,
				},
				FallbackAction: contextelastic.ActionKeep, IsUnchanged: candAction == contextelastic.ActionKeep,
				RequiredCaps: contextelastic.RequiredCapabilitiesForAction(candAction),
			}
			dec := contextelastic.Decision{
				SchemaVersion: contextelastic.SchemaVersion, VocabularyVersion: contextelastic.VocabularyVersion,
				VocabularyDigest: contextelastic.VocabularyDigest(), DecisionID: decID, ScopeID: snap.ScopeID,
				EventID: snap.EventID, SnapshotID: snap.SnapshotID, SnapshotDigest: snapDigest,
				TriggerPoint: contextelastic.TriggerPreRequest, Mode: d.ceConfig.Mode, Arm: armMask,
				PolicyRevision: d.ceConfig.PolicyRevision, SelectedCandidate: cand,
				ReasonCodes: []contextelastic.ReasonCode{reason}, TargetWorkingSetRev: snap.WorkingSetRevision,
				Deadline: now.Add(30 * time.Second), RequiredCaps: cand.RequiredCaps, ShadowOnly: shadowOnly,
				Summary: contextelastic.RedactSummary(fmt.Sprintf("round=%d mode=%s base_tok=%d proj_tok=%d", round, d.ceConfig.Mode, baselineTokens, previewTokens), 160),
				CreatedAt: now,
			}
			if dec.Validate() == nil {
				decPtr = &dec
				ce.decisions = append(ce.decisions, dec)
				effState := contextelastic.EffectUnchanged
				if d.ceConfig.Mode.CanMutate() && (len(demotedGIDs) > 0 || len(admittedBlkIDs) > 0) {
					effState = contextelastic.EffectDispatched
				}
				rec := contextelastic.EffectReceipt{
					SchemaVersion: contextelastic.SchemaVersion, ReceiptID: contextelastic.OpaqueToken("rcpt", fmt.Sprintf("%s_%d", projID, attempt), false),
					DecisionID: dec.DecisionID, ScopeID: snap.ScopeID, Action: candAction, State: effState, Reason: reason,
					Mode: d.ceConfig.Mode, Arm: d.ceConfig.Arm, HostSurface: contextelastic.HostDirectBuilder,
					BeforeProjectionID: beforeProjID, AfterProjectionID: projID, BeforeTokens: baselineTokens, AfterTokens: previewTokens,
					BeforeBytes: baselineBytes, AfterBytes: previewBytes,
					LocalProjected: d.ceConfig.Mode.CanMutate() && (previewBytes != baselineBytes || len(newlyDemotedGIDs) > 0),
					Metering: d.ceConfig.Metering, Model: contextelastic.OpaqueToken("mdl", model, true),
					Source: "vertexmaas_direct_builder", ObservationHorizon: "round", RecordedAt: now,
				}
				if rec.Validate() == nil {
					recPtr = &rec
					ce.receipts = append(ce.receipts, rec)
				}
			}
		}
	}

	return RoundProjection{
		Key: key, ProjectionID: projID, Mode: d.ceConfig.Mode, Arm: d.ceConfig.Arm, ShadowOnly: shadowOnly,
		BaselineBytes: baselineBytes, ProjectedBytes: previewBytes, BaselineTokens: baselineTokens, ProjectedTokens: previewTokens,
		PreviewDeltaBytes: baselineBytes - previewBytes, PreviewDeltaTokens: baselineTokens - previewTokens,
		AdmittedBlocks: admittedBlkIDs, DemotedGroupIDs: demotedGIDs, SkippedPartialGroups: skippedPartial,
		Decision: decPtr, Receipt: recPtr,
	}
}

func (d *Driver) confirmRoundCompletion(convID string, turnGen uint64, round, attempt int, model string, proj RoundProjection, resp *chatCompletionResp) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ceConfig.Mode.OrDefault() == contextelastic.ModeOff {
		return
	}

	st := d.sessions[convID]
	if st == nil || st.turnGen != turnGen || st.killed {
		return
	}
	ce := d.ensureSessionContextStateLocked(st, nil)
	var actualUsage *contextelastic.UsageCounters
	if resp != nil && resp.Usage != nil {
		uc := contextelastic.UsageCounter{
			RuleVersion: contextelastic.NormalizationRuleVersion, ScopeID: ce.scopeID, SessionIncarnation: ce.incarnation,
			Model: contextelastic.OpaqueToken("mdl", model, true), Metering: d.ceConfig.Metering,
			PromptTokens: contextelastic.Int64Ptr(resp.Usage.PromptTokens), CompletionTokens: contextelastic.Int64Ptr(resp.Usage.CompletionTokens),
			CallCount: contextelastic.Int64Ptr(1), TotalsIncludeCached: contextelastic.BoolPtr(true), TotalsIncludeThinking: contextelastic.BoolPtr(true),
		}
		if resp.Usage.PromptTokensDetails != nil {
			uc.ProviderCacheObserved = true
			uc.CacheReadTokens = contextelastic.Int64Ptr(resp.Usage.PromptTokensDetails.CachedTokens)
			uc.CacheWriteTokens = contextelastic.Int64Ptr(0)
			if resp.Usage.PromptTokensDetails.CachedTokens > 0 {
				ce.cacheState = contextelastic.CacheContinuityWarm
			} else {
				ce.cacheState = contextelastic.CacheContinuityCold
			}
		} else {
			ce.cacheState = contextelastic.CacheContinuityUnknown
		}
		if resp.Usage.CompletionTokensDetails != nil {
			uc.ThinkingTokens = contextelastic.Int64Ptr(resp.Usage.CompletionTokensDetails.ReasoningTokens)
		}
		if norm, err := ce.normalizer.Normalize(uc); err == nil {
			ce.normalizedUsages = append(ce.normalizedUsages, norm)
			c := norm.ToUsageCounters()
			actualUsage = &c
			if cached, ok := ce.roundCache[proj.Key]; ok && cached != nil {
				nCopy := norm
				cached.meta.ObservedUsage = &nCopy
			}
		}
	}
	if proj.Receipt != nil {
		rcpt := proj.Receipt.Clone()
		rcpt.ActualUsage = actualUsage
		if d.ceConfig.Mode.CanMutate() && proj.Mutated {
			rcpt.State = contextelastic.EffectConfirmed
		} else {
			rcpt.State = contextelastic.EffectUnchanged
		}
		rcpt.RecordedAt = d.nowUTC()
		if d.ceRollout != nil && rcpt.Validate() == nil {
			_ = d.ceRollout.RecordConfirmedEffect(rcpt)
		}
		ce.receipts = append(ce.receipts, rcpt)
	}
}

// RestoreContextBlock restores exact-version evidence for sessionID while
// enforcing ZDR compliance, scope/purpose/expiry checks, and atomic group recovery.
func (d *Driver) RestoreContextBlock(ctx context.Context, sessionID string, req RestoreBlockRequest) (contextelastic.RestoreResult, error) {
	if err := d.liveReady(); err != nil {
		return contextelastic.RestoreResult{}, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return contextelastic.RestoreResult{}, err
		}
	}
	convID := strings.TrimSpace(sessionID)
	if convID == "" {
		return contextelastic.RestoreResult{}, errors.New("vertexmaas: sessionID is required")
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return contextelastic.RestoreResult{}, fmt.Errorf("vertexmaas: session %q not found", convID)
	}
	targetModel := firstNonEmpty(strings.TrimSpace(req.TargetModel), st.model, d.effectiveDefaultModel())
	if err := ValidateModelForConfig(targetModel, d.cfg); err != nil {
		return contextelastic.RestoreResult{}, err
	}
	if err := d.contextCapabilitiesLocked(convID).CheckAction(contextelastic.ActionRestore); err != nil {
		return contextelastic.RestoreResult{}, err
	}

	ce := d.ensureSessionContextStateLocked(st, nil)
	blockID := strings.TrimSpace(req.BlockID)
	if blockID == "" && strings.TrimSpace(req.HandleID) != "" {
		for _, rec := range ce.inventory.OrderedRecords() {
			if rec.Meta.Scope.HandleID == strings.TrimSpace(req.HandleID) {
				blockID = rec.Meta.BlockID
				break
			}
		}
	}
	if blockID == "" {
		return contextelastic.RestoreResult{Missing: true}, fmt.Errorf("%w: block_id or known handle_id required", contextelastic.ErrInvalidRecord)
	}
	rec, found := ce.inventory.Get(blockID)
	if !found {
		return contextelastic.RestoreResult{Missing: true}, fmt.Errorf("%w: unknown block %s", contextelastic.ErrInvalidRecord, blockID)
	}

	now := req.Now
	if now.IsZero() {
		now = d.nowUTC()
	}
	reason := req.Reason
	if !reason.Valid() {
		reason = contextelastic.ReasonRestoreRequested
	}

	nextInv, res, rErr := ce.inventory.Restore(contextelastic.RestoreRequest{
		Now: now, BlockID: blockID, ExpectedSourceVersion: req.ExpectedSourceVersion,
		Authz: contextelastic.AuthzContext{
			Now: now, CallerScopeID: firstNonEmpty(strings.TrimSpace(req.CallerScopeID), ce.scopeID),
			CallerRole: firstNonEmpty(strings.TrimSpace(req.CallerRole), ce.role),
			CallerPurpose: firstNonEmpty(strings.TrimSpace(req.CallerPurpose), rec.Meta.Scope.Purpose),
			HostZDR: d.ceConfig.ZeroRetention, HostNoStore: d.ceConfig.NoStore,
		},
		CurrentTurn: max(uint64(1), st.turnGen), Reason: reason,
	}, ce.backing)
	if nextInv != nil {
		ce.inventory = nextInv
	}
	if rErr != nil {
		return res, rErr
	}

	delete(ce.admittedViews, blockID)
	ce.restoredBlocks[blockID] = true
	if grp := ce.groups[rec.Meta.ProtocolGroupID]; grp != nil {
		grp.Demoted = false
		for _, sibID := range grp.BlockIDs {
			delete(ce.admittedViews, sibID)
			ce.restoredBlocks[sibID] = true
			if sibRec, ok := ce.inventory.Get(sibID); ok && sibRec.Meta.Tier != contextelastic.TierL1 && sibRec.Meta.Tier != contextelastic.TierL0 {
				sibRec.Meta.Tier = contextelastic.TierL1
				sibRec.Meta.Liveness = contextelastic.LivenessLive
				if updInv, pErr := ce.inventory.PutBlock(sibRec.Meta, sibRec.SourceKey); pErr == nil {
					ce.inventory = updInv
				}
			}
		}
	}
	ce.invalidateProjectionsLocked()

	rcpt := contextelastic.EffectReceipt{
		SchemaVersion: contextelastic.SchemaVersion,
		ReceiptID: contextelastic.OpaqueToken("rcpt_rst", fmt.Sprintf("%s_%d", blockID, ce.sourceRev), false),
		DecisionID: contextelastic.OpaqueToken("dec_rst", fmt.Sprintf("%s_%d", blockID, ce.sourceRev), false),
		ScopeID: ce.scopeID, Action: contextelastic.ActionRestore, State: contextelastic.EffectConfirmed, Reason: reason,
		Mode: d.ceConfig.Mode, Arm: d.ceConfig.Arm, HostSurface: contextelastic.HostDirectBuilder,
		BeforeTokens: rec.Meta.TokenEstimate, AfterTokens: res.Block.TokenEstimate, LocalProjected: true,
		Metering: d.ceConfig.Metering, Model: contextelastic.OpaqueToken("mdl", targetModel, true),
		RestoreCount: 1, Source: "vertexmaas_restore_resolver", ObservationHorizon: "restore", RecordedAt: now,
	}
	if rcpt.Validate() == nil {
		ce.receipts = append(ce.receipts, rcpt)
	}
	return res, nil
}

// MarkContextSourceUpdated marks older versions of sourceKey superseded and
// invalidates cached round projections for sessionID.
func (d *Driver) MarkContextSourceUpdated(sessionID, sourceKey string, newVersion uint64) ([]string, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[strings.TrimSpace(sessionID)]
	if !ok {
		return nil, fmt.Errorf("vertexmaas: session %q not found", sessionID)
	}
	ce := d.ensureSessionContextStateLocked(st, nil)
	cleanKey := contextelastic.OpaqueToken("src", sourceKey, true)
	if prev, ok := ce.sourceVersions[cleanKey]; ok && newVersion <= prev {
		newVersion = prev + 1
	}
	ce.sourceVersions[cleanKey] = max(1, newVersion)
	nextInv, superseded := ce.inventory.MarkSourceUpdated(cleanKey, newVersion)
	ce.inventory = nextInv
	_, _ = ce.liveness.OnFileUpdated(cleanKey, newVersion)
	ce.invalidateProjectionsLocked()
	return superseded, nil
}

// ContextElasticInspect returns a deep, public-safe snapshot of sessionID's
// Context Elasticity records, projections, and inventory.
func (d *Driver) ContextElasticInspect(sessionID string) (ContextSessionSnapshot, error) {
	if err := d.liveReady(); err != nil {
		return ContextSessionSnapshot{}, err
	}
	convID := strings.TrimSpace(sessionID)
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.sessions[convID]
	if !ok {
		return ContextSessionSnapshot{}, fmt.Errorf("vertexmaas: session %q not found", convID)
	}
	ce := d.ensureSessionContextStateLocked(st, nil)
	out := ContextSessionSnapshot{
		SessionID: st.id, ScopeID: ce.scopeID, Role: ce.role, SourceRev: ce.sourceRev, CacheState: ce.cacheState,
		Decisions: make([]contextelastic.Decision, len(ce.decisions)),
		Receipts: make([]contextelastic.EffectReceipt, len(ce.receipts)),
		AdmissionPreviews: slices.Clone(ce.admitPreviews),
		RoundProjections: make([]RoundProjection, 0, len(ce.roundOrder)),
		NormalizedUsages: slices.Clone(ce.normalizedUsages),
		InventoryRecords: ce.inventory.OrderedRecords(),
		CanonicalMsgCount: len(st.messages),
	}
	for i, dec := range ce.decisions {
		out.Decisions[i] = dec.Clone()
	}
	for i, rcpt := range ce.receipts {
		out.Receipts[i] = rcpt.Clone()
	}
	for _, k := range ce.roundOrder {
		if entry := ce.roundCache[k]; entry != nil {
			out.RoundProjections = append(out.RoundProjections, entry.clone().meta)
		}
	}
	for hid := range ce.handles {
		out.ActiveHandleIDs = append(out.ActiveHandleIDs, hid)
	}
	slices.Sort(out.ActiveHandleIDs)
	return out, nil
}

// EmergencyStopContextElastic immediately disables context elasticity mutations
// while preserving explicit authorized retrieval of registered handles.
func (d *Driver) EmergencyStopContextElastic(reason string) (contextelastic.EmergencyStopRecord, contextelastic.RollbackReconciliation, error) {
	if err := d.liveReady(); err != nil {
		return contextelastic.EmergencyStopRecord{}, contextelastic.RollbackReconciliation{}, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	var inFlight []contextelastic.EffectReceipt
	for _, st := range d.sessions {
		if st.ce == nil {
			continue
		}
		for _, r := range st.ce.receipts {
			if !r.State.IsTerminal() {
				inFlight = append(inFlight, r.Clone())
			}
		}
		st.ce.invalidateProjectionsLocked()
	}
	stopRec, rec, err := d.ceRollout.TriggerEmergencyStop(reason, inFlight, d.nowUTC())
	if err == nil {
		d.ceConfig.Mode = contextelastic.ModeOff
		d.ceConfig.Toggles = contextelastic.FeatureToggles{}
		d.ceConfig.PolicyRevision = stopRec.FencedPolicyRev
	}
	return stopRec, rec, err
}

func (d *Driver) shouldRetryChatCompletion(attempt int, err error) bool {
	cfg := d.contextElasticConfig()
	if cfg.MaxRequestRetries <= 0 || attempt >= cfg.MaxRequestRetries || err == nil {
		return false
	}
	msg := err.Error()
	for _, code := range cfg.RetryableHTTPStatuses {
		if code > 0 && strings.Contains(msg, fmt.Sprintf("HTTP %d:", code)) {
			return true
		}
	}
	if len(cfg.RetryableHTTPStatuses) == 0 {
		return strings.Contains(msg, "HTTP 502:") || strings.Contains(msg, "HTTP 503:") || strings.Contains(msg, "HTTP 504:")
	}
	return false
}

func (d *Driver) callChatCompletionsElastic(
	ctx context.Context, convID string, turnGen uint64, round int, model string, canonicalMessages []chatMessage, tools []chatTool,
) (*chatCompletionResp, RoundProjection, error) {
	var lastProj RoundProjection
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			if onRetry := d.contextElasticConfig().OnRetryAttempt; onRetry != nil {
				onRetry(convID, turnGen, round, attempt)
			}
		}
		outboundMsgs, proj, pErr := d.prepareRoundProjection(convID, turnGen, round, attempt, model, canonicalMessages)
		if pErr != nil {
			return nil, proj, pErr
		}
		lastProj = proj
		resp, err := d.callChatCompletions(ctx, model, outboundMsgs, tools)
		if err == nil {
			d.confirmRoundCompletion(convID, turnGen, round, attempt, model, proj, resp)
			return resp, proj, nil
		}
		if !d.shouldRetryChatCompletion(attempt, err) || ctx.Err() != nil {
			return nil, lastProj, err
		}
	}
}

func (ce *sessionContextState) buildSnapshotLocked(
	cfg ContextElasticConfig, st *sessionState, turnGen uint64, round int, trigger contextelastic.TriggerPoint,
	eventSuffix string, armMask contextelastic.ArmMask, caps contextelastic.HostCapabilities, now time.Time,
) contextelastic.ContextSnapshot {
	var activeTok int64
	activeCount := 0
	for _, r := range ce.inventory.OrderedRecords() {
		if r.Meta.Tier != contextelastic.TierL3 {
			activeCount++
			activeTok += r.Meta.TokenEstimate
		}
	}
	return contextelastic.ContextSnapshot{
		SchemaVersion: contextelastic.SchemaVersion, VocabularyVersion: contextelastic.VocabularyVersion,
		VocabularyDigest: contextelastic.VocabularyDigest(),
		SnapshotID: contextelastic.OpaqueToken("snap", fmt.Sprintf("%s_%s_%d", ce.incarnation, eventSuffix, ce.streamSeq), false),
		TriggerPoint: trigger,
		EventID: contextelastic.OpaqueToken("evt", fmt.Sprintf("%s_%s", ce.incarnation, eventSuffix), false),
		StreamSeq: max(uint64(1), ce.streamSeq), SessionIncarnation: ce.incarnation, ScopeID: ce.scopeID,
		TaskID: contextelastic.OpaqueToken("task", firstNonEmpty(st.activeTurnID, "turn_"+strconv.FormatUint(turnGen, 10)), true),
		TaskGeneration: max(uint64(1), turnGen), LogicalTurn: turnGen, ToolRound: uint64(round),
		NodePhase: "tool_round", PlanHead: "plan_vmaas_v1", AuthorityEpoch: 1,
		PolicyRevision: cfg.PolicyRevision, ModelRevision: cfg.ModelRevision, PriceRevision: cfg.PriceRevision,
		CapabilityRevision: caps.CapabilityRev, WorkingSetRevision: ce.inventory.Revision(), BudgetRevision: 1,
		Mode: cfg.Mode, Arm: armMask, Metering: cfg.Metering, HostSurface: contextelastic.HostDirectBuilder, Role: ce.role,
		ObservedCoveragePct: 100, ActiveBlockCount: activeCount, ActiveTokensEstimate: activeTok,
		HardWindowTokens: cfg.HardWindowTokens, ElasticTargetTokens: cfg.ElasticTargetTokens, ObservedAt: now, TrustedSource: true,
	}
}

func (ce *sessionContextState) groupEligibleForDemotionLocked(blockIDs []string, turnGen uint64) bool {
	turn := max(uint64(1), turnGen)
	for _, bid := range blockIDs {
		rec, ok := ce.inventory.Get(bid)
		if !ok || rec.Meta.Tier == contextelastic.TierL0 || rec.Meta.Liveness == contextelastic.LivenessPinned || len(rec.Meta.PinReasons) > 0 {
			return false
		}
		if !rec.Meta.RestoreAvailable || rec.Meta.Scope.ZeroRetention || rec.Meta.Scope.NoStore {
			return false
		}
		if (rec.ProtectUntilTurn > 0 && turn <= rec.ProtectUntilTurn) || ce.inventory.EvictionDisabled(rec.SourceKey) || ce.restoredBlocks[bid] {
			return false
		}
	}
	return true
}

func (ce *sessionContextState) ensureInventoryGroupCompleteLocked(gid string, blockIDs []string) {
	ensureCloneGroupComplete(ce.inventory, gid, blockIDs)
	if nextInv, err := ce.inventory.RegisterGroup(contextelastic.ProtocolGroup{
		GroupID: gid, BlockIDs: slices.Clone(blockIDs),
		ExpectedResponses: max(1, len(blockIDs)-1), ReceivedResponses: max(1, len(blockIDs)-1), Complete: true,
	}); err == nil {
		ce.inventory = nextInv
	}
}

func ensureCloneGroupComplete(inv *contextelastic.MemoryInventory, gid string, blockIDs []string) {
	_, _ = inv.RegisterGroup(contextelastic.ProtocolGroup{
		GroupID: gid, BlockIDs: slices.Clone(blockIDs),
		ExpectedResponses: max(1, len(blockIDs)-1), ReceivedResponses: max(1, len(blockIDs)-1), Complete: true,
	})
}

func firstNonNilGroup(a, b *trackedToolGroup) *trackedToolGroup {
	if a != nil {
		return a
	}
	return b
}

func findGroupByAsstIdx(groups map[string]*trackedToolGroup, asstIdx int) *trackedToolGroup {
	for _, g := range groups {
		if g != nil && g.AsstMsgIdx == asstIdx {
			return g
		}
	}
	return nil
}

type parsedToolGroup struct {
	groupID    string
	asstIdx    int
	msgIndices []int
	complete   bool
	consumed   bool
}

func parseCanonicalToolGroups(messages []chatMessage) (groups []parsedToolGroup, incomplete []string) {
	for i := 0; i < len(messages); i++ {
		msg := messages[i]
		if msg.Role != "assistant" || len(msg.ToolCalls) == 0 {
			continue
		}
		gid := fmt.Sprintf("parsed_grp_%d", i)
		expectedIDs := make(map[string]bool, len(msg.ToolCalls))
		validIDs := true
		for _, tc := range msg.ToolCalls {
			id := strings.TrimSpace(tc.ID)
			if id == "" || expectedIDs[id] {
				validIDs = false
				break
			}
			expectedIDs[id] = false
		}
		msgIndices := []int{i}
		j, paired, stray := i+1, 0, false
		for ; j < len(messages) && messages[j].Role == "tool"; j++ {
			msgIndices = append(msgIndices, j)
			tid := strings.TrimSpace(messages[j].ToolCallID)
			if seen, ok := expectedIDs[tid]; ok && !seen {
				expectedIDs[tid] = true
				paired++
			} else {
				stray = true
			}
		}
		complete := validIDs && !stray && paired == len(msg.ToolCalls)
		consumed := false
		for k := j; k < len(messages); k++ {
			if messages[k].Role == "assistant" {
				consumed = true
				break
			}
		}
		if !complete {
			incomplete = append(incomplete, gid)
		}
		groups = append(groups, parsedToolGroup{
			groupID: gid, asstIdx: i, msgIndices: msgIndices, complete: complete, consumed: consumed,
		})
		i = j - 1
	}
	return groups, incomplete
}

func validateAtomicPairing(messages []chatMessage) bool {
	for i := 0; i < len(messages); i++ {
		m := messages[i]
		if m.Role == "tool" {
			return false
		}
		if m.Role == "assistant" && len(m.ToolCalls) > 0 {
			expected := make(map[string]bool, len(m.ToolCalls))
			for _, tc := range m.ToolCalls {
				if strings.TrimSpace(tc.ID) == "" || expected[tc.ID] {
					return false
				}
				expected[tc.ID] = false
			}
			j, matched := i+1, 0
			for ; j < len(messages) && messages[j].Role == "tool"; j++ {
				if seen, ok := expected[messages[j].ToolCallID]; !ok || seen {
					return false
				}
				expected[messages[j].ToolCallID] = true
				matched++
			}
			if matched != len(m.ToolCalls) {
				return false
			}
			i = j - 1
		}
	}
	return true
}

func cloneChatMessages(msgs []chatMessage) []chatMessage {
	if msgs == nil {
		return nil
	}
	out := make([]chatMessage, len(msgs))
	for i, m := range msgs {
		out[i] = m
		out[i].ToolCalls = slices.Clone(m.ToolCalls)
	}
	return out
}

func canonicalChatMessageText(m chatMessage) string {
	var parts []string
	if s := extractMessageText(m.Content); s != "" {
		parts = append(parts, s)
	}
	if m.ReasoningContent != "" {
		parts = append(parts, m.ReasoningContent)
	}
	for _, tc := range m.ToolCalls {
		parts = append(parts, tc.Function.Name, tc.Function.Arguments)
	}
	return strings.Join(parts, "\n")
}

func estimateMessagesTokens(msgs []chatMessage) int64 {
	return estimateMessagesExcluding(msgs, nil)
}

func estimateMessagesExcluding(msgs []chatMessage, excluded map[int]bool) int64 {
	var total int64
	for i, m := range msgs {
		if excluded[i] {
			continue
		}
		total += contextelastic.EstimateTokens(canonicalChatMessageText(m)) + 4
	}
	return total
}

func filterMessagesExcluding(msgs []chatMessage, excluded map[int]bool) []chatMessage {
	if len(excluded) == 0 {
		return cloneChatMessages(msgs)
	}
	out := make([]chatMessage, 0, len(msgs))
	for i, m := range msgs {
		if excluded[i] {
			continue
		}
		cp := m
		cp.ToolCalls = slices.Clone(m.ToolCalls)
		out = append(out, cp)
	}
	return out
}

func marshalMessagesBytes(model string, msgs []chatMessage) int64 {
	b, err := json.Marshal(chatCompletionReq{Model: model, Messages: msgs})
	if err != nil {
		return 0
	}
	return int64(len(b))
}

func parseToolArgsMap(rawArgs string) map[string]any {
	trimmed := strings.TrimSpace(rawArgs)
	if trimmed == "" {
		return nil
	}
	var m map[string]any
	if json.Unmarshal([]byte(trimmed), &m) != nil {
		return nil
	}
	return m
}

func extractSourceHint(toolName string, args map[string]any, toolOut string) string {
	for _, key := range []string{"source_key", "path", "file", "file_path", "target", "task_name", "command"} {
		if s, ok := args[key].(string); ok && strings.TrimSpace(s) != "" {
			return toolName + ":" + strings.TrimSpace(s)
		}
	}
	sum := sha256.Sum256([]byte(toolOut))
	return toolName + ":" + hex.EncodeToString(sum[:8])
}

func classifyToolOutputForAdmission(
	toolName string, args map[string]any, toolOut string, isErr bool, prevVer uint64, prevDigest, curDigest string,
) (kind contextelastic.AdmissionKind, exactRequested bool) {
	for _, k := range []string{"exact_content", "raw", "exact"} {
		if b, ok := args[k].(bool); ok && b {
			exactRequested = true
		}
	}
	if strings.TrimSpace(toolOut) == "" {
		return contextelastic.AdmissionKindUnknown, exactRequested
	}
	var env map[string]any
	if json.Unmarshal([]byte(strings.TrimSpace(toolOut)), &env) == nil && env != nil {
		if rawKind, ok := env["kind"].(string); ok {
			switch strings.ToLower(strings.TrimSpace(rawKind)) {
			case "build_success":
				return contextelastic.AdmissionKindBuildSuccess, exactRequested
			case "failed_test":
				return contextelastic.AdmissionKindFailedTest, exactRequested
			case "unchanged_read":
				return contextelastic.AdmissionKindUnchangedRead, exactRequested
			case "board_delta":
				return contextelastic.AdmissionKindBoardDelta, exactRequested
			}
		}
		if _, hasEntries := env["entries"].([]any); hasEntries && strings.Contains(strings.ToLower(toolName), "board") {
			return contextelastic.AdmissionKindBoardDelta, exactRequested
		}
	}
	lowTool := strings.ToLower(strings.TrimSpace(toolName))
	if strings.Contains(toolOut, "--- FAIL:") || strings.Contains(toolOut, "\nFAIL\t") || strings.HasPrefix(strings.TrimSpace(toolOut), "FAIL\t") {
		return contextelastic.AdmissionKindFailedTest, exactRequested
	}
	if !isErr && isReadToolName(lowTool) && prevVer > 0 && prevDigest != "" && prevDigest == curDigest {
		return contextelastic.AdmissionKindUnchangedRead, exactRequested
	}
	if !isErr && (isBuildToolName(lowTool) || hasBuildIndicators(toolOut)) {
		return contextelastic.AdmissionKindBuildSuccess, exactRequested
	}
	return contextelastic.AdmissionKindUnknown, exactRequested
}

func isReadToolName(lowTool string) bool {
	return strings.Contains(lowTool, "read") || strings.Contains(lowTool, "view_file") || strings.Contains(lowTool, "open_file") || strings.Contains(lowTool, "cat")
}

func isBuildToolName(lowTool string) bool {
	return strings.Contains(lowTool, "build") || strings.Contains(lowTool, "compile") || strings.Contains(lowTool, "lint") || strings.Contains(lowTool, "check")
}

func hasBuildIndicators(out string) bool {
	if len(strings.Split(out, "\n")) < 4 {
		return false
	}
	lower := strings.ToLower(out)
	return strings.Contains(lower, "warning:") || strings.Contains(lower, "compiling ") || strings.Contains(lower, "building ") || strings.Contains(lower, "build succeeded")
}

func buildAdmissionRequest(
	kind contextelastic.AdmissionKind, hdl *contextelastic.ScopeHandle, toolOut string, exactReq, restoreAvail bool,
	blkID, grpID, prevBlkID string, prevVer, curVer uint64, prevDigest, curDigest string, inv *contextelastic.MemoryInventory, hardLimit int64,
) contextelastic.AdmissionRequest {
	req := contextelastic.AdmissionRequest{Kind: kind, Handle: hdl, RawFallback: toolOut}
	var obj map[string]any
	_ = json.Unmarshal([]byte(strings.TrimSpace(toolOut)), &obj)

	switch kind {
	case contextelastic.AdmissionKindBuildSuccess:
		in := &contextelastic.BuildSuccessInput{
			RawOutput: toolOut, Succeeded: true, ExactContentRequested: exactReq, RestoreAvailable: restoreAvail,
			Purpose: hdl.Purpose, HardLimitTokens: hardLimit, BlockID: blkID, ProtocolGroupID: grpID,
		}
		if obj != nil {
			if raw, ok := obj["raw_output"].(string); ok && raw != "" {
				in.RawOutput = raw
			}
			if s, ok := obj["succeeded"].(bool); ok {
				in.Succeeded = s
			}
			in.TargetLabel, _ = obj["target_label"].(string)
			in.StatusLabel, _ = obj["status_label"].(string)
			in.Warnings = stringSliceFromAny(obj["warnings"])
			in.OutputRefs = stringSliceFromAny(obj["output_refs"])
		}
		req.BuildSuccess = in

	case contextelastic.AdmissionKindFailedTest:
		in := &contextelastic.FailedTestInput{
			RawOutput: toolOut, ExactContentRequested: exactReq, RestoreAvailable: restoreAvail,
			Purpose: hdl.Purpose, HardLimitTokens: hardLimit, BlockID: blkID, ProtocolGroupID: grpID,
		}
		if obj != nil {
			if raw, ok := obj["raw_output"].(string); ok && raw != "" {
				in.RawOutput = raw
			}
			if p, ok := obj["passed_count"].(float64); ok {
				in.PassedCount = int(p)
			}
			if f, ok := obj["failed_count"].(float64); ok {
				in.FailedCount = int(f)
			}
			if s, ok := obj["skipped_count"].(float64); ok {
				in.SkippedCount = int(s)
			}
			if rawFails, ok := obj["failures"].([]any); ok {
				for _, rf := range rawFails {
					if m, ok := rf.(map[string]any); ok {
						if fid, _ := m["failure_id"].(string); fid != "" {
							ln, _ := m["line_number"].(float64)
							pkg, _ := m["package"].(string)
							sum, _ := m["summary"].(string)
							ex, _ := m["excerpt"].(string)
							in.Failures = append(in.Failures, contextelastic.TestFailure{
								FailureID: fid, Package: pkg, Summary: sum, Excerpt: ex, LineNumber: int(ln),
							})
						}
					}
				}
			}
		}
		req.FailedTest = in

	case contextelastic.AdmissionKindUnchangedRead:
		stillVisible := false
		if prevBlkID != "" && inv != nil {
			if rec, ok := inv.Get(prevBlkID); ok && rec.Meta.Tier != contextelastic.TierL3 {
				stillVisible = true
			}
		}
		req.UnchangedRead = &contextelastic.UnchangedReadInput{
			RawOutput: toolOut, PriorBlockID: prevBlkID, PriorVersion: prevVer, CurrentVersion: curVer,
			PriorDigest: prevDigest, CurrentDigest: curDigest, StillVisibleInWorkingSet: stillVisible,
			ExactContentRequested: exactReq, RestoreAvailable: restoreAvail, Purpose: hdl.Purpose,
			HardLimitTokens: hardLimit, BlockID: blkID, ProtocolGroupID: grpID,
		}

	case contextelastic.AdmissionKindBoardDelta:
		in := &contextelastic.BoardDeltaInput{
			RawOutput: toolOut, ExactContentRequested: exactReq, RestoreAvailable: restoreAvail,
			Purpose: hdl.Purpose, HardLimitTokens: hardLimit, BlockID: blkID, ProtocolGroupID: grpID,
		}
		if obj != nil {
			if b, err := json.Marshal(obj); err == nil {
				var decoded contextelastic.BoardDeltaInput
				if json.Unmarshal(b, &decoded) == nil && len(decoded.Entries) > 0 {
					decoded.RestoreAvailable, decoded.ExactContentRequested = restoreAvail, exactReq
					decoded.Purpose, decoded.HardLimitTokens = hdl.Purpose, hardLimit
					decoded.BlockID, decoded.ProtocolGroupID = blkID, grpID
					if decoded.RawOutput == "" {
						decoded.RawOutput = toolOut
					}
					in = &decoded
				}
			}
		}
		req.BoardDelta = in
	}
	return req
}

func stringSliceFromAny(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	var out []string
	for _, el := range arr {
		if s, ok := el.(string); ok && s != "" {
			out = append(out, s)
		}
	}
	return out
}

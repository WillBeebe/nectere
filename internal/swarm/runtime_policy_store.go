package swarm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// RuntimePolicyOverrideFileName is the DataDir file holding live hot-reloaded
// Jev taper and context compaction policy overrides that outlive stale process
// environment settings inherited from long-lived parent processes.
const RuntimePolicyOverrideFileName = "jev_runtime_policy.json"

var (
	runtimePolicyFileMu     sync.Mutex
	runtimePolicyFileTmpSeq atomic.Uint64
)

// DynamicModelPolicyPatch holds partial runtime overrides for DynamicModelPolicy.
// Every field is a pointer so omitted fields preserve the base env or prior patch.
type DynamicModelPolicyPatch struct {
	Mode                        *string  `json:"mode,omitempty"`
	ExperimentID                *string  `json:"experiment_id,omitempty"`
	MinConfThinking             *float64 `json:"min_conf_thinking,omitempty"`
	MinConfModel                *float64 `json:"min_conf_model,omitempty"`
	MinConfEscalate             *float64 `json:"min_conf_escalate,omitempty"`
	MinModelCallsBeforeTaper    *int     `json:"min_model_calls_before_taper,omitempty"`
	MinStepsBeforeTaper         *int     `json:"min_steps_before_taper,omitempty"`
	CheckIntervalCalls          *int     `json:"check_interval_calls,omitempty"`
	CheckIntervalSteps          *int     `json:"check_interval_steps,omitempty"`
	SwitchCooldownSec           *int     `json:"switch_cooldown_sec,omitempty"`
	MaxSwitchesPerGen           *int     `json:"max_switches_per_gen,omitempty"`
	SyncDecisionTimeoutMs       *int     `json:"sync_decision_timeout_ms,omitempty"`
	TreatmentPct                *int     `json:"treatment_pct,omitempty"`
	SafeStepGate                *bool    `json:"safe_step_gate,omitempty"`
	StartRoutingEnabled         *bool    `json:"start_routing_enabled,omitempty"`
	GraphPropagationEnabled     *bool    `json:"graph_propagation_enabled,omitempty"`
	AllowLiteTail               *bool    `json:"allow_lite_tail,omitempty"`
	ParentMidTaskComlinkEnabled *bool    `json:"parent_mid_task_comlink_enabled,omitempty"`
	CacheBreakEvenGate          *bool    `json:"cache_break_even_gate,omitempty"`
	SingleJumpOnCacheBust       *bool    `json:"single_jump_on_cache_bust,omitempty"`
	CrossTierEscalation         *bool    `json:"cross_tier_escalation,omitempty"`
	EscalationAllRoles          *bool    `json:"escalation_all_roles,omitempty"`
}

// ContextCompactPolicyPatch holds partial runtime overrides for ContextCompactPolicy.
// Every field is a pointer so omitted fields preserve the base env or prior patch.
type ContextCompactPolicyPatch struct {
	Mode                    *string  `json:"mode,omitempty"`
	ExperimentID            *string  `json:"experiment_id,omitempty"`
	CheckpointModel         *string  `json:"checkpoint_model,omitempty"`
	MinConfCompact          *float64 `json:"min_conf_compact,omitempty"`
	MinConfRotate           *float64 `json:"min_conf_rotate,omitempty"`
	MinWTUCtxTokens         *int64   `json:"min_wtu_ctx_tokens,omitempty"`
	MinCallCtxTokens        *int64   `json:"min_call_ctx_tokens,omitempty"`
	RotateBoundaryCtxTokens *int64   `json:"rotate_boundary_ctx_tokens,omitempty"`
	MinStepsSinceCheckpoint *int     `json:"min_steps_since_checkpoint,omitempty"`
	CheckIntervalSteps      *int     `json:"check_interval_steps,omitempty"`
	CooldownSec             *int     `json:"cooldown_sec,omitempty"`
	MaxCompactionsPerGen    *int     `json:"max_compactions_per_gen,omitempty"`
	CacheColdIdleSec        *int64   `json:"cache_cold_idle_sec,omitempty"`
	TreatmentPct            *int     `json:"treatment_pct,omitempty"`
	SyncTimeoutMs           *int     `json:"sync_timeout_ms,omitempty"`
	SafeStepGate            *bool    `json:"safe_step_gate,omitempty"`
	AllowCoordinatorShadow  *bool    `json:"allow_coordinator_shadow,omitempty"`
	AllowCoordinatorActuate *bool    `json:"allow_coordinator_actuate,omitempty"`
	CompactOnModelSwitch    *bool    `json:"compact_on_model_switch,omitempty"`
	OffloadCheckpointModel  *bool    `json:"offload_checkpoint_model,omitempty"`
	Adaptive                *bool    `json:"adaptive,omitempty"`
}

// RuntimePolicyOverride persists live runtime overrides for Jev taper and
// context compaction policies inside dag-runner's DataDir.
type RuntimePolicyOverride struct {
	UpdatedAtUTC string                     `json:"updated_at_utc,omitempty"`
	UpdatedBy    string                     `json:"updated_by,omitempty"`
	Taper        *DynamicModelPolicyPatch   `json:"taper,omitempty"`
	Compact      *ContextCompactPolicyPatch `json:"compact,omitempty"`
}

// RuntimePolicyOverridePath returns filepath.Join(dataDir, RuntimePolicyOverrideFileName),
// or "" when dataDir is blank.
func RuntimePolicyOverridePath(dataDir string) string {
	dir := strings.TrimSpace(dataDir)
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, RuntimePolicyOverrideFileName)
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// Clone returns a deep copy of p (nil stays nil).
func (p *DynamicModelPolicyPatch) Clone() *DynamicModelPolicyPatch {
	if p == nil {
		return nil
	}
	return &DynamicModelPolicyPatch{
		Mode:                        clonePtr(p.Mode),
		ExperimentID:                clonePtr(p.ExperimentID),
		MinConfThinking:             clonePtr(p.MinConfThinking),
		MinConfModel:                clonePtr(p.MinConfModel),
		MinConfEscalate:             clonePtr(p.MinConfEscalate),
		MinModelCallsBeforeTaper:    clonePtr(p.MinModelCallsBeforeTaper),
		MinStepsBeforeTaper:         clonePtr(p.MinStepsBeforeTaper),
		CheckIntervalCalls:          clonePtr(p.CheckIntervalCalls),
		CheckIntervalSteps:          clonePtr(p.CheckIntervalSteps),
		SwitchCooldownSec:           clonePtr(p.SwitchCooldownSec),
		MaxSwitchesPerGen:           clonePtr(p.MaxSwitchesPerGen),
		SyncDecisionTimeoutMs:       clonePtr(p.SyncDecisionTimeoutMs),
		TreatmentPct:                clonePtr(p.TreatmentPct),
		SafeStepGate:                clonePtr(p.SafeStepGate),
		StartRoutingEnabled:         clonePtr(p.StartRoutingEnabled),
		GraphPropagationEnabled:     clonePtr(p.GraphPropagationEnabled),
		AllowLiteTail:               clonePtr(p.AllowLiteTail),
		ParentMidTaskComlinkEnabled: clonePtr(p.ParentMidTaskComlinkEnabled),
		CacheBreakEvenGate:          clonePtr(p.CacheBreakEvenGate),
		SingleJumpOnCacheBust:       clonePtr(p.SingleJumpOnCacheBust),
		CrossTierEscalation:         clonePtr(p.CrossTierEscalation),
		EscalationAllRoles:          clonePtr(p.EscalationAllRoles),
	}
}

// IsEmpty reports whether p sets any override field.
func (p *DynamicModelPolicyPatch) IsEmpty() bool {
	if p == nil {
		return true
	}
	return p.Mode == nil &&
		p.ExperimentID == nil &&
		p.MinConfThinking == nil &&
		p.MinConfModel == nil &&
		p.MinConfEscalate == nil &&
		p.MinModelCallsBeforeTaper == nil &&
		p.MinStepsBeforeTaper == nil &&
		p.CheckIntervalCalls == nil &&
		p.CheckIntervalSteps == nil &&
		p.SwitchCooldownSec == nil &&
		p.MaxSwitchesPerGen == nil &&
		p.SyncDecisionTimeoutMs == nil &&
		p.TreatmentPct == nil &&
		p.SafeStepGate == nil &&
		p.StartRoutingEnabled == nil &&
		p.GraphPropagationEnabled == nil &&
		p.AllowLiteTail == nil &&
		p.ParentMidTaskComlinkEnabled == nil &&
		p.CacheBreakEvenGate == nil &&
		p.SingleJumpOnCacheBust == nil &&
		p.CrossTierEscalation == nil &&
		p.EscalationAllRoles == nil
}

// Clone returns a deep copy of p (nil stays nil).
func (p *ContextCompactPolicyPatch) Clone() *ContextCompactPolicyPatch {
	if p == nil {
		return nil
	}
	return &ContextCompactPolicyPatch{
		Mode:                    clonePtr(p.Mode),
		ExperimentID:            clonePtr(p.ExperimentID),
		CheckpointModel:         clonePtr(p.CheckpointModel),
		MinConfCompact:          clonePtr(p.MinConfCompact),
		MinConfRotate:           clonePtr(p.MinConfRotate),
		MinWTUCtxTokens:         clonePtr(p.MinWTUCtxTokens),
		MinCallCtxTokens:        clonePtr(p.MinCallCtxTokens),
		RotateBoundaryCtxTokens: clonePtr(p.RotateBoundaryCtxTokens),
		MinStepsSinceCheckpoint: clonePtr(p.MinStepsSinceCheckpoint),
		CheckIntervalSteps:      clonePtr(p.CheckIntervalSteps),
		CooldownSec:             clonePtr(p.CooldownSec),
		MaxCompactionsPerGen:    clonePtr(p.MaxCompactionsPerGen),
		CacheColdIdleSec:        clonePtr(p.CacheColdIdleSec),
		TreatmentPct:            clonePtr(p.TreatmentPct),
		SyncTimeoutMs:           clonePtr(p.SyncTimeoutMs),
		SafeStepGate:            clonePtr(p.SafeStepGate),
		AllowCoordinatorShadow:  clonePtr(p.AllowCoordinatorShadow),
		AllowCoordinatorActuate: clonePtr(p.AllowCoordinatorActuate),
		CompactOnModelSwitch:    clonePtr(p.CompactOnModelSwitch),
		OffloadCheckpointModel:  clonePtr(p.OffloadCheckpointModel),
		Adaptive:                clonePtr(p.Adaptive),
	}
}

// IsEmpty reports whether p sets any override field.
func (p *ContextCompactPolicyPatch) IsEmpty() bool {
	if p == nil {
		return true
	}
	return p.Mode == nil &&
		p.ExperimentID == nil &&
		p.CheckpointModel == nil &&
		p.MinConfCompact == nil &&
		p.MinConfRotate == nil &&
		p.MinWTUCtxTokens == nil &&
		p.MinCallCtxTokens == nil &&
		p.RotateBoundaryCtxTokens == nil &&
		p.MinStepsSinceCheckpoint == nil &&
		p.CheckIntervalSteps == nil &&
		p.CooldownSec == nil &&
		p.MaxCompactionsPerGen == nil &&
		p.CacheColdIdleSec == nil &&
		p.TreatmentPct == nil &&
		p.SyncTimeoutMs == nil &&
		p.SafeStepGate == nil &&
		p.AllowCoordinatorShadow == nil &&
		p.AllowCoordinatorActuate == nil &&
		p.CompactOnModelSwitch == nil &&
		p.OffloadCheckpointModel == nil && p.Adaptive == nil
}

// Clone returns a deep copy of o (nil stays nil).
func (o *RuntimePolicyOverride) Clone() *RuntimePolicyOverride {
	if o == nil {
		return nil
	}
	return &RuntimePolicyOverride{
		UpdatedAtUTC: o.UpdatedAtUTC,
		UpdatedBy:    o.UpdatedBy,
		Taper:        o.Taper.Clone(),
		Compact:      o.Compact.Clone(),
	}
}

// IsEmpty reports whether o has any non-empty taper or compact override.
func (o *RuntimePolicyOverride) IsEmpty() bool {
	if o == nil {
		return true
	}
	return o.Taper.IsEmpty() && o.Compact.IsEmpty()
}

func validateModeField(field string, p *string) error {
	if p == nil {
		return nil
	}
	norm := NormalizeTaperMode(*p)
	if norm == "" {
		return fmt.Errorf("%s must be one of %s, %s, %s, or %s (got %q)",
			field, TaperModeOff, TaperModeShadow, TaperModeAB, TaperModeActive, *p)
	}
	*p = norm
	return nil
}

func validateConfField(field string, p *float64) error {
	if p == nil {
		return nil
	}
	v := *p
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 || v > 1.0 {
		return fmt.Errorf("%s must be finite and in (0, 1] (got %v)", field, v)
	}
	return nil
}

func validatePositiveIntField(field string, p *int) error {
	if p == nil {
		return nil
	}
	if *p < 1 {
		return fmt.Errorf("%s must be >= 1 (got %d)", field, *p)
	}
	return nil
}

func validatePositiveInt64Field(field string, p *int64) error {
	if p == nil {
		return nil
	}
	if *p < 1 {
		return fmt.Errorf("%s must be >= 1 (got %d)", field, *p)
	}
	return nil
}

func validateTreatmentPctField(field string, p *int) error {
	if p == nil {
		return nil
	}
	if *p < 0 || *p > 100 {
		return fmt.Errorf("%s must be in [0, 100] (got %d)", field, *p)
	}
	return nil
}

// ValidateAndNormalizeDynamicModelPolicyPatch validates every supplied field in p
// and returns a canonicalized deep copy (nil if p is nil).
func ValidateAndNormalizeDynamicModelPolicyPatch(p *DynamicModelPolicyPatch) (*DynamicModelPolicyPatch, error) {
	if p == nil {
		return nil, nil
	}
	out := p.Clone()
	if err := validateModeField("taper.mode", out.Mode); err != nil {
		return nil, err
	}
	if out.ExperimentID != nil {
		clean, err := ValidateTaperExperimentID(*out.ExperimentID)
		if err != nil {
			return nil, fmt.Errorf("taper.experiment_id %w", err)
		}
		*out.ExperimentID = clean
	}
	for _, item := range []struct {
		name string
		val  *float64
	}{
		{"taper.min_conf_thinking", out.MinConfThinking},
		{"taper.min_conf_model", out.MinConfModel},
		{"taper.min_conf_escalate", out.MinConfEscalate},
	} {
		if err := validateConfField(item.name, item.val); err != nil {
			return nil, err
		}
	}
	for _, item := range []struct {
		name string
		val  *int
	}{
		{"taper.min_model_calls_before_taper", out.MinModelCallsBeforeTaper},
		{"taper.min_steps_before_taper", out.MinStepsBeforeTaper},
		{"taper.check_interval_calls", out.CheckIntervalCalls},
		{"taper.check_interval_steps", out.CheckIntervalSteps},
		{"taper.switch_cooldown_sec", out.SwitchCooldownSec},
		{"taper.max_switches_per_gen", out.MaxSwitchesPerGen},
		{"taper.sync_decision_timeout_ms", out.SyncDecisionTimeoutMs},
	} {
		if err := validatePositiveIntField(item.name, item.val); err != nil {
			return nil, err
		}
	}
	if err := validateTreatmentPctField("taper.treatment_pct", out.TreatmentPct); err != nil {
		return nil, err
	}
	return out, nil
}

// ValidateAndNormalizeContextCompactPolicyPatch validates every supplied field in p
// and returns a canonicalized deep copy (nil if p is nil).
func ValidateAndNormalizeContextCompactPolicyPatch(p *ContextCompactPolicyPatch) (*ContextCompactPolicyPatch, error) {
	if p == nil {
		return nil, nil
	}
	out := p.Clone()
	if err := validateModeField("compact.mode", out.Mode); err != nil {
		return nil, err
	}
	if out.ExperimentID != nil {
		trimmed := strings.TrimSpace(*out.ExperimentID)
		if trimmed == "" {
			return nil, errors.New("compact.experiment_id must be non-empty when supplied")
		}
		*out.ExperimentID = trimmed
	}
	if out.CheckpointModel != nil {
		trimmed := strings.TrimSpace(*out.CheckpointModel)
		*out.CheckpointModel = trimmed
	}
	for _, item := range []struct {
		name string
		val  *float64
	}{
		{"compact.min_conf_compact", out.MinConfCompact},
		{"compact.min_conf_rotate", out.MinConfRotate},
	} {
		if err := validateConfField(item.name, item.val); err != nil {
			return nil, err
		}
	}
	for _, item := range []struct {
		name string
		val  *int64
	}{
		{"compact.min_wtu_ctx_tokens", out.MinWTUCtxTokens},
		{"compact.min_call_ctx_tokens", out.MinCallCtxTokens},
		{"compact.rotate_boundary_ctx_tokens", out.RotateBoundaryCtxTokens},
		{"compact.cache_cold_idle_sec", out.CacheColdIdleSec},
	} {
		if err := validatePositiveInt64Field(item.name, item.val); err != nil {
			return nil, err
		}
	}
	for _, item := range []struct {
		name string
		val  *int
	}{
		{"compact.min_steps_since_checkpoint", out.MinStepsSinceCheckpoint},
		{"compact.check_interval_steps", out.CheckIntervalSteps},
		{"compact.cooldown_sec", out.CooldownSec},
		{"compact.max_compactions_per_gen", out.MaxCompactionsPerGen},
		{"compact.sync_timeout_ms", out.SyncTimeoutMs},
	} {
		if err := validatePositiveIntField(item.name, item.val); err != nil {
			return nil, err
		}
	}
	if err := validateTreatmentPctField("compact.treatment_pct", out.TreatmentPct); err != nil {
		return nil, err
	}
	return out, nil
}

// ValidateAndNormalizeRuntimePolicyOverride validates o and returns a canonicalized clone.
func ValidateAndNormalizeRuntimePolicyOverride(o *RuntimePolicyOverride) (*RuntimePolicyOverride, error) {
	if o == nil {
		return nil, nil
	}
	taper, err := ValidateAndNormalizeDynamicModelPolicyPatch(o.Taper)
	if err != nil {
		return nil, err
	}
	compact, err := ValidateAndNormalizeContextCompactPolicyPatch(o.Compact)
	if err != nil {
		return nil, err
	}
	if taper.IsEmpty() {
		taper = nil
	}
	if compact.IsEmpty() {
		compact = nil
	}
	return &RuntimePolicyOverride{
		UpdatedAtUTC: strings.TrimSpace(o.UpdatedAtUTC),
		UpdatedBy:    strings.TrimSpace(o.UpdatedBy),
		Taper:        taper,
		Compact:      compact,
	}, nil
}

func mergeField[T any](dst **T, src *T) {
	if src != nil {
		*dst = clonePtr(src)
	}
}

// MergeRuntimePolicyOverride overlays incoming onto existing while using
// curTaper/curCompact to detect mode transitions where treatment_pct was omitted,
// automatically updating treatment_pct to DefaultTreatmentPctForMode(newMode).
func MergeRuntimePolicyOverride(curTaper DynamicModelPolicy, curCompact ContextCompactPolicy, existing, incoming *RuntimePolicyOverride) (*RuntimePolicyOverride, error) {
	normExisting, err := ValidateAndNormalizeRuntimePolicyOverride(existing)
	if err != nil {
		return nil, err
	}
	normIncoming, err := ValidateAndNormalizeRuntimePolicyOverride(incoming)
	if err != nil {
		return nil, err
	}
	out := &RuntimePolicyOverride{}
	if normExisting != nil {
		out = normExisting.Clone()
	}
	if normIncoming == nil {
		return out, nil
	}

	if normIncoming.Taper != nil && !normIncoming.Taper.IsEmpty() {
		if out.Taper == nil {
			out.Taper = &DynamicModelPolicyPatch{}
		}
		in := normIncoming.Taper
		dst := out.Taper
		curMode := NormalizeTaperMode(curTaper.Mode)
		modeChanged := in.Mode != nil && *in.Mode != curMode
		mergeField(&dst.Mode, in.Mode)
		mergeField(&dst.ExperimentID, in.ExperimentID)
		mergeField(&dst.MinConfThinking, in.MinConfThinking)
		mergeField(&dst.MinConfModel, in.MinConfModel)
		mergeField(&dst.MinConfEscalate, in.MinConfEscalate)
		mergeField(&dst.MinModelCallsBeforeTaper, in.MinModelCallsBeforeTaper)
		mergeField(&dst.MinStepsBeforeTaper, in.MinStepsBeforeTaper)
		mergeField(&dst.CheckIntervalCalls, in.CheckIntervalCalls)
		mergeField(&dst.CheckIntervalSteps, in.CheckIntervalSteps)
		mergeField(&dst.SwitchCooldownSec, in.SwitchCooldownSec)
		mergeField(&dst.MaxSwitchesPerGen, in.MaxSwitchesPerGen)
		mergeField(&dst.SyncDecisionTimeoutMs, in.SyncDecisionTimeoutMs)
		if in.TreatmentPct != nil {
			mergeField(&dst.TreatmentPct, in.TreatmentPct)
		} else if modeChanged {
			tp := DefaultTreatmentPctForMode(*in.Mode)
			dst.TreatmentPct = &tp
		}
		mergeField(&dst.SafeStepGate, in.SafeStepGate)
		mergeField(&dst.StartRoutingEnabled, in.StartRoutingEnabled)
		mergeField(&dst.GraphPropagationEnabled, in.GraphPropagationEnabled)
		mergeField(&dst.AllowLiteTail, in.AllowLiteTail)
		mergeField(&dst.ParentMidTaskComlinkEnabled, in.ParentMidTaskComlinkEnabled)
		mergeField(&dst.CacheBreakEvenGate, in.CacheBreakEvenGate)
		mergeField(&dst.SingleJumpOnCacheBust, in.SingleJumpOnCacheBust)
		mergeField(&dst.CrossTierEscalation, in.CrossTierEscalation)
		mergeField(&dst.EscalationAllRoles, in.EscalationAllRoles)
	}

	if normIncoming.Compact != nil && !normIncoming.Compact.IsEmpty() {
		if out.Compact == nil {
			out.Compact = &ContextCompactPolicyPatch{}
		}
		in := normIncoming.Compact
		dst := out.Compact
		curMode := NormalizeTaperMode(curCompact.Mode)
		modeChanged := in.Mode != nil && *in.Mode != curMode
		mergeField(&dst.Mode, in.Mode)
		mergeField(&dst.ExperimentID, in.ExperimentID)
		mergeField(&dst.CheckpointModel, in.CheckpointModel)
		mergeField(&dst.MinConfCompact, in.MinConfCompact)
		mergeField(&dst.MinConfRotate, in.MinConfRotate)
		mergeField(&dst.MinWTUCtxTokens, in.MinWTUCtxTokens)
		mergeField(&dst.MinCallCtxTokens, in.MinCallCtxTokens)
		mergeField(&dst.RotateBoundaryCtxTokens, in.RotateBoundaryCtxTokens)
		mergeField(&dst.MinStepsSinceCheckpoint, in.MinStepsSinceCheckpoint)
		mergeField(&dst.CheckIntervalSteps, in.CheckIntervalSteps)
		mergeField(&dst.CooldownSec, in.CooldownSec)
		mergeField(&dst.MaxCompactionsPerGen, in.MaxCompactionsPerGen)
		mergeField(&dst.CacheColdIdleSec, in.CacheColdIdleSec)
		if in.TreatmentPct != nil {
			mergeField(&dst.TreatmentPct, in.TreatmentPct)
		} else if modeChanged {
			tp := DefaultTreatmentPctForMode(*in.Mode)
			dst.TreatmentPct = &tp
		}
		mergeField(&dst.SyncTimeoutMs, in.SyncTimeoutMs)
		mergeField(&dst.SafeStepGate, in.SafeStepGate)
		mergeField(&dst.AllowCoordinatorShadow, in.AllowCoordinatorShadow)
		mergeField(&dst.AllowCoordinatorActuate, in.AllowCoordinatorActuate)
		mergeField(&dst.CompactOnModelSwitch, in.CompactOnModelSwitch)
		mergeField(&dst.OffloadCheckpointModel, in.OffloadCheckpointModel)
		mergeField(&dst.Adaptive, in.Adaptive)
	}

	if strings.TrimSpace(normIncoming.UpdatedBy) != "" {
		out.UpdatedBy = normIncoming.UpdatedBy
	}
	if strings.TrimSpace(normIncoming.UpdatedAtUTC) != "" {
		out.UpdatedAtUTC = normIncoming.UpdatedAtUTC
	} else {
		out.UpdatedAtUTC = time.Now().UTC().Format(time.RFC3339)
	}
	return out, nil
}

// ApplyDynamicModelPolicyPatch overlays non-nil fields from patch onto base
// and returns the normalized policy.
func ApplyDynamicModelPolicyPatch(base DynamicModelPolicy, patch *DynamicModelPolicyPatch) DynamicModelPolicy {
	out := base
	if patch != nil {
		if patch.Mode != nil {
			out.Mode = *patch.Mode
		}
		if patch.ExperimentID != nil {
			out.ExperimentID = *patch.ExperimentID
		}
		if patch.MinConfThinking != nil {
			out.MinConfThinking = *patch.MinConfThinking
		}
		if patch.MinConfModel != nil {
			out.MinConfModel = *patch.MinConfModel
		}
		if patch.MinConfEscalate != nil {
			out.MinConfEscalate = *patch.MinConfEscalate
		}
		if patch.MinModelCallsBeforeTaper != nil {
			out.MinModelCallsBeforeTaper = *patch.MinModelCallsBeforeTaper
		}
		if patch.MinStepsBeforeTaper != nil {
			out.MinStepsBeforeTaper = *patch.MinStepsBeforeTaper
		}
		if patch.CheckIntervalCalls != nil {
			out.CheckIntervalCalls = *patch.CheckIntervalCalls
		}
		if patch.CheckIntervalSteps != nil {
			out.CheckIntervalSteps = *patch.CheckIntervalSteps
		}
		if patch.SwitchCooldownSec != nil {
			out.SwitchCooldownSec = *patch.SwitchCooldownSec
		}
		if patch.MaxSwitchesPerGen != nil {
			out.MaxSwitchesPerGen = *patch.MaxSwitchesPerGen
		}
		if patch.SyncDecisionTimeoutMs != nil {
			out.SyncDecisionTimeoutMs = *patch.SyncDecisionTimeoutMs
		}
		if patch.TreatmentPct != nil {
			out.TreatmentPct = *patch.TreatmentPct
		}
		if patch.SafeStepGate != nil {
			out.SafeStepGate = *patch.SafeStepGate
		}
		if patch.StartRoutingEnabled != nil {
			out.StartRoutingEnabled = *patch.StartRoutingEnabled
		}
		if patch.GraphPropagationEnabled != nil {
			out.GraphPropagationEnabled = *patch.GraphPropagationEnabled
		}
		if patch.AllowLiteTail != nil {
			out.AllowLiteTail = *patch.AllowLiteTail
		}
		if patch.ParentMidTaskComlinkEnabled != nil {
			out.ParentMidTaskComlinkEnabled = *patch.ParentMidTaskComlinkEnabled
		}
		if patch.CacheBreakEvenGate != nil {
			out.CacheBreakEvenGate = *patch.CacheBreakEvenGate
		}
		if patch.SingleJumpOnCacheBust != nil {
			out.SingleJumpOnCacheBust = *patch.SingleJumpOnCacheBust
		}
		if patch.CrossTierEscalation != nil {
			out.CrossTierEscalation = *patch.CrossTierEscalation
		}
		if patch.EscalationAllRoles != nil {
			out.EscalationAllRoles = *patch.EscalationAllRoles
		}
	}
	return NormalizeDynamicModelPolicy(out)
}

// ApplyContextCompactPolicyPatch overlays non-nil fields from patch onto base
// and returns the normalized policy.
func ApplyContextCompactPolicyPatch(base ContextCompactPolicy, patch *ContextCompactPolicyPatch) ContextCompactPolicy {
	out := base
	if patch != nil {
		if patch.Mode != nil {
			out.Mode = *patch.Mode
		}
		if patch.ExperimentID != nil {
			out.ExperimentID = *patch.ExperimentID
		}
		if patch.CheckpointModel != nil {
			out.CheckpointModel = *patch.CheckpointModel
		}
		if patch.MinConfCompact != nil {
			out.MinConfCompact = *patch.MinConfCompact
		}
		if patch.MinConfRotate != nil {
			out.MinConfRotate = *patch.MinConfRotate
		}
		if patch.MinWTUCtxTokens != nil {
			out.MinWTUCtxTokens = *patch.MinWTUCtxTokens
		}
		if patch.MinCallCtxTokens != nil {
			out.MinCallCtxTokens = *patch.MinCallCtxTokens
		}
		if patch.RotateBoundaryCtxTokens != nil {
			out.RotateBoundaryCtxTokens = *patch.RotateBoundaryCtxTokens
		}
		if patch.MinStepsSinceCheckpoint != nil {
			out.MinStepsSinceCheckpoint = *patch.MinStepsSinceCheckpoint
		}
		if patch.CheckIntervalSteps != nil {
			out.CheckIntervalSteps = *patch.CheckIntervalSteps
		}
		if patch.CooldownSec != nil {
			out.CooldownSec = *patch.CooldownSec
		}
		if patch.MaxCompactionsPerGen != nil {
			out.MaxCompactionsPerGen = *patch.MaxCompactionsPerGen
		}
		if patch.CacheColdIdleSec != nil {
			out.CacheColdIdleSec = *patch.CacheColdIdleSec
		}
		if patch.TreatmentPct != nil {
			out.TreatmentPct = *patch.TreatmentPct
		}
		if patch.SyncTimeoutMs != nil {
			out.SyncTimeoutMs = *patch.SyncTimeoutMs
		}
		if patch.SafeStepGate != nil {
			out.SafeStepGate = *patch.SafeStepGate
		}
		if patch.AllowCoordinatorShadow != nil {
			out.AllowCoordinatorShadow = *patch.AllowCoordinatorShadow
		}
		if patch.AllowCoordinatorActuate != nil {
			out.AllowCoordinatorActuate = *patch.AllowCoordinatorActuate
		}
		if patch.CompactOnModelSwitch != nil {
			out.CompactOnModelSwitch = *patch.CompactOnModelSwitch
		}
		if patch.Adaptive != nil {
			out.Adaptive = *patch.Adaptive
		}
		if patch.OffloadCheckpointModel != nil {
			out.OffloadCheckpointModel = *patch.OffloadCheckpointModel
		}
	}
	return NormalizeContextCompactPolicy(out)
}

func checkRuntimePolicyTarget(target string) error {
	info, err := os.Lstat(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink at %s", target)
	}
	if info.IsDir() {
		return fmt.Errorf("refusing directory at %s", target)
	}
	return nil
}

// LoadRuntimePolicyOverride reads and validates jev_runtime_policy.json from dataDir.
// If the file is missing or blank, it returns (nil, false, nil).
func LoadRuntimePolicyOverride(dataDir string) (*RuntimePolicyOverride, bool, error) {
	target := RuntimePolicyOverridePath(dataDir)
	if target == "" {
		return nil, false, nil
	}
	runtimePolicyFileMu.Lock()
	defer runtimePolicyFileMu.Unlock()

	if err := checkRuntimePolicyTarget(target); err != nil {
		return nil, false, err
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read runtime policy override: %w", err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, false, nil
	}
	var disk RuntimePolicyOverride
	if err := json.Unmarshal(raw, &disk); err != nil {
		return nil, true, fmt.Errorf("decode runtime policy override %s: %w", target, err)
	}
	norm, err := ValidateAndNormalizeRuntimePolicyOverride(&disk)
	if err != nil {
		return nil, true, fmt.Errorf("validate runtime policy override %s: %w", target, err)
	}
	if norm.IsEmpty() {
		return nil, false, nil
	}
	return norm, true, nil
}

// SaveRuntimePolicyOverride atomically persists validated ov to
// filepath.Join(dataDir, RuntimePolicyOverrideFileName) with mode 0600.
// Saving an empty or nil override removes the file cleanly.
func SaveRuntimePolicyOverride(dataDir string, ov *RuntimePolicyOverride) error {
	target := RuntimePolicyOverridePath(dataDir)
	if target == "" {
		return errors.New("save runtime policy override: data dir is required")
	}
	norm, err := ValidateAndNormalizeRuntimePolicyOverride(ov)
	if err != nil {
		return err
	}
	if norm.IsEmpty() {
		return ClearRuntimePolicyOverride(dataDir)
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		return fmt.Errorf("create runtime policy dir: %w", err)
	}
	if strings.TrimSpace(norm.UpdatedAtUTC) == "" {
		norm.UpdatedAtUTC = time.Now().UTC().Format(time.RFC3339)
	}
	payload, err := json.MarshalIndent(norm, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal runtime policy override: %w", err)
	}
	payload = append(payload, '\n')

	runtimePolicyFileMu.Lock()
	defer runtimePolicyFileMu.Unlock()

	if err := checkRuntimePolicyTarget(target); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), runtimePolicyFileTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create runtime policy temp: %w", err)
	}
	if _, werr := f.Write(payload); werr != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write runtime policy temp: %w", werr)
	}
	if cerr := f.Close(); cerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close runtime policy temp: %w", cerr)
	}
	if rerr := os.Rename(tmp, target); rerr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("rename runtime policy override: %w", rerr)
	}
	if chErr := os.Chmod(target, 0o600); chErr != nil {
		return fmt.Errorf("chmod runtime policy override: %w", chErr)
	}
	return nil
}

// ClearRuntimePolicyOverride removes jev_runtime_policy.json from dataDir if present.
func ClearRuntimePolicyOverride(dataDir string) error {
	target := RuntimePolicyOverridePath(dataDir)
	if target == "" {
		return nil
	}
	runtimePolicyFileMu.Lock()
	defer runtimePolicyFileMu.Unlock()

	if err := checkRuntimePolicyTarget(target); err != nil {
		return err
	}
	if err := os.Remove(target); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove runtime policy override: %w", err)
	}
	return nil
}

// EffectiveRuntimePolicies computes the active DynamicModelPolicy and ContextCompactPolicy
// by layering any persisted jev_runtime_policy.json from dataDir onto current env defaults.
func EffectiveRuntimePolicies(dataDir string) (DynamicModelPolicy, ContextCompactPolicy, *RuntimePolicyOverride, bool, error) {
	taper := DynamicModelPolicyFromEnv()
	compact := ContextCompactPolicyFromEnv()
	ov, exists, err := LoadRuntimePolicyOverride(dataDir)
	if err != nil {
		return taper, compact, nil, exists, err
	}
	if exists && ov != nil {
		taper = ApplyDynamicModelPolicyPatch(taper, ov.Taper)
		compact = ApplyContextCompactPolicyPatch(compact, ov.Compact)
	}
	return taper, compact, ov, exists, nil
}

// ApplyRuntimePolicyOverride loads env defaults layered with any persisted
// jev_runtime_policy.json in dataDir and installs them onto mgr.
func ApplyRuntimePolicyOverride(mgr *Manager, dataDir string) (DynamicModelPolicy, ContextCompactPolicy, *RuntimePolicyOverride, bool, error) {
	taper, compact, ov, exists, err := EffectiveRuntimePolicies(dataDir)
	if mgr != nil {
		mgr.SetDynamicModelPolicy(&taper)
		mgr.SetContextCompactPolicy(compact)
	}
	return taper, compact, ov, exists, err
}

// ApplyDynamicModelPolicyToActiveSwarms propagates pol to every active swarm
// that currently carries an explicit per-swarm DynamicModelPolicy override.
// Swarms whose DynamicModelPolicy is nil already read Manager.DynamicModelPolicy live.
func (m *Manager) ApplyDynamicModelPolicyToActiveSwarms(pol *DynamicModelPolicy) []string {
	if m == nil {
		return nil
	}
	var normPtr *DynamicModelPolicy
	if pol != nil {
		norm := NormalizeDynamicModelPolicy(*pol)
		normPtr = &norm
	}

	m.mu.RLock()
	candidates := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil {
			candidates = append(candidates, ls)
		}
	}
	m.mu.RUnlock()

	var updated []string
	for _, ls := range candidates {
		ls.mu.Lock()
		if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive && ls.aggregate.DynamicModelPolicy() != nil {
			ls.aggregate.SetDynamicModelPolicy(normPtr)
			m.markDirtyLocked(ls)
			updated = append(updated, ls.aggregate.SwarmID())
		}
		ls.mu.Unlock()
	}
	sort.Strings(updated)
	return updated
}

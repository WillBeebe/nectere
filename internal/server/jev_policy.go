package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type jevRuntimePolicyPostReq struct {
	Reset               bool                             `json:"reset"`
	ApplyToActiveSwarms bool                             `json:"apply_to_active_swarms"`
	UpdatedBy           string                           `json:"updated_by"`
	Taper               *swarm.DynamicModelPolicyPatch   `json:"taper"`
	Compact             *swarm.ContextCompactPolicyPatch `json:"compact"`
}

// JevRuntimePolicyResponse describes the effective live and env-default Jev
// taper and context compaction policies plus any persisted runtime override.
type JevRuntimePolicyResponse struct {
	Taper               swarm.DynamicModelPolicy     `json:"taper"`
	Compact             swarm.ContextCompactPolicy   `json:"compact"`
	EnvTaper            swarm.DynamicModelPolicy     `json:"env_taper"`
	EnvCompact          swarm.ContextCompactPolicy   `json:"env_compact"`
	Override            *swarm.RuntimePolicyOverride `json:"override,omitempty"`
	HasOverride         bool                         `json:"has_override"`
	Persisted           bool                         `json:"persisted"`
	PolicyPath          string                       `json:"policy_path,omitempty"`
	Reset               bool                         `json:"reset,omitempty"`
	ApplyToActiveSwarms bool                         `json:"apply_to_active_swarms,omitempty"`
	AppliedActiveSwarms int                          `json:"applied_active_swarms,omitempty"`
	UpdatedSwarmIDs     []string                     `json:"updated_swarm_ids,omitempty"`
}

// jevDynamicModelPolicyWire mirrors swarm.DynamicModelPolicy without omitempty
// on boolean/scalar toggles so HTTP JSON callers and CLI --json output observe
// explicit false values (e.g. cache_break_even_gate=false, escalation_all_roles=false).
type jevDynamicModelPolicyWire struct {
	Mode                        string  `json:"mode"`
	ExperimentID                string  `json:"experiment_id"`
	MinConfThinking             float64 `json:"min_conf_thinking"`
	MinConfModel                float64 `json:"min_conf_model"`
	MinConfEscalate             float64 `json:"min_conf_escalate"`
	MinModelCallsBeforeTaper    int     `json:"min_model_calls_before_taper"`
	MinStepsBeforeTaper         int     `json:"min_steps_before_taper"`
	CheckIntervalCalls          int     `json:"check_interval_calls"`
	CheckIntervalSteps          int     `json:"check_interval_steps"`
	SwitchCooldownSec           int     `json:"switch_cooldown_sec"`
	MaxSwitchesPerGen           int     `json:"max_switches_per_gen"`
	SyncDecisionTimeoutMs       int     `json:"sync_decision_timeout_ms"`
	TreatmentPct                int     `json:"treatment_pct"`
	SafeStepGate                bool    `json:"safe_step_gate"`
	StartRoutingEnabled         bool    `json:"start_routing_enabled"`
	GraphPropagationEnabled     bool    `json:"graph_propagation_enabled"`
	AllowLiteTail               bool    `json:"allow_lite_tail"`
	ParentMidTaskComlinkEnabled bool    `json:"parent_mid_task_comlink_enabled"`
	CacheBreakEvenGate          bool    `json:"cache_break_even_gate"`
	SingleJumpOnCacheBust       bool    `json:"single_jump_on_cache_bust"`
	CrossTierEscalation         bool    `json:"cross_tier_escalation"`
	EscalationAllRoles          bool    `json:"escalation_all_roles"`
}

func toJevDynamicModelPolicyWire(p swarm.DynamicModelPolicy) jevDynamicModelPolicyWire {
	return jevDynamicModelPolicyWire{
		Mode:                        p.Mode,
		ExperimentID:                p.ExperimentID,
		MinConfThinking:             p.MinConfThinking,
		MinConfModel:                p.MinConfModel,
		MinConfEscalate:             p.MinConfEscalate,
		MinModelCallsBeforeTaper:    p.MinModelCallsBeforeTaper,
		MinStepsBeforeTaper:         p.MinStepsBeforeTaper,
		CheckIntervalCalls:          p.CheckIntervalCalls,
		CheckIntervalSteps:          p.CheckIntervalSteps,
		SwitchCooldownSec:           p.SwitchCooldownSec,
		MaxSwitchesPerGen:           p.MaxSwitchesPerGen,
		SyncDecisionTimeoutMs:       p.SyncDecisionTimeoutMs,
		TreatmentPct:                p.TreatmentPct,
		SafeStepGate:                p.SafeStepGate,
		StartRoutingEnabled:         p.StartRoutingEnabled,
		GraphPropagationEnabled:     p.GraphPropagationEnabled,
		AllowLiteTail:               p.AllowLiteTail,
		ParentMidTaskComlinkEnabled: p.ParentMidTaskComlinkEnabled,
		CacheBreakEvenGate:          p.CacheBreakEvenGate,
		SingleJumpOnCacheBust:       p.SingleJumpOnCacheBust,
		CrossTierEscalation:         p.CrossTierEscalation,
		EscalationAllRoles:          p.EscalationAllRoles,
	}
}

// MarshalJSON ensures Taper and EnvTaper emit all policy booleans explicitly.
func (r JevRuntimePolicyResponse) MarshalJSON() ([]byte, error) {
	type wire struct {
		Taper               jevDynamicModelPolicyWire    `json:"taper"`
		Compact             swarm.ContextCompactPolicy   `json:"compact"`
		EnvTaper            jevDynamicModelPolicyWire    `json:"env_taper"`
		EnvCompact          swarm.ContextCompactPolicy   `json:"env_compact"`
		Override            *swarm.RuntimePolicyOverride `json:"override,omitempty"`
		HasOverride         bool                         `json:"has_override"`
		Persisted           bool                         `json:"persisted"`
		PolicyPath          string                       `json:"policy_path,omitempty"`
		Reset               bool                         `json:"reset,omitempty"`
		ApplyToActiveSwarms bool                         `json:"apply_to_active_swarms,omitempty"`
		AppliedActiveSwarms int                          `json:"applied_active_swarms,omitempty"`
		UpdatedSwarmIDs     []string                     `json:"updated_swarm_ids,omitempty"`
	}
	return json.Marshal(wire{
		Taper:               toJevDynamicModelPolicyWire(r.Taper),
		Compact:             r.Compact,
		EnvTaper:            toJevDynamicModelPolicyWire(r.EnvTaper),
		EnvCompact:          r.EnvCompact,
		Override:            r.Override,
		HasOverride:         r.HasOverride,
		Persisted:           r.Persisted,
		PolicyPath:          r.PolicyPath,
		Reset:               r.Reset,
		ApplyToActiveSwarms: r.ApplyToActiveSwarms,
		AppliedActiveSwarms: r.AppliedActiveSwarms,
		UpdatedSwarmIDs:     r.UpdatedSwarmIDs,
	})
}

func decodeStrictJSONBody(r *http.Request, dst any) error {
	if r == nil || r.Body == nil {
		return errors.New("request body is required")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return errors.New("request body is required")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func (s *Server) currentPolicyOverrideLocked() (*swarm.RuntimePolicyOverride, bool, error) {
	if dataDir := strings.TrimSpace(s.cfg.DataDir); dataDir != "" {
		return swarm.LoadRuntimePolicyOverride(dataDir)
	}
	if s.memPolicyOv == nil || s.memPolicyOv.IsEmpty() {
		return nil, false, nil
	}
	return s.memPolicyOv.Clone(), true, nil
}

func (s *Server) effectivePoliciesLocked(envTaper swarm.DynamicModelPolicy, envCompact swarm.ContextCompactPolicy, ov *swarm.RuntimePolicyOverride) (swarm.DynamicModelPolicy, swarm.ContextCompactPolicy) {
	if s.cfg.Swarms != nil {
		var taper swarm.DynamicModelPolicy
		if pol := s.cfg.Swarms.DynamicModelPolicy(); pol != nil {
			taper = *pol
		} else {
			taper = envTaper
		}
		return taper, s.cfg.Swarms.ContextCompactPolicy()
	}
	taper := envTaper
	compact := envCompact
	if ov != nil {
		taper = swarm.ApplyDynamicModelPolicyPatch(taper, ov.Taper)
		compact = swarm.ApplyContextCompactPolicyPatch(compact, ov.Compact)
	}
	return taper, compact
}

func (s *Server) buildJevPolicyResponseLocked(reset, applyActive bool, updatedSwarms []string) (JevRuntimePolicyResponse, error) {
	dataDir := strings.TrimSpace(s.cfg.DataDir)
	envTaper := swarm.DynamicModelPolicyFromEnv()
	envCompact := swarm.ContextCompactPolicyFromEnv()

	ov, hasOv, err := s.currentPolicyOverrideLocked()
	if err != nil {
		return JevRuntimePolicyResponse{}, err
	}
	taper, compact := s.effectivePoliciesLocked(envTaper, envCompact, ov)
	return JevRuntimePolicyResponse{
		Taper:               taper,
		Compact:             compact,
		EnvTaper:            envTaper,
		EnvCompact:          envCompact,
		Override:            ov,
		HasOverride:         hasOv && ov != nil && !ov.IsEmpty(),
		Persisted:           dataDir != "",
		PolicyPath:          swarm.RuntimePolicyOverridePath(dataDir),
		Reset:               reset,
		ApplyToActiveSwarms: applyActive,
		AppliedActiveSwarms: len(updatedSwarms),
		UpdatedSwarmIDs:     updatedSwarms,
	}, nil
}

func (s *Server) handleTelemetryJevPolicyGet(w http.ResponseWriter, r *http.Request) {
	s.policyMu.Lock()
	resp, err := s.buildJevPolicyResponseLocked(false, false, nil)
	s.policyMu.Unlock()
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTelemetryJevPolicyPost(w http.ResponseWriter, r *http.Request) {
	dataDir := strings.TrimSpace(s.cfg.DataDir)
	if s.cfg.Swarms == nil && dataDir == "" {
		writeErr(w, http.StatusServiceUnavailable, "swarm manager and data_dir unavailable")
		return
	}

	var req jevRuntimePolicyPostReq
	if err := decodeStrictJSONBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}

	hasPatch := !req.Taper.IsEmpty() || !req.Compact.IsEmpty()
	if !req.Reset && !hasPatch && !req.ApplyToActiveSwarms {
		writeErr(w, http.StatusBadRequest, "specify reset=true, a non-empty taper/compact patch, or apply_to_active_swarms=true")
		return
	}

	var incoming *swarm.RuntimePolicyOverride
	if hasPatch {
		var err error
		incoming, err = swarm.ValidateAndNormalizeRuntimePolicyOverride(&swarm.RuntimePolicyOverride{
			UpdatedBy: firstNonEmpty(req.UpdatedBy, "http"),
			Taper:     req.Taper,
			Compact:   req.Compact,
		})
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	s.policyMu.Lock()
	defer s.policyMu.Unlock()

	envTaper := swarm.DynamicModelPolicyFromEnv()
	envCompact := swarm.ContextCompactPolicyFromEnv()

	var (
		existing *swarm.RuntimePolicyOverride
		err      error
	)
	if !req.Reset {
		existing, _, err = s.currentPolicyOverrideLocked()
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
	}

	var (
		nextOv      *swarm.RuntimePolicyOverride
		nextTaper   swarm.DynamicModelPolicy
		nextCompact swarm.ContextCompactPolicy
	)

	switch {
	case req.Reset && !hasPatch:
		if dataDir != "" {
			if err := swarm.ClearRuntimePolicyOverride(dataDir); err != nil {
				logIfDiskError("clear_runtime_policy", err)
				writeErr(w, http.StatusInternalServerError, err.Error())
				return
			}
		} else {
			s.memPolicyOv = nil
		}
		nextTaper = envTaper
		nextCompact = envCompact
		if s.cfg.Swarms != nil {
			s.cfg.Swarms.SetDynamicModelPolicy(&nextTaper)
			s.cfg.Swarms.SetContextCompactPolicy(nextCompact)
		}
	case hasPatch:
		curTaper, curCompact := envTaper, envCompact
		if req.Reset {
			// Reset prior overrides before applying fresh patch cleanly onto env defaults.
			curTaper, curCompact = envTaper, envCompact
		} else {
			curTaper, curCompact = s.effectivePoliciesLocked(envTaper, envCompact, existing)
		}
		nextOv, err = swarm.MergeRuntimePolicyOverride(curTaper, curCompact, existing, incoming)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		nextTaper = swarm.ApplyDynamicModelPolicyPatch(envTaper, nextOv.Taper)
		nextCompact = swarm.ApplyContextCompactPolicyPatch(envCompact, nextOv.Compact)
		if dataDir != "" {
			if err := swarm.SaveRuntimePolicyOverride(dataDir, nextOv); err != nil {
				logIfDiskError("save_runtime_policy", err)
				writeErr(w, http.StatusInternalServerError, err.Error())
				return
			}
		} else {
			s.memPolicyOv = nextOv.Clone()
		}
		if s.cfg.Swarms != nil {
			s.cfg.Swarms.SetDynamicModelPolicy(&nextTaper)
			s.cfg.Swarms.SetContextCompactPolicy(nextCompact)
		}
	default:
		// req.ApplyToActiveSwarms == true without reset or new patch: push current live policy to active swarms.
		nextTaper, nextCompact = s.effectivePoliciesLocked(envTaper, envCompact, existing)
	}

	var updatedSwarms []string
	if req.ApplyToActiveSwarms && s.cfg.Swarms != nil {
		updatedSwarms = s.cfg.Swarms.ApplyDynamicModelPolicyToActiveSwarms(&nextTaper)
	}

	resp, err := s.buildJevPolicyResponseLocked(req.Reset, req.ApplyToActiveSwarms, updatedSwarms)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

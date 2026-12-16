package swarm

import (
	"context"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"weak"

	"github.com/WillBeebe/nectere/internal/decisions"
)

const (
	// DecisionTrafficSourceLive identifies normal production swarm traffic.
	DecisionTrafficSourceLive = "live"
	// DecisionTrafficSourceReplay identifies offline/HTTP replay traffic.
	DecisionTrafficSourceReplay = "replay"
	// DecisionTrafficSourceStress identifies synthetic stress, soak, or saturation traffic.
	DecisionTrafficSourceStress = "stress"

	// EnvDissentShadowTrial controls the shadow-only dissent_triage trial
	// (enabled by default). Set to "0", "false", "off", "no", or "active" to opt
	// out of the shadow-only trial, or "1", "true", "on", "yes", "shadow",
	// "shadow_only" to force shadow-only. Existing explicit active overrides
	// (such as NECTERE_JEV_ACTIVE_HOOKS containing dissent_triage or ForceActive=true)
	// continue to take precedence unless the runner or active-hooks env disables
	// dissent_triage.
	EnvDissentShadowTrial = "NECTERE_JEV_DISSENT_SHADOW_TRIAL"
	// EnvDecisionsDissentShadowTrial is the NECTERE_DECISIONS_* alias for EnvDissentShadowTrial.
	EnvDecisionsDissentShadowTrial = "NECTERE_DECISIONS_DISSENT_SHADOW_TRIAL"

	maxTrackedSwarmSources = 4096
)

// DecisionTrafficContext carries the fields used to classify whether a Decisions
// event comes from live, replay, or stress traffic before it touches live queues,
// quotas, or circuit breakers.
type DecisionTrafficContext struct {
	ExplicitSource string
	SwarmID        string
	Title          string
	GoalPurpose    string
	DecisionID     string
	RunID          string
	TaskName       string
	TaskCount      int
}

// DissentTriageTrialConfig configures the shadow-only dissent_triage trial
// (shadow-only by default) and explicit override flags on a Manager.
type DissentTriageTrialConfig struct {
	// ShadowOnly keeps dissent_triage in shadow-only evaluation (recording shadow
	// observations without emitting live coordinator board notices) unless overridden
	// by ForceActive or an explicit NECTERE_JEV_ACTIVE_HOOKS override.
	ShadowOnly bool `json:"shadow_only"`
	// ForceActive explicitly overrides the default shadow-only trial and ShadowOnly
	// so active dissent triage notices are enabled (still gated by runner.IsHookActive,
	// NECTERE_JEV_ACTIVE_HOOKS disables, DissentRejectMinConf, and routine rework suppression).
	ForceActive bool `json:"force_active"`
	// AllowRoutineReworkNotices is false by default so both jev_hooks and
	// decisions_bridge consistently suppress routine "rework" coordinator notices.
	AllowRoutineReworkNotices bool `json:"allow_routine_rework_notices,omitempty"`
	// AllowNonRejectNotices allows non-reject_or_abort actionable labels such as
	// escalate_witness to emit notices. False by default to keep both paths aligned
	// on reject_or_abort escalation notices unless explicitly opted in.
	AllowNonRejectNotices bool `json:"allow_non_reject_notices,omitempty"`
	// Configured reports whether SetDissentTriageTrialConfig was called explicitly.
	Configured bool `json:"configured,omitempty"`
}

// DecisionSourceCounters tracks Decisions funnel and outcome totals for a single
// traffic source ("live", "replay", or "stress") or (source, hook) bucket.
// Submitted counts accepted shadow queue submissions and dispatched evaluation
// requests; Evaluated counts evaluator calls including admitted shadow jobs.
type DecisionSourceCounters struct {
	Eligible           uint64 `json:"eligible"`
	Isolated           uint64 `json:"isolated"`
	Submitted          uint64 `json:"submitted"`
	Evaluated          uint64 `json:"evaluated"`
	Applied            uint64 `json:"applied"`
	CoordinatorNotices uint64 `json:"coordinator_notices"`
	SuppressedNotices  uint64 `json:"suppressed_notices"`
	ShadowOnly         uint64 `json:"shadow_only"`
	Labeled            uint64 `json:"labeled"`
	LabeledSuccess     uint64 `json:"labeled_success"`
	LabeledFailure     uint64 `json:"labeled_failure"`
	LabeledUnassigned  uint64 `json:"labeled_unassigned"`
}

// DecisionDissentTrialMetrics measures dissent_triage shadow submissions, actual
// evaluation calls, coordinator notices, and suppression rates per eligible dissent
// for one traffic source.
type DecisionDissentTrialMetrics struct {
	EligibleDissents        uint64  `json:"eligible_dissents"`
	ShadowSubmissions       uint64  `json:"shadow_submissions"`
	EvaluationCalls         uint64  `json:"evaluation_calls"`
	CoordinatorNotices      uint64  `json:"coordinator_notices"`
	SuppressedRoutineRework uint64  `json:"suppressed_routine_rework"`
	SuppressedShadowTrial   uint64  `json:"suppressed_shadow_trial"`
	SuppressedOtherAction   uint64  `json:"suppressed_other_action"`
	EvalCallsPerDissent     float64 `json:"eval_calls_per_dissent"`
	NoticesPerDissent       float64 `json:"notices_per_dissent"`
}

// DecisionsTelemetrySnapshot captures detached per-source funnel, isolation,
// outcome-label, and dissent_triage trial metrics for a Manager.
type DecisionsTelemetrySnapshot struct {
	BySource     map[string]DecisionSourceCounters            `json:"by_source"`
	BySourceHook map[string]map[string]DecisionSourceCounters `json:"by_source_hook"`
	DissentBySrc map[string]DecisionDissentTrialMetrics       `json:"dissent_by_source"`
	DissentTrial DissentTriageTrialConfig                     `json:"dissent_trial"`
}

type decisionsTelemetryStore struct {
	mu           sync.Mutex
	bySource     map[string]*DecisionSourceCounters
	bySourceHook map[string]map[string]*DecisionSourceCounters
	dissentBySrc map[string]*DecisionDissentTrialMetrics
}

func newDecisionsTelemetryStore() *decisionsTelemetryStore {
	return &decisionsTelemetryStore{
		bySource:     make(map[string]*DecisionSourceCounters),
		bySourceHook: make(map[string]map[string]*DecisionSourceCounters),
		dissentBySrc: make(map[string]*DecisionDissentTrialMetrics),
	}
}

func (s *decisionsTelemetryStore) ensureLocked(src, hook string) (*DecisionSourceCounters, *DecisionSourceCounters) {
	sc := s.bySource[src]
	if sc == nil {
		sc = &DecisionSourceCounters{}
		s.bySource[src] = sc
	}
	if hook == "" {
		return sc, nil
	}
	hm := s.bySourceHook[src]
	if hm == nil {
		hm = make(map[string]*DecisionSourceCounters)
		s.bySourceHook[src] = hm
	}
	hc := hm[hook]
	if hc == nil {
		hc = &DecisionSourceCounters{}
		hm[hook] = hc
	}
	return sc, hc
}

func (s *decisionsTelemetryStore) ensureDissentLocked(src string) *DecisionDissentTrialMetrics {
	dm := s.dissentBySrc[src]
	if dm == nil {
		dm = &DecisionDissentTrialMetrics{}
		s.dissentBySrc[src] = dm
	}
	return dm
}

func (s *decisionsTelemetryStore) snapshot(trial DissentTriageTrialConfig) DecisionsTelemetrySnapshot {
	out := DecisionsTelemetrySnapshot{
		BySource:     make(map[string]DecisionSourceCounters),
		BySourceHook: make(map[string]map[string]DecisionSourceCounters),
		DissentBySrc: make(map[string]DecisionDissentTrialMetrics),
		DissentTrial: trial,
	}
	if s == nil {
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for src, c := range s.bySource {
		out.BySource[src] = *c
	}
	for src, hm := range s.bySourceHook {
		cp := make(map[string]DecisionSourceCounters, len(hm))
		for hk, c := range hm {
			cp[hk] = *c
		}
		out.BySourceHook[src] = cp
	}
	for src, dm := range s.dissentBySrc {
		cp := *dm
		if cp.EligibleDissents > 0 {
			denom := float64(cp.EligibleDissents)
			cp.EvalCallsPerDissent = float64(cp.EvaluationCalls) / denom
			cp.NoticesPerDissent = float64(cp.CoordinatorNotices) / denom
		}
		out.DissentBySrc[src] = cp
	}
	return out
}

func (s *decisionsTelemetryStore) reset() {
	if s == nil {
		return
	}
	s.mu.Lock()
	clear(s.bySource)
	clear(s.bySourceHook)
	clear(s.dissentBySrc)
	s.mu.Unlock()
}

const (
	maxFariExactBytes    = 2048
	fariOverflowSentinel = "__fari_nonmatch__"
)

// fariExactASCIIToken validates printable ASCII inputs (0x20..0x7E) within Fari 2's
// 2,048-byte limit, mapping non-printable or over-long strings to a sentinel that
// reaches the Fari program's wildcard default row without encoding errors.
func fariExactASCIIToken(s string) string {
	if len(s) > maxFariExactBytes {
		return fariOverflowSentinel
	}
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return fariOverflowSentinel
		}
	}
	return s
}

// NormalizeDecisionTrafficSource normalizes a traffic source name to one of
// "live", "replay", or "stress", returning "" for unrecognized values.
func NormalizeDecisionTrafficSource(raw string) string {
	res, err := DecideTrafficSource(DecideTrafficSourceInput{
		Mode:   "normalize",
		Source: fariExactASCIIToken(strings.ToLower(strings.TrimSpace(raw))),
	})
	if err != nil || res.Result == "none" {
		return ""
	}
	return res.Result
}

func normalizeDecisionTrafficSource(raw string) string {
	res, err := DecideTrafficSource(DecideTrafficSourceInput{
		Mode:   "normalize_default",
		Source: fariExactASCIIToken(strings.ToLower(strings.TrimSpace(raw))),
	})
	if err != nil {
		return DecisionTrafficSourceLive
	}
	return res.Result
}

func isNonLiveDecisionSource(src string) bool {
	res, err := DecideTrafficSource(DecideTrafficSourceInput{
		Mode:   "non_live",
		Source: fariExactASCIIToken(strings.ToLower(strings.TrimSpace(src))),
	})
	return err == nil && res.Result == "yes"
}

// ClassifyDecisionTrafficSource classifies a Decisions event into "live",
// "replay", or "stress" before it consumes live queue, quota, or circuit-breaker
// capacity. Classification relies only on explicit source overrides, structured
// traffic markers (e.g. "[stress]", "[decisions:stress]", "traffic_source=stress"),
// and known synthetic/replay identifiers — never on task count thresholds or
// ordinary English words in project titles or goals.
func ClassifyDecisionTrafficSource(ctx DecisionTrafficContext) string {
	if explicit := NormalizeDecisionTrafficSource(ctx.ExplicitSource); explicit != "" {
		return explicit
	}
	if isReplayIdentifier(ctx.RunID, ctx.DecisionID, ctx.SwarmID) {
		return DecisionTrafficSourceReplay
	}
	if marker := parseExplicitTrafficMarker(ctx.Title); marker != "" {
		return marker
	}
	if marker := parseExplicitTrafficMarker(ctx.GoalPurpose); marker != "" {
		return marker
	}
	if isSyntheticStressIdentifier(ctx.RunID, ctx.DecisionID, ctx.SwarmID) {
		return DecisionTrafficSourceStress
	}
	return DecisionTrafficSourceLive
}

// Recognize the structured prefixes used by replay and synthetic runs.
// A project or task can freely mention these words elsewhere in its name.
func hasTrafficPrefix(value string, prefixes ...string) bool {
	id := strings.ToLower(strings.TrimSpace(value))
	for _, prefix := range prefixes {
		if rest, ok := strings.CutPrefix(id, prefix); ok &&
			(len(rest) == 0 || rest[0] == '-' || rest[0] == ':' || rest[0] == '_') {
			return true
		}
	}
	return false
}

func isReplayIdentifier(runID, decisionID, swarmID string) bool {
	return hasTrafficPrefix(runID, "replay") ||
		hasTrafficPrefix(decisionID, "replay", "jev-replay") ||
		hasTrafficPrefix(swarmID, "replay", "swm-replay", "sw-replay")
}

func isSyntheticStressIdentifier(runID, decisionID, swarmID string) bool {
	return hasTrafficPrefix(runID, "stress", "soak", "synthetic", "saturation", "conv-stress", "conv-soak") ||
		hasTrafficPrefix(decisionID, "stress", "jev-stress", "soak", "jev-soak", "synthetic", "jev-synthetic") ||
		hasTrafficPrefix(swarmID, "stress", "soak", "synthetic", "saturation", "wave2-soak",
			"swm-stress", "swm-soak", "swm-synthetic", "swm-saturation", "swm-wave2-soak",
			"sw-stress", "sw-soak", "sw-synthetic", "sw-saturation")
}

// parseExplicitTrafficMarker extracts an explicit structured traffic marker from
// text such as "[stress]", "[soak]", "[synthetic]", "[replay]", "[traffic:stress]",
// "[decisions:replay]", or "traffic_source=stress" / "decision_source=replay".
// Ordinary English words outside structured markers are ignored.
func parseExplicitTrafficMarker(text string) string {
	if strings.TrimSpace(text) == "" {
		return ""
	}
	low := strings.ToLower(text)

	// 1. Bracketed tags: [stress], [soak], [synthetic], [replay],
	//    [traffic:<src>], [decisions:<src>], [traffic_source:<src>], [decision_source:<src>].
	for i := 0; i < len(low); {
		open := strings.IndexByte(low[i:], '[')
		if open < 0 {
			break
		}
		open += i
		closeRel := strings.IndexByte(low[open+1:], ']')
		if closeRel < 0 {
			break
		}
		tag := strings.TrimSpace(low[open+1 : open+1+closeRel])
		if src := parseBracketTrafficTag(tag); src != "" {
			return src
		}
		i = open + 1 + closeRel + 1
	}

	// 2. Explicit key=value markers: traffic_source=<src>, decision_source=<src>, decisions_source=<src>.
	for _, key := range []string{"traffic_source=", "decision_source=", "decisions_source="} {
		searchFrom := 0
		for searchFrom < len(low) {
			idx := strings.Index(low[searchFrom:], key)
			if idx < 0 {
				break
			}
			pos := searchFrom + idx
			if pos > 0 && isAlphaNumOrUnderscore(low[pos-1]) {
				searchFrom = pos + len(key)
				continue
			}
			valStart := pos + len(key)
			valEnd := valStart
			for valEnd < len(low) && isMarkerValueChar(low[valEnd]) {
				valEnd++
			}
			if src := NormalizeDecisionTrafficSource(low[valStart:valEnd]); src != "" {
				return src
			}
			searchFrom = valEnd
		}
	}
	return ""
}

func parseBracketTrafficTag(tag string) string {
	switch tag {
	case DecisionTrafficSourceStress, "soak", "synthetic":
		return DecisionTrafficSourceStress
	case DecisionTrafficSourceReplay:
		return DecisionTrafficSourceReplay
	}
	for _, prefix := range []string{
		"traffic:", "traffic=",
		"traffic_source:", "traffic_source=",
		"decisions:", "decisions=",
		"decision_source:", "decision_source=",
		"decisions_source:", "decisions_source=",
	} {
		if strings.HasPrefix(tag, prefix) {
			return NormalizeDecisionTrafficSource(strings.TrimPrefix(tag, prefix))
		}
	}
	return ""
}

func isAlphaNumOrUnderscore(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'
}

func isMarkerValueChar(c byte) bool {
	return isAlphaNumOrUnderscore(c) || c == '-'
}

// SetSwarmDecisionSource explicitly pins swarmID to a Decisions traffic source
// ("live", "replay", or "stress"), or clears the override when source is empty.
func (m *Manager) SetSwarmDecisionSource(swarmID, source string) {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" {
		return
	}
	norm := NormalizeDecisionTrafficSource(source)
	st := m.getOrCreateDecisionsState()
	st.mu.Lock()
	if norm == "" {
		delete(st.swarmSourceOverrides, sid)
	} else {
		st.swarmSourceOverrides[sid] = norm
	}
	st.mu.Unlock()
}

// SwarmDecisionSource returns the resolved Decisions traffic source ("live",
// "replay", or "stress") for swarmID.
func (m *Manager) SwarmDecisionSource(swarmID string) string {
	return m.resolveDecisionTrafficSource(DecisionTrafficContext{SwarmID: strings.TrimSpace(swarmID)})
}

// SetIsolatedDecisionsRunner attaches (or clears when r == nil) an optional
// dedicated ShadowRunner for non-live ("replay" and "stress") traffic. Isolated
// non-live events never share queues, QPS limiters, or circuit breakers with the
// live Decisions runner. When nil, non-live traffic is suppressed before touching
// the live runner or remote evaluator.
func (m *Manager) SetIsolatedDecisionsRunner(r *decisions.ShadowRunner) {
	if m == nil {
		return
	}
	m.jevLifecycleMu.Lock()
	defer m.jevLifecycleMu.Unlock()

	if m.closing.Load() {
		m.stopIsolatedDecisionsStateLocked()
		return
	}
	if r == nil {
		m.stopIsolatedDecisionsStateLocked()
		return
	}

	st := m.getOrCreateDecisionsState()
	nextJev := newJevHookStateWithIsolation(m, r, true)
	st.mu.Lock()
	oldJev := st.isolatedJev
	st.isolatedRunner = r
	st.isolatedJev = nextJev
	st.mu.Unlock()
	if oldJev != nil {
		oldJev.stop()
	}
}

// IsolatedDecisionsRunner returns the optional isolated non-live ShadowRunner
// attached to m, or nil.
func (m *Manager) IsolatedDecisionsRunner() *decisions.ShadowRunner {
	iso, _ := m.snapshotIsolatedDecisions()
	return iso
}

func (m *Manager) stopIsolatedDecisionsStateLocked() {
	if m == nil {
		return
	}
	st := m.lookupDecisionsState()
	if st == nil {
		return
	}
	st.mu.Lock()
	oldJev := st.isolatedJev
	st.isolatedRunner = nil
	st.isolatedJev = nil
	st.mu.Unlock()
	if oldJev != nil {
		oldJev.stop()
	}
}

func (m *Manager) lookupDecisionsState() *managerDecisionsState {
	if m == nil {
		return nil
	}
	defer runtime.KeepAlive(m)
	wp := weak.Make(m)
	managerDecisionsMu.RLock()
	st := managerDecisions[wp]
	managerDecisionsMu.RUnlock()
	return st
}

func (m *Manager) snapshotIsolatedDecisions() (*decisions.ShadowRunner, *jevHookState) {
	st := m.lookupDecisionsState()
	if st == nil {
		return nil, nil
	}
	st.mu.RLock()
	iso := st.isolatedRunner
	isoJev := st.isolatedJev
	st.mu.RUnlock()
	return iso, isoJev
}

func (m *Manager) hasIsolatedJev() bool {
	_, isoJev := m.snapshotIsolatedDecisions()
	return isoJev != nil
}

// SetDissentTriageTrialConfig sets explicit dissent_triage trial and override
// policy on m. Passing a zero-value DissentTriageTrialConfig resets to default
// environment-driven resolution.
func (m *Manager) SetDissentTriageTrialConfig(cfg DissentTriageTrialConfig) {
	if m == nil {
		return
	}
	st := m.getOrCreateDecisionsState()
	st.mu.Lock()
	if !cfg.ShadowOnly && !cfg.ForceActive && !cfg.AllowRoutineReworkNotices && !cfg.AllowNonRejectNotices && !cfg.Configured {
		st.dissentTrial = DissentTriageTrialConfig{}
	} else {
		cfg.Configured = true
		st.dissentTrial = cfg
	}
	st.mu.Unlock()
}

// DissentTriageTrialConfig returns the effective dissent_triage trial configuration on m.
// When SetDissentTriageTrialConfig has not been called explicitly, ShadowOnly reflects
// the default shadow-only trial policy after applying any environment overrides.
func (m *Manager) DissentTriageTrialConfig() DissentTriageTrialConfig {
	raw := m.storedDissentTriageTrialConfig()
	if raw.Configured {
		return raw
	}
	return defaultDissentTriageTrialConfig()
}

func (m *Manager) storedDissentTriageTrialConfig() DissentTriageTrialConfig {
	st := m.lookupDecisionsState()
	if st == nil {
		return DissentTriageTrialConfig{}
	}
	st.mu.RLock()
	cfg := st.dissentTrial
	st.mu.RUnlock()
	return cfg
}

func defaultDissentTriageTrialConfig() DissentTriageTrialConfig {
	hooksEnv := readActiveHooksEnv()
	if hooksEnv.set {
		return DissentTriageTrialConfig{ShadowOnly: !hooksEnv.dissentActive}
	}
	if trialEnv := readDissentShadowTrialEnv(); trialEnv.set {
		return DissentTriageTrialConfig{ShadowOnly: trialEnv.shadowOnly}
	}
	return DissentTriageTrialConfig{ShadowOnly: true}
}

// DecisionsTelemetry returns a detached snapshot of Decisions funnel counters,
// outcome-label accounting by source, and dissent_triage trial metrics.
func (m *Manager) DecisionsTelemetry() DecisionsTelemetrySnapshot {
	trial := m.DissentTriageTrialConfig()
	st := m.lookupDecisionsState()
	if st == nil {
		return DecisionsTelemetrySnapshot{
			BySource:     make(map[string]DecisionSourceCounters),
			BySourceHook: make(map[string]map[string]DecisionSourceCounters),
			DissentBySrc: make(map[string]DecisionDissentTrialMetrics),
			DissentTrial: trial,
		}
	}
	st.mu.RLock()
	tel := st.telemetry
	st.mu.RUnlock()
	return tel.snapshot(trial)
}

// ResetDecisionsTelemetry clears in-memory Decisions telemetry counters on m.
func (m *Manager) ResetDecisionsTelemetry() {
	st := m.lookupDecisionsState()
	if st == nil {
		return
	}
	st.mu.RLock()
	tel := st.telemetry
	st.mu.RUnlock()
	tel.reset()
}

// flushDecisionAdvisories waits for any in-flight decisions_bridge async
// advisory goroutines to finish (used by tests to inspect post-eval metrics).
func (m *Manager) flushDecisionAdvisories(ctx context.Context) error {
	st := m.lookupDecisionsState()
	if st == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	done := make(chan struct{})
	go func() {
		st.advisoryWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) cacheDetectedSwarmSource(swarmID, src string) {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" || !isNonLiveDecisionSource(src) {
		return
	}
	st := m.getOrCreateDecisionsState()
	st.mu.Lock()
	if len(st.swarmDetectedSources) >= maxTrackedSwarmSources {
		clear(st.swarmDetectedSources)
	}
	st.swarmDetectedSources[sid] = src
	st.mu.Unlock()
}

func (m *Manager) lookupSwarmSourceState(swarmID string) (explicit, detected string) {
	sid := strings.TrimSpace(swarmID)
	if m == nil || sid == "" {
		return "", ""
	}
	st := m.lookupDecisionsState()
	if st == nil {
		return "", ""
	}
	st.mu.RLock()
	explicit = st.swarmSourceOverrides[sid]
	detected = st.swarmDetectedSources[sid]
	st.mu.RUnlock()
	return explicit, detected
}

// classifySwarmDecisionTrafficLocked reads only swarm metadata while holding
// ls.mu. Per-request replay markers never change the swarm's traffic class.
func (m *Manager) classifySwarmDecisionTrafficLocked(ls *liveSwarm) string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return DecisionTrafficSourceLive
	}
	sid := ls.aggregate.SwarmID()
	explicit, detected := m.lookupSwarmSourceState(sid)
	if explicit != "" {
		return explicit
	}
	if detected != "" {
		return detected
	}
	src := ClassifyDecisionTrafficSource(DecisionTrafficContext{
		SwarmID:     sid,
		Title:       ls.aggregate.Title(),
		GoalPurpose: ls.aggregate.GoalPurpose(),
	})
	m.cacheDetectedSwarmSource(sid, src)
	return src
}

// resolveDecisionTrafficSource is called off-lock. Preserve event-level
// isolation even when the same swarm also handles ordinary live requests.
func (m *Manager) resolveDecisionTrafficSource(ctx DecisionTrafficContext) string {
	if source := NormalizeDecisionTrafficSource(ctx.ExplicitSource); source != "" {
		return source
	}
	sid := strings.TrimSpace(ctx.SwarmID)
	if m == nil || sid == "" {
		return ClassifyDecisionTrafficSource(ctx)
	}
	explicit, detected := m.lookupSwarmSourceState(sid)
	if explicit != "" {
		return explicit
	}
	if source := ClassifyDecisionTrafficSource(DecisionTrafficContext{RunID: ctx.RunID, DecisionID: ctx.DecisionID}); isNonLiveDecisionSource(source) {
		return source
	}
	if detected != "" {
		return detected
	}
	if ctx.Title == "" || ctx.GoalPurpose == "" {
		m.mu.RLock()
		ls := m.swarms[sid]
		m.mu.RUnlock()
		if ls != nil {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() {
				if ctx.Title == "" {
					ctx.Title = ls.aggregate.Title()
				}
				if ctx.GoalPurpose == "" {
					ctx.GoalPurpose = ls.aggregate.GoalPurpose()
				}
			}
			ls.mu.RUnlock()
		}
	}
	source := ClassifyDecisionTrafficSource(ctx)
	m.cacheDetectedSwarmSource(sid, source)
	return source
}

// taperRunnerLocked selects the same lane for synchronous model routing and
// its deferred outcomes as the asynchronous swarm hooks. The caller holds ls.mu.
func (m *Manager) taperRunnerLocked(ls *liveSwarm) (*decisions.ShadowRunner, string) {
	runner := m.JevRunner()
	if runner == nil {
		return nil, ""
	}
	source := m.classifySwarmDecisionTrafficLocked(ls)
	if isNonLiveDecisionSource(source) {
		return m.IsolatedDecisionsRunner(), source
	}
	return runner, source
}

func (m *Manager) recordTaperEvaluation(source, hook string) {
	m.recordDecisionEligible(source, hook, 1)
	if isNonLiveDecisionSource(source) {
		m.recordDecisionIsolated(source, hook, 1)
	}
	m.recordDecisionSubmitted(source, hook, false)
	m.recordDecisionEvaluationCalls(source, hook, 1)
}

func (m *Manager) resolveJevTargetStateLocked(ls *liveSwarm) (*jevHookState, string) {
	src := m.classifySwarmDecisionTrafficLocked(ls)
	if m == nil {
		return nil, src
	}
	if isNonLiveDecisionSource(src) {
		_, isoJev := m.snapshotIsolatedDecisions()
		return isoJev, src
	}
	return m.jevState.Load(), src
}

func (m *Manager) resolveJevTargetState(ctx DecisionTrafficContext) (*jevHookState, string) {
	src := m.resolveDecisionTrafficSource(ctx)
	if m == nil {
		return nil, src
	}
	if isNonLiveDecisionSource(src) {
		_, isoJev := m.snapshotIsolatedDecisions()
		return isoJev, src
	}
	return m.jevState.Load(), src
}

func (m *Manager) hasAnyJevHookState() bool {
	if m == nil {
		return false
	}
	return m.jevState.Load() != nil || m.hasIsolatedJev()
}

type dissentTriageExecMode uint8

const (
	dissentModeDisabled dissentTriageExecMode = iota
	dissentModeShadowOnly
	dissentModeActive
)

type activeHooksEnvState struct {
	set           bool
	dissentActive bool
}

func firstNonEmptyDecisionEnv(keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return ""
}

func readActiveHooksEnv() activeHooksEnvState {
	raw := firstNonEmptyDecisionEnv(decisions.EnvActiveHooks, "NECTERE_DECISIONS_ACTIVE_HOOKS")
	if raw == "" {
		return activeHooksEnvState{}
	}
	low := strings.ToLower(strings.TrimSpace(raw))
	switch low {
	case "off", "none", "disabled", "false", "0", decisions.ModeShadow:
		return activeHooksEnvState{set: true, dissentActive: false}
	}
	for _, part := range strings.Split(low, ",") {
		if strings.TrimSpace(part) == decisions.HookDissentTriage {
			return activeHooksEnvState{set: true, dissentActive: true}
		}
	}
	return activeHooksEnvState{set: true, dissentActive: false}
}

type dissentShadowTrialEnvState struct {
	set        bool
	shadowOnly bool
}

func readDissentShadowTrialEnv() dissentShadowTrialEnvState {
	raw := firstNonEmptyDecisionEnv(EnvDissentShadowTrial, EnvDecisionsDissentShadowTrial)
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "on", "yes", "shadow", "shadow_only":
		return dissentShadowTrialEnvState{set: true, shadowOnly: true}
	case "0", "false", "off", "no", "active":
		return dissentShadowTrialEnvState{set: true, shadowOnly: false}
	default:
		return dissentShadowTrialEnvState{}
	}
}

func (m *Manager) resolveDissentTriageMode(runner *decisions.ShadowRunner, remote RemoteDecisionEvaluator) (dissentTriageExecMode, bool) {
	if runner == nil && remote == nil {
		return dissentModeDisabled, false
	}
	if runner != nil && !runner.IsHookActive(decisions.HookDissentTriage) {
		return dissentModeShadowOnly, m.DissentTriageTrialConfig().ShadowOnly
	}
	hooksEnv := readActiveHooksEnv()
	if hooksEnv.set && !hooksEnv.dissentActive {
		return dissentModeShadowOnly, false
	}

	var cfg DissentTriageTrialConfig
	if m != nil {
		cfg = m.storedDissentTriageTrialConfig()
	}
	if cfg.Configured {
		if cfg.ForceActive {
			return dissentModeActive, false
		}
		if cfg.ShadowOnly {
			if hooksEnv.set && hooksEnv.dissentActive {
				return dissentModeActive, false
			}
			return dissentModeShadowOnly, true
		}
	}
	if hooksEnv.set && hooksEnv.dissentActive {
		return dissentModeActive, false
	}
	if trialEnv := readDissentShadowTrialEnv(); trialEnv.set {
		if !trialEnv.shadowOnly {
			return dissentModeActive, false
		}
		return dissentModeShadowOnly, true
	}
	// The default runner excludes dissent_triage. A runner reaching this
	// point opted in through Config.ActiveHooks, even without an env var.
	if runner != nil {
		return dissentModeActive, false
	}
	return dissentModeShadowOnly, true
}

func resolveDissentRejectMinConf(runner *decisions.ShadowRunner) float64 {
	if runner != nil {
		return runner.DissentRejectMinConf()
	}
	if raw := firstNonEmptyDecisionEnv(decisions.EnvDissentRejectMinConf, "NECTERE_DECISIONS_DISSENT_REJECT_MIN_CONF"); raw != "" {
		if c, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(c) && !math.IsInf(c, 0) && c > 0 && c <= 1 {
			return c
		}
	}
	return decisions.DefaultDissentRejectMinConf
}

func resolveDAGReflexMinConf(runner *decisions.ShadowRunner) float64 {
	if runner != nil {
		return runner.DAGReflexMinConf()
	}
	if raw := firstNonEmptyDecisionEnv(decisions.EnvDAGReflexMinConf, "NECTERE_DECISIONS_DAG_REFLEX_MIN_CONF"); raw != "" {
		if c, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(c) && !math.IsInf(c, 0) && c > 0 && c <= 1 {
			return c
		}
	}
	return decisions.DefaultDAGReflexMinConf
}

type dissentAdvisoryDecision uint8

const (
	dissentAdvisoryAllow dissentAdvisoryDecision = iota
	dissentAdvisorySuppressRoutineRework
	dissentAdvisorySuppressNonActionable
	dissentAdvisorySuppressLowConf
	dissentAdvisorySuppressShadowMode
)

// classifyDissentAdvisoryAction unifies dissent_triage advisory filtering across
// jev_hooks and decisions_bridge so routine "rework" (and non-escalation actions
// like "override_accept") are suppressed consistently on both paths.
func classifyDissentAdvisoryAction(action string, conf, minConf float64, cfg DissentTriageTrialConfig) (string, dissentAdvisoryDecision) {
	norm := strings.ToLower(strings.TrimSpace(action))
	if norm == "" {
		return "", dissentAdvisorySuppressNonActionable
	}
	if conf < minConf {
		return norm, dissentAdvisorySuppressLowConf
	}
	switch norm {
	case "reject_or_abort":
		return norm, dissentAdvisoryAllow
	case "rework":
		if cfg.AllowRoutineReworkNotices {
			return norm, dissentAdvisoryAllow
		}
		return norm, dissentAdvisorySuppressRoutineRework
	case "escalate_witness":
		if cfg.AllowNonRejectNotices {
			return norm, dissentAdvisoryAllow
		}
		return norm, dissentAdvisorySuppressNonActionable
	default:
		return norm, dissentAdvisorySuppressNonActionable
	}
}

func annotateOutcomeTrafficSource(out decisions.Outcome, trafficSrc string) decisions.Outcome {
	src := normalizeDecisionTrafficSource(trafficSrc)
	low := strings.ToLower(out.Notes)
	var suffix strings.Builder
	if isNonLiveDecisionSource(src) && !strings.Contains(low, "source="+src) {
		suffix.WriteString("source=")
		suffix.WriteString(src)
	}
	if !strings.Contains(low, "traffic_source=") {
		if suffix.Len() > 0 {
			suffix.WriteByte(' ')
		}
		suffix.WriteString("traffic_source=")
		suffix.WriteString(src)
	}
	if suffix.Len() == 0 {
		return out
	}
	if strings.TrimSpace(out.Notes) == "" {
		out.Notes = suffix.String()
	} else {
		out.Notes = out.Notes + " " + suffix.String()
	}
	return out
}

func (m *Manager) telemetryStore() *decisionsTelemetryStore {
	if m == nil {
		return nil
	}
	st := m.getOrCreateDecisionsState()
	st.mu.RLock()
	tel := st.telemetry
	st.mu.RUnlock()
	return tel
}

func (m *Manager) recordDecisionEligible(src, hook string, n uint64) {
	if n == 0 {
		return
	}
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(hook))
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	sc.Eligible += n
	if hc != nil {
		hc.Eligible += n
	}
	if h == decisions.HookDissentTriage {
		tel.ensureDissentLocked(s).EligibleDissents += n
	}
	tel.mu.Unlock()
}

func (m *Manager) recordDecisionIsolated(src, hook string, n uint64) {
	if n == 0 {
		return
	}
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(hook))
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	sc.Isolated += n
	if hc != nil {
		hc.Isolated += n
	}
	tel.mu.Unlock()
}

// submitDecisionShadow distinguishes accepting a job from starting evaluation.
// In particular a worker can be stopped while it is waiting for its rate limit.
func (m *Manager) submitDecisionShadow(r *decisions.ShadowRunner, src string, spec decisions.PromptSpec, meta decisions.ShadowMeta) bool {
	hook := spec.Hook
	ok := r.SubmitObserved(decisions.ShadowRequest{Spec: spec, Meta: meta}, func() {
		m.recordDecisionEvaluationCalls(src, hook, 1)
	})
	if ok {
		m.recordDecisionSubmitted(src, hook, true)
	}
	return ok
}

func (m *Manager) recordDecisionSubmitted(src, hook string, shadowOnly bool) {
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(hook))
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	sc.Submitted++
	if shadowOnly {
		sc.ShadowOnly++
	}
	if hc != nil {
		hc.Submitted++
		if shadowOnly {
			hc.ShadowOnly++
		}
	}
	if h == decisions.HookDissentTriage && shadowOnly {
		tel.ensureDissentLocked(s).ShadowSubmissions++
	}
	tel.mu.Unlock()
}

func (m *Manager) recordDecisionEvaluationCalls(src, hook string, n uint64) {
	if n == 0 {
		return
	}
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(hook))
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	sc.Evaluated += n
	if hc != nil {
		hc.Evaluated += n
	}
	if h == decisions.HookDissentTriage {
		tel.ensureDissentLocked(s).EvaluationCalls += n
	}
	tel.mu.Unlock()
}

func (m *Manager) recordDecisionApplied(src, hook string, coordinatorNotice bool) {
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(hook))
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	sc.Applied++
	if coordinatorNotice {
		sc.CoordinatorNotices++
	}
	if hc != nil {
		hc.Applied++
		if coordinatorNotice {
			hc.CoordinatorNotices++
		}
	}
	if h == decisions.HookDissentTriage && coordinatorNotice {
		tel.ensureDissentLocked(s).CoordinatorNotices++
	}
	tel.mu.Unlock()
}

func (m *Manager) recordDecisionNoticeSuppressed(src, hook string, reason dissentAdvisoryDecision, shadowTrial bool) {
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(hook))
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	sc.SuppressedNotices++
	if hc != nil {
		hc.SuppressedNotices++
	}
	if h == decisions.HookDissentTriage {
		dm := tel.ensureDissentLocked(s)
		switch {
		case shadowTrial:
			dm.SuppressedShadowTrial++
		case reason == dissentAdvisorySuppressRoutineRework:
			dm.SuppressedRoutineRework++
		case reason == dissentAdvisorySuppressNonActionable:
			dm.SuppressedOtherAction++
		}
	}
	tel.mu.Unlock()
}

func (m *Manager) recordDecisionOutcome(src string, out decisions.Outcome) {
	tel := m.telemetryStore()
	if tel == nil {
		return
	}
	s := normalizeDecisionTrafficSource(src)
	h := strings.ToLower(strings.TrimSpace(out.Hook))
	hasLabel := strings.TrimSpace(out.ActualLabel) != "" || out.ActualBool != nil
	tel.mu.Lock()
	sc, hc := tel.ensureLocked(s, h)
	if hasLabel {
		sc.Labeled++
		if hc != nil {
			hc.Labeled++
		}
	} else {
		sc.LabeledUnassigned++
		if hc != nil {
			hc.LabeledUnassigned++
		}
	}
	if out.OutcomeSuccess != nil {
		if *out.OutcomeSuccess {
			sc.LabeledSuccess++
			if hc != nil {
				hc.LabeledSuccess++
			}
		} else {
			sc.LabeledFailure++
			if hc != nil {
				hc.LabeledFailure++
			}
		}
	} else if hasLabel {
		sc.LabeledUnassigned++
		if hc != nil {
			hc.LabeledUnassigned++
		}
	}
	tel.mu.Unlock()
}

// suppressNonLiveAdvisory returns true when trafficSrc is replay or stress so
// synthetic bursts never post noisy coordinator board notices.
func suppressNonLiveAdvisory(trafficSrc string) bool {
	return isNonLiveDecisionSource(trafficSrc)
}

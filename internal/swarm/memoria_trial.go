package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"math"
	"os"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

var (
	errDurationUpCatalogUnavailable  = errors.New("model_catalog_unavailable")
	errDurationUpBinaryCohortUnknown = errors.New("binary_cohort_unknown")
	errDurationUpInvalidRevision     = errors.New("invalid_protocol_revision")
)

// TrialCostReading supplies an optional verified per-root monetary or metered
// cost measurement at swarm completion.
type TrialCostReading struct {
	Known bool
	Unit  string
	Value float64
}

// TrialCostMeter adapts an external/fixture cost meter for duration-up-trial
// outcomes. Absent a reliable meter, cost_known remains false and prices are
// never invented from UsageTracker tokens.
type TrialCostMeter interface {
	RootCost(swarmSnap *SwarmSnapshot) TrialCostReading
}

// SetDurationUpCostMeter installs an optional cost meter for duration-up-trial
// outcome recording. Passing nil leaves cost_known=false.
func (m *Manager) SetDurationUpCostMeter(meter TrialCostMeter) {
	if m == nil || m.memory == nil {
		return
	}
	m.memory.durationUpMu.Lock()
	m.memory.costMeter = meter
	m.memory.durationUpMu.Unlock()
}

// SetDurationUpProtocolForTests overrides the candidate ProtocolSpec and/or
// clock used by duration-up-trial enrollment in tests.
func (m *Manager) SetDurationUpProtocolForTests(spec *experience.ProtocolSpec, now func() time.Time) {
	if m == nil || m.memory == nil {
		return
	}
	m.memory.durationUpMu.Lock()
	if spec != nil {
		cp := *spec
		if spec.StarterBlend != nil {
			bcp := *spec.StarterBlend
			cp.StarterBlend = &bcp
		}
		m.memory.durationUpSpec = &cp
	} else {
		m.memory.durationUpSpec = nil
	}
	m.memory.durationUpNow = now
	m.memory.durationUpMu.Unlock()
}

func (m *Manager) durationUpTime() time.Time {
	if m != nil && m.memory != nil {
		m.memory.durationUpMu.Lock()
		fn := m.memory.durationUpNow
		m.memory.durationUpMu.Unlock()
		if fn != nil {
			return fn().UTC()
		}
	}
	return time.Now().UTC()
}

// SetDurationUpBinaryCohortForTests overrides the binary version/revision
// string frozen into duration-up-trial protocols during tests.
func (m *Manager) SetDurationUpBinaryCohortForTests(fn func() string) {
	if m == nil || m.memory == nil {
		return
	}
	m.memory.durationUpMu.Lock()
	m.memory.durationUpBinary = fn
	m.memory.durationUpMu.Unlock()
}

// LastDurationUpSkipReason returns the most recent reason a duration-up-trial
// root enrollment was skipped or stopped without admission.
func (m *Manager) LastDurationUpSkipReason() string {
	if m == nil || m.memory == nil {
		return ""
	}
	m.memory.durationUpMu.Lock()
	defer m.memory.durationUpMu.Unlock()
	return m.memory.lastSkipReason
}

// DurationUpSkipCounts returns a copy of accumulated skip/stop counts keyed by
// distinct reason for duration-up-trial admission checks on this manager.
func (m *Manager) DurationUpSkipCounts() map[string]int {
	if m == nil || m.memory == nil {
		return nil
	}
	m.memory.durationUpMu.Lock()
	defer m.memory.durationUpMu.Unlock()
	return maps.Clone(m.memory.skipCounts)
}

func (m *Manager) recordDurationUpSkipReason(reason string) {
	if m == nil || m.memory == nil || reason == "" {
		return
	}
	m.memory.durationUpMu.Lock()
	m.memory.lastSkipReason = reason
	if m.memory.skipCounts == nil {
		m.memory.skipCounts = map[string]int{}
	}
	m.memory.skipCounts[reason]++
	m.memory.durationUpMu.Unlock()
}

func (m *Manager) activeDurationUpProtocolID() (string, error) {
	if m != nil && m.memory != nil {
		m.memory.durationUpMu.Lock()
		sp := m.memory.durationUpSpec
		m.memory.durationUpMu.Unlock()
		if sp != nil && strings.TrimSpace(sp.ProtocolID) != "" {
			id := strings.TrimSpace(sp.ProtocolID)
			if err := experience.ValidateDurationUpProtocolID(id); err != nil {
				return "", fmt.Errorf("%w: %v", errDurationUpInvalidRevision, err)
			}
			return id, nil
		}
	}
	if raw := strings.TrimSpace(os.Getenv(EnvMemoriaTrialRevision)); raw != "" {
		if err := experience.ValidateDurationUpProtocolID(raw); err != nil {
			return "", fmt.Errorf("%w: %v", errDurationUpInvalidRevision, err)
		}
		return raw, nil
	}
	return experience.DurationUpTrialID, nil
}

func (m *Manager) setRootDurationUpProtocol(root, protocolID string) {
	if m == nil || m.memory == nil || root == "" || protocolID == "" {
		return
	}
	m.memory.durationUpMu.Lock()
	if m.memory.rootProtocols == nil {
		m.memory.rootProtocols = map[string]string{}
	}
	m.memory.rootProtocols[root] = protocolID
	m.memory.durationUpMu.Unlock()
}

func (m *Manager) clearRootDurationUpProtocol(root string) {
	if m == nil || m.memory == nil || root == "" {
		return
	}
	m.memory.durationUpMu.Lock()
	delete(m.memory.rootProtocols, root)
	m.memory.durationUpMu.Unlock()
}

func (m *Manager) durationUpProtocolIDForRoot(root string) (string, bool) {
	if m == nil || m.memory == nil || root == "" {
		return "", false
	}
	m.memory.durationUpMu.Lock()
	pid := m.memory.rootProtocols[root]
	m.memory.durationUpMu.Unlock()
	if pid != "" {
		return pid, true
	}
	foundID, arm, err := m.memory.store.LookupRootProtocol(root)
	if err != nil || foundID == "" || arm == "" {
		return "", false
	}
	m.setRootDurationUpProtocol(root, foundID)
	return foundID, true
}

func (m *Manager) durationUpCostMeter() TrialCostMeter {
	if m == nil || m.memory == nil {
		return nil
	}
	m.memory.durationUpMu.Lock()
	meter := m.memory.costMeter
	m.memory.durationUpMu.Unlock()
	return meter
}

func isSupportedDurationUpHost(host harness.Meta) bool {
	name := strings.ToLower(strings.TrimSpace(host.Name))
	switch name {
	case "", harness.HostAntigravity, "antigravity":
		return true
	case harness.HostCodex:
		return host.Connected
	default:
		return false
	}
}

func canonicalDurationUpHostCohort(host harness.Meta) string {
	name := strings.ToLower(strings.TrimSpace(host.Name))
	if name == "" {
		name = harness.HostAntigravity
	} else if name == "antigravity" {
		name = harness.HostAntigravity
	}
	return name
}

func buildVCSRevision() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok || bi == nil {
		return ""
	}
	var rev string
	var modified bool
	for _, s := range bi.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = strings.TrimSpace(s.Value)
		case "vcs.modified":
			modified = strings.EqualFold(strings.TrimSpace(s.Value), "true")
		}
	}
	if !experience.IsUnknownCohort(rev) {
		if len(rev) > 12 {
			rev = rev[:12]
		}
		if modified {
			return rev + "-dirty"
		}
		return rev
	}
	if mv := strings.TrimSpace(bi.Main.Version); !experience.IsUnknownCohort(mv) {
		return mv
	}
	return ""
}

func defaultDurationUpBinaryCohort() string {
	ver := strings.TrimSpace(activeconv.BinaryVersion)
	if experience.IsUnknownCohort(ver) {
		ver = ""
	}
	rev := buildVCSRevision()
	switch {
	case ver != "" && rev != "" && rev != ver && rev != "v"+ver:
		return ver + "+" + rev
	case ver != "":
		return ver
	case rev != "":
		return rev
	default:
		return ""
	}
}

func (m *Manager) durationUpBinaryCohort() (string, error) {
	var raw string
	if m != nil && m.memory != nil {
		m.memory.durationUpMu.Lock()
		fn := m.memory.durationUpBinary
		m.memory.durationUpMu.Unlock()
		if fn != nil {
			raw = strings.TrimSpace(fn())
		} else {
			raw = defaultDurationUpBinaryCohort()
		}
	} else {
		raw = defaultDurationUpBinaryCohort()
	}
	if experience.IsUnknownCohort(raw) {
		return "", fmt.Errorf("%w: %q", errDurationUpBinaryCohortUnknown, raw)
	}
	return raw, nil
}

func (m *Manager) durationUpCatalogModels() ([]lsclient.ModelInfo, error) {
	if m == nil {
		return nil, fmt.Errorf("%w: manager nil", errDurationUpCatalogUnavailable)
	}
	if m.ls != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		models, err := m.ls.GetModels(ctx)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errDurationUpCatalogUnavailable, err)
		}
		if len(models) == 0 {
			return nil, fmt.Errorf("%w: empty model catalog", errDurationUpCatalogUnavailable)
		}
		return models, nil
	}
	if models := m.recoveryModelsSnapshot(); len(models) > 0 {
		return models, nil
	}
	return nil, fmt.Errorf("%w: language server unavailable", errDurationUpCatalogUnavailable)
}

func canonicalDurationUpCatalogDigest(models []lsclient.ModelInfo) string {
	type canonModel struct {
		Enum    string   `json:"enum"`
		Label   string   `json:"label"`
		Efforts []string `json:"efforts,omitempty"`
	}
	items := make([]canonModel, 0, len(models))
	for _, mod := range models {
		if strings.TrimSpace(mod.ModelEnum) == "" {
			continue
		}
		eff := slices.Clone(mod.SupportedReasoningEfforts)
		sort.Strings(eff)
		items = append(items, canonModel{
			Enum:    mod.ModelEnum,
			Label:   mod.Label,
			Efforts: eff,
		})
	}
	if len(items) == 0 {
		return ""
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Enum != items[j].Enum {
			return items[i].Enum < items[j].Enum
		}
		return items[i].Label < items[j].Label
	})
	raw, _ := json.Marshal(items)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

func durationUpPolicyDigest(pol DynamicModelPolicy, spec experience.ProtocolSpec) string {
	fmtF := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	blendPart := "none"
	if spec.StarterBlend != nil {
		b := spec.StarterBlend
		blendPart = fmt.Sprintf("w=%s,age=%d,tv=%s,kl=%s,decay=%s,half=%s,tie=%s,noshift=%t",
			fmtF(b.PriorWeight), b.MaxAgeSeconds, fmtF(b.ShiftTVThreshold), fmtF(b.ShiftKLThreshold),
			fmtF(b.ShiftDecayRate), fmtF(b.ShiftConfidenceHalfLife), fmtF(b.TieEpsilon), b.DisableShiftDecay)
	}
	policyBody := fmt.Sprintf("mode=%s|gen=0|ev=24|p2=0.65|delta=+1|downward=false|wake=false|rework=false|taper=%s|start=%t|pct=%d|starter_mode=%s|starter_blend=%s",
		MemoriaModeDurationUpTrial, pol.Mode, pol.StartRoutingEnabled, pol.TreatmentPct, spec.StarterMode, blendPart)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(policyBody)))
}

func (m *Manager) buildDurationUpProtocolSpec(pol DynamicModelPolicy) (experience.ProtocolSpec, experience.StarterOptions, error) {
	protoID, err := m.activeDurationUpProtocolID()
	if err != nil {
		return experience.ProtocolSpec{}, experience.StarterOptions{}, err
	}

	m.memory.durationUpMu.Lock()
	var ov *experience.ProtocolSpec
	if m.memory.durationUpSpec != nil {
		cp := *m.memory.durationUpSpec
		if m.memory.durationUpSpec.StarterBlend != nil {
			bcp := *m.memory.durationUpSpec.StarterBlend
			cp.StarterBlend = &bcp
		}
		ov = &cp
	}
	m.memory.durationUpMu.Unlock()

	binaryCohort := ""
	if ov != nil && ov.BinaryCohort != "" {
		binaryCohort = strings.TrimSpace(ov.BinaryCohort)
		if experience.IsUnknownCohort(binaryCohort) {
			return experience.ProtocolSpec{}, experience.StarterOptions{}, fmt.Errorf("%w: %q", errDurationUpBinaryCohortUnknown, binaryCohort)
		}
	} else {
		binaryCohort, err = m.durationUpBinaryCohort()
		if err != nil {
			return experience.ProtocolSpec{}, experience.StarterOptions{}, err
		}
	}

	catalogDigest := ""
	if ov != nil && ov.ModelCatalogDigest != "" {
		catalogDigest = strings.TrimSpace(ov.ModelCatalogDigest)
	} else {
		models, cErr := m.durationUpCatalogModels()
		if cErr != nil {
			return experience.ProtocolSpec{}, experience.StarterOptions{}, cErr
		}
		catalogDigest = canonicalDurationUpCatalogDigest(models)
		if catalogDigest == "" {
			return experience.ProtocolSpec{}, experience.StarterOptions{}, fmt.Errorf("%w: no usable models in catalog", errDurationUpCatalogUnavailable)
		}
	}

	cfg, cat, cfgErr := activeCogitoOverlay()
	if cfgErr != nil {
		return experience.ProtocolSpec{}, experience.StarterOptions{}, fmt.Errorf("cogito overlay config invalid: %w", cfgErr)
	}
	starterMode, bundle, starterOpts := starterOptionsForOverlay(cfg, cat)
	now := m.durationUpTime()
	starterOpts.Now = now

	localVer, err := m.memory.store.CurrentVersion()
	if err != nil {
		return experience.ProtocolSpec{}, experience.StarterOptions{}, err
	}

	spec := experience.ProtocolSpec{
		ProtocolID:         protoID,
		BinaryCohort:       binaryCohort,
		HostCohort:         canonicalDurationUpHostCohort(m.modelHost()),
		ModelCatalogDigest: catalogDigest,
		LocalRoomSHA256:    localVer,
		StarterMode:        string(starterMode),
		StarterDisabled:    starterMode == taperpolicy.ModelModeOff,
		ExperimentSeed:     protoID,
		HorizonSeconds:     3600,
		TargetSampleSize:   100,
		RolloutScope:       "resident_live_roots",
	}
	if !spec.StarterDisabled {
		norm := experience.NormalizeStarterBlend(starterOpts.Blend, starterOpts.DisableShiftDecay)
		spec.StarterBlend = &norm
		if bundle != nil {
			if canon, cErr := bundle.CanonicalBundleSHA256(); cErr == nil {
				spec.StarterBundleSHA256 = canon
			}
			spec.StarterPayloadSHA256 = bundle.BundleSHA256
			spec.StarterCreatedAtUnix = bundle.CreatedAtUnix
			spec.StarterExpiresAtUnix = bundle.ExpiresAtUnix
		}
	}

	if ov != nil {
		if ov.HostCohort != "" {
			spec.HostCohort = ov.HostCohort
		}
		if ov.LocalRoomSHA256 != "" {
			spec.LocalRoomSHA256 = ov.LocalRoomSHA256
		}
		if ov.StarterDisabled || ov.StarterMode == string(taperpolicy.ModelModeOff) {
			spec.StarterMode = string(taperpolicy.ModelModeOff)
			spec.StarterDisabled = true
			spec.StarterBundleSHA256 = ""
			spec.StarterPayloadSHA256 = ""
			spec.StarterCreatedAtUnix = 0
			spec.StarterExpiresAtUnix = 0
			spec.StarterBlend = nil
			starterOpts.DisableStarter = true
		} else if ov.StarterMode != "" {
			spec.StarterMode = ov.StarterMode
			spec.StarterDisabled = false
			starterOpts.DisableStarter = false
		}
		if !spec.StarterDisabled {
			if ov.StarterBundleSHA256 != "" {
				spec.StarterBundleSHA256 = ov.StarterBundleSHA256
				spec.StarterPayloadSHA256 = ov.StarterPayloadSHA256
			}
			if ov.StarterCreatedAtUnix > 0 {
				spec.StarterCreatedAtUnix = ov.StarterCreatedAtUnix
			}
			if ov.StarterExpiresAtUnix > 0 {
				spec.StarterExpiresAtUnix = ov.StarterExpiresAtUnix
			}
			if ov.StarterBlend != nil {
				norm := experience.NormalizeStarterBlend(ov.StarterBlend.ToBlendConfig(starterOpts.Blend.Trust), ov.StarterBlend.DisableShiftDecay)
				spec.StarterBlend = &norm
				starterOpts.Blend = norm.ToBlendConfig(starterOpts.Blend.Trust)
				starterOpts.DisableShiftDecay = norm.DisableShiftDecay
			} else if spec.StarterBlend == nil {
				norm := experience.NormalizeStarterBlend(starterOpts.Blend, starterOpts.DisableShiftDecay)
				spec.StarterBlend = &norm
			}
		}
		if ov.ExperimentSeed != "" {
			spec.ExperimentSeed = ov.ExperimentSeed
		}
		if ov.HorizonSeconds > 0 {
			spec.HorizonSeconds = ov.HorizonSeconds
		}
		if ov.TargetSampleSize > 0 {
			spec.TargetSampleSize = ov.TargetSampleSize
		}
		if ov.RolloutScope != "" {
			spec.RolloutScope = ov.RolloutScope
		}
	}
	if ov != nil && ov.PolicyDigest != "" {
		spec.PolicyDigest = ov.PolicyDigest
	} else {
		spec.PolicyDigest = durationUpPolicyDigest(pol, spec)
	}
	return spec, starterOpts, nil
}

func starterCandidateOptsForFrozen(cat *overlay.Catalog, expectedDigest string) experience.StarterOptions {
	var opts experience.StarterOptions
	if expectedDigest == "" {
		return opts
	}
	if cat != nil && cat.Status().UsingOverlay && cat.Status().HasStarterMemoria {
		if b := cat.StarterMemoria(); b != nil {
			if canon, err := b.CanonicalBundleSHA256(); (err == nil && canon == expectedDigest) || b.BundleSHA256 == expectedDigest {
				opts.Bundle = b
				opts.Blend.Trust = cat.StarterTrustAnchor()
				return opts
			}
		}
	}
	return opts
}

func (m *Manager) loadDurationUpFrozenModelLocked(ls *liveSwarm) (experience.ProtocolState, *experience.Model) {
	if m == nil || m.memory == nil || !m.memory.durationUpTrial || ls == nil || ls.memoryArm == "" {
		return experience.ProtocolState{}, nil
	}
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title()) ||
		m.classifySwarmDecisionTrafficLocked(ls) != DecisionTrafficSourceLive {
		return experience.ProtocolState{}, nil
	}
	pid, ok := m.durationUpProtocolIDForRoot(memoryRoot(ls))
	if !ok {
		return experience.ProtocolState{}, nil
	}
	persisted, err := m.memory.store.ReadProtocol(pid)
	if err != nil {
		return experience.ProtocolState{}, nil
	}
	_, cat, _ := activeCogitoOverlay()
	opts := starterCandidateOptsForFrozen(cat, persisted.Protocol.StarterBundleSHA256)
	opts.Now = m.durationUpTime()
	st, model, _, err := m.memory.store.LoadFrozenProtocol(pid, opts, opts.Now)
	if err != nil {
		return experience.ProtocolState{}, nil
	}
	return st, model
}

func (m *Manager) durationUpWouldRaiseLocked(ls *liveSwarm, t *TaskRecord) (wouldRaise bool, known bool) {
	if m == nil || ls == nil || t == nil {
		return false, false
	}
	frozenState, frozenModel := m.loadDurationUpFrozenModelLocked(ls)
	if frozenModel == nil {
		return false, false
	}
	a, b := experience.Context(t.ReadOnly, len(t.OwnedPaths), len(t.PendingDeps))
	var f experience.Forecast
	if frozenState.Protocol.StarterMode == string(taperpolicy.ModelModeActive) && frozenModel.HasStarter() {
		sf := frozenModel.ForecastWithStarterAt(a, b, m.durationUpTime())
		if !sf.MeetsMinEvidence(24) {
			return false, true
		}
		f = sf.Forecast
	} else {
		f = frozenModel.Forecast(a, b)
		if f.Evidence < 24 {
			return false, true
		}
	}
	next := memoryPrior(f, t.ReadOnly, false, t.GraphDifficultyPrior)
	return next > t.GraphDifficultyPrior, true
}

func memoryRoot(ls *liveSwarm) string {
	if lin := ls.aggregate.Lineage(); lin != nil && lin.RootSwarmID != "" {
		return lin.RootSwarmID
	}
	return nonEmpty(ls.rootSwarmID, ls.swarmID)
}

// The Codex driver supports an effort on turn/start. Keep the existing
// checkpoint, member preferences and future turns unchanged. The host
// catalog must explicitly support the adjacent effort.
func memoryEffort(models []lsclient.ModelInfo, current, tier string, delta int) string {
	return memoryEffortWithGuide(models, current, tier, delta, nil)
}

func memoryEffortWithGuide(models []lsclient.ModelInfo, current, tier string, delta int, guideAllowed func(enum, label, alias string) bool) string {
	base, effort := codexmodel.SplitEffort(current)
	levels := []string{"low", "medium", "high", "xhigh"}
	i := slices.Index(levels, effort)
	floor, ok := map[string]int{"trivial": 0, "standard": 1, "complex": 2, "critical": 3}[tier]
	if !ok || i < 0 || (delta != 1 && delta != -1) || i+delta < floor || i+delta >= len(levels) {
		return current
	}
	for _, model := range models {
		if model.Disabled {
			continue
		}
		if model.ModelEnum == base && slices.Contains(model.SupportedReasoningEfforts, levels[i+delta]) {
			cand := base + ":" + levels[i+delta]
			if !guidePermits(guideAllowed, cand, nonEmpty(model.Label, base), base) {
				return current
			}
			return cand
		}
	}
	return current
}

func memoryEligibilityPredicateLocked(ls *liveSwarm, t *TaskRecord, member *MemberRecord) func(enum, label, alias string) bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return func(string, string, string) bool { return false }
	}
	if member != nil {
		return memberGuidePredicateLocked(ls, member, t, true, false)
	}
	return func(enum, label, alias string) bool {
		opt := ls.eligibilityOptionsForTaskLocked(nil, t)
		var work modelguide.Work
		if t != nil {
			work = modelGuideWork(RoleWorker, t.CostTier, t.ReadOnly, t.RequiredAgent, t.Name, t.Purpose)
		} else {
			work = modelGuideWork(RoleWorker, "", false)
		}
		return evaluateEligibilityDecision(work, nil, t, opt, enum, label, alias).Allowed
	}
}

func (m *Manager) memoryWakeModelLocked(ls *liveSwarm, t *TaskRecord, member *MemberRecord, current string, meta map[string]string) string {
	if m.memory == nil || !m.memory.trial || t.Generation != 0 || member == nil ||
		member.Role != RoleWorker || member.ExplicitModelPin || isMemberProtectedFromStartTaper(member) ||
		m.modelHost().Name != harness.HostCodex {
		return current
	}
	p := m.dynamicModel.effectivePolicyLocked(ls)
	backend, src := m.taperBackendLocked(ls)
	if !p.StartRoutingEnabled || !isTaperActuatingMode(p.Mode) || p.TreatmentPct != 100 || !backend.Resident || src != DecisionTrafficSourceLive {
		return current
	}
	guideAllowed := memoryEligibilityPredicateLocked(ls, t, member)
	meta["duration_start_evaluated"] = "true"
	if m.memory.rework {
		// Both arms get the same pre-submission forecast. Only a flagged
		// assisted first turn receives a check and a possible upward step.
		if !t.ReadOnly || t.CostTier != "trivial" || ls.depth != 0 || t.Name != "repair" {
			return current
		}
		risk, flag := rework.Predict(t.Purpose)
		if risk == 0 {
			return current
		}
		meta["rework_model"] = rework.Version()
		meta["rework_risk_bps"] = strconv.Itoa(risk)
		meta["rework_flag"] = strconv.FormatBool(flag)
		if m.memory.adaptive {
			return m.adaptiveRepairWithGuideLocked(ls, t, member, current, flag, meta, guideAllowed)
		}
		if !flag || ls.memoryArm != experience.AssistArm {
			return current
		}
		meta["rework_check"] = "true"
		next := memoryEffortWithGuide(m.recoveryModelsSnapshotFiltered(guideAllowed), current, t.CostTier, 1, guideAllowed)
		if next != current {
			meta["rework_effort_requested"] = "true"
			meta["duration_effort_requested"] = "true"
		}
		return next
	}
	if ls.memoryArm != experience.AssistArm {
		return current
	}
	f := m.taskForecastLocked(ls, t)
	delta := memoryPrior(f, t.ReadOnly, true, t.GraphDifficultyPrior) - t.GraphDifficultyPrior
	next := memoryEffortWithGuide(m.recoveryModelsSnapshotFiltered(guideAllowed), current, t.CostTier, delta, guideAllowed)
	if next != current {
		meta["duration_effort_requested"] = "true"
		if delta < 0 {
			meta["duration_prior_lowered"] = "true"
		} else {
			meta["duration_prior_raised"] = "true"
		}
	}
	return next
}

// Called once, after successful registration and before publishing a new
// root. Only the assisted arm may act on the selected prediction.
func (m *Manager) enrollMemoryTrial(ls *liveSwarm) {
	if m.memory == nil || (!m.memory.trial && !m.memory.durationUpTrial) || ls.taskMemory == nil || ls.depth != 0 || ls.memoryArm != "" || m.dynamicModel == nil {
		return
	}
	p := m.dynamicModel.effectivePolicyLocked(ls)
	if !p.StartRoutingEnabled || !isTaperActuatingMode(p.Mode) || p.TreatmentPct != 100 {
		return
	}
	backend, source := m.taperBackendLocked(ls)
	if !backend.Resident || source != DecisionTrafficSourceLive {
		return
	}
	if m.memory.durationUpTrial {
		m.enrollDurationUpTrial(ls, p)
		return
	}
	arm, _ := AssignExperimentArmForExperiment(experience.TrialID, ls.swarmID, 50)
	assigned, err := m.memory.store.Assign(ls.swarmID, ls.aggregate.CreatedAt(), ls.taskMemory.Forecast(0, 0).Samples, arm == TaperArmTreatment)
	if err != nil {
		log.Print("cogitamus: enrollment failed, continuing without assistance")
		return
	}
	ls.memoryArm = assigned
}

func (m *Manager) enrollDurationUpTrial(ls *liveSwarm, pol DynamicModelPolicy) {
	if !isSupportedDurationUpHost(m.modelHost()) {
		m.recordDurationUpSkipReason("unsupported_host")
		return
	}
	if isBenchmarkJevEnv() || isBenchmarkSoakTitle(ls.aggregate.Title()) {
		m.recordDurationUpSkipReason("non_live_traffic")
		return
	}
	now := m.durationUpTime()
	spec, opts, err := m.buildDurationUpProtocolSpec(pol)
	if err != nil {
		switch {
		case errors.Is(err, errDurationUpCatalogUnavailable):
			// Transient or empty catalog skips this root without freezing an
			// empty digest or stopping an already-frozen protocol as drift.
			m.recordDurationUpSkipReason("model_catalog_unavailable")
			log.Printf("cogitamus: duration-up enrollment skipped (model_catalog_unavailable): %v", err)
		case errors.Is(err, errDurationUpInvalidRevision):
			m.recordDurationUpSkipReason("invalid_protocol_revision")
			log.Printf("cogitamus: duration-up enrollment skipped (invalid_protocol_revision): %v", err)
		case errors.Is(err, errDurationUpBinaryCohortUnknown):
			m.recordDurationUpSkipReason("binary_cohort_unknown")
			if pid, pErr := m.activeDurationUpProtocolID(); pErr == nil {
				_ = m.memory.store.StopProtocol(pid, "binary_cohort_unknown", now)
			}
			log.Printf("cogitamus: duration-up enrollment skipped (binary_cohort_unknown): %v", err)
		default:
			m.recordDurationUpSkipReason("protocol_spec_unavailable")
			log.Printf("cogitamus: duration-up protocol spec unavailable, continuing without trial: %v", err)
		}
		return
	}
	st, frozenM, _, err := m.memory.store.EnsureProtocol(spec, opts, now)
	if err != nil {
		m.recordDurationUpSkipReason("protocol_unavailable")
		log.Printf("cogitamus: duration-up protocol frozen check failed (%v), enrollment skipped", err)
		return
	}
	if st.Stopped || frozenM == nil {
		reason := nonEmpty(st.StopReason, "protocol_stopped")
		m.recordDurationUpSkipReason(reason)
		log.Printf("cogitamus: duration-up enrollment stopped (%s)", reason)
		return
	}
	arm, _ := AssignExperimentArmForExperiment(st.Protocol.ExperimentSeed, ls.swarmID, 50)
	assigned, err := m.memory.store.AssignForProtocol(st.Protocol.ProtocolID, ls.swarmID, ls.aggregate.CreatedAt(), frozenM.Forecast(0, 0).Samples, arm == TaperArmTreatment, now)
	if err != nil {
		m.recordDurationUpSkipReason("assignment_failed")
		log.Print("cogitamus: duration-up enrollment failed, continuing without assistance")
		return
	}
	if assigned == "" {
		m.recordDurationUpSkipReason("protocol_stopped")
		return
	}
	m.setRootDurationUpProtocol(ls.swarmID, st.Protocol.ProtocolID)
	ls.memoryArm = assigned
}

// Commit actual start exposure to the existing durable claim event.
// A raised input does not imply the chosen worker changed.
func (m *Manager) annotateTrialLocked(ls *liveSwarm, t *TaskRecord, meta map[string]string) {
	if ls.memoryArm == "" || m.memory == nil {
		return
	}
	if m.memory.durationUpTrial {
		m.annotateDurationUpTrialLocked(ls, t, meta)
		return
	}
	meta["duration_trial"] = experience.TrialID
	meta["duration_arm"] = ls.memoryArm
	if c := m.dynamicModel; c != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		trial := c.trials[taperTaskKey{swarmID: ls.swarmID, taskName: t.Name}]
		if trial != nil && trial.Generation == 1 && trial.StartDecisionID != "" {
			meta["duration_start_evaluated"] = "true"
			if trial.DurationDelta > 0 {
				meta["duration_prior_raised"] = "true"
			} else if trial.DurationDelta < 0 {
				meta["duration_prior_lowered"] = "true"
			}
			if trial.StartSwitched {
				meta["duration_start_switched"] = "true"
			}
		}
	}
}

func (m *Manager) annotateDurationUpTrialLocked(ls *liveSwarm, t *TaskRecord, meta map[string]string) {
	pid, ok := m.durationUpProtocolIDForRoot(memoryRoot(ls))
	if !ok {
		if t.Generation == 1 {
			meta["duration_eval_unknown"] = "true"
		}
		return
	}
	meta["duration_trial"] = pid
	meta["duration_arm"] = ls.memoryArm
	var evaluated bool
	if c := m.dynamicModel; c != nil {
		c.mu.Lock()
		trial := c.trials[taperTaskKey{swarmID: ls.swarmID, taskName: t.Name}]
		c.mu.Unlock()
		if trial != nil && trial.Generation == 1 && trial.StartDecisionID != "" {
			evaluated = true
			meta["duration_start_evaluated"] = "true"
			if trial.DurationDelta > 0 && ls.memoryArm == experience.AssistArm {
				meta["duration_prior_raised"] = "true"
			}
			if trial.StartSwitched {
				meta["duration_start_switched"] = "true"
			}
		}
	}
	if t.Generation == 1 {
		if !evaluated {
			meta["duration_eval_unknown"] = "true"
			return
		}
		wouldRaise, known := m.durationUpWouldRaiseLocked(ls, t)
		if !known {
			meta["duration_eval_unknown"] = "true"
		} else if wouldRaise {
			meta["duration_would_raise"] = "true"
		}
	}
}

func trialOutcome(s *SwarmSnapshot) experience.Outcome {
	out := experience.Outcome{Finished: s.UpdatedAt, Completed: s.Status == SwarmStatusCompleted}
	for _, t := range s.Tasks {
		if t == nil || t.Generation == 0 {
			continue
		}
		out.Tasks++
		if t.Status == TaskStatusAccepted {
			out.Accepted++
			if t.Generation == 1 && t.CodeReworkCount == 0 {
				out.FirstPass++
			}
		}
		out.InfraRetries += t.InfraRetryCount
		out.CodeReworks += t.CodeReworkCount
		reworks := t.CodeReworkCount
		if reworks == 0 && t.Generation > 1 {
			reworks = max(0, int(t.Generation)-1-t.InfraRetryCount)
		}
		if reworks > 0 {
			out.Reworked++
			out.Reworks += reworks
		}
	}
	return out
}

// Persist no task IDs, local paths, model names, prompts or report text.
// Each terminal member contributes once. Its root supplies the wall clock.
func (m *Manager) finishMemoryTrial(ls *liveSwarm, s *SwarmSnapshot) {
	if ls.memoryArm == "" || m.memory == nil || (!m.memory.trial && !m.memory.durationUpTrial) {
		return
	}
	root := s.SwarmID
	if s.Lineage != nil && s.Lineage.RootSwarmID != "" {
		root = s.Lineage.RootSwarmID
	}
	trialID := experience.TrialID
	if m.memory.durationUpTrial {
		pid, ok := m.durationUpProtocolIDForRoot(root)
		if !ok {
			log.Print("cogitamus: duration-up trial root missing protocol binding, skipping outcome")
			return
		}
		trialID = pid
	}
	out := trialOutcome(s)
	if m.memory.durationUpTrial && s.SwarmID == root {
		if meter := m.durationUpCostMeter(); meter != nil {
			cr := meter.RootCost(s)
			if cr.Known && strings.TrimSpace(cr.Unit) != "" && !math.IsNaN(cr.Value) && !math.IsInf(cr.Value, 0) && cr.Value >= 0 {
				out.CostKnown = true
				out.CostUnit = strings.TrimSpace(cr.Unit)
				out.CostValue = cr.Value
			}
		}
	}
	entries, err := ls.stateStore.QueryBoard(BoardPageQuery{Action: "task_claimed"})
	if err != nil {
		out.MissingBoard++
		if m.memory.durationUpTrial {
			out.Unknown += max(1, out.Tasks)
		}
	} else {
		for _, e := range entries {
			if e.Meta["duration_trial"] != trialID || e.Meta["duration_arm"] != ls.memoryArm {
				continue
			}
			if e.Meta["duration_start_evaluated"] == "true" {
				out.Evaluated++
			}
			if m.memory.durationUpTrial {
				if e.Meta["duration_would_raise"] == "true" {
					out.WouldRaise++
				}
				if e.Meta["duration_prior_raised"] == "true" {
					out.Raised++
				}
				if e.Meta["duration_start_switched"] == "true" {
					out.Switched++
				}
				if e.Meta["duration_eval_unknown"] == "true" {
					out.Unknown++
				}
				continue
			}
			if m.memory.adaptive && e.Meta["adaptive_lane"] != "" {
				out.RepairLane = e.Meta["adaptive_lane"]
			}
			if e.Meta["duration_prior_raised"] == "true" {
				out.Raised++
			}
			if e.Meta["duration_prior_lowered"] == "true" {
				out.Lowered++
			}
			if e.Meta["duration_start_switched"] == "true" {
				out.Switched++
			}
			if e.Meta["duration_effort_requested"] == "true" {
				out.EffortRequested++
			}
		}
	}
	if err = m.memory.store.RecordForTrial(trialID, root, s.SwarmID, out); err != nil {
		log.Print("cogitamus: failed to record a routing trial outcome")
		return
	}
	if m.memory.durationUpTrial && s.SwarmID == root {
		m.clearRootDurationUpProtocol(root)
	}
}

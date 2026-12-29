package swarm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/experience"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	taperpolicy "github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

const (
	rolloutAssignmentsFile      = "rollout-assignments.json"
	maxRolloutAssignmentsBytes  = 4 << 20
	rolloutAssignmentsFilePerms = 0600
	rolloutAssignmentsDirPerms  = 0700
)

// MemoriaRolloutAssignment records a root's sticky rollout assignment keyed by
// SHA-256(rootID) so raw root identifiers never touch disk.
type MemoriaRolloutAssignment struct {
	RolloutID      string                        `json:"rollout_id"`
	ProtocolID     string                        `json:"protocol_id"`
	ProtocolDigest string                        `json:"protocol_digest"`
	Stage          decisions.MemoriaRolloutStage `json:"stage"`
	Role           decisions.MemoriaRolloutRole  `json:"role"`
	Bucket         int                           `json:"bucket"`
	AssignedAtUnix int64                         `json:"assigned_at_unix"`
}

// MemoriaRolloutStageCounts aggregates persisted root assignments for a single
// (rollout_id, protocol_digest, stage) from rollout-assignments.json.
type MemoriaRolloutStageCounts struct {
	RolloutID      string                        `json:"rollout_id"`
	ProtocolDigest string                        `json:"protocol_digest"`
	Stage          decisions.MemoriaRolloutStage `json:"stage"`
	TreatedRoots   int                           `json:"treated_roots"`
	HoldbackRoots  int                           `json:"holdback_roots"`
	BaselineRoots  int                           `json:"baseline_roots"`
	TotalRoots     int                           `json:"total_roots"`
}

// StageEvidence constructs a MemoriaRolloutStageEvidence populated directly from
// persisted assignment counts. Operators supply elapsedSeconds and the offline
// verification flags (set metricsComplete=false whenever any required metric is
// missing or immature).
func (c MemoriaRolloutStageCounts) StageEvidence(elapsedSeconds int64, metricsComplete, safetyFault, guardrailBreach bool) decisions.MemoriaRolloutStageEvidence {
	return decisions.MemoriaRolloutStageEvidence{
		ElapsedSeconds:         elapsedSeconds,
		NewTreatedRoots:        c.TreatedRoots,
		HoldbackRootsMonitored: c.HoldbackRoots,
		HoldbackMonitored:      c.HoldbackRoots >= decisions.MemoriaRolloutMinHoldbackRoots,
		MetricsComplete:        metricsComplete,
		SafetyFault:            safetyFault,
		GuardrailBreach:        guardrailBreach,
	}
}

type rolloutPolicyKey struct {
	mode         string
	startRouting bool
	treatmentPct int
}

type swarmMemoriaRollout struct {
	mu           sync.RWMutex
	cfg          *decisions.MemoriaRolloutConfig
	configPath   string
	assignPath   string
	assignments  map[string]MemoriaRolloutAssignment // sha256(rootID) -> assignment
	cohortMatch  map[string]bool                     // sha256(swarmID) -> live cohort/pin/freshness matched at registration/restore
	cohortPolicy map[string]rolloutPolicyKey         // sha256(swarmID) -> actuating policy snapshot matched at registration/restore
	ledgerBroken bool
}

// newSwarmMemoriaRollout loads an optional rollout config only when no explicit
// NECTERE_COGITAMUS_MEMORIA mode is set. Missing, unset, or invalid configs
// fail closed to nil (default forecast).
func newSwarmMemoriaRollout(explicitMode, memoriaDir string) *swarmMemoriaRollout {
	if strings.TrimSpace(explicitMode) != "" {
		return nil
	}
	cfgPath := strings.TrimSpace(os.Getenv(decisions.EnvMemoriaRolloutConfig))
	if cfgPath == "" {
		return nil
	}
	cfg, err := decisions.LoadMemoriaRolloutConfigFile(cfgPath)
	if err != nil {
		log.Printf("cogitamus: memoria rollout config invalid, failing closed to forecast: %v", err)
		return nil
	}
	r := &swarmMemoriaRollout{
		cfg:          &cfg,
		configPath:   cfgPath,
		assignPath:   filepath.Join(memoriaDir, rolloutAssignmentsFile),
		assignments:  make(map[string]MemoriaRolloutAssignment),
		cohortMatch:  make(map[string]bool),
		cohortPolicy: make(map[string]rolloutPolicyKey),
	}
	if loaded, lErr := readRolloutAssignmentsFile(r.assignPath); lErr != nil {
		log.Printf("cogitamus: memoria rollout assignments unreadable, failing closed to forecast: %v", lErr)
		r.ledgerBroken = true
	} else if loaded != nil {
		r.assignments = loaded
	}
	return r
}

// CurrentMemoriaRolloutContext computes the live cohort/policy context used to
// gate rollout eligibility for pol and the active Cogito overlay.
func (m *Manager) CurrentMemoriaRolloutContext(pol DynamicModelPolicy) decisions.MemoriaRolloutContext {
	cfg, cat, cfgErr := activeCogitoOverlay()
	if cfgErr != nil {
		return decisions.MemoriaRolloutContext{}
	}
	starterMode, bundle, starterOpts := starterOptionsForOverlay(cfg, cat)
	return m.buildRolloutContext(pol, starterMode, bundle, starterOpts)
}

func (m *Manager) buildRolloutContext(pol DynamicModelPolicy, starterMode taperpolicy.ModelMode, bundle *startermemoria.StarterBundle, starterOpts experience.StarterOptions) decisions.MemoriaRolloutContext {
	binaryCohort, err := m.durationUpBinaryCohort()
	if err != nil {
		return decisions.MemoriaRolloutContext{}
	}
	models, err := m.durationUpCatalogModels()
	if err != nil {
		return decisions.MemoriaRolloutContext{}
	}
	catalogDigest := canonicalDurationUpCatalogDigest(models)
	if catalogDigest == "" {
		return decisions.MemoriaRolloutContext{}
	}
	specStub := experience.ProtocolSpec{
		StarterMode:     string(starterMode),
		StarterDisabled: starterMode == taperpolicy.ModelModeOff,
	}
	var bundleSHA string
	if !specStub.StarterDisabled {
		norm := experience.NormalizeStarterBlend(starterOpts.Blend, starterOpts.DisableShiftDecay)
		specStub.StarterBlend = &norm
		if bundle != nil {
			if canon, cErr := bundle.CanonicalBundleSHA256(); cErr == nil {
				bundleSHA = canon
			}
		}
	}
	return decisions.MemoriaRolloutContext{
		HostCohort:          canonicalDurationUpHostCohort(m.modelHost()),
		BinaryCohort:        binaryCohort,
		ModelCatalogDigest:  catalogDigest,
		PolicyDigest:        durationUpPolicyDigest(pol, specStub),
		StarterMode:         string(starterMode),
		StarterBundleSHA256: bundleSHA,
	}
}

// assignMemoriaRolloutRoot is called from pinSwarmMemory (outside ls.mu) to
// attach or restore a root's immutable rollout assignment. Never sets
// ls.memoryArm so legacy trial metadata and finishMemoryTrial stay untouched.
func (m *Manager) assignMemoriaRolloutRoot(ls *liveSwarm, starterMode taperpolicy.ModelMode, bundle *startermemoria.StarterBundle, starterOpts experience.StarterOptions) {
	if m == nil || m.memory == nil || m.memory.rollout == nil || ls == nil || ls.taskMemory == nil || m.dynamicModel == nil {
		return
	}
	r := m.memory.rollout
	ls.mu.RLock()
	swarmID := ls.swarmID
	root := memoryRoot(ls)
	depth := ls.depth
	taskMem := ls.taskMemory
	pol := m.dynamicModel.effectivePolicyLocked(ls)
	backend, source := m.taperBackendLocked(ls)
	ls.mu.RUnlock()

	if root == "" || swarmID == "" || taskMem == nil {
		return
	}
	now := m.durationUpTime()
	eligibleHost := isSupportedDurationUpHost(m.modelHost()) &&
		pol.StartRoutingEnabled && isTaperActuatingMode(pol.Mode) && pol.TreatmentPct == 100 &&
		backend.Resident && source == DecisionTrafficSourceLive
	var ctx decisions.MemoriaRolloutContext
	if eligibleHost {
		ctx = m.buildRolloutContext(pol, starterMode, bundle, starterOpts)
		ctx.NowUnix = now.Unix()
	}
	rootKey := decisions.HashMemoriaRolloutRoot(root)
	swarmKey := decisions.HashMemoriaRolloutRoot(swarmID)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ledgerBroken || r.cfg == nil {
		return
	}
	starterOK := rolloutStarterPinAndFreshnessOK(r.cfg, taskMem, bundle, starterOpts, now.Unix())
	// Preserve existing root assignment on restart or child registration.
	// Cohort match is keyed per swarm ID so a child can never flip an
	// out-of-cohort root back to matched (or vice versa).
	if existing, ok := r.assignments[rootKey]; ok {
		matched := false
		if eligibleHost && starterOK && r.cfg.Enabled && r.cfg.Stage.IsActive() &&
			existing.RolloutID == r.cfg.RolloutID && existing.ProtocolDigest == r.cfg.ProtocolDigest {
			dec := r.cfg.EvaluateRoot(ctx, root)
			matched = dec.Bucket >= 0
		}
		r.cohortMatch[swarmKey] = matched
		if matched {
			r.cohortPolicy[swarmKey] = rolloutPolicyKey{mode: pol.Mode, startRouting: pol.StartRoutingEnabled, treatmentPct: pol.TreatmentPct}
		} else {
			delete(r.cohortPolicy, swarmKey)
		}
		return
	}
	// Children never create new root rollout assignments.
	if depth != 0 || !eligibleHost || !starterOK || !r.cfg.Enabled || !r.cfg.Stage.IsActive() {
		r.cohortMatch[swarmKey] = false
		return
	}
	dec := r.cfg.EvaluateRoot(ctx, root)
	if dec.Bucket < 0 {
		// Cohort mismatch, fault, future timestamp, or invalid config: fail closed without recording.
		r.cohortMatch[swarmKey] = false
		return
	}
	rec := MemoriaRolloutAssignment{
		RolloutID:      r.cfg.RolloutID,
		ProtocolID:     r.cfg.ProtocolID,
		ProtocolDigest: r.cfg.ProtocolDigest,
		Stage:          r.cfg.Stage,
		Role:           dec.Role,
		Bucket:         dec.Bucket,
		AssignedAtUnix: now.Unix(),
	}
	r.assignments[rootKey] = rec
	if err := writeRolloutAssignmentsAtomic(r.assignPath, r.assignments); err != nil {
		delete(r.assignments, rootKey)
		r.cohortMatch[swarmKey] = false
		log.Printf("cogitamus: failed to persist memoria rollout assignment, failing closed to forecast: %v", err)
		return
	}
	r.cohortMatch[swarmKey] = true
	r.cohortPolicy[swarmKey] = rolloutPolicyKey{mode: pol.Mode, startRouting: pol.StartRoutingEnabled, treatmentPct: pol.TreatmentPct}
}

func rolloutStarterPinAndFreshnessOK(cfg *decisions.MemoriaRolloutConfig, taskMem *experience.Model, liveBundle *startermemoria.StarterBundle, liveOpts experience.StarterOptions, nowUnix int64) bool {
	if cfg == nil {
		return false
	}
	if cfg.StarterMode == "off" {
		return true
	}
	if taskMem == nil || !taskMem.HasStarter() {
		return false
	}
	dp := taskMem.DualPin()
	if dp.StarterPinnedAbstainReason != "" || dp.StarterBundleSHA256 != cfg.StarterBundleSHA256 {
		return false
	}
	if liveBundle == nil || nowUnix <= 0 {
		return false
	}
	canon, err := liveBundle.CanonicalBundleSHA256()
	if err != nil || canon != cfg.StarterBundleSHA256 {
		return false
	}
	maxAge := startermemoria.DefaultMaxAge
	if liveOpts.Blend.MaxAge > 0 && liveOpts.Blend.MaxAge < maxAge {
		maxAge = liveOpts.Blend.MaxAge
	}
	return liveBundle.IsFresh(nowUnix, maxAge) && liveBundle.IsFresh(nowUnix, startermemoria.DefaultMaxAge)
}

// memoriaRolloutEligibilityLocked reports whether an active rollout is loaded
// and whether ls is currently permitted to apply one-sided upward duration
// assist. Requires BOTH the target swarm and its root swarm to have matched the
// cohort/pin/freshness gate at registration/restore. Uses only the leaf mutex.
func (m *Manager) memoriaRolloutEligibilityLocked(ls *liveSwarm) (active, treat bool) {
	if m == nil || m.memory == nil || m.memory.rollout == nil || ls == nil {
		return false, false
	}
	r := m.memory.rollout
	rootKey := decisions.HashMemoriaRolloutRoot(memoryRoot(ls))
	swarmKey := decisions.HashMemoriaRolloutRoot(ls.swarmID)
	r.mu.RLock()
	if r.ledgerBroken || r.cfg == nil || !r.cfg.Enabled || !r.cfg.Stage.IsActive() {
		r.mu.RUnlock()
		return false, false
	}
	cfg := r.cfg
	rec, hasRec := r.assignments[rootKey]
	rootMatched := r.cohortMatch[rootKey]
	swarmMatched := r.cohortMatch[swarmKey]
	savedPol, hasPol := r.cohortPolicy[swarmKey]
	r.mu.RUnlock()

	if !hasRec || !rootMatched || !swarmMatched || !hasPol || rec.RolloutID != cfg.RolloutID || rec.ProtocolDigest != cfg.ProtocolDigest {
		return true, false
	}
	if rec.Role != decisions.MemoriaRolloutRoleTreatment {
		return true, false
	}
	// Recheck live effective policy (catches child policy overrides applied right
	// after registration by applyNestedDynamicModelPolicy and live manager updates).
	if m.dynamicModel == nil {
		return true, false
	}
	livePol := m.dynamicModel.effectivePolicyLocked(ls)
	if !livePol.StartRoutingEnabled || !isTaperActuatingMode(livePol.Mode) || livePol.TreatmentPct != 100 ||
		(rolloutPolicyKey{mode: livePol.Mode, startRouting: livePol.StartRoutingEnabled, treatmentPct: livePol.TreatmentPct}) != savedPol {
		return true, false
	}
	// Fail closed immediately if NECTERE_STARTER_MEMORIA changed away from the qualified mode.
	if string(starterMemoriaMode()) != cfg.StarterMode {
		return true, false
	}
	return true, true
}

// RollbackMemoriaRollout immediately stops new rollout treatments on m, restores
// forecast on that path, and atomically persists the rolled-back config file
// (when loaded from disk) so the rollback survives restart. It never deletes
// observations, historical assignments, or pins, and never mutates running
// task leases or member models.
func (m *Manager) RollbackMemoriaRollout(actor, reason string, at time.Time, safetyFault, guardrailBreach bool) error {
	if m == nil || m.memory == nil || m.memory.rollout == nil {
		return nil
	}
	r := m.memory.rollout
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cfg == nil {
		return nil
	}
	rolled := r.cfg.Rollback(actor, reason, at, safetyFault, guardrailBreach)
	// Apply in memory first so new treatments stop immediately even if disk persistence fails.
	r.cfg = &rolled
	clear(r.cohortMatch)
	clear(r.cohortPolicy)
	if r.configPath == "" {
		return nil
	}
	raw, err := json.MarshalIndent(rolled, "", "  ")
	if err != nil {
		return err
	}
	return writeRegularFileAtomic(r.configPath, append(raw, '\n'), rolloutAssignmentsFilePerms, true)
}

// MemoriaRolloutStatus returns a privacy-preserving summary of the rollout state.
func (m *Manager) MemoriaRolloutStatus() decisions.MemoriaRolloutSummary {
	if m == nil || m.memory == nil || m.memory.rollout == nil {
		return (*decisions.MemoriaRolloutConfig)(nil).RedactedSummary()
	}
	r := m.memory.rollout
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.ledgerBroken {
		return decisions.MemoriaRolloutSummary{
			Stage:              decisions.MemoriaRolloutStageOff,
			RollbackReason:     "assignments_unreadable",
			DefaultRemainsSafe: true,
		}
	}
	return r.cfg.RedactedSummary()
}

// LookupMemoriaRolloutAssignment reads the persisted historical assignment for
// rootID (if any), including after rollout rollback or unsetting the rollout env var.
func (m *Manager) LookupMemoriaRolloutAssignment(rootID string) (MemoriaRolloutAssignment, bool, error) {
	if m == nil || m.memory == nil || rootID == "" {
		return MemoriaRolloutAssignment{}, false, nil
	}
	rootKey := decisions.HashMemoriaRolloutRoot(rootID)
	if r := m.memory.rollout; r != nil {
		r.mu.RLock()
		rec, ok := r.assignments[rootKey]
		broken := r.ledgerBroken
		r.mu.RUnlock()
		if broken {
			return MemoriaRolloutAssignment{}, false, errors.New("swarm: rollout assignments ledger unreadable")
		}
		return rec, ok, nil
	}
	loaded, err := readRolloutAssignmentsFile(filepath.Join(m.memory.dir, rolloutAssignmentsFile))
	if err != nil {
		return MemoriaRolloutAssignment{}, false, err
	}
	rec, ok := loaded[rootKey]
	return rec, ok, nil
}

// MemoriaRolloutStageCounts returns persisted per-role assignment counts for the
// active (or rolled-back) rollout at stage.
func (m *Manager) MemoriaRolloutStageCounts(stage decisions.MemoriaRolloutStage) (MemoriaRolloutStageCounts, error) {
	if m == nil || m.memory == nil || m.memory.rollout == nil {
		return MemoriaRolloutStageCounts{Stage: stage}, nil
	}
	r := m.memory.rollout
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.ledgerBroken {
		return MemoriaRolloutStageCounts{Stage: stage}, errors.New("swarm: rollout assignments ledger unreadable")
	}
	if r.cfg == nil {
		return MemoriaRolloutStageCounts{Stage: stage}, nil
	}
	return countRolloutAssignments(r.assignments, r.cfg.RolloutID, r.cfg.ProtocolDigest, stage), nil
}

// ReadMemoriaRolloutStageCounts reads persisted per-role assignment counts for
// (rolloutID, protocolDigest, stage) directly from assignPath.
func ReadMemoriaRolloutStageCounts(assignPath, rolloutID, protocolDigest string, stage decisions.MemoriaRolloutStage) (MemoriaRolloutStageCounts, error) {
	loaded, err := readRolloutAssignmentsFile(assignPath)
	if err != nil {
		return MemoriaRolloutStageCounts{Stage: stage}, err
	}
	return countRolloutAssignments(loaded, rolloutID, protocolDigest, stage), nil
}

func countRolloutAssignments(assignments map[string]MemoriaRolloutAssignment, rolloutID, protocolDigest string, stage decisions.MemoriaRolloutStage) MemoriaRolloutStageCounts {
	out := MemoriaRolloutStageCounts{
		RolloutID:      rolloutID,
		ProtocolDigest: protocolDigest,
		Stage:          stage,
	}
	for _, rec := range assignments {
		if rec.RolloutID != rolloutID || rec.ProtocolDigest != protocolDigest || rec.Stage != stage {
			continue
		}
		out.TotalRoots++
		switch rec.Role {
		case decisions.MemoriaRolloutRoleTreatment:
			out.TreatedRoots++
		case decisions.MemoriaRolloutRoleHoldback:
			out.HoldbackRoots++
		case decisions.MemoriaRolloutRoleForecast:
			out.BaselineRoots++
		}
	}
	return out
}

func readRolloutAssignmentsFile(path string) (map[string]MemoriaRolloutAssignment, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("swarm: rollout assignments must be a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !os.SameFile(info, fi) || !fi.Mode().IsRegular() {
		return nil, errors.New("swarm: rollout assignments must remain a regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxRolloutAssignmentsBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxRolloutAssignmentsBytes {
		return nil, errors.New("swarm: rollout assignments file exceeds limit")
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("swarm: rollout assignments must be a JSON object")
	}
	if dup, err := decisions.HasDuplicateJSONKey(trimmed); err != nil || dup {
		return nil, errors.New("swarm: invalid or duplicate-key rollout assignments JSON")
	}
	var out map[string]MemoriaRolloutAssignment
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil || out == nil {
		return nil, fmt.Errorf("swarm: invalid rollout assignments JSON: %v", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("swarm: trailing data in rollout assignments JSON")
	}
	return out, nil
}

func writeRolloutAssignmentsAtomic(path string, assignments map[string]MemoriaRolloutAssignment) error {
	raw, err := json.Marshal(assignments)
	if err != nil {
		return err
	}
	if len(raw) > maxRolloutAssignmentsBytes {
		return fmt.Errorf("swarm: rollout assignments JSON exceeds %d-byte limit", maxRolloutAssignmentsBytes)
	}
	return writeRegularFileAtomic(path, raw, rolloutAssignmentsFilePerms, false)
}

func writeRegularFileAtomic(path string, data []byte, perm os.FileMode, rejectExistingSymlink bool) error {
	if rejectExistingSymlink {
		if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
			return errors.New("swarm: target rollout file is not a regular file")
		}
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, rolloutAssignmentsDirPerms); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".memoria-rollout-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

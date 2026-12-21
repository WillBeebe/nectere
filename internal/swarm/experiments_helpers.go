package swarm

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
)

func (m *Manager) deferPrecheckWitnesses(swarmID, taskName string, gen uint64, witnessNames []string, wtuAvoidedEst float64, artSlot, artDigest string, artSize int64, reportBytes []byte, hasScriptum bool, now time.Time) {
	if m == nil || swarmID == "" || taskName == "" || len(witnessNames) == 0 {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var rawCopy []byte
	if len(reportBytes) > 0 && len(reportBytes) <= 1<<20 {
		rawCopy = slices.Clone(reportBytes)
	}
	rt.deferredPrecheck.Store(expPrecheckMapKey(swarmID, taskName, gen), &precheckDeferredEntry{
		deferredAt:    now,
		witnessNames:  slices.Clone(witnessNames),
		reportBytes:   rawCopy,
		artSlot:       artSlot,
		artDigest:     artDigest,
		wtuAvoidedEst: max(0.0, wtuAvoidedEst),
		artSize:       artSize,
		hasScriptum:   hasScriptum,
	})
}

func clonePrecheckDeferredEntry(ent *precheckDeferredEntry) *precheckDeferredEntry {
	if ent == nil {
		return nil
	}
	return &precheckDeferredEntry{
		deferredAt:    ent.deferredAt,
		witnessNames:  slices.Clone(ent.witnessNames),
		reportBytes:   ent.reportBytes,
		artSlot:       ent.artSlot,
		artDigest:     ent.artDigest,
		wtuAvoidedEst: ent.wtuAvoidedEst,
		artSize:       ent.artSize,
		hasScriptum:   ent.hasScriptum,
	}
}

func (m *Manager) peekDeferredPrecheckWitnesses(swarmID, taskName string, gen uint64) (*precheckDeferredEntry, bool) {
	if m == nil || swarmID == "" || taskName == "" {
		return nil, false
	}
	rt := m.expRuntime()
	if rt == nil {
		return nil, false
	}
	raw, ok := rt.deferredPrecheck.Load(expPrecheckMapKey(swarmID, taskName, gen))
	if !ok || raw == nil {
		return nil, false
	}
	return clonePrecheckDeferredEntry(raw.(*precheckDeferredEntry)), true
}

func (m *Manager) popDeferredPrecheckWitnesses(swarmID, taskName string, gen uint64) (*precheckDeferredEntry, bool) {
	if m == nil || swarmID == "" || taskName == "" {
		return nil, false
	}
	rt := m.expRuntime()
	if rt == nil {
		return nil, false
	}
	raw, ok := rt.deferredPrecheck.LoadAndDelete(expPrecheckMapKey(swarmID, taskName, gen))
	if !ok || raw == nil {
		return nil, false
	}
	return clonePrecheckDeferredEntry(raw.(*precheckDeferredEntry)), true
}

// IsPrecheckWitnessDeferred reports whether witnessName is currently deferred behind
// a Flash pre-check review for (swarmID, taskName, gen), auto-expiring after 5m.
func (m *Manager) IsPrecheckWitnessDeferred(swarmID, taskName string, gen uint64, witnessName string, now time.Time) bool {
	if m == nil || swarmID == "" || taskName == "" || witnessName == "" {
		return false
	}
	rt := m.expRuntime()
	if rt == nil {
		return false
	}
	key := expPrecheckMapKey(swarmID, taskName, gen)
	raw, ok := rt.deferredPrecheck.Load(key)
	if !ok || raw == nil {
		return false
	}
	ent := raw.(*precheckDeferredEntry)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if now.Sub(ent.deferredAt) >= precheckDeferredTTL {
		rt.deferredPrecheck.Delete(key)
		return false
	}
	return slices.Contains(ent.witnessNames, witnessName)
}

func (m *Manager) markPrecheckCaught(swarmID, taskName string, wtuAvoided float64) {
	if m == nil || swarmID == "" || taskName == "" {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	key := expTaskMapKey(swarmID, taskName)
	addWTU := max(0.0, wtuAvoided)
	if prev, ok := rt.precheckCaught.Load(key); ok {
		pe := prev.(precheckCaughtEntry)
		addWTU += pe.wtuAvoided
	}
	rt.precheckCaught.Store(key, precheckCaughtEntry{wtuAvoided: addWTU, caught: true})
}

func (m *Manager) verifierRotationThresholdForTaskLocked(mem *MemberRecord, unitKey string) (threshold int, ctxExceeded bool) {
	base := verifierRotationThresholdForMember(mem)
	if mem == nil || !isWTUMemberModel(mem) {
		return base, false
	}
	if m != nil && strings.TrimSpace(unitKey) != "" {
		if enabled, _ := m.IsExperimentEnabledFast("wtu_verifier_rotate_2", unitKey); enabled {
			if base > 2 {
				base = 2
			}
			if estimateConvCtxTokens(m.usageTracker, mem.ConversationID) >= 64000 {
				ctxExceeded = true
			}
		}
	}
	return base, ctxExceeded
}

func (m *Manager) enqueueFariCandidateScan(workspaceRoot string, ownedPaths []string, swarmID, taskName, memberName, expID, arm string) {
	if m == nil || m.closing.Load() || strings.TrimSpace(workspaceRoot) == "" || len(ownedPaths) == 0 {
		return
	}
	var st *decisions.Store
	if r := m.JevRunner(); r != nil {
		st = r.Store()
	}
	if st == nil && m.bucketCtrl == nil {
		return
	}
	tr := m.ensureExperimentTracker()
	if tr == nil {
		return
	}
	tr.enqueue(expAsyncEvent{
		kind: expEvScanFariCandidates,
		fariScan: &expScanFariPayload{
			Manager:       m,
			Store:         st,
			OwnedPaths:    slices.Clone(ownedPaths),
			WorkspaceRoot: workspaceRoot,
			SwarmID:       swarmID,
			TaskName:      taskName,
			MemberName:    memberName,
			ExperimentID:  expID,
			Arm:           arm,
			Now:           m.nowForLineage().UTC(),
		},
	})
}

// ExperimentRegistry returns a registry facade backed by the Manager's
// attached Jev ShadowRunner SQLite store, or nil if unavailable.
func (m *Manager) ExperimentRegistry() *decisions.ExperimentRegistry {
	if m == nil {
		return nil
	}
	runner := m.JevRunner()
	if runner == nil {
		return nil
	}
	return decisions.NewExperimentRegistry(runner.Store())
}

// EvalExperiment evaluates flagKey for unitKey against the Manager's experiment
// registry, failing closed to control (Enabled=false) when the manager,
// JevRunner, or SQLite store is nil or returns an error.
func (m *Manager) EvalExperiment(ctx context.Context, flagKey, unitKey string) decisions.ExperimentEvalResult {
	failClosed := decisions.ExperimentEvalResult{
		FlagKey: strings.TrimSpace(flagKey),
		Arm:     decisions.ArmControl,
		Enabled: false,
	}
	reg := m.ExperimentRegistry()
	if reg == nil {
		return failClosed
	}
	res, err := reg.EvalExperiment(ctx, flagKey, unitKey)
	if err != nil {
		return failClosed
	}
	return res
}

// IsExperimentEnabled reports whether EvalExperiment enables treatment for
// (flagKey, unitKey). Fails closed (false) when unavailable or on error.
func (m *Manager) IsExperimentEnabled(ctx context.Context, flagKey, unitKey string) bool {
	return m.EvalExperiment(ctx, flagKey, unitKey).Enabled
}

// ActiveArmVector returns the persisted sticky experiment_id -> arm mapping for
// unitKey, failing closed to an empty map when unavailable or on error.
func (m *Manager) ActiveArmVector(ctx context.Context, unitKey string) map[string]string {
	reg := m.ExperimentRegistry()
	if reg == nil {
		return map[string]string{}
	}
	vec, err := reg.ActiveArmVector(ctx, unitKey)
	if err != nil || vec == nil {
		return map[string]string{}
	}
	return vec
}

// FlushExperiments blocks until all previously enqueued asynchronous claim and
// settlement experiment hooks have completed SQLite persistence, or until ctx
// is cancelled. Safe to call when no experiments tracker is active.
func (m *Manager) FlushExperiments(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	tr := m.experiments.Load()
	if tr == nil {
		return nil
	}
	return tr.flush(ctx)
}

func (tr *experimentTracker) handlePersistSticky(p *expStickyPayload) {
	if tr == nil || p == nil || p.Registry == nil || p.FlagKey == "" || p.UnitKey == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()
	res, err := p.Registry.EvalExperiment(ctx, p.FlagKey, p.UnitKey)
	if err == nil && tr.mgr != nil && res.ExperimentID != "" && decisions.IsOccupyingExperimentState(res.State) {
		if rt := tr.mgr.expRuntime(); rt != nil {
			rt.stickyCache.Store(expStickyCacheKey(res.ExperimentID, p.UnitKey), res)
		}
	}
}

func (tr *experimentTracker) handleFariCandidateScan(p *expScanFariPayload) {
	if tr == nil || p == nil || strings.TrimSpace(p.WorkspaceRoot) == "" || len(p.OwnedPaths) == 0 {
		return
	}
	absRoot, err := filepath.Abs(filepath.Clean(p.WorkspaceRoot))
	if err != nil || absRoot == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), experimentTrackerOpTimout)
	defer cancel()
	nowNs := p.Now.UnixNano()
	if nowNs <= 0 {
		nowNs = time.Now().UTC().UnixNano()
	}
	scanned := 0
	seen := make(map[string]struct{}, fariScanMaxFiles)

	scanFile := func(absFile, relSlash string) {
		if scanned >= fariScanMaxFiles {
			return
		}
		if _, dup := seen[absFile]; dup {
			return
		}
		seen[absFile] = struct{}{}
		if !strings.HasSuffix(strings.ToLower(relSlash), ".go") {
			return
		}
		fi, lErr := os.Lstat(absFile)
		if lErr != nil || !fi.Mode().IsRegular() || fi.Size() > fariScanMaxFileBytes {
			return
		}
		f, oErr := os.Open(absFile)
		if oErr != nil {
			return
		}
		data, rErr := io.ReadAll(io.LimitReader(f, fariScanMaxFileBytes+1))
		_ = f.Close()
		if rErr != nil || len(data) > fariScanMaxFileBytes {
			return
		}
		scanned++
		cands, sErr := decisions.ScanGoFileForFariCandidates(relSlash, data)
		if sErr != nil || len(cands) == 0 {
			return
		}
		for _, c := range cands {
			c.SwarmID = p.SwarmID
			c.TaskName = p.TaskName
			c.MemberName = p.MemberName
			c.ExperimentID = p.ExperimentID
			c.Arm = p.Arm
			if c.CreatedAtNs == 0 {
				c.CreatedAtNs = nowNs
			}
			if p.Manager != nil && p.Manager.bucketCtrl != nil {
				p.Manager.bucketCtrl.RecordFariCandidate(c)
			} else if p.Store != nil {
				_ = p.Store.RecordFariCandidate(ctx, c)
			}
		}
	}

	for _, rawPath := range p.OwnedPaths {
		if scanned >= fariScanMaxFiles {
			break
		}
		trimmed := strings.TrimSpace(rawPath)
		if trimmed == "" {
			continue
		}
		var candAbs string
		if filepath.IsAbs(trimmed) {
			candAbs = filepath.Clean(trimmed)
		} else {
			candAbs = filepath.Clean(filepath.Join(absRoot, trimmed))
		}
		rel, relErr := filepath.Rel(absRoot, candAbs)
		if relErr != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			continue
		}
		fi, lErr := os.Lstat(candAbs)
		if lErr != nil || fi.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if fi.IsDir() {
			_ = filepath.WalkDir(candAbs, func(path string, d os.DirEntry, wErr error) error {
				if wErr != nil || scanned >= fariScanMaxFiles {
					return nil
				}
				if d.Type()&os.ModeSymlink != 0 {
					if d.IsDir() {
						return filepath.SkipDir
					}
					return nil
				}
				if d.IsDir() {
					return nil
				}
				subRel, sErr := filepath.Rel(absRoot, path)
				if sErr != nil || subRel == "." || strings.HasPrefix(subRel, "..") || filepath.IsAbs(subRel) {
					return nil
				}
				scanFile(path, filepath.ToSlash(subRel))
				return nil
			})
			continue
		}
		scanFile(candAbs, filepath.ToSlash(rel))
	}
}

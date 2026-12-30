package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
)

func isTaskRecordMultiFileConcurrency(swarmID string, t *TaskRecord) bool {
	if t == nil || t.ReadOnly {
		return false
	}
	if !HasMultiFileOwnedScope(t.OwnedPaths) && !hasSwarmDirGlobTask(swarmID, t.Name) {
		return false
	}
	return HasConcurrencySignal(t.Name, t.Purpose, "", t.CapabilityTags, t.OwnedPaths)
}

func (ls *liveSwarm) isTaskNameMultiFileConcurrencyLocked(taskName string) bool {
	if ls == nil || !ls.aggregate.Hydrated() {
		return false
	}
	rawTask := strings.TrimSpace(taskName)
	if rawTask == "" {
		return false
	}
	t := ls.aggregate.Task(sanitizeName(rawTask))
	if t == nil {
		t = ls.aggregate.Task(rawTask)
	}
	return isTaskRecordMultiFileConcurrency(ls.swarmID, t)
}

func inferPrefixTaskRoutingLocked(swarmID string, tasks map[string]*TaskRecord, taskPrefix string) (tier string, readOnly bool, multiFileConc bool) {
	pfx := sanitizeName(taskPrefix)
	if pfx == "" {
		return "", false, false
	}
	unanimous := ""
	mixedTier := false
	hasEmptyTier := false
	allReadOnly := true
	anyNonTrivial := false
	allMultiConc := true
	matched := 0
	for _, t := range tasks {
		if t == nil || t.Assignee != "" || !strings.HasPrefix(t.Name, pfx) {
			continue
		}
		switch t.Status {
		case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths:
		default:
			continue
		}
		matched++
		if !t.ReadOnly {
			allReadOnly = false
		}
		if !isTaskRecordMultiFileConcurrency(swarmID, t) {
			allMultiConc = false
		}
		tTier := NormalizeCostTier(t.CostTier)
		if tTier == "" {
			hasEmptyTier = true
			continue
		}
		if tTier != CostTierTrivial {
			anyNonTrivial = true
		}
		if unanimous == "" {
			unanimous = tTier
		} else if unanimous != tTier {
			mixedTier = true
		}
	}
	if matched == 0 {
		return "", false, false
	}
	outTier := unanimous
	if mixedTier || hasEmptyTier {
		outTier = ""
	}
	readOnly = allReadOnly && !anyNonTrivial
	if allMultiConc && !readOnly {
		multiFileConc = true
		if outTier == "" {
			outTier = CostTierComplex
		}
	}
	return outTier, readOnly, multiFileConc
}

// inferPrefixTaskContextLocked infers unanimous non-empty CostTier and whether all
// matching unclaimed/waiting tasks under taskPrefix are ReadOnly without non-trivial tiers.
func inferPrefixTaskContextLocked(tasks map[string]*TaskRecord, taskPrefix string) (string, bool) {
	tier, readOnly, _ := inferPrefixTaskRoutingLocked("", tasks, taskPrefix)
	return tier, readOnly
}

// inferSpawnTaskContextLocked infers unanimous task CostTier and whether the target
// task(s) are ReadOnly with empty/trivial tier. Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnTaskContextLocked(taskName, taskPrefix string) (string, bool) {
	tier, readOnly, _ := ls.inferSpawnTaskRoutingLocked(taskName, taskPrefix, "", "", nil, nil)
	return tier, readOnly
}

func (ls *liveSwarm) inferSpawnTaskScopeLocked(taskName, taskPrefix, memberName, brief string, tags, scopedPaths []string) (modelguide.ProtectedScope, eligibilityOptions) {
	rec := ls.lookupTaskLocked(taskName)
	opt := ls.eligibilityOptionsForTaskLocked(nil, rec)
	scope := inheritedProtectedScope(opt.Lineage, opt.ParentScope)
	if rec != nil {
		scope = unionScopeWithoutReadOnly(scope, classifyTaskRecordScope(rec, true))
	} else if pfx := sanitizeName(taskPrefix); ls != nil && ls.aggregate.Hydrated() && pfx != "" {
		for _, t := range ls.aggregate.Tasks() {
			if t != nil && t.Assignee == "" && !IsTaskTerminalStatus(t.Status) && strings.HasPrefix(t.Name, pfx) {
				scope = unionScopeWithoutReadOnly(scope, classifyTaskRecordScope(t, true))
			}
		}
	}
	hints := append(append([]string{memberName, brief}, tags...), scopedPaths...)
	_, hintScope, _, _ := classifyEligibilityScope(false, hints...)
	opt.ParentScope = unionScopeWithoutReadOnly(scope, hintScope)
	opt.Hints = append(slices.Clone(opt.Hints), hints...)
	return opt.ParentScope, opt
}

// inferSpawnTaskRoutingLocked infers task CostTier, ReadOnly, and whether the target
// task(s) (or fallback scoped paths + brief/tags) classify as multi-file concurrency work.
// Caller MUST hold ls.mu; performs no RPCs.
func (ls *liveSwarm) inferSpawnTaskRoutingLocked(taskName, taskPrefix, memberName, brief string, tags, scopedPaths []string) (tier string, readOnly bool, multiFileConc bool) {
	if ls != nil && ls.aggregate.Hydrated() {
		if rawTask := strings.TrimSpace(taskName); rawTask != "" {
			t := ls.aggregate.Task(sanitizeName(rawTask))
			if t == nil {
				t = ls.aggregate.Task(rawTask)
			}
			if t != nil {
				tTier := NormalizeCostTier(t.CostTier)
				if isTaskRecordMultiFileConcurrency(ls.swarmID, t) {
					if tTier == "" {
						tTier = CostTierComplex
					}
					return tTier, t.ReadOnly, true
				}
				return tTier, t.ReadOnly, false
			}
		} else if strings.TrimSpace(taskPrefix) != "" {
			tTier, ro, conc := inferPrefixTaskRoutingLocked(ls.swarmID, ls.aggregate.Tasks(), taskPrefix)
			if tTier != "" || ro || conc {
				return tTier, ro, conc
			}
		} else {
			// When a pool worker spawns without TaskName/TaskPrefix, elevate only if all
			// currently unclaimed/waiting tasks in the swarm classify as multi-file concurrency.
			matched, allConc, allCritical := 0, true, true
			for _, t := range ls.aggregate.Tasks() {
				if t == nil || t.Assignee != "" {
					continue
				}
				switch t.Status {
				case TaskStatusUnclaimed, TaskStatusWaitingDeps, TaskStatusWaitingGate, TaskStatusWaitingPaths:
				default:
					continue
				}
				matched++
				if !isTaskRecordMultiFileConcurrency(ls.swarmID, t) {
					allConc = false
					break
				}
				if NormalizeCostTier(t.CostTier) != CostTierCritical {
					allCritical = false
				}
			}
			if matched > 0 && allConc {
				if allCritical {
					return CostTierCritical, false, true
				}
				return CostTierComplex, false, true
			}
		}
	}
	if IsMultiFileConcurrencyTask(memberName, brief, "", scopedPaths, tags) {
		return CostTierComplex, false, true
	}
	return "", false, false
}

func snapshotTaskForSchedule(t *TaskRecord) *TaskRecord {
	if t == nil {
		return nil
	}
	return &TaskRecord{
		Name:                 t.Name,
		Purpose:              t.Purpose,
		HeavyCompute:         t.HeavyCompute,
		HeavyComputeExplicit: t.HeavyComputeExplicit,
		ReadOnly:             t.ReadOnly,
		CapabilityTags:       append([]string(nil), t.CapabilityTags...),
		OwnedPaths:           append([]string(nil), t.OwnedPaths...),
	}
}

func resolveTaskPrefixScheduleSnapLocked(ls *liveSwarm, prefix string) (snap *TaskRecord, explicitLight bool) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return nil, false
	}
	raw := strings.TrimSpace(prefix)
	if raw == "" {
		return nil, false
	}
	sanitized := sanitizeName(raw)
	var bestHeavy *TaskRecord
	var bestLight *TaskRecord
	matched := 0
	explicitLightCount := 0
	for _, t := range ls.aggregate.Tasks() {
		if t == nil || IsTaskTerminalStatus(t.Status) {
			continue
		}
		if !(strings.HasPrefix(t.Name, sanitized) || strings.HasPrefix(t.Name, raw)) {
			continue
		}
		matched++
		dec := taskRecordHeavyDecision(t, "", 0, 0)
		if dec.HeavyCompute {
			if bestHeavy == nil || len(t.OwnedPaths) > len(bestHeavy.OwnedPaths) ||
				(len(t.OwnedPaths) == len(bestHeavy.OwnedPaths) && t.Name < bestHeavy.Name) {
				bestHeavy = t
			}
			continue
		}
		if t.HeavyComputeExplicit || (!t.ReadOnly && InferHeavyCompute(t.Name, t.Purpose, t.CapabilityTags)) {
			explicitLightCount++
		}
		if bestLight == nil || len(t.OwnedPaths) < len(bestLight.OwnedPaths) ||
			(len(t.OwnedPaths) == len(bestLight.OwnedPaths) && t.Name < bestLight.Name) {
			bestLight = t
		}
	}
	if bestHeavy != nil {
		return snapshotTaskForSchedule(bestHeavy), false
	}
	if matched > 0 {
		return snapshotTaskForSchedule(bestLight), explicitLightCount > 0
	}
	return nil, false
}

// inferSpawnHeavyComputeLocked resolves whether the target task(s) or member brief
// represent heavy compute/build/test work. explicitLightOverride is true when an
// existing TaskRecord explicitly suppressed heavy compute (or keyword-inferred heavy
// compute) to false.
// Caller MUST hold ls.mu.
func (ls *liveSwarm) inferSpawnHeavyComputeLocked(taskName, taskPrefix, memberName, brief string, tags []string) (heavy bool, explicitLightOverride bool) {
	if ls != nil && ls.aggregate.Hydrated() {
		if rawTask := strings.TrimSpace(taskName); rawTask != "" {
			t := ls.aggregate.Task(sanitizeName(rawTask))
			if t == nil {
				t = ls.aggregate.Task(rawTask)
			}
			if t != nil {
				dec := taskRecordHeavyDecision(t, "", 0, 0)
				if !dec.HeavyCompute && (t.HeavyComputeExplicit || (!t.ReadOnly && InferHeavyCompute(t.Name, t.Purpose, t.CapabilityTags))) {
					return false, true
				}
				return dec.HeavyCompute, false
			}
			return InferHeavyCompute(rawTask, brief, tags), false
		}
		if prefix := strings.TrimSpace(taskPrefix); prefix != "" {
			if snap, explicitLight := resolveTaskPrefixScheduleSnapLocked(ls, prefix); snap != nil {
				dec := taskRecordHeavyDecision(snap, "", 0, 0)
				return dec.HeavyCompute, !dec.HeavyCompute && explicitLight
			}
			return InferHeavyCompute(prefix, brief, tags), false
		}
	}
	return InferHeavyCompute(memberName, brief, tags), false
}

func (m *Manager) resolveEffectivePlacementPolicy(reqPolicy, swarmPolicy string) string {
	fallback := strings.TrimSpace(os.Getenv(EnvMeshPlacementPolicy))
	if m != nil {
		fallback = m.DefaultPlacementPolicy()
	}
	return placement.ResolvePolicy(reqPolicy, swarmPolicy, fallback)
}

func (m *Manager) isLocalUnderPressure(modelFamily, bucketID, role string, tracker *rootTreeTracker) bool {
	if m == nil {
		return false
	}
	facts := placement.PressureFacts{LocalLimit: m.maxLocalActiveLimit()}
	if m.localActive != nil {
		facts.LocalActive = m.localActive.Count()
	}
	if tracker != nil {
		facts.TreeActive = tracker.ConcurrentActiveCount()
		facts.TreeLimit = tracker.ConcurrentActiveLimit()
	}
	if m.quotaCtrl != nil {
		facts.FamilyFrozen = modelFamily != "" && m.quotaCtrl.IsFrozen(modelFamily)
		facts.FamilyWaiters = m.quotaCtrl.HasWaiters()
	}
	if m.bucketCtrl != nil {
		facts.BucketFamilyExhausted = modelFamily != "" && m.bucketCtrl.IsFamilyExhausted(modelFamily)
		facts.BucketFamilyFrozen = modelFamily != "" && role != "" && m.bucketCtrl.IsFamilyFrozenForRole(modelFamily, role)
		facts.BucketFrozen = bucketID != "" && m.bucketCtrl.IsBucketFrozen(bucketID)
		facts.BucketDegraded = bucketID != "" && m.bucketCtrl.IsBucketDegradedQuota(bucketID)
		facts.BucketWaiters = m.bucketCtrl.HasWaiters()
	}
	return placement.LocalUnderPressure(facts)
}

// spawnSlotReservationKey names the virtual remote slot a spawning member holds between
// host selection and the chosen peer's next capacity heartbeat. It is stable per
// (swarm, member) so a retried spawn replaces its own reservation instead of adding one.
func spawnSlotReservationKey(swarmID, memberName string) string {
	swarmID = strings.TrimSpace(swarmID)
	memberName = strings.ToLower(strings.TrimSpace(memberName))
	if swarmID == "" || memberName == "" {
		return ""
	}
	return swarmID + ":" + memberName
}

func memberPlacementPeerKey(transport, comlinkPeer string) string {
	if transport == TransportComlink {
		if p := strings.TrimSpace(comlinkPeer); p != "" {
			return p
		}
	}
	return "local"
}

// snapshotVerifierPeerCounts returns per-host counts of live (non-killed) and
// currently in-flight RoleVerifier members in ls. Caller MUST NOT hold ls.mu.
func (ls *liveSwarm) snapshotVerifierPeerCounts() map[string]int {
	if ls == nil {
		return nil
	}
	ls.verifierPlaceMu.Lock()
	defer ls.verifierPlaceMu.Unlock()
	return ls.snapshotVerifierPeerCountsLocked()
}

// snapshotVerifierPeerCountsLocked requires ls.verifierPlaceMu and MUST NOT be called with ls.mu held.
func (ls *liveSwarm) snapshotVerifierPeerCountsLocked() map[string]int {
	var counts map[string]int
	var committed map[string]struct{}
	add := func(peer string) {
		if counts == nil {
			counts = make(map[string]int)
		}
		counts[peer]++
	}
	ls.mu.RLock()
	if ls.aggregate.Hydrated() {
		for _, mem := range ls.aggregate.Members() {
			if mem == nil || mem.State == MemberStateKilled || mem.Role != RoleVerifier {
				continue
			}
			add(memberPlacementPeerKey(mem.Transport, mem.ComlinkPeer))
			if len(ls.verifierPlaceInFlight) > 0 {
				if committed == nil {
					committed = make(map[string]struct{})
				}
				committed[mem.Name] = struct{}{}
			}
		}
	}
	ls.mu.RUnlock()
	for name, peer := range ls.verifierPlaceInFlight {
		if _, exists := committed[name]; exists {
			continue
		}
		add(peer)
	}
	return counts
}

func (ls *liveSwarm) releaseInFlightVerifierPeer(name string) {
	if ls == nil || name == "" {
		return
	}
	ls.verifierPlaceMu.Lock()
	delete(ls.verifierPlaceInFlight, name)
	ls.verifierPlaceMu.Unlock()
}

// selectSpawnHostForProfile normalizes host/model hints, preserves PeerStandingDeltas
// and explicit light overrides, and delegates spawn placement through unified
// comlink_hooks host profile selection.
func (m *Manager) selectSpawnHostForProfile(disp FederationDispatcher, req RemoteHostProfileRequest, explicitLightOverride bool) (RemoteHostProfileSelection, error) {
	if m == nil {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "swarm_manager_nil"}, errors.New("swarm manager unavailable")
	}
	req.RequiredHostKind = NormalizeHostKind(req.RequiredHostKind)
	req.PreferredHostKind = NormalizeHostKind(req.PreferredHostKind)
	req.ModelFamily = NormalizeProviderFamily(req.ModelFamily)
	if len(req.PeerStandingDeltas) == 0 {
		req.PeerStandingDeltas = m.standingPlacementDeltasForSwarm(req.SwarmID)
	}
	if explicitLightOverride {
		req.ExplicitLightOverride = true
		req.HeavyCompute = false
	}
	if disp != nil {
		return m.selectHostForTaskProfileWithDispatcher(disp, req)
	}
	return m.selectHostForTaskProfile(req)
}

func splitOpenCodeModelID(s string) (provider, modelID string, ok bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n") || strings.Contains(strings.ToUpper(trimmed), "MODEL_") {
		return "", "", false
	}
	prov, rest, found := strings.Cut(trimmed, "/")
	prov = strings.TrimSpace(prov)
	rest = strings.TrimSpace(rest)
	if !found || prov == "" || rest == "" {
		return "", "", false
	}
	return prov, rest, true
}

func isOpenCodeModelID(s string) bool {
	_, _, ok := splitOpenCodeModelID(s)
	return ok
}

func isComposerModelID(s string) bool {
	// A prefix longer than any literal also prevents a truncated name
	// from matching an exact alias.
	name := strings.ToLower(strings.TrimSpace(s))
	prefix := name[:min(len(name), limits.V1.LiteralBytes+1)]
	res, err := DecideComposerModelID(DecideComposerModelIDInput{Model: faritext.Substring(prefix)})
	return err == nil && res
}

func isClaudeModelID(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.Contains(trimmed, "/") || strings.Contains(strings.ToUpper(trimmed), "MODEL_") {
		return false
	}
	base := strings.ToLower(trimmed)
	if idx := strings.IndexAny(base, ":@["); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	switch base {
	case "claude", "haiku", "sonnet", "opus":
		return true
	}
	return strings.HasPrefix(base, "claude-") ||
		strings.HasPrefix(base, "haiku-") ||
		strings.HasPrefix(base, "sonnet-") ||
		strings.HasPrefix(base, "opus-")
}

func isCursorModelID(s string) bool {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || strings.EqualFold(trimmed, "auto") || strings.HasPrefix(strings.ToLower(trimmed), "auto:") {
		return false
	}
	if strings.Contains(trimmed, "/") || strings.Contains(strings.ToUpper(trimmed), "MODEL_") || IsCodexModelID(trimmed) {
		return false
	}
	low := strings.ToLower(trimmed)
	return isComposerModelID(low) || strings.HasPrefix(low, "claude-") || strings.HasPrefix(low, "gemini-")
}

func inferHostKindFromCatalog(models []lsclient.ModelInfo) string {
	var hasAntigravity, hasOpenCode, hasCursor, hasCodex bool
	nonEmptyCount, claudeCount := 0, 0
	for _, mdl := range models {
		id := strings.TrimSpace(mdl.ModelEnum)
		if id == "" || strings.EqualFold(id, "auto") {
			continue
		}
		nonEmptyCount++
		if strings.Contains(strings.ToUpper(id), "MODEL_") {
			hasAntigravity = true
			continue
		}
		if isOpenCodeModelID(id) {
			hasOpenCode = true
		}
		if isClaudeModelID(id) {
			claudeCount++
		}
		if isCursorModelID(id) {
			hasCursor = true
		}
		if IsCodexModelID(id) {
			hasCodex = true
		}
	}
	if hasAntigravity {
		return harness.HostAntigravity
	}
	if nonEmptyCount == 0 {
		return ""
	}
	switch {
	case hasOpenCode:
		return harness.HostOpenCode
	case claudeCount == nonEmptyCount:
		return harness.HostClaude
	case hasCursor:
		return harness.HostCursor
	case hasCodex:
		return harness.HostCodex
	default:
		return ""
	}
}

func (m *Manager) localHostKind(liveModels []lsclient.ModelInfo) string {
	meta := m.modelHost()
	if hk := NormalizeHostKind(meta.Name); hk != "" {
		return hk
	}
	if hk := NormalizeHostKind(meta.Capabilities.ModelProfile); hk != "" {
		return hk
	}
	return inferHostKindFromCatalog(liveModels)
}

func (m *Manager) localDriverMeta(localHK string) harness.Meta {
	meta := m.modelHost()
	if strings.TrimSpace(meta.Name) == "" && localHK != "" {
		meta.Name = localHK
		meta.Capabilities.CrossFamilyNative = localHK != harness.HostClaude && localHK != harness.HostCodex
	}
	return meta
}

func strictHostKindForModel(rawModel string) string {
	trimmed := strings.TrimSpace(rawModel)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(strings.ToUpper(trimmed), "MODEL_") {
		return harness.HostAntigravity
	}
	if isOpenCodeModelID(trimmed) {
		return harness.HostOpenCode
	}
	if isComposerModelID(trimmed) {
		return harness.HostCursor
	}
	if IsClaudeHostNativeModel(trimmed) {
		return harness.HostClaude
	}
	return ""
}

func inferModelIDProviderFamily(label, enum, requested string) string {
	for _, cand := range []string{enum, label, requested} {
		trimmed := strings.TrimSpace(cand)
		if trimmed == "" {
			continue
		}
		if _, _, fam, _, ok := CanonicalModelSpec(trimmed); ok && fam != "" {
			if norm := NormalizeProviderFamily(fam); norm != "" && norm != "other" {
				return norm
			}
		}
	}
	if fam := NormalizeProviderFamily(inferModelFamily(label, enum, requested)); fam != "" && fam != "other" {
		return fam
	}
	for _, cand := range []string{enum, label, requested} {
		if isComposerModelID(cand) {
			return "composer"
		}
		if prov, _, ok := splitOpenCodeModelID(cand); ok {
			if norm := NormalizeProviderFamily(prov); norm != "" && norm != "other" {
				return norm
			}
		}
	}
	return ""
}

func inferRequestedProviderFamily(rawReqModel, reqProviderFamily string) string {
	if norm := NormalizeProviderFamily(reqProviderFamily); norm != "" {
		return norm
	}
	trimmed := strings.TrimSpace(rawReqModel)
	low := strings.ToLower(trimmed)
	if trimmed == "" || low == "auto" || strings.HasPrefix(low, "auto:") {
		return ""
	}
	return inferModelIDProviderFamily("", "", trimmed)
}

func catalogHasModelExact(models []lsclient.ModelInfo, query string) bool {
	return catalogHasModelExactForGuide(models, query, nil)
}

func catalogHasModelExactForGuide(models []lsclient.ModelInfo, query string, guideAllowed func(enum, label, alias string) bool) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return false
	}
	base := stripCodexEffortSuffix(q)
	for _, mdl := range models {
		if mdl.Disabled {
			continue
		}
		matched := strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) ||
			(base != "" && (strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), base) || strings.EqualFold(strings.TrimSpace(mdl.Label), base))) ||
			slices.ContainsFunc(mdl.AliasHints, func(hint string) bool {
				return strings.EqualFold(strings.TrimSpace(hint), q) || (base != "" && strings.EqualFold(strings.TrimSpace(hint), base))
			})
		if matched && guidePermits(guideAllowed, mdl.ModelEnum, mdl.Label, canonicalAliasForEnum(mdl.ModelEnum)) &&
			(base == q || guidePermits(guideAllowed, q, mdl.Label, canonicalAliasForEnum(mdl.ModelEnum))) {
			return true
		}
	}
	return false
}

func catalogHasFamily(models []lsclient.ModelInfo, family string) bool {
	want := NormalizeProviderFamily(family)
	if want == "" {
		return true
	}
	for _, mdl := range models {
		if mdl.Disabled {
			continue
		}
		if inferModelIDProviderFamily(mdl.Label, mdl.ModelEnum, "") == want {
			return true
		}
	}
	return false
}

func isFamilySupportedLocally(localHK string, liveModels []lsclient.ModelInfo, family string) bool {
	want := NormalizeProviderFamily(family)
	if want == "" {
		return true
	}
	if len(liveModels) > 0 {
		return catalogHasFamily(liveModels, want)
	}
	switch localHK {
	case harness.HostCodex:
		return want == "openai"
	case harness.HostAntigravity:
		if want == "openai" {
			return currentCompiledProfile().has3POpenAI
		}
		return want != "composer"
	case harness.HostClaude:
		return want == "anthropic"
	default:
		return true
	}
}

func isRequestForeignToLocal(localHK string, liveModels []lsclient.ModelInfo, reqHostKind, rawReqModel, requestedFamily string) bool {
	if reqHostKind != "" && localHK != "" && reqHostKind != localHK {
		return true
	}
	trimmed := strings.TrimSpace(rawReqModel)
	low := strings.ToLower(trimmed)
	isAuto := trimmed == "" || low == "auto" || strings.HasPrefix(low, "auto:")
	if !isAuto {
		if strictHK := strictHostKindForModel(trimmed); strictHK != "" && localHK != "" && strictHK != localHK {
			return true
		}
		if !catalogHasModelExact(liveModels, trimmed) {
			switch localHK {
			case harness.HostAntigravity:
				if IsCodexModelID(trimmed) {
					return true
				}
			case harness.HostCodex:
				if hasNonCodexModelMarker(trimmed) || low == "pro" || low == "flash" {
					return true
				}
				if _, _, fam, _, ok := CanonicalModelSpec(trimmed); ok && NormalizeProviderFamily(fam) != "openai" {
					return true
				}
			case harness.HostClaude:
				if IsCodexModelID(trimmed) {
					return true
				}
			}
		}
	}
	if requestedFamily != "" && !isFamilySupportedLocally(localHK, liveModels, requestedFamily) {
		return true
	}
	return false
}

func listOnlineFederationPeers(ctx context.Context, disp FederationDispatcher) ([]FederationPeerInfo, bool) {
	dir, ok := disp.(FederationPeerDirectory)
	if !ok || dir == nil {
		return nil, false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	peers, err := dir.ListFederationPeersForSwarm(ctx, FederationPeerQuery{RequireOnline: true})
	if err != nil {
		return nil, true
	}
	return peers, true
}

func lookupPeerHostKinds(peers []FederationPeerInfo, peerRef string) []string {
	ref := strings.TrimSpace(peerRef)
	if ref == "" || len(peers) == 0 {
		return nil
	}
	refLow := strings.ToLower(ref)
	var prefixMatch []string
	prefixHits := 0
	for i := range peers {
		p := &peers[i]
		if strings.EqualFold(strings.TrimSpace(p.PeerNumber), ref) ||
			strings.EqualFold(strings.TrimSpace(p.PeerShortID), ref) ||
			(strings.TrimSpace(p.HostLabel) != "" && strings.EqualFold(strings.TrimSpace(p.HostLabel), ref)) ||
			(strings.TrimSpace(p.ProfileName) != "" && strings.EqualFold(strings.TrimSpace(p.ProfileName), ref)) {
			return slices.Clone(p.HostKinds)
		}
		if len(refLow) >= 6 && strings.HasPrefix(strings.ToLower(strings.TrimSpace(p.PeerNumber)), refLow) {
			prefixMatch = p.HostKinds
			prefixHits++
		}
	}
	if prefixHits == 1 {
		return slices.Clone(prefixMatch)
	}
	return nil
}

func lookupPeerAvailableTools(peers []FederationPeerInfo, peerRef string) ([]string, bool) {
	ref := strings.TrimSpace(peerRef)
	if ref == "" || len(peers) == 0 {
		return nil, false
	}
	refLow := strings.ToLower(ref)
	var prefixMatch []string
	prefixHits := 0
	for i := range peers {
		p := &peers[i]
		if strings.EqualFold(strings.TrimSpace(p.PeerNumber), ref) ||
			strings.EqualFold(strings.TrimSpace(p.PeerShortID), ref) ||
			(strings.TrimSpace(p.HostLabel) != "" && strings.EqualFold(strings.TrimSpace(p.HostLabel), ref)) ||
			(strings.TrimSpace(p.ProfileName) != "" && strings.EqualFold(strings.TrimSpace(p.ProfileName), ref)) {
			return slices.Clone(p.AvailableTools), true
		}
		if len(refLow) >= 6 && strings.HasPrefix(strings.ToLower(strings.TrimSpace(p.PeerNumber)), refLow) {
			prefixMatch = p.AvailableTools
			prefixHits++
		}
	}
	if prefixHits == 1 {
		return slices.Clone(prefixMatch), true
	}
	return nil, false
}

// WorkspaceModePlacementRequest describes inputs for resolving a member's
// default workspace isolation mode ("cow" | "worktree" | "inherit") via the
// compiled Fari workspace_mode_policy.
type WorkspaceModePlacementRequest struct {
	SwarmID       string
	ExplicitMode  string
	Role          string
	TaskName      string
	TaskPrefix    string
	TaskNames     []string // optional batch tasks (e.g. from TurnLoop expansion)
	ReadOnly      bool
	HasForkFrom   bool
	ScopedPaths   []string
	ReadPaths     []string
	TransportMode string // local | comlink | exec | auto
	ComlinkPeer   string // target remote peer ref when TransportMode == TransportComlink
	WorkspaceURIs []string
	// TargetHasFuseOverlayFS overrides host fuse_overlayfs probing when non-nil
	// (useful for tests or callers that already resolved target host capabilities).
	TargetHasFuseOverlayFS *bool
}

// TargetHostHasFuseOverlayFS reports whether the target host advertises
// "fuse_overlayfs" (via remote peer AvailableTools for Comlink targets, or
// local live overlay support probe otherwise).
func (m *Manager) TargetHostHasFuseOverlayFS(ctx context.Context, transportMode, comlinkPeer string) bool {
	if strings.EqualFold(strings.TrimSpace(transportMode), TransportComlink) {
		peerRef := strings.TrimSpace(comlinkPeer)
		if peerRef == "" || m == nil {
			return false
		}
		peers, ok := listOnlineFederationPeers(ctx, m.getFederationDispatcher())
		if !ok {
			return false
		}
		tools, found := lookupPeerAvailableTools(peers, peerRef)
		return found && HostAdvertisesFuseOverlayFS(tools)
	}
	return LocalHostAdvertisesFuseOverlayFS(ctx)
}

// ResolveMemberWorkspaceMode evaluates the compiled Fari workspace_mode_policy
// for member placement and TurnLoop worker expansion, replacing hardcoded
// WorkspaceInherit defaults with single-repo auto-CoW ("cow" when the target
// host advertises fuse_overlayfs, "worktree" fallback when FUSE is unavailable,
// and "inherit" for read-only tasks, verifiers, forked sessions, or multi-repo
// spanning owned_paths).
func (m *Manager) ResolveMemberWorkspaceMode(ctx context.Context, req WorkspaceModePlacementRequest) WorkspaceModeDecision {
	role := strings.ToLower(strings.TrimSpace(req.Role))
	if role == "" {
		role = RoleWorker
	}
	wsURIs := slices.Clone(req.WorkspaceURIs)
	ownedPaths := slices.Clone(req.ScopedPaths)
	readPaths := slices.Clone(req.ReadPaths)
	readOnly := req.ReadOnly

	if m != nil && strings.TrimSpace(req.SwarmID) != "" {
		if ls, err := m.getLiveShallow(req.SwarmID); err == nil && ls != nil {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() {
				if len(wsURIs) == 0 {
					wsURIs = slices.Clone(ls.aggregate.WorkspaceURIs())
				}
				if len(req.TaskNames) > 0 {
					matched := 0
					allRO := true
					for _, rawTN := range req.TaskNames {
						tn := strings.TrimSpace(rawTN)
						if tn == "" {
							continue
						}
						t := ls.aggregate.Task(sanitizeName(tn))
						if t == nil {
							t = ls.aggregate.Task(tn)
						}
						if t == nil {
							continue
						}
						matched++
						if !t.ReadOnly {
							allRO = false
						}
						if len(req.ScopedPaths) == 0 {
							for _, p := range t.OwnedPaths {
								if !slices.Contains(ownedPaths, p) {
									ownedPaths = append(ownedPaths, p)
								}
							}
						}
						for _, p := range t.ReadPaths {
							if !slices.Contains(readPaths, p) {
								readPaths = append(readPaths, p)
							}
						}
					}
					if matched > 0 && !readOnly {
						readOnly = allRO
					}
				} else if strings.TrimSpace(req.TaskName) != "" || strings.TrimSpace(req.TaskPrefix) != "" {
					tOwned, tRead, tRO := collectMemberTaskPathsLocked(&ls.aggregate, SpawnMemberRequest{
						TaskName:    req.TaskName,
						TaskPrefix:  req.TaskPrefix,
						ScopedPaths: req.ScopedPaths,
					})
					if len(ownedPaths) == 0 {
						ownedPaths = tOwned
					}
					for _, p := range tRead {
						if !slices.Contains(readPaths, p) {
							readPaths = append(readPaths, p)
						}
					}
					if !readOnly {
						readOnly = tRO
					}
				}
			}
			ls.mu.RUnlock()
		}
	}

	targetHasFuse := false
	if req.TargetHasFuseOverlayFS != nil {
		targetHasFuse = *req.TargetHasFuseOverlayFS
	} else {
		targetHasFuse = m.TargetHostHasFuseOverlayFS(ctx, req.TransportMode, req.ComlinkPeer)
	}

	dec, err := EvaluateWorkspaceMode(WorkspaceModeInput{
		ExplicitMode:           req.ExplicitMode,
		Role:                   role,
		ReadOnly:               readOnly,
		HasForkFrom:            req.HasForkFrom,
		WorkspaceDir:           firstLocalPathFromURIs(wsURIs),
		OwnedPaths:             ownedPaths,
		ReadPaths:              readPaths,
		TargetHasFuseOverlayFS: targetHasFuse,
	})
	if err != nil {
		return WorkspaceModeDecision{Mode: WorkspaceInherit, Reason: err.Error()}
	}
	return dec
}

// ResolveTaskWorkspaceModeLocked evaluates workspace_mode_policy for a single
// task while the caller already holds ls.mu (performing no RPCs and never
// re-locking ls.mu). Designed as the clean helper for TurnLoop readiness and
// worker-expansion placement checks (e.g. turnloop_actions.go).
func (m *Manager) ResolveTaskWorkspaceModeLocked(ls *liveSwarm, tk *TaskRecord, role string, targetHasFuse bool) WorkspaceModeDecision {
	var (
		wsDir      string
		ownedPaths []string
		readPaths  []string
		readOnly   bool
	)
	if ls != nil && ls.aggregate.Hydrated() {
		wsDir = firstLocalPathFromURIs(ls.aggregate.WorkspaceURIs())
	}
	if tk != nil {
		ownedPaths = tk.OwnedPaths
		readPaths = tk.ReadPaths
		readOnly = tk.ReadOnly
	}
	dec, err := EvaluateWorkspaceMode(WorkspaceModeInput{
		Role:                   role,
		ReadOnly:               readOnly,
		WorkspaceDir:           wsDir,
		OwnedPaths:             ownedPaths,
		ReadPaths:              readPaths,
		TargetHasFuseOverlayFS: targetHasFuse,
	})
	if err != nil {
		return WorkspaceModeDecision{Mode: WorkspaceInherit, Reason: err.Error()}
	}
	return dec
}

func peerHasHostKind(hostKinds []string, want string) bool {
	normWant := NormalizeHostKind(want)
	if normWant == "" {
		return false
	}
	for _, raw := range hostKinds {
		if NormalizeHostKind(raw) == normWant {
			return true
		}
	}
	return false
}

func selectPeerHostKind(peerHKs []string, localHK, modelHostHint, prefHostKind string) string {
	var nonLocal []string
	for _, raw := range peerHKs {
		hk := NormalizeHostKind(raw)
		if hk == "" || (localHK != "" && hk == localHK) || slices.Contains(nonLocal, hk) {
			continue
		}
		nonLocal = append(nonLocal, hk)
	}
	if len(nonLocal) == 0 {
		return ""
	}
	if modelHostHint != "" && slices.Contains(nonLocal, modelHostHint) {
		return modelHostHint
	}
	if prefHostKind != "" && slices.Contains(nonLocal, prefHostKind) {
		return prefHostKind
	}
	return nonLocal[0]
}

func peerFamilyQuotaPct(quotas map[string]int, family string) (int, bool) {
	want := NormalizeProviderFamily(family)
	if want == "" || len(quotas) == 0 {
		return 0, false
	}
	best := 0
	found := false
	for k, pct := range quotas {
		if NormalizeProviderFamily(k) == want {
			if !found || pct > best {
				best = pct
				found = true
			}
		}
	}
	return best, found
}

func peerMatchesModel(p *FederationPeerInfo, rawModel string) bool {
	q := strings.TrimSpace(rawModel)
	if q == "" || len(p.Models) == 0 {
		return false
	}
	base := stripCodexEffortSuffix(q)
	cEnum, cLabel, _, _, hasCanonical := CanonicalModelSpec(q)
	allowCanonical := hasCanonical && (len(p.HostKinds) == 0 || peerHasHostKind(p.HostKinds, harness.HostAntigravity))
	for _, raw := range p.Models {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if strings.EqualFold(id, q) || (base != "" && strings.EqualFold(id, base)) {
			return true
		}
		if allowCanonical && ((cEnum != "" && strings.EqualFold(id, cEnum)) || (cLabel != "" && strings.EqualFold(id, cLabel))) {
			return true
		}
	}
	return false
}

func peerModelsMatchFamily(models []string, family string) bool {
	want := NormalizeProviderFamily(family)
	if want == "" {
		return false
	}
	for _, raw := range models {
		id := strings.TrimSpace(raw)
		if id == "" || strings.EqualFold(id, "auto") {
			continue
		}
		if inferModelIDProviderFamily(id, id, "") == want {
			return true
		}
	}
	return false
}

func hostKindFamilyAffinity(hostKind, family string) int {
	switch hostKind {
	case harness.HostAntigravity:
		if family == "google" || family == "anthropic" || (family == "openai" && currentCompiledProfile().has3POpenAI) {
			return 200
		}
	case harness.HostCodex:
		if family == "openai" {
			return 200
		}
	case harness.HostClaude:
		if family == "anthropic" {
			return 200
		}
	case harness.HostCursor:
		if family == "composer" {
			return 200
		}
		if family == "anthropic" || family == "google" || family == "openai" {
			return 100
		}
	case harness.HostOpenCode:
		if family != "" && family != "composer" {
			return 50
		}
	}
	return 0
}

// matchForeignHostPeerKind inspects connected Comlink peers' HostKinds, Models,
// and FamilyQuotaPct to infer a RequiredHostKind for a request unsupported locally.
func matchForeignHostPeerKind(peers []FederationPeerInfo, localHK, prefHostKind, rawReqModel, requestedFamily string) (string, bool) {
	if len(peers) == 0 {
		return "", false
	}
	modelHostHint := strictHostKindForModel(rawReqModel)
	cEnum, _, _, _, hasCanonical := CanonicalModelSpec(strings.TrimSpace(rawReqModel))
	isAgyCanonical := hasCanonical && strings.Contains(strings.ToUpper(cEnum), "MODEL_")

	bestHK := ""
	bestPeer := ""
	bestScore := 0
	for i := range peers {
		p := &peers[i]
		if !p.Online || strings.TrimSpace(p.IneligibleReason) != "" {
			continue
		}
		if p.MaxLocalWorkers > 0 && p.FreeSlots <= 0 {
			continue
		}
		if modelHostHint != "" && !peerHasHostKind(p.HostKinds, modelHostHint) {
			continue
		}
		candHK := selectPeerHostKind(p.HostKinds, localHK, modelHostHint, prefHostKind)
		if candHK == "" {
			continue
		}
		famPct, famKnown := peerFamilyQuotaPct(p.FamilyQuotaPct, requestedFamily)
		if famKnown && famPct <= 0 {
			continue
		}
		score := 0
		if peerMatchesModel(p, rawReqModel) {
			score += 1000
		}
		if modelHostHint != "" {
			score += 600
		}
		if famKnown && famPct > 0 {
			score += 400 + min(famPct, 100)
		}
		if requestedFamily != "" && peerModelsMatchFamily(p.Models, requestedFamily) {
			score += 300
		}
		affinity := hostKindFamilyAffinity(candHK, requestedFamily)
		hasCatalogMetadata := len(p.Models) > 0 || len(p.FamilyQuotaPct) > 0
		if score == 0 && !hasCatalogMetadata && affinity > 0 {
			score += affinity
		} else if score > 0 && affinity > 0 {
			score += affinity
		}
		if score == 0 {
			continue
		}
		if isAgyCanonical && candHK == harness.HostAntigravity {
			score += 200
		}
		if prefHostKind != "" && candHK == prefHostKind {
			score += 250
		}
		if p.FreeSlots > 0 {
			score += min(p.FreeSlots, 32)
		}
		if score > bestScore || (score == bestScore && (candHK < bestHK || (candHK == bestHK && p.PeerNumber < bestPeer))) {
			bestScore = score
			bestHK = candHK
			bestPeer = p.PeerNumber
		}
	}
	return bestHK, bestHK != ""
}

// detectCrossFamilyVerifierOffload inspects connected Comlink peers when a
// single-family host (Claude Code or Codex CLI, CrossFamilyNative==false)
// spawns an auto verifier in a cross_family swarm. It returns the highest-scoring
// opposite provider family and peer host kind (strongly preferring peers with
// RoleHint=="verifier_farm") so SpawnMember defers local model resolution and
// offloads verification to the Comlink verifier_farm. Returns ok=false when no
// eligible opposite-family peer is online so standalone hosts fall back cleanly.
func detectCrossFamilyVerifierOffload(peers []FederationPeerInfo, localHK, prefHostKind string) (targetFamily, requiredHostKind string, ok bool) {
	return detectCrossFamilyVerifierOffloadFiltered(peers, localHK, prefHostKind, nil)
}

func detectCrossFamilyVerifierOffloadWithEligibility(peers []FederationPeerInfo, localHK, prefHostKind string, opts eligibilityOptions, task *TaskRecord) (targetFamily, requiredHostKind string, ok bool) {
	scope := inheritedProtectedScope(opts.Lineage, opts.ParentScope)
	if task != nil {
		scope = scope.Union(classifyTaskRecordScope(task, true))
	}
	protected := isProtectedScope(scope) || opts.RequireConcreteName
	return detectCrossFamilyVerifierOffloadFiltered(peers, localHK, prefHostKind, func(p *FederationPeerInfo, fam string) bool {
		if protected && p.ProtoVersion == 1 {
			return false
		}
		want := NormalizeProviderFamily(fam)
		for _, raw := range p.Models {
			if mid := strings.TrimSpace(raw); mid != "" && !strings.EqualFold(mid, "auto") && inferModelIDProviderFamily(mid, mid, "") == want &&
				reviewEligibility(&MemberRecord{Role: RoleVerifier, Transport: TransportComlink, ComlinkPeer: p.PeerNumber, ModelEnum: mid, ModelLabel: mid, ModelFamily: fam, ProviderFamily: fam}, task, opts).Allowed {
				return true
			}
		}
		return len(p.Models) == 0 && !protected && reviewEligibility(&MemberRecord{Role: RoleVerifier, Transport: TransportComlink, ComlinkPeer: p.PeerNumber, ModelFamily: fam, ProviderFamily: fam}, task, opts).Allowed
	})
}

func detectCrossFamilyVerifierOffloadFiltered(peers []FederationPeerInfo, localHK, prefHostKind string, allow func(p *FederationPeerInfo, fam string) bool) (targetFamily, requiredHostKind string, ok bool) {
	targets := harness.PreferredCrossFamilyTargets(localHK)
	if len(targets) == 0 || len(peers) == 0 {
		return "", "", false
	}
	bestScore := 0
	bestPeer := ""
	for i := range peers {
		p := &peers[i]
		if !p.Online || strings.TrimSpace(p.IneligibleReason) != "" {
			continue
		}
		if p.MaxLocalWorkers > 0 && p.FreeSlots <= 0 {
			continue
		}
		isFarm := strings.EqualFold(strings.TrimSpace(p.RoleHint), "verifier_farm")
		for tIdx, fam := range targets {
			if allow != nil && !allow(p, fam) {
				continue
			}
			famPct, famKnown := peerFamilyQuotaPct(p.FamilyQuotaPct, fam)
			if famKnown && famPct <= 0 {
				continue
			}
			candHK := selectPeerHostKind(p.HostKinds, localHK, "", prefHostKind)
			if candHK == localHK {
				candHK = ""
			}
			affinity := hostKindFamilyAffinity(candHK, fam)
			hasFamSignal := (famKnown && famPct > 0) || peerModelsMatchFamily(p.Models, fam) || affinity > 0
			if !hasFamSignal {
				continue
			}
			score := 0
			if isFarm {
				score += 500
			}
			score += max(0, 40-tIdx*20)
			if famKnown && famPct > 0 {
				score += 300 + min(famPct, 100)
			}
			if peerModelsMatchFamily(p.Models, fam) {
				score += 200
			}
			score += affinity
			if prefHostKind != "" && candHK == prefHostKind {
				score += 150
			}
			if p.FreeSlots > 0 {
				score += min(p.FreeSlots, 32)
			}
			if score > bestScore || (score == bestScore && (candHK < requiredHostKind || (candHK == requiredHostKind && p.PeerNumber < bestPeer))) {
				bestScore = score
				targetFamily = fam
				requiredHostKind = candHK
				bestPeer = p.PeerNumber
			}
		}
	}
	return targetFamily, requiredHostKind, bestScore > 0
}

func isCrossHostComlinkTarget(localHK, requiredHK string, peerHKs []string, foreignToLocal bool) bool {
	if requiredHK != "" {
		return localHK == "" || requiredHK != localHK
	}
	var normPeer []string
	for _, raw := range peerHKs {
		if hk := NormalizeHostKind(raw); hk != "" {
			normPeer = append(normPeer, hk)
		}
	}
	if len(normPeer) > 0 {
		if localHK != "" {
			return !slices.Contains(normPeer, localHK)
		}
		return !slices.Contains(normPeer, harness.HostAntigravity)
	}
	return foreignToLocal
}

func resolveMemberHostKind(transportMode, localHK, requiredHK, prefHK string, peerHKs []string) string {
	if transportMode == TransportExec {
		return ""
	}
	if transportMode == TransportComlink {
		if requiredHK != "" {
			return requiredHK
		}
		if hk := selectPeerHostKind(peerHKs, localHK, "", prefHK); hk != "" {
			return hk
		}
		for _, raw := range peerHKs {
			if hk := NormalizeHostKind(raw); hk != "" {
				return hk
			}
		}
		return ""
	}
	return nonEmpty(requiredHK, localHK)
}

func resolveMemberProviderFamily(transportMode, effectiveQC, reqProviderFamily, modelFamily string) string {
	if transportMode == TransportExec || effectiveQC == QuotaClassZeroToken {
		return ""
	}
	if reqProviderFamily != "" {
		return reqProviderFamily
	}
	norm := NormalizeProviderFamily(modelFamily)
	if norm == "other" {
		return ""
	}
	return norm
}

func deriveDeferredCostTier(rawReqModel string, isAutoReq, wasEmptyModelReq bool, role, effectiveQC, inferredTier string, inferredReadOnly bool, maxRankCap int) (string, int) {
	var tier string
	if rawTier, ok := strings.CutPrefix(strings.ToLower(strings.TrimSpace(rawReqModel)), "auto:"); ok {
		tier = NormalizeCostTier(rawTier)
	}
	if tier == "" {
		tier = NormalizeCostTier(inferredTier)
	}
	if tier == "" && rawReqModel != "" && !isAutoReq {
		if rank, ok := InferCodexModelRank(rawReqModel, rawReqModel, rawReqModel); ok && rank > 0 {
			tier = CostTierFromRank(rank)
		} else if _, _, _, cRank, ok := CanonicalModelSpec(rawReqModel); ok && cRank > 0 {
			tier = CostTierFromRank(cRank)
		} else if rank := InferModelCostRank(rawReqModel, rawReqModel, rawReqModel); rank > 0 {
			tier = CostTierFromRank(rank)
		}
	}
	if tier == "" {
		if inferredReadOnly && !UsesVerifierReserve(effectiveQC, role) {
			tier = CostTierTrivial
		} else if def := quotaClassDefaultTier[EffectiveQuotaClass(effectiveQC, role)]; def != "" {
			tier = def
		} else if strings.EqualFold(strings.TrimSpace(role), RoleVerifier) {
			tier = CostTierComplex
		} else {
			tier = CostTierStandard
		}
	}
	rank := CostTierRank(tier)
	if rank <= 0 {
		rank = 2
		tier = CostTierStandard
	}
	if (isAutoReq || wasEmptyModelReq) && maxRankCap > 0 && rank > maxRankCap {
		rank = maxRankCap
		tier = CostTierFromRank(rank)
	}
	return tier, rank
}

func isFlashTrustModelQuery(query string, models []lsclient.ModelInfo, bc *BucketQuotaController) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return false
	}
	prof := currentCompiledProfile()
	if e, ok := prof.lookup(q); ok {
		if e.bucketID != "" && prof.isFlashTrustBucket(e.bucketID) {
			return true
		}
		if bc != nil && prof.isFlashTrustBucket(bc.BucketForModel(e.enum, "")) {
			return true
		}
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		bid := mdl.BucketID
		if bid == "" {
			if hbid := prof.bucketIDForModelInfo(mdl); hbid != "" {
				bid = hbid
			} else if bc != nil {
				bid = bc.BucketForModel(mdl.ModelEnum, mdl.Label)
			}
		}
		return prof.isFlashTrustBucket(bid)
	}
	for _, mdl := range models {
		if strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) {
			return checkModel(mdl)
		}
	}
	qLow := strings.ToLower(q)
	for _, mdl := range models {
		for _, h := range mdl.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return checkModel(mdl)
			}
		}
	}
	if bc != nil && isFlashTrustBucket(bc.BucketForModel(q, q)) {
		return true
	}
	return false
}

type hoistedForkTarget struct {
	convID        string
	rootConvID    string
	stepIndex     int32
	workspaceMode string
}

// resolveForkTarget resolves forkFromName ONCE outside batch spawn goroutines,
// enforcing RoleVerifier fork_from prohibition (bb-21), worktree-mismatch rejection,
// and mid-RUNNING fork rejection while reusing fresh IDLE trajectory summary step counts.
func (m *Manager) resolveForkTarget(ctx context.Context, ls *liveSwarm, forkFromName, targetWSMode, targetRole string) (*hoistedForkTarget, error) {
	normFrom := normalizeMemberName(forkFromName)
	if normFrom == "" {
		return nil, nil
	}
	if strings.EqualFold(strings.TrimSpace(targetRole), RoleVerifier) {
		return nil, fmt.Errorf("nexum witness independence violation: RoleVerifier cannot use fork_from=%q (verifiers must start with an independent context window)", forkFromName)
	}
	if strings.TrimSpace(targetWSMode) == "" {
		if dec, decErr := EvaluateWorkspaceMode(WorkspaceModeInput{
			Role:        targetRole,
			HasForkFrom: true,
		}); decErr == nil && dec.Mode != "" {
			targetWSMode = dec.Mode
		} else {
			targetWSMode = WorkspaceInherit
		}
	}

	ls.mu.RLock()
	fm := ls.aggregate.Member(normFrom)
	if fm == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("fork_from member %q not found", forkFromName)
	}
	forkConvID := fm.ConversationID
	forkRootConvID := strings.TrimSpace(fm.ForkRootConvID)
	if forkRootConvID == "" {
		forkRootConvID = forkConvID
	}
	srcWSMode := strings.ToLower(strings.TrimSpace(fm.WorkspaceMode))
	if srcWSMode == "" {
		if dec, decErr := EvaluateWorkspaceMode(WorkspaceModeInput{
			Role:        fm.Role,
			HasForkFrom: true,
		}); decErr == nil && dec.Mode != "" {
			srcWSMode = dec.Mode
		} else {
			srcWSMode = WorkspaceInherit
		}
	}
	ls.mu.RUnlock()

	// Reject cross-worktree/cow forks (an isolated worktree or CoW workspace
	// operates on a distinct working tree whose relative file paths/HEAD diverge).
	if srcWSMode == WorkspaceWorktree || srcWSMode == WorkspaceCoW || targetWSMode == WorkspaceWorktree || targetWSMode == WorkspaceCoW {
		return nil, fmt.Errorf("fork_from @%s (workspace=%s) cannot fork into different worktree/cow workspace (workspace=%s)", normFrom, srcWSMode, targetWSMode)
	}

	var stepIdx int32
	if forkConvID != "" && m.ls != nil {
		usedSummary := false
		var summaries map[string]lsclient.TrajectorySummary
		var sumErr error
		if m.waker != nil {
			summaries, sumErr = m.waker.cachedSummaries(ctx, false)
		} else {
			summaries, sumErr = m.ls.GetAllCascadeTrajectories(ctx)
		}
		if sumErr == nil {
			if sum, ok := summaries[forkConvID]; ok {
				upper := strings.ToUpper(sum.Status)
				if strings.Contains(upper, "RUNNING") {
					// Confirm against fresh trajectories so a stale 50ms cache entry never spuriously rejects an already-IDLE parent.
					if m.waker != nil {
						if fresh, fErr := m.waker.cachedSummaries(ctx, true); fErr == nil {
							if fSum, fOK := fresh[forkConvID]; fOK {
								sum = fSum
								upper = strings.ToUpper(sum.Status)
							}
						}
					}
				}
				if strings.Contains(upper, "RUNNING") {
					return nil, fmt.Errorf("cannot fork_from @%s (%s) while conversation is RUNNING; wait until IDLE", normFrom, forkConvID)
				}
				if !sum.NotFullyIdle && strings.Contains(upper, "IDLE") && sum.StepCount > 0 {
					stepIdx = int32(sum.StepCount - 1)
					usedSummary = true
				}
			}
		}
		if !usedSummary {
			snap, err := m.ls.GetCascadeTrajectory(ctx, forkConvID)
			if err == nil && snap != nil {
				if strings.Contains(strings.ToUpper(snap.Status), "RUNNING") {
					return nil, fmt.Errorf("cannot fork_from @%s (%s) while conversation is RUNNING; wait until IDLE", normFrom, forkConvID)
				}
				if snap.StepCount > 0 {
					stepIdx = snap.StepCount - 1
				}
			}
		}
	}
	return &hoistedForkTarget{
		convID:        forkConvID,
		rootConvID:    forkRootConvID,
		stepIndex:     stepIdx,
		workspaceMode: srcWSMode,
	}, nil
}

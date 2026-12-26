package swarm

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"weak"
)

var (
	closedQuestionMarkersMu sync.Mutex
	closedQuestionMarkers   = make(map[weak.Pointer[liveSwarm]]struct{})
)

func hasClosedQuestionForAttention(events []AttentionEvent) bool {
	for _, ev := range events {
		if !ev.Pending && ev.Kind == EscalationKindPendingQuestion &&
			(ev.DecisionState != "" || strings.Contains(ev.Summary, "[SWARM ")) {
			return true
		}
	}
	return false
}

func setClosedQuestionMarker(ls *liveSwarm, has bool) {
	if ls == nil {
		return
	}
	wp := weak.Make(ls)
	closedQuestionMarkersMu.Lock()
	defer closedQuestionMarkersMu.Unlock()
	if !has {
		delete(closedQuestionMarkers, wp)
		return
	}
	if _, exists := closedQuestionMarkers[wp]; !exists {
		closedQuestionMarkers[wp] = struct{}{}
		runtime.AddCleanup(ls, func(key weak.Pointer[liveSwarm]) {
			closedQuestionMarkersMu.Lock()
			delete(closedQuestionMarkers, key)
			closedQuestionMarkersMu.Unlock()
		}, wp)
	}
}

func hasClosedQuestionMarker(ls *liveSwarm) bool {
	if ls == nil {
		return false
	}
	wp := weak.Make(ls)
	closedQuestionMarkersMu.Lock()
	_, ok := closedQuestionMarkers[wp]
	closedQuestionMarkersMu.Unlock()
	return ok
}

// ResolveCaller maps a conversationID (or explicit swarmID + memberName fallback) to hydrated liveSwarm + memberName.
func (m *Manager) resolveSwarmAndMember(swarmID, callerConvID string) (*liveSwarm, string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		return nil, "", errors.New("caller_conv_id is required")
	}
	if swarmID == "" {
		swarmID, _ = m.SwarmIDForConversation(callerConvID)
	}
	if swarmID == "" {
		return nil, "", errors.New("swarm_id not found for conversation (call nex_swarm_init first)")
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return nil, "", err
	}
	ls.mu.Lock()
	var resolvedName string
	resolvedSID := ls.swarmID
	for _, mem := range ls.aggregate.Members() {
		if mem.ConversationID == callerConvID {
			resolvedName = mem.Name
			if ls.aggregate.SwarmID() != "" {
				resolvedSID = ls.aggregate.SwarmID()
			}
			break
		}
	}
	ls.mu.Unlock()
	if resolvedName != "" {
		m.touchMemberActivityAtomic(resolvedSID, resolvedName, callerConvID, m.nowForLineage().UTC())
		return ls, resolvedName, nil
	}
	return nil, "", fmt.Errorf("conversation %q is not an enrolled member of swarm %q", callerConvID, swarmID)
}

// SwarmIDForConversation performs a lock-minimal, zero-clone lookup of the primary swarm ID for convID
// (picking the deepest active membership when multi-enrolled, falling back to the last historical entry).
func (m *Manager) SwarmIDForConversation(convID string) (string, bool) {
	if convID == "" {
		return "", false
	}
	m.mu.RLock()
	list := m.byConv[convID]
	var chosen string
	for i := len(list) - 1; i >= 0; i-- {
		if ls := m.swarms[list[i].SwarmID]; ls != nil && ls.active.Load() {
			chosen = list[i].SwarmID
			break
		}
	}
	if chosen == "" && len(list) > 0 {
		chosen = list[len(list)-1].SwarmID
	}
	m.mu.RUnlock()
	return chosen, chosen != ""
}

// TaskArtifactDigest returns the deterministic artifact digest and resolved slot for taskName
// in O(1) without deep-cloning SwarmSnapshot or relying on Go map iteration order.
func (m *Manager) TaskArtifactDigest(swarmID, taskName, slot string) (digest string, resolvedSlot string, ok bool) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return "", "", false
	}
	cleanTask := sanitizeName(taskName)
	cleanSlot := sanitizeName(slot)
	if err := m.lockHydrated(ls); err != nil {
		return "", "", false
	}
	defer ls.mu.Unlock()
	t := ls.aggregate.Task(cleanTask)
	if t == nil {
		// Fallback to raw key if caller passed unsanitized name.
		t = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	if t == nil || len(t.Artifacts) == 0 {
		return "", "", false
	}
	if cleanSlot != "" {
		if ref, exists := t.Artifacts[cleanSlot]; exists && ref.Digest != "" {
			return ref.Digest, cleanSlot, true
		}
		return "", "", false
	}
	return primaryTaskArtifact(t)
}

// primaryTaskArtifact deterministically picks a task's primary artifact (t.Outputs[0] -> "output" -> sorted keys).
func primaryTaskArtifact(t *TaskRecord) (digest string, slot string, ok bool) {
	if t == nil || len(t.Artifacts) == 0 {
		return "", "", false
	}
	for _, outSlot := range t.Outputs {
		if ref, exists := t.Artifacts[outSlot]; exists && ref.Digest != "" {
			return ref.Digest, outSlot, true
		}
	}
	if ref, exists := t.Artifacts["output"]; exists && ref.Digest != "" {
		return ref.Digest, "output", true
	}
	keys := make([]string, 0, len(t.Artifacts))
	for k := range t.Artifacts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if ref := t.Artifacts[k]; ref.Digest != "" {
			return ref.Digest, k, true
		}
	}
	return "", "", false
}

// ResolveByConversation returns a deep snapshot of the swarm containing convID and the member's name.
func (m *Manager) ResolveByConversation(convID string) (*SwarmSnapshot, string, bool) {
	sid, ok := m.SwarmIDForConversation(convID)
	if !ok {
		return nil, "", false
	}
	ls, err := m.getLiveRaw(sid)
	if err != nil || ls == nil {
		return nil, "", false
	}
	if err := m.ensureSnapshotHydrated(ls); err != nil {
		return nil, "", false
	}
	if err := m.rlockHydrated(ls); err != nil {
		return nil, "", false
	}
	member := ""
	for _, mem := range ls.aggregate.Members() {
		if mem != nil && mem.ConversationID == convID {
			member = mem.Name
			break
		}
	}
	snap := ls.snapshotLocked()
	ls.mu.RUnlock()
	if !ls.active.Load() {
		m.recordHistoricalLRUHit(ls)
	}
	return snap, member, true
}

// ListActiveSwarms returns deep-cloned snapshots of active swarms sorted newest first,
// filtering ls.active.Load() before hydrating so historical/terminal nexum.db files
// are never opened or evicted.
func (m *Manager) ListActiveSwarms() []*SwarmSnapshot {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()

	out := make([]*SwarmSnapshot, 0, len(list))
	for _, ls := range list {
		if !ls.active.Load() {
			continue
		}
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			continue
		}
		if err := m.rlockHydrated(ls); err != nil {
			continue
		}
		if !ls.active.Load() {
			ls.mu.RUnlock()
			continue
		}
		snap := ls.snapshotLocked()
		ls.mu.RUnlock()
		if snap != nil && snap.Status == SwarmStatusActive {
			out = append(out, snap)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

// listResidentNonActiveSwarms returns snapshots for non-active swarms whose
// projections are already resident in RAM, without hydrating cold historical DBs
// or recording historical LRU hits. Callers MUST NOT mutate returned snapshots.
func (m *Manager) listResidentNonActiveSwarms(skip map[string]bool) []*SwarmSnapshot {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls == nil || ls.active.Load() || skip[ls.swarmID] {
			continue
		}
		list = append(list, ls)
	}
	m.mu.RUnlock()

	out := make([]*SwarmSnapshot, 0, len(list))
	for _, ls := range list {
		if ls.active.Load() {
			continue
		}
		if pub := ls.snapshots.loadPublished(); pub != nil {
			out = append(out, pub)
			continue
		}
		ls.mu.RLock()
		if ls.active.Load() {
			ls.mu.RUnlock()
			continue
		}
		if pub := ls.snapshots.loadPublished(); pub != nil {
			ls.mu.RUnlock()
			out = append(out, pub)
			continue
		}
		if !ls.aggregate.Hydrated() {
			ls.mu.RUnlock()
			continue
		}
		snap := ls.snapshotLocked()
		ls.mu.RUnlock()
		if snap != nil {
			out = append(out, snap)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

// collectInboxSwarmSnapshots collects swarm snapshots for unified question inbox queries:
//   - targeted lookup when sidFilter != ""
//   - otherwise: active fast path plus already-resident non-active snapshots (zero cold DB opens or LRU churn),
//     supplemented by targeted cold lookups for PendingAttention > 0 summaries, persisted cold
//     HasClosedQuestion header markers missing Memoria handoffs, or explicit fallback swarm IDs.
func (m *Manager) collectInboxSwarmSnapshots(sidFilter string, hasMemSwarm map[string]bool, fallbackIDs []string) []*SwarmSnapshot {
	if m == nil {
		return nil
	}
	if sidFilter != "" {
		if snap, ok := m.GetSwarmReadOnly(sidFilter); ok && snap != nil {
			return []*SwarmSnapshot{snap}
		}
		return nil
	}
	activeSnaps := m.ListActiveSwarms()
	seen := make(map[string]bool, len(activeSnaps))
	out := make([]*SwarmSnapshot, 0, len(activeSnaps))
	for _, snap := range activeSnaps {
		if snap == nil {
			continue
		}
		out = append(out, snap)
		seen[snap.SwarmID] = true
	}
	for _, snap := range m.listResidentNonActiveSwarms(seen) {
		if snap == nil || seen[snap.SwarmID] {
			continue
		}
		out = append(out, snap)
		seen[snap.SwarmID] = true
	}
	coldCandidates := make(map[string]bool)
	m.mu.RLock()
	for sid, ls := range m.swarms {
		if ls == nil || seen[sid] || ls.active.Load() {
			continue
		}
		if lv := ls.lightView.Load(); lv != nil && lv.Summary.Status != SwarmStatusActive && lv.Summary.PendingAttention > 0 {
			coldCandidates[sid] = true
			continue
		}
		if !hasMemSwarm[sid] && hasClosedQuestionMarker(ls) {
			coldCandidates[sid] = true
		}
	}
	m.mu.RUnlock()
	for _, sum := range m.ListSwarmSummaries() {
		sid := strings.TrimSpace(sum.SwarmID)
		if sid == "" || seen[sid] || sum.Status == SwarmStatusActive {
			continue
		}
		if sum.PendingAttention > 0 {
			coldCandidates[sid] = true
		}
	}
	for _, sid := range fallbackIDs {
		sid = strings.TrimSpace(sid)
		if sid != "" && !seen[sid] && !hasMemSwarm[sid] {
			coldCandidates[sid] = true
		}
	}
	for sid := range coldCandidates {
		if snap, ok := m.GetSwarmReadOnly(sid); ok && snap != nil {
			out = append(out, snap)
			seen[sid] = true
		}
	}
	return out
}

// ListSwarms returns deep-cloned snapshots of all swarms sorted newest first.
func (m *Manager) ListSwarms() []*SwarmSnapshot {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	out := make([]*SwarmSnapshot, 0, len(list))
	for _, ls := range list {
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			continue
		}
		if err := m.rlockHydrated(ls); err != nil {
			continue
		}
		snap := ls.snapshotLocked()
		ls.mu.RUnlock()
		out = append(out, snap)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

func (m *Manager) loadOrBuildSummariesCache() *cachedSwarmSummaries {
	if m == nil {
		return &cachedSwarmSummaries{}
	}
	if c, _ := m.summaries.Load(); c != nil {
		return c
	}
	m.summaries.buildMu.Lock()
	defer m.summaries.buildMu.Unlock()
	if c, _ := m.summaries.Load(); c != nil {
		return c
	}
	seqBefore := m.summaries.MutationSeq()
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	out := make([]SwarmSummary, 0, len(list))
	var counts SwarmCounts
	for _, ls := range list {
		if ls == nil {
			continue
		}
		ls.snapshots.bindSummaries(&m.summaries)
		var sum SwarmSummary
		var have bool
		if lv := ls.lightView.Load(); lv != nil {
			sum = lv.Summary
			have = true
		} else {
			ls.mu.RLock()
			if ls.aggregate.Hydrated() {
				sum = ls.aggregate.Summary(ls.depth)
				have = true
			}
			ls.mu.RUnlock()
		}
		if !have {
			continue
		}
		out = append(out, sum)
		counts.Total++
		switch sum.Status {
		case SwarmStatusActive:
			counts.Active++
		case SwarmStatusCancelled:
			counts.Cancelled++
		default:
			counts.Completed++
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	built := &cachedSwarmSummaries{summaries: out, counts: counts, seq: seqBefore}
	m.summaries.storeIfSeq(built, seqBefore)
	return built
}

// ListSwarmSummaries returns lightweight metadata summaries for all swarms sorted newest first,
// serving an immutable copy-on-write atomic slice cache (0 B/op on steady reads).
func (m *Manager) ListSwarmSummaries() []SwarmSummary {
	return m.loadOrBuildSummariesCache().summaries
}

// SwarmCounts returns active/completed/cancelled/total swarm counts lock-free from the COW summary cache.
func (m *Manager) SwarmCounts() SwarmCounts {
	return m.loadOrBuildSummariesCache().counts
}

func (m *Manager) snapshotActivityStale(pub *SwarmSnapshot) bool {
	if pub == nil {
		return true
	}
	for _, mem := range pub.Members {
		if mem == nil {
			continue
		}
		if atomAct := m.getMemberAtomicLastActiveAt(pub.SwarmID, mem.Name, mem.ConversationID); atomAct.After(mem.LastActiveAt) {
			return true
		}
	}
	return false
}

// overlayAtomicLastActiveShallow returns a read-only shallow copy of pub with a cloned
// Members map containing updated MemberRecord copies for any member whose atomic
// LastActiveAt advanced beyond pub. pub itself is never mutated.
func (m *Manager) overlayAtomicLastActiveShallow(pub *SwarmSnapshot) *SwarmSnapshot {
	if pub == nil {
		return nil
	}
	cp := *pub
	if len(pub.Members) > 0 {
		members := make(map[string]*MemberRecord, len(pub.Members))
		for k, mem := range pub.Members {
			if mem == nil {
				members[k] = nil
				continue
			}
			if atomAct := m.getMemberAtomicLastActiveAt(pub.SwarmID, mem.Name, mem.ConversationID); atomAct.After(mem.LastActiveAt) {
				mCopy := *mem
				mCopy.LastActiveAt = atomAct
				members[k] = &mCopy
			} else {
				members[k] = mem
			}
		}
		cp.Members = members
	}
	return &cp
}

// WaitForBoardChange waits for a new board head, a paused or finished swarm, or
// the supplied interval. Timeout is a normal opportunity to read status again.
func (m *Manager) WaitForBoardChange(ctx context.Context, swarmID string, afterSeq uint64, interval time.Duration) error {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return err
	}
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.lockHydrated(ls); err != nil {
			return err
		}
		if ls.aggregate.BoardSeq() != afterSeq || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.Unlock()
			return nil
		}
		if ls.boardChanged == nil {
			ls.boardChanged = make(chan struct{})
		}
		changed := ls.boardChanged
		ls.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return ctx.Err()
		case <-changed:
			// Recheck after the writer commits or rolls back the board mutation.
		}
	}
}

// GetSwarmReadOnly returns an immutable versioned copy-on-write snapshot of swarmID without hydrating
// historical Nexum stores (0 B/op on steady reads). Callers MUST NOT mutate the returned *SwarmSnapshot.
func (m *Manager) GetSwarmReadOnly(swarmID string) (*SwarmSnapshot, bool) {
	if m == nil {
		return nil, false
	}
	ls, err := m.getLiveRaw(swarmID)
	if err != nil {
		return nil, false
	}
	// Lock-free fast path: serve published COW snapshot without ever blocking on writers holding ls.mu.Lock().
	// When only atomic member LastActiveAt advanced, shallow-overlay Members without deep-cloning ls.aggregate.
	if pub := ls.snapshots.loadPublished(); pub != nil {
		if !m.snapshotActivityStale(pub) {
			if !ls.active.Load() {
				m.recordHistoricalLRUHit(ls)
			}
			return pub, true
		}
		overlaid := m.overlayAtomicLastActiveShallow(pub)
		ls.snapshots.casPublished(pub, overlaid)
		if !ls.active.Load() {
			m.recordHistoricalLRUHit(ls)
		}
		return overlaid, true
	}
	ls.mu.RLock()
	if pub := ls.snapshots.loadPublished(); pub != nil {
		ls.mu.RUnlock()
		if m.snapshotActivityStale(pub) {
			overlaid := m.overlayAtomicLastActiveShallow(pub)
			ls.snapshots.casPublished(pub, overlaid)
			pub = overlaid
		}
		if !ls.active.Load() {
			m.recordHistoricalLRUHit(ls)
		}
		return pub, true
	}
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			return nil, false
		}
		if err := m.rlockHydrated(ls); err != nil {
			return nil, false
		}
	}
	ls.snapshots.buildMu.Lock()
	pub := ls.snapshots.loadPublished()
	if pub == nil {
		snap := ls.snapshotLocked()
		if snap != nil {
			for _, mem := range snap.Members {
				if mem == nil {
					continue
				}
				if atomAct := m.getMemberAtomicLastActiveAt(snap.SwarmID, mem.Name, mem.ConversationID); atomAct.After(mem.LastActiveAt) {
					mem.LastActiveAt = atomAct
				}
			}
			// Safe to publish while holding ls.mu.RLock()+ls.snapshots.buildMu: no writer holds ls.mu.Lock().
			ls.snapshots.storePublished(snap)
		}
		pub = snap
	}
	ls.snapshots.buildMu.Unlock()
	ls.mu.RUnlock()
	if pub != nil && m.snapshotActivityStale(pub) {
		overlaid := m.overlayAtomicLastActiveShallow(pub)
		ls.snapshots.casPublished(pub, overlaid)
		pub = overlaid
	}
	if !ls.active.Load() {
		m.recordHistoricalLRUHit(ls)
	}
	return pub, pub != nil
}

// GetSwarm returns a mutation-isolated snapshot of swarmID without hydrating historical Nexum stores.
// Backed by ls.snapshots so ls.mu.RLock() is bypassed on steady reads and the slab-allocated
// clone runs completely lock-free outside ls.mu.
func (m *Manager) GetSwarm(swarmID string) (*SwarmSnapshot, bool) {
	pub, ok := m.GetSwarmReadOnly(swarmID)
	if !ok || pub == nil {
		return nil, false
	}
	return cloneSwarmSnapshot(pub), true
}

type readyTasksCacheKey struct {
	planHead        string
	height          uint64
	taskMutationSeq uint64
	paused          bool
	valid           bool
}

// ReadyTasks returns tasks currently unlocked according to Nexum CoordinationStore.ReadyTasks,
// memoized by (NexumPlanHead, Height, BoardSeq) so UI polling avoids repeated full-goal disk decrypts.
func (m *Manager) ReadyTasks(swarmID string) ([]string, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	if ls.aggregate.Hydrated() {
		cacheKey := readyTasksCacheKey{
			planHead:        ls.aggregate.NexumPlanHead(),
			height:          ls.aggregate.Height(),
			taskMutationSeq: ls.taskMutationSeq.Load(),
			paused:          ls.aggregate.Paused(),
			valid:           true,
		}
		if ls.readyCacheMeta == cacheKey {
			cached := slices.Clone(ls.readyCache)
			ls.mu.RUnlock()
			return cached, nil
		}
	}
	ls.mu.RUnlock()

	if err := m.ensureSnapshotHydrated(ls); err != nil {
		return nil, err
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if err := m.ensureStateLocked(ls); err != nil {
		return nil, err
	}
	cacheKey := readyTasksCacheKey{
		planHead:        ls.aggregate.NexumPlanHead(),
		height:          ls.aggregate.Height(),
		taskMutationSeq: ls.taskMutationSeq.Load(),
		paused:          ls.aggregate.Paused(),
		valid:           true,
	}
	if ls.readyCacheMeta == cacheKey {
		return slices.Clone(ls.readyCache), nil
	}
	if ls.aggregate.Paused() {
		ls.readyCacheMeta = cacheKey
		ls.readyCacheKey = nonEmpty(ls.aggregate.NexumPlanHead(), "paused")
		ls.readyCache = []string{}
		return []string{}, nil
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, err
	}
	defer releaseStores()
	specs, err := stores.Coordination.ReadyTasks(ls.aggregate.NexumGoalID(), ls.aggregate.Height())
	if err != nil {
		return nil, err
	}
	byID := make(map[string]string, ls.aggregate.TaskCount())
	for _, t := range ls.aggregate.Tasks() {
		if t.TaskID != "" {
			byID[t.TaskID] = t.Name
		}
	}
	var names []string
	for _, sp := range specs {
		if n, ok := byID[sp.ID()]; ok {
			if t := ls.aggregate.Task(n); t != nil && t.Status != TaskStatusWaitingHold && !IsTaskTerminalStatus(t.Status) {
				names = append(names, n)
			}
		}
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Status != TaskStatusUnclaimed || len(t.GateDeps) == 0 || slices.Contains(names, tn) {
			continue
		}
		usesV3Gate := false
		for _, gd := range t.GateDeps {
			if ac := ls.aggregate.Accords().Record(sanitizeName(gd.GateID)); ac != nil && IsV3AccordPrivacy(ac.Privacy) {
				usesV3Gate = true
				break
			}
		}
		if usesV3Gate {
			names = append(names, tn)
		}
	}
	ls.readyCacheMeta = cacheKey
	ls.readyCacheKey = nonEmpty(ls.aggregate.NexumPlanHead(), "ready")
	ls.readyCache = slices.Clone(names)
	return names, nil
}

// DiscoverSwarmGoal wraps Nexum v2.3.1 CoordinationStore.DiscoverGoal to report per-task
// reclaimable, DependenciesMismatch, and GatesMismatch telemetry mapped to swarm task names.
func (m *Manager) DiscoverSwarmGoal(swarmID string) (*SwarmGoalDiscovery, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.rlockHydrated(ls); err != nil {
		return nil, err
	}
	goalID := ls.aggregate.NexumGoalID()
	height := ls.aggregate.Height()
	if height < 1 {
		height = 1
	}
	byID := make(map[string]string, ls.aggregate.TaskCount())
	statusByID := make(map[string]string, ls.aggregate.TaskCount())
	statusByName := make(map[string]string, ls.aggregate.TaskCount())
	for _, t := range ls.aggregate.Tasks() {
		if t == nil {
			continue
		}
		if t.Name != "" {
			statusByName[t.Name] = t.Status
		}
		if t.TaskID != "" {
			byID[t.TaskID] = t.Name
			statusByID[t.TaskID] = t.Status
		}
	}
	ls.mu.RUnlock()

	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, err
	}
	defer releaseStores()

	discovered, cacheMisses, err := stores.Coordination.DiscoverGoal(goalID, height)
	if err != nil {
		return nil, err
	}
	out := &SwarmGoalDiscovery{
		SwarmID:              swarmID,
		GoalID:               goalID,
		Height:               height,
		CacheMissValidations: cacheMisses,
		Tasks:                make([]TaskDiscoveryInfo, 0, len(discovered)),
	}
	for _, d := range discovered {
		name := byID[d.TaskID]
		if name == "" {
			name = d.Task.Nonce
		}
		info := TaskDiscoveryInfo{
			TaskName:             name,
			TaskID:               d.TaskID,
			Status:               d.Status,
			Generation:           d.Generation,
			LeaseUntilHeight:     d.LeaseUntilHeight,
			DependenciesReady:    d.DependenciesReady,
			DependenciesMismatch: d.DependenciesMismatch,
			GatesReady:           d.GatesReady,
			GatesMismatch:        d.GatesMismatch,
		}
		out.Tasks = append(out.Tasks, info)
		taskStatus, ok := statusByID[d.TaskID]
		if !ok {
			taskStatus = statusByName[name]
		}
		if d.Status == "reclaimable" && !IsTaskTerminalStatus(taskStatus) {
			out.Reclaimable = append(out.Reclaimable, name)
		}
		if d.DependenciesMismatch {
			out.DependenciesMismatch = append(out.DependenciesMismatch, name)
		}
		if d.GatesMismatch {
			out.GatesMismatch = append(out.GatesMismatch, name)
		}
	}
	return out, nil
}

// SwarmStoreStats aggregates Nexum Store.Stats() across Goal, Protocol, Coordination, and Accord stores
// plus optional Nexum v3 ShardedGoalStore and Raft/HotStuff BFT authority epoch telemetry.
func (m *Manager) SwarmStoreStats(swarmID string) (*SwarmStoreStats, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	stores, lease, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		return nil, err
	}
	defer releaseStores()

	stats := stores.StatsWithLeaseCached(swarmID, lease)
	if err := m.rlockHydrated(ls); err != nil {
		return nil, err
	}
	goalStoreMode := ls.aggregate.GoalStoreMode()
	consensusMode := ls.aggregate.ConsensusMode()
	epochHeight := ls.aggregate.EpochHeight()
	epochHead := ls.aggregate.EpochHead()
	stateRoot := ls.aggregate.StateRoot()
	clusterID := ls.swarmClusterIDLocked()
	ls.mu.RUnlock()

	if stores.ShardedGoals != nil {
		shStats := WrapShardedGoalStore(stores.ShardedGoals, "swarm").StatsWithStores(swarmID, stores, lease)
		stats.GoalStoreMode = GoalStoreSharded
		stats.ShardCount = shStats.ShardCount
		stats.ShardedTasks = shStats.TotalTasks
		stats.ShardedBytes = shStats.TotalShardBytes
		stats.Sharded = &shStats
	} else if goalStoreMode != "" {
		stats.GoalStoreMode = goalStoreMode
	}
	stats.ConsensusMode = consensusMode
	stats.EpochHeight = epochHeight
	stats.EpochHead = epochHead
	stats.StateRoot = stateRoot

	if st, sErr := m.V3AuthorityLogs().Status(clusterID, false); sErr == nil && st != nil {
		stats.ConsensusMode = nonEmpty(stats.ConsensusMode, string(st.Mode))
		if st.Height > stats.EpochHeight {
			stats.EpochHeight = st.Height
		}
		if st.HeadHash != "" {
			stats.EpochHead = st.HeadHash
		}
		if st.StateRoot != "" {
			stats.StateRoot = st.StateRoot
		}
	}
	return &stats, nil
}

// AggregateStoreStats sums Store.Stats() across all currently resident swarms without hydrating historical swarms.
func (m *Manager) AggregateStoreStats() SwarmStoreStats {
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		list = append(list, ls)
	}
	m.mu.RUnlock()

	var agg SwarmStoreStats
	for _, ls := range list {
		stores, lease, releaseStores, ok := ls.residency.TryAcquire()
		if !ok {
			continue
		}
		s := stores.StatsWithLeaseCached(ls.swarmID, lease)
		if stores.ShardedGoals != nil {
			shStats := WrapShardedGoalStore(stores.ShardedGoals, "swarm").StatsWithStores(ls.swarmID, stores, lease)
			agg.GoalStoreMode = GoalStoreSharded
			agg.ShardCount += shStats.ShardCount
			agg.ShardedTasks += shStats.TotalTasks
			agg.ShardedBytes += shStats.TotalShardBytes
		}
		releaseStores()
		agg.Goals = addStoreStats(agg.Goals, s.Goals)
		agg.Protocols = addStoreStats(agg.Protocols, s.Protocols)
		agg.Coordination = addStoreStats(agg.Coordination, s.Coordination)
		agg.Accords = addStoreStats(agg.Accords, s.Accords)
		agg.Total = addStoreStats(agg.Total, s.Total)
	}
	return agg
}

// SwarmSettled reports whether every non-coordinator worker in swarmID is either killed or waiting.
func (m *Manager) SwarmSettled(swarmID string) bool {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return true
	}
	if err := m.lockHydrated(ls); err != nil {
		return true
	}
	defer ls.mu.Unlock()
	for _, mem := range ls.aggregate.Members() {
		if mem.Name == RoleCoordinator || mem.State == MemberStateKilled {
			continue
		}
		if mem.State == MemberStateWorking {
			return false
		}
	}
	return true
}

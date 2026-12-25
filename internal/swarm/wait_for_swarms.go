package swarm

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	WaitQueueStatusWaiting  = "waiting"
	WaitQueueStatusResuming = "resuming"
	WaitQueueStatusResumed  = "resumed"
	WaitQueueStatusBlocked  = "blocked_upstream_failed"
	WaitQueueStatusCleared  = "cleared"
)

var (
	ErrWaitSelfDependency = errors.New("wait_for_swarm_ids cannot include the downstream swarm itself")
	ErrWaitCycleDetected  = errors.New("wait_for_swarm_ids dependency cycle detected")
	ErrWaitUpstreamFailed = errors.New("wait_for_swarm_ids blocked by failed or cancelled upstream swarm")
)

// WaitForSwarmState tracks upstream swarm dependencies and queue status for a downstream swarm.
type WaitForSwarmState struct {
	SwarmID              string            `json:"swarm_id"`
	WaitForSwarmIDs      []string          `json:"wait_for_swarm_ids,omitempty"`
	CompletedUpstreamIDs []string          `json:"completed_upstream_ids,omitempty"`
	PendingUpstreamIDs   []string          `json:"pending_upstream_ids,omitempty"`
	FailedUpstreamIDs    []string          `json:"failed_upstream_ids,omitempty"`
	FailedStatuses       map[string]string `json:"failed_statuses,omitempty"`
	Status               string            `json:"status"`
	ResumeReason         string            `json:"resume_reason,omitempty"`
	BlockReason          string            `json:"block_reason,omitempty"`
	LastResumeError      string            `json:"last_resume_error,omitempty"`
	CallerConvID         string            `json:"caller_conv_id,omitempty"`
	Version              uint64            `json:"version"`
	UpdatedAt            time.Time         `json:"updated_at"`
	ResumedAt            *time.Time        `json:"resumed_at,omitempty"`
	BlockNotified        bool              `json:"block_notified,omitempty"`
}

func (s *WaitForSwarmState) clone() *WaitForSwarmState {
	if s == nil {
		return nil
	}
	cp := *s
	cp.WaitForSwarmIDs = slices.Clone(s.WaitForSwarmIDs)
	cp.CompletedUpstreamIDs = slices.Clone(s.CompletedUpstreamIDs)
	cp.PendingUpstreamIDs = slices.Clone(s.PendingUpstreamIDs)
	cp.FailedUpstreamIDs = slices.Clone(s.FailedUpstreamIDs)
	if len(s.FailedStatuses) > 0 {
		cp.FailedStatuses = make(map[string]string, len(s.FailedStatuses))
		for k, v := range s.FailedStatuses {
			cp.FailedStatuses[k] = v
		}
	}
	if s.ResumedAt != nil {
		t := *s.ResumedAt
		cp.ResumedAt = &t
	}
	return &cp
}

type waitQueueDiskSnapshot struct {
	Entries           map[string]*WaitForSwarmState `json:"entries,omitempty"`
	TerminalUpstreams map[string]string             `json:"terminal_upstreams,omitempty"`
}

// swarmWaitQueue coordinates native wait_for_swarm_ids dependencies across swarms.
// Lock order invariant: q.mu is a strict leaf lock; never call Manager or liveSwarm locking
// methods while holding q.mu.
type swarmWaitQueue struct {
	mu                    sync.Mutex
	evalLocksMu           sync.Mutex
	evalLocks             map[string]*sync.Mutex
	dataDir               string
	entries               map[string]*WaitForSwarmState
	byUpstream            map[string]map[string]struct{}
	reservedDeps          map[string][]string
	terminalUpstreams     map[string]string
	setPausedFn           func(swarmID, callerConvID string, paused bool, reason string) (*SwarmSummary, error)
	onBeforeRegisterPause func(downstreamID string)
	onNotifyBeforeEval    func(downstreamID string)
}

func newSwarmWaitQueue(dataDir string) *swarmWaitQueue {
	q := &swarmWaitQueue{
		evalLocks:         make(map[string]*sync.Mutex),
		dataDir:           strings.TrimSpace(dataDir),
		entries:           make(map[string]*WaitForSwarmState),
		byUpstream:        make(map[string]map[string]struct{}),
		reservedDeps:      make(map[string][]string),
		terminalUpstreams: make(map[string]string),
	}
	q.loadBestEffort()
	return q
}

func (q *swarmWaitQueue) lockEval(downstreamID string) *sync.Mutex {
	q.evalLocksMu.Lock()
	mu := q.evalLocks[downstreamID]
	if mu == nil {
		mu = &sync.Mutex{}
		q.evalLocks[downstreamID] = mu
	}
	q.evalLocksMu.Unlock()
	return mu
}

func (m *Manager) setWaitSwarmPaused(swarmID, callerConvID string, paused bool, reason string) (*SwarmSummary, error) {
	if m != nil && m.waitQueue != nil {
		m.waitQueue.mu.Lock()
		fn := m.waitQueue.setPausedFn
		m.waitQueue.mu.Unlock()
		if fn != nil {
			return fn(swarmID, callerConvID, paused, reason)
		}
	}
	return m.SetSwarmPaused(swarmID, callerConvID, paused, reason)
}

func (q *swarmWaitQueue) snapshotPath() string {
	if q.dataDir == "" {
		return ""
	}
	return filepath.Join(q.dataDir, "wait_for_swarms.json")
}

func (q *swarmWaitQueue) loadBestEffort() {
	path := q.snapshotPath()
	if path == "" {
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var disk waitQueueDiskSnapshot
	if err := json.Unmarshal(data, &disk); err != nil {
		return
	}
	for k, v := range disk.TerminalUpstreams {
		if nk := normalizeWaitSwarmID(k); nk != "" && v != "" {
			q.terminalUpstreams[nk] = v
		}
	}
	for k, st := range disk.Entries {
		nk := normalizeWaitSwarmID(k)
		if nk == "" || st == nil {
			continue
		}
		cp := st.clone()
		cp.SwarmID = nk
		q.entries[nk] = cp
		if cp.Status != WaitQueueStatusResumed && cp.Status != WaitQueueStatusCleared {
			for _, uid := range cp.WaitForSwarmIDs {
				q.addUpstreamEdgeLocked(uid, nk)
			}
		}
	}
}

func (q *swarmWaitQueue) persistLocked() {
	path := q.snapshotPath()
	if path == "" {
		return
	}
	disk := waitQueueDiskSnapshot{
		Entries:           make(map[string]*WaitForSwarmState, len(q.entries)),
		TerminalUpstreams: make(map[string]string, len(q.terminalUpstreams)),
	}
	for k, v := range q.entries {
		disk.Entries[k] = v.clone()
	}
	for k, v := range q.terminalUpstreams {
		disk.TerminalUpstreams[k] = v
	}
	payload, err := json.MarshalIndent(disk, "", "  ")
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".wait-queue-*.tmp")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
	}
}

func (q *swarmWaitQueue) addUpstreamEdgeLocked(upstreamID, downstreamID string) {
	set := q.byUpstream[upstreamID]
	if set == nil {
		set = make(map[string]struct{})
		q.byUpstream[upstreamID] = set
	}
	set[downstreamID] = struct{}{}
}

func (q *swarmWaitQueue) removeDownstreamEdgesLocked(downstreamID string, oldUpstreams []string) {
	for _, uid := range oldUpstreams {
		if set := q.byUpstream[uid]; set != nil {
			delete(set, downstreamID)
			if len(set) == 0 {
				delete(q.byUpstream, uid)
			}
		}
	}
}

func normalizeWaitSwarmID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, " \t\r\n") {
		return ""
	}
	return trimmed
}

func dedupWaitSwarmIDs(downstreamID string, rawIDs []string) ([]string, error) {
	seen := make(map[string]bool, len(rawIDs))
	out := make([]string, 0, len(rawIDs))
	for _, raw := range rawIDs {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		uid := normalizeWaitSwarmID(raw)
		if uid == "" {
			return nil, fmt.Errorf("invalid upstream swarm id %q", raw)
		}
		if uid == downstreamID {
			return nil, fmt.Errorf("%w: %s", ErrWaitSelfDependency, downstreamID)
		}
		if seen[uid] {
			continue
		}
		seen[uid] = true
		out = append(out, uid)
	}
	return out, nil
}

// hasCycleLocked checks whether adding edges downstreamID -> candidateUpstreams creates a cycle.
func (q *swarmWaitQueue) hasCycleLocked(downstreamID string, candidateUpstreams []string) bool {
	visited := make(map[string]bool, len(q.entries)+1)
	stack := make([]string, 0, len(candidateUpstreams))
	stack = append(stack, candidateUpstreams...)
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == downstreamID {
			return true
		}
		if visited[cur] {
			continue
		}
		visited[cur] = true
		if st := q.entries[cur]; st != nil && st.Status != WaitQueueStatusCleared && st.Status != WaitQueueStatusResumed {
			stack = append(stack, st.WaitForSwarmIDs...)
		}
		if res := q.reservedDeps[cur]; len(res) > 0 {
			stack = append(stack, res...)
		}
	}
	return false
}

// RegisterWaitForSwarms attaches upstream wait_for_swarm_ids dependencies to downstreamSwarmID.
// When pending upstreams remain, downstreamSwarmID is parked (paused=true) and automatically
// resumed once all upstream swarms settle completed. If any upstream settles cancelled or pruned,
// downstreamSwarmID remains parked (paused=true), records an explicit blocking status & board
// notice, and wakes the coordinator.
func (m *Manager) RegisterWaitForSwarms(downstreamSwarmID, callerConvID string, waitForSwarmIDs []string) (*WaitForSwarmState, error) {
	if m == nil || m.waitQueue == nil {
		return nil, errors.New("swarm manager not initialized")
	}
	downstreamID := normalizeWaitSwarmID(downstreamSwarmID)
	if downstreamID == "" {
		return nil, errors.New("downstream swarm_id is required")
	}
	authConv, err := m.authorizeWaitSwarmCaller(downstreamID, callerConvID)
	if err != nil {
		return nil, err
	}
	deduped, err := dedupWaitSwarmIDs(downstreamID, waitForSwarmIDs)
	if err != nil {
		return nil, err
	}

	// Serialize all registration, clearing, pausing, and evaluation transitions for downstreamID
	// under emu while keeping q.mu strictly a leaf lock inside emu.
	emu := m.waitQueue.lockEval(downstreamID)
	emu.Lock()
	defer emu.Unlock()

	if len(deduped) == 0 {
		now := m.nowForLineage().UTC()
		m.waitQueue.mu.Lock()
		if old := m.waitQueue.entries[downstreamID]; old != nil {
			m.waitQueue.removeDownstreamEdgesLocked(downstreamID, old.WaitForSwarmIDs)
		}
		cleared := &WaitForSwarmState{
			SwarmID:      downstreamID,
			Status:       WaitQueueStatusCleared,
			CallerConvID: authConv,
			Version:      m.nextWaitVersionLocked(downstreamID),
			UpdatedAt:    now,
		}
		m.waitQueue.entries[downstreamID] = cleared
		m.waitQueue.persistLocked()
		res := cleared.clone()
		m.waitQueue.mu.Unlock()
		return res, nil
	}

	observed := m.inspectUpstreamStatuses(deduped, nil)
	now := m.nowForLineage().UTC()

	m.waitQueue.mu.Lock()
	if m.waitQueue.hasCycleLocked(downstreamID, deduped) {
		m.waitQueue.mu.Unlock()
		return nil, fmt.Errorf("%w: %s -> %v", ErrWaitCycleDetected, downstreamID, deduped)
	}
	var prevEntry *WaitForSwarmState
	if old := m.waitQueue.entries[downstreamID]; old != nil {
		prevEntry = old.clone()
		m.waitQueue.removeDownstreamEdgesLocked(downstreamID, old.WaitForSwarmIDs)
	}
	completed, pending, failed, failedStatuses := m.partitionUpstreamStatusesLocked(deduped, observed)
	st := &WaitForSwarmState{
		SwarmID:              downstreamID,
		WaitForSwarmIDs:      deduped,
		CompletedUpstreamIDs: completed,
		PendingUpstreamIDs:   pending,
		FailedUpstreamIDs:    failed,
		FailedStatuses:       failedStatuses,
		Status:               WaitQueueStatusWaiting,
		CallerConvID:         authConv,
		Version:              m.nextWaitVersionLocked(downstreamID),
		UpdatedAt:            now,
	}
	switch {
	case len(failed) > 0:
		st.Status = WaitQueueStatusBlocked
		st.BlockReason = formatWaitBlockedReason(failed, failedStatuses)
		for _, uid := range deduped {
			m.waitQueue.addUpstreamEdgeLocked(uid, downstreamID)
		}
	case len(pending) == 0:
		// Keep status retryable and upstream edges intact until SetSwarmPaused(false) commits in evaluateAndTransitionWaitSwarmLocked.
		st.Status = WaitQueueStatusWaiting
		for _, uid := range deduped {
			m.waitQueue.addUpstreamEdgeLocked(uid, downstreamID)
		}
	default:
		for _, uid := range deduped {
			m.waitQueue.addUpstreamEdgeLocked(uid, downstreamID)
		}
	}
	expectedVer := st.Version
	needInitialPause := (st.Status == WaitQueueStatusWaiting && len(pending) > 0) || st.Status == WaitQueueStatusBlocked
	if needInitialPause && prevEntry != nil && prevEntry.Status != WaitQueueStatusResumed && prevEntry.Status != WaitQueueStatusCleared && len(prevEntry.WaitForSwarmIDs) > 0 {
		// Reserve prior active edges for concurrent cycle checks until pause commits or rolls back.
		m.waitQueue.reservedDeps[downstreamID] = slices.Clone(prevEntry.WaitForSwarmIDs)
	}
	m.waitQueue.entries[downstreamID] = st
	m.waitQueue.persistLocked()
	initialStatus := st.Status
	initialBlockReason := st.BlockReason
	beforePauseHook := m.waitQueue.onBeforeRegisterPause
	m.waitQueue.mu.Unlock()

	if beforePauseHook != nil {
		beforePauseHook(downstreamID)
	}

	rollbackOnPauseErr := func(pauseErr error) error {
		m.waitQueue.mu.Lock()
		delete(m.waitQueue.reservedDeps, downstreamID)
		if cur := m.waitQueue.entries[downstreamID]; cur != nil && cur.Version == expectedVer {
			m.waitQueue.removeDownstreamEdgesLocked(downstreamID, deduped)
			if prevEntry != nil {
				restored := prevEntry.clone()
				m.waitQueue.entries[downstreamID] = restored
				if restored.Status != WaitQueueStatusResumed && restored.Status != WaitQueueStatusCleared {
					for _, uid := range restored.WaitForSwarmIDs {
						m.waitQueue.addUpstreamEdgeLocked(uid, downstreamID)
					}
				}
			} else {
				delete(m.waitQueue.entries, downstreamID)
			}
			m.waitQueue.persistLocked()
		}
		m.waitQueue.mu.Unlock()
		if prevEntry != nil && prevEntry.Status != WaitQueueStatusResumed && prevEntry.Status != WaitQueueStatusCleared {
			_ = m.evaluateAndTransitionWaitSwarmLocked(downstreamID, nil)
		}
		return pauseErr
	}

	if initialStatus == WaitQueueStatusWaiting && len(pending) > 0 {
		reason := fmt.Sprintf("waiting for upstream swarms %v", deduped)
		if _, err := m.setWaitSwarmPaused(downstreamID, authConv, true, reason); err != nil {
			return nil, rollbackOnPauseErr(err)
		}
	} else if initialStatus == WaitQueueStatusBlocked {
		if _, err := m.setWaitSwarmPaused(downstreamID, authConv, true, initialBlockReason); err != nil {
			return nil, rollbackOnPauseErr(err)
		}
	}
	if needInitialPause {
		m.waitQueue.mu.Lock()
		delete(m.waitQueue.reservedDeps, downstreamID)
		m.waitQueue.mu.Unlock()
	}
	// Re-evaluate immediately under the same emu lock after registering + pausing so any
	// upstream settling concurrently during registration is serialized and never left paused.
	return m.evaluateAndTransitionWaitSwarmLocked(downstreamID, nil), nil
}

func (m *Manager) nextWaitVersionLocked(downstreamID string) uint64 {
	if old := m.waitQueue.entries[downstreamID]; old != nil {
		return old.Version + 1
	}
	return 1
}

func (m *Manager) authorizeWaitSwarmCaller(downstreamID, callerConvID string) (string, error) {
	if strings.TrimSpace(callerConvID) == "" {
		ls, err := m.getLive(downstreamID)
		if err != nil {
			return "", err
		}
		if err := m.lockHydrated(ls); err != nil {
			return "", err
		}
		defer ls.mu.Unlock()
		if ls.aggregate.Status() != SwarmStatusActive {
			return "", fmt.Errorf("downstream swarm %s is not active (status=%s)", downstreamID, ls.aggregate.Status())
		}
		coordConv := strings.TrimSpace(ls.aggregate.CoordinatorConvID())
		if coordConv == "" {
			return "", fmt.Errorf("downstream swarm %s has no coordinator conversation id", downstreamID)
		}
		return coordConv, nil
	}
	ls, member, err := m.resolveSwarmAndMember(downstreamID, callerConvID)
	if err != nil {
		return "", err
	}
	if err := m.lockHydrated(ls); err != nil {
		return "", err
	}
	defer ls.mu.Unlock()
	if ls.aggregate.Status() != SwarmStatusActive {
		return "", fmt.Errorf("downstream swarm %s is not active (status=%s)", downstreamID, ls.aggregate.Status())
	}
	rec := ls.aggregate.Member(member)
	if !canPerformDagSurgery(rec) {
		return "", fmt.Errorf("only coordinator or planner may register wait_for_swarm_ids (caller=@%s)", member)
	}
	return callerConvID, nil
}

// WaitForSwarmStatus returns the latest wait dependency state for swarmID, if registered.
func (m *Manager) WaitForSwarmStatus(swarmID string) (*WaitForSwarmState, bool) {
	if m == nil || m.waitQueue == nil {
		return nil, false
	}
	sid := normalizeWaitSwarmID(swarmID)
	if sid == "" {
		return nil, false
	}
	m.waitQueue.mu.Lock()
	defer m.waitQueue.mu.Unlock()
	st, ok := m.waitQueue.entries[sid]
	if !ok {
		return nil, false
	}
	return st.clone(), true
}

// ListWaitingSwarms returns snapshots of all registered wait_for_swarm_ids entries sorted by swarm ID.
func (m *Manager) ListWaitingSwarms() []*WaitForSwarmState {
	if m == nil || m.waitQueue == nil {
		return nil
	}
	m.waitQueue.mu.Lock()
	out := make([]*WaitForSwarmState, 0, len(m.waitQueue.entries))
	for _, st := range m.waitQueue.entries {
		out = append(out, st.clone())
	}
	m.waitQueue.mu.Unlock()
	slices.SortFunc(out, func(a, b *WaitForSwarmState) int {
		return strings.Compare(a.SwarmID, b.SwarmID)
	})
	return out
}

// notifyWaitForSwarmsOnClose records terminalStatus for closedSwarmID and wakes/resumes or
// keeps-parked any downstream swarms waiting on closedSwarmID. Must be called outside ls.mu.
func (m *Manager) notifyWaitForSwarmsOnClose(closedSwarmID, terminalStatus string) {
	if m == nil || m.waitQueue == nil {
		return
	}
	sid := normalizeWaitSwarmID(closedSwarmID)
	if sid == "" {
		return
	}
	status := strings.TrimSpace(terminalStatus)
	if status == "" {
		status = SwarmStatusCompleted
	}

	m.waitQueue.mu.Lock()
	m.waitQueue.terminalUpstreams[sid] = status
	set := m.waitQueue.byUpstream[sid]
	waiters := make([]string, 0, len(set))
	for downstreamID := range set {
		waiters = append(waiters, downstreamID)
	}
	notifyHook := m.waitQueue.onNotifyBeforeEval
	m.waitQueue.persistLocked()
	m.waitQueue.mu.Unlock()

	slices.Sort(waiters)
	justFinished := map[string]string{sid: status}
	for _, downstreamID := range waiters {
		if notifyHook != nil {
			notifyHook(downstreamID)
		}
		m.evaluateAndTransitionWaitSwarm(downstreamID, justFinished)
	}
}

func (m *Manager) inspectUpstreamStatuses(waitIDs []string, overrides map[string]string) map[string]string {
	observed := make(map[string]string, len(waitIDs))
	for _, uid := range waitIDs {
		if st := overrides[uid]; st != "" {
			observed[uid] = st
			continue
		}
		if snap, ok := m.GetSwarm(uid); ok && snap != nil && snap.Status != "" {
			observed[uid] = snap.Status
		}
	}
	return observed
}

func (m *Manager) partitionUpstreamStatusesLocked(waitIDs []string, observed map[string]string) (completed, pending, failed []string, failedStatuses map[string]string) {
	for _, uid := range waitIDs {
		status := m.waitQueue.terminalUpstreams[uid]
		if status == "" {
			status = observed[uid]
		}
		switch status {
		case "":
			pending = append(pending, uid)
		case SwarmStatusActive:
			pending = append(pending, uid)
		case SwarmStatusCompleted:
			completed = append(completed, uid)
		default:
			failed = append(failed, uid)
			if failedStatuses == nil {
				failedStatuses = make(map[string]string)
			}
			failedStatuses[uid] = status
		}
	}
	return completed, pending, failed, failedStatuses
}

func formatWaitBlockedReason(failed []string, failedStatuses map[string]string) string {
	parts := make([]string, 0, len(failed))
	for _, uid := range failed {
		parts = append(parts, fmt.Sprintf("%s=%s", uid, failedStatuses[uid]))
	}
	return fmt.Sprintf("blocked by non-completed upstream swarm(s): %s", strings.Join(parts, ", "))
}

// RetryWaitForSwarmTransition retries any pending/resuming or unnotified blocked wait transition
// for downstreamSwarmID and returns an error if SetSwarmPaused still fails.
func (m *Manager) RetryWaitForSwarmTransition(downstreamSwarmID string) (*WaitForSwarmState, error) {
	if m == nil || m.waitQueue == nil {
		return nil, errors.New("swarm manager not initialized")
	}
	sid := normalizeWaitSwarmID(downstreamSwarmID)
	if sid == "" {
		return nil, errors.New("downstream swarm_id is required")
	}
	st := m.evaluateAndTransitionWaitSwarm(sid, nil)
	if st == nil {
		return nil, fmt.Errorf("wait entry %s not found", sid)
	}
	if st.LastResumeError != "" {
		return st, errors.New(st.LastResumeError)
	}
	return st, nil
}

func (m *Manager) evaluateAndTransitionWaitSwarm(downstreamID string, justFinished map[string]string) *WaitForSwarmState {
	emu := m.waitQueue.lockEval(downstreamID)
	emu.Lock()
	defer emu.Unlock()
	return m.evaluateAndTransitionWaitSwarmLocked(downstreamID, justFinished)
}

// evaluateAndTransitionWaitSwarmLocked requires caller to hold m.waitQueue.lockEval(downstreamID).
// q.mu remains a strict leaf lock inside emu and is never held across SetSwarmPaused or Manager calls.
func (m *Manager) evaluateAndTransitionWaitSwarmLocked(downstreamID string, justFinished map[string]string) *WaitForSwarmState {

	m.waitQueue.mu.Lock()
	st := m.waitQueue.entries[downstreamID]
	if st == nil || st.Status == WaitQueueStatusResumed || st.Status == WaitQueueStatusCleared {
		cp := st.clone()
		m.waitQueue.mu.Unlock()
		return cp
	}
	waitIDs := slices.Clone(st.WaitForSwarmIDs)
	ver := st.Version
	m.waitQueue.mu.Unlock()

	observed := m.inspectUpstreamStatuses(waitIDs, justFinished)
	now := m.nowForLineage().UTC()

	m.waitQueue.mu.Lock()
	st = m.waitQueue.entries[downstreamID]
	if st == nil || st.Version != ver || st.Status == WaitQueueStatusResumed || st.Status == WaitQueueStatusCleared {
		cp := st.clone()
		m.waitQueue.mu.Unlock()
		return cp
	}
	completed, pending, failed, failedStatuses := m.partitionUpstreamStatusesLocked(st.WaitForSwarmIDs, observed)
	st.CompletedUpstreamIDs = completed
	st.PendingUpstreamIDs = pending
	st.FailedUpstreamIDs = failed
	st.FailedStatuses = failedStatuses
	st.UpdatedAt = now
	st.Version++

	var (
		needBlock    bool
		needResume   bool
		resumeReason string
		phaseVer     = st.Version
		authConv     = st.CallerConvID
	)
	switch {
	case len(failed) > 0:
		st.Status = WaitQueueStatusBlocked
		st.BlockReason = formatWaitBlockedReason(failed, failedStatuses)
		st.LastResumeError = ""
		if !st.BlockNotified {
			needBlock = true
		}
	case len(pending) == 0:
		// Phase 1 (durable retryable state): remain in WaitQueueStatusResuming with edges
		// preserved until SetSwarmPaused(false) succeeds outside q.mu.
		st.Status = WaitQueueStatusResuming
		resumeReason = fmt.Sprintf("all %d upstream swarm dependencies completed", len(st.WaitForSwarmIDs))
		st.ResumeReason = resumeReason
		st.ResumedAt = nil
		needResume = true
	default:
		st.Status = WaitQueueStatusWaiting
		st.LastResumeError = ""
	}
	m.waitQueue.persistLocked()
	cp := st.clone()
	m.waitQueue.mu.Unlock()

	if needBlock {
		if _, blockErr := m.setWaitSwarmPaused(downstreamID, authConv, true, cp.BlockReason); blockErr != nil {
			m.waitQueue.mu.Lock()
			if cur := m.waitQueue.entries[downstreamID]; cur != nil && cur.Version == phaseVer {
				cur.LastResumeError = blockErr.Error()
				cur.UpdatedAt = m.nowForLineage().UTC()
				cur.Version++
				m.waitQueue.persistLocked()
				cp = cur.clone()
			}
			m.waitQueue.mu.Unlock()
			return cp
		}
		m.waitQueue.mu.Lock()
		if cur := m.waitQueue.entries[downstreamID]; cur != nil && cur.Version == phaseVer && cur.Status == WaitQueueStatusBlocked {
			cur.BlockNotified = true
			cur.LastResumeError = ""
			cur.UpdatedAt = m.nowForLineage().UTC()
			cur.Version++
			m.waitQueue.persistLocked()
			cp = cur.clone()
		}
		m.waitQueue.mu.Unlock()
		m.recordWaitQueueBoardAndWake(downstreamID, "wait_blocked", cp.BlockReason, cp.WaitForSwarmIDs, cp.FailedStatuses)
	} else if needResume {
		if _, unpauseErr := m.setWaitSwarmPaused(downstreamID, authConv, false, resumeReason); unpauseErr != nil {
			// Retain retryable WaitQueueStatusResuming and upstream edges until unpause succeeds.
			m.waitQueue.mu.Lock()
			if cur := m.waitQueue.entries[downstreamID]; cur != nil && cur.Version == phaseVer && cur.Status == WaitQueueStatusResuming {
				cur.LastResumeError = unpauseErr.Error()
				cur.UpdatedAt = m.nowForLineage().UTC()
				cur.Version++
				m.waitQueue.persistLocked()
				cp = cur.clone()
			}
			m.waitQueue.mu.Unlock()
			return cp
		}
		var notify bool
		m.waitQueue.mu.Lock()
		if cur := m.waitQueue.entries[downstreamID]; cur != nil && cur.Version == phaseVer && cur.Status == WaitQueueStatusResuming {
			t := m.nowForLineage().UTC()
			cur.Status = WaitQueueStatusResumed
			cur.ResumeReason = resumeReason
			cur.LastResumeError = ""
			cur.ResumedAt = &t
			cur.UpdatedAt = t
			cur.Version++
			m.waitQueue.removeDownstreamEdgesLocked(downstreamID, cur.WaitForSwarmIDs)
			m.waitQueue.persistLocked()
			cp = cur.clone()
			notify = true
		}
		m.waitQueue.mu.Unlock()
		if notify {
			m.recordWaitQueueBoardAndWake(downstreamID, "wait_resumed", cp.ResumeReason, cp.CompletedUpstreamIDs, nil)
		}
	}
	return cp
}

func (m *Manager) recordWaitQueueBoardAndWake(swarmID, action, summary string, upstreamIDs []string, failedStatuses map[string]string) {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return
	}
	if err := m.lockHydrated(ls); err != nil {
		return
	}
	var coordConv, coordModel string
	var seq uint64
	if ls.aggregate.Status() == SwarmStatusActive {
		meta := map[string]string{
			"wait_status": action,
			"upstreams":   strings.Join(upstreamIDs, ","),
		}
		if len(failedStatuses) > 0 {
			failedIDs := make([]string, 0, len(failedStatuses))
			for uid := range failedStatuses {
				failedIDs = append(failedIDs, uid)
			}
			slices.Sort(failedIDs)
			meta["failed_upstreams"] = formatWaitBlockedReason(failedIDs, failedStatuses)
		}
		entry, boardErr := m.appendBoardLocked(ls, BoardEntry{
			Kind:     "system",
			Action:   action,
			Author:   RoleCoordinator,
			Mentions: []string{RoleCoordinator},
			Channel:  "lifecycle",
			Text:     summary,
			Meta:     meta,
		})
		if boardErr == nil {
			seq = entry.Seq
		}
		if coord := ls.aggregate.Member(RoleCoordinator); coord != nil {
			coordConv = coord.ConversationID
			coordModel = coord.ModelEnum
		}
	}
	ls.mu.Unlock()
	if m.waker != nil && coordConv != "" {
		m.waker.Schedule(swarmID, RoleCoordinator, coordConv, coordModel, seq, summary)
	}
}

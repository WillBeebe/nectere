package swarm

import (
	"context"
	"fmt"
	"log"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	// EnvStallRewakeSec configures the interval (seconds) between stranded-swarm
	// recovery attempts and coordinator reminder wakes. Set to "off" to disable.
	EnvStallRewakeSec = "NECTERE_STALL_REWAKE_SEC"
	// EnvStallFailSec configures the total elapsed time (seconds) a stranded swarm
	// may remain stuck with zero progress before being cancelled automatically.
	// Set to "off" to disable automatic cancellation.
	EnvStallFailSec = "NECTERE_STALL_FAIL_SEC"

	defaultStrandedRewakeInterval = 300 * time.Second
	defaultStrandedFailTimeout    = 900 * time.Second
	strandedWatchdogActor         = "stall-watchdog"
	pruneDispositionStalled       = "stalled"
	pruneReasonStalledPrefix      = "stalled_no_progress"
)

type strandedSwarmEntry struct {
	sig         string
	firstSeen   time.Time
	attempts    int
	lastAttempt time.Time
}

type strandedSwarmTracker struct {
	mu             sync.Mutex
	rewakeInterval time.Duration
	failTimeout    time.Duration
	rewakeEnabled  bool
	failEnabled    bool
	entries        map[string]*strandedSwarmEntry
}

func parseStallDurationEnv(envKey string, fallback time.Duration) (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return fallback, true
	}
	if strings.EqualFold(raw, "off") {
		return 0, false
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs <= 0 {
		return fallback, true
	}
	return time.Duration(secs) * time.Second, true
}

func newStrandedSwarmTracker() *strandedSwarmTracker {
	rewake, rewakeOn := parseStallDurationEnv(EnvStallRewakeSec, defaultStrandedRewakeInterval)
	fail, failOn := parseStallDurationEnv(EnvStallFailSec, defaultStrandedFailTimeout)
	return &strandedSwarmTracker{
		rewakeInterval: rewake,
		failTimeout:    fail,
		rewakeEnabled:  rewakeOn,
		failEnabled:    failOn,
		entries:        make(map[string]*strandedSwarmEntry),
	}
}

func (t *strandedSwarmTracker) setTiming(rewakeInterval, failTimeout time.Duration, rewakeEnabled, failEnabled bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if rewakeEnabled && rewakeInterval > 0 {
		t.rewakeInterval = rewakeInterval
		t.rewakeEnabled = true
	} else {
		t.rewakeEnabled = false
	}
	if failEnabled && failTimeout > 0 {
		t.failTimeout = failTimeout
		t.failEnabled = true
	} else {
		t.failEnabled = false
	}
}

type strandedSwarmCandidate struct {
	ls              *liveSwarm
	swarmID         string
	sig             string
	kind            string // "all_terminal" | "rejected_only" | "stalled"
	summary         string
	coordConvID     string
	coordModel      string
	coordAlive      bool
	isChild         bool
	hasWaitingPaths bool
	autoDispatch    bool
	rejected        []string
	awaitingResolve []string
	unclaimed       []string
}

type strandedActionKind uint8

const (
	strandedActionRecover strandedActionKind = iota + 1
	strandedActionCancel
)

type dueStrandedSwarm struct {
	cand      strandedSwarmCandidate
	action    strandedActionKind
	attempt   int
	firstSeen time.Time
}

func (m *Manager) inspectStrandedSwarmLocked(ls *liveSwarm, hasActiveChild, anyOtherActiveWorking bool) (strandedSwarmCandidate, bool) {
	if ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return strandedSwarmCandidate{}, false
	}
	if hasActiveChild {
		return strandedSwarmCandidate{}, false
	}
	// Child swarms with a configured IdleTTL are already reaped by CheckChildSwarmTTLs.
	if ls.depth > 0 {
		idleTTLSec := 0
		if b := ls.aggregate.Budget(); b != nil {
			idleTTLSec = b.IdleTTLSeconds
		}
		if idleTTLSec == 0 {
			if r := ls.aggregate.Recursion(); r != nil {
				idleTTLSec = r.IdleTTLSeconds
			}
		}
		if idleTTLSec > 0 {
			return strandedSwarmCandidate{}, false
		}
	}
	if ls.aggregate.TaskOperationCount() > 0 || len(ls.inFlightClaimByAssignee) > 0 {
		return strandedSwarmCandidate{}, false
	}
	if ls.hasOpenAccordsLocked() {
		return strandedSwarmCandidate{}, false
	}

	members := ls.aggregate.Members()
	for _, mem := range members {
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		if mem.Name == RoleCoordinator {
			if mem.State == MemberStateWorking {
				// ApplyWakeDelivered flips @coordinator to MemberStateWorking the moment a wake
				// is sent, before the coordinator actually executes any tool call. Treat it as
				// genuinely working unless a wake is still unacknowledged with no subsequent MCP
				// activity (e.g. a dropped wake, crashed turn, or reminder that went unanswered).
				unackedWake := mem.LastWokenSeq > mem.LastReadSeq || memberHasPendingWake(mem)
				if !unackedWake {
					return strandedSwarmCandidate{}, false
				}
				if mem.ConversationID != "" {
					if atomicAct := m.getMemberAtomicLastActiveAt(ls.swarmID, RoleCoordinator, mem.ConversationID); !mem.LastActiveAt.IsZero() && atomicAct.After(mem.LastActiveAt) {
						return strandedSwarmCandidate{}, false
					}
				}
			}
			// Allow a waiting coordinator with a deferred pending wake (e.g. ongoing battle or
			// unreachable conversation) to remain eligible so the stall ladder can still fire.
			continue
		}
		if mem.State == MemberStateWorking || memberHasPendingWake(mem) {
			return strandedSwarmCandidate{}, false
		}
	}

	for _, ev := range ls.aggregate.Attention() {
		if ev.Pending && IsEscalatableAttentionKind(ev.Kind) {
			return strandedSwarmCandidate{}, false
		}
	}

	taskOrder := ls.aggregate.TaskOrder()
	if len(taskOrder) == 0 {
		return strandedSwarmCandidate{}, false
	}

	var (
		rejected        []string
		awaitingResolve []string
		unclaimed       []string
		waitingDeps     []string
		waitingGate     []string
		waitingPaths    []string
		waitingHold     []string
		taskTags        []string
		accepted        int
		incomplete      int
		blocked         int
		omitted         int
	)
	for _, tn := range taskOrder {
		t := ls.aggregate.Task(tn)
		if t == nil {
			continue
		}
		if t.PendingReclaim != nil {
			return strandedSwarmCandidate{}, false
		}
		taskTags = append(taskTags, fmt.Sprintf("%s=%s:%d:%d:%d:%s",
			t.Name, t.Status, t.Generation, t.SpecRevision, len(t.Reviews), strings.Join(t.RequiredWitnesses, "+")))
		switch t.Status {
		case TaskStatusActive, TaskStatusReported:
			return strandedSwarmCandidate{}, false
		case TaskStatusReviewed:
			if !allRequiredWitnessesReviewed(t) && !isFastRejectReady(t) {
				return strandedSwarmCandidate{}, false
			}
			awaitingResolve = append(awaitingResolve, t.Name)
		case TaskStatusRejected:
			rejected = append(rejected, t.Name)
		case TaskStatusUnclaimed:
			unclaimed = append(unclaimed, t.Name)
		case TaskStatusWaitingDeps:
			waitingDeps = append(waitingDeps, t.Name)
		case TaskStatusWaitingGate:
			waitingGate = append(waitingGate, t.Name)
		case TaskStatusWaitingPaths:
			waitingPaths = append(waitingPaths, t.Name)
		case TaskStatusWaitingHold:
			waitingHold = append(waitingHold, t.Name)
		case TaskStatusAccepted:
			accepted++
		case TaskStatusIncomplete:
			incomplete++
		case TaskStatusBlocked:
			blocked++
		default:
			if !IsTaskTerminalStatus(t.Status) {
				return strandedSwarmCandidate{}, false
			}
			omitted++
		}
	}

	nonTerminal := len(rejected) + len(awaitingResolve) + len(unclaimed) + len(waitingDeps) + len(waitingGate) + len(waitingPaths) + len(waitingHold)
	if nonTerminal > 0 && nonTerminal == len(waitingHold) {
		return strandedSwarmCandidate{}, false
	}
	if nonTerminal > 0 && nonTerminal == len(waitingPaths) && anyOtherActiveWorking {
		return strandedSwarmCandidate{}, false
	}
	if len(unclaimed) > 0 && len(waitingGate) == 0 && len(waitingPaths) == 0 && m.isSwarmPurelyAdmissionQueuedLocked(ls) {
		return strandedSwarmCandidate{}, false
	}

	// Signature intentionally excludes ls.taskMutationSeq (which increments on every
	// markDirtyLocked, including reminder board entries and wake deliveries) so only
	// actual task-graph or membership changes reset the stall ladder.
	sort.Strings(taskTags)
	sig := fmt.Sprintf("%d:%d:%s", len(members), len(taskOrder), strings.Join(taskTags, ","))

	kind := "stalled"
	var summary string
	switch {
	case nonTerminal == 0:
		kind = "all_terminal"
		summary = fmt.Sprintf("all %d task(s) are terminal (%d accepted, %d incomplete, %d blocked, %d omitted) with 0 running members",
			len(taskOrder), accepted, incomplete, blocked, omitted)
	case len(rejected) > 0 && len(awaitingResolve) == 0 && len(unclaimed) == 0 && len(waitingGate) == 0 && len(waitingPaths) == 0:
		kind = "rejected_only"
		summary = fmt.Sprintf("%d rejected task(s): %s", len(rejected), formatBoundedSample(rejected, 5))
		if len(waitingDeps) > 0 {
			summary += fmt.Sprintf(" (%d waiting_deps)", len(waitingDeps))
		}
	default:
		var parts []string
		if len(rejected) > 0 {
			parts = append(parts, fmt.Sprintf("%d rejected (%s)", len(rejected), formatBoundedSample(rejected, 3)))
		}
		if len(awaitingResolve) > 0 {
			parts = append(parts, fmt.Sprintf("%d reviewed awaiting resolution (%s)", len(awaitingResolve), formatBoundedSample(awaitingResolve, 3)))
		}
		if len(unclaimed) > 0 {
			part := fmt.Sprintf("%d unclaimed (%s)", len(unclaimed), formatBoundedSample(unclaimed, 3))
			if ls.readyDispatchErr != nil {
				if dErr := strings.TrimSpace(ls.readyDispatchErr[unclaimed[0]]); dErr != "" {
					part += ": " + truncateText(dErr, 120)
				}
			}
			parts = append(parts, part)
		}
		if len(waitingDeps) > 0 {
			parts = append(parts, fmt.Sprintf("%d waiting_deps", len(waitingDeps)))
		}
		if len(waitingGate) > 0 {
			parts = append(parts, fmt.Sprintf("%d waiting_gate (0 open accords)", len(waitingGate)))
		}
		if len(waitingPaths) > 0 {
			parts = append(parts, fmt.Sprintf("%d waiting_paths", len(waitingPaths)))
		}
		if len(waitingHold) > 0 {
			parts = append(parts, fmt.Sprintf("%d waiting_hold", len(waitingHold)))
		}
		summary = strings.Join(parts, "; ")
	}

	var coordConv, coordModel string
	coordAlive := false
	if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled && strings.TrimSpace(cm.ConversationID) != "" {
		coordConv = cm.ConversationID
		coordModel = cm.ModelEnum
		coordAlive = true
	}

	return strandedSwarmCandidate{
		ls:              ls,
		swarmID:         ls.aggregate.SwarmID(),
		sig:             sig,
		kind:            kind,
		summary:         summary,
		coordConvID:     coordConv,
		coordModel:      coordModel,
		coordAlive:      coordAlive,
		isChild:         ls.depth > 0,
		hasWaitingPaths: len(waitingPaths) > 0,
		autoDispatch:    ls.aggregate.AutoDispatch(),
		rejected:        slices.Clone(rejected),
		awaitingResolve: slices.Clone(awaitingResolve),
		unclaimed:       slices.Clone(unclaimed),
	}, true
}

func (m *Manager) checkStrandedSwarms(ctx context.Context, now time.Time) {
	if m == nil || m.closing.Load() || m.stranded == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if now.IsZero() {
		now = m.nowForLineage().UTC()
	}

	m.stranded.mu.Lock()
	rewakeInterval := m.stranded.rewakeInterval
	failTimeout := m.stranded.failTimeout
	rewakeEnabled := m.stranded.rewakeEnabled
	failEnabled := m.stranded.failEnabled
	m.stranded.mu.Unlock()
	if !rewakeEnabled && !failEnabled {
		return
	}

	m.mu.RLock()
	activeList := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			activeList = append(activeList, ls)
		}
	}
	m.mu.RUnlock()

	hasActiveChild := make(map[string]bool)
	activeWorkingCount := 0
	for _, ls := range activeList {
		if lv := ls.lightView.Load(); lv != nil {
			if pid := lv.Summary.ParentSwarmID; pid != "" {
				hasActiveChild[pid] = true
			}
			if lv.Summary.ActiveTasks > 0 || lv.Summary.OpenAccords > 0 {
				activeWorkingCount++
			}
		}
	}

	candidates := make(map[string]strandedSwarmCandidate)
	var recoverWorkerWakes []wakeRequest
	for _, ls := range activeList {
		if !ls.active.Load() {
			continue
		}
		m.refreshChildEligibilitySnapshot(ls)
		anyOtherWorking := activeWorkingCount > 0
		if lv := ls.lightView.Load(); lv != nil && (lv.Summary.ActiveTasks > 0 || lv.Summary.OpenAccords > 0) {
			anyOtherWorking = activeWorkingCount > 1
		}
		ls.mu.RLock()
		cand, ok := m.inspectStrandedSwarmLocked(ls, hasActiveChild[ls.swarmID], anyOtherWorking)
		if !ok && m.waker != nil {
			recoverWorkerWakes = append(recoverWorkerWakes, m.collectMissedWorkerWakesLocked(ls)...)
		}
		ls.mu.RUnlock()
		if ok {
			candidates[cand.swarmID] = cand
		}
	}
	for _, wk := range m.filterEligibleWakeRequests(nil, recoverWorkerWakes) {
		m.waker.ScheduleEvent(wk)
	}

	var due []dueStrandedSwarm
	m.stranded.mu.Lock()
	if m.stranded.entries == nil {
		m.stranded.entries = make(map[string]*strandedSwarmEntry)
	}
	for sid := range m.stranded.entries {
		if _, ok := candidates[sid]; !ok {
			delete(m.stranded.entries, sid)
		}
	}
	for sid, cand := range candidates {
		ent := m.stranded.entries[sid]
		if ent == nil || ent.sig != cand.sig {
			m.stranded.entries[sid] = &strandedSwarmEntry{sig: cand.sig, firstSeen: now}
			continue
		}
		elapsed := now.Sub(ent.firstSeen)
		switch {
		case failEnabled && elapsed >= failTimeout:
			due = append(due, dueStrandedSwarm{cand: cand, action: strandedActionCancel, attempt: ent.attempts, firstSeen: ent.firstSeen})
		case rewakeEnabled && ent.attempts == 0 && elapsed >= rewakeInterval:
			due = append(due, dueStrandedSwarm{cand: cand, action: strandedActionRecover, attempt: 1, firstSeen: ent.firstSeen})
		case rewakeEnabled && ent.attempts > 0 && now.Sub(ent.lastAttempt) >= rewakeInterval:
			due = append(due, dueStrandedSwarm{cand: cand, action: strandedActionRecover, attempt: ent.attempts + 1, firstSeen: ent.firstSeen})
		}
	}
	m.stranded.mu.Unlock()

	if len(due) == 0 {
		return
	}

	sort.Slice(due, func(i, j int) bool { return due[i].cand.swarmID < due[j].cand.swarmID })

	var (
		summaries map[string]lsclient.TrajectorySummary
		lsErr     error
		lsChecked bool
	)
	if m.ls != nil {
		for _, item := range due {
			if item.cand.coordAlive && item.cand.coordConvID != "" {
				lsChecked = true
				break
			}
		}
		if lsChecked {
			tCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			summaries, lsErr = m.ls.GetAllCascadeTrajectories(tCtx)
			cancel()
		}
	}

	for _, item := range due {
		if ctx.Err() != nil || m.closing.Load() {
			return
		}
		if item.cand.coordAlive && lsChecked {
			if lsErr != nil {
				if item.action == strandedActionCancel {
					// Fail safe on transient LS outage: do not cancel while coordinator may be running.
					continue
				}
			} else if sum, ok := summaries[item.cand.coordConvID]; ok && !sum.Killed && strings.Contains(strings.ToUpper(sum.Status), "RUNNING") {
				m.stranded.mu.Lock()
				delete(m.stranded.entries, item.cand.swarmID)
				m.stranded.mu.Unlock()
				continue
			}
		}
		switch item.action {
		case strandedActionRecover:
			var deadline time.Time
			if failEnabled {
				deadline = item.firstSeen.Add(failTimeout).UTC()
			}
			m.handleStrandedRecovery(ctx, item, now, deadline, failEnabled)
		case strandedActionCancel:
			m.handleStrandedCancel(ctx, item, now)
		}
	}
}

func (m *Manager) tryMechanicalStrandedRecoveryLocked(ls *liveSwarm, cand strandedSwarmCandidate) []wakeRequest {
	var wakes []wakeRequest
	if cand.hasWaitingPaths && ls.hasWaitingPathTasksLocked() {
		wakes = append(wakes, m.drainWaitingPathsLocked(ls, false)...)
	}
	if ls.aggregate.AutoDispatch() {
		wakes = append(wakes, m.autoDispatchUnlockedLocked(ls, false)...)
	}
	return wakes
}

func (m *Manager) swarmSiblingContext(swarmID string) (hasActiveChild, anyOtherWorking bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, ls := range m.swarms {
		if ls == nil || !ls.active.Load() || ls.swarmID == swarmID {
			continue
		}
		if lv := ls.lightView.Load(); lv != nil {
			if lv.Summary.ParentSwarmID == swarmID {
				hasActiveChild = true
			}
			if lv.Summary.ActiveTasks > 0 || lv.Summary.OpenAccords > 0 {
				anyOtherWorking = true
			}
		}
	}
	return hasActiveChild, anyOtherWorking
}

func (m *Manager) handleStrandedRecovery(ctx context.Context, item dueStrandedSwarm, now, deadline time.Time, failEnabled bool) {
	ls := item.cand.ls
	if ls == nil || !ls.active.Load() {
		return
	}
	hasChild, otherWorking := m.swarmSiblingContext(item.cand.swarmID)
	ls.dispatchMu.Lock()
	ls.mu.Lock()
	cur, ok := m.inspectStrandedSwarmLocked(ls, hasChild, otherWorking)
	if !ok || cur.sig != item.cand.sig {
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		return
	}
	mechWakes := m.tryMechanicalStrandedRecoveryLocked(ls, cur)
	if len(mechWakes) > 0 {
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:    BoardKindSystem,
			Action:  "swarm_stalled_recovered",
			Author:  strandedWatchdogActor,
			Channel: DefaultChannelHazards,
			Text:    fmt.Sprintf("Recovered stranded swarm (%s): dispatched %d wake(s).", cur.summary, len(mechWakes)),
		})
		m.markDirtyLocked(ls)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		m.runPostUnlockEffects(eff)
		m.scheduleActiveConvsSync()
		if m.waker != nil {
			for _, wk := range m.filterEligibleWakeRequests(ls, mechWakes) {
				m.waker.ScheduleEvent(wk)
			}
		}
		m.stranded.mu.Lock()
		delete(m.stranded.entries, cur.swarmID)
		m.stranded.mu.Unlock()
		return
	}
	if !cur.coordAlive {
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		m.runPostUnlockEffects(eff)
		if failEnabled {
			m.handleStrandedCancel(ctx, dueStrandedSwarm{cand: cur, action: strandedActionCancel, attempt: item.attempt, firstSeen: item.firstSeen}, now)
			return
		}
		m.stranded.mu.Lock()
		if ent := m.stranded.entries[cur.swarmID]; ent != nil && ent.sig == cur.sig {
			ent.attempts = item.attempt
			ent.lastAttempt = now
		}
		m.stranded.mu.Unlock()
		return
	}

	elapsed := now.Sub(item.firstSeen).Round(time.Second)
	deadlineNote := "automatic cancellation is disabled"
	meta := map[string]string{
		"attempt": fmt.Sprintf("%d", item.attempt),
		"kind":    cur.kind,
		"elapsed": elapsed.String(),
		"summary": cur.summary,
	}
	if !deadline.IsZero() {
		rem := deadline.Sub(now).Round(time.Second)
		if rem < 0 {
			rem = 0
		}
		deadlineStr := deadline.Format(time.RFC3339)
		deadlineNote = fmt.Sprintf("will cancel automatically at %s (in %s) if no progress occurs", deadlineStr, rem)
		meta["close_at"] = deadlineStr
	}
	entry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:    BoardKindSystem,
		Action:  "swarm_stalled",
		Author:  strandedWatchdogActor,
		Channel: DefaultChannelHazards,
		Text:    fmt.Sprintf("Swarm stalled for %s (reminder #%d, 0 running members): %s (%s).", elapsed, item.attempt, cur.summary, deadlineNote),
		Meta:    meta,
	})
	boardSeq := ls.aggregate.BoardSeq()
	if entry.Seq > 0 {
		boardSeq = entry.Seq
	}
	m.markDirtyLocked(ls)
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	ls.dispatchMu.Unlock()
	m.runPostUnlockEffects(eff)

	m.recordAttention(cur.swarmID, AttentionEvent{
		ID:      fmt.Sprintf("swarm-stalled-%s-%d", cur.swarmID, boardSeq),
		Kind:    "swarm_stalled",
		Summary: truncateText(fmt.Sprintf("Swarm stalled for %s (reminder #%d): %s", elapsed, item.attempt, cur.summary), 220),
		Detail:  fmt.Sprintf("%s; %s", cur.summary, deadlineNote),
		Pending: false,
	})

	if m.waker != nil {
		if freshCoordModel, ok := m.verifyWakeTargetEligibility(cur.swarmID, RoleCoordinator, cur.coordConvID, "", nil, nil); ok {
			nextStep := fmt.Sprintf("Inspect via `nex_swarm_status(swarm_id=%q)` and resolve, reclaim/supersede, or close via `nex_worker_manage(action=\"finish\", status=\"completed\"|\"cancelled\", kill_members=true)`.", cur.swarmID)
			if cur.kind == "all_terminal" {
				nextStep = fmt.Sprintf("SWARM COMPLETE: inspect outputs and close via `nex_worker_manage(action=\"finish\", status=\"completed\"|\"cancelled\", kill_members=true, swarm_id=%q)`.", cur.swarmID)
			} else if cur.kind == "rejected_only" {
				nextStep = fmt.Sprintf("Revise/reclaim via `nex_task_mutate(action=\"update\")` + `nex_task_claim`, supersede/cancel via `nex_task_resolve(outcome=\"supersede\"|\"cancel\")`, or close via `nex_worker_manage(action=\"finish\", status=\"completed\"|\"cancelled\", kill_members=true, swarm_id=%q)`.", cur.swarmID)
			}
			prompt := fmt.Sprintf("- [SWARM STALLED REMINDER #%d] 0 running members for %s: %s. %s (%s.)",
				item.attempt, elapsed, cur.summary, nextStep, deadlineNote)
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:      cur.swarmID,
				memberName:   RoleCoordinator,
				convID:       cur.coordConvID,
				modelEnum:    freshCoordModel,
				seq:          boardSeq,
				reason:       fmt.Sprintf("swarm stalled reminder #%d (%s)", item.attempt, cur.kind),
				actionPrompt: prompt,
				urgent:       true,
				commitment:   true,
			})
		}
	}

	m.stranded.mu.Lock()
	if ent := m.stranded.entries[cur.swarmID]; ent != nil && ent.sig == cur.sig {
		ent.attempts = item.attempt
		ent.lastAttempt = now
	}
	m.stranded.mu.Unlock()
}

func (m *Manager) handleStrandedCancel(ctx context.Context, item dueStrandedSwarm, now time.Time) {
	ls := item.cand.ls
	if ls == nil || !ls.active.Load() {
		return
	}
	hasChild, otherWorking := m.swarmSiblingContext(item.cand.swarmID)
	ls.dispatchMu.Lock()
	ls.mu.Lock()
	cur, ok := m.inspectStrandedSwarmLocked(ls, hasChild, otherWorking)
	if !ok || cur.sig != item.cand.sig {
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		return
	}
	// One final mechanical recovery attempt before cancelling.
	if mechWakes := m.tryMechanicalStrandedRecoveryLocked(ls, cur); len(mechWakes) > 0 {
		_, _ = m.appendBoardLocked(ls, BoardEntry{
			Kind:    BoardKindSystem,
			Action:  "swarm_stalled_recovered",
			Author:  strandedWatchdogActor,
			Channel: DefaultChannelHazards,
			Text:    fmt.Sprintf("Recovered stranded swarm before cancel (%s): dispatched %d wake(s).", cur.summary, len(mechWakes)),
		})
		m.markDirtyLocked(ls)
		eff := ls.takePostUnlockEffectsLocked()
		ls.mu.Unlock()
		ls.dispatchMu.Unlock()
		m.runPostUnlockEffects(eff)
		m.scheduleActiveConvsSync()
		if m.waker != nil {
			for _, wk := range m.filterEligibleWakeRequests(ls, mechWakes) {
				m.waker.ScheduleEvent(wk)
			}
		}
		m.stranded.mu.Lock()
		delete(m.stranded.entries, cur.swarmID)
		m.stranded.mu.Unlock()
		return
	}
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	ls.dispatchMu.Unlock()
	m.runPostUnlockEffects(eff)

	elapsed := now.Sub(item.firstSeen).Round(time.Second)
	reason := fmt.Sprintf("%s: 0 running members for %s after %d reminder(s); %s", pruneReasonStalledPrefix, elapsed, item.attempt, cur.summary)
	if !cur.coordAlive {
		reason = fmt.Sprintf("%s: coordinator unavailable with 0 running members for %s; %s", pruneReasonStalledPrefix, elapsed, cur.summary)
	}
	cancelCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var err error
	if cur.isChild {
		if hasChildNow, _ := m.swarmSiblingContext(cur.swarmID); hasChildNow {
			return
		}
		_, err = m.pruneChildSwarmInternal(cancelCtx, ls, reason, pruneDispositionStalled, true)
	} else {
		hasChildNow, otherWorkingNow := m.swarmSiblingContext(cur.swarmID)
		if hasChildNow {
			return
		}
		// force=false so KillMembersBatch preserves any dirty/unmerged worktree edits,
		// and cascade=false so a child spawned concurrently cannot be pruned before
		// guardLocked checks the exact stall signature under ls.mu (we already verified
		// hasChildNow == false above).
		guard := func(locked *liveSwarm) bool {
			latest, still := m.inspectStrandedSwarmLocked(locked, hasChildNow, otherWorkingNow)
			return still && latest.sig == cur.sig
		}
		_, err = m.finishSwarmInternal(cancelCtx, cur.swarmID, cur.coordConvID, SwarmStatusCancelled, true, false, false, true, reason, pruneDispositionStalled, strandedWatchdogActor, guard)
	}
	if err != nil {
		log.Printf("[swarm] stranded auto-cancel %s note (worktrees preserved on force=false): %v", cur.swarmID, err)
	}
	if !ls.active.Load() {
		m.stranded.mu.Lock()
		delete(m.stranded.entries, cur.swarmID)
		m.stranded.mu.Unlock()
	}
}

func (m *Manager) buildRecoveredPendingWakeLocked(ls *liveSwarm, mem *MemberRecord) wakeRequest {
	sid := ls.aggregate.SwarmID()
	seq := mem.PendingWakeSeq
	reason := fmt.Sprintf("pending wake #%d missed delivery", seq)
	var prompt string
	for _, tn := range ls.aggregate.TaskOrder() {
		t := ls.aggregate.Task(tn)
		if t == nil || t.Assignee != mem.Name || t.Status != TaskStatusActive {
			continue
		}
		reason = fmt.Sprintf("pending lease wake #%d for task %q (gen %d)", seq, t.Name, t.Generation)
		prompt = fmt.Sprintf("- Task %q (gen=%d, witness=@%s) is leased to you. Purpose: %s | Criteria: %s -> resume work and submit via `nex_work_report(swarm_id=%q, task_name=%q, content=\"...\", summary=\"...\", park=true)`.",
			t.Name, t.Generation, strings.Join(t.RequiredWitnesses, ",@"),
			truncateWakeTaskText(t.Purpose, maxWakeTaskTextLen),
			formatWakeAcceptanceCriteria(ls, t.Name, t.AcceptanceCriteria, maxWakeTaskTextLen),
			sid, t.Name)
		if len(t.OwnedPaths) > 0 {
			prompt += fmt.Sprintf(" | Owned paths: %s", strings.Join(t.OwnedPaths, ", "))
		}
		break
	}
	if prompt == "" {
		prompt = fmt.Sprintf("- Pending swarm notification #%d was deferred while busy. Call `nex_board_read(swarm_id=%q, unread_only=true)` and continue your assigned work.", seq, sid)
	}
	return wakeRequest{
		swarmID:      sid,
		memberName:   mem.Name,
		convID:       mem.ConversationID,
		modelEnum:    mem.ModelEnum,
		seq:          seq,
		deliveryKey:  fmt.Sprintf("recover-wake-%d", seq),
		reason:       reason,
		actionPrompt: prompt,
		urgent:       true,
		commitment:   true,
		freshStatus:  true,
	}
}

func (m *Manager) collectMissedWorkerWakesLocked(ls *liveSwarm) []wakeRequest {
	if m == nil || m.waker == nil || ls == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		return nil
	}
	sid := ls.aggregate.SwarmID()
	var wakes []wakeRequest
	for _, mem := range ls.aggregate.Members() {
		if mem == nil || mem.Name == RoleCoordinator || mem.State == MemberStateKilled || isRemoteSwarmMember(mem) || mem.ConversationID == "" {
			continue
		}
		if memberHasPendingWake(mem) && !m.waker.Pending(sid, mem.Name) && ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier).Allowed {
			wakes = append(wakes, m.buildRecoveredPendingWakeLocked(ls, mem))
		}
	}
	return wakes
}

// FlushPendingMemberWake flushes a deferred wake timer (or re-schedules an
// exhausted/dropped PendingWakeSeq commitment) when a local member transitions
// to idle (e.g. on a Stop hook without explicit nex_wait).
func (m *Manager) FlushPendingMemberWake(convID string) bool {
	convID = strings.TrimSpace(convID)
	if m == nil || m.closing.Load() || m.waker == nil || convID == "" {
		return false
	}
	sid, ok := m.SwarmIDForConversation(convID)
	if !ok || sid == "" {
		return false
	}
	ls, err := m.getLiveShallow(sid)
	if err != nil || ls == nil || !ls.active.Load() {
		return false
	}
	var wk *wakeRequest
	m.refreshChildEligibilitySnapshot(ls)
	ls.mu.RLock()
	if ls.active.Load() && ls.aggregate.Hydrated() && ls.aggregate.Status() == SwarmStatusActive && !ls.aggregate.Paused() {
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.ConversationID == convID && mem.State != MemberStateKilled && !isRemoteSwarmMember(mem) && memberHasPendingWake(mem) &&
				ls.memberCursorGuardLocked(mem, "", mem.Role == RoleVerifier).Allowed {
				req := m.buildRecoveredPendingWakeLocked(ls, mem)
				wk = &req
				break
			}
		}
	}
	ls.mu.RUnlock()
	if wk == nil {
		return false
	}
	freshModel, ok := m.verifyWakeTargetEligibility(wk.swarmID, wk.memberName, wk.convID, "", nil, nil)
	if !ok {
		return false
	}
	wk.modelEnum = freshModel
	if m.waker.FlushDeferredForMember(wk.swarmID, wk.memberName) {
		return true
	}
	m.waker.ScheduleEvent(*wk)
	return true
}

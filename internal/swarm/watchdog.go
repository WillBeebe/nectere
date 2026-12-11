package swarm

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

const (
	// defaultWatchdogSupervisorModel uses dynamic Flash Lite (with quota spillover to flash-next)
	// for fast, ultra-low-cost ask_question interception.
	defaultWatchdogSupervisorModel      = "flash-lite"
	defaultWitnessStallTimeout          = 45 * time.Second
	defaultWitnessEscalateTimeout       = 90 * time.Second
	defaultRemoteWitnessEscalateTimeout = 10 * time.Minute // remote Comlink verifiers lack local LS trajectories and may queue behind 20+ concurrent reviews; never kill healthy online hub verifiers at 135s
	defaultActiveStallTimeout           = 35 * time.Second
	defaultRemoteActiveTimeout          = 40 * time.Minute // > inbound_runner.go's 35m defaultInboundTaskTimeout so healthy offloaded builds never cancel early
	defaultRemoteDialingGracePeriod     = 45 * time.Second // tolerate transient E2EE Comlink circuit redials without falsely cancelling active remote workers
	defaultWatchdogPeriodicTick         = 10 * time.Second
)

func watchdogActiveTaskKey(swarmID, taskName string, gen uint64, assignee string) string {
	return fmt.Sprintf("%s:%s:%d:%s", swarmID, taskName, gen, assignee)
}

// swarmWatchdog continuously watches all active worker conversations across
// live Nexum Swarms, autonomously resolving permission prompts (default yolo),
// routing ask_question prompts to a fast Flash Lite supervisor session (with quota cascade),
// reconciling missed wakes on IDLE members, recovering IDLE active-lease workers
// (with horizontal quota spillover or vertical escalation up the cost ladder), and enforcing a 90s
// witness liveness fallback for reported tasks.
type swarmWatchdog struct {
	mgr                          *Manager
	ls                           lsclient.API
	pollInterval                 time.Duration
	witnessStallTimeout          time.Duration
	witnessEscalateTimeout       time.Duration
	remoteWitnessEscalateTimeout time.Duration
	activeStallTimeout           time.Duration
	remoteActiveTimeout          time.Duration
	periodicInterval             time.Duration

	mu                sync.Mutex
	handledSteps      map[string]bool
	lastStepCount     map[string]uint32 // key: swarmID + ":" + convID
	witnessRewoken    map[string]time.Time
	witnessEscalated  map[string]bool
	activeRecovered   map[string]time.Time
	activeEscalated   map[string]bool
	peerDialingSince  map[string]time.Time
	reconcileCooldown map[string]time.Time
	lastPeriodicAt    time.Time
	coordConvs        map[string]string      // swarmID -> dag-coordinator conversation ID
	swarmLocks        map[string]*sync.Mutex // swarmID -> serializes supervisor turns per swarm
	coordModel        string
	coordModelLabel   string
	coordMu           sync.Mutex
	sem               chan struct{}
	periodicInFlight  atomic.Bool
	periodicHook      func(context.Context, time.Time)
	wg                sync.WaitGroup
	stopCtx           context.Context
	stopCancel        context.CancelFunc
	stopCh            chan struct{}
	doneCh            chan struct{}
	started           bool
}

func newSwarmWatchdog(mgr *Manager, ls lsclient.API, pollInterval time.Duration) *swarmWatchdog {
	if pollInterval <= 0 {
		pollInterval = 800 * time.Millisecond
	}
	if mgr != nil && mgr.waker != nil {
		mgr.waker.SetCancelRemoteCallback(mgr.cancelRemoteTask)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &swarmWatchdog{
		mgr:                          mgr,
		ls:                           ls,
		pollInterval:                 pollInterval,
		witnessStallTimeout:          defaultWitnessStallTimeout,
		witnessEscalateTimeout:       defaultWitnessEscalateTimeout,
		remoteWitnessEscalateTimeout: defaultRemoteWitnessEscalateTimeout,
		activeStallTimeout:           defaultActiveStallTimeout,
		remoteActiveTimeout:          defaultRemoteActiveTimeout,
		periodicInterval:             defaultWatchdogPeriodicTick,
		handledSteps:                 make(map[string]bool),
		lastStepCount:                make(map[string]uint32),
		witnessRewoken:               make(map[string]time.Time),
		witnessEscalated:             make(map[string]bool),
		activeRecovered:              make(map[string]time.Time),
		activeEscalated:              make(map[string]bool),
		peerDialingSince:             make(map[string]time.Time),
		reconcileCooldown:            make(map[string]time.Time),
		coordConvs:                   make(map[string]string),
		swarmLocks:                   make(map[string]*sync.Mutex),
		sem:                          make(chan struct{}, 64),
		stopCtx:                      ctx,
		stopCancel:                   cancel,
		stopCh:                       make(chan struct{}),
		doneCh:                       make(chan struct{}),
	}
}

func (w *swarmWatchdog) SetWitnessStallTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.witnessStallTimeout = d
	w.witnessEscalateTimeout = d
	w.mu.Unlock()
}

func (w *swarmWatchdog) SetWitnessEscalateTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.witnessEscalateTimeout = d
	w.mu.Unlock()
}

func (w *swarmWatchdog) SetActiveStallTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.activeStallTimeout = d
	w.mu.Unlock()
}

func (w *swarmWatchdog) SetRemoteActiveTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.remoteActiveTimeout = d
	w.mu.Unlock()
}

func (w *swarmWatchdog) Start() {
	if w == nil || w.ls == nil {
		return
	}
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return
	}
	w.started = true
	w.mu.Unlock()

	go func() {
		defer close(w.doneCh)
		idleInterval := w.pollInterval
		maxIdleInterval := w.pollInterval * 4
		if maxIdleInterval > 5*time.Second {
			maxIdleInterval = 5 * time.Second
		}
		if w.periodicInterval > 0 && w.periodicInterval < maxIdleInterval {
			maxIdleInterval = w.periodicInterval
		}
		if maxIdleInterval < w.pollInterval {
			maxIdleInterval = w.pollInterval
		}
		timer := time.NewTimer(idleInterval)
		defer timer.Stop()
		for {
			select {
			case <-w.stopCh:
				return
			case <-timer.C:
				activeWork := w.tick()
				if activeWork || w.mgr.hasAnyActiveSwarmForWatchdog() {
					idleInterval = w.pollInterval
				} else {
					idleInterval *= 2
					if idleInterval > maxIdleInterval {
						idleInterval = maxIdleInterval
					}
				}
				timer.Reset(idleInterval)
			}
		}
	}()
}

func (w *swarmWatchdog) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return
	}
	w.started = false
	if w.stopCancel != nil {
		w.stopCancel()
	}
	close(w.stopCh)
	w.mu.Unlock()
	<-w.doneCh
	w.wg.Wait()
}

type watchedMember struct {
	swarmID             string
	swarmGoal           string
	memberName          string
	convID              string
	permissionPolicy    string
	workspaceURIs       []string
	stepAnnealCandidate bool
	annealStepThreshold uint32
}

type pendingWakeMember struct {
	swarmID        string
	memberName     string
	convID         string
	modelEnum      string
	pendingWakeSeq uint64
	lastReadSeq    uint64
}

type stalledWitnessInfo struct {
	name      string
	convID    string
	modelEnum string
	killed    bool
}

type stalledReviewTask struct {
	swarmID             string
	taskName            string
	generation          uint64
	assignee            string
	digest              string
	summary             string
	criteria            string
	boardSeq            uint64
	reportedAt          time.Time
	coordConvID         string
	coordModel          string
	unreviewedWitnesses []stalledWitnessInfo
}

type stalledActiveTask struct {
	swarmID            string
	taskName           string
	generation         uint64
	assignee           string
	assigneeConvID     string
	assigneeModel      string
	assigneeLabel      string
	assigneeKilled     bool
	purpose            string
	criteria           string
	boardSeq           uint64
	coordConvID        string
	coordModel         string
	emptyChildSwarmIDs []string
}

func closedPermissionPolicy(policy string) string {
	switch policy {
	case schema.PermissionPolicyYOLO:
		return schema.PermissionPolicyYOLO
	case schema.PermissionPolicyBoundedResearch:
		return schema.PermissionPolicyBoundedResearch
	case schema.PermissionPolicyStrict:
		return schema.PermissionPolicyStrict
	default:
		return "other"
	}
}

func (w *swarmWatchdog) tick() bool {
	tickStart := time.Now()
	defer func() {
		telemetry.Default().Watchdog.ObserveTick(time.Since(tickStart))
	}()

	w.mu.Lock()
	stallTimeout := w.witnessStallTimeout
	escalateTimeout := w.witnessEscalateTimeout
	if escalateTimeout <= 0 {
		escalateTimeout = stallTimeout
	}
	remoteWitnessEscalateTimeout := w.remoteWitnessEscalateTimeout
	if remoteWitnessEscalateTimeout <= 0 {
		remoteWitnessEscalateTimeout = defaultRemoteWitnessEscalateTimeout
	}
	activeTimeout := w.activeStallTimeout
	remoteActiveTimeout := w.remoteActiveTimeout
	if remoteActiveTimeout <= 0 {
		remoteActiveTimeout = defaultRemoteActiveTimeout
	}
	periodicInterval := w.periodicInterval
	if periodicInterval <= 0 {
		periodicInterval = defaultWatchdogPeriodicTick
	}
	lastPeriodic := w.lastPeriodicAt
	hasHook := w.periodicHook != nil
	w.mu.Unlock()

	now := w.mgr.nowForLineage()
	runPeriodic := lastPeriodic.IsZero() || now.Sub(lastPeriodic) >= periodicInterval

	targets, pendingWakes, stalledReviews, stalledActive, allActiveLeaseKeys := w.mgr.collectWatchdogSnapshot(stallTimeout, activeTimeout)
	if len(targets) == 0 && len(pendingWakes) == 0 && len(stalledReviews) == 0 && len(stalledActive) == 0 {
		cooldown := 2500 * time.Millisecond
		if w.pollInterval*3 < cooldown {
			cooldown = w.pollInterval * 3
			if cooldown < 40*time.Millisecond {
				cooldown = 40 * time.Millisecond
			}
		}
		w.mu.Lock()
		clear(w.handledSteps)
		clear(w.lastStepCount)
		clear(w.witnessRewoken)
		clear(w.witnessEscalated)
		clear(w.activeRecovered)
		clear(w.activeEscalated)
		for ckey, ts := range w.reconcileCooldown {
			if now.Sub(ts) >= cooldown {
				delete(w.reconcileCooldown, ckey)
			}
		}
		if runPeriodic && (hasHook || w.mgr.hasAnyActiveSwarmForWatchdog()) {
			w.lastPeriodicAt = now
		} else {
			runPeriodic = false
		}
		w.mu.Unlock()

		// Adaptive idle polling: skip GetAllCascadeTrajectories and ChildSwarmTTLs
		// when 0 active/pending targets and no active child swarms exist.
		if w.mgr.hasActiveChildSwarmsForWatchdog() {
			pCtx, pCancel := context.WithTimeout(w.stopCtx, 15*time.Second)
			w.enforceChildSwarmTTLs(pCtx, now)
			pCancel()
		}
		if runPeriodic {
			w.triggerPeriodicAsync(now)
		}
		return false
	}
	if runPeriodic {
		w.mu.Lock()
		w.lastPeriodicAt = now
		w.mu.Unlock()
	}
	ctx, cancel := context.WithTimeout(w.stopCtx, 20*time.Second)
	defer cancel()

	summaries, err := w.ls.GetAllCascadeTrajectories(ctx)
	if err != nil {
		telemetry.Default().Emit(telemetry.Event{
			Component:  "watchdog",
			Action:     "poll_trajectories",
			Outcome:    telemetry.ClassifyMCPError(err),
			DurationMs: time.Since(tickStart).Milliseconds(),
		})
		// Even on transient LS error, enforce child TTLs & non-overlapping periodic maintenance.
		w.enforceChildSwarmTTLs(ctx, now)
		if runPeriodic {
			w.triggerPeriodicAsync(now)
		}
		return true
	}

	// 1. Permission & ask_question supervision for spawned workers/verifiers,
	//    keyed by swarmID+":"+convID so multi-swarm conversations never clobber sibling state,
	//    plus LS StepCount progress tracking bumping atomic subtree activity.
	byConv := make(map[string][]watchedMember, len(targets))
	activeWatchedConvs := make(map[string]bool, len(targets))
	activeSwarmConvKeys := make(map[string]bool, len(targets))
	for _, t := range targets {
		scKey := t.swarmID + ":" + t.convID
		activeSwarmConvKeys[scKey] = true
		byConv[t.convID] = append(byConv[t.convID], t)
		activeWatchedConvs[t.convID] = true
		if sum, ok := summaries[t.convID]; ok && !sum.Killed {
			w.mu.Lock()
			prev, seen := w.lastStepCount[scKey]
			if !seen {
				w.lastStepCount[scKey] = sum.StepCount
				w.mu.Unlock()
			} else if sum.StepCount > prev {
				w.lastStepCount[scKey] = sum.StepCount
				w.mu.Unlock()
				w.mgr.touchSubtreeActivity(t.swarmID, now)
				w.mgr.touchMemberActivityAtomic(t.swarmID, t.memberName, t.convID, now)
			} else {
				w.mu.Unlock()
			}
			stepThresh := t.annealStepThreshold
			if stepThresh == 0 {
				stepThresh = ReadOnlyAnnealStepThreshold
			}
			if t.stepAnnealCandidate && sum.StepCount >= stepThresh {
				w.mgr.markMemberStepAnnealEligible(t.swarmID, t.memberName, sum.StepCount)
			}
		}
	}

	for cid, sum := range summaries {
		matchedTargets := byConv[cid]
		if len(matchedTargets) == 0 {
			// Also cover subagents spawned by any swarm worker.
			if sum.ParentConversationID != "" {
				matchedTargets = byConv[sum.ParentConversationID]
			}
			if len(matchedTargets) == 0 && sum.RootConversationID != "" {
				matchedTargets = byConv[sum.RootConversationID]
			}
		}
		if len(matchedTargets) > 0 {
			activeWatchedConvs[cid] = true
		}
		if len(matchedTargets) == 0 || len(sum.WaitingSteps) == 0 {
			continue
		}
		// Pick deepest/most-specific target swarm for handling this conversation's LS waiting step.
		target := matchedTargets[len(matchedTargets)-1]

		for _, ws := range sum.WaitingSteps {
			activeWatchedConvs[ws.ConversationID] = true
			stepKey := fmt.Sprintf("%s:%d", ws.ConversationID, ws.StepIndex)
			w.mu.Lock()
			if w.handledSteps[stepKey] {
				w.mu.Unlock()
				continue
			}
			w.handledSteps[stepKey] = true
			w.mu.Unlock()

			switch ws.Kind {
			case "permission":
				if target.permissionPolicy == schema.PermissionPolicyStrict {
					dec := coordinator.EvaluatePermission(target.permissionPolicy, ws)
					if dec.Allow {
						// Reconciled strict read-only permission: auto-approve without halting Zero-HITL runs.
						w.dispatchAsync(stepKey, target, ws, false)
						continue
					}
					// Non-read-only strict permission: surface for manual approval in the AuxPane Attention queue.
					rawSpec, _ := json.Marshal(ws.PermissionSpec)
					w.mgr.recordAttention(target.swarmID, AttentionEvent{
						ID:             stepKey,
						MemberName:     target.memberName,
						ConversationID: ws.ConversationID,
						TrajectoryID:   ws.TrajectoryID,
						StepIndex:      ws.StepIndex,
						Kind:           "pending_permission",
						Summary:        fmt.Sprintf("@%s waiting for manual permission approval (step #%d)", target.memberName, ws.StepIndex),
						Detail:         string(rawSpec),
						Pending:        true,
					})
					telemetry.Default().Emit(telemetry.Event{
						Component: "watchdog",
						Action:    "permission_resolved",
						Outcome:   "strict_pending",
						Extra:     map[string]string{"policy": schema.PermissionPolicyStrict, "decision": "pending_manual"},
					})
					continue
				}
				w.dispatchAsync(stepKey, target, ws, false)

			case "ask_question":
				if target.permissionPolicy == schema.PermissionPolicyStrict {
					qJSON, _ := json.Marshal(ws.Questions)
					qNoun := "questions"
					if len(ws.Questions) == 1 {
						qNoun = "question"
					}
					w.mgr.recordAttention(target.swarmID, AttentionEvent{
						ID:             stepKey,
						MemberName:     target.memberName,
						ConversationID: ws.ConversationID,
						TrajectoryID:   ws.TrajectoryID,
						StepIndex:      ws.StepIndex,
						Kind:           "pending_question",
						Summary:        fmt.Sprintf("@%s asked %d %s (step #%d)", target.memberName, len(ws.Questions), qNoun, ws.StepIndex),
						Detail:         string(qJSON),
						Questions:      ws.Questions,
						Pending:        true,
					})
					telemetry.Default().Emit(telemetry.Event{
						Component: "watchdog",
						Action:    "question_answered",
						Outcome:   "strict_pending",
						Extra:     map[string]string{"policy": schema.PermissionPolicyStrict},
					})
					continue
				}
				w.dispatchAsync(stepKey, target, ws, true)
			}
		}
	}

	// 2. Missed-wake / IDLE reconciliation: if a member has PendingWakeSeq > LastReadSeq
	//    and LS reports IDLE, re-dispatch its wake cleanly.
	cooldown := 2500 * time.Millisecond
	if w.pollInterval*3 < cooldown {
		cooldown = w.pollInterval * 3
		if cooldown < 40*time.Millisecond {
			cooldown = 40 * time.Millisecond
		}
	}
	activeReconcileKeys := make(map[string]bool, len(pendingWakes))
	for _, pw := range pendingWakes {
		ckey := fmt.Sprintf("%s:%s:%d", pw.swarmID, pw.memberName, pw.pendingWakeSeq)
		activeReconcileKeys[ckey] = true
		sum, ok := summaries[pw.convID]
		if !isTrajectoryIdleOrUnstarted(sum, ok) {
			continue
		}
		w.mu.Lock()
		last, seen := w.reconcileCooldown[ckey]
		if seen && now.Sub(last) < cooldown {
			w.mu.Unlock()
			continue
		}
		w.reconcileCooldown[ckey] = now
		w.mu.Unlock()

		w.mgr.reconcilePendingWake(pw)
		telemetry.Default().Emit(telemetry.Event{
			Component: "watchdog",
			Action:    "missed_wake_reconciled",
			Outcome:   "ok",
		})
	}

	// 3. Witness liveness fallback for reported tasks: if a required witness is
	//    killed/unavailable or stays IDLE past stallTimeout, re-wake idle witness once
	//    and escalate to @coordinator if killed or still unresponsive.
	//    Compute peerOnlineByID once for both remote witnesses and remote active workers.
	peerOnlineByID := w.snapshotComlinkPeerOnlineMap(stalledActive, stalledReviews, now)
	activeStallKeys := make(map[string]bool)
	for _, sr := range stalledReviews {
		for _, uw := range sr.unreviewedWitnesses {
			key := fmt.Sprintf("%s:%s:%d:%s", sr.swarmID, sr.taskName, sr.generation, uw.name)
			activeStallKeys[key] = true
			sum, hasSum := summaries[uw.convID]
			isComlink := isComlinkConvID(uw.convID)
			dead := uw.killed || (hasSum && sum.Killed)
			if dead {
				w.mu.Lock()
				already := w.witnessEscalated[key]
				if !already {
					w.witnessEscalated[key] = true
				}
				w.mu.Unlock()
				if !already {
					convID, peer, _, _, deadComlink := w.lookupStalledComlinkTarget(sr.swarmID, uw.name, sr.taskName, uw.convID, now)
					if deadComlink {
						w.cancelRemoteTaskAsync(RemoteTaskCancelRequest{
							SwarmID:    sr.swarmID,
							Peer:       peer,
							MemberName: uw.name,
							TaskName:   sr.taskName,
							Generation: sr.generation,
							ConvID:     convID,
							Reason:     "watchdog_witness_unavailable",
						})
					}
					w.mgr.escalateStalledWitness(sr, uw.name, "required witness is killed or unavailable")
					telemetry.Default().Watchdog.ObserveWitnessEscalation()
					telemetry.Default().Emit(telemetry.Event{
						Component: "watchdog",
						Action:    "witness_escalation",
						Outcome:   "killed",
					})
				}
				continue
			}

			isIdle := isTrajectoryIdleOrUnstarted(sum, hasSum)
			if !isIdle {
				continue
			}

			effectiveEscalateTimeout := escalateTimeout
			var witnessPeer string
			if isComlink {
				_, witnessPeer, _, _, _ = w.lookupStalledComlinkTarget(sr.swarmID, uw.name, sr.taskName, uw.convID, now)
				if escalateTimeout >= defaultWitnessEscalateTimeout && remoteWitnessEscalateTimeout > effectiveEscalateTimeout {
					peerOnline, peerKnown := peerOnlineByID[witnessPeer]
					if witnessPeer == "" || !peerKnown || peerOnline {
						effectiveEscalateTimeout = remoteWitnessEscalateTimeout
					}
				}
			}

			w.mu.Lock()
			rewokeAt, alreadyRewoken := w.witnessRewoken[key]
			alreadyEscalated := w.witnessEscalated[key]
			if !alreadyRewoken {
				w.witnessRewoken[key] = now
				w.mu.Unlock()
				w.mgr.rewakeStalledWitness(sr, uw)
				telemetry.Default().Watchdog.ObserveWitnessRewoke()
				telemetry.Default().Emit(telemetry.Event{
					Component: "watchdog",
					Action:    "witness_rewoke",
					Outcome:   "ok",
				})
				continue
			}
			if !alreadyEscalated && now.Sub(rewokeAt) >= effectiveEscalateTimeout {
				w.witnessEscalated[key] = true
				w.mu.Unlock()
				if isComlink {
					w.cancelRemoteTaskAsync(RemoteTaskCancelRequest{
						SwarmID:    sr.swarmID,
						Peer:       witnessPeer,
						MemberName: uw.name,
						TaskName:   sr.taskName,
						Generation: sr.generation,
						ConvID:     uw.convID,
						Reason:     "watchdog_witness_stall_timeout",
					})
				}
				cause := "required witness remained IDLE after liveness re-wake"
				if isComlink {
					cause = "remote comlink witness remained unresponsive after liveness grace"
				}
				w.mgr.escalateStalledWitness(sr, uw.name, cause)
				telemetry.Default().Watchdog.ObserveWitnessEscalation()
				telemetry.Default().Emit(telemetry.Event{
					Component: "watchdog",
					Action:    "witness_escalation",
					Outcome:   "stalled",
				})
				continue
			}
			w.mu.Unlock()
		}
	}

	// 3b. Active-lease IDLE recovery: if a worker holding an active task finishes its turn
	//     without calling nex_work_report (e.g. cheap-model schema error or accidental park)
	//     and stays IDLE past activeTimeout, automatically escalate one rung up the cost ladder
	//     (when auto_escalate=true) and re-wake it; escalate to @coordinator if still IDLE.
	//     For remote comlink:* workers (no local LS summary, forbidden from calling nex_*
	//     mid-run), NEVER cancel healthy running builds/tests at activeTimeout (35s): only
	//     cancel and escalate when the assignee is dead/killed, its Comlink peer is confirmed
	//     offline past activeTimeout, or elapsed runtime exceeds remoteActiveTimeout (25m).
	activeLeaseKeys := make(map[string]bool, len(allActiveLeaseKeys)+len(stalledActive))
	for k := range allActiveLeaseKeys {
		activeLeaseKeys[k] = true
	}
	for _, sa := range stalledActive {
		key := watchdogActiveTaskKey(sa.swarmID, sa.taskName, sa.generation, sa.assignee)
		activeLeaseKeys[key] = true
		sum, hasSum := summaries[sa.assigneeConvID]
		isComlink := isComlinkConvID(sa.assigneeConvID)
		dead := sa.assigneeKilled || (hasSum && sum.Killed)
		if dead {
			w.mu.Lock()
			already := w.activeEscalated[key]
			if !already {
				w.activeEscalated[key] = true
			}
			w.mu.Unlock()
			if !already {
				convID, peer, _, _, deadComlink := w.lookupStalledComlinkTarget(sa.swarmID, sa.assignee, sa.taskName, sa.assigneeConvID, now)
				if deadComlink {
					w.cancelRemoteTaskAsync(RemoteTaskCancelRequest{
						SwarmID:    sa.swarmID,
						Peer:       peer,
						MemberName: sa.assignee,
						TaskName:   sa.taskName,
						Generation: sa.generation,
						ConvID:     convID,
						Reason:     "watchdog_active_assignee_unavailable",
					})
				}
				w.mgr.escalateStalledActiveTask(sa, "assigned worker is killed or unavailable")
				telemetry.Default().Watchdog.ObserveActiveEscalation()
				telemetry.Default().Emit(telemetry.Event{
					Component: "watchdog",
					Action:    "active_escalation",
					Outcome:   "killed",
				})
			}
			continue
		}
		if isComlink {
			convID, peer, elapsed, hasElapsed, _ := w.lookupStalledComlinkTarget(sa.swarmID, sa.assignee, sa.taskName, sa.assigneeConvID, now)
			peerOnline, peerKnown := peerOnlineByID[peer]
			peerOffline := peer != "" && peerKnown && !peerOnline
			remoteExpired := remoteActiveTimeout > 0 && hasElapsed && elapsed >= remoteActiveTimeout
			if !peerOffline && !remoteExpired {
				// Healthy or still-within-budget remote comlink task: never interrupt at 35s activeStallTimeout.
				continue
			}
			w.mu.Lock()
			alreadyEsc := w.activeEscalated[key]
			if !alreadyEsc {
				w.activeEscalated[key] = true
			}
			w.mu.Unlock()
			if !alreadyEsc {
				cancelReason := "watchdog_remote_lease_expired"
				cause := "remote comlink active lease exceeded max runtime timeout"
				if peerOffline {
					cancelReason = "watchdog_remote_peer_offline"
					cause = "remote comlink peer offline with active lease"
				}
				w.cancelRemoteTaskAsync(RemoteTaskCancelRequest{
					SwarmID:    sa.swarmID,
					Peer:       peer,
					MemberName: sa.assignee,
					TaskName:   sa.taskName,
					Generation: sa.generation,
					ConvID:     convID,
					Reason:     cancelReason,
				})
				w.mgr.escalateStalledActiveTask(sa, cause)
				telemetry.Default().Watchdog.ObserveActiveEscalation()
				telemetry.Default().Emit(telemetry.Event{
					Component: "watchdog",
					Action:    "active_escalation",
					Outcome:   "stalled",
				})
			}
			continue
		}
		stUpper := strings.ToUpper(sum.Status)
		isIdleOrErr := hasSum && !sum.Killed && len(sum.WaitingSteps) == 0 &&
			(strings.Contains(stUpper, "IDLE") || strings.Contains(stUpper, "ERROR") || strings.Contains(stUpper, "FAILED"))
		if !isIdleOrErr {
			continue
		}
		w.mu.Lock()
		recAt, alreadyRec := w.activeRecovered[key]
		alreadyEsc := w.activeEscalated[key]
		if !alreadyRec {
			w.activeRecovered[key] = now
			w.mu.Unlock()
			w.recoverStalledActiveAsync(sa)
			continue
		}
		if !alreadyEsc && now.Sub(recAt) >= activeTimeout {
			w.activeEscalated[key] = true
			w.mu.Unlock()
			cause := "assigned worker remained IDLE with active lease after auto-recovery"
			if strings.Contains(stUpper, "ERROR") || strings.Contains(stUpper, "FAILED") {
				cause = fmt.Sprintf("assigned worker remained %s with active lease after auto-recovery", sum.Status)
			}
			w.mgr.escalateStalledActiveTask(sa, cause)
			telemetry.Default().Watchdog.ObserveActiveEscalation()
			telemetry.Default().Emit(telemetry.Event{
				Component: "watchdog",
				Action:    "active_escalation",
				Outcome:   "stalled",
			})
			continue
		}
		w.mu.Unlock()
	}

	// 4. Prune stale tracking entries for finished/killed conversations, cleared wakes, and resolved tasks.
	w.mu.Lock()
	for scKey := range w.lastStepCount {
		if !activeSwarmConvKeys[scKey] {
			delete(w.lastStepCount, scKey)
		}
	}
	for stepKey := range w.handledSteps {
		cid := stepKey
		if idx := strings.LastIndexByte(stepKey, ':'); idx > 0 {
			cid = stepKey[:idx]
		}
		if !activeWatchedConvs[cid] {
			delete(w.handledSteps, stepKey)
		}
	}
	for ckey, ts := range w.reconcileCooldown {
		if !activeReconcileKeys[ckey] && now.Sub(ts) >= cooldown {
			delete(w.reconcileCooldown, ckey)
		}
	}
	for key := range w.witnessRewoken {
		if !activeStallKeys[key] {
			delete(w.witnessRewoken, key)
		}
	}
	for key := range w.witnessEscalated {
		if !activeStallKeys[key] {
			delete(w.witnessEscalated, key)
		}
	}
	for key := range w.activeRecovered {
		if !activeLeaseKeys[key] {
			delete(w.activeRecovered, key)
		}
	}
	for key := range w.activeEscalated {
		if !activeLeaseKeys[key] {
			delete(w.activeEscalated, key)
		}
	}
	w.mu.Unlock()

	// 5. Enforce child swarm IdleTTL (paused while admission-queued) and hard DeadlineAtUTC;
	//    dispatch 10s periodic TreeBudget polling, B3 cache rebalancing, AIMD re-dispatch, and
	//    workspace-bus reaping asynchronously (non-overlapping) so slow RPCs never stall the 800ms tick.
	w.enforceChildSwarmTTLs(ctx, now)
	if runPeriodic {
		w.triggerPeriodicAsync(now)
	}
	return true
}

func isTrajectoryIdleOrUnstarted(sum lsclient.TrajectorySummary, hasSum bool) bool {
	if !hasSum {
		return true
	}
	if sum.Killed || len(sum.WaitingSteps) > 0 {
		return false
	}
	st := strings.ToUpper(strings.TrimSpace(sum.Status))
	return st == "" || st == "CASCADE_RUN_STATUS_UNSPECIFIED" || strings.Contains(st, "IDLE")
}

func (m *Manager) hasAnyActiveSwarmForWatchdog() bool {
	if m == nil {
		return false
	}
	m.mu.RLock()
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			m.mu.RUnlock()
			return true
		}
	}
	m.mu.RUnlock()
	return false
}

func (m *Manager) hasActiveChildSwarmsForWatchdog() bool {
	if m == nil {
		return false
	}
	var active []*liveSwarm
	m.mu.RLock()
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			active = append(active, ls)
		}
	}
	m.mu.RUnlock()
	for _, ls := range active {
		ls.mu.RLock()
		isChild := ls.depth > 0 && ls.state != nil && ls.state.Status == SwarmStatusActive
		ls.mu.RUnlock()
		if isChild {
			return true
		}
	}
	return false
}

func (w *swarmWatchdog) recoverStalledActiveAsync(sa stalledActiveTask) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case w.sem <- struct{}{}:
			defer func() { <-w.sem }()
		case <-w.stopCtx.Done():
			return
		}
		w.mgr.recoverStalledActiveTask(sa)
		telemetry.Default().Watchdog.ObserveActiveRecovery()
		telemetry.Default().Emit(telemetry.Event{
			Component: "watchdog",
			Action:    "active_recovery",
			Outcome:   "ok",
		})
	}()
}

func (w *swarmWatchdog) snapshotComlinkPeerOnlineMap(stalledActive []stalledActiveTask, stalledReviews []stalledReviewTask, now time.Time) map[string]bool {
	if w == nil || w.mgr == nil || (len(stalledActive) == 0 && len(stalledReviews) == 0) {
		return nil
	}
	hasLiveComlink := false
	for _, sa := range stalledActive {
		if !sa.assigneeKilled && isComlinkConvID(sa.assigneeConvID) {
			hasLiveComlink = true
			break
		}
	}
	if !hasLiveComlink {
		for _, sr := range stalledReviews {
			for _, uw := range sr.unreviewedWitnesses {
				if !uw.killed && isComlinkConvID(uw.convID) {
					hasLiveComlink = true
					break
				}
			}
			if hasLiveComlink {
				break
			}
		}
	}
	if !hasLiveComlink {
		return nil
	}
	pCtx, cancel := context.WithTimeout(w.stopCtx, 2*time.Second)
	defer cancel()
	snap, err := w.mgr.ListFederationPeers(pCtx, FederationPeerQuery{
		IncludeOffline: true,
	})
	if err != nil || len(snap.Peers) == 0 {
		return nil
	}
	out := make(map[string]bool, len(snap.Peers))
	if now.IsZero() {
		now = time.Now().UTC()
	}
	w.mu.Lock()
	if w.peerDialingSince == nil {
		w.peerDialingSince = make(map[string]time.Time)
	}
	for _, p := range snap.Peers {
		peerNum := strings.TrimSpace(p.PeerNumber)
		if peerNum == "" {
			continue
		}
		state := strings.ToLower(strings.TrimSpace(p.State))
		online := p.Online && state != "offline" && state != "disconnected" && state != "closed"
		if online {
			delete(w.peerDialingSince, peerNum)
			out[peerNum] = true
			continue
		}
		// Transient Comlink E2EE redials (dialing/reconnecting/connecting) get a 45s
		// grace window so a brief circuit blip never cancels a healthy remote worker.
		if state == "dialing" || state == "reconnecting" || state == "connecting" {
			firstSeen, ok := w.peerDialingSince[peerNum]
			if !ok {
				w.peerDialingSince[peerNum] = now
				out[peerNum] = true
				continue
			}
			if now.Sub(firstSeen) < defaultRemoteDialingGracePeriod {
				out[peerNum] = true
				continue
			}
		} else {
			delete(w.peerDialingSince, peerNum)
		}
		out[peerNum] = false
	}
	w.mu.Unlock()
	return out
}

func (w *swarmWatchdog) lookupStalledComlinkTarget(swarmID, memberName, taskName, fallbackConvID string, now time.Time) (convID, peer string, elapsed time.Duration, hasElapsed, isComlink bool) {
	convID = strings.TrimSpace(fallbackConvID)
	isComlink = isComlinkConvID(convID)
	if w == nil || w.mgr == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(memberName) == "" {
		return convID, "", 0, false, isComlink
	}
	ls, err := w.mgr.getLiveShallow(swarmID)
	if err != nil || ls == nil {
		return convID, "", 0, false, isComlink
	}
	ls.mu.RLock()
	if ls.state != nil {
		var lastAct time.Time
		if mem := ls.state.Members[memberName]; mem != nil {
			if convID == "" {
				convID = strings.TrimSpace(mem.ConversationID)
			}
			peer = strings.TrimSpace(mem.ComlinkPeer)
			isComlink = isComlinkConvID(convID) || mem.Transport == TransportComlink
			lastAct = mem.LastActiveAt
			if atomAct := w.mgr.getMemberAtomicLastActiveAt(swarmID, memberName, convID); atomAct.After(lastAct) {
				lastAct = atomAct
			}
		}
		if taskName != "" {
			if t := ls.state.Tasks[taskName]; t != nil && t.UpdatedAt.After(lastAct) {
				lastAct = t.UpdatedAt
			}
		}
		if !lastAct.IsZero() && !now.IsZero() {
			elapsed = now.Sub(lastAct)
			hasElapsed = true
		}
	}
	ls.mu.RUnlock()
	return convID, peer, elapsed, hasElapsed, isComlink
}

func (w *swarmWatchdog) cancelRemoteTaskAsync(req RemoteTaskCancelRequest) {
	if w == nil || w.mgr == nil {
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case w.sem <- struct{}{}:
			defer func() { <-w.sem }()
		case <-w.stopCtx.Done():
			return
		}
		cCtx, cancel := context.WithTimeout(w.stopCtx, 5*time.Second)
		_ = w.mgr.cancelRemoteTask(cCtx, req)
		cancel()
	}()
}

func (w *swarmWatchdog) enforceChildSwarmTTLs(ctx context.Context, now time.Time) {
	if w == nil || w.mgr == nil || !w.mgr.hasActiveChildSwarmsForWatchdog() {
		return
	}
	prunedIDs := w.mgr.CheckChildSwarmTTLs(ctx, now)
	if len(prunedIDs) > 0 {
		w.cancelPrunedChildRemoteTasks(prunedIDs)
	}
}

func (w *swarmWatchdog) cancelPrunedChildRemoteTasks(prunedIDs []string) {
	if w == nil || w.mgr == nil {
		return
	}
	var reqs []RemoteTaskCancelRequest
	for _, sid := range prunedIDs {
		ls, err := w.mgr.getLiveShallow(sid)
		if err != nil || ls == nil {
			continue
		}
		ls.mu.RLock()
		if ls.state != nil {
			reason := strings.TrimSpace(ls.state.PruneReason)
			if reason == "" {
				reason = "ttl_expired"
			}
			fullReason := "child_swarm_" + reason
			for _, t := range ls.state.Tasks {
				if t == nil {
					continue
				}
				prunedIncomplete := t.Status == TaskStatusIncomplete && strings.HasPrefix(t.ResolutionReason, "pruned: ")
				activeAtPrune := t.Status == TaskStatusActive || (prunedIncomplete && t.ReportedAt == nil)
				reportedAtPrune := t.Status == TaskStatusReported || t.Status == TaskStatusReviewed || (prunedIncomplete && t.ReportedAt != nil)
				if activeAtPrune {
					if am := ls.state.Members[t.Assignee]; am != nil && isComlinkConvID(am.ConversationID) {
						reqs = append(reqs, RemoteTaskCancelRequest{
							SwarmID:    sid,
							Peer:       strings.TrimSpace(am.ComlinkPeer),
							MemberName: am.Name,
							TaskName:   t.Name,
							Generation: t.Generation,
							ConvID:     am.ConversationID,
							Reason:     fullReason,
						})
					}
				}
				if reportedAtPrune {
					for _, wn := range t.RequiredWitnesses {
						alreadyReviewed := false
						for _, rv := range t.Reviews {
							if rv.Witness == wn {
								alreadyReviewed = true
								break
							}
						}
						if alreadyReviewed {
							continue
						}
						if wm := ls.state.Members[wn]; wm != nil && isComlinkConvID(wm.ConversationID) {
							reqs = append(reqs, RemoteTaskCancelRequest{
								SwarmID:    sid,
								Peer:       strings.TrimSpace(wm.ComlinkPeer),
								MemberName: wm.Name,
								TaskName:   t.Name,
								Generation: t.Generation,
								ConvID:     wm.ConversationID,
								Reason:     fullReason,
							})
						}
					}
				}
			}
		}
		ls.mu.RUnlock()
	}
	for _, req := range reqs {
		w.cancelRemoteTaskAsync(req)
	}
}

func (w *swarmWatchdog) triggerPeriodicAsync(now time.Time) {
	if w == nil || !w.periodicInFlight.CompareAndSwap(false, true) {
		return
	}
	w.mu.Lock()
	hook := w.periodicHook
	w.mu.Unlock()
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		defer w.periodicInFlight.Store(false)
		pCtx, pCancel := context.WithTimeout(w.stopCtx, 25*time.Second)
		defer pCancel()
		if hook != nil {
			hook(pCtx, now)
			return
		}
		w.mgr.pollTreeBudgets(pCtx)
		w.mgr.rebalanceNexumCaches()
		w.mgr.triggerDeferredDispatches(pCtx)
		w.mgr.reapWorkspaceBus(now)
	}()
}

func (w *swarmWatchdog) dispatchAsync(stepKey string, target watchedMember, ws lsclient.WaitingStep, isQuestion bool) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case w.sem <- struct{}{}:
			defer func() { <-w.sem }()
		case <-w.stopCtx.Done():
			w.mu.Lock()
			delete(w.handledSteps, stepKey)
			w.mu.Unlock()
			return
		}

		timeout := 15 * time.Second
		if isQuestion {
			timeout = 90 * time.Second
		}
		stepCtx, cancel := context.WithTimeout(w.stopCtx, timeout)
		defer cancel()

		if !isQuestion {
			start := time.Now()
			policyTok := closedPermissionPolicy(target.permissionPolicy)
			dec := coordinator.EvaluatePermission(target.permissionPolicy, ws)
			err := w.ls.HandlePermission(stepCtx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction)
			if err == nil {
				action := "ALLOWED"
				decision := "allowed"
				if !dec.Allow {
					action = "DENIED"
					decision = "denied"
				}
				telemetry.Default().Emit(telemetry.Event{
					Component:  "watchdog",
					Action:     "permission_resolved",
					Outcome:    "ok",
					DurationMs: time.Since(start).Milliseconds(),
					Extra:      map[string]string{"policy": policyTok, "decision": decision},
				})
				w.mgr.recordWorkerResolution(target.swarmID, target.memberName, true, false, AttentionEvent{
					ID:             stepKey,
					MemberName:     target.memberName,
					ConversationID: ws.ConversationID,
					TrajectoryID:   ws.TrajectoryID,
					StepIndex:      ws.StepIndex,
					Kind:           "permission_resolved",
					Summary:        fmt.Sprintf("%s @%s permission step #%d (%s)", action, target.memberName, ws.StepIndex, target.permissionPolicy),
					Detail:         dec.Reason,
				})
				return
			}
			telemetry.Default().Emit(telemetry.Event{
				Component:  "watchdog",
				Action:     "permission_resolved",
				Outcome:    telemetry.ClassifyMCPError(err),
				DurationMs: time.Since(start).Milliseconds(),
				Extra:      map[string]string{"policy": policyTok},
			})
		} else {
			start := time.Now()
			answers, source := w.answerWorkerQuestionsWithSource(stepCtx, target, ws)
			err := w.ls.HandleAskQuestion(stepCtx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, answers)
			if err == nil {
				telemetry.Default().Emit(telemetry.Event{
					Component:  "watchdog",
					Action:     "question_answered",
					Outcome:    "ok",
					DurationMs: time.Since(start).Milliseconds(),
					Extra:      map[string]string{"source": source},
				})
				ansJSON, _ := json.Marshal(answers)
				w.mgr.recordWorkerResolution(target.swarmID, target.memberName, false, true, AttentionEvent{
					ID:             stepKey,
					MemberName:     target.memberName,
					ConversationID: ws.ConversationID,
					TrajectoryID:   ws.TrajectoryID,
					StepIndex:      ws.StepIndex,
					Kind:           "question_answered",
					Summary:        fmt.Sprintf("Coordinator answered %d question(s) for @%s (step #%d)", len(answers), target.memberName, ws.StepIndex),
					Detail:         string(ansJSON),
				})
				return
			}
			telemetry.Default().Emit(telemetry.Event{
				Component:  "watchdog",
				Action:     "question_answered",
				Outcome:    telemetry.ClassifyMCPError(err),
				DurationMs: time.Since(start).Milliseconds(),
				Extra:      map[string]string{"source": source},
			})
		}

		w.mu.Lock()
		delete(w.handledSteps, stepKey)
		w.mu.Unlock()
	}()
}

func (w *swarmWatchdog) swarmLock(swarmID string) *sync.Mutex {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	lk := w.swarmLocks[swarmID]
	if lk == nil {
		lk = &sync.Mutex{}
		w.swarmLocks[swarmID] = lk
	}
	return lk
}

func (w *swarmWatchdog) ensureSupervisorConv(ctx context.Context, target watchedMember) (string, string, string, bool, error) {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	if cid, ok := w.coordConvs[target.swarmID]; ok && cid != "" {
		return cid, w.coordModel, w.coordModelLabel, false, nil
	}
	resolved, _, _, err := ResolveLiteWithCascade(ctx, w.ls, defaultWatchdogSupervisorModel)
	if err != nil {
		resolved, err = w.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel)
		if err != nil {
			return "", "", "", false, err
		}
	}
	cid, err := w.ls.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      schema.DefaultCoordinatorAgent,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  target.workspaceURIs,
		Tags:           []string{"nectere", "nexum-swarm-supervisor", "swarm:" + target.swarmID},
		Title:          fmt.Sprintf("[Nectere Supervisor] %s", shortStr(target.swarmID, 12)),
	})
	if err != nil {
		if lsclient.IsRateLimitErr(err) && w.mgr != nil {
			w.mgr.recordModel429(resolved.Enum, resolved.Label)
		}
		return "", "", "", false, err
	}
	w.coordConvs[target.swarmID] = cid
	w.coordModel = resolved.Enum
	w.coordModelLabel = resolved.Label
	w.mgr.setSupervisorConv(target.swarmID, cid)
	return cid, resolved.Enum, resolved.Label, true, nil
}

type watchdogAnswerReply struct {
	Answers []struct {
		QuestionIndex     int      `json:"question_index"`
		SelectedOptionIDs []string `json:"selected_option_ids"`
		WriteInResponse   string   `json:"write_in_response"`
	} `json:"answers"`
}

func (w *swarmWatchdog) answerWorkerQuestions(ctx context.Context, target watchedMember, ws lsclient.WaitingStep) []lsclient.AskQuestionEntry {
	answers, _ := w.answerWorkerQuestionsWithSource(ctx, target, ws)
	return answers
}

func (w *swarmWatchdog) answerWorkerQuestionsWithSource(ctx context.Context, target watchedMember, ws lsclient.WaitingStep) ([]lsclient.AskQuestionEntry, string) {
	out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
	copy(out, ws.Questions)
	source := "deterministic_fallback"

	cid, modelEnum, modelLabel, created, err := w.ensureSupervisorConv(ctx, target)
	if err == nil && cid != "" {
		// Refresh modelEnum per turn on an existing supervisor conversation so live
		// Flash Lite quota depletion spills over immediately to flash-next.
		if !created {
			if refreshed, _, _, rErr := ResolveLiteWithCascade(ctx, w.ls, defaultWatchdogSupervisorModel); rErr == nil && refreshed.Enum != "" {
				modelEnum = refreshed.Enum
				modelLabel = refreshed.Label
				w.coordMu.Lock()
				w.coordModel = refreshed.Enum
				w.coordModelLabel = refreshed.Label
				w.coordMu.Unlock()
			}
		}

		qBytes, _ := json.MarshalIndent(ws.Questions, "", "  ")
		prompt := fmt.Sprintf(`ASK_QUESTION_INTERCEPT (NEXUM SWARM)

Swarm ID: %s
Swarm Goal: %s
Worker: @%s

The worker paused on ask_question:
%s

Make the pragmatic, goal-aligned decision autonomously so the swarm keeps moving.
Respond ONLY with valid JSON:
{
  "answers": [
    {
      "question_index": 0,
      "selected_option_ids": ["<option id if picking from options>"],
      "write_in_response": "<concise answer>"
    }
  ]
}`, target.swarmID, target.swarmGoal, target.memberName, string(qBytes))

		slk := w.swarmLock(target.swarmID)
		runTurn := func(planModel string) (string, error) {
			slk.Lock()
			defer slk.Unlock()
			msgID := fmt.Sprintf("nectere-supervise-%s-%s-%d-%s", target.swarmID, ws.ConversationID, ws.StepIndex, sanitizeName(planModel))
			if sErr := w.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID:       cid,
				Prompt:          prompt,
				PlanModel:       planModel,
				ClientMessageID: msgID,
			}); sErr != nil {
				if lsclient.IsRateLimitErr(sErr) && w.mgr != nil {
					w.mgr.recordModel429(planModel, "")
				}
				return "", sErr
			}
			if _, wErr := w.ls.WaitForConversationFullyIdle(ctx, cid, true); wErr != nil {
				return "", wErr
			}
			snap, snapErr := w.ls.GetCascadeTrajectory(ctx, cid)
			if snapErr != nil {
				return "", snapErr
			}
			if snap != nil {
				return snap.LastReply, nil
			}
			return "", nil
		}
		applyAnswers := func(reply string) bool {
			jsonStr := extractJSON(reply)
			if jsonStr == "" {
				return false
			}
			var parsed watchdogAnswerReply
			if json.Unmarshal([]byte(jsonStr), &parsed) != nil || len(parsed.Answers) == 0 {
				return false
			}
			applied := false
			for _, a := range parsed.Answers {
				if a.QuestionIndex >= 0 && a.QuestionIndex < len(out) {
					if len(a.SelectedOptionIDs) > 0 || strings.TrimSpace(a.WriteInResponse) != "" {
						out[a.QuestionIndex].SelectedOptionIDs = a.SelectedOptionIDs
						out[a.QuestionIndex].WriteInResponse = a.WriteInResponse
						applied = true
					}
				}
			}
			return applied
		}

		initialIsLite := InferModelCostRank(modelLabel, modelEnum, "") == 1
		reply, turnErr := runTurn(modelEnum)
		if turnErr != nil {
			if initialIsLite {
				if fb, fbErr := w.ls.ResolveModel(ctx, "flash-next"); fbErr == nil && fb.Enum != "" && fb.Enum != modelEnum {
					if retryReply, retryErr := runTurn(fb.Enum); retryErr == nil && applyAnswers(retryReply) {
						source = "supervisor_spillover"
					}
				}
			}
		} else if applyAnswers(reply) {
			source = "supervisor_primary"
		} else {
			if coordRes, cErr := w.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel); cErr == nil && coordRes.Enum != "" && coordRes.Enum != modelEnum {
				if retryReply, retryErr := runTurn(coordRes.Enum); retryErr == nil && applyAnswers(retryReply) {
					source = "supervisor_coord_retry"
				}
			}
		}
	}

	// Deterministic non-empty fallback so a worker never stalls.
	for i := range out {
		if len(out[i].SelectedOptionIDs) == 0 && strings.TrimSpace(out[i].WriteInResponse) == "" {
			source = "deterministic_fallback"
			if len(out[i].Options) > 0 {
				out[i].SelectedOptionIDs = []string{out[i].Options[0].ID}
			} else {
				out[i].WriteInResponse = "Proceed autonomously with the recommended approach aligned to the swarm goal."
			}
		}
	}
	return out, source
}

var jsonFenceRe = regexp.MustCompile("(?s)```(?:json)?\\s*(\\{.*?\\})\\s*```")

func extractJSON(s string) string {
	if m := jsonFenceRe.FindStringSubmatch(s); len(m) >= 2 {
		return strings.TrimSpace(m[1])
	}
	start := strings.Index(s, "{")
	end := strings.LastIndex(s, "}")
	if start >= 0 && end > start {
		return strings.TrimSpace(s[start : end+1])
	}
	return ""
}

package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/runtime/host"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

const (
	// defaultWatchdogSupervisorModel uses dynamic Flash Lite (with quota spillover to flash-next)
	// for fast, ultra-low-cost ask_question interception.
	defaultWatchdogSupervisorModel        = "flash-lite"
	defaultWitnessStallTimeout            = 45 * time.Second
	defaultWitnessEscalateTimeout         = 90 * time.Second
	defaultRemoteWitnessEscalateTimeout   = 10 * time.Minute // remote Comlink verifiers lack local LS trajectories and may queue behind 20+ concurrent reviews; never kill healthy online hub verifiers at 135s
	defaultActiveStallTimeout             = 35 * time.Second
	defaultWaitingActiveLeaseStallTimeout = 2 * time.Minute
	defaultRemoteActiveTimeout            = 40 * time.Minute // > inbound_runner.go's 35m defaultInboundTaskTimeout so healthy offloaded builds never cancel early
	defaultRemoteDialingGracePeriod       = 47 * time.Second // tolerate transient E2EE Comlink circuit redials without falsely cancelling active remote workers
	defaultWatchdogPeriodicTick           = 10 * time.Second
	defaultReadyStarvationTimeout         = 90 * time.Second
	defaultReadyStarvationCooldown        = 5 * time.Minute
	defaultGhostWorkingTimeout            = 120 * time.Second
	defaultSwarmQuiescenceTimeout         = 2 * time.Minute
	maxRetainedMapClearLen                = 256
)

func clearOrShrinkMap[K comparable, V any](m map[K]V) map[K]V {
	if len(m) > maxRetainedMapClearLen {
		return make(map[K]V)
	}
	clear(m)
	return m
}

func watchdogActiveTaskKey(swarmID, taskName string, gen uint64, assignee string) string {
	return fmt.Sprintf("%s:%s:%d:%s", swarmID, taskName, gen, assignee)
}

// Watchdog continuously watches all active worker conversations across
// live Nexum Swarms, autonomously resolving permission prompts (default yolo),
// routing ask_question prompts to a fast Flash Lite supervisor session (with quota cascade),
// reconciling missed wakes on IDLE members, recovering IDLE active-lease workers
// (with horizontal quota spillover or vertical escalation up the cost ladder), and enforcing a 90s
// witness liveness fallback for reported tasks.
type Watchdog struct {
	source                         WatchSource
	commands                       WatchCommands
	resolveSupervisor              func(context.Context) (lsclient.ResolvedModel, error)
	isLite                         func(string, string) bool
	annealThreshold                uint32
	activeSwarm                    atomic.Bool
	ls                             host.Supervision
	pollInterval                   time.Duration
	witnessStallTimeout            time.Duration
	witnessEscalateTimeout         time.Duration
	remoteWitnessEscalateTimeout   time.Duration
	activeStallTimeout             time.Duration
	waitingActiveLeaseStallTimeout time.Duration
	remoteActiveTimeout            time.Duration
	readyStarvationTimeout         time.Duration
	ghostWorkingTimeout            time.Duration
	swarmQuiescenceTimeout         time.Duration
	periodicInterval               time.Duration

	tickMu                sync.Mutex
	closed                bool
	mu                    sync.Mutex
	handledSteps          map[string][32]byte
	lastStepCount         map[string]uint32 // key: swarmID + ":" + convID
	witnessRewoken        map[string]time.Time
	witnessEscalated      map[string]bool
	activeRecovered       map[string]time.Time
	activeEscalated       map[string]bool
	readyStarvedSince     map[string]time.Time
	readyStarvedEscalated map[string]time.Time
	ghostRecoveredAt      map[string]time.Time
	quiescentEscalated    map[string]time.Time
	peerDialingSince      map[string]time.Time
	reconcileCooldown     map[string]time.Time
	lastPeriodicAt        time.Time
	coordConvs            map[string]string // swarmID -> dag-coordinator conversation ID
	creationLocks         map[string]*sync.Mutex
	swarmLocks            map[string]*sync.Mutex // swarmID -> serializes supervisor turns per swarm
	coordModel            string
	coordModelLabel       string
	coordMu               sync.Mutex
	sem                   chan struct{}
	periodicInFlight      atomic.Bool
	lastTrajErrLogNano    atomic.Int64
	periodicHook          func(context.Context, time.Time)
	wg                    sync.WaitGroup
	stopCtx               context.Context
	stopCancel            context.CancelFunc
	stopCh                chan struct{}
	doneCh                chan struct{}
	started               bool
}

func NewWatchdog(source WatchSource, commands WatchCommands, ls host.Supervision, pollInterval time.Duration, resolveSupervisor func(context.Context) (lsclient.ResolvedModel, error), isLite func(string, string) bool, annealThreshold uint32) *Watchdog {
	if pollInterval <= 0 {
		pollInterval = 800 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Watchdog{
		source: source, commands: commands, resolveSupervisor: resolveSupervisor, isLite: isLite, annealThreshold: annealThreshold,
		ls:                           ls,
		pollInterval:                 pollInterval,
		witnessStallTimeout:          defaultWitnessStallTimeout,
		witnessEscalateTimeout:       defaultWitnessEscalateTimeout,
		remoteWitnessEscalateTimeout: defaultRemoteWitnessEscalateTimeout,
		activeStallTimeout:           defaultActiveStallTimeout,
		remoteActiveTimeout:          defaultRemoteActiveTimeout,
		readyStarvationTimeout:       defaultReadyStarvationTimeout,
		ghostWorkingTimeout:          defaultGhostWorkingTimeout,
		swarmQuiescenceTimeout:       defaultSwarmQuiescenceTimeout,
		periodicInterval:             defaultWatchdogPeriodicTick,
		handledSteps:                 make(map[string][32]byte),
		lastStepCount:                make(map[string]uint32),
		witnessRewoken:               make(map[string]time.Time),
		witnessEscalated:             make(map[string]bool),
		activeRecovered:              make(map[string]time.Time),
		activeEscalated:              make(map[string]bool),
		readyStarvedSince:            make(map[string]time.Time),
		readyStarvedEscalated:        make(map[string]time.Time),
		ghostRecoveredAt:             make(map[string]time.Time),
		quiescentEscalated:           make(map[string]time.Time),
		peerDialingSince:             make(map[string]time.Time),
		reconcileCooldown:            make(map[string]time.Time),
		coordConvs:                   make(map[string]string),
		swarmLocks:                   make(map[string]*sync.Mutex),
		creationLocks:                make(map[string]*sync.Mutex),
		sem:                          make(chan struct{}, 64),
		stopCtx:                      ctx,
		stopCancel:                   cancel,
		stopCh:                       make(chan struct{}),
		doneCh:                       make(chan struct{}),
	}
}

func (w *Watchdog) SetWitnessStallTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.witnessStallTimeout = d
	w.witnessEscalateTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetWitnessEscalateTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.witnessEscalateTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetActiveStallTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.activeStallTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetRemoteActiveTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.remoteActiveTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetReadyStarvationTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.readyStarvationTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetGhostWorkingTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.ghostWorkingTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetWaitingActiveLeaseStallTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.waitingActiveLeaseStallTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) SetSwarmQuiescenceTimeout(d time.Duration) {
	if w == nil || d <= 0 {
		return
	}
	w.mu.Lock()
	w.swarmQuiescenceTimeout = d
	w.mu.Unlock()
}

func (w *Watchdog) Start() {
	if w == nil || w.ls == nil {
		return
	}
	w.mu.Lock()
	if w.started || w.closed {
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
				activeWork := w.Tick()
				if activeWork || w.activeSwarm.Load() {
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

// Stop closes admission, cancels host work, then joins the poller and all
// scheduled commands. A never-started manually ticked observer is joined too.
func (w *Watchdog) Stop() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		w.stopCancel()
		close(w.stopCh)
	}
	started := w.started
	w.mu.Unlock()
	if started {
		<-w.doneCh
	}
	w.tickMu.Lock()
	w.tickMu.Unlock()
	w.wg.Wait()
}

func closedPermissionPolicy(policy string) string {
	in := DefaultDecideClosedPermissionPolicyInput()
	if len(policy) <= 2048 {
		in.Policy = policy
	} else {
		in.Policy = "__invalid__"
	}
	res, err := DecideClosedPermissionPolicy(in)
	if err != nil {
		return "other"
	}
	return res
}

func (w *Watchdog) Tick() bool {
	if w == nil {
		return false
	}
	w.tickMu.Lock()
	defer w.tickMu.Unlock()
	w.mu.Lock()
	closed := w.closed
	w.mu.Unlock()
	if closed {
		return false
	}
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
	waitingActiveTimeout := w.waitingActiveLeaseStallTimeout
	if waitingActiveTimeout <= 0 && activeTimeout > 0 {
		waitingActiveTimeout = max(activeTimeout, defaultWaitingActiveLeaseStallTimeout)
	}
	remoteActiveTimeout := w.remoteActiveTimeout
	if remoteActiveTimeout <= 0 {
		remoteActiveTimeout = defaultRemoteActiveTimeout
	}
	readyTimeout := w.readyStarvationTimeout
	if readyTimeout <= 0 {
		readyTimeout = defaultReadyStarvationTimeout
	}
	ghostTimeout := w.ghostWorkingTimeout
	if ghostTimeout <= 0 {
		ghostTimeout = defaultGhostWorkingTimeout
	}
	quiescenceTimeout := w.swarmQuiescenceTimeout
	if quiescenceTimeout <= 0 {
		quiescenceTimeout = defaultSwarmQuiescenceTimeout
	}
	periodicInterval := w.periodicInterval
	if periodicInterval <= 0 {
		periodicInterval = defaultWatchdogPeriodicTick
	}
	lastPeriodic := w.lastPeriodicAt
	hasHook := w.periodicHook != nil
	w.mu.Unlock()

	snapshot := w.source.Observe(w.stopCtx, WatchRequest{
		WitnessStall:       stallTimeout,
		ActiveStall:        activeTimeout,
		WaitingActiveStall: waitingActiveTimeout,
		GhostWorking:       ghostTimeout,
		SwarmQuiescence:    quiescenceTimeout,
	})
	now := snapshot.Now
	w.activeSwarm.Store(snapshot.HasActive)
	runPeriodic := lastPeriodic.IsZero() || now.Sub(lastPeriodic) >= periodicInterval

	targets, pendingWakes, stalledReviews, stalledActive, allActiveLeaseKeys := snapshot.Members, snapshot.PendingWakes, snapshot.StalledReviews, snapshot.StalledActive, snapshot.ActiveLeaseKeys
	starvedReady, ghostWorkers, quiescentSwarms := snapshot.StarvedReady, snapshot.GhostWorkers, snapshot.QuiescentSwarms
	w.processStarvedReadyTasks(starvedReady, now, readyTimeout)
	if len(targets) == 0 && len(pendingWakes) == 0 && len(stalledReviews) == 0 && len(stalledActive) == 0 && len(ghostWorkers) == 0 && len(quiescentSwarms) == 0 {
		cooldown := 2500 * time.Millisecond
		if w.pollInterval*3 < cooldown {
			cooldown = w.pollInterval * 3
			if cooldown < 40*time.Millisecond {
				cooldown = 40 * time.Millisecond
			}
		}
		w.mu.Lock()
		w.handledSteps = clearOrShrinkMap(w.handledSteps)
		w.lastStepCount = clearOrShrinkMap(w.lastStepCount)
		w.witnessRewoken = clearOrShrinkMap(w.witnessRewoken)
		w.witnessEscalated = clearOrShrinkMap(w.witnessEscalated)
		w.activeRecovered = clearOrShrinkMap(w.activeRecovered)
		w.activeEscalated = clearOrShrinkMap(w.activeEscalated)
		w.ghostRecoveredAt = clearOrShrinkMap(w.ghostRecoveredAt)
		w.quiescentEscalated = clearOrShrinkMap(w.quiescentEscalated)
		for ckey, ts := range w.reconcileCooldown {
			if now.Sub(ts) >= cooldown {
				delete(w.reconcileCooldown, ckey)
			}
		}
		if runPeriodic && (hasHook || w.activeSwarm.Load()) {
			w.lastPeriodicAt = now
		} else {
			runPeriodic = false
		}
		w.mu.Unlock()

		// Adaptive idle polling: skip GetAllCascadeTrajectories and ChildSwarmTTLs
		// when 0 active/pending targets and no active child swarms exist.
		if snapshot.HasActiveChildren {
			pCtx, pCancel := context.WithTimeout(w.stopCtx, 15*time.Second)
			w.enforceChildSwarmTTLs(pCtx, now, snapshot.HasActiveChildren)
			pCancel()
		}
		if runPeriodic {
			w.triggerPeriodicAsync(now)
		}
		return len(starvedReady) > 0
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
		nowNano := now.UnixNano()
		prev := w.lastTrajErrLogNano.Load()
		if nowNano-prev >= int64(15*time.Second) && w.lastTrajErrLogNano.CompareAndSwap(prev, nowNano) {
			log.Printf("[nectere/watchdog] poll_trajectories error=%v pending_wakes=%d", err, len(pendingWakes))
		}
		telemetry.Default().Emit(telemetry.Event{
			Component:  "watchdog",
			Action:     "poll_trajectories",
			Outcome:    telemetry.ClassifyMCPError(err),
			DurationMs: time.Since(tickStart).Milliseconds(),
		})
		// Bug #14 fix: do not starve parked members with PendingWakeSeq > LastReadSeq
		// when GetAllCascadeTrajectories times out or overflows; reconcile with a
		// conservative cooldown so wakes still deliver.
		_, _ = w.reconcilePendingWakes(pendingWakes, nil, now, true)
		// Even on transient LS error, enforce child TTLs & non-overlapping periodic maintenance.
		w.enforceChildSwarmTTLs(ctx, now, snapshot.HasActiveChildren)
		if runPeriodic {
			w.triggerPeriodicAsync(now)
		}
		return true
	}

	// 1. Permission & ask_question supervision for spawned workers/verifiers,
	//    keyed by swarmID+":"+convID so multi-swarm conversations never clobber sibling state,
	//    plus LS StepCount progress tracking bumping atomic subtree activity.
	byConv := make(map[string][]WatchedMember, len(targets))
	activeWatchedConvs := make(map[string]bool, len(targets))
	waitingStrict := make(map[string]bool)
	activeSwarmConvKeys := make(map[string]bool, len(targets))
	for _, t := range targets {
		scKey := t.SwarmID + ":" + t.ConvID
		activeSwarmConvKeys[scKey] = true
		byConv[t.ConvID] = append(byConv[t.ConvID], t)
		activeWatchedConvs[t.ConvID] = true
		if sum, ok := summaries[t.ConvID]; ok {
			if !sum.Killed {
				w.mu.Lock()
				prev, seen := w.lastStepCount[scKey]
				if !seen {
					w.lastStepCount[scKey] = sum.StepCount
					w.mu.Unlock()
				} else if sum.StepCount > prev {
					w.lastStepCount[scKey] = sum.StepCount
					w.mu.Unlock()
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: TouchSubtree, SwarmID: t.SwarmID, Now: now})
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: TouchMember, SwarmID: t.SwarmID, Member: t.MemberName, Conversation: t.ConvID, Now: now})
				} else {
					w.mu.Unlock()
				}
				stepThresh := t.AnnealStepThreshold
				if stepThresh == 0 {
					stepThresh = w.annealThreshold
				}
				if t.StepAnnealCandidate && sum.StepCount >= stepThresh {
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: MarkAnneal, SwarmID: t.SwarmID, Member: t.MemberName, Conversation: t.ConvID, StepCount: sum.StepCount})
				}
				if t.TaperEligible && (IsComlinkConvID(t.ConvID) || (len(sum.WaitingSteps) == 0 &&
					strings.Contains(strings.ToUpper(sum.Status), "RUNNING"))) {
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: TriggerWatchdogTaper, Watched: t, Trajectory: sum})
				}
			}
		} else if t.TaperEligible && IsComlinkConvID(t.ConvID) {
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: TriggerWatchdogTaper, Watched: t})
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
			binding := strictStepBinding(target, ws)
			if binding != ([32]byte{}) {
				waitingStrict[stepKey] = true
			}
			w.mu.Lock()
			if seen, ok := w.handledSteps[stepKey]; ok && seen == binding {
				w.mu.Unlock()
				continue
			}
			w.handledSteps[stepKey] = binding
			w.mu.Unlock()

			switch ws.Kind {
			case "permission":
				if target.PermissionPolicy == schema.PermissionPolicyStrict {
					dec := coordinator.EvaluatePermission(target.PermissionPolicy, ws)
					if dec.Allow {
						// Reconciled strict read-only permission: auto-approve without halting Zero-HITL runs.
						w.dispatchAsync(stepKey, target, ws, false)
						continue
					}
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: JevPermissionEval, Watched: target, WaitingStep: ws, PermissionDecision: dec, StepKey: stepKey, EscalatedStrict: true, HandledOK: false})
					// Non-read-only strict permission: surface for manual approval in the AuxPane Attention queue.
					rawSpec, _ := json.Marshal(ws.PermissionSpec)
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: RecordAttention, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, Attention: model.AttentionEvent{
						ID:             stepKey,
						TaskName:       target.ActiveTaskName,
						MemberName:     target.MemberName,
						ConversationID: ws.ConversationID,
						TrajectoryID:   ws.TrajectoryID,
						StepIndex:      ws.StepIndex,
						Kind:           "pending_permission",
						Summary:        fmt.Sprintf("@%s waiting for manual permission approval (step #%d)", target.MemberName, ws.StepIndex),
						Detail:         string(rawSpec),
						Pending:        true,
					}})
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
				if target.PermissionPolicy == schema.PermissionPolicyStrict {
					qJSON, _ := json.Marshal(ws.Questions)
					qNoun := "questions"
					if len(ws.Questions) == 1 {
						qNoun = "question"
					}
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: RecordAttention, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, Attention: model.AttentionEvent{
						ID:             stepKey,
						TaskName:       target.ActiveTaskName,
						MemberName:     target.MemberName,
						ConversationID: ws.ConversationID,
						TrajectoryID:   ws.TrajectoryID,
						StepIndex:      ws.StepIndex,
						Kind:           "pending_question",
						Summary:        fmt.Sprintf("@%s asked %d %s (step #%d)", target.MemberName, len(ws.Questions), qNoun, ws.StepIndex),
						Detail:         string(qJSON),
						Questions:      ws.Questions,
						Pending:        true,
					}})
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
	activeReconcileKeys, cooldown := w.reconcilePendingWakes(pendingWakes, summaries, now, false)

	// 3. Witness liveness fallback for reported tasks: if a required witness is
	//    killed/unavailable or stays IDLE past stallTimeout, re-wake idle witness once
	//    and escalate to @coordinator if killed or still unresponsive.
	//    Compute peerOnlineByID once for both remote witnesses and remote active workers.
	peerOnlineByID := w.snapshotComlinkPeerOnlineMap(snapshot.Peers, now)
	peerSaturatedByID := make(map[string]bool, len(snapshot.Peers))
	for _, p := range snapshot.Peers {
		if pn := strings.TrimSpace(p.PeerNumber); pn != "" && p.MaxLocalWorkers > 0 && p.FreeSlots <= 0 {
			peerSaturatedByID[pn] = true
		}
	}
	type reviewHead struct {
		reportedAt time.Time
		taskName   string
	}
	earliestReviewByWitness := make(map[string]reviewHead, len(stalledReviews))
	for _, sr := range stalledReviews {
		for _, uw := range sr.UnreviewedWitnesses {
			if !IsComlinkConvID(uw.ConvID) {
				continue
			}
			wk := sr.SwarmID + ":" + uw.Name
			prev, ok := earliestReviewByWitness[wk]
			if !ok || sr.ReportedAt.Before(prev.reportedAt) || (sr.ReportedAt.Equal(prev.reportedAt) && sr.TaskName < prev.taskName) {
				earliestReviewByWitness[wk] = reviewHead{reportedAt: sr.ReportedAt, taskName: sr.TaskName}
			}
		}
	}
	activeStallKeys := make(map[string]bool)
	for _, sr := range stalledReviews {
		for _, uw := range sr.UnreviewedWitnesses {
			key := fmt.Sprintf("%s:%s:%d:%s", sr.SwarmID, sr.TaskName, sr.Generation, uw.Name)
			activeStallKeys[key] = true
			sum, hasSum := summaries[uw.ConvID]
			isComlink := IsComlinkConvID(uw.ConvID)
			dead := uw.Killed || (hasSum && sum.Killed)
			if dead {
				w.mu.Lock()
				already := w.witnessEscalated[key]
				if !already {
					w.witnessEscalated[key] = true
				}
				w.mu.Unlock()
				if !already {
					convID, peer, _, _, deadComlink := lookupStalledComlinkTarget(snapshot.RemoteTargets, sr.SwarmID, uw.Name, sr.TaskName, uw.ConvID, now)
					if deadComlink {
						w.cancelRemoteTaskAsync(RemoteTaskCancelRequest{
							SwarmID:    sr.SwarmID,
							Peer:       peer,
							MemberName: uw.Name,
							TaskName:   sr.TaskName,
							Generation: sr.Generation,
							ConvID:     convID,
							Reason:     "watchdog_witness_unavailable",
						})
					}
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateWitness, ReviewTask: sr, Member: uw.Name, Reason: "required witness is killed or unavailable"})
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
			deferRemoteQueue := false
			if isComlink {
				_, witnessPeer, _, _, _ = lookupStalledComlinkTarget(snapshot.RemoteTargets, sr.SwarmID, uw.Name, sr.TaskName, uw.ConvID, now)
				if escalateTimeout >= defaultWitnessEscalateTimeout && remoteWitnessEscalateTimeout > effectiveEscalateTimeout {
					peerOnline, peerKnown := peerOnlineByID[witnessPeer]
					if witnessPeer == "" || !peerKnown || peerOnline {
						effectiveEscalateTimeout = remoteWitnessEscalateTimeout
						head, hasHead := earliestReviewByWitness[sr.SwarmID+":"+uw.Name]
						queuedBehindEarlier := hasHead && head.taskName != sr.TaskName
						withinCap := remoteActiveTimeout <= 0 || sr.ReportedAt.IsZero() || now.Sub(sr.ReportedAt) < remoteActiveTimeout
						if withinCap && (peerSaturatedByID[witnessPeer] || queuedBehindEarlier) {
							deferRemoteQueue = true
						}
					}
				}
			}

			w.mu.Lock()
			rewokeAt, alreadyRewoken := w.witnessRewoken[key]
			alreadyEscalated := w.witnessEscalated[key]
			if deferRemoteQueue && !alreadyEscalated {
				// Do not consume a remote witness's 10m execution grace while its peer is
				// saturated or an earlier review occupies the same serialized witness lock.
				w.witnessRewoken[key] = now
				w.mu.Unlock()
				continue
			}
			if !alreadyRewoken {
				w.witnessRewoken[key] = now
				w.mu.Unlock()
				w.commands.Apply(w.stopCtx, WatchCommand{Kind: RewakeWitness, ReviewTask: sr, Witness: uw})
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
						SwarmID:    sr.SwarmID,
						Peer:       witnessPeer,
						MemberName: uw.Name,
						TaskName:   sr.TaskName,
						Generation: sr.Generation,
						ConvID:     uw.ConvID,
						Reason:     "watchdog_witness_stall_timeout",
					})
				}
				cause := "required witness remained IDLE after liveness re-wake"
				if isComlink {
					cause = "remote comlink witness remained unresponsive after liveness grace"
				}
				w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateWitness, ReviewTask: sr, Member: uw.Name, Reason: cause})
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
		key := watchdogActiveTaskKey(sa.SwarmID, sa.TaskName, sa.Generation, sa.Assignee)
		activeLeaseKeys[key] = true
		sum, hasSum := summaries[sa.AssigneeConvID]
		isComlink := IsComlinkConvID(sa.AssigneeConvID)
		dead := sa.AssigneeKilled || (hasSum && sum.Killed)
		if dead {
			w.mu.Lock()
			already := w.activeEscalated[key]
			if !already {
				w.activeEscalated[key] = true
			}
			w.mu.Unlock()
			if !already {
				convID, peer, _, _, deadComlink := lookupStalledComlinkTarget(snapshot.RemoteTargets, sa.SwarmID, sa.Assignee, sa.TaskName, sa.AssigneeConvID, now)
				if deadComlink {
					w.cancelRemoteTaskAsync(RemoteTaskCancelRequest{
						SwarmID:    sa.SwarmID,
						Peer:       peer,
						MemberName: sa.Assignee,
						TaskName:   sa.TaskName,
						Generation: sa.Generation,
						ConvID:     convID,
						Reason:     "watchdog_active_assignee_unavailable",
					})
				}
				w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateActive, ActiveTask: sa, Reason: "assigned worker is killed or unavailable"})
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
			convID, peer, elapsed, hasElapsed, _ := lookupStalledComlinkTarget(snapshot.RemoteTargets, sa.SwarmID, sa.Assignee, sa.TaskName, sa.AssigneeConvID, now)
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
					SwarmID:    sa.SwarmID,
					Peer:       peer,
					MemberName: sa.Assignee,
					TaskName:   sa.TaskName,
					Generation: sa.Generation,
					ConvID:     convID,
					Reason:     cancelReason,
				})
				w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateActive, ActiveTask: sa, Reason: cause})
				telemetry.Default().Watchdog.ObserveActiveEscalation()
				telemetry.Default().Emit(telemetry.Event{
					Component: "watchdog",
					Action:    "active_escalation",
					Outcome:   "stalled",
				})
			}
			continue
		}
		if snapshot.TaperInFlightKeys[key] {
			// Mid-task taper intentionally interrupts to IDLE via CancelCascadeInvocation(..., false)
			// before continuing on the new model; suppress 35s IDLE stall recovery while in flight.
			w.mu.Lock()
			delete(w.activeRecovered, key)
			w.mu.Unlock()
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
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateActive, ActiveTask: sa, Reason: cause})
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

	// 3c. Ghost-working auto-recovery: if a local dispatchable worker stays MemberStateWorking
	//     with 0 active task leases past ghostWorkingTimeout and LS positively confirms IDLE/ERROR/FAILED,
	//     reset it to MemberStateWaiting and immediately trigger auto-dispatch so starved ready tasks run.
	activeGhostKeys := make(map[string]bool, len(ghostWorkers))
	ghostCooldown := 5 * time.Second
	if ghostTimeout < ghostCooldown {
		ghostCooldown = ghostTimeout
	}
	for _, gw := range ghostWorkers {
		gkey := gw.SwarmID + ":" + gw.MemberName
		activeGhostKeys[gkey] = true
		sum, hasSum := summaries[gw.ConvID]
		stUpper := strings.ToUpper(strings.TrimSpace(sum.Status))
		isConfirmedIdle := hasSum && !sum.Killed && len(sum.WaitingSteps) == 0 &&
			(strings.Contains(stUpper, "IDLE") || strings.Contains(stUpper, "ERROR") || strings.Contains(stUpper, "FAILED"))
		if !isConfirmedIdle {
			continue
		}
		w.mu.Lock()
		lastRec, seen := w.ghostRecoveredAt[gkey]
		if seen && now.Sub(lastRec) < ghostCooldown {
			w.mu.Unlock()
			continue
		}
		w.ghostRecoveredAt[gkey] = now
		w.mu.Unlock()
		w.recoverGhostWorkingAsync(gw, sum.Status, ghostTimeout)
	}

	// 3d. Swarm-quiescence escalation: if an active non-paused swarm still holds active
	//     non-delegated tasks while every live non-coordinator member is explicitly parked
	//     with no pending wakes past swarmQuiescenceTimeout, escalate once to @coordinator
	//     and re-wake idle parked lease-holders.
	activeQuiescentKeys := make(map[string]bool, len(quiescentSwarms))
	for _, qs := range quiescentSwarms {
		anyRunning := false
		var idleHolders []QuiescentLeaseHolder
		for _, lh := range qs.LeaseHolders {
			if lh.ConvID == "" || IsComlinkConvID(lh.ConvID) {
				continue
			}
			sum, hasSum := summaries[lh.ConvID]
			if hasSum && !sum.Killed && strings.Contains(strings.ToUpper(strings.TrimSpace(sum.Status)), "RUNNING") {
				anyRunning = true
				break
			}
			if isTrajectoryIdleOrUnstarted(sum, hasSum) {
				idleHolders = append(idleHolders, lh)
			}
		}
		if anyRunning {
			continue
		}
		qkey := qs.SwarmID + ":" + qs.LeaseKey
		activeQuiescentKeys[qkey] = true
		w.mu.Lock()
		if w.quiescentEscalated == nil {
			w.quiescentEscalated = make(map[string]time.Time)
		}
		lastEsc, seen := w.quiescentEscalated[qkey]
		if seen && now.Sub(lastEsc) < defaultReadyStarvationCooldown {
			w.mu.Unlock()
			continue
		}
		w.quiescentEscalated[qkey] = now
		w.mu.Unlock()
		qs.LeaseHolders = idleHolders
		if w.commands != nil {
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateQuiescentSwarm, QuiescentSwarm: qs})
		}
		telemetry.Default().Emit(telemetry.Event{
			Component: "watchdog",
			Action:    "swarm_quiescent",
			Outcome:   "escalated",
		})
	}

	// 4. Prune stale tracking entries for finished/killed conversations, cleared wakes, and resolved tasks.
	w.mu.Lock()
	for scKey := range w.lastStepCount {
		if !activeSwarmConvKeys[scKey] {
			delete(w.lastStepCount, scKey)
		}
	}
	for stepKey, binding := range w.handledSteps {
		cid := stepKey
		if idx := strings.LastIndexByte(stepKey, ':'); idx > 0 {
			cid = stepKey[:idx]
		}
		if !activeWatchedConvs[cid] || (binding != ([32]byte{}) && !waitingStrict[stepKey]) {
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
	for gkey, ts := range w.ghostRecoveredAt {
		if !activeGhostKeys[gkey] && now.Sub(ts) >= ghostCooldown {
			delete(w.ghostRecoveredAt, gkey)
		}
	}
	for qkey := range w.quiescentEscalated {
		if !activeQuiescentKeys[qkey] {
			delete(w.quiescentEscalated, qkey)
		}
	}
	w.mu.Unlock()

	// 5. Enforce child swarm IdleTTL (paused while admission-queued) and hard DeadlineAtUTC;
	//    dispatch 10s periodic TreeBudget polling, B3 cache rebalancing, AIMD re-dispatch, and
	//    workspace-bus reaping asynchronously (non-overlapping) so slow RPCs never stall the 800ms tick.
	w.enforceChildSwarmTTLs(ctx, now, snapshot.HasActiveChildren)
	if runPeriodic {
		w.triggerPeriodicAsync(now)
	}
	return true
}

// reconcilePendingWakes re-dispatches wakes for members with PendingWakeSeq > LastReadSeq.
// When degraded is true (GetAllCascadeTrajectories failed), it still reconciles with a
// conservative cooldown instead of starving parked members indefinitely (Bug #14).
func (w *Watchdog) reconcilePendingWakes(pendingWakes []PendingWakeMember, summaries map[string]lsclient.TrajectorySummary, now time.Time, degraded bool) (map[string]bool, time.Duration) {
	cooldown := 2500 * time.Millisecond
	if w.pollInterval*3 < cooldown {
		cooldown = w.pollInterval * 3
		if cooldown < 40*time.Millisecond {
			cooldown = 40 * time.Millisecond
		}
	}
	if degraded && w.pollInterval >= 100*time.Millisecond && cooldown < 10*time.Second {
		cooldown = 10 * time.Second
	}
	activeReconcileKeys := make(map[string]bool, len(pendingWakes))
	for _, pw := range pendingWakes {
		ckey := fmt.Sprintf("%s:%s:%d", pw.SwarmID, pw.MemberName, pw.PendingWakeSeq)
		activeReconcileKeys[ckey] = true
		if !degraded {
			sum, ok := summaries[pw.ConvID]
			if !isTrajectoryIdleOrUnstarted(sum, ok) {
				continue
			}
		}
		w.mu.Lock()
		last, seen := w.reconcileCooldown[ckey]
		if seen && now.Sub(last) < cooldown {
			w.mu.Unlock()
			continue
		}
		w.reconcileCooldown[ckey] = now
		w.mu.Unlock()

		if w.commands != nil {
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: ReconcileWake, PendingWake: pw})
		}
		telemetry.Default().Emit(telemetry.Event{
			Component: "watchdog",
			Action:    "missed_wake_reconciled",
			Outcome:   "ok",
		})
	}
	return activeReconcileKeys, cooldown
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

func (w *Watchdog) recoverStalledActiveAsync(sa StalledActiveTask) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case w.sem <- struct{}{}:
			defer func() { <-w.sem }()
		case <-w.stopCtx.Done():
			return
		}
		w.commands.Apply(w.stopCtx, WatchCommand{Kind: RecoverActive, ActiveTask: sa})
		telemetry.Default().Watchdog.ObserveActiveRecovery()
		telemetry.Default().Emit(telemetry.Event{
			Component: "watchdog",
			Action:    "active_recovery",
			Outcome:   "ok",
		})
	}()
}

func (w *Watchdog) processStarvedReadyTasks(starved []StarvedReadyTask, now time.Time, readyTimeout time.Duration) {
	if w == nil || w.commands == nil {
		return
	}
	activeKeys := make(map[string]bool, len(starved))
	var toEscalate []struct {
		task    StarvedReadyTask
		elapsed time.Duration
	}
	w.mu.Lock()
	if w.readyStarvedSince == nil {
		w.readyStarvedSince = make(map[string]time.Time)
	}
	if w.readyStarvedEscalated == nil {
		w.readyStarvedEscalated = make(map[string]time.Time)
	}
	for _, st := range starved {
		key := st.SwarmID + ":" + st.TaskName
		activeKeys[key] = true
		firstSeen, seen := w.readyStarvedSince[key]
		if !seen {
			w.readyStarvedSince[key] = now
			continue
		}
		elapsed := now.Sub(firstSeen)
		if elapsed < readyTimeout {
			continue
		}
		lastEsc, escSeen := w.readyStarvedEscalated[key]
		if escSeen && now.Sub(lastEsc) < defaultReadyStarvationCooldown {
			continue
		}
		w.readyStarvedEscalated[key] = now
		toEscalate = append(toEscalate, struct {
			task    StarvedReadyTask
			elapsed time.Duration
		}{task: st, elapsed: elapsed})
	}
	for key := range w.readyStarvedSince {
		if !activeKeys[key] {
			delete(w.readyStarvedSince, key)
		}
	}
	for key := range w.readyStarvedEscalated {
		if !activeKeys[key] {
			delete(w.readyStarvedEscalated, key)
		}
	}
	w.mu.Unlock()

	for _, item := range toEscalate {
		w.commands.Apply(w.stopCtx, WatchCommand{Kind: EscalateStarvedReady, StarvedReady: item.task, Elapsed: item.elapsed})
		telemetry.Default().Emit(telemetry.Event{
			Component: "watchdog",
			Action:    "ready_task_starved",
			Outcome:   "escalated",
		})
	}
}

func (w *Watchdog) recoverGhostWorkingAsync(gw GhostWorkingMember, lsStatus string, ghostTimeout time.Duration) {
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		select {
		case w.sem <- struct{}{}:
			defer func() { <-w.sem }()
		case <-w.stopCtx.Done():
			return
		}
		if res := w.commands.Apply(w.stopCtx, WatchCommand{Kind: RecoverGhostWorking, GhostWorker: gw, LSStatus: lsStatus, GhostTimeout: ghostTimeout}); res.Recovered {
			telemetry.Default().Emit(telemetry.Event{
				Component: "watchdog",
				Action:    "ghost_working_recovered",
				Outcome:   "ok",
			})
		}
	}()
}

func (w *Watchdog) snapshotComlinkPeerOnlineMap(peers []PeerObservation, now time.Time) map[string]bool {
	if len(peers) == 0 {
		return nil
	}
	out := make(map[string]bool, len(peers))
	if now.IsZero() {
		now = time.Now().UTC()
	}
	w.mu.Lock()
	if w.peerDialingSince == nil {
		w.peerDialingSince = make(map[string]time.Time)
	}
	for _, p := range peers {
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
		// Transient Comlink E2EE redials (dialing/handshaking/reconnecting/connecting) get a 47s
		// grace window so a brief circuit blip or handshake never cancels a healthy remote worker.
		if state == "dialing" || state == "handshaking" || state == "reconnecting" || state == "connecting" {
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

func (w *Watchdog) cancelRemoteTaskAsync(req RemoteTaskCancelRequest) {
	if w == nil || w.commands == nil {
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
		w.commands.Apply(cCtx, WatchCommand{Kind: CancelRemote, RemoteCancel: req})
		cancel()
	}()
}

func (w *Watchdog) enforceChildSwarmTTLs(ctx context.Context, now time.Time, hasChildren bool) {
	if w == nil || w.commands == nil || !hasChildren {
		return
	}
	result := w.commands.Apply(ctx, WatchCommand{Kind: EnforceChildTTLs, Now: now})
	for _, req := range result.RemoteCancels {
		w.cancelRemoteTaskAsync(req)
	}
}

func (w *Watchdog) triggerPeriodicAsync(now time.Time) {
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
		w.commands.Apply(pCtx, WatchCommand{Kind: PeriodicMaintenance, Now: now})
	}()
}

func (w *Watchdog) dispatchAsync(stepKey string, target WatchedMember, ws lsclient.WaitingStep, isQuestion bool) {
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
			policyTok := closedPermissionPolicy(target.PermissionPolicy)
			dec := coordinator.EvaluatePermission(target.PermissionPolicy, ws)
			err := w.ls.HandlePermission(stepCtx, ws.ConversationID, ws.TrajectoryID, ws.StepIndex, dec.Allow, dec.Scope, dec.DenyInstruction)
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: JevPermissionEval, Watched: target, WaitingStep: ws, PermissionDecision: dec, StepKey: stepKey, EscalatedStrict: false, HandledOK: err == nil})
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
				w.commands.Apply(w.stopCtx, WatchCommand{Kind: RecordResolution, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, PermissionResolved: true, QuestionResolved: false, Attention: model.AttentionEvent{
					ID:             stepKey,
					MemberName:     target.MemberName,
					ConversationID: ws.ConversationID,
					TrajectoryID:   ws.TrajectoryID,
					StepIndex:      ws.StepIndex,
					Kind:           "permission_resolved",
					Summary:        fmt.Sprintf("%s @%s permission step #%d (%s)", action, target.MemberName, ws.StepIndex, target.PermissionPolicy),
					Detail:         dec.Reason,
				}})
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
				w.commands.Apply(w.stopCtx, WatchCommand{Kind: RecordResolution, SwarmID: target.SwarmID, Member: target.MemberName, Conversation: target.ConvID, PermissionResolved: false, QuestionResolved: true, Attention: model.AttentionEvent{
					ID:             stepKey,
					MemberName:     target.MemberName,
					ConversationID: ws.ConversationID,
					TrajectoryID:   ws.TrajectoryID,
					StepIndex:      ws.StepIndex,
					Kind:           "question_answered",
					Summary:        fmt.Sprintf("Coordinator answered %d question(s) for @%s (step #%d)", len(answers), target.MemberName, ws.StepIndex),
					Detail:         string(ansJSON),
				}})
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

func (w *Watchdog) swarmLock(swarmID string) *sync.Mutex {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	lk := w.swarmLocks[swarmID]
	if lk == nil {
		lk = &sync.Mutex{}
		w.swarmLocks[swarmID] = lk
	}
	return lk
}

func (w *Watchdog) ensureSupervisorConv(ctx context.Context, target WatchedMember) (string, string, string, bool, error) {
	creation := w.supervisorCreateLock(target.SwarmID)
	creation.Lock()
	defer creation.Unlock()
	w.coordMu.Lock()
	if cid, ok := w.coordConvs[target.SwarmID]; ok && cid != "" {
		enum, label := w.coordModel, w.coordModelLabel
		w.coordMu.Unlock()
		return cid, enum, label, false, nil
	}
	w.coordMu.Unlock()
	resolved, err := w.resolveSupervisor(ctx)
	if err != nil {
		resolved, err = w.ls.ResolveModel(ctx, schema.DefaultCoordinatorModel)
		if err != nil {
			return "", "", "", false, err
		}
	}
	cid, err := w.ls.StartCascade(ctx, lsclient.StartCascadeParams{
		AgentName:      schema.DefaultCoordinatorAgent,
		RequestedModel: resolved.Enum,
		WorkspaceURIs:  target.WorkspaceURIs,
		Tags:           []string{"nectere", "nexum-swarm-supervisor", "swarm:" + target.SwarmID},
		Title:          fmt.Sprintf("[Nectere Supervisor] %s", shortStr(target.SwarmID, 12)),
	})
	if err != nil {
		if lsclient.IsRateLimitErr(err) && w.commands != nil {
			w.commands.Apply(w.stopCtx, WatchCommand{Kind: ModelRateLimited, ModelEnum: resolved.Enum, ModelLabel: resolved.Label})
		}
		return "", "", "", false, err
	}
	w.coordMu.Lock()
	w.coordConvs[target.SwarmID] = cid
	w.coordModel = resolved.Enum
	w.coordModelLabel = resolved.Label
	w.coordMu.Unlock()
	w.commands.Apply(w.stopCtx, WatchCommand{Kind: SupervisorStarted, SwarmID: target.SwarmID, Conversation: cid})
	return cid, resolved.Enum, resolved.Label, true, nil
}

type watchdogAnswerReply struct {
	Answers []struct {
		QuestionIndex     int      `json:"question_index"`
		SelectedOptionIDs []string `json:"selected_option_ids"`
		WriteInResponse   string   `json:"write_in_response"`
	} `json:"answers"`
}

func (w *Watchdog) AnswerWorkerQuestions(ctx context.Context, target WatchedMember, ws lsclient.WaitingStep) []lsclient.AskQuestionEntry {
	answers, _ := w.answerWorkerQuestionsWithSource(ctx, target, ws)
	return answers
}

func (w *Watchdog) answerWorkerQuestionsWithSource(ctx context.Context, target WatchedMember, ws lsclient.WaitingStep) ([]lsclient.AskQuestionEntry, string) {
	out := make([]lsclient.AskQuestionEntry, len(ws.Questions))
	copy(out, ws.Questions)
	source := "deterministic_fallback"

	cid, modelEnum, modelLabel, created, err := w.ensureSupervisorConv(ctx, target)
	if err == nil && cid != "" {
		// Refresh modelEnum per turn on an existing supervisor conversation so live
		// Flash Lite quota depletion spills over immediately to flash-next.
		if !created {
			if refreshed, rErr := w.resolveSupervisor(ctx); rErr == nil && refreshed.Enum != "" {
				modelEnum = refreshed.Enum
				modelLabel = refreshed.Label
				w.coordMu.Lock()
				w.coordModel = refreshed.Enum
				w.coordModelLabel = refreshed.Label
				w.coordMu.Unlock()
			}
		}

		prompt := PrepareSupervisorPrompt(target.SwarmID, target.SwarmGoal, target.MemberName, ws.Questions)

		slk := w.swarmLock(target.SwarmID)
		runTurn := func(planModel string) (string, error) {
			slk.Lock()
			defer slk.Unlock()
			msgID := fmt.Sprintf("nectere-supervise-%s-%s-%d-%s", target.SwarmID, ws.ConversationID, ws.StepIndex, sanitizeName(planModel))
			if sErr := w.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID:       cid,
				Prompt:          prompt,
				PlanModel:       planModel,
				ClientMessageID: msgID,
			}); sErr != nil {
				if lsclient.IsRateLimitErr(sErr) && w.commands != nil {
					w.commands.Apply(w.stopCtx, WatchCommand{Kind: ModelRateLimited, ModelEnum: planModel, ModelLabel: ""})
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

		initialIsLite := w.isLite(modelLabel, modelEnum)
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
	w.commands.Apply(w.stopCtx, WatchCommand{Kind: JevAskQuestion, Watched: target, WaitingStep: ws, Answers: out, AnswerSource: source})
	return out, source
}

// Go spawns fn tracked by the watchdog waitgroup with the watchdog stop context.
func (w *Watchdog) Go(fn func(context.Context)) {
	if w == nil || fn == nil {
		return
	}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		ctx := w.stopCtx
		if ctx == nil {
			ctx = context.Background()
		}
		fn(ctx)
	}()
}

// Wait blocks until all goroutines tracked by the watchdog waitgroup complete.
func (w *Watchdog) Wait() {
	if w == nil {
		return
	}
	w.wg.Wait()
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

func (w *Watchdog) supervisorCreateLock(id string) *sync.Mutex {
	w.coordMu.Lock()
	defer w.coordMu.Unlock()
	lk := w.creationLocks[id]
	if lk == nil {
		lk = &sync.Mutex{}
		w.creationLocks[id] = lk
	}
	return lk
}

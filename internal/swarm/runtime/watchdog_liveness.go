package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/telemetry"
)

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

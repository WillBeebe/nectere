package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// --- Notification & Server-Initiated Request Dispatch ---

func (d *Driver) handleNotification(method string, params json.RawMessage) {
	if d == nil || d.closed.Load() {
		return
	}
	var m map[string]any
	if len(bytes.TrimSpace(params)) > 0 {
		_ = json.Unmarshal(params, &m)
	}
	if m == nil {
		m = map[string]any{}
	}
	nowStr := time.Now().UTC().Format(time.RFC3339)

	switch method {
	case "thread/started":
		if th := jMap(m["thread"]); th != nil {
			tid := firstNonEmpty(strVal(th["id"]), strVal(th["threadId"]))
			if tid == "" {
				return
			}
			d.threadsMu.Lock()
			st := d.getOrCreateThreadLocked(tid)
			d.threadsMu.Unlock()

			st.emitMu.Lock()
			d.threadsMu.Lock()
			st.loaded = true
			st.rolloutPath = firstNonEmpty(strVal(th["path"]), st.rolloutPath)
			st.title = firstNonEmpty(strVal(th["name"]), st.title)
			st.updatedAt = nowStr
			// If StartCascade is in flight and scope tags have not yet been
			// attached to st, defer startup emission to StartCascade so
			// thread/started is emitted once with full (SwarmID, MemberName)
			// attribution rather than twice (unscoped then scoped).
			emitStartup := !d.closed.Load() && !st.startupEmitted && (st.swarmID != "" || d.inFlightStarts.Load() == 0)
			evSwarmID, evMemberName := st.swarmID, st.memberName
			if emitStartup {
				st.startupEmitted = true
				st.startupHadScope = st.swarmID != ""
			}
			d.notifyStateChangedLocked()
			d.threadsMu.Unlock()
			if emitStartup {
				d.emitTurnEvent(d.newCodexTurnEvent(tid, evSwarmID, evMemberName, "", harness.TurnEventThreadStarted))
			}
			st.emitMu.Unlock()
		}

	case "thread/status/changed":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		if tid == "" {
			return
		}
		rawStatus := m["status"]
		statusType := strVal(rawStatus)
		if sm := jMap(rawStatus); sm != nil {
			statusType = firstNonEmpty(strVal(sm["type"]), strVal(sm["status"]))
		}
		lowStatus := strings.ToLower(statusType)
		isErrStatus := lowStatus == "systemerror" || lowStatus == "system_error" || lowStatus == "error" || lowStatus == "failed"
		if !isErrStatus {
			d.threadsMu.Lock()
			st := d.getOrCreateThreadLocked(tid)
			switch lowStatus {
			case "active", "running":
				st.running = true
				st.status = "CASCADE_RUN_STATUS_RUNNING"
			case "idle", "notloaded":
				st.running = false
				st.status = "CASCADE_RUN_STATUS_IDLE"
			}
			st.updatedAt = nowStr
			d.notifyStateChangedLocked()
			d.threadsMu.Unlock()
			return
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		d.threadsMu.Unlock()

		turnID := firstNonEmpty(strVal(m["turnId"]), strVal(m["turn_id"]))
		st.emitMu.Lock()
		var emitEv *harness.DriverTurnEvent
		d.threadsMu.Lock()
		attempt := st.activeAttempt
		effTurnID := firstNonEmpty(turnID, st.activeTurnID)
		if effTurnID == "" && attempt != nil {
			effTurnID = firstNonEmpty(attempt.turnID, attempt.startTurnID)
		}
		alreadyTerminal := d.closed.Load() || st.turnCanceled || st.killed ||
			(effTurnID != "" && (st.terminalTurns[effTurnID] || st.completedTurns[effTurnID])) ||
			(attempt != nil && (attempt.canceled || attempt.eof || attempt.tracker.SawTerminal()))
		if !alreadyTerminal {
			allowEmit := true
			if attempt != nil {
				if !attempt.tracker.MarkTerminal() {
					allowEmit = false
				} else if effTurnID != "" {
					allowEmit = st.markTurnTerminalLocked(effTurnID, true)
				}
			} else if effTurnID != "" {
				allowEmit = st.markTurnTerminalLocked(effTurnID, true)
			}
			if allowEmit {
				if effTurnID != "" {
					st.completedTurns[effTurnID] = true
					st.terminalTurns[effTurnID] = true
				}
				ev := d.newCodexTurnEvent(tid, st.swarmID, st.memberName, effTurnID, harness.TurnEventThreadStatus)
				ev.CallOrItemID = "status:" + lowStatus
				ev.TurnStatus = statusType
				ev.IsError = true
				ev.ErrorClass = "thread_system_error"
				emitEv = &ev
			}
		}
		d.threadsMu.Unlock()

		if emitEv != nil {
			d.emitTurnEvent(*emitEv)
		}

		d.threadsMu.Lock()
		if cur := d.threads[tid]; cur != nil {
			cur.running = false
			cur.activeTurnID = ""
			if cur.activeAttempt == attempt {
				cur.activeAttempt = nil
			}
			cur.status = "CASCADE_RUN_STATUS_IDLE"
			if cur.lastError == "" {
				cur.lastError = "codex thread status: " + lowStatus
			}
			cur.updatedAt = nowStr
			d.notifyStateChangedLocked()
		}
		d.threadsMu.Unlock()
		st.emitMu.Unlock()

	case "turn/started":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		turn := jMap(m["turn"])
		turnID := firstNonEmpty(strVal(turn["id"]), strVal(m["turnId"]), strVal(m["turn_id"]))
		if tid == "" {
			return
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		d.threadsMu.Unlock()

		st.emitMu.Lock()
		var emitEv *harness.DriverTurnEvent
		d.threadsMu.Lock()
		closedNow := d.closed.Load()
		staleOrCanceled := closedNow ||
			(turnID != "" && (st.completedTurns[turnID] || st.terminalTurns[turnID])) ||
			(st.activeAttempt == nil && st.canceledStartupCount > 0) ||
			(st.activeAttempt != nil && (st.activeAttempt.canceled || st.activeAttempt.eof || st.activeAttempt.tracker.SawTerminal()))
		if staleOrCanceled {
			if turnID != "" {
				st.completedTurns[turnID] = true
				st.terminalTurns[turnID] = true
			}
			st.updatedAt = nowStr
			d.threadsMu.Unlock()
			st.emitMu.Unlock()
			return
		}
		st.running = true
		st.turnCanceled = false
		st.killed = false
		st.status = "CASCADE_RUN_STATUS_RUNNING"
		if turnID != "" {
			st.activeTurnID = turnID
			st.lastTurnID = turnID
			if st.activeAttempt != nil && st.activeAttempt.turnID == "" {
				st.activeAttempt.turnID = turnID
			}
		}
		if turnID == "" {
			ev := d.newCodexTurnEvent(tid, st.swarmID, st.memberName, "", harness.TurnEventTurnStarted)
			emitEv = &ev
		} else if !st.startedTurns[turnID] {
			if st.startedTurns == nil {
				st.startedTurns = make(map[string]bool)
			}
			st.startedTurns[turnID] = true
			ev := d.newCodexTurnEvent(tid, st.swarmID, st.memberName, turnID, harness.TurnEventTurnStarted)
			emitEv = &ev
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()
		if emitEv != nil {
			d.emitTurnEvent(*emitEv)
		}
		st.emitMu.Unlock()

	case "turn/completed":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		turn := jMap(m["turn"])
		turnID := firstNonEmpty(strVal(turn["id"]), strVal(m["turnId"]), strVal(m["turn_id"]))
		turnStatus := strings.ToLower(firstNonEmpty(strVal(turn["status"]), strVal(m["status"])))
		errMsg := ""
		if errObj := jMap(turn["error"]); errObj != nil {
			errMsg = firstNonEmpty(strVal(errObj["message"]), strVal(errObj["additionalDetails"]))
		}
		if tid == "" {
			return
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		d.threadsMu.Unlock()

		canonStatus := normalizeCodexTurnStatus(turnStatus, errMsg != "")
		st.emitMu.Lock()
		d.threadsMu.Lock()
		if turnID != "" && (st.terminalTurns[turnID] || st.completedTurns[turnID]) {
			// Late or duplicate turn/completed for an already-terminal turn:
			// never emit again and never disturb a newer active turn attempt.
			d.threadsMu.Unlock()
			st.emitMu.Unlock()
			return
		}
		var attempt *codexTurnAttempt
		if st.activeAttempt != nil && (turnID == "" || st.activeAttempt.turnID == "" || st.activeAttempt.turnID == turnID) {
			attempt = st.activeAttempt
		}
		effTurnID := firstNonEmpty(turnID, st.activeTurnID)
		if effTurnID == "" && attempt != nil {
			effTurnID = firstNonEmpty(attempt.turnID, attempt.startTurnID)
		}
		emitCompleted := false
		if !d.closed.Load() {
			if attempt != nil {
				if !attempt.canceled && !attempt.eof && attempt.tracker.MarkTerminal() {
					emitCompleted = st.markTurnTerminalLocked(effTurnID, true)
				}
			} else {
				emitCompleted = st.markTurnTerminalLocked(effTurnID, st.running)
			}
		}
		emitPreTurn := false
		if emitCompleted && effTurnID != "" {
			st.completedTurns[effTurnID] = true
			if !st.startedTurns[effTurnID] {
				if st.startedTurns == nil {
					st.startedTurns = make(map[string]bool)
				}
				st.startedTurns[effTurnID] = true
				emitPreTurn = true
			}
		}
		evSwarmID, evMemberName := st.swarmID, st.memberName
		d.threadsMu.Unlock()

		// Emit pre_turn (if notification outran turn/start RPC wakeup) and
		// terminal turn/completed off-lock BEFORE setting st.running=false and
		// waking WaitForConversationFullyIdle.
		if emitPreTurn {
			d.emitTurnEvent(d.newCodexTurnEvent(tid, evSwarmID, evMemberName, effTurnID, harness.TurnEventTurnStarted))
		}
		if emitCompleted {
			ev := d.newCodexTurnEvent(tid, evSwarmID, evMemberName, effTurnID, harness.TurnEventTurnCompleted)
			ev.TurnStatus = canonStatus
			switch canonStatus {
			case "failed":
				defaultClass := "turn_failed"
				switch strings.TrimSpace(turnStatus) {
				case "timed_out", "timeout":
					defaultClass = "timeout"
				case "incomplete":
					defaultClass = "turn_incomplete"
				case "rejected", "declined", "denied":
					defaultClass = "permission_denied"
				}
				errClass, sig := classifyCodexError(errMsg, false, defaultClass)
				ev.IsError = true
				ev.ErrorClass = errClass
				ev.Signal = sig
			case "completed", "interrupted":
				// Handled directly by CodexAdapter via TurnStatus.
			default:
				ev.IsError = true
				ev.ErrorClass = "unknown_turn_status"
			}
			d.emitTurnEvent(ev)
		}

		d.threadsMu.Lock()
		st = d.getOrCreateThreadLocked(tid)
		st.running = false
		st.status = "CASCADE_RUN_STATUS_IDLE"
		st.activeTurnID = ""
		if attempt != nil && st.activeAttempt == attempt {
			st.activeAttempt = nil
		}
		if turnID != "" {
			st.lastTurnID = turnID
			st.completedTurns[turnID] = true
			st.terminalTurns[turnID] = true
		} else if effTurnID != "" {
			st.completedTurns[effTurnID] = true
			st.terminalTurns[effTurnID] = true
		}
		if errMsg != "" {
			st.lastError = errMsg
		} else if canonStatus == "failed" && st.lastError == "" {
			if strings.TrimSpace(turnStatus) != "" {
				st.lastError = "turn " + strings.TrimSpace(turnStatus)
			} else {
				st.lastError = "turn failed"
			}
		} else if canonStatus != "completed" && canonStatus != "interrupted" && st.lastError == "" {
			st.lastError = "turn status: " + canonStatus
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()
		st.emitMu.Unlock()

	case "item/started", "item/completed":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		itemMap := jMap(m["item"])
		if tid == "" || itemMap == nil {
			return
		}
		turnID := firstNonEmpty(strVal(m["turnId"]), strVal(m["turn_id"]))
		ti := transcriptItemFromCodexItem(itemMap, nowStr)
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		d.threadsMu.Unlock()

		st.emitMu.Lock()
		var (
			emitPreTurn *harness.DriverTurnEvent
			emitItemErr *harness.DriverTurnEvent
		)
		d.threadsMu.Lock()
		st.upsertItem(ti)
		if ti.Role == "assistant" && ti.Text != "" {
			st.lastReply = ti.Text
		}
		// Only failed item/completed notifications emit a boundary event;
		// non-error item/completed and item/started never fabricate
		// VerifiedCheckpoint or emit turn noise. Suppress late post-close or
		// post-terminal notifications.
		if method == "item/completed" && !d.closed.Load() {
			if isErr, rawErrMsg := codexItemErrorDetails(itemMap, ti); isErr {
				effTurnID := firstNonEmpty(turnID, st.activeTurnID)
				if effTurnID == "" && st.activeAttempt != nil {
					effTurnID = firstNonEmpty(st.activeAttempt.turnID, st.activeAttempt.startTurnID)
				}
				alreadyTerminal := st.turnCanceled || st.killed ||
					(effTurnID != "" && (st.terminalTurns[effTurnID] || st.completedTurns[effTurnID])) ||
					(st.activeAttempt != nil && (st.activeAttempt.canceled || st.activeAttempt.eof || st.activeAttempt.tracker.SawTerminal()))
				if !alreadyTerminal {
					errClass, sig := classifyCodexError(rawErrMsg, false, "item_error")
					if effTurnID != "" && !st.startedTurns[effTurnID] {
						if st.startedTurns == nil {
							st.startedTurns = make(map[string]bool)
						}
						st.startedTurns[effTurnID] = true
						preEv := d.newCodexTurnEvent(tid, st.swarmID, st.memberName, effTurnID, harness.TurnEventTurnStarted)
						emitPreTurn = &preEv
					}
					itemID := firstNonEmpty(ti.ID, fmt.Sprintf("item-%d", len(st.items)))
					ev := d.newCodexTurnEvent(tid, st.swarmID, st.memberName, effTurnID, harness.TurnEventItemCompleted)
					ev.CallOrItemID = itemID
					ev.IsError = true
					ev.ErrorClass = errClass
					ev.Signal = sig
					emitItemErr = &ev
				}
			}
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()
		if emitPreTurn != nil {
			d.emitTurnEvent(*emitPreTurn)
		}
		if emitItemErr != nil {
			d.emitTurnEvent(*emitItemErr)
		}
		st.emitMu.Unlock()

	case "item/agentMessage/delta", "item/plan/delta":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		if tid == "" {
			return
		}
		itemID := firstNonEmpty(strVal(m["itemId"]), strVal(m["item_id"]))
		delta := strVal(m["delta"])
		kind := "agentMessage"
		if method == "item/plan/delta" {
			kind = "plan"
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		st.appendItemDelta(itemID, "assistant", kind, delta)
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

	case "item/commandExecution/outputDelta":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		if tid == "" {
			return
		}
		itemID := firstNonEmpty(strVal(m["itemId"]), strVal(m["item_id"]))
		delta := strVal(m["delta"])
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		st.appendItemDelta(itemID, "tool", "commandExecution", delta)
		st.updatedAt = nowStr
		d.threadsMu.Unlock()

	case "thread/tokenUsage/updated":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		if tid == "" {
			return
		}
		turnID := firstNonEmpty(strVal(m["turnId"]), strVal(m["turn_id"]))
		tu := jMap(m["tokenUsage"])
		if tu == nil {
			tu = jMap(m["token_usage"])
		}
		if tu == nil {
			tu = m
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		applyCodexTokenUsage(st, turnID, tu)
		st.updatedAt = nowStr
		d.threadsMu.Unlock()

	case "error":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		if tid == "" {
			return
		}
		turnID := firstNonEmpty(strVal(m["turnId"]), strVal(m["turn_id"]))
		errObj := jMap(m["error"])
		msg := firstNonEmpty(strVal(errObj["message"]), strVal(m["message"]))
		willRetry, _ := m["willRetry"].(bool)
		if willRetry {
			// Retried transient errors must not mark the turn terminal or emit
			// a premature PhaseFailed boundary.
			d.threadsMu.Lock()
			st := d.getOrCreateThreadLocked(tid)
			if msg != "" {
				st.lastError = msg
			}
			st.updatedAt = nowStr
			d.notifyStateChangedLocked()
			d.threadsMu.Unlock()
			return
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		d.threadsMu.Unlock()

		st.emitMu.Lock()
		d.threadsMu.Lock()
		if turnID != "" && (st.terminalTurns[turnID] || st.completedTurns[turnID]) {
			// Late or duplicate terminal error for an already-terminal turn:
			// never emit again and never disturb a newer active turn attempt.
			d.threadsMu.Unlock()
			st.emitMu.Unlock()
			return
		}
		var attempt *codexTurnAttempt
		if st.activeAttempt != nil && (turnID == "" || st.activeAttempt.turnID == "" || st.activeAttempt.turnID == turnID) {
			attempt = st.activeAttempt
		}
		effTurnID := firstNonEmpty(turnID, st.activeTurnID)
		if effTurnID == "" && attempt != nil {
			effTurnID = firstNonEmpty(attempt.turnID, attempt.startTurnID)
		}
		emitErr := false
		if !d.closed.Load() {
			if attempt != nil {
				if !attempt.canceled && !attempt.eof && attempt.tracker.MarkTerminal() {
					emitErr = st.markTurnTerminalLocked(effTurnID, true)
				}
			} else {
				emitErr = st.markTurnTerminalLocked(effTurnID, st.running)
			}
		}
		emitPreTurn := false
		if emitErr && effTurnID != "" {
			st.completedTurns[effTurnID] = true
			if !st.startedTurns[effTurnID] {
				if st.startedTurns == nil {
					st.startedTurns = make(map[string]bool)
				}
				st.startedTurns[effTurnID] = true
				emitPreTurn = true
			}
		}
		evSwarmID, evMemberName := st.swarmID, st.memberName
		d.threadsMu.Unlock()

		if emitPreTurn {
			d.emitTurnEvent(d.newCodexTurnEvent(tid, evSwarmID, evMemberName, effTurnID, harness.TurnEventTurnStarted))
		}
		if emitErr {
			errClass, sig := classifyCodexError(msg, false, "codex_error")
			ev := d.newCodexTurnEvent(tid, evSwarmID, evMemberName, effTurnID, harness.TurnEventError)
			ev.IsError = true
			ev.ErrorClass = errClass
			ev.Signal = sig
			d.emitTurnEvent(ev)
		}

		d.threadsMu.Lock()
		st = d.getOrCreateThreadLocked(tid)
		if msg != "" {
			st.lastError = msg
		}
		st.running = false
		st.status = "CASCADE_RUN_STATUS_IDLE"
		st.activeTurnID = ""
		if attempt != nil && st.activeAttempt == attempt {
			st.activeAttempt = nil
		}
		if effTurnID != "" {
			st.lastTurnID = firstNonEmpty(turnID, st.lastTurnID)
			st.completedTurns[effTurnID] = true
			st.terminalTurns[effTurnID] = true
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()
		st.emitMu.Unlock()
	}
}

func (d *Driver) handleServerRequest(rawID json.RawMessage, method string, params json.RawMessage) {
	if d == nil || d.closed.Load() {
		return
	}
	var m map[string]any
	if len(bytes.TrimSpace(params)) > 0 {
		_ = json.Unmarshal(params, &m)
	}
	if m == nil {
		m = map[string]any{}
	}

	threadID := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]), strVal(m["conversationId"]))
	turnID := firstNonEmpty(strVal(m["turnId"]), strVal(m["turn_id"]))

	switch method {
	case "item/commandExecution/requestApproval", "execCommandApproval",
		"item/fileChange/requestApproval", "applyPatchApproval":
		if threadID == "" {
			_ = d.rpc.Respond(context.Background(), rawID, map[string]any{"decision": approvalDecisionForMethod(method, false, "")}, nil)
			return
		}
		stepType := "CORTEX_STEP_TYPE_RUN_COMMAND"
		if strings.Contains(strings.ToLower(method), "filechange") || strings.Contains(strings.ToLower(method), "patch") {
			stepType = "CORTEX_STEP_TYPE_WRITE_TO_FILE"
		}
		permSpec := buildPermissionSpec(method, m)

		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(threadID)
		d.threadsMu.Unlock()

		st.emitMu.Lock()
		var emitEv *harness.DriverTurnEvent
		d.threadsMu.Lock()
		stepIdx := st.nextWaitStep
		st.nextWaitStep++
		effTurnID := firstNonEmpty(turnID, st.activeTurnID)
		if effTurnID == "" && st.activeAttempt != nil {
			effTurnID = firstNonEmpty(st.activeAttempt.turnID, st.activeAttempt.startTurnID)
		}
		ws := lsclient.WaitingStep{
			ConversationID: threadID,
			TrajectoryID:   effTurnID,
			StepIndex:      stepIdx,
			StepType:       stepType,
			Kind:           "permission",
			PermissionSpec: permSpec,
			RawStep:        m,
		}
		st.pendingReqs[stepIdx] = &pendingServerReq{
			rawID:       rawID,
			method:      method,
			threadID:    threadID,
			turnID:      ws.TrajectoryID,
			stepIndex:   stepIdx,
			waitingStep: ws,
		}
		alreadyTerminal := d.closed.Load() || st.turnCanceled || st.killed ||
			(effTurnID != "" && (st.terminalTurns[effTurnID] || st.completedTurns[effTurnID])) ||
			(st.activeAttempt != nil && (st.activeAttempt.canceled || st.activeAttempt.eof || st.activeAttempt.tracker.SawTerminal()))
		if !alreadyTerminal {
			ev := d.newCodexTurnEvent(threadID, st.swarmID, st.memberName, ws.TrajectoryID, harness.TurnEventRequestApproval)
			ev.CallOrItemID = firstNonEmpty(strVal(m["itemId"]), strVal(m["callId"]), fmt.Sprintf("step-%d", stepIdx))
			ev.Signal = "approval_required"
			emitEv = &ev
		}
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

		if emitEv != nil {
			d.emitTurnEvent(*emitEv)
		}
		st.emitMu.Unlock()

	case "item/tool/requestUserInput":
		if threadID == "" {
			_ = d.rpc.Respond(context.Background(), rawID, map[string]any{"answers": map[string]any{}}, nil)
			return
		}
		entries, qIDs := parseUserInputQuestions(m["questions"])
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(threadID)
		d.threadsMu.Unlock()

		st.emitMu.Lock()
		var emitEv *harness.DriverTurnEvent
		d.threadsMu.Lock()
		stepIdx := st.nextWaitStep
		st.nextWaitStep++
		effTurnID := firstNonEmpty(turnID, st.activeTurnID)
		if effTurnID == "" && st.activeAttempt != nil {
			effTurnID = firstNonEmpty(st.activeAttempt.turnID, st.activeAttempt.startTurnID)
		}
		ws := lsclient.WaitingStep{
			ConversationID: threadID,
			TrajectoryID:   effTurnID,
			StepIndex:      stepIdx,
			StepType:       "CORTEX_STEP_TYPE_ASK_USER",
			Kind:           "ask_question",
			Questions:      entries,
			RawStep:        m,
		}
		st.pendingReqs[stepIdx] = &pendingServerReq{
			rawID:       rawID,
			method:      method,
			threadID:    threadID,
			turnID:      ws.TrajectoryID,
			stepIndex:   stepIdx,
			waitingStep: ws,
			questionIDs: qIDs,
		}
		alreadyTerminal := d.closed.Load() || st.turnCanceled || st.killed ||
			(effTurnID != "" && (st.terminalTurns[effTurnID] || st.completedTurns[effTurnID])) ||
			(st.activeAttempt != nil && (st.activeAttempt.canceled || st.activeAttempt.eof || st.activeAttempt.tracker.SawTerminal()))
		if !alreadyTerminal {
			ev := d.newCodexTurnEvent(threadID, st.swarmID, st.memberName, ws.TrajectoryID, harness.TurnEventRequestUserInput)
			ev.CallOrItemID = firstNonEmpty(strVal(m["itemId"]), strVal(m["callId"]), fmt.Sprintf("step-%d", stepIdx))
			ev.Signal = "user_input_required"
			emitEv = &ev
		}
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

		if emitEv != nil {
			d.emitTurnEvent(*emitEv)
		}
		st.emitMu.Unlock()

	default:
		_ = d.rpc.Respond(context.Background(), rawID, nil, &rpcWireError{
			Code:    -32601,
			Message: fmt.Sprintf("codex driver: unsupported server request %q", method),
		})
	}
}

// --- Envelope & Payload Helpers ---

type threadWireObj struct {
	ID      string `json:"id"`
	Path    string `json:"path"`
	Rollout string `json:"rolloutPath"`
	Name    string `json:"name"`
	Title   string `json:"title"`
	Status  any    `json:"status"`
	Turns   []struct {
		ID     string                    `json:"id"`
		Status string                    `json:"status"`
		Error  *struct{ Message string } `json:"error"`
		Items  []map[string]any          `json:"items"`
	} `json:"turns"`
}

type threadResultEnvelope struct {
	Thread   *threadWireObj `json:"thread"`
	ThreadID string         `json:"threadId"`
	ID       string         `json:"id"`
	Path     string         `json:"path"`
	Name     string         `json:"name"`
}

func (e *threadResultEnvelope) extractThreadInfo() (id, path, name string) {
	if e == nil {
		return "", "", ""
	}
	if e.Thread != nil {
		id = e.Thread.ID
		path = firstNonEmpty(e.Thread.Path, e.Thread.Rollout)
		name = firstNonEmpty(e.Thread.Name, e.Thread.Title)
	}
	id = firstNonEmpty(id, e.ThreadID, e.ID)
	path = firstNonEmpty(path, e.Path)
	name = firstNonEmpty(name, e.Name)
	return id, path, name
}

func (d *Driver) applyThreadEnvelope(fallbackConvID string, env *threadResultEnvelope, markLoaded bool) {
	if env == nil {
		return
	}
	tid, path, name := env.extractThreadInfo()
	tid = firstNonEmpty(tid, fallbackConvID)
	if tid == "" {
		return
	}
	d.threadsMu.Lock()
	st := d.getOrCreateThreadLocked(tid)
	if markLoaded {
		st.loaded = true
	}
	st.rolloutPath = firstNonEmpty(path, st.rolloutPath)
	st.title = firstNonEmpty(name, st.title)
	if env.Thread != nil {
		st.applyWireThread(*env.Thread)
	}
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.threadsMu.Unlock()
}

func (st *threadState) applyWireThread(entry threadWireObj) {
	st.rolloutPath = firstNonEmpty(entry.Path, entry.Rollout, st.rolloutPath)
	st.title = firstNonEmpty(entry.Name, entry.Title, st.title)
	statusStr := strVal(entry.Status)
	if sm := jMap(entry.Status); sm != nil {
		statusStr = firstNonEmpty(strVal(sm["type"]), strVal(sm["status"]))
	}
	inFlightLocal := st.activeAttempt != nil && !st.activeAttempt.canceled && !st.activeAttempt.eof && !st.activeAttempt.tracker.SawTerminal()
	switch strings.ToLower(statusStr) {
	case "active", "running":
		st.running = true
		st.status = "CASCADE_RUN_STATUS_RUNNING"
	case "idle", "notloaded", "completed":
		if !inFlightLocal {
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
			st.activeTurnID = ""
		}
	}
	nowStr := time.Now().UTC().Format(time.RFC3339)
	for _, turn := range entry.Turns {
		lowTurnStatus := strings.ToLower(strings.TrimSpace(turn.Status))
		if turn.ID != "" {
			st.lastTurnID = turn.ID
		}
		if lowTurnStatus == "inprogress" || lowTurnStatus == "in_progress" || lowTurnStatus == "running" {
			if turn.ID != "" {
				st.activeTurnID = turn.ID
			}
			st.running = true
			st.status = "CASCADE_RUN_STATUS_RUNNING"
		}
		if turn.Error != nil && turn.Error.Message != "" {
			st.lastError = turn.Error.Message
		}
		for _, itemMap := range turn.Items {
			ti := transcriptItemFromCodexItem(itemMap, nowStr)
			st.upsertItem(ti)
			if ti.Role == "assistant" && ti.Text != "" {
				st.lastReply = ti.Text
			}
		}
	}
}

func transcriptItemFromCodexItem(m map[string]any, fallbackTS string) harness.TranscriptItem {
	kind := firstNonEmpty(strVal(m["type"]), strVal(m["kind"]))
	id := firstNonEmpty(strVal(m["id"]), strVal(m["callId"]), strVal(m["call_id"]))
	status := strVal(m["status"])
	ts := firstNonEmpty(strVal(m["timestamp"]), strVal(m["createdAt"]), fallbackTS)
	role := strVal(m["role"])
	toolName := firstNonEmpty(strVal(m["tool"]), strVal(m["toolName"]), strVal(m["name"]))
	var text string

	switch kind {
	case "userMessage", "user_message":
		role = firstNonEmpty(role, "user")
		text = extractCodexContentText(m["content"])
	case "agentMessage", "agent_message":
		role = firstNonEmpty(role, "assistant")
		text = firstNonEmpty(strVal(m["text"]), strVal(m["message"]), extractCodexContentText(m["content"]))
	case "commandExecution", "command_execution":
		role = firstNonEmpty(role, "tool")
		toolName = firstNonEmpty(toolName, "commandExecution")
		cmd := extractCommandString(m["command"])
		out := firstNonEmpty(strVal(m["aggregatedOutput"]), strVal(m["output"]))
		text = strings.TrimSpace(strings.TrimSpace(cmd + "\n" + out))
	case "fileChange", "file_change":
		role = firstNonEmpty(role, "tool")
		toolName = firstNonEmpty(toolName, "fileChange")
		text = firstNonEmpty(strVal(m["summary"]), strVal(m["text"]))
	case "mcpToolCall", "mcp_tool_call":
		role = firstNonEmpty(role, "tool")
		if srv := strVal(m["server"]); srv != "" && toolName != "" {
			toolName = srv + "." + toolName
		}
		text = firstNonEmpty(strVal(m["text"]), strVal(m["output"]))
	case "reasoning":
		role = firstNonEmpty(role, "assistant")
		text = firstNonEmpty(strVal(m["text"]), joinAnyStrings(m["summary"]), joinAnyStrings(m["content"]))
	default:
		text = firstNonEmpty(strVal(m["text"]), strVal(m["message"]), extractCodexContentText(m["content"]))
		if role == "" {
			role = inferCodexRole(kind)
		}
	}

	return harness.TranscriptItem{
		ID:        id,
		Role:      role,
		Kind:      kind,
		Text:      text,
		ToolName:  toolName,
		Status:    status,
		Timestamp: ts,
	}
}

func extractCodexContentText(raw any) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, el := range v {
			m := jMap(el)
			if m == nil {
				continue
			}
			if t := firstNonEmpty(strVal(m["text"]), strVal(m["message"]), strVal(m["path"])); t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func joinAnyStrings(raw any) string {
	arr, ok := raw.([]any)
	if !ok {
		return strVal(raw)
	}
	var parts []string
	for _, el := range arr {
		if s := strVal(el); s != "" {
			parts = append(parts, s)
		} else if m := jMap(el); m != nil {
			if s := firstNonEmpty(strVal(m["text"]), strVal(m["message"])); s != "" {
				parts = append(parts, s)
			}
		}
	}
	return strings.Join(parts, "\n")
}

func inferCodexRole(kind string) string {
	low := strings.ToLower(kind)
	switch {
	case strings.Contains(low, "user"):
		return "user"
	case strings.Contains(low, "agent") || strings.Contains(low, "assistant") || strings.Contains(low, "plan"):
		return "assistant"
	case strings.Contains(low, "tool") || strings.Contains(low, "command") || strings.Contains(low, "file"):
		return "tool"
	case strings.Contains(low, "error") || strings.Contains(low, "system"):
		return "system"
	default:
		return ""
	}
}

func applyCodexTokenUsage(st *threadState, turnID string, tu map[string]any) {
	readBreakdown := func(m map[string]any) lsclient.TokenUsage {
		if m == nil {
			return lsclient.TokenUsage{}
		}
		return lsclient.TokenUsage{
			InputTokens:     int64Val(m, "inputTokens", "input_tokens"),
			CacheReadTokens: int64Val(m, "cachedInputTokens", "cached_input_tokens", "cacheReadTokens", "cache_read_tokens"),
			OutputTokens:    int64Val(m, "outputTokens", "output_tokens"),
			ThinkingTokens:  int64Val(m, "reasoningOutputTokens", "reasoning_output_tokens", "thinkingTokens", "thinking_tokens"),
		}
	}

	if totMap := jMap(tu["total"]); totMap != nil {
		tot := readBreakdown(totMap)
		calls := st.usage.ModelCalls
		if turnID != "" {
			if _, seen := st.seenTurns[turnID]; !seen {
				st.seenTurns[turnID] = struct{}{}
				calls++
			}
		} else if tot.InputTokens > st.usage.InputTokens || tot.OutputTokens > st.usage.OutputTokens || calls == 0 {
			calls++
		}
		tot.ModelCalls = max(calls, 1)
		st.usage = tot
		return
	}

	if lastMap := jMap(tu["last"]); lastMap != nil {
		delta := readBreakdown(lastMap)
		delta.ModelCalls = 1
		st.usage.Add(delta)
		return
	}

	flat := readBreakdown(tu)
	if flat.InputTokens > 0 || flat.OutputTokens > 0 || flat.CacheReadTokens > 0 || flat.ThinkingTokens > 0 {
		flat.ModelCalls = 1
		st.usage.Add(flat)
	}
}

func buildPermissionSpec(method string, m map[string]any) map[string]any {
	spec := map[string]any{
		"method": method,
	}
	if cmd := extractCommandString(m["command"]); cmd != "" {
		spec["command"] = cmd
	}
	if cwd := strVal(m["cwd"]); cwd != "" {
		spec["cwd"] = cwd
	}
	if reason := strVal(m["reason"]); reason != "" {
		spec["reason"] = reason
	}
	if itemID := firstNonEmpty(strVal(m["itemId"]), strVal(m["callId"])); itemID != "" {
		spec["itemId"] = itemID
	}
	if grantRoot := strVal(m["grantRoot"]); grantRoot != "" {
		spec["grantRoot"] = grantRoot
	}
	if changes := m["fileChanges"]; changes != nil {
		spec["fileChanges"] = changes
	}
	return spec
}

func extractCommandString(raw any) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, el := range v {
			if s := strVal(el); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, " ")
	default:
		return ""
	}
}

func approvalDecisionForMethod(method string, allow bool, scope string) string {
	in := DefaultDecideCodexApprovalInput()
	in.Method = faritext.Exact(method)
	if allow {
		in.Allow = []uint16{1}
	}
	upScope := faritext.Substring(strings.ToUpper(scope))
	var result string
	for _, part := range faritext.Windows(upScope, 16) {
		in.Scope = part
		decision, err := DecideCodexApproval(in)
		if err != nil {
			return "decline"
		}
		result = decision
		if decision == "approved_for_session" || decision == "acceptForSession" {
			in.PriorSession = []uint16{1}
		}
	}
	return result
}

func parseUserInputQuestions(raw any) ([]lsclient.AskQuestionEntry, []string) {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil, nil
	}
	entries := make([]lsclient.AskQuestionEntry, 0, len(arr))
	qIDs := make([]string, 0, len(arr))
	for i, el := range arr {
		qm := jMap(el)
		if qm == nil {
			continue
		}
		qid := firstNonEmpty(strVal(qm["id"]), fmt.Sprintf("q_%d", i))
		qIDs = append(qIDs, qid)
		entry := lsclient.AskQuestionEntry{
			Question: firstNonEmpty(strVal(qm["question"]), strVal(qm["header"]), qid),
		}
		if opts, ok := qm["options"].([]any); ok {
			for j, optRaw := range opts {
				om := jMap(optRaw)
				if om == nil {
					continue
				}
				label := firstNonEmpty(strVal(om["label"]), strVal(om["text"]), strVal(om["id"]))
				desc := strVal(om["description"])
				text := label
				if desc != "" && desc != label {
					text = label + " — " + desc
				}
				id := firstNonEmpty(strVal(om["id"]), label, fmt.Sprintf("opt_%d", j))
				entry.Options = append(entry.Options, lsclient.AskQuestionOption{ID: id, Text: firstNonEmpty(text, id)})
			}
		}
		entries = append(entries, entry)
	}
	return entries, qIDs
}

func buildCodexUserInputAnswers(req *pendingServerReq, responses []lsclient.AskQuestionEntry) map[string]any {
	out := make(map[string]any, len(req.questionIDs))
	for i, qid := range req.questionIDs {
		var vals []string
		if i < len(responses) {
			r := responses[i]
			var optByID map[string]string
			if i < len(req.waitingStep.Questions) {
				optByID = make(map[string]string, len(req.waitingStep.Questions[i].Options))
				for _, opt := range req.waitingStep.Questions[i].Options {
					optByID[opt.ID] = opt.Text
				}
			}
			for _, sel := range r.SelectedOptionIDs {
				if lbl, ok := optByID[sel]; ok && lbl != "" {
					vals = append(vals, lbl)
				} else if strings.TrimSpace(sel) != "" {
					vals = append(vals, strings.TrimSpace(sel))
				}
			}
			if w := strings.TrimSpace(r.WriteInResponse); w != "" {
				vals = append(vals, w)
			}
		}
		if vals == nil {
			vals = []string{}
		}
		out[qid] = map[string]any{"answers": vals}
	}
	return out
}

func firstWorkspaceDir(uris []string, fallback string) string {
	for _, u := range uris {
		s := strings.TrimSpace(u)
		if s == "" {
			continue
		}
		s = strings.TrimPrefix(s, "file://")
		if s != "" {
			return s
		}
	}
	return strings.TrimSpace(fallback)
}

func int64Val(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return int64(n)
		case int64:
			return n
		case int:
			return int64(n)
		case json.Number:
			if parsed, err := n.Int64(); err == nil {
				return parsed
			}
		case string:
			if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil {
				return parsed
			}
		}
	}
	return 0
}

func normalizeCodexTurnStatus(raw string, hasErr bool) string {
	low := strings.ToLower(strings.TrimSpace(raw))
	switch low {
	case "", "completed", "ok", "succeeded":
		if hasErr {
			return "failed"
		}
		return "completed"
	case "failed", "error", "errored", "timed_out", "timeout", "incomplete", "rejected", "declined", "denied":
		return "failed"
	case "interrupted", "cancelled", "canceled", "aborted", "stopped":
		return "interrupted"
	default:
		if hasErr {
			return "failed"
		}
		// Never coerce unrecognized non-success statuses to "completed":
		// preserve a sanitized lowercase token so CodexAdapter rejects it
		// via ErrUnsupportedRawEvent without leaking arbitrary raw text.
		return sanitizeCodexTurnStatusToken(low)
	}
}

func sanitizeCodexTurnStatusToken(low string) string {
	if low == "" || len(low) > 32 {
		return "unknown"
	}
	for i := 0; i < len(low); i++ {
		c := low[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return "unknown"
		}
	}
	return low
}

func codexItemErrorDetails(itemMap map[string]any, ti harness.TranscriptItem) (bool, string) {
	if itemMap == nil {
		return false, ""
	}
	lowStatus := strings.ToLower(strings.TrimSpace(ti.Status))
	isErr := lowStatus == "error" || lowStatus == "failed" || lowStatus == "declined" || lowStatus == "denied"
	var rawMsg string
	if b, ok := itemMap["isError"].(bool); ok && b {
		isErr = true
	}
	if b, ok := itemMap["is_error"].(bool); ok && b {
		isErr = true
	}
	if errObj := jMap(itemMap["error"]); errObj != nil {
		isErr = true
		rawMsg = firstNonEmpty(strVal(errObj["message"]), strVal(errObj["additionalDetails"]))
	} else if errStr := strVal(itemMap["error"]); errStr != "" {
		isErr = true
		rawMsg = errStr
	}
	lowKind := strings.ToLower(strings.TrimSpace(ti.Kind))
	if lowKind == "commandexecution" || lowKind == "command_execution" {
		if ec, ok := int64ValOK(itemMap, "exitCode", "exit_code"); ok && ec != 0 {
			isErr = true
		}
	}
	if !isErr {
		return false, ""
	}
	return true, firstNonEmpty(rawMsg, ti.Status)
}

func int64ValOK(m map[string]any, keys ...string) (int64, bool) {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return int64(n), true
		case int64:
			return n, true
		case int:
			return int64(n), true
		case json.Number:
			if parsed, err := n.Int64(); err == nil {
				return parsed, true
			}
		case string:
			if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil {
				return parsed, true
			}
		}
	}
	return 0, false
}

func parseSwarmMemberTags(tags []string) (swarmID, memberName string) {
	return harness.ParseSwarmMemberTags(tags)
}

func jMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func strVal(v any) string       { s, _ := v.(string); return strings.TrimSpace(s) }

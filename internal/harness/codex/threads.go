package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	maxRolloutBytes = 128 << 20 // 128 MiB ceiling matching swarm transcript archival
)

type pendingServerReq struct {
	rawID       json.RawMessage
	method      string
	threadID    string
	turnID      string
	stepIndex   uint32
	waitingStep lsclient.WaitingStep
	questionIDs []string
}

type threadState struct {
	id          string
	title       string
	agentName   string
	model       string
	effort      string
	rolloutPath string
	parentID    string
	rootID      string

	status       string
	loaded       bool
	running      bool
	killed       bool
	activeTurnID string
	lastReply    string
	lastError    string
	updatedAt    string

	stepCount    uint32
	nextWaitStep uint32
	items        []harness.TranscriptItem
	itemIndex    map[string]int

	usage          lsclient.TokenUsage
	seenTurns      map[string]struct{}
	completedTurns map[string]bool
	pendingReqs    map[uint32]*pendingServerReq
}

func (d *Driver) getOrCreateThreadLocked(threadID string) *threadState {
	if d.threads == nil {
		d.threads = make(map[string]*threadState)
	}
	st, ok := d.threads[threadID]
	if !ok {
		st = &threadState{
			id:             threadID,
			status:         "CASCADE_RUN_STATUS_IDLE",
			nextWaitStep:   1,
			itemIndex:      make(map[string]int),
			seenTurns:      make(map[string]struct{}),
			completedTurns: make(map[string]bool),
			pendingReqs:    make(map[uint32]*pendingServerReq),
		}
		d.threads[threadID] = st
	}
	return st
}

func (d *Driver) notifyStateChangedLocked() {
	if d.stateCh != nil {
		close(d.stateCh)
	}
	d.stateCh = make(chan struct{})
}

func (st *threadState) upsertItem(item harness.TranscriptItem) {
	if item.ID == "" {
		item.ID = "item-" + strconv.Itoa(len(st.items)+1)
	}
	if item.Role == "user" && !strings.HasPrefix(item.ID, "user-") && item.Text != "" {
		for i := len(st.items) - 1; i >= 0; i-- {
			if strings.HasPrefix(st.items[i].ID, "user-") && st.items[i].Role == "user" && st.items[i].Text == item.Text {
				delete(st.itemIndex, st.items[i].ID)
				st.items[i].ID = item.ID
				st.itemIndex[item.ID] = i
				break
			}
		}
	}
	if idx, ok := st.itemIndex[item.ID]; ok && idx >= 0 && idx < len(st.items) {
		prev := st.items[idx]
		if item.Role == "" {
			item.Role = prev.Role
		}
		if item.Kind == "" {
			item.Kind = prev.Kind
		}
		if item.Text == "" {
			item.Text = prev.Text
		}
		if item.ToolName == "" {
			item.ToolName = prev.ToolName
		}
		if item.Status == "" {
			item.Status = prev.Status
		}
		if item.Timestamp == "" {
			item.Timestamp = prev.Timestamp
		}
		st.items[idx] = item
		return
	}
	st.itemIndex[item.ID] = len(st.items)
	st.items = append(st.items, item)
	st.stepCount = max(st.stepCount, uint32(len(st.items)))
}

func (st *threadState) appendItemDelta(itemID, role, kind, delta string) {
	if delta == "" {
		return
	}
	if itemID == "" {
		itemID = "stream-" + firstNonEmpty(st.activeTurnID, "current")
	}
	if idx, ok := st.itemIndex[itemID]; ok && idx >= 0 && idx < len(st.items) {
		st.items[idx].Text += delta
		if st.items[idx].Role == "assistant" {
			st.lastReply = st.items[idx].Text
		}
		return
	}
	item := harness.TranscriptItem{
		ID:        itemID,
		Role:      firstNonEmpty(role, "assistant"),
		Kind:      firstNonEmpty(kind, "agentMessage"),
		Text:      delta,
		Status:    "inProgress",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}
	st.upsertItem(item)
	if item.Role == "assistant" {
		st.lastReply = item.Text
	}
}

func (st *threadState) waitingStepsSlice() []lsclient.WaitingStep {
	if len(st.pendingReqs) == 0 {
		return nil
	}
	keys := make([]uint32, 0, len(st.pendingReqs))
	for k := range st.pendingReqs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]lsclient.WaitingStep, 0, len(keys))
	for _, k := range keys {
		out = append(out, st.pendingReqs[k].waitingStep)
	}
	return out
}

func (st *threadState) toSummary() lsclient.TrajectorySummary {
	ws := st.waitingStepsSlice()
	return lsclient.TrajectorySummary{
		CascadeID:            st.id,
		TrajectoryID:         st.activeTurnID,
		Status:               st.status,
		ParentConversationID: st.parentID,
		RootConversationID:   firstNonEmpty(st.rootID, st.parentID),
		StepCount:            max(st.stepCount, uint32(len(st.items))),
		NotFullyIdle:         st.running || len(ws) > 0,
		Killed:               st.killed,
		WaitingSteps:         ws,
	}
}

// --- lsclient.API Thread & Turn Methods ---

// StartCascade starts a new Codex thread (`thread/start`), or forks an existing
// thread (`thread/fork`) with automatic fallback to `thread/start`.
func (d *Driver) StartCascade(ctx context.Context, params lsclient.StartCascadeParams) (string, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return "", err
	}
	ctx = normalizeCtx(ctx)

	model, effort := ParseModelAndEffort(params.RequestedModel)
	cwd := firstWorkspaceDir(params.WorkspaceURIs, d.cfg.WorkspaceDir)
	devInst := d.resolveAgentInstructions(params.AgentName)

	startReq := map[string]any{}
	if model != "" {
		startReq["model"] = model
	}
	if cwd != "" {
		startReq["cwd"] = cwd
	}
	if ap := strings.TrimSpace(d.cfg.ApprovalPolicy); ap != "" {
		startReq["approvalPolicy"] = ap
	}
	if devInst != "" {
		startReq["developerInstructions"] = devInst
	}
	if mcpURL := strings.TrimSpace(d.cfg.MCPURL); mcpURL != "" {
		mcpSrv := map[string]any{
			"url": mcpURL,
		}
		if scope := harness.FariTaskScope(params.Tags); scope != "" {
			// Remote runs never inherit the sidecar bearer or a local
			// member header, even when both hosts use the same names.
			tok, err := d.cfg.FariTaskToken(scope)
			if err != nil {
				return "", err
			}
			mcpSrv["http_headers"] = map[string]string{"X-Nectere-Exec-Token": tok}
		} else if tok := strings.TrimSpace(d.cfg.AuthToken); tok != "" {
			hdrs := map[string]string{
				"X-Sidecar-Token": tok,
			}
			if !harness.RemoteOnly(params.Tags) {
				if swarmID, memberName := parseSwarmMemberTags(params.Tags); swarmID != "" && memberName != "" {
					// SECURITY: the member-header signature MUST be made with the
					// daemon HMAC key. Falling back to the sidecar token would let
					// any holder of that bearer token sign a header for ANY member
					// of the swarm (the sidecar token is distributed to every
					// worker). The server no longer accepts the sidecar token as
					// a member-header signing key, so omit the header entirely
					// when no HMAC key is configured rather than sending a
					// signature the server will reject.
					signKey, _ := d.cfg.Options["hmac_key"].(string)
					signKey = strings.TrimSpace(signKey)
					if signKey != "" {
						hdrs["X-Nectere-Swarm-ID"] = swarmID
						hdrs["X-Nectere-Member"] = memberName
						hdrs["X-Nectere-Member-Sig"] = activeconv.SignCaller(signKey, swarmID+":"+memberName, 0, "mcp_member_header")
					}
				}
			}
			mcpSrv["http_headers"] = hdrs
		}
		startReq["config"] = map[string]any{
			"mcp_servers": map[string]any{
				"nectere": mcpSrv,
			},
		}
	}

	var resp threadResultEnvelope
	forkedFrom := ""
	if forkID := strings.TrimSpace(params.ForkFromID); forkID != "" {
		forkReq := map[string]any{"threadId": forkID}
		for k, v := range startReq {
			forkReq[k] = v
		}
		err = rpc.Call(ctx, "thread/fork", forkReq, &resp)
		if err == nil {
			forkedFrom = forkID
		} else {
			if d.handleRPCError("thread/fork", err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return "", err
			}
			// Fallback to fresh thread/start when thread/fork is unsupported or fork source missing.
			resp = threadResultEnvelope{}
			err = rpc.Call(ctx, "thread/start", startReq, &resp)
		}
	} else {
		err = rpc.Call(ctx, "thread/start", startReq, &resp)
	}
	if err != nil {
		d.handleRPCError("thread/start", err)
		return "", err
	}

	tid, rolloutPath, name := resp.extractThreadInfo()
	if tid == "" {
		return "", errors.New("codex: thread/start returned empty thread id")
	}

	d.threadsMu.Lock()
	st := d.getOrCreateThreadLocked(tid)
	st.loaded = true
	st.model = firstNonEmpty(model, st.model)
	st.effort = firstNonEmpty(effort, st.effort)
	st.agentName = firstNonEmpty(params.AgentName, st.agentName)
	st.rolloutPath = firstNonEmpty(rolloutPath, st.rolloutPath)
	st.title = firstNonEmpty(params.Title, name, st.title)
	if forkedFrom != "" {
		st.parentID = forkedFrom
		if parent, ok := d.threads[forkedFrom]; ok {
			st.rootID = firstNonEmpty(parent.rootID, forkedFrom)
		} else {
			st.rootID = forkedFrom
		}
	}
	st.updatedAt = time.Now().UTC().Format(time.RFC3339)
	d.notifyStateChangedLocked()
	d.threadsMu.Unlock()

	if title := strings.TrimSpace(params.Title); title != "" {
		_ = rpc.Call(ctx, "thread/name/set", map[string]any{
			"threadId": tid,
			"name":     title,
		}, nil)
	}
	return tid, nil
}

// SendUserCascadeMessage ensures the target thread is resumed (`thread/resume`
// if not yet active in this driver) and starts a turn via `turn/start`.
func (d *Driver) SendUserCascadeMessage(ctx context.Context, params lsclient.SendMessageParams) error {
	rpc, err := d.liveRPC()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(params.CascadeID)
	if convID == "" {
		return errors.New("codex: cascadeId is required")
	}

	d.threadsMu.Lock()
	st := d.threads[convID]
	alreadyLoaded := st != nil && st.loaded
	threadModel, threadEffort := "", ""
	if st != nil {
		threadModel, threadEffort = st.model, st.effort
	}
	d.threadsMu.Unlock()

	if !alreadyLoaded {
		var resResp threadResultEnvelope
		resErr := rpc.Call(ctx, "thread/resume", map[string]any{"threadId": convID}, &resResp)
		if resErr != nil {
			if d.handleRPCError("thread/resume", resErr) || errors.Is(resErr, context.Canceled) || errors.Is(resErr, context.DeadlineExceeded) {
				return resErr
			}
			if !isMethodNotFoundErr(resErr) {
				return resErr
			}
		} else {
			d.applyThreadEnvelope(convID, &resResp, true)
		}
	}

	promptText := params.Prompt
	if trimmed := strings.TrimSpace(promptText); params.Swarm && !strings.HasPrefix(trimmed, "/swarm") {
		promptText = "/swarm " + trimmed
	}

	model, effort := ParseModelAndEffort(params.PlanModel)
	if model == "" {
		model = threadModel
	}
	if effort == "" && model == threadModel {
		effort = threadEffort
	}

	turnReq := map[string]any{
		"threadId": convID,
		"input":    []map[string]any{{"type": "text", "text": promptText}},
	}
	if model != "" {
		turnReq["model"] = model
	}
	if effort != "" {
		turnReq["effort"] = effort
	}

	// Register optimistic running state and user message BEFORE RPC send so
	// immediate turn/started, item/*, or turn/completed notifications cannot
	// race ahead of the user item or have st.running clobbered after completion.
	nowStr := time.Now().UTC().Format(time.RFC3339)
	d.threadsMu.Lock()
	st = d.getOrCreateThreadLocked(convID)
	prevRunning, prevStatus := st.running, st.status
	st.loaded = true
	st.running = true
	st.killed = false
	st.status = "CASCADE_RUN_STATUS_RUNNING"
	st.lastError = ""
	st.updatedAt = nowStr
	userID := firstNonEmpty(params.ClientMessageID, "user-"+strconv.Itoa(len(st.items)+1))
	st.upsertItem(harness.TranscriptItem{
		ID:        userID,
		Role:      "user",
		Kind:      "userMessage",
		Text:      promptText,
		Status:    "completed",
		Timestamp: nowStr,
	})
	d.notifyStateChangedLocked()
	d.threadsMu.Unlock()

	var turnResp struct {
		Turn struct {
			ID string `json:"id"`
		} `json:"turn"`
		TurnID string `json:"turnId"`
		ID     string `json:"id"`
	}
	if err := rpc.Call(ctx, "turn/start", turnReq, &turnResp); err != nil {
		d.handleRPCError("turn/start", err)
		d.threadsMu.Lock()
		if cur := d.threads[convID]; cur != nil {
			cur.running = prevRunning
			cur.status = prevStatus
			if idx, ok := cur.itemIndex[userID]; ok && idx == len(cur.items)-1 {
				cur.items = cur.items[:idx]
				delete(cur.itemIndex, userID)
			}
			d.notifyStateChangedLocked()
		}
		d.threadsMu.Unlock()
		return err
	}
	turnID := firstNonEmpty(turnResp.Turn.ID, turnResp.TurnID, turnResp.ID)

	d.threadsMu.Lock()
	if cur := d.threads[convID]; cur != nil {
		if model != "" {
			cur.model, cur.effort = model, effort
		}
		if turnID != "" && !cur.completedTurns[turnID] {
			cur.activeTurnID = turnID
			d.notifyStateChangedLocked()
		}
	}
	d.threadsMu.Unlock()
	return nil
}

// WaitForConversationFullyIdle blocks event-driven on streaming turn/thread
// notifications until cascadeID becomes idle (or errors when returnOnError=true).
func (d *Driver) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return false, err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return false, errors.New("codex: cascadeId is required")
	}

	d.threadsMu.Lock()
	_, known := d.threads[convID]
	d.threadsMu.Unlock()
	if !known {
		_, _ = d.fetchThreadRead(ctx, rpc, convID, false)
	}

	for {
		d.threadsMu.Lock()
		if d.closed.Load() {
			d.threadsMu.Unlock()
			return false, ErrClosed
		}
		st := d.threads[convID]
		ch := d.stateCh
		idle := st == nil || !st.running || (returnOnError && st.lastError != "")
		d.threadsMu.Unlock()

		if idle {
			return false, nil
		}

		select {
		case <-ch:
		case <-rpc.doneCh:
			return false, ErrClosed
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// GetAllCascadeTrajectories returns tracked thread summaries, querying
// `thread/list` on first access when no threads are cached locally yet.
func (d *Driver) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return nil, err
	}
	d.threadsMu.Lock()
	count := len(d.threads)
	if count > 0 {
		out := make(map[string]lsclient.TrajectorySummary, count)
		for cid, st := range d.threads {
			out[cid] = st.toSummary()
		}
		d.threadsMu.Unlock()
		return out, nil
	}
	d.threadsMu.Unlock()

	return d.refreshThreadsList(normalizeCtx(ctx), rpc)
}

// GetAllCascadeTrajectoriesFresh queries `thread/list` and merges live local state.
func (d *Driver) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return nil, err
	}
	return d.refreshThreadsList(normalizeCtx(ctx), rpc)
}

func (d *Driver) refreshThreadsList(ctx context.Context, rpc *rpcClient) (map[string]lsclient.TrajectorySummary, error) {
	var resp struct {
		Data    []json.RawMessage `json:"data"`
		Threads []json.RawMessage `json:"threads"`
	}
	err := rpc.Call(ctx, "thread/list", map[string]any{"limit": 100}, &resp)
	if err != nil {
		if d.handleRPCError("thread/list", err) {
			return nil, err
		}
		if !isMethodNotFoundErr(err) {
			return nil, err
		}
	}
	rawThreads := resp.Data
	if len(rawThreads) == 0 {
		rawThreads = resp.Threads
	}

	d.threadsMu.Lock()
	for _, raw := range rawThreads {
		var entry threadWireObj
		if json.Unmarshal(raw, &entry) != nil || strings.TrimSpace(entry.ID) == "" {
			continue
		}
		st := d.getOrCreateThreadLocked(entry.ID)
		st.applyWireThread(entry)
	}
	out := make(map[string]lsclient.TrajectorySummary, len(d.threads))
	for cid, st := range d.threads {
		out[cid] = st.toSummary()
	}
	d.threadsMu.Unlock()
	return out, nil
}

// GetCascadeTrajectory returns a normalized snapshot for cascadeID by querying
// `thread/read` and merging local streaming items and pending interactions.
func (d *Driver) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*lsclient.TrajectorySnapshot, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return nil, err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return nil, errors.New("codex: cascadeId is required")
	}

	readErr := d.hydrateFromThreadRead(ctx, rpc, convID)

	d.threadsMu.Lock()
	st, ok := d.threads[convID]
	if !ok {
		d.threadsMu.Unlock()
		if readErr != nil {
			return nil, readErr
		}
		return nil, fmt.Errorf("codex: thread %q not found", convID)
	}
	snap := &lsclient.TrajectorySnapshot{
		CascadeID:    st.id,
		TrajectoryID: st.activeTurnID,
		Status:       st.status,
		LastReply:    st.lastReply,
		LastError:    st.lastError,
		StepCount:    int32(max(st.stepCount, uint32(len(st.items)))),
		WaitingSteps: st.waitingStepsSlice(),
	}
	d.threadsMu.Unlock()
	return snap, nil
}

func (d *Driver) fetchThreadRead(ctx context.Context, rpc *rpcClient, convID string, includeTurns bool) (*threadResultEnvelope, error) {
	var resp threadResultEnvelope
	err := rpc.Call(ctx, "thread/read", map[string]any{
		"threadId":     convID,
		"includeTurns": includeTurns,
	}, &resp)
	if err != nil {
		d.handleRPCError("thread/read", err)
		return nil, err
	}
	d.applyThreadEnvelope(convID, &resp, false)
	return &resp, nil
}

func (d *Driver) hydrateFromThreadRead(ctx context.Context, rpc *rpcClient, convID string) error {
	_, err := d.fetchThreadRead(ctx, rpc, convID, true)
	if err != nil && !isMethodNotFoundErr(err) {
		return err
	}
	return nil
}

// HandlePermission answers a pending Codex server-initiated approval request
// (`item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, etc.).
func (d *Driver) HandlePermission(ctx context.Context, cascadeID, _ string, stepIndex uint32, allow bool, scope, _ string) error {
	rpc, err := d.liveRPC()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)

	d.threadsMu.Lock()
	st := d.threads[convID]
	var req *pendingServerReq
	if st != nil {
		req = st.pendingReqs[stepIndex]
		if req != nil {
			delete(st.pendingReqs, stepIndex)
			d.notifyStateChangedLocked()
		}
	}
	d.threadsMu.Unlock()

	if req == nil {
		return fmt.Errorf("codex: pending permission request step %d not found for %q", stepIndex, convID)
	}

	decision := approvalDecisionForMethod(req.method, allow, scope)
	if err := rpc.Respond(ctx, req.rawID, map[string]any{"decision": decision}, nil); err != nil {
		d.threadsMu.Lock()
		if cur := d.threads[convID]; cur != nil {
			cur.pendingReqs[stepIndex] = req
		}
		d.threadsMu.Unlock()
		return err
	}
	return nil
}

// HandleAskQuestion answers a pending Codex `item/tool/requestUserInput` server request.
func (d *Driver) HandleAskQuestion(ctx context.Context, cascadeID, _ string, stepIndex uint32, responses []lsclient.AskQuestionEntry) error {
	rpc, err := d.liveRPC()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)

	d.threadsMu.Lock()
	st := d.threads[convID]
	var req *pendingServerReq
	if st != nil {
		req = st.pendingReqs[stepIndex]
		if req != nil {
			delete(st.pendingReqs, stepIndex)
			d.notifyStateChangedLocked()
		}
	}
	d.threadsMu.Unlock()

	if req == nil {
		return fmt.Errorf("codex: pending user-input request step %d not found for %q", stepIndex, convID)
	}

	answers := buildCodexUserInputAnswers(req, responses)
	if err := rpc.Respond(ctx, req.rawID, map[string]any{"answers": answers}, nil); err != nil {
		d.threadsMu.Lock()
		if cur := d.threads[convID]; cur != nil {
			cur.pendingReqs[stepIndex] = req
		}
		d.threadsMu.Unlock()
		return err
	}
	return nil
}

// CancelCascadeInvocation interrupts the active turn via `turn/interrupt` and
// cancels any pending server-initiated interaction requests.
func (d *Driver) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	rpc, err := d.liveRPC()
	if err != nil {
		return err
	}
	ctx = normalizeCtx(ctx)
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return errors.New("codex: cascadeId is required")
	}

	d.threadsMu.Lock()
	var turnID string
	if st := d.threads[convID]; st != nil {
		turnID = st.activeTurnID
	}
	d.threadsMu.Unlock()

	if turnID == "" {
		if env, rerr := d.fetchThreadRead(ctx, rpc, convID, true); rerr == nil && env != nil {
			d.threadsMu.Lock()
			if st := d.threads[convID]; st != nil {
				turnID = st.activeTurnID
			}
			d.threadsMu.Unlock()
		}
	}

	req := map[string]any{"threadId": convID}
	if turnID != "" {
		req["turnId"] = turnID
	}
	if err := rpc.Call(ctx, "turn/interrupt", req, nil); err != nil {
		if !isMethodNotFoundErr(err) {
			d.handleRPCError("turn/interrupt", err)
			return err
		}
	}

	d.threadsMu.Lock()
	st := d.getOrCreateThreadLocked(convID)
	st.running = false
	st.killed = killBackgroundTasks
	st.status = "CASCADE_RUN_STATUS_IDLE"
	pending := make([]*pendingServerReq, 0, len(st.pendingReqs))
	for _, pr := range st.pendingReqs {
		pending = append(pending, pr)
	}
	st.pendingReqs = make(map[uint32]*pendingServerReq)
	d.notifyStateChangedLocked()
	d.threadsMu.Unlock()

	for _, pr := range pending {
		if pr.waitingStep.Kind == "permission" {
			_ = rpc.Respond(ctx, pr.rawID, map[string]any{"decision": approvalDecisionForMethod(pr.method, false, "")}, nil)
		} else {
			_ = rpc.Respond(ctx, pr.rawID, nil, &rpcWireError{Code: -32000, Message: "turn interrupted"})
		}
	}
	return nil
}

// GetCascadeTokenUsage returns aggregated token counters for cascadeID.
func (d *Driver) GetCascadeTokenUsage(ctx context.Context, cascadeID string) (*lsclient.TokenUsage, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	convID := strings.TrimSpace(cascadeID)
	if convID == "" {
		return &lsclient.TokenUsage{}, nil
	}

	d.threadsMu.Lock()
	st, ok := d.threads[convID]
	if ok && (st.usage.ModelCalls > 0 || st.usage.InputTokens > 0 || st.usage.OutputTokens > 0) {
		cp := st.usage
		d.threadsMu.Unlock()
		return &cp, nil
	}
	d.threadsMu.Unlock()

	if d.rpc == nil {
		return nil, ErrOffline
	}
	_ = d.hydrateFromThreadRead(normalizeCtx(ctx), d.rpc, convID)

	d.threadsMu.Lock()
	defer d.threadsMu.Unlock()
	if st, ok := d.threads[convID]; ok {
		cp := st.usage
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

// GetTranscript implements harness.TranscriptProvider using in-memory tracked
// items, live `thread/read` hydration, and Codex rollout JSONL files on disk.
func (d *Driver) GetTranscript(ctx context.Context, conversationID string) (*harness.Transcript, error) {
	if d == nil {
		return nil, ErrOffline
	}
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	convID := strings.TrimSpace(conversationID)
	if convID == "" {
		return nil, errors.New("codex: conversation_id is required")
	}
	if convID == "." || convID == ".." || strings.ContainsAny(convID, "/\\\x00") {
		return nil, fmt.Errorf("codex: invalid conversation_id %q", conversationID)
	}

	d.threadsMu.Lock()
	st := d.threads[convID]
	var memItems []harness.TranscriptItem
	var rolloutPath, title, status, updatedAt string
	if st != nil {
		memItems = slices.Clone(st.items)
		rolloutPath = st.rolloutPath
		title = st.title
		status = st.status
		updatedAt = st.updatedAt
	}
	d.threadsMu.Unlock()

	if d.rpc != nil && (len(memItems) == 0 || rolloutPath == "") {
		_ = d.hydrateFromThreadRead(normalizeCtx(ctx), d.rpc, convID)
		d.threadsMu.Lock()
		if st = d.threads[convID]; st != nil {
			if len(st.items) > len(memItems) {
				memItems = slices.Clone(st.items)
			}
			rolloutPath = firstNonEmpty(rolloutPath, st.rolloutPath)
			title = firstNonEmpty(title, st.title)
			status = firstNonEmpty(status, st.status)
			updatedAt = firstNonEmpty(updatedAt, st.updatedAt)
		}
		d.threadsMu.Unlock()
	}

	if len(memItems) > 0 {
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         harness.HostCodex,
			Title:          title,
			Status:         firstNonEmpty(status, "recorded"),
			UpdatedAt:      updatedAt,
			Items:          memItems,
		}, nil
	}

	if rolloutPath == "" {
		rolloutPath = d.findRolloutFile(convID)
	}
	if rolloutPath != "" {
		items, modAt, err := readRolloutTranscript(rolloutPath)
		if err != nil {
			return nil, err
		}
		if items == nil {
			items = []harness.TranscriptItem{}
		}
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         harness.HostCodex,
			Title:          title,
			Status:         firstNonEmpty(status, "recorded"),
			UpdatedAt:      firstNonEmpty(updatedAt, modAt),
			Items:          items,
		}, nil
	}

	if st != nil {
		return &harness.Transcript{
			ConversationID: convID,
			Driver:         harness.HostCodex,
			Title:          title,
			Status:         firstNonEmpty(status, "idle"),
			UpdatedAt:      updatedAt,
			Items:          []harness.TranscriptItem{},
		}, nil
	}

	return nil, fmt.Errorf("codex: transcript for %q: %w", convID, os.ErrNotExist)
}

func (d *Driver) findRolloutFile(convID string) string {
	var roots []string
	if ch, ok := d.cfg.LookupEnv("CODEX_HOME"); ok && strings.TrimSpace(ch) != "" {
		roots = append(roots, filepath.Join(strings.TrimSpace(ch), "sessions"))
	}
	if strings.TrimSpace(d.cfg.DataDir) != "" {
		roots = append(roots, filepath.Join(d.cfg.DataDir, "sessions"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		roots = append(roots, filepath.Join(home, ".codex", "sessions"))
	}
	for _, root := range roots {
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			continue
		}
		var found string
		_ = filepath.WalkDir(root, func(p string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil || entry.IsDir() {
				return nil
			}
			name := entry.Name()
			if strings.HasSuffix(name, ".jsonl") && strings.Contains(name, convID) {
				found = p
				return filepath.SkipAll
			}
			return nil
		})
		if found != "" {
			return found
		}
	}
	return ""
}

func readRolloutTranscript(path string) ([]harness.TranscriptItem, string, error) {
	clean := filepath.Clean(strings.TrimSpace(path))
	info, err := os.Lstat(clean)
	if err != nil {
		return nil, "", fmt.Errorf("codex: stat rollout %q: %w", clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, "", fmt.Errorf("codex: refusing symlink rollout %q", clean)
	}
	if !info.Mode().IsRegular() {
		return nil, "", fmt.Errorf("codex: rollout %q is not a regular file", clean)
	}
	f, err := os.Open(clean)
	if err != nil {
		return nil, "", fmt.Errorf("codex: open rollout %q: %w", clean, err)
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, maxRolloutBytes+1))
	if err != nil {
		return nil, "", fmt.Errorf("codex: read rollout %q: %w", clean, err)
	}
	if len(raw) > maxRolloutBytes {
		raw = raw[:maxRolloutBytes]
		if nl := bytes.LastIndexByte(raw, '\n'); nl >= 0 {
			raw = raw[:nl+1]
		}
	}
	return harness.ParseTranscriptJSONL(raw), info.ModTime().UTC().Format(time.RFC3339), nil
}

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
	remoteOnlyTag   = "nectere-remote-only"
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
		if tok := strings.TrimSpace(d.cfg.AuthToken); tok != "" {
			hdrs := map[string]string{
				"X-Sidecar-Token": tok,
			}
			if !hasRemoteOnlyTag(params.Tags) {
				if swarmID, memberName := parseSwarmMemberTags(params.Tags); swarmID != "" && memberName != "" {
					signKey := tok
					if hk, ok := d.cfg.Options["hmac_key"].(string); ok && strings.TrimSpace(hk) != "" {
						signKey = strings.TrimSpace(hk)
					}
					hdrs["X-Nectere-Swarm-ID"] = swarmID
					hdrs["X-Nectere-Member"] = memberName
					hdrs["X-Nectere-Member-Sig"] = activeconv.SignCaller(signKey, swarmID+":"+memberName, 0, "mcp_member_header")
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

// --- Notification & Server-Initiated Request Dispatch ---

func (d *Driver) handleNotification(method string, params json.RawMessage) {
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
			st.loaded = true
			st.rolloutPath = firstNonEmpty(strVal(th["path"]), st.rolloutPath)
			st.title = firstNonEmpty(strVal(th["name"]), st.title)
			st.updatedAt = nowStr
			d.notifyStateChangedLocked()
			d.threadsMu.Unlock()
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
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		switch strings.ToLower(statusType) {
		case "active", "running":
			st.running = true
			st.status = "CASCADE_RUN_STATUS_RUNNING"
		case "idle", "notloaded":
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
		case "systemerror", "error":
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

	case "turn/started":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		turn := jMap(m["turn"])
		turnID := firstNonEmpty(strVal(turn["id"]), strVal(m["turnId"]), strVal(m["turn_id"]))
		if tid == "" {
			return
		}
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		st.running = true
		st.status = "CASCADE_RUN_STATUS_RUNNING"
		if turnID != "" {
			st.activeTurnID = turnID
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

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
		st.running = false
		st.status = "CASCADE_RUN_STATUS_IDLE"
		if turnID != "" {
			st.activeTurnID = turnID
			st.completedTurns[turnID] = true
		}
		if errMsg != "" {
			st.lastError = errMsg
		} else if turnStatus == "failed" && st.lastError == "" {
			st.lastError = "turn failed"
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

	case "item/started", "item/completed":
		tid := firstNonEmpty(strVal(m["threadId"]), strVal(m["thread_id"]))
		itemMap := jMap(m["item"])
		if tid == "" || itemMap == nil {
			return
		}
		ti := transcriptItemFromCodexItem(itemMap, nowStr)
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		st.upsertItem(ti)
		if ti.Role == "assistant" && ti.Text != "" {
			st.lastReply = ti.Text
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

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
		errObj := jMap(m["error"])
		msg := firstNonEmpty(strVal(errObj["message"]), strVal(m["message"]))
		willRetry, _ := m["willRetry"].(bool)
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(tid)
		if msg != "" {
			st.lastError = msg
		}
		if !willRetry {
			st.running = false
			st.status = "CASCADE_RUN_STATUS_IDLE"
		}
		st.updatedAt = nowStr
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()
	}
}

func (d *Driver) handleServerRequest(rawID json.RawMessage, method string, params json.RawMessage) {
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
		stepIdx := st.nextWaitStep
		st.nextWaitStep++
		ws := lsclient.WaitingStep{
			ConversationID: threadID,
			TrajectoryID:   firstNonEmpty(turnID, st.activeTurnID),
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
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

	case "item/tool/requestUserInput":
		if threadID == "" {
			_ = d.rpc.Respond(context.Background(), rawID, map[string]any{"answers": map[string]any{}}, nil)
			return
		}
		entries, qIDs := parseUserInputQuestions(m["questions"])
		d.threadsMu.Lock()
		st := d.getOrCreateThreadLocked(threadID)
		stepIdx := st.nextWaitStep
		st.nextWaitStep++
		ws := lsclient.WaitingStep{
			ConversationID: threadID,
			TrajectoryID:   firstNonEmpty(turnID, st.activeTurnID),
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
		d.notifyStateChangedLocked()
		d.threadsMu.Unlock()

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
	switch strings.ToLower(statusStr) {
	case "active", "running":
		st.running = true
		st.status = "CASCADE_RUN_STATUS_RUNNING"
	case "idle", "notloaded", "completed":
		st.running = false
		st.status = "CASCADE_RUN_STATUS_IDLE"
	}
	nowStr := time.Now().UTC().Format(time.RFC3339)
	for _, turn := range entry.Turns {
		if turn.ID != "" {
			st.activeTurnID = turn.ID
		}
		lowTurnStatus := strings.ToLower(strings.TrimSpace(turn.Status))
		if lowTurnStatus == "inprogress" || lowTurnStatus == "in_progress" || lowTurnStatus == "running" {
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
	isLegacy := method == "execCommandApproval" || method == "applyPatchApproval"
	session := strings.Contains(strings.ToUpper(scope), "SESSION") || strings.Contains(strings.ToUpper(scope), "ALWAYS")
	if isLegacy {
		if !allow {
			return "denied"
		}
		if session {
			return "approved_for_session"
		}
		return "approved"
	}
	if !allow {
		return "decline"
	}
	if session {
		return "acceptForSession"
	}
	return "accept"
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

func hasRemoteOnlyTag(tags []string) bool {
	for _, raw := range tags {
		if strings.EqualFold(strings.TrimSpace(raw), remoteOnlyTag) {
			return true
		}
	}
	return false
}

func parseSwarmMemberTags(tags []string) (swarmID, memberName string) {
	hasNexumSwarm := false
	for _, raw := range tags {
		t := strings.TrimSpace(raw)
		if id, ok := strings.CutPrefix(t, "nexum-swarm:"); ok {
			if id = strings.TrimSpace(id); id != "" {
				swarmID = id
				hasNexumSwarm = true
			}
		} else if id, ok := strings.CutPrefix(t, "swarm:"); ok && !hasNexumSwarm {
			if id = strings.TrimSpace(id); id != "" {
				swarmID = id
			}
		} else if mem, ok := strings.CutPrefix(t, "member:"); ok {
			if mem = strings.TrimSpace(mem); mem != "" {
				memberName = mem
			}
		}
	}
	return swarmID, memberName
}

func jMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func strVal(v any) string       { s, _ := v.(string); return strings.TrimSpace(s) }

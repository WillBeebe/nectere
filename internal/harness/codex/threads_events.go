package codex

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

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

func isPrintableCodexFariASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func sanitizeCodexFariText(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

func approvalDecisionForMethod(method string, allow bool, scope string) string {
	in := DefaultDecideCodexApprovalInput()
	if len(method) <= 2048 && isPrintableCodexFariASCII(method) {
		in.Method = method
	}
	if allow {
		in.Allow = []uint16{1}
	}
	upScope := sanitizeCodexFariText(strings.ToUpper(scope))
	if len(upScope) <= 2048 {
		in.Scope = upScope
		res, err := DecideCodexApproval(in)
		if err != nil {
			return "decline"
		}
		return res
	}
	const step = 2048 - 16
	var res string
	for off := 0; off < len(upScope); off += step {
		end := min(off+2048, len(upScope))
		in.Scope = upScope[off:end]
		r, err := DecideCodexApproval(in)
		if err == nil {
			res = r
			if r == "approved_for_session" || r == "acceptForSession" {
				in.PriorSession = []uint16{1}
			}
		}
		if end == len(upScope) {
			break
		}
	}
	if res == "" {
		return "decline"
	}
	return res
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

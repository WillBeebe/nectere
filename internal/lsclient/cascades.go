package lsclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// GetSlashCommand fetches and caches a SlashCommandInfo (e.g. "swarm") via GetSlashCommands
// with singleflight deduplication.
func (c *Client) GetSlashCommand(ctx context.Context, cascadeID, name string) (*SlashCommandInfo, error) {
	key := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(name), "/"))
	c.mu.Lock()
	if hit, ok := c.slashCache[key]; ok {
		cp := *hit
		c.mu.Unlock()
		return &cp, nil
	}
	c.mu.Unlock()

	res, err := c.slashFlight.Do(ctx, key, func(fctx context.Context) (*SlashCommandInfo, error) {
		c.mu.Lock()
		if hit, ok := c.slashCache[key]; ok {
			cp := *hit
			c.mu.Unlock()
			return &cp, nil
		}
		c.mu.Unlock()

		reqBody := map[string]any{}
		if cascadeID != "" {
			reqBody["cascadeId"] = cascadeID
		}
		var resp struct {
			Commands []struct {
				Name            string            `json:"name"`
				ModelFacingText string            `json:"modelFacingText"`
				Type            string            `json:"type"`
				Icon            string            `json:"icon"`
				DefinitionPath  string            `json:"definitionPath"`
				DisplayName     string            `json:"displayName"`
				Logo            string            `json:"logo"`
				Plugin          map[string]any    `json:"plugin"`
				Info            *SlashCommandInfo `json:"info"`
			} `json:"commands"`
		}
		if err := c.postJSONRetry(fctx, c.httpClient, lsServicePrefix+"GetSlashCommands", reqBody, &resp); err != nil {
			return nil, err
		}
		for _, cmd := range resp.Commands {
			info := cmd.Info
			if info == nil {
				info = &SlashCommandInfo{
					Name:            cmd.Name,
					ModelFacingText: cmd.ModelFacingText,
					Type:            cmd.Type,
					Icon:            cmd.Icon,
					DefinitionPath:  cmd.DefinitionPath,
					DisplayName:     cmd.DisplayName,
					Logo:            cmd.Logo,
					Plugin:          cmd.Plugin,
				}
			}
			if strings.EqualFold(info.Name, key) {
				c.mu.Lock()
				c.slashCache[key] = info
				c.mu.Unlock()
				cp := *info
				return &cp, nil
			}
		}
		return nil, fmt.Errorf("slash command %q not found", name)
	})
	if err != nil {
		return nil, err
	}
	cp := *res
	return &cp, nil
}

// StartCascade creates a real first-class top-level Antigravity conversation.
func (c *Client) StartCascade(ctx context.Context, params StartCascadeParams) (string, error) {
	reqBody := map[string]any{
		"source":          "CORTEX_TRAJECTORY_SOURCE_JETBOX",
		"trajectoryType":  "CORTEX_TRAJECTORY_TYPE_CASCADE",
		"interactionMode": "INTERACTION_MODE_INTERACTIVE",
	}
	if params.AgentName != "" && params.AgentName != "default" {
		reqBody["agentScriptItem"] = map[string]any{
			"name": params.AgentName,
		}
	}
	if params.RequestedModel != "" {
		reqBody["requestedModel"] = params.RequestedModel
	}
	if len(params.WorkspaceURIs) > 0 {
		reqBody["workspaceUris"] = params.WorkspaceURIs
	}
	if len(params.Tags) > 0 {
		reqBody["tags"] = params.Tags
	}
	if params.ForkFromID != "" {
		reqBody["baseTrajectoryIdentifier"] = map[string]any{
			"forkFrom": map[string]any{
				"cascadeId": params.ForkFromID,
				"stepIndex": params.ForkStepIndex,
			},
		}
	}
	var resp struct {
		CascadeID string `json:"cascadeId"`
	}
	// StartCascade has no idempotency key; retry strictly on HTTP 429 (not 503/transport errors)
	// to avoid creating orphaned duplicate cascades.
	if err := c.postJSONRetryIf(ctx, c.httpClient, lsServicePrefix+"StartCascade", reqBody, &resp, c.writeDelays(), func(rctx context.Context, err error) bool {
		if rctx.Err() != nil {
			return false
		}
		var se *rpcStatusError
		return errors.As(err, &se) && se.status == http.StatusTooManyRequests
	}); err != nil {
		return "", err
	}
	if resp.CascadeID == "" {
		return "", errors.New("StartCascade returned empty cascadeId")
	}
	if params.Title != "" {
		cid := resp.CascadeID
		title := params.Title
		go func() {
			tctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = c.setConversationTitle(tctx, cid, title)
		}()
	}
	return resp.CascadeID, nil
}

func (c *Client) setConversationTitle(ctx context.Context, cascadeID, title string) error {
	reqBody := map[string]any{
		"conversationId": cascadeID,
		"annotations": map[string]any{
			"title": title,
		},
	}
	return c.postJSON(ctx, c.httpClient, productServicePrefix+"UpdateConversation", reqBody, nil)
}

// stripLeadingSlashDirective reports whether text starts with /<cmd> followed by
// end-of-string or ASCII whitespace, and returns the trimmed remainder.
func stripLeadingSlashDirective(text, cmd string) (rest string, matched bool) {
	trimmed := strings.TrimSpace(text)
	prefix := "/" + cmd
	if !strings.HasPrefix(trimmed, prefix) {
		return trimmed, false
	}
	after := trimmed[len(prefix):]
	if after != "" && after[0] != ' ' && after[0] != '\t' && after[0] != '\n' && after[0] != '\r' {
		return trimmed, false
	}
	return strings.TrimSpace(after), true
}

// SendUserCascadeMessage submits a turn prompt to cascadeID, optionally switching planModel,
// configuring checkpointConfig (checkpointModel / useLastPlannerModel), and attaching native
// /compact and /swarm SlashCommandScopeItems. When Compact is set, the /compact scope item
// is placed first (required by host request parsing); an empty prompt yields CompactOnly
// (compact and end turn), while a non-empty prompt yields CompactThenContinue.
func (c *Client) SendUserCascadeMessage(ctx context.Context, params SendMessageParams) error {
	var items []map[string]any
	promptText := params.Prompt
	restAfterCompact, hasCompactPrefix := stripLeadingSlashDirective(promptText, "compact")
	wantsCompact := params.Compact || hasCompactPrefix
	if hasCompactPrefix {
		promptText = restAfterCompact
	}
	if wantsCompact {
		info, err := c.GetSlashCommand(ctx, params.CascadeID, "compact")
		if err != nil || info == nil {
			info = &SlashCommandInfo{
				Name: "compact",
				Type: "SLASH_COMMAND_TYPE_SYSTEM",
			}
		}
		items = append(items, map[string]any{
			"item": map[string]any{
				"slashCommand": map[string]any{
					"info": info,
				},
			},
		})
	}
	wantsSwarm := params.Swarm || strings.HasPrefix(strings.TrimSpace(promptText), "/swarm")
	if wantsSwarm {
		trimmed := strings.TrimSpace(promptText)
		if strings.HasPrefix(trimmed, "/swarm") {
			promptText = strings.TrimSpace(strings.TrimPrefix(trimmed, "/swarm"))
		}
		if info, err := c.GetSlashCommand(ctx, params.CascadeID, "swarm"); err == nil && info != nil {
			items = append(items, map[string]any{
				"item": map[string]any{
					"slashCommand": map[string]any{
						"info": info,
					},
				},
			})
			items = append(items, map[string]any{"text": " " + promptText})
		} else {
			// Fallback if GetSlashCommands did not return swarm info: keep explicit /swarm directive.
			items = append(items, map[string]any{"text": "/swarm " + promptText})
		}
	} else if wantsCompact {
		if strings.TrimSpace(promptText) != "" {
			items = append(items, map[string]any{"text": " " + strings.TrimSpace(promptText)})
		}
	} else {
		items = append(items, map[string]any{"text": promptText})
	}

	reqBody := map[string]any{
		"cascadeId": params.CascadeID,
		"items":     items,
		"blocking":  false,
	}
	if params.ClientMessageID != "" {
		reqBody["clientMessageId"] = params.ClientMessageID
	}
	cascadeCfg := make(map[string]any, 2)
	if params.PlanModel != "" {
		cascadeCfg["plannerConfig"] = map[string]any{
			"planModel": params.PlanModel,
		}
	}
	cpModel := strings.TrimSpace(params.CheckpointModel)
	if cpModel != "" || params.CheckpointUseLastPlanner != nil {
		ckptCfg := make(map[string]any, 2)
		if cpModel != "" {
			ckptCfg["checkpointModel"] = cpModel
			ckptCfg["useLastPlannerModel"] = false
		}
		if params.CheckpointUseLastPlanner != nil {
			ckptCfg["useLastPlannerModel"] = *params.CheckpointUseLastPlanner
		}
		cascadeCfg["checkpointConfig"] = ckptCfg
	}
	if len(cascadeCfg) > 0 {
		reqBody["cascadeConfig"] = cascadeCfg
	}
	var err error
	if params.ClientMessageID != "" {
		// Retry on 429/503 ONLY when ClientMessageID makes delivery idempotent.
		err = c.postJSONRetryIf(ctx, c.httpClient, lsServicePrefix+"SendUserCascadeMessage", reqBody, nil, c.writeDelays(), func(rctx context.Context, rerr error) bool {
			if rctx.Err() != nil {
				return false
			}
			var se *rpcStatusError
			return errors.As(rerr, &se) && (se.status == http.StatusTooManyRequests || se.status == http.StatusServiceUnavailable)
		})
	} else {
		err = c.postJSONRetryIf(ctx, c.httpClient, lsServicePrefix+"SendUserCascadeMessage", reqBody, nil, nil, nil)
	}
	if err != nil {
		return err
	}
	c.patchTrajectoryLocked(params.CascadeID, func(s *TrajectorySummary) {
		s.Status = "CASCADE_RUN_STATUS_RUNNING"
	})
	return nil
}

// WaitForConversationFullyIdle blocks until cascadeID AND all local descendant subagents/swarm
// workers, non-daemon background tasks, and pending board messages settle cleanly.
func (c *Client) WaitForConversationFullyIdle(ctx context.Context, cascadeID string, returnOnError bool) (bool, error) {
	reqBody := map[string]any{
		"conversationId":           cascadeID,
		"inactivityTimeoutSeconds": 0,
		"returnOnExecutorError":    returnOnError,
	}
	var resp struct {
		TimedOut bool `json:"timedOut"`
	}
	if err := c.postJSON(ctx, c.waitClient, lsServicePrefix+"WaitForConversationFullyIdle", reqBody, &resp); err != nil {
		return false, err
	}
	return resp.TimedOut, nil
}

func cloneTrajectoryMap(src map[string]TrajectorySummary) map[string]TrajectorySummary {
	if src == nil {
		return nil
	}
	out := make(map[string]TrajectorySummary, len(src))
	for k, v := range src {
		if len(v.WaitingSteps) > 0 {
			ws := make([]WaitingStep, len(v.WaitingSteps))
			copy(ws, v.WaitingSteps)
			v.WaitingSteps = ws
		}
		out[k] = v
	}
	return out
}

// GetAllCascadeTrajectories retrieves summaries (including waiting_steps and parent relationships)
// across all active conversations and subtrajectories (swarm workers), backed by a shared
// adaptive TTL (400ms..1500ms) + singleflight cache so watchdog, wakeRouter, supervisor,
// and usage polling coalesce redundant LS RPCs.
func (c *Client) GetAllCascadeTrajectories(ctx context.Context) (map[string]TrajectorySummary, error) {
	c.trajMu.Lock()
	ttl := c.effectiveTrajTTLLocked()
	if c.cachedTrajs != nil && time.Since(c.trajsFetched) < ttl {
		cp := cloneTrajectoryMap(c.cachedTrajs)
		c.trajMu.Unlock()
		return cp, nil
	}
	c.trajMu.Unlock()

	res, err := c.trajFlight.Do(ctx, "all", func(fctx context.Context) (map[string]TrajectorySummary, error) {
		c.trajMu.Lock()
		ttl := c.effectiveTrajTTLLocked()
		if c.cachedTrajs != nil && time.Since(c.trajsFetched) < ttl {
			cp := cloneTrajectoryMap(c.cachedTrajs)
			c.trajMu.Unlock()
			return cp, nil
		}
		c.trajMu.Unlock()
		return c.fetchAllCascadeTrajectories(fctx)
	})
	if err != nil {
		return nil, err
	}
	return cloneTrajectoryMap(res), nil
}

// GetAllCascadeTrajectoriesFresh bypasses the cached TTL to fetch fresh summaries
// while still coalescing concurrent fresh requests via singleflight.
func (c *Client) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]TrajectorySummary, error) {
	res, err := c.trajFlight.Do(ctx, "fresh", func(fctx context.Context) (map[string]TrajectorySummary, error) {
		return c.fetchAllCascadeTrajectories(fctx)
	})
	if err != nil {
		return nil, err
	}
	return cloneTrajectoryMap(res), nil
}

func (c *Client) fetchAllCascadeTrajectories(ctx context.Context) (map[string]TrajectorySummary, error) {
	c.trajMu.Lock()
	c.nextFetchSeq++
	mySeq := c.nextFetchSeq
	startEpoch := c.trajEpoch
	c.trajMu.Unlock()

	reqBody := map[string]any{
		"excludeSubtrajectories": false,
	}
	var resp struct {
		TrajectorySummaries map[string]struct {
			TrajectoryID string `json:"trajectoryId"`
			Status       string `json:"status"`
			StepCount    uint32 `json:"stepCount"`
			NotFullyIdle bool   `json:"notFullyIdle"`
			Killed       bool   `json:"killed"`
			Metadata     struct {
				ParentConversationID string `json:"parentConversationId"`
				RootConversationID   string `json:"rootConversationId"`
			} `json:"trajectoryMetadata"`
			WaitingSteps []struct {
				StepIndex uint32         `json:"stepIndex"`
				Step      map[string]any `json:"step"`
			} `json:"waitingSteps"`
		} `json:"trajectorySummaries"`
	}
	if err := c.postJSONRetry(ctx, c.httpClient, lsServicePrefix+"GetAllCascadeTrajectories", reqBody, &resp); err != nil {
		return nil, err
	}
	out := make(map[string]TrajectorySummary, len(resp.TrajectorySummaries))
	for cid, raw := range resp.TrajectorySummaries {
		ws := make([]WaitingStep, 0, len(raw.WaitingSteps))
		for _, w := range raw.WaitingSteps {
			ws = append(ws, parseWaitingStep(cid, raw.TrajectoryID, w.StepIndex, w.Step))
		}
		out[cid] = TrajectorySummary{
			CascadeID:            cid,
			TrajectoryID:         raw.TrajectoryID,
			Status:               raw.Status,
			StepCount:            raw.StepCount,
			NotFullyIdle:         raw.NotFullyIdle,
			ParentConversationID: raw.Metadata.ParentConversationID,
			RootConversationID:   raw.Metadata.RootConversationID,
			Killed:               raw.Killed,
			WaitingSteps:         ws,
		}
	}

	c.trajMu.Lock()
	if c.trajEpoch == startEpoch && mySeq > c.trajsFetchSeq {
		c.cachedTrajs = cloneTrajectoryMap(out)
		c.trajsFetched = time.Now()
		c.trajsFetchSeq = mySeq
	}
	c.trajMu.Unlock()
	return out, nil
}

type cascadeTrajectoryResp struct {
	Status        string `json:"status"`
	NumTotalSteps uint32 `json:"numTotalSteps"`
	Trajectory    struct {
		TrajectoryID string           `json:"trajectoryId"`
		Steps        []map[string]any `json:"steps"`
	} `json:"trajectory"`
}

func (c *Client) fetchCascadeTrajectory(ctx context.Context, cascadeID string) (*cascadeTrajectoryResp, error) {
	reqBody := map[string]any{
		"cascadeId": cascadeID,
	}
	var resp cascadeTrajectoryResp
	if err := c.postJSONRetry(ctx, c.httpClient, lsServicePrefix+"GetCascadeTrajectory", reqBody, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

// GetCascadeTrajectory fetches the full trajectory for cascadeID and extracts the
// final non-empty assistant response, step count, and any waiting steps.
func (c *Client) GetCascadeTrajectory(ctx context.Context, cascadeID string) (*TrajectorySnapshot, error) {
	resp, err := c.fetchCascadeTrajectory(ctx, cascadeID)
	if err != nil {
		return nil, err
	}
	snap := &TrajectorySnapshot{
		CascadeID:              cascadeID,
		TrajectoryID:           resp.Trajectory.TrajectoryID,
		Status:                 resp.Status,
		StepCount:              int32(len(resp.Trajectory.Steps)),
		LastErrorStepIndex:     -1,
		LastToolErrorStepIndex: -1,
	}
	if int32(resp.NumTotalSteps) > snap.StepCount {
		snap.StepCount = int32(resp.NumTotalSteps)
	}
	for idx, step := range resp.Trajectory.Steps {
		if strVal(step["status"]) == "CORTEX_STEP_STATUS_WAITING" {
			snap.WaitingSteps = append(snap.WaitingSteps, parseWaitingStep(cascadeID, snap.TrajectoryID, uint32(idx), step))
		}
	}
	now := time.Now().UTC()
	seenPlannerAfter := false
	seenUserInput := false
	seenToolSuccessAfter := false
	for i := len(resp.Trajectory.Steps) - 1; i >= 0; i-- {
		step := resp.Trajectory.Steps[i]
		tp := strVal(step["type"])
		if tp == "CORTEX_STEP_TYPE_USER_INPUT" {
			seenUserInput = true
			continue
		}
		if tp == "CORTEX_STEP_TYPE_ERROR_MESSAGE" && !seenUserInput && !seenPlannerAfter && snap.LastError == "" && snap.LastErrorRaw == "" && snap.LastReply == "" {
			userMsg, raw, errAt, quotaEx, resetAt := extractErrorStepDetails(step, now)
			snap.LastError = userMsg
			snap.LastErrorRaw = raw
			snap.LastErrorStepIndex = int32(i)
			snap.LastErrorAt = errAt
			snap.QuotaExhausted = quotaEx
			snap.QuotaResetAt = resetAt
			continue
		}
		if !seenUserInput && (tp == "CORTEX_STEP_TYPE_MCP_TOOL" || strings.HasSuffix(tp, "_TOOL")) {
			st := strings.ToUpper(strings.TrimSpace(strVal(step["status"])))
			if errText := extractToolStepError(step); errText != "" {
				if !seenToolSuccessAfter && snap.LastToolError == "" {
					snap.LastToolError = errText
					snap.LastToolErrorStepIndex = int32(i)
				}
			} else if st == "CORTEX_STEP_STATUS_DONE" {
				seenToolSuccessAfter = true
			}
			continue
		}
		if tp != "CORTEX_STEP_TYPE_PLANNER_RESPONSE" {
			continue
		}
		seenPlannerAfter = true
		if snap.LastReply != "" {
			continue
		}
		pr, _ := step["plannerResponse"].(map[string]any)
		if pr == nil {
			continue
		}
		if mod := strings.TrimSpace(strVal(pr["modifiedResponse"])); mod != "" {
			snap.LastReply = mod
		} else if text := strings.TrimSpace(strVal(pr["response"])); text != "" {
			snap.LastReply = text
		}
		if seenUserInput {
			break
		}
	}
	return snap, nil
}

func filterWaitingStepsExcluding(steps []WaitingStep, stepIndex uint32) []WaitingStep {
	if len(steps) == 0 {
		return nil
	}
	out := make([]WaitingStep, 0, len(steps))
	for _, ws := range steps {
		if ws.StepIndex != stepIndex {
			out = append(out, ws)
		}
	}
	return out
}

// HandleAskQuestion submits an autonomous Coordinator response to a WAITING ask_question step.
func (c *Client) HandleAskQuestion(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, responses []AskQuestionEntry) error {
	reqBody := map[string]any{
		"cascadeId": cascadeID,
		"interaction": map[string]any{
			"trajectoryId": trajectoryID,
			"stepIndex":    stepIndex,
			"askQuestion": map[string]any{
				"responses": responses,
				"cancelled": false,
			},
		},
	}
	err := c.postJSON(ctx, c.httpClient, lsServicePrefix+"HandleCascadeUserInteraction", reqBody, nil)
	if err == nil {
		c.patchTrajectoryLocked(cascadeID, func(s *TrajectorySummary) {
			s.WaitingSteps = filterWaitingStepsExcluding(s.WaitingSteps, stepIndex)
		})
	}
	return err
}

// HandlePermission submits an autonomous policy decision to a WAITING permission step.
func (c *Client) HandlePermission(ctx context.Context, cascadeID, trajectoryID string, stepIndex uint32, allow bool, scope, denyInstruction string) error {
	if scope == "" {
		scope = "PERMISSION_SCOPE_CONVERSATION"
	}
	perm := map[string]any{
		"allow": allow,
		"scope": scope,
	}
	if !allow && denyInstruction != "" {
		perm["userDenyInstruction"] = denyInstruction
	}
	reqBody := map[string]any{
		"cascadeId": cascadeID,
		"interaction": map[string]any{
			"trajectoryId": trajectoryID,
			"stepIndex":    stepIndex,
			"permission":   perm,
		},
	}
	err := c.postJSON(ctx, c.httpClient, lsServicePrefix+"HandleCascadeUserInteraction", reqBody, nil)
	if err == nil {
		c.patchTrajectoryLocked(cascadeID, func(s *TrajectorySummary) {
			s.WaitingSteps = filterWaitingStepsExcluding(s.WaitingSteps, stepIndex)
		})
	}
	return err
}

// CancelCascadeInvocation cancels a running conversation and optionally its background tasks.
func (c *Client) CancelCascadeInvocation(ctx context.Context, cascadeID string, killBackgroundTasks bool) error {
	reqBody := map[string]any{
		"cascadeId":           cascadeID,
		"killBackgroundTasks": killBackgroundTasks,
	}
	err := c.postJSON(ctx, c.httpClient, lsServicePrefix+"CancelCascadeInvocation", reqBody, nil)
	if err == nil {
		c.patchTrajectoryLocked(cascadeID, func(s *TrajectorySummary) {
			s.WaitingSteps = nil
			s.NotFullyIdle = true
			s.Killed = killBackgroundTasks
		})
	}
	return err
}

// GetCascadeTokenUsage queries GetCascadeTrajectoryGeneratorMetadata (with include_messages=false)
// and sums exact input, cache-read, cache-write, output, and thinking token usage across all pages.
func (c *Client) GetCascadeTokenUsage(ctx context.Context, cascadeID string) (*TokenUsage, error) {
	if strings.TrimSpace(cascadeID) == "" {
		return &TokenUsage{}, nil
	}
	const maxPages = 50
	total := &TokenUsage{}
	offset := 0
	for page := 0; page < maxPages; page++ {
		reqBody := map[string]any{
			"cascade_id":                cascadeID,
			"generator_metadata_offset": offset,
			"include_messages":          false,
		}
		var resp struct {
			GeneratorMetadata []struct {
				ChatModel struct {
					Usage map[string]any `json:"usage"`
				} `json:"chatModel"`
			} `json:"generatorMetadata"`
		}
		if err := c.postJSONRetry(ctx, c.httpClient, lsServicePrefix+"GetCascadeTrajectoryGeneratorMetadata", reqBody, &resp); err != nil {
			return nil, err
		}
		if len(resp.GeneratorMetadata) == 0 {
			break
		}
		for _, entry := range resp.GeneratorMetadata {
			u := entry.ChatModel.Usage
			if len(u) == 0 {
				continue
			}
			callIn := parseUsageInt(u, "inputTokens", "input_tokens")
			callOut := parseUsageInt(u, "outputTokens", "output_tokens")
			callCacheRead := parseUsageInt(u, "cacheReadTokens", "cache_read_tokens")
			callCacheWrite := parseUsageInt(u, "cacheWriteTokens", "cache_write_tokens")
			callThink := parseUsageInt(u, "thinkingOutputTokens", "thinking_output_tokens")
			total.InputTokens += callIn
			total.OutputTokens += callOut
			total.CacheReadTokens += callCacheRead
			total.CacheWriteTokens += callCacheWrite
			total.ThinkingTokens += callThink
			total.LastCallInputTokens = callIn
			total.LastCallOutputTokens = callOut
			total.LastCallCacheReadTokens = callCacheRead
			total.LastCallCacheWriteTokens = callCacheWrite
			total.LastCallContextTokens = callIn + callCacheRead + callCacheWrite
			total.ModelCalls++
		}
		offset += len(resp.GeneratorMetadata)
	}
	return total, nil
}

func parseUsageInt(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			if n > 0 {
				return int64(n)
			}
		case int64:
			if n > 0 {
				return n
			}
		case json.Number:
			if parsed, err := n.Int64(); err == nil && parsed > 0 {
				return parsed
			}
		case string:
			if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil && parsed > 0 {
				return parsed
			}
		}
	}
	return 0
}

func parseWaitingStep(convID, trajID string, stepIndex uint32, step map[string]any) WaitingStep {
	ws := WaitingStep{
		ConversationID: convID,
		TrajectoryID:   trajID,
		StepIndex:      stepIndex,
		StepType:       strVal(step["type"]),
		Kind:           "other",
		RawStep:        step,
	}
	ri, _ := step["requestedInteraction"].(map[string]any)
	if ri != nil {
		if aq, ok := ri["askQuestion"].(map[string]any); ok {
			ws.Kind = "ask_question"
			ws.Questions = decodeAskQuestions(aq["questions"])
			return ws
		}
		if perm, ok := ri["permission"].(map[string]any); ok {
			ws.Kind = "permission"
			ws.PermissionSpec = perm
			return ws
		}
		// Legacy pre-unified permission specs (runCommand, mcp, filePermission, etc.)
		for _, legacyKey := range []string{"runCommand", "mcp", "filePermission", "openBrowserUrl", "sendCommandInput"} {
			if spec, ok := ri[legacyKey].(map[string]any); ok {
				ws.Kind = "permission"
				ws.PermissionSpec = map[string]any{"legacyType": legacyKey, "spec": spec}
				return ws
			}
		}
	}
	if aqStep, ok := step["askQuestion"].(map[string]any); ok {
		ws.Kind = "ask_question"
		ws.Questions = decodeAskQuestions(aqStep["questions"])
		return ws
	}
	return ws
}

func decodeAskQuestions(raw any) []AskQuestionEntry {
	if raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return nil
	}
	var rawItems []struct {
		Question          string   `json:"question"`
		IsMultiSelect     bool     `json:"isMultiSelect"`
		IsMultiSelectAlt  bool     `json:"is_multi_select"`
		SelectedOptionIDs []string `json:"selectedOptionIds"`
		WriteInResponse   string   `json:"writeInResponse"`
		Skipped           bool     `json:"skipped"`
		Options           []struct {
			ID    string `json:"id"`
			Text  string `json:"text"`
			Label string `json:"label"`
		} `json:"options"`
	}
	if err := json.Unmarshal(b, &rawItems); err != nil {
		return nil
	}
	out := make([]AskQuestionEntry, 0, len(rawItems))
	for _, item := range rawItems {
		entry := AskQuestionEntry{
			Question:          item.Question,
			IsMultiSelect:     item.IsMultiSelect || item.IsMultiSelectAlt,
			SelectedOptionIDs: item.SelectedOptionIDs,
			WriteInResponse:   item.WriteInResponse,
			Skipped:           item.Skipped,
		}
		if len(item.Options) > 0 {
			entry.Options = make([]AskQuestionOption, 0, len(item.Options))
			for idx, opt := range item.Options {
				txt := strings.TrimSpace(opt.Text)
				if txt == "" {
					txt = strings.TrimSpace(opt.Label)
				}
				id := strings.TrimSpace(opt.ID)
				if id == "" {
					if txt != "" {
						id = txt
					} else {
						id = fmt.Sprintf("opt_%d", idx)
					}
				}
				if txt == "" {
					txt = id
				}
				entry.Options = append(entry.Options, AskQuestionOption{ID: id, Text: txt})
			}
		}
		out = append(out, entry)
	}
	return out
}

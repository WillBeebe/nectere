package main

import (
	"encoding/json"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

type snakeExtraInput struct {
	WorkspaceRoots []string `json:"workspace_roots,omitempty"`
	ToolOutput     any      `json:"tool_output,omitempty"`
	ToolUseID      string   `json:"tool_use_id,omitempty"`
	CallID         string   `json:"call_id,omitempty"`
	MCPServerName  string   `json:"mcp_server_name,omitempty"`
	ServerName     string   `json:"server_name,omitempty"`
	GenerationID   string   `json:"generation_id,omitempty"`
	ErrorMessage   string   `json:"error_message,omitempty"`
	LoopCount      int      `json:"loop_count,omitempty"`
	StopHookActive bool     `json:"stop_hook_active,omitempty"`
	Status         string   `json:"status,omitempty"`
}

func isWorkerBearerBypass() bool {
	return strings.TrimSpace(os.Getenv("NECTERE_WORKER_BEARER")) == "1"
}

// isClaudeWorkerBearerBypass scopes the NECTERE_WORKER_BEARER=1 bypass for
// Claude hooks so a stray env var in an interactive shell cannot silently
// disable hooks: bypass only engages when paired with an actual worker or
// conv-auth bearer credential (NECTERE_EXEC_TOKEN, NECTERE_WORKER_CONV_ID, or
// NECTERE_CONV_ID + NECTERE_CONV_SIG).
func isClaudeWorkerBearerBypass() bool {
	if !isWorkerBearerBypass() {
		return false
	}
	if strings.TrimSpace(os.Getenv(activeconv.EnvExecToken)) != "" {
		return true
	}
	if strings.TrimSpace(os.Getenv("NECTERE_WORKER_CONV_ID")) != "" {
		return true
	}
	return strings.TrimSpace(os.Getenv(activeconv.EnvExecConvID)) != "" &&
		strings.TrimSpace(os.Getenv("NECTERE_CONV_SIG")) != ""
}

func parseSnakeHookInput(raw []byte) (hookInput, snakeExtraInput, string, error) {
	in, baseCWD, err := parseCodexInput(raw)
	if err != nil {
		return hookInput{}, snakeExtraInput{}, "", err
	}
	in.codex = false
	var extra snakeExtraInput
	_ = json.Unmarshal(raw, &extra)
	for _, p := range extra.WorkspaceRoots {
		in.WorkspacePaths = appendUniquePath(in.WorkspacePaths, p)
	}
	if baseCWD == "" && len(extra.WorkspaceRoots) > 0 {
		baseCWD = strings.TrimSpace(extra.WorkspaceRoots[0])
	}
	if in.Error == "" && strings.TrimSpace(extra.ErrorMessage) != "" {
		in.Error = strings.TrimSpace(extra.ErrorMessage)
	}
	if in.Result == "" && extra.ToolOutput != nil {
		in.Result = stringifyCursorOutput(extra.ToolOutput, &in.Error)
	}
	if in.ToolCall != nil && in.ToolCall.ID == "" && strings.TrimSpace(extra.CallID) != "" {
		in.ToolCall.ID = strings.TrimSpace(extra.CallID)
	}
	return in, extra, baseCWD, nil
}

func isNectereServerName(serverName string) bool {
	s := strings.ToLower(strings.TrimSpace(serverName))
	return s != "" && (isNectereServer(s) || strings.Contains(s, "nectere"))
}

var knownNectereTools = map[string]struct{}{
	"nex_accord_attest":    {},
	"nex_accord_open":      {},
	"nex_accord_promote":   {},
	"nex_accord_propose":   {},
	"nex_accord_resolve":   {},
	"nex_accord_vote":      {},
	"nex_artifact_read":    {},
	"nex_blackboard_put":   {},
	"nex_blackboard_query": {},
	"nex_board_post":       {},
	"nex_board_read":       {},
	"nex_budget_transfer":  {},
	"nex_codex":            {},
	"nex_compute":          {},
	"nex_dashboard_link":   {},
	"nex_decision_eval":    {},
	"nex_external_effect":  {},
	"nex_fari":             {},
	"nex_federation_peers": {},
	"nex_proof_export":     {},
	"nex_scriptum":         {},
	"nex_steer":            {},
	"nex_swarm_init":       {},
	"nex_swarm_join":       {},
	"nex_swarm_status":     {},
	"nex_task_claim":       {},
	"nex_task_create":      {},
	"nex_task_mutate":      {},
	"nex_task_resolve":     {},
	"nex_verify_run":       {},
	"nex_wait":             {},
	"nex_witness_review":   {},
	"nex_work_report":      {},
	"nex_worker_manage":    {},
	"nex_worker_spawn":     {},
	"nex_workspace":        {},
}

func isKnownNectereTool(name string) bool {
	_, ok := knownNectereTools[strings.ToLower(strings.TrimSpace(name))]
	return ok
}

func resolveHookNectereTool(in hookInput, serverName string) (targetTool string, isLazy bool, isNectere bool) {
	if in.ToolCall == nil {
		return "", false, false
	}
	name := strings.TrimSpace(in.ToolCall.Name)
	serverName = strings.TrimSpace(serverName)

	if name == "call_mcp_tool" {
		srv, _ := in.ToolCall.Args["ServerName"].(string)
		if strings.TrimSpace(srv) == "" {
			srv = serverName
		}
		tt, _ := in.ToolCall.Args["ToolName"].(string)
		tt = normalizeHookToolName(tt)
		if isNectereServerName(srv) {
			return tt, true, tt != ""
		}
		if isKnownNectereTool(tt) {
			return tt, true, true
		}
		return "", false, false
	}

	stripped := name
	if rest, ok := cutFoldPrefix(name, "mcp:"); ok {
		stripped = strings.TrimSpace(rest)
	}
	if srv, tool, ok := splitCursorMCPServerTool(stripped); ok {
		if serverName == "" {
			serverName = srv
		}
		normTool := normalizeHookToolName(tool)
		if isNectereServerName(serverName) {
			return normTool, false, normTool != ""
		}
		if isKnownNectereTool(normTool) {
			return normTool, false, true
		}
		if serverName != "" {
			return "", false, false
		}
	}
	if serverName != "" {
		normTool := normalizeHookToolName(stripped)
		if isNectereServerName(serverName) {
			return normTool, false, normTool != ""
		}
		if isKnownNectereTool(normTool) {
			return normTool, false, true
		}
		return "", false, false
	}
	if isNectereDirectTool(stripped) {
		return normalizeHookToolName(stripped), false, true
	}
	return "", false, false
}

func buildTicketCursorInput(in hookInput, extra snakeExtraInput, defaultEvent string) cursorHookInput {
	toolUseID := strings.TrimSpace(extra.ToolUseID)
	if toolUseID == "" && in.ToolCall != nil {
		toolUseID = strings.TrimSpace(in.ToolCall.ID)
	}
	return cursorHookInput{
		ConversationID:     in.ConversationID,
		RootConversationID: in.RootConversationID,
		GenerationID:       strings.TrimSpace(extra.GenerationID),
		ToolUseID:          toolUseID,
		MCPServerName:      strings.TrimSpace(extra.MCPServerName),
		ServerName:         strings.TrimSpace(extra.ServerName),
		HookEventName:      firstNonEmptyStr(in.HookEventName, defaultEvent),
		WorkspacePaths:     in.WorkspacePaths,
	}
}

func appendUniqueContextPart(parts []string, candidate string) []string {
	c := strings.TrimSpace(candidate)
	if c == "" {
		return parts
	}
	for _, ex := range parts {
		if ex == c {
			return parts
		}
	}
	return append(parts, c)
}

func handleClaudeHook(event, rawCLIEvent string, raw []byte) (map[string]any, int) {
	if isClaudeWorkerBearerBypass() {
		return map[string]any{}, 0
	}
	in, extra, baseCWD, err := parseSnakeHookInput(raw)
	if err != nil {
		return map[string]any{}, 0
	}
	in.claude = true
	in.Host = hookFormatClaude
	in.LogicalTurnID = firstNonEmptyStr(in.LogicalTurnID, extra.GenerationID)
	in.EventSeq = firstNonEmptyStr(extra.ToolUseID, extra.CallID, extra.GenerationID, in.EventSeq)
	if event == "" && in.HookEventName != "" {
		event = normalizeHookEvent(in.HookEventName)
	}
	if event == "" {
		return map[string]any{}, 0
	}

	switch event {
	case "session-start":
		return handleClaudeSessionStart(in), 0
	case "pre-invocation":
		return handleClaudeUserPromptSubmit(in), 0
	case "pre-tool-use":
		return handleClaudePreToolUse(in, extra)
	case "post-tool-use":
		return handleClaudePostToolUse(in, baseCWD), 0
	case "post-tool-use-failure":
		return handleClaudePostToolUseFailure(in, extra), 0
	case "stop":
		return handleClaudeStop(in), 0
	default:
		_ = rawCLIEvent
		return map[string]any{}, 0
	}
}

func handleClaudeSessionStart(in hookInput) map[string]any {
	var ctxText string
	if hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) {
		resp := callSidecarHook("/api/hooks/session-start", in, 150*time.Millisecond)
		ctxText = extractHookAdditionalContext(resp)
	}
	ctxText = joinContextText(ctxText, sessionAdvisories(in, hookFormatClaude))
	if strings.TrimSpace(ctxText) == "" {
		return map[string]any{}
	}
	return map[string]any{
		"hookSpecificOutput": map[string]any{
			"hookEventName":     "SessionStart",
			"additionalContext": ctxText,
		},
	}
}

func handleClaudeUserPromptSubmit(in hookInput) map[string]any {
	if !needsPreInvocationHook(in.ConversationID, in.WorkspacePaths) {
		return map[string]any{}
	}
	resp := callSidecarHook("/api/hooks/pre-invocation", in, 150*time.Millisecond)
	ctxText := extractHookAdditionalContext(resp)
	if strings.TrimSpace(ctxText) == "" {
		return map[string]any{}
	}
	return map[string]any{
		"hookSpecificOutput": map[string]any{
			"hookEventName":     "UserPromptSubmit",
			"additionalContext": ctxText,
		},
	}
}

func handleClaudePreToolUse(in hookInput, extra snakeExtraInput) (map[string]any, int) {
	if in.ToolCall == nil {
		return map[string]any{}, 0
	}

	targetTool, isLazy, isNectere := resolveHookNectereTool(in, firstNonEmptyStr(extra.MCPServerName, extra.ServerName))
	var updatedInput map[string]any
	var updated bool
	ticketConfirmed := false

	if isNectere {
		updatedInput, updated = buildCursorUpdatedInput(in, targetTool, isLazy)
		if in.ConversationID != "" && !activeconv.IsSyntheticConvID(in.ConversationID) {
			ticketCin := buildTicketCursorInput(in, extra, "PreToolUse")
			ticketOut := postPreToolTicketToEndpoint("/api/hooks/pre-tool-ticket", ticketCin, in, targetTool, isLazy, updatedInput)
			if denyMsg, denied := extractCursorDeny(ticketOut); denied {
				return map[string]any{
					"hookSpecificOutput": map[string]any{
						"hookEventName":            "PreToolUse",
						"permissionDecision":       "deny",
						"permissionDecisionReason": denyMsg,
					},
				}, 0
			}
			if okVal, ok := ticketOut["ok"].(bool); ok && okVal {
				ticketConfirmed = true
			}
		}
	}

	var contextParts []string
	if in.ConversationID != "" && !activeconv.IsSyntheticConvID(in.ConversationID) &&
		(hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) || strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) == "1") {
		for _, q := range drainCursorAdvisories(in.ConversationID) {
			contextParts = appendUniqueContextPart(contextParts, q)
		}
	}

	// Never emit permissionDecision: "allow" for non-Nectere tools, nil ToolCall,
	// or unconfirmed/failed/timed-out pre-tool ticket checks. Only emit "allow"
	// for verified Nectere tools when updatedInput is attached and ticket
	// registration was explicitly confirmed.
	if (!updated || updatedInput == nil) && len(contextParts) == 0 {
		return map[string]any{}, 0
	}
	hso := map[string]any{
		"hookEventName": "PreToolUse",
	}
	if isNectere && updated && updatedInput != nil {
		hso["updatedInput"] = updatedInput
		if ticketConfirmed {
			hso["permissionDecision"] = "allow"
		}
	}
	if len(contextParts) > 0 {
		hso["additionalContext"] = strings.Join(contextParts, "\n\n")
	}
	return map[string]any{"hookSpecificOutput": hso}, 0
}

func handleClaudePostToolUse(in hookInput, baseCWD string) map[string]any {
	if in.ToolCall == nil || activeconv.IsSyntheticConvID(in.ConversationID) {
		return map[string]any{}
	}
	var advisoryParts []string
	if strings.TrimSpace(in.Error) == "" {
		in.additionalEdits = normalizeCodexToolEditedPath(in.ToolCall.Args, in.ToolCall.Name, baseCWD, in.WorkspacePaths)
		if adv := postEditAdvisory(in, ""); adv != "" {
			advisoryParts = append(advisoryParts, adv)
		}
	}
	if in.ConversationID != "" &&
		(hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) || strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) == "1") {
		for _, q := range drainCursorAdvisories(in.ConversationID) {
			advisoryParts = appendUniqueContextPart(advisoryParts, q)
		}
	}
	if len(advisoryParts) == 0 {
		return map[string]any{}
	}
	// Emit additionalContext only, leaving MCP tool output and MCP App UI intact.
	return map[string]any{
		"hookSpecificOutput": map[string]any{
			"hookEventName":     "PostToolUse",
			"additionalContext": strings.Join(advisoryParts, "\n\n"),
		},
	}
}

func handleClaudePostToolUseFailure(in hookInput, extra snakeExtraInput) map[string]any {
	if in.ConversationID == "" || activeconv.IsSyntheticConvID(in.ConversationID) ||
		(!hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) && strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) != "1") {
		return map[string]any{}
	}
	toolSeq := firstNonEmptyStr(extra.ToolUseID, extra.CallID, extra.GenerationID, in.EventSeq)
	emitTurnLoopHookEvent(
		in,
		hookFormatClaude,
		"post_tool_use_failure",
		toolSeq,
		firstNonEmptyStr(extra.GenerationID, in.LogicalTurnID),
		true,
		classifyHookErrorClass(in.Error, extra.Status),
	)
	var contextParts []string
	for _, q := range drainCursorAdvisories(in.ConversationID) {
		contextParts = appendUniqueContextPart(contextParts, q)
	}
	if needsPreInvocationContextOnly(in.ConversationID, in.WorkspacePaths) {
		ctxIn := in
		ctxIn.ContextOnly = true
		ctxIn.Error = ""
		ctxIn.Result = ""
		ctxIn.ToolCall = nil
		preInv := callSidecarHook("/api/hooks/pre-invocation", ctxIn, 150*time.Millisecond)
		if ac := extractHookAdditionalContext(preInv); strings.TrimSpace(ac) != "" {
			contextParts = appendUniqueContextPart(contextParts, ac)
		}
	}
	if len(contextParts) == 0 {
		return map[string]any{}
	}
	return map[string]any{
		"hookSpecificOutput": map[string]any{
			"hookEventName":     "PostToolUseFailure",
			"additionalContext": strings.Join(contextParts, "\n\n"),
		},
	}
}

func handleClaudeStop(in hookInput) map[string]any {
	if in.ContinuationActive || !isNormalStopReason(in.TerminationReason) {
		return map[string]any{}
	}
	if _, ok := lookupActiveConv(in.ConversationID); !ok {
		return map[string]any{}
	}
	resp := callSidecarHook("/api/hooks/stop", in, 180*time.Millisecond)
	decision, _ := resp["decision"].(string)
	if decision == "continue" || decision == "block" {
		reason, _ := resp["reason"].(string)
		reason = strings.TrimSpace(reason)
		if reason == "" {
			reason = "Continue executing your active Nectere swarm tasks."
		}
		return map[string]any{
			"decision": "block",
			"reason":   reason,
		}
	}
	return map[string]any{}
}

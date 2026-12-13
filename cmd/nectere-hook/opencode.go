package main

import (
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

func handleOpenCodeHook(event, rawCLIEvent string, raw []byte) (map[string]any, int) {
	if isWorkerBearerBypass() {
		return map[string]any{}, 0
	}
	in, extra, baseCWD, err := parseSnakeHookInput(raw)
	if err != nil {
		return map[string]any{}, 0
	}
	if event == "" && in.HookEventName != "" {
		event = normalizeHookEvent(in.HookEventName)
	}
	if event == "" {
		return map[string]any{}, 0
	}

	switch event {
	case "session-start":
		return handleOpenCodeSessionStart(in), 0
	case "pre-invocation":
		return handleOpenCodePreInvocation(in), 0
	case "pre-tool-use":
		return handleOpenCodePreToolUse(in, extra)
	case "post-tool-use":
		return handleOpenCodePostToolUse(in, baseCWD), 0
	case "stop":
		return handleOpenCodeStop(in, extra), 0
	default:
		_ = rawCLIEvent
		return map[string]any{}, 0
	}
}

func handleOpenCodeSessionStart(in hookInput) map[string]any {
	if !hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) {
		return map[string]any{}
	}
	resp := callSidecarHook("/api/hooks/session-start", in, 150*time.Millisecond)
	ctxText := extractHookAdditionalContext(resp)
	if strings.TrimSpace(ctxText) == "" {
		return map[string]any{}
	}
	return map[string]any{"additionalContext": ctxText}
}

func handleOpenCodePreInvocation(in hookInput) map[string]any {
	if !needsPreInvocationHook(in.ConversationID, in.WorkspacePaths) {
		return map[string]any{}
	}
	resp := callSidecarHook("/api/hooks/pre-invocation", in, 150*time.Millisecond)
	ctxText := extractHookAdditionalContext(resp)
	if strings.TrimSpace(ctxText) == "" {
		return map[string]any{}
	}
	return map[string]any{"additionalContext": ctxText}
}

func handleOpenCodePreToolUse(in hookInput, extra snakeExtraInput) (map[string]any, int) {
	if in.ToolCall == nil {
		return map[string]any{"decision": "allow"}, 0
	}

	targetTool, isLazy, isNectere := resolveHookNectereTool(in, firstNonEmptyStr(extra.MCPServerName, extra.ServerName))
	if !isNectere {
		return map[string]any{"decision": "allow"}, 0
	}

	updatedInput, updated := buildCursorUpdatedInput(in, targetTool, isLazy)
	if in.ConversationID != "" && !activeconv.IsSyntheticConvID(in.ConversationID) {
		ticketCin := buildTicketCursorInput(in, extra, "pre-tool-use")
		ticketOut := postPreToolTicketToEndpoint("/api/hooks/pre-tool-ticket", ticketCin, in, targetTool, isLazy, updatedInput)
		if denyMsg, denied := extractCursorDeny(ticketOut); denied {
			return map[string]any{
				"decision": "deny",
				"reason":   denyMsg,
			}, 0
		}
	}

	out := map[string]any{"decision": "allow"}
	if updated && updatedInput != nil {
		out["updatedInput"] = updatedInput
	}
	return out, 0
}

func handleOpenCodePostToolUse(in hookInput, baseCWD string) map[string]any {
	if in.ToolCall == nil || activeconv.IsSyntheticConvID(in.ConversationID) || strings.TrimSpace(in.Error) != "" {
		return map[string]any{}
	}
	normalizeCodexToolEditedPath(in.ToolCall.Args, in.ToolCall.Name, baseCWD, in.WorkspacePaths)
	editedPath := extractEditedPath(in.ToolCall.Args)
	if editedPath == "" {
		return map[string]any{}
	}
	wsKey := matchWorkspaceKey(editedPath, in.WorkspacePaths)
	if wsKey == "" {
		return map[string]any{}
	}
	if !hasWorkspaceMarker(wsKey) && strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) != "1" {
		return map[string]any{}
	}
	sidecarIn := in
	sidecarIn.Result = ""
	resp := callSidecarHook("/api/hooks/post-tool-use", sidecarIn, 120*time.Millisecond)
	adv := extractPostToolAdvisory("", resp)
	if adv == "" {
		return map[string]any{}
	}
	return map[string]any{"additionalContext": adv}
}

func handleOpenCodeStop(in hookInput, extra snakeExtraInput) map[string]any {
	if extra.StopHookActive || in.ContinuationActive || extra.LoopCount >= cursorMaxLoops || !isNormalStopReason(in.TerminationReason) {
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

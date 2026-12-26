package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	cursorMaxLoops         = 5
	cursorMaxSeenToolUses  = 128
	cursorMaxQueuedAdvises = 32
)

var (
	cursorStrongKeys = []string{
		"workspace_roots",
		"generation_id",
		"loop_count",
		"tool_output",
		"cursor_version",
	}
	cursorUniqueEventNames = map[string]bool{
		"before-submit-prompt":  true,
		"beforesubmitprompt":    true,
		"before-mcp-execution":  true,
		"beforemcpexecution":    true,
		"after-file-edit":       true,
		"afterfileedit":         true,
		"post-tool-use-failure": true,
		"posttoolusefailure":    true,
		"after-mcp-execution":   true,
		"aftermcpexecution":     true,
	}
)

type cursorHookInput struct {
	ConversationID       string   `json:"conversation_id"`
	SessionID            string   `json:"session_id"`
	RootConversationID   string   `json:"root_conversation_id"`
	RootSessionID        string   `json:"root_session_id"`
	ParentConversationID string   `json:"parent_conversation_id"`
	ParentSessionID      string   `json:"parent_session_id"`
	GenerationID         string   `json:"generation_id"`
	Model                string   `json:"model"`
	CursorVersion        string   `json:"cursor_version"`
	HookEventName        string   `json:"hook_event_name"`
	WorkspaceRoots       []string `json:"workspace_roots"`
	WorkspacePaths       []string `json:"workspace_paths"`
	CWD                  string   `json:"cwd"`
	UserEmail            string   `json:"user_email"`
	TranscriptPath       string   `json:"transcript_path"`

	// sessionStart
	ComposerMode      string `json:"composer_mode"`
	IsBackgroundAgent bool   `json:"is_background_agent"`
	ReadOnly          bool   `json:"read_only,omitempty"`

	// beforeSubmitPrompt
	Prompt string `json:"prompt"`

	// preToolUse / beforeMCPExecution / postToolUse / postToolUseFailure
	ToolName      string `json:"tool_name"`
	ToolInput     any    `json:"tool_input"`
	ToolOutput    any    `json:"tool_output"`
	ToolUseID     string `json:"tool_use_id"`
	MCPServerName string `json:"mcp_server_name"`
	ServerName    string `json:"server_name"`
	Error         string `json:"error"`
	ErrorMessage  string `json:"error_message"`
	FailureType   string `json:"failure_type"`

	// afterFileEdit
	FilePath string `json:"file_path"`

	// stop
	Status    string `json:"status"`
	LoopCount int    `json:"loop_count"`
	FullyIdle *bool  `json:"fully_idle,omitempty"`

	// Step/invocation compatibility
	StepIdx           int    `json:"step_idx"`
	InvocationNum     int    `json:"invocation_num"`
	TerminationReason string `json:"termination_reason"`
}

type cursorPreToolTicketReq struct {
	ConversationID     string   `json:"conversation_id"`
	RootConversationID string   `json:"root_conversation_id,omitempty"`
	ToolName           string   `json:"tool_name"`
	ArgsSHA256         string   `json:"args_sha256"`
	AltArgsSHA256      string   `json:"alt_args_sha256,omitempty"`
	GenerationID       string   `json:"generation_id,omitempty"`
	ToolUseID          string   `json:"tool_use_id,omitempty"`
	MCPServerName      string   `json:"mcp_server_name,omitempty"`
	HookEventName      string   `json:"hook_event_name,omitempty"`
	WorkspacePaths     []string `json:"workspace_paths,omitempty"`
}

type cursorSeenToolUsesState struct {
	IDs []string `json:"ids"`
}

type cursorAdvisoryState struct {
	Advisories []string `json:"advisories"`
}

func isPostToolUseFailureEvent(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "post-tool-use-failure", "posttoolusefailure", "post_tool_use_failure":
		return true
	default:
		return false
	}
}

func isCursorUniqueEvent(raw string) bool {
	if isPostToolUseFailureEvent(raw) && hasClaudeHookEnv() {
		return false
	}
	return cursorUniqueEventNames[strings.ToLower(strings.TrimSpace(raw))]
}

func parseCursorInput(raw []byte, cliEvent string) (cursorHookInput, hookInput, string, error) {
	var cin cursorHookInput
	if err := json.Unmarshal(raw, &cin); err != nil {
		return cursorHookInput{}, hookInput{}, "", err
	}
	ws := make([]string, 0, len(cin.WorkspaceRoots)+len(cin.WorkspacePaths)+1)
	for _, p := range cin.WorkspaceRoots {
		ws = appendUniquePath(ws, p)
	}
	for _, p := range cin.WorkspacePaths {
		ws = appendUniquePath(ws, p)
	}
	ws = appendUniquePath(ws, cin.CWD)

	errStr := firstNonEmptyStr(cin.Error, cin.ErrorMessage)
	resultStr := stringifyCursorOutput(cin.ToolOutput, &errStr)

	in := hookInput{
		Host:                 hookFormatCursor,
		ConversationID:       firstNonEmptyStr(cin.ConversationID, cin.SessionID),
		RootConversationID:   firstNonEmptyStr(cin.RootConversationID, cin.RootSessionID),
		ParentConversationID: firstNonEmptyStr(cin.ParentConversationID, cin.ParentSessionID),
		WorkspacePaths:       ws,
		EventSeq:             firstNonEmptyStr(cin.ToolUseID, cin.GenerationID),
		LogicalTurnID:        strings.TrimSpace(cin.GenerationID),
		StepIdx:              cin.StepIdx,
		InvocationNum:        cin.InvocationNum,
		HookEventName:        strings.TrimSpace(cin.HookEventName),
		TerminationReason:    strings.TrimSpace(cin.TerminationReason),
		FullyIdle:            cin.FullyIdle,
		Result:               resultStr,
		Error:                errStr,
		ReadOnly:             cin.ReadOnly || isCursorReadOnlyMode(cin.ComposerMode),
	}
	if in.FullyIdle == nil {
		var camel struct {
			FullyIdle *bool `json:"fullyIdle"`
		}
		if json.Unmarshal(raw, &camel) == nil && camel.FullyIdle != nil {
			in.FullyIdle = camel.FullyIdle
		}
	}

	baseCWD := strings.TrimSpace(cin.CWD)
	if baseCWD == "" && len(cin.WorkspaceRoots) > 0 {
		baseCWD = strings.TrimSpace(cin.WorkspaceRoots[0])
	}
	event := normalizeHookEvent(cliEvent)
	if event == "" && in.HookEventName != "" {
		event = normalizeHookEvent(in.HookEventName)
	}

	if strings.TrimSpace(cin.ToolName) != "" || cin.ToolInput != nil || strings.TrimSpace(cin.FilePath) != "" || event == "after-file-edit" {
		args := parseCodexToolInput(cin.ToolInput)
		if fp := firstNonEmptyStr(cin.FilePath); fp != "" {
			if _, ok := args["file_path"]; !ok {
				args["file_path"] = fp
			}
		} else if _, ok := args["file_path"]; !ok {
			if tf, ok := args["target_file"].(string); ok && strings.TrimSpace(tf) != "" {
				args["file_path"] = strings.TrimSpace(tf)
			} else if rwp, ok := args["relative_workspace_path"].(string); ok && strings.TrimSpace(rwp) != "" {
				args["file_path"] = strings.TrimSpace(rwp)
			}
		}
		if baseCWD == "" {
			if wd, ok := args["workdir"].(string); ok && strings.TrimSpace(wd) != "" {
				baseCWD = strings.TrimSpace(wd)
				in.WorkspacePaths = appendUniquePath(in.WorkspacePaths, baseCWD)
			}
		}
		toolName := strings.TrimSpace(cin.ToolName)
		if toolName == "" && (event == "after-file-edit" || strings.TrimSpace(cin.FilePath) != "") {
			toolName = "afterFileEdit"
		}
		if event == "post-tool-use" || event == "after-file-edit" {
			in.additionalEdits = normalizeCodexToolEditedPath(args, toolName, baseCWD, in.WorkspacePaths)
		}
		in.ToolCall = &hookToolCall{
			ID:   strings.TrimSpace(cin.ToolUseID),
			Name: toolName,
			Args: args,
		}
	}
	return cin, in, baseCWD, nil
}

func stringifyCursorOutput(raw any, errOut *string) string {
	switch tr := raw.(type) {
	case nil:
		return ""
	case string:
		return tr
	case map[string]any:
		if errOut != nil && *errOut == "" {
			if msg, ok := tr["error"].(string); ok && strings.TrimSpace(msg) != "" {
				*errOut = strings.TrimSpace(msg)
			} else if isErr, _ := tr["isError"].(bool); isErr {
				*errOut = "tool error"
			} else if isErr, _ := tr["is_error"].(bool); isErr {
				*errOut = "tool error"
			}
		}
		if b, err := json.Marshal(tr); err == nil {
			return string(b)
		}
		return ""
	default:
		if b, err := json.Marshal(tr); err == nil {
			return string(b)
		}
		return ""
	}
}

func handleCursorHook(event string, cin cursorHookInput, in hookInput) (map[string]any, int) {
	switch event {
	case "session-start":
		return handleCursorSessionStart(in), 0
	case "before-submit-prompt":
		return handleCursorBeforeSubmitPrompt(in)
	case "pre-tool-use":
		return handleCursorPreToolUse(cin, in)
	case "before-mcp-execution":
		return handleCursorBeforeMCPExecution(cin, in)
	case "post-tool-use":
		return handleCursorPostToolUse(cin, in), 0
	case "after-file-edit":
		handleCursorRecordFileEdit(cin, in)
		return map[string]any{}, 0
	case "post-tool-use-failure":
		return handleCursorPostToolUseFailure(cin, in), 0
	case "stop":
		return handleCursorStop(cin, in), 0
	case "after-mcp-execution":
		return map[string]any{}, 0
	default:
		return map[string]any{}, 0
	}
}

func isCursorReadOnlyMode(mode string) bool {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "plan", "ask":
		return true
	default:
		return false
	}
}

func collectCursorPreInvocationContext(in hookInput, contextOnly bool) ([]string, string, bool) {
	if activeconv.IsSyntheticConvID(in.ConversationID) {
		return nil, "", false
	}
	// Local edit advice can be queued even when workspace tracking is off.
	contextParts := drainCursorAdvisories(in.ConversationID)
	tracked := hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) || strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) == "1"
	needs := needsPreInvocationHook(in.ConversationID, in.WorkspacePaths)
	if contextOnly {
		needs = needsPreInvocationContextOnly(in.ConversationID, in.WorkspacePaths)
	}
	if tracked && needs {
		callIn := in
		callIn.ContextOnly = contextOnly
		if contextOnly {
			callIn.Error = ""
			callIn.Result = ""
			callIn.ToolCall = nil
		}
		preInv := callSidecarHook("/api/hooks/pre-invocation", callIn, 150*time.Millisecond)
		if denyMsg, denied := extractCursorDeny(preInv); denied {
			return nil, denyMsg, true
		}
		if ac := extractHookAdditionalContext(preInv); strings.TrimSpace(ac) != "" {
			contextParts = append(contextParts, ac)
		}
	}
	return contextParts, "", false
}

func handleCursorBeforeSubmitPrompt(in hookInput) (map[string]any, int) {
	contextParts, denyMsg, denied := collectCursorPreInvocationContext(in, false)
	if denied {
		return map[string]any{
			"continue":     false,
			"user_message": denyMsg,
		}, 2
	}
	out := map[string]any{"continue": true}
	if len(contextParts) > 0 {
		out["additional_context"] = strings.Join(contextParts, "\n\n")
	}
	return out, 0
}

func handleCursorSessionStart(in hookInput) map[string]any {
	var ctxText string
	if hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) {
		resp := callSidecarHook("/api/hooks/session-start", in, 150*time.Millisecond)
		ctxText = extractHookAdditionalContext(resp)
	}
	ctxText = joinContextText(ctxText, sessionAdvisories(in, hookFormatCursor))
	if strings.TrimSpace(ctxText) == "" {
		return map[string]any{}
	}
	return map[string]any{"additional_context": ctxText}
}

func handleCursorPreToolUse(cin cursorHookInput, in hookInput) (map[string]any, int) {
	if in.ToolCall == nil {
		return map[string]any{"permission": "allow"}, 0
	}

	targetTool, isLazy, isNectere := resolveCursorNectereTool(in, cin)
	var updatedInput map[string]any
	var updated bool

	if isNectere {
		updatedInput, updated = buildCursorUpdatedInput(in, targetTool, isLazy)
		if in.ConversationID != "" && !activeconv.IsSyntheticConvID(in.ConversationID) {
			ticketOut := postCursorPreToolTicket(cin, in, targetTool, isLazy, updatedInput)
			if denyMsg, denied := extractCursorDeny(ticketOut); denied {
				return cursorDenyOutput(denyMsg), 2
			}
		}
	}

	contextParts, denyMsg, denied := collectCursorPreInvocationContext(in, true)
	if denied {
		return cursorDenyOutput(denyMsg), 2
	}

	out := map[string]any{"permission": "allow"}
	if updated && len(updatedInput) > 0 {
		out["updated_input"] = updatedInput
	}
	if len(contextParts) > 0 {
		out["additional_context"] = strings.Join(contextParts, "\n\n")
	}
	return out, 0
}

func handleCursorBeforeMCPExecution(cin cursorHookInput, in hookInput) (map[string]any, int) {
	if in.ToolCall == nil {
		return map[string]any{"permission": "allow"}, 0
	}
	targetTool, isLazy, isNectere := resolveCursorNectereTool(in, cin)
	if !isNectere {
		return map[string]any{"permission": "allow"}, 0
	}
	if in.ConversationID != "" && !activeconv.IsSyntheticConvID(in.ConversationID) {
		var preUpdated map[string]any
		if u, ok := buildCursorUpdatedInput(in, targetTool, isLazy); ok {
			preUpdated = u
		}
		ticketOut := postCursorPreToolTicket(cin, in, targetTool, isLazy, preUpdated)
		if denyMsg, denied := extractCursorDeny(ticketOut); denied {
			return cursorDenyOutput(denyMsg), 2
		}
	}
	return map[string]any{"permission": "allow"}, 0
}

func handleCursorPostToolUse(cin cursorHookInput, in hookInput) map[string]any {
	if in.ToolCall == nil {
		return map[string]any{}
	}
	if !isCursorMCPTool(in.ToolCall.Name, firstNonEmptyStr(cin.MCPServerName, cin.ServerName)) {
		handleCursorRecordFileEdit(cin, in)
		return map[string]any{}
	}

	var advisoryParts []string
	if adv := postEditAdvisory(in, cin.ToolUseID); adv != "" {
		advisoryParts = append(advisoryParts, adv)
	}
	if in.ConversationID != "" && !activeconv.IsSyntheticConvID(in.ConversationID) &&
		(hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) || strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) == "1") {
		if queued := drainCursorAdvisories(in.ConversationID); len(queued) > 0 {
			advisoryParts = append(advisoryParts, queued...)
		}
	}
	if len(advisoryParts) == 0 {
		return map[string]any{}
	}
	advText := strings.Join(advisoryParts, "\n\n")
	if rawOut := strings.TrimRight(in.Result, "\r\n"); rawOut != "" {
		return map[string]any{"updated_mcp_tool_output": rawOut + "\n\n" + advText}
	}
	return map[string]any{"updated_mcp_tool_output": advText}
}

func handleCursorRecordFileEdit(cin cursorHookInput, in hookInput) {
	if adv := postEditAdvisory(in, cin.ToolUseID); adv != "" {
		appendCursorAdvisory(in.ConversationID, adv)
	}
}

func handleCursorPostToolUseFailure(cin cursorHookInput, in hookInput) map[string]any {
	if in.ConversationID == "" || activeconv.IsSyntheticConvID(in.ConversationID) ||
		(!hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) && strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) != "1") {
		return map[string]any{}
	}
	emitTurnLoopHookEvent(
		in,
		hookFormatCursor,
		"post_tool_use_failure",
		firstNonEmptyStr(cin.ToolUseID, cin.GenerationID, in.EventSeq),
		firstNonEmptyStr(cin.GenerationID, in.LogicalTurnID),
		true,
		classifyHookErrorClass(firstNonEmptyStr(cin.Error, cin.ErrorMessage), cin.FailureType),
	)
	var contextParts []string
	if queued := drainCursorAdvisories(in.ConversationID); len(queued) > 0 {
		contextParts = append(contextParts, queued...)
	}
	if needsPreInvocationContextOnly(in.ConversationID, in.WorkspacePaths) {
		ctxIn := in
		ctxIn.ContextOnly = true
		ctxIn.Error = ""
		ctxIn.Result = ""
		ctxIn.ToolCall = nil
		preInv := callSidecarHook("/api/hooks/pre-invocation", ctxIn, 150*time.Millisecond)
		if ac := extractHookAdditionalContext(preInv); strings.TrimSpace(ac) != "" {
			contextParts = append(contextParts, ac)
		}
	}
	if len(contextParts) == 0 {
		return map[string]any{}
	}
	return map[string]any{"additional_context": strings.Join(contextParts, "\n\n")}
}

func handleCursorStop(cin cursorHookInput, in hookInput) map[string]any {
	if !strings.EqualFold(strings.TrimSpace(cin.Status), "completed") || cin.LoopCount >= cursorMaxLoops || shouldSkipStopHook(in) {
		return map[string]any{}
	}
	if _, ok := lookupActiveConv(in.ConversationID); !ok {
		return map[string]any{}
	}
	stopIn := in
	if stopIn.TerminationReason == "" {
		stopIn.TerminationReason = "stop_reason_end_of_turn"
	}
	resp := callSidecarHook("/api/hooks/stop", stopIn, 180*time.Millisecond)
	decision, _ := resp["decision"].(string)
	if decision == "continue" || decision == "block" {
		reason, _ := resp["reason"].(string)
		reason = strings.TrimSpace(reason)
		if reason == "" {
			reason = "Continue executing your active Nectere swarm tasks."
		}
		return map[string]any{"followup_message": reason}
	}
	return map[string]any{}
}

func isCursorMCPTool(toolName, serverName string) bool {
	if strings.TrimSpace(serverName) != "" {
		return true
	}
	trimmed := strings.TrimSpace(toolName)
	lower := strings.ToLower(trimmed)
	return strings.HasPrefix(lower, "mcp:") ||
		strings.HasPrefix(lower, "mcp__") ||
		strings.HasPrefix(lower, "mcp_nectere_") ||
		(strings.HasPrefix(lower, "mcp_") && strings.Contains(lower, "nectere_")) ||
		trimmed == "call_mcp_tool" ||
		isNectereDirectTool(trimmed)
}

func resolveCursorNectereTool(in hookInput, cin cursorHookInput) (targetTool string, isLazy bool, isNectere bool) {
	if in.ToolCall == nil {
		return "", false, false
	}
	name := strings.TrimSpace(in.ToolCall.Name)
	serverName := firstNonEmptyStr(cin.MCPServerName, cin.ServerName)

	if name == "call_mcp_tool" {
		srv, _ := in.ToolCall.Args["ServerName"].(string)
		if srv == "" {
			srv = serverName
		}
		if !isNectereServer(srv) {
			return "", false, false
		}
		tt, _ := in.ToolCall.Args["ToolName"].(string)
		tt = normalizeHookToolName(tt)
		return tt, true, tt != ""
	}

	stripped := name
	if rest, ok := cutFoldPrefix(name, "mcp:"); ok {
		stripped = strings.TrimSpace(rest)
	}
	if srv, tool, ok := splitCursorMCPServerTool(stripped); ok {
		if serverName == "" {
			serverName = srv
		}
		if isNectereServer(serverName) {
			return normalizeHookToolName(tool), false, true
		}
		if serverName != "" && !isNectereServer(serverName) {
			return "", false, false
		}
	}
	if serverName != "" {
		if !isNectereServer(serverName) {
			return "", false, false
		}
		return normalizeHookToolName(stripped), false, true
	}
	if isNectereDirectTool(stripped) {
		return normalizeHookToolName(stripped), false, true
	}
	return "", false, false
}

func splitCursorMCPServerTool(raw string) (server, tool string, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(strings.ToLower(trimmed), "mcp__") {
		rest := trimmed[5:]
		if idx := strings.Index(rest, "__"); idx > 0 && idx+2 < len(rest) {
			return rest[:idx], rest[idx+2:], true
		}
	}
	if idx := strings.Index(trimmed, ":"); idx > 0 && idx+1 < len(trimmed) {
		return trimmed[:idx], trimmed[idx+1:], true
	}
	if idx := strings.Index(trimmed, "/"); idx > 0 && idx+1 < len(trimmed) {
		return trimmed[:idx], trimmed[idx+1:], true
	}
	return "", "", false
}

func cutFoldPrefix(s, prefix string) (string, bool) {
	if len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix) {
		return s[len(prefix):], true
	}
	return s, false
}

func buildCursorUpdatedInput(in hookInput, targetTool string, isLazy bool) (map[string]any, bool) {
	if in.ToolCall == nil {
		return nil, false
	}
	preIn := in
	preIn.ToolCall = &hookToolCall{
		ID:   in.ToolCall.ID,
		Name: in.ToolCall.Name,
		Args: cloneAnyMap(in.ToolCall.Args),
	}
	if !isLazy {
		// Force direct-tool signing path in handlePreToolUse when Cursor prefixes the name.
		preIn.ToolCall.Name = targetTool
	}
	preOut := handlePreToolUse(preIn)
	ow, ok := preOut["overwrite"].(map[string]any)
	if !ok || len(ow) == 0 {
		return nil, false
	}
	updated := cloneAnyMap(in.ToolCall.Args)
	if lazyArgs, ok := ow["Arguments"].(map[string]any); ok && len(ow) == 1 {
		updated["Arguments"] = lazyArgs
		return updated, true
	}
	for k, v := range ow {
		if k == activeconv.CallerRootConvField && v == "" {
			delete(updated, k)
			continue
		}
		updated[k] = v
	}
	return updated, true
}

func postCursorPreToolTicket(cin cursorHookInput, in hookInput, targetTool string, isLazy bool, updatedInput map[string]any) map[string]any {
	return postPreToolTicketToEndpoint("/api/hooks/cursor-pre-tool", cin, in, targetTool, isLazy, updatedInput)
}

func postPreToolTicketToEndpoint(endpoint string, cin cursorHookInput, in hookInput, targetTool string, isLazy bool, updatedInput map[string]any) map[string]any {
	rawArgs := in.ToolCall.Args
	altArgs := updatedInput
	if isLazy {
		if inner, ok := in.ToolCall.Args["Arguments"].(map[string]any); ok {
			rawArgs = inner
		}
		if len(updatedInput) > 0 {
			if innerUpd, ok := updatedInput["Arguments"].(map[string]any); ok {
				altArgs = innerUpd
			}
		} else {
			altArgs = in.ToolCall.Args
		}
	}
	primaryHash := cursorCanonicalArgsSHA256(rawArgs)
	altHash := ""
	if len(altArgs) > 0 {
		h := cursorCanonicalArgsSHA256(altArgs)
		if h != "" && h != primaryHash {
			altHash = h
		}
	}
	req := cursorPreToolTicketReq{
		ConversationID:     in.ConversationID,
		RootConversationID: in.RootConversationID,
		ToolName:           targetTool,
		ArgsSHA256:         primaryHash,
		AltArgsSHA256:      altHash,
		GenerationID:       strings.TrimSpace(cin.GenerationID),
		ToolUseID:          strings.TrimSpace(cin.ToolUseID),
		MCPServerName:      firstNonEmptyStr(cin.MCPServerName, cin.ServerName),
		HookEventName:      firstNonEmptyStr(cin.HookEventName, "preToolUse"),
		WorkspacePaths:     in.WorkspacePaths,
	}
	rt, _, err := in.discoverRuntime()
	return callSidecarJSONWithRuntime(endpoint, req, 120*time.Millisecond, rt, err)
}

func cursorCanonicalArgsSHA256(args map[string]any) string {
	cleaned := stripCallerFields(args)
	if cleaned == nil {
		cleaned = map[string]any{}
	}
	b, err := json.Marshal(cleaned)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func stripCallerFields(src map[string]any) map[string]any {
	if len(src) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(src))
	for k, v := range src {
		if strings.HasPrefix(k, "_caller_") {
			continue
		}
		if sub, ok := v.(map[string]any); ok && k == "Arguments" {
			out[k] = stripCallerFields(sub)
			continue
		}
		out[k] = v
	}
	return out
}

func cloneAnyMap(src map[string]any) map[string]any {
	if len(src) == 0 {
		return make(map[string]any)
	}
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func extractCursorDeny(resp map[string]any) (string, bool) {
	if len(resp) == 0 {
		return "", false
	}
	perm, _ := resp["permission"].(string)
	dec, _ := resp["decision"].(string)
	cont, hasCont := resp["continue"].(bool)
	if !strings.EqualFold(strings.TrimSpace(perm), "deny") &&
		!strings.EqualFold(strings.TrimSpace(dec), "deny") &&
		!(hasCont && !cont) {
		return "", false
	}
	reason := ""
	for _, k := range []string{"agent_message", "user_message", "reason", "message"} {
		if s, ok := resp[k].(string); ok && strings.TrimSpace(s) != "" {
			reason = strings.TrimSpace(s)
			break
		}
	}
	if reason == "" {
		reason = "Blocked by Nectere policy"
	}
	return reason, true
}

func cursorDenyOutput(reason string) map[string]any {
	return map[string]any{
		"permission":    "deny",
		"user_message":  reason,
		"agent_message": reason,
	}
}

func cursorHookStateDir() string {
	for _, base := range activeconv.ActiveConvsBaseDirs() {
		if b := strings.TrimSpace(base); b != "" {
			return filepath.Join(b, "cursor_hook_state")
		}
	}
	return filepath.Join(os.TempDir(), "nectere-cursor-hook-state")
}

func markCursorToolUseSeen(convID, toolUseID string) bool {
	convID = strings.TrimSpace(convID)
	toolUseID = strings.TrimSpace(toolUseID)
	if toolUseID == "" {
		return true
	}
	dir := cursorHookStateDir()
	path := filepath.Join(dir, "seen_"+hookKeyHash(convID)+".json")
	var st cursorSeenToolUsesState
	if raw, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(raw, &st)
	}
	for _, id := range st.IDs {
		if id == toolUseID {
			return false
		}
	}
	st.IDs = append(st.IDs, toolUseID)
	if len(st.IDs) > cursorMaxSeenToolUses {
		st.IDs = st.IDs[len(st.IDs)-cursorMaxSeenToolUses:]
	}
	_ = writeHookStateAtomic(dir, path, st)
	return true
}

func appendCursorAdvisory(convID, advisory string) {
	advisory = strings.TrimSpace(advisory)
	if convID == "" || advisory == "" {
		return
	}
	dir := cursorHookStateDir()
	path := filepath.Join(dir, "adv_"+hookKeyHash(convID)+".json")
	var st cursorAdvisoryState
	if raw, err := os.ReadFile(path); err == nil {
		_ = json.Unmarshal(raw, &st)
	}
	for _, existing := range st.Advisories {
		if existing == advisory {
			return
		}
	}
	st.Advisories = append(st.Advisories, advisory)
	if len(st.Advisories) > cursorMaxQueuedAdvises {
		st.Advisories = st.Advisories[len(st.Advisories)-cursorMaxQueuedAdvises:]
	}
	_ = writeHookStateAtomic(dir, path, st)
}

func drainCursorAdvisories(convID string) []string {
	if strings.TrimSpace(convID) == "" {
		return nil
	}
	path := filepath.Join(cursorHookStateDir(), "adv_"+hookKeyHash(convID)+".json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	_ = os.Remove(path)
	var st cursorAdvisoryState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil
	}
	return st.Advisories
}

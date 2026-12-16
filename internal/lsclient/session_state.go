package lsclient

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

const (
	maxSessionRecentSteps  = 8
	maxSessionReplyExcerpt = 240
	maxSessionErrorExcerpt = 512
	maxSessionStepDetail   = 160
)

// GetCascadeSessionState extracts structured step counts, active mutating tool
// and planner response state, recent errors, compact step tail, and token usage
// for cascadeID.
func (c *Client) GetCascadeSessionState(ctx context.Context, cascadeID string) (*SessionState, error) {
	if c == nil {
		return nil, errors.New("lsclient: nil client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cid := strings.TrimSpace(cascadeID)
	if cid == "" {
		return nil, errors.New("lsclient: cascadeId is required")
	}

	var (
		trajResp *cascadeTrajectoryResp
		trajErr  error
		usage    *TokenUsage
		usageErr error
		wg       sync.WaitGroup
	)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()

	wg.Add(2)
	go func() {
		defer wg.Done()
		trajResp, trajErr = c.fetchCascadeTrajectory(rctx, cid)
		if trajErr != nil {
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		usage, usageErr = c.GetCascadeTokenUsage(rctx, cid)
	}()
	wg.Wait()

	if trajErr != nil {
		return nil, trajErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if usageErr != nil && (errors.Is(usageErr, context.Canceled) || errors.Is(usageErr, context.DeadlineExceeded)) {
		return nil, usageErr
	}

	state := buildSessionState(cid, trajResp)
	if usageErr == nil && usage != nil {
		state.Usage = usage
	}
	return state, nil
}

func buildSessionState(cascadeID string, resp *cascadeTrajectoryResp) *SessionState {
	state := &SessionState{CascadeID: cascadeID}
	if resp == nil {
		return state
	}
	steps := resp.Trajectory.Steps
	state.TrajectoryID = resp.Trajectory.TrajectoryID
	state.Status = resp.Status
	state.StepCount = max(len(steps), int(resp.NumTotalSteps))

	n := len(steps)
	if n == 0 {
		return state
	}
	recentErrStart := max(0, n-4)
	recentStepStart := max(0, n-maxSessionRecentSteps)
	recent := make([]SessionStepSummary, 0, n-recentStepStart)

	for idx, step := range steps {
		cs := classifySessionStep(idx, step)
		switch cs.summary.Category {
		case "user":
			state.UserTurns++
		case "planner":
			state.PlannerResponses++
		case "read":
			state.ReadSteps++
		case "edit":
			state.EditSteps++
		case "command":
			state.CommandSteps++
		case "mcp":
			state.MCPSteps++
		case "checkpoint":
			state.CheckpointCount++
			state.LastCheckpointStep = idx
		}
		if cs.isWaiting {
			state.WaitingStepCount++
		}
		if cs.isErr {
			state.ErrorSteps++
			if idx >= recentErrStart {
				state.RecentErrors++
			}
			if cs.errMsg != "" {
				state.LastError = truncateSessionText(cs.errMsg, maxSessionErrorExcerpt)
			}
		}
		if cs.reply != "" {
			state.LastReplyExcerpt = truncateSessionText(cs.reply, maxSessionReplyExcerpt)
		}
		if cs.reporting {
			state.ReportingWork = true
		}
		if cs.contractPut {
			state.ContractToolCalled = true
		}
		if idx >= recentStepStart {
			recent = append(recent, cs.summary)
		}
		// Any active planner response step keeps ActivePlannerResponse set so
		// callers can defer switching to a planner-completion boundary rather
		// than cancelling in-flight generation.
		if cs.summary.Category == "planner" && cs.isActive {
			state.ActivePlannerResponse = true
		}
		// Any active mutating step (not only the tail step) keeps the gate
		// engaged across parallel tool calls, while a subsequent completed
		// planner turn clears stale active tool state from earlier turns.
		if cs.isActive && cs.summary.Mutating &&
			(cs.summary.Category == "edit" || cs.summary.Category == "command" || cs.summary.Category == "mcp") {
			state.ActiveMutatingTool = true
		} else if cs.summary.Category == "planner" && cs.isDone {
			state.ActiveMutatingTool = false
		}
	}
	if state.CheckpointCount > 0 {
		state.StepsSinceCheckpoint = max(0, state.StepCount-1-state.LastCheckpointStep)
	} else {
		state.StepsSinceCheckpoint = state.StepCount
	}
	if len(recent) > 0 {
		state.RecentSteps = recent
	}
	return state
}

type classifiedSessionStep struct {
	summary     SessionStepSummary
	reply       string
	errMsg      string
	isWaiting   bool
	isErr       bool
	isActive    bool
	isDone      bool
	reporting   bool
	contractPut bool
}

func classifySessionStep(idx int, step map[string]any) classifiedSessionStep {
	rawType := strings.TrimSpace(strVal(step["type"]))
	rawStatus := strings.TrimSpace(strVal(step["status"]))
	shortType := strings.TrimPrefix(strings.ToUpper(rawType), "CORTEX_STEP_TYPE_")

	cs := classifiedSessionStep{
		summary: SessionStepSummary{
			Type:      rawType,
			Status:    rawStatus,
			StepIndex: idx,
		},
		isWaiting: isWaitingStepStatus(rawStatus),
		isActive:  isActiveStepStatus(rawStatus),
		isDone:    isDoneStepStatus(rawStatus),
	}
	isErrStatus := isErrorStepStatus(rawStatus)

	var rawTarget string
	switch {
	case shortType == "USER_INPUT" || shortType == "USER_MESSAGE" || shortType == "USER":
		cs.summary.Category = "user"

	case strings.Contains(shortType, "PLANNER_RESPONSE") || shortType == "AGENT_MESSAGE":
		cs.summary.Category = "planner"
		if pr := jMap(step["plannerResponse"]); pr != nil {
			cs.reply = firstNonEmpty(strVal(pr["modifiedResponse"]), strVal(pr["response"]), strVal(pr["text"]))
			for _, rawTC := range sliceVal(pr["toolCalls"]) {
				if tc := jMap(rawTC); tc != nil {
					name, args := extractToolNameAndArgs(tc)
					if name != "" {
						if matchesToolName(name, "nex_work_report") {
							cs.reporting = true
						}
						if matchesToolName(name, "nex_blackboard_put") {
							cs.contractPut = true
						}
						_ = args
					}
				}
			}
		} else {
			cs.reply = firstNonEmpty(strVal(step["modifiedResponse"]), strVal(step["response"]), strVal(step["text"]))
		}

	case isMCPStepType(shortType, step):
		cs.summary.Category = "mcp"
		toolName, mcpArgs, mcpTarget := extractMCPStepInfo(step)
		cs.summary.ToolName = truncateSessionText(toolName, maxSessionStepDetail)
		rawTarget = mcpTarget
		cs.reporting = matchesToolName(toolName, "nex_work_report")
		cs.contractPut = matchesToolName(toolName, "nex_blackboard_put")
		cs.summary.Mutating = !isReadOnlyMCPStepType(shortType) && isMutatingMCPTool(toolName, mcpArgs)

	case isEditStepType(shortType, step):
		cs.summary.Category = "edit"
		cs.summary.Mutating = true
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType), "edit"), maxSessionStepDetail)
		rawTarget = extractEditStepTarget(step)

	case isCommandStepType(shortType, step):
		cs.summary.Category = "command"
		cs.summary.Mutating = true
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType), "run_command"), maxSessionStepDetail)
		rawTarget = extractCommandStepTarget(step)

	case isReadStepType(shortType, step):
		cs.summary.Category = "read"
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType), "read"), maxSessionStepDetail)
		rawTarget = extractReadStepTarget(step)

	case shortType == "CHECKPOINT":
		cs.summary.Category = "checkpoint"

	case shortType == "ERROR_MESSAGE" || shortType == "ERROR" || step["errorMessage"] != nil:
		cs.summary.Category = "error"
		cs.isErr = true

	case shortType == "ASK_USER" || shortType == "ASK_QUESTION":
		cs.summary.Category = "waiting"

	default:
		cs.summary.Category = "other"
		cs.summary.ToolName = truncateSessionText(firstNonEmpty(extractDirectToolName(step), strings.ToLower(shortType)), maxSessionStepDetail)
	}

	if rawTarget != "" {
		cs.summary.Target = truncateSessionText(collapseWhitespaceLines(rawTarget), maxSessionStepDetail)
	}
	if isErrStatus {
		cs.isErr = true
	}
	if cs.isErr {
		cs.errMsg = extractStepErrorMessage(step)
		if cs.errMsg != "" {
			cs.summary.Error = truncateSessionText(collapseWhitespaceLines(cs.errMsg), maxSessionStepDetail)
		}
	}
	return cs
}

func isActiveStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_RUNNING" ||
		s == "CORTEX_STEP_STATUS_PENDING" ||
		s == "CORTEX_STEP_STATUS_GENERATING" ||
		s == "RUNNING" ||
		s == "PENDING" ||
		s == "GENERATING" ||
		s == "ACTIVE" ||
		s == "IN_PROGRESS" ||
		s == "IN-PROGRESS" ||
		s == "EXECUTING" ||
		s == "QUEUED" ||
		strings.HasSuffix(s, "_RUNNING") ||
		strings.HasSuffix(s, "_PENDING") ||
		strings.HasSuffix(s, "_GENERATING") ||
		strings.HasSuffix(s, "_ACTIVE") ||
		strings.HasSuffix(s, "_IN_PROGRESS")
}

func isWaitingStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_WAITING" || s == "WAITING" || strings.HasSuffix(s, "_WAITING")
}

func isErrorStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_ERROR" ||
		s == "CORTEX_STEP_STATUS_FAILED" ||
		s == "ERROR" ||
		s == "FAILED" ||
		strings.HasSuffix(s, "_ERROR") ||
		strings.HasSuffix(s, "_FAILED")
}

func isDoneStepStatus(status string) bool {
	s := strings.ToUpper(strings.TrimSpace(status))
	return s == "CORTEX_STEP_STATUS_DONE" ||
		s == "CORTEX_STEP_STATUS_COMPLETED" ||
		s == "DONE" ||
		s == "COMPLETED" ||
		strings.HasSuffix(s, "_DONE") ||
		strings.HasSuffix(s, "_COMPLETED")
}

func isMCPStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		if shortType == "MCP_TOOL" || shortType == "CALL_MCP_TOOL" || shortType == "MCP" ||
			shortType == "MCP_TOOL_CALL" || shortType == "MCP_RESOURCE" ||
			shortType == "READ_MCP_RESOURCE" || shortType == "LIST_MCP_RESOURCES" ||
			strings.Contains(shortType, "MCP") {
			return true
		}
		return false
	}
	return jMap(step["mcpTool"]) != nil || jMap(step["callMcpTool"]) != nil || jMap(step["mcp"]) != nil || jMap(step["mcpToolCall"]) != nil
}

func isReadOnlyMCPStepType(shortType string) bool {
	if len(shortType) > 2048 || !isPrintableASCIIStep(shortType) {
		return false
	}
	in := DefaultDecideReadOnlyMCPStepTypeInput()
	in.StepType = shortType
	res, err := DecideReadOnlyMCPStepType(in)
	return err == nil && res == "yes"
}

func isPrintableASCIIStep(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func isEditStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		switch shortType {
		case "WRITE_TO_FILE", "WRITE_FILE", "EDIT_FILE", "REPLACE_FILE_CONTENT",
			"MULTI_REPLACE_FILE_CONTENT", "CODE_ACTION", "APPLY_PATCH", "SAVE_FILE",
			"CREATE_FILE", "DELETE_FILE", "REMOVE_FILE", "RENAME_FILE", "MOVE_FILE", "EDIT_NOTEBOOK":
			return true
		}
		for _, pfx := range []string{"WRITE_", "EDIT_", "REPLACE_", "MULTI_REPLACE_", "DELETE_", "APPLY_PATCH"} {
			if strings.HasPrefix(shortType, pfx) {
				return true
			}
		}
		return false
	}
	return jMap(step["writeToFile"]) != nil || jMap(step["replaceFileContent"]) != nil ||
		jMap(step["multiReplaceFileContent"]) != nil || jMap(step["editFile"]) != nil ||
		jMap(step["writeFile"]) != nil || jMap(step["codeAction"]) != nil || jMap(step["deleteFile"]) != nil
}

func isCommandStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		switch shortType {
		case "RUN_COMMAND", "SEND_COMMAND_INPUT", "EXEC_COMMAND", "COMMAND", "BASH", "SHELL":
			return true
		}
		return false
	}
	return jMap(step["runCommand"]) != nil || jMap(step["sendCommandInput"]) != nil
}

func isReadStepType(shortType string, step map[string]any) bool {
	if shortType != "" {
		switch shortType {
		case "VIEW_FILE", "VIEW_FILE_OUTLINE", "VIEW_CODE_ITEM", "VIEW_CONTENT_CHUNK",
			"READ_FILE", "READ_URL_CONTENT", "READ_BROWSER_PAGE", "READ_TERMINAL",
			"READ_RESOURCE", "READ_KNOWLEDGE", "LIST_DIR", "LIST_DIRECTORY", "LIST_RESOURCES",
			"FIND_BY_NAME", "FIND_FILES", "FIND", "GREP_SEARCH", "GREP",
			"CODE_SEARCH", "CODEBASE_SEARCH", "SEARCH_WEB",
			"TRAJECTORY_SEARCH", "MEMORY_SEARCH", "COMMAND_STATUS":
			return true
		}
		for _, pfx := range []string{"VIEW_", "READ_", "LIST_", "FIND_", "GREP_", "SEARCH_"} {
			if strings.HasPrefix(shortType, pfx) {
				return true
			}
		}
		return false
	}
	return jMap(step["viewFile"]) != nil || jMap(step["viewFileOutline"]) != nil ||
		jMap(step["viewCodeItem"]) != nil || jMap(step["readFile"]) != nil ||
		jMap(step["listDir"]) != nil || jMap(step["findByName"]) != nil ||
		jMap(step["grepSearch"]) != nil || jMap(step["searchWeb"]) != nil ||
		jMap(step["commandStatus"]) != nil
}

func extractDirectToolName(step map[string]any) string {
	for _, k := range []string{"toolName", "tool_name", "name"} {
		if s := strings.TrimSpace(strVal(step[k])); s != "" {
			return s
		}
	}
	if tc := jMap(step["toolCall"]); tc != nil {
		if s := firstNonEmpty(strVal(tc["toolName"]), strVal(tc["tool_name"]), strVal(tc["name"]), strVal(tc["tool"])); s != "" {
			return s
		}
	}
	if meta := jMap(step["metadata"]); meta != nil {
		if tc := jMap(meta["toolCall"]); tc != nil {
			if s := firstNonEmpty(strVal(tc["toolName"]), strVal(tc["tool_name"]), strVal(tc["name"]), strVal(tc["tool"])); s != "" {
				return s
			}
		}
	}
	return ""
}

func decodeStepArgsMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	for _, k := range []string{"arguments", "Arguments", "args", "input", "parameters"} {
		if sub := jMap(m[k]); sub != nil {
			return sub
		}
		if raw := strings.TrimSpace(strVal(m[k])); raw != "" && strings.HasPrefix(raw, "{") {
			var parsed map[string]any
			if json.Unmarshal([]byte(raw), &parsed) == nil && parsed != nil {
				return parsed
			}
		}
	}
	for _, k := range []string{"argumentsJson", "arguments_json", "argsJson", "args_json"} {
		if raw := strings.TrimSpace(strVal(m[k])); raw != "" && strings.HasPrefix(raw, "{") {
			var parsed map[string]any
			if json.Unmarshal([]byte(raw), &parsed) == nil && parsed != nil {
				return parsed
			}
		}
	}
	return nil
}

func unwrapCallMCPTool(name string, args map[string]any) (string, map[string]any) {
	if (name == "" || strings.EqualFold(name, "call_mcp_tool")) && args != nil {
		if inner := firstNonEmpty(strVal(args["ToolName"]), strVal(args["toolName"]), strVal(args["tool_name"]), strVal(args["name"])); inner != "" {
			name = inner
			if nested := decodeStepArgsMap(args); nested != nil {
				args = nested
			}
		}
	}
	return name, args
}

func extractToolNameAndArgs(m map[string]any) (string, map[string]any) {
	if m == nil {
		return "", nil
	}
	name := firstNonEmpty(
		strVal(m["toolName"]), strVal(m["tool_name"]),
		strVal(m["name"]), strVal(m["tool"]),
		strVal(m["mcpToolName"]), strVal(m["mcp_tool_name"]),
	)
	if name == "" {
		if fn := jMap(m["function"]); fn != nil {
			name = firstNonEmpty(strVal(fn["name"]), strVal(fn["toolName"]))
			if args := decodeStepArgsMap(fn); args != nil {
				return unwrapCallMCPTool(name, args)
			}
		}
	}
	return unwrapCallMCPTool(name, decodeStepArgsMap(m))
}

func extractMCPStepInfo(step map[string]any) (toolName string, args map[string]any, target string) {
	candidates := []map[string]any{
		jMap(step["mcpTool"]),
		jMap(step["callMcpTool"]),
		jMap(step["mcpToolCall"]),
		jMap(step["mcp"]),
		jMap(step["toolCall"]),
		jMap(jMap(step["metadata"])["toolCall"]),
		jMap(jMap(step["requestedInteraction"])["mcp"]),
		step,
	}
	for _, c := range candidates {
		if c == nil {
			continue
		}
		n, a := extractToolNameAndArgs(c)
		if toolName == "" && n != "" {
			toolName = n
		}
		if args == nil && a != nil {
			args = a
		}
		if target == "" {
			target = firstNonEmpty(strVal(c["serverName"]), strVal(c["server_name"]), strVal(c["server"]))
		}
	}
	toolName, args = unwrapCallMCPTool(toolName, args)
	if target == "" && args != nil {
		target = firstNonEmpty(strVal(args["task_name"]), strVal(args["action"]), strVal(args["domain"]), strVal(args["ServerName"]), strVal(args["serverName"]))
	}
	return toolName, args, target
}

func extractEditStepTarget(step map[string]any) string {
	for _, k := range []string{"writeToFile", "replaceFileContent", "multiReplaceFileContent", "editFile", "writeFile", "codeAction", "deleteFile"} {
		if sub := jMap(step[k]); sub != nil {
			if t := firstNonEmpty(
				strVal(sub["targetFile"]), strVal(sub["target_file"]),
				strVal(sub["filePath"]), strVal(sub["file_path"]),
				strVal(sub["absolutePath"]), strVal(sub["absolute_path"]),
				strVal(sub["path"]),
			); t != "" {
				return t
			}
		}
	}
	return firstNonEmpty(strVal(step["targetFile"]), strVal(step["filePath"]), strVal(step["path"]))
}

func extractCommandStepTarget(step map[string]any) string {
	if rc := jMap(step["runCommand"]); rc != nil {
		if t := firstNonEmpty(strVal(rc["commandLine"]), strVal(rc["command_line"]), strVal(rc["command"]), strVal(rc["cmd"])); t != "" {
			return t
		}
	}
	if sci := jMap(step["sendCommandInput"]); sci != nil {
		if t := firstNonEmpty(strVal(sci["commandId"]), strVal(sci["command_id"]), strVal(sci["input"])); t != "" {
			return t
		}
	}
	return firstNonEmpty(strVal(step["commandLine"]), strVal(step["command"]))
}

func extractReadStepTarget(step map[string]any) string {
	for _, k := range []string{"viewFile", "viewFileOutline", "viewCodeItem", "readFile", "listDir", "listDirectory", "findByName", "grepSearch", "searchWeb", "readUrlContent", "commandStatus"} {
		if sub := jMap(step[k]); sub != nil {
			if t := firstNonEmpty(
				strVal(sub["absolutePath"]), strVal(sub["absolute_path"]),
				strVal(sub["filePath"]), strVal(sub["file_path"]),
				strVal(sub["targetFile"]), strVal(sub["path"]),
				strVal(sub["directoryPath"]), strVal(sub["directory_path"]),
				strVal(sub["searchDirectory"]), strVal(sub["query"]),
				strVal(sub["pattern"]), strVal(sub["url"]),
				strVal(sub["commandId"]), strVal(sub["command_id"]),
			); t != "" {
				return t
			}
		}
	}
	return firstNonEmpty(strVal(step["absolutePath"]), strVal(step["path"]), strVal(step["query"]))
}

func extractStepErrorMessage(step map[string]any) string {
	extractErrObj := func(v any) string {
		if s := strings.TrimSpace(strVal(v)); s != "" {
			return s
		}
		if m := jMap(v); m != nil {
			if t := firstNonEmpty(
				strVal(m["userErrorMessage"]), strVal(m["user_error_message"]),
				strVal(m["message"]), strVal(m["shortError"]), strVal(m["short_error"]),
				strVal(m["details"]), strVal(m["error"]),
			); t != "" {
				return t
			}
			if inner := jMap(m["error"]); inner != nil {
				if t := firstNonEmpty(
					strVal(inner["userErrorMessage"]), strVal(inner["user_error_message"]),
					strVal(inner["message"]), strVal(inner["shortError"]), strVal(inner["details"]),
				); t != "" {
					return t
				}
			}
		}
		return ""
	}
	if t := extractErrObj(step["errorMessage"]); t != "" {
		return t
	}
	if t := extractErrObj(step["error"]); t != "" {
		return t
	}
	for _, k := range []string{"runCommand", "sendCommandInput", "mcpTool", "callMcpTool", "mcpToolCall", "mcp", "writeToFile", "replaceFileContent", "multiReplaceFileContent", "editFile", "viewFile"} {
		if sub := jMap(step[k]); sub != nil {
			if t := firstNonEmpty(extractErrObj(sub["error"]), extractErrObj(sub["errorMessage"]), strVal(sub["stderr"])); t != "" {
				return t
			}
		}
	}
	return ""
}

func matchesToolName(toolName, target string) bool {
	low := strings.ToLower(strings.TrimSpace(toolName))
	if low == "" || target == "" {
		return false
	}
	if low == target {
		return true
	}
	for _, sep := range []string{"/", ":", ".", "_"} {
		if strings.HasSuffix(low, sep+target) {
			return true
		}
	}
	return false
}

var (
	readOnlyMCPExactTools = []string{
		"nex_swarm_status",
		"nex_board_read",
		"nex_artifact_read",
		"nex_blackboard_query",
		"nex_proof_export",
		"nex_federation_peers",
		"nex_wait",
		"read_resource",
		"list_resources",
		"list_resource_templates",
		"read_file",
		"view_file",
		"view_file_outline",
		"view_code_item",
		"list_dir",
		"find_by_name",
		"grep_search",
		"search_web",
	}
	readOnlyMCPPrefixes = []string{
		"read_", "get_", "list_", "search_", "view_", "inspect_", "describe_", "find_", "grep_", "query_", "status_",
	}
	mutatingMCPTokens = []string{
		"write", "edit", "delete", "remove", "create", "update", "patch", "put", "post", "run", "exec", "kill", "prune", "merge", "commit", "push", "apply",
	}
)

func isMutatingMCPTool(toolName string, args map[string]any) bool {
	low := strings.ToLower(strings.TrimSpace(toolName))
	if low == "" {
		return true
	}
	for _, ro := range readOnlyMCPExactTools {
		if matchesToolName(low, ro) {
			return false
		}
	}
	if matchesToolName(low, "nex_workspace") && args != nil {
		act := strings.ToLower(firstNonEmpty(strVal(args["action"]), strVal(args["Action"])))
		if act == "status" || act == "read" {
			return false
		}
		return true
	}
	base := low
	for _, sep := range []string{"/", ":", "."} {
		if i := strings.LastIndex(base, sep); i >= 0 && i+1 < len(base) {
			base = base[i+1:]
		}
	}
	tokens := strings.FieldsFunc(base, func(r rune) bool { return r == '_' || r == '-' })
	for _, tok := range tokens {
		if slices.Contains(mutatingMCPTokens, tok) {
			return true
		}
	}
	for _, pfx := range readOnlyMCPPrefixes {
		if strings.HasPrefix(base, pfx) {
			return false
		}
	}
	switch base {
	case "read", "status", "query", "search", "list", "view", "inspect", "describe", "ping", "health":
		return false
	}
	return true
}

func collapseWhitespaceLines(s string) string {
	if !strings.ContainsAny(s, "\r\n\t") {
		return strings.TrimSpace(s)
	}
	return strings.Join(strings.Fields(s), " ")
}

func truncateSessionText(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	const ellipsis = "..."
	limit, suffix := maxBytes, ""
	if maxBytes > len(ellipsis) {
		limit, suffix = maxBytes-len(ellipsis), ellipsis
	}
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	if suffix == "" {
		return s[:limit]
	}
	return strings.TrimSpace(s[:limit]) + suffix
}

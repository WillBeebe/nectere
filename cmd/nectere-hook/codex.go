package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	hookFormatAuto         = "auto"
	hookFormatAntigravity  = activeconv.AntigravityHostID
	hookFormatCodex        = "codex"
	hookFormatCursor       = "cursor"
	hookFormatClaude       = "claude"
	hookFormatOpenCode     = "opencode"
	hookFormatAgentPlugins = "agent-plugins"
)

type codexHookInput struct {
	SessionID            string   `json:"session_id"`
	ThreadID             string   `json:"thread_id,omitempty"`
	ConversationID       string   `json:"conversation_id,omitempty"`
	RootConversationID   string   `json:"root_conversation_id,omitempty"`
	RootSessionID        string   `json:"root_session_id,omitempty"`
	ParentConversationID string   `json:"parent_conversation_id,omitempty"`
	ParentSessionID      string   `json:"parent_session_id,omitempty"`
	CWD                  string   `json:"cwd,omitempty"`
	WorkspacePaths       []string `json:"workspace_paths,omitempty"`
	TranscriptPath       string   `json:"transcript_path,omitempty"`
	HookEventName        string   `json:"hook_event_name,omitempty"`
	Model                string   `json:"model,omitempty"`
	TurnID               string   `json:"turn_id,omitempty"`
	StepIdx              int      `json:"step_idx,omitempty"`
	InvocationNum        int      `json:"invocation_num,omitempty"`
	PermissionMode       string   `json:"permission_mode,omitempty"`
	ReadOnly             bool     `json:"read_only,omitempty"`
	Prompt               string   `json:"prompt,omitempty"`
	StopHookActive       bool     `json:"stop_hook_active,omitempty"`
	ContinuationActive   bool     `json:"continuation_active,omitempty"`
	FullyIdle            *bool    `json:"fully_idle,omitempty"`
	TerminationReason    string   `json:"termination_reason,omitempty"`
	Reason               string   `json:"reason,omitempty"`
	ToolName             string   `json:"tool_name,omitempty"`
	ToolUseID            string   `json:"tool_use_id,omitempty"`
	ToolInput            any      `json:"tool_input,omitempty"`
	ToolResponse         any      `json:"tool_response,omitempty"`
	Error                string   `json:"error,omitempty"`
}

func parseHookCLI(args []string) (format string, event string, rawEvent string, showVersion bool) {
	format = normalizeHookFormat(os.Getenv("NECTERE_HOOK_FORMAT"))
	if format == "" {
		format = hookFormatAuto
	}
	for i := 0; i < len(args); i++ {
		arg := strings.TrimSpace(args[i])
		if arg == "" {
			continue
		}
		if arg == "--version" || arg == "-version" {
			return format, "", "", true
		}
		if val, ok := strings.CutPrefix(arg, "--format="); ok {
			if nf := normalizeHookFormat(val); nf != "" {
				format = nf
			}
			continue
		}
		if val, ok := strings.CutPrefix(arg, "-format="); ok {
			if nf := normalizeHookFormat(val); nf != "" {
				format = nf
			}
			continue
		}
		if arg == "--format" || arg == "-format" {
			if i+1 < len(args) {
				if nf := normalizeHookFormat(args[i+1]); nf != "" {
					format = nf
				}
				i++
			}
			continue
		}
		if strings.HasPrefix(arg, "-") {
			continue
		}
		if event == "" {
			rawEvent = arg
			event = normalizeHookEvent(arg)
		}
	}
	return format, event, rawEvent, false
}

func normalizeHookFormat(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	if builtin, ok := normalizeBuiltinHookFormat(s); ok {
		return builtin
	}
	return lookupHookFormatAlias(s)
}

func normalizeHookEvent(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "session-start", "sessionstart", "session_start":
		return "session-start"
	case "before-submit-prompt", "beforesubmitprompt":
		return "before-submit-prompt"
	case "pre-tool-use", "pretooluse", "pre_tool_use":
		return "pre-tool-use"
	case "before-mcp-execution", "beforemcpexecution":
		return "before-mcp-execution"
	case "pre-invocation", "preinvocation", "pre_invocation", "user-prompt-submit", "userpromptsubmit", "user_prompt_submit", "pre-model-request", "premodelrequest":
		return "pre-invocation"
	case "post-tool-use", "posttooluse", "post_tool_use":
		return "post-tool-use"
	case "after-file-edit", "afterfileedit":
		return "after-file-edit"
	case "post-tool-use-failure", "posttoolusefailure", "post_tool_use_failure":
		return "post-tool-use-failure"
	case "session-error", "session.error", "session_error":
		return "session-error"
	case "message-aborted", "message.aborted", "message_aborted":
		return "message-aborted"
	case "stop":
		return "stop"
	case "after-mcp-execution", "aftermcpexecution":
		return "after-mcp-execution"
	default:
		return strings.ToLower(strings.TrimSpace(raw))
	}
}

func isPreModelRequestEvent(cliEvent, jsonEventName string) bool {
	for _, ev := range []string{cliEvent, jsonEventName} {
		switch strings.ToLower(strings.TrimSpace(ev)) {
		case "pre-model-request", "premodelrequest":
			return true
		}
	}
	return false
}

var (
	codexStrongKeys = []string{
		"session_id", "hook_event_name", "tool_name", "tool_input",
		"tool_use_id", "tool_response", "transcript_path", "stop_hook_active", "cwd",
	}
	codexAnyKeys = append(append([]string(nil), codexStrongKeys...),
		"thread_id", "conversation_id", "root_conversation_id", "root_session_id",
		"parent_conversation_id", "parent_session_id", "workspace_paths",
		"turn_id", "step_idx", "invocation_num", "permission_mode", "prompt",
		"continuation_active", "termination_reason",
	)
	antigravityCamelKeys = []string{
		"conversationId", "rootConversationId", "parentConversationId",
		"workspacePaths", "stepIdx", "invocationNum", "hookEventName",
		"terminationReason", "continuationActive", "toolCall",
		"lastUserInput", "artifactDirectoryPath", "promptSubmitUnixNano",
	}
	claudeHookEnvKeys = []string{
		"CLAUDE_PROJECT_DIR",
		"CLAUDE_PLUGIN_ROOT",
		"CLAUDE_CODE_ENTRYPOINT",
		"CLAUDECODE",
		"CLAUDE_CONFIG_DIR",
		"CLAUDE_PLUGIN_DATA",
		"CLAUDE_CODE_SESSION_ID",
	}
	openCodeHookEnvKeys = []string{
		"OPENCODE",
		"OPENCODE_CONFIG",
		"OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT",
		"OPENCODE_CLIENT",
		"OPENCODE_SERVER_URL",
		"OPENCODE_BIN_PATH",
		"OPENCODE_NECTERE_ROOT",
	}
)

func hasAnyNonEmptyEnv(keys []string) bool {
	for _, k := range keys {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return true
		}
	}
	return false
}

func hasClaudeHookEnv() bool {
	return hasAnyNonEmptyEnv(claudeHookEnvKeys)
}

func hasOpenCodeHookEnv() bool {
	return hasAnyNonEmptyEnv(openCodeHookEnvKeys)
}

func detectHookFormat(requestedFormat string, raw []byte) string {
	if nf := normalizeHookFormat(requestedFormat); nf != "" && nf != hookFormatAuto {
		return nf
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil || len(keys) == 0 {
		if hasClaudeHookEnv() {
			return hookFormatClaude
		}
		if hasOpenCodeHookEnv() {
			return hookFormatOpenCode
		}
		return hookFormatAntigravity
	}
	hasKey := func(list []string) bool {
		for _, k := range list {
			if _, ok := keys[k]; ok {
				return true
			}
		}
		return false
	}
	// Cursor-unique keys always take precedence before all other heuristics.
	if hasKey(cursorStrongKeys) {
		return hookFormatCursor
	}
	hasAntigravityCamel := hasKey(antigravityCamelKeys)
	hasCodexExec := hasKey([]string{"session_id", "tool_name", "tool_input", "tool_use_id", "tool_response", "stop_hook_active"})
	if hasAntigravityCamel && !hasCodexExec {
		return hookFormatAntigravity
	}
	if rawEvent, ok := keys["hook_event_name"]; ok {
		var eventName string
		if json.Unmarshal(rawEvent, &eventName) == nil && isCursorUniqueEvent(eventName) {
			return hookFormatCursor
		}
	}
	if hasClaudeHookEnv() {
		return hookFormatClaude
	}
	if hasOpenCodeHookEnv() {
		return hookFormatOpenCode
	}
	hasCodexStrong := hasKey(codexStrongKeys)
	if hasCodexStrong {
		return hookFormatCodex
	}
	if hasAntigravityCamel {
		return hookFormatAntigravity
	}
	if hasKey(codexAnyKeys) {
		return hookFormatCodex
	}
	return hookFormatAntigravity
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func appendUniquePath(dst []string, raw string) []string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return dst
	}
	for _, ex := range dst {
		if ex == p {
			return dst
		}
	}
	return append(dst, p)
}

func parseCodexInput(raw []byte) (hookInput, string, error) {
	var cin codexHookInput
	if err := json.Unmarshal(raw, &cin); err != nil {
		return hookInput{}, "", err
	}
	ws := make([]string, 0, len(cin.WorkspacePaths)+1)
	for _, p := range cin.WorkspacePaths {
		ws = appendUniquePath(ws, p)
	}
	ws = appendUniquePath(ws, cin.CWD)

	errStr := strings.TrimSpace(cin.Error)
	resultStr := ""
	switch tr := cin.ToolResponse.(type) {
	case string:
		resultStr = tr
	case map[string]any:
		if errStr == "" {
			if msg, ok := tr["error"].(string); ok && strings.TrimSpace(msg) != "" {
				errStr = strings.TrimSpace(msg)
			} else if isErr, _ := tr["isError"].(bool); isErr {
				errStr = "tool error"
			} else if isErr, _ := tr["is_error"].(bool); isErr {
				errStr = "tool error"
			}
		}
		if b, mErr := json.Marshal(tr); mErr == nil {
			resultStr = string(b)
		}
	case nil:
	default:
		if b, mErr := json.Marshal(tr); mErr == nil {
			resultStr = string(b)
		}
	}

	in := hookInput{
		codex:                true,
		Host:                 hookFormatCodex,
		ConversationID:       firstNonEmptyStr(cin.SessionID, cin.ConversationID, cin.ThreadID),
		RootConversationID:   firstNonEmptyStr(cin.RootConversationID, cin.RootSessionID),
		ParentConversationID: firstNonEmptyStr(cin.ParentConversationID, cin.ParentSessionID),
		WorkspacePaths:       ws,
		EventSeq:             firstNonEmptyStr(cin.ToolUseID, cin.TurnID),
		LogicalTurnID:        strings.TrimSpace(cin.TurnID),
		StepIdx:              cin.StepIdx,
		InvocationNum:        cin.InvocationNum,
		HookEventName:        strings.TrimSpace(cin.HookEventName),
		TerminationReason:    firstNonEmptyStr(cin.TerminationReason, cin.Reason),
		ContinuationActive:   cin.StopHookActive || cin.ContinuationActive,
		FullyIdle:            cin.FullyIdle,
		Result:               resultStr,
		Error:                errStr,
		ReadOnly:             cin.ReadOnly || strings.EqualFold(strings.TrimSpace(cin.PermissionMode), "plan"),
	}
	if in.FullyIdle == nil {
		var camel struct {
			FullyIdle *bool `json:"fullyIdle"`
		}
		if json.Unmarshal(raw, &camel) == nil && camel.FullyIdle != nil {
			in.FullyIdle = camel.FullyIdle
		}
	}

	if strings.TrimSpace(cin.ToolName) != "" || cin.ToolInput != nil {
		args := parseCodexToolInput(cin.ToolInput)
		baseCWD := strings.TrimSpace(cin.CWD)
		if baseCWD == "" {
			if wd, ok := args["workdir"].(string); ok && strings.TrimSpace(wd) != "" {
				baseCWD = strings.TrimSpace(wd)
				ws = appendUniquePath(ws, baseCWD)
			}
		}
		in.WorkspacePaths = ws
		in.ToolCall = &hookToolCall{
			ID:   strings.TrimSpace(cin.ToolUseID),
			Name: strings.TrimSpace(cin.ToolName),
			Args: args,
		}
		return in, baseCWD, nil
	}
	return in, strings.TrimSpace(cin.CWD), nil
}

// The stdio bridge starts its daemon on the first tool call. A cold Codex
// session needs that daemon's signing key before sending the call.
func startCodexRuntime() (*activeconv.RuntimeInfo, error) {
	root := os.Getenv("PLUGIN_ROOT")
	if !filepath.IsAbs(root) {
		return nil, errors.New("Codex hook requires an absolute PLUGIN_ROOT")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	args := []string{"daemon", "start", "--host", "codex", "--plugin-root", root, "--timeout", "10s", "--json"}
	if path := strings.TrimSpace(os.Getenv("NECTERE_RUNTIME_FILE")); path != "" {
		args = append(args, "--runtime-file", path)
	}
	cmd := exec.CommandContext(ctx, filepath.Join(root, "bin", "dag-ctl"), args...)
	raw, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var response struct {
		Runtime *activeconv.RuntimeInfo `json:"runtime"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, err
	}
	if response.Runtime == nil {
		return nil, errors.New("Codex daemon start returned no runtime")
	}
	return response.Runtime, nil
}

func parseCodexToolInput(raw any) map[string]any {
	args := make(map[string]any)
	switch v := raw.(type) {
	case map[string]any:
		for k, val := range v {
			args[k] = val
		}
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed != "" {
			var decoded map[string]any
			if strings.HasPrefix(trimmed, "{") && json.Unmarshal([]byte(trimmed), &decoded) == nil && decoded != nil {
				return decoded
			}
			args["input"] = v
		}
	}
	return args
}

func normalizeCodexToolEditedPath(args map[string]any, toolName, cwd string, wsPaths []string) []string {
	if args == nil {
		return nil
	}
	var cands []string
	p := extractEditedPath(args)
	if p == "" {
		for _, patchKey := range []string{"patch", "input", "patch_text", "diff", "raw"} {
			if rawPatch, ok := args[patchKey].(string); ok && strings.TrimSpace(rawPatch) != "" {
				cands = append(cands, extractPatchEditedPaths(rawPatch)...)
			}
		}
		if len(cands) == 0 && isShellToolName(toolName) {
			for _, cmdKey := range []string{"command", "cmd", "script"} {
				if rawCmd, ok := args[cmdKey].(string); ok && strings.TrimSpace(rawCmd) != "" {
					cands = append(cands, extractShellCommandEditedPaths(rawCmd)...)
				}
			}
		}
		p = pickBestEditedPath(cands, cwd, wsPaths)
	}
	if p == "" {
		return nil
	}
	if !filepath.IsAbs(p) && strings.TrimSpace(cwd) != "" {
		p = filepath.Join(strings.TrimSpace(cwd), p)
	}
	if _, exists := args["file_path"]; !exists || !filepath.IsAbs(extractEditedPath(args)) {
		args["file_path"] = p
	}
	return additionalPatchPaths(cands, p, cwd)
}

func isShellToolName(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "shell_command", "shell", "bash", "run_command":
		return true
	default:
		return false
	}
}

func pickBestEditedPath(cands []string, cwd string, wsPaths []string) string {
	if len(cands) == 0 {
		return ""
	}
	resolve := func(p string) string {
		if !filepath.IsAbs(p) && strings.TrimSpace(cwd) != "" {
			return filepath.Join(strings.TrimSpace(cwd), p)
		}
		return p
	}
	for _, c := range cands {
		if matchWorkspaceKey(resolve(c), wsPaths) != "" {
			return c
		}
	}
	return cands[0]
}

func extractPatchEditedPaths(patch string) []string {
	var paths []string
	for _, line := range strings.Split(patch, "\n") {
		trimmed := strings.TrimSpace(line)
		for _, prefix := range []string{"*** Update File:", "*** Add File:", "*** Delete File:", "*** Move to:"} {
			if rest, ok := strings.CutPrefix(trimmed, prefix); ok {
				if p := cleanExtractedPath(rest); p != "" {
					paths = appendUniquePath(paths, p)
				}
			}
		}
		if rest, ok := strings.CutPrefix(trimmed, "+++ "); ok {
			p := strings.TrimSpace(strings.SplitN(rest, "\t", 2)[0])
			if p != "" && p != "/dev/null" {
				p = strings.TrimPrefix(p, "b/")
				if cleaned := cleanExtractedPath(p); cleaned != "" {
					paths = appendUniquePath(paths, cleaned)
				}
			}
		}
	}
	return paths
}

func extractShellCommandEditedPaths(cmd string) []string {
	if paths := extractPatchEditedPaths(cmd); len(paths) > 0 {
		return paths
	}
	var paths []string
	for _, seg := range strings.FieldsFunc(cmd, func(r rune) bool { return r == '\n' || r == ';' || r == '&' || r == '|' }) {
		fields := strings.Fields(strings.TrimSpace(seg))
		for i := 0; i < len(fields); i++ {
			f := fields[i]
			switch {
			case f == ">" || f == ">>" || f == "1>" || f == "1>>":
				if i+1 < len(fields) {
					if p := cleanExtractedPath(fields[i+1]); p != "" {
						paths = appendUniquePath(paths, p)
					}
					i++
				}
			case strings.HasPrefix(f, ">>") || strings.HasPrefix(f, ">"):
				raw := strings.TrimLeft(f, "1>")
				if p := cleanExtractedPath(raw); p != "" {
					paths = appendUniquePath(paths, p)
				}
			case f == "tee" || f == "touch" || f == "gofmt" || f == "goimports" || f == "sed" || f == "cp" || f == "mv":
				// Collect the target path argument on mutating shell commands.
				isMutating := f == "tee" || f == "touch"
				var argsSeen []string
				for j := i + 1; j < len(fields); j++ {
					arg := fields[j]
					if arg == ">" || arg == ">>" || arg == "2>" {
						break
					}
					if arg == "-i" || strings.HasPrefix(arg, "-i") || arg == "-w" {
						isMutating = true
						continue
					}
					if strings.HasPrefix(arg, "-") {
						continue
					}
					if f == "sed" && len(argsSeen) == 0 && strings.ContainsAny(arg, `/|'"`) {
						argsSeen = append(argsSeen, "__sed_expr__")
						continue
					}
					argsSeen = append(argsSeen, arg)
				}
				if (f == "cp" || f == "mv") && len(argsSeen) >= 2 {
					isMutating = true
				}
				if isMutating && len(argsSeen) > 0 {
					if p := cleanExtractedPath(argsSeen[len(argsSeen)-1]); p != "" {
						paths = appendUniquePath(paths, p)
					}
				}
			}
		}
	}
	return paths
}

func cleanExtractedPath(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, `"'`)
	if s == "" || s == "/dev/null" || strings.HasPrefix(s, "&") || strings.HasPrefix(s, "-") || strings.ContainsAny(s, "*?`$") {
		return ""
	}
	return s
}

func isNormalStopReason(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "", "no_tool_call", "stop", "end_turn", "completed", "complete":
		return true
	default:
		return false
	}
}

func handleHookWithFormat(format, event string, raw []byte) map[string]any {
	out, _ := handleHookWithFormatAndExit(format, event, raw)
	return out
}

func handleHookWithFormatAndExit(format, event string, raw []byte) (map[string]any, int) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return map[string]any{}, 0
	}
	rawCLIEvent := strings.TrimSpace(event)
	event = normalizeHookEvent(rawCLIEvent)
	resolvedFormat := detectHookFormat(format, raw)
	if (format == "" || format == hookFormatAuto) && resolvedFormat == hookFormatAntigravity && isCursorUniqueEvent(rawCLIEvent) {
		resolvedFormat = hookFormatCursor
	}
	if resolvedFormat == hookFormatCursor {
		cin, parsed, _, err := parseCursorInput(raw, rawCLIEvent)
		if err != nil {
			return map[string]any{}, 0
		}
		if event == "" && parsed.HookEventName != "" {
			event = normalizeHookEvent(parsed.HookEventName)
		}
		if event == "" {
			return map[string]any{}, 0
		}
		return handleCursorHook(event, cin, parsed)
	}
	if resolvedFormat == hookFormatClaude {
		return handleClaudeHook(event, rawCLIEvent, raw)
	}
	if resolvedFormat == hookFormatOpenCode {
		return handleOpenCodeHook(event, rawCLIEvent, raw)
	}
	var in hookInput
	var codexCWD string
	if resolvedFormat == hookFormatCodex {
		parsed, cwd, err := parseCodexInput(raw)
		if err != nil {
			return map[string]any{}, 0
		}
		in = parsed
		codexCWD = cwd
	} else {
		if err := json.Unmarshal(raw, &in); err != nil {
			return map[string]any{}, 0
		}
		if in.FullyIdle == nil {
			var snake struct {
				FullyIdle *bool `json:"fully_idle"`
			}
			if json.Unmarshal(raw, &snake) == nil && snake.FullyIdle != nil {
				in.FullyIdle = snake.FullyIdle
			}
		}
	}

	if event == "" && in.HookEventName != "" {
		event = normalizeHookEvent(in.HookEventName)
	}
	if event == "" {
		return map[string]any{}, 0
	}

	if resolvedFormat == hookFormatCodex && event == "post-tool-use" && in.ToolCall != nil {
		in.additionalEdits = normalizeCodexToolEditedPath(in.ToolCall.Args, in.ToolCall.Name, codexCWD, in.WorkspacePaths)
	}

	// For Codex post-tool-use, strip tool_response before calling sidecar so the
	// sidecar returns pure advisory text rather than concatenating tool_response.
	rawResult := in.Result
	sidecarIn := in
	if resolvedFormat == hookFormatCodex && event == "post-tool-use" {
		sidecarIn.Result = ""
	}

	out := handleHook(event, sidecarIn)
	if resolvedFormat == hookFormatCodex {
		return formatCodexOutput(event, rawCLIEvent, in, rawResult, out), 0
	}
	return out, 0
}

func formatCodexOutput(event, rawCLIEvent string, in hookInput, rawResult string, sidecarOut map[string]any) map[string]any {
	switch event {
	case "pre-tool-use":
		return formatCodexPreToolUse(in, sidecarOut)
	case "session-start":
		ctxText := extractHookAdditionalContext(sidecarOut)
		if ctxText == "" {
			return map[string]any{}
		}
		return map[string]any{
			"hookSpecificOutput": map[string]any{
				"hookEventName":     "SessionStart",
				"additionalContext": ctxText,
			},
		}
	case "pre-invocation":
		ctxText := extractHookAdditionalContext(sidecarOut)
		if ctxText == "" {
			return map[string]any{}
		}
		eventName := "UserPromptSubmit"
		if isPreModelRequestEvent(rawCLIEvent, in.HookEventName) {
			eventName = "PreModelRequest"
		}
		return map[string]any{
			"hookSpecificOutput": map[string]any{
				"hookEventName":     eventName,
				"additionalContext": ctxText,
			},
		}
	case "post-tool-use":
		adv := extractPostToolAdvisory(rawResult, sidecarOut)
		if adv == "" {
			return map[string]any{}
		}
		return map[string]any{
			"hookSpecificOutput": map[string]any{
				"hookEventName":     "PostToolUse",
				"additionalContext": adv,
			},
		}
	case "stop":
		decision, _ := sidecarOut["decision"].(string)
		if decision == "continue" || decision == "block" {
			out := map[string]any{"decision": "block"}
			if reason, _ := sidecarOut["reason"].(string); strings.TrimSpace(reason) != "" {
				out["reason"] = reason
			}
			return out
		}
		return map[string]any{}
	default:
		return map[string]any{}
	}
}

func formatCodexPreToolUse(in hookInput, sidecarOut map[string]any) map[string]any {
	decision := "allow"
	if d, _ := sidecarOut["decision"].(string); d == "deny" {
		decision = "deny"
	}
	hso := map[string]any{
		"hookEventName":      "PreToolUse",
		"permissionDecision": decision,
	}
	if reason, _ := sidecarOut["reason"].(string); strings.TrimSpace(reason) != "" {
		hso["permissionDecisionReason"] = reason
	}
	if ow, ok := sidecarOut["overwrite"].(map[string]any); ok && len(ow) > 0 && in.ToolCall != nil {
		updated := make(map[string]any, len(in.ToolCall.Args)+len(ow))
		for k, v := range in.ToolCall.Args {
			updated[k] = v
		}
		if lazyArgs, isLazy := ow["Arguments"].(map[string]any); isLazy && len(ow) == 1 {
			updated["Arguments"] = lazyArgs
		} else {
			for k, v := range ow {
				if k == activeconv.CallerRootConvField && v == "" {
					delete(updated, k)
					continue
				}
				updated[k] = v
			}
		}
		hso["updatedInput"] = updated
	}
	return map[string]any{"hookSpecificOutput": hso}
}

func extractHookAdditionalContext(out map[string]any) string {
	if len(out) == 0 {
		return ""
	}
	if hso, ok := out["hookSpecificOutput"].(map[string]any); ok {
		if ac, ok := hso["additionalContext"].(string); ok && strings.TrimSpace(ac) != "" {
			return ac
		}
	}
	rawSteps, ok := out["injectSteps"].([]any)
	if !ok || len(rawSteps) == 0 {
		return ""
	}
	var parts []string
	for _, item := range rawSteps {
		step, ok := item.(map[string]any)
		if !ok {
			continue
		}
		sm, ok := step["systemMessage"].(map[string]any)
		if !ok {
			continue
		}
		if msg, _ := sm["systemMessage"].(string); strings.TrimSpace(msg) != "" {
			parts = append(parts, msg)
		}
	}
	return strings.Join(parts, "\n\n")
}

func extractPostToolAdvisory(rawResult string, out map[string]any) string {
	if len(out) == 0 {
		return ""
	}
	if ac := extractHookAdditionalContext(out); ac != "" {
		return ac
	}
	ow, _ := out["overwriteResult"].(string)
	if strings.TrimSpace(ow) == "" {
		return ""
	}
	if trimmedRes := strings.TrimRight(rawResult, "\r\n"); trimmedRes != "" {
		if rest, ok := strings.CutPrefix(ow, trimmedRes+"\n\n"); ok {
			ow = rest
		}
	}
	return strings.TrimSpace(ow)
}

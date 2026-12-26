// Command nectere-hook handles Antigravity, OpenAI Codex, and Cursor IDE/CLI
// lifecycle hooks (SessionStart/sessionStart, UserPromptSubmit/PreInvocation/
// beforeSubmitPrompt, PreToolUse/beforeMCPExecution, PostToolUse/afterFileEdit/
// postToolUseFailure, Stop) for Nectere Nexum Swarms.
//
// Performance invariant: zero internal/swarm, Nexum, or net/http link dependencies;
// for any conversation NOT enrolled in an active Nectere swarm (or enrolled with no
// unread relevant board deltas and no pending action on PreInvocation), passive
// lifecycle events use a local fast path. A Codex Nectere tool call may start the
// daemon before signing its arguments.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const envModelProfileFile = "NECTERE_MODEL_PROFILE_FILE"

var (
	hookHostAliasMu sync.RWMutex
	hookHostAliases = make(map[string]string)
)

func normalizeBuiltinHookFormat(s string) (string, bool) {
	switch s {
	case hookFormatAuto, "default":
		return hookFormatAuto, true
	case hookFormatAntigravity, "antigravity", "agy":
		return hookFormatAntigravity, true
	case hookFormatCodex, "openai-codex":
		return hookFormatCodex, true
	case hookFormatAgentPlugins:
		return hookFormatAgentPlugins, true
	case hookFormatCursor, "cursor-cli", "cursor-agent":
		return hookFormatCursor, true
	case hookFormatClaude, "claude-code", "claude-cli":
		return hookFormatClaude, true
	case hookFormatOpenCode, "opencode-cli":
		return hookFormatOpenCode, true
	default:
		return "", false
	}
}

// RegisterHostAlias registers a case-insensitive host format alias (for example
// from ModelProfile.HostAliases) mapping to a canonical hook format
// ("antigravity", "codex", or "cursor"). Invalid, empty, "auto", or cyclic
// aliases are ignored cleanly so hook execution stays fail-open.
func RegisterHostAlias(alias, canonical string) {
	hookHostAliasMu.Lock()
	defer hookHostAliasMu.Unlock()
	registerHostAliasLocked(alias, canonical)
}

func registerHostAliasLocked(alias, canonical string) bool {
	key := strings.ToLower(strings.TrimSpace(alias))
	rawTarget := strings.ToLower(strings.TrimSpace(canonical))
	if key == "" || key == hookFormatAuto || key == "default" || rawTarget == "" {
		return false
	}
	if _, isBuiltin := normalizeBuiltinHookFormat(key); isBuiltin {
		return false
	}

	target := resolveHookAliasLocked(rawTarget)
	if target == "" || target == hookFormatAuto || target == key {
		return false
	}
	if hookHostAliases[key] == target {
		return false
	}
	hookHostAliases[key] = target
	return true
}

// RegisterHostAliases registers every alias -> canonical host mapping in m.
func RegisterHostAliases(aliases map[string]string) {
	if len(aliases) == 0 {
		return
	}
	hookHostAliasMu.Lock()
	defer hookHostAliasMu.Unlock()
	// Multiple passes allow arbitrarily chained aliases regardless of map iteration order.
	for range len(aliases) {
		changed := false
		for alias, canonical := range aliases {
			if registerHostAliasLocked(alias, canonical) {
				changed = true
			}
		}
		if !changed {
			break
		}
	}
}

func resolveHookAliasLocked(s string) string {
	if builtin, ok := normalizeBuiltinHookFormat(s); ok {
		return builtin
	}
	cur := s
	for range len(hookHostAliases) {
		next, ok := hookHostAliases[cur]
		if !ok || next == "" || next == cur {
			break
		}
		if builtin, ok := normalizeBuiltinHookFormat(next); ok {
			return builtin
		}
		cur = next
	}
	return ""
}

func lookupHookFormatAlias(s string) string {
	hookHostAliasMu.RLock()
	resolved := resolveHookAliasLocked(s)
	hookHostAliasMu.RUnlock()
	return resolved
}

// registerProfileHostAliasesFromEnv loads optional host_aliases from the
// ModelProfile JSON pointed to by NECTERE_MODEL_PROFILE_FILE using only stdlib
// JSON decoding so nectere-hook retains zero external/swarm dependencies.
func registerProfileHostAliasesFromEnv() {
	if norm, ok := normalizeBuiltinHookFormat(strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_HOST")))); ok && norm != hookFormatAuto {
		return
	}
	profilePath := strings.TrimSpace(os.Getenv(envModelProfileFile))
	if profilePath == "" {
		return
	}
	raw, err := os.ReadFile(profilePath)
	if err != nil {
		return
	}
	var doc struct {
		HostAliases map[string]string `json:"host_aliases"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc.HostAliases) == 0 {
		return
	}
	RegisterHostAliases(doc.HostAliases)
}

type hookToolCall = struct {
	ID   string         `json:"id"`
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
}

type hookInput struct {
	ConversationID        string        `json:"conversationId"`
	RootConversationID    string        `json:"rootConversationId,omitempty"`
	ParentConversationID  string        `json:"parentConversationId,omitempty"`
	WorkspacePaths        []string      `json:"workspacePaths"`
	Host                  string        `json:"host,omitempty"`
	EventSeq              string        `json:"eventSeq,omitempty"`
	LogicalTurnID         string        `json:"logicalTurnId,omitempty"`
	ContextOnly           bool          `json:"contextOnly,omitempty"`
	StepIdx               int           `json:"stepIdx"`
	InvocationNum         int           `json:"invocationNum"`
	HookEventName         string        `json:"hookEventName"`
	TerminationReason     string        `json:"terminationReason"`
	ContinuationActive    bool          `json:"continuationActive"`
	Result                string        `json:"result,omitempty"`
	Error                 string        `json:"error,omitempty"`
	ReadOnly              bool          `json:"read_only,omitempty"`
	ToolCall              *hookToolCall `json:"toolCall"`
	LastUserInput         string        `json:"lastUserInput,omitempty"`
	ArtifactDirectoryPath string        `json:"artifactDirectoryPath,omitempty"`
	PromptSubmitUnixNano  int64         `json:"promptSubmitUnixNano,omitempty"`
	FullyIdle             *bool         `json:"fullyIdle,omitempty"`
	additionalEdits       []string      // local size checks only, never forwarded to the sidecar
	codex                 bool
	claude                bool
	agentPlugins          bool
}

func main() {
	loadDefaultHookEnv()
	registerProfileHostAliasesFromEnv()
	format, _, rawEvent, showVersion := parseHookCLI(os.Args[1:])
	if showVersion {
		fmt.Printf("nectere-hook %s\n", activeconv.BinaryVersion)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 4<<20))
	if format == hookFormatAgentPlugins {
		if err != nil {
			fmt.Fprintln(os.Stderr, "read portable hook input:", err)
			os.Exit(1)
		}
		out, err := handleAgentPluginsHook(rawEvent, raw)
		if err != nil {
			fmt.Fprintln(os.Stderr, "portable hook:", err)
			os.Exit(1)
		}
		if out != nil {
			if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
				fmt.Fprintln(os.Stderr, "write portable hook result:", err)
				os.Exit(1)
			}
		}
		return
	}
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		fmt.Println("{}")
		return
	}

	out, exitCode := handleHookWithFormatAndExit(format, rawEvent, raw)
	if out == nil {
		fmt.Println("{}")
		if exitCode != 0 {
			os.Exit(exitCode)
		}
		return
	}
	b, err := json.Marshal(out)
	if err != nil {
		fmt.Println("{}")
		if exitCode != 0 {
			os.Exit(exitCode)
		}
		return
	}
	fmt.Println(string(b))
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func hookInputHost(in hookInput) string {
	if strings.TrimSpace(in.Host) != "" {
		return strings.TrimSpace(in.Host)
	}
	switch {
	case in.agentPlugins:
		return ""
	case in.codex:
		return hookFormatCodex
	case in.claude:
		return hookFormatClaude
	default:
		return hookFormatAntigravity
	}
}

type turnLoopHookEventPayload struct {
	Host               string `json:"host"`
	ConversationID     string `json:"conversation_id"`
	Event              string `json:"event"`
	EventSeq           string `json:"event_seq,omitempty"`
	LogicalTurnID      string `json:"logical_turn_id,omitempty"`
	IsError            bool   `json:"is_error,omitempty"`
	VerifiedCheckpoint bool   `json:"verified_checkpoint,omitempty"`
	Signal             string `json:"signal,omitempty"`
	ErrorClass         string `json:"error_class,omitempty"`
}

// classifyHookErrorClass maps raw hook error text / failure types into a
// closed set of privacy-safe opaque classification tokens so raw error text,
// prompts, transcripts, or file paths are never transmitted to /api/hooks/turn-event.
func classifyHookErrorClass(rawErr, failureType string) string {
	combined := strings.ToLower(strings.TrimSpace(failureType + " " + rawErr))
	switch {
	case combined == "":
		return "tool_failure"
	case strings.Contains(combined, "rate_limit") || strings.Contains(combined, "rate limit") || strings.Contains(combined, "429") || strings.Contains(combined, "quota"):
		return "rate_limit"
	case strings.Contains(combined, "timeout") || strings.Contains(combined, "timed out") || strings.Contains(combined, "deadline"):
		return "timeout"
	case strings.Contains(combined, "cancel") || strings.Contains(combined, "abort") || strings.Contains(combined, "interrupt"):
		return "canceled"
	case strings.Contains(combined, "permission") || strings.Contains(combined, "denied") || strings.Contains(combined, "forbidden") || strings.Contains(combined, "403"):
		return "permission_denied"
	case strings.Contains(combined, "unauthorized") || strings.Contains(combined, "401") || strings.Contains(combined, "auth"):
		return "auth_error"
	case strings.Contains(combined, "mcp"):
		return "mcp_error"
	case strings.Contains(combined, "connection") || strings.Contains(combined, "network") || strings.Contains(combined, "eof"):
		return "network_error"
	default:
		return "tool_failure"
	}
}

// emitTurnLoopHookEvent posts a strictly privacy-safe hook boundary event to
// POST /api/hooks/turn-event ONLY when the conversation is enrolled in an
// active swarm with TurnLoopActive=true and is NOT running under worker-bearer
// isolation. Fail-open and bounded to 120ms so host tool calls are never blocked.
func emitTurnLoopHookEvent(in hookInput, host, event, eventSeq, logicalTurnID string, isError bool, errorClass string) {
	if strings.TrimSpace(host) == hookFormatClaude {
		if isClaudeWorkerBearerBypass() {
			return
		}
	} else if isWorkerBearerBypass() {
		return
	}
	convID := strings.TrimSpace(in.ConversationID)
	if convID == "" || activeconv.IsSyntheticConvID(convID) {
		return
	}
	meta, ok := lookupActiveConv(convID)
	if !ok || !meta.TurnLoopActive {
		return
	}
	rt, _, err := in.discoverRuntime()
	if err != nil || rt == nil || rt.Port <= 0 {
		return
	}
	payload := turnLoopHookEventPayload{
		Host:           strings.TrimSpace(host),
		ConversationID: convID,
		Event:          strings.TrimSpace(event),
		EventSeq:       strings.TrimSpace(eventSeq),
		LogicalTurnID:  strings.TrimSpace(logicalTurnID),
		IsError:        isError,
		ErrorClass:     strings.TrimSpace(errorClass),
	}
	_ = callSidecarJSONWithRuntime("/api/hooks/turn-event", payload, 120*time.Millisecond, rt, nil)
}

func handleHook(event string, in hookInput) map[string]any {
	if in.Host == "" && !in.agentPlugins {
		in.Host = hookInputHost(in)
	}
	switch normalizeHookEvent(event) {
	case "pre-tool-use":
		return handlePreToolUse(in)
	case "session-start":
		resp := map[string]any{}
		if hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) {
			resp = callSidecarHook("/api/hooks/session-start", in, 150*time.Millisecond)
		}
		host := hookFormatAntigravity
		if in.codex {
			host = hookFormatCodex
		}
		if adv := sessionAdvisories(in, host); adv != "" {
			resp = appendSessionStartSystemMessage(resp, adv)
		}
		return resp
	case "pre-invocation":
		if isFastStartPreInvocation(in) {
			if in.PromptSubmitUnixNano <= 0 {
				in.PromptSubmitUnixNano = time.Now().UnixNano()
			}
			return callSidecarHook("/api/hooks/pre-invocation", in, 600*time.Millisecond)
		}
		if !needsPreInvocationHook(in.ConversationID, in.WorkspacePaths) {
			return map[string]any{}
		}
		in.LastUserInput = ""
		in.ArtifactDirectoryPath = ""
		return callSidecarHook("/api/hooks/pre-invocation", in, 150*time.Millisecond)
	case "post-tool-use":
		return handlePostToolUse(in)
	case "post-tool-use-failure":
		toolSeq := strings.TrimSpace(in.EventSeq)
		if toolSeq == "" && in.ToolCall != nil {
			toolSeq = strings.TrimSpace(in.ToolCall.ID)
		}
		if in.codex {
			emitTurnLoopHookEvent(in, hookFormatCodex, "post_tool_use", toolSeq, in.LogicalTurnID, true, classifyHookErrorClass(in.Error, ""))
		}
		return map[string]any{}
	case "stop":
		if shouldSkipStopHook(in) {
			return map[string]any{}
		}
		if _, ok := lookupActiveConv(in.ConversationID); !ok {
			return map[string]any{}
		}
		return callSidecarHook("/api/hooks/stop", in, 180*time.Millisecond)
	default:
		return map[string]any{}
	}
}

// shouldSkipStopHook returns true when a Stop event must return {} locally
// without calling /api/hooks/stop: continuation loops, abnormal terminations,
// errored turns, or non-idle reactive waits (fullyIdle=false while active
// background tasks, child agents, or pending messages remain).
func shouldSkipStopHook(in hookInput) bool {
	if in.ContinuationActive || !isNormalStopReason(in.TerminationReason) {
		return true
	}
	if in.FullyIdle != nil && !*in.FullyIdle {
		return true
	}
	return strings.TrimSpace(in.Error) != ""
}

func handlePreToolUse(in hookInput) map[string]any {
	if in.ToolCall == nil {
		return map[string]any{"decision": "allow"}
	}
	name := strings.TrimSpace(in.ToolCall.Name)
	var targetTool string
	isLazy := name == "call_mcp_tool"

	if isLazy {
		serverName, _ := in.ToolCall.Args["ServerName"].(string)
		targetTool, _ = in.ToolCall.Args["ToolName"].(string)
		if !isNectereServer(serverName) && !isKnownNectereTool(normalizeHookToolName(targetTool)) {
			return map[string]any{"decision": "allow"}
		}
	} else if isNectereDirectTool(name) {
		targetTool = normalizeHookToolName(name)
	} else {
		return map[string]any{"decision": "allow"}
	}

	if in.ConversationID == "" {
		return allowWithoutSignature(isLazy, in.ToolCall.Args)
	}
	rt, rtPath, err := in.discoverRuntime()
	if err != nil && in.codex {
		rt, err = startCodexRuntime()
		rtPath = ""
	}
	if err != nil {
		return allowWithoutSignature(isLazy, in.ToolCall.Args)
	}
	// SECURITY: read the caller-signing key from the 0600 key file, not from
	// runtime.json (which is worker-readable) and never from the sidecar
	// token (which is a bearer credential held by every worker).
	signKey := activeconv.LoadPersistedHMACKeyForRuntime(rtPath)
	if signKey == "" {
		signKey = activeconv.LoadHMACKeyFromSearchPaths()
	}
	if signKey == "" {
		signKey = strings.TrimSpace(rt.HMACKey)
	}
	if signKey == "" {
		return allowWithoutSignature(isLazy, in.ToolCall.Args)
	}
	sig := activeconv.SignCaller(signKey, in.ConversationID, in.StepIdx, targetTool)

	if isLazy {
		nested := make(map[string]any)
		if existing, ok := in.ToolCall.Args["Arguments"].(map[string]any); ok {
			for k, v := range existing {
				nested[k] = v
			}
		}
		nested[activeconv.CallerConvField] = in.ConversationID
		nested[activeconv.CallerStepField] = in.StepIdx
		nested[activeconv.CallerSigField] = sig
		delete(nested, activeconv.CallerRootConvField)
		maybeAttachWorkspaceURIs(targetTool, nested, in.WorkspacePaths)
		maybeAttachRootConvID(targetTool, nested, in.RootConversationID)
		return map[string]any{
			"decision":  "allow",
			"overwrite": map[string]any{"Arguments": nested},
		}
	}

	ow := map[string]any{
		activeconv.CallerConvField: in.ConversationID,
		activeconv.CallerStepField: in.StepIdx,
		activeconv.CallerSigField:  sig,
	}
	if _, hasWS := in.ToolCall.Args["workspace_uris"]; !hasWS {
		maybeAttachWorkspaceURIs(targetTool, ow, in.WorkspacePaths)
	}
	maybeAttachRootConvID(targetTool, ow, in.RootConversationID)
	// Direct eager hook overwrites merge shallowly onto ToolCall.Args, so any
	// LLM-supplied _caller_root_conv_id must be explicitly cleared with "" when
	// not replaced by a trusted host RootConversationID (SignCaller does not
	// cover _caller_root_conv_id).
	if _, set := ow[activeconv.CallerRootConvField]; !set {
		if _, hasSpoofed := in.ToolCall.Args[activeconv.CallerRootConvField]; hasSpoofed {
			ow[activeconv.CallerRootConvField] = ""
		}
	}
	return map[string]any{
		"decision":  "allow",
		"overwrite": ow,
	}
}

func (in hookInput) discoverRuntime() (*activeconv.RuntimeInfo, string, error) {
	if in.agentPlugins {
		return activeconv.DiscoverAgentPluginsRuntime()
	}
	if in.codex {
		return activeconv.DiscoverCodexRuntime()
	}
	if in.claude {
		return activeconv.DiscoverClaudeRuntime()
	}
	if in.Host == hookFormatOpenCode {
		return activeconv.DiscoverOpenCodeRuntime()
	}
	return activeconv.DiscoverRuntime()
}

func allowWithoutSignature(isLazy bool, args map[string]any) map[string]any {
	if isLazy {
		if existing, ok := args["Arguments"].(map[string]any); ok {
			if _, hasSpoofed := existing[activeconv.CallerRootConvField]; hasSpoofed {
				nested := make(map[string]any, len(existing)-1)
				for k, v := range existing {
					if k == activeconv.CallerRootConvField {
						continue
					}
					nested[k] = v
				}
				return map[string]any{
					"decision":  "allow",
					"overwrite": map[string]any{"Arguments": nested},
				}
			}
		}
		return map[string]any{"decision": "allow"}
	}
	if _, hasSpoofed := args[activeconv.CallerRootConvField]; hasSpoofed {
		return map[string]any{
			"decision":  "allow",
			"overwrite": map[string]any{activeconv.CallerRootConvField: ""},
		}
	}
	return map[string]any{"decision": "allow"}
}

func handlePostToolUse(in hookInput) map[string]any {
	if strings.TrimSpace(in.Error) != "" && in.codex {
		toolSeq := strings.TrimSpace(in.EventSeq)
		if toolSeq == "" && in.ToolCall != nil {
			toolSeq = strings.TrimSpace(in.ToolCall.ID)
		}
		emitTurnLoopHookEvent(in, hookFormatCodex, "post_tool_use", toolSeq, in.LogicalTurnID, true, classifyHookErrorClass(in.Error, ""))
	}
	advice := postEditAdvisory(in, "")
	if advice == "" {
		return map[string]any{}
	}
	if strings.TrimSpace(in.Result) != "" {
		advice = strings.TrimRight(in.Result, "\r\n") + "\n\n" + advice
	}
	return map[string]any{"overwriteResult": advice}
}

// postEditAdvisory keeps workspace tracking opt-in for solo sessions. Only
// the existing tracked path is sent to the sidecar. Ownership takes priority.
func postEditAdvisory(in hookInput, cursorToolUseID string) string {
	if in.ToolCall == nil || activeconv.IsSyntheticConvID(in.ConversationID) || strings.TrimSpace(in.Error) != "" {
		return ""
	}
	editedPath := extractEditedPath(in.ToolCall.Args)
	wsKey := matchWorkspaceKey(editedPath, in.WorkspacePaths)
	if wsKey == "" {
		return ""
	}
	if hasWorkspaceMarker(wsKey) || strings.TrimSpace(os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO")) == "1" {
		if cursorToolUseID != "" && !markCursorToolUseSeen(in.ConversationID, cursorToolUseID) {
			return ""
		}
		in.Result = ""
		resp := callSidecarHook("/api/hooks/post-tool-use", in, 120*time.Millisecond)
		if adv := extractPostToolAdvisory("", resp); adv != "" {
			return adv
		}
	}
	return fileLengthAdvisory(in, editedPath)
}

func extractEditedPath(args map[string]any) string {
	for _, key := range []string{"Path", "TargetFile", "file_path", "path", "filePath", "notebook_path"} {
		if v, ok := args[key].(string); ok {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return trimmed
			}
		}
	}
	return ""
}

func matchWorkspaceKey(editedPath string, wsPaths []string) string {
	canon := activeconv.NormalizeWorkspaceKey(editedPath)
	if canon == "" || !strings.HasPrefix(canon, "/") {
		return ""
	}
	var best string
	for _, rawWS := range wsPaths {
		wsKey := activeconv.NormalizeWorkspaceKey(rawWS)
		if wsKey == "" {
			continue
		}
		if wsKey == "/" || canon == wsKey || strings.HasPrefix(canon, wsKey+"/") {
			if len(wsKey) > len(best) {
				best = wsKey
			}
		}
	}
	return best
}

func isConfiguredNectereServerName(serverName string) bool {
	s := strings.ToLower(strings.TrimSpace(serverName))
	if s == "" {
		return false
	}
	raw := strings.TrimSpace(os.Getenv("NECTERE_MCP_SERVER_NAMES"))
	if raw == "" {
		return false
	}
	for _, entry := range strings.Split(raw, ",") {
		if cand := strings.ToLower(strings.TrimSpace(entry)); cand != "" && cand == s {
			return true
		}
	}
	return false
}

func isNectereServer(serverName string) bool {
	s := strings.ToLower(strings.TrimSpace(serverName))
	return s == "nectere" ||
		s == "nectere_nectere" ||
		strings.HasSuffix(s, "_nectere") ||
		strings.HasSuffix(s, "-nectere") ||
		strings.HasSuffix(s, ":nectere") ||
		strings.HasSuffix(s, "/nectere") ||
		isConfiguredNectereServerName(s)
}

func isNectereDirectTool(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(n, "nex_") ||
		strings.HasPrefix(n, "nectere_nex_") ||
		strings.Contains(n, "_nectere_nex_") ||
		strings.Contains(n, "-nectere_nex_") ||
		strings.HasPrefix(n, "mcp_nectere_") ||
		(strings.HasPrefix(n, "mcp__") && strings.Contains(n, "nectere")) ||
		(strings.HasPrefix(n, "mcp_") && strings.Contains(n, "nectere_nex_"))
}

func normalizeHookToolName(name string) string {
	norm := activeconv.NormalizeToolName(name)
	if strings.HasPrefix(strings.ToLower(norm), "mcp__") {
		if idx := strings.LastIndex(norm, "__"); idx >= 0 && idx+2 < len(norm) {
			norm = norm[idx+2:]
		}
	}
	lower := strings.ToLower(norm)
	if strings.HasPrefix(lower, "nectere_nex_") {
		return norm[len("nectere_"):]
	}
	for _, sep := range []string{"_nectere_nex_", "-nectere_nex_"} {
		if idx := strings.Index(lower, sep); idx >= 0 {
			return norm[idx+len("_nectere_"):]
		}
	}
	return norm
}

func maybeAttachWorkspaceURIs(toolName string, args map[string]any, wsPaths []string) {
	norm := activeconv.NormalizeToolName(toolName)
	if (norm != "nex_swarm_init" && norm != "nex_workspace") || len(wsPaths) == 0 {
		return
	}
	if _, exists := args["workspace_uris"]; exists {
		return
	}
	args["workspace_uris"] = toFileURIs(wsPaths)
}

func maybeAttachRootConvID(toolName string, args map[string]any, rootConvID string) {
	if activeconv.NormalizeToolName(toolName) != "nex_workspace" {
		return
	}
	if rc := strings.TrimSpace(rootConvID); rc != "" {
		args[activeconv.CallerRootConvField] = rc
	}
}

func toFileURIs(paths []string) []string {
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if !strings.HasPrefix(p, "file://") {
			p = "file://" + p
		}
		out = append(out, p)
	}
	return out
}

func allEntriesHaveBoardSeqGTZero(entries []activeconv.SwarmMetaEntry) bool {
	if len(entries) == 0 {
		return false
	}
	for _, entry := range entries {
		if entry.BoardSeq == 0 {
			return false
		}
	}
	return true
}

func shouldSkipPreInvocation(meta activeconv.Meta) bool {
	// Bypass the local skip when TurnLoop is active on the daemon so every
	// interactive turn boundary reaches the sidecar. Solo/disabled sessions
	// retain the zero-HTTP fast path.
	if meta.TurnLoopActive {
		return false
	}
	return shouldSkipPreInvocationContextOnly(meta)
}

func shouldSkipPreInvocationContextOnly(meta activeconv.Meta) bool {
	if len(meta.Swarms) > 0 {
		if meta.AnyUnread || meta.AnyPendingAction || !allEntriesHaveBoardSeqGTZero(meta.Swarms) {
			return false
		}
		for _, entry := range meta.Swarms {
			if entry.RelevantBoardSeq > entry.LastSeenSeq || entry.HasPendingAction || entry.LastSeenSeq == 0 {
				return false
			}
		}
		return true
	}
	// Legacy single-swarm fast-path skip when watermark metadata proves the
	// conversation is caught up with zero pending actions. Falls back to HTTP POST
	// when BoardSeq == 0 for backward compatibility with legacy active_convs.json writers.
	return meta.BoardSeq > 0 && meta.BoardSeq <= meta.LastSeenSeq && !meta.HasPendingAction
}

func normalizeWorkspaceKeys(wsPaths []string) []string {
	if len(wsPaths) == 0 {
		return nil
	}
	keys := make([]string, 0, len(wsPaths))
	for _, raw := range wsPaths {
		norm := activeconv.NormalizeWorkspaceKey(raw)
		if norm == "" {
			continue
		}
		dup := false
		for _, ex := range keys {
			if ex == norm {
				dup = true
				break
			}
		}
		if !dup {
			keys = append(keys, norm)
		}
	}
	return keys
}

func lookupActiveConv(convID string) (activeconv.Meta, bool) {
	if activeconv.IsSyntheticConvID(convID) {
		return activeconv.Meta{}, false
	}
	for _, baseDir := range activeconv.ActiveConvsBaseDirs() {
		meta, ok, err := activeconv.ReadConvMeta(baseDir, convID)
		if err == nil && ok {
			return meta, true
		}
	}
	return activeconv.Meta{}, false
}

func hasActiveConvOrWorkspace(convID string, wsPaths []string) bool {
	isSynthetic := activeconv.IsSyntheticConvID(convID)
	normKeys := normalizeWorkspaceKeys(wsPaths)
	if isSynthetic && len(normKeys) == 0 {
		return false
	}
	for _, baseDir := range activeconv.ActiveConvsBaseDirs() {
		if !isSynthetic {
			if _, ok, err := activeconv.ReadConvMeta(baseDir, convID); err == nil && ok {
				return true
			}
		}
		if len(normKeys) > 0 {
			if anyMarker, _, err := activeconv.CheckBaseDirWorkspaceMarkers(baseDir, convID, normKeys, false); err == nil && anyMarker {
				return true
			}
		}
	}
	return false
}

func parseFastStartNecterePrompt(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	rest, ok := strings.CutPrefix(trimmed, "/nectere ")
	if !ok {
		return "", false
	}
	goal := strings.TrimSpace(rest)
	if goal == "" {
		return "", false
	}
	return goal, true
}

func isFastStartPreInvocation(in hookInput) bool {
	if in.InvocationNum != 0 || activeconv.IsSyntheticConvID(in.ConversationID) {
		return false
	}
	if _, ok := parseFastStartNecterePrompt(in.LastUserInput); !ok {
		return false
	}
	_, enrolled := lookupActiveConv(in.ConversationID)
	return !enrolled
}

func needsPreInvocationHook(convID string, wsPaths []string) bool {
	return needsPreInvocationWithSkip(convID, wsPaths, shouldSkipPreInvocation)
}

func needsPreInvocationContextOnly(convID string, wsPaths []string) bool {
	return needsPreInvocationWithSkip(convID, wsPaths, shouldSkipPreInvocationContextOnly)
}

func needsPreInvocationWithSkip(convID string, wsPaths []string, skipFn func(activeconv.Meta) bool) bool {
	isSynthetic := activeconv.IsSyntheticConvID(convID)
	if isSynthetic {
		return false
	}
	normKeys := normalizeWorkspaceKeys(wsPaths)
	convChecked := false
	for _, baseDir := range activeconv.ActiveConvsBaseDirs() {
		if !convChecked {
			meta, ok, err := activeconv.ReadConvMeta(baseDir, convID)
			if err == nil && ok {
				convChecked = true
				if !skipFn(meta) {
					return true
				}
				if len(normKeys) == 0 {
					return false
				}
			}
		}
		if len(normKeys) > 0 {
			if _, hasUnread, err := activeconv.CheckBaseDirWorkspaceMarkers(baseDir, convID, normKeys, true); err == nil && hasUnread {
				return true
			}
		}
	}
	return false
}

func hasWorkspaceMarker(wsKey string) bool {
	norm := activeconv.NormalizeWorkspaceKey(wsKey)
	if norm == "" {
		return false
	}
	keys := []string{norm}
	for _, baseDir := range activeconv.ActiveConvsBaseDirs() {
		if anyMarker, _, err := activeconv.CheckBaseDirWorkspaceMarkers(baseDir, "", keys, false); err == nil && anyMarker {
			return true
		}
	}
	return false
}

// callSidecarHook sends a minimal loopback HTTP/1.0 JSON POST over net.DialTimeout
// so nectere-hook avoids linking net/http, crypto/tls, crypto/x509, and http2.
func callSidecarHook(path string, in hookInput, timeout time.Duration) map[string]any {
	rt, _, err := in.discoverRuntime()
	return callSidecarJSONWithRuntime(path, in, timeout, rt, err)
}

func callSidecarJSONWithRuntime(path string, payloadObj any, timeout time.Duration, rt *activeconv.RuntimeInfo, err error) map[string]any {
	if err != nil || rt == nil || rt.Port <= 0 {
		return map[string]any{}
	}
	payload, err := json.Marshal(payloadObj)
	if err != nil {
		return map[string]any{}
	}
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", rt.Port), timeout)
	if err != nil {
		return map[string]any{}
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	var req bytes.Buffer
	fmt.Fprintf(&req, "POST %s HTTP/1.0\r\n", path)
	fmt.Fprintf(&req, "Host: 127.0.0.1:%d\r\n", rt.Port)
	req.WriteString("Content-Type: application/json\r\n")
	req.WriteString("X-Sidecar-Token: " + rt.Token + "\r\n")
	fmt.Fprintf(&req, "Content-Length: %d\r\n\r\n", len(payload))
	req.Write(payload)

	if _, err := conn.Write(req.Bytes()); err != nil {
		return map[string]any{}
	}
	rawResp, err := io.ReadAll(io.LimitReader(conn, 1<<20))
	if err != nil || len(rawResp) == 0 {
		return map[string]any{}
	}
	hdrEnd := bytes.Index(rawResp, []byte("\r\n\r\n"))
	if hdrEnd < 0 {
		return map[string]any{}
	}
	statusLine := string(bytes.SplitN(rawResp[:hdrEnd], []byte("\r\n"), 2)[0])
	fields := strings.Fields(statusLine)
	if len(fields) < 2 || !strings.HasPrefix(fields[1], "2") {
		return map[string]any{}
	}
	var out map[string]any
	if err := json.Unmarshal(rawResp[hdrEnd+4:], &out); err != nil {
		return map[string]any{}
	}
	return out
}

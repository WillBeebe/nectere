// Command nectere-hook handles Antigravity lifecycle hooks (SessionStart, PreToolUse,
// PreInvocation, Stop) for Nectere Nexum Swarms.
//
// Performance invariant: zero internal/swarm, Nexum, or net/http link dependencies;
// for any conversation NOT enrolled in an active Nectere swarm (or enrolled with no
// unread relevant board deltas and no pending action on PreInvocation), exits directly
// after an O(1) read of active_convs/<sha256>.json from disk with zero network calls.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

type hookInput struct {
	ConversationID     string   `json:"conversationId"`
	WorkspacePaths     []string `json:"workspacePaths"`
	StepIdx            int      `json:"stepIdx"`
	HookEventName      string   `json:"hookEventName"`
	TerminationReason  string   `json:"terminationReason"`
	ContinuationActive bool     `json:"continuationActive"`
	ToolCall           *struct {
		ID   string         `json:"id"`
		Name string         `json:"name"`
		Args map[string]any `json:"args"`
	} `json:"toolCall"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("{}")
		return
	}
	event := strings.ToLower(strings.TrimSpace(os.Args[1]))
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 4<<20))
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		fmt.Println("{}")
		return
	}
	var in hookInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Println("{}")
		return
	}

	out := handleHook(event, in)
	if out == nil {
		fmt.Println("{}")
		return
	}
	b, err := json.Marshal(out)
	if err != nil {
		fmt.Println("{}")
		return
	}
	fmt.Println(string(b))
}

func handleHook(event string, in hookInput) map[string]any {
	switch event {
	case "pre-tool-use":
		return handlePreToolUse(in)
	case "session-start":
		if _, ok := lookupActiveConv(in.ConversationID); !ok {
			return map[string]any{}
		}
		return callSidecarHook("/api/hooks/session-start", in, 150*time.Millisecond)
	case "pre-invocation":
		meta, ok := lookupActiveConv(in.ConversationID)
		if !ok {
			return map[string]any{}
		}
		if shouldSkipPreInvocation(meta) {
			return map[string]any{}
		}
		return callSidecarHook("/api/hooks/pre-invocation", in, 150*time.Millisecond)
	case "stop":
		if in.ContinuationActive || (in.TerminationReason != "" && in.TerminationReason != "NO_TOOL_CALL") {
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

func handlePreToolUse(in hookInput) map[string]any {
	if in.ToolCall == nil || in.ConversationID == "" {
		return map[string]any{"decision": "allow"}
	}
	name := strings.TrimSpace(in.ToolCall.Name)
	var targetTool string
	isLazy := name == "call_mcp_tool"

	if isLazy {
		serverName, _ := in.ToolCall.Args["ServerName"].(string)
		if !isNectereServer(serverName) {
			return map[string]any{"decision": "allow"}
		}
		targetTool, _ = in.ToolCall.Args["ToolName"].(string)
	} else if isNectereDirectTool(name) {
		targetTool = activeconv.NormalizeToolName(name)
	} else {
		return map[string]any{"decision": "allow"}
	}

	rt, _, err := activeconv.DiscoverRuntime()
	if err != nil {
		return map[string]any{"decision": "allow"}
	}
	signKey := rt.EffectiveHMACKey()
	if signKey == "" {
		return map[string]any{"decision": "allow"}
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
		maybeAttachWorkspaceURIs(targetTool, nested, in.WorkspacePaths)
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
	if activeconv.NormalizeToolName(targetTool) == "nex_swarm_init" {
		if _, hasWS := in.ToolCall.Args["workspace_uris"]; !hasWS && len(in.WorkspacePaths) > 0 {
			ow["workspace_uris"] = toFileURIs(in.WorkspacePaths)
		}
	}
	return map[string]any{
		"decision":  "allow",
		"overwrite": ow,
	}
}

func isNectereServer(serverName string) bool {
	s := strings.ToLower(strings.TrimSpace(serverName))
	return s == "nectere" || s == "nectere_nectere" || strings.HasSuffix(s, "_nectere")
}

func isNectereDirectTool(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(n, "nex_") ||
		strings.HasPrefix(n, "mcp_nectere_") ||
		(strings.HasPrefix(n, "mcp_") && strings.Contains(n, "nectere_nex_"))
}

func maybeAttachWorkspaceURIs(toolName string, args map[string]any, wsPaths []string) {
	if activeconv.NormalizeToolName(toolName) != "nex_swarm_init" || len(wsPaths) == 0 {
		return
	}
	if _, exists := args["workspace_uris"]; exists {
		return
	}
	args["workspace_uris"] = toFileURIs(wsPaths)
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
	if len(meta.Swarms) > 0 {
		if meta.AnyUnread || meta.AnyPendingAction || !allEntriesHaveBoardSeqGTZero(meta.Swarms) {
			return false
		}
		for _, entry := range meta.Swarms {
			if entry.RelevantBoardSeq > entry.LastSeenSeq || entry.HasPendingAction {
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

// callSidecarHook sends a minimal loopback HTTP/1.0 JSON POST over net.DialTimeout
// so nectere-hook avoids linking net/http, crypto/tls, crypto/x509, and http2.
func callSidecarHook(path string, in hookInput, timeout time.Duration) map[string]any {
	rt, _, err := activeconv.DiscoverRuntime()
	if err != nil || rt.Port <= 0 {
		return map[string]any{}
	}
	payload, err := json.Marshal(in)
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

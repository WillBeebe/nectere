package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

type agentPluginsEvent struct {
	Event              string          `json:"hook_event_name"`
	SessionID          string          `json:"session_id"`
	CWD                string          `json:"cwd"`
	ToolName           string          `json:"tool_name"`
	ToolUseID          string          `json:"tool_use_id"`
	ToolResult         json.RawMessage `json:"tool_result"`
	ContinuationActive bool            `json:"continuation_active"`
	FullyIdle          *bool           `json:"fully_idle,omitempty"`
	ToolProfile        *struct {
		Name  string `json:"name"`
		Input struct {
			Operations []struct {
				Kind string `json:"kind"`
				Path string `json:"path"`
				From string `json:"from"`
				To   string `json:"to"`
			} `json:"operations"`
		} `json:"input"`
	} `json:"tool_profile"`
}

// Portable hooks can contribute context and decisions, but cannot change tool
// arguments. The MCP bridge handles its own caller identity for this host.
func handleAgentPluginsHook(cliEvent string, raw []byte) (map[string]any, error) {
	var event agentPluginsEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		return nil, err
	}
	if event.SessionID == "" || !filepath.IsAbs(event.CWD) {
		return nil, fmt.Errorf("session_id and absolute cwd are required")
	}
	events := map[string]string{
		"SessionStart": "session-start", "UserPromptSubmit": "pre-invocation",
		"PreToolUse": "pre-tool-use", "PostToolUse": "post-tool-use", "Stop": "stop",
	}
	normalized, ok := events[event.Event]
	if !ok || normalizeHookEvent(cliEvent) != normalized {
		return nil, fmt.Errorf("unexpected event %q for %q", event.Event, cliEvent)
	}
	fullyIdle := event.FullyIdle
	if fullyIdle == nil {
		var camel struct {
			FullyIdle *bool `json:"fullyIdle"`
		}
		if json.Unmarshal(raw, &camel) == nil && camel.FullyIdle != nil {
			fullyIdle = camel.FullyIdle
		}
	}
	in := hookInput{agentPlugins: true, ConversationID: event.SessionID, WorkspacePaths: []string{event.CWD},
		HookEventName: event.Event, ContinuationActive: event.ContinuationActive, FullyIdle: fullyIdle}
	switch event.Event {
	case "SessionStart":
		out := map[string]any{}
		if hasActiveConvOrWorkspace(in.ConversationID, in.WorkspacePaths) {
			out = callSidecarHook("/api/hooks/session-start", in, 150*time.Millisecond)
		}
		ctx := extractHookAdditionalContext(out)
		if adv := sessionAdvisories(in, hookFormatAgentPlugins); adv != "" {
			ctx = strings.TrimSpace(ctx + "\n\n" + adv)
		}
		return portableContext(ctx), nil
	case "UserPromptSubmit":
		return portableContext(extractHookAdditionalContext(handleHook(normalized, in))), nil
	case "PreToolUse":
		// The portable contract has no argument rewrite. Leave permission
		// handling to the client and identity verification to the MCP server.
		return nil, nil
	case "PostToolUse":
		var result map[string]any
		if json.Unmarshal(event.ToolResult, &result) == nil {
			failed, _ := result["isError"].(bool)
			if !failed {
				failed, _ = result["is_error"].(bool)
			}
			if failed {
				emitTurnLoopHookEvent(in, "", "post_tool_use", event.ToolUseID, "", true, "tool_failure")
				return nil, nil
			}
		}
		if event.ToolProfile == nil || event.ToolProfile.Name != "file.modify" {
			return nil, nil
		}
		var advice []string
		for _, op := range event.ToolProfile.Input.Operations {
			if (op.Kind != "edit" && op.Kind != "write") || !filepath.IsAbs(op.Path) {
				continue
			}
			in.ToolCall = &hookToolCall{ID: event.ToolUseID, Name: event.ToolName,
				Args: map[string]any{"path": op.Path}}
			if text := postEditAdvisory(in, ""); text != "" {
				advice = append(advice, text)
			}
		}
		return portableContext(strings.Join(advice, "\n\n")), nil
	case "Stop":
		out := handleHook(normalized, in)
		decision, _ := out["decision"].(string)
		reason, _ := out["reason"].(string)
		if (decision == "continue" || decision == "block") && strings.TrimSpace(reason) != "" {
			return map[string]any{"decision": "continue", "reason": reason}, nil
		}
	}
	return nil, nil
}

func portableContext(text string) map[string]any {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	return map[string]any{"additional_context": text}
}

// Package harness defines the host-agnostic runtime driver registry,
// capabilities metadata, transcript abstraction, and Driver interface used by
// Nectere across Antigravity and external CLI hosts (such as Codex).
package harness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	// HostAntigravity is the stable wire ID for the Antigravity Language Server host driver.
	HostAntigravity = activeconv.AntigravityHostID
	// HostCodex identifies the OpenAI Codex host driver.
	HostCodex = "codex"
	// HostAuto enables automatic host detection from NECTERE_HOST and runtime env.
	HostAuto = "auto"

	// EnvHost overrides the active host driver ("antigravity", "codex", or "auto").
	EnvHost = "NECTERE_HOST"
)

var (
	// ErrOffline indicates a driver was constructed in degraded offline mode
	// without a live host connection or client.
	ErrOffline = errors.New("harness: driver is offline")
	// ErrClosed indicates an operation was attempted after Driver.Close.
	ErrClosed = errors.New("harness: driver is closed")
	// ErrNotRegistered indicates no Factory is registered for the resolved host.
	ErrNotRegistered = errors.New("harness: host driver is not registered")
	// ErrUnsupported indicates an operation is unsupported by the active host driver.
	ErrUnsupported = errors.New("harness: operation not supported by host driver")
)

// Capabilities describes the runtime features supported by a host driver.
type Capabilities struct {
	SupportsAuxPane           bool   `json:"supports_aux_pane"`
	SupportsProactiveQuota    bool   `json:"supports_proactive_quota"`
	SupportsStreamableHTTPMCP bool   `json:"supports_streamable_http_mcp"`
	SupportsThreadFork        bool   `json:"supports_thread_fork"`
	SupportsTranscriptRead    bool   `json:"supports_transcript_read"`
	CrossFamilyNative         bool   `json:"cross_family_native"`
	ModelProfile              string `json:"model_profile,omitempty"`
}

// Meta identifies a host driver instance, connection status, and capabilities.
type Meta struct {
	Name         string       `json:"name"`
	DisplayName  string       `json:"display_name,omitempty"`
	Endpoint     string       `json:"endpoint,omitempty"`
	Connected    bool         `json:"connected"`
	Capabilities Capabilities `json:"capabilities"`
}

// TranscriptItem represents a normalized entry (message, tool call, step, or
// event) inside a host conversation transcript.
type TranscriptItem struct {
	ID        string `json:"id,omitempty"`
	Role      string `json:"role,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Text      string `json:"text,omitempty"`
	ToolName  string `json:"tool_name,omitempty"`
	Status    string `json:"status,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
}

// Transcript holds normalized transcript items and metadata for a host conversation.
type Transcript struct {
	ConversationID string           `json:"conversation_id"`
	Driver         string           `json:"driver,omitempty"`
	Title          string           `json:"title,omitempty"`
	Status         string           `json:"status,omitempty"`
	UpdatedAt      string           `json:"updated_at,omitempty"`
	Items          []TranscriptItem `json:"items"`
}

// TranscriptProvider is an optional Driver capability interface for fetching a
// conversation's transcript across host harnesses.
type TranscriptProvider interface {
	GetTranscript(ctx context.Context, conversationID string) (*Transcript, error)
}

// Driver is the host-agnostic runtime interface consumed by Nectere.
// It embeds lsclient.API for 100% drop-in compatibility with existing engine,
// coordinator, swarm, server, MCP, and Comlink callers, and adds host metadata
// and lifecycle teardown.
type Driver interface {
	lsclient.API
	DriverMeta() Meta
	Close() error
}

// Config configures opening a Driver via Open.
type Config struct {
	Host                string
	PluginRoot          string
	DataDir             string
	AgentsDir           string
	CodexBin            string
	ApprovalPolicy      string
	MCPURL              string
	CodexArgs           []string
	ExtraEnv            map[string]string
	AgentPromptResolver func(agentName string) string

	// Optional host-specific configuration fields.
	PluginDataDir string
	BrainDir      string
	WorkspaceDir  string
	Endpoint      string
	AuthToken     string
	LSClient      *lsclient.Client
	RequireOnline bool
	Options       map[string]any
}

// LookupEnv looks up key in Config.ExtraEnv before falling back to os.LookupEnv.
func (c Config) LookupEnv(key string) (string, bool) {
	if key == "" {
		return "", false
	}
	if c.ExtraEnv != nil {
		if v, ok := c.ExtraEnv[key]; ok {
			return v, true
		}
	}
	return os.LookupEnv(key)
}

// CloneEnvMap returns a shallow copy of Config.ExtraEnv (or nil when empty).
func (c Config) CloneEnvMap() map[string]string {
	if len(c.ExtraEnv) == 0 {
		return nil
	}
	return maps.Clone(c.ExtraEnv)
}

// ParseTranscriptJSONL decodes raw JSONL transcript bytes into normalized
// TranscriptItem records while tolerating non-JSON or arbitrarily long lines.
func ParseTranscriptJSONL(raw []byte) []TranscriptItem {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	reader := bufio.NewReader(bytes.NewReader(raw))
	var items []TranscriptItem
	for idx := 0; ; {
		lineBytes, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(lineBytes)
		if len(trimmed) > 0 {
			items = append(items, parseTranscriptLine(idx, trimmed))
			idx++
		}
		if err != nil {
			break
		}
	}
	return items
}

func parseTranscriptLine(index int, line []byte) TranscriptItem {
	var obj map[string]any
	if err := json.Unmarshal(line, &obj); err != nil || obj == nil {
		return TranscriptItem{
			ID:   "line-" + strconv.Itoa(index),
			Kind: "raw",
			Text: string(line),
		}
	}

	item := TranscriptItem{
		ID:        firstStr(obj, "id", "item_id", "call_id", "step_id"),
		Kind:      firstStr(obj, "kind", "type", "event"),
		Role:      firstStr(obj, "role", "author"),
		ToolName:  firstStr(obj, "tool_name", "tool", "name"),
		Status:    firstStr(obj, "status"),
		Timestamp: firstStr(obj, "timestamp", "ts", "created_at", "time"),
	}

	if payload, ok := obj["payload"].(map[string]any); ok {
		if item.ID == "" {
			item.ID = firstStr(payload, "id", "item_id", "call_id")
		}
		if item.Kind == "" || item.Kind == "response_item" || item.Kind == "event_msg" {
			if pk := firstStr(payload, "type", "kind"); pk != "" {
				item.Kind = pk
			}
		}
		if item.Role == "" {
			item.Role = firstStr(payload, "role", "author")
		}
		if item.ToolName == "" {
			item.ToolName = firstStr(payload, "tool_name", "tool", "name")
		}
		if item.Status == "" {
			item.Status = firstStr(payload, "status")
		}
		if item.Timestamp == "" {
			item.Timestamp = firstStr(payload, "timestamp", "ts", "created_at", "time")
		}
	}

	if tc, ok := obj["toolCall"].(map[string]any); ok {
		if item.ToolName == "" {
			item.ToolName = firstStr(tc, "name", "toolName", "tool")
		}
		if item.ID == "" {
			item.ID = firstStr(tc, "id", "callId")
		}
	}

	if item.ID == "" {
		if stepNum, ok := stepIndexString(obj); ok {
			item.ID = "step-" + stepNum
		}
	}

	item.Text = extractTranscriptText(obj)
	if item.Role == "" {
		item.Role = inferRoleFromKind(item.Kind)
	}
	return item
}

func stepIndexString(obj map[string]any) (string, bool) {
	for _, key := range []string{"step", "stepIndex", "step_index"} {
		switch v := obj[key].(type) {
		case float64:
			return strconv.FormatInt(int64(v), 10), true
		case int:
			return strconv.Itoa(v), true
		case int64:
			return strconv.FormatInt(v, 10), true
		case json.Number:
			if s := strings.TrimSpace(v.String()); s != "" {
				return s, true
			}
		case string:
			if s := strings.TrimSpace(v); s != "" {
				return s, true
			}
		}
	}
	return "", false
}

func firstStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok {
			if t := strings.TrimSpace(s); t != "" {
				return t
			}
		}
	}
	return ""
}

func extractTranscriptText(obj map[string]any) string {
	if direct := firstStr(obj, "text", "msg", "message", "output", "summary"); direct != "" {
		return direct
	}
	if s, ok := obj["content"].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	if pr, ok := obj["plannerResponse"].(map[string]any); ok {
		if t := firstStr(pr, "modifiedResponse", "response"); t != "" {
			return t
		}
	}
	if ui, ok := obj["userInput"].(map[string]any); ok {
		if t := firstStr(ui, "userResponse", "text"); t != "" {
			return t
		}
		if parts, ok := ui["items"].([]any); ok {
			if joined := joinContentText(parts); joined != "" {
				return joined
			}
		}
	}
	if rc, ok := obj["runCommand"].(map[string]any); ok {
		if t := firstStr(rc, "commandLine", "command", "combinedOutput"); t != "" {
			return t
		}
	}
	if em, ok := obj["errorMessage"].(map[string]any); ok {
		if inner, ok := em["error"].(map[string]any); ok {
			if t := firstStr(inner, "userErrorMessage", "message"); t != "" {
				return t
			}
		}
	}
	if payload, ok := obj["payload"].(map[string]any); ok {
		if t := extractTranscriptText(payload); t != "" {
			return t
		}
		if parts, ok := payload["content"].([]any); ok {
			if joined := joinContentText(parts); joined != "" {
				return joined
			}
		}
	}
	if parts, ok := obj["content"].([]any); ok {
		if joined := joinContentText(parts); joined != "" {
			return joined
		}
	}
	return ""
}

func joinContentText(parts []any) string {
	var b strings.Builder
	for _, p := range parts {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		if t := firstStr(m, "text", "message"); t != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(t)
		}
	}
	return b.String()
}

func inferRoleFromKind(kind string) string {
	low := strings.ToLower(strings.TrimSpace(kind))
	switch {
	case low == "":
		return ""
	case strings.Contains(low, "user_input") || strings.Contains(low, "user_message") || low == "usermessage" || low == "user":
		return "user"
	case strings.Contains(low, "planner_response") || strings.Contains(low, "agent_message") || low == "agentmessage" || low == "assistant":
		return "assistant"
	case strings.Contains(low, "tool") || strings.Contains(low, "command") || strings.Contains(low, "function_call"):
		return "tool"
	case strings.Contains(low, "system") || strings.Contains(low, "error"):
		return "system"
	default:
		return ""
	}
}

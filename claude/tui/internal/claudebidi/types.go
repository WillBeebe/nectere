// Package claudebidi implements a bidirectional NDJSON stream-json client for
// spawning and controlling interactive Claude Code CLI sessions (`claude -p
// --input-format stream-json --output-format stream-json ... --permission-prompt-tool stdio`).
package claudebidi

import (
	"errors"
	"maps"
	"slices"
	"time"
)

var (
	// ErrClosed indicates an operation was attempted on a closed BidiSession.
	ErrClosed = errors.New("claudebidi: session closed")
	// ErrRootBypassDisallowed indicates bypassPermissions was requested while running as euid=0.
	ErrRootBypassDisallowed = errors.New("claudebidi: --permission-mode bypassPermissions is disallowed when running as uid=0 (root); run as a non-root user or use acceptEdits, auto, dontAsk, or plan")
	// ErrResumeRequiresSessionID indicates Resume was requested without a non-empty SessionID.
	ErrResumeRequiresSessionID = errors.New("claudebidi: Resume requires a non-empty SessionID")
)

// BidiConfig configures StartBidiSession and BuildBidiCLIArgs.
type BidiConfig struct {
	Binary           string
	WorkDir          string
	SessionID        string
	Resume           bool
	ForkFromID       string
	SystemPrompt     string
	Model            string
	Effort           string
	PermissionMode   string
	DisallowedTools  []string
	MCPConfigPath    string
	ExtraMCPConfigs  []string
	StrictMCPConfig  *bool // defaults to true when MCPConfigPath or ExtraMCPConfigs is non-empty
	DisableStrictMCP bool
	SettingsPath     string
	SidecarToken     string
	ConvID           string
	ConvSig          string
	ExtraEnv         map[string]string
	ExtraArgs        []string
	InterruptTimeout time.Duration // defaults to 2s before SIGINT -pgid fallback
	ShutdownGrace    time.Duration // defaults to 2s before SIGKILL -pgid escalation
	GetEUID          func() int    // defaults to os.Geteuid
}

// ConfigDirOptions configures PrepareTUIConfigDir.
type ConfigDirOptions struct {
	DataDir         string
	ConvID          string
	MCPURL          string
	DisableAllHooks bool
	// WorkspaceDir is the TUI's working directory. When set, mcp.json sends it
	// as X-Nectere-Workspace so swarms created from the TUI inherit it, since
	// the TUI does not load the plugin's PreToolUse hook that would supply it.
	WorkspaceDir string
}

// StagedConfigDir describes the staged 0700 directory and 0600 files created
// by PrepareTUIConfigDir.
type StagedConfigDir struct {
	Dir          string
	MCPConfig    string
	SettingsPath string
}

// MCPServerStatus reports the connection status of an MCP server announced in
// Claude Code CLI's `system` init message.
type MCPServerStatus struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Error  string `json:"error,omitempty"`
}

// TokenUsage captures token accounting reported on Claude CLI result messages.
type TokenUsage struct {
	InputTokens      int64 `json:"input_tokens"`
	CacheReadTokens  int64 `json:"cache_read_input_tokens"`
	CacheWriteTokens int64 `json:"cache_creation_input_tokens"`
	OutputTokens     int64 `json:"output_tokens"`
	ThinkingTokens   int64 `json:"thinking_tokens,omitempty"`
	ModelCalls       int   `json:"model_calls,omitempty"`
}

// Add accumulates usage metrics from other into u.
func (u *TokenUsage) Add(other TokenUsage) {
	if u == nil {
		return
	}
	u.InputTokens += other.InputTokens
	u.CacheReadTokens += other.CacheReadTokens
	u.CacheWriteTokens += other.CacheWriteTokens
	u.OutputTokens += other.OutputTokens
	u.ThinkingTokens += other.ThinkingTokens
	u.ModelCalls += other.ModelCalls
}

// ControlDecision represents a response to an incoming `control_request`
// (typically `can_use_tool`) sent via BidiSession.RespondControl.
type ControlDecision struct {
	Behavior           string         `json:"behavior"` // "allow" or "deny"
	UpdatedInput       map[string]any `json:"updatedInput,omitempty"`
	UpdatedPermissions []any          `json:"updatedPermissions,omitempty"`
	Message            string         `json:"message,omitempty"`
	Interrupt          bool           `json:"interrupt,omitempty"`
	ToolUseID          string         `json:"toolUseID,omitempty"`
}

// TurnEvent represents a normalized event decoded from Claude CLI stream-json
// stdout NDJSON frames.
type TurnEvent struct {
	Type                  string
	Subtype               string
	SessionID             string
	ItemID                string
	CallID                string
	RequestID             string
	Model                 string
	PermissionMode        string
	ToolName              string
	ToolInput             map[string]any
	PermissionSuggestions []any
	BlockedPath           string
	DecisionReason        string
	Text                  string
	Status                string
	TranscriptPath        string
	MCPServers            []MCPServerStatus
	FailedMCPServer       string
	IsDelta               bool
	IsError               bool
	IsRateLimit           bool
	ErrorMessage          string
	Timestamp             string
	TotalCostUSD          float64
	DurationMS            int64
	NumTurns              int
	Usage                 *TokenUsage
}

func cloneAnyMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	out := make(map[string]any, len(src))
	maps.Copy(out, src)
	return out
}

func cloneAnySlice(src []any) []any {
	if src == nil {
		return nil
	}
	return slices.Clone(src)
}

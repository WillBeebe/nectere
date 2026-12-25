package relay

import (
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

const (
	// ScopeRead permits read-only MCP swarm inspection and safe status queries.
	ScopeRead = "mcp:read"
	// ScopeCoord permits all ScopeRead operations plus mutating swarm coordination tools.
	ScopeCoord = "mcp:coord"
)

type toolScopePolicy uint8

const (
	toolScopeUnknown toolScopePolicy = iota
	toolScopeRead
	toolScopeCoord
	toolScopeActionAware
	toolScopeHardBlocked
)

var (
	// ErrToolHardBlocked is returned when a caller invokes a relay-prohibited tool.
	ErrToolHardBlocked = errors.New("tool is hard-blocked over relay")
	// ErrInsufficientScope is returned when the token lacks the required MCP scope.
	ErrInsufficientScope = errors.New("insufficient scope")
	// ErrUnknownTool is returned fail-closed for unrecognized MCP tool names.
	ErrUnknownTool = errors.New("unknown mcp tool")
)

// ScopeError describes an authorization failure for a specific MCP tool call.
type ScopeError struct {
	Tool          string
	RequiredScope string
	HardBlocked   bool
	Err           error
}

func (e *ScopeError) Error() string {
	if e == nil {
		return ""
	}
	if e.HardBlocked {
		return fmt.Sprintf("tool %q is hard-blocked over relay: %v", e.Tool, e.Err)
	}
	if e.RequiredScope != "" {
		return fmt.Sprintf("tool %q requires scope %q: %v", e.Tool, e.RequiredScope, e.Err)
	}
	return fmt.Sprintf("tool %q denied: %v", e.Tool, e.Err)
}

func (e *ScopeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// toolPolicies classifies each canonical MCP tool plus nex_dashboard_link.
var toolPolicies = map[string]toolScopePolicy{
	// 6 full mcp:read tools
	"nex_swarm_status":     toolScopeRead,
	"nex_board_read":       toolScopeRead,
	"nex_artifact_read":    toolScopeRead,
	"nex_blackboard_query": toolScopeRead,
	"nex_proof_export":     toolScopeRead,
	"nex_federation_peers": toolScopeRead,

	// 2 action-aware tools (specific read actions under mcp:read, remaining under mcp:coord)
	"nex_workspace":     toolScopeActionAware,
	"nex_worker_manage": toolScopeActionAware,

	// Mutating and private mcp:coord tools
	"nex_swarm_init":      toolScopeCoord,
	"nex_worker_spawn":    toolScopeCoord,
	"nex_task_create":     toolScopeCoord,
	"nex_task_claim":      toolScopeCoord,
	"nex_work_report":     toolScopeCoord,
	"nex_witness_review":  toolScopeCoord,
	"nex_task_resolve":    toolScopeCoord,
	"nex_task_mutate":     toolScopeCoord,
	"nex_accord_open":     toolScopeCoord,
	"nex_accord_propose":  toolScopeCoord,
	"nex_accord_vote":     toolScopeCoord,
	"nex_accord_resolve":  toolScopeCoord,
	"nex_accord_attest":   toolScopeCoord,
	"nex_codex":           toolScopeCoord,
	"nex_fari":            toolScopeCoord,
	"nex_scriptum":        toolScopeCoord,
	"nex_board_post":      toolScopeCoord,
	"nex_wait":            toolScopeCoord,
	"nex_blackboard_put":  toolScopeCoord,
	"nex_accord_promote":  toolScopeCoord,
	"nex_external_effect": toolScopeCoord,
	"nex_budget_transfer": toolScopeCoord,
	"nex_steer":           toolScopeCoord,
	"nex_verify_run":      toolScopeCoord,
	"nex_swarm_join":      toolScopeCoord,

	// 6 hard-blocked tools. nex_tool_discover lists plugins installed on this computer;
	// nex_inbox and nex_continuity operate across all local swarms/repos and stay local-only until explicitly relay-scoped.
	"nex_decision_eval":   toolScopeHardBlocked,
	"nex_compute":         toolScopeHardBlocked,
	"nex_tool_discover":   toolScopeHardBlocked,
	"nex_inbox":           toolScopeHardBlocked,
	"nex_continuity":      toolScopeHardBlocked,
	mcp.DashboardLinkTool: toolScopeHardBlocked,
}

var actionAwareReadActions = map[string]string{
	"nex_workspace":     "status",
	"nex_worker_manage": "models",
}

func IsValidScope(scope string) bool {
	return scope == ScopeRead || scope == ScopeCoord
}

func parseScopeCapabilities(scopes []string) (hasRead, hasCoord bool) {
	for _, raw := range scopes {
		switch strings.TrimSpace(raw) {
		case ScopeCoord:
			hasCoord = true
			hasRead = true
		case ScopeRead:
			hasRead = true
		}
	}
	return hasRead, hasCoord
}

// NormalizeScopes deduplicates, validates, and sorts scopes in canonical order.
func NormalizeScopes(scopes []string) ([]string, error) {
	hasRead := false
	hasCoord := false
	for _, raw := range scopes {
		s := strings.TrimSpace(raw)
		switch s {
		case ScopeRead:
			hasRead = true
		case ScopeCoord:
			hasCoord = true
		default:
			return nil, fmt.Errorf("unsupported scope %q (allowed: %s, %s)", raw, ScopeRead, ScopeCoord)
		}
	}
	var out []string
	if hasRead {
		out = append(out, ScopeRead)
	}
	if hasCoord {
		out = append(out, ScopeCoord)
	}
	return out, nil
}

// FilterToolsForScopes filters MCP tool definitions to those permitted by scopes.
// Hard-blocked tools (nex_decision_eval, nex_compute, nex_dashboard_link) and unknown tools
// are always excluded. mcp:coord grants both mcp:read and mutating tools.
func FilterToolsForScopes(tools []mcp.ToolDef, scopes []string) []mcp.ToolDef {
	hasRead, hasCoord := parseScopeCapabilities(scopes)
	if !hasRead && !hasCoord {
		return nil
	}
	out := make([]mcp.ToolDef, 0, len(tools))
	for _, td := range tools {
		canon := mcp.NormalizeToolName(td.Name)
		policy := toolPolicies[canon]
		switch policy {
		case toolScopeRead, toolScopeActionAware:
			if hasRead {
				out = append(out, td)
			}
		case toolScopeCoord:
			if hasCoord {
				out = append(out, td)
			}
		case toolScopeHardBlocked, toolScopeUnknown:
			// Always excluded.
		}
	}
	return out
}

// AuthorizeToolCall enforces scope rules for an MCP tool invocation.
// Fails closed on hard-blocked tools, unknown tools, or insufficient scope.
func AuthorizeToolCall(scopes []string, toolName string, args map[string]any) error {
	canon := mcp.NormalizeToolName(toolName)
	policy, ok := toolPolicies[canon]
	if !ok || policy == toolScopeUnknown {
		return &ScopeError{Tool: canon, Err: ErrUnknownTool}
	}
	if policy == toolScopeHardBlocked {
		return &ScopeError{Tool: canon, HardBlocked: true, Err: ErrToolHardBlocked}
	}

	hasRead, hasCoord := parseScopeCapabilities(scopes)
	switch policy {
	case toolScopeRead:
		if hasRead {
			return nil
		}
		return &ScopeError{Tool: canon, RequiredScope: ScopeRead, Err: ErrInsufficientScope}
	case toolScopeCoord:
		if hasCoord {
			return nil
		}
		return &ScopeError{Tool: canon, RequiredScope: ScopeCoord, Err: ErrInsufficientScope}
	case toolScopeActionAware:
		if hasCoord {
			return nil
		}
		if hasRead {
			readAction := actionAwareReadActions[canon]
			action, valid := extractCanonicalAction(args)
			if valid && strings.EqualFold(action, readAction) {
				return nil
			}
		}
		return &ScopeError{Tool: canon, RequiredScope: ScopeCoord, Err: ErrInsufficientScope}
	default:
		return &ScopeError{Tool: canon, Err: ErrUnknownTool}
	}
}

// extractCanonicalAction extracts the action argument case-insensitively while
// failing closed if conflicting action keys (e.g. "action" and "Action") differ.
func extractCanonicalAction(args map[string]any) (string, bool) {
	if len(args) == 0 {
		return "", false
	}
	var found bool
	var value string
	for k, v := range args {
		if !strings.EqualFold(strings.TrimSpace(k), "action") {
			continue
		}
		s, isStr := v.(string)
		if !isStr {
			return "", false
		}
		trimmed := strings.TrimSpace(s)
		if !found {
			value = trimmed
			found = true
			continue
		}
		if !strings.EqualFold(value, trimmed) {
			return "", false
		}
	}
	return value, found && value != ""
}

func scopesContainAll(granted, subset []string) bool {
	hasRead, hasCoord := parseScopeCapabilities(granted)
	for _, s := range subset {
		switch strings.TrimSpace(s) {
		case ScopeRead:
			if !hasRead {
				return false
			}
		case ScopeCoord:
			if !hasCoord {
				return false
			}
		default:
			return false
		}
	}
	return len(subset) > 0
}

func intersectScopes(a, b []string) []string {
	readA, coordA := parseScopeCapabilities(a)
	readB, coordB := parseScopeCapabilities(b)
	var out []string
	if readA && readB {
		out = append(out, ScopeRead)
	}
	if coordA && coordB {
		out = append(out, ScopeCoord)
	}
	return out
}

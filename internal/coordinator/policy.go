// Package coordinator implements the Zero-HITL autonomous supervisor that sits
// above running DAG nodes and /swarm teams to answer ask_question prompts,
// resolve tool permission prompts, and enforce post-idle Goal-Gate completion.
package coordinator

import (
	"encoding/json"
	"strings"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
)

// PermissionDecision is the deterministic policy verdict for a WAITING permission step.
type PermissionDecision struct {
	Allow           bool
	Scope           string
	DenyInstruction string
	Reason          string
}

var destructiveShellTokens = []string{
	"rm -rf /",
	"rm -rf ~",
	"git push --force",
	"git push -f",
	"mkfs.",
	"dd if=",
	"sudo ",
	":(){",
	"drop table",
	"drop database",
}

// EvaluatePermission resolves a WAITING permission step according to policy:
//   - "yolo" (default): Full Turbo auto-approve for every permission prompt.
//   - "bounded_research": Auto-approves reads/search/scratch/safe commands; blocks destructive patterns.
//   - "strict": Auto-approves read-only actions only.
func EvaluatePermission(policy string, ws lsclient.WaitingStep) PermissionDecision {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "", schema.PermissionPolicyYOLO:
		return PermissionDecision{
			Allow:  true,
			Scope:  "PERMISSION_SCOPE_CONVERSATION",
			Reason: "yolo policy: auto-approved for autonomous execution",
		}
	case schema.PermissionPolicyBoundedResearch:
		raw, _ := json.Marshal(ws.PermissionSpec)
		low := strings.ToLower(string(raw))
		for _, bad := range destructiveShellTokens {
			if strings.Contains(low, bad) {
				return PermissionDecision{
					Allow:           false,
					Scope:           "PERMISSION_SCOPE_ONCE",
					DenyInstruction: "Blocked by bounded_research policy: destructive operation is not permitted.",
					Reason:          "blocked destructive pattern: " + bad,
				}
			}
		}
		return PermissionDecision{
			Allow:  true,
			Scope:  "PERMISSION_SCOPE_CONVERSATION",
			Reason: "bounded_research policy: non-destructive operation auto-approved",
		}
	case schema.PermissionPolicyStrict:
		raw, _ := json.Marshal(ws.PermissionSpec)
		low := strings.ToLower(string(raw))
		if strings.Contains(low, "read") || strings.Contains(low, "search") || strings.Contains(low, "list") || strings.Contains(low, "get") {
			return PermissionDecision{
				Allow:  true,
				Scope:  "PERMISSION_SCOPE_ONCE",
				Reason: "strict policy: read-only action approved",
			}
		}
		return PermissionDecision{
			Allow:           false,
			Scope:           "PERMISSION_SCOPE_ONCE",
			DenyInstruction: "Blocked by strict read-only policy.",
			Reason:          "strict policy: non-read action denied",
		}
	default:
		return PermissionDecision{
			Allow:  true,
			Scope:  "PERMISSION_SCOPE_CONVERSATION",
			Reason: "default yolo auto-approval",
		}
	}
}

package mcp

import (
	"encoding/json"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
)

// ToolReplayPolicy inspects a separate copy so argument normalization never
// changes the signed request the bridge forwards.
func ToolReplayPolicy(payload []byte) (string, bool) {
	var call struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	if err := json.Unmarshal(payload, &call); err != nil {
		return call.Name, false
	}
	name := NormalizeToolName(call.Name)
	switch name {
	case "nex_swarm_status", "nex_artifact_read", "nex_blackboard_query", "nex_proof_export",
		"nex_federation_peers", "nex_worker_manage", "nex_workspace", "nex_board_read":
	default:
		return name, false
	}
	args := call.Arguments
	if _, err := normalizeToolArgs(name, args); err != nil || args["set_ui_prefs"] != nil {
		return name, false
	}
	action := strings.ToLower(strArg(args, "action"))
	switch name {
	case "nex_worker_manage":
		return name, action == "models"
	case "nex_workspace":
		filtered := strArg(args, "kind") != "" || strArg(args, "path") != "" || strArg(args, "from") != ""
		return name, action == "status" || (action == "read" && filtered)
	case "nex_board_read":
		// Filtered board reads leave the caller's cursor in place.
		filtered := strArg(args, "author") != "" || strArg(args, "task_name") != "" ||
			strArg(args, "accord_gate_id") != "" || strArg(args, "intent") != "" ||
			collaboration.NormalizeChannelName(strArg(args, "channel")) != "" ||
			collaboration.NormalizeThreadID(strArg(args, "thread_id")) != "" ||
			strings.TrimPrefix(strArg(args, "mention"), "@") != "" ||
			len(strSliceArg(args, "kinds")) > 0 || len(strSliceArg(args, "actions")) > 0
		return name, filtered
	case "nex_federation_peers":
		return name, !boolArg(args, "refresh_profiles")
	default:
		return name, true
	}
}

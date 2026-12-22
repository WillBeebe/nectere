// Package execagents implements Nectere's built-in zero-token engines.
package execagents

import (
	"context"
	"errors"
	"net/url"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
)

type (
	MCPContentBlock = exthelper.MCPContentBlock
	MCPCallResult   = exthelper.MCPCallResult
	SidecarClient   = exthelper.SidecarClient
	HTTPClient      = exthelper.HTTPClient
)

func NewHTTPClient(env exthelper.ExecAuthEnvelope) (*HTTPClient, error) {
	return exthelper.NewHTTPClient(env)
}

type (
	scDep struct {
		TaskName string `json:"task_name"`
	}
	scGate struct {
		GateID string `json:"gate_id"`
	}
	scReview struct {
		Witness string `json:"witness"`
	}
	scBallot struct {
		Voter string `json:"voter"`
	}
)

type sidecarSwarmResp struct {
	Swarm struct {
		Budget *TreeBudgetSnapshot `json:"budget"`
		Tasks  map[string]struct {
			Name, Status, Assignee string
			RequiredWitnesses      []string   `json:"required_witnesses"`
			OwnedPaths             []string   `json:"owned_paths"`
			ChildSwarmIDs          []string   `json:"child_swarm_ids"`
			PendingDeps            []scDep    `json:"pending_deps"`
			GateDeps               []scGate   `json:"gate_deps"`
			Reviews                []scReview `json:"reviews"`
			UpdatedAt              time.Time  `json:"updated_at"`
		} `json:"tasks"`
		Members map[string]struct {
			Name, Role, State string
			LastActiveAt      time.Time `json:"last_active_at"`
		} `json:"members"`
		Accords map[string]struct {
			GateID        string `json:"gate_id"`
			Phase         string
			Voters        []string
			EvidenceTasks []string   `json:"evidence_tasks"`
			Ballots       []scBallot `json:"ballots"`
			UpdatedAt     time.Time  `json:"updated_at"`
		} `json:"accords"`
	} `json:"swarm"`
	ReadyTasks []string `json:"ready_tasks"`
}

func fetchSwarmState(ctx context.Context, client SidecarClient, swarmID string) (sidecarSwarmResp, error) {
	var resp sidecarSwarmResp
	return resp, client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID), &resp)
}

func setIfNonEmpty(m map[string]any, k, v string) {
	if v != "" {
		m[k] = v
	}
}

func postBlackboardAdvisory(ctx context.Context, client SidecarClient, swarmID, kind, domain, title, body, notifyChannel string) (*MCPCallResult, error) {
	if client == nil || swarmID == "" {
		return nil, errors.New("execagents: client and swarm_id required for blackboard advisory")
	}
	args := map[string]any{"swarm_id": swarmID, "kind": kind, "domain": domain, "title": title, "body": body}
	setIfNonEmpty(args, "notify_channel", notifyChannel)
	return client.CallMCP(ctx, "nex_blackboard_put", args)
}

func tryPostAdvisory(ctx context.Context, client SidecarClient, swarmID, kind, domain, title, body, notifyChannel string, mcpCalls *int) bool {
	if _, err := postBlackboardAdvisory(ctx, client, swarmID, kind, domain, title, body, notifyChannel); err == nil {
		*mcpCalls++
		return true
	}
	return false
}

package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v2/nex"
)

// CallResult mirrors the MCP tools/call response payload.
type CallResult struct {
	Content           []ContentBlock `json:"content"`
	StructuredContent any            `json:"structuredContent,omitempty"`
	IsError           bool           `json:"isError,omitempty"`
}

// ContentBlock is one MCP text content item.
type ContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// CompactBoardEntry is a lean representation of a board entry used in
// StructuredContent when format="compact" to avoid duplicating entry text blobs
// already rendered in Content[0].Text.
type CompactBoardEntry struct {
	Seq          uint64    `json:"seq"`
	Kind         string    `json:"kind"`
	Action       string    `json:"action,omitempty"`
	Author       string    `json:"author"`
	Mentions     []string  `json:"mentions,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	AccordGateID string    `json:"accord_gate_id,omitempty"`
	Digest       string    `json:"digest,omitempty"`
	ReceiptHash  string    `json:"receipt_hash,omitempty"`
	Head         string    `json:"head,omitempty"`
	Timestamp    time.Time `json:"timestamp"`
}

// ArtifactReadItem is one verified artifact payload returned by nex_artifact_read.
type ArtifactReadItem struct {
	TaskName  string `json:"task_name,omitempty"`
	Slot      string `json:"slot,omitempty"`
	Digest    string `json:"digest,omitempty"`
	TotalSize int    `json:"total_size"`
	Size      int    `json:"size"`
	Offset    int    `json:"offset,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
	Content   string `json:"content,omitempty"`
	Error     string `json:"error,omitempty"`
}

// Executor runs inside dag-runner to authenticate and dispatch MCP tool calls
// into swarm.Manager and lsclient.API.
type Executor struct {
	Swarms                 *swarm.Manager
	LS                     lsclient.API
	Token                  string
	HMACKey                string
	PreviousToken          string
	PreviousTokenExpiresAt time.Time
	AllowUnverified        bool // test-only override when hooks aren't attached
}

// Execute authenticates any HMAC caller stamp (supporting persisted HMACKey,
// rotating PreviousToken grace window, and transition Token fallback), strips
// internal _caller_* fields, normalizes tolerant arg aliases, and runs toolName
// against swarm.Manager.
func (e *Executor) Execute(ctx context.Context, toolName string, rawArgs map[string]any) CallResult {
	name := NormalizeToolName(toolName)
	args := make(map[string]any, len(rawArgs))
	for k, v := range rawArgs {
		args[k] = v
	}

	effectiveKey := strings.TrimSpace(e.HMACKey)
	if effectiveKey == "" {
		effectiveKey = strings.TrimSpace(e.Token)
	}
	var callerSnap map[string]any
	if strings.TrimSpace(e.HMACKey) != "" && strings.TrimSpace(e.Token) != "" && strings.TrimSpace(e.Token) != effectiveKey {
		callerSnap = make(map[string]any, 3)
		for _, k := range []string{CallerConvField, CallerStepField, CallerSigField} {
			if v, ok := args[k]; ok {
				callerSnap[k] = v
			}
		}
	}

	callerConvID, verified, err := VerifyCallerWithFallback(effectiveKey, e.PreviousToken, e.PreviousTokenExpiresAt, name, args)
	if err != nil && len(callerSnap) > 0 {
		// During transition from bearer-token HMAC to persisted HMACKey, accept
		// callers signed with the current bearer e.Token.
		if fbConv, fbVerified, fbErr := VerifyAndStripCaller(e.Token, name, callerSnap); fbErr == nil && fbVerified {
			callerConvID, verified, err = fbConv, fbVerified, nil
		}
	}
	if err != nil {
		return errResult(fmt.Errorf("caller identity verification failed: %w", err))
	}
	if !verified {
		if e.AllowUnverified {
			if fallback := strArg(args, "caller_conv_id"); fallback != "" {
				callerConvID = fallback
			}
		} else {
			// Without a signed PreToolUse hook stamp, block privileged role mutations
			// so a worker can never spoof another member's conversation identity.
			switch name {
			case "nex_swarm_status", "nex_board_read", "nex_artifact_read":
				// Read-only lookups allowed with explicit swarm_id.
			case "nex_worker_manage":
				if strings.EqualFold(strArg(args, "action"), "models") {
					break
				}
				return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
			default:
				return errResult(errors.New("unverified caller identity: ensure Nectere hooks.json is enabled so PreToolUse stamps your conversation identity"))
			}
		}
	}

	aliases, aliasErr := normalizeToolArgs(name, args)
	if aliasErr != nil {
		return errResult(aliasErr)
	}

	data, text, callErr := e.dispatch(ctx, name, callerConvID, args)
	if callErr != nil {
		res := errResult(callErr)
		if data != nil {
			res.StructuredContent = data
		}
		if strings.TrimSpace(text) != "" {
			res.Content = []ContentBlock{{Type: "text", Text: text + "\nError: " + callErr.Error()}}
		}
		return res
	}
	if len(aliases) > 0 {
		text += fmt.Sprintf("\n[normalized aliases: %s]", strings.Join(aliases, ", "))
	}
	return CallResult{
		Content:           []ContentBlock{{Type: "text", Text: text}},
		StructuredContent: data,
	}
}

func (e *Executor) dispatch(ctx context.Context, name, callerConvID string, args map[string]any) (any, string, error) {
	if e.Swarms == nil {
		return nil, "", errors.New("swarm manager unavailable")
	}
	swarmID := strArg(args, "swarm_id")
	if swarmID == "" && callerConvID != "" {
		if sid, ok := e.Swarms.SwarmIDForConversation(callerConvID); ok {
			swarmID = sid
		}
	}

	switch name {
	case "nex_swarm_init":
		var req swarm.InitSwarmRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		if strings.TrimSpace(req.GoalPurpose) == "" {
			req.GoalPurpose = strArg(args, "goal")
		}
		req.CoordinatorConvID = callerConvID
		snap, err := e.Swarms.InitSwarm(ctx, req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Initialized Nexum Swarm `%s` (%s)\n- **Nexum GoalID:** `%s`\n- **Permission Policy:** `%s`\n- **Auto-Settle:** `%t` (auto_dispatch=`%t`, auto_escalate=`%t`, max_auto_rework=`%d`)\n- **Live UI:** [Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)",
			snap.SwarmID, snap.Title, snap.NexumGoalID, snap.PermissionPolicy, snap.AutoSettle, snap.AutoDispatch, snap.AutoEscalate, snap.MaxAutoRework)
		if snap.RequireStrictCrossFamily {
			txt += "\n- **Strict Cross-Family:** `true`"
		}
		return snap, txt, nil

	case "nex_swarm_status":
		snap, ok := e.Swarms.GetSwarm(swarmID)
		if !ok {
			return nil, "", fmt.Errorf("swarm %q not found", swarmID)
		}
		ready, _ := e.Swarms.ReadyTasks(snap.SwarmID)
		var disc *swarm.SwarmGoalDiscovery
		if snap.Status == swarm.SwarmStatusActive && len(snap.Tasks) > 0 {
			if d, err := e.Swarms.DiscoverSwarmGoal(snap.SwarmID); err == nil {
				disc = d
			}
		}
		out := map[string]any{"swarm": snap, "ready_tasks": ready}
		if disc != nil {
			out["discovery"] = disc
			if len(disc.Reclaimable) > 0 {
				out["reclaimable_tasks"] = disc.Reclaimable
			}
			if len(disc.DependenciesMismatch) > 0 {
				out["dependencies_mismatch"] = disc.DependenciesMismatch
			}
			if len(disc.GatesMismatch) > 0 {
				out["gates_mismatch"] = disc.GatesMismatch
			}
		}
		return out, formatSwarmStatus(snap, ready, disc), nil

	case "nex_worker_spawn":
		return e.dispatchWorkerSpawn(ctx, swarmID, callerConvID, args)

	case "nex_worker_manage":
		return e.dispatchWorkerManage(ctx, swarmID, callerConvID, args)

	case "nex_task_create":
		if rawBatch, ok := args["tasks"]; ok && rawBatch != nil {
			var batchWrap struct {
				Tasks []swarm.CreateTaskRequest `json:"tasks"`
			}
			if err := remarshal(args, &batchWrap); err != nil {
				return nil, "", err
			}
			if len(batchWrap.Tasks) > 0 {
				recs, err := e.Swarms.CreateTasksBatch(swarmID, callerConvID, batchWrap.Tasks)
				if err != nil {
					return nil, "", err
				}
				readyCount := 0
				var suggested []string
				for _, r := range recs {
					if r.Status == swarm.TaskStatusUnclaimed {
						readyCount++
					}
					if strings.TrimSpace(r.CostTier) == "" && swarm.SuggestLiteCostTier(r.Name, r.Purpose) {
						suggested = append(suggested, r.Name)
					}
				}
				txt := fmt.Sprintf("Batch created **%d** Nexum tasks (%d ready, %d waiting_deps/gate): `%s` .. `%s`",
					len(recs), readyCount, len(recs)-readyCount, recs[0].Name, recs[len(recs)-1].Name)
				out := map[string]any{"count": len(recs), "tasks": recs}
				if len(suggested) > 0 {
					txt += fmt.Sprintf("\nAdvisory: %d untagged task(s) look suited for `cost_tier=\"trivial\"` (`flash-lite`): %s",
						len(suggested), strings.Join(suggested, ", "))
					out["suggested_lite_tasks"] = suggested
				}
				return out, txt, nil
			}
		}
		var req swarm.CreateTaskRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		rec, err := e.Swarms.CreateTask(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Created task `%s` (status=%s, dissent_policy=%s, task_id=`%.12s`)", rec.Name, rec.Status, rec.DissentPolicy, rec.TaskID)
		if strings.TrimSpace(rec.CostTier) == "" && swarm.SuggestLiteCostTier(rec.Name, rec.Purpose) {
			txt += "\nAdvisory: task looks suited for `cost_tier=\"trivial\"` (`flash-lite`)."
		}
		return rec, txt, nil

	case "nex_task_claim":
		return e.dispatchTaskClaim(swarmID, callerConvID, args)

	case "nex_work_report":
		return e.dispatchWorkReport(swarmID, callerConvID, args)

	case "nex_witness_review":
		return e.dispatchWitnessReview(swarmID, callerConvID, args)

	case "nex_task_resolve":
		return e.dispatchTaskResolve(swarmID, callerConvID, args)

	case "nex_accord_open":
		normalizeAccordOpenRoles(args)
		var req swarm.OpenAccordRequest
		if err := remarshal(args, &req); err != nil {
			return nil, "", err
		}
		req.SwarmID = swarmID
		req.CallerConvID = callerConvID
		rec, err := e.Swarms.OpenAccord(req)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Opened %s Accord `%s` (accord_id=`%.12s`, voters=@%s). Registered AccordGate on GoalPlan and woke voters.",
			rec.Privacy, rec.GateID, rec.AccordID, strings.Join(rec.Voters, ",@"))
		return rec, txt, nil

	case "nex_accord_propose":
		return e.dispatchAccordPropose(swarmID, callerConvID, args)

	case "nex_accord_vote":
		return e.dispatchAccordVote(swarmID, callerConvID, args)

	case "nex_accord_resolve":
		rec, err := e.Swarms.ResolveAccord(swarm.ResolveAccordRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       strArg(args, "gate_id"),
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		winner := ""
		if rec.Outcome != nil {
			winner = rec.Outcome.WinningOptionID
		}
		txt := fmt.Sprintf("Resolved Accord `%s` -> **%s** (winner=`%s`, sealed_proof_ok=%t, AccordBundle verified offline).",
			rec.GateID, rec.Phase, winner, rec.SealedProofOK)
		return rec, txt, nil

	case "nex_accord_attest":
		gateID := strArg(args, "gate_id")
		taskName := strArg(args, "task_name")
		rec, err := e.Swarms.AttestAccordEvidence(swarmID, callerConvID, gateID, taskName)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Attested verified TaskHandoff `%s` onto Accord `%s` (phase=%s, head=`%.12s`",
			taskName, rec.GateID, rec.Phase, rec.Head)
		if rec.Phase != nex.AccordPhaseOpen && rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
			txt += fmt.Sprintf(", winner=`%s`", rec.Outcome.WinningOptionID)
		}
		txt += ")."
		return rec, txt, nil

	case "nex_board_post":
		silent := boolArg(args, "silent")
		notify := strSliceArg(args, "notify")
		entry, err := e.Swarms.PostBoard(swarm.PostBoardRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			Text:         strArg(args, "text"),
			TaskName:     strArg(args, "task_name"),
			AccordGateID: strArg(args, "accord_gate_id"),
			Silent:       silent,
			Notify:       notify,
		})
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Posted #%d to Two-Plane board", entry.Seq)
		if silent {
			txt += " (silent=true, zero wakes)"
		} else if len(notify) > 0 {
			txt += fmt.Sprintf(" (notify=@%s)", strings.Join(notify, ",@"))
		}
		txt += "."
		return entry, txt, nil

	case "nex_board_read":
		return e.dispatchBoardRead(swarmID, callerConvID, args)

	case "nex_artifact_read":
		return e.dispatchArtifactRead(swarmID, args)

	case "nex_wait":
		if strArg(args, "tool_name") != "" || strArg(args, "task_name") != "" || strArg(args, "content") != "" {
			return nil, "", errors.New("wrong tool: nex_wait does not accept task_name, content, or nested tool_name; call ToolName=\"nex_work_report\" directly with task_name, content, summary, and park=true")
		}
		res, err := e.Swarms.MarkWait(swarmID, callerConvID, strArg(args, "wake_mode"))
		if err != nil {
			return nil, "", err
		}
		return formatWaitStructured(res), formatWaitText(res), nil

	default:
		return nil, "", fmt.Errorf("unknown nectere MCP tool %q", name)
	}
}

func (e *Executor) dispatchWorkerSpawn(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	topStrategy := strings.ToLower(strArg(args, "witness_strategy"))
	topCount := intArg(args, "witness_count")
	topAllowSpillover, _ := args["allow_spillover"].(bool)
	// Expand compact pools[] shorthand into heterogeneous members[] so coordinators can spawn
	// multiple verifier + cost-tiered worker pools concurrently in ONE MCP RPC.
	if rawPools, ok := args["pools"]; ok && rawPools != nil {
		var poolWrap struct {
			Pools       []swarm.SpawnMemberBatchRequest `json:"pools"`
			WitnessPool []string                        `json:"witness_pool,omitempty"`
		}
		if err := remarshal(args, &poolWrap); err != nil {
			return nil, "", err
		}
		if len(poolWrap.Pools) > 0 {
			var expanded []swarm.SpawnMemberRequest
			for _, p := range poolWrap.Pools {
				count := p.N
				if len(p.Tasks) > count {
					count = len(p.Tasks)
				}
				if count <= 0 {
					count = 1
				}
				for i := 0; i < count; i++ {
					mName := p.Name
					if count > 1 || len(p.Tasks) > 1 {
						mName = fmt.Sprintf("%s-%d", p.Name, i+1)
					}
					tName := ""
					brief := p.Brief
					if i < len(p.Tasks) {
						tName = strings.TrimSpace(p.Tasks[i])
						if tName != "" && count > 1 {
							brief = fmt.Sprintf("[Shard %d/%d · Task %q]\n%s", i+1, count, tName, p.Brief)
						}
					}
					strat := p.WitnessStrategy
					if strat == "" {
						strat = topStrategy
					}
					wCnt := p.WitnessCount
					if wCnt <= 0 {
						wCnt = topCount
					}
					expanded = append(expanded, swarm.SpawnMemberRequest{
						Name:             mName,
						Role:             p.Role,
						Agent:            p.Agent,
						Model:            p.Model,
						Workspace:        p.Workspace,
						ForkFrom:         p.ForkFrom,
						PermissionPolicy: p.PermissionPolicy,
						Brief:            brief,
						TaskPrefix:       p.TaskPrefix,
						TaskName:         tName,
						Witness:          p.Witness,
						WitnessStrategy:  strat,
						WitnessCount:     wCnt,
						StartParked:      p.StartParked,
						StartImmediate:   p.StartImmediate,
						AllowSpillover:   p.AllowSpillover || topAllowSpillover,
					})
				}
			}
			mixedReq := swarm.SpawnMembersMixedRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Members:      expanded,
				WitnessPool:  poolWrap.WitnessPool,
			}
			mems, err := e.Swarms.SpawnMembersMixed(ctx, mixedReq)
			var names []string
			for _, m := range mems {
				tag := "@" + m.Name + "(" + m.Role
				if m.ModelRequested != "" {
					tag += "," + m.ModelRequested
				}
				if m.StartParked {
					tag += ",parked"
				}
				tag += ")"
				names = append(names, tag)
			}
			if err != nil {
				if len(mems) > 0 {
					partial := map[string]any{
						"count":     len(mems),
						"requested": len(expanded),
						"members":   mems,
						"partial":   true,
						"error":     err.Error(),
					}
					txt := fmt.Sprintf("Partially pool-spawned **%d/%d** members (%s) before error.", len(mems), len(expanded), strings.Join(names, ", "))
					return partial, txt, err
				}
				return nil, "", err
			}
			txt := fmt.Sprintf("Pool-spawned **%d** members across %d pools (%s)", len(mems), len(poolWrap.Pools), strings.Join(names, ", "))
			return map[string]any{"count": len(mems), "pools": len(poolWrap.Pools), "members": mems}, txt, nil
		}
	}
	if rawMembers, ok := args["members"]; ok && rawMembers != nil {
		var mixedReq swarm.SpawnMembersMixedRequest
		if err := remarshal(args, &mixedReq); err != nil {
			return nil, "", err
		}
		if len(mixedReq.Members) > 0 {
			mixedReq.SwarmID = swarmID
			mixedReq.CallerConvID = callerConvID
			memberStrategies := extractMemberStrategies(rawMembers)
			for i := range mixedReq.Members {
				strat := topStrategy
				if i < len(memberStrategies) && memberStrategies[i] != "" {
					strat = memberStrategies[i]
				}
				if mixedReq.Members[i].WitnessStrategy == "" && strat != "" {
					mixedReq.Members[i].WitnessStrategy = strat
				}
				if mixedReq.Members[i].WitnessCount <= 0 && topCount > 0 {
					mixedReq.Members[i].WitnessCount = topCount
				}
				if topAllowSpillover && !mixedReq.Members[i].AllowSpillover {
					mixedReq.Members[i].AllowSpillover = true
				}
				if strat == "all_verifiers" && mixedReq.Members[i].TaskName != "" && mixedReq.Members[i].Witness == "" && len(mixedReq.Members[i].Witnesses) == 0 {
					if vers := e.collectSpawnVerifiers(swarmID, mixedReq.Members, mixedReq.Members[i].Name); len(vers) > 0 {
						mixedReq.Members[i].Witnesses = vers
					}
				}
			}
			mems, err := e.Swarms.SpawnMembersMixed(ctx, mixedReq)
			var names []string
			for _, m := range mems {
				tag := "@" + m.Name + "(" + m.Role
				if m.ModelRequested != "" {
					tag += "," + m.ModelRequested
				}
				if m.StartParked {
					tag += ",parked"
				}
				tag += ")"
				names = append(names, tag)
			}
			if err != nil {
				if len(mems) > 0 {
					partial := map[string]any{
						"count":     len(mems),
						"requested": len(mixedReq.Members),
						"members":   mems,
						"partial":   true,
						"error":     err.Error(),
					}
					txt := fmt.Sprintf("Partially spawned **%d/%d** mixed members (%s) before error.", len(mems), len(mixedReq.Members), strings.Join(names, ", "))
					return partial, txt, err
				}
				return nil, "", err
			}
			txt := fmt.Sprintf("Mixed-spawned **%d** members (%s)", len(mems), strings.Join(names, ", "))
			return map[string]any{"count": len(mems), "members": mems}, txt, nil
		}
	}

	var batchReq swarm.SpawnMemberBatchRequest
	if err := remarshal(args, &batchReq); err != nil {
		return nil, "", err
	}
	if rawSP, hasSP := args["start_parked"]; hasSP {
		if sp, ok := rawSP.(bool); ok && !sp {
			batchReq.StartImmediate = true
		}
	}
	topWitnesses := strSliceArg(args, "witnesses")
	if batchReq.N > 1 || len(batchReq.Tasks) > 1 || (len(batchReq.Tasks) == 1 && len(topWitnesses) == 0) {
		if len(batchReq.WitnessPool) == 0 && len(topWitnesses) > 0 && (batchReq.N > 1 || len(batchReq.Tasks) > 1) {
			batchReq.WitnessPool = topWitnesses
		}
		batchReq.SwarmID = swarmID
		batchReq.CallerConvID = callerConvID
		mems, err := e.Swarms.SpawnMemberBatch(ctx, batchReq)
		var names []string
		for _, m := range mems {
			names = append(names, "@"+m.Name)
		}
		if err != nil {
			if len(mems) > 0 {
				partial := map[string]any{
					"count":   len(mems),
					"members": mems,
					"partial": true,
					"error":   err.Error(),
				}
				txt := fmt.Sprintf("Partially spawned **%d** members (%s) before error.", len(mems), strings.Join(names, ", "))
				return partial, txt, err
			}
			return nil, "", err
		}
		txt := fmt.Sprintf("Batch spawned **%d** members (%s) — role=%s, model=%s, workspace=%s",
			len(mems), strings.Join(names, ", "), nonEmpty(batchReq.Role, "worker"), nonEmpty(batchReq.Model, "agent default"), nonEmpty(batchReq.Workspace, "inherit"))
		return map[string]any{"count": len(mems), "members": mems}, txt, nil
	}

	var req swarm.SpawnMemberRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	if req.TaskName == "" && len(batchReq.Tasks) == 1 {
		req.TaskName = batchReq.Tasks[0]
	}
	if topStrategy == "all_verifiers" && req.TaskName != "" && req.Witness == "" && len(req.Witnesses) == 0 {
		if vers := e.collectSpawnVerifiers(swarmID, nil, req.Name); len(vers) > 0 {
			req.Witnesses = vers
		}
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	mem, err := e.Swarms.SpawnMember(ctx, req)
	if err != nil {
		return nil, "", err
	}
	stateNote := mem.State
	if mem.StartParked {
		stateNote = "waiting (start_parked)"
	}
	txt := fmt.Sprintf("Spawned **@%s** (role=%s, agent=%s, model=%s, workspace=%s, state=%s, conv=`%s`, public_id=`%.12s`)",
		mem.Name, mem.Role, mem.Agent, nonEmpty(mem.ModelLabel, "agent default"), mem.WorkspaceMode, stateNote, mem.ConversationID, mem.PublicID)
	if mem.Worktree != nil {
		txt += fmt.Sprintf("\n- Git worktree: `%s` (branch `%s`)", mem.Worktree.Path, mem.Worktree.Branch)
	}
	return mem, txt, nil
}

func extractMemberStrategies(raw any) []string {
	var out []string
	switch list := raw.(type) {
	case []any:
		out = make([]string, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				out[i] = strings.ToLower(strArg(m, "witness_strategy"))
			}
		}
	case []map[string]any:
		out = make([]string, len(list))
		for i, m := range list {
			out[i] = strings.ToLower(strArg(m, "witness_strategy"))
		}
	}
	return out
}

func (e *Executor) collectSpawnVerifiers(swarmID string, pending []swarm.SpawnMemberRequest, exclude string) []string {
	seen := make(map[string]bool)
	excl := strings.ToLower(strings.TrimSpace(exclude))
	var out []string
	add := func(name string) {
		n := strings.ToLower(strings.TrimSpace(name))
		if n == "" || n == excl || seen[n] {
			return
		}
		seen[n] = true
		out = append(out, n)
	}
	if snap, ok := e.Swarms.GetSwarm(swarmID); ok {
		for _, mem := range snap.Members {
			if mem != nil && mem.Role == swarm.RoleVerifier && mem.State != swarm.MemberStateKilled {
				add(mem.Name)
			}
		}
	}
	for _, mr := range pending {
		if strings.EqualFold(strings.TrimSpace(mr.Role), swarm.RoleVerifier) {
			add(mr.Name)
		}
	}
	sort.Strings(out)
	return out
}

func (e *Executor) dispatchWorkerManage(ctx context.Context, swarmID, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strArg(args, "action"))
	switch action {
	case "models":
		if e.LS == nil {
			return nil, "", errors.New("language server unavailable")
		}
		models, err := e.LS.GetModels(ctx)
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		b.WriteString("Live Antigravity models:\n")
		for _, m := range models {
			if m.Disabled {
				continue
			}
			fmt.Fprintf(&b, "- **%s** (`%s`) — quota %.0f%%", m.Label, m.ModelEnum, m.QuotaPct)
			if len(m.AliasHints) > 0 {
				fmt.Fprintf(&b, " (aliases: %s)", strings.Join(m.AliasHints, ", "))
			}
			if tag := swarm.ModelRoleTag(m); tag != "" {
				fmt.Fprintf(&b, " [%s]", tag)
			}
			b.WriteString("\n")
		}
		return map[string]any{"models": models}, b.String(), nil

	case "switch_model", "model":
		mem, err := e.Swarms.SwitchModel(ctx, swarmID, callerConvID, strArg(args, "name"), strArg(args, "model"))
		if err != nil {
			return nil, "", err
		}
		return mem, fmt.Sprintf("Switched @%s to %s (`%s`)", mem.Name, mem.ModelLabel, mem.ModelEnum), nil

	case "kill":
		names := strSliceArg(args, "names")
		killAll := boolArg(args, "kill_all")
		killRole := strArg(args, "kill_role")
		force := boolArg(args, "force")
		if len(names) > 0 || killAll || killRole != "" {
			if single := strArg(args, "name"); single != "" {
				names = append(names, single)
			}
			res, err := e.Swarms.KillMembersBatch(ctx, swarm.KillMembersBatchRequest{
				SwarmID:      swarmID,
				CallerConvID: callerConvID,
				Names:        names,
				KillAll:      killAll,
				KillRole:     killRole,
				Force:        force,
			})
			if err != nil {
				return res, "", err
			}
			var b strings.Builder
			if len(res.Killed) == 0 {
				b.WriteString("Batch kill: 0 members terminated.")
			} else {
				var kNames []string
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil {
						kNames = append(kNames, "@"+kr.Member.Name)
					}
				}
				fmt.Fprintf(&b, "Batch killed **%d** member(s): %s.", len(res.Killed), strings.Join(kNames, ", "))
				for _, kr := range res.Killed {
					if kr != nil && kr.Member != nil && kr.ArchivedTranscript != "" {
						fmt.Fprintf(&b, "\n- @%s archived_transcript: `%s`", kr.Member.Name, kr.ArchivedTranscript)
					}
				}
			}
			if len(res.Errors) > 0 {
				fmt.Fprintf(&b, "\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, b.String(), nil
		}
		res, err := e.Swarms.KillMember(ctx, swarmID, callerConvID, strArg(args, "name"), force)
		if err != nil {
			return res, "", err
		}
		txt := fmt.Sprintf("Killed @%s cleanly.", res.Member.Name)
		if res.ArchivedTranscript != "" {
			txt += fmt.Sprintf(" Archived transcript: `%s`", res.ArchivedTranscript)
		}
		return res, txt, nil

	case "finish":
		killMembers := boolArg(args, "kill_members")
		snap, err := e.Swarms.FinishSwarmWithOptions(ctx, swarmID, callerConvID, strArg(args, "status"), killMembers)
		if err != nil {
			return nil, "", err
		}
		txt := fmt.Sprintf("Swarm `%s` marked **%s**", snap.SwarmID, snap.Status)
		if killMembers {
			txt += " (all non-coordinator members killed cleanly)"
		}
		txt += "."
		return snap, txt, nil

	default:
		return nil, "", fmt.Errorf("unknown nex_worker_manage action %q (want models, switch_model, kill, or finish)", action)
	}
}

func (e *Executor) dispatchTaskClaim(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	if rawClaims, ok := args["claims"]; ok && rawClaims != nil {
		var wrap struct {
			Claims []swarm.ClaimTaskRequest `json:"claims"`
		}
		if err := remarshal(args, &wrap); err != nil {
			return nil, "", err
		}
		if len(wrap.Claims) > 0 {
			defAssignee := strArg(args, "assignee")
			defWitness := strArg(args, "witness")
			defWitnesses := strSliceArg(args, "witnesses")
			defStrategy := strArg(args, "witness_strategy")
			defCount := intArg(args, "witness_count")
			for i := range wrap.Claims {
				if wrap.Claims[i].Assignee == "" && defAssignee != "" {
					wrap.Claims[i].Assignee = defAssignee
				}
				if wrap.Claims[i].Witness == "" && len(wrap.Claims[i].Witnesses) == 0 {
					wrap.Claims[i].Witness = defWitness
					wrap.Claims[i].Witnesses = defWitnesses
				}
				if wrap.Claims[i].WitnessStrategy == "" && defStrategy != "" {
					wrap.Claims[i].WitnessStrategy = defStrategy
				}
				if wrap.Claims[i].WitnessCount <= 0 && defCount > 0 {
					wrap.Claims[i].WitnessCount = defCount
				}
			}
			res, err := e.Swarms.ClaimTasksBatch(swarmID, callerConvID, wrap.Claims)
			if err != nil {
				return res, "", err
			}
			var parts []string
			for _, rec := range res.Claimed {
				parts = append(parts, fmt.Sprintf("`%s`(gen=%d,@%s,witness=@%s)", rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@")))
			}
			txt := fmt.Sprintf("Batch claimed **%d** task(s): %s", len(res.Claimed), strings.Join(parts, ", "))
			if len(res.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, txt, nil
		}
	}

	var req swarm.ClaimTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID

	if req.NextReady {
		res, err := e.Swarms.ClaimNextReady(req)
		if err != nil {
			return nil, "", err
		}
		if !res.Claimed || res.QueueEmpty || res.Task == nil {
			return res, "No ready unclaimed tasks available (queue_empty=true). Call `nex_wait` to park until new tasks unlock.", nil
		}
		rec := res.Task
		txt := fmt.Sprintf("Claimed next ready task `%s` (gen=%d, worker=@%s, witness=@%s, protocol=`%.12s`, remaining_ready=%d)\n- **Purpose:** %s",
			rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"), rec.ProtocolID, res.RemainingReady, rec.Purpose)
		if strings.TrimSpace(rec.AcceptanceCriteria) != "" {
			txt += fmt.Sprintf("\n- **Acceptance Criteria:** %s", rec.AcceptanceCriteria)
		}
		return res, txt, nil
	}

	rec, err := e.Swarms.ClaimTask(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Claimed Nexum TaskLease for `%s` (gen=%d, worker=@%s, witness=@%s, protocol=`%.12s`)",
		rec.Name, rec.Generation, rec.Assignee, strings.Join(rec.RequiredWitnesses, ",@"), rec.ProtocolID)
	return rec, txt, nil
}

func (e *Executor) dispatchWorkReport(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	var req swarm.ReportWorkRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	if strings.TrimSpace(req.TaskName) == "" && swarmID != "" && callerConvID != "" {
		active := e.Swarms.ActiveTasksForMember(swarmID, callerConvID)
		if len(active) == 1 {
			req.TaskName = active[0]
		} else if len(active) > 1 {
			return nil, "", fmt.Errorf("task_name is required (you hold %d active leases: %s)", len(active), strings.Join(active, ", "))
		}
	}
	rec, err := e.Swarms.ReportWork(req)
	if err != nil {
		return nil, "", err
	}

	dig, _, ok := e.Swarms.TaskArtifactDigest(swarmID, rec.Name, req.Slot)
	if !ok {
		for _, ref := range rec.Artifacts {
			dig = ref.Digest
			break
		}
	}
	txt := fmt.Sprintf("Committed WorkReport on `%s` (outcome=%s, digest=`%.16s`, head=`%.12s`). Witnesses (@%s) woken for independent review.",
		rec.Name, rec.ReportOutcome, dig, rec.ProtocolHead, strings.Join(rec.RequiredWitnesses, ",@"))

	out := map[string]any{
		"task": rec,
	}

	claimNext := boolArg(args, "claim_next_ready")
	park := boolArg(args, "park")
	claimedNextTask := false

	if claimNext {
		claimRes, cErr := e.Swarms.ClaimNextReady(swarm.ClaimTaskRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			TaskPrefix:   strArg(args, "task_prefix"),
		})
		if cErr != nil {
			out["next_claim_error"] = cErr.Error()
			txt += fmt.Sprintf("\nCompound claim_next_ready error: %v", cErr)
		} else {
			out["next_claim"] = claimRes
			if claimRes.Claimed && claimRes.Task != nil {
				claimedNextTask = true
				nt := claimRes.Task
				txt += fmt.Sprintf("\nClaimed next ready task `%s` (gen=%d, witness=@%s, remaining_ready=%d): %s",
					nt.Name, nt.Generation, strings.Join(nt.RequiredWitnesses, ",@"), claimRes.RemainingReady, nt.Purpose)
			} else {
				txt += "\nCompound claim_next_ready: queue_empty=true (no unclaimed ready tasks)."
			}
		}
	}

	ready, _ := e.Swarms.ReadyTasks(swarmID)
	out["ready_tasks"] = ready
	if len(ready) > 0 {
		shown := ready
		suffix := ""
		if len(shown) > 8 {
			shown = shown[:8]
			suffix = fmt.Sprintf(" (+%d more)", len(ready)-8)
		}
		txt += fmt.Sprintf("\nRemaining ready_tasks (%d): %s%s", len(ready), strings.Join(shown, ", "), suffix)
	}

	if park && !claimedNextTask {
		waitRes, wErr := e.Swarms.MarkWait(swarmID, callerConvID, strArg(args, "wake_mode"))
		if wErr != nil {
			out["wait_error"] = wErr.Error()
			txt += fmt.Sprintf("\nCompound park error: %v", wErr)
		} else {
			out["wait"] = formatWaitStructured(waitRes)
			out["parked"] = waitRes.Parked
			out["has_blocking"] = waitRes.PendingWork.HasBlocking()
			txt += "\n" + formatWaitText(waitRes)
		}
	}

	return out, txt, nil
}

func (e *Executor) dispatchWitnessReview(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	park := boolArg(args, "park")
	wakeMode := strArg(args, "wake_mode")

	if rawReviews, ok := args["reviews"]; ok && rawReviews != nil {
		var batchReq swarm.WitnessReviewBatchRequest
		if err := remarshal(args, &batchReq); err != nil {
			return nil, "", err
		}
		if len(batchReq.Reviews) > 0 {
			batchReq.SwarmID = swarmID
			batchReq.CallerConvID = callerConvID
			res, err := e.Swarms.WitnessReviewBatch(batchReq)
			if err != nil {
				return res, "", err
			}
			var parts []string
			for _, rec := range res.Reviewed {
				verdict := "APPROVED"
				if rec.Status == swarm.TaskStatusAccepted {
					verdict = "APPROVED->auto_accepted"
				} else if rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
					verdict = fmt.Sprintf("DISSENTED->auto_reclaimed(gen=%d)", rec.Generation)
				} else if len(rec.Reviews) > 0 && rec.Reviews[len(rec.Reviews)-1].Dissent {
					verdict = "DISSENTED"
				}
				parts = append(parts, fmt.Sprintf("`%s`=%s", rec.Name, verdict))
			}
			txt := fmt.Sprintf("Batch recorded **%d** signed WitnessReview(s): %s.", len(res.Reviewed), strings.Join(parts, ", "))
			if len(res.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			remPending := e.Swarms.PendingReviewsForMember(swarmID, callerConvID)
			if len(remPending) > 0 {
				txt += fmt.Sprintf("\nRemaining pending reviews assigned to you (%d): %s -> audit & batch-review immediately before parking.", len(remPending), strings.Join(remPending, ", "))
			}
			if !park {
				if len(remPending) > 0 {
					return map[string]any{"reviewed": res.Reviewed, "errors": res.Errors, "remaining_pending_reviews": remPending}, txt, nil
				}
				return res, txt, nil
			}
			out := map[string]any{
				"reviewed":                  res.Reviewed,
				"errors":                    res.Errors,
				"remaining_pending_reviews": remPending,
			}
			waitRes, wErr := e.Swarms.MarkWait(swarmID, callerConvID, wakeMode)
			if wErr != nil {
				out["wait_error"] = wErr.Error()
				txt += fmt.Sprintf("\nCompound park error: %v", wErr)
			} else {
				out["wait"] = formatWaitStructured(waitRes)
				out["parked"] = waitRes.Parked
				out["has_blocking"] = waitRes.PendingWork.HasBlocking()
				txt += "\n" + formatWaitText(waitRes)
			}
			return out, txt, nil
		}
	}

	var req swarm.WitnessReviewRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.WitnessReview(req)
	if err != nil {
		return nil, "", err
	}
	verdict := "APPROVED"
	if req.Dissent {
		policy := strings.TrimSpace(rec.DissentPolicy)
		if policy == "" || policy == "block" {
			verdict = "DISSENTED (blocking)"
		} else {
			verdict = fmt.Sprintf("DISSENTED (%s)", policy)
		}
	}
	txt := fmt.Sprintf("Recorded signed WitnessReview (%s) on `%s` (head=`%.12s`).", verdict, rec.Name, rec.ProtocolHead)
	if rec.Status == swarm.TaskStatusAccepted {
		txt += " Auto-settled -> **accepted** (handoff verified offline)."
	} else if rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
		txt += fmt.Sprintf(" Auto-reclaimed -> **gen=%d** for `@%s`.", rec.Generation, rec.Assignee)
	}
	remPending := e.Swarms.PendingReviewsForMember(swarmID, callerConvID)
	if len(remPending) > 0 {
		txt += fmt.Sprintf("\nRemaining pending reviews assigned to you (%d): %s -> audit & batch-review immediately before parking.", len(remPending), strings.Join(remPending, ", "))
	}
	if !park {
		return rec, txt, nil
	}
	out := map[string]any{"task": rec, "remaining_pending_reviews": remPending}
	waitRes, wErr := e.Swarms.MarkWait(swarmID, callerConvID, wakeMode)
	if wErr != nil {
		out["wait_error"] = wErr.Error()
		txt += fmt.Sprintf("\nCompound park error: %v", wErr)
	} else {
		out["wait"] = formatWaitStructured(waitRes)
		out["parked"] = waitRes.Parked
		out["has_blocking"] = waitRes.PendingWork.HasBlocking()
		txt += "\n" + formatWaitText(waitRes)
	}
	return out, txt, nil
}

func (e *Executor) dispatchTaskResolve(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	acceptAll := boolArg(args, "accept_all_reviewed")
	rawTasks, hasTasks := args["tasks"]
	if acceptAll || (hasTasks && rawTasks != nil) {
		var batchReq swarm.ResolveTasksBatchRequest
		if err := remarshal(args, &batchReq); err != nil {
			return nil, "", err
		}
		if batchReq.AcceptAllReviewed || len(batchReq.Tasks) > 0 {
			batchReq.SwarmID = swarmID
			batchReq.CallerConvID = callerConvID
			res, err := e.Swarms.ResolveTasksBatch(batchReq)
			if err != nil {
				return res, "", err
			}
			var parts []string
			for _, r := range res.Resolved {
				lbl := string(r.Outcome)
				if r.Status == swarm.TaskStatusActive && r.Generation > 1 {
					lbl = fmt.Sprintf("rejected->reclaimed(gen=%d,@%s)", r.Generation, r.Assignee)
				}
				parts = append(parts, fmt.Sprintf("`%s`=%s", r.Name, lbl))
			}
			txt := fmt.Sprintf("Batch resolved **%d** task(s)", len(res.Resolved))
			if len(parts) > 0 {
				txt += ": " + strings.Join(parts, ", ")
			}
			txt += "."
			if len(res.UnlockedTasks) > 0 {
				txt += fmt.Sprintf("\nUnlocked downstream tasks: %s", strings.Join(res.UnlockedTasks, ", "))
			}
			if len(res.Errors) > 0 {
				txt += fmt.Sprintf("\nErrors (%d): %s", len(res.Errors), strings.Join(res.Errors, "; "))
			}
			return res, txt, nil
		}
	}

	var req swarm.ResolveTaskRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.ResolveTask(req)
	if err != nil {
		return nil, "", err
	}
	if req.AutoReclaim && rec.Status == swarm.TaskStatusActive && rec.Generation > 1 {
		txt := fmt.Sprintf("Rejected task `%s` and auto-reclaimed **gen=%d** for **@%s** (protocol=`%.12s`, witness=@%s).",
			rec.Name, rec.Generation, rec.Assignee, rec.ProtocolID, strings.Join(rec.RequiredWitnesses, ",@"))
		return rec, txt, nil
	}
	txt := fmt.Sprintf("Finalized task `%s` -> **%s** (result_hash=`%.16s`, verified offline).", rec.Name, rec.Outcome, rec.ResultHash)
	return rec, txt, nil
}

func (e *Executor) dispatchAccordPropose(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	gateID := strArg(args, "gate_id")
	if boolArg(args, "close_proposals") {
		rec, err := e.Swarms.CloseAccordProposals(swarm.CloseProposalsRequest{
			SwarmID:      swarmID,
			CallerConvID: callerConvID,
			GateID:       gateID,
			Reason:       strArg(args, "reason"),
		})
		if err != nil {
			return nil, "", err
		}
		return rec, fmt.Sprintf("Closed proposal window on Accord `%s` (%d candidate options now open for voting).", rec.GateID, len(rec.Options)), nil
	}

	normalizeRoleReqField(args, "extra_mandatory_roles")
	var wrap struct {
		Guard               *nex.OptionGuard      `json:"guard,omitempty"`
		Binding             *nex.OptionBinding    `json:"binding,omitempty"`
		ExtraMandatoryRoles []nex.RoleRequirement `json:"extra_mandatory_roles,omitempty"`
	}
	if err := remarshal(args, &wrap); err != nil {
		return nil, "", err
	}
	opt := swarm.AccordOptionSpec{
		ID:                      strArg(args, "id"),
		Title:                   strArg(args, "title"),
		Disposition:             strArg(args, "disposition"),
		RequireEvidenceTasks:    strSliceArg(args, "require_evidence_tasks"),
		RequireAccepted:         boolArg(args, "require_accepted"),
		RequireNoWitnessDissent: boolArg(args, "require_no_witness_dissent"),
	}
	rec, err := e.Swarms.ProposeAccordOption(swarm.ProposeOptionRequest{
		SwarmID:             swarmID,
		CallerConvID:        callerConvID,
		GateID:              gateID,
		Option:              opt,
		Guard:               wrap.Guard,
		Binding:             wrap.Binding,
		ExtraMandatoryRoles: wrap.ExtraMandatoryRoles,
	})
	if err != nil {
		return nil, "", err
	}
	return rec, fmt.Sprintf("Proposed option `%s` on Accord `%s` (head=`%.12s`).", opt.ID, rec.GateID, rec.Head), nil
}

func (e *Executor) dispatchAccordVote(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	inferredNote := ""
	if strArg(args, "gate_id") == "" && swarmID != "" {
		if snap, ok := e.Swarms.GetSwarm(swarmID); ok {
			var openGates []string
			for _, gid := range snap.AccordOrder {
				if ac := snap.Accords[gid]; ac != nil && ac.Phase == nex.AccordPhaseOpen {
					openGates = append(openGates, ac.GateID)
				}
			}
			switch len(openGates) {
			case 1:
				args["gate_id"] = openGates[0]
				inferredNote = fmt.Sprintf(" (inferred sole open Accord `%s`)", openGates[0])
			case 0:
				return nil, "", errors.New("gate_id is required (no open Accords found in swarm)")
			default:
				return nil, "", fmt.Errorf("gate_id is required when multiple Accords are open: %s", strings.Join(openGates, ", "))
			}
		}
	}

	var req swarm.CastBallotRequest
	if err := remarshal(args, &req); err != nil {
		return nil, "", err
	}
	req.SwarmID = swarmID
	req.CallerConvID = callerConvID
	rec, err := e.Swarms.CastAccordBallot(req)
	if err != nil {
		return nil, "", err
	}
	txt := fmt.Sprintf("Ballot committed on Accord `%s`%s (privacy=%s, phase=%s", rec.GateID, inferredNote, rec.Privacy, rec.Phase)
	if rec.Phase != nex.AccordPhaseOpen && rec.Outcome != nil && rec.Outcome.WinningOptionID != "" {
		txt += fmt.Sprintf(", winner=`%s`", rec.Outcome.WinningOptionID)
	}
	txt += ")."

	if !boolArg(args, "park") {
		return rec, txt, nil
	}
	out := map[string]any{"accord": rec}
	waitRes, wErr := e.Swarms.MarkWait(swarmID, callerConvID, strArg(args, "wake_mode"))
	if wErr != nil {
		out["wait_error"] = wErr.Error()
		txt += fmt.Sprintf("\nCompound park error: %v", wErr)
	} else {
		out["wait"] = formatWaitStructured(waitRes)
		out["parked"] = waitRes.Parked
		out["has_blocking"] = waitRes.PendingWork.HasBlocking()
		txt += "\n" + formatWaitText(waitRes)
	}
	return out, txt, nil
}

func (e *Executor) dispatchBoardRead(swarmID, callerConvID string, args map[string]any) (any, string, error) {
	_, hasSince := args["since_seq"]
	rawSince := intFromAny(args["since_seq"])
	if rawSince < 0 {
		rawSince = 0
	}
	opts := swarm.ReadBoardOptions{
		SwarmID:          swarmID,
		CallerConvID:     callerConvID,
		SinceSeq:         uint64(rawSince),
		SinceSeqExplicit: hasSince,
		Author:           strArg(args, "author"),
		TaskName:         strArg(args, "task_name"),
		AccordGateID:     strArg(args, "accord_gate_id"),
		Kinds:            strSliceArg(args, "kinds"),
		Actions:          strSliceArg(args, "actions"),
		Mention:          strArg(args, "mention"),
		Format:           strArg(args, "format"),
		IncludePreview:   intFromAny(args["include_preview"]),
		Limit:            intFromAny(args["limit"]),
	}
	if _, hasUnread := args["unread_only"]; hasUnread {
		u := boolArg(args, "unread_only")
		opts.UnreadOnly = &u
	}
	if _, hasTail := args["tail"]; hasTail {
		tl := boolArg(args, "tail")
		opts.Tail = &tl
	}

	res, err := e.Swarms.ReadBoardWithOptions(opts)
	if err != nil {
		return nil, "", err
	}

	var b strings.Builder
	fmt.Fprintf(&b, "Board feed (mode=%s, format=%s, unread_only=%t, applied_since_seq=%d, head=#%d, returned=%d, total_matching=%d, truncated=%t, has_more=%t, omitted_count=%d, omitted_before_seq=%d, next_since_seq=%d, cursor_advanced=%t",
		res.Mode, res.Format, res.UnreadOnly, res.AppliedSinceSeq, res.HeadSeq, len(res.Entries), res.TotalMatching, res.Truncated, res.HasMore, res.OmittedCount, res.OmittedBeforeSeq, res.NextSinceSeq, res.CursorAdvanced)
	if res.TailRequested && res.Mode == "forward" {
		b.WriteString("; note: tail=true ignored because since_seq>0, using mode=forward")
	}
	b.WriteString("):\n")

	if res.Format == "digest" && res.Digest != nil {
		if len(res.Digest.KindCounts) > 0 {
			kinds := make([]string, 0, len(res.Digest.KindCounts))
			for k := range res.Digest.KindCounts {
				kinds = append(kinds, k)
			}
			sort.Strings(kinds)
			var kParts []string
			for _, k := range kinds {
				kParts = append(kParts, fmt.Sprintf("%s=%d", k, res.Digest.KindCounts[k]))
			}
			fmt.Fprintf(&b, "- **Kind counts:** %s\n", strings.Join(kParts, ", "))
		}
		if len(res.Digest.ActionCounts) > 0 {
			acts := make([]string, 0, len(res.Digest.ActionCounts))
			for a := range res.Digest.ActionCounts {
				acts = append(acts, a)
			}
			sort.Strings(acts)
			var aParts []string
			for _, a := range acts {
				aParts = append(aParts, fmt.Sprintf("%s=%d", a, res.Digest.ActionCounts[a]))
			}
			fmt.Fprintf(&b, "- **Action counts:** %s\n", strings.Join(aParts, ", "))
		}
		if len(res.Digest.PendingActions) > 0 {
			fmt.Fprintf(&b, "- **Pending actions:** %s\n", strings.Join(res.Digest.PendingActions, ", "))
		}
		if len(res.Digest.MentionsForMe) > 0 {
			b.WriteString("- **Mentions for you:**\n")
			for _, en := range res.Digest.MentionsForMe {
				fmt.Fprintf(&b, "  - **#%d** [@%s]: %s\n", en.Seq, en.Author, en.Text)
			}
		}
	} else {
		for _, en := range res.Entries {
			tag := en.Kind
			if en.Action != "" {
				tag += "/" + en.Action
			}
			fmt.Fprintf(&b, "- **#%d** [%s] **@%s**", en.Seq, tag, en.Author)
			if en.TaskName != "" {
				fmt.Fprintf(&b, " (task=%s)", en.TaskName)
			}
			if en.AccordGateID != "" {
				fmt.Fprintf(&b, " (accord=%s)", en.AccordGateID)
			}
			fmt.Fprintf(&b, ": %s", en.Text)
			if en.Digest != "" {
				fmt.Fprintf(&b, " [sha256:%.12s]", en.Digest)
			}
			b.WriteString("\n")
			if en.Meta != nil && en.Meta["artifact_preview"] != "" {
				fmt.Fprintf(&b, "  > preview: %s\n", en.Meta["artifact_preview"])
			}
		}
	}

	structured := map[string]any{
		"head_seq":           res.HeadSeq,
		"mode":               res.Mode,
		"format":             res.Format,
		"unread_only":        res.UnreadOnly,
		"applied_since_seq":  res.AppliedSinceSeq,
		"tail_requested":     res.TailRequested,
		"total_matching":     res.TotalMatching,
		"truncated":          res.Truncated,
		"has_more":           res.HasMore,
		"omitted_count":      res.OmittedCount,
		"omitted_before_seq": res.OmittedBeforeSeq,
		"next_since_seq":     res.NextSinceSeq,
		"cursor_advanced":    res.CursorAdvanced,
	}
	switch res.Format {
	case "digest":
		structured["digest"] = res.Digest
	case "compact":
		// Keep StructuredContent lean by omitting duplicated Text/Meta blobs already rendered in Content[0].Text.
		compact := make([]CompactBoardEntry, len(res.Entries))
		for i, en := range res.Entries {
			compact[i] = CompactBoardEntry{
				Seq:          en.Seq,
				Kind:         en.Kind,
				Action:       en.Action,
				Author:       en.Author,
				Mentions:     en.Mentions,
				TaskName:     en.TaskName,
				AccordGateID: en.AccordGateID,
				Digest:       en.Digest,
				ReceiptHash:  en.ReceiptHash,
				Head:         en.Head,
				Timestamp:    en.Timestamp,
			}
		}
		structured["entries"] = compact
	default:
		structured["entries"] = res.Entries
	}
	if res.TailRequested && res.Mode == "forward" {
		structured["mode_note"] = "tail=true applies only when since_seq=0; using forward mode"
	}
	return structured, b.String(), nil
}

func (e *Executor) dispatchArtifactRead(swarmID string, args map[string]any) (any, string, error) {
	slot := strArg(args, "slot")
	maxBytes := intFromAny(args["max_bytes"])
	if maxBytes < 0 {
		maxBytes = 0
	}
	offset := intFromAny(args["offset"])
	if offset < 0 {
		offset = 0
	}

	taskNames := strSliceArg(args, "task_names")
	digests := strSliceArg(args, "digests")
	singleTask := strArg(args, "task_name")
	singleDigest := strArg(args, "digest")

	if len(taskNames) > 0 || len(digests) > 0 {
		if singleTask != "" {
			taskNames = append([]string{singleTask}, taskNames...)
		}
		if singleDigest != "" {
			digests = append([]string{singleDigest}, digests...)
		}
		items := make([]ArtifactReadItem, 0, len(taskNames)+len(digests))
		var errs []string
		var b strings.Builder
		fmt.Fprintf(&b, "Batch verified artifacts (%d requested):\n", len(taskNames)+len(digests))

		for _, tn := range taskNames {
			dig, resolvedSlot, ok := e.Swarms.TaskArtifactDigest(swarmID, tn, slot)
			if !ok {
				msg := fmt.Sprintf("task %q: no reported artifact found", tn)
				if slot != "" {
					msg = fmt.Sprintf("task %q slot %q: no reported artifact found", tn, slot)
				}
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{TaskName: tn, Slot: slot, Error: msg})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %s\n", tn, msg)
				continue
			}
			fullDig, raw, err := e.Swarms.GetArtifactResolved(swarmID, dig)
			if err != nil {
				msg := fmt.Sprintf("task %q: %v", tn, err)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{TaskName: tn, Slot: resolvedSlot, Digest: dig, Error: err.Error()})
				fmt.Fprintf(&b, "\n### Task `%s` — Error: %v\n", tn, err)
				continue
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			item := ArtifactReadItem{
				TaskName:  tn,
				Slot:      resolvedSlot,
				Digest:    fullDig,
				TotalSize: len(raw),
				Size:      len(sliced),
				Offset:    offset,
				Truncated: trunc,
				Content:   string(sliced),
			}
			items = append(items, item)
			fmt.Fprintf(&b, "\n### Task `%s` (slot=`%s`, `sha256:%s`, %d/%d bytes, offset=%d, truncated=%t)\n\n%s\n",
				tn, resolvedSlot, fullDig, len(sliced), len(raw), offset, trunc, string(sliced))
		}
		for _, d := range digests {
			fullDig, raw, err := e.Swarms.GetArtifactResolved(swarmID, d)
			if err != nil {
				msg := fmt.Sprintf("digest %q: %v", d, err)
				errs = append(errs, msg)
				items = append(items, ArtifactReadItem{Digest: d, Error: err.Error()})
				fmt.Fprintf(&b, "\n### Digest `%s` — Error: %v\n", d, err)
				continue
			}
			sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
			item := ArtifactReadItem{
				Digest:    fullDig,
				TotalSize: len(raw),
				Size:      len(sliced),
				Offset:    offset,
				Truncated: trunc,
				Content:   string(sliced),
			}
			items = append(items, item)
			fmt.Fprintf(&b, "\n### Artifact `sha256:%s` (%d/%d bytes, offset=%d, truncated=%t)\n\n%s\n",
				fullDig, len(sliced), len(raw), offset, trunc, string(sliced))
		}
		out := map[string]any{
			"count":     len(items),
			"artifacts": items,
		}
		if len(errs) > 0 {
			out["errors"] = errs
		}
		return out, b.String(), nil
	}

	digest := singleDigest
	resolvedSlot := slot
	if digest == "" && singleTask != "" {
		dig, sl, ok := e.Swarms.TaskArtifactDigest(swarmID, singleTask, slot)
		if !ok {
			if slot != "" {
				return nil, "", fmt.Errorf("no reported artifact found for task %q slot %q", singleTask, slot)
			}
			return nil, "", fmt.Errorf("no reported artifact found for task %q", singleTask)
		}
		digest = dig
		resolvedSlot = sl
	}
	if digest == "" {
		return nil, "", errors.New("provide digest, task_name, digests[], or task_names[] with a reported artifact")
	}
	fullDigest, raw, err := e.Swarms.GetArtifactResolved(swarmID, digest)
	if err != nil {
		return nil, "", err
	}
	sliced, trunc := sliceArtifactBytes(raw, offset, maxBytes)
	out := map[string]any{
		"digest":     fullDigest,
		"total_size": len(raw),
		"size":       len(sliced),
		"offset":     offset,
		"truncated":  trunc,
		"content":    string(sliced),
	}
	if singleTask != "" {
		out["task_name"] = singleTask
	}
	if resolvedSlot != "" {
		out["slot"] = resolvedSlot
	}
	header := fmt.Sprintf("Verified artifact `sha256:%s`", fullDigest)
	if singleTask != "" {
		header += fmt.Sprintf(" (task=`%s`, slot=`%s`)", singleTask, resolvedSlot)
	}
	if offset > 0 || trunc {
		header += fmt.Sprintf(" (%d/%d bytes, offset=%d, truncated=%t)", len(sliced), len(raw), offset, trunc)
	} else {
		header += fmt.Sprintf(" (%d bytes)", len(raw))
	}
	return out, fmt.Sprintf("%s:\n\n%s", header, string(sliced)), nil
}

func sliceArtifactBytes(raw []byte, offset, maxBytes int) ([]byte, bool) {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(raw) {
		return []byte{}, false
	}
	sub := raw[offset:]
	if maxBytes > 0 && len(sub) > maxBytes {
		return sub[:maxBytes], true
	}
	return sub, false
}

func formatWaitStructured(res *swarm.WaitResult) map[string]any {
	hasBlocking := res.PendingWork.HasBlocking()
	out := map[string]any{
		"member":       res.MemberRecord,
		"parked":       res.Parked,
		"has_blocking": hasBlocking,
	}
	if res.Reason != "" {
		out["reason"] = res.Reason
	}
	if res.PendingWork != nil {
		out["pending_work"] = res.PendingWork
	}
	return out
}

func formatWaitText(res *swarm.WaitResult) string {
	if res == nil || res.MemberRecord == nil {
		return "Wait status unavailable."
	}
	hasBlocking := res.PendingWork.HasBlocking()
	if !res.Parked {
		var b strings.Builder
		fmt.Fprintf(&b, "Refused to park @%s (parked=false, has_blocking=%t): %s\nHandle the blocking pending work below before calling `nex_wait` again:",
			res.Name, hasBlocking, nonEmpty(res.Reason, "blocking pending work exists"))
		if pw := res.PendingWork; pw != nil {
			for _, pr := range pw.PendingReviews {
				fmt.Fprintf(&b, "\n- **Pending witness review:** `%s` (assignee=@%s, digest=`%.12s`): %s",
					pr.TaskName, pr.Assignee, pr.Digest, nonEmpty(pr.Summary, pr.AcceptanceCriteria))
			}
			for _, tn := range pw.PendingResolves {
				fmt.Fprintf(&b, "\n- **Ready to resolve:** `%s`", tn)
			}
			for _, oa := range pw.OpenAccords {
				fmt.Fprintf(&b, "\n- **Open Accord ballot:** `%s` (%s, options=[%s]): %s",
					oa.GateID, oa.Privacy, strings.Join(oa.Options, ", "), oa.Purpose)
			}
			for _, um := range pw.UnreadMentions {
				fmt.Fprintf(&b, "\n- **Unread mention #%d** from @%s: %s", um.Seq, um.Author, um.Text)
			}
		}
		return b.String()
	}
	if res.PendingWork != nil && len(res.PendingWork.ActiveTasks) > 0 {
		return fmt.Sprintf("Parked @%s in zero-token waiting state with advisory active lease(s) (parked=true, has_blocking=false, wake_mode=%s, cursor=#%d): %s. End your turn now.",
			res.Name, res.WakeMode, res.LastReadSeq, res.Reason)
	}
	return fmt.Sprintf("Parked @%s in zero-token waiting state (parked=true, has_blocking=false, wake_mode=%s, cursor=#%d). End your turn now.",
		res.Name, res.WakeMode, res.LastReadSeq)
}

func formatSwarmStatus(snap *swarm.SwarmSnapshot, ready []string, disc *swarm.SwarmGoalDiscovery) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Nexum Swarm: %s (`%s`)\n", snap.Title, snap.SwarmID)
	fmt.Fprintf(&b, "- **Status:** %s | **GoalID:** `%.16s` | **PlanHead:** `%.16s` | **Board Head:** #%d\n",
		snap.Status, snap.NexumGoalID, snap.NexumPlanHead, snap.BoardSeq)
	b.WriteString("\n### Members\n")
	memberNames := make([]string, 0, len(snap.Members))
	for name := range snap.Members {
		memberNames = append(memberNames, name)
	}
	sort.Strings(memberNames)
	for _, name := range memberNames {
		mem := snap.Members[name]
		fmt.Fprintf(&b, "- **@%s** (%s, %s, ws=%s) — **%s**", mem.Name, mem.Role, nonEmpty(mem.ModelLabel, "default"), mem.WorkspaceMode, mem.State)
		if mem.Worktree != nil {
			fmt.Fprintf(&b, " branch=`%s`", mem.Worktree.Branch)
		}
		b.WriteString("\n")
	}
	if len(snap.TaskOrder) > 0 {
		b.WriteString("\n### Tasks\n")
		for _, tn := range snap.TaskOrder {
			t := snap.Tasks[tn]
			fmt.Fprintf(&b, "- `%s`: **%s** (gen=%d, assignee=@%s, witnesses=@%s)\n",
				t.Name, t.Status, t.Generation, nonEmpty(t.Assignee, "-"), strings.Join(t.RequiredWitnesses, ",@"))
		}
	}
	if len(ready) > 0 {
		fmt.Fprintf(&b, "\n**Ready (CoordinationStore.ReadyTasks):** %s\n", strings.Join(ready, ", "))
	}
	if disc != nil && (len(disc.Reclaimable) > 0 || len(disc.DependenciesMismatch) > 0 || len(disc.GatesMismatch) > 0) {
		b.WriteString("\n### Goal Discovery Alerts (DiscoverGoal)\n")
		if len(disc.Reclaimable) > 0 {
			fmt.Fprintf(&b, "- **Reclaimable tasks:** %s\n", strings.Join(disc.Reclaimable, ", "))
		}
		if len(disc.DependenciesMismatch) > 0 {
			fmt.Fprintf(&b, "- **Dependency outcome mismatches:** %s\n", strings.Join(disc.DependenciesMismatch, ", "))
		}
		if len(disc.GatesMismatch) > 0 {
			fmt.Fprintf(&b, "- **AccordGate outcome mismatches:** %s\n", strings.Join(disc.GatesMismatch, ", "))
		}
	}
	if len(snap.AccordOrder) > 0 {
		b.WriteString("\n### Accords\n")
		for _, gid := range snap.AccordOrder {
			ac := snap.Accords[gid]
			winner := "-"
			if ac.Outcome != nil && ac.Outcome.WinningOptionID != "" {
				winner = ac.Outcome.WinningOptionID
			}
			votersCast := make(map[string]struct{}, len(ac.Ballots))
			for _, bl := range ac.Ballots {
				votersCast[bl.Voter] = struct{}{}
			}
			fmt.Fprintf(&b, "- `%s` (%s): **%s** (voters=%d/%d, winner=%s)\n",
				ac.GateID, ac.Privacy, ac.Phase, len(votersCast), len(ac.Voters), winner)
		}
	}
	return b.String()
}

// camelOrPascalToSnake converts PascalCase or camelCase JSON keys emitted by
// lightweight models (e.g. "TaskName", "SwarmID", "StartParked") into canonical
// snake_case ("task_name", "swarm_id", "start_parked").
func camelOrPascalToSnake(k string) string {
	if k == "" || strings.HasPrefix(k, "_") {
		return k
	}
	// Fast path: already lowercase/snake_case.
	hasUpper := false
	for i := 0; i < len(k); i++ {
		if k[i] >= 'A' && k[i] <= 'Z' {
			hasUpper = true
			break
		}
	}
	if !hasUpper {
		return k
	}
	var b strings.Builder
	b.Grow(len(k) + 4)
	for i := 0; i < len(k); i++ {
		c := k[i]
		if c >= 'A' && c <= 'Z' {
			if i > 0 && k[i-1] != '_' {
				prevLower := k[i-1] >= 'a' && k[i-1] <= 'z'
				prevDigit := k[i-1] >= '0' && k[i-1] <= '9'
				nextLower := i+1 < len(k) && k[i+1] >= 'a' && k[i+1] <= 'z'
				if prevLower || prevDigit || (k[i-1] >= 'A' && k[i-1] <= 'Z' && nextLower) {
					b.WriteByte('_')
				}
			}
			b.WriteByte(c + ('a' - 'A'))
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

func normalizeMapKeysCase(m map[string]any, note func(string)) {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		sk := camelOrPascalToSnake(k)
		if sk == k {
			continue
		}
		if _, exists := m[sk]; !exists {
			m[sk] = m[k]
			note(k + "->" + sk)
		}
		delete(m, k)
	}
}

// normalizeToolArgs rewrites common lightweight-model argument aliases and
// PascalCase/camelCase keys to canonical snake_case parameter names without
// mutating the caller's nested maps.
func normalizeToolArgs(name string, args map[string]any) ([]string, error) {
	var notes []string
	var normErr error
	note := func(s string) {
		for _, ex := range notes {
			if ex == s {
				return
			}
		}
		notes = append(notes, s)
	}
	normalizeMapKeysCase(args, note)
	for _, arrayKey := range []string{"tasks", "members", "pools", "reviews", "claims", "depends_on", "gate_dependencies", "options"} {
		rewriteNestedMaps(args, arrayKey, func(item map[string]any) {
			normalizeMapKeysCase(item, note)
		})
	}
	aliasStr := func(m map[string]any, canonical string, aliases ...string) {
		if strArg(m, canonical) != "" {
			return
		}
		for _, a := range aliases {
			if v := strArg(m, a); v != "" {
				m[canonical] = v
				delete(m, a)
				note(a + "->" + canonical)
				return
			}
		}
	}
	aliasAny := func(m map[string]any, canonical string, aliases ...string) {
		if existing, ok := m[canonical]; ok && existing != nil {
			return
		}
		for _, a := range aliases {
			if v, ok := m[a]; ok && v != nil {
				m[canonical] = v
				delete(m, a)
				note(a + "->" + canonical)
				return
			}
		}
	}
	normalizeVerdict := func(m map[string]any) {
		if _, hasDissent := m["dissent"]; hasDissent {
			return
		}
		v := strings.ToLower(strings.TrimSpace(strArg(m, "verdict")))
		if v == "" {
			return
		}
		switch v {
		case "dissent", "dissented", "reject", "rejected", "block", "blocking", "fail", "failed", "needs_changes", "needs_revision", "changes_requested", "request_changes", "veto", "deny":
			m["dissent"] = true
			delete(m, "verdict")
			note("verdict:" + v + "->dissent=true")
		case "approve", "approved", "accept", "accepted", "pass", "passed":
			m["dissent"] = false
			delete(m, "verdict")
			note("verdict:" + v + "->dissent=false")
		default:
			if normErr == nil {
				normErr = fmt.Errorf("unrecognized witness review verdict %q: pass boolean dissent=true|false", v)
			}
		}
	}

	switch name {
	case "nex_accord_vote":
		aliasStr(args, "gate_id", "accord_id", "accord_name", "accord_gate_id")
		aliasStr(args, "option_id", "choice", "option")
		aliasStr(args, "veto_option_id", "veto_option")
	case "nex_accord_propose", "nex_accord_resolve", "nex_accord_attest":
		aliasStr(args, "gate_id", "accord_id", "accord_name", "accord_gate_id")
	case "nex_board_post":
		aliasStr(args, "text", "message", "content")
	case "nex_worker_spawn":
		aliasAny(args, "n", "count")
		rewriteNestedMaps(args, "pools", func(item map[string]any) {
			aliasAny(item, "n", "count")
		})
	case "nex_worker_manage":
		if strings.EqualFold(strArg(args, "action"), "model") {
			args["action"] = "switch_model"
			note("action:model->switch_model")
		}
	case "nex_task_create":
		aliasAny(args, "witnesses", "required_witnesses")
		rewriteNestedMaps(args, "tasks", func(item map[string]any) {
			aliasAny(item, "witnesses", "required_witnesses")
		})
	case "nex_work_report":
		aliasStr(args, "content", "output", "artifact")
		aliasStr(args, "task_name", "task")
	case "nex_task_resolve":
		aliasStr(args, "reason", "rationale")
		rewriteNestedMaps(args, "tasks", func(item map[string]any) {
			aliasStr(item, "reason", "rationale")
		})
	case "nex_witness_review":
		aliasStr(args, "assessment", "rationale")
		normalizeVerdict(args)
		rewriteNestedMaps(args, "reviews", func(item map[string]any) {
			aliasStr(item, "assessment", "rationale")
			normalizeVerdict(item)
		})
	}
	return notes, normErr
}

func rewriteNestedMaps(args map[string]any, key string, fn func(map[string]any)) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return
	}
	switch list := raw.(type) {
	case []any:
		out := make([]any, len(list))
		for i, el := range list {
			if m, ok := el.(map[string]any); ok {
				cp := make(map[string]any, len(m))
				for k, v := range m {
					cp[k] = v
				}
				fn(cp)
				out[i] = cp
			} else {
				out[i] = el
			}
		}
		args[key] = out
	case []map[string]any:
		out := make([]map[string]any, len(list))
		for i, m := range list {
			cp := make(map[string]any, len(m))
			for k, v := range m {
				cp[k] = v
			}
			fn(cp)
			out[i] = cp
		}
		args[key] = out
	}
}

func normalizeAccordOpenRoles(args map[string]any) {
	normalizeRoleReqField(args, "mandatory_roles")
	rawMap, ok := args["option_extra_mandatory_roles"]
	if !ok || rawMap == nil {
		return
	}
	m, ok := rawMap.(map[string]any)
	if !ok {
		return
	}
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = normalizeRoleReqSlice(v)
	}
	args["option_extra_mandatory_roles"] = cp
}

func normalizeRoleReqField(args map[string]any, key string) {
	raw, ok := args[key]
	if !ok || raw == nil {
		return
	}
	args[key] = normalizeRoleReqSlice(raw)
}

func normalizeRoleReqSlice(raw any) any {
	switch list := raw.(type) {
	case []string:
		out := make([]map[string]any, 0, len(list))
		for _, s := range list {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, map[string]any{"role": trimmed, "min_approvals": 1})
			}
		}
		return out
	case []any:
		out := make([]any, 0, len(list))
		for _, el := range list {
			if s, ok := el.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, map[string]any{"role": trimmed, "min_approvals": 1})
				}
			} else {
				out = append(out, el)
			}
		}
		return out
	default:
		return raw
	}
}

func remarshal(src map[string]any, dst any) error {
	b, err := json.Marshal(src)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func strArg(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return strings.TrimSpace(s)
}

func boolArg(m map[string]any, key string) bool {
	b, _ := m[key].(bool)
	return b
}

func intArg(m map[string]any, key string) int {
	switch v := m[key].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	default:
		return 0
	}
}

func strSliceArg(m map[string]any, key string) []string {
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil
	}
	switch xs := raw.(type) {
	case []string:
		var out []string
		for _, s := range xs {
			if trimmed := strings.TrimSpace(s); trimmed != "" {
				out = append(out, trimmed)
			}
		}
		return out
	case []any:
		var out []string
		for _, x := range xs {
			if s, ok := x.(string); ok {
				if trimmed := strings.TrimSpace(s); trimmed != "" {
					out = append(out, trimmed)
				}
			}
		}
		return out
	default:
		return nil
	}
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func errResult(err error) CallResult {
	return CallResult{
		IsError: true,
		Content: []ContentBlock{{Type: "text", Text: "Error: " + err.Error()}},
	}
}

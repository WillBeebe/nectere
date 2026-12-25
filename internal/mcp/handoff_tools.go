package mcp

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

const (
	defaultMCPMeshTurn1Fanout = 16
	maxMCPMeshTurn1Fanout     = 64
	maxMCPInboxRequestIDLen   = 160
)

func normalizeMCPInboxStatusFilter(raw string) (status string, includeResolved bool, ok bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return "", false, true
	case swarm.UnifiedQuestionStatusUnresolved:
		return swarm.UnifiedQuestionStatusUnresolved, false, true
	case swarm.UnifiedQuestionStatusAnswered:
		return swarm.UnifiedQuestionStatusAnswered, true, true
	case swarm.UnifiedQuestionStatusDismissed:
		return swarm.UnifiedQuestionStatusDismissed, true, true
	case swarm.UnifiedQuestionStatusSuperseded:
		return swarm.UnifiedQuestionStatusSuperseded, true, true
	case "all":
		return "", true, true
	default:
		return "", false, false
	}
}

func isAuthorizedMCPInboxCaller(m *swarm.Manager, swarmID, rootSwarmID, callerConvID string, allowRelayOperator bool) bool {
	callerConvID = strings.TrimSpace(callerConvID)
	if m == nil || callerConvID == "" {
		return false
	}
	checkSnap := func(sid string) (found, explicit, allowed bool) {
		sid = strings.TrimSpace(sid)
		if sid == "" {
			return false, false, false
		}
		snap, ok := m.GetSwarm(sid)
		if !ok || snap == nil {
			return false, false, false
		}
		if strings.TrimSpace(snap.CoordinatorConvID) == callerConvID {
			return true, true, true
		}
		for _, mem := range snap.Members {
			if mem != nil && strings.TrimSpace(mem.ConversationID) == callerConvID {
				return true, true, lifecycle.CanPerformDagSurgery(mem)
			}
		}
		return true, false, false
	}
	if found, explicit, allowed := checkSnap(swarmID); found {
		if explicit {
			return allowed
		}
		return allowRelayOperator
	}
	if rootSwarmID != "" && rootSwarmID != swarmID {
		if found, explicit, allowed := checkSnap(rootSwarmID); found {
			if explicit {
				return allowed
			}
			return allowRelayOperator
		}
	}
	if rec, err := m.SwarmHandoff(strings.TrimSpace(swarmID)); err == nil && rec != nil {
		if found, explicit, allowed := checkSnap(rec.RootSwarmID); found {
			if explicit {
				return allowed
			}
			return allowRelayOperator
		}
		if found, explicit, allowed := checkSnap(rec.ParentSwarmID); found {
			if explicit {
				return allowed
			}
			return allowRelayOperator
		}
	}
	return allowRelayOperator
}

func (e *Executor) enforceExecSwarmFilter(ctx context.Context, swarmID string) (string, string, bool, error) {
	sid := strings.TrimSpace(swarmID)
	bound, isExec := execBoundSwarmFromContext(ctx)
	if !isExec {
		return sid, "", false, nil
	}
	if sid != "" && sid != bound {
		return "", bound, true, fmt.Errorf("exec token scope mismatch: token is bound to swarm %q, cannot target %q", bound, sid)
	}
	return bound, bound, true, nil
}

func validateMCPWaitForSwarmIDs(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, errors.New("wait_for_swarm_ids must contain at least one swarm id")
	}
	out := make([]string, 0, len(raw))
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			return nil, errors.New("wait_for_swarm_ids cannot contain empty entries")
		}
		if strings.IndexFunc(trimmed, func(r rune) bool { return unicode.IsSpace(r) || r < 0x20 || r == 0x7f }) >= 0 {
			return nil, fmt.Errorf("wait_for_swarm_ids entry %q contains invalid whitespace or control characters", trimmed)
		}
		out = append(out, trimmed)
	}
	return out, nil
}

func (e *Executor) dispatchInbox(ctx context.Context, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	if action == "" {
		return nil, "", errors.New("action is required for nex_inbox (list, get, answer)")
	}
	if invitations, err := postaInboxView(args); err != nil {
		return nil, "", err
	} else if invitations {
		return e.dispatchPostaInbox(ctx, callerConvID, action)
	}
	swarmID, boundSwarm, isExec, err := e.enforceExecSwarmFilter(ctx, strArg(args, "swarm_id"))
	if err != nil {
		return nil, "", err
	}
	switch action {
	case "list":
		statusFilter, statusIncludesResolved, ok := normalizeMCPInboxStatusFilter(strArg(args, "status"))
		if !ok {
			return nil, "", fmt.Errorf("invalid status %q (expected unresolved, answered, dismissed, superseded, or all)", strings.TrimSpace(strArg(args, "status")))
		}
		includeAnswered := boolArg(args, "include_answered") || boolArg(args, "include_resolved") || statusIncludesResolved
		items, err := e.Swarms.ListUnifiedQuestionInbox(swarm.UnifiedQuestionInboxFilter{
			SwarmID:         swarmID,
			IncludeResolved: includeAnswered,
		})
		if err != nil {
			return nil, "", err
		}
		filtered := make([]swarm.UnifiedQuestion, 0, len(items))
		for _, item := range items {
			if isExec && item.SwarmID != boundSwarm {
				continue
			}
			if statusFilter != "" && item.Status != statusFilter {
				continue
			}
			filtered = append(filtered, item)
		}
		var sb strings.Builder
		fmt.Fprintf(&sb, "Unified inbox: %d question(s)", len(filtered))
		if swarmID != "" {
			fmt.Fprintf(&sb, " (swarm=%s)", swarmID)
		}
		for _, q := range filtered {
			fmt.Fprintf(&sb, "\n- [%s] %s (%s) rev=%s — %s", q.Status, q.QuestionID, q.SwarmID, q.Revision, q.Summary)
		}
		return map[string]any{"questions": filtered, "count": len(filtered)}, sb.String(), nil

	case "get":
		qid := strings.TrimSpace(strArg(args, "question_id"))
		if qid == "" {
			return nil, "", errors.New("question_id is required for nex_inbox get")
		}
		item, err := e.Swarms.GetUnifiedQuestion(swarmID, qid)
		if err != nil {
			return nil, "", err
		}
		if isExec && item.SwarmID != boundSwarm {
			return nil, "", fmt.Errorf("exec token scope mismatch: question belongs to swarm %q, token bound to %q", item.SwarmID, boundSwarm)
		}
		text := fmt.Sprintf("Question %s (%s) [%s] rev=%s: %s", item.QuestionID, item.SwarmID, item.Status, item.Revision, item.Summary)
		return map[string]any{"question": item}, text, nil

	case "answer":
		caller := strings.TrimSpace(callerConvID)
		if caller == "" {
			return nil, "", errors.New("verified caller conversation identity is required for nex_inbox answer")
		}
		qid := strings.TrimSpace(strArg(args, "question_id"))
		if qid == "" {
			return nil, "", errors.New("question_id is required for nex_inbox answer")
		}
		rev := strings.TrimSpace(strArg(args, "revision"))
		if expRev := strings.TrimSpace(strArg(args, "expected_revision")); expRev != "" {
			if rev != "" && rev != expRev {
				return nil, "", errors.New("conflicting revision and expected_revision")
			}
			rev = expRev
		}
		if rev == "" {
			return nil, "", errors.New("revision is required for nex_inbox answer")
		}
		targetStatus := strings.ToLower(strings.TrimSpace(strArg(args, "status")))
		if targetStatus == "" {
			targetStatus = swarm.UnifiedQuestionStatusAnswered
		}
		if targetStatus != swarm.UnifiedQuestionStatusAnswered && targetStatus != swarm.UnifiedQuestionStatusDismissed {
			return nil, "", fmt.Errorf("unsupported status %q (expected answered or dismissed)", targetStatus)
		}
		answer := strings.TrimSpace(strArg(args, "answer"))
		if targetStatus == swarm.UnifiedQuestionStatusAnswered && answer == "" {
			return nil, "", errors.New("answer is required for nex_inbox answer")
		}
		reqID := strings.TrimSpace(strArg(args, "request_id"))
		if len(reqID) > maxMCPInboxRequestIDLen {
			return nil, "", fmt.Errorf("request_id exceeds %d characters", maxMCPInboxRequestIDLen)
		}
		if reqID == "" {
			reqID = "mcp:" + rand.Text()
		}
		cur, err := e.Swarms.GetUnifiedQuestion(swarmID, qid)
		if err != nil {
			return nil, "", err
		}
		if isExec && cur.SwarmID != boundSwarm {
			return nil, "", fmt.Errorf("exec token scope mismatch: question belongs to swarm %q, token bound to %q", cur.SwarmID, boundSwarm)
		}
		allowRelayOperator := !isExec && !e.AllowUnverified && isSidecarTokenAuth(ctx) &&
			strings.HasPrefix(caller, activeconv.RelayConvIDPrefix) &&
			len(caller) > len(activeconv.RelayConvIDPrefix)
		if !isAuthorizedMCPInboxCaller(e.Swarms, cur.SwarmID, cur.RootSwarmID, caller, allowRelayOperator) {
			return nil, "", errors.New("only coordinator or planner may answer swarm questions")
		}
		// Always bind Verified caller identity; ignore any caller-supplied answered_by.
		res, err := e.Swarms.AnswerQuestionAndWeave(ctx, swarm.AnswerQuestionAndWeaveRequest{
			SwarmID:               cur.SwarmID,
			QuestionID:            cur.QuestionID,
			ExpectedRevision:      rev,
			TrustedBypassRevision: false,
			RequestID:             reqID,
			Status:                targetStatus,
			Answer:                answer,
			AnsweredBy:            caller,
			CoordinatorConvID:     caller,
		})
		if err != nil {
			if errors.Is(err, swarm.ErrQuestionRevisionConflict) || errors.Is(err, swarm.ErrQuestionAlreadyAnswered) || errors.Is(err, memoria.ErrHandoffRevisionConflict) {
				if latest, gErr := e.Swarms.GetUnifiedQuestion(cur.SwarmID, cur.QuestionID); gErr == nil && latest != nil {
					return nil, "", fmt.Errorf("%w (current_revision=%s current_status=%s)", err, latest.Revision, latest.Status)
				}
			}
			return nil, "", err
		}
		text := fmt.Sprintf("Question %s (%s) -> %s by %s (rev=%s)", res.Question.QuestionID, res.Question.SwarmID, res.Question.Status, res.Question.AnsweredBy, res.Question.Revision)
		if res.IdempotentReplay {
			text += " [idempotent replay]"
		}
		return res, text, nil

	default:
		return nil, "", fmt.Errorf("unknown nex_inbox action %q (expected list, get, answer)", action)
	}
}

func (e *Executor) dispatchContinuity(ctx context.Context, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(strings.TrimSpace(strArg(args, "action")))
	if action == "" {
		return nil, "", errors.New("action is required for nex_continuity (handoffs, handoff_get, wait_for, wait_status, wait_list, mesh_status)")
	}
	swarmID, boundSwarm, isExec, err := e.enforceExecSwarmFilter(ctx, strArg(args, "swarm_id"))
	if err != nil {
		return nil, "", err
	}
	resolveOptSwarm := func() string {
		if swarmID != "" {
			return swarmID
		}
		if caller := strings.TrimSpace(callerConvID); caller != "" {
			if sid, ok := e.Swarms.SwarmIDForConversation(caller); ok {
				return strings.TrimSpace(sid)
			}
		}
		return ""
	}
	switch action {
	case "handoffs":
		handoffs, err := e.Swarms.ListSwarmHandoffs()
		if err != nil {
			return nil, "", err
		}
		immediate, err := e.Swarms.ListImmediateFollowUps()
		if err != nil {
			return nil, "", err
		}
		weaving, err := e.Swarms.ListWeavingFollowUps()
		if err != nil {
			return nil, "", err
		}
		waiting := e.Swarms.ListWaitingSwarms()
		filterSID := swarmID
		if isExec {
			filterSID = boundSwarm
		}
		if filterSID != "" {
			fh := make([]*memoria.SwarmHandoffRecord, 0, len(handoffs))
			for _, h := range handoffs {
				if h != nil && h.SwarmID == filterSID {
					fh = append(fh, h)
				}
			}
			handoffs = fh
			fi := make([]memoria.SwarmFollowUpView, 0, len(immediate))
			for _, v := range immediate {
				if v.SwarmID == filterSID {
					fi = append(fi, v)
				}
			}
			immediate = fi
			fw := make([]memoria.SwarmFollowUpView, 0, len(weaving))
			for _, v := range weaving {
				if v.SwarmID == filterSID {
					fw = append(fw, v)
				}
			}
			weaving = fw
			fws := make([]*swarm.WaitForSwarmState, 0, len(waiting))
			for _, ws := range waiting {
				if ws != nil && ws.SwarmID == filterSID {
					fws = append(fws, ws)
				}
			}
			waiting = fws
		}
		if handoffs == nil {
			handoffs = []*memoria.SwarmHandoffRecord{}
		}
		if waiting == nil {
			waiting = []*swarm.WaitForSwarmState{}
		}
		if immediate == nil {
			immediate = []memoria.SwarmFollowUpView{}
		}
		if weaving == nil {
			weaving = []memoria.SwarmFollowUpView{}
		}
		text := fmt.Sprintf("Continuity: %d handoff(s), %d waiting, %d immediate follow-up(s), %d weaving follow-up(s)",
			len(handoffs), len(waiting), len(immediate), len(weaving))
		return map[string]any{
			"handoffs":             handoffs,
			"waiting_swarms":       waiting,
			"immediate_follow_ups": immediate,
			"weaving_follow_ups":   weaving,
		}, text, nil

	case "handoff_get":
		sid := resolveOptSwarm()
		if sid == "" {
			return nil, "", errors.New("swarm_id is required for nex_continuity handoff_get")
		}
		if isExec && sid != boundSwarm {
			return nil, "", fmt.Errorf("exec token scope mismatch: token is bound to swarm %q, cannot target %q", boundSwarm, sid)
		}
		rec, err := e.Swarms.SwarmHandoff(sid)
		if err != nil {
			return nil, "", err
		}
		text := fmt.Sprintf("Handoff %s [%s] rev=%d open_questions=%d follow_ups=%d",
			rec.SwarmID, rec.FinalStatus, rec.Revision, len(rec.UnresolvedQuestions), len(rec.FollowUps))
		return map[string]any{"handoff": rec}, text, nil

	case "wait_for":
		caller := strings.TrimSpace(callerConvID)
		if caller == "" {
			return nil, "", errors.New("verified caller conversation identity is required for nex_continuity wait_for")
		}
		sid := resolveOptSwarm()
		if sid == "" {
			return nil, "", errors.New("swarm_id is required for nex_continuity wait_for")
		}
		if isExec && sid != boundSwarm {
			return nil, "", fmt.Errorf("exec token scope mismatch: token is bound to swarm %q, cannot target %q", boundSwarm, sid)
		}
		waitIDs, err := validateMCPWaitForSwarmIDs(strSliceArg(args, "wait_for_swarm_ids"))
		if err != nil {
			return nil, "", err
		}
		state, err := e.Swarms.RegisterWaitForSwarms(sid, caller, waitIDs)
		if err != nil {
			return nil, "", err
		}
		text := fmt.Sprintf("Wait registered: %s -> %v (status=%s)", state.SwarmID, state.WaitForSwarmIDs, state.Status)
		return state, text, nil

	case "wait_status":
		sid := resolveOptSwarm()
		if sid == "" {
			return nil, "", errors.New("swarm_id is required for nex_continuity wait_status")
		}
		if isExec && sid != boundSwarm {
			return nil, "", fmt.Errorf("exec token scope mismatch: token is bound to swarm %q, cannot target %q", boundSwarm, sid)
		}
		state, found := e.Swarms.WaitForSwarmStatus(sid)
		if !found {
			return map[string]any{"swarm_id": sid, "found": false}, fmt.Sprintf("No wait dependencies registered for %s", sid), nil
		}
		text := fmt.Sprintf("Wait status %s: %s (waiting_on=%v pending=%v)", state.SwarmID, state.Status, state.WaitForSwarmIDs, state.PendingUpstreamIDs)
		return map[string]any{"swarm_id": sid, "found": true, "state": state}, text, nil

	case "wait_list":
		waiting := e.Swarms.ListWaitingSwarms()
		filterSID := swarmID
		if isExec {
			filterSID = boundSwarm
		}
		out := make([]*swarm.WaitForSwarmState, 0, len(waiting))
		for _, ws := range waiting {
			if ws == nil {
				continue
			}
			if filterSID != "" && ws.SwarmID != filterSID {
				continue
			}
			out = append(out, ws)
		}
		text := fmt.Sprintf("Waiting swarms: %d", len(out))
		return map[string]any{"waiting_swarms": out, "count": len(out)}, text, nil

	case "mesh_status":
		nodes, nodeErr := e.Swarms.CollectMeshNodes(ctx)
		if nodeErr != nil && len(nodes) == 0 {
			return nil, "", nodeErr
		}
		if nodes == nil {
			nodes = []swarm.MeshNodeDescriptor{}
		}
		var totalMax, totalActive, totalFree, healthyNodes int
		for _, nd := range nodes {
			totalMax += nd.MaxWorkers
			totalActive += nd.ActiveWorkers
			totalFree += nd.State.FreeSlots
			if nd.State.Healthy {
				healthyNodes++
			}
		}
		waiting := e.Swarms.ListWaitingSwarms()
		filteredWaiting := make([]*swarm.WaitForSwarmState, 0, len(waiting))
		for _, ws := range waiting {
			if ws == nil {
				continue
			}
			if isExec && ws.SwarmID != boundSwarm {
				continue
			}
			filteredWaiting = append(filteredWaiting, ws)
		}
		payload := map[string]any{
			"read_only":            true,
			"nodes":                nodes,
			"total_nodes":          len(nodes),
			"healthy_nodes":        healthyNodes,
			"total_max_workers":    totalMax,
			"total_active_workers": totalActive,
			"total_free_slots":     totalFree,
			"saturated":            totalFree == 0,
			"waiting_swarms":       filteredWaiting,
			"runtime":              swarm.ActiveMeshRuntimeStatus(),
		}
		if nodeErr != nil {
			payload["peer_error"] = nodeErr.Error()
		}
		if swarmID != "" {
			fanout := defaultMCPMeshTurn1Fanout
			if raw, exists := args["max_turn1_fanout"]; exists && raw != nil {
				n := intFromAny(raw)
				if n <= 0 {
					return nil, "", errors.New("max_turn1_fanout must be a positive integer")
				}
				if n > maxMCPMeshTurn1Fanout {
					n = maxMCPMeshTurn1Fanout
				}
				fanout = n
			}
			plan, err := e.Swarms.PreviewMultiSwarmTurn1(ctx, swarmID, fanout)
			if err != nil {
				return nil, "", err
			}
			payload["max_turn1_fanout"] = fanout
			payload["turn1_plan"] = plan
		}
		text := fmt.Sprintf("Mesh status: nodes=%d/%d workers=%d/%d free=%d waiting=%d",
			healthyNodes, len(nodes), totalActive, totalMax, totalFree, len(filteredWaiting))
		return payload, text, nil

	default:
		return nil, "", fmt.Errorf("unknown nex_continuity action %q (expected handoffs, handoff_get, wait_for, wait_status, wait_list, mesh_status)", action)
	}
}

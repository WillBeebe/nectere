package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// LocalMemberOnly identifies operations that need a verified local caller
// and must never be forwarded through generic remote swarm RPC.
func LocalMemberOnly(tool string, args map[string]any) bool {
	switch NormalizeToolName(tool) {
	case "nex_fari", "nex_codex", "nex_scriptum":
		return true
	case "nex_workspace":
		// Check all spellings before normalization can discard a duplicate.
		// Dotted paths and singleton arrays can also produce a scalar action.
		for key, value := range args {
			field, _, _ := strings.Cut(key, ".")
			if !strings.EqualFold(strings.TrimSpace(field), "action") {
				continue
			}
			var issues []ArgSchemaIssue
			v, _, _ := coerceStringTracked("nex_workspace", "action", value, "action", func(string) {}, &issues)
			if action, ok := v.(string); ok && strings.HasPrefix(strings.ToLower(action), "scriptum_") {
				return true
			}
		}
	}
	return false
}

func (e *Executor) remoteControlBridge() swarm.RemoteControlBridge {
	if e == nil || e.Swarms == nil {
		return nil
	}
	return e.Swarms.RemoteControlBridge()
}

func (e *Executor) resolveRemoteAttachment(callerConvID, explicitSwarmID, toolName, action, taskName, gateID string) (swarm.RemoteAttachment, bool) {
	if e == nil || e.Swarms == nil || LocalMemberOnly(toolName, nil) {
		return swarm.RemoteAttachment{}, false
	}
	switch toolName {
	case "nex_swarm_init", "nex_swarm_join", "nex_decision_eval", "nex_federation_peers", "nex_workspace", "nex_verify_run", "nex_compute", "nex_tool_discover", "nex_inbox", "nex_continuity", DashboardLinkTool:
		return swarm.RemoteAttachment{}, false
	}
	store, err := e.Swarms.RemoteAttachmentStore()
	if err != nil || store == nil {
		return swarm.RemoteAttachment{}, false
	}
	if explicitSwarmID != "" {
		if _, localExists := e.Swarms.GetSwarm(explicitSwarmID); localExists {
			return swarm.RemoteAttachment{}, false
		}
		if callerConvID != "" {
			if att, ok := store.Get(callerConvID, explicitSwarmID); ok {
				return att, true
			}
			for _, att := range store.ListByConv(callerConvID) {
				if att.RemoteSwarmID == explicitSwarmID || att.SwarmID == explicitSwarmID {
					return att, true
				}
			}
		}
		if e.AllowUnverified && callerConvID == "" {
			var match swarm.RemoteAttachment
			hits := 0
			for _, att := range store.List() {
				if att.SwarmID == explicitSwarmID || att.RemoteSwarmID == explicitSwarmID {
					match = att
					hits++
				}
			}
			if hits == 1 {
				return match, true
			}
		}
		return swarm.RemoteAttachment{}, false
	}
	if callerConvID == "" {
		return swarm.RemoteAttachment{}, false
	}
	if _, localErr := e.Swarms.ResolveTargetSwarm(callerConvID, "", toolName, action, taskName, gateID); localErr == nil {
		return swarm.RemoteAttachment{}, false
	}
	atts := store.ListByConv(callerConvID)
	if len(atts) == 1 {
		if _, localExists := e.Swarms.GetSwarm(atts[0].SwarmID); !localExists {
			return atts[0], true
		}
	}
	return swarm.RemoteAttachment{}, false
}

func (e *Executor) tryProxyRemoteSwarmCall(ctx context.Context, name, callerConvID string, args map[string]any) (CallResult, bool) {
	att, attached := e.resolveRemoteAttachment(
		callerConvID,
		strArg(args, "swarm_id"),
		name,
		strArg(args, "action"),
		strArg(args, "task_name"),
		strArg(args, "gate_id"),
	)
	if !attached {
		return CallResult{}, false
	}
	bridge := e.remoteControlBridge()
	if bridge == nil {
		return errResult(swarm.ErrRemoteControlUnavailable), true
	}
	remoteSwarmID := nonEmpty(strings.TrimSpace(att.RemoteSwarmID), strings.TrimSpace(att.SwarmID))
	paramsMap := make(map[string]any, len(args)+1)
	for k, v := range args {
		if !strings.HasPrefix(k, "_caller_") {
			paramsMap[k] = v
		}
	}
	paramsMap["swarm_id"] = remoteSwarmID
	rawParams, err := json.Marshal(paramsMap)
	if err != nil {
		return errResult(fmt.Errorf("marshal remote swarm RPC params: %w", err)), true
	}
	rpcRes, err := bridge.CallRemoteSwarmRPC(ctx, att.Peer, swarm.RemoteSwarmRPCRequest{
		SwarmID:      remoteSwarmID,
		Method:       name,
		MemberName:   att.MemberName,
		ConvID:       callerConvID,
		SessionToken: att.SessionToken,
		Params:       rawParams,
	})
	if err != nil {
		return errResult(err), true
	}
	if !rpcRes.OK {
		return errResult(errors.New(nonEmpty(rpcRes.Error, "remote swarm RPC failed"))), true
	}
	if len(rpcRes.Result) == 0 {
		return CallResult{
			Content: []ContentBlock{{Type: "text", Text: fmt.Sprintf("Proxied `%s` to remote swarm `%s` via peer `%s` (ok).", name, remoteSwarmID, att.Peer)}},
		}, true
	}
	var decoded any
	if uErr := json.Unmarshal(rpcRes.Result, &decoded); uErr != nil {
		return CallResult{
			Content:           []ContentBlock{{Type: "text", Text: string(rpcRes.Result)}},
			StructuredContent: string(rpcRes.Result),
		}, true
	}
	if m, ok := decoded.(map[string]any); ok {
		if _, hasContent := m["content"]; hasContent {
			var parsed CallResult
			if cErr := json.Unmarshal(rpcRes.Result, &parsed); cErr == nil && len(parsed.Content) > 0 {
				return parsed, true
			}
		}
	}
	return CallResult{
		Content:           []ContentBlock{{Type: "text", Text: string(rpcRes.Result)}},
		StructuredContent: decoded,
	}, true
}

func (e *Executor) dispatchRemoteSwarmInit(ctx context.Context, hostPeer, callerConvID string, req swarm.InitSwarmRequest) (any, string, error) {
	bridge := e.remoteControlBridge()
	if bridge == nil {
		return nil, "", swarm.ErrRemoteControlUnavailable
	}
	initRes, err := bridge.InitRemoteSwarm(ctx, hostPeer, swarm.RemoteSwarmInitRequest{
		InitRequest: req,
		LocalConvID: callerConvID,
		HostKind:    e.effectiveHost(),
	})
	if err != nil {
		return nil, "", err
	}
	store, err := e.Swarms.RemoteAttachmentStore()
	if err != nil {
		return nil, "", fmt.Errorf("open remote attachment store: %w", err)
	}
	localConv := nonEmpty(callerConvID, nonEmpty(initRes.CoordinatorID, "coord-"+initRes.SwarmID))
	att := swarm.RemoteAttachment{
		LocalConvID:   localConv,
		SwarmID:       initRes.SwarmID,
		Peer:          hostPeer,
		RemoteSwarmID: initRes.SwarmID,
		MemberName:    swarm.RoleCoordinator,
		Role:          swarm.RoleCoordinator,
		SessionToken:  initRes.SessionToken,
		HostKind:      nonEmpty(initRes.HostKind, e.effectiveHost()),
	}
	if err := store.Set(att); err != nil {
		return nil, "", fmt.Errorf("persist remote swarm attachment: %w", err)
	}
	out := map[string]any{
		"swarm_id":       initRes.SwarmID,
		"peer":           hostPeer,
		"coordinator_id": initRes.CoordinatorID,
		"host_kind":      att.HostKind,
		"attached":       true,
	}
	if initRes.Summary != nil {
		out["summary"] = initRes.Summary
	}
	txt := fmt.Sprintf("Initialized remote Nexum Swarm `%s` on peer `%s` (host_kind=`%s`, coordinator=`%s`, attached=`%s`).",
		initRes.SwarmID, hostPeer, nonEmpty(att.HostKind, "unknown"), nonEmpty(initRes.CoordinatorID, "remote"), localConv)
	return out, txt, nil
}

func (e *Executor) dispatchSwarmJoin(ctx context.Context, callerConvID string, args map[string]any) (any, string, error) {
	action := strings.ToLower(nonEmpty(strArg(args, "action"), "list"))
	peer := strArg(args, "peer")
	targetSwarmID := strArg(args, "swarm_id")
	switch action {
	case "list":
		if peer == "" {
			return nil, "", errors.New("peer is required for nex_swarm_join action=\"list\"")
		}
		bridge := e.remoteControlBridge()
		if bridge == nil {
			return nil, "", swarm.ErrRemoteControlUnavailable
		}
		res, err := bridge.ListRemoteSwarms(ctx, peer, swarm.RemoteSwarmListRequest{
			StatusFilter:  strArg(args, "status_filter"),
			ParentSwarmID: nonEmpty(strArg(args, "parent_swarm_id"), targetSwarmID),
			ActiveOnly:    boolArg(args, "active_only"),
			Limit:         intArg(args, "limit"),
		})
		if err != nil {
			return nil, "", err
		}
		var b strings.Builder
		fmt.Fprintf(&b, "Remote swarms on peer `%s` (host_kind=`%s`, **%d** found):\n", nonEmpty(res.Peer, peer), nonEmpty(res.HostKind, "unknown"), len(res.Swarms))
		for _, s := range res.Swarms {
			fmt.Fprintf(&b, "- `%s` status=`%s` title=%q tasks=%d members=%d\n", s.SwarmID, s.Status, s.Title, s.TaskCount, s.MemberCount)
		}
		return res, b.String(), nil

	case "join":
		if peer == "" {
			return nil, "", errors.New("peer is required for nex_swarm_join action=\"join\"")
		}
		if targetSwarmID == "" {
			return nil, "", errors.New("swarm_id is required for nex_swarm_join action=\"join\"")
		}
		bridge := e.remoteControlBridge()
		if bridge == nil {
			return nil, "", swarm.ErrRemoteControlUnavailable
		}
		role := strings.ToLower(nonEmpty(strArg(args, "role"), swarm.RoleWorker))
		hostKind := swarm.NormalizeHostKind(nonEmpty(strArg(args, "host_kind"), e.effectiveHost()))
		provFam := swarm.NormalizeProviderFamily(strArg(args, "provider_family"))
		memberName := strings.TrimSpace(strArg(args, "name"))
		if memberName == "" {
			memberName = "ext-" + nonEmpty(hostKind, role)
		}
		capTags := strSliceArg(args, "capability_tags")
		if provFam != "" {
			tag := "provider_family:" + provFam
			found := false
			for _, ct := range capTags {
				if ct == tag {
					found = true
					break
				}
			}
			if !found {
				capTags = append(capTags, tag)
			}
		}
		joinRes, err := bridge.JoinRemoteSwarm(ctx, peer, swarm.JoinExternalMemberRequest{
			SwarmID:        targetSwarmID,
			MemberName:     memberName,
			Role:           role,
			Model:          strArg(args, "model"),
			CapabilityTags: capTags,
			Brief:          strArg(args, "brief"),
			Peer:           peer,
			HostKind:       hostKind,
			RemoteConvID:   callerConvID,
		})
		if err != nil {
			return nil, "", err
		}
		store, sErr := e.Swarms.RemoteAttachmentStore()
		if sErr != nil {
			return nil, "", fmt.Errorf("open remote attachment store: %w", sErr)
		}
		enrolledName := memberName
		enrolledRole := role
		if joinRes.Member != nil {
			enrolledName = nonEmpty(joinRes.Member.Name, enrolledName)
			enrolledRole = nonEmpty(joinRes.Member.Role, enrolledRole)
		}
		localConv := nonEmpty(callerConvID, joinRes.ConvID)
		resolvedSID := nonEmpty(joinRes.SwarmID, targetSwarmID)
		att := swarm.RemoteAttachment{
			LocalConvID:   localConv,
			SwarmID:       resolvedSID,
			Peer:          peer,
			RemoteSwarmID: resolvedSID,
			MemberName:    enrolledName,
			Role:          enrolledRole,
			SessionToken:  joinRes.SessionToken,
			HostKind:      nonEmpty(joinRes.HostKind, hostKind),
		}
		if err := store.Set(att); err != nil {
			return nil, "", fmt.Errorf("persist remote attachment: %w", err)
		}
		out := map[string]any{
			"swarm_id":        resolvedSID,
			"peer":            peer,
			"member_name":     enrolledName,
			"role":            enrolledRole,
			"conv_id":         joinRes.ConvID,
			"public_id":       joinRes.PublicID,
			"host_kind":       att.HostKind,
			"provider_family": provFam,
			"attached":        true,
			"joined_at":       joinRes.JoinedAt,
		}
		if joinRes.Member != nil {
			out["member"] = joinRes.Member
		}
		txt := fmt.Sprintf("Joined remote swarm `%s` on peer `%s` as **@%s** (role=%s, host_kind=`%s`, conv=`%s`).",
			resolvedSID, peer, enrolledName, enrolledRole, nonEmpty(att.HostKind, "unknown"), joinRes.ConvID)
		return out, txt, nil

	case "leave":
		if targetSwarmID == "" {
			return nil, "", errors.New("swarm_id is required for nex_swarm_join action=\"leave\"")
		}
		store, err := e.Swarms.RemoteAttachmentStore()
		if err != nil {
			return nil, "", err
		}
		convKey := callerConvID
		if convKey == "" {
			if e.AllowUnverified {
				for _, att := range store.List() {
					if att.SwarmID == targetSwarmID || att.RemoteSwarmID == targetSwarmID {
						convKey = att.LocalConvID
						break
					}
				}
			}
		}
		if convKey == "" {
			return nil, "", errors.New("caller_conv_id is required to detach remote swarm attachment")
		}
		att, attached := store.Get(convKey, targetSwarmID)
		if err := store.Delete(convKey, targetSwarmID); err != nil {
			return nil, "", err
		}
		// Local detachment must work offline. Revoke the host's private
		// Fari grant too when the authenticated circuit is still present.
		if attached && callerConvID == att.LocalConvID && att.SessionToken != "" {
			if b, ok := e.remoteControlBridge().(interface {
				DetachFari(context.Context, swarm.RemoteAttachment) error
			}); ok {
				detachCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				_ = b.DetachFari(detachCtx, att)
			}
		}
		out := map[string]any{
			"swarm_id":      targetSwarmID,
			"local_conv_id": convKey,
			"detached":      true,
		}
		return out, fmt.Sprintf("Detached `%s` from remote swarm `%s`.", convKey, targetSwarmID), nil

	default:
		return nil, "", fmt.Errorf("unsupported nex_swarm_join action %q (want list, join, or leave)", action)
	}
}

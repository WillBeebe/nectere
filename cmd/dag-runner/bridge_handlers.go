package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/WillBeebe/nectere/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/swarm"
)

func wireRemoteAttachmentStore(swarmMgr *swarm.Manager, dataDir string) *swarm.RemoteAttachmentStore {
	if swarmMgr == nil || strings.TrimSpace(dataDir) == "" {
		return nil
	}
	path := filepath.Join(dataDir, "remote_attachments.json")
	store, err := swarm.NewRemoteAttachmentStore(path)
	if err != nil {
		log.Printf("[dag-runner] warning: init remote attachment store %q failed: %v", path, err)
		return nil
	}
	swarmMgr.SetRemoteAttachmentStore(store)
	return store
}

func resolveComlinkRPCConvID(swarmMgr *swarm.Manager, req swarm.RemoteSwarmRPCRequest) string {
	sid := strings.TrimSpace(req.SwarmID)
	normMember := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(req.MemberName), "@")))
	if swarmMgr != nil && sid != "" {
		if snap, ok := swarmMgr.GetSwarmReadOnly(sid); ok && snap != nil {
			if normMember != "" {
				for _, m := range snap.Members {
					if m == nil {
						continue
					}
					if strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(m.Name), "@"))) == normMember {
						if cid := strings.TrimSpace(m.ConversationID); cid != "" {
							return cid
						}
					}
				}
			}
			if (normMember == "" || normMember == swarm.RoleCoordinator) && strings.TrimSpace(snap.CoordinatorConvID) != "" {
				return strings.TrimSpace(snap.CoordinatorConvID)
			}
		}
	}
	return strings.TrimSpace(req.ConvID)
}

func newComlinkSwarmRPCHandler(swarmMgr *swarm.Manager, mcpExec *mcp.Executor) comlinkbridge.SwarmRPCHandler {
	var stepSeq atomic.Int64
	return func(ctx context.Context, _ comlinkbridge.InboundMessageContext, req swarm.RemoteSwarmRPCRequest) (swarm.RemoteSwarmRPCResult, error) {
		if mcpExec == nil {
			return swarm.RemoteSwarmRPCResult{}, errors.New("mcp executor unavailable")
		}
		args := make(map[string]any)
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("decode swarm RPC params: %w", err)
			}
		}
		if args == nil {
			args = make(map[string]any)
		}
		for k := range args {
			if strings.HasPrefix(k, "_caller_") {
				delete(args, k)
			}
		}
		if sid := strings.TrimSpace(req.SwarmID); sid != "" {
			args["swarm_id"] = sid
		}
		convID := resolveComlinkRPCConvID(swarmMgr, req)
		signingKey := strings.TrimSpace(mcpExec.HMACKey)
		if signingKey == "" {
			signingKey = strings.TrimSpace(mcpExec.Token)
		}
		if convID != "" && signingKey != "" {
			step := int(stepSeq.Add(1))
			args[mcp.CallerConvField] = convID
			args[mcp.CallerStepField] = step
			args[mcp.CallerSigField] = mcp.SignCaller(signingKey, convID, step, req.Method)
		}
		res := mcpExec.Execute(ctx, req.Method, args)
		raw, mErr := json.Marshal(res)
		if mErr != nil {
			return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("marshal MCP RPC result: %w", mErr)
		}
		if res.IsError {
			errMsg := "remote MCP tool error"
			if len(res.Content) > 0 && strings.TrimSpace(res.Content[0].Text) != "" {
				errMsg = strings.TrimSpace(res.Content[0].Text)
			}
			return swarm.RemoteSwarmRPCResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Result:  raw,
				Error:   errMsg,
			}, nil
		}
		return swarm.RemoteSwarmRPCResult{
			SwarmID: req.SwarmID,
			Method:  req.Method,
			OK:      true,
			Result:  raw,
		}, nil
	}
}

func newComlinkOperatorReadHandler(mcpExec *mcp.Executor) comlinkbridge.OperatorReadHandler {
	return func(ctx context.Context, _ comlinkbridge.InboundMessageContext, req comlinkbridge.OperatorReadRequest) (comlinkbridge.OperatorReadResult, error) {
		if mcpExec == nil {
			return comlinkbridge.OperatorReadResult{}, errors.New("mcp executor unavailable")
		}
		if strings.EqualFold(strings.TrimSpace(req.Method), "nex_decision_eval") || !comlinkbridge.IsAllowedOperatorRead(req.Method, req.Params) {
			return comlinkbridge.OperatorReadResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Error:   fmt.Sprintf("%s: %s", comlinkbridge.ErrOperatorReadDenied.Error(), req.Method),
			}, fmt.Errorf("%w: method %q is rejected on OpOperatorRead", comlinkbridge.ErrOperatorReadDenied, req.Method)
		}
		args := make(map[string]any)
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return comlinkbridge.OperatorReadResult{}, fmt.Errorf("decode operator read params: %w", err)
			}
		}
		if args == nil {
			args = make(map[string]any)
		}
		for k := range args {
			if strings.HasPrefix(k, "_caller_") {
				delete(args, k)
			}
		}
		if sid := strings.TrimSpace(req.SwarmID); sid != "" {
			args["swarm_id"] = sid
		}
		res := mcpExec.Execute(ctx, req.Method, args)
		raw, mErr := json.Marshal(res)
		if mErr != nil {
			return comlinkbridge.OperatorReadResult{}, fmt.Errorf("marshal operator read result: %w", mErr)
		}
		if res.IsError {
			errMsg := "remote MCP read error"
			if len(res.Content) > 0 && strings.TrimSpace(res.Content[0].Text) != "" {
				errMsg = strings.TrimSpace(res.Content[0].Text)
			}
			return comlinkbridge.OperatorReadResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Result:  raw,
				Error:   errMsg,
			}, nil
		}
		return comlinkbridge.OperatorReadResult{
			SwarmID: req.SwarmID,
			Method:  req.Method,
			OK:      true,
			Result:  raw,
		}, nil
	}
}

func wireComlinkBridgeHandlers(cb *comlinkbridge.Bridge, swarmMgr *swarm.Manager, mcpExec *mcp.Executor, jevRunner *decisions.ShadowRunner) {
	if cb == nil {
		return
	}
	cb.SetDecisionsRunner(jevRunner)
	if swarmMgr != nil && cb.Federation != nil {
		swarmMgr.SetRemoteControlBridge(cb.Federation)
		swarmMgr.SetRemoteDecisionEvaluator(cb.Federation)
		swarmMgr.SetRemoteMidTaskTaperFunc(comlinkbridge.NewRemoteMidTaskTaperFunc(cb.Federation))
	}
	if mcpExec != nil {
		cb.SetSwarmRPCHandler(newComlinkSwarmRPCHandler(swarmMgr, mcpExec))
		cb.SetOperatorReadHandler(newComlinkOperatorReadHandler(mcpExec))
	} else {
		cb.SetSwarmRPCHandler(nil)
		cb.SetOperatorReadHandler(nil)
	}
}

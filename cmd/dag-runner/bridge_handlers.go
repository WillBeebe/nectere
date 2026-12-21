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
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/speculum"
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
		method := mcp.NormalizeToolName(req.Method)
		args := make(map[string]any)
		localOnly := method == "nex_compute" || mcp.LocalMemberOnly(method, nil)
		if !localOnly && len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &args); err != nil {
				return swarm.RemoteSwarmRPCResult{}, fmt.Errorf("decode swarm RPC params: %w", err)
			}
			localOnly = mcp.LocalMemberOnly(method, args)
		}
		if localOnly {
			return swarm.RemoteSwarmRPCResult{
				SwarmID: req.SwarmID,
				Method:  req.Method,
				OK:      false,
				Error:   fmt.Sprintf("swarm RPC denied: %s is local-only", req.Method),
			}, nil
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
		canonMethod := mcp.NormalizeToolName(req.Method)
		if canonMethod == "nex_decision_eval" || canonMethod == "nex_compute" || !comlinkbridge.IsAllowedOperatorRead(req.Method, req.Params) {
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

// exchangeComputeClient bridges mcp.ComputeClient strictly over the local
// compute.sock HTTP/Unix transport via exchange.Load, exchange.Call, and
// exchange.FetchJobArtifacts without opening provider.sqlite or loading keys.
type exchangeComputeClient struct{}

func (exchangeComputeClient) ExecuteCompute(ctx context.Context, req mcp.ComputeRequest) (mcp.ComputeResponse, error) {
	cfg, err := exchange.Load(req.ConfigPath)
	if err != nil {
		return mcp.ComputeResponse{}, err
	}
	switch req.Action {
	case "paired", "availability", "profiles", "balances":
		return callComputeSock(ctx, cfg, exchange.Command{Op: req.Action, Peer: req.Peer, Profile: req.Profile})
	case "offer":
		resp, err := exchange.Call(ctx, cfg.Dir, exchange.Command{Op: "offer", Peer: req.Peer, Profile: req.Profile})
		if err != nil {
			return mcp.ComputeResponse{}, err
		}
		if resp.Offer == nil {
			return mcp.ComputeResponse{}, errors.New("missing provider offer")
		}
		if req.Profile != "" && resp.Offer.Profile != req.Profile {
			return mcp.ComputeResponse{}, fmt.Errorf("provider offer profile %q does not match requested %q", resp.Offer.Profile, req.Profile)
		}
		return mcp.ComputeResponse{Data: resp, Summary: summarizeComputeResp("offer", resp)}, nil
	case "reserve":
		raw, err := json.Marshal(req.Job)
		if err != nil {
			return mcp.ComputeResponse{}, fmt.Errorf("invalid job payload: %w", err)
		}
		var job compute.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			return mcp.ComputeResponse{}, fmt.Errorf("invalid job payload: %w", err)
		}
		if err := compute.ValidateJob(job); err != nil {
			return mcp.ComputeResponse{}, err
		}
		return callComputeSock(ctx, cfg, exchange.Command{Op: "reserve", Peer: req.Peer, Job: &job})
	case "start":
		return callComputeSock(ctx, cfg, exchange.Command{Op: "start", Peer: req.Peer, ID: req.RequestID, Fence: req.Fence})
	case "status", "release":
		return callComputeSock(ctx, cfg, exchange.Command{Op: req.Action, Peer: req.Peer, ID: req.RequestID})
	case "fetch":
		files, err := exchange.FetchJobArtifacts(ctx, cfg, req.Peer, req.RequestID, req.OutDir)
		if err != nil {
			return mcp.ComputeResponse{}, err
		}
		return mcp.ComputeResponse{
			Data:    map[string]any{"request_id": req.RequestID, "out_dir": req.OutDir, "files": files},
			Summary: fmt.Sprintf("Fetched **%d** verified artifact(s) for `%s` into `%s`.", len(files), req.RequestID, req.OutDir),
		}, nil
	case "report":
		if strings.TrimSpace(req.OutDir) != "" {
			return mcp.ComputeResponse{}, errors.New("out_dir is only supported for action=fetch and action=run")
		}
		resp, err := exchange.Call(ctx, cfg.Dir, exchange.Command{Op: "status", Peer: req.Peer, ID: req.RequestID})
		if err != nil {
			return mcp.ComputeResponse{}, err
		}
		if resp.Decision == nil {
			return mcp.ComputeResponse{}, errors.New("missing provider decision")
		}
		target := req.Peer
		if target == "" || target == "auto" {
			target = resp.Decision.Request.Job.Provider
		}
		pc, err := cfg.ResolvePeer(target)
		if err != nil {
			return mcp.ComputeResponse{}, err
		}
		if err := verifyComputeDecisionForMCP(cfg, pc, "", req.RequestID, resp.Decision, 0); err != nil {
			return mcp.ComputeResponse{}, err
		}
		rep, err := buildComputeReportForMCP(ctx, cfg, pc, target, *resp.Decision, "")
		if err != nil {
			return mcp.ComputeResponse{}, err
		}
		return mcp.ComputeResponse{
			Data:    rep,
			Summary: fmt.Sprintf("Verified compute evidence for `%s` (provider=`%s`, profile=`%s`).", req.RequestID, pc.Pins.Party.PartyID, resp.Decision.Request.Job.Profile),
		}, nil
	case "run":
		return runComputeViaSock(ctx, cfg, req.Peer, req.Profile, req.OutDir, req.MaxWait)
	default:
		return mcp.ComputeResponse{}, fmt.Errorf("unsupported nex_compute action %q", req.Action)
	}
}

func callComputeSock(ctx context.Context, cfg exchange.Config, cmd exchange.Command) (mcp.ComputeResponse, error) {
	resp, err := exchange.Call(ctx, cfg.Dir, cmd)
	if err != nil {
		return mcp.ComputeResponse{}, err
	}
	return mcp.ComputeResponse{Data: resp, Summary: summarizeComputeResp(cmd.Op, resp)}, nil
}

func summarizeComputeResp(action string, resp exchange.Response) string {
	parts := []string{fmt.Sprintf("nex_compute `%s` ok", action)}
	if resp.SelectedPeer != "" {
		parts = append(parts, fmt.Sprintf("selected_peer=`%s`", resp.SelectedPeer))
	}
	if resp.Available {
		parts = append(parts, "available=true")
	}
	if resp.Offer != nil {
		parts = append(parts, fmt.Sprintf("offer=`%s` provider=`%s` profile=`%s`", resp.Offer.Request.RequestID, resp.Offer.Provider, resp.Offer.Profile))
	}
	if resp.Decision != nil {
		parts = append(parts, fmt.Sprintf("request=`%s` state=`%s` fence=%d", resp.Decision.Request.Job.Request.RequestID, resp.Decision.State, resp.Decision.Fence))
	}
	return strings.Join(parts, " ")
}

func runComputeViaSock(ctx context.Context, cfg exchange.Config, peer, profile, outDir string, maxWait time.Duration) (mcp.ComputeResponse, error) {
	if maxWait <= 0 {
		maxWait = 60 * time.Second
	}
	deadline := time.Now().Add(maxWait)
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	offerResp, err := exchange.Call(runCtx, cfg.Dir, exchange.Command{Op: "offer", Peer: peer, Profile: profile})
	if err != nil {
		return mcp.ComputeResponse{}, err
	}
	if offerResp.Offer == nil {
		return mcp.ComputeResponse{}, errors.New("missing provider offer")
	}
	job := *offerResp.Offer
	if peer == "auto" && offerResp.SelectedPeer != "" && offerResp.SelectedPeer != job.Provider {
		return mcp.ComputeResponse{}, fmt.Errorf("selected_peer %q does not match offer provider %q", offerResp.SelectedPeer, job.Provider)
	}
	pc, err := cfg.ResolvePeer(job.Provider)
	if err != nil {
		return mcp.ComputeResponse{}, err
	}
	if err := compute.ValidateJob(job); err != nil || job.Provider != pc.Pins.Party.PartyID || job.Request.Owner != cfg.Machine.ID {
		return mcp.ComputeResponse{}, errors.New("invalid or mismatched compute offer job")
	}
	if profile != "" && job.Profile != profile {
		return mcp.ComputeResponse{}, fmt.Errorf("provider offer profile %q does not match requested %q", job.Profile, profile)
	}
	jobDigest := compute.JobDigest(job)
	reqID, cmdPeer := job.Request.RequestID, pc.Pins.Party.PartyID
	selectedPeer := offerResp.SelectedPeer
	if selectedPeer == "" {
		selectedPeer = cmdPeer
	}
	partial := mcp.ComputeResponse{Data: map[string]any{"selected_peer": selectedPeer, "provider": cmdPeer, "profile": job.Profile, "request_id": reqID}}

	resResp, err := exchange.Call(runCtx, cfg.Dir, exchange.Command{Op: "reserve", Peer: cmdPeer, Job: &job})
	if err != nil {
		return partial, fmt.Errorf("reserve %s failed: %w", reqID, err)
	}
	if err := verifyComputeDecisionForMCP(cfg, pc, jobDigest, reqID, resResp.Decision, 0); err != nil {
		return partial, err
	}
	cur := *resResp.Decision
	fence := cur.Fence
	switch cur.State {
	case compute.Denied:
		return partial, fmt.Errorf("reservation %s denied: %s", reqID, cur.Reason)
	case compute.Granted:
		startResp, err := exchange.Call(runCtx, cfg.Dir, exchange.Command{Op: "start", Peer: cmdPeer, ID: reqID, Fence: fence})
		if err != nil {
			return partial, fmt.Errorf("start %s (fence %d) failed: %w", reqID, fence, err)
		}
		if err := verifyComputeDecisionForMCP(cfg, pc, jobDigest, reqID, startResp.Decision, fence); err != nil {
			return partial, err
		}
		cur = *startResp.Decision
	}

	for cur.State == compute.Running {
		rem := time.Until(deadline)
		if rem <= 0 {
			return partial, fmt.Errorf("timed out waiting for compute job %s after %s", reqID, maxWait)
		}
		wait := min(50*time.Millisecond, rem)
		timer := time.NewTimer(wait)
		select {
		case <-runCtx.Done():
			timer.Stop()
			if ctx.Err() != nil {
				return partial, fmt.Errorf("waiting for compute job %s canceled: %w", reqID, ctx.Err())
			}
			return partial, fmt.Errorf("timed out waiting for compute job %s after %s", reqID, maxWait)
		case <-timer.C:
		}
		stResp, err := exchange.Call(runCtx, cfg.Dir, exchange.Command{Op: "status", Peer: cmdPeer, ID: reqID})
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				return partial, fmt.Errorf("timed out waiting for compute job %s after %s", reqID, maxWait)
			}
			return partial, fmt.Errorf("status %s failed: %w", reqID, err)
		}
		if err := verifyComputeDecisionForMCP(cfg, pc, jobDigest, reqID, stResp.Decision, fence); err != nil {
			return partial, err
		}
		cur = *stResp.Decision
	}
	if cur.State == compute.Denied {
		return partial, fmt.Errorf("compute job %s denied: %s", reqID, cur.Reason)
	}
	if cur.State != compute.Released {
		return partial, fmt.Errorf("compute job %s ended in unexpected state %q", reqID, cur.State)
	}
	rep, err := buildComputeReportForMCP(runCtx, cfg, pc, cmdPeer, cur, outDir)
	if err != nil {
		return partial, err
	}
	return mcp.ComputeResponse{
		Data:    map[string]any{"selected_peer": selectedPeer, "provider": cmdPeer, "profile": job.Profile, "request_id": reqID, "decision": cur, "report": rep},
		Summary: fmt.Sprintf("Compute job `%s` completed on `%s` (profile=`%s`, cost=%d).", reqID, selectedPeer, job.Profile, cur.Cost),
	}, nil
}

func verifyComputeDecisionForMCP(cfg exchange.Config, pc exchange.PeerConfig, wantDigest, wantReqID string, d *compute.Decision, wantFence int64) error {
	if d == nil {
		return errors.New("missing provider decision")
	}
	if err := compute.VerifyDecision(*d, pc.Pins.Grant); err != nil {
		return fmt.Errorf("verify decision signature: %w", err)
	}
	if d.Request.Job.Request.RequestID != wantReqID || d.Request.Job.Provider != pc.Pins.Party.PartyID || d.Request.Job.Request.Owner != cfg.Machine.ID {
		return errors.New("decision identity or parties mismatch")
	}
	if wantDigest != "" && compute.JobDigest(d.Request.Job) != wantDigest {
		return errors.New("decision job digest mismatch")
	}
	if wantFence > 0 && d.Fence != wantFence {
		return fmt.Errorf("decision fence %d does not match %d", d.Fence, wantFence)
	}
	if (d.State == compute.Granted || d.State == compute.Running) && (d.Fence <= 0 || d.Expires.IsZero()) {
		return fmt.Errorf("decision state %q missing valid fence or expiry", d.State)
	}
	return nil
}

func buildComputeReportForMCP(ctx context.Context, cfg exchange.Config, pc exchange.PeerConfig, cmdPeer string, d compute.Decision, outDir string) (any, error) {
	if d.State != compute.Released || d.Reason != "" {
		return nil, fmt.Errorf("job %s did not settle cleanly (state=%q reason=%q)", d.Request.Job.Request.RequestID, d.State, d.Reason)
	}
	refs, err := compute.ParseDetachedFiles(d.Request.Job, d.Result, pc.Pins.Builder)
	if err != nil {
		return nil, fmt.Errorf("verify evidence: %w", err)
	}
	var env struct {
		Schema  string               `json:"schema"`
		Receipt compute.BuildReceipt `json:"receipt"`
	}
	if err := json.Unmarshal(d.Result, &env); err != nil {
		return nil, fmt.Errorf("decode evidence envelope: %w", err)
	}
	if env.Schema != compute.DetachedEvidenceSchema {
		rawReport, err := compute.VerifyEvidence(d.Request.Job, d.Result, pc.Pins.Builder)
		if err != nil {
			return nil, fmt.Errorf("verify inline evidence: %w", err)
		}
		var rep any
		if err := json.Unmarshal(rawReport, &rep); err != nil {
			return nil, err
		}
		return rep, nil
	}
	var downloaded []string
	if strings.TrimSpace(outDir) != "" && len(refs) > 0 {
		if downloaded, err = exchange.FetchJobArtifacts(ctx, cfg, cmdPeer, d.Request.Job.Request.RequestID, outDir); err != nil {
			return nil, fmt.Errorf("fetch detached outputs: %w", err)
		}
	}
	resultMap := map[string]any{
		"schema": compute.DetachedEvidenceSchema, "job_digest": compute.JobDigest(d.Request.Job),
		"task_id": d.Request.Job.TaskID, "generation": d.Request.Job.Generation, "request_id": d.Request.Job.Request.RequestID,
		"provider": d.Request.Job.Provider, "profile": d.Request.Job.Profile, "isolation": d.Request.Job.Isolation,
		"dependencies_sha256": env.Receipt.DependenciesSHA256, "wire_bytes": len(d.Result), "files": refs,
	}
	if len(downloaded) > 0 {
		resultMap["downloaded_files"] = downloaded
	}
	return map[string]any{"schema": speculum.AgentReportSchema, "status": speculum.StatusOK, "result": resultMap}, nil
}

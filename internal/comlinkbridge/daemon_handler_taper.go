package comlinkbridge

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// SetOnTaskProgress installs or clears the OpTaskProgress callback on h.
func (h *InboundDaemonHandler) SetOnTaskProgress(fn func(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress)) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	h.onTaskProgress = fn
	h.rcMu.Unlock()
}

// SetOnRemoteTokenUsageDetail installs or clears the split-usage callback for OpWorkReport frames.
func (h *InboundDaemonHandler) SetOnRemoteTokenUsageDetail(fn func(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage)) {
	if h == nil {
		return
	}
	h.rcMu.Lock()
	h.onRemoteTokenUsageDetail = fn
	h.rcMu.Unlock()
}

// NewRemoteMidTaskTaperFunc builds the decoupled swarm.RemoteMidTaskTaperFunc
// callback that dispatches parent-driven mid-task taper commands over fed with
// fail-open semantics (Applied==true ONLY when remote Switched==true and err==nil).
func NewRemoteMidTaskTaperFunc(fed *FederationBridge) swarm.RemoteMidTaskTaperFunc {
	if fed == nil {
		return nil
	}
	return func(ctx context.Context, req swarm.RemoteMidTaskTaperRequest) (swarm.RemoteMidTaskTaperResult, error) {
		reqPolicySHA := req.PolicySHA
		if isBlankSupplied(reqPolicySHA) {
			return swarm.RemoteMidTaskTaperResult{
				Reason:           "policy_sha_invalid",
				IneligibleReason: "policy_sha_invalid",
				MixedChain:       req.MixedChain,
				EligibilityStale: true,
				Applied:          false,
			}, errors.New("comlinkbridge: mid_task_taper policy_sha must not be blank when supplied")
		}
		ack, err := fed.SendMidTaskTaper(ctx, req.Peer, MidTaskTaperRequest{
			SwarmID:          req.SwarmID,
			MemberName:       req.MemberName,
			TaskName:         req.TaskName,
			Action:           req.Action,
			FromModel:        nonEmptyString(req.FromModelEnum, req.FromModelLabel),
			TargetModelEnum:  req.TargetModelEnum,
			TargetModelLabel: req.TargetModelLabel,
			TargetModelAlias: req.TargetModelAlias,
			CheckpointModel:  req.CheckpointModel,
			ClientMessageID:  req.ClientMessageID,
			DecisionID:       req.DecisionID,
			Reason:           req.Reason,
			PolicySHA:        reqPolicySHA,
			ModelAttestation: strings.TrimSpace(req.ModelAttestation),
			IneligibleReason: strings.TrimSpace(req.IneligibleReason),
			ActualEffort:     strings.TrimSpace(req.ActualEffort),
			Generation:       req.Generation,
			Compact:          req.Compact,
			MixedChain:       req.MixedChain,
			EligibilityStale: req.EligibilityStale,
		})
		var stepCount uint32
		if ack.StepCount > 0 {
			stepCount = uint32(ack.StepCount)
		}
		applied := ack.Switched && err == nil
		reason := nonEmptyString(ack.Reason, ack.Error)
		ineligibleReason := strings.TrimSpace(ack.IneligibleReason)
		eligibilityStale := ack.EligibilityStale
		ackPolicySHA := ack.PolicySHA
		if isBlankSupplied(ackPolicySHA) {
			if applied || reqPolicySHA != "" {
				applied = false
				eligibilityStale = true
				if ack.Switched {
					ineligibleReason = "policy_sha_invalid"
					reason = "policy_sha_invalid"
				} else {
					ineligibleReason = nonEmptyString(ineligibleReason, "policy_sha_invalid")
					reason = nonEmptyString(reason, "policy_sha_invalid")
				}
			}
		} else if reqPolicySHA != "" {
			switch {
			case ackPolicySHA == "" && applied:
				applied = false
				eligibilityStale = true
				ineligibleReason = "policy_sha_missing"
				reason = "policy_sha_missing"
			case ackPolicySHA != "" && ackPolicySHA != reqPolicySHA:
				applied = false
				eligibilityStale = true
				if ack.Switched {
					ineligibleReason = "policy_sha_mismatch"
					reason = "policy_sha_mismatch"
				} else {
					ineligibleReason = nonEmptyString(ineligibleReason, "policy_sha_mismatch")
					reason = nonEmptyString(reason, "policy_sha_mismatch")
				}
			}
		}
		return swarm.RemoteMidTaskTaperResult{
			Reason:              reason,
			ActualModelEnum:     ack.AppliedModelEnum,
			ActualModelLabel:    ack.AppliedModelLabel,
			ActualEffort:        strings.TrimSpace(ack.ActualEffort),
			PolicySHA:           ackPolicySHA,
			ModelAttestation:    strings.TrimSpace(ack.ModelAttestation),
			IneligibleReason:    ineligibleReason,
			Usage:               cloneTokenUsage(ack.Usage),
			InterruptOverheadMs: ack.InterruptOverheadMs,
			StepCount:           stepCount,
			Applied:             applied,
			CompactSkipped:      ack.CompactSkipped,
			MixedChain:          ack.MixedChain,
			EligibilityStale:    eligibilityStale,
		}, err
	}
}

func remoteTaskProgressToSwarmSnapshot(peer string, progress RemoteTaskProgress) swarm.RemoteTaskProgressSnapshot {
	snap := swarm.RemoteTaskProgressSnapshot{
		SwarmID:               progress.SwarmID,
		MemberName:            progress.MemberName,
		TaskName:              progress.TaskName,
		ConvID:                progress.CascadeID,
		Peer:                  peer,
		Status:                progress.Status,
		CurrentModelEnum:      progress.CurrentModel,
		LastReplyExcerpt:      progress.LastReplyExcerpt,
		LastError:             progress.LastError,
		PolicySHA:             progress.PolicySHA,
		ModelAttestation:      progress.ModelAttestation,
		IneligibleReason:      progress.IneligibleReason,
		RecentSteps:           slices.Clone(progress.RecentSteps),
		Usage:                 cloneTokenUsage(progress.Usage),
		Generation:            progress.Generation,
		StepCount:             progress.StepCount,
		ReadSteps:             progress.ReadSteps,
		EditSteps:             progress.EditSteps,
		CommandSteps:          progress.CommandSteps,
		MCPSteps:              progress.MCPSteps,
		ErrorSteps:            progress.ErrorSteps,
		RecentErrors:          progress.RecentErrors,
		WaitingStepCount:      progress.WaitingStepCount,
		CheckpointCount:       progress.CheckpointCount,
		LastCheckpointStep:    progress.LastCheckpointStep,
		StepsSinceCheckpoint:  progress.StepsSinceCheckpoint,
		ActiveMutatingTool:    progress.ActiveMutatingTool,
		ActivePlannerResponse: progress.ActivePlannerResponse,
		ReportingWork:         progress.ReportingWork,
		ContractToolCalled:    progress.ContractToolCalled,
		MixedChain:            progress.MixedChain,
		EligibilityStale:      progress.EligibilityStale,
	}
	if progress.ObservedAtUnixMs > 0 {
		snap.ObservedAt = time.UnixMilli(progress.ObservedAtUnixMs).UTC()
	}
	return snap
}

// HandleTaskProgress ingests periodic best-effort OpTaskProgress snapshots from remote
// workers, updates monotonic tree token accounting, forwards progress to the parent
// swarm's dynamic model controller, and invokes any registered OnTaskProgress hook.
func (h *InboundDaemonHandler) HandleTaskProgress(ctx context.Context, meta InboundMessageContext, progress RemoteTaskProgress) {
	if h == nil {
		return
	}
	if h.swarms != nil && progress.SwarmID != "" && progress.MemberName != "" {
		if progress.Usage != nil {
			if usageMap := tokenUsageDetailToMap(progress.Usage); len(usageMap) > 0 {
				h.forwardTokenUsage(meta.PeerNumber, progress.SwarmID, progress.MemberName, usageMap)
			}
		}
		h.swarms.RecordRemoteTaskProgress(remoteTaskProgressToSwarmSnapshot(meta.PeerNumber, progress))
	}
	h.rcMu.RLock()
	fn := h.onTaskProgress
	h.rcMu.RUnlock()
	if fn != nil {
		fn(ctx, meta, progress)
	}
}

// HandleRemoteTokenUsageDetail forwards split TokenUsage counters carried on OpWorkReport frames
// to the parent swarm's dynamic model controller and any registered OnRemoteTokenUsageDetail hook.
func (h *InboundDaemonHandler) HandleRemoteTokenUsageDetail(ctx context.Context, meta InboundMessageContext, swarmID, memberName, taskName string, generation uint64, usage lsclient.TokenUsage) {
	if h == nil {
		return
	}
	if h.swarms != nil && swarmID != "" && memberName != "" {
		uCopy := usage
		h.swarms.RecordRemoteTaskProgress(swarm.RemoteTaskProgressSnapshot{
			SwarmID:    swarmID,
			MemberName: memberName,
			TaskName:   taskName,
			Peer:       meta.PeerNumber,
			Generation: generation,
			Usage:      &uCopy,
		})
	}
	h.rcMu.RLock()
	fn := h.onRemoteTokenUsageDetail
	h.rcMu.RUnlock()
	if fn != nil {
		fn(ctx, meta, swarmID, memberName, taskName, generation, usage)
	}
}

// SendMidTaskTaper dispatches a correlated OpMidTaskTaper command to peerNum through
// the attached FederationBridge with bounded fail-open semantics.
func (h *InboundDaemonHandler) SendMidTaskTaper(ctx context.Context, peerNum string, req MidTaskTaperRequest) (MidTaskTaperAck, error) {
	if h == nil || h.fed == nil {
		return (*PeerSessions)(nil).SendMidTaskTaper(ctx, peerNum, req)
	}
	return h.fed.SendMidTaskTaper(ctx, peerNum, req)
}

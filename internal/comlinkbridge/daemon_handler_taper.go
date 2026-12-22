package comlinkbridge

import (
	"context"
	"slices"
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
			Generation:       req.Generation,
			Compact:          req.Compact,
		})
		var stepCount uint32
		if ack.StepCount > 0 {
			stepCount = uint32(ack.StepCount)
		}
		return swarm.RemoteMidTaskTaperResult{
			Reason:              nonEmptyString(ack.Reason, ack.Error),
			ActualModelEnum:     ack.AppliedModelEnum,
			ActualModelLabel:    ack.AppliedModelLabel,
			Usage:               cloneTokenUsage(ack.Usage),
			InterruptOverheadMs: ack.InterruptOverheadMs,
			StepCount:           stepCount,
			Applied:             ack.Switched && err == nil,
			CompactSkipped:      ack.CompactSkipped,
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

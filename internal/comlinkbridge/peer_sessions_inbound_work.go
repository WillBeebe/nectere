package comlinkbridge

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/portusfetch"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (f *PeerSessions) resolveAuthorizedStreamLocked(peerNum string, op remoteOpMessage) (swarmID, memberName string, ok bool) {
	c := f.circuits[peerNum]
	if c == nil {
		return "", "", false
	}
	authSet := f.authorizedStreams[peerNum]
	if op.SwarmID != "" && op.MemberName != "" {
		sk := streamKey{SwarmID: op.SwarmID, MemberName: normalizeMember(op.MemberName)}
		if _, authorized := authSet[sk]; authorized {
			return sk.SwarmID, sk.MemberName, true
		}
		return "", "", false
	}
	// Legacy v1 compatibility: omit swarm_id/member_name only when the circuit hosts exactly 1 authorized stream.
	if len(c.streams) == 1 {
		for sk := range c.streams {
			if op.SwarmID != "" && op.SwarmID != sk.SwarmID {
				return "", "", false
			}
			if op.MemberName != "" && normalizeMember(op.MemberName) != sk.MemberName {
				return "", "", false
			}
			if _, authorized := authSet[sk]; authorized {
				return sk.SwarmID, sk.MemberName, true
			}
		}
	}
	return "", "", false
}

func (f *PeerSessions) notePeerGitRefFetchFailure(peerNum, swarmID, memberName, taskName, source string) {
	if f == nil || strings.TrimSpace(peerNum) == "" {
		return
	}
	entered, cd := recordPeerGitRefFetchFailure(peerNum, time.Now())
	f.invalidateGitRefSyncedCommitsForPeer(peerNum)
	if !entered {
		return
	}
	f.persistPeerGitRefCooldown(peerNum)
	log.Printf("[comlinkbridge/federation] peer %.16s reported git_ref fetch failure via %s (swarm=%s member=%s task=%s); suppressing git_ref for peer for %s and falling back to git_bundle",
		peerNum, source, swarmID, memberName, taskName, cd.Round(time.Second))
	f.mu.Lock()
	f.publishPeerDirSnapshotLocked()
	f.mu.Unlock()
}

func peerGitRefProbeKey(swarmID, memberName string) string {
	return swarmID + "\x00" + normalizeMember(memberName)
}

// notePeerGitRefReportOK clears a half-open git_ref cooldown when the probe holder
// reports without a git_ref fetch failure.
func (f *PeerSessions) notePeerGitRefReportOK(peerNum, swarmID, memberName string) {
	if f == nil || !notePeerGitRefProbeSuccess(peerNum, peerGitRefProbeKey(swarmID, memberName)) {
		return
	}
	log.Printf("[comlinkbridge/federation] peer %.16s git_ref probe succeeded (swarm=%s member=%s); re-enabling git_ref", peerNum, swarmID, memberName)
	f.persistPeerGitRefCooldown(peerNum)
	f.mu.Lock()
	f.publishPeerDirSnapshotLocked()
	f.mu.Unlock()
}

// persistPeerGitRefCooldown point-persists peerNum's circuit so the git_ref cooldown
// survives restarts.
func (f *PeerSessions) persistPeerGitRefCooldown(peerNum string) {
	f.mu.lockInternal()
	c := f.circuits[peerNum]
	if c == nil || c.state == CircuitClosed || !f.persistence.enabled() {
		f.mu.unlockInternal()
		return
	}
	pc := persistedCircuitLocked(c)
	seq := f.persistence.nextRevision()
	f.mu.unlockInternal()
	f.persistCircuitPointOrSnapshot(pc, false, persistedFederationState{}, seq)
}

func (f *PeerSessions) handleWorkReport(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	// OpWorkReport never supplies or mutates compute exchange quotes (authenticated
	// host_hello / host_capacity / host_heartbeat carry quotes). Strip ComputeQuote
	// immediately so neither direct nor queued/replayed WorkReports can inject or
	// overwrite a compute quote, while keeping ordinary non-compute stats compatible.
	if op.Capacity != nil && op.Capacity.ComputeQuote != nil {
		capNoQuote := cloneHostCapacity(*op.Capacity)
		capNoQuote.ComputeQuote = nil
		op.Capacity = &capNoQuote
	}
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	if !authorized {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized work_report from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	initCircuit := f.circuits[peerNum]
	initCallValid := callID != "" && initCircuit != nil && initCircuit.callID == callID && f.callToPeer[callID] == peerNum
	content := op.Content
	if op.ArtifactPacketRef != nil && content == "" {
		pktRef := *op.ArtifactPacketRef
		wantSHA := strings.TrimSpace(op.ArtifactSHA256)
		f.mu.Unlock()
		verified, vErr := f.fetchVerifiedInboundArtifact(ctx, peerNum, pktRef, wantSHA)
		if vErr != nil {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			log.Printf("[comlinkbridge/federation] rejected work_report packet_mesh artifact from %.16s (swarm=%s task=%s): %v", peerNum, swarmID, op.TaskName, vErr)
			return
		}
		content = string(verified.Payload)
		f.mu.Lock()
		if f.closed || f.circuits[peerNum] == nil {
			f.mu.Unlock()
			return
		}
	}
	var artXferKey string
	if op.ArtifactTransferID != "" && content == "" {
		artXferKey = scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[artXferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected work_report artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			content = string(xfer.data)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[artXferKey] = append(f.pendingXferOps[artXferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	var wantsPortusPull bool
	var portusSHA string
	var portusSize int64
	if op.ArtifactPull || (content == "" && op.ArtifactTransferID == "" && op.ArtifactPacketRef == nil && op.SignedWorkReport != nil) {
		curPortusCircuit := f.circuits[peerNum]
		if (op.ArtifactPull && (op.ArtifactTransferID != "" || op.ArtifactPacketRef != nil)) ||
			op.SignedWorkReport == nil || curPortusCircuit == nil || !curPortusCircuit.helloVerified || curPortusCircuit.peerPub == nil {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			log.Printf("[comlinkbridge/federation] rejected unsigned/unverified work_report portus pull from %.16s (swarm=%s task=%s)", peerNum, swarmID, op.TaskName)
			return
		}
		peerPub := *curPortusCircuit.peerPub
		peerPub.Signing = slices.Clone(curPortusCircuit.peerPub.Signing)
		peerPub.Encryption = slices.Clone(curPortusCircuit.peerPub.Encryption)
		vSHA, vSize, vErr := VerifySignedWorkReportArtifact(op.SignedWorkReport, peerPub, swarmID, memberName, op.TaskName, op.Generation, op.Slot, f.maxTransferBytes)
		if vErr != nil {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			log.Printf("[comlinkbridge/federation] rejected work_report signed manifest from %.16s (swarm=%s task=%s): %v", peerNum, swarmID, op.TaskName, vErr)
			return
		}
		if wireSHA := strings.TrimSpace(op.ArtifactSHA256); wireSHA != "" && !portusfetch.DigestEqual(wireSHA, vSHA) {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			log.Printf("[comlinkbridge/federation] rejected work_report portus digest mismatch from %.16s: wire=%s manifest=%s", peerNum, wireSHA, vSHA)
			return
		}
		wantsPortusPull = true
		portusSHA = vSHA
		portusSize = vSize
	}
	var csXferKey string
	var csSpec *CodeSyncSpec
	var onCodeSync func(context.Context, InboundMessageContext, string, string, string, int, *CodeSyncSpec) error
	if op.CodeSync != nil && op.CodeSync.Mode != "" && op.CodeSync.Mode != CodeSyncModeNone {
		if op.CodeSync.TransferID != "" {
			csXferKey = scopedTransferKey(peerNum, op.CodeSync.TransferID)
			csXfer, ok := f.completedXfers[csXferKey]
			if !ok {
				queuedOp := op
				queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
				f.pendingXferOps[csXferKey] = append(f.pendingXferOps[csXferKey], pendingTransferOp{
					peerNumber: peerNum,
					callID:     callID,
					op:         queuedOp,
					receivedAt: time.Now(),
				})
				f.mu.Unlock()
				return
			}
			if csXfer.memberName != "" && csXfer.memberName != memberName {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
				log.Printf("[comlinkbridge/federation] rejected work_report cross-member code_sync transfer from %.16s (report=%s transfer=%s)", peerNum, memberName, csXfer.memberName)
				return
			}
			if err := verifyCompletedCodeSyncTransfer(csXfer, op.CodeSyncSHA256); err != nil {
				f.dropCompletedTransferIfOwnedLocked(csXferKey, memberName)
				f.dropCompletedTransferIfOwnedLocked(artXferKey, memberName)
				f.mu.Unlock()
				if errors.Is(err, ErrInvalidChunk) {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
				} else {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				}
				log.Printf("[comlinkbridge/federation] rejected work_report code_sync transfer from %.16s (task=%s): %v", peerNum, op.TaskName, err)
				return
			}
		}
		cp := *op.CodeSync
		csSpec = &cp
		onCodeSync = f.hooks.OnWorkReportCodeSync
	}
	if artXferKey != "" {
		f.dropCompletedTransferIfOwnedLocked(artXferKey, memberName)
	}
	var pinnedCSKey string
	if csXferKey != "" {
		if onCodeSync == nil {
			f.dropCompletedTransferIfOwnedLocked(csXferKey, memberName)
		} else if ent := f.completedXfers[csXferKey]; ent != nil {
			ent.pinned++
			pinnedCSKey = csXferKey
		}
	}
	var capSnap *HostCapacity
	var onCap func(context.Context, string, HostCapacity)
	var onTokenUsage func(context.Context, InboundMessageContext, string, string, map[string]uint64)
	var onTokenUsageDetail func(context.Context, InboundMessageContext, string, string, string, uint64, lsclient.TokenUsage)
	var tokenUsage map[string]uint64
	var usageDetail *lsclient.TokenUsage
	curCircuit := f.circuits[peerNum]
	originCallValid := initCallValid && callID != "" && curCircuit != nil && curCircuit.callID == callID && f.callToPeer[callID] == peerNum
	if op.Capacity != nil && originCallValid {
		cp := cloneHostCapacity(*op.Capacity)
		cp.ComputeQuote = nil
		capSnap = &cp
		onCap = f.hooks.OnHostCapacity
		if len(cp.TokenUsage) > 0 {
			tokenUsage = cp.TokenUsage
		}
	}
	if len(op.TokenUsage) > 0 {
		merged := make(map[string]uint64, len(tokenUsage)+len(op.TokenUsage))
		for k, v := range tokenUsage {
			merged[k] = v
		}
		for k, v := range op.TokenUsage {
			if v > merged[k] {
				merged[k] = v
			}
		}
		tokenUsage = merged
	}
	if op.UsageDetail != nil {
		usageDetail = cloneTokenUsage(op.UsageDetail)
		onTokenUsageDetail = f.hooks.OnRemoteTokenUsageDetail
		if len(tokenUsage) == 0 {
			if fallbackMap := tokenUsageDetailToMap(usageDetail); len(fallbackMap) > 0 {
				tokenUsage = fallbackMap
			}
		}
	}
	if len(tokenUsage) > 0 {
		onTokenUsage = f.hooks.OnRemoteTokenUsage
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	if !f.runWorkReportInbound(ctx, wantsPortusPull, defaultAsyncInboundWorkTimeout, func(runCtx context.Context) {
		if pinnedCSKey != "" {
			defer f.releasePinnedCompletedTransfer(pinnedCSKey, memberName)
		}
		if wantsPortusPull {
			pulled, pErr := f.pullWorkReportArtifactBytes(runCtx, peerNum, swarmID, op.TaskName, op.Slot, portusSHA, portusSize)
			if pErr != nil {
				if csSpec != nil && csSpec.TransferID != "" {
					f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
				}
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected work_report portus pull from %.16s (swarm=%s task=%s): %v", peerNum, swarmID, op.TaskName, pErr)
				return
			}
			content = string(pulled)
		}
		targetTask := op.TaskName
		expectedGen := op.Generation
		if csSpec != nil && onCodeSync != nil {
			var preErr error
			if strings.TrimSpace(content) == "" {
				preErr = errors.New("content is required when reporting work with code_sync")
			} else if op.Attestation != nil && strings.TrimSpace(op.Attestation.MetadataHash) != "" {
				preErr = errors.New("attestation.metadata_hash is server-computed and cannot be supplied by caller")
			} else if !isValidRemoteWorkOutcome(op.Outcome) {
				preErr = fmt.Errorf("invalid work outcome %q", op.Outcome)
			}
			var canonicalTask string
			var liveGen uint64
			if preErr == nil {
				canonicalTask, liveGen, preErr = f.authorizeWorkReportCodeSync(swarmID, memberName, op.TaskName, op.Generation, csSpec)
			}
			if preErr != nil {
				if csSpec.TransferID != "" {
					f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
				}
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
				log.Printf("[comlinkbridge/federation] rejected unauthorized/stale work_report code_sync from %.16s (%s/%s wire_gen=%d): %v",
					peerNum, memberName, op.TaskName, op.Generation, preErr)
				return
			}
			targetTask = canonicalTask
			expectedGen = liveGen
			if err := onCodeSync(runCtx, meta, swarmID, memberName, canonicalTask, int(liveGen), csSpec); err != nil {
				if csSpec.TransferID != "" {
					f.dropCompletedTransferIfOwned(peerNum, csSpec.TransferID, memberName)
				}
				log.Printf("[comlinkbridge/federation] OnWorkReportCodeSync(%s/%s gen=%d): %v", memberName, canonicalTask, liveGen, err)
				// Record failed_safely when the coordinator itself is not shutting down so the leased
				// task does not stay wedged active until remoteActiveTimeout after the worker exited.
				if runCtx.Err() == nil {
					failOp := op
					failOp.Outcome = nex.WorkFailedSafely
					failOp.Summary = fmt.Sprintf("apply reverse work_report code_sync failed: %s", err.Error())
					if len(failOp.Summary) > 300 {
						failOp.Summary = failOp.Summary[:300]
					}
					failContent := fmt.Sprintf("apply reverse work_report code_sync failed for %s/%s gen=%d: %v", memberName, canonicalTask, expectedGen, err)
					if f.operations.submitWorkReport(swarmID, memberName, targetTask, failContent, failOp, expectedGen) {
						f.mu.lockInternal()
						clearedRecs := f.operations.completeDispatches(swarmID, memberName, expectedGen, op.TaskName, targetTask)
						var snap persistedFederationState
						var seq uint64
						if len(clearedRecs) > 0 {
							snap, seq = f.buildPersistSnapshotLocked()
						}
						f.mu.unlockInternal()
						if len(clearedRecs) == 1 {
							f.persistDispatchPointOrSnapshot(clearedRecs[0], true, snap, seq)
						} else if len(clearedRecs) > 1 {
							f.persistSnapshot(snap, seq)
						}
					}
				}
				return
			}
		}

		var capApplied bool
		if (capSnap != nil || op.AcceptsSelf != nil) && originCallValid {
			wrNow := f.computeNow()
			f.mu.Lock()
			c := f.circuits[peerNum]
			if c != nil && c.callID == callID && f.callToPeer[callID] == peerNum {
				if op.AcceptsSelf != nil {
					c.peerAcceptsSelfKnown = true
					c.peerAcceptsSelf = *op.AcceptsSelf
				} else if capSnap != nil && capSnap.AcceptsSelf {
					c.peerAcceptsSelfKnown = true
					c.peerAcceptsSelf = true
				}
				if capSnap != nil {
					prevCap := cloneHostCapacity(c.capacity)
					incoming := cloneHostCapacity(*capSnap)
					if !prevCap.UpdatedAt.IsZero() && !incoming.UpdatedAt.IsZero() && incoming.UpdatedAt.Before(prevCap.UpdatedAt) {
						// Ignore older/delayed same-call capacity snapshot without
						// mutating c.capacity or c.computeQuoteUpdatedAt.
					} else {
						// Preserve any existing live (non-expired, non-stale) compute quote;
						// WorkReport only updates ordinary non-compute host capacity stats.
						f.applyIncomingComputeQuoteLocked(c, peerNum, callID, &incoming, wrNow, false)
						if c.hasCapacitySample {
							applyCapacityEMA(&incoming, prevCap)
						}
						if incoming.RTTMs == 0 {
							incoming.RTTMs = prevCap.RTTMs
						}
						if c.peerAcceptsSelfKnown {
							incoming.AcceptsSelf = c.peerAcceptsSelf
						}
						incoming.UpdatedAt = wrNow
						c.capacity = incoming
						c.hasCapacitySample = true
						cp := cloneHostCapacity(c.capacity)
						cp.ComputeQuote = nil
						capSnap = &cp
						capApplied = true
					}
				} else if c.peerAcceptsSelfKnown {
					c.capacity.AcceptsSelf = c.peerAcceptsSelf
				}
			}
			f.mu.Unlock()
		}
		if capApplied && onCap != nil && capSnap != nil {
			onCap(runCtx, peerNum, *capSnap)
		}
		if onTokenUsage != nil && len(tokenUsage) > 0 {
			onTokenUsage(runCtx, meta, swarmID, memberName, tokenUsage)
		}
		if onTokenUsageDetail != nil && usageDetail != nil {
			onTokenUsageDetail(runCtx, meta, swarmID, memberName, targetTask, expectedGen, *usageDetail)
		}
		if op.Outcome == nex.WorkFailedSafely && (isPeerGitRefFetchFailureText(op.Summary) || isPeerGitRefFetchFailureText(content)) {
			f.notePeerGitRefFetchFailure(peerNum, swarmID, memberName, targetTask, "work_report")
		} else {
			f.notePeerGitRefReportOK(peerNum, swarmID, memberName)
		}
		submitted := f.operations.submitWorkReport(swarmID, memberName, targetTask, content, op, expectedGen)
		if submitted {
			f.mu.lockInternal()
			clearedRecs := f.operations.completeDispatches(swarmID, memberName, expectedGen, op.TaskName, targetTask)
			var snap persistedFederationState
			var seq uint64
			if len(clearedRecs) > 0 {
				snap, seq = f.buildPersistSnapshotLocked()
			}
			f.mu.unlockInternal()
			if len(clearedRecs) == 1 {
				f.persistDispatchPointOrSnapshot(clearedRecs[0], true, snap, seq)
			} else if len(clearedRecs) > 1 {
				f.persistSnapshot(snap, seq)
			}
		}
	}) && pinnedCSKey != "" {
		f.releasePinnedCompletedTransfer(pinnedCSKey, memberName)
	}
}

func (f *PeerSessions) handleWitnessReview(ctx context.Context, peerNum, _ string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	f.mu.Unlock()
	if !authorized {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized witness_review from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	f.runAsyncInbound(ctx, asyncInboundWitnessReview, defaultAsyncInboundReviewTimeout, func(runCtx context.Context) {
		if op.ArtifactPacketRef != nil && strings.TrimSpace(op.Assessment) == "" {
			verified, err := f.fetchVerifiedInboundArtifact(runCtx, peerNum, *op.ArtifactPacketRef, op.ArtifactSHA256)
			if err != nil {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected witness_review packet_mesh artifact from %.16s (swarm=%s task=%s): %v", peerNum, swarmID, op.TaskName, err)
				return
			}
			op.Assessment = string(verified.Payload)
		}
		if op.Dissent && isPeerGitRefFetchFailureText(op.Assessment) {
			f.notePeerGitRefFetchFailure(peerNum, swarmID, memberName, op.TaskName, "witness_review")
		} else {
			f.notePeerGitRefReportOK(peerNum, swarmID, memberName)
		}
		f.operations.submitWitnessReview(swarmID, memberName, op)
	})
}

func (f *PeerSessions) handleAccordVoteSubmit(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	swarmID, memberName, authorized := f.resolveAuthorizedStreamLocked(peerNum, op)
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hook := f.hooks.OnAccordVoteSubmit
	f.mu.Unlock()
	if !authorized {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/federation] rejected unauthorized accord_vote_submit from %.16s for (%q, %q)", peerNum, op.SwarmID, op.MemberName)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		return
	}
	if hook != nil {
		if err := hook(ctx, meta, swarmID, memberName, op.GateID, op.OptionID, op.Rationale, op.Payload); err != nil {
			log.Printf("[comlinkbridge/federation] OnAccordVoteSubmit(%s/%s): %v", memberName, op.GateID, err)
		}
	}
}

func (f *PeerSessions) handleInboundParentOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	pin, allowed := f.allowedParents[peerNum]
	c := f.circuits[peerNum]
	if !allowed || c == nil {
		f.mu.Unlock()
		if !allowed {
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		}
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if pin != "" && (!c.helloVerified || c.peerPubID != pin) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if (op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpChildSwarmPrune) && c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on v1 circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	if op.NectereOp == OpChildSwarmDispatch || op.NectereOp == OpTaskDispatch || op.NectereOp == OpReviewRequest {
		for _, csReq := range collectInboundCodeSyncTransfers(op) {
			xferKey := scopedTransferKey(peerNum, csReq.transferID)
			csXfer, ok := f.completedXfers[xferKey]
			if !ok {
				queuedOp := op
				queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
				f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
					peerNumber: peerNum,
					callID:     callID,
					op:         queuedOp,
					receivedAt: time.Now(),
				})
				f.mu.Unlock()
				return
			}
			if err := verifyCompletedCodeSyncTransfer(csXfer, csReq.wantSHA); err != nil {
				delete(f.completedXfers, xferKey)
				f.mu.Unlock()
				if errors.Is(err, ErrInvalidChunk) {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
				} else {
					telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				}
				log.Printf("[comlinkbridge/federation] rejected %s code_sync transfer from %.16s: %v", op.NectereOp, peerNum, err)
				return
			}
		}
	}
	if op.NectereOp == OpReviewRequest && op.ArtifactTransferID != "" && op.ArtifactPreview == "" {
		xferKey := scopedTransferKey(peerNum, op.ArtifactTransferID)
		if xfer, ok := f.completedXfers[xferKey]; ok {
			if op.ArtifactSHA256 != "" && xfer.sha256Hex != op.ArtifactSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected review_request artifact digest mismatch from %.16s: got %s want %s", peerNum, xfer.sha256Hex, op.ArtifactSHA256)
				return
			}
			op.ArtifactPreview = string(xfer.data)
			delete(f.completedXfers, xferKey)
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[xferKey] = append(f.pendingXferOps[xferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	hooks := f.hooks
	f.mu.Unlock()

	switch op.NectereOp {
	case OpTaskDispatchBatch:
		for _, subOp := range op.BatchOps {
			subOp.NectereOp = OpTaskDispatch
			if subOp.ProtoVersion == 0 {
				subOp.ProtoVersion = op.ProtoVersion
			}
			f.handleInboundParentOp(ctx, peerNum, callID, subOp)
		}
	case OpTaskDispatch:
		if hooks.OnTaskDispatch != nil {
			if err := hooks.OnTaskDispatch(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnTaskDispatch(peer=%.16s swarm=%s member=%s task=%s): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		}
	case OpReviewRequest:
		if hooks.OnReviewRequest != nil {
			if err := hooks.OnReviewRequest(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnReviewRequest(peer=%.16s swarm=%s member=%s task=%s): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, err)
			}
		}
	case OpTaskCancel:
		if hooks.OnTaskCancel != nil {
			if err := hooks.OnTaskCancel(ctx, meta, op); err != nil {
				log.Printf("[comlinkbridge/federation] OnTaskCancel(peer=%.16s swarm=%s member=%s task=%s gen=%d): %v", peerNum, op.SwarmID, op.MemberName, op.TaskName, op.Generation, err)
			}
		}
	case OpChildSwarmDispatch:
		if hooks.OnChildSwarmDispatch != nil {
			if err := hooks.OnChildSwarmDispatch(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.DelegationGrantRaw, op.BlackboardSeedRaw, op.CodeSync); err != nil {
				log.Printf("[comlinkbridge/federation] OnChildSwarmDispatch(peer=%.16s swarm=%s child=%s): %v", peerNum, op.SwarmID, op.ChildSwarmID, err)
			}
		}
	case OpChildSwarmPrune:
		if hooks.OnChildSwarmPrune != nil {
			if err := hooks.OnChildSwarmPrune(ctx, meta, op.SwarmID, op.ChildSwarmID, op.Reason); err != nil {
				log.Printf("[comlinkbridge/federation] OnChildSwarmPrune(peer=%.16s swarm=%s child=%s): %v", peerNum, op.SwarmID, op.ChildSwarmID, err)
			}
		}
	case OpAccordVoteRequest:
		if hooks.OnAccordVoteRequest != nil {
			if err := hooks.OnAccordVoteRequest(ctx, meta, op.SwarmID, op.MemberName, op.GateID, op.Payload); err != nil {
				log.Printf("[comlinkbridge/federation] OnAccordVoteRequest(peer=%.16s swarm=%s member=%s gate=%s): %v", peerNum, op.SwarmID, op.MemberName, op.GateID, err)
			}
		}
	case OpBoardDelta:
		if hooks.OnBoardDelta != nil {
			if err := hooks.OnBoardDelta(ctx, meta, op.SwarmID, op.BoardDelta); err != nil {
				log.Printf("[comlinkbridge/federation] OnBoardDelta(peer=%.16s swarm=%s): %v", peerNum, op.SwarmID, err)
			}
		}
	}
}

func (f *PeerSessions) handleBlackboardPromote(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if c.protoVersion != ComlinkProtoV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on protoVersion=%d circuit %.16s", op.NectereOp, c.protoVersion, peerNum)
		return
	}
	pin, allowedParent := f.allowedParents[peerNum]
	wkPin, allowedWorker := f.allowedWorkers[peerNum]
	if c.inbound && !allowedParent && !allowedWorker {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if (pin != "" && (!c.helloVerified || c.peerPubID != pin)) || (wkPin != "" && (!c.helloVerified || c.peerPubID != wkPin)) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	meta.ChildSwarmID = op.ChildSwarmID
	hook := f.hooks.OnBlackboardPromote
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, meta, op.SwarmID, op.BlackboardEntryRaw); err != nil {
			log.Printf("[comlinkbridge/federation] OnBlackboardPromote(%s): %v", op.SwarmID, err)
		}
	}
}

func (f *PeerSessions) handleChildRollupReturn(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return
	}
	if c.protoVersion != ComlinkProtoV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		log.Printf("[comlinkbridge/federation] rejected v2-only op %s on protoVersion=%d circuit %.16s", op.NectereOp, c.protoVersion, peerNum)
		return
	}
	pin, allowedParent := f.allowedParents[peerNum]
	wkPin, allowedWorker := f.allowedWorkers[peerNum]
	if c.inbound && !allowedParent && !allowedWorker {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
		log.Printf("[comlinkbridge/federation] rejected inbound %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
		return
	}
	if (pin != "" && (!c.helloVerified || c.peerPubID != pin)) || (wkPin != "" && (!c.helloVerified || c.peerPubID != wkPin)) {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
		log.Printf("[comlinkbridge/federation] rejected %s from peer %.16s lacking verified Ed25519 key pin", op.NectereOp, peerNum)
		return
	}
	if f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	var archiveBytes []byte
	var archiveXferKey string
	if op.ProofArchiveTransferID != "" {
		archiveXferKey = scopedTransferKey(peerNum, op.ProofArchiveTransferID)
		if xfer, ok := f.completedXfers[archiveXferKey]; ok {
			if op.ProofArchiveSHA256 != "" && xfer.sha256Hex != op.ProofArchiveSHA256 {
				f.mu.Unlock()
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
				log.Printf("[comlinkbridge/federation] rejected child_rollup_return archive digest mismatch from %.16s", peerNum)
				return
			}
			archiveBytes = xfer.data
		} else {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[archiveXferKey] = append(f.pendingXferOps[archiveXferKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	if op.CodeSync != nil && op.CodeSync.TransferID != "" {
		csKey := scopedTransferKey(peerNum, op.CodeSync.TransferID)
		if _, ok := f.completedXfers[csKey]; !ok {
			queuedOp := op
			queuedOp.MsgID = "" // already deduplicated on initial authorized arrival
			f.pendingXferOps[csKey] = append(f.pendingXferOps[csKey], pendingTransferOp{
				peerNumber: peerNum,
				callID:     callID,
				op:         queuedOp,
				receivedAt: time.Now(),
			})
			f.mu.Unlock()
			return
		}
	}
	if archiveXferKey != "" {
		delete(f.completedXfers, archiveXferKey)
	}
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	meta.ChildSwarmID = op.ChildSwarmID
	meta.ProofArchiveSHA256 = op.ProofArchiveSHA256
	hook := f.hooks.OnChildRollupReturn
	f.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, meta, op.SwarmID, op.ParentTaskName, op.ChildSwarmID, op.RollupRaw, archiveBytes, op.CodeSync); err != nil {
			log.Printf("[comlinkbridge/federation] OnChildRollupReturn(%s): %v", op.ChildSwarmID, err)
		} else if err := f.operations.acknowledgeRemoteChild(peerNum, op.SwarmID, op.ChildSwarmID, op.RollupRaw); err != nil {
			log.Printf("[comlinkbridge/federation] child receipt journal: %v", err)
		}
	}
}

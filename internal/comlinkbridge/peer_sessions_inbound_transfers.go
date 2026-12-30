package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func (f *PeerSessions) handleInboundPacketOp(ctx context.Context, peerNum, callID, rawText string, op remoteOpMessage) {
	router := f.PacketRouter()
	if router == nil {
		return
	}
	env, err := UnmarshalPacketEnvelope([]byte(rawText))
	if err != nil {
		telemetry.Default().Comlink.ObserveSentinelError(disconnectReasonMalformedJSON)
		log.Printf("[comlinkbridge/federation] rejected invalid packet op %q from %.16s: %v", op.NectereOp, peerNum, err)
		return
	}

	laneIdx := 0
	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil && cur.dataLaneByCall != nil {
		if lane := cur.dataLaneByCall[callID]; lane != nil {
			for idx, cand := range cur.dataLanes {
				if cand == lane {
					laneIdx = idx
					break
				}
			}
		}
	}
	f.mu.Unlock()

	msgID := env.MsgID
	if msgID == "" {
		msgID = op.MsgID
	}
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: peerNum,
		FromPeer:   peerNum,
		Lane:       laneIdx,
		HopTTL:     DefaultMeshHopTTL,
		HopCount:   0,
		RoutePath:  []string{peerNum},
	}
	router.HandleDelivery(ctx, MeshPacketDelivery{
		FromPeer:   peerNum,
		Lane:       laneIdx,
		ReceivedAt: time.Now().UTC(),
		Frame:      frame,
	})
}

func (f *PeerSessions) handleRepoSyncProbe(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	f.runAsyncInbound(ctx, asyncInboundRepoProbe, defaultRepoSyncProbeTimeout, func(runCtx context.Context) {
		f.mu.Lock()
		probeWithURIsFn := f.hooks.OnRepoSyncProbeWithURIs
		probeFn := f.hooks.OnRepoSyncProbe
		bootstrapAllowedFn := f.hooks.OnRepoSyncBootstrapAllowed
		client := f.client
		meta := InboundMessageContext{
			PeerNumber:   peerNum,
			ProtoVersion: op.ProtoVersion,
		}
		if c := f.circuits[peerNum]; c != nil && c.helloVerified {
			meta.PeerPubID = c.peerPubID
		}
		f.mu.Unlock()

		var tips []string
		var t []string
		var err error
		if probeWithURIsFn != nil {
			t, err = probeWithURIsFn(runCtx, peerNum, op.RepoFingerprint, op.WorkspaceURIs)
		} else if probeFn != nil {
			t, err = probeFn(runCtx, peerNum, op.RepoFingerprint)
		}
		if err == nil {
			for _, sha := range t {
				if ValidateGitSHA(sha) == nil {
					tips = append(tips, sha)
					if len(tips) >= MaxRepoSyncTipsFromEnv() {
						break
					}
				}
			}
		}
		wantFP := strings.TrimSpace(op.RepoFingerprint)
		repoMissing := err == nil && len(t) == 0 && len(tips) == 0 &&
			ValidateRepoFingerprint(wantFP) == nil &&
			bootstrapAllowedFn != nil && bootstrapAllowedFn(runCtx, meta, wantFP)
		if client == nil {
			return
		}
		resp := remoteOpMessage{
			NectereOp:       OpRepoSyncHeads,
			ProtoVersion:    ComlinkProtoV2,
			MsgID:           newMsgID(),
			RepoFingerprint: op.RepoFingerprint,
			RepoTips:        tips,
			RepoMissing:     repoMissing,
			ProbeID:         op.ProbeID,
		}
		if raw, err := json.Marshal(resp); err == nil {
			_ = f.sendCoordination(runCtx, client, callID, raw)
		}
	})
}

func (f *PeerSessions) handleRepoSyncHeads(op remoteOpMessage) {
	f.handleRepoSyncHeadsFromPeer("", op)
}

func (f *PeerSessions) handleRepoSyncHeadsFromPeer(peerNum string, op remoteOpMessage) {
	var valid []string
	for _, sha := range op.RepoTips {
		if ValidateGitSHA(sha) == nil {
			valid = append(valid, sha)
			if len(valid) >= MaxRepoSyncTipsFromEnv() {
				break
			}
		}
	}
	fp := strings.TrimSpace(op.RepoFingerprint)
	// Only accept an explicit repo_missing from an identified peer with a canonical fingerprint and zero tips.
	res := RepoSyncProbeResult{
		Tips:        valid,
		RepoMissing: peerNum != "" && len(valid) == 0 && op.RepoMissing && ValidateRepoFingerprint(fp) == nil,
	}
	var ch chan RepoSyncProbeResult
	var invalidateSynced bool
	f.mu.Lock()
	if w, ok := f.repoProbes[op.ProbeID]; ok {
		peerMatch := w.peerNum == "" || peerNum == "" || w.peerNum == peerNum
		fpMatch := w.repoFP == "" || fp == w.repoFP
		if peerMatch && fpMatch {
			ch = w.ch
		}
	} else if peerNum != "" && fp != "" {
		cacheKey := peerNum + "\x00" + fp
		if res.RepoMissing {
			delete(f.repoProbeCache, cacheKey)
			invalidateSynced = true
		} else if len(valid) > 0 && f.repoProbeCacheTTL > 0 {
			if f.repoProbeCache == nil {
				f.repoProbeCache = make(map[string]repoProbeCacheEntry)
			}
			f.repoProbeCache[cacheKey] = repoProbeCacheEntry{
				tips:      append([]string(nil), valid...),
				fetchedAt: time.Now(),
			}
		}
	}
	f.mu.Unlock()
	if invalidateSynced {
		f.invalidateSyncedCommitsForPeerRepo(peerNum, fp)
	}
	if ch != nil {
		select {
		case ch <- res:
		default:
		}
	}
}

func (f *PeerSessions) handleArtifactChunk(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.Chunk == nil || f.reassembler == nil {
		return
	}
	ack, data, complete, err := f.reassembler.ReceiveScoped(peerNum, *op.Chunk)
	xferKey := scopedTransferKey(peerNum, op.Chunk.TransferID)
	f.mu.Lock()
	client := f.client
	onComplete := f.hooks.OnTransferComplete
	var pendingOps []pendingTransferOp
	if complete {
		f.completedXfers[xferKey] = &completedTransferEntry{
			kind:       op.Chunk.Kind,
			sha256Hex:  op.Chunk.TotalSHA256,
			memberName: normalizeMember(op.MemberName),
			data:       data,
			receivedAt: time.Now(),
		}
		pendingOps = f.pendingXferOps[xferKey]
		delete(f.pendingXferOps, xferKey)
	}
	f.mu.Unlock()

	if err != nil {
		log.Printf("[comlinkbridge/federation] chunk receive failed peer=%.16s transfer=%s: %v", peerNum, op.Chunk.TransferID, err)
	}
	// Emit OpArtifactAck only on terminal completion or error during normal streaming;
	// emitting per-chunk Missing lists [receivedUpTo..total-1] triggers O(2^N) retransmit
	// storms on large multi-chunk transfers. Resumable missing-chunk ACKs use BuildAckScoped
	// on circuit reconnect/resume.
	if client != nil && (complete || err != nil) {
		ackCallID := callID
		f.mu.Lock()
		if cur := f.circuits[peerNum]; cur != nil {
			if target := f.circuitCallForOpLocked(cur, OpArtifactAck); target != "" {
				ackCallID = target
			}
		}
		f.mu.Unlock()
		ackFrame := remoteOpMessage{
			NectereOp:    OpArtifactAck,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      op.SwarmID,
			MemberName:   op.MemberName,
			TaskName:     op.TaskName,
			Ack:          &ack,
		}
		if raw, mErr := json.Marshal(ackFrame); mErr == nil {
			_ = client.SayFrame(ctx, ackCallID, string(raw))
		}
	}
	if complete {
		if onComplete != nil {
			onComplete(ctx, peerNum, op.Chunk.TransferID, op.Chunk.Kind, op.Chunk.TotalSHA256, data)
		}
		for _, p := range pendingOps {
			switch p.op.NectereOp {
			case OpWorkReport:
				f.handleWorkReport(ctx, p.peerNumber, p.callID, p.op)
			case OpChildRollupReturn:
				f.handleChildRollupReturn(ctx, p.peerNumber, p.callID, p.op)
			case OpReviewRequest, OpChildSwarmDispatch, OpTaskDispatch:
				f.handleInboundParentOp(ctx, p.peerNumber, p.callID, p.op)
			}
		}
	}
}

func (f *PeerSessions) handleArtifactAck(ctx context.Context, peerNum, callID string, op remoteOpMessage) {
	if op.Ack == nil || op.Ack.TransferID == "" {
		return
	}
	f.mu.Lock()
	if cur := f.circuits[peerNum]; cur != nil {
		cur.seenArtifactAck.Store(true)
	}
	f.mu.Unlock()
	if op.Ack.Complete {
		if sum, ok := f.outboundTransfers.Complete(op.Ack.TransferID, peerNum); ok {
			observeChunkTransferTelemetry("outbound", sum.kind, sum.duration, sum.totalBytes, sum.chunkCount, sum.retransmitCount, sum.resumed, true)
		}
		return
	}
	if len(op.Ack.Missing) == 0 {
		if op.Ack.Error != "" {
			if sum, ok := f.outboundTransfers.Complete(op.Ack.TransferID, peerNum); ok {
				observeChunkTransferTelemetry("outbound", sum.kind, sum.duration, sum.totalBytes, sum.chunkCount, sum.retransmitCount, sum.resumed, false)
			}
		}
		return
	}
	frames, swarmID, memberName, taskName, ok := f.outboundTransfers.TakeRetransmitFrames(op.Ack.TransferID, peerNum, op.Ack.ReceivedUpTo, op.Ack.Missing)
	if !ok || len(frames) == 0 {
		return
	}
	f.mu.Lock()
	client := f.client
	closed := f.closed
	if client == nil || closed {
		f.mu.Unlock()
		return
	}
	f.redialWG.Add(1)
	f.mu.Unlock()

	// Stream retransmissions asynchronously so large ACKs never block NextEvent() draining.
	go func() {
		defer f.redialWG.Done()
		rCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		for i := range frames {
			f.mu.Lock()
			isClosed := f.closed
			targetCall := callID
			if cur := f.circuits[peerNum]; cur != nil {
				if resolved := f.circuitCallForOpLocked(cur, OpArtifactChunk); resolved != "" {
					targetCall = resolved
				}
			}
			f.mu.Unlock()
			if isClosed || rCtx.Err() != nil {
				return
			}
			fr := frames[i]
			msg := remoteOpMessage{
				NectereOp:    OpArtifactChunk,
				ProtoVersion: ComlinkProtoV2,
				MsgID:        newMsgID(),
				SwarmID:      swarmID,
				MemberName:   memberName,
				TaskName:     taskName,
				Chunk:        &fr,
			}
			if raw, err := json.Marshal(msg); err == nil {
				if err := client.SayFrame(rCtx, targetCall, string(raw)); err != nil {
					return
				}
			}
		}
	}()
}

func (f *PeerSessions) fetchVerifiedInboundArtifact(ctx context.Context, peerNum string, ref RemoteArtifactPacketRef, expectedSHA string) (VerifiedRemoteArtifactPacket, error) {
	if f == nil {
		return VerifiedRemoteArtifactPacket{}, errors.New("comlinkbridge: nil PeerSessions")
	}
	fetcher := f.PacketMeshFetcher()
	if fetcher == nil {
		return VerifiedRemoteArtifactPacket{}, ErrPacketSpillUnavailable
	}
	expectedPub := f.peerDaemonPublicKey(peerNum)
	verified, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           fetcher,
		Ref:               ref,
		ExpectedAuthorPub: expectedPub,
		MaxBytes:          f.maxTransferBytes,
	})
	if err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if want := strings.TrimSpace(expectedSHA); want != "" && !strings.EqualFold(verified.Ref.TotalSHA256, want) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: artifact digest %s != expected %s", ErrPacketDigest, verified.Ref.TotalSHA256, want)
	}
	return verified, nil
}

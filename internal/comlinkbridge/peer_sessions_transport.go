package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"log"
	"strings"
	"time"
)

// TakeCompletedTransfer atomically retrieves and consumes a completed chunked transfer.
func (f *PeerSessions) TakeCompletedTransfer(peerNumber, transferID string) (kind, sha256Hex string, data []byte, ok bool) {
	if f == nil || transferID == "" {
		return "", "", nil, false
	}
	xferKey := scopedTransferKey(peerNumber, transferID)
	f.mu.Lock()
	defer f.mu.Unlock()
	ent, exists := f.completedXfers[xferKey]
	if !exists || ent == nil {
		return "", "", nil, false
	}
	delete(f.completedXfers, xferKey)
	return ent.kind, ent.sha256Hex, ent.data, true
}

func (f *PeerSessions) dropCompletedTransferIfOwnedLocked(xferKey, memberName string) {
	if xferKey == "" {
		return
	}
	ent, ok := f.completedXfers[xferKey]
	if !ok || ent == nil {
		return
	}
	if ent.memberName == "" || ent.memberName == normalizeMember(memberName) {
		delete(f.completedXfers, xferKey)
	}
}

func (f *PeerSessions) dropCompletedTransferIfOwned(peerNum, transferID, memberName string) {
	if f == nil || transferID == "" {
		return
	}
	xferKey := scopedTransferKey(peerNum, transferID)
	f.mu.Lock()
	f.dropCompletedTransferIfOwnedLocked(xferKey, memberName)
	f.mu.Unlock()
}

func (f *PeerSessions) releasePinnedCompletedTransfer(xferKey, memberName string) {
	if f == nil || xferKey == "" {
		return
	}
	f.mu.Lock()
	if ent, ok := f.completedXfers[xferKey]; ok && ent != nil {
		if ent.pinned > 0 {
			ent.pinned--
		}
		if ent.pinned <= 0 {
			f.dropCompletedTransferIfOwnedLocked(xferKey, memberName)
		}
	}
	f.mu.Unlock()
}

// acquirePeerTransferSlot bounds concurrent outbound chunk transfers per peer so
// high-fanout bursts (e.g. 64 concurrent dispatches) never overflow the receiver's
// 128 MiB ChunkReassembler aggregate budget (preventing LRU thrashing livelocks)
// or pin hundreds of MiB of concurrent frame slices on the sender.
func (f *PeerSessions) acquirePeerTransferSlot(ctx context.Context, peerNumber string) (func(), *hostCircuit, error) {
	if f == nil || peerNumber == "" {
		return func() {}, nil, nil
	}
	f.mu.Lock()
	c := f.circuits[peerNumber]
	var sem chan struct{}
	if c != nil {
		if c.transferSem == nil {
			c.transferSem = make(chan struct{}, MaxConcurrentTransfersPerPeerFromEnv())
		}
		sem = c.transferSem
	}
	f.mu.Unlock()
	if sem == nil {
		return func() {}, c, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case sem <- struct{}{}:
		return func() { <-sem }, c, nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
}

// SendTransfer splits payload into 40 KiB raw (<= 54,616 B base64) chunks and streams
// them via SayFrame one chunk at a time (or queues them ephemerally in memory if
// handshaking/reconnecting, avoiding O(n^2) disk fsyncs), retaining raw payload bytes
// in outboundTransfers for resumable acks.
func (f *PeerSessions) SendTransfer(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte) (string, string, error) {
	return f.sendTransfer(ctx, peerNumber, swarmID, memberName, taskName, kind, payload, true)
}

func (f *PeerSessions) sendTransfer(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte, clonePayload bool) (string, string, error) {
	if !isValidChunkKind(kind) {
		err := fmt.Errorf("%w: unsupported kind %q", ErrInvalidChunk, kind)
		observeChunkSentinel(err)
		return "", "", err
	}
	maxBytes := f.maxTransferBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	if int64(len(payload)) > maxBytes {
		err := fmt.Errorf("%w: %d > %d", ErrTransferTooLarge, len(payload), maxBytes)
		observeChunkSentinel(err)
		return "", "", err
	}

	// Acquire per-peer transfer slot BEFORE allocating chunk buffers or cloning payloads
	// so queued dispatches hold 0 bytes of transfer scratch while waiting.
	releaseSlot, slotCircuit, slotErr := f.acquirePeerTransferSlot(ctx, peerNumber)
	if slotErr != nil {
		return "", "", slotErr
	}
	defer releaseSlot()

	if xferID, shaHex, handled, v2Err := f.trySendTransferV2(ctx, peerNumber, swarmID, memberName, taskName, kind, payload); handled {
		return xferID, shaHex, v2Err
	}

	transferID := "xfer-" + generateRandomHex(12)
	sum := sha256.Sum256(payload)
	totalSHA := hex.EncodeToString(sum[:])
	total := 1
	if len(payload) > 0 {
		total = (len(payload) + ChunkRawBytes - 1) / ChunkRawBytes
	}

	storedPayload := payload
	if clonePayload && len(payload) > 0 {
		storedPayload = bytes.Clone(payload)
	}
	ackCh := make(chan struct{})
	f.outboundTransfers.Put(transferID, &outboundTransfer{
		transferID:  transferID,
		totalSHA256: totalSHA,
		chunkCount:  total,
		peerNumber:  peerNumber,
		swarmID:     swarmID,
		memberName:  memberName,
		taskName:    taskName,
		kind:        kind,
		totalBytes:  int64(len(payload)),
		payload:     storedPayload,
		ackCh:       ackCh,
	})

	f.ensureDualLaneForTransfer(ctx, peerNumber)

	f.mu.Lock()
	c := f.circuits[peerNumber]
	callID := ""
	ctrlCallID := ""
	canSendNow := false
	if c != nil {
		ctrlCallID = c.callID
		callID = f.circuitCallForOpLocked(c, OpArtifactChunk)
		canSendNow = c.answered && c.state == CircuitOnline && c.protoVersion != 0
		if slotCircuit == nil {
			slotCircuit = c
		}
	}
	f.mu.Unlock()

	scratch := acquireChunkDecodeBuf()
	defer releaseChunkDecodeBuf(scratch)
	encodeChunk := func(idx int) ChunkFrame {
		var dataB64 string
		if len(payload) > 0 {
			start := idx * ChunkRawBytes
			part := payload[start:min(start+ChunkRawBytes, len(payload))]
			encLen := base64.StdEncoding.EncodedLen(len(part))
			if encLen <= len(scratch.src) {
				base64.StdEncoding.Encode(scratch.src[:encLen], part)
				dataB64 = string(scratch.src[:encLen])
			} else {
				dataB64 = base64.StdEncoding.EncodeToString(part)
			}
		}
		return ChunkFrame{
			TransferID:  transferID,
			Kind:        kind,
			TotalSHA256: totalSHA,
			Index:       idx,
			Total:       total,
			DataB64:     dataB64,
		}
	}

	if !canSendNow {
		batch := make([]queuedOutbound, 0, total)
		now := time.Now().UTC()
		for i := range total {
			fr := encodeChunk(i)
			msg := remoteOpMessage{
				NectereOp:    OpArtifactChunk,
				ProtoVersion: ComlinkProtoV2,
				MsgID:        newMsgID(),
				SwarmID:      swarmID,
				MemberName:   memberName,
				TaskName:     taskName,
				Chunk:        &fr,
			}
			raw, mErr := json.Marshal(msg)
			if mErr != nil {
				f.outboundTransfers.Delete(transferID)
				return "", "", mErr
			}
			batch = append(batch, queuedOutbound{
				MsgID:      msg.MsgID,
				Op:         msg.NectereOp,
				SwarmID:    swarmID,
				MemberName: memberName,
				TaskName:   taskName,
				FrameJSON:  string(raw),
				EnqueuedAt: now,
				Ephemeral:  true,
			})
		}
		if err := f.enqueueOutboundChunks(peerNumber, batch); err != nil {
			f.outboundTransfers.Delete(transferID)
			observeChunkTransferTelemetry("outbound", kind, 0, int64(len(payload)), total, 0, false, false)
			return "", "", err
		}
		return transferID, totalSHA, nil
	}

	for i := range total {
		fr := encodeChunk(i)
		msg := remoteOpMessage{
			NectereOp:    OpArtifactChunk,
			ProtoVersion: ComlinkProtoV2,
			MsgID:        newMsgID(),
			SwarmID:      swarmID,
			MemberName:   memberName,
			TaskName:     taskName,
			Chunk:        &fr,
		}
		raw, err := json.Marshal(msg)
		if err != nil {
			return "", "", err
		}
		if err := f.sendFrameOrQueue(ctx, peerNumber, callID, msg, raw); err != nil {
			if callID != "" && ctrlCallID != "" && callID != ctrlCallID &&
				(strings.Contains(strings.ToLower(err.Error()), "not answered") || strings.Contains(strings.ToLower(err.Error()), "not_submitted")) {
				log.Printf("[comlinkbridge/federation] dual-lane bulk send failed on %s (%v); failing open to control lane %s for peer %.16s", callID, err, ctrlCallID, peerNumber)
				f.mu.Lock()
				if cur := f.circuits[peerNumber]; cur != nil && cur.bulkCallID == callID {
					cur.bulkAnswered = false
				}
				f.mu.Unlock()
				callID = ctrlCallID
				if retryErr := f.sendFrameOrQueue(ctx, peerNumber, callID, msg, raw); retryErr != nil {
					return "", "", retryErr
				}
				continue
			}
			return "", "", err
		}
	}
	f.outboundTransfers.MarkSendDone(transferID)

	// Closed-loop ACK pacing: once a peer has demonstrated OpArtifactAck support
	// (live Comlink peers), hold our per-peer transfer slot until the receiver confirms
	// reassembly (bounded by defaultOutboundTransferAckPaceTimeout) so concurrent
	// multi-MiB transfers never pile up past the receiver's 128 MiB reassembler cap.
	if slotCircuit != nil && slotCircuit.seenArtifactAck.Load() && total > 1 {
		paceTimer := time.NewTimer(defaultOutboundTransferAckPaceTimeout)
		select {
		case <-ackCh:
			paceTimer.Stop()
		case <-paceTimer.C:
		case <-ctx.Done():
			paceTimer.Stop()
		}
	}
	return transferID, totalSHA, nil
}

// SendRawOp sends an arbitrary v2 remoteOpMessage to peerNum (used by Wave 3 daemon_handler & tests).
func (f *PeerSessions) SendRawOp(ctx context.Context, peer string, op remoteOpMessage) error {
	return f.sendV2RawOp(ctx, peer, op, false)
}

func (f *PeerSessions) resolvePeerCircuit(ctx context.Context, peer string) (string, int, error) {
	if err := f.InitializationError(); err != nil {
		return "", 0, err
	}
	f.mu.Lock()
	client := f.client
	c := f.circuits[peer]
	if c != nil {
		pv := c.protoVersion
		f.mu.Unlock()
		return peer, pv, nil
	}
	f.mu.Unlock()
	if client == nil {
		return "", 0, errors.New("comlink federation bridge unavailable")
	}
	peerNum, err := client.ResolvePeerNumber(ctx, peer)
	if err != nil {
		return "", 0, err
	}
	f.mu.Lock()
	c = f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return "", 0, fmt.Errorf("no comlink circuit for peer %q", peer)
	}
	pv := c.protoVersion
	f.mu.Unlock()
	return peerNum, pv, nil
}

func (f *PeerSessions) sendV2RawOp(ctx context.Context, peer string, op remoteOpMessage, requireV2 bool) error {
	peerNum, _, err := f.resolvePeerCircuit(ctx, peer)
	if err != nil {
		return err
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for peer %q", peer)
	}
	if requireV2 && c.protoVersion == ComlinkProtoV1 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrRemoteParentUnsupported)
		return ErrRemoteParentUnsupported
	}
	callID := c.callID
	canSendNow := c.answered && c.state == CircuitOnline && c.protoVersion != 0 && (!requireV2 || c.protoVersion == ComlinkProtoV2)
	f.mu.Unlock()

	if op.MsgID == "" {
		op.MsgID = newMsgID()
	}
	if op.ProtoVersion == 0 {
		op.ProtoVersion = ComlinkProtoV2
	}
	if mandatoryCoordination(op) {
		// Never enqueue session traffic or replay it on a new call.
		if !canSendNow || !f.fariActive(peerNum, callID) {
			return errFariInactive
		}
		raw, err := json.Marshal(op)
		if err != nil {
			return err
		}
		f.mu.lockInternal()
		client := f.client
		f.mu.unlockInternal()
		if client == nil {
			return errFariInactive
		}
		return f.sendOperation(ctx, client, callID, op, raw)
	}
	op, raw, err := f.prepareDurableOutbound(peerNum, op)
	if err != nil {
		return err
	}
	if ShouldChunkFrame(raw) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		return fmt.Errorf("%w: frame %s size %d exceeds chunk trigger %d (use SendTransfer)", ErrFrameTooLarge, op.NectereOp, len(raw), FrameChunkTriggerBytes)
	}
	if !canSendNow {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    op.SwarmID,
			MemberName: op.MemberName,
			TaskName:   op.TaskName,
			FrameJSON:  string(raw),
		})
	}
	return f.sendFrameOrQueue(ctx, peerNum, callID, op, raw)
}

func (f *PeerSessions) sendFrameOrQueue(ctx context.Context, peerNum, callID string, op remoteOpMessage, raw []byte) error {
	f.mu.Lock()
	client := f.client
	f.mu.Unlock()
	if client == nil || callID == "" {
		return f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    op.SwarmID,
			MemberName: op.MemberName,
			TaskName:   op.TaskName,
			FrameJSON:  string(raw),
			Ephemeral:  op.NectereOp == OpArtifactChunk,
		})
	}
	err := f.sendFrameViaDataLaneOrControl(ctx, client, peerNum, callID, op, raw)
	if err != nil {
		if errors.Is(err, ErrFrameTooLarge) || errors.Is(err, errCoordination) || errors.Is(err, errFariInactive) {
			return err
		}
		if errors.Is(err, ErrRemoteOutcomeUnknown) {
			return err
		}
		// Transient transport error: queue for replay after redial.
		_ = f.enqueueOutboundItem(peerNum, queuedOutbound{
			MsgID:      op.MsgID,
			Op:         op.NectereOp,
			SwarmID:    op.SwarmID,
			MemberName: op.MemberName,
			TaskName:   op.TaskName,
			FrameJSON:  string(raw),
			Ephemeral:  op.NectereOp == OpArtifactChunk,
		})
		return err
	}
	return nil
}

func (f *PeerSessions) enqueueOutboundItem(peerNum string, item queuedOutbound) error {
	var err error
	item, err = f.durableQueuedItem(peerNum, item)
	if err != nil {
		return err
	}
	if f.persistence.journalEnabled() && durableRemoteKind(item.Op) {
		var op remoteOpMessage
		if err := json.Unmarshal([]byte(item.FrameJSON), &op); err != nil {
			return err
		}
		if r, ok := f.persistence.getOperation(op.OperationID); ok {
			if r.Phase == "confirmed" || acceptedRemote(r) {
				return nil
			}
			if r.Phase != "intended" {
				return unknownRemote(r.OperationID, errors.New(r.Reason))
			}
		}
	}

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for peer %.16s", peerNum)
	}
	if item.Op == OpArtifactChunk {
		item.Ephemeral = true
	}
	nonEph, eph := 0, 0
	for _, q := range c.queuedOutbound {
		if item.MsgID != "" && q.MsgID == item.MsgID {
			f.mu.Unlock()
			return nil
		}
		if q.Ephemeral || q.Op == OpArtifactChunk {
			eph++
		} else {
			nonEph++
		}
	}
	if item.Ephemeral {
		if eph >= MaxQueuedChunksPerCircuit {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrOutboundQueueFull)
			return fmt.Errorf("%w: chunk queue cap %d reached for peer %.16s", ErrOutboundQueueFull, MaxQueuedChunksPerCircuit, peerNum)
		}
	} else if nonEph >= MaxQueuedOutboundPerCircuit {
		f.mu.Unlock()
		if err := f.quarantineUnsent(item.FrameJSON, "control queue capacity rejected before attempt"); err != nil {
			return unknownRemote("queue-rejection", err)
		}
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrOutboundQueueFull)
		return fmt.Errorf("%w: control queue cap %d reached for peer %.16s", ErrOutboundQueueFull, MaxQueuedOutboundPerCircuit, peerNum)
	}
	if item.EnqueuedAt.IsZero() {
		item.EnqueuedAt = time.Now().UTC()
	}
	c.queuedOutbound = append(c.queuedOutbound, item)
	if item.Ephemeral {
		// Ephemeral chunk frames are retained in outboundTransfers and excluded from comlink_federation.json.
		f.mu.Unlock()
		return nil
	}
	snap, seq := f.buildPersistSnapshotLocked()
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
	return nil
}

func (f *PeerSessions) enqueueOutboundChunks(peerNum string, items []queuedOutbound) error {
	if len(items) == 0 {
		return nil
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil {
		f.mu.Unlock()
		return fmt.Errorf("no comlink circuit for peer %.16s", peerNum)
	}
	eph := 0
	for _, q := range c.queuedOutbound {
		if q.Ephemeral || q.Op == OpArtifactChunk {
			eph++
		}
	}
	if eph+len(items) > MaxQueuedChunksPerCircuit {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrOutboundQueueFull)
		return fmt.Errorf("%w: chunk queue cap %d exceeded (%d+%d) for peer %.16s", ErrOutboundQueueFull, MaxQueuedChunksPerCircuit, eph, len(items), peerNum)
	}
	c.queuedOutbound = append(c.queuedOutbound, items...)
	f.mu.Unlock()
	return nil
}

func (f *PeerSessions) isDualLaneEnabledLocked() bool {
	return f.dualLane || comlinkDualLaneFromEnv()
}

// DualLaneEnabled reports whether secondary bulk-lane routing is enabled via
// FederationOptions.DualLane or NECTERE_COMLINK_DUAL_LANE=true.
func (f *PeerSessions) DualLaneEnabled() bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	enabled := f.isDualLaneEnabledLocked()
	f.mu.Unlock()
	return enabled
}

// BindBulkCall attaches (or clears when bulkCallID == "") a secondary Comlink callID
// dedicated to bulk OpArtifactChunk / OpArtifactAck traffic when DualLane is enabled.
func (f *PeerSessions) BindBulkCall(peerNumber, bulkCallID string) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge is nil")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if peerNumber == "" {
		return errors.New("comlinkbridge: peer_number is required")
	}
	bulkCallID = strings.TrimSpace(bulkCallID)
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	err := f.bindBulkCallLocked(peerNumber, bulkCallID)
	if err == nil {
		if bulkCallID != "" {
			if c := f.circuits[peerNumber]; c != nil && c.bulkCallID == bulkCallID {
				c.bulkAnswered = true
				closeBulkAnswerChLocked(c)
			}
		}
		f.publishPeerDirSnapshotLocked()
	}
	return err
}

func (f *PeerSessions) bindBulkCallLocked(peerNumber, bulkCallID string) error {
	if f.closed {
		return errors.New("comlinkbridge: federation bridge is closed")
	}
	c := f.circuits[peerNumber]
	if c == nil || c.state == CircuitClosed {
		return fmt.Errorf("comlinkbridge: no active circuit for peer %.16s", peerNumber)
	}
	if bulkCallID != "" {
		if existingPeer, exists := f.callToPeer[bulkCallID]; exists && existingPeer != peerNumber {
			return fmt.Errorf("comlinkbridge: bulk call %q already bound to peer %.16s", bulkCallID, existingPeer)
		}
	}
	if c.bulkCallID != "" && c.bulkCallID != bulkCallID {
		delete(f.callToPeer, c.bulkCallID)
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
	}
	if bulkCallID == c.callID {
		c.bulkCallID = ""
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
		return nil
	}
	c.bulkCallID = bulkCallID
	if bulkCallID != "" {
		f.callToPeer[bulkCallID] = peerNumber
		c.bulkDropAt = time.Time{}
	} else {
		c.bulkInbound = false
		c.bulkAnswered = false
		c.bulkConfirmed = false
		closeBulkAnswerChLocked(c)
	}
	return nil
}

// EnsureDualLaneBulkCall ensures a secondary bulk callID is bound for peerNumber when
// DualLane is enabled (via FederationOptions.DualLane or NECTERE_COMLINK_DUAL_LANE=true).
// Fails closed on empty/missing/unverified circuits and fails open to the primary control
// lane callID when DualLane is disabled, protocol is v1, or dialing the bulk lane fails.
func (f *PeerSessions) EnsureDualLaneBulkCall(ctx context.Context, peerNumber string) (string, error) {
	if f == nil {
		return "", errors.New("comlinkbridge: federation bridge is nil")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if peerNumber == "" {
		return "", errors.New("comlinkbridge: peer_number is required")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	f.mu.Lock()
	for {
		if f.closed {
			f.mu.Unlock()
			return "", errors.New("comlinkbridge: federation bridge is closed")
		}
		c := f.circuits[peerNumber]
		if c == nil || c.state == CircuitClosed {
			f.mu.Unlock()
			return "", fmt.Errorf("comlinkbridge: no active circuit for peer %.16s", peerNumber)
		}
		if c.state != CircuitOnline || c.callID == "" {
			state := c.state
			f.mu.Unlock()
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s is not online (state=%s)", peerNumber, state)
		}
		if c.protoVersion == ComlinkProtoV2 && !c.helloVerified {
			f.mu.Unlock()
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s is not verified", peerNumber)
		}
		ctrlCallID := c.callID
		if c.protoVersion == ComlinkProtoV1 || c.dataChannelV2 || !f.isDualLaneEnabledLocked() {
			f.mu.Unlock()
			return ctrlCallID, nil
		}
		if c.peerHelloSeen && !c.peerDualLane {
			// Remote peer completed v2 host_hello with DualLane disabled; fail open to
			// primary control lane without dialing a second call the peer cannot bind as bulk.
			f.mu.Unlock()
			return ctrlCallID, nil
		}
		if c.bulkCallID != "" {
			bulkID := c.bulkCallID
			f.mu.Unlock()
			return bulkID, nil
		}
		if c.bulkDialing && c.bulkDialDone != nil {
			waitCh := c.bulkDialDone
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		client := f.client
		if client == nil {
			f.mu.Unlock()
			return ctrlCallID, nil
		}
		c.bulkDialing = true
		c.earlyBulkAnswerCallID = ""
		closeBulkAnswerChLocked(c)
		c.bulkAnswerCh = make(chan struct{})
		doneCh := make(chan struct{})
		c.bulkDialDone = doneCh
		f.mu.Unlock()

		dialCtx := ctx
		var dialCancel context.CancelFunc
		if _, hasDeadline := dialCtx.Deadline(); !hasDeadline {
			dialCtx, dialCancel = context.WithTimeout(dialCtx, 10*time.Second)
		}
		bulkCallID, dialErr := client.Dial(dialCtx, peerNumber)
		if dialCancel != nil {
			dialCancel()
		}
		bulkCallID = strings.TrimSpace(bulkCallID)

		f.mu.Lock()
		if cur := f.circuits[peerNumber]; cur == c {
			cur.bulkDialing = false
			if cur.bulkDialDone == doneCh {
				cur.bulkDialDone = nil
			}
		}
		cur := f.circuits[peerNumber]
		curOnline := !f.closed && cur != nil && cur.state == CircuitOnline && cur.callID != "" &&
			(cur.protoVersion != ComlinkProtoV2 || cur.helloVerified)
		canBind := curOnline && cur == c && cur.callID == ctrlCallID && cur.protoVersion == ComlinkProtoV2

		if dialErr != nil || bulkCallID == "" {
			fallbackCall := ""
			if curOnline {
				fallbackCall = cur.callID
			}
			f.mu.Unlock()
			close(doneCh)
			if fallbackCall != "" {
				log.Printf("[comlinkbridge/federation] dual-lane bulk dial failed for peer %.16s (%v); failing open to control lane %s", peerNumber, dialErr, fallbackCall)
				return fallbackCall, nil
			}
			if dialErr != nil {
				return "", dialErr
			}
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s closed during bulk dial", peerNumber)
		}

		// If the primary circuit dropped to reconnecting, closed, rotated callID, or
		// lost verification mid-dial, do NOT bind bulkCallID into cur.bulkCallID or
		// f.callToPeer; hang up the orphan call cleanly.
		if !canBind {
			fallbackCall := ""
			if curOnline {
				if cur.bulkCallID != "" {
					fallbackCall = cur.bulkCallID
				} else {
					fallbackCall = cur.callID
				}
			}
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			if fallbackCall != "" {
				return fallbackCall, nil
			}
			return "", fmt.Errorf("comlinkbridge: circuit for peer %.16s changed state during bulk dial", peerNumber)
		}

		// Preserve an existing bulk call bound concurrently while Dial was in flight.
		if cur.bulkCallID != "" && cur.bulkCallID != bulkCallID {
			existingBulk := cur.bulkCallID
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			return existingBulk, nil
		}

		// If DualLane was disabled mid-dial, hang up the unused bulk call and stay on control lane.
		if !f.isDualLaneEnabledLocked() {
			fallbackCall := cur.callID
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			return fallbackCall, nil
		}

		bindErr := f.bindBulkCallLocked(peerNumber, bulkCallID)
		if bindErr != nil {
			fallbackCall := cur.callID
			_, ownedElsewhere := f.callToPeer[bulkCallID]
			f.mu.Unlock()
			close(doneCh)
			if !ownedElsewhere {
				huCtx, huCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = client.Hangup(huCtx, bulkCallID)
				huCancel()
			}
			log.Printf("[comlinkbridge/federation] dual-lane bulk bind failed for peer %.16s (%v); failing open to control lane %s", peerNumber, bindErr, fallbackCall)
			return fallbackCall, nil
		}
		if cur.bulkCallID != "" {
			cur.bulkInbound = false
			cur.bulkConfirmed = false
			if cur.earlyBulkAnswerCallID == cur.bulkCallID || (cur.earlyDataAnswers != nil && cur.earlyDataAnswers[cur.bulkCallID]) {
				cur.bulkAnswered = true
				cur.earlyBulkAnswerCallID = ""
				if cur.earlyDataAnswers != nil {
					delete(cur.earlyDataAnswers, cur.bulkCallID)
				}
				closeBulkAnswerChLocked(cur)
			} else {
				cur.bulkAnswered = false
				if cur.bulkAnswerCh == nil {
					cur.bulkAnswerCh = make(chan struct{})
				}
			}
		}
		bound := cur.bulkCallID
		if bound == "" {
			bound = cur.callID
		}
		f.mu.Unlock()
		close(doneCh)
		return bound, nil
	}
}

func (f *PeerSessions) circuitCallForOpLocked(c *hostCircuit, op string) string {
	if c == nil {
		return ""
	}
	if f.isDualLaneEnabledLocked() && c.bulkCallID != "" && c.bulkAnswered && (op == OpArtifactChunk || op == OpArtifactAck) {
		return c.bulkCallID
	}
	return c.callID
}

// ensureDualLaneForTransfer automatically dials and binds a secondary bulk lane
// on verified v2 DualLane-capable circuits before sending OpArtifactChunk traffic,
// briefly waiting for the peer's answer event (and failing open to the answered
// control lane if the bulk lane has not answered yet).
func (f *PeerSessions) ensureDualLaneForTransfer(ctx context.Context, peerNumber string) {
	if f == nil || peerNumber == "" {
		return
	}
	const (
		bulkAutoCooldown = 5 * time.Second
		bulkAnswerWait   = 1500 * time.Millisecond
	)
	f.mu.Lock()
	c := f.circuits[peerNumber]
	needBulkEnsure := c != nil && c.answered && c.state == CircuitOnline &&
		c.protoVersion == ComlinkProtoV2 && c.helloVerified && !c.dataChannelV2 &&
		f.isDualLaneEnabledLocked() && c.bulkCallID == "" &&
		!(c.peerHelloSeen && !c.peerDualLane) &&
		(c.bulkDropAt.IsZero() || time.Since(c.bulkDropAt) >= bulkAutoCooldown)
	f.mu.Unlock()
	if needBulkEnsure {
		_, _ = f.EnsureDualLaneBulkCall(ctx, peerNumber)
		f.mu.Lock()
		if cur := f.circuits[peerNumber]; cur != nil && cur.bulkCallID == "" && f.isDualLaneEnabledLocked() {
			cur.bulkDropAt = time.Now()
		}
		f.mu.Unlock()
	}
	f.mu.Lock()
	var waitCh chan struct{}
	if cur := f.circuits[peerNumber]; cur != nil && cur.bulkCallID != "" && !cur.bulkAnswered && cur.bulkAnswerCh != nil {
		waitCh = cur.bulkAnswerCh
	}
	f.mu.Unlock()
	if waitCh == nil {
		return
	}
	timer := time.NewTimer(bulkAnswerWait)
	defer timer.Stop()
	select {
	case <-waitCh:
	case <-timer.C:
	case <-ctx.Done():
	}
}

func (f *PeerSessions) flushQueuedItems(ctx context.Context, client Carrier, peerNum, callID string, items []queuedOutbound) {
	if client == nil || callID == "" || len(items) == 0 {
		return
	}
	var needEnsure bool
	for _, q := range items {
		if q.Ephemeral || q.Op == OpArtifactChunk || q.Op == OpArtifactAck {
			needEnsure = true
			break
		}
	}
	if needEnsure {
		f.ensureDualLaneForTransfer(ctx, peerNum)
	}
	bulkCallID := ""
	f.mu.Lock()
	if f.isDualLaneEnabledLocked() {
		if c := f.circuits[peerNum]; c != nil && c.bulkAnswered && !c.dataChannelV2 {
			bulkCallID = c.bulkCallID
		}
	}
	f.mu.Unlock()
	flushedChunk := false
	chunkFailed := false
	for _, q := range prioritizeOutboundQueue(items) {
		targetCall := callID
		if bulkCallID != "" && (q.Ephemeral || q.Op == OpArtifactChunk || q.Op == OpArtifactAck) {
			targetCall = bulkCallID
		}
		var op remoteOpMessage
		_ = json.Unmarshal([]byte(q.FrameJSON), &op)
		if err := f.sendDurableFrame(ctx, client, targetCall, op, []byte(q.FrameJSON)); err != nil {
			if errors.Is(err, ErrRemoteOutcomeUnknown) {
				continue
			}
			if q.Op == OpArtifactChunk {
				chunkFailed = true
			}
			_ = f.enqueueOutboundItem(peerNum, q)
		} else if q.Op == OpArtifactChunk {
			flushedChunk = true
		}
	}
	if flushedChunk && !chunkFailed {
		f.outboundTransfers.MarkPeerSendDone(peerNum)
	}
}

// ProbeRepoHeads sends an on-demand repo_sync_probe for repoFingerprint and awaits
// the peer's repo_sync_heads reply (capped at <= 16 validated commit SHAs).
func (f *PeerSessions) ProbeRepoHeads(ctx context.Context, peerNumber, repoFingerprint string) ([]string, error) {
	return f.ProbeRepoHeadsWithURIs(ctx, peerNumber, repoFingerprint, nil)
}

// ProbeRepoHeadsWithURIs sends an on-demand repo_sync_probe carrying optional
// workspace URI hints (capped at maxProbeWorkspaceURIs) so idle remote workers
// with no active local swarms can locate the matching repository strictly by
// repoFingerprint. Concurrent probes for the same (peerNumber, repoFingerprint)
// coalesce via single-flight and reuse non-empty tips for repoProbeCacheTTL (10s)
// so 30+ parallel dispatches never stampede the peer's control lane or git locks.
func (f *PeerSessions) ProbeRepoHeadsWithURIs(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) ([]string, error) {
	res, err := f.ProbeRepoHeadsStatusWithURIs(ctx, peerNumber, repoFingerprint, workspaceURIs)
	if err != nil {
		return nil, err
	}
	return res.Tips, nil
}

// ProbeRepoHeadsStatusWithURIs sends an on-demand repo_sync_probe carrying optional
// workspace URI hints and returns both validated tips and whether the authenticated
// peer explicitly advertised an authorized cold-bootstrap miss (RepoMissing).
// Explicit misses are never cached as durable facts; instead they invalidate any
// stale positive probe tips and confirmed-commit shortcuts for (peerNumber, repoFingerprint).
func (f *PeerSessions) ProbeRepoHeadsStatusWithURIs(ctx context.Context, peerNumber, repoFingerprint string, workspaceURIs []string) (RepoSyncProbeResult, error) {
	normFP := strings.TrimSpace(repoFingerprint)
	cacheKey := peerNumber + "\x00" + normFP
	var flight *repoProbeFlightEntry
	var isLeader bool

	f.mu.Lock()
	c := f.circuits[peerNumber]
	if c == nil || !c.answered || c.callID == "" {
		f.mu.Unlock()
		return RepoSyncProbeResult{}, fmt.Errorf("comlink peer %.16s not online for repo_sync_probe", peerNumber)
	}
	ttl := f.repoProbeCacheTTL
	if ttl > 0 && normFP != "" {
		if ent, ok := f.repoProbeCache[cacheKey]; ok && len(ent.tips) > 0 && time.Since(ent.fetchedAt) < ttl {
			cached := append([]string(nil), ent.tips...)
			f.mu.Unlock()
			return RepoSyncProbeResult{Tips: cached}, nil
		}
	}
	if normFP != "" {
		if f.repoProbeFlight == nil {
			f.repoProbeFlight = make(map[string]*repoProbeFlightEntry)
		}
		if existing := f.repoProbeFlight[cacheKey]; existing != nil {
			flight = existing
		} else {
			flight = &repoProbeFlightEntry{done: make(chan struct{})}
			f.repoProbeFlight[cacheKey] = flight
			isLeader = true
		}
	}
	callID := c.callID
	client := f.client
	f.mu.Unlock()

	if !isLeader && flight != nil {
		select {
		case <-flight.done:
			if flight.err != nil {
				return RepoSyncProbeResult{}, flight.err
			}
			return RepoSyncProbeResult{
				Tips:        append([]string(nil), flight.res.Tips...),
				RepoMissing: flight.res.RepoMissing,
			}, nil
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) && normFP != "" {
				f.mu.Lock()
				fallback := f.staleRepoProbeTipsLocked(peerNumber, normFP)
				f.mu.Unlock()
				if len(fallback) > 0 {
					return RepoSyncProbeResult{Tips: fallback}, nil
				}
			}
			return RepoSyncProbeResult{}, ctx.Err()
		}
	}

	var uriHints []string
	for _, raw := range workspaceURIs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		uriHints = append(uriHints, raw)
		if len(uriHints) >= maxProbeWorkspaceURIs {
			break
		}
	}

	probeID := "probe-" + generateRandomHex(8)
	ch := make(chan RepoSyncProbeResult, 1)
	f.mu.Lock()
	f.repoProbes[probeID] = repoProbeWaiter{
		peerNum: peerNumber,
		repoFP:  normFP,
		ch:      ch,
	}
	f.mu.Unlock()

	finishFlight := func(res RepoSyncProbeResult, err error) (RepoSyncProbeResult, error) {
		var usedStale bool
		var invalidateSynced bool
		if len(res.Tips) > 0 {
			res.RepoMissing = false
		}
		f.mu.Lock()
		delete(f.repoProbes, probeID)
		if err != nil && errors.Is(err, context.DeadlineExceeded) && normFP != "" {
			if fallback := f.staleRepoProbeTipsLocked(peerNumber, normFP); len(fallback) > 0 {
				log.Printf("[comlinkbridge/federation] repo_sync_probe timed out for peer=%.16s; reusing %d cached tip(s)", peerNumber, len(fallback))
				res = RepoSyncProbeResult{Tips: fallback}
				err = nil
				usedStale = true
			}
		}
		if err == nil && res.RepoMissing && len(res.Tips) == 0 && normFP != "" {
			// Explicit authorized miss: clear stale positive probe tips and do not cache the miss.
			delete(f.repoProbeCache, cacheKey)
			invalidateSynced = true
		} else if err == nil && !usedStale && len(res.Tips) > 0 && normFP != "" && f.repoProbeCacheTTL > 0 {
			if f.repoProbeCache == nil {
				f.repoProbeCache = make(map[string]repoProbeCacheEntry)
			}
			f.repoProbeCache[cacheKey] = repoProbeCacheEntry{
				tips:      append([]string(nil), res.Tips...),
				fetchedAt: time.Now(),
			}
		}
		if isLeader && flight != nil {
			flight.res = RepoSyncProbeResult{
				Tips:        append([]string(nil), res.Tips...),
				RepoMissing: res.RepoMissing,
			}
			flight.err = err
			if f.repoProbeFlight[cacheKey] == flight {
				delete(f.repoProbeFlight, cacheKey)
			}
			close(flight.done)
		}
		f.mu.Unlock()
		if invalidateSynced {
			f.invalidateSyncedCommitsForPeerRepo(peerNumber, normFP)
		}
		if err != nil {
			return RepoSyncProbeResult{}, err
		}
		return RepoSyncProbeResult{
			Tips:        append([]string(nil), res.Tips...),
			RepoMissing: res.RepoMissing,
		}, nil
	}

	msg := remoteOpMessage{
		NectereOp:       OpRepoSyncProbe,
		ProtoVersion:    ComlinkProtoV2,
		MsgID:           newMsgID(),
		RepoFingerprint: repoFingerprint,
		WorkspaceURIs:   uriHints,
		ProbeID:         probeID,
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return finishFlight(RepoSyncProbeResult{}, err)
	}
	if err := f.sendCoordination(ctx, client, callID, raw); err != nil {
		return finishFlight(RepoSyncProbeResult{}, err)
	}

	select {
	case res := <-ch:
		return finishFlight(res, nil)
	case <-ctx.Done():
		return finishFlight(RepoSyncProbeResult{}, ctx.Err())
	}
}

func (f *PeerSessions) staleRepoProbeTipsLocked(peerNumber, repoFingerprint string) []string {
	fp := strings.TrimSpace(repoFingerprint)
	if f.repoProbeCacheTTL <= 0 || fp == "" {
		return nil
	}
	c := f.circuits[peerNumber]
	if c == nil || !c.answered || c.callID == "" {
		return nil
	}
	ent, ok := f.repoProbeCache[peerNumber+"\x00"+fp]
	if !ok || len(ent.tips) == 0 || time.Since(ent.fetchedAt) >= defaultRepoProbeStaleFallbackTTL {
		return nil
	}
	return append([]string(nil), ent.tips...)
}

// SendHeartbeats transmits host_heartbeat pings carrying HostCapacity (and NO repo tips)
// to all online v2 hostCircuits.
func (f *PeerSessions) SendHeartbeats(ctx context.Context) {
	f.mu.Lock()
	client := f.client
	if client == nil || f.closed {
		f.mu.Unlock()
		return
	}
	localCapFn := f.localCapacityFn
	hostLabel := f.hostLabel
	dualLane := f.isDualLaneEnabledLocked()
	type target struct {
		peerNum      string
		callID       string
		protoVersion int
		acceptsSelf  bool
	}
	var targets []target
	var staleDialCalls []string
	now := time.Now().UTC()
	snapDirty := false
	const defaultDialAnswerTimeout = 20 * time.Second
	for peerNum, c := range f.circuits {
		if c.state == CircuitOnline && (c.protoVersion == ComlinkProtoV2 || c.protoVersion == ComlinkProtoV3) && c.callID != "" {
			_, acceptsSelf := f.allowedParents[peerNum]
			targets = append(targets, target{
				peerNum:      peerNum,
				callID:       c.callID,
				protoVersion: c.protoVersion,
				acceptsSelf:  acceptsSelf,
			})
			continue
		}
		if c.state == CircuitDialing && !c.dialing && !c.redialing && c.callID != "" &&
			(!c.inbound || f.isWorkspacePeerLocked(peerNum) || f.hasAllowedWorkerLocked(peerNum)) &&
			(c.lastActivity.IsZero() || now.Sub(c.lastActivity) > defaultDialAnswerTimeout) {
			staleDialCalls = append(staleDialCalls, c.callID)
			delete(f.callToPeer, c.callID)
			c.callID = ""
			_ = f.clearAllDataLanesLocked(c)
			resetHandshakeStateLocked(c)
			c.state = CircuitReconnecting
			c.disconnectedAt = now
			c.lastDropReason = "dial_timeout"
			f.startRedialLocked(c)
			snapDirty = true
		}
	}
	if snapDirty {
		f.publishPeerDirSnapshotLocked()
	}
	f.mu.Unlock()
	for _, cid := range staleDialCalls {
		huCtx, huCancel := context.WithTimeout(ctx, 3*time.Second)
		_ = client.Hangup(huCtx, cid)
		huCancel()
	}
	if len(targets) == 0 {
		return
	}

	baseCap := buildLocalCapacitySnapshot(localCapFn, hostLabel, dualLane)
	baseCap.Capabilities = f.carrierCapabilities(baseCap.Capabilities)
	nowMs := time.Now().UnixMilli()
	for _, t := range targets {
		capCopy := cloneHostCapacity(baseCap)
		capCopy.AcceptsSelf = t.acceptsSelf
		capCopy = f.CapacityForPeer(t.peerNum, capCopy)
		accepts := capCopy.AcceptsSelf
		_, _, usedGen, quoteAttached, stillAuth := f.attachAuthorizedComputeQuoteOutsideLock(t.peerNum, t.callID, client, 0, &capCopy)
		if !stillAuth && f.computeQuoteFuncForPeer(t.peerNum) != nil {
			continue
		}
		if quoteAttached && f.computeBindingGenForPeer(t.peerNum) != usedGen {
			capCopy.ComputeQuote = nil
		}

		f.mu.Lock()
		curCircuit := f.circuits[t.peerNum]
		callStillLive := !f.closed && f.client == client && isClientConnected(client) &&
			curCircuit != nil && curCircuit.callID == t.callID && f.callToPeer[t.callID] == t.peerNum
		if callStillLive && capCopy.ComputeQuote != nil {
			if _, _, _, qErr := f.checkComputeCircuitLocked(t.peerNum, t.callID, client, false); qErr != nil {
				capCopy.ComputeQuote = nil
			}
		}
		f.mu.Unlock()
		if !callStillLive {
			continue
		}
		if capCopy.ComputeQuote != nil && f.computeBindingGenForPeer(t.peerNum) != usedGen {
			capCopy.ComputeQuote = nil
		}
		msg := remoteOpMessage{
			NectereOp:    OpHostHeartbeat,
			ProtoVersion: t.protoVersion,
			MsgID:        newMsgID(),
			Capacity:     &capCopy,
			SentAtUnixMs: nowMs,
			AcceptsSelf:  &accepts,
		}
		raw, err := json.Marshal(msg)
		if err != nil {
			continue
		}
		hbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_ = client.SayFrame(hbCtx, t.callID, string(raw))
		cancel()
	}
}

func (f *PeerSessions) evictStaleTransfers() {
	now := time.Now()
	if f.outboundTransfers != nil {
		f.outboundTransfers.EvictExpired()
	}
	f.bundleCreateMu.Lock()
	for k, ent := range f.bundleCache {
		if now.Sub(ent.createdAt) >= defaultBundleCacheTTL {
			delete(f.bundleCache, k)
		}
	}
	f.bundleCreateMu.Unlock()
	f.syncCommitMu.Lock()
	syncTTL := f.syncedCommitTTL
	if syncTTL == 0 {
		syncTTL = defaultSyncedCommitTTL
	}
	if syncTTL > 0 {
		for k, ent := range f.syncedCommits {
			if now.Sub(ent.syncedAt) >= syncTTL {
				delete(f.syncedCommits, k)
			}
		}
	}
	f.syncCommitMu.Unlock()

	var expiredPending int
	f.mu.Lock()
	for id, entry := range f.completedXfers {
		if entry != nil && entry.pinned == 0 && now.Sub(entry.receivedAt) > DefaultTransferTTL {
			delete(f.completedXfers, id)
		}
	}
	for id, list := range f.pendingXferOps {
		var kept []pendingTransferOp
		for _, p := range list {
			if now.Sub(p.receivedAt) <= DefaultTransferTTL {
				kept = append(kept, p)
			} else {
				expiredPending++
			}
		}
		if len(kept) == 0 {
			delete(f.pendingXferOps, id)
		} else {
			f.pendingXferOps[id] = kept
		}
	}
	f.mu.Unlock()
	if expiredPending > 0 {
		log.Printf("[comlinkbridge/federation] expired %d pending inbound op(s) awaiting incomplete chunk transfers after %s TTL", expiredPending, DefaultTransferTTL)
	}
}

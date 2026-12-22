package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	dataChannelXferPrefix         = "nectere-xfer-v2\n"
	maxDataChannelXferHeaderBytes = 4096
)

type dataChannelXferHeader struct {
	TransferID  string `json:"transfer_id"`
	Kind        string `json:"kind"`
	TotalSHA256 string `json:"total_sha256"`
	TotalBytes  int64  `json:"total_bytes"`
	SwarmID     string `json:"swarm_id,omitempty"`
	MemberName  string `json:"member_name,omitempty"`
	TaskName    string `json:"task_name,omitempty"`
}

func (f *PeerSessions) registerDataChannelHandlers(client Carrier) {
	if f == nil || client == nil || !client.SupportsBinaryDataChannel() {
		return
	}
	client.HandleData(dataChannelXferPrefix, f.handleDataChannelTransfer)
}

func (f *PeerSessions) effectiveMaxTransferBytes() int64 {
	if f != nil && f.maxTransferBytes > 0 {
		return f.maxTransferBytes
	}
	return MaxTransferBytesFromEnv()
}

func (f *PeerSessions) trySendTransferV2(
	ctx context.Context,
	peerNumber, swarmID, memberName, taskName, kind string,
	payload []byte,
) (transferID, totalSHA string, handled bool, err error) {
	if f == nil || peerNumber == "" {
		return "", "", false, nil
	}
	f.mu.Lock()
	client := f.client
	c := f.circuits[peerNumber]
	var callID string
	if !f.closed &&
		client != nil &&
		client.SupportsBinaryDataChannel() &&
		c != nil &&
		c.state == CircuitOnline &&
		c.answered &&
		c.protoVersion == ComlinkProtoV2 &&
		c.helloVerified &&
		c.dataChannelV2 &&
		c.callID != "" {
		callID = c.callID
	}
	f.mu.Unlock()
	if callID == "" {
		return "", "", false, nil
	}

	transferID = "xfer-" + generateRandomHex(12)
	sum := sha256.Sum256(payload)
	totalSHA = hex.EncodeToString(sum[:])

	hdrBytes, mErr := json.Marshal(dataChannelXferHeader{
		TransferID:  transferID,
		Kind:        kind,
		TotalSHA256: totalSHA,
		TotalBytes:  int64(len(payload)),
		SwarmID:     swarmID,
		MemberName:  memberName,
		TaskName:    taskName,
	})
	if mErr != nil {
		return "", "", true, mErr
	}
	if len(hdrBytes) > maxDataChannelXferHeaderBytes {
		return "", "", true, fmt.Errorf("%w: v2 transfer header exceeds %d bytes", ErrInvalidChunk, maxDataChannelXferHeaderBytes)
	}

	hdrLen := len(dataChannelXferPrefix) + len(hdrBytes) + 1
	frame := make([]byte, hdrLen+len(payload))
	copy(frame, dataChannelXferPrefix)
	copy(frame[len(dataChannelXferPrefix):], hdrBytes)
	frame[hdrLen-1] = '\n'
	copy(frame[hdrLen:], payload)

	start := time.Now()
	sendErr := client.SendData(ctx, callID, frame)
	clear(frame)
	if sendErr != nil {
		observeChunkTransferTelemetry("outbound", kind, time.Since(start), int64(len(payload)), 1, 0, false, false)
		return "", "", true, sendErr
	}
	observeChunkTransferTelemetry("outbound", kind, time.Since(start), int64(len(payload)), 1, 0, false, true)
	return transferID, totalSHA, true, nil
}

func (f *PeerSessions) handleDataChannelTransfer(call string, _ nex.Public, frame []byte) (string, error) {
	if f == nil || !bytes.HasPrefix(frame, []byte(dataChannelXferPrefix)) {
		return "", fmt.Errorf("%w: missing v2 transfer prefix", ErrInvalidChunk)
	}
	rest := frame[len(dataChannelXferPrefix):]
	nl := bytes.IndexByte(rest, '\n')
	if nl <= 0 || nl > maxDataChannelXferHeaderBytes {
		return "", fmt.Errorf("%w: malformed v2 transfer header", ErrInvalidChunk)
	}
	var hdr dataChannelXferHeader
	if err := json.Unmarshal(rest[:nl], &hdr); err != nil {
		return "", fmt.Errorf("%w: invalid v2 transfer header: %v", ErrInvalidChunk, err)
	}
	body := rest[nl+1:]

	if hdr.TransferID == "" || len(hdr.TransferID) > 128 || !isValidChunkKind(hdr.Kind) {
		return "", fmt.Errorf("%w: invalid v2 transfer metadata", ErrInvalidChunk)
	}
	shaLower := strings.ToLower(strings.TrimSpace(hdr.TotalSHA256))
	if len(shaLower) != 64 {
		return "", fmt.Errorf("%w: invalid v2 transfer sha256", ErrInvalidChunk)
	}
	wantSHA, err := hex.DecodeString(shaLower)
	if err != nil || len(wantSHA) != sha256.Size {
		return "", fmt.Errorf("%w: invalid v2 transfer sha256 hex", ErrInvalidChunk)
	}
	maxBytes := f.effectiveMaxTransferBytes()
	if hdr.TotalBytes < 0 || hdr.TotalBytes > maxBytes || int64(len(body)) != hdr.TotalBytes {
		return "", fmt.Errorf("%w: v2 transfer size mismatch (header=%d actual=%d max=%d)",
			ErrTransferTooLarge, hdr.TotalBytes, len(body), maxBytes)
	}
	gotSHA := sha256.Sum256(body)
	if !bytes.Equal(gotSHA[:], wantSHA) {
		return "", fmt.Errorf("%w: v2 transfer sha256 mismatch", ErrInvalidChunk)
	}

	data := bytes.Clone(body)
	if data == nil {
		data = []byte{}
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return "", errors.New("comlinkbridge: federation closed")
	}
	peerNum := f.callToPeer[call]
	f.mu.Unlock()
	if peerNum == "" || f.isComputeScopedPeer(peerNum) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return "", fmt.Errorf("%w: call %s not authorized for v2 data channel", ErrInvalidChunk, call)
	}

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return "", errors.New("comlinkbridge: federation closed")
	}
	peerNumNow := f.callToPeer[call]
	c := f.circuits[peerNumNow]
	if peerNumNow != peerNum ||
		c == nil ||
		c.callID != call ||
		c.state != CircuitOnline ||
		c.protoVersion != ComlinkProtoV2 ||
		!c.helloVerified ||
		!c.dataChannelV2 {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		return "", fmt.Errorf("%w: call %s not authorized for v2 data channel", ErrInvalidChunk, call)
	}

	xferKey := scopedTransferKey(peerNum, hdr.TransferID)
	f.completedXfers[xferKey] = &completedTransferEntry{
		kind:       hdr.Kind,
		sha256Hex:  shaLower,
		memberName: normalizeMember(hdr.MemberName),
		data:       data,
		receivedAt: time.Now(),
	}
	pendingOps := f.pendingXferOps[xferKey]
	delete(f.pendingXferOps, xferKey)
	onComplete := f.hooks.OnTransferComplete
	f.mu.Unlock()

	observeChunkTransferTelemetry("inbound", hdr.Kind, 0, int64(len(data)), 1, 0, false, true)
	if onComplete != nil || len(pendingOps) > 0 {
		f.runAsyncInbound(context.Background(), asyncInboundWorkReport, 0, func(runCtx context.Context) {
			if onComplete != nil {
				onComplete(runCtx, peerNum, hdr.TransferID, hdr.Kind, shaLower, data)
			}
			for _, p := range pendingOps {
				switch p.op.NectereOp {
				case OpWorkReport:
					f.handleWorkReport(runCtx, p.peerNumber, p.callID, p.op)
				case OpChildRollupReturn:
					f.handleChildRollupReturn(runCtx, p.peerNumber, p.callID, p.op)
				case OpReviewRequest, OpChildSwarmDispatch, OpTaskDispatch:
					f.handleInboundParentOp(runCtx, p.peerNumber, p.callID, p.op)
				}
			}
		})
	}
	if hdr.TaskName != "" {
		log.Printf("[comlinkbridge/federation] received v2 data-channel transfer %s (%s, %d B) from %.16s for task %s",
			hdr.TransferID, hdr.Kind, len(data), peerNum, hdr.TaskName)
	}
	return "", nil
}

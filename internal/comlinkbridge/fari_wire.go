package comlinkbridge

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Connection management, telemetry and bulk bytes retain their existing
// transports. The policy, reference and digest authorizing a transfer travel
// in the signed operation. No executable command is a bulk frame.
func coordinationOp(name string) bool {
	switch name {
	case OpHostHello, OpHostHeartbeat, OpHostCapacity, OpLaneBind, OpArtifactChunk, OpArtifactAck, OpArtifactRangeReq, OpArtifactRangeResp,
		OpPacketManifest, OpPacketData, OpPacketHave, OpPacketWant, OpPacketAck, OpPacketSeal,
		OpHistoryPush, OpHistorySyncReq, OpHistorySyncResp, OpHistorySnapshotReq, OpHistorySnapshotResp,
		OpSpeculumExecReq, OpSpeculumExecResp:
		return false
	}
	return true
}

func mandatoryCoordination(op remoteOpMessage) bool {
	switch op.NectereOp {
	case OpFariRequest, OpFariResponse, OpFariWake, "fari_segment":
		return true
	}
	return requiresFari(op)
}

const (
	// Keep each Comlink text event within its 64 KiB hard cap including
	// signatures, spelling overhead and base64. A private read page can be
	// 4 MiB plus its enclosing request correlation fields.
	maxFariPage      = coordination.MaxPageBytes
	segmentSize      = 28 << 10
	maxSegments      = (maxFariPage + segmentSize - 1) / segmentSize
	maxAssemblies    = 32
	maxAssemblyBytes = 2 * maxFariPage
)

var errCoordination = errors.New("comlinkbridge: invalid Fari coordination frame")

// One sequence is allocated per operation. Retries are freshly signed and
// keep their original logical message ID for the underlying journal. An
// independent ledger per operation permits simultaneous traffic in both
// directions and out-of-order delivery on striped lanes.
func wireBinding(direction, call string, seq uint64, part, total int) string {
	return nex.Hash([]string{direction, call, strconv.FormatUint(seq, 10), strconv.Itoa(part), strconv.Itoa(total)})
}

func (f *PeerSessions) sendCoordination(ctx context.Context, client Carrier, callID string, raw []byte) error {
	var op remoteOpMessage
	if len(raw) > maxFariPage || json.Unmarshal(raw, &op) != nil || op.NectereOp == "" {
		return errCoordination
	}
	return f.sendOperation(ctx, client, callID, op, raw)
}

func (f *PeerSessions) sendOperation(ctx context.Context, client Carrier, callID string, op remoteOpMessage, raw []byte) error {
	if !coordinationOp(op.NectereOp) {
		return client.SayFrame(ctx, callID, string(raw))
	}
	f.mu.lockInternal()
	peer := f.callToPeer[callID]
	c := f.circuits[peer]
	link := activeFariLink(c)
	stale := c == nil || c.state != CircuitOnline ||
		c.fariLink != nil && link == nil || c.boundClient != nil && c.boundClient != client
	f.mu.unlockInternal()
	if stale {
		return errFariInactive
	}
	if link == nil {
		if mandatoryCoordination(op) {
			return errFariInactive
		}
		return client.SayFrame(ctx, callID, string(raw))
	}
	if len(raw) > maxFariPage || len(raw) > MaxEventTextBytes && !privateResponse(op) {
		return ErrFrameTooLarge
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	seq := link.next.Add(1)
	if seq == 0 {
		return errCoordination
	}
	log := f.recording.Load()
	var id string
	var session uint64
	if log != nil {
		id = recordingTarget(op)
		if id != "" {
			session = log.Session(id, false)
		}
	}
	send := func(packet []byte, signed fari.Frame, body []byte, index, total int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		text := fmt.Sprintf("%s%d.%d.%d.", coordination.Prefix, seq, index, total) + base64.RawStdEncoding.EncodeToString(packet)
		if len(text) > MaxEventTextBytes {
			return ErrFrameTooLarge
		}
		if index == 0 {
			f.registerDispatch(link, op)
		}
		if err := client.SayFrame(ctx, callID, text); err != nil {
			return err
		}
		if session != 0 {
			log.Capture(id, farirecord.Frame{Session: session,
				At: time.Now().UnixMilli(), From: "$controller", To: cmp.Or(op.MemberName, op.Assignee, peer),
				Op: op.NectereOp, Task: op.TaskName, Kind: "sent", ID: signed.ID, Root: signed.Root,
				Tokens: signed.Tokens, Payload: string(body),
			})
		}
		telemetry.Default().Comlink.ObserveFrame(normalizeNectereOp(op.NectereOp), int64(len(text)))
		return nil
	}
	var data []byte
	if len(raw) <= MaxEventTextBytes {
		packet, signed, err := coordination.SealWithReceipt(wireBinding(link.outbound, callID, seq, 0, 1), f.daemonID, link.public, raw)
		if err != nil {
			return fmt.Errorf("%w: %v", errCoordination, err)
		}
		if base64.RawStdEncoding.EncodedLen(len(packet))+128 <= MaxEventTextBytes {
			return send(packet, signed, raw, 0, 1)
		}
		data = packet
	} else {
		// Keep even large private responses in the Fari grammar. Never
		// spill a page of conversation history to the artifact mesh.
		var err error
		data, err = coordination.EncodePage(raw)
		if err != nil {
			return fmt.Errorf("%w: %v", errCoordination, err)
		}
	}
	total := (len(data) + segmentSize - 1) / segmentSize
	for i := 0; i < total; i++ {
		part := data[i*segmentSize : min(len(data), (i+1)*segmentSize)]
		body, err := json.Marshal(coordinationSegment{"fari_segment", part})
		if err != nil {
			return err
		}
		packet, signed, err := coordination.SealWithReceipt(wireBinding(link.outbound, callID, seq, i, total), f.daemonID, link.public, body)
		if err != nil {
			return fmt.Errorf("%w: %v", errCoordination, err)
		}
		if err = send(packet, signed, body, i, total); err != nil {
			return err
		}
	}
	return nil
}

func (f *FederationBridge) SetFariRecorder(r *farirecord.Recorder) {
	f.sessionOwner().SetFariRecorder(r)
}

func (f *PeerSessions) SetFariRecorder(r *farirecord.Recorder) {
	if f != nil {
		f.recording.Store(r)
	}
}

// Only the sending host's own instructions are eligible. Never accept a
// remote-supplied routing claim as recording consent, or retain private RPC
// pages, grants, cross-swarm batches or unnegotiated legacy traffic.
func recordingTarget(op remoteOpMessage) string {
	if len(op.DelegationGrantRaw) != 0 {
		return ""
	}
	switch op.NectereOp {
	case OpTaskDispatch, OpReviewRequest, OpTaskCancel, OpMidTaskTaper:
		if len(op.BatchOps) == 0 {
			return op.SwarmID
		}
	case OpTaskDispatchBatch:
		if len(op.BatchOps) == 0 {
			return ""
		}
		id := op.BatchOps[0].SwarmID
		if op.SwarmID != "" && op.SwarmID != id {
			return ""
		}
		for _, item := range op.BatchOps {
			if item.SwarmID != id || len(item.BatchOps) != 0 || len(item.DelegationGrantRaw) != 0 || (item.NectereOp != "" && item.NectereOp != OpTaskDispatch) {
				return ""
			}
		}
		return id
	}
	return ""
}

func privateResponse(op remoteOpMessage) bool {
	return op.NectereOp == OpFariResponse || op.NectereOp == OpSwarmRPCResp && requiresFari(op)
}

type coordinationSegment struct {
	Name string `json:"nectere_op"`
	Data []byte `json:"data_b64"`
}

type assembly struct {
	call        string
	created     time.Time
	parts       [][]byte
	count, size int
}

// accept is called only after signature verification. Keep a fixed replay
// window and a separate bounded set of incomplete, expiring transfers.
func (r *coordinationReceiver) accept(call string, seq uint64, i, n int, data []byte) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	slot := seq % uint64(len(r.seen))
	if seq == 0 || r.high >= seq && r.high-seq >= uint64(len(r.seen)) || r.seen[slot] == seq {
		return nil, errCoordination
	}
	if n > 1 {
		if len(data) == 0 || len(data) > segmentSize || i < n-1 && len(data) != segmentSize {
			return nil, errCoordination
		}
		now := time.Now()
		if r.partial == nil {
			r.partial = make(map[uint64]*assembly)
		}
		for id, a := range r.partial {
			if now.Sub(a.created) > time.Minute {
				delete(r.partial, id)
				r.bytes -= a.size
			}
		}
		a := r.partial[seq]
		if r.bytes+len(data) > maxAssemblyBytes {
			return nil, errCoordination
		}
		if a == nil {
			if len(r.partial) >= maxAssemblies {
				return nil, errCoordination
			}
			a = &assembly{call: call, created: now, parts: make([][]byte, n)}
			r.partial[seq] = a
		}
		if a.call != call || len(a.parts) != n || a.parts[i] != nil || a.size+len(data) > maxFariPage {
			return nil, errCoordination
		}
		a.parts[i] = data
		a.count++
		a.size += len(data)
		r.bytes += len(data)
		if a.count < n {
			return nil, nil
		}
		delete(r.partial, seq)
		r.bytes -= a.size
		data = bytes.Join(a.parts, nil)
	} else if r.partial[seq] != nil {
		return nil, errCoordination
	}
	r.high = max(seq, r.high)
	r.seen[slot] = seq
	return data, nil
}

func (l *coordinationLink) open(call string, local nex.Public, text string) ([]byte, error) {
	if len(text) > MaxEventTextBytes {
		return nil, errCoordination
	}
	fields := strings.SplitN(strings.TrimPrefix(text, coordination.Prefix), ".", 4)
	if len(fields) != 4 {
		return nil, errCoordination
	}
	seq, e0 := strconv.ParseUint(fields[0], 10, 64)
	i, e1 := strconv.Atoi(fields[1])
	n, e2 := strconv.Atoi(fields[2])
	if e0 != nil || e1 != nil || e2 != nil || seq == 0 || i < 0 || i >= n || n > maxSegments {
		return nil, errCoordination
	}
	data, err := base64.RawStdEncoding.Strict().DecodeString(fields[3])
	if err != nil {
		return nil, errCoordination
	}
	body, err := coordination.Open(wireBinding(l.inbound, call, seq, i, n), l.public, local, data)
	if err != nil {
		return nil, err
	}
	segmented := n > 1 || bytes.HasPrefix(body, []byte(`{"nectere_op":"fari_segment",`))
	if segmented {
		var s coordinationSegment
		if json.Unmarshal(body, &s) != nil || s.Name != "fari_segment" {
			return nil, errCoordination
		}
		body = s.Data
	}
	raw, err := l.receive.accept(call, seq, i, n, body)
	if err != nil || raw == nil {
		return nil, err
	}
	if n > 1 && coordination.IsPacket(raw) {
		return coordination.Open(wireBinding(l.inbound, call, seq, 0, 1), l.public, local, raw)
	}
	if segmented {
		page, err := coordination.DecodePage(raw)
		if err != nil || len(page) <= MaxEventTextBytes {
			return nil, errCoordination
		}
		return page, nil
	}
	return raw, nil
}

func (f *PeerSessions) decodeOperation(peer string, ev *Event) (remoteOpMessage, bool) {
	var op remoteOpMessage
	f.mu.lockInternal()
	c := f.circuits[peer]
	link := activeFariLink(c)
	legacy := c != nil && c.state == CircuitOnline && c.fariLink == nil && f.callToPeer[ev.Call] == peer
	f.mu.unlockInternal()
	if strings.HasPrefix(ev.Text, coordination.Prefix) {
		if link == nil {
			return op, false
		}
		raw, err := link.open(ev.Call, f.daemonPub, ev.Text)
		if err != nil || raw == nil {
			return op, false
		}
		if json.Unmarshal(raw, &op) != nil || op.NectereOp == "" || op.NectereOp == "fari_segment" || !coordinationOp(op.NectereOp) || len(raw) > MaxEventTextBytes && !privateResponse(op) {
			return op, false
		}
		f.mu.lockInternal()
		current := activeFariLink(f.circuits[peer]) == link && f.callToPeer[ev.Call] == peer
		f.mu.unlockInternal()
		if !current {
			return op, false
		}
		telemetry.Default().Comlink.ObserveFrame(normalizeNectereOp(op.NectereOp), int64(len(ev.Text)))
		op.fariBinding, op.fariDispatchID = link.inbound, op.MsgID
		for i := range op.BatchOps {
			sub := &op.BatchOps[i]
			sub.fariBinding, sub.fariDispatchID = link.inbound, sub.MsgID
		}
		ev.Text = string(raw)
		return op, true
	}
	if ev.parsedOp != nil {
		op = *ev.parsedOp
	} else if json.Unmarshal([]byte(strings.TrimSpace(ev.Text)), &op) != nil {
		return op, false
	}
	if op.NectereOp == "" || mandatoryCoordination(op) || !legacy && coordinationOp(op.NectereOp) {
		return op, false
	}
	return op, true
}

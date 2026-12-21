package comlinkbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

type telemetryEventRecorder struct {
	mu     sync.Mutex
	events []telemetry.Event
}

func (r *telemetryEventRecorder) Emit(ev telemetry.Event) {
	r.mu.Lock()
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func (r *telemetryEventRecorder) Snapshot() []telemetry.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]telemetry.Event, len(r.events))
	copy(out, r.events)
	return out
}

func installTestTelemetrySink(t *testing.T) *telemetryEventRecorder {
	t.Helper()
	rec := &telemetryEventRecorder{}
	telemetry.Default().SetSink(rec)
	t.Cleanup(func() {
		telemetry.Default().SetSink(nil)
	})
	return rec
}

func assertNoPIILeak(t *testing.T, snap telemetry.ComlinkSnapshot, events []telemetry.Event, forbidden ...string) {
	t.Helper()
	rawSnap, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal ComlinkSnapshot: %v", err)
	}
	rawEvents, err := json.Marshal(events)
	if err != nil {
		t.Fatalf("marshal telemetry events: %v", err)
	}
	combined := string(rawSnap) + "\n" + string(rawEvents)
	for _, secret := range forbidden {
		if secret != "" && strings.Contains(combined, secret) {
			t.Fatalf("PII/secret %q leaked into Comlink telemetry JSON:\n%s", secret, combined)
		}
	}
}

func waitCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestTelemetryClientRingFramesAndDisconnects(t *testing.T) {
	rec := installTestTelemetrySink(t)
	before := telemetry.Default().Comlink.Snapshot()

	// 1. EventRing backpressure + exact dropped telemetry delta (NOT cumulative).
	ring := NewEventRing(4)
	hbText := `{"nectere_op":"host_heartbeat","nectere_proto":2}`
	callID := strings.Repeat("a", 64)
	peerNum := "peer0001" + strings.Repeat("p", 120)
	selfNum := "self0001" + strings.Repeat("s", 120)

	// Push 6 droppable telemetry events into a cap=4 ring:
	// Push 1,2: no pressure. Push 3: total=3 >= highWater(3) -> pressure.
	// Push 4: total=4 >= highWater(3) -> pressure.
	// Push 5,6: total==cap(4) -> drop 1 each (2 drops total) + pressure.
	for i := 0; i < 6; i++ {
		ring.Push(Event{Type: "say", Call: callID, From: peerNum, Text: hbText})
	}
	// Push 1 control event at capacity -> evicts 1 oldest telemetry (3rd drop total) + pressure.
	ring.Push(Event{Type: "say", Call: callID, From: peerNum, Text: `{"nectere_op":"task_dispatch"}`})

	afterRing := telemetry.Default().Comlink.Snapshot()
	if got := afterRing.RingDropsByTier["telemetry"] - before.RingDropsByTier["telemetry"]; got != 3 {
		t.Fatalf("RingDropsByTier[telemetry] delta = %d, want 3", got)
	}
	if got := afterRing.BackpressureEvents - before.BackpressureEvents; got != 5 {
		t.Fatalf("BackpressureEvents delta = %d, want 5", got)
	}

	// 2. Outbound SayFrame (op + byte length + ErrFrameTooLarge) & inbound say frames (including spoofed op).
	client, events, srv := startFakeHandset(t, selfNum, []Contact{{Name: "peer", Number: peerNum, CommunicationApproved: true}})

	outFrame := `{"nectere_op":"task_dispatch","nectere_proto":2,"msg_id":"msg-test-out-1"}`
	if err := client.SayFrame(context.Background(), callID, outFrame); err != nil {
		t.Fatalf("SayFrame: %v", err)
	}
	// Oversized frame fails closed with ErrFrameTooLarge and records sentinel error.
	oversized := strings.Repeat("x", MaxEventTextBytes+1)
	if err := client.SayFrame(context.Background(), callID, oversized); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("SayFrame oversized = %v, want ErrFrameTooLarge", err)
	}

	// Inbound valid protocol op, inbound spoofed op (must normalize to "other"), and inbound human chat (ignored).
	inValid := `{"nectere_op":"host_capacity","nectere_proto":2}`
	spoofedOp := "peer_555.123.4567_secret"
	inSpoofed := `{"nectere_op":"` + spoofedOp + `","nectere_proto":2}`
	srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: inValid})
	srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: inSpoofed})
	srv.emitEvent(Event{Type: "say", Call: callID, From: peerNum, Text: "plain human escalation reply"})

	// Per-call terminal disconnect reasons: reject, hangup, closed.
	srv.emitEvent(Event{Type: "reject", Call: callID})
	srv.emitEvent(Event{Type: "hangup", Call: callID})
	srv.emitEvent(Event{Type: "closed", Call: callID})
	// Drain all 6 events so readLoop has processed them.
	for i := 0; i < 6; i++ {
		select {
		case <-events:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out draining event %d", i)
		}
	}

	// Session-level "disconnected" event.
	srv.emitEvent(Event{Type: "disconnected"})
	select {
	case <-client.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for client.Done after disconnected")
	}

	// Malformed JSON disconnect reason.
	clMalformed, _, srvMalformed := startFakeHandset(t, selfNum, nil)
	srvMalformed.mu.Lock()
	_, _ = srvMalformed.w.Write([]byte("not-valid-json\n"))
	srvMalformed.mu.Unlock()
	select {
	case <-clMalformed.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for clMalformed.Done")
	}

	// Protocol error disconnect reason (bad seq jump).
	clProto, _, srvProto := startFakeHandset(t, selfNum, nil)
	srvProto.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  EventNotification,
		"params":  Event{Version: EventVersion, Seq: 99, Type: "hangup", Call: callID},
	})
	select {
	case <-clProto.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for clProto.Done")
	}

	// Unexpected EOF disconnect reason.
	clEOF, _, srvEOF := startFakeHandset(t, selfNum, nil)
	srvEOF.mu.Lock()
	if closer, ok := srvEOF.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srvEOF.mu.Unlock()
	select {
	case <-clEOF.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for clEOF.Done")
	}

	// Clean Close() must NOT increment DisconnectReasons.
	beforeCleanClose := telemetry.Default().Comlink.Snapshot()
	clClean, _, _ := startFakeHandset(t, selfNum, nil)
	clClean.Close()
	select {
	case <-clClean.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for clClean.Done")
	}
	afterCleanClose := telemetry.Default().Comlink.Snapshot()
	for reason, cnt := range afterCleanClose.DisconnectReasons {
		if cnt != beforeCleanClose.DisconnectReasons[reason] {
			t.Fatalf("clean Client.Close unexpectedly incremented DisconnectReasons[%q]: %d -> %d",
				reason, beforeCleanClose.DisconnectReasons[reason], cnt)
		}
	}

	after := telemetry.Default().Comlink.Snapshot()
	if got := after.FramesByOp[OpTaskDispatch].Count - before.FramesByOp[OpTaskDispatch].Count; got != 1 {
		t.Fatalf("FramesByOp[task_dispatch].Count delta = %d, want 1", got)
	}
	if got := after.FramesByOp[OpTaskDispatch].Bytes.SumBytes - before.FramesByOp[OpTaskDispatch].Bytes.SumBytes; got != uint64(len(outFrame)) {
		t.Fatalf("FramesByOp[task_dispatch].SumBytes delta = %d, want %d", got, len(outFrame))
	}
	if got := after.FramesByOp[OpHostCapacity].Count - before.FramesByOp[OpHostCapacity].Count; got != 1 {
		t.Fatalf("FramesByOp[host_capacity].Count delta = %d, want 1", got)
	}
	if got := after.FramesByOp[OpHostCapacity].Bytes.SumBytes - before.FramesByOp[OpHostCapacity].Bytes.SumBytes; got != uint64(len(inValid)) {
		t.Fatalf("FramesByOp[host_capacity].SumBytes delta = %d, want %d", got, len(inValid))
	}
	if got := after.FramesByOp["other"].Count - before.FramesByOp["other"].Count; got != 1 {
		t.Fatalf("FramesByOp[other].Count delta = %d, want 1 (spoofed op must normalize to other)", got)
	}
	if got := after.SentinelErrors[sentinelErrFrameTooLarge] - before.SentinelErrors[sentinelErrFrameTooLarge]; got != 1 {
		t.Fatalf("SentinelErrors[frame_too_large] delta = %d, want 1", got)
	}
	for _, wantReason := range []string{
		disconnectReasonReject,
		disconnectReasonHangup,
		disconnectReasonClosed,
		disconnectReasonDisconnected,
		disconnectReasonMalformedJSON,
		disconnectReasonProtocolError,
		disconnectReasonEOF,
	} {
		if got := after.DisconnectReasons[wantReason] - before.DisconnectReasons[wantReason]; got != 1 {
			t.Fatalf("DisconnectReasons[%q] delta = %d, want 1", wantReason, got)
		}
	}

	assertNoPIILeak(t, after, rec.Snapshot(), peerNum, selfNum, callID, spoofedOp, "plain human escalation reply")
}

func TestTelemetryChunkerTransfersAndSentinels(t *testing.T) {
	rec := installTestTelemetrySink(t)
	before := telemetry.Default().Comlink.Snapshot()

	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	re, err := NewChunkReassembler(t.TempDir(), 256*1024, DefaultTransferTTL)
	if err != nil {
		t.Fatalf("NewChunkReassembler: %v", err)
	}
	defer re.Close()
	re.SetNowFunc(func() time.Time { return now })

	peerScope := "scope999" + strings.Repeat("q", 120)
	transferID := "xfer-secret-transfer-001"
	payload := bytes.Repeat([]byte("chunk-secret-payload-"), 5000) // ~105 KiB -> 3 chunks
	frames, _, err := SplitIntoChunks(transferID, ChunkKindArtifact, payload, 256*1024)
	if err != nil || len(frames) != 3 {
		t.Fatalf("SplitIntoChunks: len=%d err=%v", len(frames), err)
	}

	// Receive chunk 0, duplicate chunk 0 (retransmit), synthesize resumable ack (resumed=true),
	// advance clock by 150ms, then deliver chunks 1 and 2.
	if _, _, done, err := re.ReceiveScoped(peerScope, frames[0]); err != nil || done {
		t.Fatalf("ReceiveScoped(0): done=%v err=%v", done, err)
	}
	if _, _, done, err := re.ReceiveScoped(peerScope, frames[0]); err != nil || done {
		t.Fatalf("ReceiveScoped(dup 0): done=%v err=%v", done, err)
	}
	if _, ok := re.BuildAckScoped(peerScope, transferID); !ok {
		t.Fatal("BuildAckScoped returned ok=false")
	}
	now = now.Add(150 * time.Millisecond)
	if _, _, done, err := re.ReceiveScoped(peerScope, frames[1]); err != nil || done {
		t.Fatalf("ReceiveScoped(1): done=%v err=%v", done, err)
	}
	_, data, complete, err := re.ReceiveScoped(peerScope, frames[2])
	if err != nil || !complete || !bytes.Equal(data, payload) {
		t.Fatalf("ReceiveScoped(2): complete=%v err=%v", complete, err)
	}

	// Sentinel: ErrTransferChecksumMismatch.
	badFrames := append([]ChunkFrame(nil), frames...)
	for i := range badFrames {
		badFrames[i].TransferID = "xfer-bad-sha-002"
	}
	badFrames[1].DataB64 = frames[0].DataB64
	_, _, _, _ = re.ReceiveScoped(peerScope, badFrames[0])
	_, _, _, _ = re.ReceiveScoped(peerScope, badFrames[1])
	if _, _, _, err := re.ReceiveScoped(peerScope, badFrames[2]); !errors.Is(err, ErrTransferChecksumMismatch) {
		t.Fatalf("expected ErrTransferChecksumMismatch, got %v", err)
	}

	// Sentinel: ErrTransferTooLarge (SplitIntoChunks + ReceiveScoped).
	if _, _, err := SplitIntoChunks("xfer-big-1", ChunkKindArtifact, make([]byte, 300*1024), 256*1024); !errors.Is(err, ErrTransferTooLarge) {
		t.Fatalf("SplitIntoChunks expected ErrTransferTooLarge, got %v", err)
	}
	tooManyChunks := frames[0]
	tooManyChunks.TransferID = "xfer-big-2"
	tooManyChunks.Total = 100
	if _, _, _, err := re.ReceiveScoped(peerScope, tooManyChunks); !errors.Is(err, ErrTransferTooLarge) {
		t.Fatalf("ReceiveScoped expected ErrTransferTooLarge, got %v", err)
	}

	// Sentinel: ErrInvalidChunk (invalid kind + invalid base64).
	if _, _, err := SplitIntoChunks("xfer-bad-kind", "bogus_kind", []byte("hi"), 1024); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("SplitIntoChunks bad kind expected ErrInvalidChunk, got %v", err)
	}
	badB64 := frames[0]
	badB64.TransferID = "xfer-bad-b64"
	badB64.DataB64 = "!!!not-base64!!!"
	if _, _, _, err := re.ReceiveScoped(peerScope, badB64); !errors.Is(err, ErrInvalidChunk) {
		t.Fatalf("ReceiveScoped bad b64 expected ErrInvalidChunk, got %v", err)
	}

	after := telemetry.Default().Comlink.Snapshot()
	if got := after.ChunkTransfers.Count - before.ChunkTransfers.Count; got != 1 {
		t.Fatalf("ChunkTransfers.Count delta = %d, want 1", got)
	}
	if got := after.ChunkBytes.SumBytes - before.ChunkBytes.SumBytes; got != uint64(len(payload)) {
		t.Fatalf("ChunkBytes.SumBytes delta = %d, want %d", got, len(payload))
	}
	if got := after.ChunkResumes - before.ChunkResumes; got != 1 {
		t.Fatalf("ChunkResumes delta = %d, want 1", got)
	}
	if got := after.SentinelErrors[sentinelErrTransferChecksum] - before.SentinelErrors[sentinelErrTransferChecksum]; got != 1 {
		t.Fatalf("SentinelErrors[transfer_checksum_mismatch] delta = %d, want 1", got)
	}
	if got := after.SentinelErrors[sentinelErrTransferTooLarge] - before.SentinelErrors[sentinelErrTransferTooLarge]; got != 2 {
		t.Fatalf("SentinelErrors[transfer_too_large] delta = %d, want 2", got)
	}
	if got := after.SentinelErrors[sentinelErrInvalidChunk] - before.SentinelErrors[sentinelErrInvalidChunk]; got != 2 {
		t.Fatalf("SentinelErrors[invalid_chunk] delta = %d, want 2", got)
	}

	events := rec.Snapshot()
	var sawOK, sawErr bool
	for _, ev := range events {
		if ev.Component == "comlinkbridge" && ev.Action == "chunk_transfer" {
			if ev.Outcome == "ok" &&
				ev.Extra["direction"] == "inbound" &&
				ev.Extra["kind"] == ChunkKindArtifact &&
				ev.Extra["chunks"] == "3" &&
				ev.Extra["retransmits"] == "1" &&
				ev.Extra["resumed"] == "true" &&
				ev.DurationMs == 150 &&
				ev.Bytes == int64(len(payload)) {
				sawOK = true
			}
			if ev.Outcome == "error" && ev.Extra["direction"] == "inbound" && ev.Extra["kind"] == ChunkKindArtifact {
				sawErr = true
			}
		}
	}
	if !sawOK || !sawErr {
		t.Fatalf("expected inbound chunk_transfer ok and error events, sawOK=%v sawErr=%v events=%+v", sawOK, sawErr, events)
	}

	assertNoPIILeak(t, after, events, peerScope, transferID, "xfer-bad-sha-002", "chunk-secret-payload-")
}

func TestTelemetryManagerSubprocessReconnect(t *testing.T) {
	rec := installTestTelemetrySink(t)
	before := telemetry.Default().Comlink.Snapshot()

	selfNum := "mgr00001" + strings.Repeat("m", 120)
	cl1, ev1, srv1 := startFakeHandset(t, selfNum, nil)
	b := StartWithClient(context.Background(), cl1, ev1, "", nil)
	defer b.Close()

	var attempts atomic.Int32
	b.SetRestartFunc(func(ctx context.Context) (Carrier, string, int, error) {
		n := attempts.Add(1)
		if n <= 2 {
			return nil, "", 0, errors.New("simulated handset restart failure")
		}
		cl2, _, _ := startFakeHandset(t, selfNum, nil)
		return cl2, selfNum, 8, nil
	}, 15*time.Millisecond, 30*time.Millisecond)

	// Force EOF on initial client pipe to trigger reconnectClient loop.
	srv1.mu.Lock()
	if closer, ok := srv1.w.(io.Closer); ok {
		_ = closer.Close()
	}
	srv1.mu.Unlock()

	waitCondition(t, 5*time.Second, "3 reconnect attempts (2 errors + 1 ok)", func() bool {
		return attempts.Load() >= 3 && telemetry.Default().Comlink.Snapshot().Reconnects-before.Reconnects >= 3
	})
	waitCondition(t, 2*time.Second, "subprocess_reconnect ok event", func() bool {
		for _, ev := range rec.Snapshot() {
			if ev.Component == "comlinkbridge" && ev.Action == "subprocess_reconnect" && ev.Outcome == "ok" {
				return true
			}
		}
		return false
	})

	after := telemetry.Default().Comlink.Snapshot()
	if got := after.Reconnects - before.Reconnects; got != 3 {
		t.Fatalf("Reconnects delta = %d, want 3", got)
	}
	var errCount, okCount int
	events := rec.Snapshot()
	for _, ev := range events {
		if ev.Component == "comlinkbridge" && ev.Action == "subprocess_reconnect" {
			switch ev.Outcome {
			case "error":
				errCount++
			case "ok":
				okCount++
			}
		}
	}
	if errCount != 2 || okCount != 1 {
		t.Fatalf("subprocess_reconnect outcomes: err=%d ok=%d, want 2 errors and 1 ok", errCount, okCount)
	}

	assertNoPIILeak(t, after, events, selfNum)
}

func TestTelemetryFederationRedialResumedAndSentinels(t *testing.T) {
	rec := installTestTelemetrySink(t)
	before := telemetry.Default().Comlink.Snapshot()

	selfNum := "fedself1" + strings.Repeat("s", 120)
	peerV2 := "fedpeer2" + strings.Repeat("a", 120)
	peerV1 := "fedpeer1" + strings.Repeat("b", 120)
	peerDenied := "feddeny0" + strings.Repeat("c", 120)
	peerPinned := "fedpin00" + strings.Repeat("d", 120)

	pinnedExpectedID, _ := nex.NewIdentity()
	pinnedExpectedPub, _ := pinnedExpectedID.Public()
	wrongPeerID, _ := nex.NewIdentity()
	v2PeerID, _ := nex.NewIdentity()

	client, _, srv := startFakeHandset(t, selfNum, []Contact{
		{Name: "p2", Number: peerV2, CommunicationApproved: true},
		{Name: "p1", Number: peerV1, CommunicationApproved: true},
	})
	fed := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: peerPinned + "=" + pinnedExpectedPub.ID(),
		HelloTimeout:      80 * time.Millisecond,
		RedialBaseDelay:   15 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	defer fed.Close()

	// 1. Register v2 peer, handshake online, start outbound chunked transfer,
	//    drop circuit (hangup) -> redial (first offline, then online) -> retransmit + complete ack.
	callV2, err := fed.RegisterRemoteMember(context.Background(), "swm-20261207-170332-feedface", &swarm.MemberRecord{
		Name: "w1", Role: swarm.RoleWorker, ComlinkPeer: "p2",
	})
	if err != nil {
		t.Fatalf("RegisterRemoteMember(p2): %v", err)
	}
	// Drain initial dial notification so srv.dialCh yields the subsequent redial call ID.
	select {
	case <-srv.dialCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out draining initial dialCh entry")
	}
	fed.HandleEvent(context.Background(), Event{Type: "answer", Call: callV2, From: peerV2})
	hello := waitForSayOp(t, srv, callV2, OpHostHello, 2*time.Second)
	peerHello := buildPeerSignedHello(t, v2PeerID, peerV2, selfNum, generateRandomHex(32), hello.HelloNonce, nil)
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: callV2, From: peerV2, Text: peerHello})

	payload := bytes.Repeat([]byte("outbound-resumed-secret-"), 4000) // ~96 KiB -> 3 chunks
	xferID, _, err := fed.SendTransfer(context.Background(), peerV2, "swm-20261207-170332-feedface", "w1", "t1", ChunkKindArtifact, payload)
	if err != nil {
		t.Fatalf("SendTransfer: %v", err)
	}

	// Make peer offline for first redial attempt, then online after offline event is observed.
	srv.mu.Lock()
	srv.online[peerV2] = false
	srv.mu.Unlock()
	fed.HandleEvent(context.Background(), Event{Type: "hangup", Call: callV2})

	waitCondition(t, 2*time.Second, "circuit_redial offline attempt", func() bool {
		for _, ev := range rec.Snapshot() {
			if ev.Component == "comlinkbridge" && ev.Action == "circuit_redial" && ev.Outcome == "offline" {
				return true
			}
		}
		return false
	})

	srv.mu.Lock()
	srv.online[peerV2] = true
	srv.mu.Unlock()

	var redialCallID string
	select {
	case d := <-srv.dialCh:
		redialCallID = d.Call
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for peerV2 redial")
	}
	waitCondition(t, 2*time.Second, "circuit_redial ok event", func() bool {
		for _, ev := range rec.Snapshot() {
			if ev.Component == "comlinkbridge" && ev.Action == "circuit_redial" && ev.Outcome == "ok" && ev.Extra["reason"] == disconnectReasonHangup {
				return true
			}
		}
		return false
	})

	// Resume outbound chunk transfer via missing-chunk ack, then complete ack.
	fed.HandleEvent(context.Background(), Event{Type: "answer", Call: redialCallID, From: peerV2})
	hello2 := waitForSayOp(t, srv, redialCallID, OpHostHello, 2*time.Second)
	peerHello2 := buildPeerSignedHello(t, v2PeerID, peerV2, selfNum, generateRandomHex(32), hello2.HelloNonce, nil)
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: redialCallID, From: peerV2, Text: peerHello2})

	ackMissing, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpArtifactAck, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		Ack: &ChunkAck{TransferID: xferID, ReceivedUpTo: 1, Missing: []int{1}},
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: redialCallID, From: peerV2, Text: string(ackMissing)})

	ackDone, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpArtifactAck, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		Ack: &ChunkAck{TransferID: xferID, ReceivedUpTo: 3, Complete: true},
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: redialCallID, From: peerV2, Text: string(ackDone)})

	// 2. Sentinel: ErrUnauthorizedStream (work_report targeting unauthorized member on peerV2).
	unauthReport, _ := json.Marshal(remoteOpMessage{
		NectereOp: OpWorkReport, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		SwarmID: "swm-20261207-170332-feedface", MemberName: "rogue_worker", TaskName: "t1",
	})
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: redialCallID, From: peerV2, Text: string(unauthReport)})

	// 3. Sentinels on v1 circuit: ErrV1MultiplexUnsupported + ErrRemoteParentUnsupported.
	callV1, err := fed.RegisterRemoteMember(context.Background(), "swm-20261207-170332-feedface", &swarm.MemberRecord{
		Name: "v1a", Role: swarm.RoleWorker, ComlinkPeer: "p1",
	})
	if err != nil {
		t.Fatalf("RegisterRemoteMember(p1): %v", err)
	}
	fed.HandleEvent(context.Background(), Event{Type: "answer", Call: callV1, From: peerV1})
	waitCondition(t, 2*time.Second, "p1 v1 fallback", func() bool {
		info, ok := fed.CircuitInfo(peerV1)
		return ok && info.ProtoVersion == ComlinkProtoV1 && info.State == CircuitOnline
	})

	if _, err := fed.RegisterRemoteMember(context.Background(), "swm-20261207-170332-feedface", &swarm.MemberRecord{
		Name: "v1b", Role: swarm.RoleWorker, ComlinkPeer: "p1",
	}); !errors.Is(err, ErrV1MultiplexUnsupported) {
		t.Fatalf("expected ErrV1MultiplexUnsupported, got %v", err)
	}
	if err := fed.PromoteBlackboardRaw(context.Background(), peerV1, "swm-20261207-170332-feedface", json.RawMessage(`{}`)); !errors.Is(err, ErrRemoteParentUnsupported) {
		t.Fatalf("expected ErrRemoteParentUnsupported, got %v", err)
	}

	// 4. Sentinel: ErrPeerNotAllowed (inbound ring from non-allowlisted peer).
	deniedCall := strings.Repeat("e", 64)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: deniedCall, From: peerDenied})

	// 5. Sentinel: ErrPeerKeyPinMismatch (inbound ring from allowlisted pinned peer, then wrong key host_hello).
	pinnedCall := strings.Repeat("f", 64)
	fed.HandleEvent(context.Background(), Event{Type: "ring", Call: pinnedCall, From: peerPinned})
	wrongHello := buildPeerSignedHello(t, wrongPeerID, peerPinned, selfNum, generateRandomHex(32), "", nil)
	fed.HandleEvent(context.Background(), Event{Type: "say", Call: pinnedCall, From: peerPinned, Text: wrongHello})

	// 6. Sentinel: ErrOutboundQueueFull (fill control queue cap on a reconnecting/dialing circuit).
	for i := 0; i < MaxQueuedOutboundPerCircuit; i++ {
		if err := fed.enqueueOutboundItem(peerV1, queuedOutbound{MsgID: newMsgID(), Op: OpBoardDelta, FrameJSON: "{}"}); err != nil {
			t.Fatalf("enqueueOutboundItem(%d): %v", i, err)
		}
	}
	if err := fed.enqueueOutboundItem(peerV1, queuedOutbound{MsgID: newMsgID(), Op: OpBoardDelta, FrameJSON: "{}"}); !errors.Is(err, ErrOutboundQueueFull) {
		t.Fatalf("expected ErrOutboundQueueFull, got %v", err)
	}

	after := telemetry.Default().Comlink.Snapshot()
	if got := after.Redials - before.Redials; got < 2 {
		t.Fatalf("Redials delta = %d, want >= 2", got)
	}
	if got := after.ChunkTransfers.Count - before.ChunkTransfers.Count; got != 1 {
		t.Fatalf("ChunkTransfers.Count delta = %d, want 1", got)
	}
	if got := after.ChunkResumes - before.ChunkResumes; got != 1 {
		t.Fatalf("ChunkResumes delta = %d, want 1", got)
	}
	if got := after.DisconnectReasons[disconnectReasonAuthError] - before.DisconnectReasons[disconnectReasonAuthError]; got != 1 {
		t.Fatalf("DisconnectReasons[auth_error] delta = %d, want 1", got)
	}
	for _, wantClass := range []string{
		sentinelErrV1MultiplexUnsupported,
		sentinelErrRemoteParentUnsupported,
		sentinelErrPeerNotAllowed,
		sentinelErrPeerKeyPinMismatch,
		sentinelErrUnauthorizedStream,
		sentinelErrOutboundQueueFull,
	} {
		if got := after.SentinelErrors[wantClass] - before.SentinelErrors[wantClass]; got < 1 {
			t.Fatalf("SentinelErrors[%q] delta = %d, want >= 1", wantClass, got)
		}
	}

	events := rec.Snapshot()
	var sawOutboundResumed bool
	for _, ev := range events {
		if ev.Component == "comlinkbridge" && ev.Action == "chunk_transfer" &&
			ev.Outcome == "ok" &&
			ev.Extra["direction"] == "outbound" &&
			ev.Extra["kind"] == ChunkKindArtifact &&
			ev.Extra["chunks"] == "3" &&
			ev.Extra["retransmits"] == "1" &&
			ev.Extra["resumed"] == "true" &&
			ev.Bytes == int64(len(payload)) {
			sawOutboundResumed = true
		}
	}
	if !sawOutboundResumed {
		t.Fatalf("expected outbound resumed chunk_transfer event, got %+v", events)
	}

	assertNoPIILeak(t, after, events,
		selfNum, peerV2, peerV1, peerDenied, peerPinned,
		callV2, redialCallID, callV1, deniedCall, pinnedCall,
		xferID, "swm-20261207-170332-feedface", "outbound-resumed-secret-",
	)
}

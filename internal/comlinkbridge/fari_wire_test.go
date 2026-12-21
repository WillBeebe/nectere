package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

// Keep a copy of the actual text a carrier would send. Tests below never
// feed JSON captured by a test observer back into a negotiated receiver.
type fariCapture struct {
	Carrier
	frames []string
}

func (c *fariCapture) SayFrame(_ context.Context, _ string, text string) error {
	c.frames = append(c.frames, text)
	return nil
}

func TestFariCoordinationWire(t *testing.T) {
	isolateComlinkEnv(t)
	alice, bob := testPeerNum("alice", "a"), testPeerNum("bob", "b")
	const call = "primary"
	const lane = "lane"
	ka, pa := mustID(t)
	kb, pb := mustID(t)
	a := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: alice, DaemonIdentity: &ka})
	b := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: bob, DaemonIdentity: &kb})
	seedCircuit(a, bob, call, ComlinkProtoV2, true, HostCapacity{})
	seedCircuit(b, alice, call, ComlinkProtoV2, true, HostCapacity{})
	na, nb := coordinationChallenge(), coordinationChallenge()
	a.mu.Lock()
	a.circuits[bob].peerPubID = pb.ID()
	a.circuits[bob].fariLink = newCoordinationLink(call, na, nb, pb)
	a.callToPeer[lane] = bob
	a.mu.Unlock()
	b.mu.Lock()
	b.circuits[alice].peerPubID = pa.ID()
	b.circuits[alice].fariLink = newCoordinationLink(call, nb, na, pa)
	b.callToPeer[lane] = alice
	b.mu.Unlock()
	ctx := context.Background()
	send := func(op remoteOpMessage) []string {
		t.Helper()
		c := new(fariCapture)
		must(t, a.sendCoordination(ctx, c, call, []byte(mustMarshalOp(op))))
		for _, frame := range c.frames {
			if !strings.HasPrefix(frame, coordination.Prefix) || len(frame) > MaxEventTextBytes || strings.Contains(frame, "nectere_op") {
				t.Fatal("expected bounded Fari frame")
			}
		}
		return c.frames
	}
	receive := func(id, text string, want bool) remoteOpMessage {
		t.Helper()
		ev := Event{Type: "say", Call: id, From: alice, Text: text}
		op, ok := b.decodeOperation(alice, &ev)
		if ok != want {
			t.Fatalf("unexpected acceptance %v on %s, length %d", ok, id, len(text))
		}
		return op
	}
	op := remoteOpMessage{NectereOp: OpTaskDispatch, MsgID: newMsgID(), SwarmID: "test", TaskName: "build", MemberName: "w", Generation: 1}
	log := farirecord.New(t.TempDir())
	defer log.Close()
	key := make([]byte, 32)
	must(t, log.Start("test", key, make([]byte, 16)))
	a.SetFariRecorder(log)
	first := send(op)[0]
	log.Stop("test")
	frames, _, err := log.Read("test", key, 0)
	must(t, err)
	want, err := coordination.Encode([]byte(mustMarshalOp(op)))
	must(t, err)
	if len(frames) != 1 || frames[0].Kind != "sent" || frames[0].Payload != mustMarshalOp(op) || !slices.Equal(frames[0].Tokens, want) {
		t.Fatal("recording did not contain the exact signed dispatch")
	}
	receive(call, mustMarshalOp(op), false)
	receive(lane, first, false)
	receive(call, strings.Replace(first, "1.0.1.", "2.0.1.", 1), false)
	receive(call, first[:len(first)-4]+"AAAA", false)
	check(t, receive(call, first, true).fariDispatchID == op.MsgID, "missing verified task binding")
	receive(call, first, false)
	for _, size := range []int{60 << 10, 241 << 10} {
		msg := remoteOpMessage{NectereOp: OpFariResponse, OperationID: newMsgID(), MsgID: newMsgID(), Payload: json.RawMessage(`{"body":"` + strings.Repeat("X", size) + `"}`)}
		frames := send(msg)
		if len(frames) < 2 {
			t.Fatal("missing segments")
		}
		receive(call, frames[0], false)
		receive(call, frames[0], false)
		receive(call, frames[1][:len(frames[1])-4]+"AAAA", false)
		other := send(remoteOpMessage{NectereOp: OpTaskProgress, TaskName: "while assembling"})[0]
		receive(call, other, true)
		for i := len(frames) - 1; i > 0; i-- {
			got := receive(call, frames[i], i == 1)
			if i == 1 && mustMarshalOp(got) != mustMarshalOp(msg) {
				t.Fatal("assembled response was changed")
			}
		}
		for _, part := range frames {
			receive(call, part, false)
		}
	}
	// A fresh challenge makes a formerly valid packet unusable, even with
	// the same call ID and enrolled daemon key.
	old := send(op)[0]
	b.mu.Lock()
	b.circuits[alice].fariLink = newCoordinationLink(call, coordinationChallenge(), na, pa)
	b.mu.Unlock()
	receive(call, old, false)
	// Negotiation does not force call management into the task grammar.
	receive(call, mustMarshalOp(remoteOpMessage{NectereOp: OpHostHeartbeat}), true)
	a.mu.Lock()
	delete(a.callToPeer, call)
	a.mu.Unlock()
	if err := a.sendCoordination(ctx, new(fariCapture), call, []byte(mustMarshalOp(op))); !errors.Is(err, errFariInactive) {
		t.Fatal("detached circuit sent a command")
	}
}

func TestFariRecordingScope(t *testing.T) {
	a := remoteOpMessage{NectereOp: OpTaskDispatch, SwarmID: "a"}
	batch := remoteOpMessage{NectereOp: OpTaskDispatchBatch, BatchOps: []remoteOpMessage{a, a}}
	if recordingTarget(batch) != "a" {
		t.Fatal("same-swarm dispatch")
	}
	batch.BatchOps[1].SwarmID = "b"
	if recordingTarget(batch) != "" {
		t.Fatal("cross-swarm dispatch")
	}
	for _, op := range []string{OpFariRequest, OpFariResponse, OpSwarmRPCResp, OpAccordVoteSubmit, OpChildSwarmDispatch} {
		if recordingTarget(remoteOpMessage{NectereOp: op, SwarmID: "a"}) != "" {
			t.Fatal(op)
		}
	}
}

func TestFariLegacyPeer(t *testing.T) {
	isolateComlinkEnv(t)
	peer := testPeerNum("legacy", "l")
	f := newTestFedBridge(t, nil, nil, FederationOptions{})
	seedCircuit(f, peer, "legacy", ComlinkProtoV2, true, HostCapacity{Capabilities: []string{ComlinkCapFari}})
	ctx := context.Background()
	c := new(fariCapture)
	raw := mustMarshalOp(remoteOpMessage{NectereOp: OpTaskCancel, MsgID: newMsgID()})
	must(t, f.sendCoordination(ctx, c, "legacy", []byte(raw)))
	check(t, len(c.frames) == 1 && c.frames[0] == raw, "unsigned capability changed codec")
	for _, name := range []string{OpFariRequest, OpFariWake, OpFariResponse} {
		secret := mustMarshalOp(remoteOpMessage{NectereOp: name, MsgID: newMsgID()})
		if err := f.sendCoordination(ctx, c, "legacy", []byte(secret)); !errors.Is(err, errFariInactive) {
			t.Fatal("private send on legacy link")
		}
		if _, ok := f.decodeOperation(peer, &Event{Call: "legacy", Text: secret}); ok {
			t.Fatal("private receive on legacy link")
		}
	}
	check(t, len(c.frames) == 1, "private data leaked")
}

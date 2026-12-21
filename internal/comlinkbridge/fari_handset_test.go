//go:build !google3

package comlinkbridge

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Exercise real handset identities, encrypted calls and both event pumps.
// Only the endpoints' local socket directory is shared.
func TestFariOverComlinkHandsets(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	numA, numB, carA, _, a, b, _, _, _, _ := setupLocalInProcBridgePair(t, ctx, false, false)
	received := make(chan remoteOpMessage, 3)
	b.mu.Lock()
	b.hooks.OnTaskDispatch = func(_ context.Context, _ InboundMessageContext, op remoteOpMessage) error { received <- op; return nil }
	b.mu.Unlock()
	responses := make(chan int, 1)
	a.mu.Lock()
	a.hooks.OnBackpressure = func(_ context.Context, _ string, depth int, _ uint64) { responses <- depth }
	a.mu.Unlock()
	call, err := a.RegisterRemoteMember(ctx, "demo", &swarm.MemberRecord{Name: "worker", Role: swarm.RoleWorker, ComlinkPeer: numB})
	must(t, err)
	waitCondition(t, 8*time.Second, "both signed Fari challenges", func() bool {
		x, _ := a.CircuitInfo(numB)
		y, _ := b.CircuitInfo(numA)
		return x.FariActive && y.FariActive && x.CallID == call && y.CallID == call
	})
	op := remoteOpMessage{NectereOp: OpTaskDispatch, ProtoVersion: ComlinkProtoV2, SwarmID: "demo", MemberName: "worker", TaskName: "build", Generation: 1, MsgID: newMsgID()}
	must(t, carA.SayFrame(ctx, call, mustMarshalOp(op)))
	op.Purpose = strings.Repeat("Δ", 29000)
	must(t, a.sendCoordination(ctx, carA, call, []byte(mustMarshalOp(op))))
	got := mustRecv(t, received, 6*time.Second, "verified dispatch")
	if got.fariDispatchID != op.MsgID || got.Purpose != op.Purpose || got.fariBinding == "" {
		t.Fatal("unsigned or incomplete operation reached the worker")
	}
	must(t, b.sendV2RawOp(ctx, numA, remoteOpMessage{NectereOp: OpBackpressure, QueueDepth: 17}, true))
	if depth := mustRecv(t, responses, 3*time.Second, "reverse operation"); depth != 17 {
		t.Fatal("reverse operation lost fields")
	}
}

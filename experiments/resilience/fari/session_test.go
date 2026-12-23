package fari

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

func newBoundVirtualSessions(t *testing.T, clk *fakeClock, mutate func(*ControlBinding), opts ...VirtualOption) (*Session, *Session, *StreamEndpoint, *StreamEndpoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	epA, epB, err := NewVirtualPair("call-"+t.Name(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = epA.Close()
		_ = epB.Close()
	})

	b := testBinding(clk.Now())
	b.Seq = 0
	if mutate != nil {
		mutate(&b)
	}

	sA, err := NewSession(epA, RoleInitiator, Config{Binding: b, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	sB, err := NewSession(epB, RoleResponder, Config{Binding: b.PeerBinding(), Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- sB.AcceptBind(ctx) }()
	if err := sA.Bind(ctx); err != nil {
		t.Fatalf("Bind failed: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("AcceptBind failed: %v", err)
	}
	return sA, sB, epA, epB
}

func sendRawControlMsg(t *testing.T, ep *StreamEndpoint, msg ControlMessage, replyTo string) {
	t.Helper()
	words, err := EncodeMessage(msg)
	if err != nil {
		t.Fatalf("EncodeMessage failed: %v", err)
	}
	if _, _, err := ep.SendFrame(t.Context(), "say", append([]uint16{fragFinal}, words...), replyTo); err != nil {
		t.Fatalf("SendFrame failed: %v", err)
	}
}

func TestPrincipalAndForwardingRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	// 1. Self-binding Principal == PeerPrincipal rejected.
	b := testBinding(clk.Now())
	b.PeerPrincipal = b.Principal
	if err := b.ValidateAt(clk.Now()); !errors.Is(err, ErrPrincipalMismatch) {
		t.Fatalf("expected ErrPrincipalMismatch for self-principal, got %v", err)
	}

	// 2. Unauthorized grant forwarding: grant minted for workerA (keyA) presented by workerB (keyB).
	issuer, _ := nex.NewIdentity()
	issuerPub, _ := issuer.Public()
	keyA, _ := nex.NewIdentity()
	pubA, _ := keyA.Public()
	keyB, _ := nex.NewIdentity()
	pubB, _ := keyB.Public()
	coordKey, _ := nex.NewIdentity()

	grantBinding := testBinding(clk.Now())
	grantBinding.Principal = "worker-a"
	grantBinding.PeerPrincipal = "coordinator"
	grantBinding.Seq = 0
	grant, err := MintGrant(issuer, grantBinding, pubA)
	if err != nil {
		t.Fatal(err)
	}

	// Case 2a: workerB presents workerA's grant while claiming to be workerA.
	epAtk, epCoord, err := NewVirtualPair("call-fwd-1", WithVirtualIdentities(keyB, coordKey))
	if err != nil {
		t.Fatal(err)
	}
	defer epAtk.Close()
	defer epCoord.Close()

	atkSess, err := NewSession(epAtk, RoleInitiator, Config{
		Binding: grantBinding, // attacker lies and claims Principal="worker-a"
		Clock:   clk.Now,
		Grant:   &grant,
	})
	if err != nil {
		t.Fatal(err)
	}
	coordSess, err := NewSession(epCoord, RoleResponder, Config{
		Binding:   grantBinding.PeerBinding(),
		Clock:     clk.Now,
		IssuerKey: &issuerPub,
	})
	if err != nil {
		t.Fatal(err)
	}
	bindErr := make(chan error, 1)
	go func() { bindErr <- coordSess.AcceptBind(ctx) }()
	_ = atkSess.Bind(ctx)
	if err := <-bindErr; !errors.Is(err, ErrUnauthorizedForward) {
		t.Fatalf("expected ErrUnauthorizedForward for stolen grant with mismatched presenter key %s vs %s, got %v", pubA.ID(), pubB.ID(), err)
	}

	// Case 2b: workerB presents workerA's grant under workerB's own principal.
	epAtk2, epCoord2, err := NewVirtualPair("call-fwd-2", WithVirtualIdentities(keyB, coordKey))
	if err != nil {
		t.Fatal(err)
	}
	defer epAtk2.Close()
	defer epCoord2.Close()

	bAsB := grantBinding
	bAsB.Principal = "worker-b"
	atkSess2, _ := NewSession(epAtk2, RoleInitiator, Config{Binding: bAsB, Clock: clk.Now, Grant: &grant})
	coordSess2, _ := NewSession(epCoord2, RoleResponder, Config{Binding: bAsB.PeerBinding(), Clock: clk.Now, IssuerKey: &issuerPub})
	go func() { _ = atkSess2.Bind(ctx) }()
	if err := coordSess2.AcceptBind(ctx); !errors.Is(err, ErrUnauthorizedForward) {
		t.Fatalf("expected ErrUnauthorizedForward for grant principal mismatch, got %v", err)
	}

	// Case 2c: omitting grant when responder pins IssuerKey fails closed.
	epNoGrant, epCoord3, err := NewVirtualPair("call-nogrant", WithVirtualIdentities(keyA, coordKey))
	if err != nil {
		t.Fatal(err)
	}
	defer epNoGrant.Close()
	defer epCoord3.Close()
	sNoGrant, _ := NewSession(epNoGrant, RoleInitiator, Config{Binding: grantBinding, Clock: clk.Now})
	sCoord3, _ := NewSession(epCoord3, RoleResponder, Config{Binding: grantBinding.PeerBinding(), Clock: clk.Now, IssuerKey: &issuerPub})
	go func() { _ = sNoGrant.Bind(ctx) }()
	if err := sCoord3.AcceptBind(ctx); !errors.Is(err, ErrInvalidGrant) {
		t.Fatalf("expected ErrInvalidGrant when grant omitted, got %v", err)
	}

	// 3. Mid-session principal mismatch on an otherwise bound session.
	sA, sB, epA, _ := newBoundVirtualSessions(t, clk, nil)
	lastWire, _ := epA.Stream().Last()
	badPrincipalMsg := ControlMessage{
		Op:      OpHeartbeat,
		Binding: sA.Binding(),
	}
	badPrincipalMsg.Binding.Seq++
	badPrincipalMsg.Binding.Principal = "intruder"
	sendRawControlMsg(t, epA, badPrincipalMsg, lastWire.ID)
	if _, err := sB.Receive(ctx); !errors.Is(err, ErrPrincipalMismatch) {
		t.Fatalf("expected ErrPrincipalMismatch, got %v", err)
	}

	// 4. Forwarding a signed Fari frame from session A<->B onto session C<->B rejected.
	keyC, _ := nex.NewIdentity()
	ep1A, ep1B, _ := NewVirtualPair("call-fwd-frame", WithVirtualIdentities(keyA, coordKey))
	defer ep1A.Close()
	defer ep1B.Close()
	ep2C, ep2B, _ := NewVirtualPair("call-fwd-frame", WithVirtualIdentities(keyC, coordKey))
	defer ep2C.Close()
	defer ep2B.Close()
	rawAtoB, _, err := ep1A.Stream().SignAs(pubA.ID(), keyA, "say", []uint16{1, 2}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := ep2B.InjectRaw(ctx, rawAtoB); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ep2B.RecvFrame(ctx); err == nil {
		t.Fatal("accepted forwarded frame from a different principal stream")
	}

	// 5. Tampered grant signature rejected.
	tamperedGrant := grant
	tamperedGrant.Signature = slices.Clone(grant.Signature)
	tamperedGrant.Signature[0] ^= 0xff
	epT1, epT2, _ := NewVirtualPair("call-tampered-grant", WithVirtualIdentities(keyA, coordKey))
	defer epT1.Close()
	defer epT2.Close()
	sT1, _ := NewSession(epT1, RoleInitiator, Config{Binding: grantBinding, Clock: clk.Now, Grant: &tamperedGrant})
	sT2, _ := NewSession(epT2, RoleResponder, Config{Binding: grantBinding.PeerBinding(), Clock: clk.Now, IssuerKey: &issuerPub})
	go func() { _ = sT1.Bind(ctx) }()
	if err := sT2.AcceptBind(ctx); !errors.Is(err, ErrInvalidGrant) {
		t.Fatalf("expected ErrInvalidGrant for tampered signature, got %v", err)
	}
}

func TestParentAndSessionBinding(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	cases := []struct {
		name   string
		mutate func(*ControlBinding)
		want   error
	}{
		{
			name:   "parent_swarm_mismatch",
			mutate: func(b *ControlBinding) { b.Parent.ParentSwarmID = "swm-wrong" },
			want:   ErrParentMismatch,
		},
		{
			name:   "parent_task_mismatch",
			mutate: func(b *ControlBinding) { b.Parent.ParentTaskName = "task-wrong" },
			want:   ErrParentMismatch,
		},
		{
			name:   "parent_session_mismatch",
			mutate: func(b *ControlBinding) { b.Parent.ParentSessionID = "psess-wrong" },
			want:   ErrParentMismatch,
		},
		{
			name:   "session_id_mismatch",
			mutate: func(b *ControlBinding) { b.SessionID = "sess-other" },
			want:   ErrSessionMismatch,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sA, sB, epA, _ := newBoundVirtualSessions(t, clk, nil)
			lastWire, _ := epA.Stream().Last()
			msg := ControlMessage{Op: OpHeartbeat, Binding: sA.Binding()}
			msg.Binding.Seq++
			tc.mutate(&msg.Binding)
			sendRawControlMsg(t, epA, msg, lastWire.ID)
			if _, err := sB.Receive(ctx); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}
}

func TestGenerationFencing(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	// Generation == 0 rejected.
	zeroGen := testBinding(clk.Now())
	zeroGen.Generation = 0
	if err := zeroGen.ValidateAt(clk.Now()); !errors.Is(err, ErrInvalidGeneration) {
		t.Fatalf("expected ErrInvalidGeneration, got %v", err)
	}

	// Stale & future generations rejected on receive.
	for _, tc := range []struct {
		name string
		gen  uint64
		want error
	}{
		{"zero", 0, ErrInvalidGeneration},
		{"stale", 1, ErrStaleGeneration},
		{"future", 3, ErrFutureGeneration},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sA, sB, epA, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) { b.Generation = 2 })
			lastWire, _ := epA.Stream().Last()
			msg := ControlMessage{Op: OpHeartbeat, Binding: sA.Binding()}
			msg.Binding.Seq++
			msg.Binding.Generation = tc.gen
			sendRawControlMsg(t, epA, msg, lastWire.ID)
			if _, err := sB.Receive(ctx); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}

	// GenerationFence blocks reuse of retired/stale generation across sessions.
	fence := NewGenerationFence()
	epA1, epB1, _ := NewVirtualPair("call-fence-1")
	defer epA1.Close()
	defer epB1.Close()
	b1 := testBinding(clk.Now())
	b1.Generation = 2
	b1.Seq = 0
	s1A, err := NewSession(epA1, RoleInitiator, Config{Binding: b1, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	s1B, err := NewSession(epB1, RoleResponder, Config{Binding: b1.PeerBinding(), Clock: clk.Now, GenerationFence: fence})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s1A.Bind(ctx) }()
	if err := s1B.AcceptBind(ctx); err != nil {
		t.Fatal(err)
	}
	_ = s1B.Close()

	// Re-attempting generation 2 (or 1) against fence must fail closed; generation 3 succeeds.
	epA2, epB2, _ := NewVirtualPair("call-fence-2")
	defer epA2.Close()
	defer epB2.Close()
	if _, err := NewSession(epB2, RoleResponder, Config{Binding: b1.PeerBinding(), Clock: clk.Now, GenerationFence: fence}); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected ErrGenerationFenced on reused gen=2, got %v", err)
	}
	b3 := b1
	b3.Generation = 3
	b3.SessionID = "sess-003"
	if _, err := NewSession(epB2, RoleResponder, Config{Binding: b3.PeerBinding(), Clock: clk.Now, GenerationFence: fence}); err != nil {
		t.Fatalf("expected gen=3 to be admitted, got %v", err)
	}
}

func TestMonotonicSeqAntiReplayAndRetractRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	// 1. Wire envelope replay rejected by Fari stream + Seq check.
	var captured [][]byte
	var capMu sync.Mutex
	sA, sB, epA, epB := newBoundVirtualSessions(t, clk, nil, WithVirtualHook(func(_ context.Context, dir Direction, raw []byte) ([]byte, error) {
		if dir == DirInitiatorToResponder {
			capMu.Lock()
			captured = append(captured, slices.Clone(raw))
			capMu.Unlock()
		}
		return raw, nil
	}))
	go func() {
		msg, err := sB.Receive(ctx)
		if err == nil {
			_, _ = sB.Ack(ctx, msg)
		}
	}()
	if _, err := sA.Heartbeat(ctx, []byte("hb-1")); err != nil {
		t.Fatal(err)
	}
	capMu.Lock()
	replayFrame := slices.Clone(captured[len(captured)-1])
	capMu.Unlock()
	if err := epB.InjectRaw(ctx, replayFrame); err != nil {
		t.Fatal(err)
	}
	if _, err := sB.Receive(ctx); err == nil {
		t.Fatal("accepted replayed signed wire frame")
	}
	_ = epA.Close()

	// 2. Logical Seq replay / out-of-order rejection.
	for _, tc := range []struct {
		name string
		seq  uint64
		want error
	}{
		{"zero", 0, ErrSequenceOrder},
		{"duplicate_prev", 2, ErrReplaySeq},
		{"gap_future", 4, ErrSequenceOrder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s1, s2, ep1, _ := newBoundVirtualSessions(t, clk, nil)
			lastWire, _ := ep1.Stream().Last()
			msg := ControlMessage{Op: OpHeartbeat, Binding: s1.Binding()}
			msg.Binding.Seq = tc.seq
			sendRawControlMsg(t, ep1, msg, lastWire.ID)
			if _, err := s2.Receive(ctx); !errors.Is(err, tc.want) {
				t.Fatalf("expected %v, got %v", tc.want, err)
			}
		})
	}

	// 3. OpRetract & OpRollback invalidate open queries while preserving strictly monotonic Seq.
	s1, s2, _, _ := newBoundVirtualSessions(t, clk, nil)
	q1, err := s1.SendQuery(ctx, "resilience/ctrl", "q1", []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	recvQ1, err := s2.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Retract q1 before reply.
	go func() {
		rMsg, err := s2.Receive(ctx)
		if err == nil {
			_, _ = s2.Ack(ctx, rMsg)
		}
	}()
	if _, err := s1.Retract(ctx, q1.Binding.Seq, "resilience/ctrl", "q1", []byte("abort")); err != nil {
		t.Fatalf("Retract failed: %v", err)
	}
	if _, err := s2.Reply(ctx, recvQ1, []byte("late")); !errors.Is(err, ErrRetracted) {
		t.Fatalf("expected ErrRetracted on reply to retracted query, got %v", err)
	}

	// Now send q2, then rollback to q1's seq (cancelling q2), verifying Seq keeps increasing.
	q2, err := s1.SendQuery(ctx, "resilience/ctrl", "q2", []byte("two"))
	if err != nil {
		t.Fatal(err)
	}
	recvQ2, err := s2.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	seqBefore := s1.Binding().Seq
	go func() {
		rbMsg, err := s2.Receive(ctx)
		if err == nil {
			_, _ = s2.Ack(ctx, rbMsg)
		}
	}()
	rb, err := s1.Rollback(ctx, q1.Binding.Seq, "resilience/ctrl", []byte("checkpoint"))
	if err != nil {
		t.Fatalf("Rollback failed: %v", err)
	}
	if rb.Binding.Seq != seqBefore+1 || s1.Binding().Seq <= rb.Binding.Seq {
		t.Fatalf("rollback broke monotonic seq: before=%d rb=%d after=%d", seqBefore, rb.Binding.Seq, s1.Binding().Seq)
	}
	if _, err := s2.Reply(ctx, recvQ2, []byte("stale")); !errors.Is(err, ErrRetracted) {
		t.Fatalf("expected ErrRetracted after rollback, got %v", err)
	}
	_ = q2
}

func TestDeterministicExpiryBoundaries(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()
	expiry := clk.Now().Add(10 * time.Second)

	// Boundary now == Expiry must fail closed.
	b := testBinding(clk.Now())
	b.Expiry = expiry
	if err := b.ValidateAt(expiry); !errors.Is(err, ErrBindingExpired) {
		t.Fatalf("expected ErrBindingExpired at now == Expiry, got %v", err)
	}

	// Valid before expiry, then advance fake clock to Expiry mid-session.
	sA, sB, epA, _ := newBoundVirtualSessions(t, clk, func(cb *ControlBinding) {
		cb.Expiry = expiry
	})
	go func() {
		hb, err := sB.Receive(ctx)
		if err == nil {
			_, _ = sB.Ack(ctx, hb)
		}
	}()
	if _, err := sA.Heartbeat(ctx, []byte("before")); err != nil {
		t.Fatalf("expected heartbeat before expiry to pass, got %v", err)
	}

	// Advance clock to exact Expiry -> Send must reject without reliance on wall time.
	clk.Set(expiry)
	if _, err := sA.SendHeartbeat(ctx, []byte("at-expiry")); !errors.Is(err, ErrBindingExpired) {
		t.Fatalf("expected ErrBindingExpired at expiry, got %v", err)
	}
	if _, err := sB.Receive(ctx); !errors.Is(err, ErrBindingExpired) {
		t.Fatalf("expected receiver ErrBindingExpired at expiry, got %v", err)
	}

	// Mismatched extended expiry on peer frame rejected.
	clk2 := newFakeClock()
	sA2, sB2, epA2, _ := newBoundVirtualSessions(t, clk2, nil)
	lastWire, _ := epA2.Stream().Last()
	badExp := ControlMessage{Op: OpHeartbeat, Binding: sA2.Binding()}
	badExp.Binding.Seq++
	badExp.Binding.Expiry = badExp.Binding.Expiry.Add(time.Hour)
	sendRawControlMsg(t, epA2, badExp, lastWire.ID)
	if _, err := sB2.Receive(ctx); !errors.Is(err, ErrExpiryMismatch) {
		t.Fatalf("expected ErrExpiryMismatch, got %v", err)
	}

	// Mid-multipart expiry: advance clock right after first fragMore / fragNext.
	clk3 := newFakeClock()
	exp3 := clk3.Now().Add(30 * time.Second)
	sA3, sB3, _, _ := newBoundVirtualSessions(t, clk3, func(cb *ControlBinding) {
		cb.Expiry = exp3
		cb.Limits.MaxFrames = 64
		cb.Limits.MaxBytes = 1 << 20
		cb.Limits.MaxTokens = 1 << 16
	}, WithVirtualHook(func(_ context.Context, dir Direction, raw []byte) ([]byte, error) {
		if dir == DirResponderToInitiator && sA3Ready(clk3, exp3, raw) {
			// Hook advances fake clock after fragNext is in flight.
			clk3.Set(exp3)
		}
		return raw, nil
	}))
	go func() { _, _ = sB3.Receive(ctx) }()
	if _, err := sA3.SendQuery(ctx, "resilience/ctrl", "q-mid-exp", bytes.Repeat([]byte("E"), 10_000)); !errors.Is(err, ErrBindingExpired) {
		t.Fatalf("expected ErrBindingExpired mid-multipart, got %v", err)
	}
	_ = epA
}

func sA3Ready(_ *fakeClock, _ time.Time, raw []byte) bool {
	return bytes.Contains(raw, []byte(`"kind":"which"`))
}

func TestScopeAndBudgetExhaustion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	// 1. Scope denial + MaxCalls exhaustion (still allows OpFinish cleanly).
	sA, sB, _, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxCalls = 1
		b.Limits.AllowedScopes = []string{"allowed/one"}
	})
	if _, err := sA.SendQuery(ctx, "forbidden/two", "q-bad-scope", []byte("x")); !errors.Is(err, ErrScopeDenied) {
		t.Fatalf("expected ErrScopeDenied, got %v", err)
	}
	if _, err := sA.SendQuery(ctx, "", "q-empty-scope", []byte("x")); !errors.Is(err, ErrScopeDenied) {
		t.Fatalf("expected ErrScopeDenied on empty scope, got %v", err)
	}

	doneResp := make(chan error, 1)
	go func() {
		for {
			msg, err := sB.Receive(ctx)
			if err != nil {
				doneResp <- err
				return
			}
			switch msg.Op {
			case OpQuery:
				if err := sB.ReplyAndWaitAck(ctx, msg, []byte("ok")); err != nil {
					doneResp <- err
					return
				}
			case OpFinish:
				doneResp <- sB.RespondFinished(ctx, msg)
				return
			}
		}
	}()

	if _, err := sA.Query(ctx, "allowed/one", "q1", []byte("one")); err != nil {
		t.Fatalf("first query failed: %v", err)
	}
	if _, err := sA.Query(ctx, "allowed/one", "q2", []byte("two")); !errors.Is(err, ErrCallLimitExceeded) {
		t.Fatalf("expected ErrCallLimitExceeded on 2nd query, got %v", err)
	}
	if err := sA.Finish(ctx); err != nil {
		t.Fatalf("Finish after MaxCalls failed: %v", err)
	}
	if err := <-doneResp; err != nil {
		t.Fatalf("responder failed: %v", err)
	}

	// 2. MaxFrames exhaustion (2 frames used in Bind + Ack; MaxFrames: 2 rejects 3rd frame).
	sAF, _, _, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxFrames = 2
	})
	if _, err := sAF.SendHeartbeat(ctx, []byte("too-many-frames")); !errors.Is(err, ErrFrameLimitExceeded) {
		t.Fatalf("expected ErrFrameLimitExceeded, got %v", err)
	}

	// 3. MaxTokens exhaustion.
	sAT, _, _, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxTokens = 400 // enough for Bind+Ack, too small for a big heartbeat payload
	})
	if _, err := sAT.SendHeartbeat(ctx, make([]byte, 512)); !errors.Is(err, ErrTokenLimitExceeded) {
		t.Fatalf("expected ErrTokenLimitExceeded, got %v", err)
	}

	// 4. MaxBytes exhaustion.
	sAB, _, _, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxBytes = 2400 // enough for Bind+Ack, too small for big payload
	})
	if _, err := sAB.SendHeartbeat(ctx, make([]byte, 1024)); !errors.Is(err, ErrByteLimitExceeded) {
		t.Fatalf("expected ErrByteLimitExceeded, got %v", err)
	}

	// 5. Receiver-side MaxCalls exhaustion and LimitsMismatch check.
	sAC, sBC, epAC, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxCalls = 1
	})
	if _, err := sAC.SendQuery(ctx, "resilience/ctrl", "q1", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := sBC.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	lastWire, _ := epAC.Stream().Last()
	spoofCall := ControlMessage{
		Op:      OpQuery,
		Binding: sAC.Binding(),
		Scope:   "resilience/ctrl",
		CallID:  "q2-over",
		Payload: []byte("two"),
	}
	spoofCall.Binding.Seq++
	sendRawControlMsg(t, epAC, spoofCall, lastWire.ID)
	if _, err := sBC.Receive(ctx); !errors.Is(err, ErrCallLimitExceeded) {
		t.Fatalf("expected receiver ErrCallLimitExceeded, got %v", err)
	}

	sAL, sBL, epAL, _ := newBoundVirtualSessions(t, clk, nil)
	lastL, _ := epAL.Stream().Last()
	wideLimits := ControlMessage{Op: OpHeartbeat, Binding: sAL.Binding()}
	wideLimits.Binding.Seq++
	wideLimits.Binding.Limits.MaxCalls += 100
	sendRawControlMsg(t, epAL, wideLimits, lastL.ID)
	if _, err := sBL.Receive(ctx); !errors.Is(err, ErrLimitsMismatch) {
		t.Fatalf("expected ErrLimitsMismatch, got %v", err)
	}
}

func TestMultipartContinuation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	clk := newFakeClock()

	sA, sB, _, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxFrames = 256
		b.Limits.MaxBytes = 4 << 20
		b.Limits.MaxTokens = 1 << 18
	})

	// >9000 tokens in query (3 fragments: fragMore -> fragNext -> fragMore -> fragNext -> fragFinal)
	// and >12000 tokens in reply!
	bigReq := []byte(strings.Repeat("Q", 18_500))
	bigResp := []byte(strings.Repeat("R", 25_000))

	respErr := make(chan error, 1)
	go func() {
		q, err := sB.Receive(ctx)
		if err != nil {
			respErr <- err
			return
		}
		if string(q.Payload) != string(bigReq) {
			respErr <- ErrInvalidMessage
			return
		}
		if err := sB.ReplyAndWaitAck(ctx, q, bigResp); err != nil {
			respErr <- err
			return
		}
		fMsg, err := sB.Receive(ctx)
		if err != nil {
			respErr <- err
			return
		}
		respErr <- sB.RespondFinished(ctx, fMsg)
	}()

	reply, err := sA.Query(ctx, "resilience/ctrl", "multi-1", bigReq)
	if err != nil {
		t.Fatalf("multipart Query failed: %v", err)
	}
	if string(reply.Payload) != string(bigResp) {
		t.Fatalf("multipart reply payload mismatch: got %d bytes, want %d", len(reply.Payload), len(bigResp))
	}
	if err := sA.Finish(ctx); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if err := <-respErr; err != nil {
		t.Fatalf("responder error: %v", err)
	}
	if sA.Stats().FramesUsed <= 8 {
		t.Fatalf("expected multi-fragment frame count > 8, got %d", sA.Stats().FramesUsed)
	}

	// Interrupted multipart (disconnect mid-stream after fragMore) must return ErrUnexpectedEOF, not nil or bare EOF.
	sA2, sB2, epA2, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxFrames = 64
		b.Limits.MaxBytes = 1 << 20
		b.Limits.MaxTokens = 1 << 16
	})
	lastWire, _ := epA2.Stream().Last()
	fullMore := append([]uint16{fragMore}, make([]uint16, stream.MaxTokensV1-1)...)
	if _, _, err := epA2.SendFrame(ctx, "say", fullMore, lastWire.ID); err != nil {
		t.Fatal(err)
	}
	go func() {
		// Read the fragNext continuation request, then drop connection before sending fragFinal.
		_, _, _ = epA2.RecvFrame(ctx)
		epA2.SimulateDisconnect(io.EOF)
		_ = sB2.Transport().(*StreamEndpoint)
		// Trigger EOF on sB2 after fragNext is processed.
		sB2.Transport().(*StreamEndpoint).SimulateDisconnect(io.EOF)
	}()
	if _, err := sB2.Receive(ctx); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("interrupted multipart expected non-EOF error (ErrUnexpectedEOF), got %v", err)
	}
	_ = sA2
}

func TestLostAckVsTransportDisconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	// Case 1: Responder disconnects (clean io.EOF) WITHOUT sending signed OpAck to OpBind.
	epA1, epB1, _ := NewVirtualPair("call-lost-bind-ack")
	defer epA1.Close()
	defer epB1.Close()
	b := testBinding(clk.Now())
	b.Seq = 0
	fence1 := NewGenerationFence()
	sA1, _ := NewSession(epA1, RoleInitiator, Config{Binding: b, Clock: clk.Now, GenerationFence: fence1})
	sB1, _ := NewSession(epB1, RoleResponder, Config{Binding: b.PeerBinding(), Clock: clk.Now})
	resp1Done := make(chan struct{})
	go func() {
		defer close(resp1Done)
		_, _ = sB1.Receive(ctx) // receives OpBind, disconnects without sending OpAck!
		epA1.SimulateDisconnect(io.EOF)
	}()
	err := sA1.Bind(ctx)
	<-resp1Done
	if !errors.Is(err, ErrAckMissing) || !errors.Is(err, ErrTransportDisconnected) {
		t.Fatalf("expected ErrAckMissing + ErrTransportDisconnected on lost bind ack, got %v", err)
	}
	if sA1.IsAcknowledged(1) {
		t.Fatal("OpBind falsely marked acknowledged after disconnect")
	}
	if sA1.Stats().Bound {
		t.Fatal("session falsely marked Bound after Bind failed without OpAck")
	}
	if sA1.Stats().RetiredErr == nil {
		t.Fatal("expected RetiredErr != nil after Bind failed without OpAck")
	}
	if err := fence1.Admit(b); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected GenerationFence to retire pending bind generation, got %v", err)
	}
	if _, qErr := sA1.SendQuery(ctx, "resilience/ctrl", "q-after-lost-bind", []byte("x")); qErr == nil {
		t.Fatal("SendQuery succeeded after Bind failed without OpAck")
	}

	// Case 2: Initiator sends OpAck to OpReply, PacketHook silently drops it in transit,
	// and transport disconnects with io.EOF. Responder's ReplyAndWaitAck MUST reject.
	var dropNextAck atomic.Bool
	sA2, sB2, _, epB2 := newBoundVirtualSessions(t, clk, nil, WithVirtualHook(func(_ context.Context, dir Direction, raw []byte) ([]byte, error) {
		if dir == DirInitiatorToResponder && dropNextAck.Load() {
			return nil, nil // silent drop in network!
		}
		return raw, nil
	}))
	resp2Done := make(chan error, 1)
	go func() {
		q, err := sB2.Receive(ctx)
		if err != nil {
			resp2Done <- err
			return
		}
		resp2Done <- sB2.ReplyAndWaitAck(ctx, q, []byte("payload"))
	}()
	qMsg, err := sA2.SendQuery(ctx, "resilience/ctrl", "q-lost-ack", []byte("req"))
	if err != nil {
		t.Fatal(err)
	}
	replyMsg, err := sA2.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dropNextAck.Store(true)
	if _, err := sA2.Ack(ctx, replyMsg); err != nil {
		t.Fatal(err) // Initiator's local send succeeded, but packet dropped in transit!
	}
	epB2.SimulateDisconnect(io.EOF)
	if respErr := <-resp2Done; !errors.Is(respErr, ErrAckMissing) || !errors.Is(respErr, ErrTransportDisconnected) {
		t.Fatalf("expected ErrAckMissing + ErrTransportDisconnected, got %v", respErr)
	}
	if sB2.IsAcknowledged(replyMsg.Binding.Seq) {
		t.Fatal("reply falsely marked acknowledged when OpAck was dropped")
	}
	_ = qMsg

	// Case 3: Finish without OpFinished (clean io.EOF disconnect) MUST fail closed.
	sA3, sB3, epA3, _ := newBoundVirtualSessions(t, clk, nil)
	go func() {
		_, _ = sB3.Receive(ctx) // receives OpFinish, closes without OpFinished!
		epA3.SimulateDisconnect(io.EOF)
	}()
	err = sA3.Finish(ctx)
	if !errors.Is(err, ErrAckMissing) || !errors.Is(err, ErrTransportDisconnected) {
		t.Fatalf("expected ErrAckMissing + ErrTransportDisconnected on Finish without OpFinished, got %v", err)
	}
	if sA3.Stats().Finished {
		t.Fatal("session falsely marked finished on EOF without signed OpFinished")
	}

	// Case 4: Tampered AckDigest / wrong AckSeq rejected with ErrAckMismatch.
	sA4, sB4, epA4, _ := newBoundVirtualSessions(t, clk, nil)
	go func() {
		hb, err := sB4.Receive(ctx)
		if err != nil {
			return
		}
		_, _ = sB4.Ack(ctx, hb)
	}()
	hb, err := sA4.SendHeartbeat(ctx, []byte("ping"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sA4.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	// Now sB4 sends a message and sA4 sends an OpAck with tampered AckDigest.
	last4, _ := epA4.Stream().Last()
	go func() {
		_, _ = sB4.SendHeartbeat(ctx, []byte("from-b"))
	}()
	bHB, err := sA4.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	last4, _ = epA4.Stream().Last()
	badAck := ControlMessage{
		Op:        OpAck,
		Binding:   sA4.Binding(),
		AckSeq:    bHB.Binding.Seq,
		AckDigest: strings.Repeat("0", 64),
	}
	badAck.Binding.Seq++
	sendRawControlMsg(t, epA4, badAck, last4.ID)
	if err := sB4.WaitAck(ctx, bHB); !errors.Is(err, ErrAckMismatch) {
		t.Fatalf("expected ErrAckMismatch for wrong AckDigest, got %v", err)
	}
	_ = hb
}

func TestConcurrencyRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	clk := newFakeClock()

	sA, sB, _, _ := newBoundVirtualSessions(t, clk, func(b *ControlBinding) {
		b.Limits.MaxCalls = 100
		b.Limits.MaxFrames = 1000
		b.Limits.MaxBytes = 10 << 20
		b.Limits.MaxTokens = 1 << 20
	})

	respDone := make(chan error, 1)
	go func() {
		for {
			msg, err := sB.Receive(ctx)
			if err != nil {
				respDone <- err
				return
			}
			switch msg.Op {
			case OpQuery:
				if err := sB.ReplyAndWaitAck(ctx, msg, []byte("ack:"+msg.CallID)); err != nil {
					respDone <- err
					return
				}
			case OpHeartbeat:
				if _, err := sB.Ack(ctx, msg); err != nil {
					respDone <- err
					return
				}
			case OpFinish:
				respDone <- sB.RespondFinished(ctx, msg)
				return
			}
		}
	}()

	var wg sync.WaitGroup
	// Concurrent readers inspecting Stats(), Binding(), IsAcknowledged().
	stopInspect := make(chan struct{})
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopInspect:
					return
				default:
					_ = sA.Stats()
					_ = sA.Binding()
					_ = sA.IsAcknowledged(1)
					_ = sB.Stats()
					_ = sB.Binding()
				}
			}
		}()
	}

	// Concurrent callers racing Query and Heartbeat on the same Session.
	var workers sync.WaitGroup
	for g := range 4 {
		workers.Add(1)
		go func(id int) {
			defer workers.Done()
			for i := range 5 {
				callID := "c-" + string(rune('a'+id)) + "-" + string(rune('0'+i))
				if _, err := sA.Query(ctx, "resilience/ctrl", callID, []byte("work")); err != nil {
					t.Errorf("concurrent Query(%s): %v", callID, err)
					return
				}
				if _, err := sA.Heartbeat(ctx, []byte("beat")); err != nil {
					t.Errorf("concurrent Heartbeat: %v", err)
					return
				}
			}
		}(g)
	}
	workers.Wait()
	close(stopInspect)
	wg.Wait()

	if err := sA.Finish(ctx); err != nil {
		t.Fatalf("Finish after concurrent load failed: %v", err)
	}
	if err := <-respDone; err != nil {
		t.Fatalf("responder failed: %v", err)
	}
	if sA.Stats().CallsUsed != 20 || !sA.Stats().Finished {
		t.Fatalf("unexpected final stats: %+v", sA.Stats())
	}
}

func TestSessionConcurrentCloseRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	clk := newFakeClock()

	for i := range 32 {
		fence := NewGenerationFence()
		epA, epB, err := NewVirtualPair("call-sess-close-race")
		if err != nil {
			t.Fatal(err)
		}
		b := testBinding(clk.Now())
		b.Seq = 0
		sA, err := NewSession(epA, RoleInitiator, Config{Binding: b, Clock: clk.Now, GenerationFence: fence})
		if err != nil {
			t.Fatal(err)
		}
		sB, err := NewSession(epB, RoleResponder, Config{Binding: b.PeerBinding(), Clock: clk.Now, GenerationFence: fence})
		if err != nil {
			t.Fatal(err)
		}
		bindCh := make(chan error, 1)
		go func() { bindCh <- sB.AcceptBind(ctx) }()
		if err := sA.Bind(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-bindCh; err != nil {
			t.Fatal(err)
		}

		start := make(chan struct{})
		done := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			<-start
			_ = sA.Close()
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = sB.Close()
		}()
		go func() {
			defer wg.Done()
			<-start
			_, _ = sB.Receive(ctx)
		}()
		close(start)
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d deadlocked during concurrent Session Close", i)
		}
		if sA.Stats().RetiredErr == nil || sB.Stats().RetiredErr == nil {
			t.Fatalf("round %d expected retired errors on both sessions", i)
		}
		if err := fence.Admit(sA.Binding()); !errors.Is(err, ErrGenerationFenced) {
			t.Fatalf("round %d expected ErrGenerationFenced after close, got %v", i, err)
		}
	}
}

func TestBindFailClosedWithoutSignedAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	clk := newFakeClock()

	// 1. Bind timeout (context.DeadlineExceeded) over an open transport fails closed:
	// Bound stays false, RetiredErr is set, GenerationFence is retired, and SendQuery cannot run.
	epA1, epB1, err := NewVirtualPair("call-bind-timeout")
	if err != nil {
		t.Fatal(err)
	}
	defer epA1.Close()
	defer epB1.Close()
	b1 := testBinding(clk.Now())
	b1.Seq = 0
	fence1 := NewGenerationFence()
	sA1, err := NewSession(epA1, RoleInitiator, Config{Binding: b1, Clock: clk.Now, GenerationFence: fence1})
	if err != nil {
		t.Fatal(err)
	}
	sB1, err := NewSession(epB1, RoleResponder, Config{Binding: b1.PeerBinding(), Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	recvBindCh := make(chan error, 1)
	go func() {
		_, err := sB1.Receive(ctx) // receives OpBind and withholds OpAck while leaving transport open
		recvBindCh <- err
	}()
	shortCtx, shortCancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer shortCancel()
	err = sA1.Bind(shortCtx)
	if !errors.Is(err, ErrAckMissing) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected ErrAckMissing + DeadlineExceeded, got %v", err)
	}
	if err := <-recvBindCh; err != nil {
		t.Fatalf("responder failed receiving OpBind: %v", err)
	}
	if sA1.Stats().Bound {
		t.Fatal("session marked Bound after Bind timeout without OpAck")
	}
	if sA1.Stats().RetiredErr == nil {
		t.Fatal("expected RetiredErr != nil after Bind timeout")
	}
	if err := fence1.Admit(b1); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected GenerationFence to retire pending bind on timeout, got %v", err)
	}
	if _, qErr := sA1.SendQuery(ctx, "resilience/ctrl", "q-after-timeout", []byte("blocked")); qErr == nil {
		t.Fatal("SendQuery succeeded after Bind timed out without OpAck")
	}
	if msg, rErr := sB1.Receive(ctx); rErr == nil || msg.Op == OpQuery {
		t.Fatalf("peer unexpectedly received message after initiator Bind timeout: msg=%+v err=%v", msg, rErr)
	}

	// 2. Bind cancellation (context.Canceled) while awaiting OpAck fails closed.
	epA2, epB2, err := NewVirtualPair("call-bind-cancel")
	if err != nil {
		t.Fatal(err)
	}
	defer epA2.Close()
	defer epB2.Close()
	b2 := testBinding(clk.Now())
	b2.Seq = 0
	fence2 := NewGenerationFence()
	sA2, _ := NewSession(epA2, RoleInitiator, Config{Binding: b2, Clock: clk.Now, GenerationFence: fence2})
	sB2, _ := NewSession(epB2, RoleResponder, Config{Binding: b2.PeerBinding(), Clock: clk.Now})
	cancelCtx, cancelBind := context.WithCancel(ctx)
	recv2Done := make(chan error, 1)
	go func() {
		_, err := sB2.Receive(ctx)
		cancelBind()
		recv2Done <- err
	}()
	err = sA2.Bind(cancelCtx)
	if rErr := <-recv2Done; rErr != nil {
		t.Fatalf("responder failed receiving OpBind: %v", rErr)
	}
	if !errors.Is(err, ErrAckMissing) || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected ErrAckMissing + Canceled, got %v", err)
	}
	if sA2.Stats().Bound || sA2.Stats().RetiredErr == nil {
		t.Fatalf("expected unbound retired session after cancel, got stats=%+v", sA2.Stats())
	}
	if err := fence2.Admit(b2); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected GenerationFence to retire on Bind cancel, got %v", err)
	}

	// 3. Low-level Send(OpBind) does NOT set Bound=true or permit SendQuery before signed OpAck commits.
	epA3, epB3, err := NewVirtualPair("call-send-bind-ack")
	if err != nil {
		t.Fatal(err)
	}
	defer epA3.Close()
	defer epB3.Close()
	b3 := testBinding(clk.Now())
	b3.Seq = 0
	sA3, _ := NewSession(epA3, RoleInitiator, Config{Binding: b3, Clock: clk.Now})
	sB3, _ := NewSession(epB3, RoleResponder, Config{Binding: b3.PeerBinding(), Clock: clk.Now})
	bindMsg, err := sA3.Send(ctx, ControlMessage{Op: OpBind})
	if err != nil {
		t.Fatalf("Send(OpBind) failed: %v", err)
	}
	if sA3.Stats().Bound {
		t.Fatal("Send(OpBind) prematurely marked session Bound without OpAck")
	}
	if _, err := sA3.SendQuery(ctx, "resilience/ctrl", "q-pre-ack", []byte("deny")); !errors.Is(err, ErrNotBound) {
		t.Fatalf("expected ErrNotBound before OpAck, got %v", err)
	}
	if _, err := sA3.Send(ctx, ControlMessage{Op: OpBind}); !errors.Is(err, ErrAlreadyBound) {
		t.Fatalf("expected ErrAlreadyBound on duplicate OpBind, got %v", err)
	}
	if _, err := sA3.Send(ctx, ControlMessage{Op: OpAck, AckSeq: bindMsg.Binding.Seq, AckDigest: strings.Repeat("a", 64)}); !errors.Is(err, ErrNotBound) {
		t.Fatalf("expected ErrNotBound on initiator self-OpAck, got %v", err)
	}

	recvBind, err := sB3.Receive(ctx)
	if err != nil {
		t.Fatalf("responder Receive(OpBind) failed: %v", err)
	}
	if recvBind.Op != OpBind || sB3.Stats().Bound {
		t.Fatalf("expected unbound responder after receiving OpBind, got op=%s bound=%v", recvBind.Op, sB3.Stats().Bound)
	}
	if _, err := sB3.SendQuery(ctx, "resilience/ctrl", "q-resp-pre-ack", []byte("deny")); !errors.Is(err, ErrNotBound) {
		t.Fatalf("expected ErrNotBound on responder before sending OpAck, got %v", err)
	}
	if _, err := sB3.Ack(ctx, recvBind); err != nil {
		t.Fatalf("responder Ack(OpBind) failed: %v", err)
	}
	if !sB3.Stats().Bound {
		t.Fatal("responder should be Bound after committing signed OpAck for OpBind")
	}
	if err := sA3.WaitAck(ctx, bindMsg); err != nil {
		t.Fatalf("initiator WaitAck(OpBind) failed: %v", err)
	}
	if !sA3.Stats().Bound || !sA3.IsAcknowledged(bindMsg.Binding.Seq) {
		t.Fatalf("initiator should be Bound and acked after signed OpAck, stats=%+v", sA3.Stats())
	}
	if _, err := sA3.SendQuery(ctx, "resilience/ctrl", "q-post-ack", []byte("ok")); err != nil {
		t.Fatalf("SendQuery after signed OpAck failed: %v", err)
	}

	// 4. Responder AcceptBind failure while sending OpAck (MaxFrames=1) retires session & GenerationFence.
	epA4, epB4, err := NewVirtualPair("call-accept-bind-fail")
	if err != nil {
		t.Fatal(err)
	}
	defer epA4.Close()
	defer epB4.Close()
	b4 := testBinding(clk.Now())
	b4.Seq = 0
	b4.Limits.MaxFrames = 1
	fence4 := NewGenerationFence()
	sA4, _ := NewSession(epA4, RoleInitiator, Config{Binding: b4, Clock: clk.Now})
	sB4, _ := NewSession(epB4, RoleResponder, Config{Binding: b4.PeerBinding(), Clock: clk.Now, GenerationFence: fence4})
	init4Done := make(chan error, 1)
	go func() { init4Done <- sA4.Bind(ctx) }()
	err = sB4.AcceptBind(ctx)
	if !errors.Is(err, ErrFrameLimitExceeded) {
		t.Fatalf("expected ErrFrameLimitExceeded in AcceptBind, got %v", err)
	}
	if sB4.Stats().Bound || sB4.Stats().RetiredErr == nil {
		t.Fatalf("expected unbound retired responder, stats=%+v", sB4.Stats())
	}
	if err := fence4.Admit(b4.PeerBinding()); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected GenerationFence retired on AcceptBind failure, got %v", err)
	}
	if initErr := <-init4Done; !errors.Is(initErr, ErrAckMissing) {
		t.Fatalf("expected initiator ErrAckMissing when responder AcceptBind failed, got %v", initErr)
	}

	// 5. Responder sending wrong opcode (OpHeartbeat) instead of OpAck to OpBind fails closed.
	epA5, epB5, err := NewVirtualPair("call-bind-wrong-reply")
	if err != nil {
		t.Fatal(err)
	}
	defer epA5.Close()
	defer epB5.Close()
	b5 := testBinding(clk.Now())
	b5.Seq = 0
	sA5, _ := NewSession(epA5, RoleInitiator, Config{Binding: b5, Clock: clk.Now})
	sB5, _ := NewSession(epB5, RoleResponder, Config{Binding: b5.PeerBinding(), Clock: clk.Now})
	done5 := make(chan struct{})
	go func() {
		defer close(done5)
		_, _ = sB5.Receive(ctx)
		lastW, _ := epB5.Stream().Last()
		spoof := ControlMessage{Op: OpHeartbeat, Binding: sB5.Binding()}
		spoof.Binding.Seq++
		sendRawControlMsg(t, epB5, spoof, lastW.ID)
	}()
	err = sA5.Bind(ctx)
	<-done5
	if !errors.Is(err, ErrAckMissing) || !errors.Is(err, ErrNotBound) {
		t.Fatalf("expected ErrAckMissing wrapping ErrNotBound when peer sends OpHeartbeat before OpAck, got %v", err)
	}
	if sA5.Stats().Bound || sA5.Stats().RetiredErr == nil {
		t.Fatalf("expected unbound retired initiator, stats=%+v", sA5.Stats())
	}

	// 6. Responder sending OpAck with mismatched AckDigest to OpBind fails closed.
	epA6, epB6, err := NewVirtualPair("call-bind-bad-ack-digest")
	if err != nil {
		t.Fatal(err)
	}
	defer epA6.Close()
	defer epB6.Close()
	b6 := testBinding(clk.Now())
	b6.Seq = 0
	fence6 := NewGenerationFence()
	sA6, _ := NewSession(epA6, RoleInitiator, Config{Binding: b6, Clock: clk.Now, GenerationFence: fence6})
	sB6, _ := NewSession(epB6, RoleResponder, Config{Binding: b6.PeerBinding(), Clock: clk.Now})
	done6 := make(chan struct{})
	go func() {
		defer close(done6)
		recv, rErr := sB6.Receive(ctx)
		if rErr != nil {
			return
		}
		lastW, _ := epB6.Stream().Last()
		badAck := ControlMessage{
			Op:        OpAck,
			Binding:   sB6.Binding(),
			AckSeq:    recv.Binding.Seq,
			AckDigest: strings.Repeat("f", 64),
		}
		badAck.Binding.Seq++
		sendRawControlMsg(t, epB6, badAck, lastW.ID)
	}()
	err = sA6.Bind(ctx)
	<-done6
	if !errors.Is(err, ErrAckMissing) || !errors.Is(err, ErrAckMismatch) {
		t.Fatalf("expected ErrAckMissing wrapping ErrAckMismatch for tampered bind OpAck, got %v", err)
	}
	if sA6.Stats().Bound || sA6.Stats().RetiredErr == nil {
		t.Fatalf("expected unbound retired initiator on tampered bind OpAck, stats=%+v", sA6.Stats())
	}
	if err := fence6.Admit(b6); !errors.Is(err, ErrGenerationFenced) {
		t.Fatalf("expected GenerationFence retired on tampered bind OpAck, got %v", err)
	}
}

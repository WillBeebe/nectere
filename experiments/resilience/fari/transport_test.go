package fari

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

type comlinkPipePair struct {
	initR io.ReadCloser
	initW io.WriteCloser
	respR io.ReadCloser
	respW io.WriteCloser
}

func (p comlinkPipePair) close() {
	_ = p.initR.Close()
	_ = p.initW.Close()
	_ = p.respR.Close()
	_ = p.respW.Close()
}

func newNetPipePair(t *testing.T) comlinkPipePair {
	t.Helper()
	a, b := net.Pipe()
	return comlinkPipePair{initR: a, initW: a, respR: b, respW: b}
}

func newOSPipePair(t *testing.T) comlinkPipePair {
	t.Helper()
	d2aR, d2aW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	a2dR, a2dW, err := os.Pipe()
	if err != nil {
		_ = d2aR.Close()
		_ = d2aW.Close()
		t.Fatal(err)
	}
	return comlinkPipePair{initR: a2dR, initW: d2aW, respR: d2aR, respW: a2dW}
}

func runComlinkDialAnswerSession(t *testing.T, makePipes func(*testing.T) comlinkPipePair) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	issuer, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	issuerPub, _ := issuer.Public()
	initKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	initPub, _ := initKey.Public()
	respKey, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	respPub, _ := respKey.Public()

	expiry := time.Now().UTC().Add(5 * time.Minute)
	initBinding := testBinding(expiry.Add(-5 * time.Minute))
	initBinding.Expiry = expiry
	initBinding.Seq = 0
	respBinding := initBinding.PeerBinding()

	grant, err := MintGrant(issuer, initBinding, initPub)
	if err != nil {
		t.Fatal(err)
	}

	pipes := makePipes(t)
	defer pipes.close()

	type answerRes struct {
		sess *Session
		err  error
	}
	ansCh := make(chan answerRes, 1)
	go func() {
		sess, err := Answer(ctx, pipes.respR, pipes.respW, Config{
			Binding:            respBinding,
			Identity:           &respKey,
			ExpectedPeerAuthor: &initPub,
			IssuerKey:          &issuerPub,
		})
		ansCh <- answerRes{sess: sess, err: err}
	}()

	initSess, err := Dial(ctx, pipes.initR, pipes.initW, Config{
		Binding:            initBinding,
		Identity:           &initKey,
		ExpectedPeerAuthor: &respPub,
		Grant:              &grant,
	})
	if err != nil {
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("Unix sockets unavailable: %v", err)
		}
		t.Fatalf("Dial failed: %v", err)
	}
	// Bootstrap pipes can close immediately after Dial/Answer return.
	pipes.close()

	comEp := initSess.Transport().(*ComlinkEndpoint)
	sockDir := comEp.dir
	if sockDir == "" {
		t.Fatal("expected non-empty dialer socket dir")
	}

	t.Cleanup(func() {
		if err := initSess.Close(); err != nil {
			t.Errorf("init Close: %v", err)
		}
		if _, err := os.Stat(sockDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("socket dir %q survived Close: %v", sockDir, err)
		}
	})

	ansRes := <-ansCh
	if ansRes.err != nil {
		t.Fatalf("Answer failed: %v", ansRes.err)
	}
	respSess := ansRes.sess
	t.Cleanup(func() { _ = respSess.Close() })

	// Drive responder loop concurrently while initiator runs Query, Heartbeat, Finish.
	respErr := make(chan error, 1)
	go func() {
		for {
			msg, err := respSess.Receive(ctx)
			if err != nil {
				respErr <- err
				return
			}
			switch msg.Op {
			case OpQuery:
				if err := respSess.ReplyAndWaitAck(ctx, msg, []byte("ok:"+string(msg.Payload))); err != nil {
					respErr <- err
					return
				}
			case OpHeartbeat:
				if _, err := respSess.Ack(ctx, msg); err != nil {
					respErr <- err
					return
				}
			case OpFinish:
				respErr <- respSess.RespondFinished(ctx, msg)
				return
			default:
				respErr <- ErrInvalidOpcode
				return
			}
		}
	}()

	reply, err := initSess.Query(ctx, "resilience/ctrl", "c1", []byte("ping"))
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if string(reply.Payload) != "ok:ping" {
		t.Fatalf("unexpected reply payload %q", reply.Payload)
	}
	// Exercise multipart (>4095 tokens) over real Comlink handset binary channel.
	bigPayload := bytes.Repeat([]byte("M"), 10_000)
	bigReply, err := initSess.Query(ctx, "resilience/ctrl", "c2-multi", bigPayload)
	if err != nil {
		t.Fatalf("Comlink multipart Query failed: %v", err)
	}
	if string(bigReply.Payload) != "ok:"+string(bigPayload) {
		t.Fatalf("unexpected multipart reply length %d", len(bigReply.Payload))
	}
	if _, err := initSess.Heartbeat(ctx, []byte("beat-1")); err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	if err := initSess.Finish(ctx); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	if err := <-respErr; err != nil {
		t.Fatalf("responder error: %v", err)
	}
	if !initSess.Stats().Finished || !respSess.Stats().Finished {
		t.Fatal("expected both sessions finished")
	}
}

func TestComlinkDialAnswerSession(t *testing.T) {
	t.Run("net_pipe", func(t *testing.T) {
		runComlinkDialAnswerSession(t, newNetPipePair)
	})
	t.Run("os_pipe", func(t *testing.T) {
		runComlinkDialAnswerSession(t, newOSPipePair)
	})
}

func TestComlinkOsPipeImmediateSend(t *testing.T) {
	for _, dialerFirst := range []bool{true, false} {
		name := "responder_first"
		if dialerFirst {
			name = "dialer_first"
		}
		t.Run(name, func(t *testing.T) {
			for i := range 3 {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				pipes := newOSPipePair(t)

				type epRes struct {
					ep  *ComlinkEndpoint
					err error
				}
				ansCh := make(chan epRes, 1)
				go func() {
					ep, err := AnswerEndpoint(ctx, pipes.respR, pipes.respW)
					if err == nil && !dialerFirst {
						_ = pipes.respR.Close()
						_ = pipes.respW.Close()
						_, _, sendErr := ep.SendFrame(ctx, "say", []uint16{fragFinal, uint16(200 + i)}, "")
						if sendErr != nil {
							err = sendErr
						}
					}
					ansCh <- epRes{ep: ep, err: err}
				}()

				initEp, err := DialEndpoint(ctx, pipes.initR, pipes.initW)
				if err != nil {
					pipes.close()
					cancel()
					if errors.Is(err, syscall.EPERM) {
						t.Skipf("Unix sockets unavailable: %v", err)
					}
					t.Fatalf("iter %d DialEndpoint failed: %v", i, err)
				}
				wantTokens := []uint16{fragFinal, uint16(100 + i)}
				if dialerFirst {
					// Immediately close dialer's pipe ends and send before AnswerEndpoint goroutine signals completion.
					_ = pipes.initR.Close()
					_ = pipes.initW.Close()
					if _, _, err := initEp.SendFrame(ctx, "say", wantTokens, ""); err != nil {
						_ = initEp.Close()
						pipes.close()
						cancel()
						t.Fatalf("iter %d immediate SendFrame failed: %v", i, err)
					}
				} else {
					wantTokens = []uint16{fragFinal, uint16(200 + i)}
				}
				ans := <-ansCh
				if ans.err != nil {
					_ = initEp.Close()
					if ans.ep != nil {
						_ = ans.ep.Close()
					}
					pipes.close()
					cancel()
					t.Fatalf("iter %d AnswerEndpoint failed: %v", i, ans.err)
				}
				var got stream.Frame
				if dialerFirst {
					got, _, err = ans.ep.RecvFrame(ctx)
				} else {
					got, _, err = initEp.RecvFrame(ctx)
				}
				if err != nil || !slices.Equal(got.Tokens, wantTokens) {
					_ = initEp.Close()
					_ = ans.ep.Close()
					pipes.close()
					cancel()
					t.Fatalf("iter %d RecvFrame got=%v want=%v err=%v", i, got.Tokens, wantTokens, err)
				}
				_ = initEp.Close()
				_ = ans.ep.Close()
				pipes.close()
				cancel()
			}
		})
	}
}

func TestComlinkBootstrapValidation(t *testing.T) {
	ep := &ComlinkEndpoint{}
	key, offer, err := ep.initIdentity(false, endpointConfig{})
	if err != nil {
		t.Fatal(err)
	}
	offer.Dir = "/tmp/farictrl-12345"

	var buf bytes.Buffer
	if err := writeBootstrapOffer(&buf, offer); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(buf.Bytes(), []byte("private")) || bytes.Contains(buf.Bytes(), key.Signing) {
		t.Fatal("bootstrap offer leaked private key material")
	}
	if _, err := readBootstrapOffer(&buf, false, nil); err != nil {
		t.Fatalf("valid offer rejected: %v", err)
	}

	// Wrong protocol (including nectere/memoria/recall/v1) rejected.
	badProto := offer
	badProto.Protocol = "nectere/memoria/recall/v1"
	if err := writeBootstrapOffer(&buf, badProto); err != nil {
		t.Fatal(err)
	}
	if _, err := readBootstrapOffer(&buf, false, nil); !errors.Is(err, ErrWrongProtocol) {
		t.Fatalf("expected ErrWrongProtocol, got %v", err)
	}

	// Path traversal rejected.
	badPath := offer
	badPath.Dir = "/tmp/farictrl-12345/../escape"
	if err := writeBootstrapOffer(&buf, badPath); err != nil {
		t.Fatal(err)
	}
	if _, err := readBootstrapOffer(&buf, false, nil); !errors.Is(err, ErrBootstrap) {
		t.Fatalf("expected ErrBootstrap for traversal dir, got %v", err)
	}

	// Bad credential signature rejected.
	badCred := offer
	badCred.Phone.Signature = slices.Clone(offer.Phone.Signature)
	badCred.Phone.Signature[0] ^= 1
	if err := writeBootstrapOffer(&buf, badCred); err != nil {
		t.Fatal(err)
	}
	if _, err := readBootstrapOffer(&buf, false, nil); !errors.Is(err, ErrBootstrap) {
		t.Fatalf("expected ErrBootstrap for tampered credential, got %v", err)
	}

	// Author key mismatch rejected.
	otherKey, _ := nex.NewIdentity()
	otherPub, _ := otherKey.Public()
	if err := writeBootstrapOffer(&buf, offer); err != nil {
		t.Fatal(err)
	}
	if _, err := readBootstrapOffer(&buf, false, &otherPub); !errors.Is(err, ErrAuthorMismatch) {
		t.Fatalf("expected ErrAuthorMismatch, got %v", err)
	}

	// Interrupted bootstrap times out cleanly.
	r, w := io.Pipe()
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	if c, err := AnswerEndpoint(ctx, r, io.Discard); c != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got conn=%v err=%v", c != nil, err)
	}
}

func TestCrossProtocolIsolationMemoriaRecallV1(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	keyA, _ := nex.NewIdentity()
	keyB, _ := nex.NewIdentity()
	pubA, _ := keyA.Public()
	pubB, _ := keyB.Public()

	// 1. Wire-level isolation: stream.NewV1 with identical callID & keys but
	// bundle = nex.Hash("nectere/memoria/recall/v1") vs nex.Hash(Protocol).
	const callID = "shared-call-id-1"
	ctrlA, ctrlB, err := NewVirtualPair(callID, WithVirtualIdentities(keyA, keyB))
	if err != nil {
		t.Fatal(err)
	}
	defer ctrlA.Close()
	defer ctrlB.Close()

	memoriaStream, err := stream.NewV1(callID, nex.Hash("nectere/memoria/recall/v1"), pubA, pubB)
	if err != nil {
		t.Fatal(err)
	}
	memoriaRaw, _, err := memoriaStream.SignAs(pubA.ID(), keyA, "say", []uint16{1, 2, 3}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := ctrlB.InjectRaw(ctx, memoriaRaw); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ctrlB.RecvFrame(ctx); err == nil || ctrlB.Stream().Count() != 0 {
		t.Fatalf("ctrl/v1 endpoint accepted memoria/recall/v1 frame! err=%v count=%d", err, ctrlB.Stream().Count())
	}

	// Reverse direction: ctrl/v1 frame cannot verify on memoria/recall/v1 stream.
	ctrlRaw, _, err := ctrlA.Stream().SignAs(pubA.ID(), keyA, "say", []uint16{1, 2, 3}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := memoriaStream.Open(pubA.ID(), ctrlRaw); err == nil {
		t.Fatal("memoria/recall/v1 stream accepted ctrl/v1 frame")
	}

	// 2. Application-level protocol isolation inside valid ctrl/v1 stream.
	ctrlA2, ctrlB2, err := NewVirtualPair("call-app-proto", WithVirtualIdentities(keyA, keyB))
	if err != nil {
		t.Fatal(err)
	}
	defer ctrlA2.Close()
	defer ctrlB2.Close()

	clk := newFakeClock()
	binding := testBinding(clk.Now())
	binding.Seq = 0
	respSess, err := NewSession(ctrlB2, RoleResponder, Config{
		Binding: binding.PeerBinding(),
		Clock:   clk.Now,
	})
	if err != nil {
		t.Fatal(err)
	}

	badMsg := ControlMessage{
		Op:      OpBind,
		Binding: binding,
	}
	badMsg.Binding.Seq = 1
	badMsg.Binding.Protocol = "nectere/memoria/recall/v1"
	words, err := EncodeMessage(badMsg)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := ctrlA2.SendFrame(ctx, "say", append([]uint16{fragFinal}, words...), ""); err != nil {
		t.Fatal(err)
	}
	if err := respSess.AcceptBind(ctx); !errors.Is(err, ErrWrongProtocol) {
		t.Fatalf("expected ErrWrongProtocol, got %v", err)
	}

	// 3. NewSession rejects external memoria/recall/v1 and v0 StreamEndpoints upfront via Ledger/Protocol check.
	memEpA, memEpB, err := NewVirtualPair("call-mem-pair", WithVirtualProtocol("nectere/memoria/recall/v1"), WithVirtualIdentities(keyA, keyB))
	if err != nil {
		t.Fatal(err)
	}
	defer memEpA.Close()
	defer memEpB.Close()
	if _, err := NewSession(memEpA, RoleInitiator, Config{Binding: binding, Clock: clk.Now}); !errors.Is(err, ErrWrongProtocol) {
		t.Fatalf("expected ErrWrongProtocol for memoria/recall/v1 virtual endpoint, got %v", err)
	}
	extMemEp, err := NewStreamEndpoint(memoriaStream, keyA, pubB, func(context.Context, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer extMemEp.Close()
	if _, err := NewSession(extMemEp, RoleInitiator, Config{Binding: binding, Clock: clk.Now}); !errors.Is(err, ErrWrongProtocol) {
		t.Fatalf("expected ErrWrongProtocol for external memoria/recall/v1 stream, got %v", err)
	}
	v0Stream, err := stream.New(callID, ProtocolDigest(), pubA, pubB)
	if err != nil {
		t.Fatal(err)
	}
	v0Ep, err := NewStreamEndpoint(v0Stream, keyA, pubB, func(context.Context, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer v0Ep.Close()
	if _, err := NewSession(v0Ep, RoleInitiator, Config{Binding: binding, Clock: clk.Now}); !errors.Is(err, ErrWrongProtocol) {
		t.Fatalf("expected ErrWrongProtocol for v0 stream, got %v", err)
	}
}

func TestVirtualConcurrentCloseRace(t *testing.T) {
	// Exercise simultaneous epA.Close() and epB.Close() across many rounds
	// to verify no ABBA sync.Once deadlock occurs.
	for i := range 100 {
		epA, epB, err := NewVirtualPair("call-close-race")
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		done := make(chan struct{})
		var wg sync.WaitGroup
		for _, fn := range []func(){
			func() { _ = epA.Close() },
			func() { _ = epB.Close() },
			func() { _ = epA.Close() },
			func() { epB.SimulateDisconnect(io.EOF) },
		} {
			wg.Add(1)
			go func(f func()) {
				defer wg.Done()
				<-start
				f()
			}(fn)
		}
		close(start)
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d deadlocked during concurrent virtual Close", i)
		}
	}
}

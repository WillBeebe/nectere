package bridge

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

type stubInvoker func(ctx context.Context, inv modeldir.Invocation) (modeldir.AttestedReply, error)

func (f stubInvoker) Invoke(ctx context.Context, inv modeldir.Invocation) (modeldir.AttestedReply, error) {
	return f(ctx, inv)
}

func setupVirtualBridge(t *testing.T, now time.Time, clock func() time.Time, b fari.ControlBinding, search SearchFunc, model modeldir.ModelInvoker, pin ModelPin, grants []MemoriaGrant) (*Host, *MemoriaRun, *fari.Session, chan error) {
	t.Helper()
	epA, epB, err := fari.NewVirtualPair("call-" + b.SessionID)
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	t.Cleanup(func() {
		_ = epA.Close()
		_ = epB.Close()
	})
	sessHost, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{Binding: b, Clock: clock})
	if err != nil {
		t.Fatalf("NewSession host: %v", err)
	}
	sessPeer, err := fari.NewSession(epB, fari.RoleResponder, fari.Config{Binding: mirrorBinding(b), Clock: clock})
	if err != nil {
		t.Fatalf("NewSession peer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	bindCh := make(chan error, 1)
	go func() { bindCh <- sessPeer.AcceptBind(ctx) }()
	if err := sessHost.Bind(ctx); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := <-bindCh; err != nil {
		t.Fatalf("AcceptBind: %v", err)
	}

	peer, err := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   search,
		Model:    model,
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	peerDone := make(chan error, 1)
	go func() { peerDone <- peer.Serve(ctx, sessPeer) }()

	host, err := NewHost("sec-host", clock, nil)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	run, err := host.OpenMemoriaLive(sessHost, grants, RunConfig{
		Scope:      testScope,
		Binding:    b,
		ModelPin:   pin,
		GrantRooms: peer.Rooms(),
	})
	if err != nil {
		t.Fatalf("OpenMemoriaLive: %v", err)
	}
	t.Cleanup(func() { _ = run.Close() })
	return host, run, sessPeer, peerDone
}

func TestSecurityNilReceiversFailClosed(t *testing.T) {
	var nilHost *Host
	if _, err := nilHost.OpenMemoria(nil, nil, RunConfig{}); !errors.Is(err, ErrDenied) {
		t.Fatalf("nil Host.OpenMemoria: want ErrDenied, got %v", err)
	}
	if got := nilHost.AuditEvents(); got != nil {
		t.Fatalf("nil Host.AuditEvents: want nil, got %v", got)
	}

	var nilRun *MemoriaRun
	if _, err := nilRun.Reader("agent-a"); !errors.Is(err, ErrDenied) {
		t.Fatalf("nil MemoriaRun.Reader: want ErrDenied, got %v", err)
	}
	if err := nilRun.Finish(context.Background()); !errors.Is(err, ErrDenied) {
		t.Fatalf("nil MemoriaRun.Finish: want ErrDenied, got %v", err)
	}
	if err := nilRun.Close(); !errors.Is(err, ErrDenied) {
		t.Fatalf("nil MemoriaRun.Close: want ErrDenied, got %v", err)
	}
	if nilRun.FinishedAcked() {
		t.Fatalf("nil MemoriaRun.FinishedAcked: want false")
	}

	var nilReader *MemoriaReader
	if nilReader.Agent() != "" || nilReader.Rooms() != nil {
		t.Fatalf("nil MemoriaReader accessors should be empty/nil")
	}
	if _, err := nilReader.Recall(context.Background(), memread.Query{Question: "hi", Rooms: []string{"alpha"}, Limit: 1}); !errors.Is(err, ErrDenied) {
		t.Fatalf("nil MemoriaReader.Recall: want ErrDenied, got %v", err)
	}
}

func TestSecurityScopeAndInjectedNoteIDRejection(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	b := testBinding(now, "sess-scope", 1)
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}

	// Search function that tries to inject an unauthorized note ID from room "beta".
	injectingSearch := func(_ context.Context, req memread.Request) ([]memread.Hit, error) {
		return []memread.Hit{{ID: "note-b1", Text: "injected-beta-note"}}, nil
	}

	_, run, _, _ := setupVirtualBridge(t, now, clock, b, injectingSearch, nil, ModelPin{}, grants)
	r, err := run.Reader("agent-alpha")
	if err != nil {
		t.Fatalf("Reader: %v", err)
	}
	ctx := context.Background()

	cases := []struct {
		name string
		q    memread.Query
		want error
	}{
		{"empty rooms", memread.Query{Question: "q", Rooms: nil, Limit: 1}, ErrDenied},
		{"flat true", memread.Query{Question: "q", Flat: true, Limit: 1}, ErrDenied},
		{"unknown room", memread.Query{Question: "q", Rooms: []string{"gamma"}, Limit: 1}, ErrScopeMismatch},
		{"duplicate room", memread.Query{Question: "q", Rooms: []string{"alpha", "alpha"}, Limit: 1}, ErrDenied},
		{"out of scope room", memread.Query{Question: "q", Rooms: []string{"beta"}, Limit: 1}, ErrScopeMismatch},
		{"injected note ID", memread.Query{Question: "q", Rooms: []string{"alpha"}, Limit: 1}, ErrDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := r.Recall(ctx, tc.q)
			if !errors.Is(err, tc.want) {
				t.Fatalf("%s: want %v, got %v", tc.name, tc.want, err)
			}
		})
	}
}

func TestSecurityUnauthorizedForwarding(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }

	issuer, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity issuer: %v", err)
	}
	issuerPub, _ := issuer.Public()
	legitID, _ := nex.NewIdentity()
	legitPub, _ := legitID.Public()
	attackerID, _ := nex.NewIdentity()
	peerID, _ := nex.NewIdentity()

	b := testBinding(now, "sess-fwd", 1)
	grant, err := fari.MintGrant(issuer, b, legitPub)
	if err != nil {
		t.Fatalf("MintGrant: %v", err)
	}

	// Attacker tries to present legitID's grant over a channel signed by attackerID.
	epA, epB, err := fari.NewVirtualPair("call-fwd", fari.WithVirtualIdentities(attackerID, peerID))
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epA.Close()
	defer epB.Close()

	sessAttacker, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{
		Binding: b,
		Clock:   clock,
		Grant:   &grant,
	})
	if err != nil {
		t.Fatalf("NewSession attacker: %v", err)
	}
	sessPeer, err := fari.NewSession(epB, fari.RoleResponder, fari.Config{
		Binding:   mirrorBinding(b),
		Clock:     clock,
		IssuerKey: &issuerPub,
	})
	if err != nil {
		t.Fatalf("NewSession peer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	peerErrCh := make(chan error, 1)
	go func() { peerErrCh <- sessPeer.AcceptBind(ctx) }()
	_ = sessAttacker.Bind(ctx)
	peerErr := <-peerErrCh
	if !errors.Is(peerErr, fari.ErrUnauthorizedForward) {
		t.Fatalf("expected ErrUnauthorizedForward on forwarded grant, got %v", peerErr)
	}

	// Also verify wrong parent fails closed at Bind.
	epC, epD, _ := fari.NewVirtualPair("call-parent")
	defer epC.Close()
	defer epD.Close()
	bWrongParent := b.Clone()
	bWrongParent.Parent.ParentSwarmID = "swm-evil"
	sC, _ := fari.NewSession(epC, fari.RoleInitiator, fari.Config{Binding: bWrongParent, Clock: clock})
	sD, _ := fari.NewSession(epD, fari.RoleResponder, fari.Config{Binding: mirrorBinding(b), Clock: clock})
	pCh := make(chan error, 1)
	go func() { pCh <- sD.AcceptBind(ctx) }()
	_ = sC.Bind(ctx)
	if err := <-pCh; !errors.Is(err, fari.ErrParentMismatch) {
		t.Fatalf("expected ErrParentMismatch, got %v", err)
	}
}

func TestSecurityConcurrentCallAndTokenBudgetExhaustion(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }

	// Tight call budget: 3 calls across 6 concurrent goroutines.
	b := testBinding(now, "sess-conc-calls", 1)
	b.Limits.MaxCalls = 3
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}
	_, run, _, _ := setupVirtualBridge(t, now, clock, b, testSearch, nil, ModelPin{}, grants)
	r, _ := run.Reader("agent-alpha")

	var okCount, budgetCount atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := r.Recall(context.Background(), memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1})
			if err == nil {
				okCount.Add(1)
			} else if errors.Is(err, ErrCallBudget) {
				budgetCount.Add(1)
			} else {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 3 || budgetCount.Load() != 3 {
		t.Fatalf("concurrent call budget: ok=%d budget=%d, want 3 and 3", okCount.Load(), budgetCount.Load())
	}

	// Tight token budget: model charges 20 tokens per call, RunConfig.MaxTokens=35 -> 1st succeeds, 2nd fails with ErrTokenBudget.
	bTok := testBinding(now, "sess-tok", 1)
	pin := ModelPin{ModelID: testModelID, CardDigest: testCardDigest}
	epA, epB, err := fari.NewVirtualPair("call-tok")
	if err != nil {
		t.Fatalf("NewVirtualPair: %v", err)
	}
	defer epA.Close()
	defer epB.Close()
	sessHost, _ := fari.NewSession(epA, fari.RoleInitiator, fari.Config{Binding: bTok, Clock: clock})
	sessPeer, _ := fari.NewSession(epB, fari.RoleResponder, fari.Config{Binding: mirrorBinding(bTok), Clock: clock})
	ctxTok, cancelTok := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelTok()
	bCh := make(chan error, 1)
	go func() { bCh <- sessPeer.AcceptBind(ctxTok) }()
	if err := sessHost.Bind(ctxTok); err != nil {
		t.Fatalf("Bind tok: %v", err)
	}
	if err := <-bCh; err != nil {
		t.Fatalf("AcceptBind tok: %v", err)
	}
	peerTok, _ := NewMemoriaPeer(PeerConfig{Scope: testScope, Grant: testGrant(), Search: testSearch, Model: testDeterministicModel(t, clock), ModelPin: pin})
	go func() { _ = peerTok.Serve(ctxTok, sessPeer) }()
	hostTok, _ := NewHost("sec-host-tok", clock, nil)
	runTok, err := hostTok.OpenMemoriaLive(sessHost, grants, RunConfig{
		Scope:      testScope,
		Binding:    bTok,
		ModelPin:   pin,
		MaxTokens:  35,
		GrantRooms: peerTok.Rooms(),
	})
	if err != nil {
		t.Fatalf("OpenMemoriaLive tok: %v", err)
	}
	defer runTok.Close()
	rTok, _ := runTok.Reader("agent-alpha")

	if _, err := rTok.Recall(ctxTok, memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}); err != nil {
		t.Fatalf("first recall within token budget failed: %v", err)
	}
	if _, err := rTok.Recall(ctxTok, memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}); !errors.Is(err, ErrTokenBudget) {
		t.Fatalf("second recall should fail with ErrTokenBudget, got %v", err)
	}
}

func TestSecurityFrameAndByteBudgetExhaustion(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}

	// Frame limit exhaustion: MaxFrames=2 (Bind+Ack uses 2 frames, Query exceeds 2 immediately on send).
	bFrame := testBinding(now, "sess-frame", 1)
	bFrame.Limits.MaxFrames = 2
	_, runFrame, _, _ := setupVirtualBridge(t, now, clock, bFrame, testSearch, nil, ModelPin{}, grants)
	rFrame, _ := runFrame.Reader("agent-alpha")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := rFrame.Recall(ctx, memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1})
	if !errors.Is(err, fari.ErrFrameLimitExceeded) {
		t.Fatalf("expected ErrFrameLimitExceeded, got %v", err)
	}

	// Byte limit exhaustion: MaxBytes=3000 (Bind+Ack succeeds, 4KB query exceeds MaxBytes immediately on send).
	bByte := testBinding(now, "sess-byte", 1)
	bByte.Limits.MaxBytes = 3000
	_, runByte, _, _ := setupVirtualBridge(t, now, clock, bByte, testSearch, nil, ModelPin{}, grants)
	rByte, _ := runByte.Reader("agent-alpha")
	bigQ := "quorum " + strings.Repeat("a", 4096)
	_, err = rByte.Recall(ctx, memread.Query{
		Question: bigQ,
		Rooms:    []string{"alpha"},
		Limit:    1,
	})
	if !errors.Is(err, fari.ErrByteLimitExceeded) {
		t.Fatalf("expected ErrByteLimitExceeded on oversized query, got %v", err)
	}
}

func TestSecurityExpiryWrongGenerationAndRestartReplay(t *testing.T) {
	cur := testBaseTime()
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}
	b := testBinding(cur, "sess-exp", 1)
	_, run, _, _ := setupVirtualBridge(t, cur, clock, b, testSearch, nil, ModelPin{}, grants)
	r, _ := run.Reader("agent-alpha")

	// Advance deterministic clock past Expiry.
	mu.Lock()
	cur = cur.Add(11 * time.Minute)
	mu.Unlock()
	if _, err := r.Recall(context.Background(), memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}); !errors.Is(err, fari.ErrBindingExpired) {
		t.Fatalf("expected ErrBindingExpired, got %v", err)
	}

	// Wrong generation & restart replay via GenerationFence.
	now2 := testBaseTime()
	clock2 := func() time.Time { return now2 }
	fence := fari.NewGenerationFence()
	bGen2 := testBinding(now2, "sess-gen", 2)
	fence.Retire(bGen2) // Fence generation <= 2

	epA, epB, _ := fari.NewVirtualPair("call-gen-stale")
	defer epA.Close()
	defer epB.Close()
	bStale := testBinding(now2, "sess-gen", 1)
	if _, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{Binding: bStale, Clock: clock2, GenerationFence: fence}); !errors.Is(err, fari.ErrGenerationFenced) {
		t.Fatalf("expected ErrGenerationFenced for stale generation, got %v", err)
	}
}

func TestSecurityLostAckVsTransportEOF(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	b := testBinding(now, "sess-eof", 1)
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}

	_, run, sessPeer, _ := setupVirtualBridge(t, now, clock, b, testSearch, nil, ModelPin{}, grants)

	// Abruptly close peer transport before Host calls Finish -> must fail closed with ErrNotFinished.
	_ = sessPeer.Close()
	err := run.Finish(context.Background())
	if !errors.Is(err, ErrNotFinished) && !errors.Is(err, fari.ErrTransportDisconnected) {
		t.Fatalf("expected ErrNotFinished / ErrTransportDisconnected on abrupt EOF, got %v", err)
	}
	if run.FinishedAcked() {
		t.Fatalf("FinishedAcked must be false after abrupt transport disconnect")
	}

	// Subsequent Recall after Finish/Close must fail closed with ErrRunEnded.
	r, _ := run.Reader("agent-alpha")
	if _, err := r.Recall(context.Background(), memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}); !errors.Is(err, ErrRunEnded) {
		t.Fatalf("expected ErrRunEnded after Finish, got %v", err)
	}
}

func TestSecurityStrictModelPinInPeerLiveBackendAndArchiveVerify(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	pin := ModelPin{ModelID: testModelID, CardDigest: testCardDigest}

	// 1. Peer with mismatched ModelID fails closed.
	wrongModel := stubInvoker(func(_ context.Context, inv modeldir.Invocation) (modeldir.AttestedReply, error) {
		r := modeldir.AttestedReply{ModelID: "wrong-model-id", CardDigest: testCardDigest, Adapter: "stub", Text: "bad"}
		_ = modeldir.ComputeReplyDigests(inv, &r)
		return r, nil
	})
	peerBadModel, err := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   testSearch,
		Model:    wrongModel,
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	if _, err := peerBadModel.HandleQuery(context.Background(), RecallRequest{
		Schema: WireSchemaV1,
		Scope:  testScope,
		Agent:  "agent-alpha",
		Query:  memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1},
	}); !errors.Is(err, ErrModelPinMismatch) {
		t.Fatalf("Peer mismatched ModelID: want ErrModelPinMismatch, got %v", err)
	}

	// 2. Peer with empty CardDigest fails closed when CardDigest is pinned.
	emptyCardModel, _ := modeldir.NewDeterministicAdapter(modeldir.DeterministicConfig{
		ModelID:    testModelID,
		Provider:   "local-test",
		CardDigest: "",
		Clock:      clock,
		FallbackRule: &modeldir.ScriptedRule{
			Name:      "empty-card",
			ModelID:   testModelID,
			ReplyText: "bad",
		},
	})
	peerEmptyCard, _ := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   testSearch,
		Model:    emptyCardModel,
		ModelPin: pin,
	})
	if _, err := peerEmptyCard.HandleQuery(context.Background(), RecallRequest{
		Schema: WireSchemaV1,
		Scope:  testScope,
		Agent:  "agent-alpha",
		Query:  memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1},
	}); !errors.Is(err, ErrModelPinMismatch) {
		t.Fatalf("Peer empty CardDigest: want ErrModelPinMismatch, got %v", err)
	}

	// 3. Archive.Verify fails closed on tampered/empty ModelID or CardDigest.
	signer, _ := nex.NewIdentity()
	pub, _ := signer.Public()
	q := memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}
	goodPeer, _ := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   testSearch,
		Model:    testDeterministicModel(t, clock),
		ModelPin: pin,
	})
	goodResp, err := goodPeer.HandleQuery(context.Background(), RecallRequest{
		Schema: WireSchemaV1,
		Scope:  testScope,
		Agent:  "agent-alpha",
		Query:  q,
	})
	if err != nil {
		t.Fatalf("goodPeer.HandleQuery: %v", err)
	}

	// Empty CardDigest in Archive entry (even if re-signed) must fail Archive.Verify with ErrModelPinMismatch.
	archEmptyCard, _ := NewArchive(testScope, []string{"alpha", "beta"})
	respNoCard := goodResp.Clone()
	respNoCard.ModelReply.CardDigest = ""
	_ = archEmptyCard.Record("agent-alpha", q, respNoCard)
	_ = archEmptyCard.Seal(signer)
	if err := archEmptyCard.Verify(pub, pin); !errors.Is(err, ErrModelPinMismatch) {
		t.Fatalf("Archive.Verify empty CardDigest: want ErrModelPinMismatch, got %v", err)
	}

	// Tampered ModelID in Archive entry (even if re-signed) must fail Archive.Verify with ErrModelPinMismatch.
	archBadModel, _ := NewArchive(testScope, []string{"alpha", "beta"})
	respBadModel := goodResp.Clone()
	respBadModel.ModelReply.ModelID = "tampered-model"
	_ = archBadModel.Record("agent-alpha", q, respBadModel)
	_ = archBadModel.Seal(signer)
	if err := archBadModel.Verify(pub, pin); !errors.Is(err, ErrModelPinMismatch) {
		t.Fatalf("Archive.Verify tampered ModelID: want ErrModelPinMismatch, got %v", err)
	}
}

func TestSecurityLiveBackendRejectsWrongAndOmittedPins(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	pin := ModelPin{ModelID: testModelID, CardDigest: testCardDigest}
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}
	q := memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}

	cases := []struct {
		name       string
		replyModel string
		replyCard  string
	}{
		{"wrong_model_id", "wrong-model-id", testCardDigest},
		{"omitted_model_id", "", testCardDigest},
		{"wrong_card_digest", testModelID, strings.Repeat("b", 64)},
		{"omitted_card_digest", testModelID, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := testBinding(now, "sess-live-pin-"+tc.name, 1)
			epA, epB, err := fari.NewVirtualPair("call-live-pin-" + tc.name)
			if err != nil {
				t.Fatalf("NewVirtualPair: %v", err)
			}
			defer epA.Close()
			defer epB.Close()

			sessHost, err := fari.NewSession(epA, fari.RoleInitiator, fari.Config{Binding: b, Clock: clock})
			if err != nil {
				t.Fatalf("NewSession host: %v", err)
			}
			sessPeer, err := fari.NewSession(epB, fari.RoleResponder, fari.Config{Binding: mirrorBinding(b), Clock: clock})
			if err != nil {
				t.Fatalf("NewSession peer: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			bindCh := make(chan error, 1)
			go func() { bindCh <- sessPeer.AcceptBind(ctx) }()
			if err := sessHost.Bind(ctx); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if err := <-bindCh; err != nil {
				t.Fatalf("AcceptBind: %v", err)
			}

			// Peer has NO ModelPin so it forwards the rogue/unpinned model reply to liveBackend.
			rogueModel := stubInvoker(func(_ context.Context, inv modeldir.Invocation) (modeldir.AttestedReply, error) {
				r := modeldir.AttestedReply{
					ModelID:    tc.replyModel,
					CardDigest: tc.replyCard,
					Adapter:    "stub",
					Text:       "rogue-reply",
				}
				_ = modeldir.ComputeReplyDigests(inv, &r)
				return r, nil
			})
			peer, err := NewMemoriaPeer(PeerConfig{
				Scope:  testScope,
				Grant:  testGrant(),
				Search: testSearch,
				Model:  rogueModel,
			})
			if err != nil {
				t.Fatalf("NewMemoriaPeer: %v", err)
			}
			go func() { _ = peer.Serve(ctx, sessPeer) }()

			host, err := NewHost("sec-host-live-pin", clock, nil)
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			run, err := host.OpenMemoriaLive(sessHost, grants, RunConfig{
				Scope:      testScope,
				Binding:    b,
				ModelPin:   pin,
				GrantRooms: peer.Rooms(),
			})
			if err != nil {
				t.Fatalf("OpenMemoriaLive: %v", err)
			}
			defer run.Close()

			r, err := run.Reader("agent-alpha")
			if err != nil {
				t.Fatalf("Reader: %v", err)
			}
			if _, err := r.Recall(ctx, q); !errors.Is(err, ErrModelPinMismatch) {
				t.Fatalf("%s: want ErrModelPinMismatch from liveBackend, got %v", tc.name, err)
			}
		})
	}
}

func TestSecurityArchiveTrailingDataAndReplayConsistency(t *testing.T) {
	now := testBaseTime()
	clock := func() time.Time { return now }
	pin := ModelPin{ModelID: testModelID, CardDigest: testCardDigest}
	grants := []MemoriaGrant{{Agent: "agent-alpha", Rooms: []string{"alpha"}}}
	q := memread.Query{Question: "quorum", Rooms: []string{"alpha"}, Limit: 1}

	signer, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, _ := signer.Public()

	goodPeer, err := NewMemoriaPeer(PeerConfig{
		Scope:    testScope,
		Grant:    testGrant(),
		Search:   testSearch,
		Model:    testDeterministicModel(t, clock),
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("NewMemoriaPeer: %v", err)
	}
	goodResp, err := goodPeer.HandleQuery(context.Background(), RecallRequest{
		Schema: WireSchemaV1,
		Scope:  testScope,
		Agent:  "agent-alpha",
		Query:  q,
	})
	if err != nil {
		t.Fatalf("HandleQuery: %v", err)
	}

	arch, err := NewArchive(testScope, []string{"alpha", "beta"})
	if err != nil {
		t.Fatalf("NewArchive: %v", err)
	}
	if err := arch.Record("agent-alpha", q, goodResp); err != nil {
		t.Fatalf("arch.Record: %v", err)
	}
	if err := arch.Seal(signer); err != nil {
		t.Fatalf("arch.Seal: %v", err)
	}
	raw, err := arch.MarshalJSONBytes()
	if err != nil {
		t.Fatalf("MarshalJSONBytes: %v", err)
	}

	// 1. Clean JSON round-trip succeeds.
	decoded, err := UnmarshalArchive(raw)
	if err != nil {
		t.Fatalf("UnmarshalArchive valid: %v", err)
	}
	if err := decoded.Verify(pub, pin); err != nil {
		t.Fatalf("decoded.Verify: %v", err)
	}

	// 2. Unauthenticated trailing JSON or garbage bytes must fail closed with ErrArchiveInvalid.
	for _, tc := range []struct {
		name   string
		suffix string
	}{
		{"trailing_json_object", ` {"injected":true}`},
		{"trailing_garbage", ` trailing-garbage`},
	} {
		if _, err := UnmarshalArchive(append(append([]byte(nil), raw...), tc.suffix...)); !errors.Is(err, ErrArchiveInvalid) {
			t.Fatalf("UnmarshalArchive %s: want ErrArchiveInvalid, got %v", tc.name, err)
		}
	}

	// 3. Archive entry referencing a room outside Archive.Rooms must fail Verify.
	archBadRoom, _ := NewArchive(testScope, []string{"alpha"})
	qBeta := memread.Query{Question: "digest", Rooms: []string{"beta"}, Limit: 1}
	respBeta, err := goodPeer.HandleQuery(context.Background(), RecallRequest{
		Schema: WireSchemaV1,
		Scope:  testScope,
		Agent:  "agent-alpha",
		Query:  qBeta,
	})
	if err != nil {
		t.Fatalf("HandleQuery beta: %v", err)
	}
	_ = archBadRoom.Record("agent-alpha", qBeta, respBeta)
	_ = archBadRoom.Seal(signer)
	if err := archBadRoom.Verify(pub, pin); !errors.Is(err, ErrArchiveInvalid) {
		t.Fatalf("Archive.Verify out-of-archive room: want ErrArchiveInvalid, got %v", err)
	}

	// 4. Offline replay consistency: ReplayAdapter returning a divergent reply/receipt must fail closed.
	inv := BuildModelInvocation(testScope, q, goodResp.Result.Hits, testModelID)
	divergentReply := goodResp.ModelReply.Clone()
	divergentReply.Text = "divergent-offline-reply"
	if err := modeldir.ComputeReplyDigests(inv, &divergentReply); err != nil {
		t.Fatalf("ComputeReplyDigests: %v", err)
	}
	divRec, err := modeldir.NewReplayRecord(inv, divergentReply, testCardDigest)
	if err != nil {
		t.Fatalf("NewReplayRecord: %v", err)
	}
	divReplay, err := modeldir.NewReplayAdapterWithCardDigest(testCardDigest, divRec)
	if err != nil {
		t.Fatalf("NewReplayAdapterWithCardDigest: %v", err)
	}

	host, err := NewHost("sec-host-replay", clock, nil)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	run, err := host.OpenMemoriaReplay(decoded, pub, divReplay, grants, RunConfig{
		Scope:    testScope,
		Binding:  testBinding(now, "sess-replay-div", 1),
		ModelPin: pin,
	})
	if err != nil {
		t.Fatalf("OpenMemoriaReplay: %v", err)
	}
	defer run.Close()
	r, _ := run.Reader("agent-alpha")
	if _, err := r.Recall(context.Background(), q); !errors.Is(err, ErrArchiveInvalid) {
		t.Fatalf("OpenMemoriaReplay divergent reply: want ErrArchiveInvalid, got %v", err)
	}

	// 5. Offline OpenMemoriaReplay with wrong ModelPin fails closed.
	if _, err := host.OpenMemoriaReplay(decoded, pub, nil, grants, RunConfig{
		Scope:    testScope,
		Binding:  testBinding(now, "sess-replay-badpin", 1),
		ModelPin: ModelPin{ModelID: testModelID, CardDigest: strings.Repeat("c", 64)},
	}); !errors.Is(err, ErrModelPinMismatch) {
		t.Fatalf("OpenMemoriaReplay wrong CardDigest pin: want ErrModelPinMismatch, got %v", err)
	}
}

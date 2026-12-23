package modeldir

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestReplayAdapter(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := Invocation{
		ModelID:      "m-replay",
		SystemPrompt: "Be exact.",
		Messages:     []Message{{Role: "user", Content: "ping"}},
	}
	rec, err := NewReplayRecord(inv, AttestedReply{
		Provider:     "p-replay",
		Text:         "pong",
		FinishReason: "stop",
		Usage:        TokenUsage{InputTokens: 3, OutputTokens: 1, TotalTokens: 4},
		IssuedAt:     now,
	}, "card-digest-1")
	if err != nil {
		t.Fatalf("NewReplayRecord: %v", err)
	}

	archBytes, err := json.Marshal(ReplayArchive{
		Schema:  ReplayArchiveSchemaV1,
		Records: []ReplayRecord{rec},
	})
	if err != nil {
		t.Fatal(err)
	}

	adapter, err := NewReplayAdapterFromJSON(archBytes, "card-digest-1")
	if err != nil {
		t.Fatalf("NewReplayAdapterFromJSON: %v", err)
	}

	got, err := adapter.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("ReplayAdapter.Invoke hit failed: %v", err)
	}
	if got.Text != "pong" || got.Adapter != "replay" {
		t.Fatalf("unexpected replay reply: %+v", got)
	}
	if err := VerifyReplyDigests(inv, got); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}

	// Miss on modified prompt fails closed.
	missInv := inv.Clone()
	missInv.Messages[0].Content = "pong?"
	if _, err := adapter.Invoke(context.Background(), missInv); !errors.Is(err, ErrReplayMiss) {
		t.Fatalf("miss err = %v, want ErrReplayMiss", err)
	}

	// Model ID mismatch fails closed.
	wrongModel := inv.Clone()
	wrongModel.ModelID = "m-other"
	if _, err := adapter.Invoke(context.Background(), wrongModel); !errors.Is(err, ErrReplayMiss) {
		t.Fatalf("different ModelID changes InputDigest -> want ErrReplayMiss, got %v", err)
	}
	// Empty ModelID invokes matching record by digest only if ModelID empty; wrong card digest fails at load or invoke.
	if _, err := NewReplayAdapterFromJSON(archBytes, "wrong-card-digest"); !errors.Is(err, ErrReplayMismatch) {
		t.Fatalf("wrong card digest err = %v, want ErrReplayMismatch", err)
	}

	// Tampered archive reply text fails closed.
	tampered := rec
	tampered.Reply.Text = "forged"
	if _, err := NewReplayAdapter(tampered); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("tampered archive err = %v, want ErrDigestMismatch", err)
	}
}

func TestDeterministicAdapter(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	det, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:  "m-det",
		Provider: "local-det",
		Pricing:  Pricing{InputPerMillionUSD: 10, OutputPerMillionUSD: 20},
		Clock:    func() time.Time { return now },
		Rules: []ScriptedRule{
			{
				Name:      "fault",
				Contains:  "trigger-fault",
				Err:       ErrSimulatedFault,
			},
			{
				Name:             "slow",
				Contains:         "slow",
				ReplyText:        "slow-ok",
				SimulatedLatency: 80 * time.Millisecond,
			},
			{
				Name:           "json-rule",
				Contains:       "json",
				ReplyText:      `{"answer":42}`,
				StructuredJSON: json.RawMessage(`{"answer":42}`),
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Rule hit with attested digests.
	rep, err := det.Invoke(context.Background(), Invocation{
		ModelID:  "m-det",
		Messages: []Message{{Role: "user", Content: "return json please"}},
	})
	if err != nil {
		t.Fatalf("Invoke(json): %v", err)
	}
	if rep.Adapter != "deterministic" || rep.Text != `{"answer":42}` || rep.Usage.EstimatedCostUSD <= 0 {
		t.Fatalf("unexpected deterministic reply: %+v", rep)
	}
	if err := VerifyReplyDigests(Invocation{ModelID: "m-det", Messages: []Message{{Role: "user", Content: "return json please"}}}, rep); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}

	// Fault injection rule returns injected error.
	if _, err := det.Invoke(context.Background(), Invocation{
		ModelID:  "m-det",
		Messages: []Message{{Role: "user", Content: "trigger-fault"}},
	}); !errors.Is(err, ErrSimulatedFault) {
		t.Fatalf("fault rule err = %v, want ErrSimulatedFault", err)
	}

	// Latency interrupted by context cancellation.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	if _, err := det.Invoke(ctx, Invocation{
		ModelID:  "m-det",
		Messages: []Message{{Role: "user", Content: "slow"}},
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow rule cancel err = %v, want context.DeadlineExceeded", err)
	}

	// Unmatched rule fails closed.
	if _, err := det.Invoke(context.Background(), Invocation{
		ModelID:  "m-det",
		Messages: []Message{{Role: "user", Content: "unmatched"}},
	}); !errors.Is(err, ErrNoMatchingRule) {
		t.Fatalf("unmatched rule err = %v, want ErrNoMatchingRule", err)
	}
}

func TestOpenAICompatAdapter(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	var mode string
	var gotAuth, gotCustomHeader, gotPath string
	var gotReqBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotCustomHeader = r.Header.Get("X-Custom")
		gotReqBody, _ = io.ReadAll(r.Body)

		w.Header().Set("Content-Type", "application/json")
		switch mode {
		case "valid-json":
			_, _ = w.Write([]byte(`{"id":"chatcmpl-1","model":"upstream-slug","choices":[{"index":0,"message":{"role":"assistant","content":"{\"verdict\":\"pass\",\"score\":99}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":20,"completion_tokens":10,"total_tokens":30}}`))
		case "bad-schema":
			_, _ = w.Write([]byte(`{"id":"chatcmpl-2","model":"upstream-slug","choices":[{"index":0,"message":{"role":"assistant","content":"{\"verdict\":\"invalid\",\"extra\":1}"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`))
		case "oversized":
			_, _ = w.Write([]byte(`{"id":"chatcmpl-3","choices":[{"message":{"content":"` + strings.Repeat("a", 512) + `"}}]}`))
		case "empty-choices":
			_, _ = w.Write([]byte(`{"id":"chatcmpl-4","choices":[]}`))
		case "http-500":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"upstream down"}}`))
		}
	}))
	defer srv.Close()

	adapter, err := NewOpenAICompatAdapter(OpenAICompatConfig{
		BaseURL:          srv.URL,
		ModelID:          "m-openai",
		RemoteModelName:  "upstream-slug",
		Provider:         "provider-openai",
		CardDigest:       "card-digest-oa",
		APIKey:           "super-secret-api-key",
		Pricing:          Pricing{InputPerMillionUSD: 2.0, OutputPerMillionUSD: 6.0},
		MaxRequestBytes:  4096,
		MaxResponseBytes: 384,
		Headers:          map[string]string{"X-Custom": "yes"},
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	schema := json.RawMessage(`{
		"type":"object",
		"required":["verdict","score"],
		"properties":{
			"verdict":{"type":"string","enum":["pass","fail"]},
			"score":{"type":"integer","minimum":0,"maximum":100}
		},
		"additionalProperties":false
	}`)
	inv := Invocation{
		ModelID:        "m-openai",
		SystemPrompt:   "Audit input.",
		ResponseSchema: schema,
		Messages: []Message{
			{
				Role:    "user",
				Content: "evaluate",
				Media:   []MediaInput{{Kind: "image", MIMEType: "image/png", Data: []byte{1, 2, 3}}},
			},
		},
	}

	mode = "valid-json"
	rep, err := adapter.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("OpenAICompatAdapter valid-json err: %v", err)
	}
	if gotPath != "/v1/chat/completions" || gotAuth != "Bearer super-secret-api-key" || gotCustomHeader != "yes" {
		t.Fatalf("unexpected HTTP request metadata: path=%q auth=%q custom=%q", gotPath, gotAuth, gotCustomHeader)
	}
	if !strings.Contains(string(gotReqBody), `"type":"json_schema"`) || !strings.Contains(string(gotReqBody), `"model":"upstream-slug"`) {
		t.Fatalf("unexpected request body: %s", gotReqBody)
	}
	if rep.Adapter != "openai_compat" || rep.Usage.Total() != 30 || len(rep.StructuredJSON) == 0 {
		t.Fatalf("unexpected OpenAI reply: %+v", rep)
	}
	if err := VerifyReplyDigests(inv, rep); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}

	// Schema failure fails closed.
	mode = "bad-schema"
	if _, err := adapter.Invoke(context.Background(), inv); !errors.Is(err, ErrSchemaValidation) {
		t.Fatalf("bad-schema err = %v, want ErrSchemaValidation", err)
	}

	// Oversized response fails closed.
	mode = "oversized"
	if _, err := adapter.Invoke(context.Background(), inv); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("oversized err = %v, want ErrResponseTooLarge", err)
	}

	// Empty choices fails closed.
	mode = "empty-choices"
	if _, err := adapter.Invoke(context.Background(), inv); !errors.Is(err, ErrInvalidReply) {
		t.Fatalf("empty-choices err = %v, want ErrInvalidReply", err)
	}

	// Upstream 500 fails closed without leaking APIKey.
	mode = "http-500"
	_, err = adapter.Invoke(context.Background(), inv)
	if !errors.Is(err, ErrUpstreamHTTP) || strings.Contains(err.Error(), "super-secret-api-key") {
		t.Fatalf("http-500 err = %v (must wrap ErrUpstreamHTTP without secret)", err)
	}

	// Request byte cap enforced before HTTP call.
	bigInv := inv.Clone()
	bigInv.Messages[0].Content = strings.Repeat("x", 5000)
	if _, err := adapter.Invoke(context.Background(), bigInv); !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("oversized request err = %v, want ErrRequestTooLarge", err)
	}

	// BaseURL path normalization: /v1 and /v1/ must not double /v1.
	mode = "valid-json"
	urlCases := []struct {
		baseURL  string
		wantPath string
	}{
		{srv.URL, "/v1/chat/completions"},
		{srv.URL + "/", "/v1/chat/completions"},
		{srv.URL + "/v1", "/v1/chat/completions"},
		{srv.URL + "/v1/", "/v1/chat/completions"},
		{srv.URL + "/v1/chat/completions", "/v1/chat/completions"},
		{srv.URL + "/v1/chat/completions/", "/v1/chat/completions"},
		{srv.URL + "/proxy/v1", "/proxy/v1/chat/completions"},
		{srv.URL + "/proxy", "/proxy/v1/chat/completions"},
	}
	for _, tc := range urlCases {
		gotPath = ""
		a, err := NewOpenAICompatAdapter(OpenAICompatConfig{
			BaseURL:          tc.baseURL,
			ModelID:          "m-openai",
			Provider:         "provider-openai",
			MaxResponseBytes: 4096,
			Clock:            func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewOpenAICompatAdapter(%q): %v", tc.baseURL, err)
		}
		if _, err := a.Invoke(context.Background(), inv); err != nil {
			t.Fatalf("Invoke(%q): %v", tc.baseURL, err)
		}
		if gotPath != tc.wantPath {
			t.Fatalf("BaseURL %q routed to %q, want %q", tc.baseURL, gotPath, tc.wantPath)
		}
	}
}

type fakeRemoteTransport struct {
	fn func(context.Context, RemoteInvocationEnvelope) (RemoteReplyEnvelope, error)
}

func (f *fakeRemoteTransport) InvokeRemote(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error) {
	return f.fn(ctx, req)
}

func TestComlinkRemoteAdapterLoopbackAndVerification(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-comlink")
	peerID, peerCred := mintPeerIdentity(t, auth.motherID, "p")
	callerID, callerCred := mintPeerIdentity(t, auth.motherID, "c")
	otherPeerID, otherPeerCred := mintPeerIdentity(t, auth.motherID, "x")

	card := makeSampleCard("m-comlink", auth.issuerID, 1, now, FailureDomain{
		Provider:        "provider-comlink",
		ServiceEndpoint: "https://127.0.0.1:0/invoke",
		ModelFamily:     "family-remote",
		HostCluster:     "cluster-remote",
	}, &peerCred)
	cardDig := CardDigest(card)

	detInner, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:    "m-comlink",
		Provider:   "provider-comlink",
		CardDigest: cardDig,
		Clock:      func() time.Time { return now },
		Rules: []ScriptedRule{
			{ReplyText: "verified-remote-reply"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	handler, err := NewComlinkHTTPHandler(ComlinkHTTPHandlerConfig{
		Inner:                detInner,
		PeerIdentity:         peerID,
		PeerCredential:       peerCred,
		ModelID:              "m-comlink",
		CardDigest:           cardDig,
		Pricing:              card.Pricing,
		RequireSignedRequest: true,
		AllowedCallerRoots:   auth.roots,
		AllowedCallerNumbers: []string{callerCred.Number},
		Clock:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewComlinkHTTPHandler: %v", err)
	}

	srv := httptest.NewServer(handler)
	defer srv.Close()

	// Non-loopback URL must fail closed on NewLoopbackComlinkHTTPTransport.
	if _, err := NewLoopbackComlinkHTTPTransport("https://remote.example.com/invoke"); !errors.Is(err, ErrNonLoopbackEndpoint) {
		t.Fatalf("non-loopback err = %v, want ErrNonLoopbackEndpoint", err)
	}

	transport, err := NewLoopbackComlinkHTTPTransport(srv.URL)
	if err != nil {
		t.Fatalf("NewLoopbackComlinkHTTPTransport: %v", err)
	}

	remoteAdapter, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		Provider:           "provider-comlink",
		CardDigest:         cardDig,
		ExpectedCredential: peerCred,
		ComlinkMotherRoots: auth.roots,
		CallerIdentity:     &callerID,
		CallerCredential:   &callerCred,
		Transport:          transport,
		Pricing:            card.Pricing,
		MaxReplySkew:       time.Minute,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewComlinkRemoteAdapter: %v", err)
	}

	inv := Invocation{
		ModelID:  "m-comlink",
		Messages: []Message{{Role: "user", Content: "hello peer"}},
	}
	rep, err := remoteAdapter.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("ComlinkRemoteAdapter loopback Invoke failed: %v", err)
	}
	if rep.Adapter != "comlink_remote" || rep.PeerNumber != peerCred.Number || len(rep.PeerSignature) != ed25519.SignatureSize {
		t.Fatalf("unexpected remote reply metadata: %+v", rep)
	}
	if err := VerifyReplyDigests(inv, rep); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}

	// Un-allowlisted caller rejected by handler (HTTP 403 -> ErrUpstreamHTTP).
	badCallerAdapter, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		ExpectedCredential: peerCred,
		CallerIdentity:     &otherPeerID,
		CallerCredential:   &otherPeerCred,
		Transport:          transport,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badCallerAdapter.Invoke(context.Background(), inv); !errors.Is(err, ErrUpstreamHTTP) {
		t.Fatalf("un-allowlisted caller err = %v, want ErrUpstreamHTTP", err)
	}

	// Adversarial transport tampering tests:
	// 1) Peer impersonation (valid Mother-minted credential for wrong peer number).
	impersonatedTransport := &fakeRemoteTransport{
		fn: func(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error) {
			env, err := transport.InvokeRemote(ctx, req)
			if err != nil {
				return env, err
			}
			env.PeerCredential = otherPeerCred
			env.Reply.PeerNumber = otherPeerCred.Number
			env.Signature = ed25519.Sign(otherPeerID.Signing, canonicalRemoteReplyBytes(env))
			return env, nil
		},
	}
	impAdapter, _ := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		ExpectedCredential: peerCred,
		CallerIdentity:     &callerID,
		CallerCredential:   &callerCred,
		Transport:          impersonatedTransport,
		Clock:              func() time.Time { return now },
	})
	if _, err := impAdapter.Invoke(context.Background(), inv); !errors.Is(err, ErrInvalidRemotePeer) {
		t.Fatalf("peer impersonation err = %v, want ErrInvalidRemotePeer", err)
	}

	// 2) Replayed/wrong Nonce fails closed.
	replayNonceTransport := &fakeRemoteTransport{
		fn: func(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error) {
			env, err := transport.InvokeRemote(ctx, req)
			if err != nil {
				return env, err
			}
			env.Nonce = "stale-nonce"
			return env, nil
		},
	}
	nonceAdapter, _ := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		ExpectedCredential: peerCred,
		CallerIdentity:     &callerID,
		CallerCredential:   &callerCred,
		Transport:          replayNonceTransport,
		Clock:              func() time.Time { return now },
	})
	if _, err := nonceAdapter.Invoke(context.Background(), inv); !errors.Is(err, ErrInvalidRemotePeer) {
		t.Fatalf("stale nonce err = %v, want ErrInvalidRemotePeer", err)
	}

	// 3) Tampered reply body or forged signature fails closed.
	tamperBodyTransport := &fakeRemoteTransport{
		fn: func(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error) {
			env, err := transport.InvokeRemote(ctx, req)
			if err != nil {
				return env, err
			}
			env.Reply.Text = "tampered!"
			return env, nil
		},
	}
	tamperAdapter, _ := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		ExpectedCredential: peerCred,
		CallerIdentity:     &callerID,
		CallerCredential:   &callerCred,
		Transport:          tamperBodyTransport,
		Clock:              func() time.Time { return now },
	})
	if _, err := tamperAdapter.Invoke(context.Background(), inv); err == nil {
		t.Fatal("expected error when reply text is tampered")
	}

	// 4) Inner adapter omitting Provider: ComlinkHTTPHandlerConfig.Provider populates it
	// before sealing ReceiptDigest, and ComlinkRemoteAdapter verifies without post-mutating.
	detNoProvider, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:      "m-comlink",
		Clock:        func() time.Time { return now },
		FallbackRule: &ScriptedRule{ReplyText: "handler-filled-provider"},
	})
	if err != nil {
		t.Fatal(err)
	}
	handlerWithProvider, err := NewComlinkHTTPHandler(ComlinkHTTPHandlerConfig{
		Inner:          detNoProvider,
		PeerIdentity:   peerID,
		PeerCredential: peerCred,
		ModelID:        "m-comlink",
		Provider:       "provider-comlink",
		CardDigest:     cardDig,
		Pricing:        card.Pricing,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	srvWithProvider := httptest.NewServer(handlerWithProvider)
	defer srvWithProvider.Close()
	tWithProvider, err := NewLoopbackComlinkHTTPTransport(srvWithProvider.URL)
	if err != nil {
		t.Fatal(err)
	}
	adapterWithProvider, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		Provider:           "provider-comlink",
		CardDigest:         cardDig,
		ExpectedCredential: peerCred,
		ComlinkMotherRoots: auth.roots,
		Transport:          tWithProvider,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	repProv, err := adapterWithProvider.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("Invoke with handler-populated Provider failed: %v", err)
	}
	if repProv.Provider != "provider-comlink" {
		t.Fatalf("repProv.Provider = %q, want provider-comlink", repProv.Provider)
	}
	if err := VerifyReplyDigests(inv, repProv); err != nil {
		t.Fatalf("VerifyReplyDigests(repProv): %v", err)
	}
	audProv, err := NewAuditedInvoker(adapterWithProvider, &card, AuditPolicy{RequireAdapterAttestation: true}, WithAuditClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audProv.Invoke(context.Background(), inv); err != nil {
		t.Fatalf("AuditedInvoker over ComlinkRemoteAdapter failed: %v", err)
	}

	// 5) Missing Provider on both Inner and Handler must fail closed (never mutate post-verify).
	handlerNoProvider, err := NewComlinkHTTPHandler(ComlinkHTTPHandlerConfig{
		Inner:          detNoProvider,
		PeerIdentity:   peerID,
		PeerCredential: peerCred,
		ModelID:        "m-comlink",
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	srvNoProvider := httptest.NewServer(handlerNoProvider)
	defer srvNoProvider.Close()
	tNoProvider, err := NewLoopbackComlinkHTTPTransport(srvNoProvider.URL)
	if err != nil {
		t.Fatal(err)
	}
	adapterExpectProvider, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		Provider:           "provider-comlink",
		ExpectedCredential: peerCred,
		Transport:          tNoProvider,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adapterExpectProvider.Invoke(context.Background(), inv); !errors.Is(err, ErrInvalidRemotePeer) {
		t.Fatalf("missing remote provider err = %v, want ErrInvalidRemotePeer", err)
	}

	// 6) Mismatched Provider on remote reply fails closed.
	adapterWrongProvider, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		Provider:           "provider-different",
		ExpectedCredential: peerCred,
		Transport:          tWithProvider,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := adapterWrongProvider.Invoke(context.Background(), inv); !errors.Is(err, ErrInvalidRemotePeer) {
		t.Fatalf("mismatched remote provider err = %v, want ErrInvalidRemotePeer", err)
	}
}

func TestEndToEndFourLayerOrchestration(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-e2e")
	ts := auth.trustStore(t, nil)
	peerID, peerCred := mintPeerIdentity(t, auth.motherID, "r")

	// Start loopback Comlink peer and OpenAI-compat HTTP mock.
	var gotOAPath string
	oaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotOAPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","model":"oa","choices":[{"message":{"role":"assistant","content":"oa-ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`))
	}))
	defer oaSrv.Close()

	cardA := makeSampleCard("m-oa", auth.issuerID, 1, now, FailureDomain{
		Provider: "provider-a", ServiceEndpoint: oaSrv.URL + "/v1", ModelFamily: "family-a", HostCluster: "cluster-a",
	}, nil)
	signedA, err := SignModelCard(cardA, auth.forumPriv, nil)
	if err != nil {
		t.Fatal(err)
	}

	detRemote, _ := NewDeterministicAdapter(DeterministicConfig{
		ModelID:      "m-remote",
		Clock:        func() time.Time { return now },
		FallbackRule: &ScriptedRule{ReplyText: "comlink-ok"},
	})
	comlinkHandler, err := NewComlinkHTTPHandler(ComlinkHTTPHandlerConfig{
		Inner:          detRemote,
		PeerIdentity:   peerID,
		PeerCredential: peerCred,
		ModelID:        "m-remote",
		Provider:       "provider-b",
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	comlinkSrv := httptest.NewServer(comlinkHandler)
	defer comlinkSrv.Close()

	cardB := makeSampleCard("m-remote", auth.issuerID, 1, now, FailureDomain{
		Provider: "provider-b", ServiceEndpoint: comlinkSrv.URL, ModelFamily: "family-b", HostCluster: "cluster-b",
	}, &peerCred)
	signedB, err := SignModelCard(cardB, auth.forumPriv, &peerID)
	if err != nil {
		t.Fatal(err)
	}

	// Layer 2: Verify + select diverse pair.
	dir, err := NewModelDirectory(ts, WithClock(func() time.Time { return now }), WithComlinkMotherRoots(auth.roots))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dir.IngestForumDirectory(BuildForumDirectoryDocument(signedA, signedB)); err != nil {
		t.Fatal(err)
	}
	sel1, sel2, err := dir.SelectDiversePair(ModelRequirement{Capabilities: []Capability{CapChat}})
	if err != nil {
		t.Fatalf("SelectDiversePair: %v", err)
	}

	// Layer 4 + Layer 3: Wrap both selected models in AuditedInvoker.
	oaAdapter, err := NewOpenAICompatAdapter(OpenAICompatConfig{
		BaseURL:    sel1.Card.Identity.Domain.ServiceEndpoint,
		ModelID:    sel1.Card.Identity.ModelID,
		Provider:   sel1.Card.Identity.Domain.Provider,
		CardDigest: sel1.CardDigest,
		Pricing:    sel1.Card.Pricing,
		Clock:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	if sel1.Card.Identity.ModelID != "m-oa" {
		// Deterministic tie-breaker picks m-oa before m-remote; handle swap cleanly if costs changed.
		oaAdapter, err = NewOpenAICompatAdapter(OpenAICompatConfig{
			BaseURL: oaSrv.URL, ModelID: cardA.Identity.ModelID, Provider: cardA.Identity.Domain.Provider,
			CardDigest: CardDigest(cardA), Clock: func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		sel1, sel2 = sel2, sel1
	}

	loopTransport, err := NewLoopbackComlinkHTTPTransport(sel2.Card.Identity.Domain.ServiceEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	remoteAdapter, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            sel2.Card.Identity.ModelID,
		Provider:           sel2.Card.Identity.Domain.Provider,
		CardDigest:         sel2.CardDigest,
		ExpectedCredential: *sel2.Card.Identity.Credential,
		ComlinkMotherRoots: auth.roots,
		Transport:          loopTransport,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	aud1, _ := NewAuditedInvoker(oaAdapter, &sel1.Card, AuditPolicy{MaxCalls: 2, MaxTotalTokens: 100, RequireAdapterAttestation: true}, WithAuditClock(func() time.Time { return now }))
	aud2, _ := NewAuditedInvoker(remoteAdapter, &sel2.Card, AuditPolicy{MaxCalls: 2, MaxTotalTokens: 100, RequireAdapterAttestation: true}, WithAuditClock(func() time.Time { return now }))

	inv1 := Invocation{ModelID: sel1.Card.Identity.ModelID, Messages: []Message{{Role: "user", Content: "check"}}}
	inv2 := Invocation{ModelID: sel2.Card.Identity.ModelID, Messages: []Message{{Role: "user", Content: "check"}}}

	r1, err := aud1.Invoke(context.Background(), inv1)
	if err != nil {
		t.Fatalf("aud1.Invoke: %v", err)
	}
	r2, err := aud2.Invoke(context.Background(), inv2)
	if err != nil {
		t.Fatalf("aud2.Invoke: %v", err)
	}
	if r1.Text != "oa-ok" || r2.Text != "comlink-ok" {
		t.Fatalf("unexpected outputs: r1=%q r2=%q", r1.Text, r2.Text)
	}
	if gotOAPath != "/v1/chat/completions" {
		t.Fatalf("OpenAI /v1 endpoint routed to %q, want /v1/chat/completions", gotOAPath)
	}
	if err := VerifyReplyDigests(inv1, r1); err != nil {
		t.Fatalf("VerifyReplyDigests(inv1, r1): %v", err)
	}
	if err := VerifyReplyDigests(inv2, r2); err != nil {
		t.Fatalf("VerifyReplyDigests(inv2, r2): %v", err)
	}

	// Record r1 and r2 into ReplayAdapter and verify deterministic replay through AuditedInvoker.
	rec1, err := NewReplayRecord(inv1, r1, sel1.CardDigest)
	if err != nil {
		t.Fatal(err)
	}
	rec2, err := NewReplayRecord(inv2, r2, sel2.CardDigest)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := NewReplayAdapter(rec1, rec2)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := replay.Invoke(context.Background(), inv2)
	if err != nil || replayed.ReceiptDigest != r2.ReceiptDigest {
		t.Fatalf("replay mismatch: err=%v rep=%+v", err, replayed)
	}
	if err := aud1.VerifyLedger(); err != nil {
		t.Fatalf("aud1 VerifyLedger: %v", err)
	}
	if err := aud2.VerifyLedger(); err != nil {
		t.Fatalf("aud2 VerifyLedger: %v", err)
	}
}

func TestDeterministicAdapterConfigValidation(t *testing.T) {
	badPricings := []struct {
		name    string
		pricing Pricing
	}{
		{"negative input", Pricing{InputPerMillionUSD: -10, OutputPerMillionUSD: 1}},
		{"negative output", Pricing{InputPerMillionUSD: 1, OutputPerMillionUSD: -0.01}},
		{"nan input", Pricing{InputPerMillionUSD: math.NaN(), OutputPerMillionUSD: 1}},
		{"nan output", Pricing{InputPerMillionUSD: 1, OutputPerMillionUSD: math.NaN()}},
		{"pos inf input", Pricing{InputPerMillionUSD: math.Inf(1), OutputPerMillionUSD: 1}},
		{"neg inf output", Pricing{InputPerMillionUSD: 1, OutputPerMillionUSD: math.Inf(-1)}},
	}

	for _, tc := range badPricings {
		_, err := NewDeterministicAdapter(DeterministicConfig{
			ModelID:      "m",
			Pricing:      tc.pricing,
			FallbackRule: &ScriptedRule{ReplyText: "ok"},
		})
		if !errors.Is(err, ErrInvalidModelCard) {
			t.Fatalf("%s: NewDeterministicAdapter err = %v, want ErrInvalidModelCard", tc.name, err)
		}
	}

	// Trims whitespace from ModelID/Provider and works with omitted inv.ModelID.
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	det, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:      "  m-det-trimmed  ",
		Provider:     "  local-det  ",
		Pricing:      Pricing{InputPerMillionUSD: 1.0, OutputPerMillionUSD: 2.0},
		Clock:        func() time.Time { return now },
		FallbackRule: &ScriptedRule{ReplyText: "ok"},
	})
	if err != nil {
		t.Fatalf("NewDeterministicAdapter trimmed: %v", err)
	}
	inv := Invocation{Messages: []Message{{Role: "user", Content: "hi"}}}
	rep, err := det.Invoke(context.Background(), inv)
	if err != nil {
		t.Fatalf("det.Invoke: %v", err)
	}
	if rep.ModelID != "m-det-trimmed" || rep.Provider != "local-det" {
		t.Fatalf("got ModelID=%q Provider=%q, want trimmed values", rep.ModelID, rep.Provider)
	}
	if err := VerifyReplyDigests(inv, rep); err != nil {
		t.Fatalf("VerifyReplyDigests: %v", err)
	}
}

func TestComlinkRemoteAdapterOmittedModelIDAndCardPinning(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	auth := newTestAuthority(t, "issuer-rework")
	peerID, peerCred := mintPeerIdentity(t, auth.motherID, "p")

	card := makeSampleCard("m-comlink", auth.issuerID, 1, now, FailureDomain{
		Provider:        "provider-comlink",
		ServiceEndpoint: "https://127.0.0.1:0/invoke",
		ModelFamily:     "family-remote",
		HostCluster:     "cluster-remote",
	}, &peerCred)
	cardDig := CardDigest(card)

	detInner, err := NewDeterministicAdapter(DeterministicConfig{
		ModelID:      "m-comlink",
		Provider:     "provider-comlink",
		CardDigest:   cardDig,
		Pricing:      card.Pricing,
		Clock:        func() time.Time { return now },
		FallbackRule: &ScriptedRule{ReplyText: "ok"},
	})
	if err != nil {
		t.Fatal(err)
	}

	handler, err := NewComlinkHTTPHandler(ComlinkHTTPHandlerConfig{
		Inner:          detInner,
		PeerIdentity:   peerID,
		PeerCredential: peerCred,
		ModelID:        "m-comlink",
		Provider:       "provider-comlink",
		CardDigest:     cardDig,
		Pricing:        card.Pricing,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	comlinkSrv := httptest.NewServer(handler)
	defer comlinkSrv.Close()

	oaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","model":"upstream","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`))
	}))
	defer oaSrv.Close()

	oaAdapter, err := NewOpenAICompatAdapter(OpenAICompatConfig{
		BaseURL:    oaSrv.URL,
		ModelID:    "m-comlink",
		Provider:   "provider-comlink",
		CardDigest: cardDig,
		Pricing:    card.Pricing,
		Clock:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	transport, err := NewLoopbackComlinkHTTPTransport(comlinkSrv.URL)
	if err != nil {
		t.Fatal(err)
	}
	comlinkAdapter, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		ModelID:            "m-comlink",
		Provider:           "provider-comlink",
		CardDigest:         cardDig,
		ExpectedCredential: peerCred,
		ComlinkMotherRoots: auth.roots,
		Transport:          transport,
		Pricing:            card.Pricing,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sibling parity when inv.ModelID is omitted: direct VerifyReplyDigests and cardless AuditedInvoker must pass.
	omittedInv := Invocation{Messages: []Message{{Role: "user", Content: "hi"}}}
	for _, tc := range []struct {
		name    string
		invoker ModelInvoker
	}{
		{"deterministic", detInner},
		{"openai_compat", oaAdapter},
		{"comlink_remote", comlinkAdapter},
	} {
		rep, err := tc.invoker.Invoke(context.Background(), omittedInv)
		if err != nil {
			t.Fatalf("%s direct Invoke(omitted ModelID): %v", tc.name, err)
		}
		if rep.ModelID != "m-comlink" {
			t.Fatalf("%s rep.ModelID = %q, want m-comlink", tc.name, rep.ModelID)
		}
		if err := VerifyReplyDigests(omittedInv, rep); err != nil {
			t.Fatalf("%s VerifyReplyDigests(omitted ModelID): %v", tc.name, err)
		}

		aud, err := NewAuditedInvoker(tc.invoker, nil, AuditPolicy{RequireAdapterAttestation: true}, WithAuditClock(func() time.Time { return now }))
		if err != nil {
			t.Fatal(err)
		}
		audRep, err := aud.Invoke(context.Background(), omittedInv)
		if err != nil {
			t.Fatalf("%s cardless AuditedInvoker.Invoke(omitted ModelID): %v", tc.name, err)
		}
		if err := VerifyReplyDigests(omittedInv, audRep); err != nil {
			t.Fatalf("%s cardless AuditedInvoker VerifyReplyDigests: %v", tc.name, err)
		}
		if err := aud.VerifyLedger(); err != nil {
			t.Fatalf("%s cardless AuditedInvoker VerifyLedger: %v", tc.name, err)
		}
	}

	// ComlinkRemoteAdapter with omitted cfg.ModelID also preserves omitted inv.ModelID digest.
	unpinnedModelAdapter, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
		Provider:           "provider-comlink",
		CardDigest:         cardDig,
		ExpectedCredential: peerCred,
		ComlinkMotherRoots: auth.roots,
		Transport:          transport,
		Clock:              func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	unpinnedRep, err := unpinnedModelAdapter.Invoke(context.Background(), omittedInv)
	if err != nil {
		t.Fatalf("unpinnedModelAdapter.Invoke: %v", err)
	}
	if err := VerifyReplyDigests(omittedInv, unpinnedRep); err != nil {
		t.Fatalf("unpinnedModelAdapter VerifyReplyDigests: %v", err)
	}

	// ComlinkHTTPHandler.ServeHTTP enforces req.Invocation.ModelID against h.cfg.ModelID and req.ModelID.
	unpinnedDetInner, err := NewDeterministicAdapter(DeterministicConfig{
		Clock:        func() time.Time { return now },
		FallbackRule: &ScriptedRule{ReplyText: "ok"},
	})
	if err != nil {
		t.Fatal(err)
	}
	unpinnedHandler, err := NewComlinkHTTPHandler(ComlinkHTTPHandlerConfig{
		Inner:          unpinnedDetInner,
		PeerIdentity:   peerID,
		PeerCredential: peerCred,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	unpinnedSrv := httptest.NewServer(unpinnedHandler)
	defer unpinnedSrv.Close()
	unpinnedTransport, err := NewLoopbackComlinkHTTPTransport(unpinnedSrv.URL)
	if err != nil {
		t.Fatal(err)
	}

	badInv := Invocation{ModelID: "m-other", Messages: []Message{{Role: "user", Content: "hi"}}}
	badInDig, err := InputDigest(badInv)
	if err != nil {
		t.Fatal(err)
	}
	handlerMismatchCases := []struct {
		name      string
		transport RemoteTransport
		envModel  string
	}{
		{"req.Invocation.ModelID vs h.cfg.ModelID with empty req.ModelID", transport, ""},
		{"req.Invocation.ModelID vs h.cfg.ModelID and req.ModelID", transport, "m-comlink"},
		{"req.Invocation.ModelID vs req.ModelID with empty h.cfg.ModelID", unpinnedTransport, "m-comlink"},
	}
	for _, tc := range handlerMismatchCases {
		_, err := tc.transport.InvokeRemote(context.Background(), RemoteInvocationEnvelope{
			Schema:      ComlinkInvokeSchemaV1,
			Nonce:       "nonce-mismatch-check",
			IssuedAt:    now,
			ModelID:     tc.envModel,
			Invocation:  badInv,
			InputDigest: badInDig,
		})
		if !errors.Is(err, ErrUpstreamHTTP) {
			t.Fatalf("%s: InvokeRemote err = %v, want ErrUpstreamHTTP", tc.name, err)
		}
	}

	// Fail-closed CardDigest pinning: stripping resp.CardDigest or resp.Reply.CardDigest (even with valid re-signature) must fail.
	baseInv := Invocation{ModelID: "m-comlink", Messages: []Message{{Role: "user", Content: "hi"}}}
	pinCases := []struct {
		name    string
		mutate  func(*RemoteReplyEnvelope)
		wantErr error
	}{
		{
			name: "strip envelope CardDigest",
			mutate: func(env *RemoteReplyEnvelope) {
				env.CardDigest = ""
				env.Signature = ed25519.Sign(peerID.Signing, canonicalRemoteReplyBytes(*env))
			},
			wantErr: ErrInvalidRemotePeer,
		},
		{
			name: "strip reply CardDigest and re-seal",
			mutate: func(env *RemoteReplyEnvelope) {
				env.Reply.CardDigest = ""
				if err := ComputeReplyDigests(baseInv, &env.Reply); err != nil {
					t.Fatal(err)
				}
				env.Signature = ed25519.Sign(peerID.Signing, canonicalRemoteReplyBytes(*env))
			},
			wantErr: ErrDigestMismatch,
		},
		{
			name: "strip both CardDigests and re-seal",
			mutate: func(env *RemoteReplyEnvelope) {
				env.CardDigest = ""
				env.Reply.CardDigest = ""
				if err := ComputeReplyDigests(baseInv, &env.Reply); err != nil {
					t.Fatal(err)
				}
				env.Signature = ed25519.Sign(peerID.Signing, canonicalRemoteReplyBytes(*env))
			},
			wantErr: ErrInvalidRemotePeer,
		},
		{
			name: "wrong CardDigest and re-seal",
			mutate: func(env *RemoteReplyEnvelope) {
				env.CardDigest = "wrong-digest"
				env.Reply.CardDigest = "wrong-digest"
				if err := ComputeReplyDigests(baseInv, &env.Reply); err != nil {
					t.Fatal(err)
				}
				env.Signature = ed25519.Sign(peerID.Signing, canonicalRemoteReplyBytes(*env))
			},
			wantErr: ErrInvalidRemotePeer,
		},
	}
	for _, tc := range pinCases {
		mutTransport := &fakeRemoteTransport{
			fn: func(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error) {
				env, err := transport.InvokeRemote(ctx, req)
				if err != nil {
					return env, err
				}
				tc.mutate(&env)
				return env, nil
			},
		}
		pinned, err := NewComlinkRemoteAdapter(ComlinkRemoteConfig{
			ModelID:            "m-comlink",
			Provider:           "provider-comlink",
			CardDigest:         cardDig,
			ExpectedCredential: peerCred,
			ComlinkMotherRoots: auth.roots,
			Transport:          mutTransport,
			Clock:              func() time.Time { return now },
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pinned.Invoke(context.Background(), baseInv); !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: Invoke err = %v, want %v", tc.name, err, tc.wantErr)
		}
	}
}

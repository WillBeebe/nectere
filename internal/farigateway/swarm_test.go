//go:build !google3

package farigateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/server"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type swarmFixture struct {
	receive  Receiver
	manager  *swarm.Manager
	swarmID  string
	senderID string
	peerCall func(context.Context, map[string]any) (*swarm.FariResponse, error)
	revoke   func()
}

// Both workers use their own member-scoped credentials. The gateway talks
// to the actual HTTP daemon and the peer calls its nex_fari executor.
func newSwarmFixture(t *testing.T) swarmFixture {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mgr.Close)
	const key = "local-swarm-gateway-test-key-0123456789"
	issuer, err := execauth.NewIssuer(key)
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetExecAuthIssuer(issuer)
	snap, err := mgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title: "Fari gateway", GoalPurpose: "Test signed conversations", CoordinatorConvID: "conv-fari-test",
	})
	if err != nil {
		t.Fatal(err)
	}
	spawn := func(name string) *swarm.MemberRecord {
		t.Helper()
		member, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: "conv-fari-test", Name: name, Role: swarm.RoleWorker, Brief: name,
		})
		if err != nil {
			t.Fatal(err)
		}
		return member
	}
	sender, peer := spawn("gateway"), spawn("reader")
	mint := func(member *swarm.MemberRecord) (string, execauth.Claims) {
		t.Helper()
		token, claims, err := issuer.Mint(execauth.MintRequest{
			SwarmID: snap.SwarmID, MemberName: member.Name, Role: member.Role,
			PublicID: member.PublicID, ConversationID: member.ConversationID, Generation: member.ExecTokenGeneration,
		})
		if err != nil {
			t.Fatal(err)
		}
		return token, claims
	}
	token, claims := mint(sender)
	peerToken, _ := mint(peer)
	t.Setenv(execauth.EnvExecToken, token)
	exec := &mcp.Executor{Swarms: mgr, Token: "test-sidecar-token", HMACKey: key, ExecAuth: issuer}
	srv := server.New(server.Config{DataDir: dir, Token: exec.Token, HMACKey: key, Swarms: mgr, MCP: exec})
	t.Cleanup(srv.Close)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	config := SwarmConfig{SidecarURL: ts.URL, SwarmID: snap.SwarmID, Peer: peer.Name}
	receive, err := config.Receiver()
	if err != nil {
		t.Fatal(err)
	}
	return swarmFixture{
		manager: mgr, swarmID: snap.SwarmID,
		receive: receive, senderID: sender.PublicID,
		revoke: func() { issuer.RevokeToken(claims.TokenID, time.Unix(claims.ExpiresAt, 0)) },
		peerCall: func(ctx context.Context, args map[string]any) (*swarm.FariResponse, error) {
			args["swarm_id"], args["peer"] = snap.SwarmID, sender.Name
			args[activeconv.CallerExecTokenField] = peerToken
			out := exec.Execute(ctx, "nex_fari", args)
			res, ok := out.StructuredContent.(*swarm.FariResponse)
			if !ok || out.IsError {
				return nil, errors.New("peer nex_fari call failed")
			}
			return res, nil
		},
	}
}

// liveSwarmReceiver opts just this test swarm into private recording. Compare
// both directions with the independently verified receipts at the peer.
func liveSwarmReceiver(t *testing.T, want []uint16) (Receiver, func()) {
	t.Helper()
	f := newSwarmFixture(t)
	recorder := farirecord.New(t.TempDir())
	recorder.SetPolicy(func(id string, private bool) bool { return id == f.swarmID && private })
	f.manager.SetFariRecorder(recorder)
	t.Cleanup(func() { f.manager.SetFariRecorder(nil) })
	key, salt := make([]byte, 32), make([]byte, 16)
	rand.Read(key)
	rand.Read(salt)
	check(t, recorder.Start(f.swarmID, key, salt))
	var sent, reply swarm.FariFrame
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(25 * time.Millisecond):
			}
			in, err := f.peerCall(ctx, map[string]any{"action": "read"})
			if err != nil {
				if ctx.Err() == nil {
					t.Error(err)
				}
				return
			}
			if len(in.Frames) == 0 {
				continue
			}
			sent = in.Frames[0]
			if len(in.Frames) != 1 || sent.Sender != f.senderID || sent.Kind != "say" || !slices.Equal(sent.Tokens, want) {
				t.Error("unexpected message at the Nectere peer")
				return
			}
			resp, err := f.peerCall(ctx, map[string]any{
				"action": "send", "kind": "refer", "reply_to": sent.ID, "text": "Verified by Nectere",
			})
			if err != nil || len(resp.Frames) != 1 {
				t.Error("missing peer reply receipt")
				return
			}
			reply = resp.Frames[0]
			return
		}
	}()
	return f.receive, func() {
		t.Helper()
		<-done
		recorder.Stop(f.swarmID)
		frames, more, err := recorder.Read(f.swarmID, key, 0)
		check(t, err)
		count, root, err := recorder.Verify(f.swarmID, key)
		check(t, err)
		if more || count != 2 || len(frames) != 2 || frames[1].Hash != root ||
			frames[0].From != "gateway" || frames[0].To != "reader" ||
			frames[1].From != "reader" || frames[1].To != "gateway" || reply.ReplyTo != sent.ID ||
			!slices.Equal(frames[1].Tokens, encodeText("Verified by Nectere")) {
			t.Fatal("expected one recorded gateway request and its verified reply")
		}
		for i, verified := range []swarm.FariFrame{sent, reply} {
			got := frames[i]
			if got.Op != "nex_fari" || got.Kind != verified.Kind || got.ID != verified.ID ||
				got.Root != verified.Root || !slices.Equal(got.Tokens, verified.Tokens) {
				t.Fatalf("recorded turn %d differs from peer receipt", i)
			}
		}
	}
}

func TestSwarmReceiverLivePeer(t *testing.T) {
	receiver, verify := liveSwarmReceiver(t, encodeText("Hello, Comlink!"))
	c := clientAt(t, runPair(t, receiver, nil))
	ready := c.expect(t, openMsg("text"), "ready")
	c.expect(t, part("Hello, "), "part")
	c.expect(t, part("Comlink!"), "part")
	end := c.expect(t, message{Type: "end"}, "end")
	reply := c.expect(t, message{}, "reply")
	if reply.Text != "Verified by Nectere" || reply.Call != ready.Call || reply.ReplyTo != end.ID {
		t.Fatal("unexpected peer response")
	}
	verify()
}

func TestSwarmReceiverRecordsLiteralTokens(t *testing.T) {
	receiver, verify := liveSwarmReceiver(t, []uint16{42, 0, 65535})
	c := clientAt(t, runPair(t, receiver, nil))
	c.expect(t, openMsg("tokens"), "ready")
	c.expect(t, part("<42><0><65535>"), "part")
	c.expect(t, message{Type: "end"}, "end")
	c.expect(t, message{}, "reply")
	verify()
}

func TestSwarmReceiverVerifiedReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	f := newSwarmFixture(t)
	peerCall := func(req map[string]any) *swarm.FariResponse {
		t.Helper()
		res, err := f.peerCall(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	cursor := 0
	for _, req := range []Request{
		{Format: "text", Tokens: encodeText("Which boundary is inclusive? 🐋")},
		{Format: "tokens", Tokens: slices.Repeat([]uint16{0, 65535, 97}, 3000)},
	} {
		type result struct {
			text string
			err  error
		}
		done := make(chan result, 1)
		go func() {
			text, err := f.receive.Deliver(ctx, req)
			done <- result{text, err}
		}()
		var sent swarm.FariFrame
		for sent.ID == "" {
			for _, frame := range peerCall(map[string]any{"action": "read", "after_seq": cursor}).Frames {
				cursor = frame.Seq
				if frame.Sender == f.senderID && (frame.Kind == "say" || frame.Kind == "end") {
					sent = frame
				}
			}
			select {
			case r := <-done:
				t.Fatalf("receiver returned before peer response: %+v", r)
			case <-time.After(10 * time.Millisecond):
			}
		}
		if !slices.Equal(sent.Tokens, req.Tokens) {
			t.Fatal("message changed across the bridge")
		}
		// A later message in the same signed conversation is not sufficient.
		peerCall(map[string]any{"action": "send", "kind": "say", "text": "unrelated"})
		const answer = "The upper boundary is exclusive."
		switch req.Format {
		case "text":
			peerCall(map[string]any{"action": "send", "kind": "refer", "reply_to": sent.ID, "text": answer})
		case "tokens":
			first := peerCall(map[string]any{"action": "send", "kind": "part", "reply_to": sent.ID, "text": answer[:10]})
			peerCall(map[string]any{"action": "send", "kind": "end", "reply_to": first.Frames[0].ID, "text": answer[10:]})
		}
		r := <-done
		if r.err != nil || r.text != answer {
			t.Fatalf("unexpected response: %+v", r)
		}
	}
	f.revoke()
	if _, err := f.receive.Deliver(ctx, Request{Format: "text", Tokens: encodeText("revoked")}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("revoked token: %v", err)
	}
}

func TestSwarmReceiverPinsRouteAndScopes(t *testing.T) {
	t.Setenv(execauth.EnvExecToken, "daemon-token")
	c := SwarmConfig{SidecarURL: "http://127.0.0.1:3000", SwarmID: "test", Peer: "worker"}
	if _, err := c.Receiver(); err == nil {
		t.Fatal("accepted daemon token")
	}
	t.Setenv(execauth.EnvExecToken, "nexexec1.example.test")
	for _, raw := range []string{"http://host:3000", "http://127.0.0.1:3000/mcp", "http://user@127.0.0.1:80", "http://127.0.0.1:3000?arg=value"} {
		c.SidecarURL = raw
		if _, err := c.Receiver(); err == nil {
			t.Errorf("accepted invalid sidecar %s", raw)
		}
	}
	received := make(chan struct{}, 1)
	pending := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/mcp/call" || r.Header.Get("Authorization") != "Bearer nexexec1.example.test" {
			t.Errorf("invalid sidecar request")
		}
		_, _ = io.Copy(io.Discard, r.Body)
		received <- struct{}{}
		<-r.Context().Done()
	}))
	defer pending.Close()
	c.SidecarURL = pending.URL
	receive, err := c.Receiver()
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range []Request{{}, {Tokens: make([]uint16, fari.MaxStreamTokensV1+1)}} {
		if _, err := receive.Deliver(t.Context(), req); err == nil {
			t.Fatal("accepted invalid input length")
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := Request{Format: "text", Tokens: encodeText("query")}
	done := make(chan error, 1)
	go func() {
		_, err := receive.Deliver(ctx, req)
		done <- err
	}()
	select {
	case <-received:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	queued, cancelQueued := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelQueued()
	if _, err := receive.Deliver(queued, req); !errors.Is(err, context.DeadlineExceeded) || len(received) != 0 {
		t.Fatalf("second caller bypassed pending turn: %v", err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRevokedSenderStopsHandshake(t *testing.T) {
	f := newSwarmFixture(t)
	check(t, f.receive.Ready(t.Context()))
	f.revoke()
	socket := runPair(t, f.receive, nil)
	clientAt(t, socket).expect(t, openMsg("text"), "error")
}

func TestSwarmReceiverLongPollAvoidsPollingChurn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := newSwarmFixture(t)

	// Wrap the real sidecar HTTP server with a counting proxy to verify that
	// waiting for a delayed reply issues a single wait_seconds long-poll read.
	orig := f.receive.(*swarmSidecar)
	targetURL := orig.SidecarURL
	var readCalls atomic.Int32
	var sawWaitSeconds atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if json.Unmarshal(body, &req) == nil && req.Name == "nex_fari" && req.Arguments["action"] == "read" {
			readCalls.Add(1)
			if ws, ok := req.Arguments["wait_seconds"].(float64); ok && ws >= 1 {
				sawWaitSeconds.Store(true)
			}
		}
		fwd, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL+r.URL.RequestURI(), bytes.NewReader(body))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		fwd.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(fwd)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxy.Close()
	orig.SidecarURL = proxy.URL

	type result struct {
		text string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		text, err := f.receive.Deliver(ctx, Request{Format: "text", Tokens: encodeText("long poll check")})
		done <- result{text, err}
	}()

	// Wait until the gateway sends its utterance, then pause 200ms before replying.
	// With 250ms polling this would take multiple reads; with wait_seconds it takes 1.
	var sent swarm.FariFrame
	for sent.ID == "" {
		res, err := f.peerCall(ctx, map[string]any{"action": "read", "wait_seconds": 2})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Frames) > 0 {
			sent = res.Frames[0]
		}
	}
	time.Sleep(200 * time.Millisecond)
	repliedAt := time.Now()
	if _, err := f.peerCall(ctx, map[string]any{
		"action": "send", "kind": "refer", "reply_to": sent.ID, "text": "instant wake",
	}); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil || got.text != "instant wake" {
		t.Fatalf("unexpected deliver result: %+v", got)
	}
	if !sawWaitSeconds.Load() {
		t.Fatal("gateway did not pass wait_seconds on nex_fari read")
	}
	if reads := readCalls.Load(); reads != 1 {
		t.Fatalf("expected 1 long-poll read call, got %d", reads)
	}
	if wake := time.Since(repliedAt); wake > 500*time.Millisecond {
		t.Fatalf("long-poll gateway woke slowly: %v", wake)
	}
}

func TestSwarmWaitWindowReductionAndSpinBackoff(t *testing.T) {
	f := newSwarmFixture(t)
	s := f.receive.(*swarmSidecar)

	// Default wait progression stays well below legacy 10s hold (3s -> 5s).
	if w := s.waitWindowSec(t.Context(), initialPushWaitSec); w != 3 {
		t.Fatalf("expected initial push-wait 3s (<10s), got %d", w)
	}
	if w := s.waitWindowSec(t.Context(), maxPushWaitSec); w != 5 {
		t.Fatalf("expected steady push-wait 5s (<10s), got %d", w)
	}
	shortCtx, cancelShort := context.WithTimeout(t.Context(), 1500*time.Millisecond)
	defer cancelShort()
	if w := s.waitWindowSec(shortCtx, maxPushWaitSec); w < 1 || w > 2 {
		t.Fatalf("expected deadline-clamped wait window in [1,2], got %d", w)
	}

	// Simulate an immediate-return server that ignores wait_seconds (0ms empty replies)
	// and verify backoff caps poll churn instead of spinning tight at 100% CPU.
	var fastReads atomic.Int32
	var (
		mu       sync.Mutex
		waitVals []float64
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Arguments map[string]any `json:"arguments"`
		}
		_ = json.Unmarshal(body, &req)
		switch req.Arguments["action"] {
		case "send":
			toks := encodeText("hi")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"structuredContent": map[string]any{
					"peer":  s.Peer,
					"count": 1,
					"frames": []map[string]any{{
						"id": "m1", "sender": "self", "kind": "say",
						"tokens": toks, "seq": 1, "root": "r1",
					}},
				},
			})
		case "read":
			fastReads.Add(1)
			if ws, ok := req.Arguments["wait_seconds"].(float64); ok {
				mu.Lock()
				waitVals = append(waitVals, ws)
				mu.Unlock()
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"structuredContent": map[string]any{
					"peer": s.Peer, "count": 1, "frames": []any{},
				},
			})
		}
	}))
	defer srv.Close()
	s.SidecarURL = srv.URL

	pollCtx, cancelPoll := context.WithTimeout(t.Context(), 220*time.Millisecond)
	defer cancelPoll()
	_, err := s.Deliver(pollCtx, Request{Format: "text", Tokens: encodeText("hi")})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded on empty server, got %v", err)
	}
	if n := fastReads.Load(); n < 1 || n > 6 {
		t.Fatalf("expected bounded spin-backoff read count in 220ms (1..6), got %d", n)
	}
	mu.Lock()
	snapshot := slices.Clone(waitVals)
	mu.Unlock()
	for _, ws := range snapshot {
		if ws < 1 || ws >= 10 {
			t.Fatalf("expected adaptive wait_seconds in [1, 10), got %v", ws)
		}
	}
}

func TestGatewayFramingValidationAndTokenizer(t *testing.T) {
	if m, err := parseMessage([]byte(`{"type":"open","protocol":"` + fari.ProtocolV1 + `","model":"test","format":"text"}`)); err != nil || !m.validOpen() {
		t.Fatalf("valid open rejected: %+v err=%v", m, err)
	}
	for _, bad := range []string{
		`{"type":"open","unknown":1}`,
		`{"type":"open"}{"type":"end"}`,
		string([]byte{0xff, 0xfe}),
	} {
		if _, err := parseMessage([]byte(bad)); err == nil {
			t.Fatalf("expected parseMessage failure on %q", bad)
		}
	}
	var p tokenizer
	p.numeric = true
	toks, err := p.feed("<12> <345><65535>")
	if err != nil || p.finish() != nil || !slices.Equal(toks, []uint16{12, 345, 65535}) {
		t.Fatalf("unexpected numeric tokens %v err=%v finish=%v", toks, err, p.finish())
	}
	txt := "hello \n world"
	dec, err := decodeText(encodeText(txt))
	if err != nil || dec != txt {
		t.Fatalf("text roundtrip mismatch: %q err=%v", dec, err)
	}
}

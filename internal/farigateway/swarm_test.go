//go:build !google3

package farigateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
	"github.com/WillBeebe/nectere/internal/mcp"
	"github.com/WillBeebe/nectere/internal/server"
	"github.com/WillBeebe/nectere/internal/swarm"
)

type swarmFixture struct {
	receive  Receiver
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

// liveSwarmReceiver is the actual gateway receiver with a single test peer
// that only answers the one expected request from the Ada integration test.
func liveSwarmReceiver(t *testing.T) Receiver {
	t.Helper()
	f := newSwarmFixture(t)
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
			msg := in.Frames[0]
			if len(in.Frames) != 1 || msg.Sender != f.senderID || msg.Kind != "say" || msg.Text != "Hello, Comlink!" {
				t.Error("unexpected message at the Nectere peer")
				return
			}
			if _, err := f.peerCall(ctx, map[string]any{
				"action": "send", "kind": "refer", "reply_to": msg.ID, "text": "Verified by Nectere",
			}); err != nil {
				t.Error(err)
			}
			return
		}
	}()
	return f.receive
}

func TestSwarmReceiverLivePeer(t *testing.T) {
	c := clientAt(t, runPair(t, liveSwarmReceiver(t), nil))
	ready := c.expect(t, openMsg("text"), "ready")
	c.expect(t, part("Hello, "), "part")
	c.expect(t, part("Comlink!"), "part")
	end := c.expect(t, message{Type: "end"}, "end")
	reply := c.expect(t, message{}, "reply")
	if reply.Text != "Verified by Nectere" || reply.Call != ready.Call || reply.ReplyTo != end.ID {
		t.Fatalf("unexpected peer response: %+v", reply)
	}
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

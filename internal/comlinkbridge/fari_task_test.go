package comlinkbridge

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestFariDispatchedWorkerAndReviewer(t *testing.T) {
	if !link.Available {
		t.Skip("requires in-memory Comlink")
	}
	isolateComlinkEnv(t)
	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan struct{})
	makePeer := func(name, result string) *remoteCodingMockLS {
		return newRemoteCodingMockLS(name, func(run context.Context, _ string, _ lsclient.StartCascadeParams, _ lsclient.SendMessageParams) string {
			select {
			case <-run.Done():
			case <-ctx.Done():
			case <-done:
			}
			return result
		})
	}
	worker := makePeer("worker", `{"summary":"done","outcome":"completed","content":"output"}`)
	verifier := makePeer("review", `{"dissent":false,"assessment":"verified"}`)
	r := setupRemoteCodingRig(t, "", "", worker, verifier)
	snap := r.initAndClaim(t, ctx, "home", "Native Fari", "Test communication", nil, "exchange", "deliver output", nil, 0, "block_fast", true)
	sid := snap.SwarmID
	exercise := func(name string, ls *remoteCodingMockLS, b *Bridge, mgr *swarm.Manager, review bool) {
		t.Helper()
		cid := mustRecv(t, ls.sentCh, 6*time.Second, "dispatched prompt")
		s, ok := r.parentBridge.Federation.FariSession(sid, name)
		check(t, ok && s.ConvID == cid && s.Review == review && s.Generation == 1 && s.TaskName == "exchange", "missing active session for %s: %+v", name, s)
		ls.mu.Lock()
		tags, prompt := ls.starts[0].Tags, ls.sends[0].Prompt
		ls.mu.Unlock()
		var scope string
		for _, tag := range tags {
			if strings.HasPrefix(tag, "fari-task:") {
				scope = strings.TrimPrefix(tag, "fari-task:")
			}
		}
		check(t, strings.Contains(prompt, "Private Comlink conversation enabled") && scope != "" && mgr.FariTaskToken(scope) != "", "missing task scope or prompt")
		f := b.Federation
		if _, ok, _ := f.TaskFari(ctx, sid, cid, swarm.FariRequest{Action: "inbox"}); ok {
			t.Fatal("unauthenticated cascade accepted")
		}
		token := mgr.FariTaskToken(scope)
		claims, err := mgr.ExecAuthIssuer().Verify(token)
		must(t, err)
		ctx, bound, valid := mgr.FariTaskContext(ctx, claims)
		check(t, valid && bound == cid, "wrong bound caller")
		exec := mcp.Executor{Swarms: mgr, Host: "codex"}
		turn := exec.Execute(ctx, "nex_fari", map[string]any{
			activeconv.CallerExecTokenField: token, "swarm_id": sid, "action": "send", "peer": "coordinator", "kind": "say", "text": "private exchange",
		})
		check(t, !turn.IsError, "scoped MCP task failed: %v", turn.Content)
		res := turn.StructuredContent.(*swarm.FariResponse)
		if _, ok, err := f.TaskFari(ctx, "other", cid, swarm.FariRequest{Action: "inbox"}); !ok || err == nil {
			t.Fatal("wrong swarm accepted")
		}
		if _, ok, _ := f.TaskFari(ctx, sid, "other", swarm.FariRequest{Action: "inbox"}); ok {
			t.Fatal("wrong cascade accepted")
		}
		check(t, len(res.Frames) == 1 && res.Frames[0].Sender == s.PublicID, "wrong Fari author")
		got, err := r.parentMgr.Fari(ctx, sid, "home", swarm.FariRequest{Action: "read", Peer: name})
		must(t, err)
		check(t, len(got.Frames) == 1 && got.Frames[0].ID == res.Frames[0].ID, "host saw wrong task message")
		reply, err := r.parentMgr.Fari(ctx, sid, "home", swarm.FariRequest{Action: "send", Peer: name, Kind: "say", Tokens: []uint16{0, 65535}})
		must(t, err)
		check(t, mustRecv(t, ls.sentCh, 4*time.Second, "task wake") == cid, "wrong wake recipient")
		got, _, err = f.TaskFari(ctx, sid, cid, swarm.FariRequest{Action: "read", Peer: "coordinator"})
		must(t, err)
		check(t, len(got.Frames) == 2 && got.Frames[1].ID == reply.Frames[0].ID && got.Frames[1].Tokens[1] == 65535, "reply mismatch")
		f.mu.lockInternal()
		l := activeFariLink(f.circuits[r.parentNum])
		f.mu.unlockInternal()
		fake := s
		fake.Peer = r.parentNum
		if _, err := f.taskFariRPC(ctx, l, fake, "open", nil); err == nil {
			t.Fatal("dispatch reused")
		}
		fake.Generation++
		if _, err := f.taskFariRPC(ctx, l, fake, "call", []byte(`{"action":"inbox"}`)); err == nil {
			t.Fatal("wrong generation accepted")
		}
		select {
		case done <- struct{}{}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		waitUntil(t, 4*time.Second, "retired task, closed grant", func() bool {
			_, ok := r.parentBridge.Federation.FariSession(sid, name)
			return !ok && mgr.FariTaskToken(scope) == ""
		})
		if _, ok, _ := f.TaskFari(ctx, sid, cid, swarm.FariRequest{Action: "inbox"}); ok {
			t.Fatal("retired task still routed")
		}
		if _, err := r.parentMgr.RemoteFari(ctx, s, swarm.FariRequest{Action: "inbox"}); err == nil {
			t.Fatal("retired member still active")
		}
	}
	exercise("rem-worker", worker, r.workerBridge, r.workerMgr, false)
	exercise("rem-verifier", verifier, r.verifierBridge, r.verifierMgr, true)
}

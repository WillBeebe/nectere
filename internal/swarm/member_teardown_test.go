package swarm

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
)

type gatedMemberRemoval struct {
	workspace.Worktrees
	started, release  chan struct{}
	once, releaseOnce sync.Once
	calls             atomic.Int32
}

func (w *gatedMemberRemoval) Remove(context.Context, string, string, string, bool) (*worktree.Status, error) {
	w.calls.Add(1)
	w.once.Do(func() { close(w.started) })
	<-w.release
	return &worktree.Status{}, nil
}
func (w *gatedMemberRemoval) unblock() { w.releaseOnce.Do(func() { close(w.release) }) }
func installGatedMemberRemoval(t *testing.T, h *testHarness) *gatedMemberRemoval {
	t.Helper()
	stopSurgeryFixtureBackground(t, h.mgr)
	h.mgr.wsBus.close()
	gate := &gatedMemberRemoval{Worktrees: h.mgr.wt, started: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(gate.unblock)
	bridge := workspaceBridge{manager: h.mgr}
	h.mgr.wsBus = &workspaceBus{workspace.NewCoordinator(h.mgr.pluginDataDir, h.mgr.nowForLineage, h.mgr.pathIndex, gate, bridge, bridge, bridge, bridge, bridge)}
	return gate
}
func waitTeardownStart(t *testing.T, gate *gatedMemberRemoval) {
	t.Helper()
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("teardown did not start worktree removal")
	}
}

type memberKillOutcome struct {
	single *KillMemberResult
	batch  *KillMembersBatchResult
	err    error
}

func launchMemberTeardown(h *testHarness, f *swarmFixture, mode string) <-chan memberKillOutcome {
	done := make(chan memberKillOutcome, 1)
	go func() {
		if mode == "single" {
			r, e := h.mgr.KillMember(h.ctx, f.id, f.coordConv, "worker", true)
			done <- memberKillOutcome{single: r, err: e}
		} else {
			r, e := h.mgr.KillMembersBatch(h.ctx, KillMembersBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, Names: []string{"worker"}, Force: true})
			done <- memberKillOutcome{batch: r, err: e}
		}
	}()
	return done
}
func awaitMemberTeardown(t *testing.T, done <-chan memberKillOutcome) memberKillOutcome {
	t.Helper()
	select {
	case out := <-done:
		return out
	case <-time.After(5 * time.Second):
		t.Fatal("teardown did not finish")
		return memberKillOutcome{}
	}
}

func TestMemberTeardownSerializesDuplicateKillAndRespawn(t *testing.T) {
	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("coord-teardown-"+mode, "Teardown fence", "Serialize teardown before name reuse")
			issuerKey := strings.Repeat("teardown-generation-key-", 2)
			freshIssuer := func() *execauth.Issuer {
				iss, err := execauth.NewIssuer(issuerKey)
				noErr(t, err, "new issuer")
				h.mgr.SetExecAuthIssuer(iss)
				return iss
			}
			iss := freshIssuer()
			f.spawn("worker", RoleWorker, "", func(r *SpawnMemberRequest) { r.Transport = TransportExec; r.StartParked = true })
			live := f.live()
			live.mu.Lock()
			mutateMemberForTest(live, "worker", func(member *MemberRecord) {
				member.Worktree = &worktree.Info{Path: "/old/member", RepoRoot: "/old/repo"}
			})
			mutateMemberForTest(live, "worker", func(member *MemberRecord) { member.ExecTokenGeneration = 40 })
			live.mu.Unlock()
			oldEnv, err := h.mgr.RotateExecToken(f.id, "worker", time.Hour)
			noErr(t, err, "persist prior generation")
			oldClaims, err := iss.Verify(oldEnv.ExecToken)
			noErr(t, err, "old token before kill")
			gate := installGatedMemberRemoval(t, h)
			done := launchMemberTeardown(h, f, mode)
			waitTeardownStart(t, gate)
			_, err = h.mgr.KillMember(h.ctx, f.id, f.coordConv, "worker", true)
			wantErr(t, err, "teardown already in progress")
			batch, err := h.mgr.KillMembersBatch(h.ctx, KillMembersBatchRequest{SwarmID: f.id, CallerConvID: f.coordConv, Names: []string{"worker"}, Force: true})
			noErr(t, err, "duplicate batch")
			if len(batch.Killed) != 0 || len(batch.Errors) != 1 || !strings.Contains(batch.Errors[0], "teardown already in progress") {
				t.Fatalf("duplicate batch=%+v", batch)
			}
			_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "worker", Role: RoleWorker, Transport: TransportExec, StartParked: true, Brief: "replacement"})
			wantErr(t, err, "teardown already in progress")
			if gate.calls.Load() != 1 {
				t.Fatalf("duplicate cleanup reached external removal: %d", gate.calls.Load())
			}
			gate.unblock()
			out := awaitMemberTeardown(t, done)
			noErr(t, out.err, "initial teardown")
			if out.batch != nil && len(out.batch.Errors) != 0 {
				t.Fatalf("batch errors: %v", out.batch.Errors)
			}
			live.mu.RLock()
			remaining := live.aggregate.EnrollmentReservations()
			live.mu.RUnlock()
			if remaining != 0 {
				t.Fatal("teardown reservation leaked")
			}
			if _, err := iss.Verify(oldEnv.ExecToken); !errors.Is(err, execauth.ErrTokenRevoked) {
				t.Fatalf("killed enrollment token survived: %v", err)
			}
			freshIssuer() // no issuer generation/revocation memory; retain persisted member floor
			successor := f.spawn("worker", RoleWorker, "", func(r *SpawnMemberRequest) { r.Transport = TransportExec; r.StartParked = true })
			if successor.State == MemberStateKilled {
				t.Fatal("replacement killed")
			}
			env, ok := h.mgr.ExecAuthEnvelope(f.id, "worker")
			if !ok {
				t.Fatal("replacement envelope missing")
			}
			_, err = h.mgr.ExecAuthIssuer().Verify(env.ExecToken)
			noErr(t, err, "replacement token")
			if successor.ExecTokenGeneration <= oldClaims.Generation {
				t.Fatal("replacement reused prior token generation")
			}
			iss = freshIssuer() // authenticate old signed bytes after another issuer restart
			claims, err := iss.Verify(oldEnv.ExecToken)
			noErr(t, err, "old token signature after restart")
			if _, err = h.mgr.VerifyExecMemberBinding(claims); !errors.Is(err, execauth.ErrTokenRevoked) {
				t.Fatalf("persisted successor did not reject old enrollment after restart: %v", err)
			}
			_, err = iss.Verify(env.ExecToken)
			noErr(t, err, "successor token after issuer restart")
		})
	}
}

func TestMemberTeardownRejectsDelayedOutcomeForReplacementIdentity(t *testing.T) {
	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("coord-delayed-kill-"+mode, "Delayed kill", "Do not install old identity cleanup")
			original := f.spawn("worker", RoleVerifier, "", func(r *SpawnMemberRequest) { r.Transport = TransportExec; r.StartParked = true })
			live := f.live()
			live.mu.Lock()
			mutateMemberForTest(live, "worker", func(member *MemberRecord) {
				member.Worktree = &worktree.Info{Path: "/old/member", RepoRoot: "/old/repo"}
			})
			live.mu.Unlock()
			gate := installGatedMemberRemoval(t, h)
			done := launchMemberTeardown(h, f, mode)
			waitTeardownStart(t, gate)
			// Simulate a replacement installed by another aggregate publisher. Even with
			// the same synthetic conversation and vault key, this is a different member.
			live.mu.Lock()
			replacement := mutateMemberForTest(live, "worker", func(member *MemberRecord) {
				member.CreatedAt = member.CreatedAt.Add(time.Second)
				member.Worktree = nil
			})
			seq := live.aggregate.BoardSeq()
			live.mu.Unlock()
			env, err := h.mgr.RotateExecToken(f.id, "worker", time.Hour)
			noErr(t, err, "replacement token rotation")
			beforeCount := live.treeTracker.UniqueMemberCount()
			gate.unblock()
			out := awaitMemberTeardown(t, done)
			if mode == "single" {
				wantErr(t, out.err, "changed while teardown")
			} else {
				noErr(t, out.err, "batch result")
				if len(out.batch.Killed) != 0 || len(out.batch.Errors) != 1 {
					t.Fatalf("stale batch=%+v", out.batch)
				}
			}
			live.mu.RLock()
			current := live.aggregate.Member("worker")
			same := current.CreatedAt.Equal(replacement.CreatedAt) && current.ConversationID == replacement.ConversationID && current.PublicID == replacement.PublicID && current.Worktree == nil && current.State != MemberStateKilled
			afterSeq, held := live.aggregate.BoardSeq(), live.aggregate.EnrollmentReservations()
			live.mu.RUnlock()
			if !same || afterSeq != seq || held != 0 {
				t.Fatal("delayed kill changed replacement, board, or reservation")
			}
			if live.treeTracker.UniqueMemberCount() != beforeCount || len(h.mgr.MembershipsForConversation(original.ConversationID)) == 0 {
				t.Fatal("delayed cleanup detached replacement resources")
			}
			_, err = h.mgr.ExecAuthIssuer().Verify(env.ExecToken)
			noErr(t, err, "replacement token survived old cleanup")
		})
	}
}

// Exec + inherited workspace performs no context-dependent host I/O before the
// existing precommit gate. Observing Done marks evaluation of that gate's select.
type spawnCommitObservationContext struct {
	context.Context
	reached chan struct{}
	once    sync.Once
}

func (c *spawnCommitObservationContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.reached) })
	return c.Context.Done()
}

func TestMemberTeardownConcurrentReplacementEnrollment(t *testing.T) {
	for _, loserMode := range []string{"duplicate", "canceled"} {
		t.Run(loserMode, func(t *testing.T) {
			h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
			f := h.initSwarm("coord-enrollment-"+loserMode, "Concurrent enrollment", "Only the published member gains credentials")
			stopSurgeryFixtureBackground(t, h.mgr)
			f.spawn("worker", RoleWorker, "", func(r *SpawnMemberRequest) { r.Transport = TransportExec; r.StartParked = true })
			_, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, "worker", true)
			noErr(t, err, "kill predecessor")
			req := SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: "worker", Role: RoleWorker, Transport: TransportExec, StartParked: true, Brief: "replacement"}
			type outcome struct {
				member *MemberRecord
				err    error
			}
			start := func() (chan struct{}, context.CancelFunc, <-chan outcome) {
				base, cancel := context.WithCancel(h.ctx)
				t.Cleanup(cancel)
				observed := &spawnCommitObservationContext{Context: base, reached: make(chan struct{})}
				gate := make(chan struct{})
				done := make(chan outcome, 1)
				go func() {
					member, err := h.mgr.spawnMemberInternalWithGate(observed, req, false, nil, nil, gate)
					done <- outcome{member: member, err: err}
				}()
				select {
				case <-observed.reached:
				case result := <-done:
					t.Fatalf("spawn returned before commit gate: %v", result.err)
				case <-time.After(5 * time.Second):
					t.Fatal("spawn did not reach commit gate")
				}
				return gate, cancel, done
			}
			winnerGate, _, winnerDone := start()
			loserGate, cancelLoser, loserDone := start()
			if _, ok := h.mgr.ExecAuthEnvelope(f.id, "worker"); ok {
				t.Fatal("unpublished replacement changed credential authority")
			}
			close(winnerGate)
			var winner outcome
			select {
			case winner = <-winnerDone:
			case <-time.After(5 * time.Second):
				t.Fatal("winning enrollment did not finish")
			}
			noErr(t, winner.err, "winning enrollment")
			env, ok := h.mgr.ExecAuthEnvelope(f.id, "worker")
			if !ok {
				t.Fatal("winning envelope missing")
			}
			if loserMode == "duplicate" {
				close(loserGate)
			} else {
				cancelLoser()
			}
			select {
			case loser := <-loserDone:
				if loserMode == "duplicate" {
					wantErr(t, loser.err, "already exists")
				} else if !errors.Is(loser.err, context.Canceled) {
					t.Fatalf("canceled loser error = %v", loser.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("losing enrollment did not finish")
			}
			cached, ok := h.mgr.ExecAuthEnvelope(f.id, "worker")
			if !ok || cached.ExecToken != env.ExecToken {
				t.Fatal("losing enrollment changed winner's cached envelope")
			}
			claims, err := h.mgr.ExecAuthIssuer().Verify(env.ExecToken)
			noErr(t, err, "winner token after loser exits")
			if claims.TokenID != winner.member.ExecTokenID {
				t.Fatal("published member does not own winning token")
			}
			_, err = h.mgr.VerifyExecMemberBinding(claims)
			noErr(t, err, "winner binding after loser exits")
		})
	}
}

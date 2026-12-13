package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

type stubRemoteControlBridge struct{}

func (stubRemoteControlBridge) ListRemoteSwarms(context.Context, string, RemoteSwarmListRequest) (RemoteSwarmListResult, error) {
	return RemoteSwarmListResult{}, nil
}

func (stubRemoteControlBridge) InitRemoteSwarm(context.Context, string, RemoteSwarmInitRequest) (RemoteSwarmInitResult, error) {
	return RemoteSwarmInitResult{}, nil
}

func (stubRemoteControlBridge) JoinRemoteSwarm(context.Context, string, JoinExternalMemberRequest) (JoinExternalMemberResult, error) {
	return JoinExternalMemberResult{}, nil
}

func (stubRemoteControlBridge) CallRemoteSwarmRPC(context.Context, string, RemoteSwarmRPCRequest) (RemoteSwarmRPCResult, error) {
	return RemoteSwarmRPCResult{OK: true}, nil
}

func (stubRemoteControlBridge) WakeRemoteMember(context.Context, string, MemberWakeNotification) error {
	return nil
}

func TestRemoteControlBridgeAttachmentAndRace(t *testing.T) {
	h := newFastHarness(t)
	if got := h.mgr.RemoteControlBridge(); got != nil {
		t.Fatalf("expected nil initial bridge, got %T", got)
	}

	b := stubRemoteControlBridge{}
	h.mgr.SetRemoteControlBridge(b)
	if got := h.mgr.RemoteControlBridge(); got == nil {
		t.Fatal("expected attached RemoteControlBridge")
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range 25 {
				if (idx+j)%2 == 0 {
					h.mgr.SetRemoteControlBridge(stubRemoteControlBridge{})
				} else {
					_ = h.mgr.RemoteControlBridge()
				}
			}
		}(i)
	}
	wg.Wait()

	h.mgr.SetRemoteControlBridge(nil)
	if got := h.mgr.RemoteControlBridge(); got != nil {
		t.Fatalf("expected cleared nil bridge, got %T", got)
	}
}

func TestRemoteControlListSwarmsSummary(t *testing.T) {
	h := newFastHarness(t)
	f1 := h.initSwarm("coord-rc-1", "Active Root", "Coordinate remote work")
	w := f1.spawn("w-root", RoleWorker, "flash-next", parked)
	_ = w
	f1.task("t-parent-child", "Parent delegation task")
	f1.claim("t-parent-child", "w-root")
	child := f1.sprout("w-root", "t-parent-child", "Child Swarm", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Scoped child goal"
	})

	f2 := h.initSwarm("coord-rc-2", "Completed Root", "Short completed task")
	f2.finish(SwarmStatusCompleted, true)

	all := h.mgr.ListSwarmsSummary(RemoteSwarmListRequest{})
	if len(all) != 3 {
		t.Fatalf("ListSwarmsSummary() got %d swarms, want 3", len(all))
	}

	activeOnly := h.mgr.ListSwarmsSummary(RemoteSwarmListRequest{ActiveOnly: true})
	if len(activeOnly) != 2 {
		t.Fatalf("ActiveOnly got %d swarms, want 2", len(activeOnly))
	}
	for _, s := range activeOnly {
		if s.Status != SwarmStatusActive {
			t.Fatalf("unexpected non-active swarm in ActiveOnly: %+v", s)
		}
	}

	completedOnly := h.mgr.ListSwarmsSummary(RemoteSwarmListRequest{StatusFilter: SwarmStatusCompleted})
	if len(completedOnly) != 1 || completedOnly[0].SwarmID != f2.id {
		t.Fatalf("StatusFilter=completed got %+v, want swarm %s", completedOnly, f2.id)
	}

	children := h.mgr.ListSwarmsSummary(RemoteSwarmListRequest{ParentSwarmID: f1.id})
	if len(children) != 1 || children[0].SwarmID != child.id {
		t.Fatalf("ParentSwarmID=%s got %+v, want %s", f1.id, children, child.id)
	}

	limited := h.mgr.ListSwarmsSummary(RemoteSwarmListRequest{Limit: 1})
	if len(limited) != 1 {
		t.Fatalf("Limit=1 got %d, want 1", len(limited))
	}
}

func TestRemoteControlJoinExternalMember_ValidAndSoDAdversarial(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-join", "External Join Swarm", "Verify external member SoD")

	localWorker := f.spawn("w-local", RoleWorker, "pro", parked)
	localWorkerFork := f.spawn("w-local-fork", RoleWorker, "pro", parked, func(r *SpawnMemberRequest) {
		r.ForkFrom = "w-local"
	})
	_ = localWorkerFork
	localVerifier := f.spawn("v-local", RoleVerifier, "pro", parked)
	localDecider := f.spawn("op-decider", RoleOperator, "pro", parked, func(r *SpawnMemberRequest) {
		r.Permissions = []string{PermitAssignWitnesses}
	})
	_ = f.spawn("op-decider-2", RoleOperator, "pro", parked, func(r *SpawnMemberRequest) {
		r.Permissions = []string{PermitAssignWitnesses}
	})

	f.openAccord("gate-decider", "Choose deployment strategy", []string{"op-decider", "op-decider-2"}, []AccordOptionSpec{
		{ID: "opt-a", Title: "Option A"},
		{ID: "opt-b", Title: "Option B"},
	})

	// Create a completed task worked by w-local and witnessed by v-local so CausalSoDGraph has concrete stages.
	f.task("t-base", "Base implementation", func(r *CreateTaskRequest) {
		r.Outputs = []string{"output"}
	})
	f.claim("t-base", "w-local", func(r *ClaimTaskRequest) { r.Witness = "v-local" })
	f.report("w-local", "t-base", "implemented base")
	f.review("v-local", "t-base", false, "verified clean")

	// Valid independent external worker.
	extWorker, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "ext-codex-w1",
		Role:         RoleWorker,
		Peer:         "peer-codex-1",
		HostKind:     "codex",
		RemoteConvID: "codex-conv-ext-1",
		Brief:        "Remote implementation track",
	})
	if err != nil {
		t.Fatalf("expected valid external worker join, got err: %v", err)
	}
	if extWorker.Member == nil || extWorker.Member.Transport != TransportComlink || extWorker.Member.ComlinkPeer != "peer-codex-1" {
		t.Fatalf("unexpected external worker record: %+v", extWorker)
	}

	// Valid independent external reviewer.
	extRev, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "ext-claude-rev1",
		Role:         RoleVerifier,
		Peer:         "peer-claude-1",
		HostKind:     "claude",
		RemoteConvID: "claude-conv-ext-rev1",
		Brief:        "Independent remote verifier",
	})
	if err != nil || extRev.Member.Role != RoleVerifier {
		t.Fatalf("expected valid external verifier join, got res=%+v err=%v", extRev, err)
	}

	// Valid independent external decider operator.
	extDec, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:        f.id,
		MemberName:     "ext-cursor-dec1",
		Role:           RoleOperator,
		ActorRoleClass: ActorClassDecider,
		Peer:           "peer-cursor-1",
		HostKind:       "cursor",
		RemoteConvID:   "cursor-conv-ext-dec1",
		Brief:          "External governance decider",
	})
	if err != nil || extDec.Member.Role != RoleOperator {
		t.Fatalf("expected valid external decider join, got res=%+v err=%v", extDec, err)
	}

	// Verify WakeExternalMember succeeds for enrolled external member.
	if err := h.mgr.WakeExternalMember(MemberWakeNotification{
		SwarmID:      f.id,
		MemberName:   "ext-codex-w1",
		Peer:         "peer-codex-1",
		HostKind:     "codex",
		Seq:          42,
		Reason:       "task_assigned",
		ActionPrompt: "Check new board task",
		Urgent:       true,
	}); err != nil {
		t.Fatalf("WakeExternalMember failed: %v", err)
	}

	adversarialCases := []struct {
		name string
		req  JoinExternalMemberRequest
	}{
		{
			name: "worker_rejoining_as_reviewer_via_public_id",
			req: JoinExternalMemberRequest{
				SwarmID:      f.id,
				MemberName:   "spoof-rev-1",
				Role:         RoleVerifier,
				Peer:         "peer-evil",
				PublicID:     localWorker.PublicID,
				RemoteConvID: "evil-conv-1",
			},
		},
		{
			name: "worker_fork_root_joining_as_reviewer",
			req: JoinExternalMemberRequest{
				SwarmID:        f.id,
				MemberName:     "spoof-rev-fork",
				Role:           RoleVerifier,
				Peer:           "peer-evil",
				RemoteConvID:   "evil-conv-2",
				ForkRootConvID: localWorkerFork.ForkRootConvID,
			},
		},
		{
			name: "worker_joining_as_decider",
			req: JoinExternalMemberRequest{
				SwarmID:        f.id,
				MemberName:     "spoof-dec-1",
				Role:           RoleOperator,
				ActorRoleClass: ActorClassDecider,
				Peer:           "peer-evil",
				PublicID:       localWorker.PublicID,
				RemoteConvID:   "evil-conv-3",
			},
		},
		{
			name: "reviewer_joining_as_worker_via_public_id",
			req: JoinExternalMemberRequest{
				SwarmID:      f.id,
				MemberName:   "spoof-worker-from-rev",
				Role:         RoleWorker,
				Peer:         "peer-evil",
				PublicID:     localVerifier.PublicID,
				RemoteConvID: "evil-conv-4",
			},
		},
		{
			name: "reviewer_fork_source_joining_as_worker",
			req: JoinExternalMemberRequest{
				SwarmID:          f.id,
				MemberName:       "spoof-worker-from-rev-fork",
				Role:             RolePlanner,
				Peer:             "peer-evil",
				RemoteConvID:     "evil-conv-5",
				ForkSourceConvID: localVerifier.ConversationID,
			},
		},
		{
			name: "accord_decider_joining_as_worker",
			req: JoinExternalMemberRequest{
				SwarmID:      f.id,
				MemberName:   "spoof-worker-from-decider",
				Role:         RoleWorker,
				Peer:         "peer-evil",
				PublicID:     localDecider.PublicID,
				RemoteConvID: "evil-conv-6",
			},
		},
		{
			name: "ext_worker_rejoining_as_verifier",
			req: JoinExternalMemberRequest{
				SwarmID:      f.id,
				MemberName:   "spoof-rev-ext",
				Role:         RoleVerifier,
				Peer:         "peer-codex-1",
				PublicID:     extWorker.PublicID,
				RemoteConvID: "evil-conv-7",
			},
		},
		{
			name: "role_class_mismatch_worker_as_reviewer",
			req: JoinExternalMemberRequest{
				SwarmID:        f.id,
				MemberName:     "bad-class-1",
				Role:           RoleWorker,
				ActorRoleClass: ActorClassReviewer,
				Peer:           "peer-evil",
				RemoteConvID:   "evil-conv-8",
			},
		},
		{
			name: "role_class_mismatch_verifier_as_worker",
			req: JoinExternalMemberRequest{
				SwarmID:        f.id,
				MemberName:     "bad-class-2",
				Role:           RoleVerifier,
				ActorRoleClass: ActorClassWorker,
				Peer:           "peer-evil",
				RemoteConvID:   "evil-conv-9",
			},
		},
		{
			name: "coordinator_impersonation_rejected",
			req: JoinExternalMemberRequest{
				SwarmID:      f.id,
				MemberName:   "fake-coord",
				Role:         RoleCoordinator,
				Peer:         "peer-evil",
				RemoteConvID: "evil-conv-10",
			},
		},
	}

	for _, tc := range adversarialCases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := h.mgr.JoinExternalMember(h.ctx, tc.req)
			if err == nil {
				t.Fatalf("expected error for %s, unexpectedly joined %+v", tc.name, res)
			}
		})
	}

	// Verify killed worker still cannot cross over to reviewer role.
	killedWorker := f.spawn("w-killed-prev", RoleWorker, "pro", parked)
	if _, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, "w-killed-prev", false); err != nil {
		t.Fatalf("KillMember failed: %v", err)
	}
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "w-killed-prev",
		Role:         RoleVerifier,
		Peer:         "peer-evil",
		PublicID:     killedWorker.PublicID,
		RemoteConvID: "evil-killed-conv",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when killed worker tries to rejoin as verifier, got: %v", err)
	}

	// Verify cross-tree witness independence: parent swarm witness cannot join child swarm as worker.
	f.task("t-parent-sprout", "Sprout parent task")
	f.claim("t-parent-sprout", "w-local", func(r *ClaimTaskRequest) { r.Witness = "v-local" })
	child := f.sprout("w-local", "t-parent-sprout", "Child Remote Join", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Verify ancestor witness exclusion"
	})
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      child.id,
		MemberName:   "ext-ancestor-w",
		Role:         RoleWorker,
		Peer:         "peer-evil",
		PublicID:     localVerifier.PublicID,
		RemoteConvID: localVerifier.ConversationID,
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation for ancestor witness joining child as worker, got: %v", err)
	}

	// Verify concurrent race of conflicting joins allows at most one role per actor identity.
	sharedPub := "ed25519-shared-race-actor-01"
	var wg sync.WaitGroup
	var mu sync.Mutex
	var successes []string
	for _, attempt := range []struct {
		name string
		role string
	}{
		{"race-w", RoleWorker},
		{"race-v", RoleVerifier},
	} {
		wg.Add(1)
		go func(n, r string) {
			defer wg.Done()
			_, joinErr := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
				SwarmID:      f.id,
				MemberName:   n,
				Role:         r,
				Peer:         "peer-race",
				PublicID:     sharedPub,
				RemoteConvID: "race-conv-" + n,
			})
			if joinErr == nil {
				mu.Lock()
				successes = append(successes, n)
				mu.Unlock()
			}
		}(attempt.name, attempt.role)
	}
	wg.Wait()
	if len(successes) != 1 {
		t.Fatalf("expected exactly 1 concurrent join to succeed for sharedPub, got %v", successes)
	}

	// Verify explicit req.PublicID did NOT mint a conflicting vault key and did NOT poison
	// CollectTreeLineageActorsAndEdges, BuildSwarmCausalSoD, NewV3CausalSoDManager,
	// VerifySwarmWithV3, ExportSwarmProofsWithV3, or subsequent JoinExternalMember calls.
	lsF, err := h.mgr.getLive(f.id)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	for _, rejected := range []string{"spoof-rev-1", "bad-class-1", "spoof-worker-from-decider"} {
		if _, hasLeak, kErr := lsF.vault.PublicKey(rejected); kErr != nil || hasLeak {
			t.Fatalf("rejected join @%s leaked orphan key into vault.enc: has=%v err=%v", rejected, hasLeak, kErr)
		}
	}
	if _, hasSharedVaultKey, kErr := lsF.vault.PublicKey(successes[0]); kErr != nil || hasSharedVaultKey {
		t.Fatalf("external join @%s with explicit PublicID must not mint local vault key: has=%v err=%v", successes[0], hasSharedVaultKey, kErr)
	}
	if _, _, _, linErr := h.mgr.CollectTreeLineageActorsAndEdges(f.id, ""); linErr != nil {
		t.Fatalf("CollectTreeLineageActorsAndEdges failed after explicit-PublicID join: %v", linErr)
	}
	if _, sodBuildErr := h.mgr.BuildSwarmCausalSoD(f.id); sodBuildErr != nil {
		t.Fatalf("BuildSwarmCausalSoD failed after explicit-PublicID join: %v", sodBuildErr)
	}
	if _, v3NewErr := h.mgr.NewV3CausalSoDManager(f.id); v3NewErr != nil {
		t.Fatalf("NewV3CausalSoDManager failed after explicit-PublicID join: %v", v3NewErr)
	}
	if rep, vErr := h.mgr.VerifySwarmWithV3(f.id, true, false); vErr != nil || !rep.AllVerified {
		t.Fatalf("VerifySwarmWithV3 failed after explicit-PublicID join: rep=%+v err=%v", rep, vErr)
	}
	if bundle, expErr := h.mgr.ExportSwarmProofsWithV3(V3ExportProofsRequest{
		ExportProofsRequest: ExportProofsRequest{SwarmID: f.id},
		IncludeV3Proofs:     true,
	}); expErr != nil || !bundle.AllVerified {
		t.Fatalf("ExportSwarmProofsWithV3 failed after explicit-PublicID join: bundle=%+v err=%v", bundle, expErr)
	}
	if _, followErr := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "ext-followup-after-pub",
		Role:         RoleWorker,
		Peer:         "peer-followup",
		RemoteConvID: "conv-followup-after-pub",
	}); followErr != nil {
		t.Fatalf("subsequent JoinExternalMember failed after explicit-PublicID join: %v", followErr)
	}
}

func TestRemoteControlJoinExternalMember_VaultConsistencyAndSoDEdgeCases(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-edge", "SoD & Vault Edge Cases", "Verify planner/accord SoD and vault consistency", func(r *InitSwarmRequest) {
		r.ProtocolVersion = ProtocolVersionV3
	})

	// 1. RolePlanner with PermitAssignWitnesses (no tasks yet) must STILL belong to workers,
	// blocking a later RoleVerifier from joining with the planner's identity or fork lineage.
	planner := f.spawn("plan-deleg", RolePlanner, "pro", parked, func(r *SpawnMemberRequest) {
		r.Permissions = []string{PermitAssignWitnesses}
	})
	plannerFork := f.spawn("plan-fork", RoleWorker, "pro", parked, func(r *SpawnMemberRequest) {
		r.ForkFrom = "plan-deleg"
	})
	_ = plannerFork
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "spoof-ver-from-planner-pub",
		Role:         RoleVerifier,
		Peer:         "peer-evil",
		PublicID:     planner.PublicID,
		RemoteConvID: "evil-planner-ver-1",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when RolePlanner(PermitAssignWitnesses) rejoins as RoleVerifier, got: %v", err)
	}
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:          f.id,
		MemberName:       "spoof-ver-from-planner-fork",
		Role:             RoleVerifier,
		Peer:             "peer-evil",
		RemoteConvID:     "evil-planner-ver-2",
		ForkSourceConvID: planner.ConversationID,
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when forked from RolePlanner(PermitAssignWitnesses) as RoleVerifier, got: %v", err)
	}

	// 2. RoleWorker in an Accord without any tasks must STILL belong to workers AND deciders,
	// blocking a later RoleVerifier from reusing its identity.
	accordWorker := f.spawn("w-accord-notask", RoleWorker, "pro", parked)
	accordOp := f.spawn("op-accord-notask", RoleOperator, "pro", parked)
	localV := f.spawn("v-clean", RoleVerifier, "pro", parked)
	f.openAccord("gate-notask", "Accord before any tasks", []string{accordWorker.Name, accordOp.Name, localV.Name}, []AccordOptionSpec{
		{ID: "opt-1", Title: "Proceed"},
		{ID: "opt-2", Title: "Hold"},
	})
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "spoof-ver-from-accord-worker",
		Role:         RoleVerifier,
		Peer:         "peer-evil",
		PublicID:     accordWorker.PublicID,
		RemoteConvID: "evil-accord-w-ver",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when RoleWorker in Accord (without tasks) joins as RoleVerifier, got: %v", err)
	}
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "spoof-ver-from-accord-op",
		Role:         RoleVerifier,
		Peer:         "peer-evil",
		PublicID:     accordOp.PublicID,
		RemoteConvID: "evil-accord-op-ver",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when RoleOperator in Accord joins as RoleVerifier, got: %v", err)
	}

	// 3. Dedicated RoleOperator decider (PermitAssignWitnesses) cannot cross over to RoleVerifier,
	// while RoleVerifier cannot cross over to RoleOperator decider; killed RoleOperator decider CAN rejoin as decider.
	opDec := f.spawn("op-dec-only", RoleOperator, "pro", parked, func(r *SpawnMemberRequest) {
		r.Permissions = []string{PermitAssignWitnesses}
	})
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "spoof-ver-from-op-dec",
		Role:         RoleVerifier,
		Peer:         "peer-evil",
		PublicID:     opDec.PublicID,
		RemoteConvID: "evil-op-dec-ver",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when RoleOperator(PermitAssignWitnesses) joins as RoleVerifier, got: %v", err)
	}
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:        f.id,
		MemberName:     "spoof-op-dec-from-verifier",
		Role:           RoleOperator,
		ActorRoleClass: ActorClassDecider,
		Peer:           "peer-evil",
		PublicID:       localV.PublicID,
		RemoteConvID:   "evil-ver-op-dec",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when RoleVerifier joins as RoleOperator decider, got: %v", err)
	}
	if _, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, opDec.Name, false); err != nil {
		t.Fatalf("KillMember(op-dec-only): %v", err)
	}
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:        f.id,
		MemberName:     opDec.Name,
		Role:           RoleOperator,
		ActorRoleClass: ActorClassDecider,
		Peer:           "peer-decider",
		PublicID:       opDec.PublicID,
		RemoteConvID:   opDec.ConversationID,
	}); err != nil {
		t.Fatalf("expected killed RoleOperator decider to rejoin cleanly in same ActorClassDecider role, got: %v", err)
	}

	// 4. Reject conflicting capability tag smuggling and elevated permissions on RoleVerifier.
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:        f.id,
		MemberName:     "smuggle-tag-w",
		Role:           RoleWorker,
		CapabilityTags: []string{"sod_role:reviewer"},
		Peer:           "peer-evil",
		RemoteConvID:   "evil-tag-smuggle",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation on conflicting sod_role tag smuggling, got: %v", err)
	}
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "perm-ver",
		Role:         RoleVerifier,
		Permissions:  []string{PermitAssignWitnesses},
		Peer:         "peer-evil",
		RemoteConvID: "evil-ver-perm",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation on RoleVerifier with PermitAssignWitnesses, got: %v", err)
	}

	// 5. Reject conflicting req.PublicID against an existing vaulted key for the same MemberName.
	if _, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:        f.id,
		MemberName:     opDec.Name,
		Role:           RoleOperator,
		ActorRoleClass: ActorClassDecider,
		Peer:           "peer-evil",
		PublicID:       "different-forged-pub-id",
		RemoteConvID:   opDec.ConversationID,
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("expected ErrCausalSoDViolation when req.PublicID mismatches existing vault key for same member name, got: %v", err)
	}

	// 6. Verify deferred vault identity works end-to-end with v3 tasks, report, review, SyncFromSwarm, and VerifySwarmWithV3.
	extW, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "ext-v3-w",
		Role:         RoleWorker,
		Peer:         "peer-v3-w",
		HostKind:     "codex",
		Model:        "gpt-5",
		RemoteConvID: "codex-v3-w-conv",
		Brief:        "Execute v3 task",
	})
	if err != nil {
		t.Fatalf("join ext-v3-w failed: %v", err)
	}
	extV, err := h.mgr.JoinExternalMember(h.ctx, JoinExternalMemberRequest{
		SwarmID:      f.id,
		MemberName:   "ext-v3-v",
		Role:         RoleVerifier,
		Peer:         "peer-v3-v",
		HostKind:     "claude",
		Model:        "claude-opus",
		RemoteConvID: "claude-v3-v-conv",
		Brief:        "Verify v3 task",
	})
	if err != nil {
		t.Fatalf("join ext-v3-v failed: %v", err)
	}
	f.task("t-v3-ext", "Verify v3 report and review with external members", func(r *CreateTaskRequest) {
		r.Outputs = []string{"output"}
	})
	f.claim("t-v3-ext", extW.Member.Name, func(r *ClaimTaskRequest) { r.Witness = extV.Member.Name })
	if _, err := h.mgr.SubmitRemoteWorkReport(f.id, extW.Member.Name, "t-v3-ext", "v3 external work output", "done", "output", nex.WorkCompleted, nil); err != nil {
		t.Fatalf("SubmitRemoteWorkReport failed: %v", err)
	}
	if _, err := h.mgr.SubmitRemoteWitnessReview(f.id, extV.Member.Name, "t-v3-ext", false, "verified clean", nil); err != nil {
		t.Fatalf("SubmitRemoteWitnessReview failed: %v", err)
	}
	rep, err := h.mgr.VerifySwarmWithV3(f.id, true, false)
	if err != nil || !rep.AllVerified || !rep.CausalSoDVerified {
		t.Fatalf("VerifySwarmWithV3 failed on v3 external member swarm: rep=%+v err=%v", rep, err)
	}
}

func TestRemoteControlAttachmentStore_PersistenceAtomic0600AndRace(t *testing.T) {
	dir := t.TempDir()
	storePath := filepath.Join(dir, "nested", "remote_attachments.json")

	st, err := NewRemoteAttachmentStore(storePath)
	if err != nil {
		t.Fatalf("NewRemoteAttachmentStore failed: %v", err)
	}

	first := RemoteAttachment{
		LocalConvID:   "conv-local-1",
		SwarmID:       "swm-local-alias-1",
		Peer:          "peer-remote-a",
		RemoteSwarmID: "swm-remote-999",
		MemberName:    "ext-w1",
		Role:          RoleWorker,
		SessionToken:  "signed-tok-v1",
		HostKind:      "codex",
	}
	if err := st.Set(first); err != nil {
		t.Fatalf("Set failed: %v", err)
	}

	info, err := os.Stat(storePath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", storePath, err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("store file permissions = %o, want 0600", info.Mode().Perm())
	}

	reloaded, err := NewRemoteAttachmentStore(storePath)
	if err != nil {
		t.Fatalf("reload NewRemoteAttachmentStore: %v", err)
	}
	got, ok := reloaded.Get("conv-local-1", "swm-local-alias-1")
	if !ok {
		t.Fatal("expected persisted attachment after reload")
	}
	if got.Peer != "peer-remote-a" || got.RemoteSwarmID != "swm-remote-999" ||
		got.MemberName != "ext-w1" || got.Role != RoleWorker ||
		got.SessionToken != "signed-tok-v1" || got.HostKind != "codex" {
		t.Fatalf("reloaded attachment mismatch: %+v", got)
	}

	found, ok := reloaded.FindByRemote("peer-remote-a", "swm-remote-999", "ext-w1")
	if !ok || found.LocalConvID != "conv-local-1" {
		t.Fatalf("FindByRemote mismatch: ok=%v found=%+v", ok, found)
	}

	// Refuse symlink attacks.
	symTarget := filepath.Join(dir, "real.json")
	if err := os.WriteFile(symTarget, []byte("{}"), 0o600); err != nil {
		t.Fatalf("write symTarget: %v", err)
	}
	symPath := filepath.Join(dir, "sym_attachments.json")
	if err := os.Symlink(symTarget, symPath); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	if _, err := NewRemoteAttachmentStore(symPath); err == nil {
		t.Fatal("expected symlink attachment store path to be rejected")
	}

	// Concurrent reads/writes under -race preserve valid JSON and 0600 mode.
	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 10 {
				att := RemoteAttachment{
					LocalConvID:   fmt.Sprintf("conv-%d", worker),
					SwarmID:       fmt.Sprintf("swm-%d-%d", worker, i%3),
					Peer:          "peer-race",
					RemoteSwarmID: fmt.Sprintf("rswm-%d", i%3),
					MemberName:    fmt.Sprintf("m-%d", worker),
					Role:          RoleWorker,
					SessionToken:  fmt.Sprintf("tok-%d-%d", worker, i),
					HostKind:      "cursor",
					UpdatedAt:     time.Unix(1700000000+int64(i), 0).UTC(),
				}
				if err := st.Set(att); err != nil {
					t.Errorf("concurrent Set failed: %v", err)
					return
				}
				_, _ = st.Get(att.LocalConvID, att.SwarmID)
				_ = st.ListByConv(att.LocalConvID)
				_ = st.List()
			}
		}(g)
	}
	wg.Wait()

	raw, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatalf("read store after race: %v", err)
	}
	var disk checkDiskJSON
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatalf("corrupt JSON after concurrent writes: %v\n%s", err, string(raw))
	}

	if err := st.Delete("conv-local-1", "swm-local-alias-1"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, ok := st.Get("conv-local-1", "swm-local-alias-1"); ok {
		t.Fatal("expected deleted attachment to be gone")
	}

	// Verify Manager.RemoteAttachmentStore opens inside Manager.dataDir with 0600.
	h := newFastHarness(t)
	mgrStore, err := h.mgr.RemoteAttachmentStore()
	if err != nil {
		t.Fatalf("Manager.RemoteAttachmentStore failed: %v", err)
	}
	if err := mgrStore.Set(first); err != nil {
		t.Fatalf("mgrStore.Set failed: %v", err)
	}
	mgrInfo, err := os.Stat(mgrStore.Path())
	if err != nil {
		t.Fatalf("Stat(%s): %v", mgrStore.Path(), err)
	}
	if mgrInfo.Mode().Perm() != 0o600 {
		t.Fatalf("manager store permissions = %o, want 0600", mgrInfo.Mode().Perm())
	}
}

type checkDiskJSON struct {
	Version     int                       `json:"version"`
	Attachments map[string]map[string]any `json:"attachments"`
}

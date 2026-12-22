package swarm

import (
	"context"
	"github.com/WillBeebe/nectere/v2/internal/swarm/workspace"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	"strings"
	"testing"
	"time"
)

func TestPruneReservesParentBeforeDescendantTeardown(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor())
	root, _, _, _ := setupLineageRoot(h, "conv-prune-fence", "Prune fence", "Reserve before side effects", "pkg/**")
	child := root.sprout("w1", "t1", "Child")
	child.spawn("worker", RoleWorker, "")
	child.task("nested", "Nested", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/sub"} })
	child.claim("nested", "worker")
	grandchild := child.sprout("worker", "nested", "Grandchild")
	parent := root.live()
	parent.mu.Lock()
	token, owned, err := parent.acquireTaskOpLocked("t1", 0)
	parent.mu.Unlock()
	noErr(t, err, "reserve report")
	_, err = h.mgr.PruneChildSwarm(h.ctx, root.coordConv, child.id, "test", true)
	wantErr(t, err, "operation already in progress")
	if child.state().Status != SwarmStatusActive || grandchild.state().Status != SwarmStatusActive {
		t.Fatal("busy parent was detected after descendant teardown")
	}
	parent.mu.Lock()
	if parent.aggregate.TaskOperationToken("t1") != token {
		t.Fatal("failed prune released another operation")
	}
	parent.releaseTaskOpLocked("t1", token, owned)
	parent.mu.Unlock()
	_, err = h.mgr.PruneChildSwarm(h.ctx, root.coordConv, child.id, "test", true)
	noErr(t, err, "retry prune")
	parent.mu.RLock()
	remaining := parent.aggregate.TaskOperationToken("t1")
	delegated := parent.aggregate.Task("t1").DelegatedChildSwarmID
	parent.mu.RUnlock()
	if remaining != 0 || delegated != "" {
		t.Fatalf("prune did not publish and release: token=%d delegated=%q", remaining, delegated)
	}
}
func TestPruneStaleChildDoesNotChangeSuccessorDelegation(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor())
	root, _, _, _ := setupLineageRoot(h, "conv-prune-stale", "Prune stale", "Fence successor delegation", "pkg/**")
	child := root.sprout("w1", "t1", "Old child")
	parent := root.live()
	parent.mu.Lock()
	task := mutateTaskForTest(parent, "t1", func(task *TaskRecord) { task.Generation++; task.DelegatedChildSwarmID = "successor" })
	updated, seq := task.UpdatedAt, parent.aggregate.BoardSeq()
	parent.mu.Unlock()
	_, err := h.mgr.PruneChildSwarm(h.ctx, root.coordConv, child.id, "stale child", false)
	noErr(t, err, "prune old child")
	parent.mu.RLock()
	defer parent.mu.RUnlock()
	task = parent.aggregate.Task("t1")
	if task.DelegatedChildSwarmID != "successor" || !task.UpdatedAt.Equal(updated) || parent.aggregate.BoardSeq() != seq {
		t.Fatal("stale child prune changed successor task or notification")
	}
}

type blockingMergeWorktrees struct {
	workspace.Worktrees
	started, release chan struct{}
}

func (w blockingMergeWorktrees) MergeChildWithOptions(_ context.Context, _ string, info *worktree.Info, _ worktree.MergeOptions) (*worktree.Info, error) {
	close(w.started)
	<-w.release
	out := *info
	out.MergedCommit = "merged"
	return &out, nil
}
func TestMergeChildWorktreeRejectsReplacedMetadata(t *testing.T) {
	for _, change := range []string{"member", "worktree"} {
		t.Run(change, func(t *testing.T) {
			h := newTestHarness(t, withStoppedPromptSupervisor())
			f := h.initSwarm("conv-merge-fence-"+change, "Merge fence", "Do not overwrite replacement metadata")
			f.spawn("worker", RoleWorker, "")
			ls := f.live()
			ls.mu.Lock()
			mutateMemberForTest(ls, "worker", func(member *MemberRecord) {
				member.Worktree = &worktree.Info{Path: "/test/child", RepoRoot: "/test/repo", ParentWorktree: "/test/parent", Branch: "old"}
			})
			ls.mu.Unlock()
			started, release := make(chan struct{}), make(chan struct{})
			h.mgr.waker.Stop()
			h.mgr.wsBus.close()
			bridge := workspaceBridge{manager: h.mgr}
			h.mgr.wsBus = &workspaceBus{workspace.NewCoordinator(h.mgr.pluginDataDir, h.mgr.nowForLineage, h.mgr.pathIndex, blockingMergeWorktrees{Worktrees: h.mgr.wt, started: started, release: release}, bridge, bridge, bridge, bridge, bridge)}
			done := make(chan error, 1)
			go func() { _, err := h.mgr.MergeChildWorktree(h.ctx, f.id, f.coordConv, "worker", ""); done <- err }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("merge did not reach external operation")
			}
			ls.mu.Lock()
			if change == "member" {
				mutateMemberForTest(ls, "worker", func(member *MemberRecord) { member.PublicID = "replacement" })
			} else {
				mutateMemberForTest(ls, "worker", func(member *MemberRecord) { member.Worktree.Branch = "replacement" })
			}
			ls.mu.Unlock()
			close(release)
			select {
			case err := <-done:
				if err == nil || !strings.Contains(err.Error(), "changed before metadata installation") {
					t.Fatalf("merge error=%v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("merge did not finish")
			}
			ls.mu.RLock()
			mem := ls.aggregate.Member("worker")
			if mem.Worktree.MergedCommit != "" {
				t.Fatal("stale result installed")
			}
			if change == "member" && mem.PublicID != "replacement" || change == "worktree" && mem.Worktree.Branch != "replacement" {
				t.Fatal("replacement metadata changed")
			}
			ls.mu.RUnlock()
		})
	}
}

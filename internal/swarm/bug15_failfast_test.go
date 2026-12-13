package swarm

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type bug15ErrFed struct {
	cl1BaseFed
	errFn    func() error
	attempts atomic.Int32
	doneOnce sync.Once
	doneCh   chan struct{}
}

func (f *bug15ErrFed) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	f.attempts.Add(1)
	err := f.errFn()
	if err == nil || isNonRetryableRemoteDispatchErr(err) {
		f.doneOnce.Do(func() { close(f.doneCh) })
	}
	return err
}

func TestBug15_DispatchRemoteTaskFailFastOnPermanentError(t *testing.T) {
	t.Run("permanent_dirty_worktree_error_fails_fast_in_1_attempt", func(t *testing.T) {
		h := newTestHarness(t).initSwarm("conv-bug15-1", "Bug 15 Fail-Fast", "Verify permanent remote dispatch errors do not retry 3x")
		fed := &bug15ErrFed{
			cl1BaseFed: cl1BaseFed{pickerPeer: "peer-w1", pickerSlots: 64, pickerOK: true},
			errFn: func() error {
				return errors.New("comlinkbridge: task_dispatch PrepareCodeSync failed: comlinkbridge: git worktree has uncommitted or untracked changes")
			},
			doneCh: make(chan struct{}),
		}
		h.mgr.SetFederationDispatcher(fed)

		h.spawn("w-remote-1", RoleWorker, "gemini-flash-next", func(r *SpawnMemberRequest) {
			r.Transport, r.ComlinkPeer = TransportComlink, "peer-w1"
		})
		_, err := h.mgr.CreateTask(CreateTaskRequest{
			SwarmID:            h.id,
			CallerConvID:       h.coordConv,
			Name:               "t_dirty_failfast",
			Purpose:            "verify fail-fast on dirty worktree",
			AcceptanceCriteria: "done",
		})
		if err != nil {
			t.Fatalf("CreateTask: %v", err)
		}

		start := time.Now()
		_, err = h.mgr.ClaimTask(ClaimTaskRequest{
			SwarmID:      h.id,
			CallerConvID: h.coordConv,
			TaskName:     "t_dirty_failfast",
			Assignee:     "w-remote-1",
		})
		if err != nil {
			t.Fatalf("ClaimTask: %v", err)
		}

		select {
		case <-fed.doneCh:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for DispatchRemoteTask call")
		}

		// Wait briefly for the hazard board post to complete and confirm NO 2nd attempt fires.
		deadline := time.Now().Add(3 * time.Second)
		foundHazard := false
		for time.Now().Before(deadline) {
			entries, _, bErr := h.mgr.ReadBoard(h.id, h.coordConv, 0, "", "", "", 50)
			if bErr == nil {
				for _, e := range entries {
					if e.Channel == "hazards" && strings.Contains(e.Text, "after 1 attempt(s)") {
						foundHazard = true
						break
					}
				}
			}
			if foundHazard {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		elapsed := time.Since(start)
		if !foundHazard {
			t.Fatalf("expected hazard board post reporting 'after 1 attempt(s)'")
		}
		if got := fed.attempts.Load(); got != 1 {
			t.Fatalf("expected exactly 1 DispatchRemoteTask attempt on permanent error, got %d", got)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("permanent error should fail fast without 1s+4s retry backoff, took %s", elapsed)
		}
	})

	t.Run("isNonRetryableRemoteDispatchErr_classification", func(t *testing.T) {
		for _, msg := range []string{
			"comlinkbridge: git worktree has uncommitted or untracked changes",
			"comlinkbridge: invalid git sync specification: bad sha",
			"comlinkbridge: git bundle exceeds NECTERE_COMLINK_MAX_TRANSFER_MB",
			"comlinkbridge: transfer exceeds limit",
			"rejected due to key pin mismatch",
			"peer not allowlisted",
		} {
			if !isNonRetryableRemoteDispatchErr(errors.New(msg)) {
				t.Errorf("expected permanent=true for %q", msg)
			}
		}
		if !isNonRetryableRemoteDispatchErr(ErrRemoteParentUnsupported) {
			t.Errorf("expected permanent=true for ErrRemoteParentUnsupported")
		}
		for _, msg := range []string{
			"context deadline exceeded",
			"connection reset by peer",
			"comlink peer offline",
		} {
			if isNonRetryableRemoteDispatchErr(errors.New(msg)) {
				t.Errorf("expected permanent=false for transient error %q", msg)
			}
		}
	})
}

package swarm

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

type recordingRemoteCanceler struct {
	mu      sync.Mutex
	cancels []RemoteTaskCancelRequest
	err     error
}

func (c *recordingRemoteCanceler) CancelRemoteTask(_ context.Context, req RemoteTaskCancelRequest) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancels = append(c.cancels, req)
	return c.err
}

func (c *recordingRemoteCanceler) snapshot() []RemoteTaskCancelRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.cancels)
}

func TestRemoteCancelModeA_WakeRouter(t *testing.T) {
	t.Run("CancelAndSupersedeComlinkPropagate", func(t *testing.T) {
		ls := newWakeTelemetryFakeLS()
		ls.setStatus("conv-local-1", "CASCADE_RUN_STATUS_IDLE")
		var localWoken atomic.Int32
		wr := newWakeRouter(ls, 10*time.Millisecond, func(string, string, uint64, string) {
			localWoken.Add(1)
		})
		defer wr.Stop()

		canceler := &recordingRemoteCanceler{}
		wr.SetRemoteCanceler(canceler)

		// 1. Schedule() cancel notification with quoted task name & generation -> reaches RemoteTaskCanceler.
		wr.Schedule("swm-rc-1", "w-remote", "comlink:swm-rc-1:w-remote", "", 11, `task "t_alpha" (gen 2) canceled by @coordinator`)

		// 2. ScheduleEvent() block_fast supersede notification -> extracts dissenter cleanly.
		wr.ScheduleEvent(wakeRequest{
			swarmID:      "swm-rc-1",
			memberName:   "v-remote",
			convID:       "comlink:swm-rc-1:v-remote",
			seq:          12,
			reason:       "block_fast_superseded_by:@v1",
			taskName:     "t_beta",
			generation:   3,
			peer:         "peer-direct-1",
			commitment:   true,
			urgent:       true,
			cancelRemote: true,
		})

		// 3. Exec convID MUST still be skipped completely even if cancelRemote=true.
		wr.ScheduleEvent(wakeRequest{
			swarmID:      "swm-rc-1",
			memberName:   "w-exec",
			convID:       activeconv.ExecConvID("swm-rc-1", "w-exec"),
			seq:          13,
			reason:       "task canceled",
			taskName:     "t_exec",
			cancelRemote: true,
		})

		// 4. Casual @mention board chat & reclaim notifications on comlink:* MUST NOT cancel remote tasks.
		wr.ScheduleEvent(wakeRequest{
			swarmID:    "swm-rc-1",
			memberName: "w-remote",
			convID:     "comlink:swm-rc-1:w-remote",
			seq:        14,
			reason:     "@coordinator posted #14: please check why old build canceled earlier",
		})
		wr.ScheduleEvent(wakeRequest{
			swarmID:    "swm-rc-1",
			memberName: "w-remote",
			convID:     "comlink:swm-rc-1:w-remote",
			seq:        15,
			reason:     `task "t_alpha" rejected->reclaimed (gen 3)`,
			commitment: true,
		})

		// 5. Local wake continues to flow through normal LS delivery untouched.
		wr.ScheduleEvent(wakeRequest{
			swarmID:    "swm-rc-1",
			memberName: "w-local",
			convID:     "conv-local-1",
			seq:        16,
			reason:     "normal local review ready",
			urgent:     true,
			commitment: true,
		})

		waitForWakeCondition(t, 2*time.Second, func() bool {
			return len(canceler.snapshot()) == 2 && localWoken.Load() == 1
		}, "2 remote cancels + 1 local wake")
		wr.Stop()

		got := canceler.snapshot()
		wantEq(t, len(got), 2, "remote cancel count (must skip exec, chat, and reclaim)")

		byMember := map[string]RemoteTaskCancelRequest{}
		for _, r := range got {
			byMember[r.MemberName] = r
		}
		rcW, ok := byMember["w-remote"]
		wantTrue(t, ok && rcW.SwarmID == "swm-rc-1" && rcW.TaskName == "t_alpha" && rcW.Generation == 2 &&
			rcW.ConvID == "comlink:swm-rc-1:w-remote" && strings.Contains(rcW.Reason, "canceled"),
			"unexpected w-remote cancel: %+v", rcW)

		rcV, ok := byMember["v-remote"]
		wantTrue(t, ok && rcV.SwarmID == "swm-rc-1" && rcV.Peer == "peer-direct-1" &&
			rcV.TaskName == "t_beta" && rcV.Generation == 3 && rcV.Dissenter == "v1" &&
			rcV.ConvID == "comlink:swm-rc-1:v-remote",
			"unexpected v-remote cancel: %+v", rcV)

		for _, m := range ls.sentAll() {
			wantTrue(t, m.CascadeID == "conv-local-1", "synthetic convID leaked to LS SendUserCascadeMessage: %+v", m)
		}
	})

	t.Run("ManagerWakerCallbackPopulatesComlinkPeer", func(t *testing.T) {
		f := newFastHarness(t).initSwarm("conv-rc-mgr", "Manager Waker Remote Cancel", "Verify Manager waker wiring")
		fed := &cl1ProfileSelectFed{
			cl1BaseFed: cl1BaseFed{pickerPeer: "peer-waker-1", pickerSlots: 2, pickerOK: true},
		}
		f.mgr.SetFederationDispatcher(fed)
		rm := f.spawn("w-mgr-rem", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-waker-1"
		})
		wantTrue(t, strings.HasPrefix(rm.ConversationID, "comlink:"), "expected comlink convID, got %q", rm.ConversationID)

		// Isolate callback ComlinkPeer wiring from engine ScheduleGuard using synthetic task ID "t_mgr".
		f.mgr.waker.SetScheduleGuard(nil)
		f.mgr.waker.SetPreSendGuard(nil)

		// No panic when dispatcher doesn't implement RemoteTaskCanceler; after wiring fed it populates Peer.
		f.mgr.waker.ScheduleEvent(wakeRequest{
			swarmID:    f.id,
			memberName: rm.Name,
			convID:     rm.ConversationID,
			seq:        21,
			reason:     `task "t_mgr" revoked by @coordinator`,
			taskName:   "t_mgr",
			generation: 4,
			commitment: true,
		})

		waitFor(t, 2*time.Second, "Manager waker CancelRemoteTask with ComlinkPeer", func() bool {
			fed.mu.Lock()
			defer fed.mu.Unlock()
			return len(fed.cancels) == 1
		})
		fed.mu.Lock()
		rc := fed.cancels[0]
		fed.mu.Unlock()
		wantTrue(t, rc.SwarmID == f.id && rc.Peer == "peer-waker-1" && rc.MemberName == "w-mgr-rem" &&
			rc.TaskName == "t_mgr" && rc.Generation == 4 && rc.ConvID == rm.ConversationID,
			"unexpected Manager waker CancelRemoteTask: %+v", rc)
	})

	t.Run("AbsentCancelerDegradesSafely", func(t *testing.T) {
		ls := newWakeTelemetryFakeLS()
		wr := newWakeRouter(ls, 10*time.Millisecond, nil)
		defer wr.Stop()

		wr.ScheduleEvent(wakeRequest{
			swarmID:      "swm-noop",
			memberName:   "w-noop",
			convID:       "comlink:swm-noop:w-noop",
			seq:          1,
			reason:       "task canceled",
			cancelRemote: true,
		})
		wr.Stop()
		wantEq(t, len(ls.sentAll()), 0, "no LS calls when RemoteTaskCanceler absent")
	})
}

package swarm

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/telemetry"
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

func TestRemoteCancelModeA_WatchdogStalledComlinkActiveAndWitness(t *testing.T) {
	t.Run("HealthyLongRunningComlinkTaskNotCanceledAtActiveTimeout", func(t *testing.T) {
		t0 := time.Date(2026, 12, 11, 4, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))
		f := h.initSwarm("conv-wd-rc-healthy", "Healthy Long Remote Build", "Do not cancel healthy long-running comlink tasks")
		fed := &cl1ProfileSelectFed{
			dirPeers: []FederationPeerInfo{
				{PeerNumber: "peer-online-1", PeerShortID: "online1", Online: true, State: "online"},
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		wOnline := f.spawn("w-remote-online", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-online-1"
		})
		wUnlisted := f.spawn("w-remote-unlisted", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-unknown-1"
		})
		f.task("t_long_build", "Heavy go test -race offload")
		f.task("t_long_unlisted", "Long remote task on unlisted peer")
		f.claim("t_long_build", wOnline.Name)
		f.claim("t_long_unlisted", wUnlisted.Name)

		// Age both active leases well past 35s activeStallTimeout (10m elapsed) while < 25m remoteActiveTimeout.
		old := t0.Add(-10 * time.Minute)
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_long_build", func(task *TaskRecord) { task.UpdatedAt = old })
		mutateTaskForTest(ls, "t_long_unlisted", func(task *TaskRecord) { task.UpdatedAt = old })
		mutateMemberForTest(ls, wOnline.Name, func(member *MemberRecord) { member.LastActiveAt = old })
		mutateMemberForTest(ls, wUnlisted.Name, func(member *MemberRecord) { member.LastActiveAt = old })
		ls.mu.Unlock()

		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		defer wd.Stop()
		wd.SetWitnessStallTimeout(10 * time.Second)
		wd.SetActiveStallTimeout(25 * time.Millisecond)

		before := telemetry.Default().Watchdog.Snapshot()
		wd.tick()
		wd.Join()
		h.advance(100 * time.Millisecond)
		wd.tick()
		wd.Join()

		fed.mu.Lock()
		gotCancels := slices.Clone(fed.cancels)
		fed.mu.Unlock()
		wantTrue(t, len(gotCancels) == 0, "healthy long-running comlink tasks must NOT be canceled at activeStallTimeout: %+v", gotCancels)

		after := telemetry.Default().Watchdog.Snapshot()
		wantEq(t, after.ActiveRecoveries-before.ActiveRecoveries, uint64(0), "ActiveRecoveries delta for healthy remote tasks")
		wantEq(t, after.ActiveEscalations-before.ActiveEscalations, uint64(0), "ActiveEscalations delta for healthy remote tasks")
		for _, m := range h.ls.sentFor(f.coordConv) {
			wantTrue(t, !strings.Contains(m.Prompt, "ACTIVE LEASE"), "healthy remote task triggered spurious coordinator escalation: %+v", m)
		}
	})

	t.Run("OfflinePeerExpiredLeaseAndKilledComlinkCancelAndEscalate", func(t *testing.T) {
		t0 := time.Date(2026, 12, 11, 4, 0, 30, 0, time.UTC)
		h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))
		f := h.initSwarm("conv-wd-rc-act", "Watchdog Comlink Offline/Expired/Killed", "Cancel and escalate offline, expired, or dead remote leases")
		fed := &cl1ProfileSelectFed{
			dirPeers: []FederationPeerInfo{
				{PeerNumber: "peer-offline-1", PeerShortID: "off1", Online: false, State: "offline"},
				{PeerNumber: "peer-online-2", PeerShortID: "on2", Online: true, State: "online"},
			},
		}
		f.mgr.SetFederationDispatcher(fed)

		wOffline := f.spawn("w-remote-offline", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-offline-1"
		})
		wExpired := f.spawn("w-remote-expired", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-online-2"
		})
		wKilled := f.spawn("w-remote-killed", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-dead-1"
		})
		wExec := f.spawn("w-exec-act", RoleWorker, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportExec
		})

		f.task("t_act_offline", "Offline peer remote task")
		f.task("t_act_expired", "Max runtime remote task")
		f.task("t_act_killed", "Killed remote member task")
		f.task("t_act_exec", "Exec active control")
		f.claim("t_act_offline", wOffline.Name)
		f.claim("t_act_expired", wExpired.Name)
		f.claim("t_act_killed", wKilled.Name)
		f.claim("t_act_exec", wExec.Name)

		// Case A + C at +2m: wOffline (peer offline) and wKilled (State=Killed) cancel + escalate immediately,
		// while wExpired (online, 2m < 25m) and wExec (exec:*) stay untouched.
		old2m := t0.Add(-2 * time.Minute)
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_act_offline", func(task *TaskRecord) { task.UpdatedAt = old2m })
		mutateTaskForTest(ls, "t_act_expired", func(task *TaskRecord) { task.UpdatedAt = old2m })
		mutateTaskForTest(ls, "t_act_killed", func(task *TaskRecord) { task.UpdatedAt = old2m })
		mutateTaskForTest(ls, "t_act_exec", func(task *TaskRecord) { task.UpdatedAt = old2m })
		mutateMemberForTest(ls, wOffline.Name, func(member *MemberRecord) { member.LastActiveAt = old2m })
		mutateMemberForTest(ls, wExpired.Name, func(member *MemberRecord) { member.LastActiveAt = old2m })
		mutateMemberForTest(ls, wKilled.Name, func(member *MemberRecord) { member.LastActiveAt = old2m })
		mutateMemberForTest(ls, wKilled.Name, func(member *MemberRecord) { member.State = MemberStateKilled })
		mutateMemberForTest(ls, wExec.Name, func(member *MemberRecord) { member.LastActiveAt = old2m })
		ls.mu.Unlock()

		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		defer wd.Stop()
		wd.SetWitnessStallTimeout(10 * time.Second)
		wd.SetActiveStallTimeout(25 * time.Millisecond)

		before := telemetry.Default().Watchdog.Snapshot()
		wd.tick()
		wd.Join()

		fed.mu.Lock()
		gotTick1 := slices.Clone(fed.cancels)
		fed.mu.Unlock()
		wantTrue(t, len(gotTick1) == 2, "expected cancels for offline peer + killed member only, got %+v", gotTick1)

		byMember1 := map[string]RemoteTaskCancelRequest{}
		for _, c := range gotTick1 {
			byMember1[c.MemberName] = c
		}
		rcOff, ok := byMember1[wOffline.Name]
		wantTrue(t, ok && rcOff.SwarmID == f.id && rcOff.Peer == "peer-offline-1" &&
			rcOff.TaskName == "t_act_offline" && rcOff.ConvID == wOffline.ConversationID &&
			rcOff.Reason == "watchdog_remote_peer_offline",
			"unexpected offline peer CancelRemoteTask: %+v", rcOff)
		rcKill, ok := byMember1[wKilled.Name]
		wantTrue(t, ok && rcKill.SwarmID == f.id && rcKill.Peer == "peer-dead-1" &&
			rcKill.TaskName == "t_act_killed" && rcKill.ConvID == wKilled.ConversationID &&
			rcKill.Reason == "watchdog_active_assignee_unavailable",
			"unexpected killed member CancelRemoteTask: %+v", rcKill)

		mid := telemetry.Default().Watchdog.Snapshot()
		wantEq(t, mid.ActiveEscalations-before.ActiveEscalations, uint64(2), "ActiveEscalations delta after tick 1")

		// Case B: advance +39m (total 41m > default 40m remoteActiveTimeout) -> wExpired cancels + escalates.
		h.advance(39 * time.Minute)
		wd.tick()
		wd.Join()

		fed.mu.Lock()
		gotAll := slices.Clone(fed.cancels)
		fed.mu.Unlock()
		wantTrue(t, len(gotAll) == 3, "expected 3rd cancel after 40m remoteActiveTimeout: %+v", gotAll)
		rcExp := gotAll[2]
		wantTrue(t, rcExp.SwarmID == f.id && rcExp.Peer == "peer-online-2" && rcExp.MemberName == wExpired.Name &&
			rcExp.TaskName == "t_act_expired" && rcExp.ConvID == wExpired.ConversationID &&
			rcExp.Reason == "watchdog_remote_lease_expired",
			"unexpected expired remote lease CancelRemoteTask: %+v", rcExp)

		after := telemetry.Default().Watchdog.Snapshot()
		wantEq(t, after.ActiveEscalations-before.ActiveEscalations, uint64(3), "ActiveEscalations delta after tick 2")

		prompt := h.ls.waitSentContains(t, f.coordConv, "t_act_expired", 2*time.Second)
		wantContains(t, prompt, "ACTIVE LEASE ESCALATION", "expired remote coordinator escalation")
		for _, m := range h.ls.sentFor(f.coordConv) {
			wantTrue(t, !strings.Contains(m.Prompt, "t_act_exec"), "exec:* task leaked into escalation: %+v", m)
		}
	})

	t.Run("StalledComlinkWitnessTimeoutCancelsRemoteReview", func(t *testing.T) {
		t0 := time.Date(2026, 12, 11, 4, 1, 0, 0, time.UTC)
		h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))
		f := h.initSwarm("conv-wd-rc-wit", "Watchdog Comlink Witness Cancel", "Cancel stalled remote comlink witness on escalation")
		fed := &cl1ProfileSelectFed{}
		f.mgr.SetFederationDispatcher(fed)

		wLocal := f.spawn("w-local", RoleWorker, "")
		vRemote := f.spawn("v-remote-wit", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-wit-1"
			r.StartParked = true
		})

		f.task("t_wit_remote", "Remote witness stall test", func(r *CreateTaskRequest) {
			r.Witnesses = []string{vRemote.Name}
		})
		f.claim("t_wit_remote", wLocal.Name)
		f.report("w-local", "t_wit_remote", "Patch ready")

		old := t0.Add(-2 * time.Minute)
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_wit_remote", func(task *TaskRecord) { task.ReportedAt = &old })
		mutateTaskForTest(ls, "t_wit_remote", func(task *TaskRecord) { task.UpdatedAt = old })
		ls.mu.Unlock()

		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		defer wd.Stop()
		wd.SetWitnessStallTimeout(25 * time.Millisecond)
		wd.SetWitnessEscalateTimeout(25 * time.Millisecond)
		wd.SetActiveStallTimeout(10 * time.Second)

		before := telemetry.Default().Watchdog.Snapshot()

		// Tick #1: witness re-wake grace period (no premature cancel yet).
		wd.tick()
		wd.Join()
		mid := telemetry.Default().Watchdog.Snapshot()
		wantEq(t, mid.WitnessRewokes-before.WitnessRewokes, uint64(1), "WitnessRewokes delta")
		fed.mu.Lock()
		wantEq(t, len(fed.cancels), 0, "expected 0 remote cancels during witness rewoke grace")
		fed.mu.Unlock()

		// Tick #2 past escalateTimeout: cancels stalled remote review and escalates to @coordinator.
		h.advance(40 * time.Millisecond)
		wd.tick()
		wd.Join()

		after := telemetry.Default().Watchdog.Snapshot()
		wantEq(t, after.WitnessEscalations-before.WitnessEscalations, uint64(1), "WitnessEscalations delta")

		fed.mu.Lock()
		gotCancels := slices.Clone(fed.cancels)
		fed.mu.Unlock()
		wantEq(t, len(gotCancels), 1, "expected 1 CancelRemoteTask on comlink witness timeout")
		rc := gotCancels[0]
		wantTrue(t, rc.SwarmID == f.id && rc.Peer == "peer-wit-1" && rc.MemberName == vRemote.Name &&
			rc.TaskName == "t_wit_remote" && rc.Generation == 1 && rc.ConvID == vRemote.ConversationID &&
			rc.Reason == "watchdog_witness_stall_timeout",
			"unexpected witness stall CancelRemoteTask: %+v", rc)

		prompt := h.ls.waitSentContains(t, f.coordConv, "WITNESS LIVENESS ESCALATION", 2*time.Second)
		wantContains(t, prompt, vRemote.Name, "coordinator witness escalation prompt")
	})

	t.Run("OnlineComlinkWitnessGetsRemoteGraceInsteadOf135sCancel", func(t *testing.T) {
		t0 := time.Date(2026, 12, 11, 4, 2, 0, 0, time.UTC)
		h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))
		f := h.initSwarm("conv-wd-rc-wit-online", "Watchdog Comlink Witness Grace", "Keep healthy online remote verifier alive past 135s")
		fed := &cl1ProfileSelectFed{
			dirPeers: []FederationPeerInfo{{PeerNumber: "peer-wit-online", State: "online", Online: true}},
		}
		f.mgr.SetFederationDispatcher(fed)

		wLocal := f.spawn("w-local-2", RoleWorker, "")
		vRemote := f.spawn("v-remote-wit-online", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-wit-online"
			r.StartParked = true
		})
		f.task("t_wit_online", "Remote review queued on busy hub", func(r *CreateTaskRequest) { r.Witnesses = []string{vRemote.Name} })
		f.claim("t_wit_online", wLocal.Name)
		f.report("w-local-2", "t_wit_online", "ready for hub review")

		old := t0.Add(-50 * time.Second)
		ls := f.live()
		ls.mu.Lock()
		mutateTaskForTest(ls, "t_wit_online", func(task *TaskRecord) { task.ReportedAt = &old })
		mutateTaskForTest(ls, "t_wit_online", func(task *TaskRecord) { task.UpdatedAt = old })
		ls.mu.Unlock()

		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		defer wd.Stop()
		wd.SetWitnessStallTimeout(defaultWitnessStallTimeout)
		wd.SetWitnessEscalateTimeout(defaultWitnessEscalateTimeout)
		wd.SetActiveStallTimeout(10 * time.Second)

		// Tick #1 past 45s: rewoke recorded, 0 cancels.
		wd.tick()
		wd.Join()

		// At +5m (well past 135s!): online peer must NOT be cancelled or escalated yet.
		h.advance(5 * time.Minute)
		wd.tick()
		wd.Join()
		fed.mu.Lock()
		wantEq(t, len(fed.cancels), 0, "online remote witness must not cancel at 5m (<10m remote grace)")
		fed.mu.Unlock()

		// Past 10m remote witness grace (+6m more = 11m after rewoke): cancels and escalates cleanly.
		h.advance(6 * time.Minute)
		wd.tick()
		wd.Join()
		fed.mu.Lock()
		gotCancels := slices.Clone(fed.cancels)
		fed.mu.Unlock()
		wantEq(t, len(gotCancels), 1, "expected 1 CancelRemoteTask after 10m remote witness grace")
		wantEq(t, gotCancels[0].Reason, "watchdog_witness_stall_timeout", "cancel reason")
	})

	t.Run("OnlineComlinkWitnessDeferredWhilePeerSaturatedOrQueued", func(t *testing.T) {
		t0 := time.Date(2026, 12, 11, 4, 20, 0, 0, time.UTC)
		h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))
		f := h.initSwarm("conv-wd-rc-wit-sat", "Watchdog Saturated Witness", "Do not cancel queued remote review while peer is saturated or earlier review holds witness")
		fed := &cl1ProfileSelectFed{
			dirPeers: []FederationPeerInfo{{PeerNumber: "peer-wit-sat", State: "online", Online: true, MaxLocalWorkers: 64, FreeSlots: 0}},
		}
		f.mgr.SetFederationDispatcher(fed)

		wLocal := f.spawn("w-local-sat", RoleWorker, "")
		vRemote := f.spawn("v-remote-wit-sat", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-wit-sat"
			r.StartParked = true
		})
		for i, tn := range []string{"t_sat_1", "t_sat_2"} {
			f.task(tn, "Queued remote review", func(r *CreateTaskRequest) { r.Witnesses = []string{vRemote.Name} })
			f.claim(tn, wLocal.Name)
			f.report("w-local-sat", tn, "ready")
			repAt := t0.Add(-time.Duration(60-i*5) * time.Second)
			ls := f.live()
			ls.mu.Lock()
			mutateTaskForTest(ls, tn, func(task *TaskRecord) { task.ReportedAt = &repAt; task.UpdatedAt = repAt })
			ls.mu.Unlock()
		}

		wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
		defer wd.Stop()
		wd.SetWitnessStallTimeout(defaultWitnessStallTimeout)
		wd.SetWitnessEscalateTimeout(defaultWitnessEscalateTimeout)
		wd.SetActiveStallTimeout(10 * time.Second)

		// Advance 12m in 4m ticks while peer stays saturated: neither review should cancel.
		for range 4 {
			wd.tick()
			wd.Join()
			h.advance(4 * time.Minute)
		}
		fed.mu.Lock()
		wantEq(t, len(fed.cancels), 0, "saturated online peer must not cancel queued remote reviews at 12m")
		fed.dirPeers[0].FreeSlots = 10
		fed.mu.Unlock()

		// Once peer clears saturation, t_sat_1 starts its fresh 10m grace while t_sat_2 stays deferred behind it.
		wd.tick()
		wd.Join()
		h.advance(11 * time.Minute)
		wd.tick()
		wd.Join()
		fed.mu.Lock()
		gotCancels := slices.Clone(fed.cancels)
		fed.mu.Unlock()
		wantEq(t, len(gotCancels), 1, "expected only head-of-queue t_sat_1 to cancel once peer has free slots")
		wantEq(t, gotCancels[0].TaskName, "t_sat_1", "expected oldest review to cancel first")
	})
}

func TestRemoteCancelModeA_WatchdogExpiredChildSwarmAndHasActiveChildGuard(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 4, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withStoppedWatchdog(), withClock(t0))

	fed := &cl1ProfileSelectFed{}
	h.mgr.SetFederationDispatcher(fed)

	root := h.initSwarm("conv-wd-ttl-rc", "TTL Child Remote Cancel Root", "Verify expired child swarm cancels comlink tasks",
		func(r *InitSwarmRequest) {
			r.Recursion = &RecursionPolicy{MaxDepth: 2, AllowParallelBranch: true}
		})
	wantTrue(t, !h.mgr.hasActiveChildSwarmsForWatchdog(), "expected false before sprouting child swarm")

	parentW := root.spawn("w-parent", RoleWorker, "")
	root.task("t_parent", "Delegate work")
	root.claim("t_parent", parentW.Name)

	child := root.sprout(parentW.Name, "t_parent", "Expiring Child", func(r *InitSwarmRequest) {
		r.TTLSeconds = 30
		r.IdleTTLSeconds = 600
	})
	wantTrue(t, h.mgr.hasActiveChildSwarmsForWatchdog(), "expected true while child swarm is active")

	vChild := child.spawn("v-child", RoleVerifier, "", func(r *SpawnMemberRequest) {
		r.StartParked = true
	})
	cWorker := child.spawn("w-child-remote", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-child-1"
	})
	child.task("t_child_work", "Remote child work", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.Witnesses = []string{vChild.Name}
	})
	child.claim("t_child_work", cWorker.Name)

	wd := newSwarmWatchdog(h.mgr, h.ls, 25*time.Millisecond)
	defer wd.Stop()
	wd.SetWitnessStallTimeout(10 * time.Second)
	wd.SetActiveStallTimeout(10 * time.Second)

	h.advance(35 * time.Second)
	wd.tick()
	wd.Join()

	wantTrue(t, !h.mgr.hasActiveChildSwarmsForWatchdog(), "expected false after child swarm TTL expiration")
	wantEq(t, child.state().Status, SwarmStatusPruned, "expected child swarm pruned on deadline")

	fed.mu.Lock()
	gotCancels := slices.Clone(fed.cancels)
	fed.mu.Unlock()
	wantEq(t, len(gotCancels), 2, "expected member-wide teardown cancel and task-scoped expired child cancel")
	teardown := gotCancels[0]
	wantTrue(t, teardown.SwarmID == child.id && teardown.Peer == "peer-child-1" && teardown.MemberName == cWorker.Name &&
		teardown.TaskName == "" && teardown.Generation == 0 && teardown.Reason == "swarm_teardown",
		"unexpected teardown CancelRemoteTask: %+v", teardown)
	rc := gotCancels[1]
	wantTrue(t, rc.SwarmID == child.id && rc.Peer == "peer-child-1" && rc.MemberName == cWorker.Name &&
		rc.TaskName == "t_child_work" && rc.Generation == 1 && rc.ConvID == cWorker.ConversationID &&
		rc.Reason == "child_swarm_ttl_expired",
		"unexpected expired child CancelRemoteTask: %+v", rc)
}

package swarm

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

func TestEligibilityWireWake_EngineWakerGuardsBlockIneligibleAndPermitEligible(t *testing.T) {
	// Do NOT manually install SetScheduleGuard or SetPreSendGuard: verify engine.go wires both.
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 5*time.Millisecond))
	h.mgr.waker.SetHostDelivery(nil)
	h.mgr.waker.SetExternalWakeCallback(nil)

	f := h.initSwarm("coord-wire-wk", "Wire wake guards", "Verify engine-wired wake guards", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w1", RoleWorker, "flash-next", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	f.task("t1", "write task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/wire.go"}
	})
	f.claim("t1", w.Name, func(r *ClaimTaskRequest) {
		r.SuppressWake = true
	})
	liveEnum := f.state().Members[w.Name].ModelEnum

	waitSent := func(want int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if len(h.ls.sentFor(w.ConversationID)) == want {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("sent count = %d, want %d", len(h.ls.sentFor(w.ConversationID)), want)
	}

	// Eligible worker wake delivers through hostDelivery == nil (SendUserCascadeMessage).
	sentBefore := len(h.ls.sentFor(w.ConversationID))
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: liveEnum, taskName: "t1", seq: 1, urgent: true, commitment: true,
		reason: "eligible wake", actionPrompt: "eligible wake",
	})
	waitSent(sentBefore + 1)
	sent := h.ls.sentFor(w.ConversationID)
	wantTrue(t, strings.Contains(sent[len(sent)-1].Prompt, "eligible wake"), "expected seq 1 eligible wake prompt, got %q", sent[len(sent)-1].Prompt)
	sentAfterEligible := len(sent)

	// ScheduleGuard blocks ineligible model override before queueing.
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: "review-specialist", taskName: "t1", seq: 2, urgent: true, commitment: true,
		reason: "blocked at schedule",
	})
	time.Sleep(40 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(w.ConversationID)), sentAfterEligible, "schedule guard must block ineligible wake")

	// PreSendGuard blocks wake when member becomes ineligible after queueing and before flush.
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID: f.id, memberName: w.Name, convID: w.ConversationID,
		modelEnum: liveEnum, taskName: "t1", seq: 3, debounce: 120 * time.Millisecond, commitment: true,
		reason: "mutated before flush",
	})
	wantTrue(t, h.mgr.waker.Pending(f.id, w.Name), "seq 3 wake must be queued pending before eligibility mutation")
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w.Name, func(m *MemberRecord) {
		m.ModelEnum = "review-specialist"
		m.ModelLabel = "review-specialist"
	})
	ls.mu.Unlock()
	time.Sleep(220 * time.Millisecond)
	wantEq(t, len(h.ls.sentFor(w.ConversationID)), sentAfterEligible, "pre-send guard must block wake after eligibility drift")
}

func TestEligibilityWireWake_ExecWakeHonorsPreSendGuard(t *testing.T) {
	router := swarmruntime.NewWakeRouter(nil, 5*time.Millisecond, nil, 4, nil)
	defer router.Stop()

	var execCalls atomic.Int32
	var mu sync.Mutex
	var obs []swarmruntime.WakeObservation
	router.SetExecutableWake(func(_ context.Context, _ *swarmruntime.WakeObservation) (bool, error) {
		execCalls.Add(1)
		return true, nil
	})
	router.SetObserver(func(o swarmruntime.WakeObservation) {
		mu.Lock()
		obs = append(obs, o)
		mu.Unlock()
	})
	waitObs := func(want int) []swarmruntime.WakeObservation {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			n := len(obs)
			cp := append([]swarmruntime.WakeObservation(nil), obs...)
			mu.Unlock()
			if n >= want {
				return cp
			}
			time.Sleep(10 * time.Millisecond)
		}
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("observed %d wake events, want >= %d: %+v", len(obs), want, obs)
		return nil
	}

	convID := activeconv.ExecConvID("swm-exec-guard", "helper")
	router.SetPreSendGuard(func(_ context.Context, o swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
		if p.CascadeID != convID || o.ConversationID != convID || p.PlanModel != o.ModelEnum {
			t.Errorf("unexpected preSendGuard args: obs=%+v params=%+v", o, p)
		}
		return errors.New("denied by guard")
	})
	router.ScheduleEvent(swarmruntime.WakeRequest{
		SwarmID: "swm-exec-guard", MemberName: "helper", ConvID: convID,
		ModelEnum: "flash-next", Seq: 1, Urgent: true, Commitment: true, Reason: "blocked exec",
	})
	got := waitObs(1)
	wantEq(t, execCalls.Load(), int32(0), "blocked exec wake must not invoke execWake")
	wantEq(t, got[0].Kind, swarmruntime.WakeDeferred, "blocked exec wake observation kind")
	wantContains(t, got[0].Reason, "wake blocked", "blocked exec wake observation reason")

	router.SetPreSendGuard(func(_ context.Context, _ swarmruntime.WakeObservation, _ lsclient.SendMessageParams) error {
		return nil
	})
	router.ScheduleEvent(swarmruntime.WakeRequest{
		SwarmID: "swm-exec-guard", MemberName: "helper", ConvID: convID,
		ModelEnum: "flash-next", Seq: 2, Urgent: true, Commitment: true, Reason: "allowed exec",
	})
	got = waitObs(2)
	wantEq(t, execCalls.Load(), int32(1), "allowed exec wake must invoke execWake once")
	wantEq(t, got[1].Kind, swarmruntime.WakeDelivered, "allowed exec wake observation kind")
}

func TestEligibilityWireWake_CoalesceCoordWakesKeepsCancelRemoteSeparate(t *testing.T) {
	in := []wakeRequest{
		{
			swarmID: "swm-coal", memberName: RoleCoordinator, convID: "conv-coord",
			seq: 1, taskName: "t1", generation: 2, deliveryKey: "dk-1",
			reason: "local update", actionPrompt: "- local",
		},
		{
			swarmID: "swm-coal", memberName: RoleCoordinator, convID: "conv-coord",
			seq: 2, taskName: "t1", generation: 2, deliveryKey: "dk-1",
			cancelRemote: true, peer: "peer-1",
			reason: "remote cancel", actionPrompt: "- cancel",
		},
	}
	out := coalesceCoordWakes(in)
	wantEq(t, len(out), 2, "cancelRemote must stay separate from ordinary local coord wake")
	wantTrue(t, !out[0].cancelRemote, "ordinary coord wake must keep cancelRemote=false")
	wantTrue(t, out[1].cancelRemote, "cancelRemote coord wake must keep cancelRemote=true")
	wantEq(t, out[0].reason, "local update", "ordinary reason preserved")
	wantEq(t, out[1].reason, "remote cancel", "cancelRemote reason preserved")
}

func TestEligibilityWireWake_ReadOnlyChildUnboundSpawnAllowsWorkerAndBlocksWriteTask(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	parent := h.initSwarm("coord-ro-parent", "Read-only parent", "Delegate read-only work", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	pw := parent.spawn("pw", RoleWorker, "flash-next", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	parent.task("ro_parent_task", "Inspect docs without edits", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.ReadPaths = []string{"docs/"}
	})
	parent.claim("ro_parent_task", pw.Name)

	child := parent.sprout(pw.Name, "ro_parent_task", "Read-only child", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})

	// Unbound SpawnMember (TaskName == "") succeeds for eligible non-explorer worker.
	cw := child.spawn("cw", RoleWorker, "pro-next", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	wantTrue(t, cw != nil && cw.Name == "cw", "unbound eligible worker should spawn in read-only child")

	// Creating/claiming an explicit write task in that same read-only child fails closed with deny:existing_policy.
	wt := child.task("write_in_ro", "Attempt write in read-only child", func(r *CreateTaskRequest) {
		r.ReadOnly = false
		r.OwnedPaths = []string{"pkg/bad.go"}
	})
	_, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: child.id, CallerConvID: cw.ConversationID, TaskName: wt.Name,
	})
	if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyExistingPolicy) {
		t.Fatalf("claim write task in read-only child = %v, want %s", err, modelguide.OutcomeDenyExistingPolicy)
	}

	// Bound SpawnMember (TaskName != "") targeting a write task also fails closed with deny:existing_policy.
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: child.id, CallerConvID: child.coordConv, Name: "cw-bound",
		Role: RoleWorker, Model: "pro-next", ProviderFamily: "google",
		Brief: "Bound write attempt", TaskName: wt.Name, StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyExistingPolicy) {
		t.Fatalf("bound spawn on write task in read-only child = %v, want %s", err, modelguide.OutcomeDenyExistingPolicy)
	}
}

func TestEligibilityWireWake_CheckMemberModelGuideResetsFamily(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("coord-fam-reset", "Family reset check", "Verify checkMemberModelGuideLocked resets family", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.RequireStrictCrossFamily = true
	})
	w1 := f.spawn("w1", RoleWorker, "flash-next", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	v1 := f.spawn("v1", RoleVerifier, "gpt-6.3-astra", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "openai"
	})
	f.task("t1", "Cross-family reviewed task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/fam.go"}
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t1", w1.Name)

	ls := f.live()
	ls.mu.Lock()
	defer ls.mu.Unlock()

	// Verify candidateMemberWithModel resets both ModelFamily and ProviderFamily across OpenAI <-> Google.
	candG := candidateMemberWithModel(v1, w1.ModelEnum, w1.ModelLabel, "flash-next")
	wantEq(t, candG.ModelFamily, "google", "candidateMemberWithModel must reset ModelFamily to google")
	wantEq(t, candG.ProviderFamily, "google", "candidateMemberWithModel must reset ProviderFamily to google")

	stale := cloneMember(v1)
	stale.ModelEnum = w1.ModelEnum
	stale.ModelLabel = w1.ModelLabel
	stale.ModelFamily = "google"
	stale.ProviderFamily = "google"
	candO := candidateMemberWithModel(stale, "gpt-6.3-astra", "GPT-6.3 Astra", "gpt-6.3-astra")
	wantEq(t, candO.ModelFamily, "openai", "candidateMemberWithModel must reset ModelFamily to openai")
	wantEq(t, candO.ProviderFamily, "openai", "candidateMemberWithModel must reset ProviderFamily to openai")

	// checkMemberModelGuideLocked rejects review-specialist for active write work and permits OpenAI override when stale family is google.
	if err := checkMemberModelGuideLocked(ls, w1, "", "review-specialist", "review-specialist", "review-specialist"); err == nil {
		t.Fatal("expected checkMemberModelGuideLocked to reject review-specialist override on active write task")
	}
	if err := checkMemberModelGuideLocked(ls, stale, "", "gpt-6.3-astra", "GPT-6.3 Astra", "gpt-6.3-astra"); err != nil {
		t.Fatalf("expected explicit OpenAI override to reset stale Google family and pass, got %v", err)
	}
}

func TestEligibilityWireWake_LocalCancelStopWakeDeliveredAndOrdinaryStaleBlocked(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 5*time.Millisecond))
	h.mgr.waker.SetHostDelivery(nil)
	h.mgr.waker.SetExternalWakeCallback(nil)

	f := h.initSwarm("coord-cancel-stop", "Cancel stop wake", "Verify local STOP task cancelled wake delivery", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w1 := f.spawn("w1", RoleWorker, "flash-next", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	w2 := f.spawn("w2", RoleWorker, "flash-next", parked, func(r *SpawnMemberRequest) {
		r.ProviderFamily = "google"
	})
	f.task("t1", "Cancellable task", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/cancel.go"}
	})
	f.claim("t1", w1.Name)
	sentBefore := len(h.ls.sentFor(w1.ConversationID))

	_, err := h.mgr.CancelTask(CancelTaskRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t1", Reason: "scope dropped",
	})
	noErr(t, err, "CancelTask")

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(h.ls.sentFor(w1.ConversationID)) > sentBefore {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	wantTrue(t, len(h.ls.sentFor(w1.ConversationID)) > sentBefore, "local STOP task cancelled wake must deliver to eligible prior assignee")

	// Ordinary stale wake for cancelled task (without stop-cancel key) must remain blocked.
	if err := h.mgr.checkWakeEligibility(wakeRequest{
		swarmID: f.id, memberName: w1.Name, convID: w1.ConversationID, modelEnum: w1.ModelEnum,
		taskName: "t1", generation: 0, seq: 99, reason: "stale ordinary wake",
	}); err == nil {
		t.Fatal("ordinary stale wake for cancelled task must be blocked")
	}

	// Spoofed stop-cancel key for a member who was NOT the prior assignee must be blocked.
	if err := h.mgr.checkWakeEligibility(wakeRequest{
		swarmID: f.id, memberName: w2.Name, convID: w2.ConversationID, modelEnum: w2.ModelEnum,
		taskName: "t1", generation: 0, deliveryKey: "stop-cancel-t1-g0", seq: 100, reason: "spoofed cancel",
	}); err == nil {
		t.Fatal("spoofed stop-cancel wake for non-assignee must be blocked")
	}

	// If prior assignee becomes ineligible for the task, even stop-cancel must not bypass eligibility.
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, w1.Name, func(m *MemberRecord) {
		m.ModelEnum = "review-specialist"
		m.ModelLabel = "review-specialist"
	})
	ls.mu.Unlock()
	if err := h.mgr.checkWakeEligibility(wakeRequest{
		swarmID: f.id, memberName: w1.Name, convID: w1.ConversationID, modelEnum: "review-specialist",
		taskName: "t1", generation: 0, deliveryKey: "stop-cancel-t1-g0", seq: 101, reason: "ineligible cancel",
	}); err == nil {
		t.Fatal("ineligible prior assignee must not bypass eligibility via stop-cancel wake")
	}
}

func TestEligibilityWireWake_SoloWorkspaceBusWakes(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 6, 0, 0, 0, time.UTC)
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker(), withClock(t0))
	wsKey := activeconv.NormalizeWorkspaceKey(t.TempDir())
	soloConv := "conv-solo-guard-01"
	sess, err := h.mgr.WorkspaceJoin(WorkspaceJoinRequest{
		WSKey:        wsKey,
		CallerConvID: soloConv,
		Label:        "solo-guard",
		TTLSeconds:   120,
	})
	noErr(t, err, "WorkspaceJoin")
	if sess == nil || !strings.HasPrefix(sess.SessionID, "conv:") {
		t.Fatalf("unexpected solo session: %+v", sess)
	}
	soloSwarm := "workspace:" + wsKey
	validReq := wakeRequest{
		swarmID:    soloSwarm,
		memberName: sess.SessionID,
		convID:     soloConv,
		seq:        1,
		reason:     "workspace peer message",
		urgentPeer: true,
	}
	validObs := swarmruntime.WakeObservation{
		SwarmID:        soloSwarm,
		MemberName:     sess.SessionID,
		ConversationID: soloConv,
		Seq:            1,
		Reason:         "workspace peer message",
	}
	validParams := lsclient.SendMessageParams{CascadeID: soloConv, Prompt: "ping"}

	// Positive: registered non-expired solo conv passes both schedule and pre-send guards.
	noErr(t, h.mgr.checkWakeEligibility(validReq), "checkWakeEligibility valid solo")
	noErr(t, h.mgr.CheckWakeSendEligibility(context.Background(), validObs, validParams), "CheckWakeSendEligibility valid solo")

	// Negative matrix across both checkWakeEligibility and CheckWakeSendEligibility.
	badCases := []struct {
		name   string
		req    wakeRequest
		obs    swarmruntime.WakeObservation
		params lsclient.SendMessageParams
	}{
		{
			name: "unregistered_conv_id",
			req: func() wakeRequest {
				r := validReq
				r.convID = "conv-unregistered-99"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.ConversationID = "conv-unregistered-99"
				return o
			}(),
			params: lsclient.SendMessageParams{CascadeID: "conv-unregistered-99", Prompt: "ping"},
		},
		{
			name: "wrong_ws_key",
			req: func() wakeRequest {
				r := validReq
				r.swarmID = "workspace:" + wsKey + "-other"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.SwarmID = "workspace:" + wsKey + "-other"
				return o
			}(),
			params: validParams,
		},
		{
			name: "spoofed_member_name",
			req: func() wakeRequest {
				r := validReq
				r.memberName = "conv:spoofed"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.MemberName = "conv:spoofed"
				return o
			}(),
			params: validParams,
		},
		{
			name: "comlink_conv_id",
			req: func() wakeRequest {
				r := validReq
				r.convID = "comlink:peer-1:solo"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.ConversationID = "comlink:peer-1:solo"
				return o
			}(),
			params: lsclient.SendMessageParams{CascadeID: "comlink:peer-1:solo", Prompt: "ping"},
		},
		{
			name: "non_empty_task_name",
			req: func() wakeRequest {
				r := validReq
				r.taskName = "t1"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.TaskName = "t1"
				return o
			}(),
			params: validParams,
		},
		{
			name: "review_true",
			req: func() wakeRequest {
				r := validReq
				r.review = true
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.Review = true
				return o
			}(),
			params: validParams,
		},
		{
			name: "cancel_remote_true",
			req: func() wakeRequest {
				r := validReq
				r.cancelRemote = true
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.Generation = 1
				return o
			}(),
			params: validParams,
		},
		{
			name: "carries_model_enum",
			req: func() wakeRequest {
				r := validReq
				r.modelEnum = "gemini-2-5-pro"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.ModelEnum = "gemini-2-5-pro"
				return o
			}(),
			params: lsclient.SendMessageParams{CascadeID: soloConv, PlanModel: "gemini-2-5-pro", Prompt: "ping"},
		},
		{
			name: "mismatched_dest_cascade",
			req: func() wakeRequest {
				r := validReq
				r.reason = "review requested on task t1"
				return r
			}(),
			obs:    validObs,
			params: lsclient.SendMessageParams{CascadeID: "conv-other-dest", Prompt: "ping"},
		},
		{
			name: "combined_workspace_spoofed_comlink_cancel_remote",
			req: wakeRequest{
				swarmID:      soloSwarm,
				memberName:   "conv:spoofed",
				convID:       "comlink:peer-1:solo",
				cancelRemote: true,
				seq:          2,
				reason:       "workspace cancel spoof",
			},
			obs: swarmruntime.WakeObservation{
				SwarmID:        soloSwarm,
				MemberName:     "conv:spoofed",
				ConversationID: "comlink:peer-1:solo",
				Seq:            2,
				Reason:         "workspace cancel spoof",
			},
			params: lsclient.SendMessageParams{CascadeID: "comlink:peer-1:solo", Prompt: "ping"},
		},
		{
			name: "combined_workspace_registered_comlink_cancel_remote",
			req: wakeRequest{
				swarmID:      soloSwarm,
				memberName:   sess.SessionID,
				convID:       "comlink:peer-1:solo",
				cancelRemote: true,
				seq:          3,
				reason:       "workspace cancel registered",
			},
			obs: swarmruntime.WakeObservation{
				SwarmID:        soloSwarm,
				MemberName:     sess.SessionID,
				ConversationID: "comlink:peer-1:solo",
				Seq:            3,
				Reason:         "workspace cancel registered",
			},
			params: lsclient.SendMessageParams{CascadeID: "comlink:peer-1:solo", Prompt: "ping"},
		},
		{
			name: "non_empty_delivery_key",
			req: func() wakeRequest {
				r := validReq
				r.deliveryKey = "report-t1-g1-s1"
				return r
			}(),
			obs: func() swarmruntime.WakeObservation {
				o := validObs
				o.DeliveryKey = "report-t1-g1-s1"
				return o
			}(),
			params: validParams,
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := h.mgr.checkWakeEligibility(tc.req); err == nil {
				t.Fatalf("checkWakeEligibility allowed invalid solo wake (%s)", tc.name)
			}
			if err := h.mgr.CheckWakeSendEligibility(context.Background(), tc.obs, tc.params); err == nil {
				t.Fatalf("CheckWakeSendEligibility allowed invalid solo wake (%s)", tc.name)
			}
		})
	}

	// Direct checks across all wake entrypoints for workspace: and WORKSPACE: cancel_remote,
	// while ordinary non-workspace synthetic comlink: remote cancellation remains allowed.
	for _, wsID := range []string{soloSwarm, "WORKSPACE:" + wsKey} {
		wsCancelReq := wakeRequest{
			swarmID:      wsID,
			memberName:   "conv:spoofed",
			convID:       "comlink:peer-1:solo",
			cancelRemote: true,
			seq:          4,
		}
		if _, ok := h.mgr.validateCancelOnlyRemoteWake(wsCancelReq); ok {
			t.Fatalf("validateCancelOnlyRemoteWake must reject %q even for synthetic comlink: convID", wsID)
		}
		if err := h.mgr.checkWakeEligibility(wsCancelReq); err == nil {
			t.Fatalf("checkWakeEligibility must reject %q cancel_remote wake", wsID)
		}
		if err := h.mgr.checkReviewWakeEligibility(wsCancelReq); err == nil {
			t.Fatalf("checkReviewWakeEligibility must reject %q cancel_remote wake", wsID)
		}
		if _, ok := h.mgr.prepareGuardedWake(context.Background(), wsCancelReq, "wake", false); ok {
			t.Fatalf("prepareGuardedWake must reject %q cancel_remote wake", wsID)
		}
		if err := h.mgr.CheckWakeSendEligibility(context.Background(), swarmruntime.WakeObservation{
			SwarmID: wsID, MemberName: sess.SessionID, ConversationID: soloConv, Seq: 4,
		}, validParams); wsID != soloSwarm && err == nil {
			t.Fatalf("CheckWakeSendEligibility must reject uppercase %q solo wake", wsID)
		}
	}
	ordCancelReq := wakeRequest{
		swarmID:      "swm-ordinary-remote",
		memberName:   "w-rem",
		convID:       "comlink:peer-1:w-rem",
		cancelRemote: true,
		seq:          5,
	}
	if _, ok := h.mgr.validateCancelOnlyRemoteWake(ordCancelReq); !ok {
		t.Fatal("ordinary non-workspace synthetic comlink: cancel_remote must pass validateCancelOnlyRemoteWake")
	}
	if err := h.mgr.checkWakeEligibility(ordCancelReq); err != nil {
		t.Fatalf("ordinary non-workspace synthetic comlink: cancel_remote must remain allowed: %v", err)
	}

	// Expired solo session must be blocked on both guards.
	h.advance(5 * time.Minute)
	if err := h.mgr.checkWakeEligibility(validReq); err == nil {
		t.Fatal("checkWakeEligibility allowed expired solo session")
	}
	if err := h.mgr.CheckWakeSendEligibility(context.Background(), validObs, validParams); err == nil {
		t.Fatal("CheckWakeSendEligibility allowed expired solo session")
	}
}

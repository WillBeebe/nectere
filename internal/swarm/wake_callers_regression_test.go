package swarm

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

func TestWakeCallers_NewCommitmentWakeSetsFreshStatus(t *testing.T) {
	mem := &MemberRecord{
		Name:           "v1",
		ConversationID: "conv-v1-commit",
		ModelEnum:      "MODEL_TEST",
		State:          MemberStateWorking,
	}
	wk, ok := newCommitmentWake("swm-1", "v1", mem, 7, "review requested", "- Review task", true, false)
	wantTrue(t, ok, "expected commitment wake for active member")
	wantTrue(t, wk.commitment, "commitment must be true")
	wantTrue(t, wk.freshStatus, "freshStatus must be true for commitment wakes")
	wantTrue(t, wk.urgent, "urgent must be preserved")
	wantEq(t, wk.seq, uint64(7), "seq")
	wantEq(t, wk.convID, mem.ConversationID, "convID")
	wantEq(t, wk.modelEnum, mem.ModelEnum, "modelEnum")

	// Nearest exceptions: nil, killed, or empty conversation ID return false.
	if _, ok := newCommitmentWake("swm-1", "v1", nil, 7, "r", "p", true, false); ok {
		t.Fatal("expected false for nil member")
	}
	killed := *mem
	killed.State = MemberStateKilled
	if _, ok := newCommitmentWake("swm-1", "v1", &killed, 7, "r", "p", true, false); ok {
		t.Fatal("expected false for killed member")
	}
	noConv := *mem
	noConv.ConversationID = ""
	if _, ok := newCommitmentWake("swm-1", "v1", &noConv, 7, "r", "p", true, false); ok {
		t.Fatal("expected false for member without conversation ID")
	}

	// Verify runtime semantics: after a 400 failed_precondition on seq, a freshStatus=false
	// unkeyed wake at the same seq is suppressed, while newCommitmentWake queues and delivers.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: cannot send message: ongoing turn"}`))
	}))
	defer srv.Close()
	client := lsclient.New(srv.URL, "csrf-tok")

	var attempts atomic.Int32
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	h.mgr.waker.SetPreconditionBackoffForTests(400*time.Millisecond, 600*time.Millisecond)
	h.mgr.waker.SetHostDelivery(func(ctx context.Context, _ swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
		if attempts.Add(1) == 1 {
			return client.SendUserCascadeMessage(ctx, p)
		}
		return nil
	})

	f := h.initSwarm("conv-coord-commit-wake", "Commitment Wake FreshStatus", "newCommitmentWake survives precondition suppression")
	w1 := f.spawn("w1", RoleWorker, "")
	waitWakerIdle(t, h.mgr, f.id, RoleCoordinator, 2*time.Second)
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	targetMem := f.state().Members[w1.Name]
	targetSeq := f.state().BoardSeq + 10
	attempts.Store(0)

	// Trigger initial failed_precondition failure at targetSeq.
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:    f.id,
		memberName: w1.Name,
		convID:     targetMem.ConversationID,
		modelEnum:  targetMem.ModelEnum,
		seq:        targetSeq,
		reason:     "seed failure",
		urgent:     true,
	})
	waitFor(t, 2*time.Second, "initial failed_precondition attempt recorded", func() bool {
		return attempts.Load() >= 1 && h.mgr.waker.IsPrecondBackedOff(targetMem.ConversationID, targetSeq)
	})
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	// Stale non-fresh unkeyed wake at targetSeq must be suppressed.
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:     f.id,
		memberName:  w1.Name,
		convID:      targetMem.ConversationID,
		modelEnum:   targetMem.ModelEnum,
		seq:         targetSeq,
		reason:      "non-fresh duplicate",
		freshStatus: false,
	})
	wantTrue(t, !h.mgr.waker.Pending(f.id, w1.Name), "expected non-fresh wake suppressed under precondition backoff")

	// Commitment wake from newCommitmentWake (freshStatus=true) must queue and deliver.
	cw, ok := newCommitmentWake(f.id, w1.Name, targetMem, targetSeq, "commitment follow-up", "- Act now", true, false)
	wantTrue(t, ok, "newCommitmentWake")
	h.mgr.waker.ScheduleEvent(cw)
	wantTrue(t, h.mgr.waker.Pending(f.id, w1.Name), "expected commitment wake queued behind precondition backoff")
	waitFor(t, 2*time.Second, "commitment wake delivered after backoff", func() bool {
		return attempts.Load() >= 2
	})
}

func TestWakeCallers_CoalescedCoordWakesPreserveFieldsFromTail(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-coalesce", "Coalesced Coord Wakes", "preserve fields from coordWakes[1:]")

	var mu sync.Mutex
	var captured []wakeRequest
	// Isolate coalesceCoordWakes field preservation from engine ScheduleGuard using synthetic task IDs.
	h.mgr.waker.SetScheduleGuard(nil)
	h.mgr.waker.SetExternalWakeCallback(func(wk wakeRequest) bool {
		mu.Lock()
		captured = append(captured, wk)
		mu.Unlock()
		return true
	})

	drain := func() []wakeRequest {
		mu.Lock()
		defer mu.Unlock()
		out := append([]wakeRequest(nil), captured...)
		captured = nil
		return out
	}

	// Case 1: compatible non-zero atomic identity (matching after whitespace trim);
	// ordinary local coord wakes coalesce while cancelRemote stays strictly separate.
	h.mgr.dispatchPostUnlockSettlementWakes(f.live(), "conv-v1", []wakeRequest{
		{
			swarmID:      f.id,
			memberName:   RoleCoordinator,
			convID:       "   ",
			seq:          10,
			fanIn:        true,
			taskName:     " t-tail ",
			generation:   3,
			deliveryKey:  "  coord-t-tail-g3 ",
			reason:       "first reason",
			actionPrompt: "- first prompt",
		},
		{
			swarmID:      f.id,
			memberName:   RoleCoordinator,
			convID:       "conv-coord-coalesce",
			modelEnum:    "MODEL_COORD",
			seq:          14,
			urgent:       true,
			urgentPeer:   true,
			commitment:   true,
			freshStatus:  true,
			taskName:     "t-tail",
			generation:   3,
			dissenter:    "v1",
			peer:         "peer-a",
			deliveryKey:  "coord-t-tail-g3",
			reason:       "second reason",
			actionPrompt: "- second prompt",
		},
		{
			swarmID:      f.id,
			memberName:   RoleCoordinator,
			convID:       "conv-coord-coalesce",
			modelEnum:    "MODEL_COORD",
			seq:          15,
			urgent:       true,
			cancelRemote: true,
			taskName:     "t-tail",
			generation:   3,
			peer:         "peer-a",
			deliveryKey:  "coord-t-tail-g3",
			reason:       "cancel remote reason",
			actionPrompt: "- cancel remote prompt",
		},
	}, nil, false, true, false)

	gotList := drain()
	wantEq(t, len(gotList), 2, "expected ordinary local wake and cancelRemote wake to remain separate")
	got := gotList[0]
	wantEq(t, got.seq, uint64(14), "merged seq")
	wantEq(t, got.convID, "conv-coord-coalesce", "merged convID")
	wantEq(t, got.modelEnum, "MODEL_COORD", "merged modelEnum")
	wantTrue(t, got.urgent, "merged urgent")
	wantTrue(t, !got.fanIn, "merged fanIn cleared when urgent")
	wantTrue(t, got.urgentPeer, "merged urgentPeer")
	wantTrue(t, got.commitment, "merged commitment")
	wantTrue(t, got.freshStatus, "merged freshStatus")
	wantTrue(t, !got.cancelRemote, "ordinary merged wake must not absorb cancelRemote")
	wantEq(t, got.taskName, "t-tail", "merged taskName")
	wantEq(t, got.generation, uint64(3), "merged generation")
	wantEq(t, got.dissenter, "v1", "merged dissenter")
	wantEq(t, got.peer, "peer-a", "merged peer")
	wantEq(t, got.deliveryKey, "coord-t-tail-g3", "merged deliveryKey")
	wantContains(t, got.reason, "first reason", "merged reason first")
	wantContains(t, got.reason, "second reason", "merged reason second")
	wantContains(t, got.actionPrompt, "- first prompt", "merged prompt first")
	wantContains(t, got.actionPrompt, "- second prompt", "merged prompt second")
	gotCancel := gotList[1]
	wantTrue(t, gotCancel.cancelRemote, "separate cancelRemote wake preserved")
	wantEq(t, gotCancel.seq, uint64(15), "cancelRemote seq")
	wantContains(t, gotCancel.reason, "cancel remote reason", "cancelRemote reason")

	// Case 2: compatible blank-identity wakes coalesce (WitnessReviewBatch path) while
	// a wake with a non-zero identity stays separate so no key is misattributed.
	h.mgr.dispatchPostUnlockSettlementWakes(f.live(), "conv-v1", []wakeRequest{
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 15, fanIn: true, reason: "blank-a", actionPrompt: "- blank-a"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 16, taskName: "  ", deliveryKey: "  ", urgent: true, commitment: true, freshStatus: true, reason: "blank-b", actionPrompt: "- blank-b"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 17, taskName: "t-tail", generation: 3, deliveryKey: "coord-t-tail-g3", reason: "keyed", actionPrompt: "- keyed"},
	}, nil, false, true, false)

	gotList = drain()
	wantEq(t, len(gotList), 2, "blank wakes coalesce separately from keyed wake")
	wantEq(t, gotList[0].seq, uint64(16), "blank coalesced seq")
	wantEq(t, gotList[0].taskName, "", "blank taskName")
	wantEq(t, gotList[0].generation, uint64(0), "blank generation")
	wantEq(t, gotList[0].deliveryKey, "", "blank deliveryKey trimmed")
	wantTrue(t, gotList[0].urgent && !gotList[0].fanIn && gotList[0].commitment && gotList[0].freshStatus, "blank flags preserved")
	wantContains(t, gotList[0].reason, "blank-a", "blank reason a")
	wantContains(t, gotList[0].reason, "blank-b", "blank reason b")
	wantEq(t, gotList[1].taskName, "t-tail", "keyed wake kept separate")
	wantEq(t, gotList[1].generation, uint64(3), "keyed generation")
	wantEq(t, gotList[1].deliveryKey, "coord-t-tail-g3", "keyed deliveryKey")

	// Case 3: cross-task / whitespace-key / newer-gen sequence (regression for fabricated identity):
	// t-head/g1 blank + t-other/g9 k-tail + t-head/g2 k-head-g2 must produce 3 distinct wakes
	// with zero cross-pairing and zero dropped keys.
	h.mgr.dispatchPostUnlockSettlementWakes(f.live(), "conv-v1", []wakeRequest{
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 20, taskName: "t-head", generation: 1, deliveryKey: "   ", reason: "head", actionPrompt: "- head"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 21, taskName: "t-other", generation: 9, deliveryKey: "k-tail", reason: "other", actionPrompt: "- other"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 22, taskName: "t-head", generation: 2, deliveryKey: "k-head-g2", reason: "same-task-newer-gen", actionPrompt: "- newer-gen"},
	}, nil, false, true, false)

	gotList = drain()
	wantEq(t, len(gotList), 3, "expected 3 separate wakes for incompatible identities")
	wantEq(t, gotList[0].taskName, "t-head", "wake 0 taskName")
	wantEq(t, gotList[0].generation, uint64(1), "wake 0 generation")
	wantEq(t, gotList[0].deliveryKey, "", "wake 0 deliveryKey stays empty (no k-tail steal)")
	wantEq(t, gotList[1].taskName, "t-other", "wake 1 taskName")
	wantEq(t, gotList[1].generation, uint64(9), "wake 1 generation")
	wantEq(t, gotList[1].deliveryKey, "k-tail", "wake 1 deliveryKey preserved")
	wantEq(t, gotList[2].taskName, "t-head", "wake 2 taskName")
	wantEq(t, gotList[2].generation, uint64(2), "wake 2 generation")
	wantEq(t, gotList[2].deliveryKey, "k-head-g2", "wake 2 deliveryKey preserved (not dropped)")

	// Case 4: same task with g1/key1 then g2/key2 must NOT retain stale key1 on g2 or drop either key.
	h.mgr.dispatchPostUnlockSettlementWakes(f.live(), "conv-v1", []wakeRequest{
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 30, taskName: "t-head", generation: 1, deliveryKey: "key1", reason: "g1"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 31, taskName: "t-head", generation: 2, deliveryKey: "key2", reason: "g2"},
	}, nil, false, true, false)

	gotList = drain()
	wantEq(t, len(gotList), 2, "expected 2 separate wakes for g1/key1 and g2/key2")
	wantEq(t, gotList[0].generation, uint64(1), "g1 generation")
	wantEq(t, gotList[0].deliveryKey, "key1", "g1 deliveryKey")
	wantEq(t, gotList[1].generation, uint64(2), "g2 generation")
	wantEq(t, gotList[1].deliveryKey, "key2", "g2 deliveryKey")

	// Case 5: same task & generation with distinct keys (key1, key2, blank) stay separate.
	h.mgr.dispatchPostUnlockSettlementWakes(f.live(), "conv-v1", []wakeRequest{
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 40, taskName: "t-head", generation: 1, deliveryKey: "key1", reason: "k1"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 41, taskName: "t-head", generation: 1, deliveryKey: "key2", reason: "k2"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-coord-coalesce", seq: 42, taskName: "t-head", generation: 1, deliveryKey: "", reason: "blank"},
	}, nil, false, true, false)

	gotList = drain()
	wantEq(t, len(gotList), 3, "distinct keys and blank on same task/gen stay separate")
	wantEq(t, gotList[0].deliveryKey, "key1", "same task/gen key1")
	wantEq(t, gotList[1].deliveryKey, "key2", "same task/gen key2")
	wantEq(t, gotList[2].deliveryKey, "", "same task/gen blank")

	// Case 6: interleaved compatible identity coalesces in first-seen order without absorbing neighbor;
	// taskless wake sharing a deliveryKey with a task-scoped wake stays separate;
	// conflicting non-empty convID/swarmID stay separate.
	h.mgr.dispatchPostUnlockSettlementWakes(f.live(), "conv-v1", []wakeRequest{
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-a", seq: 50, taskName: "t-a", generation: 1, deliveryKey: "k-a", reason: "a1", actionPrompt: "- a1"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-a", seq: 51, taskName: "t-b", generation: 2, deliveryKey: "k-b", reason: "b1", actionPrompt: "- b1"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-a", seq: 52, taskName: "t-a", generation: 1, deliveryKey: "k-a", urgent: true, freshStatus: true, reason: "a2", actionPrompt: "- a2"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-a", seq: 53, taskName: "", generation: 0, deliveryKey: "k-a", reason: "taskless-k-a"},
		{swarmID: f.id, memberName: RoleCoordinator, convID: "conv-b", seq: 54, taskName: "t-a", generation: 1, deliveryKey: "k-a", reason: "other-conv"},
		{swarmID: "swm-other", memberName: RoleCoordinator, convID: "conv-a", seq: 55, taskName: "t-a", generation: 1, deliveryKey: "k-a", reason: "other-swarm"},
	}, nil, false, true, false)

	gotList = drain()
	wantEq(t, len(gotList), 5, "interleaved compatible coalesced; taskless, other-conv, and other-swarm kept separate")
	wantEq(t, gotList[0].seq, uint64(52), "merged t-a seq")
	wantEq(t, gotList[0].convID, "conv-a", "merged t-a convID")
	wantTrue(t, gotList[0].urgent && gotList[0].freshStatus, "merged t-a flags")
	wantContains(t, gotList[0].reason, "a1", "merged t-a reason a1")
	wantContains(t, gotList[0].reason, "a2", "merged t-a reason a2")
	wantEq(t, gotList[1].taskName, "t-b", "neighbor t-b untouched")
	wantEq(t, gotList[1].deliveryKey, "k-b", "neighbor t-b key")
	wantEq(t, gotList[2].taskName, "", "taskless wake kept separate from t-a")
	wantEq(t, gotList[2].deliveryKey, "k-a", "taskless wake key")
	wantEq(t, gotList[3].convID, "conv-b", "conflicting convID kept separate")
	wantEq(t, gotList[4].swarmID, "swm-other", "conflicting swarmID kept separate")
}

func TestWakeCallers_ReportWorkSetsFreshStatusTaskGenAndDeliveryKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: cannot send message: ongoing turn"}`))
	}))
	defer srv.Close()
	client := lsclient.New(srv.URL, "csrf-tok")

	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	h.mgr.waker.SetPreconditionBackoffForTests(400*time.Millisecond, 600*time.Millisecond)

	var mu sync.Mutex
	var captured []wakeRequest
	h.mgr.waker.SetExternalWakeCallback(func(wk wakeRequest) bool {
		mu.Lock()
		captured = append(captured, wk)
		mu.Unlock()
		return false
	})

	var v1Conv atomic.Value
	v1Conv.Store("")
	var v1Attempts atomic.Int32
	var v1MsgIDs []string
	h.mgr.waker.SetHostDelivery(func(ctx context.Context, _ swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
		target, _ := v1Conv.Load().(string)
		if target != "" && p.CascadeID == target {
			mu.Lock()
			v1MsgIDs = append(v1MsgIDs, p.ClientMessageID)
			mu.Unlock()
			if v1Attempts.Add(1) == 1 {
				return client.SendUserCascadeMessage(ctx, p)
			}
		}
		return nil
	})

	f := h.initSwarm("conv-coord-report-wake", "ReportWork Wake Fields", "witness and coord wakes populate freshStatus, taskName, generation, deliveryKey")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "", parked)
	v1Conv.Store(v1.ConversationID)
	waitWakerIdle(t, h.mgr, f.id, RoleCoordinator, 2*time.Second)

	f.task("t1", "Deliver patch", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.selfClaim("t1", w1.Name)
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	mu.Lock()
	captured = nil
	mu.Unlock()
	v1Attempts.Store(0)

	f.report(w1.Name, "t1", "done")
	cp := f.state().Tasks["t1"]
	wantTrue(t, cp != nil, "task t1 present")

	mu.Lock()
	var v1Wake, coordWake *wakeRequest
	for i := range captured {
		if captured[i].memberName == "v1" && captured[i].taskName == "t1" {
			wk := captured[i]
			v1Wake = &wk
		}
		if captured[i].memberName == RoleCoordinator && captured[i].taskName == "t1" {
			wk := captured[i]
			coordWake = &wk
		}
	}
	mu.Unlock()

	wantTrue(t, v1Wake != nil, "expected witness wake for v1")
	wantTrue(t, v1Wake.freshStatus, "v1 freshStatus")
	wantTrue(t, v1Wake.commitment, "v1 commitment")
	wantTrue(t, v1Wake.urgent, "v1 urgent")
	wantEq(t, v1Wake.taskName, "t1", "v1 taskName")
	wantEq(t, v1Wake.generation, cp.Generation, "v1 generation")
	wantKey := reportWakeDeliveryKey("t1", cp.Generation, v1Wake.seq)
	wantEq(t, v1Wake.deliveryKey, wantKey, "v1 deliveryKey")

	if coordWake != nil {
		wantTrue(t, coordWake.freshStatus, "coord freshStatus")
		wantTrue(t, coordWake.commitment, "coord commitment")
		wantEq(t, coordWake.generation, cp.Generation, "coord generation")
		wantEq(t, coordWake.deliveryKey, reportWakeDeliveryKey("t1", cp.Generation, coordWake.seq), "coord deliveryKey")
	}

	waitFor(t, 2*time.Second, "keyed report wake retried after failed_precondition", func() bool {
		return v1Attempts.Load() >= 2
	})
	mu.Lock()
	wantTrue(t, len(v1MsgIDs) >= 2, "expected at least 2 delivery attempts")
	wantContains(t, v1MsgIDs[0], wantKey, "ClientMessageID includes deliveryKey")
	mu.Unlock()
}

func TestWakeCallers_DeferredLocalVerifierFallback(t *testing.T) {
	newTurnLoop := func(t *testing.T, mgr *Manager, name string) *TurnLoopController {
		t.Helper()
		ctrl, err := mgr.EnableTurnLoop(context.Background(), TurnLoopConfig{
			DBPath:           filepath.Join(t.TempDir(), name+".sqlite"),
			HostRuntime:      contract.RuntimeCodex,
			DriverHooksWired: true,
			DisableAutoHooks: true,
		})
		noErr(t, err, "EnableTurnLoop")
		return ctrl
	}

	t.Run("active_turnloop_defers", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		ctrl := newTurnLoop(t, h.mgr, "defer")
		f := h.initSwarm("conv-coord-tl-defer", "TL Defer", "active TurnLoop defers local verifier wake")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Work item", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
		f.selfClaim("t1", w1.Name)

		var mu sync.Mutex
		var v1Wakes int
		h.mgr.waker.SetExternalWakeCallback(func(wk wakeRequest) bool {
			if wk.memberName == "v1" && wk.taskName == "t1" {
				mu.Lock()
				v1Wakes++
				mu.Unlock()
			}
			return true
		})

		f.report(w1.Name, "t1", "ready for deferred review")
		cp := f.state().Tasks["t1"]
		wKey := fmt.Sprintf("t1:%d:v1", cp.Generation)

		mu.Lock()
		wantEq(t, v1Wakes, 0, "expected no direct wake while TurnLoop active")
		mu.Unlock()
		ctrl.mu.Lock()
		st := ctrl.swarms[f.id]
		recorded := st != nil && st.deferredWitness[wKey]
		ctrl.mu.Unlock()
		wantTrue(t, recorded, "expected deferredWitness[%s] recorded", wKey)
	})

	t.Run("disabled_between_unlock_and_record_falls_back", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		newTurnLoop(t, h.mgr, "disable-race")
		f := h.initSwarm("conv-coord-tl-disable", "TL Disable Race", "fallback when TurnLoop becomes nil before record")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("w2", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Work item", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "w2"} })
		f.selfClaim("t1", w1.Name)

		var once sync.Once
		var mu sync.Mutex
		var v1Fallback *wakeRequest
		h.mgr.waker.SetExternalWakeCallback(func(wk wakeRequest) bool {
			if wk.memberName == "w2" && wk.taskName == "t1" {
				once.Do(func() {
					_ = h.mgr.DisableTurnLoop()
				})
			}
			if wk.memberName == "v1" && wk.taskName == "t1" {
				cp := wk
				mu.Lock()
				v1Fallback = &cp
				mu.Unlock()
			}
			return true
		})

		f.report(w1.Name, "t1", "ready during disable race")
		cp := f.state().Tasks["t1"]
		mu.Lock()
		got := v1Fallback
		mu.Unlock()
		wantTrue(t, got != nil, "expected direct fallback wake for v1 when TurnLoop became nil")
		wantTrue(t, got.freshStatus, "fallback freshStatus")
		wantEq(t, got.taskName, "t1", "fallback taskName")
		wantEq(t, got.generation, cp.Generation, "fallback generation")
		wantTrue(t, strings.HasPrefix(got.deliveryKey, "report-t1-"), "fallback deliveryKey prefix: %q", got.deliveryKey)
	})

	t.Run("closed_while_attached_falls_back", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		ctrl := newTurnLoop(t, h.mgr, "closed-race")
		f := h.initSwarm("conv-coord-tl-closed", "TL Closed Race", "fallback when attached TurnLoop closes before record")
		w1 := f.spawn("w1", RoleWorker, "")
		f.spawn("w2", RoleWorker, "")
		f.spawn("v1", RoleVerifier, "", parked)
		f.task("t1", "Work item", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1", "w2"} })
		f.selfClaim("t1", w1.Name)

		var once sync.Once
		var mu sync.Mutex
		var v1Fallback *wakeRequest
		h.mgr.waker.SetExternalWakeCallback(func(wk wakeRequest) bool {
			if wk.memberName == "w2" && wk.taskName == "t1" {
				once.Do(func() {
					_ = ctrl.Close()
				})
			}
			if wk.memberName == "v1" && wk.taskName == "t1" {
				cp := wk
				mu.Lock()
				v1Fallback = &cp
				mu.Unlock()
			}
			return true
		})

		f.report(w1.Name, "t1", "ready during close race")
		mu.Lock()
		got := v1Fallback
		mu.Unlock()
		wantTrue(t, got != nil, "expected direct fallback wake for v1 when attached TurnLoop closed")
		wantTrue(t, got.freshStatus, "fallback freshStatus")
	})

	t.Run("helper_edge_cases", func(t *testing.T) {
		h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		ctrl := newTurnLoop(t, h.mgr, "helper")
		missing := recordDeferredReviewWitnessesOrFallback(nil, "swm-x", "t1", 1, []string{"v1"})
		wantEq(t, len(missing), 1, "nil ctrl returns all witnesses")

		// Already dispatched witness must NOT trigger fallback or re-enter deferredWitness.
		wantTrue(t, ctrl.markReviewWitnessDispatched("swm-x", "t1", 1, "v_done"), "mark dispatched")
		missing = recordDeferredReviewWitnessesOrFallback(ctrl, "swm-x", "t1", 1, []string{"v_done", "v_new"})
		wantEq(t, len(missing), 0, "active ctrl handles both dispatched and newly deferred")

		ctrl.mu.Lock()
		st := ctrl.swarms["swm-x"]
		doneDeferred := st != nil && st.deferredWitness["t1:1:v_done"]
		newDeferred := st != nil && st.deferredWitness["t1:1:v_new"]
		ctrl.mu.Unlock()
		wantTrue(t, !doneDeferred, "already dispatched witness not re-deferred")
		wantTrue(t, newDeferred, "new witness recorded in deferredWitness")

		_ = ctrl.Close()
		missing = recordDeferredReviewWitnessesOrFallback(ctrl, "swm-x", "t1", 1, []string{"v_after_close"})
		wantEq(t, len(missing), 1, "closed ctrl returns all witnesses")
	})
}

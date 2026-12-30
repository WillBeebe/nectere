package swarm

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

func TestMissedImplicitWakes_MarkWaitDoesNotWipePendingCommitmentWake(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 80*time.Millisecond))
	f := h.initSwarm("conv-coord-mw-race", "Park CancelStale Race", "MarkWait must not cancel queued commitment wakes")
	w1 := f.spawn("w1", RoleWorker, "")
	v1 := f.spawn("v1", RoleVerifier, "", parked)
	waitWakerIdle(t, h.mgr, f.id, RoleCoordinator, 2*time.Second)

	f.task("t1", "Check coordinator park race", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.selfClaim("t1", w1.Name)
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	// MarkWait with AllowParkWithActiveLease on w1 after a queued commitment wake for w1.
	_, err := h.mgr.ReadBoardWithOptions(ReadBoardOptions{SwarmID: f.id, CallerConvID: w1.ConversationID})
	noErr(t, err, "ReadBoard w1")
	boardSeq := f.state().BoardSeq

	beforeSent := len(h.ls.sentFor(w1.ConversationID))
	h.mgr.waker.ScheduleEvent(wakeRequest{
		swarmID:      f.id,
		memberName:   w1.Name,
		convID:       w1.ConversationID,
		modelEnum:    f.state().Members[w1.Name].ModelEnum,
		seq:          boardSeq,
		reason:       "review/resolution commitment wake at current boardSeq",
		actionPrompt: "- Resume active task.",
		commitment:   true,
	})
	wantTrue(t, h.mgr.waker.Pending(f.id, w1.Name), "expected commitment wake pending before MarkWait")

	// MarkWait calls CancelStale(..., boardSeq) when PendingWakeSeq==0; commitment wake MUST NOT be wiped.
	wr, err := h.mgr.MarkWaitWithOptions(f.id, w1.ConversationID, WakeModeMentions, WaitOptions{AllowParkWithActiveLease: true})
	noErr(t, err, "MarkWaitWithOptions")
	wantTrue(t, wr.Parked, "expected clean park: %+v", wr)

	waitFor(t, 2*time.Second, "commitment wake delivered despite MarkWait CancelStale", func() bool {
		return len(h.ls.sentFor(w1.ConversationID)) > beforeSent
	})

	// Clean up unused v1 lint warning by verifying v1 stayed parked.
	wantTrue(t, f.state().Members[v1.Name].WaitingExplicit, "v1 remains parked")
}

func TestMissedImplicitWakes_ScheduledWakeWakesParkedMemberAtSameBoardSeq(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	r := newTestJevRunner(t, defaultJevAnswerTransport(nil, nil))
	defer func() { _ = r.Close() }()
	h.mgr.SetJevRunner(r)

	f := h.initSwarm("conv-coord-sched-wake", "Scheduled Wake Delivery", "Wake parked member and advance state")
	w1 := f.spawn("w1", RoleWorker, "", parked)
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)

	// Mark w1 parked at current BoardSeq so LastReadSeq == BoardSeq.
	wr, err := h.mgr.MarkWait(f.id, w1.ConversationID, WakeModeMentions)
	noErr(t, err, "MarkWait w1")
	wantTrue(t, wr.Parked, "expected w1 parked")

	beforeSent := len(h.ls.sentFor(w1.ConversationID))
	sched, err := h.mgr.ScheduleWake(ctx, decisions.ScheduledWake{
		ScheduleID:  "sched-wake-w1",
		SwarmID:     f.id,
		MemberName:  w1.Name,
		TriggerKind: decisions.WakeTriggerOnceAt,
		TriggerExpr: time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano),
		ActionKind:  decisions.WakeActionWakeMember,
		Prompt:      "Resume queued inspection",
	})
	noErr(t, err, "ScheduleWake")

	status, err := h.mgr.FireScheduledWakeNow(ctx, sched.ScheduleID)
	noErr(t, err, "FireScheduledWakeNow")
	wantContains(t, status, "woke:@"+w1.Name, "scheduled wake status")

	waitFor(t, 2*time.Second, "scheduled wake delivered to w1", func() bool {
		return len(h.ls.sentFor(w1.ConversationID)) > beforeSent
	})
	waitFor(t, 2*time.Second, "w1 transitioned out of WaitingExplicit", func() bool {
		m := f.state().Members[w1.Name]
		return m != nil && !m.WaitingExplicit && m.State == MemberStateWorking
	})
}

func TestMissedImplicitWakes_WakeBridgeEnrollmentRateLimitAndKeyedRewake(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
	f := h.initSwarm("conv-coord-wb-enr", "WakeBridge Enrollment", "Keyed wake clears WaitingExplicit even at same LastWokenSeq")
	w1 := f.spawn("w1", RoleWorker, "", parked)

	ls := f.live()
	ls.mu.Lock()
	var createdAt time.Time
	mutateMemberForTest(ls, w1.Name, func(m *MemberRecord) {
		m.WaitingExplicit = true
		m.State = MemberStateWaiting
		m.LastWokenSeq = 42
		createdAt = m.CreatedAt
	})
	ls.mu.Unlock()

	// Keyed delivery with Seq == LastWokenSeq must still clear WaitingExplicit and move member to working.
	h.mgr.onWakeObservation(swarmruntime.WakeObservation{
		Enrollment:     createdAt,
		Kind:           swarmruntime.WakeDelivered,
		SwarmID:        f.id,
		MemberName:     w1.Name,
		ConversationID: w1.ConversationID,
		Seq:            42,
		DeliveryKey:    "pkg-recover-w1-42",
		Reason:         "package build recovered",
	})
	after := f.state().Members[w1.Name]
	wantTrue(t, !after.WaitingExplicit && after.State == MemberStateWorking, "expected keyed wake to clear WaitingExplicit: %+v", after)

	// Non-enrollment keyed delivery when WaitingExplicit=true and Seq == LastWokenSeq also clears WaitingExplicit.
	ls.mu.Lock()
	mutateMemberForTest(ls, w1.Name, func(m *MemberRecord) {
		m.WaitingExplicit = true
		m.State = MemberStateWaiting
		m.LastWokenSeq = 50
	})
	ls.mu.Unlock()
	h.mgr.onWakeObservation(swarmruntime.WakeObservation{
		Kind:           swarmruntime.WakeDelivered,
		SwarmID:        f.id,
		MemberName:     w1.Name,
		ConversationID: w1.ConversationID,
		Seq:            50,
		DeliveryKey:    "sched-w1-50",
		Reason:         "scheduled wake",
	})
	afterNonEnr := f.state().Members[w1.Name]
	wantTrue(t, !afterNonEnr.WaitingExplicit && afterNonEnr.State == MemberStateWorking, "expected non-enrollment keyed wake to clear WaitingExplicit: %+v", afterNonEnr)

	// Verify WakeRateLimited in enrollment branch does not panic and preserves swarm state.
	h.mgr.onWakeObservation(swarmruntime.WakeObservation{
		Enrollment:     createdAt,
		Kind:           swarmruntime.WakeRateLimited,
		SwarmID:        f.id,
		MemberName:     w1.Name,
		ConversationID: w1.ConversationID,
		ModelEnum:      w1.ModelEnum,
		Reason:         "rate limited",
	})
	wantTrue(t, strings.Contains(f.state().SwarmID, "swm-"), "swarm intact after rate limit observation")
}

func TestMissedImplicitWakes_PkgRecoveryWakeRetriesTransientPrecond(t *testing.T) {
	var w2Conv atomic.Value
	w2Conv.Store("")
	var w2Attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":"failed_precondition","message":"failed_precondition: ongoing turn"}`))
	}))
	defer srv.Close()

	client := lsclient.New(srv.URL, "csrf-tok")
	h := newTestHarness(t, withStoppedPromptSupervisor(), withTiming(0, 10*time.Millisecond))
	h.mgr.waker.SetPreconditionBackoffForTests(40*time.Millisecond, 200*time.Millisecond)
	h.mgr.waker.SetHostDelivery(func(ctx context.Context, _ swarmruntime.WakeObservation, p lsclient.SendMessageParams) error {
		target, _ := w2Conv.Load().(string)
		if target != "" && p.CascadeID == target {
			if n := w2Attempts.Add(1); n == 1 {
				return client.SendUserCascadeMessage(ctx, p)
			}
			return nil
		}
		return nil
	})

	f := h.initSwarm("conv-coord-pkg-precond", "Pkg Recovery Precond", "BlockedOnTask wake retries transient failed_precondition")
	w1 := f.spawn("w1", RoleWorker, "")
	w2 := f.spawn("w2", RoleWorker, "")
	w2Conv.Store(w2.ConversationID)
	v1 := f.spawn("v1", RoleVerifier, "", parked)
	waitWakerIdle(t, h.mgr, f.id, RoleCoordinator, 2*time.Second)

	f.task("t_up", "Upstream", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.task("t_down", "Downstream", func(r *CreateTaskRequest) { r.Witnesses = []string{"v1"} })
	f.selfClaim("t_up", w1.Name)
	f.selfClaim("t_down", w2.Name)
	waitWakerIdle(t, h.mgr, f.id, w1.Name, 2*time.Second)
	waitWakerIdle(t, h.mgr, f.id, w2.Name, 2*time.Second)

	wr, err := h.mgr.MarkWaitWithOptions(f.id, w2.ConversationID, WakeModeMentions, WaitOptions{
		AllowParkWithActiveLease: true,
		BlockedOnTask:            "t_up",
	})
	noErr(t, err, "MarkWait w2 blocked on t_up")
	wantTrue(t, wr.Parked, "expected w2 parked")

	attemptsBefore := w2Attempts.Load()
	f.report(w1.Name, "t_up", "upstream ready")

	// First delivery attempt to w2 hits 400 failed_precondition; keyed pkg-recover wake must auto-retry and succeed.
	waitFor(t, 2*time.Second, "pkg-recover wake retried after failed_precondition", func() bool {
		return w2Attempts.Load() >= attemptsBefore+2
	})
	_ = v1
}

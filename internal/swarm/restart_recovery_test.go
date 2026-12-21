package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

func TestRestartRecovery_ActivelySchedulesDeferredWakesWithoutWatchdog(t *testing.T) {
	h := newFastHarness(t, withTiming(10*time.Millisecond, 5*time.Millisecond))
	f := h.initSwarm("coord-restart-wake", "Restart Recovery Active Wakes",
		"Verify ReconcileRestartedSwarms actively delivers local deferred wakes through WakeRouter without any watchdog",
		func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
			r.AutoSettle = false
		})

	w1 := f.spawn("w1", RoleWorker, "flash-next")
	w2 := f.spawn("w2", RoleWorker, "flash-next")
	v1 := f.spawn("v1", RoleVerifier, "pro", parked)

	// Mark w1 and w2 kickoff delivered so they are eligible active local members on restart.
	f.task("t_active", "Active task in progress across restart", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_active", w1.Name)

	f.task("t_review", "Reported task awaiting review across restart", func(r *CreateTaskRequest) {
		r.Witnesses = []string{v1.Name}
	})
	f.claim("t_review", w2.Name)
	f.report(w2.Name, "t_review", "deliverable pending review across restart")

	// Let initial wakes flush, then persist a pre-existing undelivered deferred wake on w2.
	h.ls.waitSentContains(t, w1.ConversationID, "t_active", 2*time.Second)
	h.ls.waitSentContains(t, v1.ConversationID, "t_review", 2*time.Second)

	ls := f.live()
	ls.mu.Lock()
	memW2 := ls.aggregate.Member(w2.Name)
	preSeq := ls.aggregate.BoardSeq() + 10
	ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
		Member: lifecycle.MemberIdentity{Name: w2.Name, ConversationID: memW2.ConversationID},
		Seq:    preSeq,
	})
	ls.dirtySet.MarkMember(w2.Name)
	noErr(t, ls.persistStateLocked(), "persist pre-existing deferred wake")
	ls.mu.Unlock()

	sentW1Before := len(h.ls.sentFor(w1.ConversationID))
	sentW2Before := len(h.ls.sentFor(w2.ConversationID))
	sentV1Before := len(h.ls.sentFor(v1.ConversationID))

	// Reopen manager with active WakeRouter (and NO watchdog!) and run startup reconciliation.
	h.reopen(withTiming(10*time.Millisecond, 5*time.Millisecond))
	summary := h.mgr.ReconcileRestartedSwarms()
	wantEq(t, summary.Swarms, 1, "reconciled swarms")
	wantTrue(t, summary.LocalMembers >= 2, "expected at least w1 and v1 recorded for restart wake, got %+v", summary)

	// Verify active WakeRouter actually delivers BOTH newly recorded restart wakes (w1, v1)
	// AND pre-existing persisted deferred wakes (w2) without waiting for any deleted watchdog!
	waitFor(t, 2*time.Second, "w1 restart wake delivered", func() bool {
		return len(h.ls.sentFor(w1.ConversationID)) > sentW1Before
	})
	waitFor(t, 2*time.Second, "v1 restart wake delivered", func() bool {
		return len(h.ls.sentFor(v1.ConversationID)) > sentV1Before
	})
	waitFor(t, 2*time.Second, "w2 pre-existing deferred wake delivered", func() bool {
		return len(h.ls.sentFor(w2.ConversationID)) > sentW2Before
	})
}

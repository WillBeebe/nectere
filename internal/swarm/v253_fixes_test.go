package swarm

import (
	"testing"
	"time"
)

func TestSnapshotHasStartedPlanTask(t *testing.T) {
	if snapshotHasStartedPlanTask(nil) {
		t.Fatal("nil snapshot must be false")
	}
	snap := &SwarmSnapshot{
		Tasks: map[string]*TaskRecord{
			"unclaimed":    {Name: "unclaimed", PlanRegistered: true, Status: TaskStatusUnclaimed},
			"unregistered": {Name: "unregistered", PlanRegistered: false, Status: TaskStatusActive},
		},
	}
	if snapshotHasStartedPlanTask(snap) {
		t.Fatal("unclaimed/unregistered tasks must not count as started")
	}
	snap.Tasks["started"] = &TaskRecord{Name: "started", PlanRegistered: true, Status: TaskStatusActive}
	if !snapshotHasStartedPlanTask(snap) {
		t.Fatal("registered active task must count as started")
	}
}

func TestWatchObligations_RemoteVerifierFreshProgressMarksRunning(t *testing.T) {
	h := newFastHarness(t)
	f := h.initSwarm("coord-rem-prog", "Remote Verifier Progress", "Verify running state suppresses probe")
	w1 := f.spawn("w1", RoleWorker, "pro")
	vRem := f.spawn("v-rem", RoleVerifier, "opus-high", func(r *SpawnMemberRequest) {
		r.StartParked = true
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-alpha"
		r.HostKind = TransportComlink
	})
	f.task("t_rem_rev", "remote review task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{vRem.Name}
	})
	f.claim("t_rem_rev", w1.Name)
	f.report(w1.Name, "t_rem_rev", "report body")

	snapBefore, err := h.mgr.WatchObligations(h.ctx, f.id, nil)
	noErr(t, err, "WatchObligations before progress")
	foundPending := false
	for _, ob := range snapBefore.Obligations {
		if ob.Class == WatchClassReviewSlot && ob.State == "pending" && ob.ProbeEligible {
			foundPending = true
		}
	}
	if !foundPending {
		t.Fatalf("expected pending probe-eligible review slot before progress: %+v", snapBefore.Obligations)
	}

	now := time.Now().UTC()
	h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    f.id,
		MemberName: vRem.Name,
		TaskName:   "t_rem_rev",
		Peer:       "peer-alpha",
		Status:     "CASCADE_RUN_STATUS_RUNNING",
		StepCount:  12,
		ObservedAt: now,
		ReceivedAt: now,
		Generation: 1,
	})

	snapAfter, err := h.mgr.WatchObligations(h.ctx, f.id, nil)
	noErr(t, err, "WatchObligations after progress")
	foundRunning := false
	for _, ob := range snapAfter.Obligations {
		if ob.Class == WatchClassReviewSlot {
			if ob.State != "running" || ob.ProbeEligible {
				t.Fatalf("expected state=running probe_eligible=false after fresh remote progress, got %+v", ob)
			}
			foundRunning = true
		}
	}
	if !foundRunning {
		t.Fatalf("missing review slot obligation after progress: %+v", snapAfter.Obligations)
	}
}

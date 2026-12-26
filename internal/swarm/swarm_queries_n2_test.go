package swarm

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func TestListActiveSwarms_SkipsColdTerminalHydrationAndLRU(t *testing.T) {
	h := newTestHarness(t)

	// 1. Create a completed historical swarm and flush it cleanly.
	done := h.initSwarm("coord-cold-done", "Cold Historical Swarm", "Verify ListActiveSwarms avoids cold hydration", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(done, "w-done", RoleWorker, "auto")
	spawnParked(done, "v-done", RoleVerifier, "auto")
	done.task("t_done", "Completed work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	done.claim("t_done", "w-done")
	done.complete("t_done", "w-done", "v-done", "verified")
	done.finish(SwarmStatusCompleted, true)

	// 2. Create a still-active swarm.
	live := h.initSwarm("coord-live-active", "Live Active Swarm", "Verify active swarms remain returned", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	live.task("t_live", "Active work", func(r *CreateTaskRequest) { r.ReadOnly = true })

	// Reopen manager from disk: cold historical swarm starts unhydrated with ls.active=false.
	h.reopen()

	coldLS, err := h.mgr.getLiveRaw(done.id)
	noErr(t, err, "getLiveRaw(cold)")
	wantTrue(t, !coldLS.active.Load(), "cold swarm should not be active after reopen")
	coldLS.mu.RLock()
	coldHydratedBefore := coldLS.aggregate.Hydrated()
	coldLS.mu.RUnlock()
	wantTrue(t, !coldHydratedBefore, "cold swarm must start unhydrated after reopen")

	// Also ensure cold DB isn't even opened by removing/replacing it on disk after reopen.
	coldDB := filepath.Join(h.dir, "swarms", done.id, "nexum.db")
	noErr(t, os.Remove(coldDB), "remove cold nexum.db to prove zero DB opens")

	active := h.mgr.ListActiveSwarms()
	wantEq(t, len(active), 1, "ListActiveSwarms count")
	wantEq(t, active[0].SwarmID, live.id, "active swarm ID")

	coldLS.mu.RLock()
	coldHydratedAfter := coldLS.aggregate.Hydrated()
	coldLS.mu.RUnlock()
	wantTrue(t, !coldHydratedAfter, "ListActiveSwarms must not hydrate cold historical swarm")

	h.mgr.histLRUMu.Lock()
	lruLen := len(h.mgr.histLRU)
	h.mgr.histLRUMu.Unlock()
	wantEq(t, lruLen, 0, "ListActiveSwarms must not enter cold swarm into historical LRU")

	// Summaries and voice/graph lookups using ListSwarmSummaries must likewise stay zero-hydration.
	sums := h.mgr.ListSwarmSummaries()
	wantEq(t, len(sums), 2, "ListSwarmSummaries count")
	coldLS.mu.RLock()
	coldHydratedAfterSums := coldLS.aggregate.Hydrated()
	coldLS.mu.RUnlock()
	wantTrue(t, !coldHydratedAfterSums, "ListSwarmSummaries must not hydrate cold historical swarm")
}

func TestDiscoverSwarmGoal_FiltersTerminalTasksFromReclaimable(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("coord-disc-n8", "DiscoverGoal Terminal Filter", "Filter superseded/skipped/cancelled from Reclaimable", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f, "w1", RoleWorker, "auto")
	spawnParked(f, "v1", RoleVerifier, "auto")

	f.tasks(
		CreateTaskRequest{Name: "t_ready", Purpose: "Reclaimable non-terminal task", ReadOnly: true},
		CreateTaskRequest{Name: "t_replacement", Purpose: "Replacement task", ReadOnly: true},
		CreateTaskRequest{Name: "t_superseded", Purpose: "Superseded task", ReadOnly: true},
		CreateTaskRequest{Name: "t_skipped", Purpose: "Skipped task", ReadOnly: true},
		CreateTaskRequest{Name: "t_cancelled", Purpose: "Cancelled task", ReadOnly: true},
		CreateTaskRequest{Name: "t_accepted", Purpose: "Accepted task", ReadOnly: true},
	)

	// Claim t_ready, t_superseded, and t_cancelled so Nexum CoordinationStore
	// records leases; reject t_superseded before superseding, cancel t_cancelled
	// directly, skip t_skipped from unclaimed, and advance height past LeaseUntilHeight
	// so Nexum CoordinationStore.DiscoverGoal reports "reclaimable" for the leased ones.
	var maxLeaseUntil uint64
	for _, tn := range []string{"t_ready", "t_superseded", "t_cancelled"} {
		rec := f.claim(tn, "w1", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
		if rec.Lease != nil && rec.Lease.LeaseUntilHeight > maxLeaseUntil {
			maxLeaseUntil = rec.Lease.LeaseUntilHeight
		}
	}
	f.report("w1", "t_superseded", "initial report for t_superseded")
	f.review("v1", "t_superseded", true, "needs replacement")
	f.resolve("t_superseded", "reject", "rejected prior to surgery", func(r *ResolveTaskRequest) {
		r.AutoReclaim = false
	})

	// Mark tasks into distinct terminal statuses via DAG surgery.
	_, err := f.mgr.ResolveTask(ResolveTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_superseded",
		Outcome:      "supersede",
		SupersededBy: []string{"t_replacement"},
		Reason:       "replaced by t_replacement",
	})
	noErr(t, err, "supersede t_superseded")

	_, err = f.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_skipped",
		Reason:       "not needed",
	})
	noErr(t, err, "skip t_skipped")

	_, err = f.mgr.CancelTask(CancelTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "t_cancelled",
		Reason:       "dropped",
	})
	noErr(t, err, "cancel t_cancelled")

	f.claim("t_accepted", "w1", func(r *ClaimTaskRequest) { r.AllowMultiLease = true })
	f.complete("t_accepted", "w1", "v1", "done")

	ls := f.live()
	ls.mu.Lock()
	ls.aggregate.AdvanceCommitmentHeight(maxLeaseUntil + 10)
	ls.mu.Unlock()

	disc, err := f.mgr.DiscoverSwarmGoal(f.id)
	noErr(t, err, "DiscoverSwarmGoal")

	// Confirm Nexum itself saw the previously-leased terminal tasks as "reclaimable"
	// due to expired leases, proving our IsTaskTerminalStatus filter in DiscoverSwarmGoal did the filtering.
	rawByName := make(map[string]string, len(disc.Tasks))
	for _, dt := range disc.Tasks {
		rawByName[dt.TaskName] = dt.Status
	}
	for _, tn := range []string{"t_ready", "t_superseded", "t_cancelled"} {
		wantEq(t, rawByName[tn], "reclaimable", "raw Nexum DiscoverGoal status for "+tn)
	}

	wantTrue(t, slices.Contains(disc.Reclaimable, "t_ready"), "expected t_ready in Reclaimable, got %v", disc.Reclaimable)
	for _, terminalTask := range []string{"t_superseded", "t_skipped", "t_cancelled", "t_accepted"} {
		wantTrue(t, !slices.Contains(disc.Reclaimable, terminalTask),
			"terminal task %q must NOT appear in DiscoverGoal.Reclaimable: %v", terminalTask, disc.Reclaimable)
	}
}

func TestUnifiedQuestionInbox_ClosedLiveOnlyMatchesTargetedWithoutColdHydration(t *testing.T) {
	setupClosedLiveFixtures := func(t *testing.T, h *testHarness, now time.Time) (coldDone, closedRes, closedPend *swarmFixture) {
		t.Helper()
		coldDone = h.initSwarm("coord-inbox-cold-done", "Unrelated Cold Swarm", "Must stay cold during unfiltered inbox scan", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(coldDone, "w-cold", RoleWorker, "auto")
		spawnParked(coldDone, "v-cold", RoleVerifier, "auto")
		coldDone.task("t_cold", "Cold completed task", func(r *CreateTaskRequest) { r.ReadOnly = true })
		coldDone.claim("t_cold", "w-cold")
		coldDone.complete("t_cold", "w-cold", "v-cold", "verified")
		coldDone.finish(SwarmStatusCompleted, true)

		closedRes = h.initSwarm("coord-inbox-cl-res", "Closed Resident Live Question", "Closed via CloseSwarmAttention without handoff", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		h.mgr.recordAttention(closedRes.id, AttentionEvent{
			ID:             "q-cl-res",
			MemberName:     "w-res",
			ConversationID: "conv-res",
			TrajectoryID:   "traj-res",
			StepIndex:      1,
			TaskName:       "t-res",
			Kind:           EscalationKindPendingQuestion,
			Summary:        "Approve deployment window?",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Approve deployment window?",
				Options: []lsclient.AskQuestionOption{
					{ID: "opt-1", Text: "Window A"},
					{ID: "opt-2", Text: "Window B"},
				},
			}},
			Pending:   true,
			Timestamp: now,
		})
		lsRes, err := h.mgr.getLive(closedRes.id)
		noErr(t, err, "getLive(closedRes)")
		lsRes.mu.Lock()
		lsRes.aggregate.CloseSwarmAttention(SwarmStatusCompleted)
		noErr(t, lsRes.aggregate.SetTerminalStatus(SwarmStatusCompleted, now), "SetTerminalStatus(closedRes)")
		lsRes.active.Store(false)
		lsRes.lightView.Store(nil)
		lsRes.snapshots.invalidatePublished()
		lsRes.snapshots.invalidateSummaries()
		lsRes.dirtySet.MarkMeta()
		noErr(t, lsRes.persistStateLocked(), "persist(closedRes)")
		lsRes.mu.Unlock()

		closedPend = h.initSwarm("coord-inbox-cl-pend", "Closed Pending Live Question", "Closed with pending attention left open", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		h.mgr.recordAttention(closedPend.id, AttentionEvent{
			ID:             "q-cl-pend",
			MemberName:     "w-pend",
			ConversationID: "conv-pend",
			TrajectoryID:   "traj-pend",
			StepIndex:      2,
			TaskName:       "t-pend",
			Kind:           EscalationKindPendingQuestion,
			Summary:        "Pick retry threshold?",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Pick retry threshold?",
				Options: []lsclient.AskQuestionOption{
					{ID: "opt-low", Text: "3"},
					{ID: "opt-high", Text: "5"},
				},
			}},
			Pending:   true,
			Timestamp: now.Add(time.Second),
		})
		lsPend, err := h.mgr.getLive(closedPend.id)
		noErr(t, err, "getLive(closedPend)")
		lsPend.mu.Lock()
		noErr(t, lsPend.aggregate.SetTerminalStatus(SwarmStatusCompleted, now), "SetTerminalStatus(closedPend)")
		lsPend.active.Store(false)
		lsPend.lightView.Store(nil)
		lsPend.snapshots.invalidatePublished()
		lsPend.snapshots.invalidateSummaries()
		lsPend.dirtySet.MarkMeta()
		noErr(t, lsPend.persistStateLocked(), "persist(closedPend)")
		lsPend.mu.Unlock()
		return coldDone, closedRes, closedPend
	}

	// Case 1: Pure cold-only first-ever inbox read after restart (ZERO prior inbox queries or answers).
	t.Run("ColdOnlyFirstReadAfterRestart", func(t *testing.T) {
		h := newTestHarness(t)
		now := time.Now().UTC()
		coldDone, closedRes, closedPend := setupClosedLiveFixtures(t, h, now)

		// Add a second unrelated cold completed swarm whose dir mtime must stay unchanged on 1st and repeat calls.
		coldMtime := h.initSwarm("coord-inbox-cold-mtime", "Unrelated Cold Mtime Swarm", "Must stay cold with zero dir mtime changes", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(coldMtime, "w-cm", RoleWorker, "auto")
		spawnParked(coldMtime, "v-cm", RoleVerifier, "auto")
		coldMtime.task("t_cm", "Cold mtime task", func(r *CreateTaskRequest) { r.ReadOnly = true })
		coldMtime.claim("t_cm", "w-cm")
		coldMtime.complete("t_cm", "w-cm", "v-cm", "verified")
		coldMtime.finish(SwarmStatusCompleted, true)

		// Reopen directly WITHOUT calling ListUnifiedQuestionInbox, GetUnifiedQuestion, or AnswerUnifiedQuestion first.
		h.reopen()
		h.mgr.handoffs = nil

		for _, sid := range []string{coldDone.id, coldMtime.id, closedRes.id, closedPend.id} {
			ls, err := h.mgr.getLiveRaw(sid)
			noErr(t, err, "getLiveRaw("+sid+")")
			ls.mu.RLock()
			hydrated := ls.aggregate.Hydrated()
			ls.mu.RUnlock()
			wantTrue(t, !hydrated, "%s must start unhydrated after reopen", sid)
		}

		// Physically remove coldDone's DB to prove zero DB opens; keep coldMtime intact (read-only) to prove zero mtime bump.
		noErr(t, os.Remove(filepath.Join(h.dir, "swarms", coldDone.id, "nexum.db")), "remove coldDone nexum.db after reopen")
		coldMtimeDir := filepath.Join(h.dir, "swarms", coldMtime.id)
		noErr(t, os.Chmod(coldMtimeDir, 0o555), "chmod coldMtimeDir read-only")
		t.Cleanup(func() { _ = os.Chmod(coldMtimeDir, 0o755) })
		coldMtimeBefore, err := os.Stat(coldMtimeDir)
		noErr(t, err, "stat coldMtimeDir before")

		// Query unfiltered FIRST after cold restart and require BOTH unanswered closed swarms.
		firstRead, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{})
		noErr(t, err, "first-ever unfiltered open after cold reopen")
		wantEq(t, len(firstRead), 2, "first-ever unfiltered count must include both closedRes and closedPend")

		tRes, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: closedRes.id})
		noErr(t, err, "targeted closedRes after reopen")
		wantEq(t, len(tRes), 1, "targeted closedRes count")
		tPend, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: closedPend.id})
		noErr(t, err, "targeted closedPend after reopen")
		wantEq(t, len(tPend), 1, "targeted closedPend count")

		firstBySwarm := make(map[string]UnifiedQuestion, len(firstRead))
		for _, q := range firstRead {
			firstBySwarm[q.SwarmID] = q
		}
		if got, ok := firstBySwarm[closedRes.id]; !ok || got.QuestionID != tRes[0].QuestionID || got.Revision != tRes[0].Revision || got.Status != UnifiedQuestionStatusUnresolved {
			t.Fatalf("first cold read closedRes mismatch: got=%+v want=%+v (all=%+v)", got, tRes[0], firstRead)
		}
		if got, ok := firstBySwarm[closedPend.id]; !ok || got.QuestionID != tPend[0].QuestionID || got.Revision != tPend[0].Revision || got.Status != UnifiedQuestionStatusUnresolved {
			t.Fatalf("first cold read closedPend mismatch: got=%+v want=%+v (all=%+v)", got, tPend[0], firstRead)
		}

		// Both unrelated cold swarms must remain unhydrated and out of histLRU.
		for _, coldID := range []string{coldDone.id, coldMtime.id} {
			ls, err := h.mgr.getLiveRaw(coldID)
			noErr(t, err, "getLiveRaw("+coldID+")")
			ls.mu.RLock()
			hydrated := ls.aggregate.Hydrated()
			ls.mu.RUnlock()
			wantTrue(t, !hydrated, "%s must remain unhydrated after first cold inbox read", coldID)
			h.mgr.histLRUMu.Lock()
			inLRU := slices.Contains(h.mgr.histLRU, ls)
			h.mgr.histLRUMu.Unlock()
			wantTrue(t, !inLRU, "%s must not enter histLRU", coldID)
		}
		coldMtimeAfterFirst, err := os.Stat(coldMtimeDir)
		noErr(t, err, "stat coldMtimeDir after first read")
		wantTrue(t, coldMtimeBefore.ModTime().Equal(coldMtimeAfterFirst.ModTime()), "coldMtimeDir mtime must not change")

		// Repeat calls must stay in RAM without touching cold DBs or bumping any swarm directory mtimes.
		resDir := filepath.Join(h.dir, "swarms", closedRes.id)
		pendDir := filepath.Join(h.dir, "swarms", closedPend.id)
		noErr(t, os.Remove(filepath.Join(resDir, "nexum.db")), "remove closedRes nexum.db before repeat")
		noErr(t, os.Remove(filepath.Join(pendDir, "nexum.db")), "remove closedPend nexum.db before repeat")
		resAfterRemove, err := os.Stat(resDir)
		noErr(t, err, "stat closedRes dir after remove")
		pendAfterRemove, err := os.Stat(pendDir)
		noErr(t, err, "stat closedPend dir after remove")

		secondRead, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{})
		noErr(t, err, "repeat unfiltered inbox read")
		wantEq(t, len(secondRead), 2, "repeat unfiltered inbox count")
		resAfterRepeat, err := os.Stat(resDir)
		noErr(t, err, "stat closedRes dir after repeat")
		pendAfterRepeat, err := os.Stat(pendDir)
		noErr(t, err, "stat closedPend dir after repeat")
		coldMtimeAfterRepeat, err := os.Stat(coldMtimeDir)
		noErr(t, err, "stat coldMtimeDir after repeat")
		wantTrue(t, resAfterRemove.ModTime().Equal(resAfterRepeat.ModTime()), "repeat inbox read must not touch closedRes dir")
		wantTrue(t, pendAfterRemove.ModTime().Equal(pendAfterRepeat.ModTime()), "repeat inbox read must not touch closedPend dir")
		wantTrue(t, coldMtimeBefore.ModTime().Equal(coldMtimeAfterRepeat.ModTime()), "repeat inbox read must not touch coldMtime dir")
	})

	// Case 2: Resident closed swarms (missing handoff record and nil handoffs) without cold hydration or LRU churn.
	t.Run("ResidentClosedWithoutHandoffs", func(t *testing.T) {
		h := newTestHarness(t)
		now := time.Now().UTC()

		coldDone := h.initSwarm("coord-res-cold-done", "Unrelated Cold Swarm Res", "Must stay cold during resident inbox scan", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(coldDone, "w-rc", RoleWorker, "auto")
		spawnParked(coldDone, "v-rc", RoleVerifier, "auto")
		coldDone.task("t_rc", "Cold task", func(r *CreateTaskRequest) { r.ReadOnly = true })
		coldDone.claim("t_rc", "w-rc")
		coldDone.complete("t_rc", "w-rc", "v-rc", "verified")
		coldDone.finish(SwarmStatusCompleted, true)
		h.reopen()

		// Create closedRes + closedPend resident in RAM after coldDone is cold.
		closedRes := h.initSwarm("coord-res-cl-res", "Resident Closed Live", "Closed via CloseSwarmAttention in RAM", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		h.mgr.recordAttention(closedRes.id, AttentionEvent{
			ID: "q-res-1", MemberName: "w1", ConversationID: "conv-1", TrajectoryID: "traj-1", StepIndex: 1,
			TaskName: "t1", Kind: EscalationKindPendingQuestion, Summary: "Proceed?",
			Questions: []lsclient.AskQuestionEntry{{Question: "Proceed?", Options: []lsclient.AskQuestionOption{{ID: "opt-1", Text: "Yes"}}}},
			Pending:   true, Timestamp: now,
		})
		lsRes, err := h.mgr.getLive(closedRes.id)
		noErr(t, err, "getLive(closedRes)")
		lsRes.mu.Lock()
		lsRes.aggregate.CloseSwarmAttention(SwarmStatusCompleted)
		noErr(t, lsRes.aggregate.SetTerminalStatus(SwarmStatusCompleted, now), "SetTerminalStatus(closedRes)")
		lsRes.active.Store(false)
		lsRes.lightView.Store(nil)
		lsRes.snapshots.invalidatePublished()
		lsRes.snapshots.invalidateSummaries()
		lsRes.dirtySet.MarkMeta()
		noErr(t, lsRes.persistStateLocked(), "persist(closedRes)")
		lsRes.mu.Unlock()

		wantEq(t, len(h.mgr.ListActiveSwarms()), 0, "ListActiveSwarms empty for resident closed swarm")
		noErr(t, os.Remove(filepath.Join(h.dir, "swarms", coldDone.id, "nexum.db")), "remove coldDone nexum.db")

		for _, tc := range []struct {
			name     string
			nilStore bool
		}{
			{name: "missing-handoff-record", nilStore: false},
			{name: "nil-handoffs-resident", nilStore: true},
		} {
			if tc.nilStore {
				h.mgr.handoffs = nil
			}
			unfiltered, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{})
			noErr(t, err, tc.name+" unfiltered")
			wantEq(t, len(unfiltered), 1, tc.name+" unfiltered count")
			if !tc.nilStore {
				h.mgr.histLRUMu.Lock()
				lruLen := len(h.mgr.histLRU)
				h.mgr.histLRUMu.Unlock()
				wantEq(t, lruLen, 0, tc.name+" resident closed scan must not populate histLRU")
			}
			targeted, err := h.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: closedRes.id})
			noErr(t, err, tc.name+" targeted")
			wantEq(t, len(targeted), 1, tc.name+" targeted count")
			wantEq(t, unfiltered[0].QuestionID, targeted[0].QuestionID, tc.name+" QuestionID match")
			wantEq(t, unfiltered[0].Revision, targeted[0].Revision, tc.name+" Revision match")
		}
		coldLS, err := h.mgr.getLiveRaw(coldDone.id)
		noErr(t, err, "getLiveRaw(coldDone)")
		coldLS.mu.RLock()
		wantTrue(t, !coldLS.aggregate.Hydrated(), "coldDone must stay unhydrated")
		coldLS.mu.RUnlock()
	})

	// Case 3: Resolved closed-live history survives cold reopen when Memoria handoffs are absent.
	t.Run("ResolvedHistoryColdRestart", func(t *testing.T) {
		h2 := newTestHarness(t)
		now2 := time.Now().UTC()

		coldHist := h2.initSwarm("coord-hist-cold-done", "Cold Done Hist", "Unrelated cold swarm", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(coldHist, "w-ch", RoleWorker, "auto")
		spawnParked(coldHist, "v-ch", RoleVerifier, "auto")
		coldHist.task("t_ch", "Cold completed", func(r *CreateTaskRequest) { r.ReadOnly = true })
		coldHist.claim("t_ch", "w-ch")
		coldHist.complete("t_ch", "w-ch", "v-ch", "verified")
		coldHist.finish(SwarmStatusCompleted, true)

		closedHist := h2.initSwarm("coord-hist-cl-res", "Closed Hist Live", "Closed live answered history", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		h2.mgr.recordAttention(closedHist.id, AttentionEvent{
			ID:             "q-hist-res",
			MemberName:     "w-h",
			ConversationID: "conv-h",
			TrajectoryID:   "traj-h",
			StepIndex:      1,
			TaskName:       "t-h",
			Kind:           EscalationKindPendingQuestion,
			Summary:        "Select channel?",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Select channel?",
				Options: []lsclient.AskQuestionOption{
					{ID: "opt-1", Text: "Alpha"},
					{ID: "opt-2", Text: "Beta"},
				},
			}},
			Pending:   true,
			Timestamp: now2,
		})
		lsH, err := h2.mgr.getLive(closedHist.id)
		noErr(t, err, "getLive(closedHist)")
		lsH.mu.Lock()
		lsH.aggregate.CloseSwarmAttention(SwarmStatusCompleted)
		noErr(t, lsH.aggregate.SetTerminalStatus(SwarmStatusCompleted, now2), "SetTerminalStatus(closedHist)")
		lsH.active.Store(false)
		lsH.lightView.Store(nil)
		lsH.snapshots.invalidatePublished()
		lsH.snapshots.invalidateSummaries()
		lsH.dirtySet.MarkMeta()
		noErr(t, lsH.persistStateLocked(), "persist(closedHist)")
		lsH.mu.Unlock()

		listOpen, err := h2.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{SwarmID: closedHist.id})
		noErr(t, err, "targeted open closedHist")
		wantEq(t, len(listOpen), 1, "closedHist open count")
		_, err = h2.mgr.AnswerUnifiedQuestion(h2.ctx, AnswerQuestionAndWeaveRequest{
			SwarmID:          closedHist.id,
			QuestionID:       listOpen[0].QuestionID,
			ExpectedRevision: listOpen[0].Revision,
			RequestID:        "req-cl-hist-ans",
			Answers: []memoria.HandoffQuestionAnswer{{
				QuestionIndex:     0,
				SelectedOptionIDs: []string{"opt-1"},
			}},
			AnsweredBy: "operator-n2",
		})
		noErr(t, err, "AnswerUnifiedQuestion(closedHist)")

		h2.reopen()
		noErr(t, os.Remove(filepath.Join(h2.dir, "swarms", coldHist.id, "nexum.db")), "remove coldHist nexum.db after reopen")
		h2.mgr.handoffs = nil

		resolved, err := h2.mgr.ListUnifiedQuestionInbox(UnifiedQuestionInboxFilter{IncludeResolved: true})
		noErr(t, err, "unfiltered resolved after reopen")
		if len(resolved) != 1 || resolved[0].SwarmID != closedHist.id || resolved[0].Status != UnifiedQuestionStatusAnswered || resolved[0].AnsweredBy != "operator-n2" {
			t.Fatalf("unexpected unfiltered resolved history after reopen: %+v", resolved)
		}
		coldHistLS, err := h2.mgr.getLiveRaw(coldHist.id)
		noErr(t, err, "getLiveRaw(coldHist)")
		coldHistLS.mu.RLock()
		histHydrated := coldHistLS.aggregate.Hydrated()
		coldHistLS.mu.RUnlock()
		wantTrue(t, !histHydrated, "coldHist must remain unhydrated")
	})
}

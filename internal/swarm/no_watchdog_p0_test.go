package swarm

import (
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

type p0RemoteFed struct {
	*testFakeFed
	*recordingRemoteCanceler
}

func TestNoWatchdogP0_SilenceAt10mAnd45mCausesZeroChurn(t *testing.T) {
	t.Run("local_witness_and_active_worker_zero_churn_with_explicit_operator_recovery", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

		f := h.initSwarm("coord-p0-local", "P0 Zero Watchdog Churn", "Prove 45m silence causes zero swaps/cancels/rewrites/sibling wakes", func(r *InitSwarmRequest) {
			r.GuidedReview = false
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
			r.AutoEscalate = boolPtr(true)
			r.PermissionPolicy = schema.PermissionPolicyYOLO
		})

		w1 := f.spawn("w1", RoleWorker, "flash-next")
		wSibling := f.spawn("w-sibling", RoleWorker, "flash-next", parked)
		v1 := f.spawn("v1", RoleVerifier, "pro", parked)
		vReserve := f.spawn("v-reserve", RoleVerifier, "pro", parked)

		// Active non-delegated worker also remains untouched through 45m of IDLE silence.
		wActive := f.spawn("w-active", RoleWorker, "flash-lite")
		f.task("t-active", "Long active work", func(r *CreateTaskRequest) { r.Witnesses = []string{vReserve.Name} })
		f.claim("t-active", wActive.Name)
		h.ls.setStatus(wActive.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		f.task("t1", "Primary reviewed deliverable", func(r *CreateTaskRequest) { r.Witnesses = []string{v1.Name} })
		f.claim("t1", w1.Name)
		f.report("w1", "t1", "deliverable-v1", func(r *ReportWorkRequest) { r.Summary = "Initial report" })

		// Let initial report wake to v1 and claim wake to wActive finish before taking the baseline snapshot.
		h.ls.waitSentContains(t, v1.ConversationID, "t1", 2*time.Second)
		h.ls.waitSentContains(t, wActive.ConversationID, "t-active", 2*time.Second)
		h.ls.setStatus(wActive.ConversationID, "CASCADE_RUN_STATUS_IDLE")

		st0 := f.state()
		t10 := st0.Tasks["t1"]
		origGen := t10.Generation
		origDigest := t10.Artifacts["output"].Digest
		origReportHash := t10.ReportHash
		origProtoHead := t10.ProtocolHead
		origWitnesses := slices.Clone(t10.RequiredWitnesses)
		origBoardSeq := st0.BoardSeq
		origActiveModel := st0.Members[wActive.Name].ModelEnum

		sentCoord0 := len(h.ls.sentFor(f.coordConv))
		sentW10 := len(h.ls.sentFor(w1.ConversationID))
		sentSib0 := len(h.ls.sentFor(wSibling.ConversationID))
		sentV10 := len(h.ls.sentFor(v1.ConversationID))
		sentRes0 := len(h.ls.sentFor(vReserve.ConversationID))
		sentAct0 := len(h.ls.sentFor(wActive.ConversationID))

		checkZeroChurnAndObservableSilence := func(stepName, lsState string, wantAge time.Duration) {
			t.Helper()
			h.ls.setStatus(v1.ConversationID, lsState)
			h.mgr.promptSupervisor.tick()
			h.mgr.promptSupervisor.Join()
			time.Sleep(25 * time.Millisecond)

			st := f.state()
			tk := st.Tasks["t1"]
			wantEq(t, tk.Generation, origGen, stepName+": ZERO swap / generation rewrite")
			wantEq(t, tk.Status, TaskStatusReported, stepName+": task remains Reported")
			wantTrue(t, slices.Equal(tk.RequiredWitnesses, origWitnesses), stepName+": witness list unchanged: %v", tk.RequiredWitnesses)
			wantEq(t, tk.Artifacts["output"].Digest, origDigest, stepName+": ZERO report artifact rewrite")
			wantEq(t, tk.ReportHash, origReportHash, stepName+": ZERO report hash rewrite")
			wantEq(t, tk.ProtocolHead, origProtoHead, stepName+": ZERO protocol head rewrite")
			wantEq(t, len(tk.Reviews), 0, stepName+": silence observable via 0 reviews")

			// Silence and pending review remain observable without mutation.
			if tk.ReportedAt != nil {
				gotAge := h.now().Sub(*tk.ReportedAt)
				wantTrue(t, gotAge >= wantAge-time.Second && gotAge <= wantAge+time.Second,
					"%s: reported age mismatch got=%s want~=%s", stepName, gotAge, wantAge)
			} else {
				t.Fatalf("%s: expected ReportedAt to remain populated", stepName)
			}
			ls := f.live()
			ls.mu.RLock()
			pw, _ := ls.collectPendingWorkLocked(ls.aggregate.Member(v1.Name))
			ls.mu.RUnlock()
			wantTrue(t, pw != nil && len(pw.PendingReviews) == 1 && pw.PendingReviews[0].TaskName == "t1",
				"%s: pending review for silent @v1 must remain observable, got %+v", stepName, pw)

			// Zero cancellations, zero board rewrites/escalations, zero sibling wakes.
			wantEq(t, st.Members[v1.Name].State, MemberStateWorking, stepName+": v1 stays working (not cancelled/swapped)")
			wantTrue(t, st.Members[w1.Name].State != MemberStateKilled, "%s: w1 not cancelled", stepName)
			wantEq(t, st.Tasks["t-active"].Status, TaskStatusActive, stepName+": t-active not cancelled")
			wantEq(t, st.Members[wActive.Name].ModelEnum, origActiveModel, stepName+": active worker model not swapped/escalated")
			wantEq(t, st.BoardSeq, origBoardSeq, stepName+": ZERO spurious board writes/escalations")

			wantEq(t, len(h.ls.sentFor(f.coordConv)), sentCoord0, stepName+": ZERO coordinator wake")
			wantEq(t, len(h.ls.sentFor(w1.ConversationID)), sentW10, stepName+": ZERO author wake")
			wantEq(t, len(h.ls.sentFor(wSibling.ConversationID)), sentSib0, stepName+": ZERO sibling wake")
			wantEq(t, len(h.ls.sentFor(v1.ConversationID)), sentV10, stepName+": ZERO duplicate witness wake")
			wantEq(t, len(h.ls.sentFor(vReserve.ConversationID)), sentRes0, stepName+": ZERO reserve verifier wake")
			wantEq(t, len(h.ls.sentFor(wActive.ConversationID)), sentAct0, stepName+": ZERO active worker recovery wake")
		}

		// Step through exact P0 fake-clock boundaries: 9:59, 10:00, 10:01, and 45:00 minutes.
		h.advance(9*time.Minute + 59*time.Second)
		checkZeroChurnAndObservableSilence("09m59s_running", "CASCADE_RUN_STATUS_RUNNING", 9*time.Minute+59*time.Second)

		h.advance(1 * time.Second)
		checkZeroChurnAndObservableSilence("10m00s_running", "CASCADE_RUN_STATUS_RUNNING", 10*time.Minute)

		h.advance(1 * time.Second)
		checkZeroChurnAndObservableSilence("10m01s_running", "CASCADE_RUN_STATUS_RUNNING", 10*time.Minute+1*time.Second)

		h.advance(34*time.Minute + 59*time.Second)
		checkZeroChurnAndObservableSilence("45m00s_idle", "CASCADE_RUN_STATUS_IDLE", 45*time.Minute)

		// Explicit operator/healer recovery via SwapStalledWitness still works in-place on gen 1 when requested.
		swapRes, err := h.mgr.SwapStalledWitness(h.ctx, SwapStalledWitnessRequest{
			SwarmID:            f.id,
			CallerConvID:       f.coordConv,
			TaskName:           "t1",
			StalledWitness:     v1.Name,
			ReplacementWitness: vReserve.Name,
			ReasonCode:         nex.TransitionReasonAuthorizedRevocation,
			Reason:             "explicit operator recovery after 45m silence",
		})
		noErr(t, err, "SwapStalledWitness")
		wantEq(t, swapRes.NewGeneration, uint64(1), "explicit operator P2A swap stays on generation 1 in-place")
		wantEq(t, swapRes.ReplacementWitness, vReserve.Name, "replacement witness")

		afterSwap := f.state()
		wantTrue(t, slices.Equal(afterSwap.Tasks["t1"].RequiredWitnesses, []string{vReserve.Name}),
			"t1 witness replaced to v-reserve: %v", afterSwap.Tasks["t1"].RequiredWitnesses)
		f.review(vReserve.Name, "t1", false, "approved after explicit swap")
		wantEq(t, f.state().Tasks["t1"].Status, TaskStatusAccepted, "t1 accepted after replacement witness review")
	})

	t.Run("remote_comlink_witness_45m_silence_zero_cancels", func(t *testing.T) {
		t.Setenv(EnvGuidedReview, "")
		t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
		h := newFastHarness(t, withClock(t0), withFed(), withTiming(10*time.Millisecond, 5*time.Millisecond))
		canceler := &recordingRemoteCanceler{}
		h.mgr.SetFederationDispatcher(&p0RemoteFed{
			testFakeFed:             &testFakeFed{},
			recordingRemoteCanceler: canceler,
		})

		f := h.initSwarm("coord-p0-remote", "P0 Remote Silence", "Verify 45m Comlink witness silence triggers zero cancels or swaps", func(r *InitSwarmRequest) {
			r.GuidedReview = false
			r.AutoSettle = true
			r.AutoDispatch = boolPtr(false)
		})
		w1 := f.spawn("w1", RoleWorker, "flash-next")
		wSibling := f.spawn("w-sibling", RoleWorker, "flash-next", parked)
		vRemote := f.spawn("v-rem", RoleVerifier, "", func(r *SpawnMemberRequest) {
			r.Transport = TransportComlink
			r.ComlinkPeer = "peer-remote-1"
			r.StartParked = true
		})
		_ = f.spawn("v-local-alt", RoleVerifier, "pro", parked)

		f.task("t-rem", "Remote reviewed deliverable", func(r *CreateTaskRequest) { r.Witnesses = []string{vRemote.Name} })
		f.claim("t-rem", w1.Name)
		f.report("w1", "t-rem", "remote-deliverable")

		origBoardSeq := f.state().BoardSeq
		origGen := f.state().Tasks["t-rem"].Generation
		sentSib0 := len(h.ls.sentFor(wSibling.ConversationID))
		sentCoord0 := len(h.ls.sentFor(f.coordConv))

		for _, delta := range []time.Duration{
			9*time.Minute + 59*time.Second,
			1 * time.Second,
			1 * time.Second,
			34*time.Minute + 59*time.Second,
		} {
			h.advance(delta)
			h.mgr.promptSupervisor.tick()
			h.mgr.promptSupervisor.Join()
			time.Sleep(15 * time.Millisecond)

			st := f.state()
			wantEq(t, len(canceler.snapshot()), 0, "ZERO CancelRemoteTask calls across 45m silence")
			wantEq(t, st.Tasks["t-rem"].Generation, origGen, "ZERO generation swap on remote silence")
			wantEq(t, st.BoardSeq, origBoardSeq, "ZERO board churn on remote silence")
			wantEq(t, len(h.ls.sentFor(wSibling.ConversationID)), sentSib0, "ZERO sibling wake")
			wantEq(t, len(h.ls.sentFor(f.coordConv)), sentCoord0, "ZERO coordinator wake")
		}
	})
}

func TestNoWatchdogP0_HostPromptSupervisorStillHandlesPermAndQuestions(t *testing.T) {
	h := newFastHarness(t, withTiming(15*time.Millisecond, 10*time.Millisecond))
	h.ls.setModels([]lsclient.ModelInfo{
		{Label: "Gemini 3.5 Flash Lite", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaKnown: true, QuotaPct: 90},
		{Label: "Gemini Flash Next", ModelEnum: "MODEL_GEMINI_FLASH_NEXT", QuotaKnown: true, QuotaPct: 90},
	})
	f := h.initSwarm("coord-p0-sup", "P0 Prompt Supervisor", "Verify permissions and ask_question work without watchdog", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	w1 := f.spawn("w1", RoleWorker, "flash-next")
	h.ls.enqueueReplies("*", `{"answers":[{"question_index":0,"selected_option_ids":["yes"],"write_in_response":""}]}`)
	h.ls.setStatus(w1.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	h.ls.setWaitingSteps(w1.ConversationID,
		lsclient.WaitingStep{
			ConversationID: w1.ConversationID,
			TrajectoryID:   "traj-p0",
			StepIndex:      1,
			Kind:           "permission",
			PermissionSpec: map[string]any{"commandLine": "go test ./..."},
		},
		lsclient.WaitingStep{
			ConversationID: w1.ConversationID,
			TrajectoryID:   "traj-p0",
			StepIndex:      2,
			Kind:           "ask_question",
			Questions: []lsclient.AskQuestionEntry{{
				Question: "Continue execution?",
				Options:  []lsclient.AskQuestionOption{{ID: "yes", Text: "Yes"}},
			}},
		},
	)

	waitFor(t, 2*time.Second, "HostPromptSupervisor resolves permission and question", func() bool {
		h.ls.mu.Lock()
		defer h.ls.mu.Unlock()
		return len(h.ls.permAllowed) == 1 && h.ls.permAllowed[0] && len(h.ls.qAnswered) == 1
	})

	supConv := h.mgr.promptSupervisor.SupervisorConversation(f.id)
	wantTrue(t, supConv != "", "HostPromptSupervisor created a dedicated supervisor conversation")
	supSent := h.ls.sentFor(supConv)
	wantEq(t, len(supSent), 1, "exactly one ask_question prompt routed to supervisor conversation")
	wantEq(t, supSent[0].PlanModel, "MODEL_GEMINI_FLASH_LITE", "ask_question supervisor uses Flash Lite model")
}

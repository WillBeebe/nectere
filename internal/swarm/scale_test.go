package swarm

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestScale50Members100Tasks(t *testing.T) {
	t.Setenv(EnvMaxLocalActive, "64")
	h := newTestHarness(t, withTiming(50*time.Millisecond, 25*time.Millisecond))
	h.ls.sendDelay = 2 * time.Millisecond
	t0 := time.Now()

	numWorkers, numVerifiers := 45, 4
	normalEnd, incompleteEnd, fallbackEnd, totalTasks := 80, 85, 90, 100
	sealedCount, minHeadSeq, tailSize, pageSize := 50, uint64(400), 50, 120
	restartAccordPrivacy := nex.BallotPrivacyPublic
	if testing.Short() {
		numWorkers, numVerifiers = 15, 4
		normalEnd, incompleteEnd, fallbackEnd, totalTasks = 12, 15, 18, 24
		// In -short mode, exercise the same concurrent split-across-restart voting,
		// guard failure, veto, and offline proof verification publicly; the full
		// 50-voter 3072-bit sealed Paillier run executes in the required live-crypto lane.
		sealedCount, minHeadSeq, tailSize, pageSize = 8, 100, 25, 40
		restartAccordPrivacy = nex.BallotPrivacyPublic
	}
	totalMembers := 1 + numWorkers + numVerifiers
	incompleteRef := fmt.Sprintf("t%03d", normalEnd+1)

	f := h.initSwarm("conv-coord-scale", "Scale 50 Members / 100 Tasks Benchmark",
		"Verify Nectere + Nexum v3 at 50 active members, 100 tasks, and 50-voter Public & TwoPhaseSealed Paillier Accords")

	tSpawn := time.Now()
	planner := f.spawn("lead-planner", RolePlanner, "pro-next", func(r *SpawnMemberRequest) { r.Permissions = []string{PermitAssignWitnesses} })
	workers, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID: f.id, CallerConvID: planner.ConversationID, Name: "worker", N: numWorkers, Role: RoleWorker, Model: "flash-next", Brief: "Execute micro-tasks",
	})
	noErr(t, err, "SpawnMemberBatch workers")
	verifiers, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "verifier", N: numVerifiers, Role: RoleVerifier, Model: "pro-next", Brief: "Verify artifacts",
	})
	noErr(t, err, "SpawnMemberBatch verifiers")
	wantTrue(t, len(workers) == numWorkers && len(verifiers) == numVerifiers, "workers=%d verifiers=%d", len(workers), len(verifiers))
	t.Logf("Spawned %d members (1 planner + %d workers + %d verifiers) in %v", totalMembers, numWorkers, numVerifiers, time.Since(tSpawn))

	allVoters := []string{planner.Name}
	for _, m := range append(workers, verifiers...) {
		allVoters = append(allVoters, m.Name)
		f.convs[m.Name] = m.ConversationID
	}
	wantEq(t, len(allVoters), totalMembers, "voters")

	tCreate := time.Now()
	batchReqs := make([]CreateTaskRequest, 0, totalTasks)
	for i := 1; i <= totalTasks; i++ {
		req := CreateTaskRequest{
			Name: fmt.Sprintf("t%03d", i), Witnesses: []string{fmt.Sprintf("verifier-%d", ((i-1)%numVerifiers)+1)},
		}
		switch {
		case i <= incompleteEnd:
			req.Purpose = fmt.Sprintf("Verify invariant #%03d", i)
			req.AcceptanceCriteria = "Concrete symbol citation"
			req.DissentPolicy = "block"
		case i <= fallbackEnd:
			up := fmt.Sprintf("t%03d", i-(incompleteEnd-normalEnd))
			req.Purpose = "Incomplete fallback for " + up
			req.AcceptanceCriteria = "Produce fallback plan"
			req.DependsOn = []PendingTaskDep{{TaskName: up, Outcome: nex.TaskIncomplete, Slot: "partial"}}
		default:
			up := fmt.Sprintf("t%03d", i-fallbackEnd)
			req.Purpose = "Synthesis pinned to " + up
			req.AcceptanceCriteria = "Consume pinned SHA-256"
			req.DependsOn = []PendingTaskDep{{TaskName: up, Outcome: nex.TaskAccepted}}
		}
		batchReqs = append(batchReqs, req)
	}
	created, err := h.mgr.CreateTasksBatch(f.id, planner.ConversationID, batchReqs)
	noErr(t, err, "CreateTasksBatch")
	wantEq(t, len(created), totalTasks, "created tasks")
	t.Logf("Batch-created %d Nexum tasks in %v", totalTasks, time.Since(tCreate))

	for i := 1; i <= incompleteEnd; i++ {
		f.claim(fmt.Sprintf("t%03d", i), fmt.Sprintf("worker-%d", ((i-1)%numWorkers)+1), func(r *ClaimTaskRequest) {
			r.CallerConvID = planner.ConversationID
			r.Witness = fmt.Sprintf("verifier-%d", ((i-1)%numVerifiers)+1)
			r.AllowMultiLease = true
		})
	}

	for i := normalEnd + 1; i <= incompleteEnd; i++ {
		tn := fmt.Sprintf("t%03d", i)
		f.resolve(tn, "incomplete", "External dep unavailable", func(r *ResolveTaskRequest) {
			r.PartialNote = "Partial observations for " + tn
		})
	}
	ready, err := h.mgr.ReadyTasks(f.id)
	noErr(t, err, "ReadyTasks")
	for i := 1; i <= normalEnd; i++ {
		wantTrue(t, !slices.Contains(ready, fmt.Sprintf("t%03d", i)), "active task t%03d falsely ready", i)
	}
	for i := incompleteEnd + 1; i <= fallbackEnd; i++ {
		wantTrue(t, slices.Contains(ready, fmt.Sprintf("t%03d", i)), "expected t%03d unlocked", i)
	}

	// Blocking dissent + gen=2 re-lease on t001.
	f.report("worker-1", "t001", "Draft v1")
	f.review("verifier-1", "t001", true, "Blocking dissent: missing line citation")
	_, illegalAcc := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: "t001", Outcome: "accept", Reason: "bypass"})
	wantErr(t, illegalAcc)
	f.resolve("t001", "reject", "Re-leasing gen=2")
	rec2 := f.claim("t001", "worker-1", func(r *ClaimTaskRequest) {
		r.CallerConvID = planner.ConversationID
		r.Witness = "verifier-1"
		r.AllowMultiLease = true
	})
	wantEq(t, rec2.Generation, 2, "t001 gen=2")

	tExec := time.Now()
	var wg sync.WaitGroup
	errCh := make(chan error, totalTasks)
	sem := make(chan struct{}, 12)
	for i := 1; i <= normalEnd; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			tn := fmt.Sprintf("t%03d", idx)
			w := fmt.Sprintf("worker-%d", ((idx-1)%numWorkers)+1)
			v := fmt.Sprintf("verifier-%d", ((idx-1)%numVerifiers)+1)
			if _, err := h.mgr.ReportWork(ReportWorkRequest{SwarmID: f.id, CallerConvID: f.conv(w), TaskName: tn, Content: "Deliverable " + tn, Summary: "ok"}); err != nil {
				errCh <- err
				return
			}
			if _, err := h.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.conv(v), TaskName: tn, Assessment: "Verified " + tn}); err != nil {
				errCh <- err
				return
			}
			if _, err := h.mgr.ResolveTask(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: tn, Outcome: "accept", Reason: "ok"}); err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		noErr(t, err, "stage-1")
	}

	for i := incompleteEnd + 1; i <= totalTasks; i++ {
		tn := fmt.Sprintf("t%03d", i)
		w := fmt.Sprintf("worker-%d", ((i-1)%numWorkers)+1)
		v := fmt.Sprintf("verifier-%d", ((i-1)%numVerifiers)+1)
		f.claim(tn, w, func(r *ClaimTaskRequest) { r.CallerConvID = planner.ConversationID; r.Witness = v })
		f.complete(tn, w, v, "Deliverable "+tn)
	}
	t.Logf("Completed all %d Nexum tasks in %v", totalTasks, time.Since(tExec))

	// 50-voter Public Accord with dynamic proposal + veto.
	f.openAccord("pub_50_voters", "50-voter public decision", allVoters, []AccordOptionSpec{
		{ID: "opt_a", Title: "Baseline option A"},
		{ID: "opt_vetoed", Title: "Risky option"},
	}, func(r *OpenAccordRequest) {
		r.Privacy = nex.BallotPrivacyPublic
		r.AllowProposals = true
		r.AllowVeto = true
		r.EvidenceTasks = []string{"t001", "t002"}
	})
	noErr(t, drop(h.mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: f.id, CallerConvID: f.conv("worker-1"), GateID: "pub_50_voters",
		Option: AccordOptionSpec{ID: "opt_dynamic", Title: "Dynamic proposal"},
	})), "ProposeAccordOption")
	for idx, voter := range allVoters {
		f.vote(voter, "pub_50_voters", "opt_dynamic", nex.BallotApprove, fmt.Sprintf("Voter %d", idx+1), func(r *CastBallotRequest) {
			if idx == 3 {
				r.VetoOptionID = "opt_vetoed"
				r.VetoEvidenceIDs = []string{"t001"}
			}
		})
	}
	pubRec := f.state().Accords["pub_50_voters"]
	wantTrue(t, pubRec.Phase == nex.AccordPhaseDecided && pubRec.Outcome != nil && pubRec.Outcome.WinningOptionID == "opt_dynamic", "pub accord: %+v", pubRec)

	// Second Accord with guard fail + veto + mid-Accord restart (3072-bit sealed Paillier
	// in the full live-crypto lane; public concurrent restart/guard/veto in -short).
	sealedVoters := allVoters[:sealedCount]
	splitIdx := len(sealedVoters) / 2
	f.openAccord("sealed_50_voters", "Accord decision across restart", sealedVoters, []AccordOptionSpec{
		{ID: "opt_guarded_fail", Title: "Requires " + incompleteRef + " accepted", RequireEvidenceTasks: []string{incompleteRef}, RequireAccepted: true},
		{ID: "opt_vetoed_sealed", Title: "Will be vetoed"},
		{ID: "opt_winner_sealed", Title: "Verified clean choice", RequireEvidenceTasks: []string{"t001"}, RequireAccepted: true},
	}, func(r *OpenAccordRequest) {
		r.Privacy = restartAccordPrivacy
		r.AllowVeto = restartAccordPrivacy == nex.BallotPrivacyPublic
		r.AutoResolve = boolPtr(false)
		r.EvidenceTasks = []string{"t001", incompleteRef}
	})
	castSealed := func(m *Manager, startIdx, endIdx int, label string) {
		var swg sync.WaitGroup
		sErr := make(chan error, endIdx-startIdx)
		for idx := startIdx; idx < endIdx; idx++ {
			swg.Add(1)
			go func(i int) {
				defer swg.Done()
				req := CastBallotRequest{
					SwarmID: f.id, CallerConvID: f.conv(sealedVoters[i]), GateID: "sealed_50_voters",
					OptionID: "opt_winner_sealed", Position: nex.BallotApprove, Rationale: fmt.Sprintf("%s #%d", label, i+1),
				}
				if restartAccordPrivacy == nex.BallotPrivacyPublic && i == len(sealedVoters)-1 {
					req.VetoOptionID = "opt_vetoed_sealed"
					req.VetoEvidenceIDs = []string{"t001"}
				}
				if _, err := m.CastAccordBallot(req); err != nil {
					sErr <- err
				}
			}(idx)
		}
		swg.Wait()
		close(sErr)
		for err := range sErr {
			noErr(t, err, label)
		}
	}
	castSealed(h.mgr, 0, splitIdx, "pre-restart")
	mgr2 := h.reopen(withTiming(50*time.Millisecond, 25*time.Millisecond))
	f2 := f.bind(mgr2)
	castSealed(mgr2, splitIdx, len(sealedVoters), "post-restart")
	resSealed := f2.resolveAccord("sealed_50_voters", "Tally after restart")
	wantSealedProofOK := IsV3AccordPrivacy(restartAccordPrivacy)
	wantTrue(t, resSealed.Phase == nex.AccordPhaseDecided && resSealed.SealedProofOK == wantSealedProofOK && resSealed.Outcome.WinningOptionID == "opt_winner_sealed", "restart accord: %+v", resSealed)
	var sawGuardFail, sawVetoed bool
	for _, tl := range resSealed.Outcome.Tallies {
		if tl.OptionID == "opt_guarded_fail" && !tl.GuardPassed {
			sawGuardFail = true
		}
		if tl.OptionID == "opt_vetoed_sealed" && tl.VetoEffective {
			sawVetoed = true
		}
	}
	if restartAccordPrivacy == nex.BallotPrivacyPublic {
		wantTrue(t, sawGuardFail && sawVetoed, "guardFail=%v vetoed=%v", sawGuardFail, sawVetoed)
	} else {
		wantTrue(t, sawGuardFail, "guardFail=%v", sawGuardFail)
	}

	// Board tail + incremental cursor stitching.
	tailEntries, headSeq, err := mgr2.ReadBoardWindow(f.id, "", 0, "", "", "", tailSize, true)
	noErr(t, err, "ReadBoardWindow tail")
	wantTrue(t, headSeq >= minHeadSeq && len(tailEntries) == tailSize && tailEntries[0].Seq == headSeq-uint64(tailSize-1) && tailEntries[tailSize-1].Seq == headSeq, "tail mismatch head=%d", headSeq)
	var stitched []BoardEntry
	for cursor := uint64(0); ; {
		chunk, hSeq, err := mgr2.ReadBoardWindow(f.id, "", cursor, "", "", "", pageSize, false)
		noErr(t, err, "ReadBoardWindow forward")
		if len(chunk) == 0 {
			break
		}
		stitched = append(stitched, chunk...)
		cursor = chunk[len(chunk)-1].Seq
		if cursor >= hSeq {
			break
		}
	}
	wantEq(t, uint64(len(stitched)), headSeq, "stitched count")

	// WakeRouter @all broadcast cache + semaphore check.
	mgr2.promptSupervisor.Stop()
	beforeTraj, beforeSend := h.ls.trajCalls.Load(), h.ls.sendCalls.Load()
	f2.post(RoleCoordinator, "@all Scale checkpoint complete.")
	waitFor(t, 5*time.Second, "all member wake sends", func() bool { return h.ls.sendCalls.Load()-beforeSend >= int64(totalMembers) })
	wantTrue(t, h.ls.trajCalls.Load()-beforeTraj <= 10, "expected <=10 trajRPCs, got %d", h.ls.trajCalls.Load()-beforeTraj)
	semCap := int64(mgr2.waker.Concurrency())
	wantTrue(t, h.ls.maxInFlight.Load() <= semCap, "maxInFlight %d > semCap %d", h.ls.maxInFlight.Load(), semCap)

	// Offline proof verification across all proofs (totalTasks + GoalPlan + 2 Accords).
	proofRep := f2.verifyProofs(false)
	wantTrue(t, proofRep.AllVerified && proofRep.GoalPlanVerified && proofRep.TotalChecked == totalTasks+3, "VerifySwarmProofs: %+v", proofRep)
	t.Logf("Scale %d/%d verified in %v (bytes=%d)", totalMembers, totalTasks, time.Since(t0).Round(time.Millisecond), dirSizeBytes(filepath.Join(h.dir, "swarms", f.id)))
}

func TestLiveDogfoodRegressions(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(50*time.Millisecond, 15*time.Millisecond), withStepCount(3))
	f := h.initSwarm("conv-coord-reg", "Live Dogfood Regressions", "Verify fork_from, latest-8 delta, kickoff & Accord wake")

	f.task("t_kickoff", "Unique task purpose marker XYZ-999", func(r *CreateTaskRequest) { r.AcceptanceCriteria = "Unique acceptance marker ABC-777" })
	w1 := f.spawn("w1", "", "", func(r *SpawnMemberRequest) { r.Brief = "Complete assigned task"; r.TaskName = "t_kickoff" })
	sentW1 := h.ls.sentPrompts(w1.ConversationID)
	wantTrue(t, slices.ContainsFunc(sentW1, func(p string) bool { return strings.Contains(p, "XYZ-999") && strings.Contains(p, "ABC-777") }), "kickoff missing markers")

	v1 := f.spawn("v1", RoleWorker, "", func(r *SpawnMemberRequest) { r.ForkFrom = "w1"; r.Brief = "Forked sibling worker" })
	h.ls.mu.Lock()
	fp := h.ls.started[v1.ConversationID]
	h.ls.mu.Unlock()
	wantTrue(t, fp.ForkFromID == w1.ConversationID && fp.ForkStepIndex == 2, "fork=%+v", fp)

	for i := 1; i <= 20; i++ {
		f.post(RoleCoordinator, fmt.Sprintf("Chatter message #%02d", i), func(r *PostBoardRequest) { r.Channel = DefaultChannelContracts })
	}
	f.openAccord("g_opts", "Pick alpha or beta", []string{"w1", "v1"}, []AccordOptionSpec{{ID: "opt_alpha", Title: "Alpha"}, {ID: "opt_beta", Title: "Beta"}})
	delta := h.mgr.BuildPreInvocationDelta(v1.ConversationID)
	wantTrue(t, strings.Contains(delta, "Chatter message #20") && !strings.Contains(delta, "Chatter message #01"), "delta:\n%s", delta)
	wantContains(t, delta, "options=[opt_alpha, opt_beta]", "delta accord opts")
	h.ls.waitSentContains(t, v1.ConversationID, "options=[opt_alpha, opt_beta]", time.Second)
}

func TestBoardReadHardening_CursorsAndMetadata(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t, withTiming(50*time.Millisecond, 15*time.Millisecond))
	f := h.initSwarm("conv-coord-hardening", "Board Read Hardening", "Verify unfiltered-only cursor advancement and pagination")
	wA := f.spawn("worker-a", "", "")
	wB := f.spawn("worker-b", "", "")
	wC := f.spawn("worker-c", "", "")

	const totalPosts = 520
	var wantWA, wantTask, wantAccord int
	for i := 1; i <= totalPosts; i++ {
		caller, taskName, gate, ch := f.coordConv, "", "", ""
		if i%3 == 0 {
			caller = wA.ConversationID
			wantWA++
		}
		if i%10 == 0 {
			taskName, ch = "task-alpha", DefaultChannelContracts
			wantTask++
		}
		if i%25 == 0 {
			gate = "gate-beta"
			wantAccord++
		}
		f.post(caller, fmt.Sprintf("Hardening post #%03d", i), func(r *PostBoardRequest) {
			r.TaskName, r.AccordGateID, r.Channel = taskName, gate, ch
		})
	}

	headSeq := f.state().BoardSeq
	wantTrue(t, headSeq >= 524, "headSeq=%d", headSeq)
	cursors := func(name string) (uint64, uint64) {
		m := f.state().Members[name]
		return m.LastReadSeq, m.LastSeenPromptSeq
	}
	initLR, initLSP := cursors("worker-b")

	readWin := func(caller string, since uint64, author, task, accord string, limit int, tail bool, ctx string) *BoardWindowResult {
		t.Helper()
		res, err := h.mgr.ReadBoardWindowMeta(f.id, caller, since, author, task, accord, limit, tail)
		noErr(t, err, ctx)
		return res
	}

	// 1. Filtered reads never advance cursors.
	resA := readWin(wB.ConversationID, 0, "worker-a", "", "", 50, true, "filter author")
	wantTrue(t, resA.Mode == "tail" && resA.TailRequested && !resA.CursorAdvanced && resA.TotalMatching == wantWA &&
		len(resA.Entries) == 50 && resA.Truncated && !resA.HasMore && resA.OmittedCount == wantWA-50 &&
		resA.OmittedBeforeSeq == resA.Entries[0].Seq && resA.NextSinceSeq == resA.Entries[49].Seq, "resA=%+v", resA)
	resT := readWin(wB.ConversationID, 0, "", "task-alpha", "", 20, false, "filter task")
	wantTrue(t, resT.Mode == "forward" && !resT.TailRequested && !resT.CursorAdvanced && resT.TotalMatching == wantTask &&
		len(resT.Entries) == 20 && resT.Truncated && resT.HasMore && resT.OmittedCount == wantTask-20 &&
		resT.OmittedBeforeSeq == 0 && resT.NextSinceSeq == resT.Entries[19].Seq, "resT=%+v", resT)
	resAcc := readWin(wB.ConversationID, 0, "", "", "gate-beta", 200, true, "filter accord")
	wantTrue(t, !resAcc.CursorAdvanced && resAcc.TotalMatching == wantAccord && len(resAcc.Entries) == wantAccord &&
		!resAcc.Truncated && !resAcc.HasMore && resAcc.OmittedCount == 0 && resAcc.OmittedBeforeSeq == 0, "resAcc=%+v", resAcc)
	lr, lsp := cursors("worker-b")
	wantTrue(t, lr == initLR && lsp == initLSP, "filtered reads moved cursors (%d,%d)", lr, lsp)

	resCF := readWin(f.coordConv, 0, "worker-a", "", "", 200, true, "coord filter")
	wantTrue(t, !resCF.CursorAdvanced, "coord filter advanced cursor")
	block, _ := h.mgr.CheckStopGuard(f.coordConv)
	wantTrue(t, block, "CheckStopGuard should keep blocking")

	// 2. Forward pagination advances cursor only to page end.
	p1 := readWin(f.coordConv, 0, "", "", "", 100, false, "page 1")
	wantTrue(t, p1.Mode == "forward" && !p1.TailRequested && p1.CursorAdvanced && len(p1.Entries) == 100 &&
		p1.Entries[0].Seq == 1 && p1.Entries[99].Seq == 100 && p1.TotalMatching == int(headSeq) && p1.Truncated && p1.HasMore &&
		p1.OmittedCount == int(headSeq)-100 && p1.NextSinceSeq == 100, "p1=%+v", p1)
	lr, lsp = cursors(RoleCoordinator)
	wantTrue(t, lr == 100 && lsp == 100, "coord cursors=(%d,%d)", lr, lsp)
	block, reason := h.mgr.CheckStopGuard(f.coordConv)
	wantTrue(t, block && strings.Contains(reason, fmt.Sprintf("#%d", headSeq)), "stop guard: %v %q", block, reason)

	p1WB := readWin(wB.ConversationID, 0, "", "", "", 100, false, "wB p1")
	wantTrue(t, p1WB.CursorAdvanced && p1WB.NextSinceSeq == 100, "p1WB=%+v", p1WB)
	wantContains(t, h.mgr.BuildPreInvocationDelta(wB.ConversationID), "Hardening post #520", "deltaWB")

	reRead := readWin(f.coordConv, 0, "", "", "", 50, false, "reRead")
	wantTrue(t, !reRead.CursorAdvanced, "reRead advanced cursor")
	lr, lsp = cursors(RoleCoordinator)
	wantTrue(t, lr == 100 && lsp == 100, "cursor regressed")

	// 3. tail=true with since_seq>0 falls back to forward mode, and limit clamps to 1000.
	p2 := readWin(f.coordConv, 100, "", "", "", 150, true, "page 2")
	wantTrue(t, p2.Mode == "forward" && p2.TailRequested && p2.CursorAdvanced && len(p2.Entries) == 150 &&
		p2.Entries[0].Seq == 101 && p2.Entries[149].Seq == 250 && p2.TotalMatching == int(headSeq)-100 &&
		p2.Truncated && p2.HasMore && p2.OmittedCount == int(headSeq)-250 && p2.NextSinceSeq == 250, "p2=%+v", p2)
	p3 := readWin(f.coordConv, 250, "", "", "", 5000, false, "page 3")
	wantTrue(t, p3.Mode == "forward" && !p3.Truncated && !p3.HasMore && p3.OmittedCount == 0 &&
		p3.NextSinceSeq == headSeq && p3.CursorAdvanced, "p3=%+v", p3)
	block, _ = h.mgr.CheckStopGuard(f.coordConv)
	wantTrue(t, !block, "CheckStopGuard should clear at head")

	// 4. Empty forward read with sinceSeq >= headSeq.
	f.post("worker-a", "Post after coordinator caught up")
	newHead := headSeq + 1
	caughtUp := readWin(f.coordConv, newHead, "", "", "", 200, false, "caughtUp")
	wantTrue(t, len(caughtUp.Entries) == 0 && caughtUp.NextSinceSeq == newHead && caughtUp.CursorAdvanced && !caughtUp.Truncated && !caughtUp.HasMore, "caughtUp=%+v", caughtUp)

	// 5-6. Default tail read & ReadBoardWindow wrapper parity.
	tailWC := readWin(wC.ConversationID, 0, "", "", "", 0, true, "tailWC")
	wantTrue(t, tailWC.Mode == "tail" && tailWC.TailRequested && tailWC.CursorAdvanced && len(tailWC.Entries) == 200 &&
		tailWC.Entries[0].Seq == newHead-199 && tailWC.Entries[199].Seq == newHead && tailWC.OmittedBeforeSeq == newHead-199, "tailWC=%+v", tailWC)
	tailWC2 := readWin(wC.ConversationID, 0, "", "", "", 0, true, "tailWC2")
	wantTrue(t, !tailWC2.CursorAdvanced, "second tail at head should not advance")
	compat, cHead, err := h.mgr.ReadBoardWindow(f.id, "", 0, "", "", "", 200, true)
	noErr(t, err, "ReadBoardWindow")
	wantTrue(t, cHead == newHead && len(compat) == 200 && compat[0].Seq == tailWC.Entries[0].Seq, "wrapper mismatch")
}

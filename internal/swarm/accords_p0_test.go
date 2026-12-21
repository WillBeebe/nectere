package swarm

import (
	"context"
	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestBB22a_ProposalWindowDoesNotLivelockMarkWaitOrStopGuard(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2")

	// Open AllowProposals Accord requiring explicit proposal close before voting.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_prop_livelock",
		Purpose:              "Brainstorm before voting",
		Privacy:              nex.BallotPrivacyPublic,
		AllowProposals:       true,
		RequireProposalClose: true,
		Voters:               []string{"v1", "v2"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	// 1. Voting while proposal window is open MUST be rejected.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g_prop_livelock",
		OptionID:     "opt_a",
		Rationale:    "Premature vote",
	}); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected premature vote rejected while proposal window open, got err=%v", err)
	}

	// 2. CheckStopGuard MUST NOT block unparked voter v1 while proposal window is open (no livelock!).
	if cont, reason := mgr.CheckStopGuard(convs["v1"]); cont {
		t.Fatalf("expected CheckStopGuard NOT to block v1 during open proposal window, got cont=true reason=%q", reason)
	}

	// 3. MarkWait MUST allow voter v1 to park cleanly while proposal window is open!
	wRes, err := mgr.MarkWait(sid, convs["v1"], WakeModeMentions)
	if err != nil {
		t.Fatalf("MarkWait(v1): %v", err)
	}
	if !wRes.Parked {
		t.Fatalf("expected v1 to park cleanly while proposal window is open, got %+v", wRes)
	}

	// 4. Coordinator closes proposals -> voting opens -> MarkWait MUST now refuse parking & CheckStopGuard MUST block unparked voter!
	if _, err := mgr.CloseAccordProposals(CloseProposalsRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_prop_livelock",
		Reason:       "Open voting",
	}); err != nil {
		t.Fatalf("CloseAccordProposals: %v", err)
	}

	// Unparked v2 attempting to stop MUST now be blocked by CheckStopGuard!
	if cont, reason := mgr.CheckStopGuard(convs["v2"]); !cont || !strings.Contains(reason, "g_prop_livelock") {
		t.Fatalf("expected CheckStopGuard to block unparked v2 once voting opened, got cont=%v reason=%q", cont, reason)
	}

	// v2 attempting MarkWait MUST be refused with PendingWork.OpenAccords!
	wRes2, err := mgr.MarkWait(sid, convs["v2"], WakeModeMentions)
	if err != nil {
		t.Fatalf("MarkWait(v2): %v", err)
	}
	if wRes2.Parked || wRes2.PendingWork == nil || len(wRes2.PendingWork.OpenAccords) != 1 || wRes2.PendingWork.OpenAccords[0].GateID != "g_prop_livelock" {
		t.Fatalf("expected MarkWait to refuse parking v2 once voting opened, got %+v", wRes2)
	}

	// Previously parked v1 MUST be caught by CheckStopGuard post-wait race guard on accord_proposals_closed!
	if cont, reason := mgr.CheckStopGuard(convs["v1"]); !cont || !strings.Contains(reason, "g_prop_livelock") {
		t.Fatalf("expected CheckStopGuard to wake parked v1 after accord_proposals_closed, got cont=%v reason=%q", cont, reason)
	}
}

func TestBB22b_CoordinatorParksCleanlyWithOpenAccordsWhenAllTasksTerminal(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "v1", "v2")

	// Complete & accept the only task so allTasksTerminalLocked() == true under AutoSettle!
	completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["v1"], "t_done", "w1", "v1", "Done deliverable", false)
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	ls.mu.Lock()
	mutateMetadataForTest(ls, func(st *SwarmSnapshot) { st.AutoSettle = true })
	ls.mu.Unlock()

	// Open an Accord AFTER all tasks are already terminal.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_post_task_accord",
		Purpose:      "Final ratification after all tasks settled",
		Privacy:      nex.BallotPrivacyPublic,
		Voters:       []string{"v1", "v2"},
		Options: []AccordOptionSpec{
			{ID: "ship", Title: "Ship"},
			{ID: "hold", Title: "Hold"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}

	// 1. Unparked coordinator ending turn while Accord is open MUST be nudged to call nex_wait.
	if cont, reason := mgr.CheckStopGuard(coordConv); !cont || !strings.Contains(reason, "nex_wait") {
		t.Fatalf("expected CheckStopGuard to require nex_wait for unparked coordinator with open Accord, got cont=%v reason=%q", cont, reason)
	}

	// 2. MarkWait MUST park coordinator cleanly (NOT refuse with SWARM COMPLETE while Accord is open!).
	wRes, err := mgr.MarkWait(sid, coordConv, WakeModeEvents)
	if err != nil {
		t.Fatalf("MarkWait(coord): %v", err)
	}
	if !wRes.Parked {
		t.Fatalf("expected coordinator to park cleanly while open Accord exists, got %+v", wRes)
	}

	// 3. CheckStopGuard MUST now return cont=false so parked coordinator reaches 0 tokens cleanly!
	if cont, reason := mgr.CheckStopGuard(coordConv); cont {
		t.Fatalf("expected CheckStopGuard to allow parked coordinator to sleep while Accord open, got cont=true reason=%q", reason)
	}

	// 4. MarkWaitMulti MUST ALSO park coordinator cleanly while open Accord exists!
	wmRes, err := mgr.MarkWaitMulti(coordConv, sid, WakeModeEvents)
	if err != nil {
		t.Fatalf("MarkWaitMulti(coord): %v", err)
	}
	if !wmRes.Parked {
		t.Fatalf("expected MarkWaitMulti to park coordinator while open Accord exists, got %+v", wmRes)
	}

	// 5. Voters cast ballots -> Accord auto-resolves -> NOW MarkWait refuses with SWARM COMPLETE!
	for _, voter := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[voter], GateID: "g_post_task_accord",
			OptionID: "ship", Rationale: "Ship it",
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", voter, err)
		}
	}
	wDone, err := mgr.MarkWait(sid, coordConv, WakeModeEvents)
	if err != nil {
		t.Fatalf("MarkWait(coord after accord resolved): %v", err)
	}
	if wDone.Parked || !strings.Contains(wDone.Reason, "SWARM COMPLETE") {
		t.Fatalf("expected SWARM COMPLETE refusal once all tasks AND Accords are terminal, got %+v", wDone)
	}
}

func TestBB22c_ProposalPolicyPersistsAcrossDaemonRestartSQLite(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	backend, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	mgr, err := NewManager(nil, dataDir, dataDir, backend)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	coordConv := "conv-coord-bb22c"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "BB-22c SQLite ProposalPolicy Persistence",
		GoalPurpose:       "Ensure ProposalPolicy never fails open across daemon restarts",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "V1"})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "V2"})
	if err != nil {
		t.Fatalf("SpawnMember(v2): %v", err)
	}

	ac, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_persist_policy",
		Purpose:              "Restart-safe proposal window",
		Privacy:              nex.BallotPrivacyPublic,
		AllowProposals:       true,
		RequireProposalClose: true,
		MinProposals:         1,
		Voters:               []string{v1.Name, v2.Name},
		Options:              []AccordOptionSpec{{ID: "opt_genesis", Title: "Genesis"}},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	if ac.ProposalPolicy == nil || !ac.ProposalPolicy.RequireClose || ac.ProposalPolicy.MinProposals != 1 || ac.ProposalPolicy.Closed {
		t.Fatalf("expected persisted ProposalPolicy on AccordRecord, got %+v", ac.ProposalPolicy)
	}

	// Simulate full daemon restart: wipe package-level accordProposalMeta AND reopen Manager from SQLite!
	v3.DefaultAccordSupport().ForgetProposal(accordCacheKey(sid, ac.AccordID))
	mgr.Close()
	_ = backend.Close()

	backend2, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend(restart 1): %v", err)
	}
	t.Cleanup(func() { _ = backend2.Close() })
	mgr2, err := NewManager(nil, dataDir, dataDir, backend2)
	if err != nil {
		t.Fatalf("NewManager(restart 1): %v", err)
	}
	t.Cleanup(func() { mgr2.Close() })

	// Voting MUST STILL fail closed after restart!
	if _, err := mgr2.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_persist_policy",
		OptionID: "opt_genesis", Rationale: "Attempt bypass after restart",
	}); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected vote to STILL fail closed after SQLite restart, got err=%v", err)
	}

	// Propose 1 option, close proposals, restart AGAIN -> ProposeAccordOption MUST stay closed while voting works!
	if _, err := mgr2.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_persist_policy",
		Option: AccordOptionSpec{ID: "opt_dyn", Title: "Dynamic Option"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption: %v", err)
	}
	if _, err := mgr2.CloseAccordProposals(CloseProposalsRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_persist_policy", Reason: "Ready",
	}); err != nil {
		t.Fatalf("CloseAccordProposals: %v", err)
	}

	v3.DefaultAccordSupport().ForgetProposal(accordCacheKey(sid, ac.AccordID))
	mgr2.Close()
	_ = backend2.Close()

	backend3, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend(restart 2): %v", err)
	}
	t.Cleanup(func() { _ = backend3.Close() })
	mgr3, err := NewManager(nil, dataDir, dataDir, backend3)
	if err != nil {
		t.Fatalf("NewManager(restart 2): %v", err)
	}
	t.Cleanup(func() { mgr3.Close() })
	if _, err := mgr3.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_persist_policy",
		Option: AccordOptionSpec{ID: "opt_late", Title: "Late Option"},
	}); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected late proposal rejected after close + restart, got err=%v", err)
	}
	if _, err := mgr3.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_persist_policy",
		OptionID: "opt_dyn", Rationale: "Vote after close + restart",
	}); err != nil {
		t.Fatalf("CastAccordBallot(v1) after close+restart: %v", err)
	}
}

func TestBB23a_BallotApprovalAutoResolveWaitsForFullBallotOrFinalize(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		t.Fatalf("LoadOrCreateVaultKey: %v", err)
	}
	backend, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	mgr, err := NewManager(nil, dataDir, dataDir, backend)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })
	coordConv := "conv-coord-bb23a"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "BB-23a BallotApproval AutoResolve",
		GoalPurpose:       "Prevent premature auto_resolve on single-option shorthand in BallotApproval mode",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "V1"})
	if err != nil {
		t.Fatalf("SpawnMember(v1): %v", err)
	}
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "V2"})
	if err != nil {
		t.Fatalf("SpawnMember(v2): %v", err)
	}

	autoTrue := true
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_approval_seq",
		Purpose:      "Multi-option approval vote",
		Privacy:      nex.BallotPrivacyPublic,
		BallotMode:   nex.BallotApproval,
		AutoResolve:  &autoTrue,
		Voters:       []string{v1.Name, v2.Name},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "A"},
			{ID: "opt_b", Title: "B"},
			{ID: "opt_c", Title: "C"},
			{ID: "opt_d", Title: "D"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(g_approval_seq): %v", err)
	}

	// 1. Both voters submit single-option ABSTAIN on 1 of 4 options -> MUST NOT auto-resolve!
	for _, vm := range []*MemberRecord{v1, v2} {
		rec, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: vm.ConversationID, GateID: "g_approval_seq",
			OptionID: "opt_a", Position: nex.BallotAbstain, Rationale: "Abstain on opt_a only",
		})
		if err != nil {
			t.Fatalf("CastAccordBallot(%s opt_a): %v", vm.Name, err)
		}
		if rec.Phase != nex.AccordPhaseOpen {
			t.Fatalf("expected Accord to remain OPEN after single-option shorthand on 1/4 options, got phase=%s", rec.Phase)
		}
	}
	if cnt, _ := countAccordParticipation(mgr.GetSwarmOrNil(sid).Accords["g_approval_seq"]); cnt != 0 {
		t.Fatalf("expected countAccordParticipation=0 with partial single-option votes, got %d", cnt)
	}

	// 2. v1 votes on remaining 3 options one-by-one -> v1 becomes complete (4/4), Accord STILL open awaiting v2!
	for _, item := range []struct {
		opt string
		pos nex.BallotPosition
	}{
		{"opt_b", nex.BallotApprove},
		{"opt_c", nex.BallotApprove},
		{"opt_d", nex.BallotDissent},
	} {
		rec, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_approval_seq",
			OptionID: item.opt, Position: item.pos, Rationale: "v1 vote " + item.opt,
		})
		if err != nil {
			t.Fatalf("CastAccordBallot(v1 %s): %v", item.opt, err)
		}
		if rec.Phase != nex.AccordPhaseOpen {
			t.Fatalf("expected Accord still OPEN while v2 has only 1/4 options, got phase=%s", rec.Phase)
		}
	}
	if cnt, _ := countAccordParticipation(mgr.GetSwarmOrNil(sid).Accords["g_approval_seq"]); cnt != 1 {
		t.Fatalf("expected countAccordParticipation=1 once v1 covered 4/4 options, got %d", cnt)
	}

	// 3. v2 casts opt_b approve without finalizing, then restart daemon -> state persists (still open, count=1)!
	if rec, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_approval_seq",
		OptionID: "opt_b", Position: nex.BallotApprove, Rationale: "v2 approves opt_b",
	}); err != nil || rec.Phase != nex.AccordPhaseOpen {
		t.Fatalf("expected v2 opt_b to leave Accord open, rec=%+v err=%v", rec, err)
	}
	mgr.Close()
	_ = backend.Close()
	backend2, err := NewSQLiteFileBackend(filepath.Join(dataDir, "swarms"), "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend(reload): %v", err)
	}
	t.Cleanup(func() { _ = backend2.Close() })
	mgr2, err := NewManager(nil, dataDir, dataDir, backend2)
	if err != nil {
		t.Fatalf("NewManager(reload): %v", err)
	}
	t.Cleanup(func() { mgr2.Close() })
	if cnt, _ := countAccordParticipation(mgr2.GetSwarmOrNil(sid).Accords["g_approval_seq"]); cnt != 1 {
		t.Fatalf("expected countAccordParticipation=1 after restart, got %d", cnt)
	}

	// 4. v2 explicitly sends finalize_ballot=true (standalone) -> NOW auto_resolve fires and winner=opt_b!
	finTrue := true
	finalRec, err := mgr2.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_approval_seq",
		FinalizeBallot: &finTrue, Rationale: "Finalize v2 ballot",
	})
	if err != nil {
		t.Fatalf("CastAccordBallot(v2 finalize_ballot=true): %v", err)
	}
	if finalRec.Phase != nex.AccordPhaseDecided || finalRec.Outcome == nil || finalRec.Outcome.WinningOptionID != "opt_b" {
		t.Fatalf("expected Decided winner=opt_b after finalize_ballot=true, got phase=%s outcome=%+v", finalRec.Phase, finalRec.Outcome)
	}

	// 5. Confirm atomic req.Choices map submission STILL auto-resolves immediately (Option A backward compatibility).
	if _, err := mgr2.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_approval_atomic_choices",
		Purpose:      "Atomic choices{} map auto-resolve",
		Privacy:      nex.BallotPrivacyPublic,
		BallotMode:   nex.BallotApproval,
		AutoResolve:  &autoTrue,
		Voters:       []string{v1.Name, v2.Name},
		Options: []AccordOptionSpec{
			{ID: "x", Title: "X"},
			{ID: "y", Title: "Y"},
			{ID: "z", Title: "Z"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(g_approval_atomic_choices): %v", err)
	}
	if _, err := mgr2.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_approval_atomic_choices",
		Choices: map[string]nex.BallotPosition{"x": nex.BallotApprove, "y": nex.BallotApprove}, Rationale: "v1 atomic",
	}); err != nil {
		t.Fatalf("CastAccordBallot(v1 atomic): %v", err)
	}
	resAtomic, err := mgr2.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_approval_atomic_choices",
		Choices: map[string]nex.BallotPosition{"x": nex.BallotApprove}, Rationale: "v2 atomic",
	})
	if err != nil {
		t.Fatalf("CastAccordBallot(v2 atomic): %v", err)
	}
	if resAtomic.Phase != nex.AccordPhaseDecided || resAtomic.Outcome == nil || resAtomic.Outcome.WinningOptionID != "x" {
		t.Fatalf("expected atomic choices{} map to auto-resolve winner=x, got phase=%s outcome=%+v", resAtomic.Phase, resAtomic.Outcome)
	}
}

func TestBB23b_PromoteAccordAcceptsUnbrokenTieDeadlock(t *testing.T) {
	ctx := context.Background()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2", "v3", "v4")

	// Stage 1: Public Accord with TieBreak=deadlock & MinApprovalW=2 resulting in a 2-way unbroken_tie between opt_a and opt_b.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:          sid,
		CallerConvID:     coordConv,
		GateID:           "g_s1_tie",
		Purpose:          "Stage 1 brainstorm producing unbroken_tie",
		Privacy:          nex.BallotPrivacyPublic,
		BallotMode:       nex.BallotSingleChoice,
		TieBreak:         nex.TieBreakDeadlock,
		MinApprovalCount: 2,
		MinApprovalW:     2,
		Voters:           []string{"v1", "v2", "v3", "v4"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
			{ID: "opt_b", Title: "Option B"},
			{ID: "opt_c", Title: "Option C"},
			{ID: "opt_d", Title: "Option D"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord(g_s1_tie): %v", err)
	}

	votes := map[string]string{
		"v1": "opt_a",
		"v2": "opt_a",
		"v3": "opt_b",
		"v4": "opt_b",
	}
	for voter, opt := range votes {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[voter], GateID: "g_s1_tie",
			OptionID: opt, Rationale: "Vote " + opt,
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", voter, err)
		}
	}
	s1 := mgr.GetSwarmOrNil(sid).Accords["g_s1_tie"]
	if s1 == nil || s1.Phase != nex.AccordPhaseDeadlocked || s1.Outcome == nil || s1.Outcome.DeadlockReason != nex.DeadlockTie {
		t.Fatalf("expected Stage 1 deadlocked(unbroken_tie), got %+v", s1)
	}

	// 1. PromoteAccord with default (TopK=0) MUST promote ONLY the tied finalists (opt_a, opt_b) and pin Stage-1 PolicyHash!
	s2Tied, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_s1_tie",
		TargetGateID: "g_s2_runoff_tied",
		Purpose:      "Sealed Paillier runoff for tied finalists",
	})
	if err != nil {
		t.Fatalf("PromoteAccord(unbroken_tie default): %v", err)
	}
	var gotIDs []string
	for _, o := range s2Tied.Options {
		gotIDs = append(gotIDs, o.ID)
	}
	if !slices.Equal(gotIDs, []string{"opt_a", "opt_b"}) {
		t.Fatalf("expected tied finalists [opt_a opt_b], got %v", gotIDs)
	}
	wantPolicyHash := ComputeAccordPromotionPolicyHash(s1.AccordID, s1.Head, s1.Outcome.OutcomeHash, gotIDs)
	if s2Tied.PolicyHash != wantPolicyHash {
		t.Fatalf("expected pinned Stage-1 PolicyHash=%q, got %q", wantPolicyHash, s2Tied.PolicyHash)
	}
	if s2Tied.PromotedFromGateID != "g_s1_tie" || s2Tied.PromotedFromHead != s1.Head {
		t.Fatalf("expected PromotedFrom lineage populated, got %+v", s2Tied)
	}

	// 2. PromoteAccord with TopK=3 MUST rank tied finalists first + include 3rd option and pin PolicyHash!
	s2TopK, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_s1_tie",
		TargetGateID: "g_s2_runoff_top3",
		TopK:         3,
	})
	if err != nil {
		t.Fatalf("PromoteAccord(unbroken_tie top_k=3): %v", err)
	}
	var gotTop3 []string
	for _, o := range s2TopK.Options {
		gotTop3 = append(gotTop3, o.ID)
	}
	if len(gotTop3) != 3 || gotTop3[0] != "opt_a" || gotTop3[1] != "opt_b" || gotTop3[2] != "opt_c" {
		t.Fatalf("expected top_k=3 [opt_a opt_b opt_c], got %v", gotTop3)
	}
	wantTop3Hash := ComputeAccordPromotionPolicyHash(s1.AccordID, s1.Head, s1.Outcome.OutcomeHash, gotTop3)
	if s2TopK.PolicyHash != wantTop3Hash {
		t.Fatalf("expected pinned Stage-1 PolicyHash=%q for top_k=3, got %q", wantTop3Hash, s2TopK.PolicyHash)
	}

	// 3. Non-tie deadlocks (e.g. DeadlockNoThresholdMet / DeadlockNoQuorum) MUST STILL be rejected!
	autoFalse := false
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_s1_no_quorum",
		Purpose:      "Deadlock with quorum_not_met",
		Privacy:      nex.BallotPrivacyPublic,
		AutoResolve:  &autoFalse,
		Quorum:       4,
		Voters:       []string{"v1", "v2", "v3", "v4"},
		Options:      []AccordOptionSpec{{ID: "x", Title: "X"}, {ID: "y", Title: "Y"}},
	}); err != nil {
		t.Fatalf("OpenAccord(g_s1_no_quorum): %v", err)
	}
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_s1_no_quorum", Reason: "Resolve with 0 votes",
	}); err != nil {
		t.Fatalf("ResolveAccord(g_s1_no_quorum): %v", err)
	}
	if _, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_s1_no_quorum",
		TargetGateID: "g_s2_should_fail",
	}); err == nil || !strings.Contains(err.Error(), "quorum_not_met") {
		t.Fatalf("expected non-tie deadlock (quorum_not_met) rejected by PromoteAccord, got err=%v", err)
	}
}

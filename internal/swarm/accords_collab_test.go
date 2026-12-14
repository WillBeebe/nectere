package swarm

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSealedAccordRationaleSaltedShuffledAndPostCommit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2", "v3", "w1")

	// Complete one evidence task for veto testing.
	completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["v1"], "t_ev_sealed", "w1", "v1", "Evidence report", false)

	// 1. Open 3-voter sealed_paillier Accord (RevealRationaleAuthors=false by default, AutoResolve=false so we inspect pre-resolve state).
	autoResFalse := false
	ac1, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		GateID:        "g_sealed_anon",
		Purpose:       "Choose architecture privately",
		Privacy:       nex.BallotPrivacySealedPaillier,
		AllowVeto:     true,
		AutoResolve:   &autoResFalse,
		Voters:        []string{"v1", "v2", "v3"},
		EvidenceTasks: []string{"t_ev_sealed"},
		Options: []AccordOptionSpec{
			{ID: "opt_a", Title: "Option A"},
			{ID: "opt_b", Title: "Option B"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(g_sealed_anon): %v", err)
	}

	// Verify failed/aborted Transact NEVER strands a plaintext rationale in KeyVault!
	// Attempt a ballot with an invalid option ID -> Nexum/Encrypt fails before commit, vault remains empty.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_sealed_anon",
		OptionID: "nonexistent_opt", Rationale: "MUST-NOT-BE-VAULTED-ON-FAIL",
	}); err == nil {
		t.Fatalf("expected invalid option ballot to fail")
	}
	// Also trigger a failure INSIDE AccordStore.Transact (e.g., veto referencing an unattested/unknown evidence ID)!
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_sealed_anon",
		OptionID: "opt_a", VetoOptionID: "opt_b", VetoEvidenceIDs: []string{"no_such_evidence"},
		VetoReason: "bad evidence veto", Rationale: "MUST-NOT-STRAND-ON-TRANSACT-ABORT",
	}); err == nil {
		t.Fatalf("expected Transact abort on invalid veto evidence ID")
	}
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	if stranded := ls.vault.SealedRationales(ac1.AccordID); len(stranded) != 0 {
		t.Fatalf("expected ZERO stranded rationales in KeyVault after failed Transact, got %+v", stranded)
	}

	if testing.Short() {
		t.Log("Live crypto suite covers rationale release, shuffling and author checks")
		return
	}

	// Cast 3 valid sealed ballots, including a combined ballot+veto by v2 testing separate VetoReason!
	r1 := "v1 secret rationale: opt_a avoids lock contention"
	r2 := "v2 secret rationale: opt_b has quadratic complexity"
	r3 := "v3 secret rationale: opt_a is cleaner to maintain"

	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_sealed_anon",
		OptionID: "opt_a", Rationale: r1,
	}); err != nil {
		t.Fatalf("CastAccordBallot(v1): %v", err)
	}
	acAfterVeto, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v2"], GateID: "g_sealed_anon",
		OptionID:        "opt_a",
		VetoOptionID:    "opt_b",
		VetoEvidenceIDs: []string{"t_ev_sealed"},
		VetoReason:      "PUBLIC-VETO-REASON-ONLY",
		Rationale:       r2,
	})
	if err != nil {
		t.Fatalf("CastAccordBallot(v2 + veto): %v", err)
	}
	// Confirm separate VetoReason: rec.Vetoes & board_entries MUST NOT leak r2!
	if len(acAfterVeto.Vetoes) != 1 || acAfterVeto.Vetoes[0].Reason != "PUBLIC-VETO-REASON-ONLY" {
		t.Fatalf("expected isolated VetoReason on rec.Vetoes, got %+v", acAfterVeto.Vetoes)
	}
	vetoCards, err := mgr.ReadBoardWithOptions(ReadBoardOptions{
		SwarmID: sid, CallerConvID: coordConv, AccordGateID: "g_sealed_anon", Actions: []string{"accord_veto"},
	})
	if err != nil || len(vetoCards.Entries) != 1 {
		t.Fatalf("expected 1 accord_veto board card, got len=%d err=%v", len(vetoCards.Entries), err)
	}
	if strings.Contains(vetoCards.Entries[0].Text, r2) || !strings.Contains(vetoCards.Entries[0].Text, "PUBLIC-VETO-REASON-ONLY") {
		t.Fatalf("sealed ballot rationale leaked into accord_veto board card: %q", vetoCards.Entries[0].Text)
	}

	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v3"], GateID: "g_sealed_anon",
		OptionID: "opt_a", Rationale: r3,
	}); err != nil {
		t.Fatalf("CastAccordBallot(v3): %v", err)
	}

	// Verify 32-byte salted commitments inside RecordedSealedBallot.RationaleHash (no unsalted preimage match!).
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	preView, err := stores.Accords.View(ac1.AccordID)
	releaseStores()
	if err != nil {
		t.Fatal(err)
	}
	vaulted := ls.vault.SealedRationales(ac1.AccordID)
	if len(vaulted) != 3 || len(preView.SealedBallots) != 3 {
		t.Fatalf("expected 3 vaulted rationales and 3 sealed ballots, got vaulted=%d ballots=%d", len(vaulted), len(preView.SealedBallots))
	}
	for voter, vr := range vaulted {
		if len(vr.Salt) != 64 || !isHex64(vr.Salt) {
			t.Fatalf("expected 32-byte (64-hex) CSPRNG salt for %s, got %q", voter, vr.Salt)
		}
		if vr.RationaleHash == nex.Hash(vr.Plaintext) {
			t.Fatalf("sealed rationale hash for %s must be salted, not unsalted nex.Hash(plaintext)", voter)
		}
		if vr.RationaleHash != ComputeSealedRationaleHash(vr.Salt, vr.Plaintext) {
			t.Fatalf("salted rationale hash mismatch for %s", voter)
		}
		vPub, _, _ := ls.vault.PublicKey(voter)
		matched := false
		for _, sb := range preView.SealedBallots {
			if sb.Actor == vPub.ID() && sb.RationaleHash == vr.RationaleHash {
				matched = true
			}
		}
		if !matched {
			t.Fatalf("vaulted salted hash for %s not committed in RecordedSealedBallot", voter)
		}
	}

	// Resolve g_sealed_anon -> rationales released, verified, anonymized (NO author/hash/salt in struct or JSON!).
	resolvedAnon, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_anon", Reason: "Tally complete",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(g_sealed_anon): %v", err)
	}
	if resolvedAnon.Phase != nex.AccordPhaseDecided || len(resolvedAnon.ReleasedRationales) != 3 || resolvedAnon.TamperedRationales != 0 {
		t.Fatalf("expected 3 verified released rationales, got phase=%s len=%d tampered=%d",
			resolvedAnon.Phase, len(resolvedAnon.ReleasedRationales), resolvedAnon.TamperedRationales)
	}
	var gotTexts []string
	for _, rr := range resolvedAnon.ReleasedRationales {
		if !rr.Verified || rr.Author != "" || rr.RationaleHash != "" || rr.Salt != "" {
			t.Fatalf("expected anonymized ReleasedRationale (Author/RationaleHash/Salt omitted), got %+v", rr)
		}
		raw, _ := json.Marshal(rr)
		sRaw := string(raw)
		if strings.Contains(sRaw, `"author"`) || strings.Contains(sRaw, `"rationale_hash"`) || strings.Contains(sRaw, `"salt"`) {
			t.Fatalf("anonymized JSON leaked forbidden correlation fields: %s", sRaw)
		}
		gotTexts = append(gotTexts, rr.Text)
	}
	for _, want := range []string{r1, r2, r3} {
		if !slices.Contains(gotTexts, want) {
			t.Fatalf("missing released rationale %q in %v", want, gotTexts)
		}
	}

	// Verify CSPRNG shuffle actually permutes order across repeated trials.
	sawDifferentOrder := false
	for trial := 0; trial < 24; trial++ {
		items := []ReleasedRationale{{Text: "a"}, {Text: "b"}, {Text: "c"}, {Text: "d"}}
		if err := cryptoShuffleReleasedRationales(items); err != nil {
			t.Fatalf("cryptoShuffleReleasedRationales: %v", err)
		}
		if items[0].Text != "a" || items[1].Text != "b" || items[2].Text != "c" || items[3].Text != "d" {
			sawDifferentOrder = true
			break
		}
	}
	if !sawDifferentOrder {
		t.Fatalf("expected CSPRNG shuffle to permute order across 24 trials")
	}

	// 2. RevealRationaleAuthors=true includes Author, RationaleHash, and Salt!
	acReveal, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_reveal",
		Purpose: "Reveal authors", Privacy: nex.BallotPrivacySealedPaillier,
		RevealRationaleAuthors: true, Voters: []string{"v1", "v2"},
		Options: []AccordOptionSpec{{ID: "yes", Title: "Yes"}, {ID: "no", Title: "No"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v1"], GateID: acReveal.GateID, OptionID: "yes", Rationale: "v1 yes"}); err != nil {
		t.Fatal(err)
	}
	resReveal, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v2"], GateID: acReveal.GateID, OptionID: "yes", Rationale: "v2 yes"})
	if err != nil {
		t.Fatal(err)
	}
	if len(resReveal.ReleasedRationales) != 2 {
		t.Fatalf("expected 2 revealed rationales, got %+v", resReveal.ReleasedRationales)
	}
	for _, rr := range resReveal.ReleasedRationales {
		if rr.Author == "" || !isHex64(rr.Salt) || rr.RationaleHash != ComputeSealedRationaleHash(rr.Salt, rr.Text) || !rr.Verified {
			t.Fatalf("expected full verified Author/Salt/RationaleHash when RevealRationaleAuthors=true, got %+v", rr)
		}
	}

	// 3. Tampered vaulted rationale MUST be discarded & flagged via TamperedRationales!
	acTamper, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_tamper",
		Purpose: "Tamper detection", Privacy: nex.BallotPrivacySealedPaillier,
		AutoResolve: &autoResFalse, Voters: []string{"v1", "v2"},
		Options: []AccordOptionSpec{{ID: "yes", Title: "Yes"}, {ID: "no", Title: "No"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_sealed_tamper", OptionID: "yes", Rationale: "honest v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v2"], GateID: "g_sealed_tamper", OptionID: "yes", Rationale: "honest v2"}); err != nil {
		t.Fatal(err)
	}
	// Tamper v2's vaulted plaintext while leaving its committed RecordedSealedBallot.RationaleHash unchanged.
	v2Entry := ls.vault.SealedRationales(acTamper.AccordID)["v2"]
	if err := ls.vault.PutSealedRationale(acTamper.AccordID, "v2", v2Entry.Salt, v2Entry.RationaleHash, "TAMPERED PLAINTEXT"); err != nil {
		t.Fatal(err)
	}
	resTamper, err := mgr.ResolveAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_tamper"})
	if err != nil {
		t.Fatal(err)
	}
	if resTamper.TamperedRationales != 1 || len(resTamper.ReleasedRationales) != 1 || resTamper.ReleasedRationales[0].Text != "honest v1" {
		t.Fatalf("expected tampered rationale discarded & flagged (tampered=1, released=[honest v1]), got tampered=%d released=%+v",
			resTamper.TamperedRationales, resTamper.ReleasedRationales)
	}

	// 4. Suppress rationale release when ParticipatingCount < 2 (lone-voter anonymity protection)!
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_lone",
		Purpose: "Lone voter suppression", Privacy: nex.BallotPrivacySealedPaillier,
		AutoResolve: &autoResFalse, Quorum: 1, MinApprovalW: 1,
		Voters:  []string{"v1", "v2"},
		Options: []AccordOptionSpec{{ID: "yes", Title: "Yes"}, {ID: "no", Title: "No"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_sealed_lone", OptionID: "yes", Rationale: "lone secret"}); err != nil {
		t.Fatal(err)
	}
	resLone, err := mgr.ResolveAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_lone"})
	if err != nil {
		t.Fatal(err)
	}
	if len(resLone.ReleasedRationales) != 0 || !strings.Contains(resLone.RationaleReleaseSuppressedReason, "< 2") {
		t.Fatalf("expected lone-voter rationale release suppressed, got released=%+v reason=%q",
			resLone.ReleasedRationales, resLone.RationaleReleaseSuppressedReason)
	}

	// 5. Suppress rationale release on terminal EXPIRED Accord (even with >=2 ballots)!
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_expired",
		Purpose: "Expired suppression", Privacy: nex.BallotPrivacySealedPaillier,
		AutoResolve: &autoResFalse, Voters: []string{"v1", "v2"},
		Options: []AccordOptionSpec{{ID: "yes", Title: "Yes"}, {ID: "no", Title: "No"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_sealed_expired", OptionID: "yes", Rationale: "expired v1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs["v2"], GateID: "g_sealed_expired", OptionID: "no", Rationale: "expired v2"}); err != nil {
		t.Fatal(err)
	}
	resExpired, err := mgr.ExpireAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_sealed_expired", Reason: "Deadline passed"})
	if err != nil {
		t.Fatalf("ExpireAccord: %v", err)
	}
	if resExpired.Phase != nex.AccordPhaseExpired || len(resExpired.ReleasedRationales) != 0 || !strings.Contains(resExpired.RationaleReleaseSuppressedReason, "expired") {
		t.Fatalf("expected expired Accord to suppress rationale release, got phase=%s released=%+v reason=%q",
			resExpired.Phase, resExpired.ReleasedRationales, resExpired.RationaleReleaseSuppressedReason)
	}

	// Ensure unused ctx reference stays clean.
	_ = ctx
}

func TestAccordPromotePublicToSealedPolicyHash(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "w2", "v1", "v2")

	// Complete an evidence task to test DeriveFromTasks and CarryGuards=true vs false!
	completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["v1"], "t_arch_ev", "w1", "v1", "Benchmark report", false)
	completeTestTask(t, mgr, sid, coordConv, convs["w2"], convs["v2"], "t_sec_ev", "w2", "v2", "Security audit", false)

	// Reject explicit @coordinator in SubcommitteeMembers and reject allow_veto + VetoRequireEvidence=true without evidence_tasks!
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "bad_coord_sub",
		Purpose: "Invalid coord", SubcommitteeMembers: []string{"coordinator", "v1"},
		Options: []AccordOptionSpec{{ID: "a", Title: "A"}},
	}); err == nil {
		t.Fatalf("expected coordinator in SubcommitteeMembers rejected")
	}
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "bad_veto_no_ev",
		Purpose: "Missing veto evidence", Voters: []string{"v1", "v2"},
		AllowVeto: true, VetoRequireEvidence: boolPtr(true),
		Options: []AccordOptionSpec{{ID: "a", Title: "A"}},
	}); err == nil || !strings.Contains(err.Error(), "evidence_tasks") {
		t.Fatalf("expected allow_veto with veto_require_evidence=true and zero evidence_tasks rejected, got: %v", err)
	}

	// Stage 1: Open public brainstorm Accord with Domain, DeriveFromTasks, EvidenceTasks, OptionGuards, ExtraMandatoryRoles, and AllowProposals!
	stage1, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_stage1_brainstorm",
		Purpose:              "Brainstorm storage engine candidates",
		Domain:               "storage",
		Privacy:              nex.BallotPrivacyPublic,
		BallotMode:           nex.BallotApproval,
		AllowProposals:       true,
		RequireProposalClose: true,
		DeriveFromTasks:      []string{"t_arch_ev", "t_sec_ev"}, // derives w1, v1, w2, v2 (4 active non-coordinator voters)
		VoterRoles: map[string][]string{
			"w1": {"engineer"},
			"w2": {"engineer"},
			"v1": {"reviewer"},
			"v2": {"security"},
		},
		MandatoryRoles: []nex.RoleRequirement{{Role: "security", MinApprovals: 1}},
		EvidenceTasks:  []string{"t_arch_ev"},
		MinApprovalW:   2,
		Options: []AccordOptionSpec{
			{ID: "sqlite_wal", Title: "SQLite WAL", RequireEvidenceTasks: []string{"t_arch_ev"}, RequireAccepted: true, ExtraMandatoryRoles: []string{"security"}},
			{ID: "boltdb", Title: "BoltDB"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(stage1): %v", err)
	}
	if stage1.Domain != "storage" || len(stage1.Voters) != 4 || slices.Contains(stage1.Voters, RoleCoordinator) {
		t.Fatalf("expected DeriveFromTasks to derive 4 non-coordinator voters on domain=storage, got domain=%q voters=%v", stage1.Domain, stage1.Voters)
	}

	// Dynamically propose 2 more options during Stage 1!
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["w1"], GateID: "g_stage1_brainstorm",
		Option: AccordOptionSpec{ID: "duckdb", Title: "DuckDB"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption(duckdb): %v", err)
	}
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID: sid, CallerConvID: convs["w2"], GateID: "g_stage1_brainstorm",
		Option: AccordOptionSpec{ID: "flatfile", Title: "Flat File JSONL"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption(flatfile): %v", err)
	}
	if _, err := mgr.CloseAccordProposals(CloseProposalsRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_stage1_brainstorm", Reason: "4 candidates ready",
	}); err != nil {
		t.Fatalf("CloseAccordProposals: %v", err)
	}

	// Promoting an OPEN (non-terminal) Accord MUST fail!
	if _, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_stage1_brainstorm", TargetGateID: "g_stage2_premature",
	}); err == nil {
		t.Fatalf("expected PromoteAccord to reject open non-decided source Accord")
	}

	// Cast Stage-1 approval votes:
	//   sqlite_wal: 4 approvals (w1, w2, v1, v2) -> winner #1
	//   duckdb:     3 approvals (w1, w2, v2)     -> #2
	//   boltdb:     1 approval  (w1)             -> #3
	//   flatfile:   0 approvals                  -> #4
	for voter, choices := range map[string]map[string]nex.BallotPosition{
		"w1": {"sqlite_wal": nex.BallotApprove, "duckdb": nex.BallotApprove, "boltdb": nex.BallotApprove},
		"w2": {"sqlite_wal": nex.BallotApprove, "duckdb": nex.BallotApprove},
		"v1": {"sqlite_wal": nex.BallotApprove},
		"v2": {"sqlite_wal": nex.BallotApprove, "duckdb": nex.BallotApprove},
	} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[voter], GateID: "g_stage1_brainstorm",
			Choices: choices, Rationale: "Stage 1 shortlist vote by " + voter,
		}); err != nil {
			t.Fatalf("Stage 1 CastAccordBallot(%s): %v", voter, err)
		}
	}
	s1Final := mgr.GetSwarmOrNil(sid).Accords["g_stage1_brainstorm"]
	if s1Final == nil || s1Final.Phase != nex.AccordPhaseDecided || s1Final.Outcome.WinningOptionID != "sqlite_wal" {
		t.Fatalf("expected Stage 1 decided winner=sqlite_wal, got %+v", s1Final)
	}

	// Non-coordinator MUST be rejected from PromoteAccord!
	if _, err := mgr.PromoteAccord(ctx, sid, convs["w1"], PromoteAccordRequest{
		SourceGateID: "g_stage1_brainstorm", TargetGateID: "g_stage2_unauth",
	}); err == nil {
		t.Fatalf("expected non-coordinator PromoteAccord rejected")
	}
	// AllowVeto + VetoRequireEvidence=true without evidence_tasks when CarryGuards=false MUST be rejected!
	if _, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_stage1_brainstorm", TargetGateID: "g_stage2_bad_veto",
		CarryGuards: false, AllowVeto: true, VetoRequireEvidence: boolPtr(true),
	}); err == nil || !strings.Contains(err.Error(), "evidence_tasks") {
		t.Fatalf("expected PromoteAccord allow_veto with veto_require_evidence=true and zero evidence_tasks rejected, got: %v", err)
	}

	// Stage 2A: Promote top_k=2 with CarryGuards=false (atomically clears guards/extra roles -> zero ErrAccordSpec)!
	stage2Clean, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_stage1_brainstorm",
		TargetGateID: "g_stage2_clean",
		TopK:         2,
		CarryGuards:  false,
	})
	if err != nil {
		t.Fatalf("PromoteAccord(CarryGuards=false): %v", err)
	}
	if stage2Clean.Privacy != nex.BallotPrivacySealedPaillier || stage2Clean.AllowProposals {
		t.Fatalf("expected Stage-2 default privacy=sealed_paillier & allow_proposals=false, got privacy=%s allow_proposals=%v",
			stage2Clean.Privacy, stage2Clean.AllowProposals)
	}
	if len(stage2Clean.Options) != 2 || stage2Clean.Options[0].ID != "sqlite_wal" || stage2Clean.Options[1].ID != "duckdb" {
		t.Fatalf("expected deterministic top_k=2 [sqlite_wal, duckdb], got %+v", stage2Clean.Options)
	}
	wantPolicyHash := ComputeAccordPromotionPolicyHash(
		s1Final.AccordID, s1Final.Head, nex.Hash(*s1Final.Outcome), []string{"sqlite_wal", "duckdb"},
	)
	if stage2Clean.PolicyHash != wantPolicyHash || stage2Clean.PromotedFromGateID != "g_stage1_brainstorm" {
		t.Fatalf("expected PolicyHash=%s lineage=%s, got PolicyHash=%s from=%s",
			wantPolicyHash, "g_stage1_brainstorm", stage2Clean.PolicyHash, stage2Clean.PromotedFromGateID)
	}

	// Export Stage-2A bundle and verify offline: PolicyHash committed in AccordSpec, guards/extra roles cleared!
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	s2Bundle, err := stores.Accords.Export(stage2Clean.AccordID)
	releaseStores()
	if err != nil {
		t.Fatalf("Export(stage2Clean): %v", err)
	}
	if s2Bundle.Spec.PolicyHash != wantPolicyHash {
		t.Fatalf("Stage-2 AccordSpec.PolicyHash mismatch: got %s want %s", s2Bundle.Spec.PolicyHash, wantPolicyHash)
	}
	if len(s2Bundle.Spec.Evidence) != 0 || len(s2Bundle.Spec.Rules.MandatoryRoles) != 0 {
		t.Fatalf("expected CarryGuards=false to clear Evidence and MandatoryRoles, got ev=%d roles=%d",
			len(s2Bundle.Spec.Evidence), len(s2Bundle.Spec.Rules.MandatoryRoles))
	}
	for _, opt := range s2Bundle.Spec.Options {
		if len(opt.Guard.AllOf) != 0 || len(opt.ExtraMandatoryRoles) != 0 || !isHex64(opt.Binding.ParametersHash) {
			t.Fatalf("expected cleared guard/extra roles and valid Stage-1 metadata digest ParametersHash on option %s, got %+v", opt.ID, opt)
		}
	}

	// Stage 2B: Promote top_k=2 with CarryGuards=true (atomically carries EvidenceTasks, OptionGuards, ExtraMandatoryRoles, VoterRoles)!
	stage2Guarded, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_stage1_brainstorm",
		TargetGateID: "g_stage2_guarded",
		TopK:         2,
		CarryGuards:  true,
	})
	if err != nil {
		t.Fatalf("PromoteAccord(CarryGuards=true): %v", err)
	}
	if !slices.Contains(stage2Guarded.EvidenceTasks, "t_arch_ev") || len(stage2Guarded.MandatoryRoles) != 1 {
		t.Fatalf("expected CarryGuards=true to carry EvidenceTasks & MandatoryRoles, got ev=%v roles=%+v",
			stage2Guarded.EvidenceTasks, stage2Guarded.MandatoryRoles)
	}

	if testing.Short() {
		t.Log("Live crypto suite covers sealed tally after public promotion")
		return
	}

	// Vote sealed on Stage 2B -> auto-resolves homomorphically, releases anonymized rationales, AND rejects promoting sealed Stage 2B!
	for _, voter := range stage2Guarded.Voters {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[voter], GateID: "g_stage2_guarded",
			OptionID: "sqlite_wal", Rationale: "Final sealed vote by " + voter,
		}); err != nil {
			t.Fatalf("Stage 2B sealed vote(%s): %v", voter, err)
		}
	}
	s2Final := mgr.GetSwarmOrNil(sid).Accords["g_stage2_guarded"]
	if s2Final == nil || s2Final.Phase != nex.AccordPhaseDecided || s2Final.Outcome.WinningOptionID != "sqlite_wal" || !s2Final.SealedProofOK {
		t.Fatalf("expected Stage-2B sealed decided winner=sqlite_wal, got %+v", s2Final)
	}
	if len(s2Final.ReleasedRationales) != 4 {
		t.Fatalf("expected 4 anonymized released rationales on Stage-2B, got %+v", s2Final.ReleasedRationales)
	}
	// Promoting a sealed_paillier source Accord MUST be rejected!
	if _, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
		SourceGateID: "g_stage2_guarded", TargetGateID: "g_stage3_fail",
	}); err == nil {
		t.Fatalf("expected PromoteAccord to reject sealed_paillier source Accord")
	}

	// Full offline VerifySwarmProofs across Stage 1 + Stage 2B + GoalPlan + Evidence Tasks MUST pass 100%!
	proofRep, err := mgr.VerifySwarmProofs(sid, false)
	if err != nil || !proofRep.AllVerified {
		t.Fatalf("expected VerifySwarmProofs AllVerified=true after public->sealed promotion, got err=%v rep=%+v", err, proofRep)
	}
}

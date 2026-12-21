package swarm

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/custody"
	v3 "github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func v3TestIdentity(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return id, pub
}

func v3TestSubsets(n, k int) [][]int {
	var out [][]int
	cur := make([]int, 0, k)
	var rec func(start int)
	rec = func(start int) {
		if len(cur) == k {
			cp := make([]int, k)
			copy(cp, cur)
			out = append(out, cp)
			return
		}
		for i := start; i <= n-(k-len(cur))+1; i++ {
			cur = append(cur, i)
			rec(i + 1)
			cur = cur[:len(cur)-1]
		}
	}
	rec(1)
	return out
}

func TestV3Accord_TwoPhaseSealedLifecycleAndGuards(t *testing.T) {
	t.Parallel()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2", "v3", "w1")
	completeTestTask(t, mgr, sid, coordConv, convs["w1"], convs["v1"], "t_ev_v3", "w1", "v1", "Verified benchmark report", false)

	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		t.Fatalf("coordinator identity missing: %v", err)
	}
	v1ID, v1Pub, ok, _ := ls.vault.Identity("v1")
	if !ok {
		t.Fatal("v1 identity missing")
	}
	v2ID, v2Pub, ok, _ := ls.vault.Identity("v2")
	if !ok {
		t.Fatal("v2 identity missing")
	}
	v3ID, v3Pub, ok, _ := ls.vault.Identity("v3")
	if !ok {
		t.Fatal("v3 identity missing")
	}
	ls.mu.RLock()
	tRec := ls.aggregate.Task("t_ev_v3")
	claimV3, hasClaim := ls.vault.ClaimV3(tRec.ProtocolID)
	goalID := ls.aggregate.NexumGoalID()
	taskID := tRec.TaskID
	var taskHead string
	if tRec.Result != nil {
		taskHead = tRec.Result.Head
	}
	ls.mu.RUnlock()
	if !hasClaim {
		t.Fatal("missing V3 claim for t_ev_v3")
	}
	stores, _, releaseStores, err := ls.residency.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	defer releaseStores()
	ho, err := stores.Coordination.ExportHandoffV3(claimV3, taskHead, nex.TrustedSoDContextV3{RequireCausalSoD: claimV3.RequireCausalSoD})
	if err != nil {
		t.Fatalf("ExportHandoffV3: %v", err)
	}

	v3Mgr := NewV3AccordManager()
	gateID := "g_v3_twophase_direct"
	rec, err := v3Mgr.OpenAccord(V3AccordOpenRequest{
		SwarmID:             sid,
		GateID:              gateID,
		Purpose:             "Decide rollout with Phase-1 dynamic proposals and Phase-2 NXOR01 voting",
		Privacy:             BallotPrivacyTwoPhaseSealed,
		PaillierBits:        3072,
		Participants:        []nex.Public{coordPub, v1Pub, v2Pub, v3Pub},
		AuthorizedProposers: []string{v1Pub.ID(), v2Pub.ID()},
		AuthorizedAttesters: []string{coordPub.ID()},
		FreezeAuthority:     coordPub.ID(),
		TallyAuthority:      coordPub.ID(),
		Voters: []nex.TwoPhaseVoter{
			{Actor: v1Pub.ID(), Weight: 2, DomainRoles: []string{"architect"}},
			{Actor: v2Pub.ID(), Weight: 1, DomainRoles: []string{"reviewer"}},
			{Actor: v3Pub.ID(), Weight: 2, DomainRoles: []string{"reviewer"}},
		},
		Evidence: []nex.EvidenceSlot{
			{
				ID:                "t_ev_v3",
				Kind:              nex.EvidenceTaskHandoffV3,
				GoalID:            goalID,
				TaskID:            taskID,
				ExpectedAuthority: coordPub.ID(),
				MinGeneration:     1,
				RequiredAttester:  coordPub.ID(),
			},
		},
		MinProposals:      1,
		MaxOptions:        8,
		BallotMode:        nex.BallotSingleChoice,
		TieBreak:          nex.TieBreakLexicographicID,
		MinApprovalCount:  2,
		MinApprovalWeight: 3,
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	if rec.Phase != nex.TwoPhaseOpenProposals || rec.ThresholdEnabled || !rec.HasSingleHostTallyKey {
		t.Fatalf("unexpected initial v3 record: %+v", rec)
	}

	// Pre-freeze ballot MUST be rejected (Phase-1 still open).
	if _, err := v3Mgr.CastSealedBallot(sid, gateID, v1ID, map[string]nex.BallotPosition{"opt_ship": nex.BallotApprove}, nex.Hash("premature"), 100); !errors.Is(err, nex.ErrTwoPhasePhase) {
		t.Fatalf("expected ErrTwoPhasePhase for pre-freeze ballot, got %v", err)
	}

	// Phase-1 dynamic ProposeOption + AttestEvidence.
	if _, _, err := v3Mgr.ProposeOption(sid, gateID, v1ID, nex.AccordOption{
		ID:       "opt_ship",
		Title:    "Ship guarded by t_ev_v3 accepted",
		Priority: 1,
		Guard: nex.OptionGuard{
			AllOf: []nex.EvidencePredicate{
				{EvidenceID: "t_ev_v3", Op: nex.GuardOutcomeIn, Outcomes: []nex.TaskOutcome{nex.TaskAccepted}},
			},
		},
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash("act:ship")},
	}, 110); err != nil {
		t.Fatalf("ProposeOption(opt_ship): %v", err)
	}
	if _, _, err := v3Mgr.ProposeOption(sid, gateID, v2ID, nex.AccordOption{
		ID:       "opt_hold",
		Title:    "Hold release",
		Priority: 2,
		Binding:  nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("act:hold")},
	}, 120); err != nil {
		t.Fatalf("ProposeOption(opt_hold): %v", err)
	}
	// Unauthorized proposer (v3) MUST be rejected.
	if _, _, err := v3Mgr.ProposeOption(sid, gateID, v3ID, nex.AccordOption{
		ID: "opt_rogue", Title: "Rogue", Priority: 3,
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("act:rogue")},
	}, 125); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority for unauthorized proposer, got %v", err)
	}
	if _, _, err := v3Mgr.AttestEvidence(sid, gateID, coordID, nex.AttestPayload{EvidenceID: "t_ev_v3", HandoffV3: &ho}, 1); err != nil {
		t.Fatalf("AttestEvidence: %v", err)
	}

	// FreezeProposals transitions atomically to TwoPhaseSealedVoting.
	recAfterFreeze, freeze, err := v3Mgr.FreezeProposals(sid, gateID, coordID, 130)
	if err != nil {
		t.Fatalf("FreezeProposals: %v", err)
	}
	if recAfterFreeze.Phase != nex.TwoPhaseSealedVoting || len(freeze.Options) != 2 || freeze.Options[0].ID != "opt_hold" || freeze.Options[1].ID != "opt_ship" {
		t.Fatalf("unexpected freeze state: phase=%s opts=%+v", recAfterFreeze.Phase, freeze.Options)
	}

	// Post-freeze ProposeOption MUST be rejected.
	if _, _, err := v3Mgr.ProposeOption(sid, gateID, v1ID, nex.AccordOption{
		ID: "opt_late", Title: "Late option", Priority: 4,
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "hold", ActionHash: nex.Hash("act:late")},
	}, 135); !errors.Is(err, nex.ErrTwoPhasePhase) {
		t.Fatalf("expected ErrTwoPhasePhase post-freeze, got %v", err)
	}

	if testing.Short() {
		t.Log("Live crypto suite covers concurrent encrypted voting and proof checks")
		return
	}

	// Phase-2 concurrent binary NXOR01 CDS94 sealed ballots under -race.
	votes := []struct {
		id      nex.Identity
		choices map[string]nex.BallotPosition
		castAt  int64
	}{
		{v1ID, map[string]nex.BallotPosition{"opt_ship": nex.BallotApprove, "opt_hold": nex.BallotDissent}, 140},
		{v2ID, map[string]nex.BallotPosition{"opt_hold": nex.BallotApprove, "opt_ship": nex.BallotAbstain}, 141},
		{v3ID, map[string]nex.BallotPosition{"opt_ship": nex.BallotApprove, "opt_hold": nex.BallotDissent}, 142},
	}
	var wg sync.WaitGroup
	errs := make(chan error, len(votes))
	for _, v := range votes {
		wg.Add(1)
		go func(id nex.Identity, choices map[string]nex.BallotPosition, castAt int64) {
			defer wg.Done()
			_, bErr := v3Mgr.CastSealedBallot(sid, gateID, id, choices, nex.Hash(fmt.Sprintf("rat-%d", castAt)), castAt)
			if bErr != nil {
				errs <- bErr
			}
		}(v.id, v.choices, v.castAt)
	}
	wg.Wait()
	close(errs)
	for bErr := range errs {
		t.Fatalf("concurrent CastSealedBallot error: %v", bErr)
	}

	// Duplicate voter MUST fail fail-closed with ErrTwoPhaseEquivocation.
	if _, err := v3Mgr.CastSealedBallot(sid, gateID, v1ID, map[string]nex.BallotPosition{"opt_hold": nex.BallotApprove}, nex.Hash("dup"), 145); !errors.Is(err, nex.ErrTwoPhaseEquivocation) {
		t.Fatalf("expected ErrTwoPhaseEquivocation on duplicate ballot, got %v", err)
	}

	// Single-authority Paillier homomorphic tally + GMR equality proof + pure offline verify.
	talliedRec, bundle, err := v3Mgr.TallySingleAuthority(sid, gateID, coordID, 150)
	if err != nil {
		t.Fatalf("TallySingleAuthority: %v", err)
	}
	if talliedRec.Phase != nex.TwoPhaseTallied || !talliedRec.OfflineVerified || talliedRec.WinningOptionID != "opt_ship" {
		t.Fatalf("unexpected tallied record: phase=%s verified=%v winner=%q deadlock=%q",
			talliedRec.Phase, talliedRec.OfflineVerified, talliedRec.WinningOptionID, talliedRec.DeadlockReason)
	}
	if err := v3Mgr.VerifyAccord(sid, gateID); err != nil {
		t.Fatalf("VerifyAccord: %v", err)
	}
	if err := nex.VerifyTwoPhaseSealedAccord(bundle); err != nil {
		t.Fatalf("nex.VerifyTwoPhaseSealedAccord: %v", err)
	}

	// Adversarial tamper: mutating Freeze commitment after tally MUST fail offline verification.
	tampered := bundle
	freezeCopy := *bundle.Freeze
	freezeCopy.Options = append([]nex.AccordOption(nil), bundle.Freeze.Options...)
	freezeCopy.Options[0].Title = "Mutated post-freeze"
	tampered.Freeze = &freezeCopy
	if err := nex.VerifyTwoPhaseSealedAccord(tampered); err == nil {
		t.Fatal("expected tampered freeze commitment to fail VerifyTwoPhaseSealedAccord")
	}
}

func TestV3ThresholdAccord_DKGZeroSingleHostCustodyAndSubsets(t *testing.T) {
	t.Parallel()
	coordID, coordPub := v3TestIdentity(t)
	a1ID, a1Pub := v3TestIdentity(t)
	a2ID, a2Pub := v3TestIdentity(t)
	a3ID, a3Pub := v3TestIdentity(t)
	v1ID, v1Pub := v3TestIdentity(t)
	v2ID, v2Pub := v3TestIdentity(t)
	v3ID, v3Pub := v3TestIdentity(t)

	authIDs := []nex.Identity{a1ID, a2ID, a3ID}
	authPubs := []nex.Public{a1Pub, a2Pub, a3Pub}

	// V3AccordManager MUST NOT generate or custody threshold private keys internally:
	// opening a threshold Accord without a pre-distributed pure-public ThresholdPublicBundle
	// must fail closed with ErrV3ThresholdBundleRequired.
	v3Mgr := NewV3AccordManager()
	sid := "swm-threshold-dkg-test"
	gateID := "g_thresh_2of3"
	if _, err := v3Mgr.OpenAccord(V3AccordOpenRequest{
		SwarmID:              sid,
		GateID:               gateID,
		Purpose:              "Reject missing ThresholdPublicBundle",
		Privacy:              BallotPrivacyThresholdPaillier,
		ThresholdEnabled:     true,
		Threshold:            2,
		Participants:         []nex.Public{coordPub, a1Pub, a2Pub, a3Pub, v1Pub, v2Pub, v3Pub},
		AuthorizedProposers:  []string{v1Pub.ID(), v2Pub.ID()},
		AuthorizedAttesters:  []string{coordPub.ID()},
		FreezeAuthority:      coordPub.ID(),
		TallyAuthority:       coordPub.ID(),
		ThresholdAuthorities: authPubs,
		Voters: []nex.TwoPhaseVoter{
			{Actor: v1Pub.ID(), Weight: 2, DomainRoles: []string{"architect"}},
		},
	}); !errors.Is(err, ErrV3ThresholdBundleRequired) {
		t.Fatalf("expected ErrV3ThresholdBundleRequired when ThresholdPublicBundle omitted, got %v", err)
	}

	// Reuse the shared sync.Once 3072-bit safe-prime (2,3) DKG fixture bound to fresh
	// authority identities; dedicated live NewThresholdDKGCustody(3072,2,3) keygen is
	// verified in TestV3ThresholdAccord_LiveDKG3072FloorAndCustody and g_mgr_threshold.
	dkg := newSharedThresholdCustody3072(t, authPubs)
	pubBundle, err := dkg.PublicBundle()
	if err != nil {
		t.Fatalf("dkg.PublicBundle: %v", err)
	}
	custodians := make([]*ThresholdAuthorityCustodian, len(authPubs))
	for i, ap := range authPubs {
		cust, ok := dkg.TakeCustodian(ap.ID())
		if !ok || cust == nil {
			t.Fatalf("TakeCustodian(%d) missing", i)
		}
		custodians[i] = cust
	}
	if rem := dkg.RemainingCount(); rem != 0 {
		t.Fatalf("expected 0 remaining custodians in DKG container after TakeCustodian, got %d", rem)
	}
	dkg.WipeUndetached()

	rec, err := v3Mgr.OpenAccord(V3AccordOpenRequest{
		SwarmID:               sid,
		GateID:                gateID,
		Purpose:               "(2,3)-Threshold Paillier DKG decision with zero single-host custody",
		Privacy:               BallotPrivacyThresholdPaillier,
		ThresholdEnabled:      true,
		Threshold:             2,
		ThresholdBits:         3072,
		ThresholdPublicBundle: pubBundle,
		Participants:          []nex.Public{coordPub, a1Pub, a2Pub, a3Pub, v1Pub, v2Pub, v3Pub},
		AuthorizedProposers:   []string{v1Pub.ID(), v2Pub.ID()},
		AuthorizedAttesters:   []string{coordPub.ID()},
		FreezeAuthority:       coordPub.ID(),
		TallyAuthority:        coordPub.ID(),
		ThresholdAuthorities:  authPubs,
		Voters: []nex.TwoPhaseVoter{
			{Actor: v1Pub.ID(), Weight: 2, DomainRoles: []string{"architect"}},
			{Actor: v2Pub.ID(), Weight: 1, DomainRoles: []string{"reviewer"}},
			{Actor: v3Pub.ID(), Weight: 2, DomainRoles: []string{"security"}},
		},
		MinProposals:      1,
		MaxOptions:        6,
		BallotMode:        nex.BallotApproval,
		TieBreak:          nex.TieBreakLexicographicID,
		MinApprovalCount:  2,
		MinApprovalWeight: 3,
	})
	if err != nil {
		t.Fatalf("OpenAccord(threshold): %v", err)
	}
	if !rec.ThresholdEnabled || rec.Threshold != 2 || rec.TotalAuthorities != 3 {
		t.Fatalf("expected (2,3) threshold config, got enabled=%v t=%d n=%d", rec.ThresholdEnabled, rec.Threshold, rec.TotalAuthorities)
	}
	if !rec.ZeroSingleHostCustody || rec.CustodyMode != "external_zero_single_host" {
		t.Fatalf("expected ZeroSingleHostCustody=true external_zero_single_host, got %v %q", rec.ZeroSingleHostCustody, rec.CustodyMode)
	}
	if rec.HasSingleHostTallyKey || v3Mgr.HasSingleHostTallyKey(sid, gateID) {
		t.Fatal("threshold Accord MUST NOT hold any single-host Paillier private key")
	}

	// Single-authority tally MUST fail closed on threshold Accords.
	if _, _, err := v3Mgr.TallySingleAuthority(sid, gateID, coordID, 150); !errors.Is(err, ErrV3ThresholdEnabled) {
		t.Fatalf("expected ErrV3ThresholdEnabled on single-authority tally, got %v", err)
	}

	// Phase-1 proposals + Freeze.
	if _, _, err := v3Mgr.ProposeOption(sid, gateID, v1ID, nex.AccordOption{
		ID: "opt_alpha", Title: "Alpha Plan", Priority: 1,
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash("alpha")},
	}, 100); err != nil {
		t.Fatalf("ProposeOption(opt_alpha): %v", err)
	}
	if _, _, err := v3Mgr.ProposeOption(sid, gateID, v2ID, nex.AccordOption{
		ID: "opt_beta", Title: "Beta Plan", Priority: 2,
		Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "continue", ActionHash: nex.Hash("beta")},
	}, 105); err != nil {
		t.Fatalf("ProposeOption(opt_beta): %v", err)
	}
	if _, _, err := v3Mgr.FreezeProposals(sid, gateID, coordID, 110); err != nil {
		t.Fatalf("FreezeProposals: %v", err)
	}

	if testing.Short() {
		t.Log("Live crypto suite covers partial decryption and quorum proofs")
		return
	}

	// Phase-2 Approval sealed ballots.
	for _, b := range []struct {
		id      nex.Identity
		choices map[string]nex.BallotPosition
		castAt  int64
	}{
		{v1ID, map[string]nex.BallotPosition{"opt_alpha": nex.BallotApprove, "opt_beta": nex.BallotApprove}, 120},
		{v2ID, map[string]nex.BallotPosition{"opt_alpha": nex.BallotDissent, "opt_beta": nex.BallotApprove}, 121},
		{v3ID, map[string]nex.BallotPosition{"opt_alpha": nex.BallotDissent, "opt_beta": nex.BallotApprove}, 122},
	} {
		if _, err := v3Mgr.CastSealedBallot(sid, gateID, b.id, b.choices, nex.Hash(fmt.Sprintf("th-rat-%d", b.castAt)), b.castAt); err != nil {
			t.Fatalf("CastSealedBallot: %v", err)
		}
	}

	snap, err := v3Mgr.PrepareThresholdSnapshot(sid, gateID)
	if err != nil {
		t.Fatalf("PrepareThresholdSnapshot: %v", err)
	}
	// Custodian isolation check: wrong authority Identity MUST fail against custodian for a1.
	cust1 := custodians[0]
	bundlePreFreeze, err := v3Mgr.ExportBundle(sid, gateID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cust1.ComputePartial(bundlePreFreeze.Spec.ThresholdAuthorities, snap, a2ID, 130); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority for mismatched custodian identity, got %v", err)
	}

	// Compute all 3 individual authority partials concurrently outside V3AccordManager,
	// using ONLY each authority's detached ThresholdAuthorityCustodian.
	partials := make([]nex.TwoPhaseThresholdPartialDecryption, 3)
	var wg sync.WaitGroup
	var pErrMu sync.Mutex
	var pErrs []error
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p, pErr := custodians[idx].ComputePartial(bundlePreFreeze.Spec.ThresholdAuthorities, snap, authIDs[idx], int64(130+idx))
			if pErr != nil {
				pErrMu.Lock()
				pErrs = append(pErrs, pErr)
				pErrMu.Unlock()
				return
			}
			partials[idx] = p
		}(i)
	}
	wg.Wait()
	if len(pErrs) > 0 {
		t.Fatalf("concurrent custodian ComputePartial errors: %v", pErrs)
	}

	// Adversarial check 1: forged signature on partial decryption MUST be rejected.
	badSigPartial := partials[0]
	badSigPartial.Signature = slices.Clone(partials[0].Signature)
	badSigPartial.Signature[0] ^= 0xff
	if _, err := v3Mgr.SubmitThresholdPartial(sid, gateID, badSigPartial); !errors.Is(err, nex.ErrTwoPhaseSignature) {
		t.Fatalf("expected ErrTwoPhaseSignature for forged partial sig, got %v", err)
	}

	// Adversarial check 2: corrupted Chaum-Pedersen proof -> rejected by VerifyTwoPhaseThresholdPartial.
	badZK := partials[0]
	badZK.Options = slices.Clone(partials[0].Options)
	badZK.Options[0].ApproveCountShare.Proof.Z = slices.Clone(partials[0].Options[0].ApproveCountShare.Proof.Z)
	badZK.Options[0].ApproveCountShare.Proof.Z[0] ^= 0x55
	if err := nex.VerifyTwoPhaseThresholdPartial(bundlePreFreeze.Spec.ThresholdPublicKey, bundlePreFreeze.Spec.ThresholdAuthorities, snap, badZK); err == nil {
		t.Fatal("expected VerifyTwoPhaseThresholdPartial to reject corrupted partial proof")
	}

	// Adversarial check 3: < t partials -> ErrThresholdQuorum!
	if _, err := v3Mgr.SubmitThresholdPartial(sid, gateID, partials[0]); err != nil {
		t.Fatalf("SubmitThresholdPartial(0): %v", err)
	}
	if _, _, err := v3Mgr.FinalizeThresholdTally(sid, gateID, 0); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum with 1/2 partials, got %v", err)
	}
	// Duplicate share index -> ErrThresholdDuplicateShare!
	if _, err := v3Mgr.SubmitThresholdPartial(sid, gateID, partials[0]); !errors.Is(err, nex.ErrThresholdDuplicateShare) {
		t.Fatalf("expected ErrThresholdDuplicateShare on duplicate authority, got %v", err)
	}

	// Test distinct 2-of-3 subsets independently offline via VerifyTwoPhaseThresholdAccord before committing final manager tally!
	// In -short mode verify subset {1,2} offline (plus {1,3} via V3AccordManager below, covering all 3 authorities);
	// full non-short runs exhaustively verify all C(3,2)=3 subsets.
	subsets := v3TestSubsets(3, 2)
	if testing.Short() {
		subsets = [][]int{{1, 2}}
	}
	for _, subset := range subsets {
		subAccord, cErr := nex.NewTwoPhaseSealedAccord(bundlePreFreeze.Spec)
		if cErr != nil {
			t.Fatalf("NewTwoPhaseSealedAccord(subset): %v", cErr)
		}
		for _, prop := range bundlePreFreeze.Proposals {
			if err := subAccord.RecordSignedProposal(prop); err != nil {
				t.Fatalf("RecordSignedProposal: %v", err)
			}
		}
		if _, err := subAccord.FreezeProposals(coordID, bundlePreFreeze.Freeze.FreezeTimestamp); err != nil {
			t.Fatalf("FreezeProposals(subset): %v", err)
		}
		for _, bal := range bundlePreFreeze.Ballots {
			if err := subAccord.CastSealedBallot(bal); err != nil {
				t.Fatalf("CastSealedBallot(subset): %v", err)
			}
		}
		subPartials := []nex.TwoPhaseThresholdPartialDecryption{
			partials[subset[0]-1],
			partials[subset[1]-1],
		}
		thB, err := nex.FinalizeTwoPhaseThresholdTally(subAccord, bundlePreFreeze.Spec.ThresholdPublicKey, bundlePreFreeze.Spec.ThresholdAuthorities, subPartials, 0)
		if err != nil {
			t.Fatalf("FinalizeTwoPhaseThresholdTally(subset %v): %v", subset, err)
		}
		if err := nex.VerifyTwoPhaseThresholdAccord(thB); err != nil {
			t.Fatalf("VerifyTwoPhaseThresholdAccord(subset %v): %v", subset, err)
		}
		if thB.ThresholdTally.WinningOptionID != "opt_beta" {
			t.Fatalf("subset %v winner = %q, want opt_beta", subset, thB.ThresholdTally.WinningOptionID)
		}
	}

	// Submit second partial (subset {1, 3}) to V3AccordManager and finalize!
	if _, err := v3Mgr.SubmitThresholdPartial(sid, gateID, partials[2]); err != nil {
		t.Fatalf("SubmitThresholdPartial(2): %v", err)
	}
	finalRec, thBundle, err := v3Mgr.FinalizeThresholdTally(sid, gateID, 0)
	if err != nil {
		t.Fatalf("FinalizeThresholdTally: %v", err)
	}
	if finalRec.Phase != nex.TwoPhaseTallied || !finalRec.OfflineVerified || finalRec.WinningOptionID != "opt_beta" {
		t.Fatalf("unexpected final threshold rec: %+v", finalRec)
	}
	if err := v3Mgr.VerifyAccord(sid, gateID); err != nil {
		t.Fatalf("VerifyAccord(threshold): %v", err)
	}
	if err := nex.VerifyTwoPhaseThresholdAccord(thBundle); err != nil {
		t.Fatalf("VerifyTwoPhaseThresholdAccord: %v", err)
	}

	// Custodian zeroization guarantees subsequent ComputePartial fails cleanly.
	cust1.Wipe()
	cust1.Wipe() // idempotent
	if _, err := cust1.ComputePartial(bundlePreFreeze.Spec.ThresholdAuthorities, snap, a1ID, 150); err == nil {
		t.Fatal("expected wiped custodian ComputePartial to fail")
	}
}

func TestV3Accord_ManagerSwarmIntegrationTwoPhaseAndThreshold(t *testing.T) {
	t.Parallel()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2", "v3", "w1")

	// Create an upfront evidence task t_deferred (incomplete initially) so we test
	// deferred evidence attestation triggering AutoResolve on a v3 TwoPhaseSealedAccord!
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		Name:          "t_deferred",
		Purpose:       "Produce test evidence report",
		Witnesses:     []string{"v1"},
		DissentPolicy: "record",
	}); err != nil {
		t.Fatalf("CreateTask(t_deferred): %v", err)
	}

	// Subcase A: v3 TwoPhaseSealedAccord with dynamic Phase-1 proposals + deferred evidence + AutoResolve.
	ac2p, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_mgr_twophase",
		Purpose:              "Swarm-integrated v3 TwoPhaseSealedAccord decision",
		Privacy:              BallotPrivacyTwoPhaseSealed,
		AllowProposals:       true,
		RequireProposalClose: true,
		MinProposals:         1,
		PaillierBits:         3072,
		Voters:               []string{"v1", "v2", "v3"},
		EvidenceTasks:        []string{"t_deferred"},
		Options: []AccordOptionSpec{
			{ID: "opt_keep", Title: "Keep existing architecture"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(two_phase_sealed): %v", err)
	}
	if ac2p.ProtocolVersion != nex.ProtocolVersionV3 || ac2p.FreezePhase != nex.TwoPhaseOpenProposals {
		t.Fatalf("expected v3 TwoPhaseOpenProposals, got pv=%d phase=%s", ac2p.ProtocolVersion, ac2p.FreezePhase)
	}
	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	if _, restErr := ls.vault.RestoreTallyKey(ac2p.AccordID); restErr == nil {
		t.Fatal("expected single-host v3 tally key NOT to be duplicated in legacy vault.TallyKeys")
	}

	// Voting BEFORE CloseAccordProposals MUST fail cleanly.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_mgr_twophase",
		OptionID: "opt_keep", Rationale: "too early",
	}); err == nil {
		t.Fatal("expected vote before CloseAccordProposals to fail")
	}

	// Dynamic proposal by v1.
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g_mgr_twophase",
		Option: AccordOptionSpec{
			ID:                      "opt_upgrade",
			Title:                   "Upgrade to v3 after t_deferred acceptance",
			RequireEvidenceTasks:    []string{"t_deferred"},
			RequireAccepted:         true,
			RequireNoWitnessDissent: true,
		},
	}); err != nil {
		t.Fatalf("ProposeAccordOption: %v", err)
	}
	closedRec, err := mgr.CloseAccordProposals(CloseProposalsRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_twophase", Reason: "Ready for Phase-2 voting",
	})
	if err != nil {
		t.Fatalf("CloseAccordProposals: %v", err)
	}
	if closedRec.FreezePhase != nex.TwoPhaseSealedVoting || closedRec.FreezeCommitmentDigest == "" {
		t.Fatalf("expected TwoPhaseSealedVoting + FreezeCommitmentDigest, got %+v", closedRec)
	}

	// Blocking veto MUST be rejected cleanly on v3 Accords.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_mgr_twophase",
		OptionID: "opt_keep", VetoOptionID: "opt_upgrade", Rationale: "veto unsupported",
	}); err == nil {
		t.Fatal("expected blocking veto to be rejected on v3 Accord")
	}

	if testing.Short() {
		t.Log("Live crypto suite covers encrypted deferred-evidence resolution")
		return
	}

	// All 3 voters cast binary NXOR01 CDS94 sealed ballots while t_deferred is still incomplete -> remains open!
	for _, vb := range []struct {
		voter string
		opt   string
		rat   string
	}{
		{"v1", "opt_upgrade", "v1 sealed rationale: t_deferred unblocked clean upgrade"},
		{"v2", "opt_upgrade", "v2 sealed rationale: strongly favors opt_upgrade"},
		{"v3", "opt_keep", "v3 sealed rationale: prefers opt_keep conservatively"},
	} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: convs[vb.voter],
			GateID:       "g_mgr_twophase",
			OptionID:     vb.opt,
			Rationale:    vb.rat,
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", vb.voter, err)
		}
	}
	midRec := mgr.GetSwarmOrNil(sid).Accords["g_mgr_twophase"]
	if midRec == nil {
		t.Fatal("missing g_mgr_twophase")
	}
	if midRec.Phase != nex.AccordPhaseOpen {
		t.Fatalf("expected accord to wait on deferred evidence before auto-resolving, got %s", midRec.Phase)
	}

	// Finalizing t_deferred automatically attests deferred evidence -> triggers AutoResolve!
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_deferred", Assignee: "w1", Witness: "v1",
	}); err != nil {
		t.Fatalf("ClaimTask(t_deferred): %v", err)
	}
	if _, err := mgr.ReportWork(ReportWorkRequest{
		SwarmID: sid, CallerConvID: convs["w1"], TaskName: "t_deferred",
		Content: "Deferred evidence passed all checks", Summary: "OK",
	}); err != nil {
		t.Fatalf("ReportWork(t_deferred): %v", err)
	}
	if _, err := mgr.WitnessReview(WitnessReviewRequest{
		SwarmID: sid, CallerConvID: convs["v1"], TaskName: "t_deferred",
		Dissent: false, Assessment: "Confirmed",
	}); err != nil {
		t.Fatalf("WitnessReview(t_deferred): %v", err)
	}
	if _, err := mgr.ResolveTask(ResolveTaskRequest{
		SwarmID: sid, CallerConvID: coordConv, TaskName: "t_deferred", Outcome: "accept", Reason: "Verified evidence",
	}); err != nil {
		t.Fatalf("ResolveTask(t_deferred): %v", err)
	}

	resolved2p := mgr.GetSwarmOrNil(sid).Accords["g_mgr_twophase"]
	if resolved2p == nil {
		t.Fatal("missing resolved g_mgr_twophase")
	}
	if resolved2p.Phase != nex.AccordPhaseDecided || resolved2p.Outcome == nil || resolved2p.Outcome.WinningOptionID != "opt_upgrade" {
		t.Fatalf("expected auto-resolved winner=opt_upgrade, got phase=%s outcome=%+v", resolved2p.Phase, resolved2p.Outcome)
	}
	if !resolved2p.SealedProofOK || len(resolved2p.ReleasedRationales) != 3 || resolved2p.TamperedRationales != 0 {
		t.Fatalf("unexpected sealed rationales/proofs: proofOK=%v released=%d tampered=%d",
			resolved2p.SealedProofOK, len(resolved2p.ReleasedRationales), resolved2p.TamperedRationales)
	}
	for _, rr := range resolved2p.ReleasedRationales {
		if rr.Author != "" || rr.Salt != "" || rr.RationaleHash != "" || !rr.Verified {
			t.Fatalf("expected anonymous verified released rationale, got %+v", rr)
		}
	}

	// Subcase B1: External off-host (2,3)-Threshold Paillier DKG (true zero single-host custody)
	// via ThresholdPublicBundle + SubmitAccordThresholdPartial!
	ext1ID, ext1Pub := v3TestIdentity(t)
	ext2ID, ext2Pub := v3TestIdentity(t)
	ext3ID, ext3Pub := v3TestIdentity(t)
	extDKG := newSharedThresholdCustody3072(t, []nex.Public{ext1Pub, ext2Pub, ext3Pub})
	extPubBundle, err := extDKG.PublicBundle()
	if err != nil {
		t.Fatal(err)
	}
	extCust1, _ := extDKG.TakeCustodian(ext1Pub.ID())
	extCust3, _ := extDKG.TakeCustodian(ext3Pub.ID())
	extDKG.WipeUndetached()

	autoResTrue := true
	acExt, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:               sid,
		CallerConvID:          coordConv,
		GateID:                "g_mgr_thresh_external",
		Purpose:               "External zero-single-host (2,3)-Threshold Paillier swarm decision",
		Privacy:               BallotPrivacyThresholdPaillier,
		Threshold:             2,
		ThresholdBits:         3072,
		ThresholdPublicBundle: extPubBundle,
		AutoResolve:           &autoResTrue,
		Voters:                []string{"v1", "v2", "v3"},
		BallotMode:            nex.BallotSingleChoice,
		MinApprovalW:          2,
		Options: []AccordOptionSpec{
			{ID: "opt_canary", Title: "Canary rollout"},
			{ID: "opt_rollback", Title: "Immediate rollback"},
		},
	})
	if err != nil {
		t.Fatalf("OpenAccord(external threshold): %v", err)
	}
	if acExt.ConsensusMode != "threshold_paillier" {
		t.Fatalf("expected ConsensusMode=threshold_paillier for external zero single-host custody, got %q", acExt.ConsensusMode)
	}
	extV3Rec, err := mgr.V3Accords().Record(sid, "g_mgr_thresh_external")
	if err != nil || !extV3Rec.ZeroSingleHostCustody || extV3Rec.CustodyMode != "external_zero_single_host" {
		t.Fatalf("expected ZeroSingleHostCustody=true external_zero_single_host, got %+v err=%v", extV3Rec, err)
	}
	for _, mn := range []string{"coordinator", "v1", "v2", "v3", "w1"} {
		if _, has := mgr.getLocalAuthorityCustodian(sid, "g_mgr_thresh_external", mn); has {
			t.Fatalf("external ThresholdPublicBundle MUST NOT create any local custodian for %q", mn)
		}
	}
	extEntries, _, err := mgr.ReadBoard(sid, coordConv, 0, "", "", "g_mgr_thresh_external", 50)
	if err != nil {
		t.Fatalf("ReadBoard(g_mgr_thresh_external): %v", err)
	}
	var extOpenBoardText string
	for _, be := range extEntries {
		if be.Action == "accord_opened" {
			extOpenBoardText = be.Text
		}
	}
	if !strings.Contains(extOpenBoardText, "zero single-host custody") {
		t.Fatalf("expected zero single-host custody banner for external bundle, got %q", extOpenBoardText)
	}

	// Cast all 3 ballots even though AutoResolve=true: MUST stay Open awaiting >= t partials!
	for _, vote := range []struct {
		voter string
		opt   string
		rat   string
	}{
		{"v1", "opt_canary", "ext rationale 1"},
		{"v2", "opt_canary", "ext rationale 2"},
		{"v3", "opt_rollback", "ext rationale 3"},
	} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vote.voter], GateID: "g_mgr_thresh_external",
			OptionID: vote.opt, Rationale: vote.rat,
		}); err != nil {
			t.Fatalf("CastAccordBallot(ext %s): %v", vote.voter, err)
		}
	}
	if cur := mgr.GetSwarmOrNil(sid).Accords["g_mgr_thresh_external"]; cur == nil || cur.Phase != nex.AccordPhaseOpen {
		t.Fatalf("expected external threshold Accord to stay Open awaiting partials despite AutoResolve=true, got %+v", cur)
	}
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_thresh_external", Reason: "Premature coordinator resolve",
	}); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum when @coordinator calls ResolveAccord before >= t partials, got %v", err)
	}
	if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_mgr_thresh_external",
	}); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority when local voter tries ContributeAccordThresholdPartial on external bundle, got %v", err)
	}

	extSnap, err := mgr.PrepareAccordThresholdSnapshot(PrepareThresholdSnapshotRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_thresh_external",
	})
	if err != nil {
		t.Fatalf("PrepareAccordThresholdSnapshot: %v", err)
	}
	extTS1, err := mgr.V3Accords().NextPartialTimestamp(sid, "g_mgr_thresh_external")
	if err != nil {
		t.Fatal(err)
	}
	extP1, err := extCust1.ComputePartial(extPubBundle.Authorities, extSnap, ext1ID, extTS1)
	if err != nil {
		t.Fatalf("extCust1.ComputePartial: %v", err)
	}
	afterExtP1, err := mgr.SubmitAccordThresholdPartial(SubmitThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["w1"], GateID: "g_mgr_thresh_external", Partial: extP1,
	})
	if err != nil {
		t.Fatalf("SubmitAccordThresholdPartial(ext1): %v", err)
	}
	if afterExtP1.Phase != nex.AccordPhaseOpen {
		t.Fatalf("expected Open after 1/2 partials, got %s", afterExtP1.Phase)
	}
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_thresh_external", Reason: "Still < t",
	}); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum after 1/2 partials, got %v", err)
	}

	extP3, err := extCust3.ComputePartial(extPubBundle.Authorities, extSnap, ext3ID, extTS1+1)
	if err != nil {
		t.Fatalf("extCust3.ComputePartial: %v", err)
	}
	resolvedExt, err := mgr.SubmitAccordThresholdPartial(SubmitThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["w1"], GateID: "g_mgr_thresh_external", Partial: extP3,
	})
	if err != nil {
		t.Fatalf("SubmitAccordThresholdPartial(ext3): %v", err)
	}
	if resolvedExt.Phase != nex.AccordPhaseDecided || resolvedExt.Outcome == nil || resolvedExt.Outcome.WinningOptionID != "opt_canary" || !resolvedExt.SealedProofOK {
		t.Fatalf("expected auto-resolved external threshold Accord winner=opt_canary, got %+v", resolvedExt)
	}
	_ = ext2ID

	// Subcase B2: Local swarm split (2,3)-Threshold Paillier via Manager.OpenAccord without
	// external ThresholdPublicBundle -> MUST mark ZeroSingleHostCustody=false, MUST reject
	// unilateral coordinator ResolveAccord, and MUST require >= t distinct authority contributions!
	// In -short mode, reuse the shared sync.Once 3072-bit safe-prime DKG fixture (installed via
	// local authority custodians) to avoid running a second multi-minute safe-prime search; full
	// non-short runs and TestV3ThresholdAccord_LiveDKG3072FloorAndCustody execute live DKG.
	autoResFalse := false
	localThreshReq := OpenAccordRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		GateID:        "g_mgr_threshold",
		Purpose:       "Distributed (2,3)-Threshold Paillier swarm decision",
		Privacy:       BallotPrivacyThresholdPaillier,
		Threshold:     2,
		ThresholdBits: 3072,
		AutoResolve:   &autoResFalse,
		Voters:        []string{"v1", "v2", "v3"},
		BallotMode:    nex.BallotSingleChoice,
		MinApprovalW:  2,
		Options: []AccordOptionSpec{
			{ID: "opt_canary", Title: "Canary rollout"},
			{ID: "opt_rollback", Title: "Immediate rollback"},
		},
	}
	var acThresh *AccordRecord
	if testing.Short() {
		acThresh = openTestThresholdAccordShared(t, mgr, localThreshReq, []string{"v1", "v2", "v3"})
	} else {
		acThresh, err = mgr.OpenAccord(localThreshReq)
		if err != nil {
			t.Fatalf("OpenAccord(threshold_paillier): %v", err)
		}
	}
	if acThresh.ThresholdT != 2 || acThresh.ThresholdN != 3 || acThresh.FreezePhase != nex.TwoPhaseSealedVoting {
		t.Fatalf("unexpected threshold Accord metadata: %+v", acThresh)
	}
	if !testing.Short() {
		if acThresh.ConsensusMode != "threshold_paillier_local_split" {
			t.Fatalf("expected ConsensusMode=threshold_paillier_local_split for local split DKG, got %q", acThresh.ConsensusMode)
		}
		localV3Rec, err := mgr.V3Accords().Record(sid, "g_mgr_threshold")
		if err != nil || localV3Rec.ZeroSingleHostCustody || localV3Rec.CustodyMode != "local_dkg_split_authorities" {
			t.Fatalf("expected ZeroSingleHostCustody=false local_dkg_split_authorities, got %+v err=%v", localV3Rec, err)
		}
		localEntries, _, err := mgr.ReadBoard(sid, coordConv, 0, "", "", "g_mgr_threshold", 50)
		if err != nil {
			t.Fatalf("ReadBoard(g_mgr_threshold): %v", err)
		}
		var localOpenBoardText string
		for _, be := range localEntries {
			if be.Action == "accord_opened" {
				localOpenBoardText = be.Text
			}
		}
		if strings.Contains(localOpenBoardText, "zero single-host custody") {
			t.Fatalf("local split DKG MUST NOT falsely claim zero single-host custody in board post: %q", localOpenBoardText)
		}
	}
	if mgr.V3Accords().HasSingleHostTallyKey(sid, "g_mgr_threshold") {
		t.Fatal("threshold Accord MUST NOT hold any single-host tally key")
	}
	if _, restErr := ls.vault.RestoreTallyKey(acThresh.AccordID); restErr == nil {
		t.Fatal("KeyVault MUST NOT store any single-host tally key for threshold_paillier Accord")
	}

	for _, vote := range []struct {
		voter string
		opt   string
		rat   string
	}{
		{"v1", "opt_canary", "threshold rationale 1"},
		{"v2", "opt_canary", "threshold rationale 2"},
		{"v3", "opt_rollback", "threshold rationale 3"},
	} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[vote.voter], GateID: "g_mgr_threshold",
			OptionID: vote.opt, Rationale: vote.rat,
		}); err != nil {
			t.Fatalf("CastAccordBallot(threshold %s): %v", vote.voter, err)
		}
	}

	// Coordinator MUST NOT be able to resolve unilaterally or claim another member's share!
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_threshold", Reason: "Premature unilateral settle",
	}); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum on unilateral coordinator ResolveAccord, got %v", err)
	}
	if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_threshold",
	}); !errors.Is(err, nex.ErrTwoPhaseAuthority) {
		t.Fatalf("expected ErrTwoPhaseAuthority when non-authority coordinator calls ContributeAccordThresholdPartial, got %v", err)
	}

	// Authority v1 contributes partial 1 -> still < t -> ResolveAccord still blocked!
	if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["v1"], GateID: "g_mgr_threshold",
	}); err != nil {
		t.Fatalf("ContributeAccordThresholdPartial(v1): %v", err)
	}
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_threshold", Reason: "Still only 1/2 partials",
	}); !errors.Is(err, nex.ErrThresholdQuorum) {
		t.Fatalf("expected ErrThresholdQuorum with 1/2 partials, got %v", err)
	}

	// Authority v3 contributes partial 2 -> threshold quorum 2/2 met -> coordinator ResolveAccord succeeds cleanly!
	if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["v3"], GateID: "g_mgr_threshold",
	}); err != nil {
		t.Fatalf("ContributeAccordThresholdPartial(v3): %v", err)
	}

	resolvedThresh, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_threshold", Reason: "Settle threshold quorum",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(threshold): %v", err)
	}
	if resolvedThresh.Phase != nex.AccordPhaseDecided || resolvedThresh.Outcome == nil || resolvedThresh.Outcome.WinningOptionID != "opt_canary" || !resolvedThresh.SealedProofOK {
		t.Fatalf("unexpected resolved threshold Accord: phase=%s winner=%v sealed=%v",
			resolvedThresh.Phase, resolvedThresh.Outcome, resolvedThresh.SealedProofOK)
	}
	if len(resolvedThresh.ReleasedRationales) != 3 {
		t.Fatalf("expected 3 released salted rationales on threshold accord, got %d", len(resolvedThresh.ReleasedRationales))
	}
	for _, mn := range []string{"v1", "v2", "v3"} {
		if _, rem := mgr.getLocalAuthorityCustodian(sid, "g_mgr_threshold", mn); rem {
			t.Fatalf("expected local share custodian for @%s to be wiped after resolution", mn)
		}
	}

	// Verify tamper detection on salted vaulted rationale on a threshold_paillier Accord!
	acTamper := openTestThresholdAccordShared(t, mgr, OpenAccordRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		GateID:        "g_mgr_thresh_tamper",
		Purpose:       "Threshold rationale tamper check",
		Privacy:       BallotPrivacyThresholdPaillier,
		Threshold:     2,
		ThresholdBits: 3072,
		AutoResolve:   &autoResFalse,
		Voters:        []string{"v1", "v2", "v3"},
		Options:       []AccordOptionSpec{{ID: "opt_a", Title: "A"}, {ID: "opt_b", Title: "B"}},
	}, []string{"v1", "v2", "v3"})
	for _, voter := range []string{"v1", "v2", "v3"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[voter], GateID: "g_mgr_thresh_tamper",
			OptionID: "opt_a", Rationale: "honest threshold rationale " + voter,
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", voter, err)
		}
	}
	v2Rat := ls.vault.SealedRationales(acTamper.AccordID)["v2"]
	if err := ls.vault.PutSealedRationale(acTamper.AccordID, "v2", v2Rat.Salt, v2Rat.RationaleHash, "TAMPERED-THRESHOLD-PLAINTEXT"); err != nil {
		t.Fatal(err)
	}
	for _, auth := range []string{"v1", "v2"} {
		if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
			SwarmID: sid, CallerConvID: convs[auth], GateID: "g_mgr_thresh_tamper",
		}); err != nil {
			t.Fatalf("ContributeAccordThresholdPartial(%s): %v", auth, err)
		}
	}
	resTamper, err := mgr.ResolveAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_thresh_tamper", Reason: "Check salted rationale tamper",
	})
	if err != nil {
		t.Fatalf("ResolveAccord(g_mgr_thresh_tamper): %v", err)
	}
	if resTamper.TamperedRationales != 1 || len(resTamper.ReleasedRationales) != 2 {
		t.Fatalf("expected 1 tampered and 2 valid rationales on threshold tamper test, got tampered=%d released=%d",
			resTamper.TamperedRationales, len(resTamper.ReleasedRationales))
	}

	expBundle, err := mgr.V3Accords().ExportThresholdBundle(sid, "g_mgr_threshold")
	if err != nil {
		t.Fatalf("ExportThresholdBundle: %v", err)
	}
	if err := nex.VerifyTwoPhaseThresholdAccord(expBundle); err != nil {
		t.Fatalf("offline VerifyTwoPhaseThresholdAccord: %v", err)
	}

	// Subcase C: ExpireAccord on an open v3 Accord suppresses rationales cleanly.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_expire_v3",
		Purpose: "Test expire on v3 Accord", Privacy: BallotPrivacyTwoPhaseSealed,
		PaillierBits: 3072, AutoResolve: &autoResFalse, Voters: []string{"v1", "v2"},
		Options: []AccordOptionSpec{{ID: "opt_x", Title: "Option X"}},
	}); err != nil {
		t.Fatalf("OpenAccord(expire): %v", err)
	}
	expRec, err := mgr.ExpireAccord(ResolveAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_mgr_expire_v3", Reason: "deadline exceeded",
	})
	if err != nil {
		t.Fatalf("ExpireAccord(v3): %v", err)
	}
	if expRec.Phase != nex.AccordPhaseExpired || expRec.RationaleReleaseSuppressedReason == "" {
		t.Fatalf("unexpected expired v3 accord: %+v", expRec)
	}

	// Full swarm VerifySwarmProofs (including raw JSON export of TwoPhaseThresholdAccordBundle).
	proofReport, err := mgr.VerifySwarmProofs(sid, true)
	if err != nil {
		t.Fatalf("VerifySwarmProofs: %v", err)
	}
	if !proofReport.AllVerified || !proofReport.GoalPlanVerified {
		t.Fatalf("expected full proof report verified, got %+v", proofReport)
	}
	var verifiedThresholdJSON bool
	for _, it := range proofReport.Items {
		if it.Kind == "accord_bundle" && it.Name == "g_mgr_threshold" {
			if !it.Verified || !it.Sealed || it.ExportJSON == "" {
				t.Fatalf("unexpected threshold proof item: %+v", it)
			}
			var decoded nex.V3AccordExportBundle
			if err := json.Unmarshal([]byte(it.ExportJSON), &decoded); err != nil {
				t.Fatalf("unmarshal exported threshold bundle: %v", err)
			}
			if _, err := nex.VerifyV3AccordBundle(decoded, acThresh.AccordID, resolvedThresh.Head, nex.TrustedSoDContextV3{}); err != nil {
				t.Fatalf("re-verify exported threshold bundle JSON: %v", err)
			}
			verifiedThresholdJSON = true
		}
	}
	if !verifiedThresholdJSON {
		t.Fatal("missing g_mgr_threshold proof item in VerifySwarmProofs")
	}

	// Sanity check ComputeSealedRationaleHash sensitivity against unsalted preimage.
	salt := fmt.Sprintf("%064x", sha256.Sum256([]byte("salt")))
	if ComputeSealedRationaleHash(salt, "text-a") == nex.Hash("text-a") {
		t.Fatal("expected salted rationale commitment to differ from raw unsalted SHA-256")
	}
}

// TestV3ThresholdAccord_LiveDKG3072FloorAndCustody retains dedicated live coverage of
// NewThresholdDKGCustody's 3072-bit fail-closed floor (always) and live safe-prime
// DKG ceremony (in non-short runs; live local-split DKG also executes in g_mgr_threshold).
func TestV3ThresholdAccord_LiveDKG3072FloorAndCustody(t *testing.T) {
	t.Parallel()
	_, a1Pub := v3TestIdentity(t)
	_, a2Pub := v3TestIdentity(t)
	_, a3Pub := v3TestIdentity(t)
	authPubs := []nex.Public{a1Pub, a2Pub, a3Pub}

	if _, err := NewThresholdDKGCustody(2048, 2, authPubs); err == nil {
		t.Fatal("expected NewThresholdDKGCustody(2048) to fail closed below 3072 bits")
	}
	if testing.Short() {
		return
	}
	dkg, err := NewThresholdDKGCustody(3072, 2, authPubs)
	if err != nil {
		t.Fatalf("live NewThresholdDKGCustody(3072,2,3): %v", err)
	}
	defer dkg.WipeUndetached()
	pb, err := dkg.PublicBundle()
	if err != nil || pb.Threshold != 2 || pb.Total != 3 || len(pb.PublicKey) == 0 {
		t.Fatalf("unexpected live PublicBundle: pb=%+v err=%v", pb, err)
	}
	for _, ap := range authPubs {
		c, ok := dkg.TakeCustodian(ap.ID())
		if !ok || c == nil {
			t.Fatalf("live TakeCustodian(%s) missing", ap.ID())
		}
		c.Wipe()
	}
	if rem := dkg.RemainingCount(); rem != 0 {
		t.Fatalf("expected 0 remaining custodians after TakeCustodian, got %d", rem)
	}
}

// TestV3Accord_SealedPaillierRestartRecoveryAndProofs verifies that an in-flight
// 3072-bit sealed Paillier Accord survives a full Manager restart (including cache
// eviction and vaulted tally-key restoration), settles cleanly, and verifies offline
// after a subsequent restart.
func TestV3Accord_SealedPaillierRestartRecoveryAndProofs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ls := newFakeSwarmLS()
	dir := t.TempDir()

	mgr, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(initial): %v", err)
	}
	mgr.SetTimingForTests(10*time.Millisecond, 5*time.Millisecond)

	coordConv := "conv-coord-" + sanitizeName(t.Name())
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Sealed Paillier Restart Recovery",
		GoalPurpose:       "Verify sealed Accord state, vaulted 3072-bit key, and offline proofs across restarts",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		mgr.Close()
		t.Fatalf("InitSwarm: %v", err)
	}
	sid := snap.SwarmID

	voters := []string{"v1", "v2", "v3"}
	convs := make(map[string]string, len(voters))
	for _, vn := range voters {
		mem, sErr := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			Name:         vn,
			Role:         RoleVerifier,
			Brief:        "Vote in sealed recovery test " + vn,
		})
		if sErr != nil {
			mgr.Close()
			t.Fatalf("SpawnMember(%s): %v", vn, sErr)
		}
		convs[vn] = mem.ConversationID
	}

	autoFalse := false
	acPub, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_public_restart",
		Purpose:      "Verify Public V3 Accord & GatePin recovery across Manager restarts",
		Privacy:      nex.BallotPrivacyPublic,
		AutoResolve:  &autoFalse,
		Voters:       voters,
		Options: []AccordOptionSpec{
			{ID: "opt_ship", Title: "Ship verified build"},
			{ID: "opt_hold", Title: "Hold release"},
		},
	})
	if err != nil {
		mgr.Close()
		t.Fatalf("OpenAccord(g_public_restart): %v", err)
	}

	if testing.Short() {
		v3.DefaultAccordSupport().ForgetSpec(accordCacheKey(sid, acPub.AccordID))
		mgr.Close()
		restored, err := NewManager(ls, dir, dir, nil)
		noErr(t, err, "reopen public gate")
		defer restored.Close()
		live, err := restored.getLive(sid)
		noErr(t, err, "load public gate")
		noErr(t, restored.RecoverSwarmCustodyAndAccords(live), "RecoverSwarmCustodyAndAccords")
		live.mu.Lock()
		_, err = restored.loadAccordSpecLocked(live, acPub.AccordID)
		live.mu.Unlock()
		noErr(t, err, "load cold public v3 spec")
		return
	}

	// Cast first public ballot before restart.
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g_public_restart",
		OptionID:     "opt_ship",
		Rationale:    "v1 public rationale before restart",
	}); err != nil {
		mgr.Close()
		t.Fatalf("CastAccordBallot(v1 public): %v", err)
	}

	v3.DefaultAccordSupport().ForgetSpec(accordCacheKey(sid, acPub.AccordID))
	mgr.Close()

	mgr2, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(restart 1): %v", err)
	}
	mgr2.SetTimingForTests(10*time.Millisecond, 5*time.Millisecond)
	live2, err := mgr2.getLive(sid)
	noErr(t, err, "getLive(restart 1)")
	noErr(t, mgr2.RecoverSwarmCustodyAndAccords(live2), "RecoverSwarmCustodyAndAccords")

	for _, vote := range []struct {
		voter string
		opt   string
		rat   string
	}{
		{"v2", "opt_ship", "v2 public rationale after restart"},
		{"v3", "opt_hold", "v3 public rationale after restart"},
	} {
		if _, err := mgr2.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: convs[vote.voter],
			GateID:       "g_public_restart",
			OptionID:     vote.opt,
			Rationale:    vote.rat,
		}); err != nil {
			mgr2.Close()
			t.Fatalf("CastAccordBallot(%s after restart): %v", vote.voter, err)
		}
	}
	resPub, err := mgr2.ResolveAccord(ResolveAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_public_restart",
		Reason:       "Settle public V3 Accord after restart",
	})
	if err != nil {
		mgr2.Close()
		t.Fatalf("ResolveAccord(g_public_restart): %v", err)
	}
	if resPub.Phase != nex.AccordPhaseDecided || resPub.Outcome == nil || resPub.Outcome.WinningOptionID != "opt_ship" {
		mgr2.Close()
		t.Fatalf("unexpected resolved public V3 Accord after restart: %+v", resPub)
	}

	// Open, vote, and resolve 3072-bit TwoPhaseSealed Accord, then persist terminal V3 bundle across second restart.
	acSealed, err := mgr2.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_sealed_restart",
		Purpose:      "Verify TwoPhaseSealed 3072-bit bundle persists across Manager restarts",
		Privacy:      BallotPrivacyTwoPhaseSealed,
		AutoResolve:  &autoFalse,
		Voters:       voters,
		Options: []AccordOptionSpec{
			{ID: "opt_ship", Title: "Ship verified build"},
			{ID: "opt_hold", Title: "Hold release"},
		},
	})
	if err != nil {
		mgr2.Close()
		t.Fatalf("OpenAccord(g_sealed_restart): %v", err)
	}
	for _, vote := range []struct {
		voter string
		opt   string
		rat   string
	}{
		{"v1", "opt_ship", "v1 sealed rationale"},
		{"v2", "opt_ship", "v2 sealed rationale"},
		{"v3", "opt_hold", "v3 sealed rationale"},
	} {
		if _, err := mgr2.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: convs[vote.voter],
			GateID:       "g_sealed_restart",
			OptionID:     vote.opt,
			Rationale:    vote.rat,
		}); err != nil {
			mgr2.Close()
			t.Fatalf("CastAccordBallot(sealed %s): %v", vote.voter, err)
		}
	}
	resolved, err := mgr2.ResolveAccord(ResolveAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_sealed_restart",
		Reason:       "Settle TwoPhaseSealed Accord before second restart",
	})
	if err != nil {
		mgr2.Close()
		t.Fatalf("ResolveAccord(g_sealed_restart): %v", err)
	}
	if resolved.Phase != nex.AccordPhaseDecided || resolved.Outcome == nil || resolved.Outcome.WinningOptionID != "opt_ship" || !resolved.SealedProofOK {
		mgr2.Close()
		t.Fatalf("unexpected resolved sealed Accord: phase=%s outcome=%+v proofOK=%v",
			resolved.Phase, resolved.Outcome, resolved.SealedProofOK)
	}
	if len(resolved.ReleasedRationales) != 3 || resolved.TamperedRationales != 0 {
		mgr2.Close()
		t.Fatalf("unexpected released rationales: released=%d tampered=%d",
			len(resolved.ReleasedRationales), resolved.TamperedRationales)
	}
	mgr2.Close()

	// Second restart: verify persisted swarm proofs and standalone offline V3AccordExportBundle.
	mgr3, err := NewManager(ls, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager(restart 2): %v", err)
	}
	defer mgr3.Close()

	rep, err := mgr3.VerifySwarmProofs(sid, true)
	if err != nil {
		t.Fatalf("VerifySwarmProofs after second restart: %v", err)
	}
	if !rep.AllVerified || !rep.GoalPlanVerified {
		t.Fatalf("expected AllVerified && GoalPlanVerified after restart, got %+v", rep)
	}
	var verifiedSealedJSON bool
	for _, it := range rep.Items {
		if it.Kind == "accord_bundle" && it.Name == "g_sealed_restart" {
			if !it.Verified || !it.Sealed || it.ExportJSON == "" {
				t.Fatalf("unexpected sealed Accord proof item after restart: %+v", it)
			}
			var decoded nex.V3AccordExportBundle
			if err := json.Unmarshal([]byte(it.ExportJSON), &decoded); err != nil {
				t.Fatalf("unmarshal exported sealed V3AccordExportBundle: %v", err)
			}
			if _, err := nex.VerifyV3AccordBundle(decoded, acSealed.AccordID, resolved.Head, nex.TrustedSoDContextV3{}); err != nil {
				t.Fatalf("offline nex.VerifyV3AccordBundle after restart: %v", err)
			}
			verifiedSealedJSON = true
		}
	}
	if !verifiedSealedJSON {
		t.Fatal("missing g_sealed_restart proof item in VerifySwarmProofs after restart")
	}
}

func TestV3Accord_FariCustodyModes_And_RetiredSealedPaillierRejected(t *testing.T) {
	t.Run("retired_sealed_paillier_fail_closed", func(t *testing.T) {
		mgr, _, sid, coordConv, _ := setupAccordTestSwarm(t, "v1", "v2")
		_, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			GateID:       "g_legacy_v2",
			Purpose:      "Must reject retired sealed_paillier",
			Privacy:      nex.BallotPrivacy("sealed_paillier"),
			Voters:       []string{"v1", "v2"},
			Options:      []AccordOptionSpec{{ID: "a", Title: "A"}},
		})
		if !errors.Is(err, custody.ErrUnsupportedPrivacyMode) {
			t.Fatalf("expected ErrUnsupportedPrivacyMode for sealed_paillier, got %v", err)
		}

		// Fixed-option PromoteAccord MUST default Stage-2 privacy to two_phase_sealed and reject sealed_paillier.
		pubRec, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:        sid,
			CallerConvID:   coordConv,
			GateID:         "g_pub_promo_src",
			Purpose:        "Brainstorm",
			AllowProposals: true,
			Voters:         []string{"v1", "v2"},
			Options:        []AccordOptionSpec{{ID: "opt_a", Title: "A"}, {ID: "opt_b", Title: "B"}},
		})
		noErr(t, err, "OpenAccord public")
		_, err = mgr.CloseAccordProposals(CloseProposalsRequest{SwarmID: sid, CallerConvID: coordConv, GateID: pubRec.GateID})
		noErr(t, err, "CloseAccordProposals")
		_, convsErr := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: coordConv, GateID: pubRec.GateID, OptionID: "opt_a", Rationale: "non-voter check"})
		if convsErr == nil {
			t.Fatal("expected non-voter to fail")
		}
		// Resolve pubRec cleanly, then verify PromoteAccord rejects Privacy=sealed_paillier.
		live, lErr := mgr.getLive(sid)
		noErr(t, lErr, "getLive")
		live.mu.RLock()
		_, v1Conv := live.aggregate.Member("v1").Name, live.aggregate.Member("v1").ConversationID
		_, v2Conv := live.aggregate.Member("v2").Name, live.aggregate.Member("v2").ConversationID
		live.mu.RUnlock()
		_, err = mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v1Conv, GateID: pubRec.GateID, OptionID: "opt_a", Rationale: "v1"})
		noErr(t, err, "vote v1")
		_, err = mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v2Conv, GateID: pubRec.GateID, OptionID: "opt_a", Rationale: "v2"})
		noErr(t, err, "vote v2")
		_, err = mgr.PromoteAccord(context.Background(), sid, coordConv, PromoteAccordRequest{
			SourceGateID: pubRec.GateID,
			TargetGateID: "g_promo_legacy_v2",
			Privacy:      nex.BallotPrivacy("sealed_paillier"),
		})
		if !errors.Is(err, custody.ErrUnsupportedPrivacyMode) {
			t.Fatalf("expected ErrUnsupportedPrivacyMode on PromoteAccord(sealed_paillier), got %v", err)
		}
	})

	t.Run("enforce_rejects_unreviewed_mathbig_and_admits_reviewed_gate", func(t *testing.T) {
		ctx := context.Background()
		mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2", "v3")

		// Enforce mode with default ReferenceProviderGate MUST fail closed on unreviewed math/big provider!
		if _, err := mgr.ConfigureCustodyHost(custody.HostConfig{RuntimeMode: custody.ModeEnforce}); err != nil {
			t.Fatalf("ConfigureCustodyHost(enforce): %v", err)
		}
		_, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			GateID:       "g_enforce_ref_blocked",
			Purpose:      "Must reject unreviewed mathbig-ref under enforce",
			Privacy:      BallotPrivacyTwoPhaseSealed,
			Voters:       []string{"v1", "v2"},
			Options:      []AccordOptionSpec{{ID: "ship", Title: "Ship"}},
		})
		if !errors.Is(err, custody.ErrProviderNotReviewed) {
			t.Fatalf("expected ErrProviderNotReviewed in enforce mode, got %v", err)
		}

		// Plug in CT-reviewed provider gate -> enforce admits and runs full threshold + single lifecycle!
		reviewedGate := custody.ProviderGateFunc(func(providerID string, req custody.ProviderRequirement) (custody.ProviderReadiness, error) {
			return custody.ProviderReadiness{
				Identity: custody.ProviderIdentity{
					ID:       nonEmpty(providerID, custody.ProviderIDReferenceMathBig),
					Revision: "v4-ct-reviewed",
					Profile:  custody.ProviderProfileHardenedCTReviewed,
				},
				EnforceEligible:     true,
				MinModulusBits:      3072,
				MaxModulusBits:      8192,
				MaxThresholdParties: 16,
				Platform:            runtime.GOOS + "/" + runtime.GOARCH,
			}, nil
		})
		host, err := mgr.ConfigureCustodyHost(custody.HostConfig{
			RuntimeMode:  custody.ModeEnforce,
			ProviderGate: reviewedGate,
		})
		noErr(t, err, "ConfigureCustodyHost(enforce + reviewedGate)")

		// Fixed-option Stage-1 -> PromoteAccord -> defaults Stage-2 to two_phase_sealed with GatePin!
		if _, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:      sid,
			CallerConvID: coordConv,
			GateID:       "g_stage1_enforce",
			Purpose:      "Enforced Stage-1 Public",
			Voters:       []string{"v1", "v2"},
			Options:      []AccordOptionSpec{{ID: "ship", Title: "Ship"}, {ID: "hold", Title: "Hold"}},
		}); err != nil {
			t.Fatalf("OpenAccord stage1 enforce: %v", err)
		}
		for _, vn := range []string{"v1", "v2"} {
			if _, err := mgr.CastAccordBallot(CastBallotRequest{
				SwarmID: sid, CallerConvID: convs[vn], GateID: "g_stage1_enforce", OptionID: "ship", Rationale: "ok",
			}); err != nil {
				t.Fatalf("cast stage1 (%s): %v", vn, err)
			}
		}
		promoted, err := mgr.PromoteAccord(ctx, sid, coordConv, PromoteAccordRequest{
			SourceGateID: "g_stage1_enforce",
			TargetGateID: "g_stage2_enforce",
			TopK:         1,
		})
		noErr(t, err, "PromoteAccord under enforce")
		if promoted.Privacy != BallotPrivacyTwoPhaseSealed || promoted.AllowProposals {
			t.Fatalf("expected promoted privacy=two_phase_sealed & AllowProposals=false, got privacy=%s allow=%v", promoted.Privacy, promoted.AllowProposals)
		}
		if promoted.GatePin == nil || promoted.GatePin.RuntimeMode != string(custody.ModeEnforce) || promoted.GatePin.Provider.Profile != string(custody.ProviderProfileHardenedCTReviewed) {
			t.Fatalf("expected Enforce GatePin persisted on promoted Accord, got %+v", promoted.GatePin)
		}

		// Open & settle a (2,3)-threshold_paillier Accord under enforce mode and verify GatePin + scope cleanup.
		autoFalse := false
		thAc, err := mgr.OpenAccord(OpenAccordRequest{
			SwarmID:              sid,
			CallerConvID:         coordConv,
			GateID:               "g_thresh_enforce",
			Purpose:              "Threshold custody test under enforce",
			Privacy:              BallotPrivacyThresholdPaillier,
			ThresholdEnabled:     true,
			Threshold:            2,
			ThresholdAuthorities: []string{"v1", "v2", "v3"},
			AutoResolve:          &autoFalse,
			Voters:               []string{"v1", "v2", "v3"},
			Options:              []AccordOptionSpec{{ID: "go", Title: "Go"}, {ID: "stop", Title: "Stop"}},
		})
		noErr(t, err, "OpenAccord(threshold enforce)")
		if thAc.GatePin == nil || !thAc.GatePin.LocalCustody || thAc.GatePin.Provider.Profile != string(custody.ProviderProfileHardenedCTReviewed) {
			t.Fatalf("unexpected threshold GatePin: %+v", thAc.GatePin)
		}
		if _, _, lErr := host.LookupGate(sid, "g_thresh_enforce"); lErr != nil {
			t.Fatalf("expected live custody scope while Accord open: %v", lErr)
		}
		if !testing.Short() {
			for _, vn := range []string{"v1", "v2", "v3"} {
				_, bErr := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs[vn], GateID: "g_thresh_enforce", OptionID: "go", Rationale: "thresh"})
				noErr(t, bErr, "threshold ballot "+vn)
			}
			for _, auth := range []string{"v1", "v2"} {
				_, _, pErr := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
					SwarmID: sid, CallerConvID: convs[auth], GateID: "g_thresh_enforce",
				})
				noErr(t, pErr, "ContributeAccordThresholdPartial "+auth)
			}
			res, rErr := mgr.ResolveAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_thresh_enforce", Reason: "settle"})
			noErr(t, rErr, "ResolveAccord(threshold enforce)")
			if res.Phase != nex.AccordPhaseDecided || res.Outcome.WinningOptionID != "go" {
				t.Fatalf("unexpected threshold resolution: %+v", res)
			}
			if _, _, lErr := host.LookupGate(sid, "g_thresh_enforce"); !errors.Is(lErr, custody.ErrScopeNotFound) {
				t.Fatalf("expected custody scope closed after settlement, got %v", lErr)
			}
		}
	})
}

func TestV3Accord_GatePinTamperFailsClosed_And_CrashRecovery(t *testing.T) {
	ls := newFakeSwarmLS()
	dir := t.TempDir()
	mgr, err := NewManager(ls, dir, dir, nil)
	noErr(t, err, "NewManager")
	defer mgr.Close()

	_, err = mgr.ConfigureCustodyHost(custody.HostConfig{RuntimeMode: custody.ModeShadow})
	noErr(t, err, "ConfigureCustodyHost(shadow)")

	ctx := context.Background()
	coordConv := "conv-coord-pin-crash"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{Title: "GatePin Crash Recovery", GoalPurpose: "Test pin tampering and host restart", CoordinatorConvID: coordConv})
	noErr(t, err, "InitSwarm")
	sid := snap.SwarmID
	v1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v1", Role: RoleVerifier, Brief: "Independent verifier"})
	noErr(t, err, "spawn v1")
	v2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{SwarmID: sid, CallerConvID: coordConv, Name: "v2", Role: RoleVerifier, Brief: "Independent verifier"})
	noErr(t, err, "spawn v2")

	autoFalse := false
	_, err = mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_pin_test",
		Purpose:      "Verify GatePin enforcement & recovery",
		Privacy:      nex.BallotPrivacyPublic,
		AutoResolve:  &autoFalse,
		Voters:       []string{"v1", "v2"},
		Options:      []AccordOptionSpec{{ID: "a", Title: "A"}, {ID: "b", Title: "B"}},
	})
	noErr(t, err, "OpenAccord")

	_, err = mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_pin_test", OptionID: "a", Rationale: "pre-tamper"})
	noErr(t, err, "CastAccordBallot v1")

	// Tamper persisted GatePin provider -> ballot, resolve, and expire MUST fail closed with ErrPinMismatch!
	live, err := mgr.getLive(sid)
	noErr(t, err, "getLive")
	live.mu.Lock()
	accSnap := live.aggregate.Accords().Snapshot()
	rec := accSnap["g_pin_test"]
	if rec == nil || rec.GatePin == nil {
		live.mu.Unlock()
		t.Fatal("expected non-nil g_pin_test record and GatePin")
	}
	savedPin := *rec.GatePin
	rec.GatePin.Provider.ID = "rogue/tampered-provider"
	live.aggregate.Accords().Restore(accSnap, live.aggregate.Accords().Order())
	_ = live.persistAccordDirtyLocked("g_pin_test")
	live.mu.Unlock()

	if _, err := mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_pin_test", OptionID: "a", Rationale: "must fail"}); !errors.Is(err, custody.ErrPinMismatch) {
		t.Fatalf("expected ErrPinMismatch on CastAccordBallot after pin tamper, got %v", err)
	}
	if _, err := mgr.ResolveAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_pin_test"}); !errors.Is(err, custody.ErrPinMismatch) {
		t.Fatalf("expected ErrPinMismatch on ResolveAccord after pin tamper, got %v", err)
	}

	// Restore valid pin, verify mode downgrade (shadow -> off) fails closed, then recover cleanly under shadow.
	live.mu.Lock()
	restoreSnap := live.aggregate.Accords().Snapshot()
	if restoreRec := restoreSnap["g_pin_test"]; restoreRec != nil && restoreRec.GatePin != nil {
		*restoreRec.GatePin = savedPin
		live.aggregate.Accords().Restore(restoreSnap, live.aggregate.Accords().Order())
	}
	_ = live.persistAccordDirtyLocked("g_pin_test")
	live.mu.Unlock()

	mgr.ShutdownCustodyHost()
	_, err = mgr.ConfigureCustodyHost(custody.HostConfig{RuntimeMode: custody.ModeOff})
	noErr(t, err, "configure downgraded ModeOff")
	if _, _, dErr := mgr.verifyAndRecoverCustodyGate(live, live.aggregate.Accords().Record("g_pin_test")); !errors.Is(dErr, custody.ErrPinMismatch) {
		t.Fatalf("expected ErrPinMismatch when host runtime mode downgraded below persisted GatePin, got %v", dErr)
	}

	mgr.ShutdownCustodyHost()
	_, err = mgr.ConfigureCustodyHost(custody.HostConfig{RuntimeMode: custody.ModeShadow})
	noErr(t, err, "reconfigure Host after crash")
	noErr(t, mgr.RecoverSwarmCustodyAndAccords(live), "RecoverSwarmCustodyAndAccords")

	_, err = mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_pin_test", OptionID: "a", Rationale: "post-recovery"})
	noErr(t, err, "CastAccordBallot v2 after custody crash recovery")
	res, err := mgr.ResolveAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_pin_test"})
	noErr(t, err, "ResolveAccord after custody crash recovery")
	if res.Phase != nex.AccordPhaseDecided || res.Outcome.WinningOptionID != "a" {
		t.Fatalf("unexpected resolution after custody crash recovery: %+v", res)
	}

	// Verify monotonic mode-upgrade crash recovery (shadow -> enforce): open under ModeShadow,
	// restart CustodyHost under ModeEnforce, recover & ratify GatePin.RuntimeMode -> "enforce",
	// and verify post-recovery CastAccordBallot + ResolveAccord succeed without ErrPinMismatch.
	_, err = mgr.OpenAccord(OpenAccordRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_pin_upgrade",
		Purpose:      "Verify monotonic shadow->enforce GatePin crash recovery",
		Privacy:      nex.BallotPrivacyPublic,
		AutoResolve:  &autoFalse,
		Voters:       []string{"v1", "v2"},
		Options:      []AccordOptionSpec{{ID: "a", Title: "A"}, {ID: "b", Title: "B"}},
	})
	noErr(t, err, "OpenAccord(g_pin_upgrade under shadow)")
	_, err = mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v1.ConversationID, GateID: "g_pin_upgrade", OptionID: "a", Rationale: "pre-upgrade"})
	noErr(t, err, "CastAccordBallot v1 on g_pin_upgrade")

	mgr.ShutdownCustodyHost()
	_, err = mgr.ConfigureCustodyHost(custody.HostConfig{RuntimeMode: custody.ModeEnforce})
	noErr(t, err, "reconfigure Host to ModeEnforce")
	noErr(t, mgr.RecoverSwarmCustodyAndAccords(live), "RecoverSwarmCustodyAndAccords(ModeEnforce)")

	live.mu.RLock()
	upgRec := live.aggregate.Accords().Record("g_pin_upgrade")
	var upgMode string
	if upgRec != nil && upgRec.GatePin != nil {
		upgMode = upgRec.GatePin.RuntimeMode
	}
	live.mu.RUnlock()
	if upgMode != string(custody.ModeEnforce) {
		t.Fatalf("expected ratified GatePin.RuntimeMode=%q after shadow->enforce recovery, got %q", custody.ModeEnforce, upgMode)
	}

	_, err = mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: v2.ConversationID, GateID: "g_pin_upgrade", OptionID: "a", Rationale: "post-enforce-recovery"})
	noErr(t, err, "CastAccordBallot v2 after shadow->enforce recovery")
	upgRes, err := mgr.ResolveAccord(ResolveAccordRequest{SwarmID: sid, CallerConvID: coordConv, GateID: "g_pin_upgrade"})
	noErr(t, err, "ResolveAccord after shadow->enforce recovery")
	if upgRes.Phase != nex.AccordPhaseDecided || upgRes.Outcome.WinningOptionID != "a" {
		t.Fatalf("unexpected resolution after shadow->enforce recovery: %+v", upgRes)
	}
}

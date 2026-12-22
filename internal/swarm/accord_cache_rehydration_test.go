package swarm

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordSupport_SingleOwnerEvictionAndRehydration(t *testing.T) {
	if sealedRationaleHashDomain != v3.SealedRationaleHashDomain {
		t.Fatalf("sealedRationaleHashDomain drift: swarm=%q v3=%q", sealedRationaleHashDomain, v3.SealedRationaleHashDomain)
	}
	if accordPromotionHashDomain != v3.AccordPromotionHashDomain {
		t.Fatalf("accordPromotionHashDomain drift: swarm=%q v3=%q", accordPromotionHashDomain, v3.AccordPromotionHashDomain)
	}
	salt := strings.Repeat("c", 64)
	if got, want := ComputeSealedRationaleHash(salt, "rationale"), v3.ComputeSealedRationaleHash(salt, "rationale"); got != want {
		t.Fatalf("ComputeSealedRationaleHash parity mismatch: got %q want %q", got, want)
	}
	if got, want := ComputeAccordPromotionPolicyHash("acc-1", "head-1", "out-1", []string{"a", "b"}), v3.ComputeAccordPromotionPolicyHash("acc-1", "head-1", "out-1", []string{"a", "b"}); got != want {
		t.Fatalf("ComputeAccordPromotionPolicyHash parity mismatch: got %q want %q", got, want)
	}

	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "v1", "v2")
	ac, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:              sid,
		CallerConvID:         coordConv,
		GateID:               "g_rehydrate_single_owner",
		Purpose:              "Verify single-owner AccordSupport spec and proposal eviction/rehydration",
		Privacy:              nex.BallotPrivacyPublic,
		AllowProposals:       true,
		RequireProposalClose: true,
		MinProposals:         1,
		Voters:               []string{"v1", "v2"},
		Options:              []AccordOptionSpec{{ID: "opt_base", Title: "Base"}},
	})
	if err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	key := accordCacheKey(sid, ac.AccordID)
	if _, ok := v3.DefaultAccordSupport().Spec(key); !ok {
		t.Fatalf("expected OpenAccord to populate AccordSupport spec cache for %s", key)
	}
	if pol, ok := v3.DefaultAccordSupport().Proposal(key); !ok || pol.Closed || !pol.RequireClose {
		t.Fatalf("expected OpenAccord to populate AccordSupport proposal cache, got ok=%v pol=%+v", ok, pol)
	}

	// Evict both spec and proposal from AccordSupport and confirm fail-closed + rehydration.
	v3.DefaultAccordSupport().ForgetSpec(key)
	v3.DefaultAccordSupport().ForgetProposal(key)
	if _, err := mgr.CastAccordBallot(CastBallotRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g_rehydrate_single_owner",
		OptionID:     "opt_base",
		Rationale:    "Should fail closed even after cache eviction",
	}); err == nil || !strings.Contains(err.Error(), "proposal window") {
		t.Fatalf("expected vote rejected while proposal window open after cache eviction, got %v", err)
	}
	if pol, ok := v3.DefaultAccordSupport().Proposal(key); !ok || pol.Closed || !pol.RequireClose {
		t.Fatalf("expected vote check to rehydrate open proposal policy into AccordSupport, got ok=%v pol=%+v", ok, pol)
	}

	// Propose, close, evict spec again, cast votes, and resolve cleanly via cold spec reload.
	if _, err := mgr.ProposeAccordOption(ProposeOptionRequest{
		SwarmID:      sid,
		CallerConvID: convs["v1"],
		GateID:       "g_rehydrate_single_owner",
		Option:       AccordOptionSpec{ID: "opt_dyn", Title: "Dynamic"},
	}); err != nil {
		t.Fatalf("ProposeAccordOption: %v", err)
	}
	if _, err := mgr.CloseAccordProposals(CloseProposalsRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		GateID:       "g_rehydrate_single_owner",
		Reason:       "Close window",
	}); err != nil {
		t.Fatalf("CloseAccordProposals: %v", err)
	}
	if pol, ok := v3.DefaultAccordSupport().Proposal(key); !ok || !pol.Closed {
		t.Fatalf("expected CloseAccordProposals to mark AccordSupport proposal closed, got ok=%v pol=%+v", ok, pol)
	}

	v3.DefaultAccordSupport().ForgetSpec(key)
	for _, voter := range []string{"v1", "v2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID:      sid,
			CallerConvID: convs[voter],
			GateID:       "g_rehydrate_single_owner",
			OptionID:     "opt_dyn",
			Rationale:    "Vote after spec eviction and proposal close",
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", voter, err)
		}
	}
	if _, ok := v3.DefaultAccordSupport().Spec(key); !ok {
		t.Fatal("expected cold spec reload during ballot/resolve to repopulate AccordSupport spec cache")
	}

	// Explicit rehydrateAccordProposalPolicies restores open policies and skips terminal closed records.
	snap, ok := mgr.GetSwarmReadOnly(sid)
	if !ok || snap == nil {
		t.Fatal("GetSwarmReadOnly failed")
	}
	v3.DefaultAccordSupport().ForgetProposal(key)
	rehydrateAccordProposalPolicies(sid, snap.Accords)
	if snap.Accords["g_rehydrate_single_owner"].Phase == nex.AccordPhaseDecided {
		if _, ok := v3.DefaultAccordSupport().Proposal(key); ok {
			t.Fatal("expected terminal closed accord to be skipped by rehydrateAccordProposalPolicies")
		}
	}
}

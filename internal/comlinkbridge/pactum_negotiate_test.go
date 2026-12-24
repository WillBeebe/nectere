package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

func makeTestPactumPolicy(partyID string, regions []string, toolsAllowed, toolsRequired []string, maxCents int64, minRev, maxRev int) pactum.Policy {
	cur := "USD"
	minCents := int64(0)
	earliest := "2026-01-01T00:00:00Z"
	latest := "2027-12-31T23:59:59Z"
	minDur := int64(60)
	maxDur := int64(7200)
	reqWit := true
	reqHum := false
	return pactum.Policy{
		Schema:  pactum.PolicySchema,
		PartyID: partyID,
		Tools: &pactum.ToolPolicy{
			Allowed:  append([]string(nil), toolsAllowed...),
			Required: append([]string(nil), toolsRequired...),
		},
		DataRegions: append([]string(nil), regions...),
		Budget: &pactum.BudgetPolicy{
			Currency: &cur,
			MinCents: &minCents,
			MaxCents: &maxCents,
		},
		CompletionWindow: &pactum.CompletionWindowPolicy{
			Earliest:           &earliest,
			Latest:             &latest,
			MinDurationSeconds: &minDur,
			MaxDurationSeconds: &maxDur,
		},
		Review: &pactum.ReviewPolicy{
			MinReviewers:              &minRev,
			MaxReviewers:              &maxRev,
			RequireIndependentWitness: &reqWit,
			RequireHumanApproval:      &reqHum,
			AllowedModes:              []string{"witness", "quorum"},
			RequiredModes:             []string{"witness"},
		},
	}
}

func TestPactumBoundary_JoinNegotiationAndZeroRTTDispatch(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("pactuma", "a"), testPeerNum("pactumb", "b")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)

	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)

	snapB, err := mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Pactum Host B Swarm",
		GoalPurpose:       "Verify join-time Pactum negotiation and 0-RTT task dispatch",
		CoordinatorConvID: "coord-b",
	})
	must(t, err)

	epA, epB := startDuplexPair(t, peerA, peerB, "host-a", "host-b")
	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		AllowedParentsRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "host-a",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		AllowedParentsRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "host-b",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	must(t, brA.Federation.SetAllowedOperators(peerB+"="+pubB.ID()))
	must(t, brB.Federation.SetAllowedOperators(peerA+"="+pubA.ID()))
	brA.Federation.SetRemoteControlTimeout(6 * time.Second)
	brB.Federation.SetRemoteControlTimeout(6 * time.Second)

	polA := makeTestPactumPolicy(peerA, []string{"us-central", "us-east"}, []string{"go_test", "git_read"}, []string{"go_test"}, 10000, 1, 2)
	polB := makeTestPactumPolicy(peerB, []string{"us-central"}, []string{"go_test", "git_read"}, []string{"go_test"}, 8000, 1, 2)
	brA.Federation.SetLocalPactumPolicy(&polA)
	brA.Federation.SetPeerPactumPolicy(peerB, &polB)
	brB.Federation.SetLocalPactumPolicy(&polB)

	var remoteApproveCalls atomic.Int32
	brA.Federation.PactumBoundary().SetRemoteApprover(func(ctx context.Context, p string, prop pactum.Proposal) (pactum.Approval, error) {
		remoteApproveCalls.Add(1)
		kpB, kErr := brB.Federation.LocalPactumKeypair(peerB)
		if kErr != nil {
			return pactum.Approval{}, kErr
		}
		return pactum.ApproveProposal(prop, kpB, "")
	})

	// 1. JoinRemoteSwarm negotiates and binds Agreement once at join time.
	joinRes, err := brA.Federation.JoinRemoteSwarm(ctx, peerB, swarm.JoinExternalMemberRequest{
		SwarmID:      snapB.SwarmID,
		MemberName:   "ext-worker-a",
		Role:         swarm.RoleWorker,
		RemoteConvID: "conv-ext-a",
	})
	must(t, err)
	check(t, joinRes.Agreement != nil && joinRes.Agreement.Revision == 1, "expected bound rev-1 agreement on join: %+v", joinRes.Agreement)
	check(t, joinRes.AgreementDigest == joinRes.Agreement.AgreementDigest && strings.HasPrefix(joinRes.AgreementDigest, "sha256:"),
		"unexpected join agreement digest %q", joinRes.AgreementDigest)
	check(t, joinRes.Agreement.Terms.Budget.MaxCents == 8000, "expected intersected max_cents=8000, got %d", joinRes.Agreement.Terms.Budget.MaxCents)

	// Verify both host circuits cached the identical Agreement.
	agA := brA.Federation.CachedPactumAgreement(peerB)
	agB := brB.Federation.CachedPactumAgreement(peerA)
	check(t, agA != nil && agB != nil && agA.AgreementDigest == joinRes.AgreementDigest && agB.AgreementDigest == joinRes.AgreementDigest,
		"expected both circuits to cache %s (A=%v B=%v)", joinRes.AgreementDigest, agA, agB)

	// 2. Attach InboundDaemonHandler on B and dispatch a compliant task from A in 0 extra RTTs.
	dispatched := make(chan remoteOpMessage, 1)
	dhB, err := NewInboundDaemonHandler(mgrB, brB.Federation, InboundDaemonOptions{
		DataDir: t.TempDir(),
		OnInboundTaskDispatch: func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
			dispatched <- op
			return nil
		},
	})
	must(t, err)
	t.Cleanup(dhB.Close)
	dhB.AttachToFederation(ctx)

	mustRegMember(t, brA.Federation, snapB.SwarmID, "worker-b", swarm.RoleWorker, peerB)
	mem := &swarm.MemberRecord{Name: "worker-b", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: peerB}
	task := &swarm.TaskRecord{Name: "t_compliant", TaskID: "tid-1", Generation: 1, Purpose: "compliant task"}
	must(t, brA.Federation.DispatchRemoteTaskWithNotes(ctx, snapB.SwarmID, mem, task, []string{"v1"}, ""))

	select {
	case got := <-dispatched:
		check(t, got.PactumAgreementDigest == joinRes.AgreementDigest && got.PactumRevision == 1 && got.PactumAgreement == nil,
			"expected 0-RTT digest+rev on compliant dispatch, got digest=%q rev=%d amendment=%v", got.PactumAgreementDigest, got.PactumRevision, got.PactumAgreement != nil)
	case <-ctx.Done():
		t.Fatal("timed out waiting for compliant inbound task_dispatch")
	}
	check(t, remoteApproveCalls.Load() == 0, "expected 0 extra RTT remote approvals on compliant task dispatch, got %d", remoteApproveCalls.Load())
}

func TestPactumBoundary_DisjointDataRegionsRejectsJoinBeforeEnroll(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("confa", "1"), testPeerNum("confb", "2")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)

	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)

	snapB, err := mgrB.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "EU-Only Host B Swarm",
		GoalPurpose:       "Reject disjoint data_regions before JoinExternalMember",
		CoordinatorConvID: "coord-b-eu",
	})
	must(t, err)

	epA, epB := startDuplexPair(t, peerA, peerB, "host-a-us", "host-b-eu")
	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		AllowedParentsRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "host-a-us",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		AllowedParentsRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "host-b-eu",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	must(t, brA.Federation.SetAllowedOperators(peerB+"="+pubB.ID()))
	must(t, brB.Federation.SetAllowedOperators(peerA+"="+pubA.ID()))
	brA.Federation.SetRemoteControlTimeout(6 * time.Second)
	brB.Federation.SetRemoteControlTimeout(6 * time.Second)

	polA := makeTestPactumPolicy(peerA, []string{"us-central"}, []string{"go_test"}, []string{"go_test"}, 5000, 1, 2)
	polB := makeTestPactumPolicy(peerB, []string{"eu-west"}, []string{"go_test"}, []string{"go_test"}, 5000, 1, 2)
	// Deliberately do NOT pre-cache polB on A so the conflict is enforced on inbound handleInboundSwarmJoin!
	brA.Federation.SetLocalPactumPolicy(&polA)
	brB.Federation.SetLocalPactumPolicy(&polB)

	_, joinErr := brA.Federation.JoinRemoteSwarm(ctx, peerB, swarm.JoinExternalMemberRequest{
		SwarmID:      snapB.SwarmID,
		MemberName:   "blocked-us-worker",
		Role:         swarm.RoleWorker,
		RemoteConvID: "conv-blocked",
	})
	check(t, joinErr != nil, "expected JoinRemoteSwarm conflict error")
	check(t, errors.Is(joinErr, ErrPactumConflict), "expected ErrPactumConflict, got %v", joinErr)
	check(t, strings.Contains(joinErr.Error(), "data_regions"), "expected data_regions field conflict in %v", joinErr)
	var perm interface{ Permanent() bool }
	check(t, errors.As(joinErr, &perm) && perm.Permanent(), "expected permanent error classification on %v", joinErr)

	// Verify zero member was enrolled on Host B and no agreement was cached.
	afterSnap, ok := mgrB.GetSwarm(snapB.SwarmID)
	check(t, ok && afterSnap != nil, "swarm snapshot missing")
	_, enrolled := afterSnap.Members["blocked-us-worker"]
	check(t, !enrolled, "disjoint data_regions must fail before JoinExternalMember enrolls member")
	check(t, brA.Federation.CachedPactumAgreement(peerB) == nil && brB.Federation.CachedPactumAgreement(peerA) == nil,
		"conflicting join must not cache any agreement")
}

func TestPactumBoundary_ChildNarrowingStaleReplayPreSlotAndInterruptionRecovery(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	idParent, pubParent := mustRCIdentity(t)
	idChild, pubChild := mustRCIdentity(t)
	parentNum, childNum := testPeerNum("pactpar", "a"), testPeerNum("pactchl", "b")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	parentMgr, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(parentMgr.Close)

	childMgr, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(childMgr.Close)

	parentSnap, err := parentMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Parent Pactum Swarm",
		GoalPurpose:       "Child narrowing v1->v2 and stale v1 replay guard",
		CoordinatorConvID: "coord-parent",
	})
	must(t, err)

	epP, epC := startDuplexPair(t, parentNum, childNum, "parent-host", "child-host")
	brP := startTestBridge(t, epP.client, nil, "", parentMgr, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        parentNum,
		DaemonIdentity:    &idParent,
		AllowedParentsRaw: childNum + "=" + pubChild.ID(),
		HostLabel:         "parent-host",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})
	brC := startTestBridge(t, epC.client, nil, "", childMgr, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        childNum,
		DaemonIdentity:    &idChild,
		AllowedParentsRaw: parentNum + "=" + pubParent.ID(),
		HostLabel:         "child-host",
		RedialBaseDelay:   10 * time.Millisecond,
		RedialMaxDelay:    30 * time.Millisecond,
	})

	// Configure child peer policy with MaxSlots=1 so any leaked slot immediately blocks subsequent work.
	peerPols := &PeerPolicySet{
		Schema: PeerPolicySchema,
		Peers: map[string]PeerInboundPolicy{
			parentNum: {MaxSlots: 1},
		},
	}
	var handledTasks atomic.Int32
	dhP, err := NewInboundDaemonHandler(parentMgr, brP.Federation, InboundDaemonOptions{DataDir: t.TempDir()})
	must(t, err)
	t.Cleanup(dhP.Close)
	dhP.AttachToFederation(ctx)

	dhC, err := NewInboundDaemonHandler(childMgr, brC.Federation, InboundDaemonOptions{
		DataDir:      t.TempDir(),
		PeerPolicies: peerPols,
		OnInboundTaskDispatch: func(ctx context.Context, meta InboundMessageContext, op remoteOpMessage) error {
			handledTasks.Add(1)
			return nil
		},
	})
	must(t, err)
	t.Cleanup(dhC.Close)
	dhC.AttachToFederation(ctx)

	mustRegMember(t, brP.Federation, parentSnap.SwarmID, "child-w", swarm.RoleWorker, childNum)
	waitCircuitOnline(t, brP.Federation, childNum, ComlinkProtoV2, false)
	waitCircuitOnline(t, brC.Federation, parentNum, ComlinkProtoV2, false)

	// Bind Revision-1 session agreement (budget.max_cents=10000).
	polP := makeTestPactumPolicy(parentNum, []string{"us-central"}, []string{"go_test", "git_read"}, []string{"go_test"}, 10000, 1, 2)
	polC := makeTestPactumPolicy(childNum, []string{"us-central"}, []string{"go_test", "git_read"}, []string{"go_test"}, 10000, 1, 2)
	brP.Federation.SetLocalPactumPolicy(&polP)
	brP.Federation.SetPeerPactumPolicy(childNum, &polC)
	brC.Federation.SetLocalPactumPolicy(&polC)
	brC.Federation.SetPeerPactumPolicy(parentNum, &polP)

	kpP, err := brP.Federation.LocalPactumKeypair(parentNum)
	must(t, err)
	kpC, err := brC.Federation.LocalPactumKeypair(childNum)
	must(t, err)

	var interruptApprove atomic.Bool
	brP.Federation.PactumBoundary().SetRemoteApprover(func(ctx context.Context, peer string, prop pactum.Proposal) (pactum.Approval, error) {
		if interruptApprove.Load() {
			return pactum.Approval{}, context.Canceled
		}
		return pactum.ApproveProposal(prop, kpC, "")
	})
	brC.Federation.PactumBoundary().SetRemoteApprover(func(ctx context.Context, peer string, prop pactum.Proposal) (pactum.Approval, error) {
		return pactum.ApproveProposal(prop, kpP, "")
	})

	agV1, conflicts, err := brP.Federation.PactumBoundary().NegotiateSession(childNum, polP, polC, kpP, kpC.PublicKey)
	must(t, err)
	check(t, len(conflicts) == 0 && agV1.Revision == 1 && agV1.Terms.Budget.MaxCents == 10000, "unexpected v1 agreement: %+v", agV1)
	pinnedC, err := brC.Federation.PeerPactumPinnedKeys(parentNum, childNum, parentNum)
	must(t, err)
	must(t, brC.Federation.PactumBoundary().VerifyInboundDispatch(parentNum, agV1.AgreementDigest, agV1.Revision, agV1, pinnedC))

	// 1. Interruption BEFORE visibility: failed amendment leaves both hosts consistent at Revision 1.
	interruptApprove.Store(true)
	narrowPolFail := makeTestPactumPolicy(parentNum, []string{"us-central"}, []string{"go_test", "git_read"}, []string{"go_test"}, 6000, 1, 2)
	_, err = brP.Federation.PactumBoundary().EnsureAttenuatedAgreement(ctx, childNum, agV1, narrowPolFail, kpP, kpC.PublicKey)
	check(t, errors.Is(err, context.Canceled), "expected interrupted amendment error, got %v", err)
	check(t, brP.Federation.CachedPactumAgreement(childNum).Revision == 1 && brP.Federation.CachedPactumAgreement(childNum).AgreementDigest == agV1.AgreementDigest,
		"interrupted amendment mutated parent circuit cache")
	interruptApprove.Store(false)

	// 2. DispatchRemoteChildSwarm narrows budget.max_cents via DefaultChildShareBps=5000 (10000 -> 5000, rev 1 -> rev 2).
	childSwarmID := "swm-pactum-child-v2"
	now := time.Now().UTC()
	grant := makeSignedGrant(idParent, parentSnap.SwarmID, parentSnap.NexumGoalID, "parent-task-1", childSwarmID, pubChild.ID(), 1, 4, nil, now.Add(time.Hour))
	grant.Policy.DefaultChildShareBps = 5000
	grant.Policy.TTLSeconds = 1800
	// Re-sign grant after adjusting Policy fields.
	grant.SignatureHex = ""
	grant.SignatureHex = fmtHex(nex.Sign(idParent, swarm.DelegationGrantDomain, grant))
	// Use DispatchRemoteChildSwarm directly to verify automatic NegotiateAmendmentVerified onto payload.PactumAgreement.
	childPayload := RemoteChildDispatchPayload{
		Grant:            &grant,
		GrantChain:       []swarm.DelegationGrant{grant},
		RootAuthorityPub: &pubParent,
		Title:            "Narrowed Child",
		GoalPurpose:      "Verify v1->v2 child budget attenuation",
	}
	must(t, dhP.DispatchRemoteChildSwarm(ctx, childNum, parentSnap.SwarmID, "", childSwarmID, childPayload, nil))

	agV2P := brP.Federation.CachedPactumAgreement(childNum)
	check(t, agV2P != nil && agV2P.Revision == 2 && agV2P.Terms.Budget.MaxCents == 5000 && agV2P.PredecessorDigest == agV1.AgreementDigest,
		"expected parent circuit to advance to v2 (5000 cents), got %+v", agV2P)

	// Apply the rev-2 amendment on child via HandleChildSwarmDispatch (or wait for async delivery).
	waitUntil(t, 4*time.Second, "child circuit advances to rev-2 pactum agreement", func() bool {
		cur := brC.Federation.CachedPactumAgreement(parentNum)
		return cur != nil && cur.Revision == 2 && cur.AgreementDigest == agV2P.AgreementDigest
	})

	// 3. Replaying superseded v1 digest or v1 Agreement into HandleTaskDispatch MUST return ErrStaleAmendment BEFORE acquirePeerExecutionSlot!
	metaP := InboundMessageContext{PeerNumber: parentNum, PeerPub: &pubParent, PeerPubID: pubParent.ID(), ProtoVersion: ComlinkProtoV2, MsgID: newMsgID()}
	staleDigestErr := dhC.HandleTaskDispatch(ctx, metaP, remoteOpMessage{
		NectereOp:             OpTaskDispatch,
		SwarmID:               parentSnap.SwarmID,
		MemberName:            "w1",
		TaskName:              "t_stale_digest",
		Generation:            1,
		PactumAgreementDigest: agV1.AgreementDigest,
		PactumRevision:        agV1.Revision,
	})
	check(t, errors.Is(staleDigestErr, pactum.ErrStaleAmendment), "expected ErrStaleAmendment on stale digest replay, got %v", staleDigestErr)
	var perm interface{ Permanent() bool }
	check(t, errors.As(staleDigestErr, &perm) && perm.Permanent(), "stale digest error must be permanent")

	staleObjErr := dhC.HandleTaskDispatch(ctx, metaP, remoteOpMessage{
		NectereOp:             OpTaskDispatch,
		SwarmID:               parentSnap.SwarmID,
		MemberName:            "w1",
		TaskName:              "t_stale_obj",
		Generation:            1,
		PactumAgreement:       agV1,
		PactumAgreementDigest: agV1.AgreementDigest,
		PactumRevision:        agV1.Revision,
	})
	check(t, errors.Is(staleObjErr, pactum.ErrStaleAmendment), "expected ErrStaleAmendment on stale Agreement object replay, got %v", staleObjErr)

	// Verify ZERO slots were acquired or leaked on child peerActive map!
	dhC.peerSlotMu.Lock()
	activeSlots := dhC.peerActive[parentNum]
	dhC.peerSlotMu.Unlock()
	check(t, activeSlots == 0 && handledTasks.Load() == 0, "stale dispatch leaked slot or ran task: activeSlots=%d handled=%d", activeSlots, handledTasks.Load())

	// 4. Valid Revision-2 dispatch (and idempotent rev-2 amendment replay) succeeds cleanly!
	must(t, dhC.HandleTaskDispatch(ctx, metaP, remoteOpMessage{
		NectereOp:             OpTaskDispatch,
		SwarmID:               parentSnap.SwarmID,
		MemberName:            "w1",
		TaskName:              "t_valid_v2",
		Generation:            1,
		PactumAgreementDigest: agV2P.AgreementDigest,
		PactumRevision:        agV2P.Revision,
	}))
	check(t, handledTasks.Load() == 1, "expected valid v2 task to execute")

	// Idempotent replay of identical active v2 amendment also passes cleanly.
	must(t, dhC.HandleTaskDispatch(ctx, metaP, remoteOpMessage{
		NectereOp:             OpTaskDispatch,
		SwarmID:               parentSnap.SwarmID,
		MemberName:            "w1",
		TaskName:              "t_valid_v2_idem",
		Generation:            2,
		PactumAgreement:       agV2P,
		PactumAgreementDigest: agV2P.AgreementDigest,
		PactumRevision:        agV2P.Revision,
	}))
	check(t, handledTasks.Load() == 2, "expected idempotent v2 task to execute")
}

func TestPactumBoundary_StricterTaskPolicyAttenuatesOrFailsBeforeReserve(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("taskpa", "a"), testPeerNum("taskpb", "b")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)
	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)

	epA, epB := startDuplexPair(t, peerA, peerB, "host-a", "host-b")
	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerA, DaemonIdentity: &idA,
		AllowedParentsRaw: peerB + "=" + pubB.ID(), RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerB, DaemonIdentity: &idB,
		AllowedParentsRaw: peerA + "=" + pubA.ID(), RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})

	mustRegMember(t, brA.Federation, "sw-task-att", "w-b", swarm.RoleWorker, peerB)
	waitCircuitOnline(t, brA.Federation, peerB, ComlinkProtoV2, false)
	waitCircuitOnline(t, brB.Federation, peerA, ComlinkProtoV2, false)

	// Peer allows max_reviewers=2; session v1 starts with min_reviewers=1.
	polA := makeTestPactumPolicy(peerA, []string{"us-central"}, []string{"go_test"}, []string{"go_test"}, 5000, 1, 3)
	polB := makeTestPactumPolicy(peerB, []string{"us-central"}, []string{"go_test"}, []string{"go_test"}, 5000, 1, 2)
	brA.Federation.SetLocalPactumPolicy(&polA)
	brA.Federation.SetPeerPactumPolicy(peerB, &polB)
	kpA, _ := brA.Federation.LocalPactumKeypair(peerA)
	kpB, _ := brB.Federation.LocalPactumKeypair(peerB)
	brA.Federation.PactumBoundary().SetRemoteApprover(func(ctx context.Context, p string, prop pactum.Proposal) (pactum.Approval, error) {
		return pactum.ApproveProposal(prop, kpB, "")
	})
	_, _, err = brA.Federation.PactumBoundary().NegotiateSession(peerB, polA, polB, kpA, kpB.PublicKey)
	must(t, err)

	mem := &swarm.MemberRecord{Name: "w-b", Role: swarm.RoleWorker, Transport: swarm.TransportComlink, ComlinkPeer: peerB}

	// Escalating to 3 witnesses exceeds peer's max_reviewers=2 -> ErrPactumConflict BEFORE recordDispatchAndReserve!
	infeasibleTask := &swarm.TaskRecord{Name: "t_too_many_wit", TaskID: "tid-infeas", Generation: 1}
	err = brA.Federation.DispatchRemoteTaskWithNotes(ctx, "sw-task-att", mem, infeasibleTask, []string{"v1", "v2", "v3"}, "")
	check(t, errors.Is(err, ErrPactumConflict), "expected ErrPactumConflict when witnesses exceed peer max_reviewers, got %v", err)
	check(t, brA.Federation.CachedPactumAgreement(peerB).Revision == 1, "conflict must leave cached agreement at rev 1")

	// Escalating to 2 witnesses fits within peer's max_reviewers=2 -> auto-attenuates rev 1 -> rev 2!
	feasibleTask := &swarm.TaskRecord{Name: "t_two_wit", TaskID: "tid-2wit", Generation: 1}
	must(t, brA.Federation.DispatchRemoteTaskWithNotes(ctx, "sw-task-att", mem, feasibleTask, []string{"v1", "v2"}, ""))
	ag2 := brA.Federation.CachedPactumAgreement(peerB)
	check(t, ag2 != nil && ag2.Revision == 2 && ag2.Terms.Review.MinReviewers == 2, "expected rev-2 agreement with min_reviewers=2, got %+v", ag2)
}

func TestSpeculumRemoteExecOpsAndPeerDirectoryMetadata(t *testing.T) {
	isolateComlinkEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Op registration invariants.
	check(t, OpSpeculumExecReq == "speculum_exec_req" && OpSpeculumExecResp == "speculum_exec_resp", "unexpected Speculum op names")
	check(t, IsSpeculumExecOp(OpSpeculumExecReq) && IsSpeculumExecOp(OpSpeculumExecResp), "IsSpeculumExecOp false")
	check(t, IsKnownFederationOp(OpSpeculumExecReq) && IsKnownFederationOp(OpSpeculumExecResp), "IsKnownFederationOp false for Speculum ops")

	idA, pubA := mustRCIdentity(t)
	idB, pubB := mustRCIdentity(t)
	peerA, peerB := testPeerNum("speca", "a"), testPeerNum("specb", "b")

	t.Setenv(swarm.EnvStoreBackend, swarm.StoreBackendLocal)
	mgrA, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrA.Close)
	mgrB, err := swarm.NewManager(nil, t.TempDir(), t.TempDir(), nil)
	must(t, err)
	t.Cleanup(mgrB.Close)

	epA, epB := startDuplexPair(t, peerA, peerB, "host-a", "host-b")
	brA := startTestBridge(t, epA.client, nil, "", mgrA, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerA, DaemonIdentity: &idA,
		AllowedParentsRaw: peerB + "=" + pubB.ID(), HostLabel: "host-a",
		RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
	})
	brB := startTestBridge(t, epB.client, nil, "", mgrB, FederationOptions{
		DataDir: t.TempDir(), SelfNumber: peerB, DaemonIdentity: &idB,
		AllowedParentsRaw: peerA + "=" + pubA.ID(), HostLabel: "host-b",
		RedialBaseDelay: 10 * time.Millisecond, RedialMaxDelay: 30 * time.Millisecond,
		LocalCapacityFn: func() HostCapacity {
			return HostCapacity{
				MaxLocalWorkers:    4,
				FreeSlots:          3,
				SpeculumOperatorID: "op-host-b",
				SpeculumPublicKey:  pubB.ID(),
				UpdatedAt:          time.Now().UTC(),
			}
		},
	})

	// 2. ExecuteSpeculumRemote when handler is disabled returns ErrSpeculumExecDisabled.
	var exec swarm.RemoteSpeculumExecutor = brA.Federation
	_, disabledErr := exec.ExecuteSpeculumRemote(ctx, peerB, swarm.RemoteSpeculumExecRequest{
		SwarmID:         "sw-spec",
		TaskName:        "t-repro",
		ExecutionReqRaw: json.RawMessage(`{"schema":"speculum/execution-request/v1","request_id":"r1"}`),
	})
	check(t, disabledErr != nil && strings.Contains(disabledErr.Error(), "disabled"), "expected disabled error, got %v", disabledErr)

	// 3. Verify FederationPeerInfo exposes SpeculumOperatorID and SpeculumPublicKey.
	waitUntil(t, 4*time.Second, "peer directory reflects SpeculumOperatorID/SpeculumPublicKey", func() bool {
		peers, lErr := brA.Federation.ListFederationPeersForSwarm(ctx, swarm.FederationPeerQuery{IncludeOffline: true})
		if lErr != nil {
			return false
		}
		for _, p := range peers {
			if p.PeerNumber == peerB && p.SpeculumOperatorID == "op-host-b" && p.SpeculumPublicKey == pubB.ID() {
				return true
			}
		}
		return false
	})

	// 4. Register SpeculumExecHandler on Host B and verify end-to-end correlated execution.
	brB.Federation.SetSpeculumExecHandler(func(ctx context.Context, meta InboundMessageContext, req swarm.RemoteSpeculumExecRequest) (swarm.RemoteSpeculumExecResult, error) {
		check(t, meta.PeerNumber == peerA && meta.PeerPubID == pubA.ID(), "unexpected Speculum meta: %+v", meta)
		return swarm.RemoteSpeculumExecResult{
			RequestID:        req.RequestID,
			OperatorID:       "op-host-b",
			PublicKey:        pubB.ID(),
			ExecutionRespRaw: json.RawMessage(`{"schema":"speculum/execution-result/v1","provider_id":"host-b-broker"}`),
		}, nil
	})
	res, err := exec.ExecuteSpeculumRemote(ctx, peerB, swarm.RemoteSpeculumExecRequest{
		RequestID:       "spec-req-42",
		SwarmID:         "sw-spec",
		TaskName:        "t-repro",
		SourceRevision:  "git:abc123",
		RecipeDigest:    strings.Repeat("a", 64),
		ExecutionReqRaw: json.RawMessage(`{"schema":"speculum/execution-request/v1","request_id":"spec-req-42"}`),
	})
	must(t, err)
	check(t, res.RequestID == "spec-req-42" && res.OperatorID == "op-host-b" && res.PublicKey == pubB.ID() && strings.Contains(string(res.ExecutionRespRaw), "host-b-broker"),
		"unexpected Speculum exec result: %+v", res)

	// 5. Unallowlisted peer fails closed with ErrPeerNotAllowed.
	roguePeer := testPeerNum("roguesp", "9")
	rogueErr := brB.Federation.HandleSpeculumExecOp(ctx, roguePeer, "call-rogue", remoteOpMessage{
		NectereOp: OpSpeculumExecReq,
		Payload:   json.RawMessage(`{"request_id":"r-rogue","execution_req_raw":{"schema":"speculum/execution-request/v1"}}`),
	})
	check(t, errors.Is(rogueErr, ErrPeerNotAllowed), "expected ErrPeerNotAllowed for rogue speculum_exec_req, got %v", rogueErr)
}

func fmtHex(b []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = digits[v>>4]
		out[i*2+1] = digits[v&0x0f]
	}
	return string(out)
}

func TestPactumBoundary_PolicyCoveredByTermsAndPermanentErrors(t *testing.T) {
	polA := makeTestPactumPolicy("party-a", []string{"us-central", "us-east"}, []string{"go_test", "git_read"}, []string{"go_test"}, 10000, 1, 3)
	polB := makeTestPactumPolicy("party-b", []string{"us-central"}, []string{"go_test", "git_read"}, []string{"go_test"}, 8000, 1, 2)
	res, err := pactum.Negotiate(polA, polB)
	must(t, err)
	check(t, res.Feasible && res.Proposal != nil, "expected feasible proposal")
	terms := res.Proposal.Terms

	// Same or looser policy is covered (0 RTT reuse).
	check(t, PolicyCoveredByTerms(polA, terms), "baseline polA should be covered by intersected terms")
	// Stricter budget cap is NOT covered -> triggers attenuation.
	stricterBudget := makeTestPactumPolicy("party-a", []string{"us-central", "us-east"}, []string{"go_test", "git_read"}, []string{"go_test"}, 4000, 1, 3)
	check(t, !PolicyCoveredByTerms(stricterBudget, terms), "stricter budget cap must require attenuation")
	// Stricter review floor is NOT covered -> triggers attenuation.
	stricterRev := makeTestPactumPolicy("party-a", []string{"us-central", "us-east"}, []string{"go_test", "git_read"}, []string{"go_test"}, 10000, 2, 3)
	check(t, !PolicyCoveredByTerms(stricterRev, terms), "stricter min_reviewers must require attenuation")
	// Disallowed tool restriction is NOT covered -> triggers attenuation.
	stricterTools := makeTestPactumPolicy("party-a", []string{"us-central", "us-east"}, []string{"go_test"}, []string{"go_test"}, 10000, 1, 3)
	check(t, !PolicyCoveredByTerms(stricterTools, terms), "narrower allowed tools must require attenuation")

	// Verify permanent error classification and unwrap semantics.
	cErr := &PactumConflictError{PeerNumber: "peer-1", Conflicts: []pactum.Conflict{{Field: "data_regions", Code: "empty_intersection", Message: "disjoint"}}}
	check(t, errors.Is(cErr, ErrPactumConflict) && errors.Is(cErr, swarm.ErrPactumConflict) && cErr.Permanent(), "PactumConflictError unwrap/permanent failed")
	sErr := &PermanentPactumError{Err: pactum.ErrStaleAmendment}
	check(t, errors.Is(sErr, ErrStaleAmendment) && errors.Is(sErr, pactum.ErrStaleAmendment) && sErr.Permanent(), "PermanentPactumError unwrap/permanent failed")
}


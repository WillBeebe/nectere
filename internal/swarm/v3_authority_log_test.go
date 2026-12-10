package swarm

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

type v3AuthTestParty struct {
	id  nex.Identity
	pub nex.Public
}

func newV3AuthParties(t *testing.T, n int) ([]v3AuthTestParty, []nex.Public, map[string]ed25519.PrivateKey) {
	t.Helper()
	parties := make([]v3AuthTestParty, n)
	pubs := make([]nex.Public, n)
	signers := make(map[string]ed25519.PrivateKey, n)
	for i := 0; i < n; i++ {
		id, pub := v3TestIdentity(t)
		parties[i] = v3AuthTestParty{id: id, pub: pub}
		pubs[i] = pub
		signers[pub.ID()] = id.Signing
	}
	return parties, pubs, signers
}

func pickV3SignersWithLeader(st *V3AuthorityClusterStatus, pubs []nex.Public, all map[string]ed25519.PrivateKey, count int) map[string]ed25519.PrivateKey {
	out := make(map[string]ed25519.PrivateKey, count)
	if count <= 0 {
		return out
	}
	if st != nil && st.Leader.ID != "" {
		if key, ok := all[st.Leader.ID]; ok {
			out[st.Leader.ID] = key
		}
	}
	for _, p := range pubs {
		if len(out) >= count {
			break
		}
		id := p.ID()
		if _, exists := out[id]; exists {
			continue
		}
		out[id] = all[id]
	}
	return out
}

func TestV3AuthorityLog_RaftAndHotStuffQuorumsAndPersistence(t *testing.T) {
	encKey := make([]byte, 32)
	if _, err := rand.Read(encKey); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	baseTS := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)

	modes := []struct {
		name       string
		mode       nex.QuorumMode
		n          int
		wantQuorum int
		wantFaults int
	}{
		{name: "Raft3", mode: nex.QuorumMajority, n: 3, wantQuorum: 2, wantFaults: 1},
		{name: "Raft5", mode: nex.QuorumMajority, n: 5, wantQuorum: 3, wantFaults: 2},
		{name: "HotStuff4", mode: nex.QuorumBFT, n: 4, wantQuorum: 3, wantFaults: 1},
		{name: "HotStuff7", mode: nex.QuorumBFT, n: 7, wantQuorum: 5, wantFaults: 2},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			parties, pubs, allSigners := newV3AuthParties(t, tc.n)
			clusterDir := filepath.Join(t.TempDir(), tc.name)
			cid := "cluster-" + tc.name
			logMgr := NewV3AuthorityLogManager()

			st, err := logMgr.InitCluster(V3AuthorityClusterConfig{
				ClusterID:     cid,
				Mode:          tc.mode,
				Authorities:   pubs,
				Dir:           clusterDir,
				EncryptionKey: encKey,
			})
			if err != nil {
				t.Fatalf("InitCluster: %v", err)
			}
			if st.QuorumSize != tc.wantQuorum || st.MaxFaults != tc.wantFaults || !st.Persistent {
				t.Fatalf("unexpected cluster status: quorum=%d want=%d faults=%d want=%d persistent=%v",
					st.QuorumSize, tc.wantQuorum, st.MaxFaults, tc.wantFaults, st.Persistent)
			}

			// Duplicate cluster ID MUST fail cleanly.
			if _, err := logMgr.InitCluster(V3AuthorityClusterConfig{
				ClusterID: cid, Mode: tc.mode, Authorities: pubs,
			}); !errors.Is(err, ErrV3AuthorityClusterExists) {
				t.Fatalf("expected ErrV3AuthorityClusterExists, got %v", err)
			}

			// Minority signers (including active view leader) MUST fail fail-closed with ErrInsufficientQuorum.
			if _, err := logMgr.AnchorCheckpoint(cid, nex.CheckpointPayload{
				Domain: nex.CheckpointGoal,
				Entries: []nex.StateRootEntry{
					{Domain: nex.CheckpointGoal, ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, "goal-min"), Head: nex.Hash("h0")},
				},
				SummaryHash: nex.Hash("sum-min"),
			}, pickV3SignersWithLeader(st, pubs, allSigners, tc.wantQuorum-1), baseTS); !errors.Is(err, nex.ErrInsufficientQuorum) {
				t.Fatalf("expected ErrInsufficientQuorum for minority signers, got %v", err)
			}

			// Quorum signers succeed and form hash-chained EpochCommit QCs.
			qSigners := pickV3SignersWithLeader(st, pubs, allSigners, tc.wantQuorum)
			cp1, err := logMgr.AnchorCheckpoint(cid, nex.CheckpointPayload{
				Domain: nex.CheckpointGoal,
				Entries: []nex.StateRootEntry{
					{Domain: nex.CheckpointGoal, ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, "goal-1"), Head: nex.Hash("head-1")},
				},
				SummaryHash: nex.Hash("sum-1"),
			}, qSigners, baseTS)
			if err != nil {
				t.Fatalf("AnchorCheckpoint(1): %v", err)
			}
			cp2, err := logMgr.AnchorCheckpoint(cid, nex.CheckpointPayload{
				Domain: nex.CheckpointProtocol,
				Entries: []nex.StateRootEntry{
					{Domain: nex.CheckpointProtocol, ObjectID: nex.AnchorObjectID(nex.CheckpointProtocol, "proto-1"), Head: nex.Hash("head-2")},
				},
				SummaryHash: nex.Hash("sum-2"),
			}, qSigners, baseTS.Add(time.Second))
			if err != nil {
				t.Fatalf("AnchorCheckpoint(2): %v", err)
			}
			if cp2.Commit.Height != 2 || cp2.Commit.PrevCommitHash != cp1.Commit.CommitHash {
				t.Fatalf("broken EpochCommit chain: cp2.Height=%d cp2.Prev=%s cp1.Commit=%s",
					cp2.Commit.Height, cp2.Commit.PrevCommitHash, cp1.Commit.CommitHash)
			}
			if err := logMgr.VerifyCluster(cid); err != nil {
				t.Fatalf("VerifyCluster: %v", err)
			}

			// Replicate onto a separate follower cluster sharing the exact ClusterID via ApplyCertifiedCheckpoint.
			followerMgr := NewV3AuthorityLogManager()
			followerID := cid
			if _, err := followerMgr.InitCluster(V3AuthorityClusterConfig{
				ClusterID:   followerID,
				Mode:        tc.mode,
				Authorities: pubs,
			}); err != nil {
				t.Fatalf("InitCluster(follower): %v", err)
			}
			if err := followerMgr.ApplyCertifiedCheckpoint(followerID, cp1); err != nil {
				t.Fatalf("ApplyCertifiedCheckpoint(1): %v", err)
			}
			if err := followerMgr.ApplyCertifiedCheckpoint(followerID, cp2); err != nil {
				t.Fatalf("ApplyCertifiedCheckpoint(2): %v", err)
			}
			fStatus, err := followerMgr.Status(followerID, true)
			if err != nil {
				t.Fatal(err)
			}
			pStatus, err := logMgr.Status(cid, true)
			if err != nil {
				t.Fatal(err)
			}
			if fStatus.StateRoot != pStatus.StateRoot || fStatus.HeadHash != pStatus.HeadHash || fStatus.Height != 2 {
				t.Fatalf("follower diverged: follower=(h=%d sr=%s hh=%s) primary=(h=%d sr=%s hh=%s)",
					fStatus.Height, fStatus.StateRoot, fStatus.HeadHash, pStatus.Height, pStatus.StateRoot, pStatus.HeadHash)
			}

			// Tampered checkpoint MUST fail ApplyCertifiedCheckpoint and VerifyEpochChain offline!
			badCP := cp2
			badCP.Payload.SummaryHash = nex.Hash("tampered-summary")
			if err := followerMgr.ApplyCertifiedCheckpoint(followerID, badCP); err == nil {
				t.Fatal("expected ApplyCertifiedCheckpoint to reject tampered payload")
			}
			commits, _ := logMgr.Commits(cid)
			set, _ := logMgr.AuthoritySet(cid)
			if err := VerifyEpochChain(set, commits); err != nil {
				t.Fatalf("VerifyEpochChain: %v", err)
			}
			tamperedCommits := append([]nex.EpochCommit(nil), commits...)
			tamperedCommits[1].StateRoot = nex.Hash("forged-state-root")
			if err := VerifyEpochChain(set, tamperedCommits); err == nil {
				t.Fatal("expected VerifyEpochChain to reject tampered StateRoot")
			}

			// Persistent reopen check via fresh V3AuthorityLogManager from disk.
			reopenedMgr := NewV3AuthorityLogManager()
			reopenedStatus, err := reopenedMgr.OpenOrReopenCluster(V3AuthorityClusterConfig{
				ClusterID:     cid,
				Mode:          tc.mode,
				Authorities:   pubs,
				Dir:           clusterDir,
				EncryptionKey: encKey,
			})
			if err != nil {
				t.Fatalf("OpenOrReopenCluster: %v", err)
			}
			if reopenedStatus.StateRoot != pStatus.StateRoot || reopenedStatus.CheckpointCount != 2 {
				t.Fatalf("reopened cluster mismatch: got=(cp=%d sr=%s) want=(cp=2 sr=%s)",
					reopenedStatus.CheckpointCount, reopenedStatus.StateRoot, pStatus.StateRoot)
			}
			if err := reopenedMgr.VerifyCluster(cid); err != nil {
				t.Fatalf("reopened VerifyCluster: %v", err)
			}
			_ = parties
		})
	}
}

func TestV3AuthorityLog_AnchorStreamingProtocolV3AndThresholdAccord(t *testing.T) {
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "wit1", "wit2")
	_ = convs

	// Initialize swarm-scoped persistent HotStuff BFT AuthorityCluster from swarm members' vaulted keys!
	st, err := mgr.InitSwarmAuthorityCluster(sid, "swarm-bft-anchor", nex.QuorumBFT, []string{RoleCoordinator, "w1", "wit1", "wit2"})
	if err != nil {
		t.Fatalf("InitSwarmAuthorityCluster: %v", err)
	}
	if st.Mode != nex.QuorumBFT || st.QuorumSize != 3 || !st.Persistent {
		t.Fatalf("unexpected swarm BFT cluster status: %+v", st)
	}

	ls, err := mgr.getLive(sid)
	if err != nil {
		t.Fatal(err)
	}
	coordID, coordPub, ok, _ := ls.vault.Identity(RoleCoordinator)
	if !ok {
		t.Fatal("missing coordinator identity")
	}
	w1ID, w1Pub, ok, _ := ls.vault.Identity("w1")
	if !ok {
		t.Fatal("missing w1 identity")
	}
	wit1ID, wit1Pub, ok, _ := ls.vault.Identity("wit1")
	if !ok {
		t.Fatal("missing wit1 identity")
	}
	wit2ID, wit2Pub, ok, _ := ls.vault.Identity("wit2")
	if !ok {
		t.Fatal("missing wit2 identity")
	}
	allAuthSigners := map[string]ed25519.PrivateKey{
		coordPub.ID(): coordID.Signing,
		w1Pub.ID():    w1ID.Signing,
		wit1Pub.ID():  wit1ID.Signing,
		wit2Pub.ID():  wit2ID.Signing,
	}
	signers := pickV3SignersWithLeader(st, []nex.Public{coordPub, w1Pub, wit1Pub, wit2Pub}, allAuthSigners, st.QuorumSize)

	baseTS := time.Date(2026, 12, 10, 1, 15, 0, 0, time.UTC)

	// Artifact 1: Sealed StreamingWorkReport (via StreamingReportSession).
	streamSess, err := NewStreamingReportSession(nil, w1ID, "t-v3-stream", 1)
	if err != nil {
		t.Fatalf("NewStreamingReportSession: %v", err)
	}
	if _, err := streamSess.AppendCheckpoint([]byte("chunk-1-alpha"), "checkpoint 1", baseTS); err != nil {
		t.Fatalf("AppendCheckpoint(1): %v", err)
	}
	if _, err := streamSess.AppendCheckpoint([]byte("chunk-2-beta"), "checkpoint 2", baseTS.Add(time.Second)); err != nil {
		t.Fatalf("AppendCheckpoint(2): %v", err)
	}
	sealedStream, err := streamSess.SealSigned("streaming report sealed")
	if err != nil {
		t.Fatalf("SealSigned: %v", err)
	}
	logMgr := mgr.V3AuthorityLogs()
	cpStream, err := logMgr.AnchorStreamingWorkReport("swarm-bft-anchor", w1Pub, sealedStream.Report, signers, baseTS.Add(2*time.Second))
	if err != nil {
		t.Fatalf("AnchorStreamingWorkReport: %v", err)
	}
	if err := logMgr.VerifyClusterAnchoredStreamingWorkReport("swarm-bft-anchor", w1Pub, sealedStream.Report, cpStream); err != nil {
		t.Fatalf("VerifyClusterAnchoredStreamingWorkReport: %v", err)
	}

	// Artifact 2: ProtocolV3Transcript with CausalSoDValidator enforcement.
	sodGraph := nex.NewEmptyCausalSoDGraph(nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: false,
	})
	for _, a := range []nex.ActorIdentity{
		{ID: w1Pub.ID(), PubKey: w1Pub.Signing, ModelFamily: "gemini", ConvID: "c-w1", ForkRootConvID: "c-w1"},
		{ID: wit1Pub.ID(), PubKey: wit1Pub.Signing, ModelFamily: "anthropic", ConvID: "c-wit1", ForkRootConvID: "c-wit1"},
		{ID: wit2Pub.ID(), PubKey: wit2Pub.Signing, ModelFamily: "openai", ConvID: "c-wit2", ForkRootConvID: "c-wit2"},
		{ID: coordPub.ID(), PubKey: coordPub.Signing, ModelFamily: "gemini", ConvID: "c-coord", ForkRootConvID: "c-coord", IsCoordinator: true},
	} {
		if err := sodGraph.RegisterActor(a); err != nil {
			t.Fatalf("RegisterActor: %v", err)
		}
	}
	if err := sodGraph.AddStage(nex.StageArtifactEvent{StageID: "stage_build", Generation: 1}); err != nil {
		t.Fatal(err)
	}
	if err := sodGraph.AddStage(nex.StageArtifactEvent{StageID: "stage_done", Generation: 1, ParentStageIDs: []string{"stage_build"}}); err != nil {
		t.Fatal(err)
	}
	protoSpec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   "proto-v3-auth-anchor",
		Nonce:        "n1",
		Purpose:      "Anchor verified v3 execution transcript",
		Participants: []nex.Public{w1Pub, wit1Pub, wit2Pub, coordPub},
		Stages: []nex.StageSpec{
			{
				ID:               "stage_build",
				Kind:             nex.StageKindWork,
				Entry:            true,
				AllowedWorkers:   []string{w1Pub.ID()},
				AllowedWitnesses: []string{wit1Pub.ID(), wit2Pub.ID()},
				AllowedDeciders:  []string{coordPub.ID()},
				Quorum: &nex.WitnessQuorum{
					RequiredM:                2,
					TotalN:                   2,
					RequiredFamilies:         2,
					RequireStrictCrossFamily: true,
				},
			},
			{
				ID:       "stage_done",
				Kind:     nex.StageKindTerminal,
				Terminal: true,
			},
		},
		Transitions: []nex.TransitionRule{
			{From: "stage_build", To: "stage_done", Condition: nex.TransitionOnAccepted},
		},
		ReviewPolicy: nex.GradedReviewPolicy{MaxAllowedMajor: 1, BlockOnCritical: true, MinAverageScore: 0.8},
		SoDValidator: nex.NewCausalSoDValidator(sodGraph),
	}
	specDigest, err := protoSpec.Digest()
	if err != nil {
		t.Fatalf("protoSpec.Digest: %v", err)
	}
	stReport, err := nex.SignStageReport(w1ID, nex.StageReport{
		ProtocolID:  protoSpec.ProtocolID,
		SpecDigest:  specDigest,
		StageID:     "stage_build",
		ModelFamily: "gemini",
		Digest:      sealedStream.SealedRootDigest,
		Summary:     "Build completed",
		SubmittedAt: 10,
	})
	if err != nil {
		t.Fatalf("SignStageReport: %v", err)
	}
	rev1, err := SignV3GradedReview(protoSpec, wit1ID, V3GradedReviewInput{
		StageID: "stage_build", TargetDigest: stReport.Digest, ModelFamily: "anthropic",
		Severity: nex.SeverityAdvisory, Approve: true, Score: 0.95, Assessment: "LGTM",
	})
	if err != nil {
		t.Fatalf("SignV3GradedReview(wit1): %v", err)
	}
	rev2, err := SignV3GradedReview(protoSpec, wit2ID, V3GradedReviewInput{
		StageID: "stage_build", TargetDigest: stReport.Digest, ModelFamily: "openai",
		Severity: nex.SeverityAdvisory, Approve: true, Score: 0.96, Assessment: "LGTM",
	})
	if err != nil {
		t.Fatalf("SignV3GradedReview(wit2): %v", err)
	}
	trDone, err := nex.SignStageTransition(coordID, nex.StageTransitionRecord{
		ProtocolID: protoSpec.ProtocolID,
		SpecDigest: specDigest,
		FromStage:  "stage_build",
		ToStage:    "stage_done",
		Condition:  nex.TransitionOnAccepted,
		Timestamp:  20,
	})
	if err != nil {
		t.Fatalf("SignStageTransition: %v", err)
	}
	transcript := nex.ProtocolV3Transcript{
		ProtocolID: protoSpec.ProtocolID,
		Stages: []nex.StageExecution{
			{StageID: "stage_build", Report: &stReport, Reviews: []nex.GradedReview{rev1, rev2}, Status: nex.QuorumAccepted},
			{StageID: "stage_done"},
		},
		Transitions: []nex.StageTransitionRecord{trDone},
	}
	cpProto, err := logMgr.AnchorProtocolV3Transcript("swarm-bft-anchor", protoSpec, transcript, signers, baseTS.Add(3*time.Second))
	if err != nil {
		t.Fatalf("AnchorProtocolV3Transcript: %v", err)
	}
	if err := logMgr.VerifyClusterAnchoredProtocolV3Transcript("swarm-bft-anchor", protoSpec, transcript, cpProto); err != nil {
		t.Fatalf("VerifyClusterAnchoredProtocolV3Transcript: %v", err)
	}

	// Artifact 3: TwoPhaseThresholdAccordBundle from swarm-integrated threshold_paillier Accord.
	if _, err := mgr.OpenAccord(OpenAccordRequest{
		SwarmID:       sid,
		CallerConvID:  coordConv,
		GateID:        "g_bft_anchor",
		Purpose:       "Anchor threshold Accord tally into BFT log",
		Privacy:       BallotPrivacyThresholdPaillier,
		Threshold:     2,
		ThresholdBits: 3072,
		Voters:        []string{"w1", "wit1", "wit2"},
		Options: []AccordOptionSpec{
			{ID: "opt_go", Title: "Approve release"},
			{ID: "opt_stop", Title: "Hold release"},
		},
	}); err != nil {
		t.Fatalf("OpenAccord: %v", err)
	}
	for _, member := range []string{"w1", "wit1", "wit2"} {
		if _, err := mgr.CastAccordBallot(CastBallotRequest{
			SwarmID: sid, CallerConvID: convs[member], GateID: "g_bft_anchor",
			OptionID: "opt_go", Rationale: "go for " + member,
		}); err != nil {
			t.Fatalf("CastAccordBallot(%s): %v", member, err)
		}
	}
	// Threshold Accord stays Open after voting until >= t authorities explicitly submit partials.
	if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["w1"], GateID: "g_bft_anchor",
	}); err != nil {
		t.Fatalf("ContributeAccordThresholdPartial(w1): %v", err)
	}
	if _, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{
		SwarmID: sid, CallerConvID: convs["wit1"], GateID: "g_bft_anchor",
	}); err != nil {
		t.Fatalf("ContributeAccordThresholdPartial(wit1): %v", err)
	}
	thBundle, err := mgr.V3Accords().ExportThresholdBundle(sid, "g_bft_anchor")
	if err != nil {
		t.Fatalf("ExportThresholdBundle: %v", err)
	}
	cpAccord, err := logMgr.AnchorTwoPhaseThresholdAccord("swarm-bft-anchor", thBundle, signers, baseTS.Add(4*time.Second))
	if err != nil {
		t.Fatalf("AnchorTwoPhaseThresholdAccord: %v", err)
	}
	if err := logMgr.VerifyClusterAnchoredTwoPhaseThresholdAccord("swarm-bft-anchor", thBundle, cpAccord); err != nil {
		t.Fatalf("VerifyClusterAnchoredTwoPhaseThresholdAccord: %v", err)
	}
	if err := logMgr.VerifyCluster("swarm-bft-anchor"); err != nil {
		t.Fatalf("VerifyCluster: %v", err)
	}

	// Verify ObjectHead lookups & pure offline helpers against standalone AuthoritySet.
	authSet, err := logMgr.AuthoritySet("swarm-bft-anchor")
	if err != nil {
		t.Fatal(err)
	}
	if h, ok, err := logMgr.ObjectHead("swarm-bft-anchor", nex.CheckpointAccord, thBundle.Accord.Spec.AccordID); err != nil || !ok || h == "" {
		t.Fatalf("ObjectHead(CheckpointAccord): ok=%v h=%q err=%v", ok, h, err)
	}
	if err := VerifyAnchoredStreamingWorkReport(authSet, w1Pub, sealedStream.Report, cpStream); err != nil {
		t.Fatalf("standalone VerifyAnchoredStreamingWorkReport: %v", err)
	}
	if err := VerifyAnchoredProtocolV3Transcript(authSet, protoSpec, transcript, cpProto); err != nil {
		t.Fatalf("standalone VerifyAnchoredProtocolV3Transcript: %v", err)
	}
	if err := VerifyAnchoredTwoPhaseThresholdAccord(authSet, thBundle, cpAccord); err != nil {
		t.Fatalf("standalone VerifyAnchoredTwoPhaseThresholdAccord: %v", err)
	}

	// Adversarial check: tampered streaming summary or threshold tally MUST fail VerifyAnchored* offline!
	badReport := sealedStream.Report.Clone()
	badReport.FinalSummary = "tampered summary"
	if err := VerifyAnchoredStreamingWorkReport(authSet, w1Pub, badReport, cpStream); err == nil {
		t.Fatal("expected VerifyAnchoredStreamingWorkReport to fail on tampered report")
	}
	badBundle := thBundle
	badTally := *thBundle.ThresholdTally
	badTally.WinningOptionID = "opt_stop"
	badBundle.ThresholdTally = &badTally
	if err := VerifyAnchoredTwoPhaseThresholdAccord(authSet, badBundle, cpAccord); err == nil {
		t.Fatal("expected VerifyAnchoredTwoPhaseThresholdAccord to fail on tampered tally")
	}
}

func TestV3AuthorityLog_ViewChangeEquivocationDetectorAndConcurrentRace(t *testing.T) {
	parties, pubs, allSigners := newV3AuthParties(t, 4)
	logMgr := NewV3AuthorityLogManager()
	ts := time.Date(2026, 12, 10, 1, 30, 0, 0, time.UTC)

	// Two replicas of the SAME ClusterID hosted on separate V3AuthorityLogManagers for view-change failover.
	logMgrB := NewV3AuthorityLogManager()
	sharedCID := "bft-equiv-shared"
	if _, err := logMgr.InitCluster(V3AuthorityClusterConfig{
		ClusterID:   sharedCID,
		Mode:        nex.QuorumBFT,
		Authorities: pubs,
	}); err != nil {
		t.Fatalf("InitCluster(A): %v", err)
	}
	if _, err := logMgrB.InitCluster(V3AuthorityClusterConfig{
		ClusterID:   sharedCID,
		Mode:        nex.QuorumBFT,
		Authorities: pubs,
	}); err != nil {
		t.Fatalf("InitCluster(B): %v", err)
	}

	signersA := make(map[string]*nex.AuthoritySigner, 4)
	signersB := make(map[string]*nex.AuthoritySigner, 4)
	for _, p := range parties {
		sA, err := logMgr.NewAuthoritySigner(sharedCID, p.id)
		if err != nil {
			t.Fatalf("NewAuthoritySigner(A): %v", err)
		}
		sB, err := logMgrB.NewAuthoritySigner(sharedCID, p.id)
		if err != nil {
			t.Fatalf("NewAuthoritySigner(B): %v", err)
		}
		signersA[sA.AuthorityID()] = sA
		signersB[sB.AuthorityID()] = sB
	}

	// 1. HotStuff view-0 Prepare + Commit -> View-1 quorum failover preserves LockedQC.
	tmplA, err := logMgr.NextProposal(sharedCID, nex.Hash("state-A"), nex.Hash("payload-A"), ts)
	if err != nil {
		t.Fatalf("NextProposal(A): %v", err)
	}
	propA, err := signersA[tmplA.ProposerID].SignProposal(tmplA)
	if err != nil {
		t.Fatalf("SignProposal(A): %v", err)
	}
	if err := logMgr.SubmitProposal(sharedCID, propA); err != nil {
		t.Fatalf("SubmitProposal(A): %v", err)
	}
	for i := 0; i < 3; i++ {
		pv, err := signersA[pubs[i].ID()].VotePrepare(propA)
		if err != nil {
			t.Fatalf("VotePrepare: %v", err)
		}
		if _, err := logMgr.SubmitVote(sharedCID, pv); err != nil {
			t.Fatalf("SubmitVote(prepare): %v", err)
		}
	}
	prepQC, ok, err := logMgr.PendingPrepareQC(sharedCID)
	if err != nil || !ok {
		t.Fatalf("PendingPrepareQC: ok=%v err=%v", ok, err)
	}
	var commitA *nex.EpochCommit
	for i := 0; i < 3; i++ {
		cv, err := signersA[pubs[i].ID()].VoteCommit(prepQC)
		if err != nil {
			t.Fatalf("VoteCommit: %v", err)
		}
		commitA, err = logMgr.SubmitVote(sharedCID, cv)
		if err != nil {
			t.Fatalf("SubmitVote(commit): %v", err)
		}
	}
	if commitA == nil {
		t.Fatal("expected commitA")
	}

	// Quorum ViewChange to view 1 on replica B (which has locked PrepareQC via signersA).
	vcVotes := make([]nex.ViewChangeVote, 0, 3)
	for i := 0; i < 3; i++ {
		vc, err := signersA[pubs[i].ID()].SignViewChange(1)
		if err != nil {
			t.Fatalf("SignViewChange: %v", err)
		}
		vcVotes = append(vcVotes, vc)
	}
	if _, err := logMgrB.AdvanceViewWithQuorum(sharedCID, 1, vcVotes); err != nil {
		t.Fatalf("AdvanceViewWithQuorum(B): %v", err)
	}
	// Conflicting proposal in view 1 MUST fail SafeNode lock.
	if _, err := logMgrB.NextProposal(sharedCID, nex.Hash("state-conflict"), nex.Hash("payload-conflict"), ts.Add(time.Second)); !errors.Is(err, nex.ErrSafetyLockViolation) {
		t.Fatalf("expected ErrSafetyLockViolation on B, got %v", err)
	}
	lockedTmpl, err := logMgrB.NextLockedProposal(sharedCID)
	if err != nil {
		t.Fatalf("NextLockedProposal(B): %v", err)
	}
	lockedProp, err := signersB[lockedTmpl.ProposerID].SignProposal(lockedTmpl)
	if err != nil {
		t.Fatalf("SignProposal(locked): %v", err)
	}
	if err := logMgrB.SubmitProposal(sharedCID, lockedProp); err != nil {
		t.Fatalf("SubmitProposal(locked): %v", err)
	}

	// 2. Equivocation detection: same-view conflicting proposals by view-0 leader!
	cEquiv := "bft-equiv-detector"
	stEquiv, err := logMgr.InitCluster(V3AuthorityClusterConfig{
		ClusterID: cEquiv, Mode: nex.QuorumBFT, Authorities: pubs,
	})
	if err != nil {
		t.Fatal(err)
	}
	tmplX, err := logMgr.NextProposal(cEquiv, nex.Hash("state-X"), nex.Hash("payload-X"), ts.Add(2*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	var leaderParty nex.Identity
	for _, p := range parties {
		if p.pub.ID() == stEquiv.Leader.ID {
			leaderParty = p.id
			break
		}
	}
	sEquiv1, err := logMgr.NewAuthoritySigner(cEquiv, leaderParty)
	if err != nil {
		t.Fatal(err)
	}
	sEquiv2, err := logMgr.NewAuthoritySigner(cEquiv, leaderParty)
	if err != nil {
		t.Fatal(err)
	}
	propX, err := sEquiv1.SignProposal(tmplX)
	if err != nil {
		t.Fatal(err)
	}
	tmplY := tmplX
	tmplY.StateRoot = nex.Hash("state-Y")
	tmplY.PayloadHash = nex.Hash("payload-Y")
	propY, err := sEquiv2.SignProposal(tmplY)
	if err != nil {
		t.Fatal(err)
	}
	if err := logMgr.SubmitProposal(cEquiv, propX); err != nil {
		t.Fatalf("SubmitProposal(propX): %v", err)
	}
	if err := logMgr.SubmitProposal(cEquiv, propY); !errors.Is(err, nex.ErrEquivocation) {
		t.Fatalf("expected ErrEquivocation on conflicting same-view proposal, got %v", err)
	}
	evs, err := logMgr.Equivocations(cEquiv)
	if err != nil || len(evs) == 0 {
		t.Fatalf("expected recorded EquivocationEvidence, got len=%d err=%v", len(evs), err)
	}
	if err := logMgr.VerifyClusterEquivocation(cEquiv, evs[0]); err != nil {
		t.Fatalf("VerifyClusterEquivocation: %v", err)
	}

	// Conflicting same-height EpochCommits (forked commit detection across two instances with same ClusterID).
	forkMgrA := NewV3AuthorityLogManager()
	forkMgrB := NewV3AuthorityLogManager()
	cFork := "bft-fork-commits"
	stForkA, err := forkMgrA.InitCluster(V3AuthorityClusterConfig{
		ClusterID: cFork, Mode: nex.QuorumMajority, Authorities: pubs,
	})
	if err != nil {
		t.Fatal(err)
	}
	stForkB, err := forkMgrB.InitCluster(V3AuthorityClusterConfig{
		ClusterID: cFork, Mode: nex.QuorumMajority, Authorities: pubs,
	})
	if err != nil {
		t.Fatal(err)
	}
	forkA, err := forkMgrA.CommitWithSigners(cFork, pickV3SignersWithLeader(stForkA, pubs, allSigners, 3), nex.Hash("fork-s1"), nex.Hash("fork-p1"), ts)
	if err != nil {
		t.Fatal(err)
	}
	forkB, err := forkMgrB.CommitWithSigners(cFork, pickV3SignersWithLeader(stForkB, pubs, allSigners, 3), nex.Hash("fork-s2"), nex.Hash("fork-p2"), ts.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	forkEvs, err := forkMgrA.DetectConflictingCommits(cFork, forkA, forkB)
	if err != nil || len(forkEvs) == 0 {
		t.Fatalf("expected DetectConflictingCommits to yield overlapping equivocators, got len=%d err=%v", len(forkEvs), err)
	}
	for _, ev := range forkEvs {
		if err := forkMgrA.VerifyClusterEquivocation(cFork, ev); err != nil {
			t.Fatalf("VerifyClusterEquivocation(fork): %v", err)
		}
	}

	// 3. Concurrent multi-goroutine race test across AnchorCheckpoint, Status, VerifyCluster, and Equivocations.
	cRace := "raft-concurrent-race"
	stRace, err := logMgr.InitCluster(V3AuthorityClusterConfig{
		ClusterID: cRace, Mode: nex.QuorumMajority, Authorities: pubs,
	})
	if err != nil {
		t.Fatal(err)
	}
	qSigners := pickV3SignersWithLeader(stRace, pubs, allSigners, 3)
	var wg sync.WaitGroup
	errCh := make(chan error, 40)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for step := 0; step < 3; step++ {
				if _, aErr := logMgr.AnchorCheckpoint(cRace, nex.CheckpointPayload{
					Domain: nex.CheckpointGoal,
					Entries: []nex.StateRootEntry{
						{
							Domain:   nex.CheckpointGoal,
							ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, nex.Hash(idx)),
							Head:     nex.Hash(step + 1),
						},
					},
					SummaryHash: nex.Hash(idx*10 + step),
				}, qSigners, time.Time{}); aErr != nil {
					errCh <- aErr
					return
				}
				if _, sErr := logMgr.Status(cRace, true); sErr != nil {
					errCh <- sErr
					return
				}
				if vErr := logMgr.VerifyCluster(cRace); vErr != nil {
					errCh <- vErr
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		t.Fatalf("concurrent V3AuthorityLogManager error: %v", rErr)
	}
	finalSt, err := logMgr.Status(cRace, true)
	if err != nil {
		t.Fatal(err)
	}
	if finalSt.CheckpointCount != 24 || finalSt.Height != 24 {
		t.Fatalf("expected 24 chained checkpoints after concurrent test, got cp=%d height=%d", finalSt.CheckpointCount, finalSt.Height)
	}
}

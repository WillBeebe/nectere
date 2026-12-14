package swarm

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func newV3AuthParties(t *testing.T, n int) ([]nex.Identity, []nex.Public, map[string]ed25519.PrivateKey) {
	t.Helper()
	ids, pubs := v3TestNewIdentities(t, n)
	signers := make(map[string]ed25519.PrivateKey, n)
	for i, p := range pubs {
		signers[p.ID()] = ids[i].Signing
	}
	return ids, pubs, signers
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
		if id := p.ID(); out[id] == nil {
			out[id] = all[id]
		}
	}
	return out
}

func v3TestCheckpointPayload(domain nex.CheckpointDomain, obj, head, sum string) nex.CheckpointPayload {
	return nex.CheckpointPayload{
		Domain:      domain,
		Entries:     []nex.StateRootEntry{{Domain: domain, ObjectID: nex.AnchorObjectID(domain, obj), Head: nex.Hash(head)}},
		SummaryHash: nex.Hash(sum),
	}
}

func TestV3AuthorityLog_RaftAndHotStuffQuorumsAndPersistence(t *testing.T) {
	t.Parallel()
	encKey := make([]byte, 32)
	_, err := rand.Read(encKey)
	noErr(t, err, "rand.Read")
	baseTS := time.Date(2026, 12, 10, 1, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name                   string
		mode                   nex.QuorumMode
		n, wantQuorum, wantFlt int
	}{
		{"Raft3", nex.QuorumMajority, 3, 2, 1}, {"Raft5", nex.QuorumMajority, 5, 3, 2},
		{"HotStuff4", nex.QuorumBFT, 4, 3, 1}, {"HotStuff7", nex.QuorumBFT, 7, 5, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, pubs, allSigners := newV3AuthParties(t, tc.n)
			clusterDir, cid, logMgr := filepath.Join(t.TempDir(), tc.name), "cluster-"+tc.name, NewV3AuthorityLogManager()

			st, err := logMgr.InitCluster(V3AuthorityClusterConfig{ClusterID: cid, Mode: tc.mode, Authorities: pubs, Dir: clusterDir, EncryptionKey: encKey})
			noErr(t, err, "InitCluster")
			wantTrue(t, st.QuorumSize == tc.wantQuorum && st.MaxFaults == tc.wantFlt && st.Persistent, "unexpected cluster status: %+v", st)
			wantTrue(t, errors.Is(drop(logMgr.InitCluster(V3AuthorityClusterConfig{ClusterID: cid, Mode: tc.mode, Authorities: pubs})), ErrV3AuthorityClusterExists), "expected ErrV3AuthorityClusterExists")
			wantTrue(t, errors.Is(drop(logMgr.AnchorCheckpoint(cid, v3TestCheckpointPayload(nex.CheckpointGoal, "goal-min", "h0", "sum-min"), pickV3SignersWithLeader(st, pubs, allSigners, tc.wantQuorum-1), baseTS)), nex.ErrInsufficientQuorum), "expected ErrInsufficientQuorum")

			qSigners := pickV3SignersWithLeader(st, pubs, allSigners, tc.wantQuorum)
			cp1, err := logMgr.AnchorCheckpoint(cid, v3TestCheckpointPayload(nex.CheckpointGoal, "goal-1", "head-1", "sum-1"), qSigners, baseTS)
			noErr(t, err, "AnchorCheckpoint(1)")
			cp2, err := logMgr.AnchorCheckpoint(cid, v3TestCheckpointPayload(nex.CheckpointProtocol, "proto-1", "head-2", "sum-2"), qSigners, baseTS.Add(time.Second))
			noErr(t, err, "AnchorCheckpoint(2)")
			wantTrue(t, cp2.Commit.Height == 2 && cp2.Commit.PrevCommitHash == cp1.Commit.CommitHash, "broken EpochCommit chain")
			noErr(t, logMgr.VerifyCluster(cid), "VerifyCluster")

			followerMgr := NewV3AuthorityLogManager()
			noErr(t, drop(followerMgr.InitCluster(V3AuthorityClusterConfig{ClusterID: cid, Mode: tc.mode, Authorities: pubs})), "follower InitCluster")
			for _, cp := range []nex.CertifiedCheckpoint{cp1, cp2} {
				noErr(t, followerMgr.ApplyCertifiedCheckpoint(cid, cp), "ApplyCertifiedCheckpoint")
			}
			fStatus, _ := followerMgr.Status(cid, true)
			pStatus, _ := logMgr.Status(cid, true)
			wantTrue(t, fStatus.StateRoot == pStatus.StateRoot && fStatus.HeadHash == pStatus.HeadHash && fStatus.Height == 2, "follower diverged: f=%+v p=%+v", fStatus, pStatus)

			badCP := cp2
			badCP.Payload.SummaryHash = nex.Hash("tampered-summary")
			wantErr(t, followerMgr.ApplyCertifiedCheckpoint(cid, badCP))
			commits, _ := logMgr.Commits(cid)
			set, _ := logMgr.AuthoritySet(cid)
			noErr(t, VerifyEpochChain(set, commits), "VerifyEpochChain")
			tamperedCommits := slices.Clone(commits)
			tamperedCommits[1].StateRoot = nex.Hash("forged-state-root")
			wantErr(t, VerifyEpochChain(set, tamperedCommits))

			reopenedMgr := NewV3AuthorityLogManager()
			reopenedStatus, err := reopenedMgr.OpenOrReopenCluster(V3AuthorityClusterConfig{ClusterID: cid, Mode: tc.mode, Authorities: pubs, Dir: clusterDir, EncryptionKey: encKey})
			noErr(t, err, "OpenOrReopenCluster")
			wantTrue(t, reopenedStatus.StateRoot == pStatus.StateRoot && reopenedStatus.CheckpointCount == 2, "reopened mismatch: %+v vs %+v", reopenedStatus, pStatus)
			noErr(t, reopenedMgr.VerifyCluster(cid), "reopened VerifyCluster")
		})
	}
}

func TestV3AuthorityLog_AnchorStreamingProtocolV3AndThresholdAccord(t *testing.T) {
	t.Parallel()
	mgr, _, sid, coordConv, convs := setupAccordTestSwarm(t, "w1", "wit1", "wit2")
	st, err := mgr.InitSwarmAuthorityCluster(sid, "swarm-bft-anchor", nex.QuorumBFT, []string{RoleCoordinator, "w1", "wit1", "wit2"})
	noErr(t, err, "InitSwarmAuthorityCluster")
	wantTrue(t, st.Mode == nex.QuorumBFT && st.QuorumSize == 3 && st.Persistent, "unexpected BFT status: %+v", st)

	ls, err := mgr.getLive(sid)
	noErr(t, err, "getLive")
	ids, pubs, allSigners := make(map[string]nex.Identity), make(map[string]nex.Public), make(map[string]ed25519.PrivateKey)
	var pubSlice []nex.Public
	for _, name := range []string{RoleCoordinator, "w1", "wit1", "wit2"} {
		id, pub, ok, _ := ls.vault.Identity(name)
		wantTrue(t, ok, "missing identity for %s", name)
		ids[name], pubs[name], allSigners[pub.ID()] = id, pub, id.Signing
		pubSlice = append(pubSlice, pub)
	}
	signers := pickV3SignersWithLeader(st, pubSlice, allSigners, st.QuorumSize)
	baseTS := time.Date(2026, 12, 10, 1, 15, 0, 0, time.UTC)

	streamSess, err := NewStreamingReportSession(nil, ids["w1"], "t-v3-stream", 1)
	noErr(t, err, "NewStreamingReportSession")
	for i, c := range []string{"chunk-1-alpha", "chunk-2-beta"} {
		noErr(t, drop(streamSess.AppendCheckpoint([]byte(c), c, baseTS.Add(time.Duration(i)*time.Second))), "AppendCheckpoint")
	}
	sealedStream, err := streamSess.SealSigned("streaming report sealed")
	noErr(t, err, "SealSigned")
	logMgr := mgr.V3AuthorityLogs()
	cpStream, err := logMgr.AnchorStreamingWorkReport("swarm-bft-anchor", pubs["w1"], sealedStream.Report, signers, baseTS.Add(2*time.Second))
	noErr(t, err, "AnchorStreamingWorkReport")
	noErr(t, logMgr.VerifyClusterAnchoredStreamingWorkReport("swarm-bft-anchor", pubs["w1"], sealedStream.Report, cpStream), "VerifyClusterAnchoredStreamingWorkReport")

	sodGraph := nex.NewEmptyCausalSoDGraph(nex.CausalSoDPolicy{})
	for _, a := range []nex.ActorIdentity{
		{ID: pubs["w1"].ID(), PubKey: pubs["w1"].Signing, ModelFamily: "gemini", ConvID: "c-w1", ForkRootConvID: "c-w1"},
		{ID: pubs["wit1"].ID(), PubKey: pubs["wit1"].Signing, ModelFamily: "anthropic", ConvID: "c-wit1", ForkRootConvID: "c-wit1"},
		{ID: pubs["wit2"].ID(), PubKey: pubs["wit2"].Signing, ModelFamily: "openai", ConvID: "c-wit2", ForkRootConvID: "c-wit2"},
		{ID: pubs[RoleCoordinator].ID(), PubKey: pubs[RoleCoordinator].Signing, ModelFamily: "gemini", ConvID: "c-coord", ForkRootConvID: "c-coord", IsCoordinator: true},
	} {
		noErr(t, sodGraph.RegisterActor(a), "RegisterActor")
	}
	noErr(t, sodGraph.AddStage(nex.StageArtifactEvent{StageID: "stage_build", Generation: 1}), "AddStage(build)")
	noErr(t, sodGraph.AddStage(nex.StageArtifactEvent{StageID: "stage_done", Generation: 1, ParentStageIDs: []string{"stage_build"}}), "AddStage(done)")
	protoSpec := v3TestSpec("proto-v3-auth-anchor", "n1", "Anchor v3 transcript", pubSlice, []nex.StageSpec{
		{ID: "stage_build", Kind: nex.StageKindWork, Entry: true, AllowedWorkers: []string{pubs["w1"].ID()}, AllowedWitnesses: []string{pubs["wit1"].ID(), pubs["wit2"].ID()}, AllowedDeciders: []string{pubs[RoleCoordinator].ID()}, Quorum: &nex.WitnessQuorum{RequiredM: 2, TotalN: 2, RequiredFamilies: 2, RequireStrictCrossFamily: true}},
		{ID: "stage_done", Kind: nex.StageKindTerminal, Terminal: true},
	}, []nex.TransitionRule{{From: "stage_build", To: "stage_done", Condition: nex.TransitionOnAccepted}},
		nex.GradedReviewPolicy{MaxAllowedMajor: 1, BlockOnCritical: true, MinAverageScore: 0.8}, nex.NewCausalSoDValidator(sodGraph))
	specDigest, _ := protoSpec.Digest()
	stReport, _ := nex.SignStageReport(ids["w1"], nex.StageReport{ProtocolID: protoSpec.ProtocolID, SpecDigest: specDigest, StageID: "stage_build", ModelFamily: "gemini", Digest: sealedStream.SealedRootDigest, Summary: "Build completed", SubmittedAt: 10})
	rev1 := v3TestSignedGradedReview(t, protoSpec, ids["wit1"], "stage_build", stReport.Digest, "anthropic", nex.SeverityAdvisory, true, 0.95, "LGTM")
	rev2 := v3TestSignedGradedReview(t, protoSpec, ids["wit2"], "stage_build", stReport.Digest, "openai", nex.SeverityAdvisory, true, 0.96, "LGTM")
	trDone, _ := nex.SignStageTransition(ids[RoleCoordinator], nex.StageTransitionRecord{ProtocolID: protoSpec.ProtocolID, SpecDigest: specDigest, FromStage: "stage_build", ToStage: "stage_done", Condition: nex.TransitionOnAccepted, Timestamp: 20})
	transcript := nex.ProtocolV3Transcript{
		ProtocolID:  protoSpec.ProtocolID,
		Stages:      []nex.StageExecution{{StageID: "stage_build", Report: &stReport, Reviews: []nex.GradedReview{rev1, rev2}, Status: nex.QuorumAccepted}, {StageID: "stage_done"}},
		Transitions: []nex.StageTransitionRecord{trDone},
	}
	cpProto, err := logMgr.AnchorProtocolV3Transcript("swarm-bft-anchor", protoSpec, transcript, signers, baseTS.Add(3*time.Second))
	noErr(t, err, "AnchorProtocolV3Transcript")
	noErr(t, logMgr.VerifyClusterAnchoredProtocolV3Transcript("swarm-bft-anchor", protoSpec, transcript, cpProto), "VerifyClusterAnchoredProtocolV3Transcript")

	if testing.Short() {
		t.Log("Live crypto suite covers threshold anchor and tamper checks")
		return
	}

	openTestThresholdAccordShared(t, mgr, OpenAccordRequest{
		SwarmID: sid, CallerConvID: coordConv, GateID: "g_bft_anchor", Purpose: "Anchor threshold Accord",
		Privacy: BallotPrivacyThresholdPaillier, Threshold: 2, ThresholdBits: 3072, Voters: []string{"w1", "wit1", "wit2"},
		Options: []AccordOptionSpec{{ID: "opt_go", Title: "Approve"}, {ID: "opt_stop", Title: "Hold"}},
	}, []string{"w1", "wit1", "wit2"})
	for _, member := range []string{"w1", "wit1", "wit2"} {
		noErr(t, drop(mgr.CastAccordBallot(CastBallotRequest{SwarmID: sid, CallerConvID: convs[member], GateID: "g_bft_anchor", OptionID: "opt_go", Rationale: "go " + member})), "CastAccordBallot", member)
	}
	for _, member := range []string{"w1", "wit1"} {
		_, _, err := mgr.ContributeAccordThresholdPartial(ContributeThresholdPartialRequest{SwarmID: sid, CallerConvID: convs[member], GateID: "g_bft_anchor"})
		noErr(t, err, "ContributeAccordThresholdPartial", member)
	}
	thBundle, err := mgr.V3Accords().ExportThresholdBundle(sid, "g_bft_anchor")
	noErr(t, err, "ExportThresholdBundle")
	cpAccord, err := logMgr.AnchorTwoPhaseThresholdAccord("swarm-bft-anchor", thBundle, signers, baseTS.Add(4*time.Second))
	noErr(t, err, "AnchorTwoPhaseThresholdAccord")
	noErr(t, logMgr.VerifyClusterAnchoredTwoPhaseThresholdAccord("swarm-bft-anchor", thBundle, cpAccord), "VerifyClusterAnchoredTwoPhaseThresholdAccord")
	noErr(t, logMgr.VerifyCluster("swarm-bft-anchor"), "VerifyCluster")

	authSet, _ := logMgr.AuthoritySet("swarm-bft-anchor")
	h, ok, err := logMgr.ObjectHead("swarm-bft-anchor", nex.CheckpointAccord, thBundle.Accord.Spec.AccordID)
	wantTrue(t, err == nil && ok && h != "", "ObjectHead: ok=%v h=%q err=%v", ok, h, err)
	noErr(t, VerifyAnchoredStreamingWorkReport(authSet, pubs["w1"], sealedStream.Report, cpStream), "VerifyAnchoredStreamingWorkReport")
	noErr(t, VerifyAnchoredProtocolV3Transcript(authSet, protoSpec, transcript, cpProto), "VerifyAnchoredProtocolV3Transcript")
	noErr(t, VerifyAnchoredTwoPhaseThresholdAccord(authSet, thBundle, cpAccord), "VerifyAnchoredTwoPhaseThresholdAccord")

	badReport := sealedStream.Report.Clone()
	badReport.FinalSummary = "tampered summary"
	wantErr(t, VerifyAnchoredStreamingWorkReport(authSet, pubs["w1"], badReport, cpStream))
	badBundle, badTally := thBundle, *thBundle.ThresholdTally
	badTally.WinningOptionID = "opt_stop"
	badBundle.ThresholdTally = &badTally
	wantErr(t, VerifyAnchoredTwoPhaseThresholdAccord(authSet, badBundle, cpAccord))
}

func TestV3AuthorityLog_ViewChangeEquivocationDetectorAndConcurrentRace(t *testing.T) {
	t.Parallel()
	parties, pubs, allSigners := newV3AuthParties(t, 4)
	logMgr, logMgrB := NewV3AuthorityLogManager(), NewV3AuthorityLogManager()
	ts, sharedCID := time.Date(2026, 12, 10, 1, 30, 0, 0, time.UTC), "bft-equiv-shared"

	signersA, signersB := make(map[string]*nex.AuthoritySigner, 4), make(map[string]*nex.AuthoritySigner, 4)
	for _, lm := range []*V3AuthorityLogManager{logMgr, logMgrB} {
		noErr(t, drop(lm.InitCluster(V3AuthorityClusterConfig{ClusterID: sharedCID, Mode: nex.QuorumBFT, Authorities: pubs})), "InitCluster")
	}
	for i, id := range parties {
		sA, _ := logMgr.NewAuthoritySigner(sharedCID, id)
		sB, _ := logMgrB.NewAuthoritySigner(sharedCID, id)
		signersA[pubs[i].ID()], signersB[pubs[i].ID()] = sA, sB
	}

	tmplA, err := logMgr.NextProposal(sharedCID, nex.Hash("state-A"), nex.Hash("payload-A"), ts)
	noErr(t, err, "NextProposal")
	propA, err := signersA[tmplA.ProposerID].SignProposal(tmplA)
	noErr(t, err, "SignProposal")
	noErr(t, logMgr.SubmitProposal(sharedCID, propA), "SubmitProposal")
	for i := range 3 {
		pv, _ := signersA[pubs[i].ID()].VotePrepare(propA)
		noErr(t, drop(logMgr.SubmitVote(sharedCID, pv)), "VotePrepare")
	}
	prepQC, ok, err := logMgr.PendingPrepareQC(sharedCID)
	wantTrue(t, err == nil && ok, "PendingPrepareQC: ok=%v err=%v", ok, err)
	var commitA *nex.EpochCommit
	for i := range 3 {
		cv, _ := signersA[pubs[i].ID()].VoteCommit(prepQC)
		commitA, err = logMgr.SubmitVote(sharedCID, cv)
		noErr(t, err, "VoteCommit")
	}
	wantTrue(t, commitA != nil, "expected commitA")

	vcVotes := make([]nex.ViewChangeVote, 3)
	for i := range 3 {
		vcVotes[i], _ = signersA[pubs[i].ID()].SignViewChange(1)
	}
	noErr(t, drop(logMgrB.AdvanceViewWithQuorum(sharedCID, 1, vcVotes)), "AdvanceViewWithQuorum")
	wantTrue(t, errors.Is(drop(logMgrB.NextProposal(sharedCID, nex.Hash("state-conflict"), nex.Hash("payload-conflict"), ts.Add(time.Second))), nex.ErrSafetyLockViolation), "expected ErrSafetyLockViolation")
	lockedTmpl, _ := logMgrB.NextLockedProposal(sharedCID)
	lockedProp, _ := signersB[lockedTmpl.ProposerID].SignProposal(lockedTmpl)
	noErr(t, logMgrB.SubmitProposal(sharedCID, lockedProp), "SubmitProposal(locked)")

	cEquiv := "bft-equiv-detector"
	stEquiv, _ := logMgr.InitCluster(V3AuthorityClusterConfig{ClusterID: cEquiv, Mode: nex.QuorumBFT, Authorities: pubs})
	tmplX, _ := logMgr.NextProposal(cEquiv, nex.Hash("state-X"), nex.Hash("payload-X"), ts.Add(2*time.Second))
	var leaderParty nex.Identity
	for i, p := range pubs {
		if p.ID() == stEquiv.Leader.ID {
			leaderParty = parties[i]
			break
		}
	}
	sEquiv1, _ := logMgr.NewAuthoritySigner(cEquiv, leaderParty)
	sEquiv2, _ := logMgr.NewAuthoritySigner(cEquiv, leaderParty)
	propX, _ := sEquiv1.SignProposal(tmplX)
	tmplY := tmplX
	tmplY.StateRoot, tmplY.PayloadHash = nex.Hash("state-Y"), nex.Hash("payload-Y")
	propY, _ := sEquiv2.SignProposal(tmplY)
	noErr(t, logMgr.SubmitProposal(cEquiv, propX), "SubmitProposal(propX)")
	wantTrue(t, errors.Is(logMgr.SubmitProposal(cEquiv, propY), nex.ErrEquivocation), "expected ErrEquivocation")
	evs, err := logMgr.Equivocations(cEquiv)
	wantTrue(t, err == nil && len(evs) > 0, "expected EquivocationEvidence: len=%d err=%v", len(evs), err)
	noErr(t, logMgr.VerifyClusterEquivocation(cEquiv, evs[0]), "VerifyClusterEquivocation")

	forkMgrA, forkMgrB, cFork := NewV3AuthorityLogManager(), NewV3AuthorityLogManager(), "bft-fork-commits"
	stForkA, _ := forkMgrA.InitCluster(V3AuthorityClusterConfig{ClusterID: cFork, Mode: nex.QuorumMajority, Authorities: pubs})
	stForkB, _ := forkMgrB.InitCluster(V3AuthorityClusterConfig{ClusterID: cFork, Mode: nex.QuorumMajority, Authorities: pubs})
	forkA, _ := forkMgrA.CommitWithSigners(cFork, pickV3SignersWithLeader(stForkA, pubs, allSigners, 3), nex.Hash("fork-s1"), nex.Hash("fork-p1"), ts)
	forkB, _ := forkMgrB.CommitWithSigners(cFork, pickV3SignersWithLeader(stForkB, pubs, allSigners, 3), nex.Hash("fork-s2"), nex.Hash("fork-p2"), ts.Add(time.Second))
	forkEvs, err := forkMgrA.DetectConflictingCommits(cFork, forkA, forkB)
	wantTrue(t, err == nil && len(forkEvs) > 0, "expected DetectConflictingCommits: len=%d err=%v", len(forkEvs), err)
	for _, ev := range forkEvs {
		noErr(t, forkMgrA.VerifyClusterEquivocation(cFork, ev), "VerifyClusterEquivocation(fork)")
	}

	cRace := "raft-concurrent-race"
	stRace, _ := logMgr.InitCluster(V3AuthorityClusterConfig{ClusterID: cRace, Mode: nex.QuorumMajority, Authorities: pubs})
	qSigners := pickV3SignersWithLeader(stRace, pubs, allSigners, 3)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for step := range 3 {
				if _, err := logMgr.AnchorCheckpoint(cRace, nex.CheckpointPayload{
					Domain:      nex.CheckpointGoal,
					Entries:     []nex.StateRootEntry{{Domain: nex.CheckpointGoal, ObjectID: nex.AnchorObjectID(nex.CheckpointGoal, nex.Hash(idx)), Head: nex.Hash(step + 1)}},
					SummaryHash: nex.Hash(idx*10 + step),
				}, qSigners, time.Time{}); err != nil {
					errCh <- err
					return
				}
				if _, err := logMgr.Status(cRace, true); err != nil {
					errCh <- err
					return
				}
				if err := logMgr.VerifyCluster(cRace); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		t.Fatal(rErr)
	}
	finalSt, _ := logMgr.Status(cRace, true)
	wantTrue(t, finalSt.CheckpointCount == 24 && finalSt.Height == 24, "expected 24 checkpoints, got cp=%d height=%d", finalSt.CheckpointCount, finalSt.Height)
}

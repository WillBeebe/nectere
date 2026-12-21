package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type capturedWorkspaceFrame struct {
	Call string
	Raw  string
	Op   remoteOpMessage
}

func takeCapturedWorkspaceFrames(t *testing.T, srv *fakeHandsetServer) []capturedWorkspaceFrame {
	t.Helper()
	srv.mu.Lock()
	rawSays := append([]struct{ Call, Text string }(nil), srv.says...)
	srv.says = nil
	srv.mu.Unlock()
	out := make([]capturedWorkspaceFrame, 0, len(rawSays))
	for _, rec := range rawSays {
		var op remoteOpMessage
		if err := json.Unmarshal([]byte(rec.Text), &op); err != nil {
			t.Fatalf("failed to decode say frame on call %s: %v (%q)", rec.Call, err, rec.Text)
		}
		out = append(out, capturedWorkspaceFrame{Call: rec.Call, Raw: rec.Text, Op: op})
	}
	return out
}

func makeSyntheticRepoAnnounces(selfNum string, count int, ts time.Time) []swarm.RemoteWorkspaceAnnounce {
	out := make([]swarm.RemoteWorkspaceAnnounce, count)
	for i := range count {
		fp := fmt.Sprintf("%064x", i+1)
		out[i] = swarm.RemoteWorkspaceAnnounce{
			HostLabel:       "workstation-a",
			RepoFingerprint: fp,
			Branch:          "main",
			HeadSHA:         fmt.Sprintf("%040x", i+1),
			Timestamp:       ts,
			TTLSeconds:      90,
			Sessions: []swarm.RemoteWorkspaceSession{{
				PeerNumber:      selfNum,
				RepoFingerprint: fp,
				RootSwarmID:     fmt.Sprintf("swm-repo-%03d", i),
				SessionID:       fmt.Sprintf("swm-repo-%03d", i),
				Kind:            "swarm",
				Title:           fmt.Sprintf("Repo %03d", i),
				WritePaths:      []string{fmt.Sprintf("internal/svc_%03d/main.go", i)},
				LeaseSeq:        1,
				UpdatedAt:       ts,
				ExpiresAt:       ts.Add(90 * time.Second),
			}},
		}
	}
	return out
}

func seedVerifiedWorkspacePeer(fed *FederationBridge, peerNum, callID, peerPubID string, state CircuitState, proto int, verified bool) {
	seedCircuitState(fed, peerNum, callID, state, proto, verified, HostCapacity{})
	fed.mu.lockInternal()
	if c := fed.circuits[peerNum]; c != nil {
		c.peerPubID = peerPubID
	}
	fed.publishPeerDirSnapshotLocked()
	fed.mu.unlockInternal()
}

func TestWorkspaceDigestBatchManyReposMultiplePeersChangedAndUnsupported(t *testing.T) {
	isolateComlinkEnv(t)
	_ = refreshWorkspacePrefixesCache()
	t.Cleanup(func() { _ = refreshWorkspacePrefixesCache() })

	ctx := context.Background()
	selfID, _ := mustID(t)
	_, pubA := mustID(t)
	_, pubB := mustID(t)
	_, pubC := mustID(t)
	_, pubWrong := mustID(t)

	selfNum := testPeerNum("self1001", "s")
	peerA := testPeerNum("wspa1001", "a") // approved verified v2 (pinned)
	peerB := testPeerNum("wspb1002", "b") // approved verified v2 (pinned)
	peerC := testPeerNum("wspc1003", "c") // approved verified v2 (pinned, starts unsynced)
	peerV1 := testPeerNum("legv1004", "v")
	peerUnverified := testPeerNum("unvr1005", "u")
	peerOffline := testPeerNum("offl1006", "o")
	peerPinBad := testPeerNum("pinb1007", "k")
	peerParentOnly := testPeerNum("prnt1008", "p")

	callA, callB, callC := "call-ws-a", "call-ws-b", "call-ws-c"
	callV1, callUnver, callOff, callPinBad, callParent := "call-ws-v1", "call-ws-unver", "call-ws-off", "call-ws-pinbad", "call-ws-parent"

	// Exercise legacy handset mode (advertiseOutcomes=false) to confirm legacy client compatibility.
	client, srv := startCL2FakeHandset(t, selfNum, false, nil)
	wsSpec := strings.Join([]string{
		peerA + "=" + pubA.ID(),
		peerB + "=" + pubB.ID(),
		peerC + "=" + pubC.ID(),
		peerV1,
		peerUnverified,
		peerOffline,
		peerPinBad + "=" + pubA.ID(),
	}, ",")
	fed := newTestFedBridge(t, client, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		AllowedParentsRaw: peerParentOnly,
		WorkspacePeersRaw: wsSpec,
		HostLabel:         "workstation-a",
	})

	seedVerifiedWorkspacePeer(fed, peerA, callA, pubA.ID(), CircuitOnline, ComlinkProtoV2, true)
	seedVerifiedWorkspacePeer(fed, peerB, callB, pubB.ID(), CircuitOnline, ComlinkProtoV2, true)
	seedVerifiedWorkspacePeer(fed, peerC, callC, pubC.ID(), CircuitOnline, ComlinkProtoV2, true)
	seedVerifiedWorkspacePeer(fed, peerV1, callV1, "", CircuitOnline, ComlinkProtoV1, false)
	seedVerifiedWorkspacePeer(fed, peerUnverified, callUnver, "", CircuitOnline, ComlinkProtoV2, false)
	seedVerifiedWorkspacePeer(fed, peerOffline, callOff, "", CircuitReconnecting, ComlinkProtoV2, true)
	seedVerifiedWorkspacePeer(fed, peerPinBad, callPinBad, pubWrong.ID(), CircuitOnline, ComlinkProtoV2, true)
	seedVerifiedWorkspacePeer(fed, peerParentOnly, callParent, "", CircuitOnline, ComlinkProtoV2, true)

	const repoCount = 48
	t0 := time.Now().UTC().Truncate(time.Second)
	announces := makeSyntheticRepoAnnounces(selfNum, repoCount, t0)

	// Pre-sync peerA with all 48 repos and peerB with the first 24 repos; peerC has 0 synced.
	for _, ann := range announces {
		must(t, fed.SendWorkspaceAnnounceToPeer(ctx, peerA, ann))
	}
	for _, ann := range announces[:repoCount/2] {
		must(t, fed.SendWorkspaceAnnounceToPeer(ctx, peerB, ann))
	}
	initialFrames := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(initialFrames) == repoCount+repoCount/2, "expected %d initial full announces, got %d", repoCount+repoCount/2, len(initialFrames))
	for _, f := range initialFrames {
		check(t, f.Op.NectereOp == OpWorkspaceAnnounce, "initial announce must stay unbatched full announce, got %s", f.Op.NectereOp)
	}

	// Periodic tick #1 (timestamps advance, contents unchanged):
	// - peerA: 0 announces + 1 batched workspace_digest (48 repos)
	// - peerB: 24 full announces (absent repos) + 1 batched workspace_digest (24 unchanged repos)
	// - peerC: 48 full announces (all absent) + 0 digest frames
	// - unsupported/legacy/offline/pin-mismatched/unapproved peers: 0 frames
	t1 := t0.Add(30 * time.Second)
	tick1 := makeSyntheticRepoAnnounces(selfNum, repoCount, t1)
	must(t, fed.BroadcastWorkspaceDigestsIfChanged(ctx, tick1))

	frames1 := takeCapturedWorkspaceFrames(t, srv)
	byCall := map[string][]capturedWorkspaceFrame{}
	for _, f := range frames1 {
		byCall[f.Call] = append(byCall[f.Call], f)
		check(t, len(f.Raw) <= FrameChunkTriggerBytes, "frame exceeded FrameChunkTriggerBytes: %d", len(f.Raw))
	}
	for _, forbidden := range []string{callV1, callUnver, callOff, callPinBad, callParent} {
		check(t, len(byCall[forbidden]) == 0, "unsupported/unapproved call %s received %d frames", forbidden, len(byCall[forbidden]))
	}

	check(t, len(byCall[callA]) == 1 && byCall[callA][0].Op.NectereOp == OpWorkspaceDigest && len(byCall[callA][0].Op.WorkspaceDigests) == repoCount,
		"peerA tick1 expected 1 digest frame with %d repos, got %d frames", repoCount, len(byCall[callA]))

	peerBAnn, peerBDig := 0, 0
	for i, f := range byCall[callB] {
		switch f.Op.NectereOp {
		case OpWorkspaceAnnounce:
			check(t, peerBDig == 0, "peerB full announces should precede batched digest (idx=%d)", i)
			peerBAnn++
		case OpWorkspaceDigest:
			peerBDig++
			check(t, len(f.Op.WorkspaceDigests) == repoCount/2, "peerB digest map len=%d want=%d", len(f.Op.WorkspaceDigests), repoCount/2)
		default:
			t.Fatalf("unexpected peerB op %s", f.Op.NectereOp)
		}
	}
	check(t, peerBAnn == repoCount/2 && peerBDig == 1, "peerB tick1 ann=%d dig=%d", peerBAnn, peerBDig)

	check(t, len(byCall[callC]) == repoCount, "peerC tick1 expected %d full announces, got %d", repoCount, len(byCall[callC]))
	for _, f := range byCall[callC] {
		check(t, f.Op.NectereOp == OpWorkspaceAnnounce, "peerC tick1 expected full announce, got %s", f.Op.NectereOp)
	}

	// Periodic tick #2: mutate 1 repo (index 17); 47 repos remain unchanged.
	// Every approved online peer should get 1 intact full workspace_announce for repo 17
	// and 1 batched workspace_digest for the 47 unchanged repos (excluding repo 17).
	t2 := t1.Add(30 * time.Second)
	tick2 := makeSyntheticRepoAnnounces(selfNum, repoCount, t2)
	changedIdx := 17
	changedFP := tick2[changedIdx].RepoFingerprint
	tick2[changedIdx].Sessions[0].WritePaths = append(tick2[changedIdx].Sessions[0].WritePaths, "internal/svc_017/changed.go")
	tick2[changedIdx].Sessions[0].LeaseSeq = 2
	must(t, fed.BroadcastWorkspaceDigestsIfChanged(ctx, tick2))

	frames2 := takeCapturedWorkspaceFrames(t, srv)
	byCall2 := map[string][]capturedWorkspaceFrame{}
	for _, f := range frames2 {
		byCall2[f.Call] = append(byCall2[f.Call], f)
	}
	for _, cid := range []string{callA, callB, callC} {
		got := byCall2[cid]
		check(t, len(got) == 2, "call %s tick2 expected 2 frames (1 announce + 1 digest), got %d", cid, len(got))
		check(t, got[0].Op.NectereOp == OpWorkspaceAnnounce, "call %s tick2 frame 0 = %s want workspace_announce", cid, got[0].Op.NectereOp)
		var ann swarm.RemoteWorkspaceAnnounce
		must(t, json.Unmarshal(got[0].Op.WorkspaceAnnounceRaw, &ann))
		check(t, ann.RepoFingerprint == changedFP && slices.Contains(ann.Sessions[0].WritePaths, "internal/svc_017/changed.go"),
			"call %s tick2 changed announce mismatch: %+v", cid, ann)
		check(t, got[1].Op.NectereOp == OpWorkspaceDigest && got[1].Op.ProtoVersion == ComlinkProtoV2, "call %s tick2 frame 1 = %+v", cid, got[1].Op)
		check(t, len(got[1].Op.WorkspaceDigests) == repoCount-1, "call %s tick2 digest count=%d want=%d", cid, len(got[1].Op.WorkspaceDigests), repoCount-1)
		_, includesChanged := got[1].Op.WorkspaceDigests[changedFP]
		check(t, !includesChanged, "changed repo %s must not be batched into workspace_digest", changedFP)
	}

	// Periodic tick #3 (all 48 repos now unchanged): exactly 1 batched workspace_digest per approved peer.
	t3 := t2.Add(30 * time.Second)
	tick3 := makeSyntheticRepoAnnounces(selfNum, repoCount, t3)
	tick3[changedIdx].Sessions[0].WritePaths = append(tick3[changedIdx].Sessions[0].WritePaths, "internal/svc_017/changed.go")
	tick3[changedIdx].Sessions[0].LeaseSeq = 2
	must(t, fed.BroadcastWorkspaceDigestsIfChanged(ctx, tick3))

	frames3 := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(frames3) == 3, "tick3 expected 3 total frames across 3 approved peers, got %d", len(frames3))
	for _, f := range frames3 {
		check(t, f.Op.NectereOp == OpWorkspaceDigest && len(f.Op.WorkspaceDigests) == repoCount,
			"tick3 frame on %s: op=%s count=%d", f.Call, f.Op.NectereOp, len(f.Op.WorkspaceDigests))
	}

	// Direct single-peer error & unsupported-peer checks.
	_, _, err := fed.SendWorkspaceDigestsIfChanged(ctx, peerParentOnly, tick3)
	check(t, errors.Is(err, ErrWorkspacePeerNotAllowed), "expected ErrWorkspacePeerNotAllowed, got %v", err)
	_, _, err = fed.SendWorkspaceDigestsIfChanged(ctx, peerPinBad, tick3)
	check(t, errors.Is(err, ErrPeerKeyPinMismatch), "expected ErrPeerKeyPinMismatch, got %v", err)
	for _, skippedPeer := range []string{peerV1, peerUnverified, peerOffline} {
		sa, sd, sErr := fed.SendWorkspaceDigestsIfChanged(ctx, skippedPeer, tick3)
		check(t, sErr == nil && sa == 0 && sd == 0, "skipped peer %s returned (%d, %d, %v)", skippedPeer, sa, sd, sErr)
	}
	check(t, len(takeCapturedWorkspaceFrames(t, srv)) == 0, "unsupported peer calls emitted unexpected frames")
}

func TestWorkspaceDigestBatchFrameBoundsAndChunking(t *testing.T) {
	isolateComlinkEnv(t)
	_ = refreshWorkspacePrefixesCache()
	t.Cleanup(func() { _ = refreshWorkspacePrefixesCache() })

	ctx := context.Background()
	selfID, _ := mustID(t)
	selfNum, peerNum := testPeerNum("self2001", "s"), testPeerNum("peer2002", "p")
	client, srv := startCL2FakeHandset(t, selfNum, true, nil)
	fed := newTestFedBridge(t, client, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		WorkspacePeersRaw: peerNum,
		HostLabel:         "workstation-bounds",
	})
	seedVerifiedWorkspacePeer(fed, peerNum, "call-bounds", "", CircuitOnline, ComlinkProtoV2, true)

	// 600 repos with 64-hex fingerprints + 64-hex digests exceeds FrameChunkTriggerBytes (56000 B)
	// and must split into strictly bounded frames (<< 600 frames) covering every repo once.
	const manyRepos = 600
	now := time.Now().UTC().Truncate(time.Second)
	announces := makeSyntheticRepoAnnounces(selfNum, manyRepos, now)

	// Seed initial sent digests via normal SendWorkspaceAnnounceToPeer path.
	fed.mu.lockInternal()
	for _, ann := range announces {
		fed.recordSentWorkspaceAnnounceLocked(peerNum, ann)
	}
	fed.mu.unlockInternal()

	sentAnn, sentDigFrames, err := fed.SendWorkspaceDigestsIfChanged(ctx, peerNum, announces)
	check(t, err == nil && sentAnn == 0 && sentDigFrames >= 2 && sentDigFrames <= 4,
		"expected 2..4 bounded digest frames for %d repos, got ann=%d dig=%d err=%v", manyRepos, sentAnn, sentDigFrames, err)

	frames := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(frames) == sentDigFrames, "wire frames=%d != sentDigFrames=%d", len(frames), sentDigFrames)
	seenFPs := make(map[string]string, manyRepos)
	seenMsgIDs := make(map[string]struct{}, len(frames))
	for _, f := range frames {
		check(t, f.Op.NectereOp == OpWorkspaceDigest && f.Op.ProtoVersion == ComlinkProtoV2, "unexpected frame op %+v", f.Op)
		check(t, len(f.Raw) <= FrameChunkTriggerBytes, "digest frame %d > FrameChunkTriggerBytes %d", len(f.Raw), FrameChunkTriggerBytes)
		check(t, f.Op.MsgID != "", "missing MsgID")
		_, dupID := seenMsgIDs[f.Op.MsgID]
		check(t, !dupID, "duplicate MsgID %s across chunked digest frames", f.Op.MsgID)
		seenMsgIDs[f.Op.MsgID] = struct{}{}
		for fp, d := range f.Op.WorkspaceDigests {
			if _, dup := seenFPs[fp]; dup {
				t.Fatalf("duplicate repo %s across chunked digest frames", fp)
			}
			seenFPs[fp] = d
		}
	}
	check(t, len(seenFPs) == manyRepos, "chunked digest union covered %d repos, want %d", len(seenFPs), manyRepos)
	for _, ann := range announces {
		want := ComputeWorkspaceDigest(ann)[ann.RepoFingerprint]
		check(t, seenFPs[ann.RepoFingerprint] == want, "digest mismatch for %s", ann.RepoFingerprint)
	}

	// Verify buildWorkspaceDigestFrames handles JSON-escaped chars and fails closed on single oversized key.
	escaped := map[string]string{
		`repo<"a">&\1`: strings.Repeat("a", 64),
		`repo<"b">&\2`: strings.Repeat("b", 64),
		`repo<"c">&\3`: strings.Repeat("c", 64),
	}
	tightFrames, err := buildWorkspaceDigestFrames(escaped, 260)
	check(t, err == nil && len(tightFrames) >= 2, "tight escaped split: len=%d err=%v", len(tightFrames), err)
	merged := map[string]string{}
	for _, raw := range tightFrames {
		check(t, len(raw) <= 260, "tight frame exceeded bound: %d > 260", len(raw))
		var op remoteOpMessage
		must(t, json.Unmarshal(raw, &op))
		maps.Copy(merged, op.WorkspaceDigests)
	}
	check(t, maps.Equal(merged, escaped), "escaped digest round-trip mismatch")

	_, err = buildWorkspaceDigestFrames(map[string]string{strings.Repeat("x", FrameChunkTriggerBytes): strings.Repeat("a", 64)}, FrameChunkTriggerBytes)
	check(t, errors.Is(err, ErrFrameTooLarge), "expected ErrFrameTooLarge for single oversized digest entry, got %v", err)
}

func TestWorkspaceDigestBatchPrefixFilteringAndRetryOrdering(t *testing.T) {
	isolateComlinkEnv(t)
	t.Setenv(EnvComlinkWorkspacePrefixes, "internal/swarm")
	_ = refreshWorkspacePrefixesCache()
	t.Cleanup(func() { _ = refreshWorkspacePrefixesCache() })

	ctx := context.Background()
	selfID, _ := mustID(t)
	selfNum, peerNum := testPeerNum("self3001", "s"), testPeerNum("peer3002", "p")
	client, srv := startCL2FakeHandset(t, selfNum, true, nil)
	fed := newTestFedBridge(t, client, nil, FederationOptions{
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		WorkspacePeersRaw: peerNum,
		HostLabel:         "workstation-prefix",
	})
	seedVerifiedWorkspacePeer(fed, peerNum, "call-prefix", "", CircuitOnline, ComlinkProtoV2, true)

	now := time.Now().UTC().Truncate(time.Second)
	mkPrefixed := func(idx int, ignoredPath, keptPath string, leaseSeq uint64) swarm.RemoteWorkspaceAnnounce {
		fp := fmt.Sprintf("pref%060x", idx)
		return swarm.RemoteWorkspaceAnnounce{
			RepoFingerprint: fp,
			Timestamp:       now,
			Sessions: []swarm.RemoteWorkspaceSession{{
				PeerNumber:      selfNum,
				RepoFingerprint: fp,
				RootSwarmID:     fmt.Sprintf("swm-p-%02d", idx),
				SessionID:       fmt.Sprintf("swm-p-%02d", idx),
				WritePaths:      []string{keptPath, ignoredPath},
				LeaseSeq:        leaseSeq,
			}},
		}
	}

	batch0 := []swarm.RemoteWorkspaceAnnounce{
		mkPrefixed(1, "cmd/other/a.go", "internal/swarm/a.go", 1),
		mkPrefixed(2, "cmd/other/b.go", "internal/swarm/b.go", 1),
		mkPrefixed(3, "cmd/other/c.go", "internal/swarm/c.go", 1),
	}
	sa, sd, err := fed.SendWorkspaceDigestsIfChanged(ctx, peerNum, batch0)
	check(t, err == nil && sa == 3 && sd == 0, "initial prefixed send: (%d, %d, %v)", sa, sd, err)
	initFrames := takeCapturedWorkspaceFrames(t, srv)
	for _, f := range initFrames {
		check(t, f.Op.NectereOp == OpWorkspaceAnnounce, "expected workspace_announce, got %s", f.Op.NectereOp)
		var ann swarm.RemoteWorkspaceAnnounce
		must(t, json.Unmarshal(f.Op.WorkspaceAnnounceRaw, &ann))
		check(t, len(ann.Sessions) == 1 && len(ann.Sessions[0].WritePaths) == 1 && strings.HasPrefix(ann.Sessions[0].WritePaths[0], "internal/swarm/"),
			"prefix filter did not strip cmd/other path: %+v", ann.Sessions)
	}

	// Mutate ONLY an ignored path outside NECTERE_COMLINK_WORKSPACE_PREFIXES -> digest stays identical -> 1 batched digest frame!
	batch1 := []swarm.RemoteWorkspaceAnnounce{
		mkPrefixed(1, "cmd/other/a_changed.go", "internal/swarm/a.go", 1),
		mkPrefixed(2, "cmd/other/b_changed.go", "internal/swarm/b.go", 1),
		mkPrefixed(3, "cmd/other/c_changed.go", "internal/swarm/c.go", 1),
	}
	sa, sd, err = fed.SendWorkspaceDigestsIfChanged(ctx, peerNum, batch1)
	check(t, err == nil && sa == 0 && sd == 1, "ignored-path change should batch as digest: (%d, %d, %v)", sa, sd, err)
	f1 := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(f1) == 1 && f1[0].Op.NectereOp == OpWorkspaceDigest && len(f1[0].Op.WorkspaceDigests) == 3, "unexpected batch1 frames: %d", len(f1))

	// Simulate transient SayFrame failure when repo 2 changes inside the allowed prefix:
	// SendWorkspaceDigestsIfChanged returns an error and MUST NOT advance lastSentWSDigest[peerNum][repo2].
	batch2 := []swarm.RemoteWorkspaceAnnounce{
		mkPrefixed(1, "cmd/other/a.go", "internal/swarm/a.go", 1),
		mkPrefixed(2, "cmd/other/b.go", "internal/swarm/b_updated.go", 2),
		mkPrefixed(3, "cmd/other/c.go", "internal/swarm/c.go", 1),
	}
	srv.mu.Lock()
	srv.sayOutcome = &DeliveryEnvelope{Outcome: OutcomeRefused, Reason: "transient_failure"}
	srv.sayIsError = true
	srv.mu.Unlock()

	sa, sd, err = fed.SendWorkspaceDigestsIfChanged(ctx, peerNum, batch2)
	check(t, err != nil && sa == 0 && sd == 0, "expected transient error with 0 sent, got (%d, %d, %v)", sa, sd, err)
	_ = takeCapturedWorkspaceFrames(t, srv)

	// Clear transient failure and retry: repo 2 MUST still send as full workspace_announce
	// (ordered before the batched digest for unchanged repos 1 & 3).
	srv.mu.Lock()
	srv.sayOutcome = nil
	srv.sayIsError = false
	srv.mu.Unlock()

	sa, sd, err = fed.SendWorkspaceDigestsIfChanged(ctx, peerNum, batch2)
	check(t, err == nil && sa == 1 && sd == 1, "retry expected 1 announce + 1 digest, got (%d, %d, %v)", sa, sd, err)
	retryFrames := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(retryFrames) == 2 && retryFrames[0].Op.NectereOp == OpWorkspaceAnnounce && retryFrames[1].Op.NectereOp == OpWorkspaceDigest,
		"retry ordering mismatch: %v", retryFrames)
	var retriedAnn swarm.RemoteWorkspaceAnnounce
	must(t, json.Unmarshal(retryFrames[0].Op.WorkspaceAnnounceRaw, &retriedAnn))
	check(t, retriedAnn.RepoFingerprint == batch2[1].RepoFingerprint && slices.Equal(retriedAnn.Sessions[0].WritePaths, []string{"internal/swarm/b_updated.go"}),
		"retried announce mismatch: %+v", retriedAnn)
	check(t, len(retryFrames[1].Op.WorkspaceDigests) == 2, "expected 2 unchanged digests on retry, got %d", len(retryFrames[1].Op.WorkspaceDigests))
}

func TestWorkspaceDigestBatchMismatchAbsentAndQuietNoExtraWakes(t *testing.T) {
	isolateComlinkEnv(t)
	_ = refreshWorkspacePrefixesCache()
	t.Cleanup(func() { _ = refreshWorkspacePrefixesCache() })

	ctx := context.Background()
	idA, pubA := mustID(t)
	idB, pubB := mustID(t)
	peerA, peerB := testPeerNum("misa4001", "a"), testPeerNum("misb4002", "b")
	callID := "call-ws-ab-1"

	clA, srvA := startCL2FakeHandset(t, peerA, false, nil)
	clB, srvB := startCL2FakeHandset(t, peerB, false, nil)

	var announceCountB, onlineCountB atomic.Int32
	fedA := newTestFedBridge(t, clA, nil, FederationOptions{
		SelfNumber:        peerA,
		DaemonIdentity:    &idA,
		WorkspacePeersRaw: peerB + "=" + pubB.ID(),
		HostLabel:         "host-a",
	})
	fedB := newTestFedBridge(t, clB, nil, FederationOptions{
		SelfNumber:        peerB,
		DaemonIdentity:    &idB,
		WorkspacePeersRaw: peerA + "=" + pubA.ID(),
		HostLabel:         "host-b",
		Hooks: FederationHooks{
			OnWorkspaceAnnounce: func(_ context.Context, _ InboundMessageContext, _ swarm.RemoteWorkspaceAnnounce) bool {
				announceCountB.Add(1)
				return false
			},
			OnWorkspacePeerOnline: func(_ context.Context, _, _ string) {
				onlineCountB.Add(1)
			},
		},
	})
	seedVerifiedWorkspacePeer(fedA, peerB, callID, pubB.ID(), CircuitOnline, ComlinkProtoV2, true)
	seedVerifiedWorkspacePeer(fedB, peerA, callID, pubA.ID(), CircuitOnline, ComlinkProtoV2, true)

	relay := func(fromSrv *fakeHandsetServer, fromPeer string, toFed *FederationBridge) []capturedWorkspaceFrame {
		frames := takeCapturedWorkspaceFrames(t, fromSrv)
		for _, f := range frames {
			toFed.HandleEvent(ctx, Event{Type: "say", Call: f.Call, From: fromPeer, Text: f.Raw})
		}
		return frames
	}

	const repoCount = 25
	now := time.Now().UTC().Truncate(time.Second)
	announces := makeSyntheticRepoAnnounces(peerA, repoCount, now)

	// Initial full sync from A -> B.
	sa, sd, err := fedA.SendWorkspaceDigestsIfChanged(ctx, peerB, announces)
	check(t, err == nil && sa == repoCount && sd == 0, "initial sync A->B: (%d, %d, %v)", sa, sd, err)
	_ = relay(srvA, peerA, fedB)
	check(t, announceCountB.Load() == repoCount && onlineCountB.Load() == 0,
		"B initial announce=%d online=%d", announceCountB.Load(), onlineCountB.Load())
	check(t, len(takeCapturedWorkspaceFrames(t, srvB)) == 0, "B should not emit frames after initial sync")

	// Steady-state periodic batched digest from A -> B: MUST cause ZERO DigestReq and ZERO extra wakes on B.
	sa, sd, err = fedA.SendWorkspaceDigestsIfChanged(ctx, peerB, makeSyntheticRepoAnnounces(peerA, repoCount, now.Add(30*time.Second)))
	check(t, err == nil && sa == 0 && sd == 1, "steady digest A->B: (%d, %d, %v)", sa, sd, err)
	steadyFrames := relay(srvA, peerA, fedB)
	check(t, len(steadyFrames) == 1 && steadyFrames[0].Op.NectereOp == OpWorkspaceDigest && len(steadyFrames[0].Op.WorkspaceDigests) == repoCount,
		"steady digest frame mismatch: %d", len(steadyFrames))
	check(t, len(takeCapturedWorkspaceFrames(t, srvB)) == 0, "matching batched digest must not emit workspace_digest_req")
	check(t, announceCountB.Load() == repoCount && onlineCountB.Load() == 0,
		"matching batched digest caused extra wakes on B: announce=%d online=%d", announceCountB.Load(), onlineCountB.Load())

	// Case 1: Mismatched digest for 1 of 25 repos on receiver B requests only that repository.
	fedB.mu.lockInternal()
	fedB.lastPeerWSDigest[peerA][announces[12].RepoFingerprint] = strings.Repeat("0", 64)
	fedB.mu.unlockInternal()

	sa, sd, err = fedA.SendWorkspaceDigestsIfChanged(ctx, peerB, announces)
	check(t, err == nil && sa == 0 && sd == 1, "mismatch digest send: (%d, %d, %v)", sa, sd, err)
	_ = relay(srvA, peerA, fedB)
	reqFrames := relay(srvB, peerB, fedA)
	check(t, len(reqFrames) == 1 && reqFrames[0].Op.NectereOp == OpWorkspaceDigestReq, "expected 1 workspace_digest_req on mismatch, got %d", len(reqFrames))
	refreshFrames := relay(srvA, peerA, fedB)
	check(t, len(refreshFrames) == 1, "expected one refresh after mismatch, got %d", len(refreshFrames))
	var prevFP string
	for _, f := range refreshFrames {
		check(t, f.Op.NectereOp == OpWorkspaceAnnounce, "refresh frame op=%s", f.Op.NectereOp)
		var ann swarm.RemoteWorkspaceAnnounce
		must(t, json.Unmarshal(f.Op.WorkspaceAnnounceRaw, &ann))
		check(t, ann.RepoFingerprint > prevFP, "digest_req replay not deterministically sorted: %s <= %s", ann.RepoFingerprint, prevFP)
		prevFP = ann.RepoFingerprint
	}
	check(t, announceCountB.Load() == repoCount+1, "B did not ingest mismatch refresh: %d", announceCountB.Load())

	// Next batched digest after recovery is quiet again.
	sa, sd, err = fedA.SendWorkspaceDigestsIfChanged(ctx, peerB, announces)
	check(t, err == nil && sa == 0 && sd == 1, "post-mismatch quiet digest: (%d, %d, %v)", sa, sd, err)
	_ = relay(srvA, peerA, fedB)
	check(t, len(takeCapturedWorkspaceFrames(t, srvB)) == 0, "expected quiet state after mismatch recovery")

	// Case 2: Absent digest on receiver B (1 repo missing from lastPeerWSDigest) requests only that repository.
	fedB.mu.lockInternal()
	delete(fedB.lastPeerWSDigest[peerA], announces[5].RepoFingerprint)
	fedB.mu.unlockInternal()

	sa, sd, err = fedA.SendWorkspaceDigestsIfChanged(ctx, peerB, announces)
	check(t, err == nil && sa == 0 && sd == 1, "absent-one digest send: (%d, %d, %v)", sa, sd, err)
	_ = relay(srvA, peerA, fedB)
	reqAbsentOne := relay(srvB, peerB, fedA)
	check(t, len(reqAbsentOne) == 1 && reqAbsentOne[0].Op.NectereOp == OpWorkspaceDigestReq, "expected workspace_digest_req on absent repo digest")
	refreshAbsentOne := relay(srvA, peerA, fedB)
	check(t, len(refreshAbsentOne) == 1, "expected one refresh on absent repo, got %d", len(refreshAbsentOne))

	// Case 3: Absent digest map on receiver B (all peer digests cleared) triggers OpWorkspaceDigestReq -> full refresh.
	fedB.mu.lockInternal()
	delete(fedB.lastPeerWSDigest, peerA)
	fedB.mu.unlockInternal()

	sa, sd, err = fedA.SendWorkspaceDigestsIfChanged(ctx, peerB, announces)
	check(t, err == nil && sa == 0 && sd == 1, "absent-all digest send: (%d, %d, %v)", sa, sd, err)
	_ = relay(srvA, peerA, fedB)
	reqAbsentAll := relay(srvB, peerB, fedA)
	check(t, len(reqAbsentAll) == 1 && reqAbsentAll[0].Op.NectereOp == OpWorkspaceDigestReq, "expected workspace_digest_req when peer digest map absent")
	refreshAbsentAll := relay(srvA, peerA, fedB)
	check(t, len(refreshAbsentAll) == repoCount, "expected %d refresh announces when peer digest map absent, got %d", repoCount, len(refreshAbsentAll))

	// Case 4: Empty digest value ("") in inbound OpWorkspaceDigest triggers OpWorkspaceDigestReq rather than falsely matching "".
	handleSayJSON(fedB, callID, peerA, remoteOpMessage{
		NectereOp:        OpWorkspaceDigest,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            newMsgID(),
		WorkspaceDigests: map[string]string{"missing-fp-empty-digest": ""},
	})
	reqEmptyVal := takeCapturedWorkspaceFrames(t, srvB)
	check(t, len(reqEmptyVal) == 1 && reqEmptyVal[0].Op.NectereOp == OpWorkspaceDigestReq,
		"empty digest value must trigger workspace_digest_req, got %d frames", len(reqEmptyVal))

	// Case 5: Peer-filtered OpWorkspaceDigestReq must not clobber sender's cached localWSAnnounces for other peers.
	handleSayJSON(fedA, callID, peerB, remoteOpMessage{
		NectereOp:         OpWorkspaceDigestReq,
		ProtoVersion:      ComlinkProtoV2,
		MsgID:             newMsgID(),
		WorkspacePrefixes: []string{"internal/svc_000"},
	})
	legacy := takeCapturedWorkspaceFrames(t, srvA)
	check(t, len(legacy) == repoCount, "a legacy refresh without selectors must retain full recovery")
	handleSayJSON(fedA, callID, peerB, remoteOpMessage{
		NectereOp: OpWorkspaceDigestReq, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
		WorkspaceDigests: map[string]string{"unknown-repository": "unknown"},
	})
	check(t, len(takeCapturedWorkspaceFrames(t, srvA)) == 0, "unknown selectors must not amplify into full snapshots")
	fedA.mu.Lock()
	cachedRepo1 := cloneWorkspaceAnnounce(fedA.localWSAnnounces[announces[1].RepoFingerprint])
	fedA.mu.Unlock()
	check(t, len(cachedRepo1.Sessions) == 1 && len(cachedRepo1.Sessions[0].WritePaths) == 1,
		"peer-scoped OpWorkspaceDigestReq clobbered sender localWSAnnounces cache: %+v", cachedRepo1)
}

func TestHandleWorkspacePeerOnlinePeriodicDigestVsFullAnnounce(t *testing.T) {
	isolateComlinkEnv(t)
	_ = refreshWorkspacePrefixesCache()
	t.Cleanup(func() { _ = refreshWorkspacePrefixesCache() })

	ctx := context.Background()
	selfID, _ := mustID(t)
	selfNum, peerNum := testPeerNum("self5001", "s"), testPeerNum("peer5002", "p")
	client, srv := startCL2FakeHandset(t, selfNum, false, nil)
	mgr := newTestSwarmMgr(t, newDaemonTestMockLS("host-handler"))

	// Create 4 distinct git repositories with active local swarms.
	tmp := t.TempDir()
	repos := make([]string, 4)
	for i := range repos {
		repoDir := fmt.Sprintf("%s/repo-%d", tmp, i)
		runTestGit(t, tmp, "init", "-b", "main", repoDir)
		gitCommitFile(t, repoDir, fmt.Sprintf("pkg/r%d.go", i), fmt.Sprintf("package r%d\n", i), "init")
		repos[i] = repoDir
		_, _ = initClaimTask(t, ctx, mgr, fmt.Sprintf("Swarm %d", i), "Goal", fmt.Sprintf("conv-%d", i), repoDir, fmt.Sprintf("w%d", i), fmt.Sprintf("t%d", i), fmt.Sprintf("pkg/r%d.go", i))
	}

	br := startTestBridge(t, client, nil, "", mgr, FederationOptions{
		DataDir:           t.TempDir(),
		SelfNumber:        selfNum,
		DaemonIdentity:    &selfID,
		WorkspacePeersRaw: peerNum,
		HostLabel:         "host-handler",
	})
	h, err := AttachInboundDaemonHandler(br, mgr, InboundDaemonOptions{DataDir: t.TempDir(), CompletionPollInterval: -1})
	must(t, err)
	seedVerifiedWorkspacePeer(br.Federation, peerNum, "call-handler-1", "", CircuitOnline, ComlinkProtoV2, true)

	// 1) Initial peer-online sync (peerNumber != "") MUST send 4 unbatched full workspace_announce frames.
	h.HandleWorkspacePeerOnline(ctx, peerNum, "peer-pub-id")
	initFrames := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(initFrames) == len(repos), "initial peer online expected %d announces, got %d", len(repos), len(initFrames))
	for _, f := range initFrames {
		check(t, f.Op.NectereOp == OpWorkspaceAnnounce, "initial peer online must send full announce, got %s", f.Op.NectereOp)
	}

	// 2) Periodic refresh via RefreshWorkspaceAnnounces (mode=="digest") MUST batch all 4 unchanged repos into 1 workspace_digest frame.
	br.Federation.RefreshWorkspaceAnnounces(ctx)
	digestFrames := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(digestFrames) == 1 && digestFrames[0].Op.NectereOp == OpWorkspaceDigest && len(digestFrames[0].Op.WorkspaceDigests) == len(repos),
		"periodic refresh expected 1 batched digest with %d repos, got %d frames", len(repos), len(digestFrames))

	// 3) Explicit non-digest broadcast (peerNumber=="" && mode=="") MUST stay unbatched full workspace_announce frames.
	h.HandleWorkspacePeerOnline(ctx, "", "")
	fullBroadcastFrames := takeCapturedWorkspaceFrames(t, srv)
	check(t, len(fullBroadcastFrames) == len(repos), "non-digest broadcast expected %d announces, got %d", len(repos), len(fullBroadcastFrames))
	for _, f := range fullBroadcastFrames {
		check(t, f.Op.NectereOp == OpWorkspaceAnnounce, "non-digest broadcast must send full announce, got %s", f.Op.NectereOp)
	}
}

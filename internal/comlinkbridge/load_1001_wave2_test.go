package comlinkbridge

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSelectHostForProfile_SpreadBatchScalesByCPUCores(t *testing.T) {
	now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(280)})
	specs := []struct {
		idx   int
		label string
		cores int
	}{
		{281, "big-a", 64},
		{282, "big-b", 64},
		{283, "small-a", 24},
		{284, "small-b", 24},
	}
	peers := make(map[string]string, len(specs))
	for _, sp := range specs {
		p := syntheticPeerNumber(sp.idx)
		peers[p] = sp.label
		seedAutoRoutingCircuit(fed, p, "call-het-"+sp.label, HostCapacity{
			HostLabel:            sp.label,
			RoleHint:             "worker",
			HostKinds:            []string{"claude"},
			MaxLocalWorkers:      64,
			FreeSlots:            64,
			CPUCores:             sp.cores,
			CPUIdlePct:           98,
			MemTotalBytes:        118 << 30,
			MemAvailBytes:        96 << 30,
			DiskFreeBytes:        300 << 30,
			SupportsGitRefRemote: true,
			DualLaneReady:        true,
			FamilyQuotaPct:       map[string]int{"google": 95},
			BucketQuotaPct:       map[string]int{"gemini-flash-next": 95},
			RTTMs:                40,
			AcceptsSelf:          true,
			UpdatedAt:            now,
		})
	}

	const total = 801
	counts := make(map[string]int, len(specs))
	for i := 0; i < total; i++ {
		res := fed.SelectHostForProfile(TaskProfile{
			SwarmID:          "swm-het-801",
			TaskKind:         TaskKindLLMWorker,
			PlacementPolicy:  PlacementPolicyMeshOnly,
			RequiredHostKind: "claude",
			ModelFamily:      "google",
			ModelBucket:      "gemini-flash-next",
			SpreadBatch:      true,
			ReserveSlotKey:   fmt.Sprintf("swm-het-801:w-%d", i),
			Now:              now,
		})
		if res.Winner == nil || res.Winner.IsLocal {
			t.Fatalf("iter %d: expected remote winner, got %+v", i, res)
		}
		counts[peers[res.Winner.PeerID]]++
	}
	// Expected proportional share: 64/(64+64+24+24) ≈ 291 each, 24/176 ≈ 109 each.
	for _, lbl := range []string{"big-a", "big-b"} {
		if got := counts[lbl]; got < 270 || got > 310 {
			t.Fatalf("64-core %s got %d/%d, want 270..310 (counts=%v)", lbl, got, total, counts)
		}
	}
	for _, lbl := range []string{"small-a", "small-b"} {
		if got := counts[lbl]; got < 95 || got > 125 {
			t.Fatalf("24-core %s got %d/%d, want 95..125 (counts=%v)", lbl, got, total, counts)
		}
	}
}

func TestWritableGen2WithoutPriorOutRefUsesSingleFlight(t *testing.T) {
	repo := t.TempDir()
	ctx := context.Background()
	run := func(args ...string) string {
		t.Helper()
		out, err := runHardenedGit(ctx, repo, args...)
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(out)
	}
	run("init")
	run("config", "user.email", "t@example.com")
	run("config", "user.name", "t")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "a.txt")
	run("commit", "-m", "init")
	baseSHA := run("rev-parse", "HEAD")

	del := &genSeedDelivery{tips: func() []string { return []string{baseSHA} }}
	ops := &RemoteOperations{delivery: del}
	task := &swarm.TaskRecord{Name: "s203", Generation: 2, ReadOnly: false}
	_, _, _, _, rel, err := ops.prepareTaskForwardCodeSyncWithRelease(ctx, syntheticPeerNumber(9), "swm-g2", "w-1", task, []string{"file://" + repo}, false, true)
	if rel != nil {
		rel(err)
	}
	if err != nil {
		t.Fatalf("prepareTaskForwardCodeSyncWithRelease: %v", err)
	}
	if del.syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1 when gen=2 has no prior g1/out ref", del.syncCalls)
	}

	// With a prior clean g1/out ref, gen=2 must bypass single-flight and seed from g1/out.
	run("update-ref", "refs/nectere/swm-g2/s203/g1/out", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "b.txt"), []byte("seed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "b.txt")
	run("commit", "-m", "seed")
	seedSHA := run("rev-parse", "HEAD")
	run("update-ref", "refs/nectere/swm-g2/s203/g1/out", seedSHA)
	run("reset", "--hard", "HEAD~1")

	spec, _, _, _, rel2, err := ops.prepareTaskForwardCodeSyncWithRelease(ctx, syntheticPeerNumber(9), "swm-g2", "w-1", task, []string{"file://" + repo}, false, true)
	if rel2 != nil {
		rel2(err)
	}
	if err != nil {
		t.Fatalf("prepareTaskForwardCodeSyncWithRelease (seeded): %v", err)
	}
	if del.syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1 (seeded gen=2 must bypass single-flight)", del.syncCalls)
	}
	if spec == nil || spec.SeedGeneration != 1 || spec.CommitSHA != seedSHA {
		t.Fatalf("expected seed from g1/out (%s), got spec=%+v", seedSHA, spec)
	}
}

type genReceiptSwarms struct {
	*mockFedSwarms
	receiptGen    uint64
	receiptStatus string
}

func (g *genReceiptSwarms) SubmitRemoteWitnessReview(swarmID, memberName, taskName string, dissent bool, assessment string, att *nex.ExecutionAttestation) (*swarm.TaskRecord, error) {
	_, _ = g.mockFedSwarms.SubmitRemoteWitnessReview(swarmID, memberName, taskName, dissent, assessment, att)
	return &swarm.TaskRecord{Name: taskName, Generation: g.receiptGen, Status: g.receiptStatus}, nil
}

type returnRouteSeedDelivery struct {
	*genSeedDelivery
	route operationRoute
}

func (d *returnRouteSeedDelivery) returnRoute(context.Context, string, bool) (operationRoute, *HostCapacity, *bool, error) {
	return d.route, nil, nil, nil
}

func TestSendWitnessReviewCarriesGenerationAndOverflowLogFallsBackToReceipt(t *testing.T) {
	baseDel := &genSeedDelivery{}
	del := &returnRouteSeedDelivery{
		genSeedDelivery: baseDel,
		route:           operationRoute{peerNumber: syntheticPeerNumber(11), protoVersion: ComlinkProtoV2, callID: "call-wr"},
	}
	ops := &RemoteOperations{delivery: del}
	if err := ops.SendWitnessReview(context.Background(), syntheticPeerNumber(11), WitnessReviewRequest{
		SwarmID:    "swm-gen",
		MemberName: "ver-1",
		TaskName:   "s001",
		Generation: 3,
		Assessment: "ok",
	}); err != nil {
		t.Fatalf("SendWitnessReview: %v", err)
	}
	if len(del.delivered) != 1 || del.delivered[0].Generation != 3 {
		t.Fatalf("delivered = %+v, want Generation=3", del.delivered)
	}

	var buf bytes.Buffer
	prevOut := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(prevOut)

	longText := strings.Repeat("verified line ", 400)
	recv := &RemoteOperations{
		swarms: &genReceiptSwarms{mockFedSwarms: &mockFedSwarms{}, receiptGen: 2, receiptStatus: swarm.TaskStatusActive},
	}
	recv.submitWitnessReview("swm-gen", "ver-1", remoteOpMessage{
		MsgID:      "msg-overflow-1",
		TaskName:   "s001",
		Generation: 0, // legacy peer omits generation
		Dissent:    true,
		Assessment: longText,
	})
	if !strings.Contains(buf.String(), "gen=1 ") {
		t.Fatalf("expected fallback gen=1 (auto-reclaimed dissent receipt gen=2) in log, got %q", buf.String())
	}
}

func TestPeerGitRefCooldown_BackoffMatcherAndRouteSuppression(t *testing.T) {
	resetGitRefRemoteCooldownForTest()
	t.Cleanup(resetGitRefRemoteCooldownForTest)

	for _, tc := range []struct {
		name string
		text string
		want bool
	}{
		{"exit128_login_required", "apply incoming code_sync: git fetch remote ref refs/nectere/s/t/g1/in: git fetch: exit status 128 (login required)", true},
		{"remote_helper_aborted", "git fetch remote ref refs/nectere/s/t/g1/in: fatal: remote helper aborted session", true},
		{"auth_failed", "git fetch remote ref refs/nectere/s/t/g1/in: Authentication failed for remote", true},
		{"transient_ref_missing_ignored", "git fetch remote ref refs/nectere/s/t/g1/in: fatal: couldn't find remote ref refs/nectere/s/t/g1/in (exit status 128)", false},
		{"ordinary_review_ignored", "please verify exit status 128 handling in auth middleware", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isPeerGitRefFetchFailureText(tc.text); got != tc.want {
				t.Fatalf("isPeerGitRefFetchFailureText(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}

	now := time.Date(2026, 12, 15, 17, 0, 0, 0, time.UTC)
	peerBad := syntheticPeerNumber(21)
	peerGood := syntheticPeerNumber(22)
	if !isPeerGitRefHealthyAt(peerBad, now) {
		t.Fatal("fresh peer should be healthy")
	}
	entered, dur := recordPeerGitRefFetchFailure(peerBad, now)
	if !entered || dur != 15*time.Minute {
		t.Fatalf("first failure = (%v, %v), want (true, 15m)", entered, dur)
	}
	if entered2, _ := recordPeerGitRefFetchFailure(peerBad, now.Add(time.Minute)); entered2 {
		t.Fatal("second failure inside active window must not extend")
	}
	if isPeerGitRefHealthyAt(peerBad, now.Add(14*time.Minute)) {
		t.Fatal("peer should still be cooled down at 14m")
	}
	if !isPeerGitRefHealthyAt(peerGood, now.Add(time.Minute)) {
		t.Fatal("unrelated peer must stay healthy")
	}
	// L31: expiry is half-open. Read-only checks stay unhealthy, exactly one route probes.
	if isPeerGitRefHealthyAt(peerBad, now.Add(15*time.Minute)) {
		t.Fatal("expired cooldown must stay half-open (unhealthy) until a probe succeeds")
	}
	if acquirePeerGitRefProbe(peerBad, "swm\x00w-a", now.Add(14*time.Minute)) {
		t.Fatal("no probe may be granted inside the active window")
	}
	if !acquirePeerGitRefProbe(peerBad, "swm\x00w-a", now.Add(15*time.Minute)) {
		t.Fatal("first route after expiry must be granted the probe")
	}
	if !acquirePeerGitRefProbe(peerBad, "swm\x00w-a", now.Add(16*time.Minute)) {
		t.Fatal("probe holder may re-route while its probe is active")
	}
	for i := 0; i < 40; i++ {
		if acquirePeerGitRefProbe(peerBad, fmt.Sprintf("swm\x00w-%d", i), now.Add(16*time.Minute)) {
			t.Fatalf("concurrent route %d must not get git_ref while a probe is in flight", i)
		}
	}
	// The holder's re-route at 16m refreshed probeAt, so hand-off is due at 16m+timeout.
	if acquirePeerGitRefProbe(peerBad, "swm\x00w-b", now.Add(15*time.Minute+peerGitRefProbeTimeout)) {
		t.Fatal("probe refreshed by its holder must not be handed off early")
	}
	if !acquirePeerGitRefProbe(peerBad, "swm\x00w-b", now.Add(16*time.Minute+peerGitRefProbeTimeout)) {
		t.Fatal("stale probe must be handed to another route after peerGitRefProbeTimeout")
	}
	if notePeerGitRefProbeSuccess(peerBad, "swm\x00w-a") {
		t.Fatal("success from a non-holder must not clear the cooldown")
	}
	entered3, dur3 := recordPeerGitRefFetchFailure(peerBad, now.Add(26*time.Minute))
	if !entered3 || dur3 != 30*time.Minute {
		t.Fatalf("second window = (%v, %v), want (true, 30m)", entered3, dur3)
	}
	if !acquirePeerGitRefProbe(peerBad, "swm\x00w-c", now.Add(56*time.Minute)) || !notePeerGitRefProbeSuccess(peerBad, "swm\x00w-c") {
		t.Fatal("probe after second window should be granted and its success should clear the cooldown")
	}
	if !isPeerGitRefHealthyAt(peerBad, now.Add(56*time.Minute)) {
		t.Fatal("peer must be healthy after a successful probe")
	}

	// L31: persisted cooldown survives restart via persistedCircuit fields.
	recordPeerGitRefFetchFailure(peerBad, now)
	failures, until := peerGitRefCooldownState(peerBad)
	resetGitRefRemoteCooldownForTest()
	restorePeerGitRefCooldown(peerBad, failures, until)
	if isPeerGitRefHealthyAt(peerBad, now.Add(time.Minute)) || acquirePeerGitRefProbe(peerBad, "swm\x00w-a", now.Add(time.Minute)) {
		t.Fatal("restored cooldown must keep suppressing git_ref after restart")
	}
	clearPeerGitRefFailure(peerBad)

	// Wire PeerSessions.notePeerGitRefFetchFailure -> memberRoute.supportsGitRef=false,
	// ListFederationPeers.SupportsGitRefRemote=false, and git_ref syncedCommits eviction
	// (while preserving git_bundle entries and peerGood).
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(20)})
	fed.mu.Lock()
	fed.client = &Client{}
	for _, p := range []string{peerBad, peerGood} {
		fed.circuits[p] = &hostCircuit{
			peerNumber:    p,
			callID:        "call-" + p[:8],
			state:         CircuitOnline,
			answered:      true,
			helloVerified: true,
			protoVersion:  ComlinkProtoV2,
			streams:       make(map[streamKey]*virtualStream),
			capacity:      HostCapacity{SupportsGitRefRemote: true, FreeSlots: 16, MaxLocalWorkers: 16, UpdatedAt: time.Now().UTC()},
		}
	}
	fed.memberToPeer[memberKey("swm-l20", "w-bad")] = peerBad
	fed.memberToPeer[memberKey("swm-l20", "w-good")] = peerGood
	fed.publishPeerDirSnapshotLocked()
	fed.mu.Unlock()

	refKey := syncedCommitKey{peerNum: peerBad, repoFP: "fp1", commitSHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	bundleKey := syncedCommitKey{peerNum: peerBad, repoFP: "fp1", commitSHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}
	fed.syncCommitMu.Lock()
	fed.syncedCommits[refKey] = syncedCommitEntry{mode: CodeSyncModeGitRef, refName: "refs/nectere/x", syncedAt: time.Now()}
	fed.syncedCommits[bundleKey] = syncedCommitEntry{mode: CodeSyncModeGitBundle, syncedAt: time.Now()}
	fed.syncCommitMu.Unlock()

	rBefore, err := fed.memberRoute("swm-l20", &swarm.MemberRecord{Name: "w-bad"}, true)
	if err != nil || !rBefore.supportsGitRef {
		t.Fatalf("before cooldown supportsGitRef=%v err=%v", rBefore.supportsGitRef, err)
	}

	fed.notePeerGitRefFetchFailure(peerBad, "swm-l20", "ver-1", "s001", "witness_review")

	rAfter, err := fed.memberRoute("swm-l20", &swarm.MemberRecord{Name: "w-bad"}, true)
	if err != nil || rAfter.supportsGitRef {
		t.Fatalf("after cooldown peerBad supportsGitRef=%v err=%v, want false", rAfter.supportsGitRef, err)
	}
	rGood, err := fed.memberRoute("swm-l20", &swarm.MemberRecord{Name: "w-good"}, true)
	if err != nil || !rGood.supportsGitRef {
		t.Fatalf("after cooldown peerGood supportsGitRef=%v err=%v, want true", rGood.supportsGitRef, err)
	}
	fed.syncCommitMu.Lock()
	_, hasRef := fed.syncedCommits[refKey]
	_, hasBundle := fed.syncedCommits[bundleKey]
	fed.syncCommitMu.Unlock()
	if hasRef || !hasBundle {
		t.Fatalf("syncedCommits after cooldown: hasRef=%v (want false), hasBundle=%v (want true)", hasRef, hasBundle)
	}

	peers, pErr := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{RequireGitRef: true})
	if pErr != nil || len(peers) != 1 || peers[0].PeerNumber != peerGood {
		t.Fatalf("RequireGitRef peers = %+v err=%v, want only peerGood", peers, pErr)
	}
	allPeers, pErr := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{})
	if pErr != nil {
		t.Fatalf("ListFederationPeers: %v", pErr)
	}
	for _, p := range allPeers {
		if p.PeerNumber == peerBad && p.SupportsGitRefRemote {
			t.Fatal("ListFederationPeers still advertised SupportsGitRefRemote=true for cooled-down peer")
		}
	}

	// returnRoute also respects IsGitRefRemoteHealthy when synthesizing localCap.SupportsGitRefRemote.
	fed.mu.Lock()
	fed.localCapacityFn = func() HostCapacity { return HostCapacity{FreeSlots: 8} }
	fed.mu.Unlock()
	t.Setenv(EnvComlinkGitRemote, "mesh")
	recordGitRefRemoteFailure("scope\x00mesh\x00https://example.invalid/repo.git", "mesh", "https://example.invalid/repo.git", time.Now())
	_, localCap, _, err := fed.returnRoute(context.Background(), peerGood, true)
	if err != nil {
		t.Fatalf("returnRoute: %v", err)
	}
	if localCap == nil || localCap.SupportsGitRefRemote {
		t.Fatalf("returnRoute localCap = %+v, want non-nil with SupportsGitRefRemote=false while local remote is in cooldown", localCap)
	}
}

func TestRecordDispatchAndReserve_RejectsClosedMemberAndOrdersPersistence(t *testing.T) {
	dir := t.TempDir()
	peer := syntheticPeerNumber(31)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{SelfNumber: syntheticPeerNumber(30), DataDir: dir})
	defer fed.Close()
	if err := fed.InitializationError(); err != nil {
		t.Fatalf("init: %v", err)
	}
	fed.mu.Lock()
	fed.circuits[peer] = &hostCircuit{peerNumber: peer, state: CircuitOnline, protoVersion: ComlinkProtoV2, streams: make(map[streamKey]*virtualStream)}
	fed.mu.Unlock()

	rec := RemoteDispatchRecord{SwarmID: "swm-l23", MemberName: "w-1", TaskName: "s001", Generation: 2, PeerNumber: peer, DispatchedAt: time.Now().UTC()}
	if fed.recordDispatchAndReserve(rec) {
		t.Fatal("expected recordDispatchAndReserve to reject unmapped/closed member")
	}
	fed.mu.lockInternal()
	activeCnt := len(fed.operations.activeDispatches)
	fed.mu.unlockInternal()
	if activeCnt != 0 {
		t.Fatalf("expected 0 active dispatches, got %d", activeCnt)
	}

	// Stale point upsert (lower seq) must not overwrite a newer point delete (higher seq).
	fed.mu.Lock()
	fed.memberToPeer[memberKey("swm-l23", "w-1")] = peer
	snap, _ := fed.buildPersistSnapshotLocked()
	fed.mu.Unlock()
	if !fed.recordDispatchAndReserve(rec) {
		t.Fatal("expected live member dispatch to succeed")
	}
	seqDel := fed.persistence.nextRevision()
	seqStale := seqDel - 1
	fed.persistence.persistDispatchPointOrSnapshot(rec, true, snap, seqDel)
	fed.persistence.persistDispatchPointOrSnapshot(rec, false, snap, seqStale)
	loaded, err := fed.persistence.store.LoadAll()
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	if len(loaded.ActiveDispatches) != 0 {
		t.Fatalf("stale upsert resurrected deleted dispatch: %+v", loaded.ActiveDispatches)
	}
}

func TestInboundHelloTimeoutAndAuthError_PreserveActiveStreamsAndCloseCleansDispatches(t *testing.T) {
	dir := t.TempDir()
	peer := syntheticPeerNumber(41)
	fed := newTestFedBridge(t, nil, nil, FederationOptions{
		SelfNumber:        syntheticPeerNumber(40),
		DataDir:           dir,
		WorkspacePeersRaw: peer,
	})
	defer fed.Close()
	sk := streamKey{SwarmID: "swm-l25", MemberName: "w-1"}
	mk := memberKey("swm-l25", "w-1")
	fed.mu.Lock()
	fed.circuits[peer] = &hostCircuit{
		peerNumber: peer,
		callID:     "call-1",
		inbound:    true,
		answered:   true,
		state:      CircuitHandshaking,
		streams:    map[streamKey]*virtualStream{sk: {SwarmID: "swm-l25", MemberName: "w-1", Role: swarm.RoleWorker}},
	}
	fed.callToPeer["call-1"] = peer
	fed.memberToPeer[mk] = peer
	fed.authorizedStreams[peer] = map[streamKey]struct{}{sk: {}}
	fed.operations.recordDispatch(RemoteDispatchRecord{SwarmID: "swm-l25", MemberName: "w-1", TaskName: "s001", Generation: 1, PeerNumber: peer, DispatchedAt: time.Now().UTC()})
	fed.mu.Unlock()

	fed.onHelloTimeout(peer, "call-1")
	info, ok := fed.CircuitInfo(peer)
	if !ok || info.State != CircuitReconnecting || info.StreamCount != 1 {
		t.Fatalf("after onHelloTimeout: ok=%v info=%+v, want reconnecting with 1 stream", ok, info)
	}

	// Simulate a second inbound call that fails auth; stream must still survive.
	fed.mu.Lock()
	fed.circuits[peer].callID = "call-2"
	fed.circuits[peer].state = CircuitHandshaking
	fed.callToPeer["call-2"] = peer
	fed.mu.Unlock()
	fed.rejectCircuitOnAuthError(context.Background(), peer, "call-2")
	info2, ok2 := fed.CircuitInfo(peer)
	if !ok2 || info2.State != CircuitReconnecting || info2.StreamCount != 1 {
		t.Fatalf("after rejectCircuitOnAuthError: ok=%v info=%+v, want reconnecting with 1 stream", ok2, info2)
	}

	// Even if memberToPeer was lost, CloseRemoteMember must still remove active dispatches.
	fed.mu.Lock()
	delete(fed.memberToPeer, mk)
	fed.mu.Unlock()
	if err := fed.CloseRemoteMember(context.Background(), "swm-l25", &swarm.MemberRecord{Name: "w-1"}); err != nil {
		t.Fatalf("CloseRemoteMember: %v", err)
	}
	fed.mu.lockInternal()
	rem := len(fed.operations.activeDispatches)
	fed.mu.unlockInternal()
	if rem != 0 {
		t.Fatalf("expected 0 remaining dispatches after CloseRemoteMember, got %d", rem)
	}
}

// L31: the per-peer git_ref cooldown round-trips through the SQLite circuit record.
func TestPeerGitRefCooldown_PersistsThroughCircuitRecord(t *testing.T) {
	resetGitRefRemoteCooldownForTest()
	t.Cleanup(resetGitRefRemoteCooldownForTest)
	dir := t.TempDir()
	st, err := newSQLFederationStore(filepath.Join(dir, "fed.db"), "")
	if err != nil {
		t.Fatalf("newSQLFederationStore: %v", err)
	}
	defer func() { _ = st.Close() }()

	peer := syntheticPeerNumber(31)
	now := time.Now().UTC()
	recordPeerGitRefFetchFailure(peer, now)
	pc := persistedCircuitLocked(&hostCircuit{peerNumber: peer, state: CircuitOnline, streams: map[streamKey]*virtualStream{}, lastActivity: now})
	if pc.GitRefFailures != 1 || !pc.GitRefCooldownUntil.After(now) {
		t.Fatalf("persisted circuit missing cooldown: %+v", pc)
	}
	fp := &federationPersistence{store: st}
	fp.persistCircuitPointOrSnapshot(pc, false, persistedFederationState{}, 1)

	resetGitRefRemoteCooldownForTest()
	snap, err := st.LoadAll()
	if err != nil || len(snap.Circuits) != 1 {
		t.Fatalf("LoadAll = %+v, %v", snap.Circuits, err)
	}
	got := snap.Circuits[0]
	restorePeerGitRefCooldown(got.PeerNumber, got.GitRefFailures, got.GitRefCooldownUntil)
	if isPeerGitRefHealthyAt(peer, now.Add(time.Minute)) || acquirePeerGitRefProbe(peer, "swm\x00w", now.Add(time.Minute)) {
		t.Fatal("cooldown must survive a persist/load round-trip")
	}
}

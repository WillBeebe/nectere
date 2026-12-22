package comlinkbridge

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func syntheticPeerNumber(i int) string { return fmt.Sprintf("peer%0124d", i) }

func mustOpenSQLFedStore(t *testing.T, dbPath, legacyPath string) *sqlFederationStore {
	t.Helper()
	st, err := newSQLFederationStore(dbPath, legacyPath)
	must(t, err)
	return st
}

func TestFederationSQLiteStore1000x(t *testing.T) {
	dir := t.TempDir()
	legacyPath, dbPath := filepath.Join(dir, FederationStateFilename), filepath.Join(dir, FederationDBFilename)

	for _, tc := range []struct{ set, want string }{{"", FederationStoreSQLite}, {FederationStoreJSON, FederationStoreJSON}, {"", FederationStoreSQLite}} {
		t.Setenv(EnvFederationStore, tc.set)
		check(t, federationStoreBackendFromEnv("") == tc.want, "store(%q) mismatch", tc.set)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	mkChild := func(id, parent, status string, upd time.Time) RemoteChildRecord {
		return RemoteChildRecord{ChildSwarmID: id, ParentSwarmID: parent, Direction: "outbound", Status: status, CreatedAt: now, UpdatedAt: upd}
	}
	rawLeg, err := json.Marshal(persistedFederationState{
		Version: 1, DaemonPubID: strings.Repeat("a", 64), UpdatedAt: now,
		Circuits:        []persistedCircuit{{PeerNumber: syntheticPeerNumber(1), ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now}},
		RemoteChildren:  []RemoteChildRecord{mkChild("swm-legacy-child-0", "swm-legacy-root", "active", now)},
		SeenGrantNonces: []SeenGrantNonce{{Key: "legacy-nonce-0", ExpiresAt: now.Add(time.Hour), SeenAt: now}},
	})
	must(t, err)
	must(t, os.WriteFile(legacyPath, rawLeg, 0o600))
	store := mustOpenSQLFedStore(t, dbPath, legacyPath)
	_, ok, err := store.GetChild("swm-legacy-child-0")
	check(t, err == nil && ok, "legacy child import failed: ok=%v err=%v", ok, err)

	const total, incOps, bridgeIncOps = 20000, 100, 100
	bigSnap := persistedFederationState{Version: 1, UpdatedAt: now, Circuits: []persistedCircuit{{PeerNumber: syntheticPeerNumber(1), ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now}}, RemoteChildren: make([]RemoteChildRecord, total), SeenGrantNonces: make([]SeenGrantNonce, total)}
	for i := range total {
		exp := now.Add(time.Duration(2*i-9999) * time.Second) // first 5000 < now (expired), remaining > now
		bigSnap.RemoteChildren[i] = mkChild(fmt.Sprintf("swm-child-%05d", i), fmt.Sprintf("swm-root-%04d", i/20), "active", now)
		bigSnap.SeenGrantNonces[i] = SeenGrantNonce{Key: fmt.Sprintf("nonce-%05d", i), ExpiresAt: exp, SeenAt: now}
	}
	bulkStart := time.Now()
	must(t, store.SaveSnapshot(bigSnap))
	bulkDur := time.Since(bulkStart)

	incStart := time.Now()
	for i := range incOps {
		must(t, store.UpsertChild(mkChild(fmt.Sprintf("swm-child-%05d", i), fmt.Sprintf("swm-root-%04d", i/20), "completed", now.Add(time.Second))))
	}
	incUpsertPerOp := time.Since(incStart) / incOps

	bigSnap.RemoteChildren[0].Status = "returned"
	diffStart := time.Now()
	must(t, store.SaveSnapshot(bigSnap))
	diffDur := time.Since(diffStart)
	pruned, err := store.PruneExpiredNonces(now)
	check(t, err == nil && pruned == 5000, "PruneExpiredNonces: pruned=%d err=%v", pruned, err)
	must(t, store.Close())

	reloadStart := time.Now()
	bridge := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: dir, StoreBackend: FederationStoreSQLite})
	reloadDur := time.Since(reloadStart)

	bridge.operations.mu.Lock()
	gotChildren, gotNonces, rc0 := len(bridge.operations.remoteChildren), len(bridge.operations.seenGrantNonces), bridge.operations.remoteChildren["swm-child-00000"]
	bridge.operations.mu.Unlock()
	check(t, gotChildren == total && gotNonces == total-5000 && rc0 != nil && rc0.Status == "returned", "reload mismatch: children=%d nonces=%d rc0=%+v", gotChildren, gotNonces, rc0)

	bridgeIncStart := time.Now()
	for i := range bridgeIncOps {
		bridge.UpsertRemoteChild(mkChild(fmt.Sprintf("swm-child-%05d", i), fmt.Sprintf("swm-root-%04d", i/20), "direct_updated", time.Time{}))
	}
	bridgeUpsertPerOp := time.Since(bridgeIncStart) / bridgeIncOps
	check(t, bridgeUpsertPerOp <= 50*time.Millisecond, "bridge.UpsertRemoteChild too slow: %s/op", bridgeUpsertPerOp)
	bridge.Close()

	verifyStore := mustOpenSQLFedStore(t, dbPath, "")
	defer verifyStore.Close()
	gotChild, ok, err := verifyStore.GetChild("swm-child-00042")
	check(t, err == nil && ok && gotChild != nil && gotChild.Status == "direct_updated", "GetChild mismatch: rec=%+v ok=%v err=%v", gotChild, ok, err)
	t.Logf("fed_sqlite_1000x: bulk_40k=%s inc_upsert_avg=%s bridge_upsert_20k_avg=%s diff_1row=%s reload_35k=%s",
		bulkDur.Round(time.Millisecond), incUpsertPerOp.Round(time.Microsecond), bridgeUpsertPerOp.Round(time.Microsecond), diffDur.Round(time.Millisecond), reloadDur.Round(time.Millisecond))
}

func TestFederationStoreDefaultSQLiteAndSetStateDir(t *testing.T) {
	t.Setenv(EnvFederationStore, "")
	now := time.Now().UTC().Truncate(time.Microsecond)
	dir1 := t.TempDir()
	legacySnap := persistedFederationState{
		Version: 1, UpdatedAt: now,
		RemoteChildren:  []RemoteChildRecord{{ChildSwarmID: "swm-legacy-setdir-1", ParentSwarmID: "swm-root-legacy", Direction: "outbound", Status: "active", CreatedAt: now, UpdatedAt: now}},
		SeenGrantNonces: []SeenGrantNonce{{Key: "nonce-legacy-setdir-1", ExpiresAt: now.Add(time.Hour), SeenAt: now}, {Key: "nonce-expired-setdir-0", ExpiresAt: now.Add(-2 * time.Hour), SeenAt: now.Add(-3 * time.Hour)}},
	}
	rawLeg, err := json.Marshal(legacySnap)
	must(t, err)
	must(t, os.WriteFile(filepath.Join(dir1, FederationStateFilename), rawLeg, 0o600))

	bridge := newTestFedBridge(t, nil, nil, FederationOptions{})
	must(t, bridge.SetStateDir(dir1))
	db1Path := filepath.Join(dir1, FederationDBFilename)
	st, err := os.Stat(db1Path)
	check(t, err == nil && st.Mode().Perm() == 0o600, "stat %s: err=%v st=%v", db1Path, err, st)
	rec, ok := bridge.GetRemoteChild("swm-legacy-setdir-1")
	check(t, ok && rec.ParentSwarmID == "swm-root-legacy", "legacy child mismatch: ok=%v rec=%+v", ok, rec)

	bridge.UpsertRemoteChild(RemoteChildRecord{ChildSwarmID: "swm-direct-1", ParentSwarmID: "swm-root-1", Direction: "outbound", Status: "active"})
	bridge.UpsertRemoteChild(RemoteChildRecord{ChildSwarmID: "swm-direct-del", ParentSwarmID: "swm-root-1", Direction: "outbound", Status: "active"})
	bridge.deleteRemoteChild("swm-direct-del")
	check(t, !bridge.CheckAndRecordGrantNonce("nonce-direct-1", now.Add(time.Hour), now) && bridge.CheckAndRecordGrantNonce("nonce-legacy-setdir-1", now.Add(time.Hour), now), "grant nonce replay check failed")

	const workers = 12
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			bridge.UpsertRemoteChild(RemoteChildRecord{ChildSwarmID: fmt.Sprintf("swm-conc-%02d", i), ParentSwarmID: "swm-root-conc", Direction: "outbound", Status: "active"})
			bridge.CheckAndRecordGrantNonce(fmt.Sprintf("nonce-conc-%02d", i), now.Add(time.Hour), now)
			if i%3 == 0 {
				bridge.mu.Lock()
				snap, seq := bridge.buildPersistSnapshotLocked()
				bridge.mu.Unlock()
				bridge.persistSnapshot(snap, seq)
			}
		})
	}
	wg.Wait()

	dir2 := t.TempDir()
	must(t, bridge.SetStateDir(dir2))
	_, err = os.Stat(filepath.Join(dir2, FederationDBFilename))
	must(t, err)

	reader1 := mustOpenSQLFedStore(t, db1Path, "")
	snap1, err := reader1.LoadAll()
	_ = reader1.Close()
	must(t, err)
	hasChild := func(id string) bool {
		return slices.ContainsFunc(snap1.RemoteChildren, func(rc RemoteChildRecord) bool { return rc.ChildSwarmID == id })
	}
	hasNonce := func(k string) bool {
		return slices.ContainsFunc(snap1.SeenGrantNonces, func(gn SeenGrantNonce) bool { return gn.Key == k })
	}
	check(t, !hasChild("swm-direct-del") && hasChild("swm-direct-1") && !hasNonce("nonce-expired-setdir-0") && hasNonce("nonce-direct-1"), "child/nonce set mismatch")
	for i := range workers {
		check(t, hasChild(fmt.Sprintf("swm-conc-%02d", i)) && hasNonce(fmt.Sprintf("nonce-conc-%02d", i)), "concurrent worker %02d missing", i)
	}

	jsonDir := t.TempDir()
	jsonBridge := newTestFedBridge(t, nil, nil, FederationOptions{StoreBackend: FederationStoreJSON})
	must(t, jsonBridge.SetStateDir(jsonDir))
	jsonBridge.UpsertRemoteChild(RemoteChildRecord{ChildSwarmID: "swm-json-only-1", ParentSwarmID: "swm-root-json", Direction: "outbound", Status: "active"})
	stJ, errJ := os.Stat(filepath.Join(jsonDir, FederationStateFilename))
	_, errDB := os.Stat(filepath.Join(jsonDir, FederationDBFilename))
	check(t, errJ == nil && stJ.Mode().Perm() == 0o600 && errDB != nil, "json mode file checks: errJ=%v st=%v errDB=%v", errJ, stJ, errDB)
}

func TestWorkspaceDigestAndPrefixSummary1000x(t *testing.T) {
	const totalRoots, swarmsPerRoot, hosts, repoFP = 1000, 20, 16, "79c9b2bdbeab425ae217db91"
	now := time.Now().UTC()
	maxHostFrameBytes := 0
	for h := range hosts {
		peer := syntheticPeerNumber(h + 1)
		sessions := make([]swarm.RemoteWorkspaceSession, 0, (totalRoots/hosts+1)*swarmsPerRoot)
		for r := h; r < totalRoots; r += hosts {
			rootID, svcDir := fmt.Sprintf("swm-r%04d", r), fmt.Sprintf("services/svc_%02d/mod_%02d", r%32, r%8)
			for c := range swarmsPerRoot {
				sid := rootID
				if c > 0 {
					sid = fmt.Sprintf("%s-c%02d", rootID, c)
				}
				sessions = append(sessions, swarm.RemoteWorkspaceSession{PeerNumber: peer, RepoFingerprint: repoFP, RootSwarmID: rootID, SessionID: sid, Kind: "swarm", Title: fmt.Sprintf("Tree %04d node %02d", r, c), WritePaths: []string{fmt.Sprintf("%s/pkg_%02d/file_a.go", svcDir, c), fmt.Sprintf("%s/pkg_%02d/file_b.go", svcDir, c)}, LeaseSeq: uint64(c + 1), UpdatedAt: now, ExpiresAt: now.Add(90 * time.Second)})
			}
		}
		summarized := SummarizeWorkspaceAnnounce(swarm.RemoteWorkspaceAnnounce{HostLabel: fmt.Sprintf("workstation-%02d", h+1), RepoFingerprint: repoFP, Branch: "main", Sessions: sessions, Timestamp: now, TTLSeconds: 90}, 2)
		check(t, len(summarized.Sessions) == len(sessions)/swarmsPerRoot, "host %d roots=%d", h, len(summarized.Sessions))
		raw, err := fitWorkspaceAnnounceFrame(summarized, FrameChunkTriggerBytes)
		check(t, err == nil && len(raw) <= FrameChunkTriggerBytes, "host %d frame %d err=%v", h, len(raw), err)
		maxHostFrameBytes = max(maxHostFrameBytes, len(raw))
		for _, s := range FilterWorkspaceAnnounceByPrefixes(summarized, []string{"services/svc_00"}).Sessions {
			check(t, !slices.ContainsFunc(s.WritePaths, func(wp string) bool { return !strings.HasPrefix(wp, "services/svc_00") && wp != "services" }), "leaked path in %+v", s.WritePaths)
		}
	}

	selfNum, peerNum := syntheticPeerNumber(100), syntheticPeerNumber(200)
	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	bridge := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum, WorkspacePeersRaw: peerNum, HostLabel: "workstation-01"})
	seedCircuit(bridge, peerNum, "call-ws-1", ComlinkProtoV2, true, HostCapacity{})

	sample := swarm.RemoteWorkspaceAnnounce{RepoFingerprint: repoFP, Timestamp: now, Sessions: []swarm.RemoteWorkspaceSession{{PeerNumber: selfNum, RepoFingerprint: repoFP, RootSwarmID: "swm-r1", SessionID: "swm-r1", WritePaths: []string{"internal/swarm/engine.go"}, LeaseSeq: 1, UpdatedAt: now}}}
	sentAnn, sentDig, err := bridge.SendWorkspaceDigestIfChanged(context.Background(), peerNum, sample)
	check(t, err == nil && sentAnn && !sentDig, "first send: %v/%v/%v", sentAnn, sentDig, err)
	frame1 := <-srv.sayCh

	sample.Timestamp = now.Add(30 * time.Second)
	sentAnn, sentDig, err = bridge.SendWorkspaceDigestIfChanged(context.Background(), peerNum, sample)
	frame2 := <-srv.sayCh
	check(t, err == nil && !sentAnn && sentDig && strings.Contains(frame2.Text, `"nectere_op":"workspace_digest"`) && len(frame2.Text) <= 400, "steady send: %v/%v len=%d", sentAnn, sentDig, len(frame2.Text))

	bridge.handleSay(context.Background(), Event{Type: "say", Call: "call-ws-1", From: peerNum, Text: mustMarshalOp(remoteOpMessage{NectereOp: OpWorkspaceDigest, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(), WorkspaceDigests: map[string]string{repoFP: strings.Repeat("e", 64)}})})
	check(t, strings.Contains((<-srv.sayCh).Text, `"nectere_op":"workspace_digest_req"`), "expected workspace_digest_req")
	t.Logf("ws_digest_1000x: total_swarms=%d hosts=%d max_host_frame_bytes=%d initial_bytes=%d digest_bytes=%d", totalRoots*swarmsPerRoot, hosts, maxHostFrameBytes, len(frame1.Text), len(frame2.Text))
}

func TestDualLaneControlOverBulkAndGitRefPromotion(t *testing.T) {
	t.Setenv(EnvComlinkEventRingCap, "16384")
	t.Setenv(EnvComlinkMaxInFlightTransfers, "1024")
	t.Setenv(EnvComlinkMaxRepoTips, "64")
	check(t, EventRingCapFromEnv() == 16384 && MaxInFlightTransfersFromEnv() == 1024 && MaxRepoSyncTipsFromEnv() == 64, "env limits mismatch")

	selfNum, peerNum := syntheticPeerNumber(10), syntheticPeerNumber(20)
	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	bridge := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum, DualLane: true})
	seedCircuit(bridge, peerNum, "call-ctrl-1", ComlinkProtoV2, true, HostCapacity{})
	must(t, bridge.BindBulkCall(peerNum, "call-bulk-1"))

	payload := make([]byte, ChunkRawBytes+128)
	_, _ = rand.Read(payload)
	_, _, err := bridge.SendTransfer(context.Background(), peerNum, "swm-1", "w1", "t1", ChunkKindArtifact, payload)
	must(t, err)
	for i := range 2 {
		check(t, (<-srv.sayCh).Call == "call-bulk-1", "chunk %d not on bulk call", i)
	}

	bridge.flushQueuedItems(context.Background(), client, peerNum, "call-ctrl-1", []queuedOutbound{
		{MsgID: "m-chunk", Op: OpArtifactChunk, Ephemeral: true, FrameJSON: `{"nectere_op":"artifact_chunk"}`},
		{MsgID: "m-ctrl", Op: OpTaskDispatch, FrameJSON: `{"nectere_op":"task_dispatch"}`},
	})
	f1, f2 := <-srv.sayCh, <-srv.sayCh
	check(t, f1.Call == "call-ctrl-1" && f2.Call == "call-bulk-1", "lane mismatch: (%s, %s)", f1.Call, f2.Call)
	check(t, bridge.handleCircuitDrop(Event{Type: "hangup", Call: "call-bulk-1"}), "handleCircuitDrop did not claim bulk call")
	_, _, err = bridge.SendTransfer(context.Background(), peerNum, "swm-1", "w1", "t1", ChunkKindArtifact, []byte("fallback"))
	must(t, err)
	check(t, (<-srv.sayCh).Call == "call-ctrl-1", "fallback not on ctrl call")

	_, work, _, _ := setupClonedTestRepos(t, "origin", false, 0)
	gitCommitFile(t, work, "README.md", "init\n", "base")
	baseSHA := runTestGit(t, work, "rev-parse", "HEAD")

	t.Setenv(EnvComlinkGitRefThresholdKB, "8")
	blob := make([]byte, 32*1024)
	_, _ = rand.Read(blob)
	for _, tc := range []struct{ task, file, body, want string }{{"t_small", "small.txt", "tiny\n", CodeSyncModeGitBundle}, {"t_large", "blob.bin", string(blob), CodeSyncModeGitRef}} {
		gitCommitFile(t, work, tc.file, tc.body, tc.task)
		prep, err := PrepareCodeSync(context.Background(), PrepareCodeSyncRequest{RepoDir: work, SwarmID: "swm-sync-1", TaskName: tc.task, Generation: 1, Direction: CodeSyncDirectionOut, PeerTips: []string{baseSHA}, LocalGitRemote: "origin", PeerSupportsGitRefRemote: true})
		check(t, err == nil && prep.Spec.Mode == tc.want, "%s mode=%q want=%q err=%v", tc.task, prep.Spec.Mode, tc.want, err)
	}
	// Interactive auth remotes (corp-auth://) must stay on E2EE git_bundle up to MaxBundleBytes
	// so headless remote workers without an interactive auth session never fail fetching disjoint refs.
	runTestGit(t, work, "remote", "add", "corp", "corp-auth://user/test/repo")
	prepSSO, err := PrepareCodeSync(context.Background(), PrepareCodeSyncRequest{RepoDir: work, SwarmID: "swm-sync-1", TaskName: "t_sso_bundle", Generation: 1, Direction: CodeSyncDirectionIn, PeerTips: []string{baseSHA}, LocalGitRemote: "corp", PeerSupportsGitRefRemote: true})
	check(t, err == nil && prepSSO.Spec.Mode == CodeSyncModeGitBundle && len(prepSSO.BundleBytes) > 8*1024, "sso remote should keep E2EE git_bundle under MaxBundleBytes: prep=%+v err=%v", prepSSO, err)
	// Ad-hoc local repos without the configured LocalGitRemote (e.g., git init with no origin)
	// must stay on E2EE git_bundle rather than failing with "remote origin is not configured".
	prepNoRemote, err := PrepareCodeSync(context.Background(), PrepareCodeSyncRequest{RepoDir: work, SwarmID: "swm-sync-1", TaskName: "t_missing_remote", Generation: 1, Direction: CodeSyncDirectionIn, PeerTips: []string{baseSHA}, LocalGitRemote: "no_such_remote", PeerSupportsGitRefRemote: true})
	check(t, err == nil && prepNoRemote.Spec.Mode == CodeSyncModeGitBundle && len(prepNoRemote.BundleBytes) > 8*1024, "unconfigured remote should keep E2EE git_bundle: prep=%+v err=%v", prepNoRemote, err)
}

func TestSelectBestRemotePeerCapacityScoring(t *testing.T) {
	now := time.Now().UTC()
	bridge := newTestFedBridge(t, nil, nil, FederationOptions{})

	addPeer := func(idx, free int, rtt, wake int64, role string, gitRef bool, gPct, aPct, bPct int, bName string, updated time.Time) string {
		p := syntheticPeerNumber(idx)
		seedCircuit(bridge, p, fmt.Sprintf("call-%d", idx), ComlinkProtoV2, true, HostCapacity{
			MaxLocalWorkers: 64, ActiveWorkers: 64 - free, FreeSlots: free, ActiveSwarms: 40, WakeP95Ms: wake, RTTMs: rtt,
			RoleHint: role, SupportsGitRefRemote: gitRef,
			FamilyQuotaPct: map[string]int{"google": gPct, "anthropic": aPct}, BucketQuotaPct: map[string]int{bName: bPct}, UpdatedAt: updated,
		})
		return p
	}
	for i := 1; i <= 11; i++ {
		addPeer(i, 16, 35, 2500, "general", true, 80, 40, 40, "anthropic-3p", now)
	}
	addPeer(12, 60, 140, 4000, "edge", false, 95, 90, 90, "anthropic-3p", now)
	addPeer(13, 64, 0, 0, "verifier_farm", true, 0, 100, 100, "anthropic-3p", now.Add(-3*time.Minute))
	addPeer(14, 64, 0, 0, "verifier_farm", true, 0, 100, 2, "anthropic-3p", now)
	wantVer := addPeer(15, 52, 12, 400, "verifier_farm", true, 95, 85, 85, "anthropic-3p", now)
	wantWork := addPeer(16, 60, 8, 300, "worker", true, 99, 20, 99, "flash-lite", now)

	gotV, okV := bridge.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "anthropic", TargetBucket: "anthropic-3p", PreferredRole: "verifier_farm", RequireGitRef: true, Now: now})
	check(t, okV && gotV == wantVer, "verifier=%q ok=%v want=%q", gotV, okV, wantVer)
	gotW, okW := bridge.SelectBestRemotePeer(PeerSelectionRequest{TargetFamily: "google", TargetBucket: "flash-lite", PreferredRole: "worker", RequireGitRef: true, Now: now})
	check(t, okW && gotW == wantWork, "worker=%q ok=%v want=%q", gotW, okW, wantWork)
}

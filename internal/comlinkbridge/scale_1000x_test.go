package comlinkbridge

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func syntheticPeerNumber(i int) string {
	return fmt.Sprintf("peer%0124d", i)
}

func TestFederationSQLiteStore1000x(t *testing.T) {
	dir := t.TempDir()
	legacyPath := filepath.Join(dir, FederationStateFilename)
	dbPath := filepath.Join(dir, FederationDBFilename)

	// 1. Default backend is "sqlite" with explicit "json" opt-out rollback.
	t.Setenv(EnvFederationStore, "")
	if got := federationStoreBackendFromEnv(""); got != FederationStoreSQLite {
		t.Fatalf("expected default federation store %q, got %q", FederationStoreSQLite, got)
	}
	t.Setenv(EnvFederationStore, FederationStoreJSON)
	if got := federationStoreBackendFromEnv(""); got != FederationStoreJSON {
		t.Fatalf("expected %s=%s rollback to %q, got %q", EnvFederationStore, FederationStoreJSON, FederationStoreJSON, got)
	}
	t.Setenv(EnvFederationStore, "")

	// 2. Seed legacy JSON file and verify one-shot automatic import on first sqlite open.
	now := time.Now().UTC().Truncate(time.Microsecond)
	legacyPeer := syntheticPeerNumber(1)
	legacySnap := persistedFederationState{
		Version:     1,
		DaemonPubID: strings.Repeat("a", 64),
		UpdatedAt:   now,
		Circuits: []persistedCircuit{{
			PeerNumber:   legacyPeer,
			ProtoVersion: ComlinkProtoV2,
			State:        CircuitOnline,
			UpdatedAt:    now,
		}},
		RemoteChildren: []RemoteChildRecord{{
			ChildSwarmID:  "swm-legacy-child-0",
			ParentSwarmID: "swm-legacy-root",
			Direction:     "outbound",
			Status:        "active",
			CreatedAt:     now,
			UpdatedAt:     now,
		}},
		SeenGrantNonces: []SeenGrantNonce{{
			Key:       "legacy-nonce-0",
			ExpiresAt: now.Add(time.Hour),
			SeenAt:    now,
		}},
	}
	rawLegacy, err := json.Marshal(legacySnap)
	if err != nil {
		t.Fatalf("marshal legacy snapshot: %v", err)
	}
	if err := os.WriteFile(legacyPath, rawLegacy, 0o600); err != nil {
		t.Fatalf("write legacy snapshot: %v", err)
	}

	store, err := newSQLFederationStore(dbPath, legacyPath)
	if err != nil {
		t.Fatalf("newSQLFederationStore: %v", err)
	}
	if _, ok, err := store.GetChild("swm-legacy-child-0"); err != nil || !ok {
		t.Fatalf("expected imported legacy child record, ok=%v err=%v", ok, err)
	}

	// 3. Populate 20,000 RemoteChildRecords + 20,000 SeenGrantNonces in a single WAL transaction.
	const total = 20000
	bigSnap := persistedFederationState{
		Version:         1,
		UpdatedAt:       now,
		Circuits:        legacySnap.Circuits,
		RemoteChildren:  make([]RemoteChildRecord, 0, total),
		SeenGrantNonces: make([]SeenGrantNonce, 0, total),
	}
	for i := 0; i < total; i++ {
		exp := now.Add(time.Hour)
		if i < 5000 {
			exp = now.Add(-time.Minute)
		}
		bigSnap.RemoteChildren = append(bigSnap.RemoteChildren, RemoteChildRecord{
			ChildSwarmID:  fmt.Sprintf("swm-child-%05d", i),
			ParentSwarmID: fmt.Sprintf("swm-root-%04d", i/20),
			Direction:     "outbound",
			Status:        "active",
			CreatedAt:     now,
			UpdatedAt:     now,
		})
		bigSnap.SeenGrantNonces = append(bigSnap.SeenGrantNonces, SeenGrantNonce{
			Key:       fmt.Sprintf("nonce-%05d", i),
			ExpiresAt: exp,
			SeenAt:    now,
		})
	}
	bulkStart := time.Now()
	if err := store.SaveSnapshot(bigSnap); err != nil {
		t.Fatalf("SaveSnapshot(20k+20k): %v", err)
	}
	bulkDur := time.Since(bulkStart)

	// 4. Measure steady-state O(1) incremental UpsertChild & GetChild latency at 20k table size.
	const incOps = 100
	incStart := time.Now()
	for i := 0; i < incOps; i++ {
		if err := store.UpsertChild(RemoteChildRecord{
			ChildSwarmID:  fmt.Sprintf("swm-child-%05d", i),
			ParentSwarmID: fmt.Sprintf("swm-root-%04d", i/20),
			Direction:     "outbound",
			Status:        "completed",
			CreatedAt:     now,
			UpdatedAt:     now.Add(time.Second),
		}); err != nil {
			t.Fatalf("UpsertChild(%d): %v", i, err)
		}
	}
	incUpsertPerOp := time.Since(incStart) / incOps

	// No-op incremental diff on 20k records with 1 dirty child writes only 1 row.
	bigSnap.RemoteChildren[0].Status = "returned"
	diffStart := time.Now()
	if err := store.SaveSnapshot(bigSnap); err != nil {
		t.Fatalf("SaveSnapshot(1-row delta): %v", err)
	}
	diffDur := time.Since(diffStart)

	pruned, err := store.PruneExpiredNonces(now)
	if err != nil {
		t.Fatalf("PruneExpiredNonces: %v", err)
	}
	if pruned != 5000 {
		t.Fatalf("expected 5000 pruned expired nonces, got %d", pruned)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("store.Close: %v", err)
	}

	// 5. Reopen via FederationBridge with StoreBackend="sqlite" and confirm full reload integrity.
	reloadStart := time.Now()
	bridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		DataDir:      dir,
		StoreBackend: FederationStoreSQLite,
	})
	reloadDur := time.Since(reloadStart)
	defer bridge.Close()

	bridge.mu.Lock()
	gotChildren := len(bridge.remoteChildren)
	gotNonces := len(bridge.seenGrantNonces)
	gotStatus := ""
	if rc := bridge.remoteChildren["swm-child-00000"]; rc != nil {
		gotStatus = rc.Status
	}
	bridge.mu.Unlock()
	if gotChildren != total {
		t.Fatalf("reloaded remoteChildren=%d, want %d", gotChildren, total)
	}
	if gotNonces != total-5000 {
		t.Fatalf("reloaded seenGrantNonces=%d, want %d", gotNonces, total-5000)
	}
	if gotStatus != "returned" {
		t.Fatalf("reloaded swm-child-00000 status=%q, want returned", gotStatus)
	}

	// 6. Measure FederationBridge.UpsertRemoteChild O(1) incremental SQLite path at 20,000 existing records.
	const bridgeIncOps = 100
	bridgeIncStart := time.Now()
	for i := 0; i < bridgeIncOps; i++ {
		bridge.UpsertRemoteChild(RemoteChildRecord{
			ChildSwarmID:  fmt.Sprintf("swm-child-%05d", i),
			ParentSwarmID: fmt.Sprintf("swm-root-%04d", i/20),
			Direction:     "outbound",
			Status:        "direct_updated",
			CreatedAt:     now,
		})
	}
	bridgeUpsertPerOp := time.Since(bridgeIncStart) / bridgeIncOps
	if bridgeUpsertPerOp > 50*time.Millisecond {
		t.Fatalf("bridge.UpsertRemoteChild at 20k records too slow: %s/op (expected O(1) direct SQLite)", bridgeUpsertPerOp)
	}
	bridge.Close()

	// Confirm direct UpsertRemoteChild writes persisted durably to SQLite.
	verifyStore, err := newSQLFederationStore(dbPath, "")
	if err != nil {
		t.Fatalf("reopen verifyStore: %v", err)
	}
	defer verifyStore.Close()
	gotChild, ok, err := verifyStore.GetChild("swm-child-00042")
	if err != nil || !ok || gotChild == nil || gotChild.Status != "direct_updated" {
		t.Fatalf("expected persisted direct_updated for swm-child-00042, got rec=%+v ok=%v err=%v", gotChild, ok, err)
	}

	t.Logf("fed_sqlite_1000x: bulk_40k=%s inc_upsert_avg=%s bridge_upsert_20k_avg=%s diff_1row=%s reload_35k=%s",
		bulkDur.Round(time.Millisecond), incUpsertPerOp.Round(time.Microsecond), bridgeUpsertPerOp.Round(time.Microsecond), diffDur.Round(time.Millisecond), reloadDur.Round(time.Millisecond))
}

func TestFederationStoreDefaultSQLiteAndSetStateDir(t *testing.T) {
	t.Setenv(EnvFederationStore, "")
	now := time.Now().UTC().Truncate(time.Microsecond)

	// 1. Pre-seed legacy comlink_federation.json in dir1; SetStateDir must open comlink_federation.db
	//    and auto-import legacy records once.
	dir1 := t.TempDir()
	legacyPath := filepath.Join(dir1, FederationStateFilename)
	legacySnap := persistedFederationState{
		Version:   1,
		UpdatedAt: now,
		RemoteChildren: []RemoteChildRecord{{
			ChildSwarmID:  "swm-legacy-setdir-1",
			ParentSwarmID: "swm-root-legacy",
			Direction:     "outbound",
			Status:        "active",
			CreatedAt:     now,
			UpdatedAt:     now,
		}},
		SeenGrantNonces: []SeenGrantNonce{{
			Key:       "nonce-legacy-setdir-1",
			ExpiresAt: now.Add(time.Hour),
			SeenAt:    now,
		}, {
			Key:       "nonce-expired-setdir-0",
			ExpiresAt: now.Add(-2 * time.Hour),
			SeenAt:    now.Add(-3 * time.Hour),
		}},
	}
	rawLegacy, err := json.Marshal(legacySnap)
	if err != nil {
		t.Fatalf("marshal legacy snap: %v", err)
	}
	if err := os.WriteFile(legacyPath, rawLegacy, 0o600); err != nil {
		t.Fatalf("write legacy json: %v", err)
	}

	bridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{})
	defer bridge.Close()
	if err := bridge.SetStateDir(dir1); err != nil {
		t.Fatalf("SetStateDir(dir1): %v", err)
	}
	db1Path := filepath.Join(dir1, FederationDBFilename)
	if st, err := os.Stat(db1Path); err != nil {
		t.Fatalf("expected %s created by SetStateDir: %v", db1Path, err)
	} else if st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 perms on %s, got %o", db1Path, st.Mode().Perm())
	}
	if rec, ok := bridge.GetRemoteChild("swm-legacy-setdir-1"); !ok || rec.ParentSwarmID != "swm-root-legacy" {
		t.Fatalf("expected legacy child imported via SetStateDir, got ok=%v rec=%+v", ok, rec)
	}

	// Direct O(1) SQLite ops: UpsertRemoteChild, deleteRemoteChild, CheckAndRecordGrantNonce (with expired pruning).
	bridge.UpsertRemoteChild(RemoteChildRecord{
		ChildSwarmID:  "swm-direct-1",
		ParentSwarmID: "swm-root-1",
		Direction:     "outbound",
		Status:        "active",
	})
	bridge.UpsertRemoteChild(RemoteChildRecord{
		ChildSwarmID:  "swm-direct-del",
		ParentSwarmID: "swm-root-1",
		Direction:     "outbound",
		Status:        "active",
	})
	bridge.deleteRemoteChild("swm-direct-del")
	if replay := bridge.CheckAndRecordGrantNonce("nonce-direct-1", now.Add(time.Hour), now); replay {
		t.Fatalf("expected fresh nonce-direct-1 not to be replay")
	}
	if replay := bridge.CheckAndRecordGrantNonce("nonce-legacy-setdir-1", now.Add(time.Hour), now); !replay {
		t.Fatalf("expected imported legacy nonce to be detected as replay")
	}

	// Concurrent distinct-key writes + full snapshot must NEVER drop any distinct key.
	const workers = 12
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			cid := fmt.Sprintf("swm-conc-%02d", i)
			bridge.UpsertRemoteChild(RemoteChildRecord{
				ChildSwarmID:  cid,
				ParentSwarmID: "swm-root-conc",
				Direction:     "outbound",
				Status:        "active",
			})
			bridge.CheckAndRecordGrantNonce(fmt.Sprintf("nonce-conc-%02d", i), now.Add(time.Hour), now)
			if i%3 == 0 {
				bridge.mu.Lock()
				snap, seq := bridge.buildPersistSnapshotLocked()
				bridge.mu.Unlock()
				bridge.persistSnapshot(snap, seq)
			}
		}()
	}
	wg.Wait()

	// Switching SetStateDir(dir2) closes prior dir1 store cleanly and opens dir2 DB.
	dir2 := t.TempDir()
	if err := bridge.SetStateDir(dir2); err != nil {
		t.Fatalf("SetStateDir(dir2): %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir2, FederationDBFilename)); err != nil {
		t.Fatalf("expected dir2 sqlite db: %v", err)
	}

	// Verify dir1 SQLite DB persisted all direct writes, deletions, expired-nonce prunes, and concurrent keys.
	reader1, err := newSQLFederationStore(db1Path, "")
	if err != nil {
		t.Fatalf("reopen dir1 db: %v", err)
	}
	snap1, err := reader1.LoadAll()
	_ = reader1.Close()
	if err != nil {
		t.Fatalf("LoadAll dir1: %v", err)
	}
	childMap := make(map[string]RemoteChildRecord, len(snap1.RemoteChildren))
	for _, rc := range snap1.RemoteChildren {
		childMap[rc.ChildSwarmID] = rc
	}
	if _, deletedStillPresent := childMap["swm-direct-del"]; deletedStillPresent {
		t.Fatalf("expected deleted child swm-direct-del absent from sqlite db")
	}
	if _, ok := childMap["swm-direct-1"]; !ok {
		t.Fatalf("expected swm-direct-1 persisted in sqlite db")
	}
	for i := 0; i < workers; i++ {
		cid := fmt.Sprintf("swm-conc-%02d", i)
		if _, ok := childMap[cid]; !ok {
			t.Fatalf("concurrent distinct child key %q dropped from sqlite db", cid)
		}
	}
	nonceMap := make(map[string]SeenGrantNonce, len(snap1.SeenGrantNonces))
	for _, gn := range snap1.SeenGrantNonces {
		nonceMap[gn.Key] = gn
	}
	if _, expiredPresent := nonceMap["nonce-expired-setdir-0"]; expiredPresent {
		t.Fatalf("expected expired nonce-expired-setdir-0 pruned from sqlite db")
	}
	if _, ok := nonceMap["nonce-direct-1"]; !ok {
		t.Fatalf("expected nonce-direct-1 persisted in sqlite db")
	}
	for i := 0; i < workers; i++ {
		nk := fmt.Sprintf("nonce-conc-%02d", i)
		if _, ok := nonceMap[nk]; !ok {
			t.Fatalf("concurrent distinct nonce key %q dropped from sqlite db", nk)
		}
	}

	// 2. Explicit StoreBackend: FederationStoreJSON writes 0600 comlink_federation.json and no sqlite DB.
	jsonDir := t.TempDir()
	jsonBridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		StoreBackend: FederationStoreJSON,
	})
	defer jsonBridge.Close()
	if err := jsonBridge.SetStateDir(jsonDir); err != nil {
		t.Fatalf("jsonBridge.SetStateDir: %v", err)
	}
	jsonBridge.UpsertRemoteChild(RemoteChildRecord{
		ChildSwarmID:  "swm-json-only-1",
		ParentSwarmID: "swm-root-json",
		Direction:     "outbound",
		Status:        "active",
	})
	jsonPath := filepath.Join(jsonDir, FederationStateFilename)
	st, err := os.Stat(jsonPath)
	if err != nil {
		t.Fatalf("expected %s to exist in json mode: %v", jsonPath, err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on %s, got %o", jsonPath, st.Mode().Perm())
	}
	if _, err := os.Stat(filepath.Join(jsonDir, FederationDBFilename)); err == nil {
		t.Fatalf("did not expect %s in explicit json mode", FederationDBFilename)
	}
}

func TestWorkspaceDigestAndPrefixSummary1000x(t *testing.T) {
	// 1. Simulate 1,000 root trees x 20 swarms = 20,000 sessions partitioned across 16 peer hosts.
	const totalRoots = 1000
	const swarmsPerRoot = 20
	const hosts = 16
	const repoFP = "79c9b2bdbeab425ae217db91"
	now := time.Now().UTC()

	maxHostFrameBytes := 0
	for h := 0; h < hosts; h++ {
		peer := syntheticPeerNumber(h + 1)
		sessions := make([]swarm.RemoteWorkspaceSession, 0, (totalRoots/hosts+1)*swarmsPerRoot)
		for r := h; r < totalRoots; r += hosts {
			rootID := fmt.Sprintf("swm-r%04d", r)
			svcDir := fmt.Sprintf("services/svc_%02d/mod_%02d", r%32, r%8)
			for c := 0; c < swarmsPerRoot; c++ {
				sid := rootID
				if c > 0 {
					sid = fmt.Sprintf("%s-c%02d", rootID, c)
				}
				sessions = append(sessions, swarm.RemoteWorkspaceSession{
					PeerNumber:      peer,
					RepoFingerprint: repoFP,
					RootSwarmID:     rootID,
					SessionID:       sid,
					Kind:            "swarm",
					Title:           fmt.Sprintf("Tree %04d node %02d", r, c),
					WritePaths: []string{
						fmt.Sprintf("%s/pkg_%02d/file_a.go", svcDir, c),
						fmt.Sprintf("%s/pkg_%02d/file_b.go", svcDir, c),
					},
					LeaseSeq:  uint64(c + 1),
					UpdatedAt: now,
					ExpiresAt: now.Add(90 * time.Second),
				})
			}
		}
		ann := swarm.RemoteWorkspaceAnnounce{
			HostLabel:       fmt.Sprintf("peer-%02d", h+1),
			RepoFingerprint: repoFP,
			Branch:          "main",
			Sessions:        sessions,
			Timestamp:       now,
			TTLSeconds:      90,
		}
		summarized := SummarizeWorkspaceAnnounce(ann, 2)
		wantRoots := len(sessions) / swarmsPerRoot
		if len(summarized.Sessions) != wantRoots {
			t.Fatalf("host %d: expected %d summarized roots from %d swarms, got %d", h, wantRoots, len(sessions), len(summarized.Sessions))
		}
		raw, err := fitWorkspaceAnnounceFrame(summarized, FrameChunkTriggerBytes)
		if err != nil {
			t.Fatalf("host %d fitWorkspaceAnnounceFrame: %v", h, err)
		}
		if len(raw) > FrameChunkTriggerBytes {
			t.Fatalf("host %d announce frame %d > %d", h, len(raw), FrameChunkTriggerBytes)
		}
		if len(raw) > maxHostFrameBytes {
			maxHostFrameBytes = len(raw)
		}

		// Shard filtering retains only matching prefixes.
		filtered := FilterWorkspaceAnnounceByPrefixes(summarized, []string{"services/svc_00"})
		for _, s := range filtered.Sessions {
			for _, wp := range s.WritePaths {
				if !strings.HasPrefix(wp, "services/svc_00") && wp != "services" {
					t.Fatalf("unexpected leaked path %q after prefix filter", wp)
				}
			}
		}
	}

	// 2. Digest is invariant to volatile Timestamp/ExpiresAt and suppresses redundant announces on wire.
	selfNum := syntheticPeerNumber(100)
	peerNum := syntheticPeerNumber(200)
	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	defer client.Close()

	bridge := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber:        selfNum,
		WorkspacePeersRaw: peerNum,
		HostLabel:         "peer-01",
	})
	defer bridge.Close()

	bridge.mu.Lock()
	bridge.circuits[peerNum] = &hostCircuit{
		peerNumber:    peerNum,
		callID:        "call-ws-1",
		state:         CircuitOnline,
		answered:      true,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		streams:       make(map[streamKey]*virtualStream),
		protocols:     make(map[string]string),
	}
	bridge.callToPeer["call-ws-1"] = peerNum
	bridge.mu.Unlock()

	sample := swarm.RemoteWorkspaceAnnounce{
		RepoFingerprint: repoFP,
		Sessions: []swarm.RemoteWorkspaceSession{{
			PeerNumber:      selfNum,
			RepoFingerprint: repoFP,
			RootSwarmID:     "swm-r1",
			SessionID:       "swm-r1",
			WritePaths:      []string{"internal/swarm/engine.go"},
			LeaseSeq:        1,
			UpdatedAt:       now,
		}},
		Timestamp: now,
	}
	sentAnn, sentDig, err := bridge.SendWorkspaceDigestIfChanged(context.Background(), peerNum, sample)
	if err != nil || !sentAnn || sentDig {
		t.Fatalf("first send expected announce, got ann=%v dig=%v err=%v", sentAnn, sentDig, err)
	}
	frame1 := <-srv.sayCh

	// Advance timestamp only — digest must match and emit compact OpWorkspaceDigest (<400 B).
	sample.Timestamp = now.Add(30 * time.Second)
	sentAnn, sentDig, err = bridge.SendWorkspaceDigestIfChanged(context.Background(), peerNum, sample)
	if err != nil || sentAnn || !sentDig {
		t.Fatalf("steady-state send expected digest, got ann=%v dig=%v err=%v", sentAnn, sentDig, err)
	}
	frame2 := <-srv.sayCh
	if !strings.Contains(frame2.Text, `"nectere_op":"workspace_digest"`) || len(frame2.Text) > 400 {
		t.Fatalf("expected compact workspace_digest frame (<400 B), got len=%d text=%s", len(frame2.Text), frame2.Text)
	}

	// Inbound mismatched workspace_digest triggers OpWorkspaceDigestReq.
	mismatchRaw, _ := json.Marshal(remoteOpMessage{
		NectereOp:        OpWorkspaceDigest,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            newMsgID(),
		WorkspaceDigests: map[string]string{repoFP: strings.Repeat("e", 64)},
	})
	bridge.handleSay(context.Background(), Event{Type: "say", Call: "call-ws-1", From: peerNum, Text: string(mismatchRaw)})
	frame3 := <-srv.sayCh
	if !strings.Contains(frame3.Text, `"nectere_op":"workspace_digest_req"`) {
		t.Fatalf("expected workspace_digest_req on mismatch, got %s", frame3.Text)
	}
	t.Logf("ws_digest_1000x: total_swarms=%d hosts=%d max_host_frame_bytes=%d initial_bytes=%d digest_bytes=%d",
		totalRoots*swarmsPerRoot, hosts, maxHostFrameBytes, len(frame1.Text), len(frame2.Text))
}

func TestDualLaneControlOverBulkAndGitRefPromotion(t *testing.T) {
	// 1. Env-tunable limits obey bounds and clamps.
	t.Setenv(EnvComlinkEventRingCap, "16384")
	if got := EventRingCapFromEnv(); got != 16384 {
		t.Fatalf("EventRingCapFromEnv=%d, want 16384", got)
	}
	t.Setenv(EnvComlinkMaxInFlightTransfers, "1024")
	if got := MaxInFlightTransfersFromEnv(); got != 1024 {
		t.Fatalf("MaxInFlightTransfersFromEnv=%d, want 1024", got)
	}
	t.Setenv(EnvComlinkMaxRepoTips, "64")
	if got := MaxRepoSyncTipsFromEnv(); got != 64 {
		t.Fatalf("MaxRepoSyncTipsFromEnv=%d, want 64", got)
	}

	// 2. Dual-lane circuit routes OpArtifactChunk onto bulkCallID while control stays on callID.
	selfNum := syntheticPeerNumber(10)
	peerNum := syntheticPeerNumber(20)
	client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
	defer client.Close()

	bridge := NewFederationBridgeWithOptions(client, nil, FederationOptions{
		SelfNumber: selfNum,
		DualLane:   true,
	})
	defer bridge.Close()

	bridge.mu.Lock()
	bridge.circuits[peerNum] = &hostCircuit{
		peerNumber:    peerNum,
		callID:        "call-ctrl-1",
		state:         CircuitOnline,
		answered:      true,
		protoVersion:  ComlinkProtoV2,
		helloVerified: true,
		streams:       make(map[streamKey]*virtualStream),
		protocols:     make(map[string]string),
	}
	bridge.callToPeer["call-ctrl-1"] = peerNum
	bridge.mu.Unlock()

	if err := bridge.BindBulkCall(peerNum, "call-bulk-1"); err != nil {
		t.Fatalf("BindBulkCall: %v", err)
	}
	payload := make([]byte, ChunkRawBytes+128)
	_, _ = rand.Read(payload)
	if _, _, err := bridge.SendTransfer(context.Background(), peerNum, "swm-1", "w1", "t1", ChunkKindArtifact, payload); err != nil {
		t.Fatalf("SendTransfer dual-lane: %v", err)
	}
	for i := 0; i < 2; i++ {
		msg := <-srv.sayCh
		if msg.Call != "call-bulk-1" {
			t.Fatalf("chunk %d sent on %q, want call-bulk-1", i, msg.Call)
		}
	}

	bridge.flushQueuedItems(context.Background(), client, peerNum, "call-ctrl-1", []queuedOutbound{
		{MsgID: "m-chunk", Op: OpArtifactChunk, Ephemeral: true, FrameJSON: `{"nectere_op":"artifact_chunk"}`},
		{MsgID: "m-ctrl", Op: OpTaskDispatch, FrameJSON: `{"nectere_op":"task_dispatch"}`},
	})
	f1 := <-srv.sayCh
	f2 := <-srv.sayCh
	if f1.Call != "call-ctrl-1" || f2.Call != "call-bulk-1" {
		t.Fatalf("expected ctrl on call-ctrl-1 then chunk on call-bulk-1, got (%s, %s)", f1.Call, f2.Call)
	}

	// Dropping the bulk lane leaves primary control circuit online and falls back to call-ctrl-1.
	if !bridge.handleCircuitDrop(Event{Type: "hangup", Call: "call-bulk-1"}) {
		t.Fatalf("expected handleCircuitDrop to claim bulk call")
	}
	if _, _, err := bridge.SendTransfer(context.Background(), peerNum, "swm-1", "w1", "t1", ChunkKindArtifact, []byte("fallback")); err != nil {
		t.Fatalf("SendTransfer fallback: %v", err)
	}
	fb := <-srv.sayCh
	if fb.Call != "call-ctrl-1" {
		t.Fatalf("expected fallback chunk on call-ctrl-1, got %q", fb.Call)
	}

	// 3. Real bare git remote auto-promotes bundles > NECTERE_COMLINK_GIT_REF_THRESHOLD_KB to git_ref.
	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	repo := filepath.Join(tmp, "work")
	if err := os.MkdirAll(bare, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(repo, 0o700); err != nil {
		t.Fatal(err)
	}
	runGit(bare, "init", "--bare")
	runGit(repo, "init")
	runGit(repo, "remote", "add", "origin", bare)
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("init\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(repo, "add", "README.md")
	runGit(repo, "commit", "-m", "base")
	baseSHA := runGit(repo, "rev-parse", "HEAD")

	// Tiny commit stays git_bundle under 8 KiB threshold.
	t.Setenv(EnvComlinkGitRefThresholdKB, "8")
	if err := os.WriteFile(filepath.Join(repo, "small.txt"), []byte("tiny\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(repo, "add", "small.txt")
	runGit(repo, "commit", "-m", "small")
	prepSmall, err := PrepareCodeSync(context.Background(), PrepareCodeSyncRequest{
		RepoDir:                  repo,
		SwarmID:                  "swm-sync-1",
		TaskName:                 "t_small",
		Generation:               1,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 []string{baseSHA},
		LocalGitRemote:           "origin",
		PeerSupportsGitRefRemote: true,
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync small: %v", err)
	}
	if prepSmall.Spec.Mode != CodeSyncModeGitBundle {
		t.Fatalf("expected small delta to use git_bundle, got %q", prepSmall.Spec.Mode)
	}

	// Random 32 KiB blob exceeds 8 KiB threshold and auto-promotes to git_ref.
	blob := make([]byte, 32*1024)
	_, _ = rand.Read(blob)
	if err := os.WriteFile(filepath.Join(repo, "blob.bin"), blob, 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(repo, "add", "blob.bin")
	runGit(repo, "commit", "-m", "large")
	prepLarge, err := PrepareCodeSync(context.Background(), PrepareCodeSyncRequest{
		RepoDir:                  repo,
		SwarmID:                  "swm-sync-1",
		TaskName:                 "t_large",
		Generation:               1,
		Direction:                CodeSyncDirectionOut,
		PeerTips:                 []string{baseSHA},
		LocalGitRemote:           "origin",
		PeerSupportsGitRefRemote: true,
	})
	if err != nil {
		t.Fatalf("PrepareCodeSync large: %v", err)
	}
	if prepLarge.Spec.Mode != CodeSyncModeGitRef {
		t.Fatalf("expected 32 KiB delta (>8 KiB threshold) to auto-promote to git_ref, got %q", prepLarge.Spec.Mode)
	}
}

func TestSelectBestRemotePeerCapacityScoring(t *testing.T) {
	now := time.Now().UTC()
	bridge := NewFederationBridgeWithOptions(nil, nil, FederationOptions{})
	defer bridge.Close()

	addPeer := func(idx int, capInfo HostCapacity) string {
		p := syntheticPeerNumber(idx)
		bridge.circuits[p] = &hostCircuit{
			peerNumber:    p,
			callID:        fmt.Sprintf("call-%d", idx),
			state:         CircuitOnline,
			answered:      true,
			protoVersion:  ComlinkProtoV2,
			helloVerified: true,
			capacity:      capInfo,
			streams:       make(map[streamKey]*virtualStream),
			protocols:     make(map[string]string),
		}
		return p
	}

	// 16 peer hosts simulating peer hosts + edge Mac + congested/stale/exhausted nodes.
	for i := 1; i <= 11; i++ {
		addPeer(i, HostCapacity{
			MaxLocalWorkers:      64,
			ActiveWorkers:        48,
			FreeSlots:            16,
			ActiveSwarms:         40,
			WakeP95Ms:            2500,
			RTTMs:                35,
			RoleHint:             "general",
			SupportsGitRefRemote: true,
			FamilyQuotaPct:       map[string]int{"google": 80, "anthropic": 40},
			BucketQuotaPct:       map[string]int{"anthropic-wtu": 40},
			UpdatedAt:            now,
		})
	}
	// Edge Mac laptop: lots of free slots but marked "edge" and slower RTT without git_ref.
	addPeer(12, HostCapacity{
		MaxLocalWorkers: 64,
		FreeSlots:       60,
		RoleHint:        "edge",
		RTTMs:           140,
		WakeP95Ms:       4000,
		FamilyQuotaPct:  map[string]int{"google": 95, "anthropic": 90},
		BucketQuotaPct:  map[string]int{"anthropic-wtu": 90},
		UpdatedAt:       now,
	})
	// Stale verifier farm (heartbeat > 90s old) — must be excluded.
	addPeer(13, HostCapacity{
		FreeSlots:            64,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 100},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 100},
		UpdatedAt:            now.Add(-3 * time.Minute),
	})
	// Exhausted 3P bucket verifier farm (2% <= threshold) — must be excluded.
	addPeer(14, HostCapacity{
		FreeSlots:            64,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"anthropic": 100},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 2},
		UpdatedAt:            now,
	})
	// Healthy verifier farm peer host — winner for verifier_farm + anthropic-wtu.
	wantVerifierFarm := addPeer(15, HostCapacity{
		MaxLocalWorkers:      64,
		ActiveWorkers:        12,
		FreeSlots:            52,
		WakeP95Ms:            400,
		RTTMs:                12,
		RoleHint:             "verifier_farm",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"google": 95, "anthropic": 85},
		BucketQuotaPct:       map[string]int{"anthropic-wtu": 85},
		UpdatedAt:            now,
	})
	// High-headroom worker peer host — winner for worker role.
	wantWorkerPeerHost := addPeer(16, HostCapacity{
		MaxLocalWorkers:      64,
		ActiveWorkers:        4,
		FreeSlots:            60,
		WakeP95Ms:            300,
		RTTMs:                8,
		RoleHint:             "worker",
		SupportsGitRefRemote: true,
		FamilyQuotaPct:       map[string]int{"google": 99, "anthropic": 20},
		BucketQuotaPct:       map[string]int{"flash-lite": 99},
		UpdatedAt:            now,
	})

	gotVer, ok := bridge.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "anthropic",
		TargetBucket:  "anthropic-wtu",
		PreferredRole: "verifier_farm",
		RequireGitRef: true,
		Now:           now,
	})
	if !ok || gotVer != wantVerifierFarm {
		t.Fatalf("verifier peer=%q ok=%v, want %q", gotVer, ok, wantVerifierFarm)
	}
	gotWork, ok := bridge.SelectBestRemotePeer(PeerSelectionRequest{
		TargetFamily:  "google",
		TargetBucket:  "flash-lite",
		PreferredRole: "worker",
		RequireGitRef: true,
		Now:           now,
	})
	if !ok || gotWork != wantWorkerPeerHost {
		t.Fatalf("worker peer=%q ok=%v, want %q", gotWork, ok, wantWorkerPeerHost)
	}
}

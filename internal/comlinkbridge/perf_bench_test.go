package comlinkbridge

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func perfT5aPeerNum(idx int) string {
	return fmt.Sprintf("p%05d%s", idx, strings.Repeat("a", 122))
}

func perfT5aSeedBridge(tb testing.TB, numPeers int) (*FederationBridge, []string) {
	tb.Helper()
	selfNum := perfT5aPeerNum(0)
	peers := make([]string, 0, numPeers)
	for i := 1; i <= numPeers; i++ {
		peers = append(peers, perfT5aPeerNum(i))
	}
	fed := NewFederationBridgeWithOptions(nil, nil, FederationOptions{
		SelfNumber:        selfNum,
		AllowedParentsRaw: strings.Join(peers, ","),
		AllowedWorkersRaw: strings.Join(peers, ","),
		HostLabel:         "local-bench-host",
		DualLane:          true,
		MaxCalls:          128,
	})
	tb.Cleanup(fed.Close)

	now := time.Now().UTC()
	fed.mu.Lock()
	for i, peerNum := range peers {
		role := "worker"
		if i%3 == 0 {
			role = "verifier_farm"
		}
		fed.circuits[peerNum] = &hostCircuit{
			peerNumber:           peerNum,
			peerSpec:             fmt.Sprintf("peer-%02d", i+1),
			callID:               fmt.Sprintf("%064x", i+1),
			state:                CircuitOnline,
			protoVersion:         ComlinkProtoV2,
			helloVerified:        true,
			peerDualLane:         i%2 == 0,
			peerAcceptsSelfKnown: true,
			peerAcceptsSelf:      true,
			hasCapacitySample:    true,
			lastActivity:         now,
			capacity: HostCapacity{
				MaxLocalWorkers:      32,
				ActiveWorkers:        i % 12,
				FreeSlots:            32 - (i % 12),
				RoleHint:             role,
				HostLabel:            fmt.Sprintf("host-%02d", i+1),
				AcceptsSelf:          true,
				DualLaneReady:        i%2 == 0,
				CPUCores:             32,
				CPUIdlePct:           75 - (i % 20),
				MemTotalBytes:        64 << 30,
				MemAvailBytes:        32 << 30,
				DiskFreeBytes:        200 << 30,
				InboundMax:           32,
				Models:               []string{"MODEL_GEMINI_3_PRO", "MODEL_CLAUDE_4_OPUS"},
				FamilyQuotaPct:       map[string]int{"google": 90 - (i % 15), "anthropic": 80 - (i % 10)},
				BucketQuotaPct:       map[string]int{"gemini-pro": 90 - (i % 15)},
				SupportsGitRefRemote: i%2 == 0,
				RTTMs:                int64(8 + i*2),
				UpdatedAt:            now,
			},
		}
	}
	fed.publishPeerDirSnapshotLocked()
	fed.mu.Unlock()
	return fed, peers
}

func perfT5aSeedGitRepo(tb testing.TB, commits int) (repoDir string, shas []string, orphanSHA string) {
	tb.Helper()
	repoDir = tb.TempDir()
	runGit := func(args ...string) string {
		tb.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=bench",
			"GIT_AUTHOR_EMAIL=bench@example.com",
			"GIT_COMMITTER_NAME=bench",
			"GIT_COMMITTER_EMAIL=bench@example.com",
			"GIT_TERMINAL_PROMPT=0",
			"GIT_CONFIG_NOSYSTEM=1",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			tb.Fatalf("git %v failed: %v (%s)", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	shas = make([]string, 0, commits)
	for i := 0; i < commits; i++ {
		if err := os.WriteFile(filepath.Join(repoDir, "file.txt"), []byte(fmt.Sprintf("commit-%d\n", i)), 0o600); err != nil {
			tb.Fatalf("write file: %v", err)
		}
		runGit("add", "file.txt")
		runGit("commit", "-q", "-m", fmt.Sprintf("commit %d", i))
		shas = append(shas, runGit("rev-parse", "HEAD"))
	}
	// Create an unrelated orphan commit present in the same ODB.
	runGit("checkout", "--orphan", "unrelated")
	runGit("rm", "-rf", "--quiet", ".")
	if err := os.WriteFile(filepath.Join(repoDir, "orphan.txt"), []byte("orphan\n"), 0o600); err != nil {
		tb.Fatalf("write orphan: %v", err)
	}
	runGit("add", "orphan.txt")
	runGit("commit", "-q", "-m", "orphan")
	orphanSHA = runGit("rev-parse", "HEAD")
	runGit("checkout", "-q", "main")
	return repoDir, shas, orphanSHA
}

func perfT5aSeedManagerWithSwarms(tb testing.TB, completedCount, activeCount int) (*swarm.Manager, *InboundDaemonHandler, []string) {
	tb.Helper()
	dir := tb.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		tb.Fatalf("swarm.NewManager: %v", err)
	}
	tb.Cleanup(mgr.Close)

	total := completedCount + activeCount
	activeIDs := make([]string, 0, activeCount)
	for i := 0; i < total; i++ {
		coordConv := fmt.Sprintf("conv-coord-%03d", i)
		st, initErr := mgr.InitSwarm(context.Background(), swarm.InitSwarmRequest{
			Title:             fmt.Sprintf("bench-swarm-%03d", i),
			GoalPurpose:       "benchmark local capacity",
			CoordinatorConvID: coordConv,
			WorkspaceURIs:     []string{"file://" + dir},
		})
		if initErr != nil {
			tb.Fatalf("InitSwarm(%d): %v", i, initErr)
		}
		if i < completedCount {
			if _, finErr := mgr.FinishSwarm(st.SwarmID, coordConv, "completed"); finErr != nil {
				tb.Fatalf("FinishSwarm(%d): %v", i, finErr)
			}
		} else {
			activeIDs = append(activeIDs, st.SwarmID)
		}
	}

	fed := NewFederationBridgeWithOptions(nil, mgr, FederationOptions{
		SelfNumber: perfT5aPeerNum(0),
		HostLabel:  "bench-host",
	})
	tb.Cleanup(fed.Close)

	dh, err := NewInboundDaemonHandler(mgr, fed, InboundDaemonOptions{
		DataDir:                dir,
		DefaultGitDir:          dir,
		CompletionPollInterval: -1,
	})
	if err != nil {
		tb.Fatalf("NewInboundDaemonHandler: %v", err)
	}
	tb.Cleanup(dh.Close)
	return mgr, dh, activeIDs
}

type perfT5aMiniHandset struct {
	mu             sync.Mutex
	whoisCalls     atomic.Int64
	whoisResponses map[string]map[string]any
	whoisDelay     time.Duration
	enc            *json.Encoder
	writeMu        sync.Mutex
	seq            atomic.Uint64
	clientW        io.WriteCloser
	srvW           io.WriteCloser
}

func startPerfT5aMiniHandset(tb testing.TB, selfNum string) (*Client, *perfT5aMiniHandset) {
	tb.Helper()
	srvR, clientW := io.Pipe()
	clientR, srvW := io.Pipe()
	hs := &perfT5aMiniHandset{
		whoisResponses: make(map[string]map[string]any),
		enc:            json.NewEncoder(srvW),
		clientW:        clientW,
		srvW:           srvW,
	}
	go func() {
		defer srvW.Close()
		sc := bufio.NewScanner(srvR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64          `json:"id"`
				Method string          `json:"method"`
				Params json.RawMessage `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				hs.writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability:    map[string]int{"version": EventVersion},
								OutcomesCapability: map[string]int{"version": OutcomesVersion},
							},
						},
					},
				})
			case "tools/call":
				var p struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				}
				_ = json.Unmarshal(req.Params, &p)
				switch p.Name {
				case "register":
					hs.writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": map[string]any{"number": selfNum, "max_calls": 128},
						},
					})
				case "update_profile":
					name, _ := p.Arguments["name"].(string)
					bio, _ := p.Arguments["bio"].(string)
					hs.writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": map[string]any{
								"updated":      true,
								"introduction": map[string]any{"name": name, "bio": bio},
							},
						},
					})
				case "whois":
					hs.whoisCalls.Add(1)
					num, _ := p.Arguments["number"].(string)
					hs.mu.Lock()
					delay := hs.whoisDelay
					resp, ok := hs.whoisResponses[num]
					hs.mu.Unlock()
					if delay > 0 {
						time.Sleep(delay)
					}
					if !ok {
						resp = map[string]any{"online": true}
					}
					hs.writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result": map[string]any{
							"structuredContent": resp,
						},
					})
				default:
					hs.writeJSON(map[string]any{
						"jsonrpc": "2.0",
						"id":      *req.ID,
						"result":  map[string]any{"structuredContent": map[string]any{"ok": true}},
					})
				}
			}
		}
	}()
	cl, err := ConnectPipes(context.Background(), clientR, clientW, ClientOptions{DisableBPFrame: true})
	if err != nil {
		tb.Fatalf("ConnectPipes: %v", err)
	}
	tb.Cleanup(func() {
		cl.Close()
		_ = clientW.Close()
		_ = srvW.Close()
	})
	if _, _, err := cl.Register(context.Background(), 128); err != nil {
		tb.Fatalf("Register: %v", err)
	}
	return cl, hs
}

func (hs *perfT5aMiniHandset) writeJSON(v any) {
	hs.writeMu.Lock()
	defer hs.writeMu.Unlock()
	_ = hs.enc.Encode(v)
}

func (hs *perfT5aMiniHandset) emitSay(callID, from, text string) {
	seq := hs.seq.Add(1)
	hs.writeJSON(map[string]any{
		"jsonrpc": "2.0",
		"method":  EventNotification,
		"params": map[string]any{
			"version": EventVersion,
			"seq":     seq,
			"type":    "say",
			"call":    callID,
			"from":    from,
			"text":    text,
		},
	})
}

func TestT5a_LockFreePeerDirSnapshot_WhiteboxMutationVisibility(t *testing.T) {
	fed, peers := perfT5aSeedBridge(t, 4)

	// Hold f.mu via lockInternal() and confirm lock-free readers complete without blocking.
	fed.mu.lockInternal()
	done := make(chan []swarm.FederationPeerInfo, 1)
	go func() {
		got, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{})
		if err == nil {
			done <- got
		}
	}()
	select {
	case got := <-done:
		if len(got) != 4 {
			fed.mu.unlockInternal()
			t.Fatalf("expected 4 peers from lock-free snapshot, got %d", len(got))
		}
	case <-time.After(2 * time.Second):
		fed.mu.unlockInternal()
		t.Fatal("ListFederationPeers blocked on f.mu instead of reading atomic snapshot")
	}
	fed.mu.unlockInternal()

	// Whitebox mutation via exported f.mu.Lock()/Unlock() must bump gen and become immediately visible.
	fed.mu.Lock()
	fed.circuits[peers[0]].state = CircuitReconnecting
	fed.mu.Unlock()

	got, err := fed.ListFederationPeers(context.Background(), swarm.FederationPeerQuery{RequireOnline: true})
	if err != nil {
		t.Fatalf("ListFederationPeers after whitebox mutation: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 online peers after whitebox mutation, got %d", len(got))
	}
	for _, p := range got {
		if p.PeerNumber == peers[0] {
			t.Fatalf("reconnecting peer %s should not appear in RequireOnline results", peers[0])
		}
	}
}

func TestT5a_WhoisProfile_SWRCache_Singleflight_And_FailClosed(t *testing.T) {
	selfNum := perfT5aPeerNum(0)
	peerA := perfT5aPeerNum(1)
	peerTampered := perfT5aPeerNum(2)

	cl, hs := startPerfT5aMiniHandset(t, selfNum)
	var nowMu sync.Mutex
	fakeNow := time.Date(2026, 12, 11, 3, 0, 0, 0, time.UTC)
	cl.whoisNow = func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return fakeNow
	}

	hs.mu.Lock()
	hs.whoisDelay = 30 * time.Millisecond
	hs.whoisResponses[peerA] = map[string]any{"online": true}
	// Missing credential with signed_introduction fails closed inside ParseWhoisResult.
	hs.whoisResponses[peerTampered] = map[string]any{
		"online":              true,
		"signed_introduction": map[string]any{"profile": map[string]any{"name": "bad", "bio": "bad"}, "session": "s1", "signature": "AAAA"},
	}
	hs.mu.Unlock()

	// 1. Singleflight: 10 concurrent callers coalesce to 1 RPC.
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := cl.WhoisProfile(context.Background(), peerA)
			if err != nil {
				errs <- err
				return
			}
			if !res.Online {
				errs <- errors.New("expected online=true")
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent WhoisProfile failed: %v", err)
	}
	if calls := hs.whoisCalls.Load(); calls != 1 {
		t.Fatalf("expected 1 coalesced whois RPC, got %d", calls)
	}

	// 2. Fresh hit within 60s: 0 extra RPCs.
	nowMu.Lock()
	fakeNow = fakeNow.Add(30 * time.Second)
	nowMu.Unlock()
	if _, err := cl.WhoisProfile(context.Background(), peerA); err != nil {
		t.Fatalf("fresh WhoisProfile: %v", err)
	}
	if calls := hs.whoisCalls.Load(); calls != 1 {
		t.Fatalf("expected 0 extra RPCs on fresh cache hit, got %d total", calls)
	}

	// 3. Stale-while-revalidate at +90s: returns immediately AND triggers 1 background refresh.
	hs.mu.Lock()
	hs.whoisDelay = 0
	hs.mu.Unlock()
	nowMu.Lock()
	fakeNow = fakeNow.Add(60 * time.Second) // t+90s (between 60s fresh and 5m stale)
	nowMu.Unlock()
	if res, err := cl.WhoisProfile(context.Background(), peerA); err != nil || !res.Online {
		t.Fatalf("SWR WhoisProfile: res=%+v err=%v", res, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for hs.whoisCalls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if calls := hs.whoisCalls.Load(); calls != 2 {
		t.Fatalf("expected 1 background SWR refresh (2 total calls), got %d", calls)
	}

	// 4. Fail-closed: tampered response must NEVER be cached.
	beforeTampered := hs.whoisCalls.Load()
	for range 2 {
		if _, err := cl.WhoisProfile(context.Background(), peerTampered); err == nil {
			t.Fatal("expected tampered WhoisProfile to fail closed")
		}
	}
	if got := hs.whoisCalls.Load() - beforeTampered; got != 2 {
		t.Fatalf("expected errors not to be cached (2 RPCs), got %d", got)
	}

	// 5. UpdateProfile invalidates self whois cache.
	if _, err := cl.WhoisProfile(context.Background(), selfNum); err != nil {
		t.Fatalf("WhoisProfile(self): %v", err)
	}
	beforeUpdate := hs.whoisCalls.Load()
	if _, err := cl.UpdateProfile(context.Background(), IntroductionProfile{Name: "self-v2", Bio: "role=worker"}); err != nil {
		t.Fatalf("UpdateProfile: %v", err)
	}
	if _, err := cl.WhoisProfile(context.Background(), selfNum); err != nil {
		t.Fatalf("WhoisProfile(self) post-UpdateProfile: %v", err)
	}
	if got := hs.whoisCalls.Load() - beforeUpdate; got != 1 {
		t.Fatalf("expected UpdateProfile to invalidate self cache (1 new RPC), got %d", got)
	}
}

func TestT5a_SingleDecodeEvent_ReadLoopAndRing(t *testing.T) {
	selfNum := perfT5aPeerNum(0)
	peerNum := perfT5aPeerNum(1)
	callID := fmt.Sprintf("%064x", 0x99)

	cl, hs := startPerfT5aMiniHandset(t, selfNum)
	hbRaw, _ := json.Marshal(remoteOpMessage{NectereOp: OpHostHeartbeat, MsgID: "hb-1", ProtoVersion: ComlinkProtoV2})
	wrRaw, _ := json.Marshal(remoteOpMessage{NectereOp: OpWorkReport, MsgID: "wr-1", TaskName: "t1", ProtoVersion: ComlinkProtoV2})

	hs.emitSay(callID, peerNum, string(hbRaw))
	hs.emitSay(callID, peerNum, string(wrRaw))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ev1, ok := cl.NextEvent(ctx)
	if !ok {
		t.Fatal("NextEvent(1) returned closed/canceled")
	}
	ev2, ok := cl.NextEvent(ctx)
	if !ok {
		t.Fatal("NextEvent(2) returned closed/canceled")
	}
	ops := []string{}
	for _, ev := range []Event{ev1, ev2} {
		if ev.parsedOp == nil {
			t.Fatalf("expected Event.parsedOp pre-populated by readLoop for text=%s", ev.Text)
		}
		ops = append(ops, ev.parsedOp.NectereOp)
	}
	if !slices.Contains(ops, OpHostHeartbeat) || !slices.Contains(ops, OpWorkReport) {
		t.Fatalf("unexpected decoded ops: %v", ops)
	}
	for _, ev := range []Event{ev1, ev2} {
		if ev.parsedOp.NectereOp == OpHostHeartbeat && !isTelemetryEvent(ev) {
			t.Fatal("heartbeat must classify as telemetry via parsedOp fast path")
		}
		if ev.parsedOp.NectereOp == OpWorkReport && isTelemetryEvent(ev) {
			t.Fatal("work_report must classify as control via parsedOp fast path")
		}
	}
}

func TestT5a_EventDrivenStartWatcher_ZeroIdlePolls(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("swarm.NewManager: %v", err)
	}
	defer mgr.Close()

	dh, err := NewInboundDaemonHandler(mgr, nil, InboundDaemonOptions{
		DataDir:                dir,
		CompletionPollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewInboundDaemonHandler: %v", err)
	}
	defer dh.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dh.StartWatcher(ctx)

	// Wait 300ms (would be ~10 polls at 30ms ticker if still polling unconditionally).
	time.Sleep(300 * time.Millisecond)
	idlePolls := dh.watchPollCount.Load()
	if idlePolls > 1 {
		t.Fatalf("expected <=1 initial poll while idle (0 active inbound children), got %d", idlePolls)
	}

	// Upserting an inbound child must wake the watcher immediately and switch to active polling.
	dh.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:  "swm-nonexistent-active",
		ParentSwarmID: "swm-parent",
		Direction:     "inbound",
		Status:        "active",
	})
	deadline := time.Now().Add(2 * time.Second)
	for dh.watchPollCount.Load() < idlePolls+2 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if got := dh.watchPollCount.Load(); got < idlePolls+2 {
		t.Fatalf("expected watcher to wake on inbound child upsert and poll actively, got %d polls (idle=%d)", got, idlePolls)
	}

	// Marking it returned must park the watcher back in idle mode.
	dh.upsertChildRecord(RemoteChildRecord{
		ChildSwarmID:  "swm-nonexistent-active",
		ParentSwarmID: "swm-parent",
		Direction:     "inbound",
		Status:        "returned",
	})
	time.Sleep(80 * time.Millisecond)
	afterReturn := dh.watchPollCount.Load()
	time.Sleep(200 * time.Millisecond)
	if delta := dh.watchPollCount.Load() - afterReturn; delta > 1 {
		t.Fatalf("expected watcher to return to idle after child returned, got %d extra polls", delta)
	}
}

func TestT5a_FindCommonBase_BatchedExecCountAndEdgeCases(t *testing.T) {
	repoDir, shas, orphanSHA := perfT5aSeedGitRepo(t, 10)
	ctx := context.Background()

	var execCount atomic.Int32
	testGitArgObserverMu.Lock()
	prevObs := testGitArgObserver
	testGitArgObserver = func(_ []string) {
		execCount.Add(1)
	}
	testGitArgObserverMu.Unlock()
	defer func() {
		testGitArgObserverMu.Lock()
		testGitArgObserver = prevObs
		testGitArgObserverMu.Unlock()
	}()

	// 1. 16 tips: 8 missing SHAs + 1 orphan commit + 7 matching commits (newest first).
	tips := make([]string, 0, 16)
	for i := 0; i < 8; i++ {
		tips = append(tips, fmt.Sprintf("%040x", 0xdead0000+i))
	}
	tips = append(tips, orphanSHA)
	for i := 9; i >= 3; i-- {
		tips = append(tips, shas[i])
	}

	execCount.Store(0)
	base, err := FindCommonBase(ctx, repoDir, tips)
	if err != nil {
		t.Fatalf("FindCommonBase: %v", err)
	}
	if base != shas[9] {
		t.Fatalf("expected newest common base %s, got %s", shas[9], base)
	}
	if calls := execCount.Load(); calls > 2 {
		t.Fatalf("expected <=2 batched git subprocesses for 16 tips, got %d", calls)
	}

	// 2. All-missing tips: returns ErrNoCommonGitBase in 1 git subprocess.
	execCount.Store(0)
	if _, err := FindCommonBase(ctx, repoDir, tips[:8]); !errors.Is(err, ErrNoCommonGitBase) {
		t.Fatalf("expected ErrNoCommonGitBase for all-missing tips, got %v", err)
	}
	if calls := execCount.Load(); calls != 1 {
		t.Fatalf("expected 1 git subprocess when all tips missing, got %d", calls)
	}

	// 3. Orphan-only tip: returns ErrNoCommonGitBase.
	if _, err := FindCommonBase(ctx, repoDir, []string{orphanSHA}); !errors.Is(err, ErrNoCommonGitBase) {
		t.Fatalf("expected ErrNoCommonGitBase for orphan tip, got %v", err)
	}

	// 4. Invalid SHA injection fails closed with 0 git subprocesses.
	execCount.Store(0)
	if _, err := FindCommonBase(ctx, repoDir, []string{"--upload-pack=evil"}); err == nil {
		t.Fatal("expected invalid SHA to fail closed")
	}
	if calls := execCount.Load(); calls != 0 {
		t.Fatalf("expected 0 git subprocesses on invalid SHA, got %d", calls)
	}
}

func TestT5a_LocalCapacity_SwarmsAndMetrics(t *testing.T) {
	mgr, dh, activeIDs := perfT5aSeedManagerWithSwarms(t, 24, 2)

	cap1 := dh.LocalCapacity()
	if cap1.RSSBytes == 0 {
		t.Fatal("expected non-zero RSSBytes from runtime/metrics")
	}
	if cap1.ActiveSwarms != 2 {
		t.Fatalf("expected 2 active swarms out of 26 total, got %d", cap1.ActiveSwarms)
	}

	// Second call hits activeSwarmStatsCache cleanly.
	cap2 := dh.LocalCapacity()
	if cap2.ActiveSwarms != 2 {
		t.Fatalf("expected 2 active swarms on cached call, got %d", cap2.ActiveSwarms)
	}

	// Finishing one active swarm immediately invalidates the active-summary fingerprint.
	if _, err := mgr.FinishSwarm(activeIDs[0], "conv-coord-024", "completed"); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	cap3 := dh.LocalCapacity()
	if cap3.ActiveSwarms != 1 {
		t.Fatalf("expected 1 active swarm immediately after FinishSwarm, got %d", cap3.ActiveSwarms)
	}
}

func TestT5a_WorkspaceShortCircuitAndDefaults(t *testing.T) {
	if DefaultRedialMaxDelay != 45*time.Second {
		t.Fatalf("expected DefaultRedialMaxDelay=45s, got %v", DefaultRedialMaxDelay)
	}
	fed, _ := perfT5aSeedBridge(t, 2)
	if fed.HasOnlineWorkspacePeers() {
		t.Fatal("expected HasOnlineWorkspacePeers=false when no workspace peers configured")
	}
	// Short-circuits cleanly with nil client when 0 workspace peers online.
	if err := fed.BroadcastWorkspaceAnnounce(context.Background(), swarm.RemoteWorkspaceAnnounce{RepoFingerprint: "fp-bench"}); err != nil {
		t.Fatalf("BroadcastWorkspaceAnnounce short-circuit: %v", err)
	}
	if err := fed.BroadcastWorkspaceDigestIfChanged(context.Background(), swarm.RemoteWorkspaceAnnounce{RepoFingerprint: "fp-bench"}); err != nil {
		t.Fatalf("BroadcastWorkspaceDigestIfChanged short-circuit: %v", err)
	}
	if err := fed.BroadcastWorkspaceLeaseDelta(context.Background(), swarm.RemoteWorkspaceLeaseDelta{RepoFingerprint: "fp-bench"}); err != nil {
		t.Fatalf("BroadcastWorkspaceLeaseDelta short-circuit: %v", err)
	}
}

func BenchmarkListFederationPeers_LockFree(b *testing.B) {
	fed, _ := perfT5aSeedBridge(b, 16)
	ctx := context.Background()

	b.Run("DefaultZeroFilter", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				peers, err := fed.ListFederationPeers(ctx, swarm.FederationPeerQuery{})
				if err != nil || len(peers) != 16 {
					b.Fatalf("unexpected peers=%d err=%v", len(peers), err)
				}
			}
		})
	})

	b.Run("FilteredRequireOnline", func(b *testing.B) {
		b.ReportAllocs()
		req := swarm.FederationPeerQuery{
			PreferredRole: "verifier_farm",
			TargetFamily:  "google",
			RequireOnline: true,
		}
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				peers, err := fed.ListFederationPeers(ctx, req)
				if err != nil || len(peers) != 16 {
					b.Fatalf("unexpected peers=%d err=%v", len(peers), err)
				}
			}
		})
	})

	b.Run("UnderMuContention", func(b *testing.B) {
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					fed.mu.lockInternal()
					time.Sleep(50 * time.Microsecond)
					fed.mu.unlockInternal()
					time.Sleep(50 * time.Microsecond)
				}
			}
		}()
		b.ResetTimer()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				peers, err := fed.ListFederationPeers(ctx, swarm.FederationPeerQuery{})
				if err != nil || len(peers) != 16 {
					b.Fatalf("unexpected peers=%d err=%v", len(peers), err)
				}
			}
		})
		b.StopTimer()
		close(stop)
		wg.Wait()
	})
}

func BenchmarkSelectBestRemotePeer_LockFree(b *testing.B) {
	fed, _ := perfT5aSeedBridge(b, 16)
	req := PeerSelectionRequest{
		PreferredRole: "verifier_farm",
		TargetFamily:  "google",
		MinFreeSlots:  1,
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if peer, ok := fed.SelectBestRemotePeer(req); !ok || peer == "" {
				b.Fatal("expected eligible remote peer")
			}
		}
	})
}

func BenchmarkLocalCapacity_182Swarms(b *testing.B) {
	_, dh, _ := perfT5aSeedManagerWithSwarms(b, 180, 2)
	// Warm OS host metrics snapshot once (5s TTL in daemon).
	_ = dh.LocalCapacity()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		capInfo := dh.LocalCapacity()
		if capInfo.ActiveSwarms != 2 || capInfo.RSSBytes == 0 {
			b.Fatalf("unexpected LocalCapacity: %+v", capInfo)
		}
	}
}

func BenchmarkFindCommonBase_Batched(b *testing.B) {
	repoDir, shas, orphanSHA := perfT5aSeedGitRepo(b, 20)
	ctx := context.Background()
	tips := make([]string, 0, 16)
	for i := 0; i < 8; i++ {
		tips = append(tips, fmt.Sprintf("%040x", 0xbeef0000+i))
	}
	tips = append(tips, orphanSHA)
	for i := 19; i >= 13; i-- {
		tips = append(tips, shas[i])
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base, err := FindCommonBase(ctx, repoDir, tips)
		if err != nil || base != shas[19] {
			b.Fatalf("FindCommonBase: base=%s err=%v", base, err)
		}
	}
}

func BenchmarkWhoisProfile_SWRCache(b *testing.B) {
	selfNum := perfT5aPeerNum(0)
	peerA := perfT5aPeerNum(1)
	cl, _ := startPerfT5aMiniHandset(b, selfNum)
	ctx := context.Background()
	if _, err := cl.WhoisProfile(ctx, peerA); err != nil {
		b.Fatalf("prime WhoisProfile: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			res, err := cl.WhoisProfile(ctx, peerA)
			if err != nil || !res.Online {
				b.Fatalf("WhoisProfile: res=%+v err=%v", res, err)
			}
		}
	})
}

func BenchmarkSingleDecodeEvent(b *testing.B) {
	raw, _ := json.Marshal(remoteOpMessage{
		NectereOp:    OpHostHeartbeat,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "hb-bench",
	})
	var pre remoteOpMessage
	_ = json.Unmarshal(raw, &pre)
	ev := Event{Type: "say", Text: string(raw), parsedOp: &pre}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !isTelemetryEvent(ev) {
			b.Fatal("expected telemetry event")
		}
	}
}

func BenchmarkCachedWorkspacePrefixes(b *testing.B) {
	b.Setenv(EnvComlinkWorkspacePrefixes, "/tmp/ws-a,/tmp/ws-b,/tmp/ws-c")
	_ = refreshWorkspacePrefixesCache()
	b.Cleanup(func() {
		_ = refreshWorkspacePrefixesCache()
	})
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if p := cachedWorkspacePrefixes(); len(p) != 3 {
				b.Fatalf("expected 3 prefixes, got %d", len(p))
			}
		}
	})
}

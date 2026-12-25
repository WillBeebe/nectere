package swarm

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
)

func TestFollowUpChainer_ChainsReadyAndKeepsBlockedParked(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	f := h.initSwarm("coord-chain-src", "chain-src", "Source swarm with mixed follow-ups")
	f.spawn("w1", RoleWorker, "pro-next")
	h.mgr.recordAttention(f.id, AttentionEvent{
		ID:             "q-deploy",
		MemberName:     "w1",
		ConversationID: f.conv("w1"),
		Kind:           EscalationKindPendingQuestion,
		Summary:        "Deploy to target env?",
		Pending:        true,
	})
	if err := h.mgr.RegisterSwarmFollowUps(f.id, []memoria.HandoffFollowUp{
		{
			FollowUpID:  "fu-ready",
			Title:       "Docs follow-up",
			GoalPurpose: "Update changelog and API reference",
			OwnedPaths:  []string{"docs/**"},
			AutoChain:   true,
			Priority:    2,
		},
		{
			FollowUpID:         "fu-parked",
			Title:              "Deploy follow-up",
			GoalPurpose:        "Roll out approved environment",
			DependsOnQuestions: []string{"q-deploy"},
			AutoChain:          true,
			Priority:           1,
		},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps: %v", err)
	}
	f.finish(SwarmStatusCompleted, true)

	results, err := h.mgr.ChainReadyFollowUps(h.ctx, f.id, FollowUpChainOptions{CreateFollowUpTask: true})
	if err != nil {
		t.Fatalf("ChainReadyFollowUps: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results (1 chained, 1 parked), got %d: %+v", len(results), results)
	}

	var readyRes, parkedRes FollowUpChainResult
	for _, r := range results {
		switch r.FollowUpID {
		case "fu-ready":
			readyRes = r
		case "fu-parked":
			parkedRes = r
		}
	}
	if readyRes.Outcome != FollowUpChainOutcomeChained || readyRes.ChainedSwarmID == "" {
		t.Fatalf("expected fu-ready chained with non-empty ChainedSwarmID, got %+v", readyRes)
	}
	if parkedRes.Outcome != FollowUpChainOutcomeParked || parkedRes.ChainedSwarmID != "" {
		t.Fatalf("expected fu-parked kept parked with no successor, got %+v", parkedRes)
	}

	// Verify successor swarm exists cleanly with bounded initial task.
	succSnap, ok := h.mgr.GetSwarm(readyRes.ChainedSwarmID)
	if !ok || succSnap.Status != SwarmStatusActive || len(succSnap.Tasks) != 1 {
		t.Fatalf("unexpected successor snapshot: ok=%v snap=%+v", ok, succSnap)
	}

	// Verify weaving ledger still keeps fu-parked parked.
	weaving, err := h.mgr.ListWeavingFollowUps()
	if err != nil || len(weaving) != 1 || weaving[0].FollowUp.FollowUpID != "fu-parked" {
		t.Fatalf("expected fu-parked in weaving ledger, got %+v (%v)", weaving, err)
	}

	// Idempotent re-run must deduplicate without spawning a second successor swarm.
	retryRes, err := h.mgr.ChainFollowUp(h.ctx, f.id, "fu-ready", FollowUpChainOptions{})
	if err != nil {
		t.Fatalf("retry ChainFollowUp: %v", err)
	}
	if retryRes.Outcome != FollowUpChainOutcomeAlreadyChained || !retryRes.Deduplicated || retryRes.ChainedSwarmID != readyRes.ChainedSwarmID {
		t.Fatalf("expected deduplicated already_chained matching %s, got %+v", readyRes.ChainedSwarmID, retryRes)
	}
}

func TestFollowUpChainer_SpawnFailureAndConcurrentCASRaceSafety(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	f := h.initSwarm("coord-race-src", "race-src", "Race & failure safety")
	if err := h.mgr.RegisterSwarmFollowUps(f.id, []memoria.HandoffFollowUp{
		{FollowUpID: "fu-fail-retry", Title: "Retryable", GoalPurpose: "Recover from spawn failure", AutoChain: true},
		{FollowUpID: "fu-race", Title: "Racing", GoalPurpose: "Prevent duplicate spawn under CAS race", AutoChain: true},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps: %v", err)
	}
	f.finish(SwarmStatusCompleted, true)

	// 1. Spawn failure MUST leave follow-up ready_to_chain & unchained, then retry succeeds.
	wantErr := errors.New("simulated init failure")
	var attempts atomic.Int32
	h.mgr.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
		if attempts.Add(1) == 1 {
			return nil, wantErr
		}
		return h.mgr.InitSwarm(ctx, req)
	}
	if _, err := h.mgr.ChainFollowUp(h.ctx, f.id, "fu-fail-retry", FollowUpChainOptions{}); !errors.Is(err, wantErr) {
		t.Fatalf("expected simulated init failure, got %v", err)
	}
	recAfterFail, err := h.mgr.SwarmHandoff(f.id)
	if err != nil {
		t.Fatal(err)
	}
	fuAfterFail, _ := findFollowUpByID(recAfterFail.FollowUps, "fu-fail-retry")
	if fuAfterFail.Status != memoria.HandoffFollowUpStatusReadyToChain || fuAfterFail.ChainedSwarmID != "" {
		t.Fatalf("follow-up must remain unchained on InitSwarm error, got %+v", fuAfterFail)
	}
	retryOK, err := h.mgr.ChainFollowUp(h.ctx, f.id, "fu-fail-retry", FollowUpChainOptions{})
	if err != nil || retryOK.Outcome != FollowUpChainOutcomeChained {
		t.Fatalf("expected retry to succeed cleanly, got res=%+v err=%v", retryOK, err)
	}

	// 2. CAS race simulation: another actor records ChainedSwarmID between InitSwarm and CAS!
	// Chainer MUST cancel its redundant orphan swarm and converge to winner's ChainedSwarmID.
	winnerSnap := h.initSwarm("coord-winner", "winner", "External CAS winner")
	var orphanID string
	var once sync.Once
	h.mgr.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
		snap, initErr := h.mgr.InitSwarm(ctx, req)
		if initErr != nil {
			return nil, initErr
		}
		once.Do(func() {
			orphanID = snap.SwarmID
			cur, _ := h.mgr.SwarmHandoff(f.id)
			_, _ = h.mgr.MarkHandoffFollowUpChained(memoria.MarkFollowUpChainedRequest{
				SwarmID:                f.id,
				FollowUpID:             "fu-race",
				ExpectedRecordRevision: cur.Revision,
				ChainedSwarmID:         winnerSnap.id,
				RequestID:              "external-winner-cas",
			})
		})
		return snap, nil
	}
	raceRes, err := h.mgr.ChainFollowUp(h.ctx, f.id, "fu-race", FollowUpChainOptions{})
	if err != nil {
		t.Fatalf("CAS race recovery failed: %v", err)
	}
	if raceRes.Outcome != FollowUpChainOutcomeAlreadyChained || !raceRes.Deduplicated || raceRes.ChainedSwarmID != winnerSnap.id {
		t.Fatalf("expected convergence onto winner %s, got %+v", winnerSnap.id, raceRes)
	}
	if orphanID == "" {
		t.Fatal("expected orphan swarm ID recorded")
	}
	orphanSnap, ok := h.mgr.GetSwarm(orphanID)
	if !ok || orphanSnap.Status != SwarmStatusCancelled {
		t.Fatalf("expected losing orphan swarm %s cancelled, got ok=%v status=%v", orphanID, ok, orphanSnap)
	}
}

func TestFollowUpChainer_AutoChainOnCloseAndWithMergeAndWaitQueue(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	repo := filepath.Join(t.TempDir(), "repo-auto")
	initMergeTestRepo(t, repo, map[string]string{"pkg/c/mod.go": "package c\n"})
	if err := os.WriteFile(filepath.Join(repo, "pkg/c/mod.go"), []byte("package c\nconst Next = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	h.mgr.EnableAutoFollowUpChaining(true)
	src := h.initSwarm("coord-auto-src", "auto-src", "Auto-chain on close")
	if err := h.mgr.RegisterSwarmFollowUps(src.id, []memoria.HandoffFollowUp{
		{FollowUpID: "fu-auto", Title: "Auto", GoalPurpose: "Chained automatically", TargetRepos: []string{repo}, OwnedPaths: []string{"pkg/c"}, AutoChain: true},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps: %v", err)
	}
	src.finish(SwarmStatusCompleted, true)

	rec, err := h.mgr.SwarmHandoff(src.id)
	if err != nil {
		t.Fatal(err)
	}
	fu, ok := findFollowUpByID(rec.FollowUps, "fu-auto")
	if !ok || fu.Status != memoria.HandoffFollowUpStatusChained || fu.ChainedSwarmID == "" {
		t.Fatalf("expected fu-auto auto-chained on closeout, got %+v", fu)
	}

	// Verify explicit ChainFollowUp with verified repo merge + wait_for_swarm_ids gate.
	h.mgr.EnableAutoFollowUpChaining(false)
	up := h.initSwarm("coord-up-gate", "up-gate", "Upstream Gate")
	src2 := h.initSwarm("coord-explicit", "explicit-chain", "Explicit merge+wait chain")
	src2.spawn("w1", RoleWorker, "pro-next")
	src2.spawn("rv", RoleVerifier, "flash-next")
	src2.task("t_c", "verify repo c", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/c"} })
	src2.claim("t_c", "w1")
	src2.complete("t_c", "w1", "rv", "verified")
	if err := h.mgr.RegisterSwarmFollowUps(src2.id, []memoria.HandoffFollowUp{
		{FollowUpID: "fu-explicit", Title: "Explicit", GoalPurpose: "Run after up-gate", TargetRepos: []string{repo}, OwnedPaths: []string{"pkg/c"}, AutoChain: true},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps src2: %v", err)
	}
	src2.finish(SwarmStatusCompleted, true)

	chainRes, err := h.mgr.ChainFollowUp(h.ctx, src2.id, "fu-explicit", FollowUpChainOptions{
		WaitForSwarmIDs: []string{up.id},
		MergeTargets: []RepoMergeTarget{{
			RepoRoot:    repo,
			TaskName:    "t_c",
			OwnedPaths:  []string{"pkg/c"},
			SourceFiles: []string{"pkg/c/mod.go"},
		}},
	})
	if err != nil {
		t.Fatalf("ChainFollowUp with merge+wait: %v", err)
	}
	if chainRes.MergeResult == nil || len(chainRes.MergeResult.Receipts) != 1 || chainRes.MergeResult.Receipts[0].Status != "committed" {
		t.Fatalf("expected committed merge receipt, got %+v", chainRes.MergeResult)
	}
	succSnap, ok := h.mgr.GetSwarm(chainRes.ChainedSwarmID)
	if !ok || !succSnap.Paused {
		t.Fatalf("expected chained successor parked on wait_for_swarm_ids, got ok=%v paused=%v", ok, succSnap.Paused)
	}
	up.finish(SwarmStatusCompleted, true)
	resumedSnap, ok := h.mgr.GetSwarm(chainRes.ChainedSwarmID)
	if !ok || resumedSnap.Paused {
		t.Fatalf("expected chained successor auto-resumed after up-gate completed, got paused=%v", resumedSnap.Paused)
	}
}

func TestFollowUpChainer_ConcurrentManagersAndCrashRecovery(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	src := h.initSwarm("coord-cmgr", "cmgr", "Shared dataDir concurrent managers & recovery")
	if err := h.mgr.RegisterSwarmFollowUps(src.id, []memoria.HandoffFollowUp{
		{FollowUpID: "fu-shared-lock", Title: "Concurrent", GoalPurpose: "Race two managers on shared dataDir", AutoChain: true},
		{FollowUpID: "fu-crash-recover", Title: "CrashRecover", GoalPurpose: "Recover durable pre-CAS spawn", AutoChain: true},
		{FollowUpID: "fu-rev-bump", Title: "RevBump", GoalPurpose: "Bump revision before retry", AutoChain: true},
		{FollowUpID: "fu-ambiguous", Title: "Ambiguous", GoalPurpose: "Verify fail-closed ambiguous reservations", AutoChain: true},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps: %v", err)
	}
	src.finish(SwarmStatusCompleted, true)

	// Open second independent Manager sharing the exact same dataDir.
	mgr2, err := NewManager(h.ls, h.dir, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewManager(mgr2): %v", err)
	}
	t.Cleanup(mgr2.Close)

	// 1. Race mgr1 vs mgr2 concurrently reading the same initial revision. Durable pre-spawn
	// lock + reservation MUST serialize before spawn so InitSwarm runs ONLY ONCE total.
	var totalSpawns atomic.Int32
	wrapSpawn := func(mgr *Manager) {
		mgr.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
			totalSpawns.Add(1)
			time.Sleep(25 * time.Millisecond) // widen window to expose any missing lock
			return mgr.InitSwarm(ctx, req)
		}
	}
	wrapSpawn(h.mgr)
	wrapSpawn(mgr2)

	start := make(chan struct{})
	var wg sync.WaitGroup
	resCh := make(chan *FollowUpChainResult, 2)
	errCh := make(chan error, 2)
	for _, mgr := range []*Manager{h.mgr, mgr2} {
		m := mgr
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r, rErr := m.ChainFollowUp(h.ctx, src.id, "fu-shared-lock", FollowUpChainOptions{})
			if rErr != nil {
				errCh <- rErr
				return
			}
			resCh <- r
		}()
	}
	close(start)
	wg.Wait()
	close(resCh)
	close(errCh)

	for e := range errCh {
		t.Fatalf("concurrent manager ChainFollowUp failed: %v", e)
	}
	if got := totalSpawns.Load(); got != 1 {
		t.Fatalf("expected exactly 1 InitSwarm call across two concurrent Managers, got %d", got)
	}
	var outcomes []string
	var chainedIDs []string
	for r := range resCh {
		outcomes = append(outcomes, r.Outcome)
		chainedIDs = append(chainedIDs, r.ChainedSwarmID)
	}
	if len(outcomes) != 2 || chainedIDs[0] == "" || chainedIDs[0] != chainedIDs[1] {
		t.Fatalf("expected convergent non-empty ChainedSwarmID across managers, got outcomes=%v ids=%v", outcomes, chainedIDs)
	}

	// 2. Simulated crash AFTER FlushDirty BEFORE "spawned" reservation write (Window 1),
	// followed by an unrelated record revision bump before retry: restarted/concurrent manager
	// MUST recover the already-persisted swarm by pre-recorded ReservationToken with 0 extra spawns.
	srcW1 := h.initSwarm("coord-w1", "w1", "Window 1 crash recovery")
	if err := h.mgr.RegisterSwarmFollowUps(srcW1.id, []memoria.HandoffFollowUp{
		{FollowUpID: "fu-win1", Title: "Win1", GoalPurpose: "Recover reserved+FlushDirty crash", AutoChain: true},
		{FollowUpID: "fu-sibling", Title: "Sibling", GoalPurpose: "Unrelated follow-up bumping revision", AutoChain: true},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps(srcW1): %v", err)
	}
	srcW1.finish(SwarmStatusCompleted, true)

	wantWin1Crash := errors.New("simulated hard crash after FlushDirty before spawned write")
	var win1SpawnedID string
	h.mgr.chainer.initFn = h.mgr.InitSwarm
	h.mgr.chainer.preSpawnedPersistCrashFn = func(_ context.Context, snap *SwarmSnapshot, _ followUpChainReservation) error {
		win1SpawnedID = snap.SwarmID
		return wantWin1Crash
	}
	if _, err := h.mgr.ChainFollowUp(h.ctx, srcW1.id, "fu-win1", FollowUpChainOptions{CreateFollowUpTask: true}); !errors.Is(err, wantWin1Crash) {
		t.Fatalf("expected simulated Window 1 crash, got %v", err)
	}
	h.mgr.chainer.preSpawnedPersistCrashFn = nil

	// Confirm durable marker on disk is still State="reserved" with non-empty ReservationToken.
	_, win1ResPath := followUpReservationPaths(h.dir, srcW1.id, "fu-win1")
	preRecRes, ok, loadErr := loadFollowUpReservationStrict(win1ResPath)
	if loadErr != nil || !ok || preRecRes.State != followUpReservationStateReserved || preRecRes.SpawnedSwarmID != "" || preRecRes.ReservationToken == "" {
		t.Fatalf("expected persisted pre-spawn reserved marker with token, got ok=%v err=%v res=%+v", ok, loadErr, preRecRes)
	}

	// Perform an unrelated mutation on srcW1 (chaining fu-sibling) to bump SwarmHandoffRecord.Revision!
	sibRes, err := h.mgr.ChainFollowUp(h.ctx, srcW1.id, "fu-sibling", FollowUpChainOptions{})
	if err != nil || sibRes.Outcome != FollowUpChainOutcomeChained {
		t.Fatalf("expected sibling follow-up chain to succeed, got res=%+v err=%v", sibRes, err)
	}

	// Restart a fresh Manager on h.dir and retry fu-win1: MUST recover win1SpawnedID across the
	// unrelated revision bump without spawning a duplicate swarm.
	mgrRestart, err := NewManager(h.ls, h.dir, t.TempDir(), nil)
	if err != nil {
		t.Fatalf("NewManager(mgrRestart): %v", err)
	}
	t.Cleanup(mgrRestart.Close)
	var restartSpawns atomic.Int32
	mgrRestart.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
		restartSpawns.Add(1)
		return mgrRestart.InitSwarm(ctx, req)
	}
	win1Recovered, err := mgrRestart.ChainFollowUp(h.ctx, srcW1.id, "fu-win1", FollowUpChainOptions{CreateFollowUpTask: true})
	if err != nil {
		t.Fatalf("Window 1 recovery ChainFollowUp failed: %v", err)
	}
	if restartSpawns.Load() != 0 {
		t.Fatalf("expected 0 new InitSwarm calls recovering Window 1 crash, got %d", restartSpawns.Load())
	}
	if !win1Recovered.Recovered || win1Recovered.Outcome != FollowUpChainOutcomeChained || win1Recovered.ChainedSwarmID != win1SpawnedID {
		t.Fatalf("expected Window 1 recovery binding to %s, got %+v", win1SpawnedID, win1Recovered)
	}
	recSnap, ok := mgrRestart.GetSwarm(win1SpawnedID)
	if !ok || len(recSnap.Tasks) != 1 {
		t.Fatalf("expected recovered swarm %s to receive initial task, got ok=%v tasks=%d", win1SpawnedID, ok, len(recSnap.Tasks))
	}

	// 3. Simulated crash AFTER durable "spawned" reservation write BEFORE MarkHandoffFollowUpChained CAS
	// (Window 2), ALSO followed by an unrelated record revision bump before mgr2 retries:
	// mgr2 MUST still recover the existing SpawnedSwarmID cleanly with ZERO extra InitSwarm spawns.
	wantCrash := errors.New("simulated hard stop after spawned reservation")
	var mgr1SpawnedID string
	h.mgr.chainer.initFn = h.mgr.InitSwarm
	h.mgr.chainer.postSpawnCrashFn = func(_ context.Context, snap *SwarmSnapshot, _ followUpChainReservation) error {
		mgr1SpawnedID = snap.SwarmID
		return wantCrash
	}
	if _, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-crash-recover", FollowUpChainOptions{}); !errors.Is(err, wantCrash) {
		t.Fatalf("expected simulated crash error, got %v", err)
	}
	h.mgr.chainer.postSpawnCrashFn = nil

	// Unrelated revision bump on src via chaining fu-rev-bump before mgr2 retries fu-crash-recover.
	curSrc, err := h.mgr.SwarmHandoff(src.id)
	if err != nil {
		t.Fatal(err)
	}
	bumpChain, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-rev-bump", FollowUpChainOptions{})
	if err != nil || bumpChain.Outcome != FollowUpChainOutcomeChained {
		t.Fatalf("ChainFollowUp(fu-rev-bump): res=%+v err=%v", bumpChain, err)
	}
	bumpedSrc, err := h.mgr.SwarmHandoff(src.id)
	if err != nil || bumpedSrc.Revision <= curSrc.Revision {
		t.Fatalf("expected revision bump, before=%d after=%+v err=%v", curSrc.Revision, bumpedSrc, err)
	}

	var mgr2Spawns atomic.Int32
	mgr2.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
		mgr2Spawns.Add(1)
		return mgr2.InitSwarm(ctx, req)
	}
	recRes, err := mgr2.ChainFollowUp(h.ctx, src.id, "fu-crash-recover", FollowUpChainOptions{})
	if err != nil {
		t.Fatalf("recovery ChainFollowUp on mgr2 failed: %v", err)
	}
	if mgr2Spawns.Load() != 0 {
		t.Fatalf("expected 0 new InitSwarm calls during Window 2 recovery, got %d", mgr2Spawns.Load())
	}
	if !recRes.Recovered || recRes.Outcome != FollowUpChainOutcomeChained || recRes.ChainedSwarmID != mgr1SpawnedID {
		t.Fatalf("expected recovered follow-up binding to %s, got %+v", mgr1SpawnedID, recRes)
	}

	// 4. Ambiguous/corrupt reservation markers MUST fail closed without deleting marker or spawning.
	_, ambResPath := followUpReservationPaths(h.dir, src.id, "fu-ambiguous")
	if err := os.MkdirAll(filepath.Dir(ambResPath), 0o755); err != nil {
		t.Fatal(err)
	}
	ambCases := []struct {
		name    string
		payload string
	}{
		{name: "missing_token", payload: `{"source_swarm_id":"` + src.id + `","follow_up_id":"fu-ambiguous","state":"reserved","record_revision":1}`},
		{name: "missing_spawned_swarm", payload: `{"source_swarm_id":"` + src.id + `","follow_up_id":"fu-ambiguous","state":"spawned","spawned_swarm_id":"swm-nonexistent"}`},
		{name: "corrupt_json", payload: `{not-json`},
	}
	for _, tc := range ambCases {
		if err := os.WriteFile(ambResPath, []byte(tc.payload), 0o600); err != nil {
			t.Fatalf("%s write ambiguous marker: %v", tc.name, err)
		}
		var failClosedSpawns atomic.Int32
		h.mgr.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
			failClosedSpawns.Add(1)
			return h.mgr.InitSwarm(ctx, req)
		}
		_, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-ambiguous", FollowUpChainOptions{})
		if !errors.Is(err, ErrFollowUpAmbiguousReservation) {
			t.Fatalf("%s: expected ErrFollowUpAmbiguousReservation, got %v", tc.name, err)
		}
		if failClosedSpawns.Load() != 0 {
			t.Fatalf("%s: expected 0 spawns on fail-closed reservation, got %d", tc.name, failClosedSpawns.Load())
		}
		if _, statErr := os.Stat(ambResPath); statErr != nil {
			t.Fatalf("%s: ambiguous marker must be preserved on disk, statErr=%v", tc.name, statErr)
		}
	}
	_ = os.Remove(ambResPath)
}

func TestFollowUpChainer_NoRepeatMergeOnRetryAndCancelsOrphans(t *testing.T) {
	t.Parallel()
	h := newTestHarness(t)

	// 4(a). Post-spawn crash retry MUST NOT re-execute RunVerifiedRepoMergePipeline.
	container := t.TempDir()
	repo := filepath.Join(container, "repo-nomerge-dup")
	initMergeTestRepo(t, repo, map[string]string{"pkg/m/f.go": "package m\n"})
	if err := os.WriteFile(filepath.Join(repo, "pkg/m/f.go"), []byte("package m\nconst Step = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	src := h.initSwarm("coord-nr", "nr", "No repeat merge on retry")
	src.spawn("w1", RoleWorker, "pro-next")
	src.spawn("rv", RoleVerifier, "flash-next")
	src.task("t_m", "merge pkg/m", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/m"} })
	src.claim("t_m", "w1")
	src.complete("t_m", "w1", "rv", "verified")
	if err := h.mgr.RegisterSwarmFollowUps(src.id, []memoria.HandoffFollowUp{
		{FollowUpID: "fu-merge-once", Title: "MergeOnce", GoalPurpose: "Chain after single merge", TargetRepos: []string{repo}, OwnedPaths: []string{"pkg/m"}, AutoChain: true},
		{FollowUpID: "fu-term-stale", Title: "TermStale", GoalPurpose: "Clean orphan on terminal fast-path", AutoChain: true},
		{FollowUpID: "fu-term-cas", Title: "TermCAS", GoalPurpose: "Cancel orphan when CAS loses to Completed/Cancelled", AutoChain: true},
	}); err != nil {
		t.Fatalf("RegisterSwarmFollowUps: %v", err)
	}
	src.finish(SwarmStatusCompleted, true)

	crashErr := errors.New("crash after merge+spawn before CAS")
	var firstSpawnID string
	h.mgr.chainer.postSpawnCrashFn = func(_ context.Context, snap *SwarmSnapshot, _ followUpChainReservation) error {
		firstSpawnID = snap.SwarmID
		return crashErr
	}
	if _, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-merge-once", FollowUpChainOptions{
		AllowedRepoRoots: []string{container},
		MergeTargets: []RepoMergeTarget{{
			RepoRoot: repo, TaskName: "t_m", SourceFiles: []string{"pkg/m/f.go"},
		}},
	}); !errors.Is(err, crashErr) {
		t.Fatalf("expected crashErr after spawn, got %v", err)
	}
	h.mgr.chainer.postSpawnCrashFn = nil
	headAfterFirst := runMergeGitTest(t, repo, "rev-parse", "HEAD")

	// Modify pkg/m/f.go again in working tree: if RunVerifiedRepoMergePipeline ran again, it would add another commit!
	if err := os.WriteFile(filepath.Join(repo, "pkg/m/f.go"), []byte("package m\nconst Step = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	recMerge, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-merge-once", FollowUpChainOptions{
		AllowedRepoRoots: []string{container},
		MergeTargets: []RepoMergeTarget{{
			RepoRoot: repo, TaskName: "t_m", SourceFiles: []string{"pkg/m/f.go"},
		}},
	})
	if err != nil {
		t.Fatalf("retry ChainFollowUp failed: %v", err)
	}
	if !recMerge.Recovered || recMerge.ChainedSwarmID != firstSpawnID {
		t.Fatalf("expected recovered binding to %s, got %+v", firstSpawnID, recMerge)
	}
	if headAfterRetry := runMergeGitTest(t, repo, "rev-parse", "HEAD"); headAfterRetry != headAfterFirst {
		t.Fatalf("RunVerifiedRepoMergePipeline re-executed on post-spawn retry: HEAD %s -> %s", headAfterFirst, headAfterRetry)
	}

	// 4(b)-1: Fast-path Completed/Cancelled MUST cancel any unchosen swarm in durable resPath before deleting it.
	staleOrphan := h.initSwarm("coord-stale-orp", "stale-orp", "Unchosen orphan on Completed")
	_, staleResPath := followUpReservationPaths(h.dir, src.id, "fu-term-stale")
	if err := writeFollowUpReservationAtomic(staleResPath, followUpChainReservation{
		SourceSwarmID:  src.id,
		FollowUpID:     "fu-term-stale",
		State:          followUpReservationStateSpawned,
		SpawnedSwarmID: staleOrphan.id,
	}); err != nil {
		t.Fatal(err)
	}
	recCur, _ := h.mgr.SwarmHandoff(src.id)
	if _, err := h.mgr.MarkHandoffFollowUpChained(memoria.MarkFollowUpChainedRequest{
		SwarmID:                src.id,
		FollowUpID:             "fu-term-stale",
		ExpectedRecordRevision: recCur.Revision,
		Status:                 memoria.HandoffFollowUpStatusCompleted,
		RequestID:              "mark-done-stale",
	}); err != nil {
		t.Fatalf("mark fu-term-stale completed: %v", err)
	}
	termRes, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-term-stale", FollowUpChainOptions{})
	if err != nil || termRes.Outcome != FollowUpChainOutcomeTerminal {
		t.Fatalf("expected Terminal outcome, got res=%+v err=%v", termRes, err)
	}
	if sSnap, ok := h.mgr.GetSwarm(staleOrphan.id); !ok || sSnap.Status != SwarmStatusCancelled {
		t.Fatalf("expected stale orphan %s cancelled on fast-path, got ok=%v snap=%+v", staleOrphan.id, ok, sSnap)
	}
	if _, statErr := os.Stat(staleResPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected staleResPath removed, statErr=%v", statErr)
	}

	// 4(b)-2: CAS conflict where follow-up concurrently became Cancelled MUST cancel spawned orphan & return Terminal.
	var casOrphanID string
	var once sync.Once
	h.mgr.chainer.initFn = func(ctx context.Context, req InitSwarmRequest) (*SwarmSnapshot, error) {
		snap, initErr := h.mgr.InitSwarm(ctx, req)
		if initErr != nil {
			return nil, initErr
		}
		once.Do(func() {
			casOrphanID = snap.SwarmID
			cur, _ := h.mgr.SwarmHandoff(src.id)
			_, _ = h.mgr.MarkHandoffFollowUpChained(memoria.MarkFollowUpChainedRequest{
				SwarmID:                src.id,
				FollowUpID:             "fu-term-cas",
				ExpectedRecordRevision: cur.Revision,
				Status:                 memoria.HandoffFollowUpStatusCancelled,
				RequestID:              "concurrent-cancel",
			})
		})
		return snap, nil
	}
	casTermRes, err := h.mgr.ChainFollowUp(h.ctx, src.id, "fu-term-cas", FollowUpChainOptions{})
	if err != nil || casTermRes.Outcome != FollowUpChainOutcomeTerminal {
		t.Fatalf("expected Terminal outcome on concurrent cancel CAS, got res=%+v err=%v", casTermRes, err)
	}
	if oSnap, ok := h.mgr.GetSwarm(casOrphanID); !ok || oSnap.Status != SwarmStatusCancelled {
		t.Fatalf("expected concurrent CAS orphan %s cancelled, got ok=%v snap=%+v", casOrphanID, ok, oSnap)
	}
}

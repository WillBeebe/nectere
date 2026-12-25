package swarm

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

type meshTestFed struct {
	mu         sync.Mutex
	peers      []FederationPeerInfo
	registered []string
	dispatched []string
	closed     []string
	cancels    []RemoteTaskCancelRequest
}

func (f *meshTestFed) setPeers(peers []FederationPeerInfo) {
	f.mu.Lock()
	f.peers = slices.Clone(peers)
	f.mu.Unlock()
}

func (f *meshTestFed) ListFederationPeersForSwarm(_ context.Context, _ FederationPeerQuery) ([]FederationPeerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.peers), nil
}

func (f *meshTestFed) RegisterRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.registered = append(f.registered, swarmID+":"+mem.ComlinkPeer+":"+mem.Name)
	return "call-" + mem.ComlinkPeer + "-" + mem.Name, nil
}

func (f *meshTestFed) DispatchRemoteTask(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, _ []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dispatched = append(f.dispatched, swarmID+":"+mem.ComlinkPeer+":"+task.Name)
	return nil
}

func (f *meshTestFed) DispatchRemoteReview(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ string, _ []byte) error {
	return nil
}

func (f *meshTestFed) CloseRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = append(f.closed, swarmID+":"+mem.Name)
	return nil
}

func (f *meshTestFed) CancelRemoteTask(_ context.Context, req RemoteTaskCancelRequest) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancels = append(f.cancels, req)
	return nil
}

func writeSignedMeshBalanceOverlay(t *testing.T, dir string, priv ed25519.PrivateKey, keyID string, createdAt, expiresAt int64) string {
	t.Helper()
	rawModel := slices.Clone(meshbalance.EmbeddedBytes())
	sum := sha256.Sum256(rawModel)
	sumHex := hex.EncodeToString(sum[:])

	modelPath := filepath.Join(dir, meshbalance.ModelFilename)
	if err := os.WriteFile(modelPath, rawModel, 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", modelPath, err)
	}

	manifest := overlay.F32Manifest{
		F32ManifestPayload: overlay.F32ManifestPayload{
			SchemaVersion: overlay.F32ManifestSchemaVersion,
			Source:        overlay.SourceSignedLocalOverlay,
			KeyID:         keyID,
			CompatEnv:     startermemoria.DefaultCompatEnv(),
			Models: []overlay.F32ManifestEntry{
				{
					Name:    meshbalance.ModelFilename,
					SHA256:  sumHex,
					Version: "v1-test",
					Bytes:   int64(len(rawModel)),
				},
			},
			CreatedAtUnix: createdAt,
			ExpiresAtUnix: expiresAt,
		},
	}
	if err := overlay.SignF32Manifest(&manifest, priv, keyID); err != nil {
		t.Fatalf("SignF32Manifest: %v", err)
	}
	manRaw, err := manifest.CanonicalBytes()
	if err != nil {
		t.Fatalf("CanonicalBytes: %v", err)
	}
	manPath := filepath.Join(dir, overlay.F32ManifestFileName)
	if err := os.WriteFile(manPath, manRaw, 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", manPath, err)
	}
	return sumHex
}

func TestMultiSwarmScheduler_Layer3OverlayTrustAndExpiry(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	meshbalance.ResetActiveModel()
	t.Setenv(overlay.EnvModelDir, "builtin")

	mgr, _, _ := newTurnLoopTestManager(t, 8)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	otherPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey other: %v", err)
	}

	dir := t.TempDir()
	now := time.Now().Unix() - 120
	wantSHA := writeSignedMeshBalanceOverlay(t, dir, priv, "mesh-test-key", now, now+3600)

	// Clear builtin kill-switch before testing signed overlay dir.
	t.Setenv(overlay.EnvModelDir, dir)
	info, err := mgr.ReloadMeshBalanceRuntime(dir,
		overlay.WithTrustedKey("mesh-test-key", pub),
		overlay.WithNowUnix(now+60),
	)
	if err != nil {
		t.Fatalf("ReloadMeshBalanceRuntime(valid): %v", err)
	}
	if !info.Status.UsingOverride || !info.Status.Signed || !info.Status.Verified {
		t.Fatalf("expected verified signed Layer-3 override, got %+v", info.Status)
	}
	if info.Status.SHA256 != wantSHA {
		t.Fatalf("overlay sha256 = %q, want %q", info.Status.SHA256, wantSHA)
	}

	// Untrusted public key must fail closed and revert cleanly to embedded baseline.
	badInfo, badErr := mgr.ReloadMeshBalanceRuntime(dir,
		overlay.WithTrustedKey("mesh-test-key", otherPub),
		overlay.WithNowUnix(now+60),
	)
	if badErr == nil {
		t.Fatal("expected error for wrong trust key")
	}
	if badInfo.Status.UsingOverride {
		t.Fatalf("expected embedded fallback after trust failure, got %+v", badInfo.Status)
	}

	// Expired manifest must fail closed even with a valid signature.
	expInfo, expErr := mgr.ReloadMeshBalanceRuntime(dir,
		overlay.WithTrustedKey("mesh-test-key", pub),
		overlay.WithNowUnix(now+7200),
	)
	if expErr == nil {
		t.Fatal("expected error for expired manifest")
	}
	if expInfo.Status.UsingOverride {
		t.Fatalf("expected embedded fallback after expiry, got %+v", expInfo.Status)
	}
}

func TestMultiSwarmScheduler_Turn1EagerMeshAndConstraints(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 2)
	fed := &meshTestFed{}
	fed.setPeers([]FederationPeerInfo{
		{
			PeerNumber:      "peer-heavy",
			PeerShortID:     "peer-heavy",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       4,
			MaxLocalWorkers: 8,
			CPUCores:        64,
			MemAvailBytes:   128 << 30,
			Score:           950,
			RTTMs:           12,
			HostKinds:       []string{"codex"},
		},
		{
			PeerNumber:      "peer-cursor",
			PeerShortID:     "peer-cursor",
			State:           "online",
			Online:          true,
			HelloVerified:   true,
			Eligible:        true,
			FreeSlots:       1,
			MaxLocalWorkers: 2,
			CPUCores:        8,
			MemAvailBytes:   16 << 30,
			Score:           550,
			RTTMs:           25,
			HostKinds:       []string{"cursor"},
		},
		{
			PeerNumber:       "peer-down",
			PeerShortID:      "peer-down",
			State:            "offline",
			Online:           false,
			Eligible:         false,
			FreeSlots:        16,
			IneligibleReason: "offline",
		},
	})
	mgr.SetFederationDispatcher(fed)

	snap, coordConv := initTestSwarmForTurnLoop(t, mgr, "mesh-turn1", false)
	heavyTrue := true
	heavyFalse := false
	_, err := mgr.CreateTasksBatch(snap.SwarmID, coordConv, []CreateTaskRequest{
		{
			Name:         "t-heavy-build",
			Purpose:      "Heavy go package implementation and test verification",
			CostTier:     "complex",
			HeavyCompute: &heavyTrue,
			OwnedPaths:   []string{"internal/core/engine.go", "internal/core/engine_test.go", "internal/core/store.go"},
		},
		{
			Name:           "t-local-only",
			Purpose:        "Local-only doc check",
			CostTier:       "standard",
			HeavyCompute:   &heavyFalse,
			CapabilityTags: []string{"local_only"},
			OwnedPaths:     []string{"docs/guide.md"},
		},
		{
			Name:           "t-cursor-host",
			Purpose:        "Cursor-specific UI adjustment",
			CostTier:       "standard",
			CapabilityTags: []string{"host_kind:cursor"},
			OwnedPaths:     []string{"internal/ui/panel.fari"},
		},
		{
			Name:           "t-missing-host",
			Purpose:        "Impossible host kind check",
			CostTier:       "standard",
			CapabilityTags: []string{"host_kind:unknown-runtime"},
			OwnedPaths:     []string{"internal/ui/other.go"},
		},
		{
			Name:         "t-light-read",
			Purpose:      "Lightweight summary check",
			CostTier:     "trivial",
			HeavyCompute: &heavyFalse,
			ReadOnly:     true,
			ReadPaths:    []string{"internal/api/types.go"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch: %v", err)
	}

	plan, err := mgr.DispatchTurn1EagerMesh(ctx, snap.SwarmID, coordConv, 16)
	if err != nil {
		t.Fatalf("DispatchTurn1EagerMesh: %v", err)
	}

	byTask := make(map[string]MultiSwarmTurn1Assignment, len(plan.Assignments))
	perNode := make(map[string]int)
	for _, a := range plan.Assignments {
		byTask[a.TaskName] = a
		perNode[a.NodeID]++
		if a.NodeID == "peer-down" {
			t.Fatalf("assigned task %q onto unhealthy peer-down", a.TaskName)
		}
	}

	if a, ok := byTask["t-heavy-build"]; !ok || a.IsLocal || a.ComlinkPeer != "peer-heavy" {
		t.Fatalf("expected t-heavy-build steered to high-capacity peer-heavy, got %+v (ok=%v)", a, ok)
	}
	if a, ok := byTask["t-local-only"]; !ok || !a.IsLocal {
		t.Fatalf("expected t-local-only strictly local, got %+v (ok=%v)", a, ok)
	}
	if a, ok := byTask["t-cursor-host"]; !ok || a.ComlinkPeer != "peer-cursor" {
		t.Fatalf("expected t-cursor-host on peer-cursor, got %+v (ok=%v)", a, ok)
	}
	if !slices.Contains(plan.SkippedConstraint, "t-missing-host") {
		t.Fatalf("expected t-missing-host in SkippedConstraint, got %+v", plan.SkippedConstraint)
	}
	if _, ok := byTask["t-light-read"]; !ok {
		t.Fatalf("expected t-light-read assigned in Turn 1, plan=%+v", plan)
	}
	if perNode["peer-heavy"] > 4 || perNode["peer-cursor"] > 1 || perNode["local"] > 2 {
		t.Fatalf("node FreeSlots exceeded: %+v", perNode)
	}

	after, ok := mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	if after.Tasks["t-heavy-build"].Status != TaskStatusActive || after.Tasks["t-local-only"].Status != TaskStatusActive ||
		after.Tasks["t-cursor-host"].Status != TaskStatusActive || after.Tasks["t-light-read"].Status != TaskStatusActive {
		t.Fatalf("expected Turn-1 assigned tasks active, got statuses: heavy=%s local=%s cursor=%s light=%s",
			after.Tasks["t-heavy-build"].Status,
			after.Tasks["t-local-only"].Status,
			after.Tasks["t-cursor-host"].Status,
			after.Tasks["t-light-read"].Status)
	}
	if after.Tasks["t-missing-host"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected unconstrained/impossible host task unclaimed, got %s", after.Tasks["t-missing-host"].Status)
	}
}

func TestMultiSwarmScheduler_CrossSwarmDisjointPathConflict(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 8)
	mgr.SetMeshDefaultRepo("nectere")

	repoDir := initTestGitRepo(t, "internal/swarm/engine.go", "internal/ui/status.fari")
	autoDisp := false
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "swarm-a", GoalPurpose: "Cross-swarm envelope test A", CoordinatorConvID: "conv-coord-swarm-a",
		AutoDispatch: &autoDisp, AutoSettle: true, WorkspaceURIs: []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	coordA := "conv-coord-swarm-a"
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "w-a1", Role: RoleWorker, Brief: "worker a1", StartParked: true, Workspace: WorkspaceWorktree,
	}); err != nil {
		t.Fatalf("SpawnMember A: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "a-glob-task", Purpose: "Own swarm dir",
		OwnedPaths: []string{"internal/swarm/**"},
	}); err != nil {
		t.Fatalf("CreateTask A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: "a-glob-task", Assignee: "w-a1",
	}); err != nil {
		t.Fatalf("ClaimTask A: %v", err)
	}

	snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "swarm-b", false)
	if _, err := mgr.CreateTasksBatch(snapB.SwarmID, coordB, []CreateTaskRequest{
		{
			Name:       "b-overlap-exact",
			Purpose:    "Overlaps active ** envelope",
			OwnedPaths: []string{"internal/swarm/engine.go"},
		},
		{
			Name:       "b-overlap-rune",
			Purpose:    "Overlaps active envelope via rune glob",
			OwnedPaths: []string{"internal/swarm/file_?.go"},
		},
		{
			Name:       "b-disjoint",
			Purpose:    "Strictly disjoint ui task",
			OwnedPaths: []string{"internal/ui/status.fari"},
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch B: %v", err)
	}

	// Explicit DisjointPathEnvelope conflict check must catch both overlapping paths and pass disjoint path.
	confHit, err := mgr.CheckCrossSwarmPathConflict(ctx, snapB.SwarmID, meshbalance.DisjointPathEnvelope{
		SwarmID:    snapB.SwarmID,
		Repo:       "nectere",
		OwnedPaths: []string{"internal/swarm/foo_?.go"},
	}, "")
	if err != nil || !confHit.Conflict {
		t.Fatalf("expected symmetric ** / rune glob conflict across swarms, got %+v err=%v", confHit, err)
	}

	plan, err := mgr.DispatchTurn1EagerMesh(ctx, snapB.SwarmID, coordB, 8)
	if err != nil {
		t.Fatalf("DispatchTurn1EagerMesh B: %v", err)
	}
	if !slices.Contains(plan.SkippedConflict, "b-overlap-exact") || !slices.Contains(plan.SkippedConflict, "b-overlap-rune") {
		t.Fatalf("expected conflicting tasks blocked in SkippedConflict, got %+v", plan.SkippedConflict)
	}
	if len(plan.Assignments) != 1 || plan.Assignments[0].TaskName != "b-disjoint" {
		t.Fatalf("expected only b-disjoint assigned, got %+v", plan.Assignments)
	}
}

func TestMultiSwarmScheduler_SpaceMakerHedgeFirstAndConflictFailClosed(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()
	mgr, _, _ := newTurnLoopTestManager(t, 8)
	mgr.SetMeshDefaultRepo("nectere")

	repoDir := initTestGitRepo(t, "pkg/alpha/a.go", "pkg/beta/b.go", "pkg/gamma/g.go", "pkg/delta/d.go")
	autoDisp := false
	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "swarm-occupier", GoalPurpose: "Space-maker hedge-first test", CoordinatorConvID: "conv-coord-occupier",
		AutoDispatch: &autoDisp, AutoSettle: true, WorkspaceURIs: []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm occupier: %v", err)
	}
	coordA := "conv-coord-occupier"
	for _, wn := range []string{"w-p1", "w-p2", "w-hp", "w-hh", "w-sat"} {
		ws := WorkspaceInherit
		if wn == "w-hh" {
			ws = WorkspaceWorktree
		}
		var caps []string
		if wn == "w-sat" {
			caps = []string{"low_prio_saturation"}
		}
		if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: wn, Role: RoleWorker, CapabilityTags: caps, Brief: "worker " + wn, StartParked: true, Workspace: ws,
		}); err != nil {
			t.Fatalf("SpawnMember %s: %v", wn, err)
		}
	}

	heavyFalse := false
	_, err = mgr.CreateTasksBatch(snapA.SwarmID, coordA, []CreateTaskRequest{
		{Name: "prim-1", Purpose: "Primary unique task 1", OwnedPaths: []string{"pkg/alpha/a.go"}},
		{Name: "prim-2", Purpose: "Primary unique task 2", OwnedPaths: []string{"pkg/beta/b.go"}},
		{Name: "hedge-prim", Purpose: "Primary arm in speculative group", OwnedPaths: []string{"pkg/gamma/g.go"}},
		{Name: "hedge-dup", Purpose: "Duplicate speculative backup arm", OwnedPaths: []string{"pkg/gamma/g.go"}},
		{
			Name:           "sat-low",
			Purpose:        "Low priority opportunistic backfill",
			CostTier:       "trivial",
			HeavyCompute:   &heavyFalse,
			CapabilityTags: []string{"low_prio_saturation"},
			OwnedPaths:     []string{"pkg/delta/d.go"},
		},
	})
	if err != nil {
		t.Fatalf("CreateTasksBatch A: %v", err)
	}

	// Mark speculative group on hedge-prim & hedge-dup before claiming.
	lsA, err := mgr.getLive(snapA.SwarmID)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}
	if err := mgr.lockHydrated(lsA); err != nil {
		t.Fatalf("lockHydrated: %v", err)
	}
	tasks := lsA.aggregate.Tasks()
	tasks["hedge-prim"].SpeculativeGroup = "grp-gamma"
	tasks["hedge-prim"].SpeculativeAttemptID = "attempt-1"
	tasks["hedge-dup"].SpeculativeGroup = "grp-gamma"
	tasks["hedge-dup"].SpeculativeAttemptID = "attempt-2"
	lsA.aggregate.RestoreTasks(tasks, lsA.aggregate.TaskOrder())
	lsA.dirtySet.MarkTask("hedge-prim")
	lsA.dirtySet.MarkTask("hedge-dup")
	_ = lsA.flushDirtyLocked()
	lsA.mu.Unlock()

	claims := [][2]string{
		{"prim-1", "w-p1"},
		{"prim-2", "w-p2"},
		{"hedge-prim", "w-hp"},
		{"hedge-dup", "w-hh"},
		{"sat-low", "w-sat"},
	}
	for _, cl := range claims {
		if _, err := mgr.ClaimTask(ClaimTaskRequest{
			SwarmID: snapA.SwarmID, CallerConvID: coordA, TaskName: cl[0], Assignee: cl[1],
		}); err != nil {
			t.Fatalf("ClaimTask(%s): %v", cl[0], err)
		}
	}

	// 1. Conflicting incoming graph must shed ZERO slots.
	conflictRes, err := mgr.MakeSpaceForNonConflictingGraph(ctx, "swarm-incoming-conf", meshbalance.DisjointPathEnvelope{
		SwarmID:    "swarm-incoming-conf",
		Repo:       "nectere",
		OwnedPaths: []string{"pkg/alpha/a.go"},
	}, 2)
	if err != nil {
		t.Fatalf("MakeSpace(conflict): %v", err)
	}
	if !conflictRes.Plan.IncomingConflict || len(conflictRes.Evicted) != 0 {
		t.Fatalf("expected conflict fail-closed with 0 evictions, got %+v", conflictRes)
	}

	// 2. Non-conflicting incoming graph needing 2 slots must shed duplicate hedge FIRST,
	// then low-prio saturation slot, while NEVER aborting unique primary work (or sole primary attempt).
	smRes, err := mgr.MakeSpaceForNonConflictingGraph(ctx, "swarm-incoming-disjoint", meshbalance.DisjointPathEnvelope{
		SwarmID:    "swarm-incoming-disjoint",
		Repo:       "nectere",
		OwnedPaths: []string{"pkg/omega/new.go"},
	}, 2)
	if err != nil {
		t.Fatalf("MakeSpace(disjoint): %v", err)
	}
	if smRes.Plan.IncomingConflict || len(smRes.Evicted) != 2 {
		t.Fatalf("expected 2 non-conflicting evictions, got %+v", smRes)
	}
	if smRes.Evicted[0].TaskName != "hedge-dup" || smRes.Evicted[0].TierBand != meshbalance.SlotDuplicateHedge {
		t.Fatalf("expected first eviction to be duplicate hedge hedge-dup, got %+v", smRes.Evicted[0])
	}
	if smRes.Evicted[1].TaskName != "sat-low" || smRes.Evicted[1].TierBand != meshbalance.SlotLowPrioSaturation {
		t.Fatalf("expected second eviction to be sat-low saturation slot, got %+v", smRes.Evicted[1])
	}

	// 3. Requesting additional space when only unique primary slots remain must shed 0 slots.
	thirdRes, err := mgr.MakeSpaceForNonConflictingGraph(ctx, "swarm-incoming-disjoint-2", meshbalance.DisjointPathEnvelope{
		SwarmID:    "swarm-incoming-disjoint-2",
		Repo:       "nectere",
		OwnedPaths: []string{"pkg/zeta/more.go"},
	}, 2)
	if err != nil {
		t.Fatalf("MakeSpace(unique only): %v", err)
	}
	if len(thirdRes.Evicted) != 0 || thirdRes.ProtectedCount != 3 {
		t.Fatalf("expected 0 evictions and 3 protected unique primaries (prim-1, prim-2, hedge-prim), got %+v", thirdRes)
	}

	afterA, _ := mgr.GetSwarm(snapA.SwarmID)
	for _, kept := range []string{"prim-1", "prim-2", "hedge-prim"} {
		if afterA.Tasks[kept].Status != TaskStatusActive {
			t.Fatalf("unique primary %q was unexpectedly modified: status=%s", kept, afterA.Tasks[kept].Status)
		}
	}
	for _, shed := range []string{"hedge-dup", "sat-low"} {
		if afterA.Tasks[shed].Status != TaskStatusCancelled {
			t.Fatalf("expected %q cancelled, got %s", shed, afterA.Tasks[shed].Status)
		}
	}
}

func TestMultiSwarmScheduler_ConcurrentDispatchBarrierAndPendingAdmission(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()

	// 1. Overlapping envelopes across two different swarms racing behind a barrier:
	// "src/**" vs "src/a.go" must serialize atomically so strictly ONE becomes active.
	for iter := 0; iter < 5; iter++ {
		mgr, _, _ := newTurnLoopTestManager(t, 4)
		mgr.SetMeshDefaultRepo("nectere")
		snapA, coordA := initTestSwarmForTurnLoop(t, mgr, "barrier-overlap-a", false)
		snapB, coordB := initTestSwarmForTurnLoop(t, mgr, "barrier-overlap-b", false)
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snapA.SwarmID, CallerConvID: coordA, Name: "task-glob", Purpose: "Write src/**", OwnedPaths: []string{"src/**"},
		}); err != nil {
			t.Fatalf("iter %d CreateTask A: %v", iter, err)
		}
		if _, err := mgr.CreateTask(CreateTaskRequest{
			SwarmID: snapB.SwarmID, CallerConvID: coordB, Name: "task-leaf", Purpose: "Write src/a.go", OwnedPaths: []string{"src/a.go"},
		}); err != nil {
			t.Fatalf("iter %d CreateTask B: %v", iter, err)
		}

		var ready, done sync.WaitGroup
		ready.Add(2)
		done.Add(2)
		start := make(chan struct{})
		var planA, planB *MultiSwarmTurn1Plan
		var errA, errB error
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			planA, errA = mgr.DispatchTurn1EagerMesh(ctx, snapA.SwarmID, coordA, 4)
		}()
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			planB, errB = mgr.DispatchTurn1EagerMesh(ctx, snapB.SwarmID, coordB, 4)
		}()
		ready.Wait()
		close(start)
		done.Wait()

		if errA != nil || errB != nil {
			t.Fatalf("iter %d unexpected dispatch errors: errA=%v errB=%v", iter, errA, errB)
		}
		afterA, _ := mgr.GetSwarm(snapA.SwarmID)
		afterB, _ := mgr.GetSwarm(snapB.SwarmID)
		aActive := afterA.Tasks["task-glob"].Status == TaskStatusActive
		bActive := afterB.Tasks["task-leaf"].Status == TaskStatusActive
		if aActive == bActive {
			t.Fatalf("iter %d overlapping race violated mutual exclusion: task-glob=%s task-leaf=%s (planA=%+v planB=%+v)",
				iter, afterA.Tasks["task-glob"].Status, afterB.Tasks["task-leaf"].Status, planA, planB)
		}
		if aActive && (!slices.Contains(planB.SkippedConflict, "task-leaf") || afterB.Tasks["task-leaf"].Status != TaskStatusUnclaimed) {
			t.Fatalf("iter %d expected loser B skipped_conflict and unclaimed, planB=%+v status=%s", iter, planB, afterB.Tasks["task-leaf"].Status)
		}
		if bActive && (!slices.Contains(planA.SkippedConflict, "task-glob") || afterA.Tasks["task-glob"].Status != TaskStatusUnclaimed) {
			t.Fatalf("iter %d expected loser A skipped_conflict and unclaimed, planA=%+v status=%s", iter, planA, afterA.Tasks["task-glob"].Status)
		}
	}

	// 2. Repeat barrier race with disjoint paths across two swarms to confirm concurrent progress.
	mgr, _, _ := newTurnLoopTestManager(t, 4)
	mgr.SetMeshDefaultRepo("nectere")
	snapC, coordC := initTestSwarmForTurnLoop(t, mgr, "barrier-disjoint-c", false)
	snapD, coordD := initTestSwarmForTurnLoop(t, mgr, "barrier-disjoint-d", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapC.SwarmID, CallerConvID: coordC, Name: "task-alpha", Purpose: "Write src/alpha/**", OwnedPaths: []string{"src/alpha/**"},
	}); err != nil {
		t.Fatalf("CreateTask C: %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapD.SwarmID, CallerConvID: coordD, Name: "task-beta", Purpose: "Write src/beta/b.go", OwnedPaths: []string{"src/beta/b.go"},
	}); err != nil {
		t.Fatalf("CreateTask D: %v", err)
	}

	var ready2, done2 sync.WaitGroup
	ready2.Add(2)
	done2.Add(2)
	start2 := make(chan struct{})
	var planC, planD *MultiSwarmTurn1Plan
	go func() {
		defer done2.Done()
		ready2.Done()
		<-start2
		planC, _ = mgr.DispatchTurn1EagerMesh(ctx, snapC.SwarmID, coordC, 4)
	}()
	go func() {
		defer done2.Done()
		ready2.Done()
		<-start2
		planD, _ = mgr.DispatchTurn1EagerMesh(ctx, snapD.SwarmID, coordD, 4)
	}()
	ready2.Wait()
	close(start2)
	done2.Wait()

	afterC, _ := mgr.GetSwarm(snapC.SwarmID)
	afterD, _ := mgr.GetSwarm(snapD.SwarmID)
	if afterC.Tasks["task-alpha"].Status != TaskStatusActive || afterD.Tasks["task-beta"].Status != TaskStatusActive {
		t.Fatalf("disjoint barrier race must run both concurrently: alpha=%s beta=%s (planC=%+v planD=%+v)",
			afterC.Tasks["task-alpha"].Status, afterD.Tasks["task-beta"].Status, planC, planD)
	}

	// 3. Pending reservation stays independent of RefreshMeshEnvelopeIndex, releases on failure,
	// and hands off cleanly once claimed.
	snapE, coordE := initTestSwarmForTurnLoop(t, mgr, "pending-lifecycle-e", false)
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: snapE.SwarmID, CallerConvID: coordE, Name: "pending-task", Purpose: "Reserve gamma/**", OwnedPaths: []string{"src/gamma/**"},
	}); err != nil {
		t.Fatalf("CreateTask E: %v", err)
	}
	gammaGlob := meshbalance.DisjointPathEnvelope{SwarmID: snapE.SwarmID, Repo: "nectere", OwnedPaths: []string{"src/gamma/**"}}
	gammaLeaf := meshbalance.DisjointPathEnvelope{SwarmID: snapD.SwarmID, Repo: "nectere", OwnedPaths: []string{"src/gamma/x.go"}}
	tok, conf, err := mgr.ReserveMeshEnvelope(ctx, snapE.SwarmID, "pending-task", "", gammaGlob)
	if err != nil || conf.Conflict || tok == 0 {
		t.Fatalf("ReserveMeshEnvelope unexpected failure: tok=%d conf=%+v err=%v", tok, conf, err)
	}
	mgr.RefreshMeshEnvelopeIndex()
	if check, _ := mgr.CheckCrossSwarmPathConflict(ctx, snapD.SwarmID, gammaLeaf, ""); !check.Conflict {
		t.Fatalf("RefreshMeshEnvelopeIndex must preserve pending dispatch reservation: %+v", check)
	}
	mgr.ReleaseMeshEnvelope(snapE.SwarmID, "pending-task", tok)
	if checkAfterRel, _ := mgr.CheckCrossSwarmPathConflict(ctx, snapD.SwarmID, gammaLeaf, ""); checkAfterRel.Conflict {
		t.Fatalf("expected conflict cleared after ReleaseMeshEnvelope, got %+v", checkAfterRel)
	}
}

func TestMultiSwarmScheduler_SpaceMakerStalePlanBarrierProtectsLastLiveAttempt(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()

	setupGroup := func(title, group string, claimPrim bool) (*Manager, string, string) {
		t.Helper()
		mgr, _, _ := newTurnLoopTestManager(t, 6)
		mgr.SetMeshDefaultRepo("nectere")
		repoDir := initTestGitRepo(t, "pkg/gamma/g.go")
		autoDisp := false
		coord := "conv-coord-" + title
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title: title, GoalPurpose: "Stale space-maker barrier", CoordinatorConvID: coord,
			AutoDispatch: &autoDisp, AutoSettle: false, WorkspaceURIs: []string{repoDir},
		})
		if err != nil {
			t.Fatalf("InitSwarm %s: %v", title, err)
		}
		for _, wn := range []string{"w-p", "w-h"} {
			ws := WorkspaceInherit
			if wn == "w-h" {
				ws = WorkspaceWorktree
			}
			if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
				SwarmID: snap.SwarmID, CallerConvID: coord, Name: wn, Role: RoleWorker, Brief: "worker " + wn, StartParked: true, Workspace: ws,
			}); err != nil {
				t.Fatalf("SpawnMember %s: %v", wn, err)
			}
		}
		if _, err := mgr.CreateTasksBatch(snap.SwarmID, coord, []CreateTaskRequest{
			{Name: "hedge-prim", Purpose: "Primary arm", OwnedPaths: []string{"pkg/gamma/g.go"}},
			{Name: "hedge-dup", Purpose: "Duplicate arm", OwnedPaths: []string{"pkg/gamma/g.go"}},
		}); err != nil {
			t.Fatalf("CreateTasksBatch: %v", err)
		}
		ls, err := mgr.getLive(snap.SwarmID)
		if err != nil {
			t.Fatalf("getLive: %v", err)
		}
		if err := mgr.lockHydrated(ls); err != nil {
			t.Fatalf("lockHydrated: %v", err)
		}
		tasks := ls.aggregate.Tasks()
		tasks["hedge-prim"].SpeculativeGroup = group
		tasks["hedge-prim"].SpeculativeAttemptID = "attempt-1"
		tasks["hedge-dup"].SpeculativeGroup = group
		tasks["hedge-dup"].SpeculativeAttemptID = "attempt-2"
		ls.aggregate.RestoreTasks(tasks, ls.aggregate.TaskOrder())
		ls.dirtySet.MarkTask("hedge-prim")
		ls.dirtySet.MarkTask("hedge-dup")
		_ = ls.flushDirtyLocked()
		ls.mu.Unlock()

		if claimPrim {
			if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "hedge-prim", Assignee: "w-p"}); err != nil {
				t.Fatalf("ClaimTask hedge-prim: %v", err)
			}
		}
		if _, err := mgr.ClaimTask(ClaimTaskRequest{SwarmID: snap.SwarmID, CallerConvID: coord, TaskName: "hedge-dup", Assignee: "w-h"}); err != nil {
			t.Fatalf("ClaimTask hedge-dup: %v", err)
		}
		return mgr, snap.SwarmID, coord
	}

	incoming := meshbalance.DisjointPathEnvelope{SwarmID: "swarm-in", Repo: "nectere", OwnedPaths: []string{"pkg/other/o.go"}}

	// 1. Barrier: hedge-dup ranked as duplicate of hedge-prim; cancel hedge-prim before eviction executes.
	mgr1, sid1, coord1 := setupGroup("stale-cancel-prim", "grp-1", true)
	st1 := meshSchedulerStateForManager(mgr1)
	ranked := make(chan struct{})
	proceed := make(chan struct{})
	var once sync.Once
	st1.mu.Lock()
	st1.beforeSpaceMakerCancel = func(targetSwarm, taskName string) {
		if targetSwarm == sid1 && taskName == "hedge-dup" {
			once.Do(func() { close(ranked) })
			<-proceed
		}
	}
	st1.mu.Unlock()

	var smRes *MultiSwarmSpaceMakerResult
	var smErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		smRes, smErr = mgr1.MakeSpaceForNonConflictingGraph(ctx, "swarm-in", incoming, 1)
	}()

	<-ranked
	if _, err := mgr1.CancelTask(CancelTaskRequest{SwarmID: sid1, CallerConvID: coord1, TaskName: "hedge-prim", Reason: "cancelled mid-eviction"}); err != nil {
		close(proceed)
		t.Fatalf("CancelTask hedge-prim: %v", err)
	}
	close(proceed)
	<-done
	if smErr != nil {
		t.Fatalf("MakeSpaceForNonConflictingGraph: %v", smErr)
	}
	if len(smRes.Evicted) != 0 {
		t.Fatalf("expected stale eviction of last live attempt skipped, got evicted=%+v", smRes.Evicted)
	}
	after1, _ := mgr1.GetSwarm(sid1)
	if after1.Tasks["hedge-prim"].Status != TaskStatusCancelled || after1.Tasks["hedge-dup"].Status != TaskStatusActive {
		t.Fatalf("expected hedge-prim cancelled and sole live hedge-dup active, got prim=%s dup=%s",
			after1.Tasks["hedge-prim"].Status, after1.Tasks["hedge-dup"].Status)
	}

	// 2. Barrier: generation mismatch skips eviction even when primary is still active.
	mgr2, sid2, _ := setupGroup("stale-gen-mismatch", "grp-2", true)
	st2 := meshSchedulerStateForManager(mgr2)
	ranked2 := make(chan struct{})
	proceed2 := make(chan struct{})
	var once2 sync.Once
	st2.mu.Lock()
	st2.beforeSpaceMakerCancel = func(targetSwarm, taskName string) {
		if targetSwarm == sid2 && taskName == "hedge-dup" {
			once2.Do(func() { close(ranked2) })
			<-proceed2
		}
	}
	st2.mu.Unlock()

	var smRes2 *MultiSwarmSpaceMakerResult
	var smErr2 error
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		smRes2, smErr2 = mgr2.MakeSpaceForNonConflictingGraph(ctx, "swarm-in", incoming, 1)
	}()

	<-ranked2
	ls2, _ := mgr2.getLive(sid2)
	if err := mgr2.lockHydrated(ls2); err != nil {
		close(proceed2)
		t.Fatalf("lockHydrated: %v", err)
	}
	t2 := ls2.aggregate.Tasks()
	t2["hedge-dup"].Generation++
	ls2.aggregate.RestoreTasks(t2, ls2.aggregate.TaskOrder())
	ls2.mu.Unlock()
	close(proceed2)
	<-done2
	if smErr2 != nil {
		t.Fatalf("MakeSpaceForNonConflictingGraph gen: %v", smErr2)
	}
	if len(smRes2.Evicted) != 0 {
		t.Fatalf("expected generation-mismatched eviction skipped, got %+v", smRes2.Evicted)
	}
	after2, _ := mgr2.GetSwarm(sid2)
	if after2.Tasks["hedge-dup"].Status != TaskStatusActive {
		t.Fatalf("expected hedge-dup active after generation mismatch skip, got %s", after2.Tasks["hedge-dup"].Status)
	}

	// 3. Unclaimed sibling does not count as a surviving live primary; sole active hedge-dup is protected.
	mgr3, sid3, _ := setupGroup("unclaimed-sibling", "grp-3", false)
	smRes3, smErr3 := mgr3.MakeSpaceForNonConflictingGraph(ctx, "swarm-in", incoming, 1)
	if smErr3 != nil {
		t.Fatalf("MakeSpaceForNonConflictingGraph unclaimed: %v", smErr3)
	}
	if len(smRes3.Evicted) != 0 {
		t.Fatalf("expected 0 evictions when only sibling is unclaimed, got %+v", smRes3.Evicted)
	}
	after3, _ := mgr3.GetSwarm(sid3)
	if after3.Tasks["hedge-dup"].Status != TaskStatusActive {
		t.Fatalf("expected sole active hedge-dup preserved, got %s", after3.Tasks["hedge-dup"].Status)
	}

	// 4. betterPrimaryCandidate status comparison is strictly antisymmetric when SpeculativeAttemptID is empty.
	activeA := &TaskRecord{Name: "a", Status: TaskStatusActive}
	reportedM := &TaskRecord{Name: "m", Status: TaskStatusReported}
	reviewedZ := &TaskRecord{Name: "z", Status: TaskStatusReviewed}
	if betterPrimaryCandidate(activeA, reviewedZ) || !betterPrimaryCandidate(reviewedZ, activeA) {
		t.Fatalf("expected reviewed z strictly preferred over active a without attempt ID")
	}
	if betterPrimaryCandidate(activeA, reportedM) || !betterPrimaryCandidate(reportedM, activeA) {
		t.Fatalf("expected reported m strictly preferred over active a without attempt ID")
	}
	if betterPrimaryCandidate(reportedM, reviewedZ) || !betterPrimaryCandidate(reviewedZ, reportedM) {
		t.Fatalf("expected reviewed z strictly preferred over reported m without attempt ID")
	}
}

func TestMultiSwarmScheduler_PreviewTurn1IsStrictlyReadOnlyAndAccurate(t *testing.T) {
	t.Cleanup(meshbalance.ResetActiveModel)
	ctx := context.Background()

	// 1. Fresh manager with no scheduler state: preview must not lazily allocate multiSwarmStates entry.
	freshMgr, _, _ := newTurnLoopTestManager(t, 4)
	autoDisp := false
	freshSnap, err := freshMgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Fresh Preview", GoalPurpose: "Verify zero lazy scheduler state", CoordinatorConvID: "conv-fresh",
		AutoDispatch: &autoDisp, AutoSettle: false,
	})
	if err != nil {
		t.Fatalf("InitSwarm fresh: %v", err)
	}
	if peekMeshSchedulerState(freshMgr) != nil {
		t.Fatalf("expected nil scheduler state before preview")
	}
	if _, err := freshMgr.PreviewMultiSwarmTurn1(ctx, freshSnap.SwarmID, 2); err != nil {
		t.Fatalf("PreviewMultiSwarmTurn1 fresh: %v", err)
	}
	if peekMeshSchedulerState(freshMgr) != nil {
		t.Fatalf("PreviewMultiSwarmTurn1 must not lazily allocate scheduler state")
	}

	// 2. Seeded state: stale swarmEnvelopes, active/terminal/unclaimed authorizer + dispatch pendingEnvs,
	//    and a seeded lastTurn1 pointer. Preview with a distinct fanout cap must leave all maps/tokens intact
	//    while matching the exact conflict set of PlanMultiSwarmTurn1.
	mgr, _, _ := newTurnLoopTestManager(t, 8)
	mgr.SetMeshDefaultRepo("nectere")
	repoDir := initTestGitRepo(t, "pkg/a/active.go")

	snapA, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Swarm A", GoalPurpose: "Holds live active/terminal/unclaimed tasks", CoordinatorConvID: "conv-a",
		AutoDispatch: &autoDisp, AutoSettle: false, WorkspaceURIs: []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm A: %v", err)
	}
	snapB, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title: "Swarm B", GoalPurpose: "Preview target", CoordinatorConvID: "conv-b",
		AutoDispatch: &autoDisp, AutoSettle: false, WorkspaceURIs: []string{repoDir},
	})
	if err != nil {
		t.Fatalf("InitSwarm B: %v", err)
	}
	if _, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-a", Name: "wa", Role: RoleWorker, Brief: "worker a", StartParked: true,
	}); err != nil {
		t.Fatalf("SpawnMember wa: %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snapA.SwarmID, "conv-a", []CreateTaskRequest{
		{Name: "live-active", Purpose: "Claimed active", OwnedPaths: []string{"pkg/a/active.go"}},
		{Name: "live-done", Purpose: "Cancelled terminal", OwnedPaths: []string{"pkg/a/done.go"}},
		{Name: "auth-inflight", Purpose: "Unclaimed reserved", OwnedPaths: []string{"pkg/a/auth.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch A: %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-a", TaskName: "live-active", Assignee: "wa",
	}); err != nil {
		t.Fatalf("ClaimTask live-active: %v", err)
	}
	if _, err := mgr.CancelTask(CancelTaskRequest{
		SwarmID: snapA.SwarmID, CallerConvID: "conv-a", TaskName: "live-done", Reason: "done before preview",
	}); err != nil {
		t.Fatalf("CancelTask live-done: %v", err)
	}
	if _, err := mgr.CreateTasksBatch(snapB.SwarmID, "conv-b", []CreateTaskRequest{
		{Name: "conflict-active", Purpose: "Hits live-active", OwnedPaths: []string{"pkg/a/active.go"}},
		{Name: "conflict-auth", Purpose: "Hits auth-inflight", OwnedPaths: []string{"pkg/a/auth.go"}},
		{Name: "conflict-disp", Purpose: "Hits disp-pending", OwnedPaths: []string{"pkg/a/disp.go"}},
		{Name: "clear-terminal", Purpose: "Hits only cancelled live-done", OwnedPaths: []string{"pkg/a/done.go"}},
		{Name: "clear-free-1", Purpose: "Disjoint 1", OwnedPaths: []string{"pkg/b/one.go"}},
		{Name: "clear-free-2", Purpose: "Disjoint 2", OwnedPaths: []string{"pkg/b/two.go"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch B: %v", err)
	}

	st := meshSchedulerStateForManager(mgr)
	sentinelPlan := &MultiSwarmTurn1Plan{SwarmID: snapB.SwarmID, AssignedCount: 99, TotalFreeSlots: 12}
	mkEnv := func(sid, p string) meshbalance.DisjointPathEnvelope {
		return meshbalance.NormalizeEnvelope(meshbalance.DisjointPathEnvelope{
			SwarmID: sid, Repo: "nectere", OwnedPaths: []string{p},
		})
	}
	staleIndex := map[string][]cachedEnvelopeEntry{
		"stale-swarm": {{SwarmID: "stale-swarm", TaskName: "stale-marker", Active: true, Envelope: mkEnv("stale-swarm", "pkg/stale/s.go")}},
	}
	seededPending := map[string]pendingEnvelopeEntry{
		pendingEnvKey(snapA.SwarmID, "live-active"): {
			Token: 41, ActionID: "act-41", FromAuthorizer: true,
			Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "live-active", Active: true, Envelope: mkEnv(snapA.SwarmID, "pkg/a/active.go")},
		},
		pendingEnvKey(snapA.SwarmID, "live-done"): {
			Token: 42, ActionID: "act-42", FromAuthorizer: true,
			Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "live-done", Active: true, Envelope: mkEnv(snapA.SwarmID, "pkg/a/done.go")},
		},
		pendingEnvKey(snapA.SwarmID, "auth-inflight"): {
			Token: 43, ActionID: "act-43", FromAuthorizer: true,
			Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "auth-inflight", Active: true, Envelope: mkEnv(snapA.SwarmID, "pkg/a/auth.go")},
		},
		pendingEnvKey(snapA.SwarmID, "disp-pending"): {
			Token: 44, FromAuthorizer: false,
			Entry: cachedEnvelopeEntry{SwarmID: snapA.SwarmID, TaskName: "disp-pending", Active: true, Envelope: mkEnv(snapA.SwarmID, "pkg/a/disp.go")},
		},
	}

	st.mu.Lock()
	st.swarmEnvelopes = staleIndex
	st.pendingEnvs = seededPending
	st.nextPendingToken = 77
	st.lastTurn1[snapB.SwarmID] = sentinelPlan
	envPtrBefore := reflect.ValueOf(st.swarmEnvelopes).Pointer()
	pendPtrBefore := reflect.ValueOf(st.pendingEnvs).Pointer()
	lastPtrBefore := reflect.ValueOf(st.lastTurn1).Pointer()
	wantEnvs := make(map[string][]cachedEnvelopeEntry, len(st.swarmEnvelopes))
	for k, list := range st.swarmEnvelopes {
		cp := make([]cachedEnvelopeEntry, len(list))
		for i, e := range list {
			cp[i] = cloneCachedEnvelopeEntry(e)
		}
		wantEnvs[k] = cp
	}
	wantPending := make(map[string]pendingEnvelopeEntry, len(st.pendingEnvs))
	for k, pe := range st.pendingEnvs {
		pe.Entry = cloneCachedEnvelopeEntry(pe.Entry)
		wantPending[k] = pe
	}
	st.mu.Unlock()

	preview, err := mgr.PreviewMultiSwarmTurn1(ctx, snapB.SwarmID, 2)
	if err != nil {
		t.Fatalf("PreviewMultiSwarmTurn1: %v", err)
	}
	wantConflicts := []string{"conflict-active", "conflict-auth", "conflict-disp"}
	gotConflicts := slices.Clone(preview.SkippedConflict)
	slices.Sort(gotConflicts)
	if !slices.Equal(gotConflicts, wantConflicts) {
		t.Fatalf("preview skipped_conflict = %v, want %v", gotConflicts, wantConflicts)
	}
	if preview.AssignedCount != 2 || len(preview.SkippedCapacity) != 1 {
		t.Fatalf("preview assigned=%d skipped_capacity=%v, want assigned=2 skipped_capacity=1", preview.AssignedCount, preview.SkippedCapacity)
	}
	// Mutating returned preview slices must never alias scheduler state.
	if len(preview.Assignments) > 0 && len(preview.Assignments[0].Envelope.OwnedPaths) > 0 {
		preview.Assignments[0].Envelope.OwnedPaths[0] = "pkg/tampered/x.go"
	}

	st.mu.Lock()
	if reflect.ValueOf(st.swarmEnvelopes).Pointer() != envPtrBefore || !reflect.DeepEqual(st.swarmEnvelopes, wantEnvs) {
		st.mu.Unlock()
		t.Fatalf("PreviewMultiSwarmTurn1 mutated st.swarmEnvelopes: got %+v, want %+v", st.swarmEnvelopes, wantEnvs)
	}
	if reflect.ValueOf(st.pendingEnvs).Pointer() != pendPtrBefore || !reflect.DeepEqual(st.pendingEnvs, wantPending) {
		st.mu.Unlock()
		t.Fatalf("PreviewMultiSwarmTurn1 mutated st.pendingEnvs: got %+v, want %+v", st.pendingEnvs, wantPending)
	}
	for _, tc := range []struct {
		task string
		tok  uint64
	}{{"live-active", 41}, {"live-done", 42}, {"auth-inflight", 43}, {"disp-pending", 44}} {
		if pe, ok := st.pendingEnvs[pendingEnvKey(snapA.SwarmID, tc.task)]; !ok || pe.Token != tc.tok {
			st.mu.Unlock()
			t.Fatalf("reservation %s token changed or dropped: ok=%v pe=%+v wantTok=%d", tc.task, ok, pe, tc.tok)
		}
	}
	if st.nextPendingToken != 77 {
		got := st.nextPendingToken
		st.mu.Unlock()
		t.Fatalf("nextPendingToken = %d, want 77", got)
	}
	if reflect.ValueOf(st.lastTurn1).Pointer() != lastPtrBefore || st.lastTurn1[snapB.SwarmID] != sentinelPlan || st.lastTurn1[snapB.SwarmID].AssignedCount != 99 {
		got := st.lastTurn1[snapB.SwarmID]
		st.mu.Unlock()
		t.Fatalf("PreviewMultiSwarmTurn1 overwrote st.lastTurn1[%s]: got %+v, want sentinel", snapB.SwarmID, got)
	}
	st.mu.Unlock()

	// 3. Publishing PlanMultiSwarmTurn1 preserves existing refresh/prune/publish contract and conflict set.
	published, err := mgr.PlanMultiSwarmTurn1(ctx, snapB.SwarmID, 4)
	if err != nil {
		t.Fatalf("PlanMultiSwarmTurn1: %v", err)
	}
	pubConflicts := slices.Clone(published.SkippedConflict)
	slices.Sort(pubConflicts)
	if !slices.Equal(pubConflicts, wantConflicts) || published.AssignedCount != 3 {
		t.Fatalf("published conflicts=%v assigned=%d, want %v / 3", pubConflicts, published.AssignedCount, wantConflicts)
	}
	st.mu.Lock()
	if _, stillStale := st.swarmEnvelopes["stale-swarm"]; stillStale {
		st.mu.Unlock()
		t.Fatalf("PlanMultiSwarmTurn1 should refresh stale swarmEnvelopes")
	}
	if _, ok := st.pendingEnvs[pendingEnvKey(snapA.SwarmID, "live-active")]; ok {
		st.mu.Unlock()
		t.Fatalf("PlanMultiSwarmTurn1 should prune active authorizer reservation")
	}
	if _, ok := st.pendingEnvs[pendingEnvKey(snapA.SwarmID, "live-done")]; ok {
		st.mu.Unlock()
		t.Fatalf("PlanMultiSwarmTurn1 should prune terminal authorizer reservation")
	}
	if pe, ok := st.pendingEnvs[pendingEnvKey(snapA.SwarmID, "auth-inflight")]; !ok || pe.Token != 43 {
		st.mu.Unlock()
		t.Fatalf("PlanMultiSwarmTurn1 should keep unclaimed authorizer reservation token 43, got ok=%v pe=%+v", ok, pe)
	}
	if pe, ok := st.pendingEnvs[pendingEnvKey(snapA.SwarmID, "disp-pending")]; !ok || pe.Token != 44 {
		st.mu.Unlock()
		t.Fatalf("PlanMultiSwarmTurn1 should keep dispatch reservation token 44, got ok=%v pe=%+v", ok, pe)
	}
	if st.lastTurn1[snapB.SwarmID] != published {
		st.mu.Unlock()
		t.Fatalf("PlanMultiSwarmTurn1 should publish lastTurn1[%s]", snapB.SwarmID)
	}
	st.mu.Unlock()

	// 4. Concurrent preview alongside refresh/reserve/release stays race-free.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if _, err := mgr.PreviewMultiSwarmTurn1(ctx, snapB.SwarmID, 2); err != nil {
					t.Errorf("concurrent PreviewMultiSwarmTurn1: %v", err)
				}
			}
		}()
	}
	for range 10 {
		mgr.RefreshMeshEnvelopeIndex()
		tok, _, rErr := mgr.ReserveMeshEnvelope(ctx, snapA.SwarmID, "temp-disp", "", mkEnv(snapA.SwarmID, "pkg/tmp/t.go"))
		if rErr == nil && tok != 0 {
			mgr.ReleaseMeshEnvelope(snapA.SwarmID, "temp-disp", tok)
		}
	}
	wg.Wait()
}

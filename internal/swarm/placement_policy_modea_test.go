package swarm

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nexum/v3/nex"
)

type modeATaskProfileFed struct {
	cl1BaseFed
	mu          sync.Mutex
	reqs        []RemoteHostProfileRequest
	selectFn    func(RemoteHostProfileRequest) (RemoteHostProfileSelection, error)
	registerErr error
	dispatched  int
}

func (f *modeATaskProfileFed) SelectHostForTaskProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	fn := f.selectFn
	f.mu.Unlock()
	if fn != nil {
		sel, err := fn(req)
		if err != nil {
			sel.FailClosedError = err.Error()
		}
		return sel
	}
	return RemoteHostProfileSelection{
		Local:  true,
		Reason: "default_local",
	}
}

func (f *modeATaskProfileFed) RegisterRemoteMember(ctx context.Context, swarmID string, mem *MemberRecord) (string, error) {
	f.mu.Lock()
	rErr := f.registerErr
	f.mu.Unlock()
	if rErr != nil {
		return "", rErr
	}
	return f.cl1BaseFed.RegisterRemoteMember(ctx, swarmID, mem)
}

func (f *modeATaskProfileFed) DispatchRemoteTask(ctx context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, witnesses []string) error {
	f.mu.Lock()
	f.dispatched++
	f.mu.Unlock()
	return f.cl1BaseFed.DispatchRemoteTask(ctx, swarmID, mem, task, witnesses)
}

func (f *modeATaskProfileFed) snapshotReqs() []RemoteHostProfileRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]RemoteHostProfileRequest, len(f.reqs))
	copy(out, f.reqs)
	return out
}

func (f *modeATaskProfileFed) lastReq() (RemoteHostProfileRequest, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.reqs) == 0 {
		return RemoteHostProfileRequest{}, false
	}
	return f.reqs[len(f.reqs)-1], true
}

// modeAProfileFed exercises RemoteHostProfileSelector (SelectHostForProfile) alongside RemoteHostTaskProfileSelector.
type modeAProfileFed struct {
	cl1BaseFed
	mu       sync.Mutex
	reqs     []RemoteHostProfileRequest
	selectFn func(RemoteHostProfileRequest) RemoteHostProfileSelection
}

func (f *modeAProfileFed) SelectHostForProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	fn := f.selectFn
	f.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "default_local"}
}

func (f *modeAProfileFed) lastReq() (RemoteHostProfileRequest, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.reqs) == 0 {
		return RemoteHostProfileRequest{}, false
	}
	return f.reqs[len(f.reqs)-1], true
}

func boolPtrTest(v bool) *bool {
	return &v
}

func freezeFamilyForTest(t *testing.T, ls *testFakeLS, mgr *Manager, family string) {
	t.Helper()
	if mgr == nil || mgr.quotaCtrl == nil {
		t.Fatal("quotaCtrl unavailable")
	}
	googlePct := 100.0
	anthPct := 100.0
	if family == "google" {
		googlePct = 0.0
	} else if family == "anthropic" {
		anthPct = 0.0
	}
	models := []lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", QuotaKnown: true, QuotaPct: googlePct},
		{ModelEnum: "MODEL_GEMINI_PRO", Label: "Gemini Pro", QuotaKnown: true, QuotaPct: googlePct},
		{ModelEnum: "MODEL_CLAUDE_OPUS_HIGH", Label: "Claude Opus (High)", QuotaKnown: true, QuotaPct: anthPct},
		{ModelEnum: "MODEL_GEMINI_PRO_LEGACY", Label: "Claude Opus 4.6", QuotaKnown: true, QuotaPct: anthPct},
	}
	if ls != nil {
		ls.setModels(models)
	}
	mgr.quotaCtrl.UpdateFromModels(models)
	if mgr.bucketCtrl != nil {
		mgr.bucketCtrl.UpdateFromModels(models)
	}
	if !mgr.quotaCtrl.IsFrozen(family) {
		t.Fatalf("failed to freeze family %q in quotaCtrl", family)
	}
}

func TestPlacementPolicyModeA_ManagerProviderEnvAndSnapshotPersistence(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)

	if got := h.mgr.DefaultPlacementPolicy(); got != PlacementPolicyAutoResource {
		t.Fatalf("default policy = %q, want %q", got, PlacementPolicyAutoResource)
	}

	t.Setenv(EnvMeshPlacementPolicy, "PREFER_MESH")
	if got := h.mgr.DefaultPlacementPolicy(); got != PlacementPolicyPreferMesh {
		t.Fatalf("env policy = %q, want %q", got, PlacementPolicyPreferMesh)
	}

	providerPolicy := "mesh_only"
	h.mgr.SetPlacementPolicyProvider(func() string { return providerPolicy })
	if got := h.mgr.DefaultPlacementPolicy(); got != PlacementPolicyMeshOnly {
		t.Fatalf("provider policy = %q, want %q", got, PlacementPolicyMeshOnly)
	}

	// Empty provider return falls back to env.
	providerPolicy = "   "
	if got := h.mgr.DefaultPlacementPolicy(); got != PlacementPolicyPreferMesh {
		t.Fatalf("empty provider fallback = %q, want %q", got, PlacementPolicyPreferMesh)
	}

	// Nil provider clears override cleanly.
	h.mgr.SetPlacementPolicyProvider(nil)
	t.Setenv(EnvMeshPlacementPolicy, "unknown-value")
	if got := h.mgr.DefaultPlacementPolicy(); got != PlacementPolicyAutoResource {
		t.Fatalf("unknown env normalization = %q, want %q", got, PlacementPolicyAutoResource)
	}

	// Empty InitSwarmRequest.PlacementPolicy preserves "" on SwarmSnapshot so dynamic provider/env changes apply.
	snapUnset, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Unset Policy Swarm",
		GoalPurpose:       "Verify unset snapshot policy",
		CoordinatorConvID: "conv-unset-policy",
	})
	if err != nil {
		t.Fatalf("InitSwarm(unset): %v", err)
	}
	if snapUnset.PlacementPolicy != "" {
		t.Fatalf("unset SwarmSnapshot.PlacementPolicy = %q, want empty", snapUnset.PlacementPolicy)
	}

	// Explicit InitSwarmRequest.PlacementPolicy persists normalized value on SwarmSnapshot.
	snapExplicit, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Explicit Policy Swarm",
		GoalPurpose:       "Verify explicit snapshot policy",
		PlacementPolicy:   " PREFER_MESH ",
		CoordinatorConvID: "conv-explicit-policy",
	})
	if err != nil {
		t.Fatalf("InitSwarm(explicit): %v", err)
	}
	if snapExplicit.PlacementPolicy != PlacementPolicyPreferMesh {
		t.Fatalf("explicit SwarmSnapshot.PlacementPolicy = %q, want %q", snapExplicit.PlacementPolicy, PlacementPolicyPreferMesh)
	}
	reloaded, ok := h.mgr.GetSwarm(snapExplicit.SwarmID)
	if !ok {
		t.Fatal("GetSwarm returned false")
	}
	if reloaded.PlacementPolicy != PlacementPolicyPreferMesh {
		t.Fatalf("reloaded SwarmSnapshot.PlacementPolicy = %q, want %q", reloaded.PlacementPolicy, PlacementPolicyPreferMesh)
	}
}

func TestPlacementPolicyModeA_PrecedenceHierarchyAndTransportOverrides(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	fed := &modeATaskProfileFed{
		selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
			pol := NormalizePlacementPolicy(req.PlacementPolicy)
			switch pol {
			case PlacementPolicyMeshOnly, PlacementPolicyPreferMesh:
				return RemoteHostProfileSelection{
					Local: false,
					Peer:  "peer-" + pol,
				}, nil
			default:
				return RemoteHostProfileSelection{
					Local: true,
				}, nil
			}
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	// Configure a Style #3 executable agent so we also verify implicit TransportExec preservation.
	reg := NewAgentRegistry(t.TempDir())
	reg.byName["exec-runner"] = AgentDescriptor{
		Name:        "exec-runner",
		DefaultRole: RoleWorker,
		QuotaClass:  QuotaClassZeroToken,
		CommandSpec: &CommandSpec{Command: "/bin/true"},
	}
	h.mgr.SetAgentRegistry(reg)

	// Level 0: Unset swarm, unset provider, unset env -> auto_resource.
	swarmDyn, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Dynamic Precedence Swarm",
		GoalPurpose:       "Test manager/env/spawn precedence",
		CoordinatorConvID: "conv-coord-dyn",
	})
	if err != nil {
		t.Fatalf("InitSwarm(dyn): %v", err)
	}
	w0, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      swarmDyn.SwarmID,
		CallerConvID: "conv-coord-dyn",
		Name:         "w0",
		Role:         RoleWorker,
		Model:        "pro",
		Brief:        "Read doc",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w0): %v", err)
	}
	if w0.Transport != TransportLocal {
		t.Fatalf("w0.Transport = %q, want local", w0.Transport)
	}
	req0, ok := fed.lastReq()
	if !ok || req0.PlacementPolicy != PlacementPolicyAutoResource {
		t.Fatalf("w0 req = %+v (ok=%v), want policy=%q", req0, ok, PlacementPolicyAutoResource)
	}

	// Level 1: Env overrides default.
	t.Setenv(EnvMeshPlacementPolicy, PlacementPolicyLocalOnly)
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      swarmDyn.SwarmID,
		CallerConvID: "conv-coord-dyn",
		Name:         "w1-env",
		Role:         RoleWorker,
		Model:        "pro",
		Brief:        "Read doc",
	}); err != nil {
		t.Fatalf("SpawnMember(w1-env): %v", err)
	}
	req1, _ := fed.lastReq()
	if req1.PlacementPolicy != PlacementPolicyLocalOnly {
		t.Fatalf("w1-env policy = %q, want %q", req1.PlacementPolicy, PlacementPolicyLocalOnly)
	}

	// Level 2: PlacementPolicyProvider overrides env.
	h.mgr.SetPlacementPolicyProvider(func() string { return PlacementPolicyPreferMesh })
	w2, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      swarmDyn.SwarmID,
		CallerConvID: "conv-coord-dyn",
		Name:         "w2-prov",
		Role:         RoleWorker,
		Model:        "pro",
		Brief:        "Read doc",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w2-prov): %v", err)
	}
	if w2.Transport != TransportComlink || w2.ComlinkPeer != "peer-prefer_mesh" {
		t.Fatalf("w2 = (%q, %q), want (comlink, peer-prefer_mesh)", w2.Transport, w2.ComlinkPeer)
	}
	req2, _ := fed.lastReq()
	if req2.PlacementPolicy != PlacementPolicyPreferMesh {
		t.Fatalf("w2-prov policy = %q, want %q", req2.PlacementPolicy, PlacementPolicyPreferMesh)
	}

	// Level 3: InitSwarm.PlacementPolicy overrides PlacementPolicyProvider & env.
	swarmPinned, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Pinned Policy Swarm",
		GoalPurpose:       "Verify InitSwarm overrides provider",
		PlacementPolicy:   PlacementPolicyLocalOnly,
		CoordinatorConvID: "conv-coord-pinned",
	})
	if err != nil {
		t.Fatalf("InitSwarm(pinned): %v", err)
	}
	w3, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      swarmPinned.SwarmID,
		CallerConvID: "conv-coord-pinned",
		Name:         "w3-swarm",
		Role:         RoleWorker,
		Model:        "pro",
		Brief:        "Read doc",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w3-swarm): %v", err)
	}
	if w3.Transport != TransportLocal {
		t.Fatalf("w3.Transport = %q, want local", w3.Transport)
	}
	req3, _ := fed.lastReq()
	if req3.PlacementPolicy != PlacementPolicyLocalOnly {
		t.Fatalf("w3 policy = %q, want %q", req3.PlacementPolicy, PlacementPolicyLocalOnly)
	}

	// Level 4: SpawnMemberRequest.PlacementPolicy overrides InitSwarm, provider, and env.
	w4, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         swarmPinned.SwarmID,
		CallerConvID:    "conv-coord-pinned",
		Name:            "w4-spawn",
		Role:            RoleWorker,
		Model:           "pro",
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Read doc",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w4-spawn): %v", err)
	}
	if w4.Transport != TransportComlink || w4.ComlinkPeer != "peer-mesh_only" {
		t.Fatalf("w4 = (%q, %q), want (comlink, peer-mesh_only)", w4.Transport, w4.ComlinkPeer)
	}
	req4, _ := fed.lastReq()
	if req4.PlacementPolicy != PlacementPolicyMeshOnly {
		t.Fatalf("w4 policy = %q, want %q", req4.PlacementPolicy, PlacementPolicyMeshOnly)
	}

	// Explicit transport overrides must bypass selectHostForTaskProfile where specified.
	beforeCalls := len(fed.snapshotReqs())

	// Explicit transport="local" ALWAYS stays local even with mesh_only policy.
	wLoc, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         swarmPinned.SwarmID,
		CallerConvID:    "conv-coord-pinned",
		Name:            "w-explicit-local",
		Role:            RoleWorker,
		Model:           "pro",
		Transport:       TransportLocal,
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Force local",
	})
	if err != nil {
		t.Fatalf("SpawnMember(explicit local): %v", err)
	}
	if wLoc.Transport != TransportLocal || wLoc.ComlinkPeer != "" {
		t.Fatalf("w-explicit-local = (%q, %q), want (local, '')", wLoc.Transport, wLoc.ComlinkPeer)
	}

	// Explicit transport="exec" & Style #3 executable agent stay TransportExec even under mesh_only.
	wExec, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         swarmPinned.SwarmID,
		CallerConvID:    "conv-coord-pinned",
		Name:            "w-exec",
		Agent:           "exec-runner",
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Run deterministic check",
	})
	if err != nil {
		t.Fatalf("SpawnMember(exec): %v", err)
	}
	if wExec.Transport != TransportExec {
		t.Fatalf("w-exec.Transport = %q, want exec", wExec.Transport)
	}

	// Explicit transport="comlink" with explicit ComlinkPeer honors ComlinkPeer without selector call.
	wComlinkPinned, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         swarmPinned.SwarmID,
		CallerConvID:    "conv-coord-pinned",
		Name:            "w-pinned-peer",
		Role:            RoleWorker,
		Model:           "pro",
		Transport:       TransportComlink,
		ComlinkPeer:     "peer-explicit-custom",
		PlacementPolicy: PlacementPolicyLocalOnly,
		Brief:           "Pinned peer work",
	})
	if err != nil {
		t.Fatalf("SpawnMember(explicit comlink peer): %v", err)
	}
	if wComlinkPinned.Transport != TransportComlink || wComlinkPinned.ComlinkPeer != "peer-explicit-custom" {
		t.Fatalf("w-pinned-peer = (%q, %q), want (comlink, peer-explicit-custom)", wComlinkPinned.Transport, wComlinkPinned.ComlinkPeer)
	}

	if gotCalls := len(fed.snapshotReqs()); gotCalls != beforeCalls {
		t.Fatalf("explicit local/exec/pinned comlink triggered %d unexpected selectHostForTaskProfile calls", gotCalls-beforeCalls)
	}

	// Explicit transport="comlink" with auto/empty peer forces PlacementPolicyMeshOnly via selectHostForTaskProfile.
	wComlinkAuto, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         swarmPinned.SwarmID,
		CallerConvID:    "conv-coord-pinned",
		Name:            "w-comlink-auto",
		Role:            RoleWorker,
		Model:           "pro",
		Transport:       TransportComlink,
		ComlinkPeer:     "auto",
		PlacementPolicy: PlacementPolicyLocalOnly,
		Brief:           "Auto peer comlink",
	})
	if err != nil {
		t.Fatalf("SpawnMember(comlink auto): %v", err)
	}
	if wComlinkAuto.Transport != TransportComlink || wComlinkAuto.ComlinkPeer != "peer-mesh_only" {
		t.Fatalf("w-comlink-auto = (%q, %q), want (comlink, peer-mesh_only)", wComlinkAuto.Transport, wComlinkAuto.ComlinkPeer)
	}
	reqComAuto, _ := fed.lastReq()
	if reqComAuto.PlacementPolicy != PlacementPolicyMeshOnly {
		t.Fatalf("transport=comlink auto-peer policy = %q, want %q", reqComAuto.PlacementPolicy, PlacementPolicyMeshOnly)
	}
}

func TestPlacementPolicyModeA_AutoResourceLightBuildDegradedAndHeavyOverride(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)

	// 1) Nil FederationDispatcher stays 100% backward compatible for default spawns,
	// while failing closed on explicit mesh_only.
	snapNil, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Nil Fed Compatibility",
		GoalPurpose:       "Verify local compat without federation",
		CoordinatorConvID: "conv-coord-nil",
	})
	if err != nil {
		t.Fatalf("InitSwarm(nil fed): %v", err)
	}
	wNilLocal, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snapNil.SwarmID,
		CallerConvID: "conv-coord-nil",
		Name:         "w-nil-default",
		Role:         RoleWorker,
		Model:        "pro",
		Brief:        "Run go test -race ./...",
	})
	if err != nil {
		t.Fatalf("SpawnMember(nil fed default): %v", err)
	}
	if wNilLocal.Transport != TransportLocal {
		t.Fatalf("nil fed default transport = %q, want local", wNilLocal.Transport)
	}
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         snapNil.SwarmID,
		CallerConvID:    "conv-coord-nil",
		Name:            "w-nil-mesh-only",
		Role:            RoleWorker,
		Model:           "pro",
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Should fail closed",
	})
	if err == nil || !strings.Contains(err.Error(), "mesh_only") {
		t.Fatalf("expected mesh_only fail-closed error with nil fed, got %v", err)
	}

	// 2) Install realistic Mode A auto_resource selector.
	fed := &modeATaskProfileFed{
		selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
			pol := NormalizePlacementPolicy(req.PlacementPolicy)
			if pol == PlacementPolicyLocalOnly {
				return RemoteHostProfileSelection{Local: true}, nil
			}
			if req.PreferredRole == "verifier_farm" && pol == PlacementPolicyMeshOnly {
				return RemoteHostProfileSelection{Local: false, Peer: "peer-ver-farm"}, nil
			}
			if pol == PlacementPolicyPreferMesh || pol == PlacementPolicyMeshOnly || req.HeavyCompute || req.LocalUnderPressure {
				return RemoteHostProfileSelection{Local: false, Peer: "peer-worker-1"}, nil
			}
			return RemoteHostProfileSelection{Local: true, Reason: "idle_local_light"}, nil
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	snap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Mode A AutoResource Swarm",
		GoalPurpose:       "Test heavy_compute, light edits, and local pressure offload",
		AutoDispatch:      boolPtrTest(false),
		CoordinatorConvID: "conv-coord-auto",
	})
	if err != nil {
		t.Fatalf("InitSwarm(auto): %v", err)
	}

	// Create tasks: light task, inferred heavy build/test task, and explicit HeavyCompute=false override task.
	tLight, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "fix_typo",
		Purpose:      "Fix typo in markdown doc",
	})
	if err != nil {
		t.Fatalf("CreateTask(light): %v", err)
	}
	if tLight.HeavyCompute {
		t.Fatalf("tLight.HeavyCompute = true, want false")
	}

	tHeavy, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "build_suite",
		Purpose:      "Run go test -race ./internal/swarm",
	})
	if err != nil {
		t.Fatalf("CreateTask(heavy): %v", err)
	}
	if !tHeavy.HeavyCompute {
		t.Fatalf("tHeavy.HeavyCompute = false, want inferred true")
	}

	// Explicit HeavyCompute=false MUST override InferHeavyCompute even when purpose mentions go test.
	tOverrideFalse, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "triage_notes",
		Purpose:      "Summarize output of go test -race ./internal/swarm",
		HeavyCompute: boolPtrTest(false),
	})
	if err != nil {
		t.Fatalf("CreateTask(override false): %v", err)
	}
	if tOverrideFalse.HeavyCompute {
		t.Fatalf("tOverrideFalse.HeavyCompute = true, want false override preserved")
	}

	// Idle local light edit stays local.
	wLight, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "w-light",
		Role:         RoleWorker,
		Model:        "pro",
		TaskName:     tLight.Name,
		Brief:        "Edit typo",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-light): %v", err)
	}
	if wLight.Transport != TransportLocal {
		t.Fatalf("w-light.Transport = %q, want local", wLight.Transport)
	}
	reqLight, _ := fed.lastReq()
	if reqLight.TaskKind != "llm_worker" || reqLight.HeavyCompute || reqLight.LocalUnderPressure || reqLight.PreferredRole != "worker" {
		t.Fatalf("unexpected reqLight: %+v", reqLight)
	}

	// Heavy build task offloads to Comlink under auto_resource.
	wHeavy, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "w-heavy",
		Role:         RoleWorker,
		Model:        "pro",
		TaskName:     tHeavy.Name,
		Brief:        "Execute suite",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-heavy): %v", err)
	}
	if wHeavy.Transport != TransportComlink || wHeavy.ComlinkPeer != "peer-worker-1" {
		t.Fatalf("w-heavy = (%q, %q), want (comlink, peer-worker-1)", wHeavy.Transport, wHeavy.ComlinkPeer)
	}
	reqHeavy, _ := fed.lastReq()
	if reqHeavy.TaskKind != "build_test" || !reqHeavy.HeavyCompute {
		t.Fatalf("unexpected reqHeavy: %+v", reqHeavy)
	}

	// Worker on tOverrideFalse MUST preserve HeavyCompute=false end-to-end (including
	// TaskKind="llm_worker", req.HeavyCompute=false, req.TaskName=tOverrideFalse.Name, and TransportLocal)!
	wOverrideFalse, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "w-override-false",
		Role:         RoleWorker,
		Model:        "pro",
		TaskName:     tOverrideFalse.Name,
		Brief:        "Summarize go test failure notes",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-override-false): %v", err)
	}
	if wOverrideFalse.Transport != TransportLocal || wOverrideFalse.ComlinkPeer != "" {
		t.Fatalf("wOverrideFalse = (%q, %q), want (local, '') when HeavyCompute=false override is active", wOverrideFalse.Transport, wOverrideFalse.ComlinkPeer)
	}
	reqOverride, _ := fed.lastReq()
	if reqOverride.TaskKind != "llm_worker" || reqOverride.HeavyCompute || reqOverride.TaskName != tOverrideFalse.Name {
		t.Fatalf("explicit HeavyCompute=false req = %+v, want TaskKind=llm_worker HeavyCompute=false TaskName=%q", reqOverride, tOverrideFalse.Name)
	}

	// wLight and wOverrideFalse both claimed locally -> 2 local active conversations; saturate maxLocalActive=2 -> offloads next light task!
	h.mgr.SetMaxLocalActiveForTests(2)
	if h.mgr.localActive.Count() != 2 {
		t.Fatalf("expected localActive.Count() == 2 from local wLight + wOverrideFalse, got %d", h.mgr.localActive.Count())
	}
	wDegraded, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "w-degraded-offload",
		Role:         RoleWorker,
		Model:        "pro",
		Brief:        "Light markdown change",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-degraded-offload): %v", err)
	}
	if wDegraded.Transport != TransportComlink || wDegraded.ComlinkPeer != "peer-worker-1" {
		t.Fatalf("w-degraded-offload = (%q, %q), want (comlink, peer-worker-1)", wDegraded.Transport, wDegraded.ComlinkPeer)
	}
	reqDegraded, _ := fed.lastReq()
	if !reqDegraded.LocalUnderPressure {
		t.Fatalf("expected LocalUnderPressure=true when localActive saturated, got %+v", reqDegraded)
	}

	// RegisterRemoteMember error: auto_resource/prefer_mesh falls back to local, mesh_only fails closed!
	fed.mu.Lock()
	fed.registerErr = errors.New("peer RPC down")
	fed.mu.Unlock()

	wFallback, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    "conv-coord-auto",
		Name:            "w-reg-fallback",
		Role:            RoleWorker,
		Model:           "pro",
		PlacementPolicy: PlacementPolicyPreferMesh,
		Brief:           "Should fall back local on reg error",
	})
	if err != nil {
		t.Fatalf("SpawnMember(prefer_mesh reg fallback): %v", err)
	}
	if wFallback.Transport != TransportLocal || wFallback.ComlinkPeer != "" {
		t.Fatalf("wFallback = (%q, %q), want (local, '')", wFallback.Transport, wFallback.ComlinkPeer)
	}

	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    "conv-coord-auto",
		Name:            "w-mesh-only-reg-err",
		Role:            RoleWorker,
		Model:           "pro",
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Must fail closed",
	})
	if err == nil || !strings.Contains(err.Error(), "connect federated comlink peer") {
		t.Fatalf("expected fail-closed error on mesh_only RegisterRemoteMember error, got %v", err)
	}

	// Reset registerErr; test selector returning error / Local=true fails closed on mesh_only.
	fed.mu.Lock()
	fed.registerErr = nil
	fed.selectFn = func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		return RemoteHostProfileSelection{Local: true}, nil
	}
	fed.mu.Unlock()
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    "conv-coord-auto",
		Name:            "w-mesh-only-local-sel",
		Role:            RoleWorker,
		Model:           "pro",
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Must fail closed when 0 peers qualify",
	})
	if err == nil || !strings.Contains(err.Error(), "mesh_only") {
		t.Fatalf("expected mesh_only fail-closed error when selector returns Local=true, got %v", err)
	}

	// Verify SpawnMemberBatch and SpawnMembersMixed forward PlacementPolicy + TaskKind/PreferredRole.
	fed.mu.Lock()
	fed.selectFn = func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
		if req.PreferredRole == "verifier_farm" {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-ver-farm"}, nil
		}
		if req.PlacementPolicy == PlacementPolicyPreferMesh || req.PlacementPolicy == PlacementPolicyMeshOnly {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-batch-1"}, nil
		}
		return RemoteHostProfileSelection{Local: true}, nil
	}
	fed.mu.Unlock()

	batch, err := h.mgr.SpawnMemberBatch(h.ctx, SpawnMemberBatchRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    "conv-coord-auto",
		Name:            "bw",
		N:               2,
		Role:            RoleWorker,
		Model:           "pro",
		PlacementPolicy: PlacementPolicyPreferMesh,
		Brief:           "Batch placement test",
	})
	if err != nil {
		t.Fatalf("SpawnMemberBatch: %v", err)
	}
	for _, m := range batch {
		if m.Transport != TransportComlink || m.ComlinkPeer != "peer-batch-1" {
			t.Fatalf("batch member @%s = (%q, %q), want (comlink, peer-batch-1)", m.Name, m.Transport, m.ComlinkPeer)
		}
	}

	mixed, err := h.mgr.SpawnMembersMixed(h.ctx, SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Members: []SpawnMemberRequest{
			{
				Name:            "mix-ver",
				Role:            RoleVerifier,
				Model:           "opus-high",
				PlacementPolicy: PlacementPolicyPreferMesh,
				StartParked:     true,
				Brief:           "Remote verifier farm",
			},
			{
				Name:            "mix-wrk",
				Role:            RoleWorker,
				Model:           "pro",
				PlacementPolicy: PlacementPolicyPreferMesh,
				Brief:           "Remote worker",
			},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed: %v", err)
	}
	if len(mixed) != 2 || mixed[0].ComlinkPeer != "peer-ver-farm" || mixed[1].ComlinkPeer != "peer-batch-1" {
		t.Fatalf("unexpected mixed spawn results: %+v", mixed)
	}

	// Verify explicit HeavyCompute=false override via RemoteHostProfileSelector (SelectHostForProfile),
	// SpawnMembersMixed, and mesh_only fail-closed / offload while keeping HeavyCompute=false.
	tMixedOverrideFalse, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "triage_go_test_mixed",
		Purpose:      "Summarize go test -race failures",
		HeavyCompute: boolPtrTest(false),
	})
	if err != nil {
		t.Fatalf("CreateTask(tMixedOverrideFalse): %v", err)
	}
	profileFed := &modeAProfileFed{
		selectFn: func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
			pol := NormalizePlacementPolicy(req.PlacementPolicy)
			if pol == PlacementPolicyMeshOnly {
				return RemoteHostProfileSelection{Local: false, Peer: "peer-worker-1", Reason: "mesh_only"}
			}
			if req.HeavyCompute {
				return RemoteHostProfileSelection{Local: false, Peer: "peer-worker-1", Reason: "heavy"}
			}
			return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "light_override_local"}
		},
	}
	h.mgr.SetFederationDispatcher(profileFed)
	h.mgr.SetMaxLocalActiveForTests(64)

	mixedOverride, err := h.mgr.SpawnMembersMixed(h.ctx, SpawnMembersMixedRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Members: []SpawnMemberRequest{
			{
				Name:     "mix-override-false",
				Role:     RoleWorker,
				Model:    "pro",
				TaskName: tMixedOverrideFalse.Name,
				Brief:    "Run go test triage",
			},
		},
	})
	if err != nil {
		t.Fatalf("SpawnMembersMixed(override false): %v", err)
	}
	if len(mixedOverride) != 1 || mixedOverride[0].Transport != TransportLocal || mixedOverride[0].ComlinkPeer != "" {
		t.Fatalf("mixedOverride[0] = %+v, want TransportLocal with empty ComlinkPeer", mixedOverride[0])
	}
	reqProfOverride, _ := profileFed.lastReq()
	if reqProfOverride.HeavyCompute || reqProfOverride.TaskKind != "llm_worker" || reqProfOverride.TaskName != tMixedOverrideFalse.Name {
		t.Fatalf("SelectHostForProfile received %+v for explicit false override, want HeavyCompute=false TaskKind=llm_worker TaskName=%q", reqProfOverride, tMixedOverrideFalse.Name)
	}

	// Explicit mesh_only still offloads an explicit HeavyCompute=false task remotely while reporting HeavyCompute=false.
	tMeshOverrideFalse, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-auto",
		Name:         "triage_go_test_mesh_only",
		Purpose:      "Summarize go test -race logs",
		HeavyCompute: boolPtrTest(false),
	})
	if err != nil {
		t.Fatalf("CreateTask(tMeshOverrideFalse): %v", err)
	}
	wMeshOverrideFalse, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    "conv-coord-auto",
		Name:            "w-mesh-override-false",
		Role:            RoleWorker,
		Model:           "pro",
		TaskName:        tMeshOverrideFalse.Name,
		PlacementPolicy: PlacementPolicyMeshOnly,
		Brief:           "Run go test triage remotely",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-mesh-override-false): %v", err)
	}
	if wMeshOverrideFalse.Transport != TransportComlink || wMeshOverrideFalse.ComlinkPeer != "peer-worker-1" {
		t.Fatalf("wMeshOverrideFalse = (%q, %q), want (comlink, peer-worker-1)", wMeshOverrideFalse.Transport, wMeshOverrideFalse.ComlinkPeer)
	}
	reqMeshOverride, _ := profileFed.lastReq()
	if reqMeshOverride.HeavyCompute || reqMeshOverride.TaskKind != "llm_worker" || reqMeshOverride.PlacementPolicy != PlacementPolicyMeshOnly {
		t.Fatalf("mesh_only explicit false req = %+v, want HeavyCompute=false TaskKind=llm_worker PlacementPolicy=mesh_only", reqMeshOverride)
	}
}

func TestPlacementPolicyModeA_AutoDispatchComlinkPathAndAIMDExemptions(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t, withStoppedPromptSupervisor())
	fed := &modeATaskProfileFed{}
	h.mgr.SetFederationDispatcher(fed)

	snap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "AutoDispatch Comlink Parity",
		GoalPurpose:       "Verify pathIndex and AIMD quota exemptions for Comlink workers",
		AutoDispatch:      boolPtrTest(true),
		CoordinatorConvID: "conv-coord-ad",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// Register 1 local verifier + t_hold + local holder w-loc-1 claiming t_hold atomically BEFORE
	// adding subsequent tasks so AutoDispatch cannot steal t_hold asynchronously first.
	h.mgr.SetMaxLocalActiveForTests(1)
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-ad",
		Name:         "ver-1",
		Role:         RoleVerifier,
		Transport:    TransportLocal,
		Model:        "opus-high",
		StartParked:  true,
		Brief:        "Verifier",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-1): %v", err)
	}
	if _, err := h.mgr.CreateTask(CreateTaskRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-ad",
		Name:         "t_hold",
		Purpose:      "Hold local shared path",
		OwnedPaths:   []string{"internal/swarm/shared.go"},
	}); err != nil {
		t.Fatalf("CreateTask(t_hold): %v", err)
	}
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-ad",
		Name:         "w-loc-1",
		Role:         RoleWorker,
		Transport:    TransportLocal,
		Model:        "pro",
		TaskName:     "t_hold",
		Witness:      "ver-1",
		Brief:        "Local holder",
	}); err != nil {
		t.Fatalf("SpawnMember(w-loc-1): %v", err)
	}

	// Now saturate/freeze local AIMD quotaCtrl and add idle w-loc-2 + overlapping t_overlap + t_light_next.
	freezeFamilyForTest(t, h.ls, h.mgr, "google")
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-ad",
		Name:         "w-loc-2",
		Role:         RoleWorker,
		Transport:    TransportLocal,
		Model:        "pro",
		StartParked:  true,
		Brief:        "Local blocked",
	}); err != nil {
		t.Fatalf("SpawnMember(w-loc-2): %v", err)
	}
	if _, err := h.mgr.CreateTasksBatch(snap.SwarmID, "conv-coord-ad", []CreateTaskRequest{
		{
			Name:       "t_overlap",
			Purpose:    "Remote task overlapping local path",
			OwnedPaths: []string{"internal/swarm/shared.go"},
		},
		{
			Name:    "t_light_next",
			Purpose: "Second task for ClaimNextReady under local freeze",
		},
	}); err != nil {
		t.Fatalf("CreateTasksBatch(t_overlap, t_light_next): %v", err)
	}
	wRem, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-ad",
		Name:         "w-rem",
		Role:         RoleWorker,
		Transport:    TransportComlink,
		ComlinkPeer:  "peer-1",
		Model:        "pro",
		StartParked:  true,
		Brief:        "Remote comlink worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-rem): %v", err)
	}

	ls, err := h.mgr.getLive(snap.SwarmID)
	if err != nil {
		t.Fatalf("getLive: %v", err)
	}

	// Verify admission-queue detector sees idle Comlink worker is NOT stalled on local host limits.
	ls.mu.RLock()
	purelyQueued := h.mgr.isSwarmPurelyAdmissionQueuedLocked(ls)
	ls.mu.RUnlock()
	if purelyQueued {
		t.Fatal("isSwarmPurelyAdmissionQueuedLocked = true despite idle TransportComlink worker")
	}

	// Trigger autoDispatchUnlockedLocked: must bypass pathIndex AND local quotaCtrl/maxLocalActive for w-rem!
	ls.mu.Lock()
	_ = h.mgr.autoDispatchUnlockedLocked(ls, false)
	ls.mu.Unlock()

	postSnap, ok := h.mgr.GetSwarm(snap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm(postSnap) returned false")
	}
	tOverlap := postSnap.Tasks["t_overlap"]
	if tOverlap == nil || tOverlap.Status != TaskStatusActive || tOverlap.Assignee != "w-rem" {
		t.Fatalf("t_overlap = %+v, want active assigned to w-rem via auto_dispatch", tOverlap)
	}
	if postSnap.Tasks["t_light_next"].Status != TaskStatusUnclaimed {
		t.Fatalf("expected t_light_next to remain unclaimed when only local worker w-loc-2 is idle under freeze, got %+v", postSnap.Tasks["t_light_next"])
	}
	if got := h.mgr.RemoteActiveTaskCount("peer-1"); got != 1 {
		t.Fatalf("RemoteActiveTaskCount(peer-1) = %d, want 1", got)
	}
	if got := h.mgr.RemoteActiveTaskCount(""); got != 1 {
		t.Fatalf("RemoteActiveTaskCount('') = %d, want 1", got)
	}

	// Verify ReportWork on Comlink member releases RemoteActiveTaskCount without touching shared pathIndex lease for t_hold.
	if _, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: wRem.ConversationID,
		TaskName:     "t_overlap",
		Outcome:      nex.WorkCompleted,
		Summary:      "Completed remotely",
		Content:      "Done on remote peer",
	}); err != nil {
		t.Fatalf("ReportWork(t_overlap): %v", err)
	}
	if got := h.mgr.RemoteActiveTaskCount("peer-1"); got != 0 {
		t.Fatalf("RemoteActiveTaskCount(peer-1) after ReportWork = %d, want 0", got)
	}

	// w-rem must get t_light_next while local "google" AIMD is still frozen and localActive saturated.
	// ReportWork also starts an auto-dispatch pass, which may hand w-rem the task before this claim does.
	deadline := time.Now().Add(10 * time.Second)
	for {
		res, claimErr := h.mgr.ClaimNextReady(ClaimTaskRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: wRem.ConversationID,
		})
		cur, ok := h.mgr.GetSwarm(snap.SwarmID)
		if !ok {
			t.Fatal("GetSwarm after ClaimNextReady returned false")
		}
		light := cur.Tasks["t_light_next"]
		if light.Status == TaskStatusActive {
			if light.Assignee != "w-rem" {
				t.Fatalf("t_light_next assigned to %q, want w-rem", light.Assignee)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("t_light_next = %+v, want active on w-rem despite local freeze (claim=%+v err=%v)", light, res, claimErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := h.mgr.RemoteActiveTaskCount("peer-1"); got != 1 {
		t.Fatalf("RemoteActiveTaskCount(peer-1) after ClaimNextReady = %d, want 1", got)
	}

	// handleMemberRateLimit on Comlink member must NOT freeze local anthropic quotaCtrl.
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-ad",
		Name:         "w-rem-anth",
		Role:         RoleWorker,
		Transport:    TransportComlink,
		ComlinkPeer:  "peer-2",
		Model:        "opus-high",
		StartParked:  true,
		Brief:        "Remote 3P worker",
	}); err != nil {
		t.Fatalf("SpawnMember(w-rem-anth): %v", err)
	}
	for i := 0; i < 6; i++ {
		h.mgr.handleMemberRateLimit(snap.SwarmID, "w-rem-anth", "")
	}
	if h.mgr.quotaCtrl.IsFrozen("anthropic") {
		t.Fatal("handleMemberRateLimit on TransportComlink member froze local anthropic quotaCtrl")
	}

	// Concurrent -race check on RemoteActiveTaskCount & FinishSwarm cleanup.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = h.mgr.RemoteActiveTaskCount("")
			_ = h.mgr.RemoteActiveTaskCount("peer-1")
		}()
	}
	if _, err := h.mgr.FinishSwarmWithForce(h.ctx, snap.SwarmID, "conv-coord-ad", SwarmStatusCancelled, true, true, true); err != nil {
		t.Fatalf("FinishSwarmWithForce: %v", err)
	}
	wg.Wait()
	if got := h.mgr.RemoteActiveTaskCount(""); got != 0 {
		t.Fatalf("RemoteActiveTaskCount after FinishSwarm = %d, want 0", got)
	}
}

func TestPlacementPolicyModeA_LineageChildInheritanceAndVerifierAutoScale(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)

	// Configure fake LS models so pool verifier spawning finds both families cleanly.
	h.ls.setModels([]lsclient.ModelInfo{
		{ModelEnum: "MODEL_GEMINI_FLASH_NEXT", Label: "Gemini Flash Next", QuotaKnown: true, QuotaPct: 100},
		{ModelEnum: "MODEL_GEMINI_PRO_LEGACY", Label: "Claude Opus 4.6", QuotaKnown: true, QuotaPct: 100},
	})

	fed := &modeATaskProfileFed{
		selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
			if req.PreferredRole == "verifier_farm" && (req.LocalUnderPressure || NormalizePlacementPolicy(req.PlacementPolicy) == PlacementPolicyPreferMesh) {
				return RemoteHostProfileSelection{
					Local: false,
					Peer:  "peer-ver-farm",
				}, nil
			}
			return RemoteHostProfileSelection{
				Local: true,
			}, nil
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	// 1. Parent with explicit PlacementPolicy="prefer_mesh" (AutoDispatch=false so tasks claim explicitly).
	parentSnap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Parent Mesh Policy Swarm",
		GoalPurpose:       "Verify child swarm PlacementPolicy inheritance",
		PlacementPolicy:   PlacementPolicyPreferMesh,
		AutoSettle:        true,
		AutoDispatch:      boolPtrTest(false),
		CoordinatorConvID: "conv-parent-coord",
		WorkspaceURIs:     []string{"file:///tmp/ws-root"},
	})
	if err != nil {
		t.Fatalf("InitSwarm(parent): %v", err)
	}
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      parentSnap.SwarmID,
		CallerConvID: "conv-parent-coord",
		Name:         "ver-p1",
		Role:         RoleVerifier,
		Transport:    TransportLocal,
		Model:        "opus-high",
		StartParked:  true,
		Brief:        "Parent verifier",
	}); err != nil {
		t.Fatalf("SpawnMember(ver-p1): %v", err)
	}
	pw, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      parentSnap.SwarmID,
		CallerConvID: "conv-parent-coord",
		Name:         "w-parent",
		Role:         RoleWorker,
		Transport:    TransportLocal,
		Model:        "pro",
		StartParked:  true,
		Brief:        "Parent worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-parent): %v", err)
	}
	if _, err := h.mgr.CreateTasksBatch(parentSnap.SwarmID, "conv-parent-coord", []CreateTaskRequest{
		{Name: "p_task_1", Purpose: "Parent task 1", OwnedPaths: []string{"internal/swarm"}},
		{Name: "p_task_2", Purpose: "Parent task 2", OwnedPaths: []string{"internal/mcp"}},
	}); err != nil {
		t.Fatalf("CreateTasksBatch(parent): %v", err)
	}
	if _, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      parentSnap.SwarmID,
		CallerConvID: "conv-parent-coord",
		TaskName:     "p_task_1",
		Assignee:     pw.Name,
		Witness:      "ver-p1",
	}); err != nil {
		t.Fatalf("ClaimTask(p_task_1): %v", err)
	}

	// Child with empty PlacementPolicy inherits parent's "prefer_mesh".
	childInherited, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Inherited Child",
		GoalPurpose:       "Inherit PlacementPolicy from parent",
		CoordinatorConvID: pw.ConversationID,
		ParentSwarmID:     parentSnap.SwarmID,
		ParentTaskName:    "p_task_1",
		AutoSettle:        true,
	})
	if err != nil {
		t.Fatalf("InitSwarm(childInherited): %v", err)
	}
	if childInherited.PlacementPolicy != PlacementPolicyPreferMesh {
		t.Fatalf("childInherited.PlacementPolicy = %q, want %q", childInherited.PlacementPolicy, PlacementPolicyPreferMesh)
	}

	// Claim second task on second worker so we can sprout sibling child with explicit override.
	pw2, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      parentSnap.SwarmID,
		CallerConvID: "conv-parent-coord",
		Name:         "w-parent-2",
		Role:         RoleWorker,
		Transport:    TransportLocal,
		Model:        "pro",
		StartParked:  true,
		Brief:        "Parent worker 2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-parent-2): %v", err)
	}
	if _, err := h.mgr.ClaimTask(ClaimTaskRequest{
		SwarmID:      parentSnap.SwarmID,
		CallerConvID: "conv-parent-coord",
		TaskName:     "p_task_2",
		Assignee:     pw2.Name,
		Witness:      "ver-p1",
	}); err != nil {
		t.Fatalf("ClaimTask(p_task_2): %v", err)
	}
	childOverride, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Override Child",
		GoalPurpose:       "Explicit child PlacementPolicy overrides parent",
		CoordinatorConvID: pw2.ConversationID,
		ParentSwarmID:     parentSnap.SwarmID,
		ParentTaskName:    "p_task_2",
		PlacementPolicy:   PlacementPolicyLocalOnly,
	})
	if err != nil {
		t.Fatalf("InitSwarm(childOverride): %v", err)
	}
	if childOverride.PlacementPolicy != PlacementPolicyLocalOnly {
		t.Fatalf("childOverride.PlacementPolicy = %q, want %q", childOverride.PlacementPolicy, PlacementPolicyLocalOnly)
	}

	// 2. InitRemoteChildSwarm stores explicit normalized PlacementPolicy when provided.
	rootLS, err := h.mgr.getLive(parentSnap.SwarmID)
	if err != nil {
		t.Fatalf("getLive(parent): %v", err)
	}
	rootLS.mu.RLock()
	pwID, pwPub, pwOK, pwErr := rootLS.vault.Identity(pw.Name)
	pTask1 := rootLS.aggregate.Task("p_task_1")
	remoteGrant, _, signErr := signDelegationGrant(rootLS.vault, RoleCoordinator, DelegationGrant{
		Version:           1,
		RootSwarmID:       parentSnap.SwarmID,
		ParentSwarmID:     parentSnap.SwarmID,
		ParentGoalID:      parentSnap.NexumGoalID,
		ParentTaskID:      pTask1.TaskID,
		ParentGeneration:  pTask1.Generation,
		DelegatePubID:     pwPub.ID(),
		ChildSwarmID:      "swm-remote-modea-1",
		Depth:             1,
		PathEnvelope:      []string{"internal/swarm"},
		Policy:            defaultRecursionPolicy(),
		RemoteMemberQuota: 4,
	})
	rootLS.mu.RUnlock()
	if pwErr != nil || !pwOK {
		t.Fatalf("missing parent worker identity: ok=%v err=%v", pwOK, pwErr)
	}
	if signErr != nil {
		t.Fatalf("signDelegationGrant: %v", signErr)
	}

	remoteSnap, err := h.mgr.InitRemoteChildSwarm(h.ctx, InitRemoteChildSwarmRequest{
		Grant:               remoteGrant,
		GrantChain:          []DelegationGrant{remoteGrant},
		RootAuthorityPub:    &remoteGrant.ParentAuthorityPub,
		ParentTaskName:      "p_task_1",
		Title:               "Remote Child",
		GoalPurpose:         "Test InitRemoteChildSwarm PlacementPolicy",
		PlacementPolicy:     " prefer_mesh ",
		CoordinatorConvID:   "conv-remote-child",
		CoordinatorIdentity: &pwID,
		WorkspaceURIs:       []string{"file:///tmp/ws-remote"},
	})
	if err != nil {
		t.Fatalf("InitRemoteChildSwarm: %v", err)
	}
	if remoteSnap.PlacementPolicy != PlacementPolicyPreferMesh {
		t.Fatalf("InitRemoteChildSwarm PlacementPolicy = %q, want %q", remoteSnap.PlacementPolicy, PlacementPolicyPreferMesh)
	}

	// 3. autoScalePoolVerifierAsync routes via selectHostForTaskProfile:
	//    When local google quota is frozen, eligible remote verifier_farm peer still scales out!
	poolSnap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Verifier Pool Swarm",
		GoalPurpose:       "Test verifier pool auto-scale mode A routing",
		CoordinatorConvID: "conv-pool-coord",
	})
	if err != nil {
		t.Fatalf("InitSwarm(pool): %v", err)
	}
	poolLS, err := h.mgr.getLive(poolSnap.SwarmID)
	if err != nil {
		t.Fatalf("getLive(pool): %v", err)
	}
	if poolLS.treeTracker == nil {
		t.Fatal("expected treeTracker on pool swarm")
	}

	freezeFamilyForTest(t, h.ls, h.mgr, "google")
	h.mgr.autoScalePoolVerifierAsync(poolSnap.SwarmID, "google")

	afterScale, ok := h.mgr.GetSwarm(poolSnap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm(pool) returned false")
	}
	scaled := afterScale.Members["ver-google-auto-1"]
	if scaled == nil || scaled.Transport != TransportComlink || scaled.ComlinkPeer != "peer-ver-farm" {
		t.Fatalf("auto-scaled verifier = %+v, want Comlink on peer-ver-farm even with frozen local quota", scaled)
	}
	reqScale, _ := fed.lastReq()
	if !reqScale.LocalUnderPressure || reqScale.TaskKind != "verifier" || reqScale.PreferredRole != "verifier_farm" {
		t.Fatalf("unexpected autoScale selectHostForTaskProfile request: %+v", reqScale)
	}

	// When no remote peer is available (nil fed or Local=true) AND local quota is frozen, skip safely!
	h.mgr.SetFederationDispatcher(nil)
	poolSkipSnap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Verifier Pool Frozen Local Skip",
		GoalPurpose:       "Verify frozen local quota without remote peer skips autoScalePoolVerifierAsync",
		CoordinatorConvID: "conv-pool-skip-coord",
	})
	if err != nil {
		t.Fatalf("InitSwarm(poolSkip): %v", err)
	}
	h.mgr.autoScalePoolVerifierAsync(poolSkipSnap.SwarmID, "google")
	afterLocalSkip, ok := h.mgr.GetSwarm(poolSkipSnap.SwarmID)
	if !ok {
		t.Fatal("GetSwarm(pool after skip) returned false")
	}
	if _, spawned := afterLocalSkip.Members["ver-google-auto-1"]; spawned {
		t.Fatal("autoScalePoolVerifierAsync must skip local spawn when local google quota is frozen and no remote peer qualifies")
	}
}

func TestTier2ClusterBuckets_CanonicalizeAdvertisedAndRoutingKeys(t *testing.T) {
	withSyntheticMultiBucketProfile(t)
	now := time.Now().UTC()
	resetAnthropic := now.Add(4 * time.Hour).Truncate(time.Second).Format(time.RFC3339)
	resetGoogle := now.Add(5 * time.Hour).Truncate(time.Second).Format(time.RFC3339)

	bc := NewBucketQuotaController(8)
	// Simulate a Language Server that omits explicit BucketID (triggering Tier-2 cluster:... keys).
	bc.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: synthCodeOpusLow, Label: "Claude Opus (Low)", QuotaKnown: true, QuotaPct: 51.08, ResetTime: resetAnthropic},
		{ModelEnum: synthCodeFlashNext, Label: "Gemini Flash Next", QuotaKnown: true, QuotaPct: 90.87, ResetTime: resetGoogle},
		{ModelEnum: synthCodeAlphaHigh, Label: "Gemini Alpha (High)", QuotaKnown: true, QuotaPct: 74.20, ResetTime: resetGoogle},
		{ModelEnum: synthCodeProNext, Label: "Gemini Pro Next", QuotaKnown: true, QuotaPct: 35.80, ResetTime: resetGoogle},
	})

	// Local BucketForModel preserves Tier-2 cluster key, while CanonicalBucketForModel
	// emits cross-host stable canonical bucket IDs so ScoreHost matches peers.
	if raw := bc.BucketForModel("opus-low", ""); !strings.HasPrefix(raw, "cluster:anthropic:") {
		t.Fatalf("expected Tier-2 cluster key for opus-low, got %q", raw)
	}
	if canon := bc.CanonicalBucketForModel("opus-low", ""); canon != synthBucket3P {
		t.Fatalf("CanonicalBucketForModel(opus-low) = %q, want %s", canon, synthBucket3P)
	}
	if canon := bc.CanonicalBucketForModel("flash-next", ""); canon != synthBucketFlashNext {
		t.Fatalf("CanonicalBucketForModel(flash-next) = %q, want %q", canon, synthBucketFlashNext)
	}
	if canon := bc.CanonicalBucketForModel("alpha-high", ""); canon != synthBucketAlpha {
		t.Fatalf("CanonicalBucketForModel(alpha-high) = %q, want %q", canon, synthBucketAlpha)
	}
	if canon := bc.CanonicalBucketForModel("pro-next", ""); canon != synthBucketProNext {
		t.Fatalf("CanonicalBucketForModel(pro-next) = %q, want %s", canon, synthBucketProNext)
	}

	buckets, fam := bc.AdvertisedBucketQuotas()
	if buckets[synthBucket3P] != 51 {
		t.Fatalf("AdvertisedBucketQuotas[%s] = %d, want 51 (map=%v)", synthBucket3P, buckets[synthBucket3P], buckets)
	}
	if buckets[synthBucketFlashNext] != 91 {
		t.Fatalf("AdvertisedBucketQuotas[%s] = %d, want 91 (map=%v)", synthBucketFlashNext, buckets[synthBucketFlashNext], buckets)
	}
	if buckets[synthBucketAlpha] != 74 {
		t.Fatalf("AdvertisedBucketQuotas[%s] = %d, want 74 (map=%v)", synthBucketAlpha, buckets[synthBucketAlpha], buckets)
	}
	if buckets[synthBucketProNext] != 36 {
		t.Fatalf("AdvertisedBucketQuotas[%s] = %d, want 36 (map=%v)", synthBucketProNext, buckets[synthBucketProNext], buckets)
	}
	if fam["anthropic"] != 51 || fam["google"] != 91 {
		t.Fatalf("AdvertisedBucketQuotas fam = %v, want anthropic=51 google=91", fam)
	}

	// On a subsequent catalog refresh where quota drops (producing brand-new cluster:... keys),
	// stale non-live cluster keys from the earlier refresh MUST NOT leak into advertised quotas
	// or inflate famPct with stale high values.
	bc.UpdateFromModels([]lsclient.ModelInfo{
		{ModelEnum: synthCodeOpusLow, Label: "Claude Opus (Low)", QuotaKnown: true, QuotaPct: 1.50, ResetTime: resetAnthropic},
		{ModelEnum: synthCodeFlashNext, Label: "Gemini Flash Next", QuotaKnown: true, QuotaPct: 12.00, ResetTime: resetGoogle},
		{ModelEnum: synthCodeAlphaHigh, Label: "Gemini Alpha (High)", QuotaKnown: true, QuotaPct: 0.00, ResetTime: resetGoogle},
		{ModelEnum: synthCodeProNext, Label: "Gemini Pro Next", QuotaKnown: true, QuotaPct: 0.00, ResetTime: resetGoogle},
	})
	buckets2, fam2 := bc.AdvertisedBucketQuotas()
	if buckets2[synthBucket3P] != 0 {
		t.Fatalf("frozen %s should advertise 0, got %d (map=%v)", synthBucket3P, buckets2[synthBucket3P], buckets2)
	}
	if buckets2[synthBucketAlpha] != 0 || buckets2[synthBucketProNext] != 0 {
		t.Fatalf("frozen google buckets should advertise 0, got alpha=%d next=%d (map=%v)", buckets2[synthBucketAlpha], buckets2[synthBucketProNext], buckets2)
	}
	if buckets2[synthBucketFlashNext] != 12 {
		t.Fatalf("updated %s should advertise 12, got %d (map=%v)", synthBucketFlashNext, buckets2[synthBucketFlashNext], buckets2)
	}
	if fam2["anthropic"] != 0 || fam2["google"] != 12 {
		t.Fatalf("stale cluster keys inflated famPct: got %v, want anthropic=0 google=12", fam2)
	}
	for k := range buckets2 {
		if strings.Contains(k, "51.08") || strings.Contains(k, "90.87") || strings.Contains(k, "35.80") {
			t.Fatalf("stale non-live cluster key %q leaked into AdvertisedBucketQuotas: %v", k, buckets2)
		}
	}
}

func TestComlinkSpawnWorktree_SkipsUnusedLocalWorktreeButCreatesOnLocalFallback(t *testing.T) {
	repoDir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	runGit("config", "user.name", "Test")
	runGit("config", "user.email", "test@example.com")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGit("add", "README.md")
	runGit("commit", "-m", "init")

	h := newFastHarness(t)
	fed := &modeATaskProfileFed{
		selectFn: func(req RemoteHostProfileRequest) (RemoteHostProfileSelection, error) {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-heavy-1"}, nil
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	snap, err := h.mgr.InitSwarm(h.ctx, InitSwarmRequest{
		Title:             "Remote Worktree Skip Test",
		GoalPurpose:       "Verify transport=comlink + workspace=worktree skips local mother-host git worktrees",
		WorkspaceURIs:     []string{"file://" + repoDir},
		AutoDispatch:      boolPtrTest(false),
		CoordinatorConvID: "conv-coord-wt",
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}

	// 1. Remote Comlink spawn with workspace=worktree MUST NOT create a local worktree or branch.
	remoteMem, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: "conv-coord-wt",
		Name:         "w-remote",
		Role:         RoleWorker,
		Model:        "pro",
		Transport:    TransportComlink,
		ComlinkPeer:  "peer-heavy-1",
		Workspace:    WorkspaceWorktree,
		Brief:        "Remote coding task",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-remote): %v", err)
	}
	if remoteMem.Transport != TransportComlink || remoteMem.WorkspaceMode != WorkspaceWorktree {
		t.Fatalf("remoteMem = (transport=%q, ws=%q), want (comlink, worktree)", remoteMem.Transport, remoteMem.WorkspaceMode)
	}
	if remoteMem.Worktree != nil {
		t.Fatalf("expected nil local Worktree on mother host for remote Comlink worker, got %+v", remoteMem.Worktree)
	}
	if branches := runGit("branch", "--list", "nectere/*"); branches != "" {
		t.Fatalf("expected zero local nectere/* branches for remote Comlink worker, got:\n%s", branches)
	}
	if wtList := runGit("worktree", "list", "--porcelain"); strings.Count(wtList, "worktree ") != 1 {
		t.Fatalf("expected only main worktree on mother host, got:\n%s", wtList)
	}

	// 2. When transport=auto fails remote registration and falls back to local scheduling,
	//    workspace=worktree MUST still create a real local git worktree for the local fallback worker.
	fed.mu.Lock()
	fed.registerErr = errors.New("peer temporarily unreachable")
	fed.mu.Unlock()
	fallbackMem, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:         snap.SwarmID,
		CallerConvID:    "conv-coord-wt",
		Name:            "w-local-fb",
		Role:            RoleWorker,
		Model:           "pro",
		Transport:       TransportAuto,
		PlacementPolicy: PlacementPolicyPreferMesh,
		Workspace:       WorkspaceWorktree,
		Brief:           "Fallback local coding task",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w-local-fb): %v", err)
	}
	if fallbackMem.Transport != TransportLocal || fallbackMem.WorkspaceMode != WorkspaceWorktree {
		t.Fatalf("fallbackMem = (transport=%q, ws=%q), want (local, worktree)", fallbackMem.Transport, fallbackMem.WorkspaceMode)
	}
	if fallbackMem.Worktree == nil || fallbackMem.Worktree.Path == "" {
		t.Fatalf("expected real local Worktree after auto->local fallback, got %+v", fallbackMem.Worktree)
	}
	if wtList := runGit("worktree", "list", "--porcelain"); strings.Count(wtList, "worktree ") != 2 {
		t.Fatalf("expected 2 worktrees after local fallback, got:\n%s", wtList)
	}
}

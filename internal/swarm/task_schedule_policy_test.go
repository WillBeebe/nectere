package swarm

import (
	"context"
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nexum/v3/nex"
)

type taskSchedProfileFed struct {
	cl1BaseFed
	mu       sync.Mutex
	reqs     []RemoteHostProfileRequest
	dirPeers []FederationPeerInfo
	selectFn func(RemoteHostProfileRequest) RemoteHostProfileSelection
}

func (f *taskSchedProfileFed) SelectHostForProfile(req RemoteHostProfileRequest) RemoteHostProfileSelection {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	fn := f.selectFn
	f.mu.Unlock()
	if fn != nil {
		return fn(req)
	}
	return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "default_local"}
}

func (f *taskSchedProfileFed) ListFederationPeersForSwarm(_ context.Context, _ FederationPeerQuery) ([]FederationPeerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.dirPeers), nil
}

func (f *taskSchedProfileFed) lastReq() (RemoteHostProfileRequest, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.reqs) == 0 {
		return RemoteHostProfileRequest{}, false
	}
	return f.reqs[len(f.reqs)-1], true
}

func TestTaskSchedulePolicy_FariParityAndClassification(t *testing.T) {
	src, err := os.ReadFile("task_schedule_policy.fari")
	noErr(t, err, "read task_schedule_policy.fari")
	gen, err := os.ReadFile("task_schedule_policy_gen.go")
	noErr(t, err, "read task_schedule_policy_gen.go")
	noErr(t, faribuild.CheckGenerated("swarm", src, gen), "faribuild.CheckGenerated(task_schedule_policy)")
	resFari, err := DecideTaskSchedule(DecideTaskScheduleInput{
		ReadOnly:       false,
		TouchesGoFiles: true,
	})
	noErr(t, err, "DecideTaskSchedule")
	wantTrue(t, resFari.HeavyCompute && resFari.AntiAffinity == AntiAffinityPreferred && resFari.SpreadBatch,
		"expected heavy=true, anti_affinity=preferred, spread_batch=true; got %+v", resFari)

	falsePtr := false
	truePtr := true
	cases := []struct {
		name           string
		in             TaskScheduleInput
		wantHeavy      bool
		wantAnti       string
		wantSpread     bool
		wantPreferMesh bool
	}{
		{
			name:       "go_file_defaults_heavy",
			in:         TaskScheduleInput{OwnedPaths: []string{"internal/swarm/foo.go"}},
			wantHeavy:  true,
			wantAnti:   AntiAffinityPreferred,
			wantSpread: true,
		},
		{
			name:       "fari_file_defaults_heavy",
			in:         TaskScheduleInput{OwnedPaths: []string{"internal/swarm/task_schedule_policy.fari"}},
			wantHeavy:  true,
			wantAnti:   AntiAffinityPreferred,
			wantSpread: true,
		},
		{
			name:       "gomod_defaults_heavy",
			in:         TaskScheduleInput{OwnedPaths: []string{"go.mod"}},
			wantHeavy:  true,
			wantAnti:   AntiAffinityPreferred,
			wantSpread: true,
		},
		{
			name:       "makefile_defaults_heavy",
			in:         TaskScheduleInput{OwnedPaths: []string{"Makefile"}},
			wantHeavy:  true,
			wantAnti:   AntiAffinityPreferred,
			wantSpread: true,
		},
		{
			name:       "heavy_keywords_defaults_heavy",
			in:         TaskScheduleInput{Name: "run_unit_suite", Purpose: "Execute go test -race ./internal/swarm"},
			wantHeavy:  true,
			wantAnti:   AntiAffinityPreferred,
			wantSpread: true,
		},
		{
			name:       "docs_only_stays_light",
			in:         TaskScheduleInput{OwnedPaths: []string{"docs/README.md"}, Purpose: "Clarify wording"},
			wantHeavy:  false,
			wantAnti:   AntiAffinityNone,
			wantSpread: false,
		},
		{
			name:       "read_only_stays_light_despite_go_and_keywords",
			in:         TaskScheduleInput{ReadOnly: true, OwnedPaths: []string{"a.go", "Makefile"}, Purpose: "Audit go test coverage"},
			wantHeavy:  false,
			wantAnti:   AntiAffinityNone,
			wantSpread: false,
		},
		{
			name:       "explicit_false_overrides_go_and_keywords",
			in:         TaskScheduleInput{ExplicitHeavyCompute: &falsePtr, OwnedPaths: []string{"a.go"}, Purpose: "Run go test"},
			wantHeavy:  false,
			wantAnti:   AntiAffinityNone,
			wantSpread: false,
		},
		{
			name:       "explicit_true_forces_heavy_and_preferred_antiaffinity",
			in:         TaskScheduleInput{ReadOnly: true, ExplicitHeavyCompute: &truePtr},
			wantHeavy:  true,
			wantAnti:   AntiAffinityPreferred,
			wantSpread: true,
		},
		{
			name: "prefer_mesh_at_50pct_local_busy",
			in: TaskScheduleInput{
				OwnedPaths:      []string{"internal/a.go"},
				PlacementPolicy: PlacementPolicyAutoResource,
				RemoteFreeSlots: 4,
				LocalBusyRatio:  0.50,
			},
			wantHeavy:      true,
			wantAnti:       AntiAffinityPreferred,
			wantSpread:     true,
			wantPreferMesh: true,
		},
		{
			name: "prefer_mesh_at_3_owned_paths",
			in: TaskScheduleInput{
				OwnedPaths:      []string{"a.go", "b.go", "c.md"},
				PlacementPolicy: PlacementPolicyAutoResource,
				RemoteFreeSlots: 2,
				LocalBusyRatio:  0.10,
			},
			wantHeavy:      true,
			wantAnti:       AntiAffinityPreferred,
			wantSpread:     true,
			wantPreferMesh: true,
		},
		{
			name: "no_prefer_mesh_below_thresholds_or_zero_remote_slots",
			in: TaskScheduleInput{
				OwnedPaths:      []string{"a.go", "b.go"},
				PlacementPolicy: PlacementPolicyAutoResource,
				RemoteFreeSlots: 4,
				LocalBusyRatio:  0.49,
			},
			wantHeavy:      true,
			wantAnti:       AntiAffinityPreferred,
			wantSpread:     true,
			wantPreferMesh: false,
		},
		{
			name: "no_prefer_mesh_when_remote_slots_zero",
			in: TaskScheduleInput{
				OwnedPaths:      []string{"a.go", "b.go", "c.go"},
				PlacementPolicy: PlacementPolicyAutoResource,
				RemoteFreeSlots: 0,
				LocalBusyRatio:  0.80,
			},
			wantHeavy:      true,
			wantAnti:       AntiAffinityPreferred,
			wantSpread:     true,
			wantPreferMesh: false,
		},
		{
			name: "local_only_never_prefers_mesh",
			in: TaskScheduleInput{
				OwnedPaths:      []string{"a.go", "b.go", "c.go"},
				PlacementPolicy: PlacementPolicyLocalOnly,
				RemoteFreeSlots: 8,
				LocalBusyRatio:  0.90,
			},
			wantHeavy:      true,
			wantAnti:       AntiAffinityPreferred,
			wantSpread:     true,
			wantPreferMesh: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := EvaluateTaskSchedule(tc.in)
			wantEq(t, got.HeavyCompute, tc.wantHeavy, "HeavyCompute")
			wantEq(t, got.AntiAffinity, tc.wantAnti, "AntiAffinity")
			wantTrue(t, got.AntiAffinity != "required", "AntiAffinity must never be required, got %q", got.AntiAffinity)
			wantEq(t, got.SpreadBatch, tc.wantSpread, "SpreadBatch")
			wantEq(t, got.PreferMesh, tc.wantPreferMesh, "PreferMesh")
		})
	}
}

func TestSnapshotActiveHeavyPeerCountsAndSelectHostProfile(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	h.mgr.SetMaxLocalActiveForTests(16)

	fed := &taskSchedProfileFed{
		dirPeers: []FederationPeerInfo{
			{PeerNumber: "peer-a", Online: true, State: "online", Eligible: true, FreeSlots: 16},
			{PeerNumber: "peer-b", Online: true, State: "online", Eligible: true, FreeSlots: 16},
		},
		selectFn: func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-b", Reason: "selected_remote"}
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	// Swarm 1 holds active heavy leases across peer-a (Go file) and local (keyword build),
	// plus non-heavy / explicit-false / unclaimed tasks that must NOT be counted.
	sw1 := h.initSwarm("conv-coord-s1", "Heavy Swarm 1", "Track cross-swarm heavy counts", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtrTest(false)
	})
	sw1.spawnDualVerifiers()
	sw1.spawn("w-peer-a", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-a"
		r.StartParked = true
	})
	localParked := func(r *SpawnMemberRequest) {
		r.Transport = TransportLocal
		r.StartParked = true
	}
	sw1.spawn("w-local-1", RoleWorker, "", localParked)
	sw1.spawn("w-override", RoleWorker, "", localParked)
	sw1.spawn("w-ro", RoleWorker, "", localParked)

	falseOverride := false
	sw1.tasks(
		CreateTaskRequest{SwarmID: sw1.id, CallerConvID: sw1.coordConv, Name: "edit_go_handler", Purpose: "Update handler", OwnedPaths: []string{"internal/a.go"}},
		CreateTaskRequest{SwarmID: sw1.id, CallerConvID: sw1.coordConv, Name: "compile_cli", Purpose: "Run go build ./...", OwnedPaths: []string{"cmd/app.go"}},
		CreateTaskRequest{SwarmID: sw1.id, CallerConvID: sw1.coordConv, Name: "explicit_light_go_test", Purpose: "Summarize go test logs", HeavyCompute: &falseOverride},
		CreateTaskRequest{SwarmID: sw1.id, CallerConvID: sw1.coordConv, Name: "ro_go_audit", Purpose: "Inspect handler", ReadOnly: true, ReadPaths: []string{"internal/b.go"}},
		CreateTaskRequest{SwarmID: sw1.id, CallerConvID: sw1.coordConv, Name: "unclaimed_heavy", Purpose: "go test ./...", OwnedPaths: []string{"internal/c.go"}},
	)
	sw1.claim("edit_go_handler", "w-peer-a")
	sw1.claim("compile_cli", "w-local-1")
	sw1.claim("explicit_light_go_test", "w-override")
	sw1.claim("ro_go_audit", "w-ro")

	// Swarm 2 holds an active heavy lease on peer-a as well, verifying daemon-wide aggregation across swarms.
	sw2 := h.initSwarm("conv-coord-s2", "Heavy Swarm 2", "Aggregate across all swarms", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtrTest(false)
	})
	sw2.spawnDualVerifiers()
	sw2.spawn("w2-peer-a", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-a"
		r.StartParked = true
	})
	sw2.spawn("w2-peer-b", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-b"
		r.StartParked = true
	})
	sw2.tasks(
		CreateTaskRequest{SwarmID: sw2.id, CallerConvID: sw2.coordConv, Name: "fari_policy_edit", Purpose: "Update rules", OwnedPaths: []string{"internal/swarm/x.fari"}},
		CreateTaskRequest{SwarmID: sw2.id, CallerConvID: sw2.coordConv, Name: "makefile_edit", Purpose: "Update targets", OwnedPaths: []string{"Makefile"}},
		CreateTaskRequest{SwarmID: sw2.id, CallerConvID: sw2.coordConv, Name: "multi_path_go_target", Purpose: "Refactor types", OwnedPaths: []string{"internal/x.go", "internal/y.go", "go.mod"}},
		CreateTaskRequest{SwarmID: sw2.id, CallerConvID: sw2.coordConv, Name: "docs_light", Purpose: "Update README", OwnedPaths: []string{"docs/README.md"}},
	)
	sw2.claim("fari_policy_edit", "w2-peer-a")
	sw2.claim("makefile_edit", "w2-peer-b")

	counts := h.mgr.snapshotActiveHeavyPeerCounts()
	wantEq(t, counts["peer-a"], 2, "cross-swarm peer-a active heavy leases")
	wantEq(t, counts["peer-b"], 1, "peer-b active heavy lease")
	wantEq(t, counts["local"], 1, "local active heavy lease")
	wantTrue(t, len(counts) == 3, "unexpected peer keys in %v", counts)

	// Spawning a worker for multi_path_go_target (3 paths, no heavy keywords in Name/Purpose)
	// must promote HeavyCompute=true, AntiAffinity=preferred, SpreadBatch=true, PreferMesh, and AvoidPeerCounts!
	_, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw2.id,
		CallerConvID: sw2.coordConv,
		Name:         "w-heavy-target",
		Role:         RoleWorker,
		Model:        "pro",
		TaskName:     "multi_path_go_target",
		StartParked:  true,
		Brief:        "Refactor types",
	})
	noErr(t, err, "SpawnMember(multi_path_go_target)")
	reqHeavy, ok := fed.lastReq()
	wantTrue(t, ok, "expected SelectHostForProfile call for multi_path_go_target")
	wantTrue(t, reqHeavy.HeavyCompute, "expected HeavyCompute=true for .go/go.mod paths")
	wantEq(t, reqHeavy.AntiAffinity, AntiAffinityPreferred, "AntiAffinity")
	wantTrue(t, reqHeavy.SpreadBatch, "expected SpreadBatch=true for heavy worker")
	wantEq(t, reqHeavy.PlacementPolicy, PlacementPolicyPreferMesh, "expected auto_resource -> prefer_mesh for >=3 paths with remote free slots")
	wantEq(t, reqHeavy.AvoidPeerCounts["peer-a"], 2, "AvoidPeerCounts[peer-a]")
	wantEq(t, reqHeavy.AvoidPeerCounts["peer-b"], 1, "AvoidPeerCounts[peer-b]")
	wantEq(t, reqHeavy.AvoidPeerCounts["local"], 1, "AvoidPeerCounts[local]")

	// Doc-only non-heavy task remains light, local, sticky, and without AvoidPeerCounts.
	fed.mu.Lock()
	fed.selectFn = func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
		return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "light_local"}
	}
	fed.mu.Unlock()
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw2.id,
		CallerConvID: sw2.coordConv,
		Name:         "w-doc-light",
		Role:         RoleWorker,
		Model:        "pro",
		TaskName:     "docs_light",
		StartParked:  true,
		Brief:        "Update README",
	})
	noErr(t, err, "SpawnMember(docs_light)")
	reqLight, ok := fed.lastReq()
	wantTrue(t, ok, "expected SelectHostForProfile call for docs_light")
	wantTrue(t, !reqLight.HeavyCompute && !reqLight.SpreadBatch && reqLight.AntiAffinity == "" && len(reqLight.AvoidPeerCounts) == 0,
		"doc-only task should remain non-heavy sticky without AvoidPeerCounts, got %+v", reqLight)
}

func TestHeavyComputeExplicitAndTaskPrefixSurgeryParity(t *testing.T) {
	t.Setenv(EnvMeshPlacementPolicy, "")
	h := newFastHarness(t)
	h.mgr.SetMaxLocalActiveForTests(16)

	const badPeer = "peer-standing-low"
	h.mgr.StandingStore().RecordDelta(StandingDelta{
		ResultHash:       "sched-standing-breach-1",
		ComlinkPeerPubID: badPeer,
		Outcome:          nex.TaskRejected,
		Breach:           true,
	})

	fed := &taskSchedProfileFed{
		dirPeers: []FederationPeerInfo{
			{PeerNumber: "peer-a", Online: true, State: "online", Eligible: true, FreeSlots: 16},
			{PeerNumber: badPeer, Online: true, State: "online", Eligible: true, FreeSlots: 16},
		},
		selectFn: func(req RemoteHostProfileRequest) RemoteHostProfileSelection {
			if req.HeavyCompute {
				return RemoteHostProfileSelection{Local: false, Peer: "peer-a", Reason: "selected_remote_heavy"}
			}
			return RemoteHostProfileSelection{Local: true, Peer: "local", Reason: "selected_local_light"}
		},
	}
	h.mgr.SetFederationDispatcher(fed)

	sw := h.initSwarm("conv-coord-v2-parity", "Explicit Light & TaskPrefix Parity", "Verify HeavyComputeExplicit across create, placement, TaskPrefix, and surgery", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtrTest(false)
	})
	sw.spawnDualVerifiers()
	sw.spawn("w-active-exp-light", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-a"
		r.StartParked = true
	})
	sw.spawn("w-active-def-go", RoleWorker, "", func(r *SpawnMemberRequest) {
		r.Transport = TransportComlink
		r.ComlinkPeer = "peer-a"
		r.StartParked = true
	})

	falseOverride := false
	created := sw.tasks(
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "explicit_light_go_nopathkw",
			Purpose:      "Adjust constants",
			OwnedPaths:   []string{"a.go"},
			HeavyCompute: &falseOverride,
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "default_go_nokeywords",
			Purpose:      "Refactor handler",
			OwnedPaths:   []string{"b.go"},
			HeavyCompute: nil,
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "pfxlight_worker_item",
			Purpose:      "Adjust config constants",
			OwnedPaths:   []string{"c.go"},
			HeavyCompute: &falseOverride,
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "pfxgo_worker_item",
			Purpose:      "Implement helper",
			OwnedPaths:   []string{"d.go"},
			HeavyCompute: nil,
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "split_parent",
			Purpose:      "Split across two files",
			OwnedPaths:   []string{"internal/split_a.go", "internal/split_b.go"},
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "upd_doc_to_go",
			Purpose:      "Maintain documentation",
			OwnedPaths:   []string{"docs/upd.md"},
		},
		CreateTaskRequest{
			SwarmID:      sw.id,
			CallerConvID: sw.coordConv,
			Name:         "upd_explicit_light_go",
			Purpose:      "Keep non-heavy go task light",
			OwnedPaths:   []string{"internal/keep1.go"},
			HeavyCompute: &falseOverride,
		},
	)
	wantTrue(t, !created[0].HeavyCompute && created[0].HeavyComputeExplicit,
		"explicit false task = (%v, explicit=%v), want (false, true)", created[0].HeavyCompute, created[0].HeavyComputeExplicit)
	wantTrue(t, created[1].HeavyCompute && !created[1].HeavyComputeExplicit,
		"default nil .go task = (%v, explicit=%v), want (true, false)", created[1].HeavyCompute, created[1].HeavyComputeExplicit)
	wantEq(t, taskRecordHeavyDecision(created[0], "", 0, 0).HeavyCompute, false, "taskRecordHeavyDecision explicit light")
	wantEq(t, taskRecordHeavyDecision(created[1], "", 0, 0).HeavyCompute, true, "taskRecordHeavyDecision default .go")

	// snapshotActiveHeavyPeerCounts must exclude active explicit-false .go tasks while counting default-nil .go tasks.
	sw.claim("explicit_light_go_nopathkw", "w-active-exp-light")
	sw.claim("default_go_nokeywords", "w-active-def-go")
	counts := h.mgr.snapshotActiveHeavyPeerCounts()
	wantEq(t, counts["peer-a"], 1, "snapshotActiveHeavyPeerCounts must count only default .go task and exclude explicit-false .go task")
	wantTrue(t, len(counts) == 1, "expected only peer-a in heavy counts, got %v", counts)

	// Direct selectHostForTaskProfile on explicit-false .go task must stay light and preserve PeerStandingDeltas.
	_, err := h.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
		SwarmID:  sw.id,
		TaskName: "explicit_light_go_nopathkw",
		TaskKind: TaskKindLLMWorker,
	})
	noErr(t, err, "selectHostForTaskProfile(explicit_light_go_nopathkw)")
	reqDirectLight, ok := fed.lastReq()
	wantTrue(t, ok, "expected profile request for explicit_light_go_nopathkw")
	wantTrue(t, !reqDirectLight.HeavyCompute && reqDirectLight.TaskKind == TaskKindLLMWorker &&
		!reqDirectLight.SpreadBatch && reqDirectLight.AntiAffinity == "" && len(reqDirectLight.AvoidPeerCounts) == 0,
		"explicit-false .go task flipped or promoted: %+v", reqDirectLight)
	wantTrue(t, reqDirectLight.PeerStandingDeltas[badPeer] < 0,
		"expected negative PeerStandingDeltas for %s on direct explicit-false task, got %+v", badPeer, reqDirectLight.PeerStandingDeltas)

	// Direct selectHostForTaskProfile on default-nil .go task (no heavy keywords) must promote HeavyCompute=true & TaskKind=build_test.
	_, err = h.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
		SwarmID:  sw.id,
		TaskName: "default_go_nokeywords",
	})
	noErr(t, err, "selectHostForTaskProfile(default_go_nokeywords)")
	reqDirectHeavy, ok := fed.lastReq()
	wantTrue(t, ok, "expected profile request for default_go_nokeywords")
	wantTrue(t, reqDirectHeavy.HeavyCompute && reqDirectHeavy.TaskKind == TaskKindBuildTest &&
		reqDirectHeavy.SpreadBatch && reqDirectHeavy.AntiAffinity == AntiAffinityPreferred,
		"default .go task without keywords must become HeavyCompute=true TaskKind=build_test, got %+v", reqDirectHeavy)
	wantEq(t, reqDirectHeavy.AvoidPeerCounts["peer-a"], 1, "AvoidPeerCounts[peer-a] on default .go task")

	// selectSpawnHostForProfile with explicitLightOverride=true must preserve PeerStandingDeltas.
	_, err = h.mgr.selectSpawnHostForProfile(fed, RemoteHostProfileRequest{
		SwarmID:  sw.id,
		TaskName: "explicit_light_go_nopathkw",
		TaskKind: TaskKindLLMWorker,
	}, true)
	noErr(t, err, "selectSpawnHostForProfile(explicitLightOverride=true)")
	reqSpawnOverride, ok := fed.lastReq()
	wantTrue(t, ok, "expected profile request from selectSpawnHostForProfile(explicitLightOverride=true)")
	wantTrue(t, !reqSpawnOverride.HeavyCompute && reqSpawnOverride.TaskKind == TaskKindLLMWorker,
		"explicitLightOverride must keep HeavyCompute=false TaskKind=llm_worker, got %+v", reqSpawnOverride)
	wantTrue(t, reqSpawnOverride.PeerStandingDeltas[badPeer] < 0,
		"selectSpawnHostForProfile(explicitLightOverride=true) dropped PeerStandingDeltas: %+v", reqSpawnOverride.PeerStandingDeltas)

	// Pool worker spawned via TaskPrefix (TaskName="") over explicit-false .go task:
	// keeps HeavyCompute=false, TaskKind=llm_worker, and preserves PeerStandingDeltas.
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw.id,
		CallerConvID: sw.coordConv,
		Name:         "w-pool-exp-light",
		Role:         RoleWorker,
		Model:        "pro",
		TaskPrefix:   "pfxlight_",
		StartParked:  true,
		Brief:        "Handle prefix light queue",
	})
	noErr(t, err, "SpawnMember(TaskPrefix=pfxlight_)")
	reqPoolLight, ok := fed.lastReq()
	wantTrue(t, ok, "expected profile request for TaskPrefix=pfxlight_")
	wantTrue(t, !reqPoolLight.HeavyCompute && reqPoolLight.TaskKind == TaskKindLLMWorker &&
		!reqPoolLight.SpreadBatch && reqPoolLight.AntiAffinity == "" && reqPoolLight.TaskPrefix == "pfxlight_",
		"TaskPrefix explicit-light pool worker flipped: %+v", reqPoolLight)
	wantTrue(t, reqPoolLight.PeerStandingDeltas[badPeer] < 0,
		"expected negative PeerStandingDeltas on TaskPrefix explicit-light spawn, got %+v", reqPoolLight.PeerStandingDeltas)

	// Direct selectHostForTaskProfile with TaskPrefix="pfxlight_" (taskSnap==nil for TaskName): must remain light.
	_, err = h.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
		SwarmID:    sw.id,
		TaskPrefix: "pfxlight_",
		TaskKind:   TaskKindLLMWorker,
	})
	noErr(t, err, "selectHostForTaskProfile(TaskPrefix=pfxlight_)")
	reqDirectPoolLight, ok := fed.lastReq()
	wantTrue(t, ok && !reqDirectPoolLight.HeavyCompute && reqDirectPoolLight.TaskKind == TaskKindLLMWorker,
		"direct selectHostForTaskProfile(TaskPrefix=pfxlight_) should stay light, got %+v", reqDirectPoolLight)

	// Pool worker spawned via TaskPrefix (TaskName="") over default-nil .go task (no keywords):
	// resolves HeavyCompute=true and TaskKind=build_test.
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID:      sw.id,
		CallerConvID: sw.coordConv,
		Name:         "w-pool-def-go",
		Role:         RoleWorker,
		Model:        "pro",
		TaskPrefix:   "pfxgo_",
		StartParked:  true,
		Brief:        "Handle prefix go queue",
	})
	noErr(t, err, "SpawnMember(TaskPrefix=pfxgo_)")
	reqPoolHeavy, ok := fed.lastReq()
	wantTrue(t, ok, "expected profile request for TaskPrefix=pfxgo_")
	wantTrue(t, reqPoolHeavy.HeavyCompute && reqPoolHeavy.TaskKind == TaskKindBuildTest &&
		reqPoolHeavy.SpreadBatch && reqPoolHeavy.AntiAffinity == AntiAffinityPreferred && reqPoolHeavy.TaskPrefix == "pfxgo_",
		"TaskPrefix default .go pool worker must be HeavyCompute=true TaskKind=build_test, got %+v", reqPoolHeavy)
	wantEq(t, reqPoolHeavy.AvoidPeerCounts["peer-a"], 1, "AvoidPeerCounts[peer-a] for TaskPrefix=pfxgo_")

	// Direct selectHostForTaskProfile with TaskPrefix="pfxgo_" (taskSnap==nil for TaskName): must promote HeavyCompute=true & TaskKind=build_test.
	_, err = h.mgr.selectHostForTaskProfile(RemoteHostProfileRequest{
		SwarmID:    sw.id,
		TaskPrefix: "pfxgo_",
	})
	noErr(t, err, "selectHostForTaskProfile(TaskPrefix=pfxgo_)")
	reqDirectPoolHeavy, ok := fed.lastReq()
	wantTrue(t, ok && reqDirectPoolHeavy.HeavyCompute && reqDirectPoolHeavy.TaskKind == TaskKindBuildTest &&
		reqDirectPoolHeavy.SpreadBatch && reqDirectPoolHeavy.AntiAffinity == AntiAffinityPreferred,
		"direct selectHostForTaskProfile(TaskPrefix=pfxgo_) should promote heavy build_test, got %+v", reqDirectPoolHeavy)

	// SplitTask parity: EvaluateTaskSchedule default + HeavyComputeExplicit preservation.
	_, err = h.mgr.SplitTask(SplitTaskRequest{
		SwarmID:      sw.id,
		CallerConvID: sw.coordConv,
		TaskName:     "split_parent",
		Reason:       "verify split heavy compute parity",
		Subtasks: []CreateTaskRequest{
			{Name: "split_default_go", Purpose: "Part A", OwnedPaths: []string{"internal/split_a.go"}},
			{Name: "split_explicit_light_go", Purpose: "Part B", OwnedPaths: []string{"internal/split_b.go"}, HeavyCompute: &falseOverride},
		},
	})
	noErr(t, err, "SplitTask")
	stSplit := sw.state()
	subDef := stSplit.Tasks["split_default_go"]
	subExp := stSplit.Tasks["split_explicit_light_go"]
	wantTrue(t, subDef != nil && subDef.HeavyCompute && !subDef.HeavyComputeExplicit,
		"split default .go subtask = %+v, want HeavyCompute=true HeavyComputeExplicit=false", subDef)
	wantTrue(t, subExp != nil && !subExp.HeavyCompute && subExp.HeavyComputeExplicit,
		"split explicit-false .go subtask = %+v, want HeavyCompute=false HeavyComputeExplicit=true", subExp)

	// UpdateTask parity: doc->.go promotes when !HeavyComputeExplicit; explicit-false stays false when OwnedPaths change.
	updPromoted, err := h.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID:      sw.id,
		CallerConvID: sw.coordConv,
		TaskName:     "upd_doc_to_go",
		OwnedPaths:   []string{"internal/upd.go"},
		Reason:       "promote doc task to go source task",
	})
	noErr(t, err, "UpdateTask(upd_doc_to_go)")
	wantTrue(t, updPromoted.HeavyCompute && !updPromoted.HeavyComputeExplicit,
		"UpdateTask doc->.go = (%v, explicit=%v), want (true, false)", updPromoted.HeavyCompute, updPromoted.HeavyComputeExplicit)

	updKeptLight, err := h.mgr.UpdateTask(UpdateTaskRequest{
		SwarmID:      sw.id,
		CallerConvID: sw.coordConv,
		TaskName:     "upd_explicit_light_go",
		OwnedPaths:   []string{"internal/keep1.go", "internal/keep2.go"},
		Reason:       "expand paths without overriding explicit light flag",
	})
	noErr(t, err, "UpdateTask(upd_explicit_light_go)")
	wantTrue(t, !updKeptLight.HeavyCompute && updKeptLight.HeavyComputeExplicit,
		"UpdateTask explicit-false kept = (%v, explicit=%v), want (false, true)", updKeptLight.HeavyCompute, updKeptLight.HeavyComputeExplicit)
}

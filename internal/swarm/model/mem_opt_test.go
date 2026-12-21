package model

import (
	"reflect"
	"testing"
	"time"

	lsclient "github.com/WillBeebe/nectere/v2/internal/lsclient/model"
	worktree "github.com/WillBeebe/nectere/v2/internal/worktree/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func containsPointer(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.UnsafePointer, reflect.String, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface:
		return true
	case reflect.Array:
		return t.Len() > 0 && containsPointer(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if containsPointer(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestStructLayoutsPointerGrouping(t *testing.T) {
	lastPtrEnd := func(rt reflect.Type) uintptr {
		var end uintptr
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if containsPointer(f.Type) {
				if e := f.Offset + f.Type.Size(); e > end {
					end = e
				}
			}
		}
		return end
	}
	for _, tc := range []struct {
		name string
		typ  reflect.Type
	}{
		{"MemberRecord", reflect.TypeOf(MemberRecord{})},
		{"ReviewRecord", reflect.TypeOf(ReviewRecord{})},
		{"TaskRecord", reflect.TypeOf(TaskRecord{})},
		{"AccordRecord", reflect.TypeOf(AccordRecord{})},
		{"BoardEntry", reflect.TypeOf(BoardEntry{})},
		{"AttentionEvent", reflect.TypeOf(AttentionEvent{})},
		{"SwarmSnapshot", reflect.TypeOf(SwarmSnapshot{})},
		{"TreeBudget", reflect.TypeOf(TreeBudget{})},
		{"SwarmSummary", reflect.TypeOf(SwarmSummary{})},
	} {
		sz := tc.typ.Size()
		ptrEnd := lastPtrEnd(tc.typ)
		saved := sz - ptrEnd
		t.Logf("%-15s size=%4d ptrbytes=%4d scalar_tail=%4d (%.1f%% skipped by GC)", tc.name, sz, ptrEnd, saved, 100*float64(saved)/float64(sz))
		if ptrEnd >= sz {
			t.Errorf("%s should have pointer-free scalar tail (size=%d ptrEnd=%d)", tc.name, sz, ptrEnd)
		}
	}
}

func TestCloneSwarmSnapshotSlabIsolationAndAllocBudget(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	pruned := now.Add(time.Minute)
	exp := now.Add(time.Hour)
	claimed := now.Add(2 * time.Minute)
	reported := now.Add(3 * time.Minute)
	firstReady := now.Add(30 * time.Second)
	phaseAt := now.Add(45 * time.Second)
	sampleAt := now.Add(15 * time.Second)

	orig := &SwarmSnapshot{
		SwarmID:          "swm-slab-test",
		Title:            "Slab Clone Test",
		GoalPurpose:      "Verify slab clone isolation",
		Status:           SwarmStatusActive,
		EscalationLadder: []string{"flash-next", "pro-next"},
		WorkspaceURIs:    []string{"file:///repo"},
		TaskOrder:        []string{"t1"},
		AccordOrder:      []string{"g1"},
		PrunedAt:         &pruned,
		RuntimeMetrics:   &SwarmRuntimeMetrics{PeakConcurrentWorking: 2, LastSampleAt: &sampleAt},
		Lineage: &SwarmLineage{
			RootSwarmID:        "swm-slab-test",
			AncestorWitnessIDs: []string{"conv-v1"},
			PathEnvelope:       []string{"internal/**"},
			LineageConvIDs:     []string{"conv-coord"},
			ChildSwarmIDs:      []string{"swm-child"},
			GrantChain: []DelegationGrant{{
				Nonce:              "n1",
				PathEnvelope:       []string{"internal/a/**"},
				ParentAuthorityPub: nex.Public{Signing: []byte{1, 2}, Encryption: []byte{3, 4}},
			}},
		},
		Recursion: &RecursionPolicy{MaxDepth: 3},
		Budget:    &TreeBudget{MaxTokens: 100000, UsedTokens: 1234},
		SeededBlackboard: []BlackboardEntry{{
			ID:    "bb-1",
			Files: []string{"pkg/a.go"},
		}},
		Attention: []AttentionEvent{{
			ID: "att-1",
			Questions: []lsclient.AskQuestionEntry{{
				Question:          "Ship?",
				Options:           []lsclient.AskQuestionOption{{ID: "yes", Text: "Yes"}},
				SelectedOptionIDs: []string{"yes"},
			}},
		}},
		Members: map[string]*MemberRecord{
			"w1": {
				Name:               "w1",
				Role:               RoleWorker,
				Permissions:        []string{PermitAssignWitnesses},
				CapabilityTags:     []string{"go"},
				Subscriptions:      []string{"contracts"},
				ExecTokenExpiresAt: &exp,
				Worktree:           &worktree.Info{Path: "/tmp/wt1"},
				HasLeasedTask:      true,
				LastTaskReadOnly:   true,
			},
		},
		Tasks: map[string]*TaskRecord{
			"t1": {
				Name:              "t1",
				CapabilityTags:    []string{"go"},
				OwnedPaths:        []string{"internal/swarm/model"},
				ReadPaths:         []string{"internal/swarm"},
				Outputs:           []string{"output"},
				FailureOutputs:    []string{"failure"},
				RequiredWitnesses: []string{"v1"},
				ClaimedAt:         &claimed,
				ReportedAt:        &reported,
				FirstReadyAt:      &firstReady,
				PhaseEnteredAt:    &phaseAt,
				PhaseDurationsMs:  map[string]int64{"active": 100},
				Artifacts:         map[string]nex.ArtifactRef{"output": {Digest: "abc"}},
				ReportAttestation: &nex.ExecutionAttestation{ModelID: "pro-next"},
				Reviews:           []ReviewRecord{{Witness: "v1", Attestation: &nex.ExecutionAttestation{ModelID: "pro-review"}}},
				Result:            &nex.TaskResult{Lease: nex.TaskLease{ParentLease: &nex.ParentLeaseRef{AncestorWorkers: []string{"w0"}}}, Artifacts: []nex.TaskArtifact{{Slot: "output", Digest: "abc"}}},
			},
		},
		Accords: map[string]*AccordRecord{
			"g1": {GateID: "g1", AccordID: "acc-1", Voters: []string{"v1"}},
		},
	}

	cloned := CloneSwarmSnapshot(orig)
	if !reflect.DeepEqual(orig, cloned) {
		t.Fatal("slab CloneSwarmSnapshot mismatch against original")
	}

	// Capacity-clamped [:n:n] isolation: appending to one slab slice MUST NOT overwrite adjacent slab slices.
	cloned.EscalationLadder = append(cloned.EscalationLadder, "extra-rung")
	cloned.TaskOrder = append(cloned.TaskOrder, "t2")
	cloned.Members["w1"].Permissions = append(cloned.Members["w1"].Permissions, "extra-perm")
	cloned.Tasks["t1"].OwnedPaths = append(cloned.Tasks["t1"].OwnedPaths, "extra/path")
	cloned.Attention[0].Questions[0].SelectedOptionIDs[0] = "no"
	cloned.Tasks["t1"].Result.Lease.ParentLease.AncestorWorkers[0] = "mutated"
	cloned.Lineage.GrantChain[0].ParentAuthorityPub.Signing[0] = 99
	cloned.SeededBlackboard[0].Files[0] = "mutated.go"
	cloned.RuntimeMetrics.PeakConcurrentWorking = 999
	*cloned.PrunedAt = now.Add(24 * time.Hour)

	if orig.WorkspaceURIs[0] != "file:///repo" || cloned.WorkspaceURIs[0] != "file:///repo" {
		t.Fatalf("slab append clobbered adjacent WorkspaceURIs: orig=%v cloned=%v", orig.WorkspaceURIs, cloned.WorkspaceURIs)
	}
	if orig.AccordOrder[0] != "g1" || cloned.AccordOrder[0] != "g1" {
		t.Fatalf("slab append clobbered adjacent AccordOrder: orig=%v cloned=%v", orig.AccordOrder, cloned.AccordOrder)
	}
	if orig.Members["w1"].CapabilityTags[0] != "go" || cloned.Members["w1"].CapabilityTags[0] != "go" {
		t.Fatalf("slab append clobbered adjacent CapabilityTags: orig=%v cloned=%v", orig.Members["w1"].CapabilityTags, cloned.Members["w1"].CapabilityTags)
	}
	if orig.Tasks["t1"].ReadPaths[0] != "internal/swarm" || cloned.Tasks["t1"].ReadPaths[0] != "internal/swarm" {
		t.Fatalf("slab append clobbered adjacent ReadPaths")
	}
	if orig.Attention[0].Questions[0].SelectedOptionIDs[0] != "yes" {
		t.Fatal("Attention clone aliased original Questions")
	}
	if orig.Tasks["t1"].Result.Lease.ParentLease.AncestorWorkers[0] != "w0" {
		t.Fatal("TaskResult.Lease clone aliased original")
	}
	if orig.Lineage.GrantChain[0].ParentAuthorityPub.Signing[0] != 1 {
		t.Fatal("GrantChain ParentAuthorityPub clone aliased original")
	}
	if orig.SeededBlackboard[0].Files[0] != "pkg/a.go" {
		t.Fatal("SeededBlackboard.Files clone aliased original")
	}
	if orig.RuntimeMetrics.PeakConcurrentWorking != 2 || !orig.PrunedAt.Equal(pruned) {
		t.Fatal("RuntimeMetrics or PrunedAt aliased original")
	}

	// Steady slab clone of a compact active snapshot must stay well within tight alloc budget.
	compact := &SwarmSnapshot{
		SwarmID:       "swm-compact",
		Status:        SwarmStatusActive,
		WorkspaceURIs: []string{"file:///repo"},
		TaskOrder:     []string{"t1", "t2"},
		Members: map[string]*MemberRecord{
			"coordinator": {Name: "coordinator", Role: RoleCoordinator, Subscriptions: []string{"contracts"}},
			"w1":          {Name: "w1", Role: RoleWorker, Permissions: []string{"read"}, CapabilityTags: []string{"go"}},
		},
		Tasks: map[string]*TaskRecord{
			"t1": {Name: "t1", OwnedPaths: []string{"a.go"}, Outputs: []string{"output"}, RequiredWitnesses: []string{"v1"}},
			"t2": {Name: "t2", OwnedPaths: []string{"b.go"}, Outputs: []string{"output"}, RequiredWitnesses: []string{"v1"}},
		},
		Accords: map[string]*AccordRecord{},
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if cp := CloneSwarmSnapshot(compact); cp == nil {
			t.Fatal("nil clone")
		}
	}); allocs > 12 {
		t.Fatalf("expected slab CloneSwarmSnapshot <= 12 allocs/op, got %.2f", allocs)
	}
}

func TestFastPathNameNormalizersZeroAlloc(t *testing.T) {
	if got := NormalizeMemberName("  @Worker-1_A! "); got != "worker-1_a" {
		t.Fatalf("NormalizeMemberName dirty = %q", got)
	}
	if got := SanitizeName("  Task / One "); got != "Task---One" {
		t.Fatalf("SanitizeName dirty = %q", got)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if NormalizeMemberName("coordinator") != "coordinator" {
			t.Fatal("mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for canonical NormalizeMemberName, got %.2f", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		if SanitizeName("t11a_swarm_subpkg_mem_opts") != "t11a_swarm_subpkg_mem_opts" {
			t.Fatal("mismatch")
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op for canonical SanitizeName, got %.2f", allocs)
	}
}

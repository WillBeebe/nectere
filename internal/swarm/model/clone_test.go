package model

import (
	"reflect"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func assertCloneIsolated[T any](t *testing.T, original *T, clone func(*T) *T, mutate func(*T)) {
	t.Helper()
	before := nex.Hash(original)
	copy := clone(original)
	if !reflect.DeepEqual(original, copy) || nex.Hash(copy) != before {
		t.Fatal("clone changed the value or signed representation")
	}
	mutate(copy)
	if nex.Hash(copy) == before {
		t.Fatal("test did not mutate the returned clone")
	}
	if nex.Hash(original) != before {
		t.Fatal("mutating a detached copy changed its source")
	}
}

func TestCloneTaskResultDetachesLeaseAncestry(t *testing.T) {
	original := &TaskRecord{Result: &nex.TaskResult{Lease: nex.TaskLease{
		ParentLease: &nex.ParentLeaseRef{AncestorWorkers: []string{"worker"}, AncestorWitnesses: []string{"witness"}},
		Envelope:    &nex.AttenuatedEnvelope{PathPrefixes: []string{"src"}, ParentPathPrefixes: []string{"repo"}},
	}}}
	assertCloneIsolated(t, original, CloneTask, func(copy *TaskRecord) {
		copy.Result.Lease.ParentLease.AncestorWorkers[0] = "changed"
		copy.Result.Lease.ParentLease.AncestorWitnesses[0] = "changed"
		copy.Result.Lease.Envelope.PathPrefixes[0] = "changed"
		copy.Result.Lease.Envelope.ParentPathPrefixes[0] = "changed"
	})
}

func TestCloneAccordOutcomeDetachesBindingAuthorityAndPolicy(t *testing.T) {
	t.Run("protocol", func(t *testing.T) {
		original := &AccordOutcome{WinningBinding: &nex.OptionBinding{
			Kind: nex.BindingProtocolSpecV3,
			ProtocolSpecV3: &nex.ProtocolSpecV3{
				Version:      nex.ProtocolVersionV3,
				ProtocolID:   "proto-1",
				Participants: []nex.Public{{Signing: []byte{1}, Encryption: []byte{2}}},
				Stages: []nex.StageSpec{{
					ID:             "exec",
					AllowedWorkers: []string{"worker"},
				}},
			},
		}}
		assertCloneIsolated(t, original, CloneAccordOutcome, func(copy *AccordOutcome) {
			copy.WinningBinding.ProtocolSpecV3.Participants[0].Signing[0] = 3
			copy.WinningBinding.ProtocolSpecV3.Participants[0].Encryption[0] = 4
			copy.WinningBinding.ProtocolSpecV3.Stages[0].AllowedWorkers[0] = "other"
		})
	})
	t.Run("task", func(t *testing.T) {
		original := &AccordOutcome{WinningBinding: &nex.OptionBinding{
			Kind: nex.BindingTaskSpec,
			TaskSpec: &nex.TaskSpec{
				Authority:           nex.Public{Signing: []byte{1}, Encryption: []byte{2}},
				PlannedDependencies: []nex.PlannedDependency{{TaskID: "upstream"}},
			},
		}}
		assertCloneIsolated(t, original, CloneAccordOutcome, func(copy *AccordOutcome) {
			copy.WinningBinding.TaskSpec.Authority.Signing[0] = 3
			copy.WinningBinding.TaskSpec.Authority.Encryption[0] = 4
			copy.WinningBinding.TaskSpec.PlannedDependencies[0].TaskID = "changed"
		})
	})
}

func TestCloneSwarmLineagePtrDetachesInheritedAuthority(t *testing.T) {
	original := &SwarmLineage{
		AncestorTasks:    []TaskRef{{SwarmID: "parent", TaskName: "task"}},
		LineageConvIDs:   []string{"parent-conversation"},
		ParentLease:      &nex.ParentLeaseRef{AncestorWorkers: []string{"worker"}, AncestorWitnesses: []string{"witness"}},
		SubLeaseEnvelope: &nex.AttenuatedEnvelope{PathPrefixes: []string{"src"}, ParentPathPrefixes: []string{"repo"}},
	}
	assertCloneIsolated(t, original, CloneSwarmLineagePtr, func(copy *SwarmLineage) {
		copy.AncestorTasks[0].TaskName = "changed"
		copy.LineageConvIDs[0] = "changed"
		copy.ParentLease.AncestorWorkers[0] = "changed"
		copy.ParentLease.AncestorWitnesses[0] = "changed"
		copy.SubLeaseEnvelope.PathPrefixes[0] = "changed"
		copy.SubLeaseEnvelope.ParentPathPrefixes[0] = "changed"
	})
	if CloneSwarmLineagePtr(nil) != nil {
		t.Fatal("nil lineage must remain nil")
	}
}

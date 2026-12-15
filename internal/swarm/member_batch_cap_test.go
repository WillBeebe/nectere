package swarm

import (
	"context"
	"strings"
	"testing"
)

func TestSpawnBatchAndMixed_EnforcesMaxBatchSpawnMembers(t *testing.T) {
	if MaxBatchSpawnMembers < 1001 {
		t.Fatalf("MaxBatchSpawnMembers = %d, want >= 1001", MaxBatchSpawnMembers)
	}
	m := &Manager{}
	_, err := m.SpawnMemberBatch(context.Background(), SpawnMemberBatchRequest{
		SwarmID:      "swm-missing",
		CallerConvID: "conv-coord",
		Name:         "w",
		N:            MaxBatchSpawnMembers + 1,
		Brief:        "test",
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("SpawnMembersBatch(%d) err = %v, want exceeds max error", MaxBatchSpawnMembers+1, err)
	}
	// 1001 must pass the batch cap gate (and fail later on missing swarm, not cap).
	_, err = m.SpawnMemberBatch(context.Background(), SpawnMemberBatchRequest{
		SwarmID:      "swm-missing",
		CallerConvID: "conv-coord",
		Name:         "w",
		N:            1001,
		Brief:        "test",
	})
	if err == nil || strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("SpawnMembersBatch(1001) err = %v, should pass cap gate", err)
	}
	over := make([]SpawnMemberRequest, MaxBatchSpawnMembers+1)
	_, err = m.SpawnMembersMixed(context.Background(), SpawnMembersMixedRequest{
		SwarmID:      "swm-missing",
		CallerConvID: "conv-coord",
		Members:      over,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("SpawnMembersMixed(%d) err = %v, want exceeds max error", MaxBatchSpawnMembers+1, err)
	}
}

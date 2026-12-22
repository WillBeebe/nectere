package lifecycle

import (
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestAppendAttentionInPlaceCompactionClearsTail(t *testing.T) {
	var a Aggregate
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	const total = MaxAttentionEvents + 60
	for i := 0; i < total; i++ {
		a.AppendAttention(model.AttentionEvent{
			ID:        fmt.Sprintf("ev-%03d", i),
			Timestamp: now.Add(time.Duration(i) * time.Second),
			Kind:      "wake",
			Summary:   fmt.Sprintf("summary-%d", i),
			Pending:   i%2 == 0,
		})
	}
	if len(a.attention) != MaxAttentionEvents {
		t.Fatalf("len(attention) = %d, want %d", len(a.attention), MaxAttentionEvents)
	}
	wantFirst := fmt.Sprintf("ev-%03d", total-MaxAttentionEvents)
	wantLast := fmt.Sprintf("ev-%03d", total-1)
	if a.attention[0].ID != wantFirst || a.attention[MaxAttentionEvents-1].ID != wantLast {
		t.Fatalf("unexpected window: first=%s (want %s) last=%s (want %s)", a.attention[0].ID, wantFirst, a.attention[MaxAttentionEvents-1].ID, wantLast)
	}
	// Backing array capacity must stay bounded (no unbounded slice-head pinning).
	if cap(a.attention) > MaxAttentionEvents*2 {
		t.Fatalf("backing array grew unbounded: cap=%d len=%d", cap(a.attention), len(a.attention))
	}
	// Verify tail past len is zeroed so evicted strings/slices are GC-eligible.
	full := a.attention[:cap(a.attention)]
	for i := MaxAttentionEvents; i < len(full); i++ {
		if full[i].ID != "" || full[i].Summary != "" {
			t.Fatalf("expected cleared tail at index %d, got %+v", i, full[i])
		}
	}
}

func TestSnapshotSlabAndClaimReadOnlyAndReworkQueries(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	var a Aggregate
	a.Restore(&model.SwarmSnapshot{
		SwarmID:   "swm-life",
		Status:    model.SwarmStatusActive,
		TaskOrder: []string{"t_ro", "t_rework"},
		Members: map[string]*model.MemberRecord{
			"w1": {Name: "w1", Role: model.RoleWorker, ConversationID: "conv-1", PublicID: "pub-1", State: model.MemberStateWaiting, CreatedAt: now},
		},
		Tasks: map[string]*model.TaskRecord{
			"t_ro":     {Name: "t_ro", ReadOnly: true, Status: model.TaskStatusActive, Assignee: "w1", Generation: 1, UpdatedAt: now},
			"t_rework": {Name: "t_rework", ReadOnly: false, Status: model.TaskStatusActive, Assignee: "w1", Generation: 2, UpdatedAt: now},
		},
		Attention: []model.AttentionEvent{
			{ID: "a1", Pending: true},
			{ID: "a2", Pending: false},
		},
	})

	if got := a.PendingAttentionCount(); got != 1 {
		t.Fatalf("PendingAttentionCount = %d, want 1", got)
	}

	mem := a.Member("w1")
	task := a.Task("t_ro")
	updated, err := a.RecordClaimActivity(ObserveEnrollment(mem), "t_ro", VersionOf(task), now.Add(time.Second))
	if err != nil {
		t.Fatalf("RecordClaimActivity: %v", err)
	}
	if !updated.HasLeasedTask || !updated.LastTaskReadOnly {
		t.Fatalf("expected HasLeasedTask=true LastTaskReadOnly=true, got %+v", updated)
	}
	if !a.MemberPriorTaskWasReadOnly("w1") {
		t.Fatal("expected MemberPriorTaskWasReadOnly(w1) == true")
	}
	if !a.IsReworkTaskForMember("w1", "t_rework") {
		t.Fatal("expected IsReworkTaskForMember(w1, t_rework) == true")
	}

	snap := a.Snapshot()
	if snap == nil || snap.Members["w1"] == nil || snap.Tasks["t_ro"] == nil {
		t.Fatalf("unexpected Snapshot: %+v", snap)
	}
	snap.Members["w1"].Brief = "mutated"
	if a.Member("w1").Brief == "mutated" {
		t.Fatal("Snapshot mutated aggregate state")
	}
}

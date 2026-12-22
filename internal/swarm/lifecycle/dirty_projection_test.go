package lifecycle

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

func dirtyProjectionFixture(size int) *Aggregate {
	st := &model.SwarmSnapshot{SwarmID: "projection", Members: make(map[string]*model.MemberRecord), Tasks: make(map[string]*model.TaskRecord), Accords: make(map[string]*model.AccordRecord), Attention: []model.AttentionEvent{{ID: "attention", Questions: []model.AttentionQuestion{{Question: "pending"}}}}}
	for i := range size {
		name := fmt.Sprintf("record-%d", i)
		st.Members[name] = &model.MemberRecord{Name: name, Brief: "context", Subscriptions: []string{"board", "task:one"}}
		st.Tasks[name] = &model.TaskRecord{Name: name, OwnedPaths: []string{"one", "two"}, PriorTaskIDs: []string{"older"}, RequiredWitnesses: []string{"witness"}}
		st.TaskOrder = append(st.TaskOrder, name)
	}
	a := new(Aggregate)
	a.Restore(st)
	return a
}
func TestDirtySnapshotOwnsSelectedRowsAndFullHeader(t *testing.T) {
	a := dirtyProjectionFixture(3)
	d := state.SwarmDirtySet{Meta: true}
	d.MarkTask("record-0")
	d.MarkMemberCursor("record-1")
	d.MarkDeletedMember("record-2")
	projected := a.DirtySnapshot(d)
	if len(projected.Tasks) != 1 || len(projected.Members) != 1 || len(projected.TaskOrder) != 3 || len(projected.Attention) != 1 {
		t.Fatalf("wrong projection selection: %+v", projected)
	}
	if projected.Members["record-1"].Brief != "context" {
		t.Fatal("cursor fallback omitted complete member record")
	}
	projected.Tasks["record-0"].OwnedPaths[0] = "mutated"
	projected.Members["record-1"].Subscriptions[0] = "mutated"
	projected.Attention[0].Questions[0].Question = "mutated"
	projected.TaskOrder[0] = "mutated"
	if a.Task("record-0").OwnedPaths[0] != "one" || a.Member("record-1").Subscriptions[0] != "board" || a.Attention()[0].Questions[0].Question != "pending" || a.TaskOrder()[0] != "record-0" {
		t.Fatal("dirty projection aliases owner")
	}
	if !reflect.DeepEqual(a.DirtySnapshot(state.SwarmDirtySet{All: true}), a.Snapshot()) {
		t.Fatal("full dirty snapshot changed full-state semantics")
	}
	d.Meta = false
	rowOnly := a.DirtySnapshot(d)
	if rowOnly.TaskOrder != nil || rowOnly.Attention != nil || rowOnly.SwarmID != "projection" {
		t.Fatal("row-only projection copied unrelated metadata")
	}
}

var dirtyProjectionSink *model.SwarmSnapshot

func BenchmarkDirtyProjection(b *testing.B) {
	a := dirtyProjectionFixture(1000)
	d := state.SwarmDirtySet{Meta: true}
	d.MarkTask("record-0")
	d.MarkMemberCursor("record-1")
	for _, mode := range []string{"Full", "Selected"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if mode == "Full" {
					dirtyProjectionSink = a.Snapshot()
				} else {
					dirtyProjectionSink = a.DirtySnapshot(d)
				}
			}
		})
	}
}

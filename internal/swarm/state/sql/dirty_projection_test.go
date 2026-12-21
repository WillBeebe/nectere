package sqlstore

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSelectiveDirtyProjectionMatchesFullSnapshotRowSemantics(t *testing.T) {
	makeStore := func() *Store {
		b, err := backend.NewSQLiteFileBackend(t.TempDir(), "sqlite", "", make([]byte, 32))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Close() })
		return New(b, "projection", 0, "")
	}
	fullStore, selectedStore := makeStore(), makeStore()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	source := &model.SwarmSnapshot{SwarmID: "projection", Status: model.SwarmStatusActive, UpdatedAt: now,
		Members: map[string]*model.MemberRecord{"keep": {Name: "keep", Brief: "must survive"}, "cursor": {Name: "cursor", Brief: "existing complete row"}, "delete": {Name: "delete"}},
		Tasks:   map[string]*model.TaskRecord{"keep": {Name: "keep", Purpose: "must survive"}, "change": {Name: "change", Purpose: "old"}, "delete": {Name: "delete"}}, TaskOrder: []string{"keep", "change", "delete"},
		Accords: map[string]*model.AccordRecord{"keep": {GateID: "keep", Phase: nex.AccordPhaseOpen}, "change": {GateID: "change", Phase: nex.AccordPhaseOpen}}, AccordOrder: []string{"keep", "change"},
	}
	for _, store := range []*Store{fullStore, selectedStore} {
		if err := store.SaveSnapshot(source); err != nil {
			t.Fatal(err)
		}
	}
	source.Tasks["change"].Purpose = "changed"
	delete(source.Tasks, "delete")
	source.TaskOrder = []string{"keep", "change"}
	source.Members["cursor"].LastReadSeq = 11
	source.Members["cursor"].LastSeenPromptSeq = 12
	source.Members["missing"] = &model.MemberRecord{Name: "missing", Brief: "complete cursor upsert fallback", LastReadSeq: 5, Subscriptions: []string{"task:keep"}}
	delete(source.Members, "delete")
	source.Accords["change"].Purpose = "changed accord"
	source.UpdatedAt = now.Add(time.Second)
	source.Attention = []model.AttentionEvent{{ID: "attention", Kind: "system"}}
	var aggregate lifecycle.Aggregate
	aggregate.Restore(source)
	dirty := state.SwarmDirtySet{Meta: true}
	dirty.MarkTask("change")
	dirty.MarkDeletedTask("delete")
	dirty.MarkMemberCursor("cursor")
	dirty.MarkMemberCursor("missing")
	dirty.MarkDeletedMember("delete")
	dirty.MarkAccord("change")
	if err := fullStore.SaveDirty(aggregate.Snapshot(), dirty); err != nil {
		t.Fatal(err)
	}
	if err := selectedStore.SaveDirty(aggregate.DirtySnapshot(dirty), dirty); err != nil {
		t.Fatal(err)
	}
	full, err := fullStore.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	selected, err := selectedStore.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(full, selected) {
		t.Fatalf("selected SQL projection differs from full input\nfull=%+v\nselected=%+v", full, selected)
	}
	if selected.Members["missing"].Brief != "complete cursor upsert fallback" || selected.Tasks["keep"].Purpose != "must survive" || selected.Members["cursor"].LastReadSeq != 11 {
		t.Fatal("partial projection lost untouched row or cursor fallback")
	}
}

package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/state/flatfile"
)

type selectedProjectionCapture struct {
	SwarmStateStore
	snapshot *SwarmSnapshot
}

func (s *selectedProjectionCapture) SupportsSelectiveDirtySnapshot() bool { return true }
func (s *selectedProjectionCapture) SaveDirty(snapshot *SwarmSnapshot, _ SwarmDirtySet) error {
	s.snapshot = snapshot
	return nil
}

func TestDirtyProjectionFlushUsesStoreCapability(t *testing.T) {
	fixture := func(store SwarmStateStore) *liveSwarm {
		ls := &liveSwarm{stateStore: store}
		ls.aggregate.Restore(&SwarmSnapshot{SwarmID: "projection", Status: SwarmStatusActive,
			Members: map[string]*MemberRecord{"keep": {Name: "keep", Brief: "untouched"}, "change": {Name: "change", Brief: "changed"}},
			Tasks:   map[string]*TaskRecord{"keep": {Name: "keep", Purpose: "untouched task"}}, TaskOrder: []string{"keep"},
		})
		ls.dirtySet.MarkMember("change")
		return ls
	}

	selected := new(selectedProjectionCapture)
	ls := fixture(selected)
	if err := ls.flushDirtyLocked(); err != nil {
		t.Fatal(err)
	}
	if len(selected.snapshot.Members) != 1 || selected.snapshot.Members["change"] == nil || selected.snapshot.Tasks != nil {
		t.Fatalf("selected adapter received unrelated records: %+v", selected.snapshot)
	}
	// An empty dirty set requests full replacement, even from a selected-row store.
	if err := ls.flushDirtyLocked(); err != nil {
		t.Fatal(err)
	}
	if len(selected.snapshot.Members) != 2 || len(selected.snapshot.Tasks) != 1 {
		t.Fatal("full replacement lost records")
	}

	wholeFile := flatfile.New(t.TempDir())
	ls = fixture(wholeFile)
	if err := ls.flushDirtyLocked(); err != nil {
		t.Fatal(err)
	}
	restored, err := wholeFile.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if restored.Members["keep"] == nil || restored.Members["keep"].Brief != "untouched" || restored.Tasks["keep"] == nil || restored.Tasks["keep"].Purpose != "untouched task" {
		t.Fatal("selected dirty flush truncated whole-file snapshot")
	}
}

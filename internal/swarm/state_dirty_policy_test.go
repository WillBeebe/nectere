package swarm

import "testing"

func TestDirtySnapshotChoice(t *testing.T) {
	// Include the two contradictory inputs (opted in without a writer).
	for _, tc := range []struct {
		notes []uint16
		want  string
	}{
		{[]uint16{1, 3, 5}, "full"},
		{[]uint16{1, 3, 12}, "full"},
		{[]uint16{1, 10, 5}, "full"},
		{[]uint16{1, 10, 12}, "full"},
		{[]uint16{8, 3, 5}, "full"},
		{[]uint16{8, 3, 12}, "full"},
		{[]uint16{8, 10, 5}, "rows"},
		{[]uint16{8, 10, 12}, "full"},
	} {
		if got, err := DirtySnapshotChoice(tc.notes); err != nil || got != tc.want {
			t.Errorf("DirtySnapshotChoice(%v) = %q, %v, want %q", tc.notes, got, err, tc.want)
		}
	}
}

func TestDirtySnapshotChoiceAllocations(t *testing.T) {
	if n := testing.AllocsPerRun(100, func() {
		if choice, err := DirtySnapshotChoice([]uint16{8, 10, 5}); err != nil || choice != "rows" {
			t.Fatalf("unexpected decision %q, %v", choice, err)
		}
	}); n != 0 {
		t.Fatalf("snapshot choice allocated %g times per flush", n)
	}
}

type dirtyProjectionProbe struct {
	SwarmStateStore
	enabled bool
	calls   int
}

func (s *dirtyProjectionProbe) SupportsSelectiveDirtySnapshot() bool {
	s.calls++
	return s.enabled
}

func TestDirtySnapshotChecksCapabilityOnce(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		enabled, all, wantRows bool
	}{
		{"partial request supported", true, false, true},
		{"partial request declined", false, false, false},
		{"full request declined", false, true, false},
		{"full request supported", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ls := new(liveSwarm)
			ls.aggregate.Restore(&SwarmSnapshot{
				SwarmID: "projection", Status: SwarmStatusActive,
				Members: map[string]*MemberRecord{"changed": {Name: "changed"}, "other": {Name: "other"}},
				Tasks:   map[string]*TaskRecord{"untouched": {Name: "untouched"}},
			})
			store := &dirtyProjectionProbe{enabled: tc.enabled}
			dirty := SwarmDirtySet{All: tc.all}
			dirty.MarkMember("changed")
			got := ls.dirtySnapshotLocked(store, dirty)
			if store.calls != 1 {
				t.Fatalf("capability checked %d times, want 1", store.calls)
			}
			if got == nil || got.Members["changed"] == nil {
				t.Fatalf("missing changed record in %+v", got)
			}
			if tc.wantRows {
				if len(got.Members) != 1 || got.Tasks != nil {
					t.Fatalf("expected selected rows only, got %+v", got)
				}
			} else if got.Status != SwarmStatusActive || got.Members["other"] == nil || got.Tasks["untouched"] == nil {
				t.Fatalf("expected full projection, got %+v", got)
			}
		})
	}
}

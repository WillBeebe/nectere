package experience

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestRepairGrades(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir)
	at := time.Unix(15, 0)
	id := func(i int) string { return fmt.Sprintf("task-%d", i) }
	for i := 0; i < 12; i++ {
		if _, err := s.Assign(id(i), at, 24, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.RepairGrades(id(10), "ordinary"); err == nil {
		t.Fatal("partial prior wave")
	}
	if _, err := s.RepairGrades("unassigned", "ordinary"); err == nil {
		t.Fatal("unknown root")
	}
	if err := os.WriteFile(filepath.Join(dir, "repair-seed.json"), []byte(`{"ordinary":[true],"guarded":[false]}`), 0600); err != nil {
		t.Fatal(err)
	}
	for i := 11; i >= 0; i-- {
		out := Outcome{Finished: at.Add(time.Second), Tasks: 1, Completed: true, FirstPass: 1, RepairLane: "ordinary"}
		switch i {
		case 2:
			out.RepairLane = "guarded"
		case 4:
			out.FirstPass = 0
			out.Reworks = 2
		case 6:
			out.InfraRetries = 1
			out.FirstPass = 0
		case 8:
			out.Completed = false
			out.FirstPass = 0
		}
		if err := s.Record(id(i), id(i), out); err != nil {
			t.Fatal(err)
		}
	}
	// Reverse completion order and early partner settlement cannot leak
	// an answer. Only roots 0 and 4 qualify for the ordinary second wave.
	for _, tc := range []struct {
		root int
		lane string
		want []bool
	}{
		{9, "ordinary", []bool{true}},
		{10, "ordinary", []bool{true, false, true}},
		{11, "ordinary", []bool{true, false, true}},
		{11, "guarded", []bool{false, false}},
	} {
		got, err := NewStore(dir).RepairGrades(id(tc.root), tc.lane)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatal(tc, got, err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "repair-seed.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RepairGrades(id(0), "ordinary"); err == nil {
		t.Fatal("malformed seed")
	}
}

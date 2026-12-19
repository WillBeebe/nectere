package recall

import (
	"strings"
	"testing"
)

func TestSequence(t *testing.T) {
	var b Bank
	var s Session
	r := s.Turn(&b, "My passport is in the green backpack and Sam has the green backpack. Sam is at the station.", 1)
	if r.Op != "save" || len(b.Log) != 3 {
		t.Fatal(r, b)
	}
	if r = s.Turn(&b, "Who has my passport?", 2); r.Op != "who" || len(r.Evidence) != 2 || r.Evidence[1].Object != "Sam" {
		t.Fatal(r)
	}
	if r = s.Turn(&b, "Where is my passport?", 3); len(r.Evidence) != 3 || !strings.Contains(r.Answer, "station") {
		t.Fatal(r)
	}
	s.Turn(&b, "Undo that.", 4)
	if len(b.Log) != 0 {
		t.Fatal(b.Log)
	}
	s.Turn(&b, "My passport is in the green backpack and I think Sam has the green backpack.", 5)
	if len(b.Log) != 0 {
		t.Fatal("partial write", b.Log)
	}
	s.Turn(&b, "The wallet is in the bag and the bag is in the wallet.", 6)
	if len(b.Log) != 0 {
		t.Fatal("cycle", b.Log)
	}
}
func TestKinshipTransfer(t *testing.T) {
	var d dialogue
	d.turn(t, "Sam is my brother.", "save")
	d.turn(t, "My passport is in the green backpack.", "save")
	d.turn(t, "I gave the green backpack to my brother.", "save")
	got := d.turn(t, "Who has my passport?", "who")
	if len(got.Evidence) != 2 || got.Evidence[1].Object != "Sam" {
		t.Fatal(got)
	}
}

package recall

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
)

// In these scenarios only save changes the durable history. Session focus
// is free to change on read-only turns.
type dialogue struct {
	Bank
	Session
}

func (d *dialogue) turn(t *testing.T, text, op string) Result {
	t.Helper()
	before := d.Clone()
	got := d.Turn(&d.Bank, text, int64(d.Next+1))
	if got.Op != op {
		t.Fatalf("%q gave %+v, want %s", text, got, op)
	}
	if op == "save" {
		if len(d.Log) != len(before.Log)+1 || !slices.Equal(d.Log[:len(before.Log)], before.Log) ||
			!slices.Equal(got.Evidence, d.Log[len(before.Log):]) {
			t.Fatalf("%q failed to append exactly the reported fact: %+v %+v", text, got, d.Log)
		}
	} else if before.Next != d.Next || !slices.Equal(before.Log, d.Log) {
		t.Fatalf("%q changed durable memory: %+v -> %+v", text, before, d.Bank)
	}
	return got
}

func evidence(t *testing.T, r Result, want ...Fact) {
	t.Helper()
	if !slices.Equal(r.Evidence, want) {
		t.Errorf("%s cited %v, want %v", r.Answer, r.Evidence, want)
	}
}

func TestMovingContainer(t *testing.T) {
	var d dialogue
	keys := d.turn(t, "My keys are in the blue bag.", "save").Evidence[0]
	car := d.turn(t, "I left the blue bag in the car.", "save").Evidence[0]
	evidence(t, d.turn(t, "Where are my keys?", "where"), keys, car)
	sim := d.turn(t, "If I moved the blue bag to the office, where would my keys be?", "imagine")
	if len(sim.Evidence) != 2 || sim.Evidence[0] != keys || sim.Evidence[1].Subject != "blue bag" ||
		sim.Evidence[1].Object != "office" || !strings.Contains(strings.ToLower(sim.Answer), "office") {
		t.Fatalf("hypothetical did not move the container: %+v", sim)
	}
	evidence(t, d.turn(t, "Where are they now?", "where"), keys, car)
	garage := d.turn(t, "I moved the blue bag to the garage.", "save").Evidence[0]
	evidence(t, d.turn(t, "Where did I put my keys?", "where"), keys, garage)
	laundry := d.turn(t, "Actually, the blue bag is in the laundry room.", "save").Evidence[0]
	history := d.turn(t, "Where was the blue bag before?", "history")
	evidence(t, history, laundry, garage, car)
	if strings.Contains(strings.ToLower(history.Answer), "office") {
		t.Fatalf("hypothetical in history: %s", history.Answer)
	}
}

func TestShortCorrection(t *testing.T) {
	var d dialogue
	keys := d.turn(t, "My keys are in the blue bag.", "save").Evidence[0]
	d.turn(t, "I gave the blue bag to Maya.", "save")
	porch := d.turn(t, "Actually the bag is on the porch.", "save").Evidence[0]
	if porch.Subject != "blue bag" || porch.Object != "porch" || len(d.Current()) != 2 {
		t.Fatalf("correction created a second bag: %+v", d.Current())
	}
	evidence(t, d.turn(t, "Where are my keys?", "where"), keys, porch)
}

func TestAmbiguousBag(t *testing.T) {
	var d dialogue
	porch := d.turn(t, "The blue bag is on the porch.", "save").Evidence[0]
	d.turn(t, "The red bag is in the car.", "save")
	d.turn(t, "Where is the bag?", "clarify")
	d.turn(t, "Actually the bag is in the kitchen.", "clarify")
	evidence(t, d.turn(t, "Where is the blue bag?", "where"), porch)
}

func TestRelationshipAndCustody(t *testing.T) {
	var d dialogue
	mine := d.turn(t, "My sister is Maya.", "save").Evidence[0]
	evidence(t, d.turn(t, "Who is my sister?", "who"), mine)
	bens := d.turn(t, "Maya is Ben's sister.", "save").Evidence[0]
	evidence(t, d.turn(t, "Who's Ben’s sister?", "who"), bens)
	keys := d.turn(t, "My keys are in the blue bag.", "save").Evidence[0]
	held := d.turn(t, "I gave the blue bag to Maya.", "save").Evidence[0]
	evidence(t, d.turn(t, "Who has my keys?", "who"), keys, held)
	about := d.turn(t, "What do you know about Maya?", "what")
	if len(about.Evidence) != 3 || !slices.Contains(about.Evidence, mine) ||
		!slices.Contains(about.Evidence, bens) || !slices.Contains(about.Evidence, held) {
		t.Fatalf("summary missed a relationship or custody: %+v", about)
	}
	plan := d.turn(t, "Maya will give the blue bag to Ben tomorrow.", "save")
	if !strings.Contains(strings.ToLower(plan.Answer), "tomorrow") {
		t.Errorf("missing date in plan answer: %s", plan.Answer)
	}
	// A fresh conversation must be able to recover the date.
	data, err := json.Marshal(d.Bank)
	if err != nil {
		t.Fatal(err)
	}
	var fresh dialogue
	if err := json.Unmarshal(data, &fresh.Bank); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ToLower(fresh.turn(t, "What do you know about Maya?", "what").Answer), "tomorrow") {
		t.Error("plan date disappeared after restore")
	}
	evidence(t, fresh.turn(t, "Who has my keys?", "who"), keys, held)
	evidence(t, fresh.turn(t, "What is in the blue bag?", "what"), keys)
	evidence(t, fresh.turn(t, "What does Maya have?", "what"), held)
	evidence(t, fresh.turn(t, "What does Ben have?", "unknown"))
}

func TestUncertainAndStaleConfirmation(t *testing.T) {
	var d dialogue
	car := d.turn(t, "The blue bag is in the car.", "save").Evidence[0]
	d.turn(t, "I think the blue bag is under the stairs.", "confirm")
	d.turn(t, "No.", "cancel")
	evidence(t, d.turn(t, "Where is the blue bag?", "where"), car)
	d.turn(t, "I think the blue bag is under the stairs.", "confirm")
	next := d.turn(t, "Yes.", "save").Evidence[0]
	if next.Object != "stairs" || next.Verb != "under" {
		t.Fatalf("incorrect confirmation: %+v", next)
	}
	d.turn(t, "I think the blue bag is on the table.", "confirm")
	var other Session
	if out := other.Turn(&d.Bank, "The blue bag is in the garage.", 4); out.Op != "save" {
		t.Fatal(out)
	}
	d.turn(t, "Yes.", "clarify")
	evidence(t, d.turn(t, "Where is the blue bag?", "where"), d.Log[len(d.Log)-1])
}

func TestPeerRevisionCannotOverrideAnotherSource(t *testing.T) {
	var d dialogue
	first := Edge{Subject: "bag", Verb: "in", Object: "car"}
	revised := Edge{Subject: "bag", Verb: "on", Object: "porch"}
	reject := func(from, proof string, e Edge) {
		t.Helper()
		before := d.Clone()
		if _, err := d.Learn(e, from, proof, 10); err == nil || d.Next != before.Next || !slices.Equal(before.Log, d.Log) {
			t.Fatalf("accepted or mutated memory on conflicting lesson from %q: %+v", from, d.Bank)
		}
	}
	reject("Alice", "", first)
	initial, err := d.Learn(first, "Alice", "receipt-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := d.Learn(revised, "Alice", "receipt-b", 2)
	if err != nil || updated.From != "Alice" || updated.Proof != "receipt-b" || updated.Edge != revised || updated.ID == initial.ID {
		t.Fatalf("same peer revision: %+v %v", updated, err)
	}
	reject("Bob", "receipt-c", first)
	evidence(t, d.turn(t, "Where is the bag?", "where"), updated)
	evidence(t, d.turn(t, "Where was the bag before?", "history"), updated, initial)
	d.turn(t, "The bag is in the kitchen.", "confirm")
	local := d.turn(t, "Yes.", "save").Evidence[0]
	if local.From != "" || local.Object != "kitchen" {
		t.Fatalf("bad local override: %+v", local)
	}
	reject("Alice", "receipt-d", first)
	evidence(t, d.turn(t, "Where is the bag?", "where"), local)
}

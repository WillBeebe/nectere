package recall

import (
	"strings"
	"testing"
)

func TestSpokenTopicAndLocation(t *testing.T) {
	for _, tc := range []struct{ intro, prompt, reply, question, place string }{
		{"Okay, and these are my keys.", "Where are the keys?", "And in the green bag.", "So where are they?", "green bag"},
		{"These are the keys.", "Where are the keys?", "In the green bag.", "Where are my keys?", "green bag"},
		{"those are my keys", "Where are the keys?", "They are in the red box.", "Where are they?", "red box"},
		{"This is my wallet.", "Where is the wallet?", "On the desk.", "Where is my wallet?", "desk"},
	} {
		var s SpokenSession
		var b Bank
		if r := s.Turn(&b, tc.intro, 1); r.Op != "clarify" || r.Answer != tc.prompt || len(b.Log) != 0 {
			t.Fatalf("%q: %+v, %+v", tc.intro, r, b)
		}
		if r := s.Turn(&b, tc.reply, 2); r.Op != "save" || len(b.Log) != 1 {
			t.Fatalf("%q: %+v, %+v", tc.reply, r, b)
		}
		if r := s.Turn(&b, tc.question, 3); r.Op != "where" || !strings.Contains(r.Answer, tc.place) {
			t.Fatalf("%q: %+v", tc.question, r)
		}
	}
}

func TestSpokenLeadKeepsTheSameFact(t *testing.T) {
	for _, prefix := range []string{"And ", "AND, ", "and then ", "So, ", "Okay, and ", "And, um, "} {
		var s SpokenSession
		var b Bank
		text := prefix + "green keys are in the bag."
		r := s.Turn(&b, text, 1)
		want := Edge{Subject: "green keys", Verb: "in", Object: "bag"}
		if r.Op != "save" || len(b.Log) != 1 || b.Log[0].Edge != want {
			t.Fatalf("%q: %+v, %+v", text, r, b)
		}
		if q := s.Turn(&b, "And where are my keys?", 2); q.Op != "where" || q.Answer != "The green keys are in the bag." {
			t.Fatalf("%q: %+v", text, q)
		}
	}
}

func TestSpokenLeadRetainsClauseBoundaries(t *testing.T) {
	var s SpokenSession
	var b Bank
	r := s.Turn(&b, "And my passport is in the bag and Sam has the bag.", 1)
	if r.Op != "save" || len(b.Log) != 2 || b.Log[1].Object != "Sam" {
		t.Fatal(r, b)
	}
	if r = s.Turn(&b, "And undo that.", 2); r.Op != "clarify" || len(b.Log) != 2 {
		t.Fatal(r, b)
	}
	if r = s.Turn(&b, "Undo that.", 3); r.Op != "undo" || len(b.Log) != 0 {
		t.Fatal(r, b)
	}
}

func TestSpokenLeadIsNotAuthority(t *testing.T) {
	for _, text := range []string{
		"And green keys are in the bag?", "And are the green keys in the bag?",
		"And green keys aren't in the bag.", "And no green keys are in the bag.",
		"The keys are in no bag.", "Nobody put the ticket on the table.", "Nothing is on the desk.",
		"And if the keys are in the bag.", "And suppose the keys are in the bag.",
		"And red and green keys are in the bag.", "And the keys are in the bag or the box.",
		"And the keys are in the bag and the bag is not in the car.",
	} {
		var s SpokenSession
		var b Bank
		r := s.Turn(&b, text, 1)
		if r.Op != "clarify" || r.Answer == "" || len(b.Log) != 0 || s.pending != nil {
			t.Errorf("%q: %+v, %+v", text, r, b)
		}
	}
	var s SpokenSession
	var b Bank
	for i, tc := range []struct{ text, op string }{
		{"And I think green keys are in the bag.", "confirm"},
		{"And yes.", "clarify"},
		{"No.", "cancel"},
	} {
		if r := s.Turn(&b, tc.text, int64(i)); r.Op != tc.op || len(b.Log) != 0 {
			t.Fatalf("%q: %+v, %+v", tc.text, r, b)
		}
	}
	if r := s.Turn(&b, "No, actually the keys are in the bag.", 4); r.Op != "save" || len(b.Log) != 1 || b.Log[0].Subject != "keys" {
		t.Fatal(r, b)
	}
}

func TestSpokenTopicDoesNotInventEvidence(t *testing.T) {
	for _, reply := range []string{"In the green bag?", "Maybe in the bag.", "Not in the bag.", "In the bag or the box", "I don't know", "yes"} {
		var s SpokenSession
		var b Bank
		s.Turn(&b, "These are the keys.", 1)
		s.Turn(&b, reply, 2)
		s.Turn(&b, "in the green bag", 3)
		if len(b.Log) != 0 {
			t.Errorf("%q created evidence: %+v", reply, b)
		}
	}
}

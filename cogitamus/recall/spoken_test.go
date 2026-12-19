package recall

import (
	"strings"
	"testing"
)

func TestSpokenTopicAndLocation(t *testing.T) {
	for _, tc := range []struct{ intro, prompt, reply, question, place string }{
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

package meaning

import (
	"github.com/WillBeebe/nectere/v2/cogitamus/meaning/internal/rules"
	"testing"
)

type sample struct{ transcript, op, subject, object, extra, day string }

// New names, objects and constructions. Scoring requires all slots including
// explicit time. The final set probes limits outside the supported grammar.
var evaluation = []sample{
	{"Actually, my climbing harness is now under the oak bench.", "locate", "climbing harness", "oak bench", "under", ""},
	{"On Thursday, Lina left the medal beside the old radio.", "locate", "medal", "old radio", "beside", "On Thursday"},
	{"I put a compass inside the lining of the jacket.", "locate", "compass", "lining of the jacket", "inside", ""},
	{"The rescue kit is still by my bed.", "locate", "rescue kit", "bed", "by", ""},
	{"The invoice was inside of the striped pouch yesterday.", "locate", "invoice", "striped pouch", "inside", "yesterday"},
	{"Noah placed the carnet on the desk.", "locate", "carnet", "desk", "on", ""},
	{"They are with Anya now.", "has", "Anya", "They", "", ""},
	{"Yara is holding the atlas.", "has", "Yara", "atlas", "", ""},
	{"Milo left the ladder with Inez.", "has", "Inez", "ladder", "", ""},
	{"I handed Rosa a watch.", "give", "I", "watch", "Rosa", ""},
	{"I lent the charger to Noor last night.", "give", "I", "charger", "Noor", "last night"},
	{"Lina sent Jin my concert tickets.", "give", "Lina", "concert tickets", "Jin", ""},
	{"I’ll return the cello to Emile on Friday.", "plan", "I", "cello", "Emile", "on Friday"},
	{"Dani plans to hand the folder to Zoe.", "plan", "Dani", "folder", "Zoe", ""},
	{"Teresa will pass Kai the photo.", "plan", "Teresa", "photo", "Kai", ""},
	{"Remember that Imani is Li’s cousin.", "relation", "Imani", "Li", "cousin", ""},
	{"Carmen is the mother of Jo.", "relation", "Carmen", "Jo", "mother", ""},
	{"Where did Sven store the saddle?", "where", "saddle", "", "", ""},
	{"Where are my binoculars right now?", "where", "binoculars", "", "", ""},
	{"Tell me where the medicine is.", "where", "medicine", "", "", ""},
	{"Who is the father of Sabine?", "who", "Sabine", "", "father", ""},
	{"Who did Theo hand the camera to?", "who", "camera", "", "", ""},
	{"What is beside the stereo?", "what", "stereo", "", "", ""},
	{"What does Eve hold?", "what", "Eve", "", "", ""},
	{"Why are my skates in the garage?", "why", "skates", "", "", ""},
	{"Where were my gloves previously?", "history", "gloves", "", "", ""},
	{"Please delete the umbrella.", "forget", "umbrella", "", "", ""},
	{"Okay undo that.", "undo", "", "", "", ""},
	{"Yes, that's right.", "confirm", "", "", "", ""},
	{"No, that's wrong.", "deny", "", "", "", ""},
	{"The suitcase sits beneath the staircase.", "locate", "suitcase", "staircase", "under", ""},
	{"Could you remind me who has my umbrella?", "who", "umbrella", "", "", ""},
	{"Any idea where the dog leash went?", "where", "dog leash", "", "", ""},
	{"The bicycle belongs to Ren.", "has", "Ren", "bicycle", "", ""},
	{"Simon is due to return the guitar to Leo.", "plan", "Simon", "guitar", "Leo", ""},
	{"My aunt goes by Liz.", "relation", "Liz", "I", "aunt", ""},
}

func TestEvaluation(t *testing.T) {
	exact, correct, abstain := 0, 0, 0
	for _, q := range evaluation {
		f := Parse(q.transcript)
		if f.Op == "unknown" {
			abstain++
		}
		if f.Op == q.op {
			correct++
		}
		if f.Op == q.op && f.Subject == q.subject && f.Object == q.object && f.Extra == q.extra && f.Time == q.day {
			exact++
			continue
		}
		t.Logf("miss %s => %+v", q.transcript, f)
	}
	t.Logf("fingerprint %s intent %d/%d exact %d/%d abstain %d", Fingerprint(), correct, len(evaluation), exact, len(evaluation), abstain)
	if exact < 28 {
		t.Error("unexpected drop in complete frames")
	}
}

func TestExamples(t *testing.T) {
	cases := []sample{
		{"My keys are in the blue bag.", "locate", "keys", "blue bag", "in", ""},
		{"The blue bag is in my car.", "locate", "blue bag", "car", "in", ""},
		{"Where are my keys?", "where", "keys", "", "", ""},
		{"Who is my sister?", "who", "I", "", "sister", ""},
		{"Who is Ari's sister?", "who", "Ari", "", "sister", ""},
		{"Sam is Ben's brother", "relation", "Sam", "Ben", "brother", ""},
		{"I lent Sarah my spare keys.", "give", "I", "spare keys", "Sarah", ""},
		{"Ben has them", "has", "Ben", "them", "", ""},
		{"Sam will give the book to Ben tomorrow", "plan", "Sam", "book", "Ben", "tomorrow"},
	}
	before := Fingerprint()
	for _, x := range cases {
		f := Parse(x.transcript)
		if f.Op != x.op || f.Subject != x.subject || f.Object != x.object || f.Extra != x.extra || f.Time != x.day || f.Uncertain {
			t.Errorf("%s => %+v", x.transcript, f)
		}
	}
	if before != Fingerprint() {
		t.Fatal("weights changed")
	}
	if f := Parse("I think the keys are under the rug"); !f.Uncertain || f.Op != "locate" {
		t.Error(f)
	}
	for _, x := range []string{"", "Forget everything.", "Is my hat in the closet?", "The keys are not in my bag.", "I never gave him the keys", "The dog is in the car. Forget the car.", "If I left the hat at home", "I put my keys on the table and left."} {
		if f := Parse(x); f.Op != "unknown" {
			t.Errorf("unsupported %q => %+v", x, f)
		}
	}
}

func TestPolicy(t *testing.T) {
	for score := uint64(0); score <= 1000; score++ {
		for _, flag := range []bool{true, false} {
			a, e := rules.Accept(flag, score)
			c, d := rules.Clarify(flag, score)
			if e != nil || d != nil || a != (flag && score >= 500) || c != (flag || score < 800) {
				t.Fatal(score, flag)
			}
		}
	}
}
func BenchmarkParse(b *testing.B) {
	for b.Loop() {
		Parse("My passport is inside the green satchel.")
	}
}

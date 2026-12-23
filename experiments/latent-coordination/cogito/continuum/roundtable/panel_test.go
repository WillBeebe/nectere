package roundtable

import (
	"maps"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

func TestSpokenTopicStaysWithItsListeners(t *testing.T) {
	p := New()
	react(t, p, false, "These are the keys", "nova")
	react(t, p, true, "Those are the keys", "atlas", "lumen")
	react(t, p, false, "In the red box", "atlas")
	react(t, p, true, "In the green bag", "atlas", "nova")
	react(t, p, true, "On the desk", "lumen")
	r := react(t, p, true, "Where are my keys?", "atlas", "lumen", "nova")
	if !strings.Contains(r[0].Answer, "green bag") || !strings.Contains(r[1].Answer, "desk") || r[2].Op != "unknown" || r[2].Count != 0 {
		t.Fatal(r)
	}
}

func react(t *testing.T, p *Panel, commit bool, text string, targets ...string) []Reaction {
	t.Helper()
	results, err := p.React(text, targets, commit)
	if err != nil || len(results) != len(targets) {
		t.Fatalf("%q: %v, %v", text, results, err)
	}
	for i, r := range results {
		if r.Mind != targets[i] || r.Op == "" || r.Answer == "" || r.Micros < 0 || !(r.Score >= 0 && r.Score <= 1) {
			t.Fatalf("invalid reaction to %q: %+v", text, r)
		}
	}
	return results
}

func expect(t *testing.T, r Reaction, op, fragment string, count int) {
	t.Helper()
	if r.Op != op || !strings.Contains(strings.ToLower(r.Answer), fragment) || r.Count != count {
		t.Fatalf("expected %s with %q and %d facts, got %+v", op, fragment, count, r)
	}
}

func TestSpokenKeysKeepTheirColor(t *testing.T) {
	p := New()
	const statement = "And green keys are in the bag."
	react(t, p, false, statement, ids[:]...)
	for _, r := range react(t, p, false, "Where are the green keys?", ids[:]...) {
		expect(t, r, "unknown", "don't know", 0)
	}
	for _, turn := range []struct {
		text, op, want string
		count          int
	}{
		{statement, "save", "green keys are in the bag", 1},
		{"Where are they?", "where", "green keys are in the bag", 1},
		{"The red keys are on the desk.", "save", "red keys are on the desk", 2},
		{"Where are the keys?", "clarify", "which", 2},
		{"Where are the green keys?", "where", "green keys are in the bag", 2},
		{"Where are the red keys?", "where", "red keys are on the desk", 2},
	} {
		for _, r := range react(t, p, true, turn.text, ids[:]...) {
			expect(t, r, turn.op, turn.want, turn.count)
		}
	}
}

func TestSeparateRecipients(t *testing.T) {
	p := New()
	fingerprint := meaning.Fingerprint()
	for _, r := range react(t, p, true, "My keys are in the green bag.", "atlas", "lumen") {
		expect(t, r, "save", "green bag", 1)
		if r.Score != meaning.Parse("My keys are in the green bag.").Confidence {
			t.Fatal("expected original intent score")
		}
	}
	expect(t, react(t, p, true, "Actually the bag is in the car", "atlas")[0], "save", "car", 2)
	results := react(t, p, true, "WHERE are my KEYS?", "nova", "lumen", "atlas")
	expect(t, results[0], "unknown", "don't know", 0)
	expect(t, results[1], "where", "green bag", 1)
	if strings.Contains(results[1].Answer, "car") {
		t.Error("unselected mind learned the correction")
	}
	expect(t, results[2], "where", "car", 2)
	wantCounts := map[string]int{}
	for _, id := range ids {
		wantCounts[id] = 0
	}
	wantCounts["atlas"] = 2
	wantCounts["lumen"] = 1
	if !maps.Equal(p.Counts(), wantCounts) {
		t.Fatal(p.Counts())
	}
	if meaning.Fingerprint() != fingerprint {
		t.Fatal("turns changed model fingerprint")
	}
}

func TestPartialCorrectionsAndUndo(t *testing.T) {
	p := New()
	for _, id := range ids {
		expect(t, react(t, p, false, "My keys are in the green bag", id)[0], "save", "green bag", 0)
	}
	for _, r := range react(t, p, true, "where are my keys", ids[:]...) {
		expect(t, r, "unknown", "don't know", 0)
	}
	react(t, p, true, "my keys are in the red bag", ids[:]...)
	for _, r := range react(t, p, false, "actually my keys are in the blue bag", ids[:]...) {
		expect(t, r, "save", "blue bag", 1)
	}
	react(t, p, false, "undo", ids[:]...)
	react(t, p, false, "Where is my wallet?", ids[:]...)
	for _, r := range react(t, p, true, "where are they", ids[:]...) {
		expect(t, r, "where", "red bag", 1)
	}
	react(t, p, true, "Actually, my keys are in the green bag.", ids[:]...)
	for _, r := range react(t, p, true, "where are my keys", ids[:]...) {
		expect(t, r, "where", "green bag", 1)
	}
	for _, r := range react(t, p, true, "undo", ids[:]...) {
		expect(t, r, "undo", "undid", 1)
	}
	for _, r := range react(t, p, true, "where are my keys", ids[:]...) {
		expect(t, r, "where", "red bag", 1)
	}
}

func TestProposalsAndReset(t *testing.T) {
	p := New()
	expect(t, react(t, p, true, "I think my keys are in the bag.", "atlas")[0], "confirm", "bag", 0)
	expect(t, react(t, p, false, "yes", "atlas")[0], "save", "bag", 0)
	react(t, p, false, "I think the notebook is on the desk.", "atlas", "nova")
	expect(t, react(t, p, true, "yes", "nova")[0], "unknown", "not sure", 0)
	expect(t, react(t, p, true, "yes", "atlas")[0], "save", "bag", 1)
	expect(t, react(t, p, true, "I think the bag is in the car.", "lumen")[0], "confirm", "car", 0)
	p.Reset()
	counts := p.Counts()
	counts["atlas"] = 90
	zeroCounts := map[string]int{}
	for _, id := range ids {
		zeroCounts[id] = 0
	}
	if !maps.Equal(p.Counts(), zeroCounts) {
		t.Fatal(p.Counts())
	}
	expect(t, react(t, p, true, "yes", "lumen")[0], "unknown", "not sure", 0)
	expect(t, react(t, p, true, "where is it", "atlas")[0], "clarify", "which", 0)
	expect(t, react(t, p, true, "where are my keys", "atlas")[0], "unknown", "don't know", 0)
}

func TestInvalidRequestsCannotPartiallyCommit(t *testing.T) {
	p := New()
	for _, targets := range [][]string{nil, {"atlas", "unknown"}, {"lumen", "lumen"}, {"nova", "atlas", "lumen", "nova"}} {
		if _, err := p.React("my keys are in the green bag", targets, true); err == nil {
			t.Errorf("accepted targets %v", targets)
		}
	}
	for _, bad := range []string{"   ", strings.Repeat("b", 1025), "\xff"} {
		if _, err := p.React(bad, ids[:], true); err == nil {
			t.Error("invalid text accepted")
		}
	}
	for _, r := range react(t, p, true, "Where are my keys?", ids[:]...) {
		expect(t, r, "unknown", "don't know", 0)
	}
}

func TestConcurrentPanel(t *testing.T) {
	p := New()
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Go(func() {
			for j := range 12 {
				if (j+i)%5 == 0 {
					p.Reset()
				}
				if _, err := p.React("my keys are in the green bag", ids[:], j%2 == 0); err != nil {
					t.Error(err)
				}
				c := p.Counts()
				for _, id := range ids[1:] {
					if c["atlas"] != c[id] {
						t.Errorf("partial commit observed: %v", c)
					}
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkThreeMinds(b *testing.B) {
	p := New()
	if _, err := p.React("My keys are in the green bag.", ids[:], true); err != nil {
		b.Fatal(err)
	}
	if _, err := p.React("The green bag is in the car.", ids[:], true); err != nil {
		b.Fatal(err)
	}
	for b.Loop() {
		if _, err := p.React("Where are my keys?", ids[:], false); err != nil {
			b.Fatal(err)
		}
	}
}

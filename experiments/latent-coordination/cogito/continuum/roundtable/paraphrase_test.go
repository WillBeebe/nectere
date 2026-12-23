package roundtable

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/meaning"
)

// This phrasing misses both local decoders. Pin that precondition with
// the call count so a future model update cannot bypass these tests.
const unfamiliar = "Under the blanket, there lie my keys."

func keyLocation() meaning.Frame {
	return meaning.Frame{Op: "locate", Subject: "keys", Extra: "under", Object: "blanket", Confidence: 1}
}

type secondPass struct {
	calls  atomic.Int32
	frame  meaning.Frame
	err    error
	cancel context.CancelFunc
}

func (s *secondPass) Interpret(_ context.Context, _ string) (meaning.Frame, error) {
	s.calls.Add(1)
	if s.cancel != nil {
		s.cancel()
	}
	return s.frame, s.err
}

func (s *secondPass) turn(t *testing.T, p *Panel, text string, commit bool, targets ...string) []Reaction {
	t.Helper()
	results, err := p.ReactContext(t.Context(), text, targets, commit, s)
	if err != nil || len(results) != len(targets) {
		t.Fatalf("%q: %+v, %v", text, results, err)
	}
	return results
}

func TestParaphraseSharedProposalPrivateConsent(t *testing.T) {
	p := New()
	s := &secondPass{frame: keyLocation()}
	expect(t, s.turn(t, p, "My scarf is on the desk.", true, "atlas")[0], "save", "desk", 1)
	expect(t, s.turn(t, p, "Where is my scarf?", true, "atlas")[0], "where", "desk", 1)
	for _, r := range s.turn(t, p, unfamiliar, false, ids[:]...) {
		if r.Learned || r.Op == "confirm" {
			t.Fatal("preview consulted a model", r)
		}
	}
	if s.calls.Load() != 0 {
		t.Fatal("a direct or tentative turn invoked the second pass")
	}
	for i, r := range s.turn(t, p, unfamiliar, true, ids[:]...) {
		if !r.Learned || r.Route != "assistant" || r.Mind != ids[i] {
			t.Fatal("expected shared second pass", r)
		}
		wantCount := 0
		if i == 0 {
			wantCount = 1
		}
		expect(t, r, "confirm", "keys are under the blanket", wantCount)
	}
	if s.calls.Load() != 1 {
		t.Fatalf("expected one interpretation for the panel, got %d", s.calls.Load())
	}
	expect(t, react(t, p, false, "Yes.", "nova")[0], "save", "blanket", 0)
	expect(t, react(t, p, true, "Yes.", "atlas")[0], "save", "blanket", 2)
	expect(t, react(t, p, true, "No.", "lumen")[0], "cancel", "left that out", 0)
	rows := react(t, p, true, "Where are my keys?", ids[:]...)
	expect(t, rows[0], "where", "blanket", 2)
	for _, r := range rows[1:] {
		expect(t, r, "unknown", "don't know", 0)
	}
	expect(t, react(t, p, true, "Undo that.", "atlas")[0], "undo", "undid", 1)
	expect(t, react(t, p, true, "Where is my scarf?", "atlas")[0], "where", "desk", 1)
	expect(t, s.turn(t, p, unfamiliar, true, "nova")[0], "confirm", "blanket", 0)
	p.Reset()
	for _, r := range react(t, p, true, "Yes.", ids[:]...) {
		expect(t, r, "unknown", "not sure", 0)
	}
}

func TestParaphraseResolvesEachListenersKeys(t *testing.T) {
	p := New()
	react(t, p, true, "My red keys are in the bag.", "atlas", "lumen")
	react(t, p, true, "My green keys are on the desk.", "atlas")
	s := &secondPass{frame: keyLocation()}
	rows := s.turn(t, p, unfamiliar, true, ids[:]...)
	expect(t, rows[0], "clarify", "which", 2)
	expect(t, rows[1], "confirm", "red keys are under the blanket", 1)
	expect(t, rows[2], "confirm", "keys are under the blanket", 0)
	expect(t, react(t, p, true, "Yes.", "atlas")[0], "unknown", "not sure", 2)
	expect(t, react(t, p, true, "Where are my red keys?", "atlas")[0], "where", "bag", 2)
	expect(t, react(t, p, true, "Where are my green keys?", "atlas")[0], "where", "desk", 2)
}

func TestParaphraseSharedQueryReadsOnlyLocalEvidence(t *testing.T) {
	p := New()
	react(t, p, true, "My keys are in the bag.", "atlas")
	react(t, p, true, "My keys are on the desk.", "lumen")
	s := &secondPass{frame: meaning.Frame{Op: "where", Subject: "keys"}}
	rows := s.turn(t, p, "Any sign of those keys lately?", true, "lumen", "nova", "atlas")
	if s.calls.Load() != 1 {
		t.Fatalf("second pass calls: %d", s.calls.Load())
	}
	for _, r := range rows {
		if !r.Learned || r.Route != "assistant" {
			t.Fatal("expected shared query", r)
		}
	}
	expect(t, rows[0], "where", "desk", 1)
	expect(t, rows[1], "unknown", "don't know", 0)
	expect(t, rows[2], "where", "bag", 1)
}

func TestParaphraseCancelledTurnKeepsPriorProposal(t *testing.T) {
	p := New()
	react(t, p, true, "I think my scarf is on the desk.", ids[:]...)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &secondPass{frame: keyLocation(), cancel: cancel}
	rows, err := p.ReactContext(ctx, unfamiliar, ids[:], true, s)
	if !errors.Is(err, context.Canceled) || rows != nil || s.calls.Load() != 1 {
		t.Fatalf("expected cancellation during inference, got %+v, %v", rows, err)
	}
	for _, r := range react(t, p, true, "Yes.", ids[:]...) {
		expect(t, r, "save", "scarf is on the desk", 1)
	}
}

func TestParaphraseRejectsInvalidSecondPass(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame meaning.Frame
		err   error
	}{
		{"fabricated destination", meaning.Frame{Op: "locate", Subject: "keys", Extra: "under", Object: "floorboards"}, nil},
		{"unsupported operation", meaning.Frame{Op: "give", Subject: "keys", Extra: "under", Object: "blanket"}, nil},
		{"HTTP failure", keyLocation(), errors.New("HTTP 503")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := New()
			s := &secondPass{frame: tc.frame, err: tc.err}
			for _, r := range s.turn(t, p, unfamiliar, true, ids[:]...) {
				if r.Learned || r.Route != "" || r.Op == "confirm" || r.Count != 0 {
					t.Fatal("accepted invalid model response", r)
				}
			}
			if s.calls.Load() != 1 {
				t.Fatalf("second pass calls: %d", s.calls.Load())
			}
			for _, r := range react(t, p, true, "Yes.", ids[:]...) {
				expect(t, r, "unknown", "not sure", 0)
			}
		})
	}
}

func TestReviewDisagreementAndUnresolvedProposal(t *testing.T) {
	p := New()
	second := &secondPass{frame: meaning.Frame{Op: "unknown"}}
	speak := func(text string) []Reaction {
		t.Helper()
		r, err := p.Listen(t.Context(), text, ids[:], true, Options{Interpreter: second, Review: true})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	for _, r := range speak("The green keys are in the bag.") {
		expect(t, r, "confirm", "green keys", 0)
	}
	if second.calls.Load() != 0 {
		t.Fatal("agreement escalated")
	}
	for _, r := range speak("Yes.") {
		expect(t, r, "save", "green keys", 1)
	}
	for _, r := range speak("I keep finding the compass near the baseboard.") {
		expect(t, r, "clarify", "verify", 1)
	}
	if second.calls.Load() != 1 {
		t.Fatal(second.calls.Load())
	}
	for _, r := range speak("Yes.") {
		expect(t, r, "unknown", "not sure", 1)
	}
	second.frame = meaning.Frame{Op: "locate", Subject: "compass", Extra: "near", Object: "baseboard"}
	for _, r := range speak("I keep finding the compass near the baseboard.") {
		expect(t, r, "confirm", "the compass is near", 1)
	}
	for _, r := range speak("Yes.") {
		expect(t, r, "save", "the compass is near", 2)
	}
}

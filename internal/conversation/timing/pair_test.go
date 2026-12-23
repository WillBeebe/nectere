package timing

import (
	"bytes"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/fari/wire/fari4/media"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
)

func newMediaPair(t *testing.T) *Pair {
	t.Helper()
	p, err := NewPair()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func mustObserve(t *testing.T, e Evidence, err error, status, verdict string) {
	t.Helper()
	if err != nil || e.Reply().Status != status || e.Reply().Verdict != verdict {
		t.Fatalf("expected %s/%s, got %+v %v", status, verdict, e.Reply(), err)
	}
}

func TestFourTracks(t *testing.T) {
	p := newMediaPair(t)
	b := p.Binding()
	draft, err := p.Preview()
	mustObserve(t, draft, err, "preview", "no")
	corrected, err := p.Correct()
	mustObserve(t, corrected, err, "preview", "yes")
	if draft.Consume(b) || corrected.Consume(b) || corrected.Reply().Revision <= draft.Reply().Revision {
		t.Fatal("preview granted authority or failed to advance")
	}
	final, err := p.Finish()
	mustObserve(t, final, err, "final", "yes")
	if !final.FinalYes() || final.Binding() != b || final.Reply().Revision <= corrected.Reply().Revision ||
		final.Reply().Receipt <= corrected.Reply().Receipt || final.Reply().Pending != 0 {
		t.Fatal("missing call-bound final", final.Reply())
	}
	if _, err := p.Finish(); !errors.Is(err, media.ErrClosed) {
		t.Fatalf("second final: %v", err)
	}

	quiet := make([]byte, answered.Samples*2)
	loud := bytes.Repeat([]byte{0, 1, 0, 255}, answered.Samples/2)
	bright := bytes.Repeat([]byte{255}, Width*Height)
	dark := make([]byte, Width*Height)
	// Decode the second frame and verify the second audio slot first.
	for _, tc := range []struct {
		name                 string
		levels               [slots][]byte
		reference            []byte
		frames               [slots][]byte
		cue, status, verdict string
		gaps                 uint64
	}{
		{"reverseArrival", [slots][]byte{quiet, loud}, bright, [slots][]byte{dark, bright}, "together", "final", "yes", 0},
		{"audioSwap", [slots][]byte{loud, quiet}, bright, [slots][]byte{dark, bright}, "together", "final", "no", 0},
		{"videoSwap", [slots][]byte{quiet, loud}, bright, [slots][]byte{bright, dark}, "together", "final", "no", 0},
		{"stillSwap", [slots][]byte{quiet, loud}, dark, [slots][]byte{dark, bright}, "together", "final", "no", 0},
		{"captionSwap", [slots][]byte{quiet, loud}, bright, [slots][]byte{dark, bright}, "apart", "final", "no", 0},
		{"silence", [slots][]byte{quiet, quiet}, bright, [slots][]byte{dark, bright}, "together", "abstain", "abstain", 0},
		{"missingFirstAudio", [slots][]byte{nil, loud}, bright, [slots][]byte{dark, bright}, "together", "abstain", "abstain", 1},
		{"missingSecondAudio", [slots][]byte{quiet, nil}, bright, [slots][]byte{dark, bright}, "together", "abstain", "abstain", 1},
		{"missingFrame", [slots][]byte{quiet, loud}, bright, [slots][]byte{dark, nil}, "together", "abstain", "abstain", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newMediaPair(t)
			id := q.Binding()
			if _, err := q.Caption(id, 2, tc.cue, false); err != nil {
				t.Fatal(err)
			}
			if _, err := q.Caption(id, 1, "apart", true); !errors.Is(err, media.ErrSuperseded) {
				t.Fatalf("late draft: %v", err)
			}
			if _, err := q.Still(id, tc.reference); err != nil {
				t.Fatal(err)
			}
			for _, i := range []int{1, 0} {
				if pcm := tc.levels[i]; pcm != nil {
					if _, err := q.Audio(id, uint64(i), pcm); err != nil {
						t.Fatal(err)
					}
				}
				if gray := tc.frames[i]; gray != nil {
					if _, err := q.Video(id, block(int64(i), answered.DurationMS), gray); err != nil {
						t.Fatal(err)
					}
				}
			}
			r, err := q.Finish()
			mustObserve(t, r, err, tc.status, tc.verdict)
			if r.Reply().Gaps != tc.gaps || r.Consume(id) != (tc.verdict == "yes") {
				t.Fatalf("wrong gap count or accepted evidence: %+v", r.Reply())
			}
		})
	}
}

func TestBinding(t *testing.T) {
	p, other := newMediaPair(t), newMediaPair(t)
	id := p.Binding()
	if id.CallID == "" || id.Channel == "" || id.ProducerID == "" || id.CallerID == id.CalleeID || id.Epoch == 0 {
		t.Fatalf("incomplete binding %+v", id)
	}
	body, err := marshalObservation(observation{ProducerID: id.ProducerID, Epoch: id.Epoch, Track: "still", Span: media.Interval{End: end}, Gray: make([]byte, Width*Height)})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := other.tx.Data(body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.receiveData(foreign); err == nil {
		t.Fatal("accepted different circuit")
	}
	delayed, err := p.tx.Data(body)
	if err != nil {
		t.Fatal(err)
	}
	oldAudio, err := p.tx.Audio(p.producer, 0, make([]byte, 2*answered.Samples))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Restart(); err != nil {
		t.Fatal(err)
	}
	fresh := p.Binding()
	if fresh.Channel != id.Channel || fresh.Epoch <= id.Epoch || fresh.ProducerID == id.ProducerID {
		t.Fatal("incorrect restart binding")
	}
	if _, err := p.receiveData(delayed); !errors.Is(err, media.ErrEpoch) {
		t.Fatal("old image: ", err)
	}
	if _, err := p.receiveAudio(oldAudio); err == nil {
		t.Fatal("accepted old signed producer")
	}
	if _, err := p.Caption(id, 1, "together", false); !errors.Is(err, media.ErrEpoch) {
		t.Fatal("stale local producer: ", err)
	}
	if _, err := p.Video(fresh, media.Interval{Start: 1, End: 21}, make([]byte, Width*Height)); !errors.Is(err, media.ErrOutside) {
		t.Fatal("bad pts: ", err)
	}
	if _, err := unmarshalObservation([]byte{99, 1, 0, 0}); !errors.Is(err, media.ErrInvalid) {
		t.Fatalf("accepted bad observation version: %v", err)
	}
	if _, err := p.Preview(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Correct(); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Audio(fresh, 0, make([]byte, 2*answered.Samples)); err == nil {
		t.Fatal("accepted duplicate PCM")
	}
	e, err := p.Finish()
	mustObserve(t, e, err, "final", "yes")
	wrong := fresh
	wrong.Channel = other.Binding().Channel
	if e.Consume(wrong) || e.Consume(id) {
		t.Fatal("mismatched binding")
	}
	var count atomic.Int32
	var workers sync.WaitGroup
	for range 16 {
		copyOfEvidence := e
		workers.Go(func() {
			if copyOfEvidence.Consume(fresh) {
				count.Add(1)
			}
		})
	}
	workers.Wait()
	if count.Load() != 1 {
		t.Fatal("duplicate uses", count.Load())
	}
}

func TestNoRetention(t *testing.T) {
	if Contract().Recording {
		t.Fatal("program requires recording")
	}
	for _, stop := range []bool{false, true} {
		p := newMediaPair(t)
		id := p.Binding()
		if _, err := p.Preview(); err != nil {
			t.Fatal(err)
		}
		var e Evidence
		var err error
		if stop {
			e, err = p.Cancel()
			if _, lateErr := p.Correct(); !errors.Is(lateErr, media.ErrClosed) {
				t.Fatal("late correction", lateErr)
			}
		} else {
			if _, err := p.Correct(); err != nil {
				t.Fatal(err)
			}
			e, err = p.Finish()
		}
		if err != nil || p.window != nil || p.later != nil {
			t.Fatal("retained window", err)
		}
		data, err := json.Marshal(e)
		if err != nil || string(data) != "{}" {
			t.Fatal("exported live evidence", err)
		}
		if err := p.Restart(); err != nil {
			t.Fatal(err)
		}
		if e.Consume(id) {
			t.Fatal("old evidence after restart")
		}
	}
}

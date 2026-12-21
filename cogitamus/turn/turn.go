// Package turn tracks provisional two-number requests in recognized speech.
// It accepts signed 16-bit mono PCM at 16 kHz and the current recognizer
// hypothesis. It has no microphone, speech model, or action side effects.
package turn

import (
	"errors"
	"strings"

	"github.com/WillBeebe/nectere/v2/cogitamus/turn/internal/rules"
)

const (
	FrameMS = 20
	Samples = 320
)

type Pair [2]int

// Parse accepts the original request grammar, including one correction.
// The complete hypothesis replaces the previous one on every frame.
func Parse(text string) (Pair, bool) {
	rest, ok := strings.CutPrefix(text, "the first number is ")
	if !ok {
		return Pair{}, false
	}
	a, rest, ok := strings.Cut(rest, " the second number is ")
	if !ok {
		return Pair{}, false
	}
	b, c, corrected := strings.Cut(rest, " no make that ")
	x, y := number(a), number(b)
	if x == 0 || y == 0 {
		return Pair{}, false
	}
	if corrected {
		y = number(c)
		if y == 0 {
			return Pair{}, false
		}
	}
	return Pair{x, y}, true
}

func number(word string) int {
	for i, w := range [...]string{"one", "two", "three", "four", "five", "six", "seven"} {
		if word == w {
			return i + 1
		}
	}
	return 0
}

// Turn belongs to one input stream. Create a fresh one for each utterance.
type Turn struct {
	wait, quiet     int
	ended, finished bool
}

func New(waitMS int) (*Turn, error) {
	if _, err := rules.NewWaitMS(uint64(waitMS)); err != nil || waitMS%FrameMS != 0 {
		return nil, errors.New("expected a whole number of 20 ms frames between 20 and 1600 ms")
	}
	return &Turn{wait: waitMS}, nil
}

// Status is revocable. Ended signals when to finalize the recognizer.
type Status struct {
	Provisional     Pair
	Complete, Ended bool
}

// Advance consumes one frame and the current full transcript, including
// repeats and empty hypotheses. A recognition change does not reset silence.
func (t *Turn) Advance(pcm []int16, text string) (Status, error) {
	if t.wait == 0 || t.ended || len(pcm) != Samples {
		return Status{}, errors.New("expected an active turn and one 320-sample frame")
	}
	var energy int64
	for _, v := range pcm {
		energy += int64(v) * int64(v)
	}
	quiet := 0
	if energy < Samples*140*140 {
		quiet = t.quiet + FrameMS
	}
	p, ok := Parse(text)
	end, err := rules.Endpoint(ok, uint64(quiet), uint64(t.wait))
	if err != nil {
		return Status{}, err
	}
	t.quiet, t.ended = quiet, end
	return Status{p, ok, end}, nil
}

// Finish consumes the final recognizer result once. A false completion
// means the caller should request a repeat and discard all provisional work.
func (t *Turn) Finish(final string) (Pair, bool, error) {
	if !t.ended || t.finished {
		return Pair{}, false, errors.New("no pending endpoint")
	}
	t.finished = true
	p, ok := Parse(final)
	return p, ok, nil
}

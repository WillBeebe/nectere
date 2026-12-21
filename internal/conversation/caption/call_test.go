package caption

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/fari/wire/fari4/media"
	rt "github.com/WillBeebe/fari/wire/fari5/runtime"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
	"github.com/WillBeebe/nexum/v3/circuit"
)

type caller struct{ *answered.Caller }

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func endpoints(t *testing.T) (*caller, *Call, Producer) {
	t.Helper()
	tx, state, callee, err := answered.Dial()
	check(t, err)
	t.Cleanup(tx.Close)
	ringing, err := circuit.Open(state.Caller, state.Callee, state.Dial)
	check(t, err)
	if _, _, err := Answered(ringing, callee); err == nil {
		t.Fatal("admitted a ringing call")
	}
	call, source, err := Answered(state, callee)
	check(t, err)
	return &caller{tx}, call, source
}

func (c *caller) send(t *testing.T, p Producer, seq uint64, pcm []byte) circuit.Packet {
	t.Helper()
	packet, err := c.Audio(p, seq, pcm)
	check(t, err)
	return packet
}

var loud = bytes.Repeat([]byte{0, 1, 0, 255}, 160) // PCM16LE +256, -256
var span = media.Interval{End: 20}

func TestAnswers(t *testing.T) {
	for _, order := range []string{"adc", "dac", "dca", "cda", "cad", "acd"} {
		t.Run(order, func(t *testing.T) {
			speaker, call, p := endpoints(t)
			audio := speaker.send(t, p, 0, loud)
			var corrected bool
			for _, event := range order {
				var reply rt.Reply
				var err error
				switch event {
				case 'a':
					reply, err = call.Audio(audio)
				case 'd':
					reply, err = call.Caption(p, span, 1, "quiet", true)
					if corrected {
						if !errors.Is(err, media.ErrSuperseded) {
							t.Fatalf("accepted delayed draft: %+v %v", reply, err)
						}
						continue
					}
				case 'c':
					reply, err = call.Caption(p, span, 2, "loud", false)
					corrected = true
				}
				check(t, err)
				if order == "adc" {
					want := map[rune]string{'a': "waiting", 'd': "preview/no", 'c': "preview/yes"}[event]
					if got := strings.TrimSuffix(reply.Status+"/"+reply.Verdict, "/"); got != want {
						t.Fatalf("event %c got %+v, want %s", event, reply, want)
					}
				}
			}
			// Reject both a repeated envelope and frame zero re-signed in
			// the next envelope, even if its payload would change the answer.
			if _, err := call.Audio(audio); err == nil {
				t.Fatal("replayed envelope")
			}
			if _, err := call.Audio(speaker.send(t, p, 0, make([]byte, 640))); err == nil {
				t.Fatal("replayed frame")
			}
			if _, err := call.Caption(p, span, 2, "quiet", false); !errors.Is(err, media.ErrSuperseded) {
				t.Fatalf("replayed correction: %v", err)
			}
			r, err := call.Finish(p)
			check(t, err)
			if r.Status != "final" || r.Verdict != "yes" || r.Gaps != 0 || r.Revision != call.captions+2 {
				t.Fatalf("reordered final %+v", r)
			}
			if _, err := call.Finish(p); !errors.Is(err, media.ErrClosed) {
				t.Fatalf("second terminal: %v", err)
			}
		})
	}
}

func TestLoss(t *testing.T) {
	speaker, call, p := endpoints(t)
	_, err := call.Caption(p, span, 1, "quiet", false)
	check(t, err)
	// A later slot cannot supply the missing block, even if signed.
	if _, err := call.Audio(speaker.send(t, p, 1, loud)); !errors.Is(err, media.ErrOutside) {
		t.Fatalf("accepted later frame: %v", err)
	}
	if _, err := call.Audio(speaker.send(t, p, 0, loud[:320])); !errors.Is(err, media.ErrInvalid) {
		t.Fatalf("accepted short block: %v", err)
	}
	r, err := call.Finish(p)
	check(t, err)
	if r.Status != "abstain" || r.Gaps != 1 {
		t.Fatalf("loss became silence: %+v", r)
	}
}

func TestRestart(t *testing.T) {
	speaker, call, old := endpoints(t)
	_, err := call.Caption(old, span, 1, "quiet", true)
	check(t, err)
	delayed := speaker.send(t, old, 0, loud)
	p, err := call.Restart(old)
	check(t, err)
	if p.Epoch <= old.Epoch || p.Track.Track == old.Track.Track {
		t.Fatal("reused epoch or producer identity")
	}
	if _, err := call.Audio(delayed); err == nil {
		t.Fatal("retired signed audio became current")
	}
	for _, stale := range []Producer{{Track: old.Track, Epoch: p.Epoch}, {Track: p.Track, Epoch: old.Epoch}} {
		if _, err := call.Caption(stale, span, 2, "loud", false); !errors.Is(err, media.ErrEpoch) {
			t.Fatalf("stale caption: %v", err)
		}
	}
	_, err = call.Audio(speaker.send(t, p, 0, make([]byte, 640)))
	check(t, err)
	_, err = call.Caption(p, span, 1, "loud", false)
	check(t, err)
	r, err := call.Finish(p)
	check(t, err)
	if r.Status != "final" || r.Verdict != "no" || r.Gaps != 0 {
		t.Fatalf("fresh producer: %+v", r)
	}
}

func TestCancel(t *testing.T) {
	speaker, call, p := endpoints(t)
	packet := speaker.send(t, p, 0, loud)
	corrupt := packet
	corrupt.Signature = bytes.Clone(packet.Signature)
	corrupt.Signature[0] ^= 1
	if _, err := call.Audio(corrupt); err == nil {
		t.Fatal("unverified envelope became evidence")
	}
	_, err := call.Audio(packet)
	check(t, err)
	_, err = call.Caption(p, span, 1, "quiet", true)
	check(t, err)
	copyOfCall := *call
	_, err = call.Cancel(p)
	check(t, err)
	if _, err := copyOfCall.Caption(p, span, 2, "loud", false); !errors.Is(err, media.ErrClosed) {
		t.Fatalf("late correction: %v", err)
	}
	if _, err := copyOfCall.Finish(p); !errors.Is(err, media.ErrClosed) {
		t.Fatalf("cancelled final: %v", err)
	}
}

func TestPartial(t *testing.T) {
	speaker, call, p := endpoints(t)
	_, err := call.Audio(speaker.send(t, p, 0, loud))
	check(t, err)
	_, err = call.Caption(p, span, 1, "quiet", true)
	check(t, err)
	if _, err := call.Caption(p, media.Interval{Start: 20, End: 40}, 2, "loud", false); !errors.Is(err, media.ErrOutside) {
		t.Fatalf("accepted correction for another interval: %v", err)
	}
	r, err := call.Finish(p)
	check(t, err)
	if r.Status != "abstain" || r.Gaps != 0 {
		t.Fatalf("partial caption at cutoff: %+v", r)
	}
}

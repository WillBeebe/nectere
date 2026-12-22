package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

func TestMicGainIsPacketIndependent(t *testing.T) {
	data := make([]byte, 640*5)
	for frame, level := range []int16{0, 100, -200, -32768, 32767} {
		binary.LittleEndian.PutUint16(data[frame*640:], uint16(level))
	}
	split := bytes.Clone(data)
	var a, b microphone
	a.prepare(data)
	for n := 0; n < len(split); n += 640 {
		b.prepare(split[n : n+640])
	}
	if !bytes.Equal(data, split) || a.pcm != nil || b.pcm != nil {
		t.Fatal("packet dependent gain or retained local audio")
	}
	for frame, want := range []int16{0, 1600, -3200, -32768, 32767} {
		if got := int16(binary.LittleEndian.Uint16(data[frame*640:])); got != want {
			t.Errorf("frame %d got %d want %d", frame, got, want)
		}
	}
}

type recordedCall struct {
	calls, size int
	text        string
	err         error
}

func (r *recordedCall) Transcribe(_ context.Context, pcm []byte) (string, error) {
	r.calls++
	r.size = len(pcm)
	return r.text, r.err
}

func TestLocalEnglishAndAPIBoundary(t *testing.T) {
	l, c := fresh()
	l.localName = "Parakeet"
	c.open(t)
	c.targets = "atlas"
	c.mode = "api"
	c.input = "microphone"
	c.post(t, "/start", 0, nil, 400)
	f := &recordedCall{text: "  My keys    are in the green bag.\n"}
	l.provider = f
	c.input = ""
	c.post(t, "/start", 0, nil, 400)
	c.mode = ""
	c.start(t, "nova")
	c.feed(t, "My book is on the desk.", 0, 4, true)
	c.input = "microphone"
	c.start(t, "atlas")
	c.mode = "api" // cannot opt in after the turn started
	p := c.feed(t, "These are my keys.", 0, 4, true)
	if p.Recognizer != "Parakeet" || p.Language != "en" || f.calls != 0 || p.Reactions[0].Op != "clarify" {
		t.Fatal(p, f)
	}
	c.start(t, "atlas,lumen")
	p = c.feed(t, "my keys are in the red box", 0, 4, false)
	if p.Reactions[0].Count != 0 || f.calls != 0 {
		t.Fatal(p)
	}
	p = decode[update](t, c.post(t, "/finish", 1, make([]byte, 2*640), 200))
	if f.calls != 1 || f.size != 6*640 || p.Recognizer != "api" || p.Transcript != "My keys are in the green bag." || len(p.Reactions) != 2 || !strings.Contains(p.Reactions[1].Answer, "green bag") {
		t.Fatal(p, f)
	}
	c.post(t, "/finish", 2, nil, 409)
	if l.rooms[c.room].mic != nil || f.calls != 1 {
		t.Fatal("audio retained or double billed")
	}
}

func TestNoRemoteWritesOnUnvoicedCancelledOrFailedRecognition(t *testing.T) {
	l, c := fresh()
	f := &recordedCall{err: errors.New("sensitive provider error")}
	l.provider = f
	c.input, c.mode = "microphone", "api"
	c.open(t)
	c.start(t, "atlas")
	c.speech.next = voice.Partial{Text: "my keys are in the drawer"}
	c.post(t, "/finish", 0, make([]byte, 640), 200)
	c.start(t, "atlas")
	c.feed(t, "my keys are in the drawer", 0, 3, false)
	c.post(t, "/cancel", 1, nil, 200)
	if f.calls != 0 || l.rooms[c.room].mic != nil {
		t.Fatal("shared silence or cancelled audio")
	}
	c.start(t, "atlas")
	c.feed(t, "my keys are in the drawer", 0, 3, false)
	w := c.post(t, "/finish", 1, nil, 502)
	if strings.Contains(w.Body.String(), "sensitive") || f.calls != 1 || l.rooms[c.room].mic != nil {
		t.Fatal("provider failure not contained")
	}
	c.mode = "local"
	c.start(t, "atlas")
	if p := c.feed(t, "Where are my keys?", 0, 3, true); p.Reactions[0].Op != "unknown" || p.Reactions[0].Count != 0 {
		t.Fatal(p)
	}
}

package voice

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStreamBounds(t *testing.T) {
	e := NewStreaming()
	defer e.Close()
	for _, c := range []struct {
		id    string
		n     int
		final bool
	}{
		{"", frameBytes, false}, {strings.Repeat("a", 129), frameBytes, true}, {"x", 0, false}, {"x", 1, false}, {"x", frameBytes - 2, true}, {"x", 32000 + frameBytes, false},
	} {
		if _, err := e.Feed(c.id, make([]byte, c.n), c.final); err == nil {
			t.Fatalf("accepted invalid input %+v", c)
		}
	}
	if err := e.Discard("x"); err != nil || e.cmd != nil {
		t.Fatal("discard woke worker", err)
	}
	now := time.Now()
	for i := 0; i < maxStreams; i++ {
		req := request{ID: fmt.Sprint(i), PCM: make([]byte, 32000)}
		if err := e.prepare(&req, now); err != nil || !req.Begin {
			t.Fatal("first chunk", err)
		}
	}
	if err := e.prepare(&request{ID: "excess"}, now); err == nil {
		t.Fatal("accepted excess streams")
	}
	for i := 1; i < 60; i++ {
		req := request{ID: "0", PCM: make([]byte, 32000)}
		if err := e.prepare(&req, now); err != nil || req.Begin {
			t.Fatal("continuation", err)
		}
	}
	if err := e.prepare(&request{ID: "0", PCM: make([]byte, frameBytes)}, now); err == nil {
		t.Fatal("accepted overlong stream")
	}
	if err := e.prepare(&request{ID: "0", Final: true}, now); err != nil {
		t.Fatal("empty final", err)
	}
	if len(e.streams) != maxStreams-1 {
		t.Fatal("finished stream still registered")
	}
	now = now.Add(streamTimeout + time.Second)
	if err := e.prepare(&request{ID: "1"}, now); err == nil {
		t.Fatal("accepted continuation of expired stream")
	}
	req := request{ID: "fresh"}
	if err := e.prepare(&req, now); err != nil || len(req.Expired) != maxStreams-1 || len(e.streams) != 1 {
		t.Fatal("expired streams not reclaimed", err)
	}
}

func TestLiveSpeech(t *testing.T) {
	if os.Getenv("VOICE_INTEGRATION") != "1" {
		t.Skip("set VOICE_INTEGRATION=1 with speech dependencies installed")
	}
	e := NewStreaming()
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	wav, err := e.Speak("My keys are in the green bag.", "nova")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("ffmpeg", "-v", "error", "-f", "wav", "-i", "pipe:0", "-ar", "16000", "-ac", "1", "-f", "s16le", "pipe:1")
	cmd.Stdin = bytes.NewReader(wav)
	pcm, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	const block = 5 * frameBytes
	audioLen := len(pcm)
	pcm = append(pcm, make([]byte, (block-audioLen%block)%block+8*block)...)
	var last Partial
	var provisional []string
	var durations []time.Duration
	for offset := 0; offset < len(pcm); offset += block {
		start := time.Now()
		p, err := e.Feed("talk", pcm[offset:offset+block], false)
		durations = append(durations, time.Since(start))
		if err != nil {
			t.Fatal(err)
		}
		if p.Text != "" && p.Text != last.Text {
			t.Logf("%d ms of audio → %q", (offset+block)/32, p.Text)
			if offset+block <= audioLen {
				provisional = append(provisional, p.Text)
			}
		}
		if last.Voiced && !p.Voiced {
			t.Fatal("speech latch reset")
		}
		last = p
		silent, err := e.Feed("quiet", make([]byte, block), false)
		if err != nil || silent.Text != "" || silent.Voiced || silent.QuietMS != (offset+block)/32 {
			t.Fatal("stream bleed", silent, err)
		}
	}
	slices.Sort(durations)
	start := time.Now()
	got, err := e.Feed("talk", nil, true)
	t.Logf("audio %dms, median processing per 100ms %v, empty flush %v, final %+v", audioLen/32, durations[len(durations)/2], time.Since(start), got)
	if err != nil || len(provisional) == 0 || !got.Voiced || got.QuietMS < 700 || got.Text != "my keys are in the green bag" {
		t.Fatal("incorrect streaming result", provisional, got, err)
	}
	if got, err := e.Feed("quiet", nil, true); err != nil || got.Text != "" || got.Voiced {
		t.Fatal("silence", got, err)
	}
	if _, err := e.Feed("cancel", pcm[:32000], false); err != nil {
		t.Fatal(err)
	}
	if err := e.Discard("cancel"); err != nil {
		t.Fatal(err)
	}
	if got, err := e.Feed("cancel", make([]byte, block), true); err != nil || got.Voiced || got.Text != "" || got.QuietMS != 100 {
		t.Fatal("stale transcript", got, err)
	}
	if len(e.streams) != 0 {
		t.Fatal("stream leak")
	}
}

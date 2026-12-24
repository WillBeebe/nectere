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

func TestCoughAndNoiseSilence(t *testing.T) {
	if os.Getenv("VOICE_INTEGRATION") != "1" {
		t.Skip("set VOICE_INTEGRATION=1 with speech dependencies installed")
	}
	e := NewStreaming()
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	wav, err := e.Speak("My keys are in the green bag.", "orion")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("ffmpeg", "-v", "error", "-f", "wav", "-i", "pipe:0", "-ar", "16000", "-ac", "1", "-f", "s16le", "pipe:1")
	cmd.Stdin = bytes.NewReader(wav)
	speechPCM, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}

	// Deterministic broadband impulsive cough burst (140 ms explosive + turbulent decay).
	makeCough := func(seed uint64, amp float64) []byte {
		const n = 140 * 16
		out := make([]byte, n*2)
		s := seed
		next := func() float64 {
			s = s*6364136223846793005 + 1442695040888963407
			return (float64(int64(s>>33)) / float64(1<<30)) - 1.0
		}
		for i := range n {
			frac := float64(i) / float64(n)
			env := amp
			if frac < 0.25 {
				env *= frac / 0.25
			} else {
				env *= (1.0 - frac) * (1.0 - frac)
			}
			v := int16(max(-32767.0, min(32767.0, next()*env*32767.0)))
			out[2*i] = byte(v)
			out[2*i+1] = byte(v >> 8)
		}
		return out
	}

	// 1. Speech followed by 1,200 ms silence containing 3 coughs (at +200ms, +520ms, +840ms).
	const block = 5 * frameBytes // 100 ms
	tail := make([]byte, 1200*32)
	for idx, ms := range []int{200, 520, 840} {
		c := makeCough(uint64(101+idx*37), 0.55)
		copy(tail[ms*32:], c)
	}
	full := append(append([]byte(nil), speechPCM...), tail...)
	if rem := len(full) % block; rem != 0 {
		full = append(full, make([]byte, block-rem)...)
	}
	var reached800At int
	for off := 0; off < len(full); off += block {
		p, err := e.Feed("cough-after-speech", full[off:off+block], false)
		if err != nil {
			t.Fatal(err)
		}
		if p.Voiced && p.QuietMS >= 800 && reached800At == 0 {
			reached800At = (off + block - len(speechPCM)) / 32
		}
	}
	got, err := e.Feed("cough-after-speech", nil, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("speech + 3 coughs: reached 800ms quiet at +%dms after speech end, final=%+v", reached800At, got)
	if !got.Voiced || reached800At == 0 || reached800At > 1050 || got.Text != "my keys are in the green bag" {
		t.Fatalf("coughs stalled silence endpoint: reached800At=%dms final=%+v", reached800At, got)
	}

	// 2. Cough-only clip must never trigger voiced=true.
	coughOnly := make([]byte, 1600*32)
	for idx, ms := range []int{150, 550, 950} {
		c := makeCough(uint64(202+idx*53), 0.65)
		copy(coughOnly[ms*32:], c)
	}
	for off := 0; off < len(coughOnly); off += block {
		p, err := e.Feed("cough-only", coughOnly[off:off+block], false)
		if err != nil {
			t.Fatal(err)
		}
		if p.Voiced {
			t.Fatalf("cough-only falsely triggered voiced at %dms", (off+block)/32)
		}
	}
	if _, err := e.Feed("cough-only", nil, true); err != nil {
		t.Fatal(err)
	}
}

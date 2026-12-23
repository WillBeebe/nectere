package quickvoice

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestReject(t *testing.T) {
	for _, tc := range [][2]string{{"", "\n"}, {"atlas", "  "}, {"atlas", "\x00"}, {"atlas", strings.Repeat("é", 301)}, {"unknown", "hello"}, {"nova", "\xff"}} {
		if _, err := Speak(context.Background(), tc[1], tc[0]); err == nil {
			t.Fatal("invalid request accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Speak(ctx, "test", "lumen"); err != context.Canceled {
		t.Fatal(err)
	}
	if got := clean("[[rate 1]]\x01\n<i>A</i>"); got != "rate 1 i A /i" {
		t.Fatalf("unsafe commands: %q", got)
	}
}
func TestWAV(t *testing.T) {
	if wav([]byte{0, 0}, 22050) != nil || wav([]byte{1}, 22050) != nil {
		t.Fatal("unsafe output")
	}
	src := wav([]byte{22, 9, 44, 3}, 22050)
	withPadding := append([]byte(nil), src[:36]...)
	withPadding = append(withPadding, []byte("FLLR\x03\x00\x00\x00abc\x00")...)
	withPadding = append(withPadding, src[36:]...)
	binary.LittleEndian.PutUint32(withPadding[4:], uint32(len(withPadding)-8))
	if !bytes.Equal(parse(withPadding), src) {
		t.Fatal("padding not removed")
	}
	for i := range withPadding {
		if parse(withPadding[:i]) != nil {
			t.Fatalf("accepted truncation at %d", i)
		}
	}
	if parse(wav([]byte{22, 9}, 24000)) != nil {
		t.Fatal("unexpected system rate")
	}
}
func TestSynthesis(t *testing.T) {
	if os.Getenv("QUICKVOICE_INTEGRATION") != "1" {
		t.Skip("requires local speech assets")
	}
	if !Available() {
		t.Fatal("no quick voice installed")
	}
	defer Close()
	want := uint32(24000)
	if os.Getenv("VOICE_PYTHON") == "" {
		want = 22050
	}
	bySpeaker := map[string][]byte{}
	var elapsed []time.Duration
	for round := range 4 {
		for _, mind := range []string{"atlas", "lumen", "nova", "orion", "vega", "lyra", "cyrus", "echo", "solis", "kepler", "mira", "zenith"} {
			phrase := []string{"Your keys are in the green bag.", "Your keys are in the green bag.", "I don't know that yet.", "Sam took the green bag to the station."}[round]
			start := time.Now()
			b, err := Speak(context.Background(), phrase, mind)
			took := time.Since(start)
			if err != nil {
				t.Fatal(err)
			}
			if len(b) < 2048 || string(b[:4]) != "RIFF" || binary.LittleEndian.Uint32(b[24:]) != want || int(binary.LittleEndian.Uint32(b[40:])) != len(b)-44 {
				t.Fatalf("%s invalid WAV, size %d header %x", mind, len(b), b[:min(44, len(b))])
			}
			if round == 0 {
				for _, seen := range bySpeaker {
					if bytes.Equal(seen, b) {
						t.Fatal("duplicate speakers")
					}
				}
				bySpeaker[mind] = b
			}
			if round > 0 {
				elapsed = append(elapsed, took)
			}
			t.Logf("%s round %d, %d bytes rendered in %s", mind, round, len(b), took)
		}
	}
	slices.Sort(elapsed)
	t.Logf("warm n=%d, min=%s p50=%s max=%s", len(elapsed), elapsed[0], elapsed[len(elapsed)/2], elapsed[len(elapsed)-1])
}

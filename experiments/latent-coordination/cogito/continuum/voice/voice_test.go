package voice

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestTurnBoundsAndClose(t *testing.T) {
	e := New()
	defer e.Close()
	for _, input := range [][]byte{nil, {1}, make([]byte, 60*32000+2)} {
		if _, err := e.Transcribe(input); err == nil {
			t.Error("accepted invalid PCM")
		}
	}
	for _, tc := range [][2]string{{" ", "atlas"}, {"hello", "other"}, {strings.Repeat("x", 1025), "lumen"}} {
		if _, err := e.Speak(tc[0], tc[1]); err == nil {
			t.Error("accepted invalid utterance")
		}
	}
	if e.cmd != nil {
		t.Fatal("bad input launched the worker")
	}
	e.Close()
	if err := e.Start(); !errors.Is(err, context.Canceled) {
		t.Fatalf("start after close: %v", err)
	}
}

func TestStalledWorker(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("needs a local interpreter")
	}
	t.Setenv("VOICE_PYTHON", "python3")
	old := worker
	worker = "import time; time.sleep(60)"
	defer func() { worker = old }()
	e := New()
	defer e.Close()
	e.timeout = 150 * time.Millisecond
	if err := e.Start(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout, got %v", err)
	}
	if e.cmd != nil {
		t.Error("worker not reaped")
	}
}

func TestLocalSpeech(t *testing.T) {
	if os.Getenv("VOICE_INTEGRATION") != "1" {
		t.Skip("set VOICE_INTEGRATION=1 with speech dependencies installed")
	}
	e := New()
	defer e.Close()
	if err := e.Start(); err != nil {
		t.Fatal(err)
	}
	if got, err := e.Transcribe(make([]byte, 60*32000)); err != nil || got != "" {
		t.Fatalf("silence: %q, %v", got, err)
	}
	check := func(wav []byte, expected ...string) {
		t.Helper()
		cmd := exec.Command("ffmpeg", "-v", "error", "-f", "wav", "-i", "pipe:0", "-ar", "16000", "-ac", "1", "-f", "s16le", "pipe:1")
		cmd.Stdin = bytes.NewReader(wav)
		pcm, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		heard, err := e.Transcribe(pcm)
		t.Logf("heard %q in %s", heard, time.Since(start))
		if err != nil || !slices.Contains(expected, heard) {
			t.Errorf("wanted %q, heard %q, err %v", expected, heard, err)
		} else if heard != expected[0] {
			t.Logf("spelling mismatch: %q, transcript preserved", expected[0])
		}
	}
	for name, want := range map[string]string{"3": "three", "7": "seven"} {
		wav, err := os.ReadFile(filepath.Join("../../human/samples", name+"_jackson_0.wav"))
		if err != nil {
			t.Fatal(err)
		}
		check(wav, want)
	}
	for _, sentence := range []string{"My keys are in the blue bag.", "Where are my keys?", "Sam is the brother of Alice.", "Maya put the blue bag in the kitchen."} {
		var first []byte
		for _, speaker := range []string{"atlas", "lumen"} {
			start := time.Now()
			wav, err := e.Speak(sentence, speaker)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%s said %q in %s", speaker, sentence, time.Since(start))
			if binary.LittleEndian.Uint32(wav[24:]) != 24000 || binary.LittleEndian.Uint16(wav[22:]) != 1 || binary.LittleEndian.Uint16(wav[34:]) != 16 {
				t.Fatal("wrong WAV format")
			}
			if first == nil {
				first = wav
			} else if bytes.Equal(first, wav) {
				t.Error("duplicate audio")
			}
			want := strings.ToLower(strings.TrimRight(sentence, ".?"))
			// Only the sound can be recovered in isolation. Never merge
			// similarly named people automatically in the adapter.
			if strings.HasPrefix(want, "maya ") {
				check(wav, want, "maia "+strings.TrimPrefix(want, "maya "))
			} else {
				check(wav, want)
			}
		}
	}
}

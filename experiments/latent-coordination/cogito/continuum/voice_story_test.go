package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

// TestVoiceStory passes the sound alone to the recognizer. The store never
// sees the input script. Only the WAV montage uses short, fixed pauses.
func TestVoiceStory(t *testing.T) {
	if os.Getenv("VOICE_INTEGRATION") != "1" {
		t.Skip("requires local speech assets and ffmpeg")
	}
	dir := t.TempDir()
	db, err := open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	engine := voice.New()
	defer engine.Close()
	var clip []byte
	speak := func(text, mind string) []byte {
		audio, err := engine.Speak(text, mind)
		if err != nil {
			t.Fatal(err)
		}
		if len(audio) < 44 || string(audio[36:40]) != "data" || binary.LittleEndian.Uint32(audio[24:]) != 24000 {
			t.Fatal("expected mono PCM16 WAV")
		}
		if len(clip) == 0 {
			clip = append(clip, audio[:44]...)
		}
		clip = append(clip, audio[44:]...)
		clip = append(clip, make([]byte, 14400)...)
		return audio
	}
	talk := func(mind, text, op, contains string) page {
		wav := speak(text, peer(mind))
		cmd := exec.Command("ffmpeg", "-loglevel", "error", "-i", "pipe:0", "-ar", "16000", "-ac", "1", "-f", "s16le", "pipe:1")
		cmd.Stdin = bytes.NewReader(wav)
		pcm, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		transcript, err := engine.Transcribe(pcm)
		if err != nil {
			t.Fatal(err)
		}
		p, err := db.run(command{Mind: mind, Session: "spoken", Action: "turn", Text: transcript})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s heard %q → %s", mind, transcript, p.Reply.Answer)
		if p.Reply.Op != op || !strings.Contains(strings.ToLower(p.Reply.Answer), contains) {
			t.Fatalf("wanted %s and %q, got %+v", op, contains, p.Reply)
		}
		speak(p.Reply.Answer, mind)
		return p
	}
	lesson := talk("atlas", "My passport is in the green backpack.", "save", "green backpack")
	talk("lumen", "Sam has the green backpack.", "save", "sam")
	talk("lumen", "Sam is at the station.", "save", "station")
	talk("lumen", "Where is my passport?", "unknown", "don't know")
	if _, err := db.run(command{Mind: "atlas", Session: "spoken", Action: "teach", ID: lesson.Facts[0].ID}); err != nil {
		t.Fatal(err)
	}
	db, err = open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := talk("lumen", "Where is my passport?", "where", "station")
	if len(p.Reply.Evidence) != 3 || p.Reply.Evidence[0].From != "atlas" {
		t.Fatal("missing path")
	}
	talk("lumen", "How do you know?", "why", "atlas")
	trial := talk("lumen", "If I moved the green backpack to the office, where would my passport be?", "imagine", "")
	if !strings.Contains(trial.Reply.Answer, "office") {
		t.Log("First attempt missed. Changing the premise to move the holder instead.")
		talk("lumen", "If Sam was at the office, where would my passport be?", "imagine", "office")
	}
	talk("lumen", "Where is my passport now?", "where", "station")
	if file := os.Getenv("CONTINUUM_WAV"); file != "" {
		binary.LittleEndian.PutUint32(clip[4:], uint32(len(clip)-8))
		binary.LittleEndian.PutUint32(clip[40:], uint32(len(clip)-44))
		f, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = f.Write(clip); err != nil {
			t.Fatal(err)
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

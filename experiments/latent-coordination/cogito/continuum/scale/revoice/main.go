// Command revoice replays a locked evaluation set through local eSpeak NG or Kokoro
// and Zipformer. Run from scale with VOICE_PYTHON configured and ffmpeg on
// PATH. Use go run ./revoice -out fresh.jsonl to reproduce a separate copy.
// Add -synth kokoro for neural speech. Each clip gets a new recognition
// stream. Only audio reaches the recognizer.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/quickvoice"
	"github.com/WillBeebe/nectere/v2/experiments/latent-coordination/cogito/continuum/voice"
)

func main() {
	in := flag.String("in", "heldout.jsonl", "source panel")
	out := flag.String("out", "", "new replay file (default asr.jsonl or kokoro.jsonl)")
	synth := flag.String("synth", "espeak", "local speech synthesis (espeak or kokoro)")
	flag.Parse()
	if *synth != "espeak" && *synth != "kokoro" {
		log.Fatal("expected -synth espeak or -synth kokoro")
	}
	if *out == "" {
		*out = "asr.jsonl"
		if *synth == "kokoro" {
			*out = "kokoro.jsonl"
		}
	}
	if err := replay(*in, *out, *synth); err != nil {
		log.Fatal(err)
	}
}

func replay(in, out, synth string) error {
	f, err := os.Open(in)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := os.Lstat(out); !os.IsNotExist(err) {
		return fmt.Errorf("choose an unused output path, cannot create %q", out)
	}
	ctx := context.Background()
	start := time.Now()
	var engine *voice.Engine
	var speak func(string, string) ([]byte, error)
	if synth == "kokoro" {
		engine = voice.New()
		speak = engine.Speak
	} else {
		defer quickvoice.Close()
		if err := quickvoice.Warm(ctx); err != nil {
			return fmt.Errorf("warm eSpeak NG (check VOICE_PYTHON): %w", err)
		}
		engine = voice.NewStreaming()
		speak = func(src, speaker string) ([]byte, error) {
			return quickvoice.Speak(ctx, src, speaker)
		}
	}
	defer engine.Close()
	if err := engine.Start(); err != nil {
		return err
	}
	warmup := time.Since(start)
	var records bytes.Buffer
	enc := json.NewEncoder(&records)
	var elapsed []time.Duration
	var total time.Duration
	var samples, exact, blank, edits, words int
	var normEdits, normWords int
	speakers := [...]string{"atlas", "lumen", "nova"}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		i := len(elapsed)
		var row map[string]string
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			return fmt.Errorf("row %d: %w", i+1, err)
		}
		src := row["text"]
		if _, alreadyReplayed := row["original"]; alreadyReplayed || src == "" {
			return fmt.Errorf("row %d requires original panel text", i+1)
		}
		wav, err := speak(src, speakers[i%len(speakers)])
		if err != nil {
			return fmt.Errorf("render row %d: %w", i+1, err)
		}
		pcm, err := resample(ctx, wav)
		if err != nil {
			return fmt.Errorf("resample row %d: %w", i+1, err)
		}
		t := time.Now()
		heard, err := engine.Transcribe(pcm)
		d := time.Since(t)
		if err != nil {
			return fmt.Errorf("listen row %d: %w", i+1, err)
		}
		elapsed = append(elapsed, d)
		total += d
		samples += len(pcm) / 2
		row["original"], row["text"] = src, heard
		if err := enc.Encode(row); err != nil {
			return err
		}
		if src == heard {
			exact++
		}
		if heard == "" {
			blank++
		}
		words += len(strings.Fields(src))
		edits += wordEdits(strings.Fields(src), strings.Fields(heard))
		ref := normalized(src)
		normWords += len(ref)
		normEdits += wordEdits(ref, normalized(heard))
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if words == 0 || normWords == 0 {
		return errors.New("empty panel")
	}
	dest, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = records.WriteTo(dest)
	if err := errors.Join(err, dest.Close()); err != nil {
		return err
	}
	slices.Sort(elapsed)
	n := len(elapsed)
	fmt.Printf("rows=%d exact=%d blank=%d word_edits=%d words=%d wer=%.2f%%\n", n, exact, blank, edits, words, 100*float64(edits)/float64(words))
	fmt.Printf("synth=%s normalized_edits=%d normalized_words=%d normalized_wer=%.2f%%\n",
		synth, normEdits, normWords, 100*float64(normEdits)/float64(normWords))
	fmt.Printf("audio=%.3fs startup=%v replay=%v asr_total=%v asr_p50=%v asr_p95=%v\n",
		float64(samples)/16000, warmup, time.Since(start)-warmup, total, elapsed[(n-1)/2], elapsed[(95*n-1)/100])
	return nil
}

func resample(ctx context.Context, wav []byte) ([]byte, error) {
	// The eSpeak system voice fallback produces 22.05 kHz WAV. Reject it.
	if len(wav) < 44 || binary.LittleEndian.Uint32(wav[24:]) != 24000 {
		return nil, errors.New("expected 24 kHz audio")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", "-v", "error", "-f", "wav", "-i", "pipe:0", "-ar", "16000", "-ac", "1", "-f", "s16le", "pipe:1")
	cmd.Stdin = bytes.NewReader(wav)
	return cmd.Output()
}

// normalized is only for scoring. Keep original and ASR text unchanged on disk.
func normalized(s string) []string {
	return strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsPunct(r) {
			return -1
		}
		return unicode.ToLower(r)
	}, s))
}

// wordEdits counts insertions, deletions and substitutions on literal words.
func wordEdits(a, b []string) int {
	row := make([]int, len(b)+1)
	for j := range row {
		row[j] = j
	}
	for i, x := range a {
		prev := row[0]
		row[0] = i + 1
		for j, y := range b {
			cost := 0
			if x != y {
				cost = 1
			}
			prev, row[j+1] = row[j+1], min(prev+cost, row[j]+1, row[j+1]+1)
		}
	}
	return row[len(b)]
}

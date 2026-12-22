package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

var word = regexp.MustCompile(`[a-z]+`)

func cue(text string) string {
	// A standalone homophone is a common split for the spoken cue.
	if strings.Join(word.FindAllString(strings.ToLower(text), -1), " ") == "a part" {
		return "apart"
	}
	var heard string
	for _, w := range word.FindAllString(strings.ToLower(text), -1) {
		if w == "together" || w == "apart" {
			if heard != "" && heard != w {
				return ""
			}
			heard = w
		}
	}
	return heard
}

func transcribe(ctx context.Context, pcm []byte) (string, error) {
	text, err := speechText(ctx, pcm)
	return cue(text), err
}

func speechText(ctx context.Context, pcm []byte) (string, error) {
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	file, err := writer.CreateFormFile("file", "turn.wav")
	if err != nil {
		return "", err
	}
	binary.Write(file, binary.LittleEndian, struct {
		ID                 [4]byte
		Size               uint32
		Format             [8]byte
		ChunkSize          uint32
		Encoding, Channels uint16
		Rate, ByteRate     uint32
		Align, Bits        uint16
		Data               [4]byte
		Length             uint32
	}{[4]byte([]byte("RIFF")), uint32(len(pcm) + 36), [8]byte([]byte("WAVEfmt ")), 16, 1, 1, 16000, 32000, 2, 16, [4]byte([]byte("data")), uint32(len(pcm))})
	file.Write(pcm)
	writer.Close()
	req, err := http.NewRequestWithContext(ctx, "POST", "http://127.0.0.1:4189/v1/audio/transcriptions", &form)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())
	resp, err := local.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var out struct{ Text string }
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 16384)).Decode(&out) != nil {
		return "", errors.New("transcription unavailable")
	}
	return strings.TrimSpace(out.Text), nil
}

type state struct {
	Swarm struct {
		Title  string
		Status string
		Tasks  map[string]struct{ Status string }
	}
}

func (d *daemon) task(t turn) string {
	var s state
	if d.api("swarms/"+t.ID, nil, &s) != nil || s.Swarm.Title != label+t.Nonce || len(s.Swarm.Tasks) != 2 {
		return ""
	}
	return s.Swarm.Tasks["spec"].Status
}

// Timestamp selection happens before the network hop. Never substitute a
// generated caption, a repeated still, or silence if a source is absent.
func observations(m media, partial, final string) []timingapi.Step {
	steps := []timingapi.Step{{Kind: "still", Data: m.Still}}
	for i := range 2 {
		steps = append(steps, timingapi.Step{Kind: "video", Slot: &i, Data: m.Video[i]})
	}
	for i := range 2 {
		off := m.Sample[i] * 2
		steps = append(steps, timingapi.Step{Kind: "audio", Slot: &i, Data: m.PCM[off : off+640]})
	}
	rev := uint64(1)
	if partial != "" {
		steps = append(steps, timingapi.Step{Kind: "caption", Partial: true, Revision: rev, Text: partial})
		rev++
	}
	return append(steps, timingapi.Step{Kind: "caption", Text: final, Revision: rev}, timingapi.Step{Kind: "finish"})
}

func (d *daemon) receive(parent context.Context, t turn) result {
	if !sidRE.MatchString(t.ID) || len(t.Nonce) != len(rand.Text()) || !t.Media.valid() || d.task(t) != "waiting_deps" {
		return fail("The new remote task is unavailable.")
	}
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	m := t.Media
	partial, _ := transcribe(ctx, m.PCM[:len(m.PCM)/4*2])
	final, err := transcribe(ctx, m.PCM)
	if err != nil {
		return fail("Local speech recognition is unavailable.")
	}
	if final == "" {
		return fail("I couldn't hear one clear cue. Say together or apart.")
	}
	var data bytes.Buffer
	steps := observations(m, partial, final)
	for _, step := range steps {
		if json.NewEncoder(&data).Encode(step) != nil {
			return fail("Cannot prepare media.")
		}
	}
	home, _ := os.UserHomeDir()
	cmd := exec.CommandContext(ctx, filepath.Join(home, ".local/bin/nectere-voice"), "-nectere", d.base(), "-swarm", t.ID, "-timing", "-", "-hold-if-yes", "spec")
	cmd.Env = []string{"HOME=" + home, "NECTERE_TOKEN=" + d.Token}
	cmd.Stdin = &data
	raw, err := cmd.Output()
	if err != nil {
		return fail("Voice delivery failed. No automatic retry.")
	}
	r, ok := receipt(raw, len(steps))
	if !ok {
		return fail("Incomplete or inconsistent timing receipts.")
	}
	want := "waiting_deps"
	if r.Applied {
		want = "waiting_hold"
	}
	if d.task(t) != want {
		return fail("The remote graph did not confirm the result.")
	}
	return result{Cue: final, Verdict: r.Verdict, Receipt: r.Receipt, Applied: r.Applied, Checkpoint: r.Checkpoint, Frames: 3, PCMBytes: len(m.PCM)}
}

func receipt(raw []byte, count int) (timingapi.Reply, bool) {
	out := json.NewDecoder(bytes.NewReader(raw))
	var r timingapi.Reply
	for i := range count {
		r = timingapi.Reply{}
		if out.Decode(&r) != nil || r.Gaps != 0 || r.Dropped != 0 || r.Error != "" || r.Continuation != "" || i < count-1 && (r.Applied || r.Checkpoint) {
			return timingapi.Reply{}, false
		}
	}
	// The last observation sends four watermarks, one per track.
	if out.Decode(new(any)) != io.EOF || r.Receipt != uint64(count+3) || r.Applied != r.Checkpoint || r.Applied != (r.Verdict == "yes") {
		return timingapi.Reply{}, false
	}
	return r, (r.Status == "final" && (r.Verdict == "yes" || r.Verdict == "no")) || (r.Status == "abstain" && r.Verdict == "abstain")
}

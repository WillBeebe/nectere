package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Only aggregates leave this process. One fresh, temporary room per speaker.
type readingReport struct {
	Utterance      int     `json:"utterance"`
	PauseMS        int     `json:"pauseMs"`
	Speakers       int     `json:"speakers"`
	Exact          int     `json:"exact"`
	NoSpeech       int     `json:"noSpeech"`
	Words          int     `json:"words"`
	Edits          int     `json:"edits"`
	WERPercent     float64 `json:"werPercent"`
	FinishMedianMS float64 `json:"finishMedianMs"`
	FinishP95MS    float64 `json:"finishP95Ms"`
}

// LibriSpeech uses ASCII apostrophes. Treat curly apostrophes identically
// and avoid splitting a contraction into two words when removing them.
func words(text string) []string {
	text = strings.ReplaceAll(strings.ReplaceAll(text, "'", ""), "’", "")
	return strings.Fields(normalize(text))
}

func edits(ref, hyp []string) int {
	d := make([]int, len(hyp)+1)
	for j := range d {
		d[j] = j
	}
	for i, a := range ref {
		diag := d[0]
		d[0] = i + 1
		for j, b := range hyp {
			sub := diag
			if a != b {
				sub++
			}
			diag, d[j+1] = d[j+1], min(sub, d[j]+1, d[j+1]+1)
		}
	}
	return d[len(hyp)]
}

// The extracted hierarchy is speaker/chapter/speaker-chapter.trans.txt.
// Lexical order alone decides the chapter and indexed utterance. A missing
// recording is an error, never an invitation to substitute another sample.
func reading(dir string, index int) (string, []string, error) {
	chapters, err := os.ReadDir(dir)
	if err != nil {
		return "", nil, err
	}
	for _, chapter := range chapters {
		if !chapter.IsDir() {
			continue
		}
		stem := filepath.Base(dir) + "-" + chapter.Name()
		path := filepath.Join(dir, chapter.Name())
		data, err := os.ReadFile(filepath.Join(path, stem+".trans.txt"))
		if err != nil {
			return "", nil, err
		}
		var rows []string
		for line := range strings.Lines(string(data)) {
			if strings.TrimSpace(line) == "" {
				continue
			}
			key, text, ok := strings.Cut(line, " ")
			if !ok || !strings.HasPrefix(key, stem+"-") || filepath.Base(key) != key {
				return "", nil, errors.New("invalid LibriSpeech transcript ID")
			}
			rows = append(rows, key+" "+text)
		}
		slices.Sort(rows)
		if index < 1 || index > len(rows) {
			return "", nil, errors.New("missing requested utterance")
		}
		id, ref, _ := strings.Cut(rows[index-1], " ")
		terms := words(ref)
		if len(terms) == 0 {
			return "", nil, errors.New("missing reference words")
		}
		return filepath.Join(path, id+".flac"), terms, nil
	}
	return "", nil, errors.New("no chapter found")
}

func decodeFLAC(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ffmpeg", "-nostdin", "-v", "error", "-f", "flac", "-i", "pipe:0", "-t", "61", "-ar", "16000", "-ac", "1", "-f", "s16le", "pipe:1")
	cmd.Stdin = file
	var audio bytes.Buffer
	cmd.Stdout = &audio
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("decode FLAC: %w", err)
	}
	if audio.Len() == 0 || audio.Len() > 60000*bytesPerMS {
		return nil, errors.New("expected up to one minute of speech")
	}
	return audio.Bytes(), nil
}

func (l lab) readTurn(pcm []byte) (p update, err error) {
	var session struct{ Room string }
	if err = l.post("open", "", "", "", 0, nil, &session); err != nil {
		return p, err
	}
	if session.Room == "" {
		return p, errors.New("missing room")
	}
	defer func() { err = errors.Join(err, l.post("close", session.Room, "", "", 0, nil, &struct{}{})) }()
	return l.turn(session.Room, "atlas", pcm)
}

func (l lab) readSpeech(root string, index int) (readingReport, error) {
	r := readingReport{PauseMS: l.pause, Utterance: index}
	u, err := url.Parse(l.origin)
	if err != nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		return r, errors.New("test-clean requires a numeric loopback origin")
	}
	speakers, err := os.ReadDir(root)
	if err != nil {
		return r, err
	}
	var times []time.Duration
	for _, speaker := range speakers {
		if !speaker.IsDir() {
			continue
		}
		path, reference, err := reading(filepath.Join(root, speaker.Name()), index)
		if err != nil {
			return r, fmt.Errorf("speaker %s: %w", speaker.Name(), err)
		}
		pcm, err := decodeFLAC(path)
		if err != nil {
			return r, fmt.Errorf("speaker %s: %w", speaker.Name(), err)
		}
		p, err := l.readTurn(pcm)
		if err != nil {
			return r, fmt.Errorf("speaker %s: %w", speaker.Name(), err)
		}
		heard := words(p.Transcript)
		r.Speakers++
		r.Words += len(reference)
		n := edits(reference, heard)
		r.Edits += n
		if n == 0 {
			r.Exact++
		}
		if len(heard) == 0 {
			r.NoSpeech++
		}
		times = append(times, p.finishTime)
	}
	if r.Speakers == 0 {
		return r, errors.New("no test-clean speakers found")
	}
	r.WERPercent = 100 * float64(r.Edits) / float64(r.Words)
	slices.Sort(times)
	n := len(times)
	// Wall time of /finish only. Median and nearest-rank 95th percentile.
	r.FinishMedianMS = float64(times[(n-1)/2]+times[n/2]) / 2e6
	r.FinishP95MS = float64(times[(95*n-1)/100]) / 1e6
	return r, nil
}

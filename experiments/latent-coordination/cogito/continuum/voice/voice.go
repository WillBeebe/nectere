// Package voice provides a resident, offline speech adapter for English turns.
// Each recognition starts from a fresh stream. Conversation state stays in Go.
package voice

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unicode/utf8"
)

//go:embed worker.py
var worker string

// Engine serializes requests to a single pair of resident ONNX models.
type Engine struct {
	ctx        context.Context
	stop       context.CancelFunc
	slot       chan struct{}
	cmd        *exec.Cmd
	in         *json.Encoder
	out        *bufio.Scanner
	timeout    time.Duration
	streams    map[string]activeStream // guarded by slot
	lazySpeech bool
}

func New() *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{ctx: ctx, stop: cancel, slot: make(chan struct{}, 1), timeout: 45 * time.Second, streams: make(map[string]activeStream)}
}

// NewStreaming starts the recognizer without rendering throwaway voice
// samples. Neural synthesis runs only when someone requests an audio clip.
func NewStreaming() *Engine {
	e := New()
	e.lazySpeech = true
	return e
}

type request struct {
	Op      string   `json:"op"`
	PCM     []byte   `json:"pcm,omitempty"`
	Text    string   `json:"text,omitempty"`
	Mind    string   `json:"mind,omitempty"`
	ID      string   `json:"id,omitempty"`
	Begin   bool     `json:"begin,omitempty"`
	Final   bool     `json:"final,omitempty"`
	Expired []string `json:"expired,omitempty"`
}

type response struct {
	Ready   bool
	Text    string
	WAV     []byte
	Error   string
	Voiced  bool
	QuietMS int
}

// Start verifies local assets and warms the configured models. It is safe to call
// concurrently with Transcribe and Speak, which also start the engine lazily.
func (e *Engine) Start() error {
	_, err := e.call(request{})
	return err
}

// Transcribe accepts at most 60 seconds of 16 kHz little-endian mono PCM16.
// A silent turn yields an empty string.
func (e *Engine) Transcribe(pcm []byte) (string, error) {
	if len(pcm) == 0 || len(pcm)%2 != 0 || len(pcm) > 60*16000*2 {
		return "", errors.New("expected up to 60 seconds of whole PCM16 samples")
	}
	res, err := e.call(request{Op: "listen", PCM: pcm})
	return res.Text, err
}

// Speak returns a 24 kHz mono PCM16 WAV for atlas, lumen or nova.
func (e *Engine) Speak(text, mind string) ([]byte, error) {
	if mind != "atlas" && mind != "lumen" && mind != "nova" {
		return nil, errors.New("unknown speaker")
	}
	text = strings.TrimSpace(text)
	if text == "" || !utf8.ValidString(text) || utf8.RuneCountInString(text) > 1024 {
		return nil, errors.New("expected 1 to 1024 characters of speech")
	}
	res, err := e.call(request{Op: "say", Text: text, Mind: mind})
	if err == nil && (len(res.WAV) <= 44 || string(res.WAV[:4]) != "RIFF" || string(res.WAV[8:12]) != "WAVE") {
		return nil, errors.New("invalid speech audio")
	}
	return res.WAV, err
}

// Close interrupts pending work and reaps the worker.
func (e *Engine) Close() {
	e.stop()
	e.slot <- struct{}{}
	e.reap()
	<-e.slot
}

func (e *Engine) reap() {
	if e.cmd != nil {
		_ = e.cmd.Process.Kill()
		_ = e.cmd.Wait()
		e.cmd, e.in, e.out = nil, nil, nil
	}
}

func (e *Engine) call(req request) (response, error) {
	ctx, cancel := context.WithTimeout(e.ctx, e.timeout)
	defer cancel()
	select {
	case e.slot <- struct{}{}:
		defer func() { <-e.slot }()
	case <-ctx.Done():
		return response{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return response{}, err
	}
	if req.Op == "discard" {
		delete(e.streams, req.ID)
		if e.cmd == nil {
			return response{}, nil
		}
	}
	if req.Op == "feed" {
		if err := e.prepare(&req, time.Now()); err != nil {
			return response{}, err
		}
	}
	// Cancelling a stalled pipe requires terminating its owner. Wait for
	// cancellation before handing this worker to the next caller.
	cold := e.cmd == nil
	if cold {
		if err := e.launch(); err != nil {
			return response{}, err
		}
	}
	proc := e.cmd.Process
	killed := make(chan struct{})
	disarm := context.AfterFunc(ctx, func() {
		_ = proc.Kill()
		close(killed)
	})
	res, err := e.exchange(req, cold)
	if !disarm() {
		<-killed
		err = ctx.Err()
	}
	if err != nil {
		e.reap()
		return response{}, fmt.Errorf("local speech: %w", err)
	}
	if res.Error != "" {
		return response{}, errors.New(res.Error)
	}
	return res, nil
}

func (e *Engine) exchange(req request, cold bool) (response, error) {
	if cold {
		ready, err := e.read()
		if err != nil {
			return response{}, err
		}
		if ready.Error != "" {
			return response{}, errors.New(ready.Error)
		}
		if !ready.Ready {
			return response{}, errors.New("speech worker did not initialize")
		}
	}
	if req.Op == "" {
		return response{}, nil
	}
	if err := e.in.Encode(req); err != nil {
		return response{}, err
	}
	return e.read()
}

func (e *Engine) read() (response, error) {
	if !e.out.Scan() {
		if err := e.out.Err(); err != nil {
			return response{}, err
		}
		return response{}, errors.New("speech worker exited, check VOICE_PYTHON and the offline models")
	}
	var res response
	err := json.Unmarshal(e.out.Bytes(), &res)
	return res, err
}

func (e *Engine) launch() error {
	python := os.Getenv("VOICE_PYTHON")
	if python == "" {
		python = "python3"
	}
	_, file, _, _ := runtime.Caller(0)
	cogito := filepath.Clean(filepath.Join(filepath.Dir(file), "../.."))
	checkout := os.Getenv("COGITAMUS")
	if checkout == "" {
		checkout = filepath.Join(cogito, "../../../../cogitamus")
	}
	args := []string{"-IBu", "-c", worker, filepath.Join(checkout, "lab/talk"), filepath.Join(cogito, "talk")}
	if e.lazySpeech {
		args = append(args, "--streaming")
	}
	cmd := exec.CommandContext(e.ctx, python, args...)
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		in.Close()
		return err
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start VOICE_PYTHON: %w", err)
	}
	e.cmd, e.in, e.out = cmd, json.NewEncoder(in), bufio.NewScanner(out)
	e.out.Buffer(nil, 16<<20)
	return nil
}

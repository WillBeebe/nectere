// Package voice provides a resident, self-contained offline speech engine for
// English turns, shared across Nectere and the Cogitamus voice labs.
// ASR and TTS run in decoupled worker processes over binary length-prefixed
// pipes so neural synthesis never blocks live recognition.
package voice

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"
	"unicode/utf8"
)

//go:embed worker.py
var worker string

//go:embed silence_model.json
var silenceModel string

var validMinds = map[string]bool{
	"atlas": true, "lumen": true, "nova": true, "orion": true,
	"vega": true, "lyra": true, "cyrus": true, "echo": true,
	"solis": true, "kepler": true, "mira": true, "zenith": true,
}

const (
	maxHeaderBytes  = 64 << 10
	maxPayloadBytes = 16 << 20
)

type pipeWorker struct {
	cmd *exec.Cmd
	in  *bufio.Writer
	out *bufio.Reader
}

func (p *pipeWorker) reap() {
	if p.cmd != nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		p.cmd, p.in, p.out = nil, nil, nil
	}
}

// Engine coordinates decoupled resident ASR and TTS workers over binary pipes.
type Engine struct {
	ctx        context.Context
	stop       context.CancelFunc
	slot       chan struct{} // serializes ASR worker
	ttsSlot    chan struct{} // serializes TTS worker independently of ASR
	cmd        *exec.Cmd     // mirrors asr.cmd for existing unit test inspection
	asr        pipeWorker
	tts        pipeWorker
	timeout    time.Duration
	streams    map[string]activeStream // guarded by slot
	lazySpeech bool
}

func New() *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{
		ctx:     ctx,
		stop:    cancel,
		slot:    make(chan struct{}, 1),
		ttsSlot: make(chan struct{}, 1),
		timeout: 45 * time.Second,
		streams: make(map[string]activeStream),
	}
}

// NewStreaming starts the ASR recognizer immediately and warms the decoupled
// neural TTS worker asynchronously in the background so startup stays fast
// while eliminating first-call synthesis latency.
func NewStreaming() *Engine {
	e := New()
	e.lazySpeech = true
	return e
}

type request struct {
	Op      string   `json:"op"`
	PCM     []byte   `json:"-"` // carried as raw binary frame payload, never base64
	Text    string   `json:"text,omitempty"`
	Mind    string   `json:"mind,omitempty"`
	ID      string   `json:"id,omitempty"`
	Begin   bool     `json:"begin,omitempty"`
	Final   bool     `json:"final,omitempty"`
	Expired []string `json:"expired,omitempty"`
}

type response struct {
	Ready   bool   `json:"ready"`
	Text    string `json:"text"`
	Rate    uint32 `json:"rate"`
	Chunk   bool   `json:"chunk"`
	Done    bool   `json:"done"`
	Error   string `json:"error"`
	Voiced  bool   `json:"voiced"`
	QuietMS int    `json:"quietMS"`
	Payload []byte `json:"-"`
}

// Start verifies local assets and warms the ASR worker. In streaming mode it
// also warms the dedicated TTS worker asynchronously in the background.
func (e *Engine) Start() error {
	if _, err := e.callASR(request{}); err != nil {
		return err
	}
	if e.lazySpeech {
		go func() { _, _ = e.callTTS(e.ctx, request{}, nil) }()
	}
	return nil
}

// WarmTTS synchronously initializes and warms the dedicated TTS worker.
func (e *Engine) WarmTTS(ctx context.Context) error {
	_, err := e.callTTS(ctx, request{}, nil)
	return err
}

// Transcribe accepts at most 60 seconds of 16 kHz little-endian mono PCM16.
// A silent turn yields an empty string.
func (e *Engine) Transcribe(pcm []byte) (string, error) {
	if len(pcm) == 0 || len(pcm)%2 != 0 || len(pcm) > 60*16000*2 {
		return "", errors.New("expected up to 60 seconds of whole PCM16 samples")
	}
	res, err := e.callASR(request{Op: "listen", PCM: pcm})
	return res.Text, err
}

func validateSpeak(text, mind string) (string, error) {
	if !validMinds[mind] {
		return "", errors.New("unknown speaker")
	}
	text = strings.TrimSpace(text)
	if text == "" || !utf8.ValidString(text) || utf8.RuneCountInString(text) > 1024 {
		return "", errors.New("expected 1 to 1024 characters of speech")
	}
	return text, nil
}

// Speak returns a 24 kHz mono PCM16 WAV for atlas, lumen or nova.
func (e *Engine) Speak(text, mind string) ([]byte, error) {
	text, err := validateSpeak(text, mind)
	if err != nil {
		return nil, err
	}
	res, err := e.callTTS(e.ctx, request{Op: "say", Text: text, Mind: mind}, nil)
	if err != nil {
		return nil, err
	}
	if len(res.Payload) == 0 || len(res.Payload)%2 != 0 {
		return nil, errors.New("invalid speech audio")
	}
	rate := res.Rate
	if rate == 0 {
		rate = 24000
	}
	return wrapWAV(res.Payload, rate), nil
}

// SpeakStream synthesizes text in natural clauses and delivers each raw 24 kHz
// mono PCM16 chunk to onChunk as soon as it is ready.
func (e *Engine) SpeakStream(ctx context.Context, text, mind string, onChunk func(pcm []byte, rate uint32) error) error {
	text, err := validateSpeak(text, mind)
	if err != nil {
		return err
	}
	_, err = e.callTTS(ctx, request{Op: "say_stream", Text: text, Mind: mind}, onChunk)
	return err
}

// Close interrupts pending work and reaps both workers.
func (e *Engine) Close() {
	e.stop()
	e.slot <- struct{}{}
	e.asr.reap()
	e.cmd = nil
	<-e.slot

	e.ttsSlot <- struct{}{}
	e.tts.reap()
	<-e.ttsSlot
}

func (e *Engine) call(req request) (response, error) {
	return e.callASR(req)
}

func (e *Engine) callASR(req request) (response, error) {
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
		if e.asr.cmd == nil {
			return response{}, nil
		}
	}
	if req.Op == "feed" {
		if err := e.prepare(&req, time.Now()); err != nil {
			return response{}, err
		}
	}
	cold := e.asr.cmd == nil
	if cold {
		if err := e.launchWorker(&e.asr, "asr"); err != nil {
			return response{}, err
		}
		e.cmd = e.asr.cmd
	}
	proc := e.asr.cmd.Process
	killed := make(chan struct{})
	disarm := context.AfterFunc(ctx, func() {
		_ = proc.Kill()
		close(killed)
	})
	res, err := exchange(&e.asr, req, cold, nil)
	if !disarm() {
		<-killed
		err = ctx.Err()
	}
	if err != nil {
		e.asr.reap()
		e.cmd = nil
		return response{}, fmt.Errorf("local speech: %w", err)
	}
	if res.Error != "" {
		return response{}, errors.New(res.Error)
	}
	return res, nil
}

func (e *Engine) callTTS(parent context.Context, req request, onChunk func([]byte, uint32) error) (response, error) {
	if parent == nil {
		parent = e.ctx
	}
	ctx, cancel := context.WithTimeout(e.ctx, e.timeout)
	defer cancel()
	if parent != e.ctx {
		stopParent := context.AfterFunc(parent, cancel)
		defer stopParent()
	}
	select {
	case e.ttsSlot <- struct{}{}:
		defer func() { <-e.ttsSlot }()
	case <-ctx.Done():
		return response{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return response{}, err
	}
	cold := e.tts.cmd == nil
	if cold {
		if err := e.launchWorker(&e.tts, "tts"); err != nil {
			return response{}, err
		}
	}
	proc := e.tts.cmd.Process
	killed := make(chan struct{})
	disarm := context.AfterFunc(ctx, func() {
		_ = proc.Kill()
		close(killed)
	})
	res, err := exchange(&e.tts, req, cold, onChunk)
	if !disarm() {
		<-killed
		err = ctx.Err()
	}
	if err != nil {
		e.tts.reap()
		return response{}, fmt.Errorf("local speech: %w", err)
	}
	if res.Error != "" {
		return response{}, errors.New(res.Error)
	}
	return res, nil
}

func exchange(w *pipeWorker, req request, cold bool, onChunk func([]byte, uint32) error) (response, error) {
	if cold {
		ready, err := readFrame(w.out)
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
	if err := writeFrame(w.in, req, req.PCM); err != nil {
		return response{}, err
	}
	if req.Op == "say_stream" {
		for {
			res, err := readFrame(w.out)
			if err != nil {
				return response{}, err
			}
			if res.Error != "" {
				return res, nil
			}
			if res.Done {
				return res, nil
			}
			if res.Chunk && len(res.Payload) > 0 && onChunk != nil {
				rate := res.Rate
				if rate == 0 {
					rate = 24000
				}
				if err := onChunk(res.Payload, rate); err != nil {
					return response{}, err
				}
			}
		}
	}
	return readFrame(w.out)
}

func writeFrame(w *bufio.Writer, hdr request, payload []byte) error {
	rawHdr, err := json.Marshal(hdr)
	if err != nil {
		return err
	}
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(rawHdr)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	if _, err := w.Write(rawHdr); err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return w.Flush()
}

func readFrame(r *bufio.Reader) (response, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return response{}, errors.New("speech worker exited, check VOICE_PYTHON and the offline models")
		}
		return response{}, err
	}
	hdrLen := binary.LittleEndian.Uint32(lenBuf[:])
	if hdrLen == 0 || hdrLen > maxHeaderBytes {
		return response{}, errors.New("invalid speech frame header size")
	}
	hdrBytes := make([]byte, hdrLen)
	if _, err := io.ReadFull(r, hdrBytes); err != nil {
		return response{}, err
	}
	var res response
	if err := json.Unmarshal(hdrBytes, &res); err != nil {
		return response{}, err
	}
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return response{}, err
	}
	binLen := binary.LittleEndian.Uint32(lenBuf[:])
	if binLen > maxPayloadBytes {
		return response{}, errors.New("speech payload exceeds limit")
	}
	if binLen > 0 {
		res.Payload = make([]byte, binLen)
		if _, err := io.ReadFull(r, res.Payload); err != nil {
			return response{}, err
		}
	}
	return res, nil
}

func (e *Engine) launchWorker(w *pipeWorker, role string) error {
	python := os.Getenv("VOICE_PYTHON")
	if python == "" {
		python = "python3"
	}
	args := []string{"-IBu", "-c", worker, "--role", role}
	if e.lazySpeech {
		args = append(args, "--streaming")
	}
	cmd := exec.CommandContext(e.ctx, python, args...)
	if role == "asr" && silenceModel != "" {
		cmd.Env = append(os.Environ(), "COGITAMUS_SILENCE_MODEL_JSON="+silenceModel)
	}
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
	w.cmd = cmd
	w.in = bufio.NewWriterSize(in, 64<<10)
	w.out = bufio.NewReaderSize(out, 64<<10)
	return nil
}

func wrapWAV(pcm []byte, rate uint32) []byte {
	out := make([]byte, 44+len(pcm))
	copy(out[0:4], "RIFF")
	binary.LittleEndian.PutUint32(out[4:8], uint32(36+len(pcm)))
	copy(out[8:16], "WAVEfmt ")
	binary.LittleEndian.PutUint32(out[16:20], 16)
	binary.LittleEndian.PutUint16(out[20:22], 1) // PCM
	binary.LittleEndian.PutUint16(out[22:24], 1) // mono
	binary.LittleEndian.PutUint32(out[24:28], rate)
	binary.LittleEndian.PutUint32(out[28:32], rate*2)
	binary.LittleEndian.PutUint16(out[32:34], 2)  // block align
	binary.LittleEndian.PutUint16(out[34:36], 16) // bits per sample
	copy(out[36:40], "data")
	binary.LittleEndian.PutUint32(out[40:44], uint32(len(pcm)))
	copy(out[44:], pcm)
	return out
}

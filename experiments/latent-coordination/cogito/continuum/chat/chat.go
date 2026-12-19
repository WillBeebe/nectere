// Package chat runs the existing, offline MLX decoder. The caller selects the
// entire context on every request. The worker keeps weights across requests.
package chat

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Engine struct {
	ctx     context.Context
	stop    context.CancelFunc
	slot    chan struct{}
	command func() (*exec.Cmd, error)
	timeout time.Duration
	cmd     *exec.Cmd
	in      *json.Encoder
	out     *bufio.Scanner
}

func New() *Engine {
	ctx, stop := context.WithCancel(context.Background())
	return &Engine{ctx: ctx, stop: stop, slot: make(chan struct{}, 1), command: decoder, timeout: 45 * time.Second}
}

// decoder is launched from the continuum directory. The local script accepts
// no adapter here and loads only existing weights. Stderr is discarded.
func decoder() (*exec.Cmd, error) {
	cache := os.Getenv("COGITO_CACHE")
	if cache == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		cache = filepath.Join(home, "Library", "Caches", "cogito-live")
	}
	cmd := exec.Command(filepath.Join(cache, "env", "bin", "python"), "-IBu", filepath.Join("..", "live", "decoder.py"))
	cmd.Env = append(os.Environ(), "COGITO_CACHE="+cache, "COGITO_MODEL_DIR=large",
		"HF_HUB_OFFLINE=1", "HF_HUB_DISABLE_TELEMETRY=1", "TOKENIZERS_PARALLELISM=false")
	return cmd, nil
}

func (e *Engine) launch() error {
	cmd, err := e.command()
	if err != nil {
		return err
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
		return err
	}
	e.cmd, e.in, e.out = cmd, json.NewEncoder(in), bufio.NewScanner(out)
	return nil
}

// Start warms the model. Ask also starts the worker on demand.
func (e *Engine) Start() error {
	_, err := e.call(nil)
	return err
}

// Ask returns only a complete, delimited reply. Limits include queueing time.
func (e *Engine) Ask(messages []Message) (string, error) {
	if len(messages) == 0 || len(messages) > 256 {
		return "", errors.New("chat: expected 1 to 256 messages")
	}
	remaining := 64 << 10
	for _, m := range messages {
		remaining -= len(m.Content)
		if (m.Role != "user" && m.Role != "assistant" && m.Role != "system") ||
			remaining < 0 || !utf8.ValidString(m.Content) {
			return "", errors.New("chat: invalid or oversized message list")
		}
	}
	return e.call(messages)
}

// Close interrupts any in-flight request and waits for the process to exit.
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

func (e *Engine) call(messages []Message) (string, error) {
	ctx, cancel := context.WithTimeout(e.ctx, e.timeout)
	defer cancel()
	select {
	case e.slot <- struct{}{}:
		defer func() { <-e.slot }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	cold := e.cmd == nil
	if cold {
		if err := e.launch(); err != nil {
			return "", err
		}
	}
	// Terminating this specific process unblocks both reads and writes. A
	// timed-out generation can never become the next caller's response.
	proc := e.cmd.Process
	disarm := context.AfterFunc(ctx, func() { _ = proc.Kill() })
	result, err := e.exchange(cold, messages)
	if !disarm() {
		err = ctx.Err()
	}
	if err != nil {
		e.reap()
		return "", err
	}
	return result, nil
}

func (e *Engine) exchange(cold bool, messages []Message) (string, error) {
	if cold && (!e.out.Scan() || e.out.Text() != "ready") {
		return "", errors.New("chat: offline decoder did not initialize")
	}
	if messages == nil {
		return "", nil
	}
	if err := e.in.Encode(messages); err != nil {
		return "", err
	}
	var reply strings.Builder
	for e.out.Scan() {
		if e.out.Text() == "null" {
			if s := strings.TrimSpace(reply.String()); s != "" {
				return s, nil
			}
			break
		}
		var delta string
		if json.Unmarshal(e.out.Bytes(), &delta) != nil || reply.Len()+len(delta) > 64<<10 {
			break
		}
		reply.WriteString(delta)
	}
	// Never echo model output, diagnostics or user messages in errors.
	return "", errors.New("chat: incomplete or invalid decoder response")
}

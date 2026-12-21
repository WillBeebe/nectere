// Package codex implements the OpenAI Codex app-server JSON-RPC 2.0 host
// Driver for internal/harness, self-registering "codex" at package init time.
package codex

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	defaultShutdownGrace = 2 * time.Second
	maxStderrTailBytes   = 16 << 10
)

var (
	// ErrOffline indicates a Codex driver has no active transport/connection.
	ErrOffline = fmt.Errorf("codex: %w", harness.ErrOffline)
	// ErrClosed indicates an operation was attempted after Driver.Close.
	ErrClosed = fmt.Errorf("codex: %w", harness.ErrClosed)

	sentinel429Once sync.Once
	sentinel429Err  error
)

// Transport abstracts a line-delimited bidirectional JSON-RPC 2.0 stream
// (such as `codex app-server` over stdio or an in-memory mock for tests).
type Transport interface {
	Send(ctx context.Context, payload []byte) error
	Receive(ctx context.Context) ([]byte, error)
	Close() error
}

// RPCError represents a JSON-RPC 2.0 error returned by codex app-server.
type RPCError struct {
	Method  string
	Code    int
	Message string
	Data    json.RawMessage
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("codex rpc %s (code %d): %s", e.Method, e.Code, e.Message)
}

// RateLimitError represents an HTTP 429 / quota rate limit returned by
// codex app-server and satisfies lsclient.IsRateLimitErr(err).
type RateLimitError struct {
	Method  string
	Code    int
	Message string
}

func (e *RateLimitError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("codex rate limit (%s, code %d): %s", e.Method, e.Code, e.Message)
}

// Unwrap exposes a cached lsclient 429 error so lsclient.IsRateLimitErr returns true
// without modifying internal/lsclient.
func (e *RateLimitError) Unwrap() []error {
	if base := canonicalLS429Sentinel(); base != nil {
		return []error{base}
	}
	return nil
}

func canonicalLS429Sentinel() error {
	sentinel429Once.Do(func() {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return
		}
		srv := &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"rate limited"}`))
			}),
		}
		go func() { _ = srv.Serve(ln) }()
		defer func() {
			_ = srv.Close()
			_ = ln.Close()
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sentinel429Err = lsclient.New("http://"+ln.Addr().String(), "codex-probe").
			SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID: "codex-429-probe",
				Prompt:    "probe",
			})
	})
	return sentinel429Err
}

// SubprocessConfig configures SubprocessTransport spawning `codex app-server`.
type SubprocessConfig struct {
	Binary   string
	Args     []string
	WorkDir  string
	ExtraEnv map[string]string
}

// SubprocessTransport manages a `codex app-server` child process over stdio.
type SubprocessTransport struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader

	writeMu sync.Mutex
	waitMu  sync.Mutex
	doneCh  chan struct{}
	waitErr error

	stderrMu  sync.Mutex
	stderrBuf []byte

	closeOnce sync.Once
	closed    atomic.Bool
}

// StartSubprocessTransport spawns `codex app-server` using activeconv.SanitizedSubprocessEnv.
func StartSubprocessTransport(ctx context.Context, cfg SubprocessConfig) (*SubprocessTransport, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = "codex"
	}
	args := buildAppServerArgs(cfg.Args)
	cmd := exec.Command(bin, args...)
	if wd := strings.TrimSpace(cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), flattenEnvMap(cfg.ExtraEnv))

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("codex: stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("codex: stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("codex: stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("codex: start %q: %w", bin, err)
	}

	st := &SubprocessTransport{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReaderSize(stdout, 64*1024),
		doneCh: make(chan struct{}),
	}
	go st.drainStderr(stderr)
	go func() {
		err := cmd.Wait()
		st.waitMu.Lock()
		st.waitErr = err
		st.waitMu.Unlock()
		close(st.doneCh)
	}()
	return st, nil
}

func buildAppServerArgs(custom []string) []string {
	if len(custom) == 0 {
		return []string{"app-server"}
	}
	if custom[0] == "app-server" {
		return slices.Clone(custom)
	}
	args := make([]string, 0, len(custom)+1)
	args = append(args, "app-server")
	args = append(args, custom...)
	return args
}

func flattenEnvMap(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if k != "" {
			out = append(out, k+"="+env[k])
		}
	}
	return out
}

func (s *SubprocessTransport) drainStderr(r io.Reader) {
	buf := make([]byte, 4096)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			s.stderrMu.Lock()
			s.stderrBuf = append(s.stderrBuf, buf[:n]...)
			if len(s.stderrBuf) > maxStderrTailBytes {
				s.stderrBuf = slices.Clone(s.stderrBuf[len(s.stderrBuf)-maxStderrTailBytes:])
			}
			s.stderrMu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func (s *SubprocessTransport) stderrTail() string {
	s.stderrMu.Lock()
	defer s.stderrMu.Unlock()
	return strings.TrimSpace(string(s.stderrBuf))
}

func (s *SubprocessTransport) Send(ctx context.Context, payload []byte) error {
	if s == nil || s.closed.Load() {
		return ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	line := make([]byte, len(payload)+1)
	copy(line, payload)
	line[len(payload)] = '\n'

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	if _, err := s.stdin.Write(line); err != nil {
		return fmt.Errorf("codex: write stdin: %w", err)
	}
	return nil
}

func (s *SubprocessTransport) Receive(ctx context.Context) ([]byte, error) {
	if s == nil || s.closed.Load() {
		return nil, io.EOF
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	line, err := s.stdout.ReadBytes('\n')
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) > 0 {
		return trimmed, nil
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			if tail := s.stderrTail(); tail != "" && !s.closed.Load() {
				return nil, fmt.Errorf("%w (stderr: %s)", io.EOF, tail)
			}
		}
		return nil, err
	}
	// Empty blank line: recurse/read next line.
	return s.Receive(ctx)
}

func (s *SubprocessTransport) Close() error {
	if s == nil {
		return nil
	}
	var retErr error
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		_ = s.stdin.Close()
		timer := time.NewTimer(defaultShutdownGrace)
		defer timer.Stop()
		select {
		case <-s.doneCh:
		case <-timer.C:
			if s.cmd != nil && s.cmd.Process != nil {
				_ = s.cmd.Process.Kill()
			}
			<-s.doneCh
		}
		s.waitMu.Lock()
		if !errors.Is(s.waitErr, os.ErrProcessDone) {
			retErr = s.waitErr
		}
		s.waitMu.Unlock()
	})
	return retErr
}

// --- JSON-RPC 2.0 Client ---

type rpcWireError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type rpcWireMessage struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcWireError   `json:"error,omitempty"`
}

type rpcCallOutcome struct {
	result json.RawMessage
	err    error
}

type notificationHandler func(method string, params json.RawMessage)
type serverRequestHandler func(id json.RawMessage, method string, params json.RawMessage)

type rpcClient struct {
	tr Transport

	nextID atomic.Int64

	pendingMu sync.Mutex
	pending   map[string]chan rpcCallOutcome

	hookMu        sync.RWMutex
	onRateLimit   func(method string, status int)
	onNotify      notificationHandler
	onServerReq   serverRequestHandler
	onTransportEo func(error)

	closed    atomic.Bool
	closeOnce sync.Once
	doneCh    chan struct{}
}

func newRPCClient(tr Transport, onNotify notificationHandler, onServerReq serverRequestHandler, onEOF func(error)) *rpcClient {
	c := &rpcClient{
		tr:            tr,
		pending:       make(map[string]chan rpcCallOutcome),
		onNotify:      onNotify,
		onServerReq:   onServerReq,
		onTransportEo: onEOF,
		doneCh:        make(chan struct{}),
	}
	go c.readLoop()
	return c
}

func (c *rpcClient) SetOnRateLimit(fn func(path string, status int)) {
	c.hookMu.Lock()
	c.onRateLimit = fn
	c.hookMu.Unlock()
}

func (c *rpcClient) fireRateLimit(method string) {
	c.hookMu.RLock()
	fn := c.onRateLimit
	c.hookMu.RUnlock()
	if fn != nil {
		fn(method, http.StatusTooManyRequests)
	}
}

func (c *rpcClient) Initialize(ctx context.Context) error {
	params := map[string]any{
		"clientInfo": map[string]any{
			"name":    "nectere",
			"title":   "Nectere Swarm Orchestrator",
			"version": activeconv.BinaryVersion,
		},
		"capabilities": map[string]any{
			"experimentalApi": true,
		},
	}
	var resp json.RawMessage
	if err := c.Call(ctx, "initialize", params, &resp); err != nil {
		return fmt.Errorf("codex initialize: %w", err)
	}
	if err := c.Notify(ctx, "initialized", map[string]any{}); err != nil {
		return fmt.Errorf("codex initialized notification: %w", err)
	}
	return nil
}

func (c *rpcClient) Call(ctx context.Context, method string, params any, out any) error {
	if c == nil {
		return ErrOffline
	}
	if c.closed.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	idNum := c.nextID.Add(1)
	idRaw, _ := json.Marshal(idNum)
	idKey := canonicalIDKey(idRaw)

	env := struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Method  string          `json:"method"`
		Params  any             `json:"params,omitempty"`
	}{
		JSONRPC: "2.0",
		ID:      idRaw,
		Method:  method,
		Params:  params,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("codex marshal %s: %w", method, err)
	}

	ch := make(chan rpcCallOutcome, 1)
	c.pendingMu.Lock()
	if c.closed.Load() {
		c.pendingMu.Unlock()
		return ErrClosed
	}
	c.pending[idKey] = ch
	c.pendingMu.Unlock()

	cleanupPending := func() {
		c.pendingMu.Lock()
		delete(c.pending, idKey)
		c.pendingMu.Unlock()
	}

	if err := c.tr.Send(ctx, payload); err != nil {
		cleanupPending()
		return err
	}

	select {
	case outcome := <-ch:
		if outcome.err != nil {
			var rle *RateLimitError
			if errors.As(outcome.err, &rle) && rle.Method == "" {
				rle.Method = method
			}
			var re *RPCError
			if errors.As(outcome.err, &re) && re.Method == "" {
				re.Method = method
			}
			return outcome.err
		}
		if out != nil && len(bytes.TrimSpace(outcome.result)) > 0 {
			if err := json.Unmarshal(outcome.result, out); err != nil {
				return fmt.Errorf("codex decode %s response: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		cleanupPending()
		return ctx.Err()
	case <-c.doneCh:
		cleanupPending()
		return ErrClosed
	}
}

func (c *rpcClient) Notify(ctx context.Context, method string, params any) error {
	if c == nil {
		return ErrOffline
	}
	if c.closed.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	env := struct {
		JSONRPC string `json:"jsonrpc"`
		Method  string `json:"method"`
		Params  any    `json:"params,omitempty"`
	}{
		JSONRPC: "2.0",
		Method:  method,
		Params:  params,
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("codex marshal notify %s: %w", method, err)
	}
	return c.tr.Send(ctx, payload)
}

// Respond sends a JSON-RPC 2.0 response for a server-initiated request.
func (c *rpcClient) Respond(ctx context.Context, id json.RawMessage, result any, rpcErr *rpcWireError) error {
	if c == nil {
		return ErrOffline
	}
	if c.closed.Load() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(bytes.TrimSpace(id)) == 0 {
		return errors.New("codex respond: missing request id")
	}
	env := struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  any             `json:"result,omitempty"`
		Error   *rpcWireError   `json:"error,omitempty"`
	}{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
		Error:   rpcErr,
	}
	if rpcErr == nil && result == nil {
		env.Result = map[string]any{}
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("codex marshal response: %w", err)
	}
	return c.tr.Send(ctx, payload)
}

func (c *rpcClient) readLoop() {
	var eofErr error
	defer func() {
		c.failAllPending(ErrClosed)
		close(c.doneCh)
		if c.onTransportEo != nil && !c.closed.Load() {
			c.onTransportEo(eofErr)
		}
	}()

	for {
		if c.closed.Load() {
			return
		}
		line, err := c.tr.Receive(context.Background())
		if len(bytes.TrimSpace(line)) > 0 {
			c.dispatchLine(bytes.TrimSpace(line))
		}
		if err != nil {
			eofErr = err
			return
		}
	}
}

func (c *rpcClient) dispatchLine(line []byte) {
	var msg rpcWireMessage
	if err := json.Unmarshal(line, &msg); err != nil {
		return
	}
	hasID := len(bytes.TrimSpace(msg.ID)) > 0 && !bytes.Equal(bytes.TrimSpace(msg.ID), []byte("null"))
	switch {
	case hasID && msg.Method == "":
		key := canonicalIDKey(msg.ID)
		c.pendingMu.Lock()
		ch, ok := c.pending[key]
		if ok {
			delete(c.pending, key)
		}
		c.pendingMu.Unlock()
		if !ok {
			return
		}
		var out rpcCallOutcome
		if msg.Error != nil {
			if isRateLimitRPCError(msg.Error) {
				out.err = &RateLimitError{Code: msg.Error.Code, Message: msg.Error.Message}
			} else {
				out.err = &RPCError{Code: msg.Error.Code, Message: msg.Error.Message, Data: msg.Error.Data}
			}
		} else {
			out.result = msg.Result
		}
		ch <- out
	case hasID && msg.Method != "":
		if c.onServerReq != nil {
			idCopy := slices.Clone(msg.ID)
			paramsCopy := slices.Clone(msg.Params)
			c.onServerReq(idCopy, msg.Method, paramsCopy)
		} else {
			_ = c.Respond(context.Background(), msg.ID, nil, &rpcWireError{Code: -32601, Message: "unsupported server request"})
		}
	case msg.Method != "":
		if c.onNotify != nil {
			c.onNotify(msg.Method, msg.Params)
		}
	}
}

func (c *rpcClient) failAllPending(err error) {
	c.pendingMu.Lock()
	pending := c.pending
	c.pending = make(map[string]chan rpcCallOutcome)
	c.pendingMu.Unlock()
	for _, ch := range pending {
		ch <- rpcCallOutcome{err: err}
	}
}

func (c *rpcClient) Close() error {
	if c == nil {
		return nil
	}
	var closeErr error
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		closeErr = c.tr.Close()
		c.failAllPending(ErrClosed)
	})
	return closeErr
}

func canonicalIDKey(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return "s:" + s
	}
	return "r:" + string(trimmed)
}

func isRateLimitRPCError(e *rpcWireError) bool {
	if e == nil {
		return false
	}
	if e.Code == http.StatusTooManyRequests || e.Code == -32029 {
		return true
	}
	low := strings.ToLower(e.Message)
	return strings.Contains(low, "rate limit") || strings.Contains(low, "rate_limit") ||
		strings.Contains(low, "too many requests") || strings.Contains(low, "429")
}

func isMethodNotFoundErr(err error) bool {
	var re *RPCError
	return errors.As(err, &re) && (re.Code == -32601 || strings.Contains(strings.ToLower(re.Message), "method not found"))
}

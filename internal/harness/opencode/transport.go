package opencode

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
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	maxStderrTailBytes = 16 << 10
	cliQueryTimeout    = 30 * time.Second
	envWorkerBearer    = "NECTERE_WORKER_BEARER"
)

var (
	sentinel429Once sync.Once
	sentinel429Err  error
)

// RateLimitError represents an HTTP 429 / quota rate limit returned by OpenCode
// CLI or ACP and satisfies lsclient.IsRateLimitErr(err).
type RateLimitError struct {
	Method  string
	Code    int
	Message string
}

func (e *RateLimitError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("opencode rate limit (%s, code %d): %s", e.Method, e.Code, e.Message)
}

// Unwrap exposes a cached lsclient 429 error so lsclient.IsRateLimitErr returns true.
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
		sentinel429Err = lsclient.New("http://"+ln.Addr().String(), "opencode-probe").
			SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID: "opencode-429-probe",
				Prompt:    "probe",
			})
	})
	return sentinel429Err
}

func sanitizeOpenCodeFariText(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

func isRateLimitText(msg string) bool {
	low := sanitizeOpenCodeFariText(strings.ToLower(strings.TrimSpace(msg)))
	in := DefaultDecideOpenCodeInput()
	in.Mode = "rate_limit"
	if len(low) <= 2048 {
		in.Msg = low
		res, err := DecideOpenCode(in)
		return err == nil && res == "yes"
	}
	in.CanExact = []uint16{0}
	const step = 2048 - 64
	for off := 0; off < len(low); off += step {
		end := min(off+2048, len(low))
		in.Msg = low[off:end]
		if res, err := DecideOpenCode(in); err == nil && res == "yes" {
			return true
		}
		if end == len(low) {
			break
		}
	}
	return false
}

func wrapRateLimitIfNeeded(method, details string, err error) error {
	if err == nil {
		return nil
	}
	if lsclient.IsRateLimitErr(err) {
		return err
	}
	combined := strings.TrimSpace(details)
	if combined == "" {
		combined = err.Error()
	} else {
		combined = combined + " (" + err.Error() + ")"
	}
	if isRateLimitText(combined) {
		return &RateLimitError{Method: method, Code: http.StatusTooManyRequests, Message: combined}
	}
	return err
}

// CreateSessionRequest configures creation of an OpenCode session.
type CreateSessionRequest struct {
	WorkDir            string
	Model              string
	SystemInstructions string
	MCPURL             string
	ExecToken          string
	ConfigDir          string
	ExtraEnv           map[string]string
}

// ForkSessionRequest configures forking an existing OpenCode session.
type ForkSessionRequest struct {
	CreateSessionRequest
	ForkFromID    string
	ForkStepIndex int32
}

// TurnRequest configures a single turn execution against OpenCode.
type TurnRequest struct {
	SessionID      string
	Fork           bool
	Prompt         string
	Model          string
	WorkDir        string
	ReadOnly       bool
	ApprovalPolicy string
	MCPURL         string
	ExecToken      string
	ConfigDir      string
	AttachURL      string
	ExtraEnv       map[string]string
}

// TurnEvent represents a normalized event streamed from OpenCode CLI JSONL or ACP.
type TurnEvent struct {
	Type         string
	Subtype      string
	SessionID    string
	ItemID       string
	CallID       string
	Model        string
	ToolName     string
	Text         string
	Status       string
	IsDelta      bool
	IsError      bool
	ErrorMessage string
	Timestamp    string
	Usage        *lsclient.TokenUsage
}

// TurnStream reads TurnEvents sequentially until io.EOF or error.
type TurnStream interface {
	Next(ctx context.Context) (TurnEvent, error)
	Close() error
}

// Transport abstracts OpenCode session and turn execution (CLITransport,
// ACPTransport, or an offline mock in tests).
type Transport interface {
	Initialize(ctx context.Context) error
	ListModels(ctx context.Context) ([]lsclient.ModelInfo, error)
	CreateSession(ctx context.Context, req CreateSessionRequest) (string, error)
	ForkSession(ctx context.Context, req ForkSessionRequest) (string, error)
	StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error)
	CancelSession(ctx context.Context, sessionID string) error
	ExportSession(ctx context.Context, sessionID string) ([]harness.TranscriptItem, error)
	Close() error
}

// CLIConfig configures CLITransport spawning OpenCode headless `opencode`.
type CLIConfig struct {
	Binary        string
	Args          []string
	WorkDir       string
	AttachURL     string
	ExtraEnv      map[string]string
	ShutdownGrace time.Duration
}

// CLITransport implements Transport using headless `opencode` subprocesses
// (`opencode models`, `opencode run --format json`, and `opencode export`).
type CLITransport struct {
	cfg           CLIConfig
	shutdownGrace time.Duration
	closed        atomic.Bool
	nextLocalSeq  atomic.Uint64
}

// NewCLITransport constructs a CLITransport for headless OpenCode CLI invocations.
func NewCLITransport(cfg CLIConfig) *CLITransport {
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	if strings.TrimSpace(cfg.Binary) == "" {
		cfg.Binary = "opencode"
	}
	return &CLITransport{
		cfg:           cfg,
		shutdownGrace: grace,
	}
}

func (c *CLITransport) Initialize(ctx context.Context) error {
	if c == nil || c.closed.Load() {
		return ErrClosed
	}
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

func (c *CLITransport) Close() error {
	if c != nil {
		c.closed.Store(true)
	}
	return nil
}

func (c *CLITransport) CancelSession(context.Context, string) error {
	// CLI turn cancellation closes the active TurnStream process group directly.
	return nil
}

func (c *CLITransport) buildEnv(extra map[string]string, configDir, execToken string) []string {
	merged := make(map[string]string, len(c.cfg.ExtraEnv)+len(extra)+3)
	for k, v := range c.cfg.ExtraEnv {
		merged[k] = v
	}
	for k, v := range extra {
		merged[k] = v
	}
	if strings.TrimSpace(configDir) != "" {
		merged["OPENCODE_CONFIG"] = filepath.Join(strings.TrimSpace(configDir), "opencode.json")
	}
	if tok := strings.TrimSpace(execToken); tok != "" {
		merged[activeconv.EnvExecToken] = tok
		merged[envWorkerBearer] = "1"
	} else if strings.TrimSpace(merged[activeconv.EnvExecToken]) != "" {
		merged[envWorkerBearer] = "1"
	}
	return activeconv.SanitizedSubprocessEnv(os.Environ(), flattenEnvMap(merged))
}

func (c *CLITransport) runOneShot(ctx context.Context, method string, args []string, workDir string, env []string, maxOutBytes int64) ([]byte, error) {
	if c == nil || c.closed.Load() {
		return nil, ErrClosed
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), cliQueryTimeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxOutBytes <= 0 {
		maxOutBytes = 8 << 20
	}

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("opencode %s stdout pipe: %w", method, err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, fmt.Errorf("opencode %s stderr pipe: %w", method, err)
	}

	cmd := exec.Command(c.cfg.Binary, args...)
	if wd := firstNonEmpty(workDir, c.cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = env
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		return nil, fmt.Errorf("opencode %s start %q: %w", method, c.cfg.Binary, err)
	}
	_ = stdoutW.Close()
	_ = stderrW.Close()

	var outBuf, errBuf []byte
	var outErr error
	readersDone := make(chan struct{})
	go func() {
		defer close(readersDone)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			outBuf, outErr = io.ReadAll(io.LimitReader(stdoutR, maxOutBytes))
			_ = stdoutR.Close()
		}()
		go func() {
			defer wg.Done()
			errBuf, _ = io.ReadAll(io.LimitReader(stderrR, maxStderrTailBytes))
			_ = stderrR.Close()
		}()
		wg.Wait()
	}()

	waitDone := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(waitDone)
	}()

	select {
	case <-waitDone:
		<-readersDone
	case <-ctx.Done():
		terminateProcessGroup(cmd, waitDone, c.shutdownGrace)
		<-readersDone
		return nil, ctx.Err()
	}

	stderrStr := strings.TrimSpace(string(errBuf))
	if waitErr != nil {
		detail := firstNonEmpty(stderrStr, strings.TrimSpace(string(outBuf)))
		wrapped := wrapRateLimitIfNeeded(method, detail, fmt.Errorf("opencode %s (%w): %s", method, waitErr, detail))
		return nil, wrapped
	}
	if outErr != nil {
		return nil, fmt.Errorf("opencode %s read stdout: %w", method, outErr)
	}
	return outBuf, nil
}

func (c *CLITransport) ListModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	qCtx, cancel := withDefaultTimeout(ctx, cliQueryTimeout)
	defer cancel()
	out, err := c.runOneShot(qCtx, "models", []string{"models"}, c.cfg.WorkDir, c.buildEnv(nil, "", ""), 8<<20)
	if err != nil {
		return nil, err
	}
	return parseListModelsOutput(out), nil
}

func (c *CLITransport) CreateSession(ctx context.Context, _ CreateSessionRequest) (string, error) {
	if c == nil || c.closed.Load() {
		return "", ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("oc-local-%d", c.nextLocalSeq.Add(1)), nil
}

func (c *CLITransport) ForkSession(ctx context.Context, _ ForkSessionRequest) (string, error) {
	if c == nil || c.closed.Load() {
		return "", ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf("oc-fork-%d", c.nextLocalSeq.Add(1)), nil
}

func (c *CLITransport) ExportSession(ctx context.Context, sessionID string) ([]harness.TranscriptItem, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" || sid == "." || sid == ".." || strings.ContainsAny(sid, "/\\\x00") || strings.HasPrefix(sid, "-") {
		return nil, fmt.Errorf("opencode: invalid session id %q", sessionID)
	}
	qCtx, cancel := withDefaultTimeout(ctx, cliQueryTimeout)
	defer cancel()
	out, err := c.runOneShot(qCtx, "export", []string{"export", sid}, c.cfg.WorkDir, c.buildEnv(nil, "", ""), maxTranscriptBytes)
	if err != nil {
		return nil, err
	}
	return parseOpenCodeExport(out), nil
}

// BuildCLIArgs constructs the argument vector for `opencode run --format json`.
func BuildCLIArgs(req TurnRequest, extraArgs []string) []string {
	args := []string{
		"run",
		"--format", "json",
	}
	if sid := strings.TrimSpace(req.SessionID); sid != "" {
		args = append(args, "--session", sid)
		if req.Fork {
			args = append(args, "--fork")
		}
	}
	if model := strings.TrimSpace(req.Model); model != "" {
		args = append(args, "--model", model)
	}
	if attach := strings.TrimSpace(req.AttachURL); attach != "" {
		args = append(args, "--attach", attach)
	}
	for _, a := range extraArgs {
		if t := strings.TrimSpace(a); t != "" {
			args = append(args, t)
		}
	}
	if strings.HasPrefix(req.Prompt, "-") {
		args = append(args, "--", req.Prompt)
	} else {
		args = append(args, req.Prompt)
	}
	return args
}

func (c *CLITransport) StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error) {
	if c == nil || c.closed.Load() {
		return nil, ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}

	req.AttachURL = firstNonEmpty(req.AttachURL, c.cfg.AttachURL)
	args := BuildCLIArgs(req, c.cfg.Args)

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("opencode start turn stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, fmt.Errorf("opencode start turn stderr pipe: %w", err)
	}

	cmd := exec.Command(c.cfg.Binary, args...)
	if wd := firstNonEmpty(req.WorkDir, c.cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = c.buildEnv(req.ExtraEnv, req.ConfigDir, req.ExecToken)
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		return nil, fmt.Errorf("opencode start %q: %w", c.cfg.Binary, err)
	}
	_ = stdoutW.Close()
	_ = stderrW.Close()

	st := &cliTurnStream{
		cmd:           cmd,
		stdoutR:       stdoutR,
		stderrR:       stderrR,
		eventsCh:      make(chan TurnEvent, 64),
		cancelCh:      make(chan struct{}),
		waitDoneCh:    make(chan struct{}),
		doneCh:        make(chan struct{}),
		shutdownGrace: c.shutdownGrace,
	}

	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})

	go func() {
		defer close(stdoutDone)
		st.readStdout(stdoutR)
	}()
	go func() {
		defer close(stderrDone)
		st.drainStderr(stderrR)
	}()
	go func() {
		st.waitErr = cmd.Wait()
		close(st.waitDoneCh)
	}()
	go func() {
		<-st.waitDoneCh
		<-stdoutDone
		<-stderrDone
		if st.waitErr != nil && !st.closed.Load() {
			tail := st.stderrTail()
			msg := fmt.Sprintf("opencode run exited (%v)", st.waitErr)
			if tail != "" {
				msg += ": " + tail
			}
			st.finalErr = wrapRateLimitIfNeeded("run", tail, errors.New(msg))
		}
		close(st.eventsCh)
		close(st.doneCh)
	}()

	return st, nil
}

type cliTurnStream struct {
	cmd           *exec.Cmd
	stdoutR       *os.File
	stderrR       *os.File
	shutdownGrace time.Duration

	eventsCh   chan TurnEvent
	cancelCh   chan struct{}
	waitDoneCh chan struct{}
	doneCh     chan struct{}

	stderrMu  sync.Mutex
	stderrBuf []byte
	waitErr   error
	finalErr  error

	closeOnce sync.Once
	closed    atomic.Bool
}

func (s *cliTurnStream) drainStderr(r io.Reader) {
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

func (s *cliTurnStream) stderrTail() string {
	s.stderrMu.Lock()
	defer s.stderrMu.Unlock()
	return strings.TrimSpace(string(s.stderrBuf))
}

func (s *cliTurnStream) readStdout(r io.Reader) {
	reader := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if ev, ok := parseOpenCodeStreamLine(trimmed); ok {
				select {
				case s.eventsCh <- ev:
				case <-s.cancelCh:
					return
				}
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *cliTurnStream) Next(ctx context.Context) (TurnEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case ev, ok := <-s.eventsCh:
		if ok {
			return ev, nil
		}
		if s.finalErr != nil {
			return TurnEvent{}, s.finalErr
		}
		return TurnEvent{}, io.EOF
	case <-ctx.Done():
		return TurnEvent{}, ctx.Err()
	}
}

func (s *cliTurnStream) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		close(s.cancelCh)
		terminateProcessGroup(s.cmd, s.waitDoneCh, s.shutdownGrace)
		if s.stdoutR != nil {
			_ = s.stdoutR.Close()
		}
		if s.stderrR != nil {
			_ = s.stderrR.Close()
		}
		<-s.doneCh
	})
	return nil
}

// terminateProcessGroup sends SIGTERM to -pgid, waits up to grace for doneCh,
// and escalates to SIGKILL on -pgid if the group has not exited.
func terminateProcessGroup(cmd *exec.Cmd, doneCh <-chan struct{}, grace time.Duration) {
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	select {
	case <-doneCh:
		return
	default:
	}

	if cmd != nil && cmd.Process != nil && cmd.Process.Pid > 0 {
		pid := cmd.Process.Pid
		if err := syscall.Kill(-pid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
	}

	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-doneCh:
		return
	case <-timer.C:
		if cmd != nil && cmd.Process != nil && cmd.Process.Pid > 0 {
			pid := cmd.Process.Pid
			if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				_ = cmd.Process.Kill()
			}
		}
		<-doneCh
	}
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), d)
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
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

func int64Val(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return int64(n)
		case int64:
			return n
		case int:
			return int64(n)
		case json.Number:
			if parsed, err := n.Int64(); err == nil {
				return parsed
			}
		case string:
			if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil {
				return parsed
			}
		}
	}
	return 0
}

func firstMap(vals ...any) map[string]any {
	for _, v := range vals {
		if m := jMap(v); m != nil {
			return m
		}
	}
	return nil
}

func jMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func strVal(v any) string       { s, _ := v.(string); return strings.TrimSpace(s) }
func rawStrVal(v any) string    { s, _ := v.(string); return s }

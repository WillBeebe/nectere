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

func isRateLimitText(msg string) bool {
	low := strings.ToLower(strings.TrimSpace(msg))
	if low == "" {
		return false
	}
	return strings.Contains(low, "rate limit") ||
		strings.Contains(low, "rate_limit") ||
		strings.Contains(low, "too many requests") ||
		strings.Contains(low, "resource_exhausted") ||
		strings.Contains(low, "quota exceeded") ||
		strings.Contains(low, "http 429") ||
		strings.Contains(low, "status 429") ||
		strings.Contains(low, "status: 429") ||
		strings.Contains(low, "statuscode 429") ||
		strings.Contains(low, "statuscode: 429") ||
		strings.Contains(low, "code 429") ||
		strings.Contains(low, "code: 429") ||
		strings.Contains(low, "(429)") ||
		low == "429"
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

func parseOpenCodeStreamLine(line []byte) (TurnEvent, bool) {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m == nil {
		return TurnEvent{}, false
	}
	typ := strings.ToLower(firstNonEmpty(strVal(m["type"]), strVal(m["event"])))
	if typ == "" {
		return TurnEvent{}, false
	}
	part := jMap(m["part"])
	sid := firstNonEmpty(
		strVal(m["sessionID"]),
		strVal(m["session_id"]),
		strVal(m["sessionId"]),
	)
	if sid == "" && part != nil {
		sid = firstNonEmpty(strVal(part["sessionID"]), strVal(part["session_id"]), strVal(part["sessionId"]))
	}
	itemID := firstNonEmpty(strVal(m["item_id"]), strVal(m["itemId"]), strVal(m["id"]), strVal(m["messageID"]))
	if part != nil && itemID == "" {
		itemID = firstNonEmpty(strVal(part["id"]), strVal(part["messageID"]))
	}
	callID := firstNonEmpty(strVal(m["callID"]), strVal(m["call_id"]), strVal(m["callId"]))
	if part != nil && callID == "" {
		callID = firstNonEmpty(strVal(part["callID"]), strVal(part["call_id"]), strVal(part["callId"]))
	}

	ev := TurnEvent{
		Type:      typ,
		Subtype:   strings.ToLower(strVal(m["subtype"])),
		SessionID: sid,
		ItemID:    itemID,
		CallID:    callID,
		Model:     firstNonEmpty(strVal(m["model"]), strVal(m["modelID"])),
		Timestamp: formatTimestampAny(m["timestamp"], m["created_at"]),
	}
	if part != nil && ev.Model == "" {
		ev.Model = firstNonEmpty(strVal(part["model"]), strVal(part["modelID"]))
	}

	switch typ {
	case "step_start", "step-start", "system":
		ev.Type = "system"
		return ev, true

	case "text":
		ev.Type = "assistant"
		if part != nil {
			ev.Text = firstNonEmpty(rawStrVal(part["text"]), rawStrVal(part["delta"]))
			if d, ok := part["delta"].(string); ok && d != "" {
				ev.IsDelta = true
			}
			if st := strVal(part["status"]); st != "" {
				ev.Status = st
			}
		}
		if ev.Text == "" {
			ev.Text = extractOpenCodeMessageText(m)
		}
		if d, ok := m["delta"].(bool); ok && d {
			ev.IsDelta = true
		} else if ds, ok := m["delta"].(string); ok && ds != "" {
			ev.IsDelta = true
			if ev.Text == "" {
				ev.Text = ds
			}
		}
		return ev, true

	case "reasoning", "thinking":
		ev.Type = "thinking"
		if part != nil {
			ev.Text = firstNonEmpty(rawStrVal(part["text"]), rawStrVal(part["delta"]))
			if d, ok := part["delta"].(string); ok && d != "" {
				ev.IsDelta = true
			}
		}
		if ev.Text == "" {
			ev.Text = firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["delta"]))
			if _, ok := m["delta"].(string); ok && strVal(m["delta"]) != "" {
				ev.IsDelta = true
			}
		}
		return ev, true

	case "assistant":
		if deltaFlag, ok := m["delta"].(bool); ok {
			ev.IsDelta = deltaFlag
		} else if ds, ok := m["delta"].(string); ok && ds != "" {
			ev.IsDelta = true
		} else if ev.Subtype == "delta" {
			ev.IsDelta = true
		}
		if msgMap := jMap(m["message"]); msgMap != nil && ev.ItemID == "" {
			ev.ItemID = firstNonEmpty(strVal(msgMap["id"]), strVal(msgMap["model_call_id"]))
		}
		ev.Text = extractOpenCodeMessageText(m)
		if ev.Text == "" {
			if ds, ok := m["delta"].(string); ok {
				ev.Text = ds
			}
		}
		if ev.Subtype == "completed" {
			ev.Status = "completed"
		}
		return ev, true

	case "user":
		ev.Text = extractOpenCodeMessageText(m)
		return ev, true

	case "tool_use", "tool_call", "tool_result", "tool":
		ev.Type = "tool_call"
		if part != nil {
			ev.ToolName, ev.Status, ev.Text = extractOpenCodeToolPart(part)
		} else {
			tc := jMap(m["tool_call"])
			if tc == nil {
				tc = jMap(m["toolCall"])
			}
			if tc != nil {
				ev.ToolName, ev.Status, ev.Text = extractOpenCodeToolPart(tc)
			} else {
				ev.ToolName = firstNonEmpty(strVal(m["tool"]), strVal(m["tool_name"]), strVal(m["name"]), "tool")
				ev.Status = firstNonEmpty(strVal(m["status"]), ev.Subtype)
				ev.Text = firstNonEmpty(strVal(m["output"]), strVal(m["text"]))
			}
		}
		return ev, true

	case "step_finish", "step-finish":
		ev.Type = "step_finish"
		if part != nil {
			ev.Subtype = firstNonEmpty(strVal(part["reason"]), ev.Subtype)
			if tokMap := jMap(part["tokens"]); tokMap != nil {
				u := parseOpenCodeUsage(tokMap)
				ev.Usage = &u
			}
		}
		if ev.Usage == nil {
			if uMap := firstMap(m["usage"], m["tokens"]); uMap != nil {
				u := parseOpenCodeUsage(uMap)
				ev.Usage = &u
			}
		}
		return ev, true

	case "result":
		isErr, _ := m["is_error"].(bool)
		ev.IsError = isErr || ev.Subtype == "error"
		ev.Text = firstNonEmpty(rawStrVal(m["result"]), rawStrVal(m["text"]), rawStrVal(m["message"]))
		if ev.IsError {
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), ev.Text)
		}
		if uMap := firstMap(m["usage"], m["tokens"]); uMap != nil {
			u := parseOpenCodeUsage(uMap)
			ev.Usage = &u
		}
		return ev, true

	case "error":
		ev.IsError = true
		ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["message"]), strVal(m["text"]), "opencode error")
		return ev, true

	default:
		ev.Text = firstNonEmpty(strVal(m["text"]), strVal(m["message"]))
		return ev, true
	}
}

func extractOpenCodeToolPart(p map[string]any) (toolName, status, text string) {
	toolName = firstNonEmpty(strVal(p["tool"]), strVal(p["name"]), strVal(p["toolName"]), strVal(p["tool_name"]))
	if stMap := jMap(p["state"]); stMap != nil {
		status = strVal(stMap["status"])
		text = firstNonEmpty(strVal(stMap["output"]), strVal(stMap["error"]), strVal(stMap["title"]))
		if text == "" {
			if inp := jMap(stMap["input"]); inp != nil {
				text = firstNonEmpty(strVal(inp["command"]), strVal(inp["filePath"]), strVal(inp["path"]), strVal(inp["pattern"]))
			}
		}
	}
	if status == "" {
		status = strVal(p["status"])
	}
	if text == "" {
		text = firstNonEmpty(strVal(p["output"]), strVal(p["text"]))
	}
	if toolName == "" {
		toolName = "tool"
	}
	return toolName, status, text
}

func extractOpenCodeMessageText(m map[string]any) string {
	if s, ok := m["text"].(string); ok && s != "" {
		return s
	}
	if msgMap := jMap(m["message"]); msgMap != nil {
		if s, ok := msgMap["text"].(string); ok && s != "" {
			return s
		}
		if s, ok := msgMap["content"].(string); ok && s != "" {
			return s
		}
		if arr, ok := msgMap["content"].([]any); ok {
			return joinContentParts(arr)
		}
	}
	if s, ok := m["content"].(string); ok && s != "" {
		return s
	}
	if arr, ok := m["content"].([]any); ok {
		return joinContentParts(arr)
	}
	return ""
}

func joinContentParts(parts []any) string {
	var b strings.Builder
	for _, el := range parts {
		if pm := jMap(el); pm != nil {
			if t, ok := pm["text"].(string); ok && t != "" {
				b.WriteString(t)
			} else if t, ok := pm["message"].(string); ok && t != "" {
				b.WriteString(t)
			}
		}
	}
	return b.String()
}

func extractErrorMsg(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		var statusCode int64
		if data := jMap(x["data"]); data != nil {
			statusCode = int64Val(data, "statusCode", "status_code", "status")
			if msg := firstNonEmpty(strVal(data["message"]), strVal(data["error"]), strVal(data["detail"])); msg != "" {
				if statusCode == http.StatusTooManyRequests && !isRateLimitText(msg) {
					return fmt.Sprintf("HTTP 429: %s", msg)
				}
				return msg
			}
		}
		if statusCode == 0 {
			statusCode = int64Val(x, "statusCode", "status_code", "status")
		}
		msg := firstNonEmpty(strVal(x["message"]), strVal(x["error"]), strVal(x["detail"]), strVal(x["name"]))
		if statusCode == http.StatusTooManyRequests {
			if msg == "" {
				return "HTTP 429 rate limited"
			}
			if !isRateLimitText(msg) {
				return fmt.Sprintf("HTTP 429: %s", msg)
			}
		}
		return msg
	default:
		return ""
	}
}

func parseOpenCodeUsage(m map[string]any) lsclient.TokenUsage {
	u := lsclient.TokenUsage{
		InputTokens:      int64Val(m, "input", "inputTokens", "input_tokens", "prompt_tokens"),
		CacheReadTokens:  int64Val(m, "cacheReadTokens", "cache_read_tokens", "cachedInputTokens", "cached_input_tokens"),
		CacheWriteTokens: int64Val(m, "cacheWriteTokens", "cache_write_tokens"),
		OutputTokens:     int64Val(m, "output", "outputTokens", "output_tokens", "completion_tokens"),
		ThinkingTokens:   int64Val(m, "reasoning", "thinkingTokens", "thinking_tokens", "reasoningTokens", "reasoning_tokens"),
		ModelCalls:       max(int(int64Val(m, "modelCalls", "model_calls")), 1),
	}
	if cache := jMap(m["cache"]); cache != nil {
		if u.CacheReadTokens == 0 {
			u.CacheReadTokens = int64Val(cache, "read", "cacheRead", "cache_read")
		}
		if u.CacheWriteTokens == 0 {
			u.CacheWriteTokens = int64Val(cache, "write", "cacheWrite", "cache_write")
		}
	}
	return u
}

func parseOpenCodeExport(raw []byte) []harness.TranscriptItem {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '{' {
		var doc struct {
			Items    []harness.TranscriptItem `json:"items"`
			Messages []struct {
				ID      string          `json:"id"`
				Role    string          `json:"role"`
				Text    string          `json:"text"`
				Content json.RawMessage `json:"content"`
				Info    struct {
					ID   string `json:"id"`
					Role string `json:"role"`
					Time struct {
						Created any `json:"created"`
					} `json:"time"`
				} `json:"info"`
				Parts []map[string]any `json:"parts"`
			} `json:"messages"`
		}
		if json.Unmarshal(trimmed, &doc) == nil {
			if len(doc.Items) > 0 {
				return doc.Items
			}
			if len(doc.Messages) > 0 {
				var items []harness.TranscriptItem
				for i, msg := range doc.Messages {
					msgID := firstNonEmpty(msg.Info.ID, msg.ID, fmt.Sprintf("msg-%d", i+1))
					role := firstNonEmpty(msg.Info.Role, msg.Role, "assistant")
					ts := formatTimestampAny(msg.Info.Time.Created)
					if len(msg.Parts) == 0 {
						txt := strings.TrimSpace(msg.Text)
						if txt == "" && len(bytes.TrimSpace(msg.Content)) > 0 {
							var strContent string
							if json.Unmarshal(msg.Content, &strContent) == nil {
								txt = strings.TrimSpace(strContent)
							} else {
								var arrContent []any
								if json.Unmarshal(msg.Content, &arrContent) == nil {
									txt = strings.TrimSpace(joinContentParts(arrContent))
								}
							}
						}
						if txt != "" {
							items = append(items, harness.TranscriptItem{
								ID:        msgID,
								Role:      role,
								Kind:      role,
								Text:      txt,
								Status:    "completed",
								Timestamp: ts,
							})
						}
						continue
					}
					for j, part := range msg.Parts {
						ptyp := strings.ToLower(strVal(part["type"]))
						pid := firstNonEmpty(strVal(part["id"]), fmt.Sprintf("%s-p%d", msgID, j+1))
						switch ptyp {
						case "tool", "tool_call", "tool_use":
							tName, tStatus, tText := extractOpenCodeToolPart(part)
							items = append(items, harness.TranscriptItem{
								ID:        firstNonEmpty(strVal(part["callID"]), pid),
								Role:      "tool",
								Kind:      "tool_call",
								ToolName:  tName,
								Text:      tText,
								Status:    firstNonEmpty(tStatus, "completed"),
								Timestamp: ts,
							})
						case "reasoning", "thinking":
							if txt := strings.TrimSpace(rawStrVal(part["text"])); txt != "" {
								items = append(items, harness.TranscriptItem{
									ID:        pid,
									Role:      "assistant",
									Kind:      "thinking",
									Text:      txt,
									Status:    "completed",
									Timestamp: ts,
								})
							}
						case "text", "":
							if txt := strings.TrimSpace(rawStrVal(part["text"])); txt != "" {
								items = append(items, harness.TranscriptItem{
									ID:        pid,
									Role:      role,
									Kind:      role,
									Text:      txt,
									Status:    "completed",
									Timestamp: ts,
								})
							}
						}
					}
				}
				return items
			}
		}
	}
	return harness.ParseTranscriptJSONL(trimmed)
}

func formatTimestampAny(vals ...any) string {
	for _, v := range vals {
		switch x := v.(type) {
		case string:
			if t := strings.TrimSpace(x); t != "" {
				return t
			}
		case float64:
			if x > 0 {
				if x > 1e12 {
					return time.UnixMilli(int64(x)).UTC().Format(time.RFC3339)
				}
				return time.Unix(int64(x), 0).UTC().Format(time.RFC3339)
			}
		case int64:
			if x > 0 {
				if x > 1e12 {
					return time.UnixMilli(x).UTC().Format(time.RFC3339)
				}
				return time.Unix(x, 0).UTC().Format(time.RFC3339)
			}
		}
	}
	return ""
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

// --- Opt-In ACP (Agent Client Protocol) Transport ---

// ACPConn abstracts a bidirectional NDJSON JSON-RPC 2.0 stream for ACPTransport.
type ACPConn interface {
	Send(ctx context.Context, payload []byte) error
	Receive(ctx context.Context) ([]byte, error)
	Close() error
}

// ACPConfig configures StartACPTransport spawning `opencode acp`.
type ACPConfig struct {
	Binary        string
	Args          []string
	WorkDir       string
	ExtraEnv      map[string]string
	ShutdownGrace time.Duration
}

// ACPTransport implements Transport over `opencode acp` JSON-RPC 2.0 stdio.
type ACPTransport struct {
	cfg           ACPConfig
	conn          ACPConn
	nextID        atomic.Int64
	shutdownGrace time.Duration

	pendingMu sync.Mutex
	pending   map[string]chan acpOutcome

	streamsMu sync.Mutex
	streams   map[string]*acpTurnStream
	turnWG    sync.WaitGroup

	hookMu       sync.RWMutex
	onServerReq  func(id json.RawMessage, method string, params json.RawMessage)
	onEOF        func(error)
	modelsMu     sync.Mutex
	cachedModels []lsclient.ModelInfo

	closed     atomic.Bool
	closeOnce  sync.Once
	stopCh     chan struct{}
	doneCh     chan struct{}
	readDoneCh chan struct{}
}

type acpOutcome struct {
	result json.RawMessage
	err    error
}

type acpWireError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type acpWireMsg struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *acpWireError   `json:"error,omitempty"`
}

// StartACPTransport spawns `<bin> acp` with Setpgid:true, os.Pipe stdio, and sanitized env.
func StartACPTransport(ctx context.Context, cfg ACPConfig) (*ACPTransport, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = "opencode"
	}
	args := append([]string{"acp"}, cfg.Args...)

	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("opencode acp stdin pipe: %w", err)
	}
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		return nil, fmt.Errorf("opencode acp stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		return nil, fmt.Errorf("opencode acp stderr pipe: %w", err)
	}

	envCopy := make(map[string]string, len(cfg.ExtraEnv)+1)
	for k, v := range cfg.ExtraEnv {
		envCopy[k] = v
	}
	if strings.TrimSpace(envCopy[activeconv.EnvExecToken]) != "" {
		envCopy[envWorkerBearer] = "1"
	}

	cmd := exec.Command(bin, args...)
	if wd := strings.TrimSpace(cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), flattenEnvMap(envCopy))
	cmd.Stdin = stdinR
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = stdinR.Close()
		_ = stdinW.Close()
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		return nil, fmt.Errorf("opencode acp start %q: %w", bin, err)
	}
	_ = stdinR.Close()
	_ = stdoutW.Close()
	_ = stderrW.Close()

	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	sc := &subprocessACPConn{
		cmd:           cmd,
		stdin:         stdinW,
		stdoutR:       stdoutR,
		stdout:        bufio.NewReaderSize(stdoutR, 64*1024),
		stderrR:       stderrR,
		waitDoneCh:    make(chan struct{}),
		stderrDone:    make(chan struct{}),
		shutdownGrace: grace,
	}
	go func() {
		defer close(sc.stderrDone)
		sc.drainStderr(stderrR)
	}()
	go func() {
		sc.waitErr = cmd.Wait()
		close(sc.waitDoneCh)
	}()

	return NewACPTransport(sc, cfg), nil
}

// NewACPTransport wraps an existing ACPConn (useful with os.Pipe or mock connections in tests).
func NewACPTransport(conn ACPConn, cfg ACPConfig) *ACPTransport {
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	t := &ACPTransport{
		cfg:           cfg,
		conn:          conn,
		shutdownGrace: grace,
		pending:       make(map[string]chan acpOutcome),
		streams:       make(map[string]*acpTurnStream),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
		readDoneCh:    make(chan struct{}),
	}
	go t.readLoop()
	return t
}

func (a *ACPTransport) setHooks(onReq func(json.RawMessage, string, json.RawMessage), onEOF func(error)) {
	a.hookMu.Lock()
	a.onServerReq = onReq
	a.onEOF = onEOF
	a.hookMu.Unlock()
}

func (a *ACPTransport) Initialize(ctx context.Context) error {
	if a == nil || a.closed.Load() {
		return ErrClosed
	}
	var resp struct {
		Models []json.RawMessage `json:"models"`
	}
	err := a.call(normalizeCtx(ctx), "initialize", map[string]any{
		"protocolVersion": 1,
		"clientInfo": map[string]any{
			"name":    "nectere",
			"version": activeconv.BinaryVersion,
		},
		"clientCapabilities": map[string]any{},
	}, &resp)
	if err != nil {
		return fmt.Errorf("opencode acp initialize: %w", err)
	}
	if len(resp.Models) > 0 {
		if parsed := parseACPModels(resp.Models); len(parsed) > 0 {
			a.modelsMu.Lock()
			a.cachedModels = parsed
			a.modelsMu.Unlock()
		}
	}
	_ = a.notify(normalizeCtx(ctx), "initialized", map[string]any{})
	return nil
}

func (a *ACPTransport) ListModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	if a == nil || a.closed.Load() {
		return nil, ErrClosed
	}
	var resp struct {
		Data   []json.RawMessage `json:"data"`
		Models []json.RawMessage `json:"models"`
	}
	err := a.call(normalizeCtx(ctx), "model/list", map[string]any{}, &resp)
	if err == nil {
		entries := resp.Models
		if len(entries) == 0 {
			entries = resp.Data
		}
		if parsed := parseACPModels(entries); len(parsed) > 0 {
			return parsed, nil
		}
	} else if lsclient.IsRateLimitErr(err) || isRateLimitText(err.Error()) {
		return nil, err
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}

	a.modelsMu.Lock()
	cached := slices.Clone(a.cachedModels)
	a.modelsMu.Unlock()
	if len(cached) > 0 {
		return cached, nil
	}

	if strings.TrimSpace(a.cfg.Binary) != "" {
		cli := NewCLITransport(CLIConfig{
			Binary:        a.cfg.Binary,
			WorkDir:       a.cfg.WorkDir,
			ExtraEnv:      a.cfg.ExtraEnv,
			ShutdownGrace: a.shutdownGrace,
		})
		models, cliErr := cli.ListModels(ctx)
		if cliErr != nil && (lsclient.IsRateLimitErr(cliErr) || isRateLimitText(cliErr.Error())) {
			return nil, cliErr
		}
		if cliErr == nil && len(models) > 0 {
			return models, nil
		}
	}
	return nil, nil
}

func (a *ACPTransport) ExportSession(ctx context.Context, sessionID string) ([]harness.TranscriptItem, error) {
	if a == nil || a.closed.Load() {
		return nil, ErrClosed
	}
	if strings.TrimSpace(a.cfg.Binary) != "" {
		cli := NewCLITransport(CLIConfig{
			Binary:        a.cfg.Binary,
			WorkDir:       a.cfg.WorkDir,
			ExtraEnv:      a.cfg.ExtraEnv,
			ShutdownGrace: a.shutdownGrace,
		})
		return cli.ExportSession(ctx, sessionID)
	}
	return nil, nil
}

func buildACPMCPServers(mcpURL, execToken string) []map[string]any {
	mcpServers := []map[string]any{}
	if u := strings.TrimSpace(mcpURL); u != "" {
		srv := map[string]any{
			"type": "http",
			"name": "nectere",
			"url":  u,
		}
		if tok := strings.TrimSpace(execToken); tok != "" {
			srv["headers"] = []map[string]string{
				{"name": "Authorization", "value": "Bearer " + tok},
			}
		}
		mcpServers = append(mcpServers, srv)
	}
	return mcpServers
}

func (a *ACPTransport) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	if a == nil || a.closed.Load() {
		return "", ErrClosed
	}
	params := map[string]any{
		"cwd":        firstNonEmpty(req.WorkDir, a.cfg.WorkDir, "."),
		"mcpServers": buildACPMCPServers(req.MCPURL, req.ExecToken),
	}
	var resp struct {
		SessionID string `json:"sessionId"`
		SessionSn string `json:"session_id"`
		SessionUp string `json:"sessionID"`
		ID        string `json:"id"`
	}
	if err := a.call(normalizeCtx(ctx), "session/new", params, &resp); err != nil {
		return "", err
	}
	sid := firstNonEmpty(resp.SessionID, resp.SessionSn, resp.SessionUp, resp.ID)
	if sid == "" {
		return "", errors.New("opencode acp session/new returned empty sessionId")
	}
	return sid, nil
}

func (a *ACPTransport) ForkSession(ctx context.Context, req ForkSessionRequest) (string, error) {
	if a == nil || a.closed.Load() {
		return "", ErrClosed
	}
	forkID := strings.TrimSpace(req.ForkFromID)
	if forkID == "" {
		return a.CreateSession(ctx, req.CreateSessionRequest)
	}
	params := map[string]any{
		"sessionId":  forkID,
		"cwd":        firstNonEmpty(req.WorkDir, a.cfg.WorkDir, "."),
		"mcpServers": buildACPMCPServers(req.MCPURL, req.ExecToken),
	}
	var resp struct {
		SessionID string `json:"sessionId"`
		SessionSn string `json:"session_id"`
		SessionUp string `json:"sessionID"`
		ID        string `json:"id"`
	}
	err := a.call(normalizeCtx(ctx), "session/fork", params, &resp)
	if err != nil {
		if lsclient.IsRateLimitErr(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return "", err
		}
		var rpcErr *acpRPCError
		if errors.As(err, &rpcErr) && rpcErr.Code == -32601 {
			return a.CreateSession(ctx, req.CreateSessionRequest)
		}
		return "", err
	}
	sid := firstNonEmpty(resp.SessionID, resp.SessionSn, resp.SessionUp, resp.ID)
	if sid == "" {
		return "", errors.New("opencode acp session/fork returned empty sessionId")
	}
	return sid, nil
}

func (a *ACPTransport) StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error) {
	if a == nil || a.closed.Load() {
		return nil, ErrClosed
	}
	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		return nil, errors.New("opencode acp: sessionId is required")
	}
	nCtx := normalizeCtx(ctx)
	if req.Model != "" {
		if err := a.call(nCtx, "session/set_model", map[string]any{
			"sessionId": sid,
			"modelId":   req.Model,
		}, nil); err != nil && (lsclient.IsRateLimitErr(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrClosed)) {
			return nil, err
		}
	}
	modeID := "code"
	if req.ReadOnly || isStrictPolicy(req.ApprovalPolicy) {
		modeID = "plan"
	}
	if err := a.call(nCtx, "session/set_mode", map[string]any{
		"sessionId": sid,
		"modeId":    modeID,
	}, nil); err != nil && (lsclient.IsRateLimitErr(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrClosed)) {
		return nil, err
	}

	promptCtx, promptCancel := context.WithCancel(context.Background())
	stream := &acpTurnStream{
		acp:        a,
		sessionID:  sid,
		eventsCh:   make(chan TurnEvent, 64),
		cancelCh:   make(chan struct{}),
		cancelFunc: promptCancel,
	}

	a.streamsMu.Lock()
	if a.closed.Load() {
		a.streamsMu.Unlock()
		promptCancel()
		return nil, ErrClosed
	}
	a.streams[sid] = stream
	a.turnWG.Add(1)
	a.streamsMu.Unlock()

	go func() {
		defer a.turnWG.Done()
		defer promptCancel()
		defer func() {
			a.streamsMu.Lock()
			if a.streams[sid] == stream {
				delete(a.streams, sid)
			}
			a.streamsMu.Unlock()
			stream.closeEvents()
		}()

		var resp struct {
			StopReason string         `json:"stopReason"`
			Usage      map[string]any `json:"usage"`
		}
		err := a.call(promptCtx, "session/prompt", map[string]any{
			"sessionId": sid,
			"prompt":    []map[string]any{{"type": "text", "text": req.Prompt}},
		}, &resp)
		if err != nil {
			stream.setFinalErr(err)
			return
		}
		if len(resp.Usage) > 0 {
			u := parseOpenCodeUsage(resp.Usage)
			stream.push(TurnEvent{Type: "result", SessionID: sid, Usage: &u})
		} else {
			stream.push(TurnEvent{Type: "result", SessionID: sid})
		}
	}()
	return stream, nil
}

func (a *ACPTransport) CancelSession(ctx context.Context, sessionID string) error {
	if a == nil || a.closed.Load() || strings.TrimSpace(sessionID) == "" {
		return nil
	}
	return a.notify(normalizeCtx(ctx), "session/cancel", map[string]any{
		"sessionId": strings.TrimSpace(sessionID),
	})
}

func (a *ACPTransport) Respond(ctx context.Context, id json.RawMessage, result any, rpcErr *acpWireError) error {
	if a == nil || a.closed.Load() {
		return ErrClosed
	}
	if len(bytes.TrimSpace(id)) == 0 {
		return errors.New("opencode acp respond: missing id")
	}
	env := struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Result  any             `json:"result,omitempty"`
		Error   *acpWireError   `json:"error,omitempty"`
	}{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
		Error:   rpcErr,
	}
	if rpcErr == nil && result == nil {
		env.Result = map[string]any{}
	}
	b, err := json.Marshal(env)
	if err != nil {
		return err
	}
	return a.conn.Send(normalizeCtx(ctx), b)
}

func (a *ACPTransport) Close() error {
	if a == nil {
		return nil
	}
	var err error
	a.closeOnce.Do(func() {
		a.streamsMu.Lock()
		a.closed.Store(true)
		close(a.stopCh)
		activeStreams := make([]*acpTurnStream, 0, len(a.streams))
		for _, s := range a.streams {
			activeStreams = append(activeStreams, s)
		}
		a.streams = make(map[string]*acpTurnStream)
		a.streamsMu.Unlock()

		for _, s := range activeStreams {
			s.setFinalErr(ErrClosed)
			s.cancelLocal()
		}
		if a.conn != nil {
			err = a.conn.Close()
		}
		a.failPending(ErrClosed)
		a.turnWG.Wait()
		<-a.readDoneCh
		for _, s := range activeStreams {
			s.closeEvents()
		}
	})
	return err
}

type acpRPCError struct {
	Code    int
	Message string
}

func (e *acpRPCError) Error() string {
	return fmt.Sprintf("opencode acp error (%d): %s", e.Code, e.Message)
}

func (a *ACPTransport) call(ctx context.Context, method string, params any, out any) error {
	if a.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	idNum := a.nextID.Add(1)
	idBytes, _ := json.Marshal(idNum)
	idRaw := json.RawMessage(idBytes)
	key := canonicalIDKey(idRaw)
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
		return err
	}
	ch := make(chan acpOutcome, 1)
	a.pendingMu.Lock()
	if a.closed.Load() {
		a.pendingMu.Unlock()
		return ErrClosed
	}
	a.pending[key] = ch
	a.pendingMu.Unlock()

	cleanup := func() {
		a.pendingMu.Lock()
		delete(a.pending, key)
		a.pendingMu.Unlock()
	}
	if err := a.conn.Send(ctx, payload); err != nil {
		cleanup()
		return err
	}
	select {
	case res := <-ch:
		if res.err != nil {
			var rle *RateLimitError
			if errors.As(res.err, &rle) && rle.Method == "" {
				rle.Method = method
			}
			return res.err
		}
		if out != nil && len(bytes.TrimSpace(res.result)) > 0 {
			return json.Unmarshal(res.result, out)
		}
		return nil
	case <-ctx.Done():
		cleanup()
		return ctx.Err()
	case <-a.stopCh:
		cleanup()
		return ErrClosed
	case <-a.doneCh:
		cleanup()
		return ErrClosed
	}
}

func (a *ACPTransport) notify(ctx context.Context, method string, params any) error {
	if a.closed.Load() {
		return ErrClosed
	}
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return err
	}
	return a.conn.Send(ctx, payload)
}

func (a *ACPTransport) readLoop() {
	var eofErr error
	readCtx, cancelRead := context.WithCancel(context.Background())
	go func() {
		select {
		case <-a.stopCh:
			cancelRead()
		case <-readCtx.Done():
		}
	}()

	defer func() {
		cancelRead()
		a.failPending(ErrClosed)
		close(a.doneCh)
		close(a.readDoneCh)
		a.hookMu.RLock()
		fn := a.onEOF
		a.hookMu.RUnlock()
		if fn != nil && !a.closed.Load() {
			fn(eofErr)
		}
	}()

	for {
		if a.closed.Load() {
			return
		}
		line, err := a.conn.Receive(readCtx)
		if len(bytes.TrimSpace(line)) > 0 {
			a.dispatchLine(bytes.TrimSpace(line))
		}
		if err != nil {
			eofErr = err
			return
		}
	}
}

func (a *ACPTransport) dispatchLine(line []byte) {
	var msg acpWireMsg
	if json.Unmarshal(line, &msg) != nil {
		return
	}
	hasID := len(bytes.TrimSpace(msg.ID)) > 0 && !bytes.Equal(bytes.TrimSpace(msg.ID), []byte("null"))
	switch {
	case hasID && msg.Method == "":
		key := canonicalIDKey(msg.ID)
		a.pendingMu.Lock()
		ch, ok := a.pending[key]
		if ok {
			delete(a.pending, key)
		}
		a.pendingMu.Unlock()
		if !ok {
			return
		}
		var out acpOutcome
		if msg.Error != nil {
			if msg.Error.Code == http.StatusTooManyRequests || msg.Error.Code == -32029 || isRateLimitText(msg.Error.Message) {
				out.err = &RateLimitError{Code: msg.Error.Code, Message: msg.Error.Message}
			} else {
				out.err = &acpRPCError{Code: msg.Error.Code, Message: msg.Error.Message}
			}
		} else {
			out.result = msg.Result
		}
		ch <- out
	case hasID && msg.Method != "":
		a.hookMu.RLock()
		fn := a.onServerReq
		a.hookMu.RUnlock()
		if fn != nil {
			fn(slices.Clone(msg.ID), msg.Method, slices.Clone(msg.Params))
		} else {
			_ = a.Respond(context.Background(), msg.ID, nil, &acpWireError{Code: -32601, Message: "unsupported server request"})
		}
	case msg.Method == "session/update":
		a.handleSessionUpdate(msg.Params)
	}
}

func (a *ACPTransport) handleSessionUpdate(params json.RawMessage) {
	var m map[string]any
	if json.Unmarshal(params, &m) != nil || m == nil {
		return
	}
	sid := firstNonEmpty(strVal(m["sessionId"]), strVal(m["session_id"]), strVal(m["sessionID"]))
	if sid == "" {
		return
	}
	a.streamsMu.Lock()
	stream := a.streams[sid]
	a.streamsMu.Unlock()
	if stream == nil {
		return
	}
	update := jMap(m["update"])
	if update == nil {
		update = m
	}
	kind := strings.ToLower(firstNonEmpty(strVal(update["sessionUpdate"]), strVal(update["type"])))
	switch kind {
	case "agent_message_chunk", "message_chunk", "assistant_delta":
		txt := extractOpenCodeMessageText(update)
		if txt != "" {
			stream.push(TurnEvent{Type: "assistant", SessionID: sid, Text: txt, IsDelta: true})
		}
	case "agent_thought_chunk", "thought_chunk", "thinking_delta":
		txt := extractOpenCodeMessageText(update)
		if txt != "" {
			stream.push(TurnEvent{Type: "thinking", SessionID: sid, Text: txt, IsDelta: true})
		}
	case "tool_call", "tool_call_update":
		stream.push(TurnEvent{
			Type:      "tool_call",
			SessionID: sid,
			CallID:    firstNonEmpty(strVal(update["toolCallId"]), strVal(update["callId"]), strVal(update["callID"])),
			ToolName:  firstNonEmpty(strVal(update["title"]), strVal(update["toolName"]), strVal(update["tool"]), strVal(update["kind"])),
			Status:    strVal(update["status"]),
			Text:      firstNonEmpty(strVal(update["rawOutput"]), strVal(update["output"])),
		})
	}
}

func (a *ACPTransport) failPending(err error) {
	a.pendingMu.Lock()
	p := a.pending
	a.pending = make(map[string]chan acpOutcome)
	a.pendingMu.Unlock()
	for _, ch := range p {
		ch <- acpOutcome{err: err}
	}
}

type acpTurnStream struct {
	acp        *ACPTransport
	sessionID  string
	eventsCh   chan TurnEvent
	cancelCh   chan struct{}
	cancelFunc context.CancelFunc

	pushMu     sync.RWMutex
	eventsDone bool

	errMu      sync.Mutex
	finalErr   error
	cancelOnce sync.Once
	closeOnce  sync.Once
	closed     atomic.Bool
}

func (s *acpTurnStream) setFinalErr(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	if s.finalErr == nil {
		s.finalErr = err
	}
	s.errMu.Unlock()
}

func (s *acpTurnStream) getFinalErr() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.finalErr
}

func (s *acpTurnStream) cancelLocal() {
	s.closed.Store(true)
	if s.cancelFunc != nil {
		s.cancelFunc()
	}
	s.cancelOnce.Do(func() {
		close(s.cancelCh)
	})
}

func (s *acpTurnStream) push(ev TurnEvent) {
	s.pushMu.RLock()
	defer s.pushMu.RUnlock()
	if s.eventsDone || s.closed.Load() {
		return
	}
	select {
	case s.eventsCh <- ev:
	case <-s.cancelCh:
	}
}

func (s *acpTurnStream) closeEvents() {
	s.cancelOnce.Do(func() {
		close(s.cancelCh)
	})
	s.pushMu.Lock()
	if !s.eventsDone {
		s.eventsDone = true
		close(s.eventsCh)
	}
	s.pushMu.Unlock()
}

func (s *acpTurnStream) Next(ctx context.Context) (TurnEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case ev, ok := <-s.eventsCh:
		if ok {
			return ev, nil
		}
		if err := s.getFinalErr(); err != nil {
			return TurnEvent{}, err
		}
		return TurnEvent{}, io.EOF
	case <-ctx.Done():
		return TurnEvent{}, ctx.Err()
	}
}

func (s *acpTurnStream) Close() error {
	s.closeOnce.Do(func() {
		s.cancelLocal()
		if s.acp != nil && !s.acp.closed.Load() {
			_ = s.acp.CancelSession(context.Background(), s.sessionID)
		}
	})
	return nil
}

type subprocessACPConn struct {
	cmd           *exec.Cmd
	stdin         *os.File
	stdoutR       *os.File
	stdout        *bufio.Reader
	stderrR       *os.File
	writeMu       sync.Mutex
	waitDoneCh    chan struct{}
	stderrDone    chan struct{}
	waitErr       error
	stderrMu      sync.Mutex
	stderrBuf     []byte
	closeOnce     sync.Once
	closed        atomic.Bool
	shutdownGrace time.Duration
}

func (s *subprocessACPConn) drainStderr(r io.Reader) {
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

func (s *subprocessACPConn) Send(ctx context.Context, payload []byte) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	line := make([]byte, len(payload)+1)
	copy(line, payload)
	line[len(payload)] = '\n'
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	_, err := s.stdin.Write(line)
	return err
}

func (s *subprocessACPConn) Receive(ctx context.Context) ([]byte, error) {
	if s.closed.Load() {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for {
		line, err := s.stdout.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			return trimmed, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func (s *subprocessACPConn) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		if s.stdin != nil {
			_ = s.stdin.Close()
		}
		terminateProcessGroup(s.cmd, s.waitDoneCh, s.shutdownGrace)
		if s.stdoutR != nil {
			_ = s.stdoutR.Close()
		}
		if s.stderrR != nil {
			_ = s.stderrR.Close()
		}
		<-s.stderrDone
	})
	return nil
}

func canonicalIDKey(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		return "s:" + s
	}
	return "r:" + string(trimmed)
}

func parseACPModels(raw []json.RawMessage) []lsclient.ModelInfo {
	if len(raw) == 0 {
		return nil
	}
	out := make([]lsclient.ModelInfo, 0, len(raw))
	for _, item := range raw {
		var s string
		if json.Unmarshal(item, &s) == nil && strings.TrimSpace(s) != "" {
			out = append(out, lsclient.ModelInfo{ModelEnum: strings.TrimSpace(s), Label: strings.TrimSpace(s)})
			continue
		}
		var obj struct {
			ID          string   `json:"id"`
			ModelID     string   `json:"modelId"`
			Model       string   `json:"model"`
			Name        string   `json:"name"`
			DisplayName string   `json:"displayName"`
			Label       string   `json:"label"`
			Disabled    bool     `json:"disabled"`
			Hidden      bool     `json:"hidden"`
			IsDefault   bool     `json:"isDefault"`
			AliasHints  []string `json:"alias_hints"`
		}
		if json.Unmarshal(item, &obj) != nil {
			continue
		}
		id := firstNonEmpty(obj.ID, obj.ModelID, obj.Model, obj.Name)
		if id == "" {
			continue
		}
		out = append(out, lsclient.ModelInfo{
			ModelEnum:  id,
			Label:      firstNonEmpty(obj.DisplayName, obj.Label, obj.Name, id),
			Disabled:   obj.Disabled || obj.Hidden,
			IsDefault:  obj.IsDefault,
			AliasHints: slices.Clone(obj.AliasHints),
		})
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

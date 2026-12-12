package cursor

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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	maxStderrTailBytes = 16 << 10
	cliQueryTimeout    = 30 * time.Second
)

var (
	sentinel429Once sync.Once
	sentinel429Err  error
)

// RateLimitError represents an HTTP 429 / quota rate limit returned by Cursor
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
	return fmt.Sprintf("cursor rate limit (%s, code %d): %s", e.Method, e.Code, e.Message)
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
		sentinel429Err = lsclient.New("http://"+ln.Addr().String(), "cursor-probe").
			SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID: "cursor-429-probe",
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

// CreateSessionRequest configures creation of a Cursor session / chat.
type CreateSessionRequest struct {
	WorkDir            string
	Model              string
	SystemInstructions string
	MCPURL             string
	ExecToken          string
	ConfigDir          string
	ExtraEnv           map[string]string
}

// TurnRequest configures a single turn execution against Cursor.
type TurnRequest struct {
	SessionID      string
	Prompt         string
	Model          string
	WorkDir        string
	ReadOnly       bool
	ApprovalPolicy string
	MCPURL         string
	ExecToken      string
	ConfigDir      string
	ExtraEnv       map[string]string
}

// TurnEvent represents a normalized event streamed from Cursor CLI NDJSON or ACP.
type TurnEvent struct {
	Type           string
	Subtype        string
	SessionID      string
	ItemID         string
	CallID         string
	Model          string
	ToolName       string
	Text           string
	Status         string
	TranscriptPath string
	IsDelta        bool
	IsError        bool
	ErrorMessage   string
	Timestamp      string
	Usage          *lsclient.TokenUsage
}

// TurnStream reads TurnEvents sequentially until io.EOF or error.
type TurnStream interface {
	Next(ctx context.Context) (TurnEvent, error)
	Close() error
}

// Transport abstracts Cursor session and turn execution (CLITransport, ACPTransport,
// or an offline mock in tests).
type Transport interface {
	Initialize(ctx context.Context) error
	ListModels(ctx context.Context) ([]lsclient.ModelInfo, error)
	CreateSession(ctx context.Context, req CreateSessionRequest) (string, error)
	StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error)
	CancelSession(ctx context.Context, sessionID string) error
	Close() error
}

// CLIConfig configures CLITransport spawning Cursor headless `agent` / `cursor-agent`.
type CLIConfig struct {
	Binary        string
	Args          []string
	WorkDir       string
	ExtraEnv      map[string]string
	ShutdownGrace time.Duration
}

// CLITransport implements Transport using headless `agent` / `cursor-agent`
// subprocesses (`create-chat`, `--list-models`, and `-p --output-format stream-json`).
type CLITransport struct {
	cfg           CLIConfig
	shutdownGrace time.Duration
	closed        atomic.Bool
}

// NewCLITransport constructs a CLITransport for headless Cursor CLI invocations.
func NewCLITransport(cfg CLIConfig) *CLITransport {
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	if strings.TrimSpace(cfg.Binary) == "" {
		cfg.Binary = "agent"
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
	merged := make(map[string]string, len(c.cfg.ExtraEnv)+len(extra)+2)
	for k, v := range c.cfg.ExtraEnv {
		merged[k] = v
	}
	for k, v := range extra {
		merged[k] = v
	}
	if strings.TrimSpace(configDir) != "" {
		merged["CURSOR_CONFIG_DIR"] = strings.TrimSpace(configDir)
	}
	if strings.TrimSpace(execToken) != "" {
		merged[activeconv.EnvExecToken] = strings.TrimSpace(execToken)
	}
	return activeconv.SanitizedSubprocessEnv(os.Environ(), flattenEnvMap(merged))
}

func (c *CLITransport) runOneShot(ctx context.Context, method string, args []string, workDir string, env []string) ([]byte, error) {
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

	cmd := exec.Command(c.cfg.Binary, args...)
	if wd := firstNonEmpty(workDir, c.cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("cursor %s stdout pipe: %w", method, err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("cursor %s stderr pipe: %w", method, err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("cursor %s start %q: %w", method, c.cfg.Binary, err)
	}

	var outBuf, errBuf []byte
	var outErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		outBuf, outErr = io.ReadAll(io.LimitReader(stdoutPipe, 8<<20))
	}()
	go func() {
		defer wg.Done()
		errBuf, _ = io.ReadAll(io.LimitReader(stderrPipe, maxStderrTailBytes))
	}()

	doneCh := make(chan struct{})
	var waitErr error
	go func() {
		wg.Wait()
		waitErr = cmd.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
	case <-ctx.Done():
		terminateProcessGroup(cmd, doneCh, c.shutdownGrace)
		return nil, ctx.Err()
	}

	stderrStr := strings.TrimSpace(string(errBuf))
	if waitErr != nil {
		detail := firstNonEmpty(stderrStr, strings.TrimSpace(string(outBuf)))
		wrapped := wrapRateLimitIfNeeded(method, detail, fmt.Errorf("cursor %s (%w): %s", method, waitErr, detail))
		return nil, wrapped
	}
	if outErr != nil {
		return nil, fmt.Errorf("cursor %s read stdout: %w", method, outErr)
	}
	return outBuf, nil
}

func (c *CLITransport) ListModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	qCtx, cancel := withDefaultTimeout(ctx, cliQueryTimeout)
	defer cancel()
	out, err := c.runOneShot(qCtx, "list-models", []string{"--list-models"}, "", c.buildEnv(nil, "", ""))
	if err != nil {
		return nil, err
	}
	return parseListModelsOutput(out), nil
}

func (c *CLITransport) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	qCtx, cancel := withDefaultTimeout(ctx, cliQueryTimeout)
	defer cancel()
	out, err := c.runOneShot(qCtx, "create-chat", []string{"create-chat"}, req.WorkDir, c.buildEnv(req.ExtraEnv, req.ConfigDir, req.ExecToken))
	if err != nil {
		return "", err
	}
	sid := parseCreateChatOutput(out)
	if sid == "" {
		return "", errors.New("cursor: create-chat returned empty session id")
	}
	return sid, nil
}

func parseCreateChatOutput(raw []byte) string {
	trimmed := strings.TrimSpace(stripANSI(string(raw)))
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "{") {
		var obj map[string]any
		if json.Unmarshal([]byte(trimmed), &obj) == nil {
			if id := firstNonEmpty(strVal(obj["session_id"]), strVal(obj["sessionId"]), strVal(obj["chat_id"]), strVal(obj["chatId"]), strVal(obj["id"])); id != "" {
				return id
			}
		}
	}
	lines := strings.Split(trimmed, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) > 0 {
			return fields[len(fields)-1]
		}
	}
	return ""
}

// BuildCLIArgs constructs the argument vector for `agent -p`.
func BuildCLIArgs(req TurnRequest, extraArgs []string) []string {
	args := []string{
		"-p",
		"--output-format", "stream-json",
		"--stream-partial-output",
		"--trust",
		"--approve-mcps",
	}
	if sid := strings.TrimSpace(req.SessionID); sid != "" {
		args = append(args, "--resume", sid)
	}
	if model := strings.TrimSpace(req.Model); model != "" {
		args = append(args, "--model", model)
	}
	if wd := strings.TrimSpace(req.WorkDir); wd != "" {
		args = append(args, "--workspace", wd)
	}
	if req.ReadOnly || isStrictPolicy(req.ApprovalPolicy) {
		args = append(args, "--mode", "plan")
	} else {
		args = append(args, "--force", "--sandbox", "enabled")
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

	args := BuildCLIArgs(req, c.cfg.Args)
	cmd := exec.Command(c.cfg.Binary, args...)
	if wd := firstNonEmpty(req.WorkDir, c.cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = c.buildEnv(req.ExtraEnv, req.ConfigDir, req.ExecToken)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("cursor start turn stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("cursor start turn stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("cursor start %q: %w", c.cfg.Binary, err)
	}

	st := &cliTurnStream{
		cmd:           cmd,
		eventsCh:      make(chan TurnEvent, 64),
		cancelCh:      make(chan struct{}),
		doneCh:        make(chan struct{}),
		shutdownGrace: c.shutdownGrace,
	}

	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})

	go func() {
		defer close(stdoutDone)
		st.readStdout(stdoutPipe)
	}()
	go func() {
		defer close(stderrDone)
		st.drainStderr(stderrPipe)
	}()
	go func() {
		<-stdoutDone
		<-stderrDone
		waitErr := cmd.Wait()
		if waitErr != nil && !st.closed.Load() {
			tail := st.stderrTail()
			msg := fmt.Sprintf("cursor agent exited (%v)", waitErr)
			if tail != "" {
				msg += ": " + tail
			}
			st.finalErr = wrapRateLimitIfNeeded("agent", tail, errors.New(msg))
		}
		close(st.eventsCh)
		close(st.doneCh)
	}()

	return st, nil
}

type cliTurnStream struct {
	cmd           *exec.Cmd
	shutdownGrace time.Duration

	eventsCh chan TurnEvent
	cancelCh chan struct{}
	doneCh   chan struct{}

	stderrMu  sync.Mutex
	stderrBuf []byte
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
			if ev, ok := parseCursorStreamLine(trimmed); ok {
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
		terminateProcessGroup(s.cmd, s.doneCh, s.shutdownGrace)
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

func parseCursorStreamLine(line []byte) (TurnEvent, bool) {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m == nil {
		return TurnEvent{}, false
	}
	typ := strings.ToLower(firstNonEmpty(strVal(m["type"]), strVal(m["event"])))
	if typ == "" {
		return TurnEvent{}, false
	}
	ev := TurnEvent{
		Type:           typ,
		Subtype:        strings.ToLower(strVal(m["subtype"])),
		SessionID:      firstNonEmpty(strVal(m["session_id"]), strVal(m["sessionId"])),
		ItemID:         firstNonEmpty(strVal(m["model_call_id"]), strVal(m["item_id"]), strVal(m["id"])),
		CallID:         firstNonEmpty(strVal(m["call_id"]), strVal(m["callId"])),
		Model:          strVal(m["model"]),
		TranscriptPath: firstNonEmpty(strVal(m["transcript_path"]), strVal(m["transcriptPath"])),
		Timestamp:      firstNonEmpty(strVal(m["timestamp"]), strVal(m["created_at"])),
	}

	switch typ {
	case "system":
		return ev, true

	case "thinking":
		ev.Text = firstNonEmpty(strVal(m["text"]), strVal(m["delta"]))
		ev.IsDelta = ev.Subtype == "delta" || strVal(m["delta"]) != ""
		return ev, true

	case "assistant":
		_, hasTS := m["timestamp_ms"]
		if deltaFlag, ok := m["delta"].(bool); ok {
			ev.IsDelta = deltaFlag
		} else if ds, ok := m["delta"].(string); (ok && ds != "") || ev.Subtype == "delta" || (hasTS && ev.Subtype != "completed") {
			ev.IsDelta = true
		}
		msgMap := jMap(m["message"])
		if msgMap != nil && ev.ItemID == "" {
			ev.ItemID = firstNonEmpty(strVal(msgMap["id"]), strVal(msgMap["model_call_id"]))
		}
		ev.Text = extractCursorMessageText(m)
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
		ev.Text = extractCursorMessageText(m)
		return ev, true

	case "tool_call":
		ev.Status = ev.Subtype
		tc := jMap(m["tool_call"])
		if tc == nil {
			tc = jMap(m["toolCall"])
		}
		ev.ToolName, ev.Text = extractCursorToolCall(tc, m)
		return ev, true

	case "result":
		isErr, _ := m["is_error"].(bool)
		ev.IsError = isErr || ev.Subtype == "error"
		ev.Text = firstNonEmpty(strVal(m["result"]), strVal(m["text"]), strVal(m["message"]))
		if ev.IsError {
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), ev.Text)
		}
		if usageMap := jMap(m["usage"]); usageMap != nil {
			u := parseCursorUsage(usageMap)
			ev.Usage = &u
		}
		return ev, true

	case "error":
		ev.IsError = true
		ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["message"]), strVal(m["text"]))
		return ev, true

	default:
		ev.Text = firstNonEmpty(strVal(m["text"]), strVal(m["message"]))
		return ev, true
	}
}

func extractCursorMessageText(m map[string]any) string {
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
			return joinCursorContentParts(arr)
		}
	}
	if s, ok := m["content"].(string); ok && s != "" {
		return s
	}
	if arr, ok := m["content"].([]any); ok {
		return joinCursorContentParts(arr)
	}
	return ""
}

func joinCursorContentParts(parts []any) string {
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

func extractCursorToolCall(tc map[string]any, root map[string]any) (toolName, text string) {
	if tc == nil {
		return firstNonEmpty(strVal(root["tool_name"]), strVal(root["tool"]), strVal(root["name"])),
			firstNonEmpty(strVal(root["text"]), strVal(root["output"]))
	}
	toolName = firstNonEmpty(strVal(tc["name"]), strVal(tc["toolName"]), strVal(tc["tool_name"]))
	text = firstNonEmpty(strVal(tc["output"]), strVal(tc["text"]))
	for k, v := range tc {
		sub := jMap(v)
		if sub == nil {
			continue
		}
		args := jMap(sub["args"])
		res := jMap(sub["result"])
		switch {
		case strings.EqualFold(k, "mcpToolCall"):
			if args != nil {
				toolName = firstNonEmpty(strVal(args["toolName"]), strVal(args["tool_name"]), strVal(args["name"]), toolName, "mcpToolCall")
			}
		case strings.EqualFold(k, "shellToolCall"):
			toolName = firstNonEmpty(toolName, "shell")
			if args != nil && text == "" {
				text = strVal(args["command"])
			}
		case strings.HasSuffix(strings.ToLower(k), "toolcall"):
			if toolName == "" {
				toolName = strings.TrimSuffix(k, "ToolCall")
			}
			if args != nil && text == "" {
				text = firstNonEmpty(strVal(args["path"]), strVal(args["command"]), strVal(args["query"]))
			}
		}
		if res != nil {
			if succ := jMap(res["success"]); succ != nil && text == "" {
				text = firstNonEmpty(strVal(succ["stdout"]), strVal(succ["content"]), strVal(succ["message"]))
			}
		}
	}
	if toolName == "" {
		toolName = "tool_call"
	}
	return toolName, text
}

func extractErrorMsg(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		return firstNonEmpty(strVal(x["message"]), strVal(x["error"]), strVal(x["detail"]))
	default:
		return ""
	}
}

func parseCursorUsage(m map[string]any) lsclient.TokenUsage {
	return lsclient.TokenUsage{
		InputTokens:      int64Val(m, "inputTokens", "input_tokens", "prompt_tokens"),
		CacheReadTokens:  int64Val(m, "cacheReadTokens", "cache_read_tokens", "cachedInputTokens", "cached_input_tokens"),
		CacheWriteTokens: int64Val(m, "cacheWriteTokens", "cache_write_tokens"),
		OutputTokens:     int64Val(m, "outputTokens", "output_tokens", "completion_tokens"),
		ThinkingTokens:   int64Val(m, "thinkingTokens", "thinking_tokens", "reasoningTokens", "reasoning_tokens"),
		ModelCalls:       max(int(int64Val(m, "modelCalls", "model_calls")), 1),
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

// --- Opt-In ACP (Agent Client Protocol) Transport ---

// ACPConn abstracts a bidirectional NDJSON JSON-RPC 2.0 stream for ACPTransport.
type ACPConn interface {
	Send(ctx context.Context, payload []byte) error
	Receive(ctx context.Context) ([]byte, error)
	Close() error
}

// ACPConfig configures StartACPTransport spawning `agent acp`.
type ACPConfig struct {
	Binary        string
	Args          []string
	WorkDir       string
	ExtraEnv      map[string]string
	ShutdownGrace time.Duration
}

// ACPTransport implements Transport over `agent acp` JSON-RPC 2.0 stdio.
type ACPTransport struct {
	cfg           ACPConfig
	conn          ACPConn
	nextID        atomic.Int64
	shutdownGrace time.Duration

	pendingMu sync.Mutex
	pending   map[string]chan acpOutcome

	streamsMu sync.Mutex
	streams   map[string]*acpTurnStream

	hookMu       sync.RWMutex
	onServerReq  func(id json.RawMessage, method string, params json.RawMessage)
	onEOF        func(error)
	modelsMu     sync.Mutex
	cachedModels []lsclient.ModelInfo

	closed    atomic.Bool
	closeOnce sync.Once
	doneCh    chan struct{}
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

// StartACPTransport spawns `<bin> acp` with Setpgid:true and sanitized env.
func StartACPTransport(ctx context.Context, cfg ACPConfig) (*ACPTransport, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = "agent"
	}
	args := append([]string{"acp"}, cfg.Args...)
	cmd := exec.Command(bin, args...)
	if wd := strings.TrimSpace(cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), flattenEnvMap(cfg.ExtraEnv))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("cursor acp stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("cursor acp stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("cursor acp stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("cursor acp start %q: %w", bin, err)
	}

	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	sc := &subprocessACPConn{
		cmd:           cmd,
		stdin:         stdin,
		stdout:        bufio.NewReaderSize(stdout, 64*1024),
		doneCh:        make(chan struct{}),
		shutdownGrace: grace,
	}
	stderrDone := make(chan struct{})
	go func() {
		defer close(stderrDone)
		sc.drainStderr(stderr)
	}()
	go func() {
		<-stderrDone
		sc.waitErr = cmd.Wait()
		close(sc.doneCh)
	}()

	return NewACPTransport(sc, cfg), nil
}

// NewACPTransport wraps an existing ACPConn (useful with mock connections in tests).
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
		doneCh:        make(chan struct{}),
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
		return fmt.Errorf("cursor acp initialize: %w", err)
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
	} else if lsclient.IsRateLimitErr(err) {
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
			ExtraEnv:      a.cfg.ExtraEnv,
			ShutdownGrace: a.shutdownGrace,
		})
		if models, cliErr := cli.ListModels(ctx); cliErr == nil && len(models) > 0 {
			return models, nil
		}
	}
	return nil, nil
}

func (a *ACPTransport) CreateSession(ctx context.Context, req CreateSessionRequest) (string, error) {
	if a == nil || a.closed.Load() {
		return "", ErrClosed
	}
	params := map[string]any{
		"cwd": firstNonEmpty(req.WorkDir, a.cfg.WorkDir, "."),
	}
	var mcpServers []map[string]any
	if mcpURL := strings.TrimSpace(req.MCPURL); mcpURL != "" {
		srv := map[string]any{
			"type": "http",
			"name": "nectere",
			"url":  mcpURL,
		}
		if tok := strings.TrimSpace(req.ExecToken); tok != "" {
			srv["headers"] = []map[string]string{
				{"name": "Authorization", "value": "Bearer " + tok},
			}
		}
		mcpServers = append(mcpServers, srv)
	}
	params["mcpServers"] = mcpServers
	var resp struct {
		SessionID string `json:"sessionId"`
		SessionSn string `json:"session_id"`
		ID        string `json:"id"`
	}
	if err := a.call(normalizeCtx(ctx), "session/new", params, &resp); err != nil {
		return "", err
	}
	sid := firstNonEmpty(resp.SessionID, resp.SessionSn, resp.ID)
	if sid == "" {
		return "", errors.New("cursor acp session/new returned empty sessionId")
	}
	return sid, nil
}

func (a *ACPTransport) StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error) {
	if a == nil || a.closed.Load() {
		return nil, ErrClosed
	}
	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		return nil, errors.New("cursor acp: sessionId is required")
	}
	if req.Model != "" {
		_ = a.call(normalizeCtx(ctx), "session/set_model", map[string]any{
			"sessionId": sid,
			"modelId":   req.Model,
		}, nil)
	}
	modeID := "agent"
	if req.ReadOnly || isStrictPolicy(req.ApprovalPolicy) {
		modeID = "plan"
	}
	_ = a.call(normalizeCtx(ctx), "session/set_mode", map[string]any{
		"sessionId": sid,
		"modeId":    modeID,
	}, nil)

	stream := &acpTurnStream{
		acp:       a,
		sessionID: sid,
		eventsCh:  make(chan TurnEvent, 64),
		cancelCh:  make(chan struct{}),
	}
	a.streamsMu.Lock()
	a.streams[sid] = stream
	a.streamsMu.Unlock()

	go func() {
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
		err := a.call(context.Background(), "session/prompt", map[string]any{
			"sessionId": sid,
			"prompt":    []map[string]any{{"type": "text", "text": req.Prompt}},
		}, &resp)
		if err != nil {
			stream.setFinalErr(err)
			return
		}
		if len(resp.Usage) > 0 {
			u := parseCursorUsage(resp.Usage)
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
		return errors.New("cursor acp respond: missing id")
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
		a.closed.Store(true)
		if a.conn != nil {
			err = a.conn.Close()
		}
		a.failPending(ErrClosed)
		a.streamsMu.Lock()
		for _, s := range a.streams {
			s.setFinalErr(ErrClosed)
			s.closeEvents()
		}
		a.streams = make(map[string]*acpTurnStream)
		a.streamsMu.Unlock()
	})
	return err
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
	defer func() {
		a.failPending(ErrClosed)
		close(a.doneCh)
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
		line, err := a.conn.Receive(context.Background())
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
				out.err = fmt.Errorf("cursor acp error (%d): %s", msg.Error.Code, msg.Error.Message)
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
	sid := firstNonEmpty(strVal(m["sessionId"]), strVal(m["session_id"]))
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
		txt := extractCursorMessageText(update)
		if txt != "" {
			stream.push(TurnEvent{Type: "assistant", SessionID: sid, Text: txt, IsDelta: true})
		}
	case "tool_call", "tool_call_update":
		stream.push(TurnEvent{
			Type:      "tool_call",
			SessionID: sid,
			CallID:    firstNonEmpty(strVal(update["toolCallId"]), strVal(update["callId"])),
			ToolName:  firstNonEmpty(strVal(update["title"]), strVal(update["toolName"]), strVal(update["kind"])),
			Status:    strVal(update["status"]),
			Text:      strVal(update["rawOutput"]),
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
	acp       *ACPTransport
	sessionID string
	eventsCh  chan TurnEvent
	cancelCh  chan struct{}
	errMu     sync.Mutex
	finalErr  error
	closeOnce sync.Once
	evOnce    sync.Once
	closed    atomic.Bool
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

func (s *acpTurnStream) push(ev TurnEvent) {
	if s.closed.Load() {
		return
	}
	select {
	case s.eventsCh <- ev:
	case <-s.cancelCh:
	}
}

func (s *acpTurnStream) closeEvents() {
	s.evOnce.Do(func() {
		close(s.eventsCh)
	})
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
		s.closed.Store(true)
		close(s.cancelCh)
		if s.acp != nil {
			_ = s.acp.CancelSession(context.Background(), s.sessionID)
		}
	})
	return nil
}

type subprocessACPConn struct {
	cmd           *exec.Cmd
	stdin         io.WriteCloser
	stdout        *bufio.Reader
	writeMu       sync.Mutex
	doneCh        chan struct{}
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
		_ = s.stdin.Close()
		terminateProcessGroup(s.cmd, s.doneCh, s.shutdownGrace)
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

func jMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func strVal(v any) string       { s, _ := v.(string); return strings.TrimSpace(s) }

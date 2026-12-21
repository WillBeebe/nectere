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

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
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
	text := faritext.Substring(strings.ToLower(strings.TrimSpace(msg)))
	windows := faritext.Windows(text, 64)
	for _, message := range windows {
		res, err := CursorRateLimit(CursorRateLimitInput{Message: message, CanExact: len(windows) == 1})
		if err == nil && res.Limited {
			return true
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

// ForkSessionRequest configures forking an existing Cursor session.
type ForkSessionRequest struct {
	CreateSessionRequest
	ForkFromID    string
	ForkStepIndex int32
}

// ForkTransport is an optional Transport capability implemented by transports
// that support forking an existing session (e.g. ACP `session/fork`).
// When nativeFork is false, the transport created a fresh isolated session and
// the Driver carries bounded parent transcript context into Turn 1.
type ForkTransport interface {
	ForkSession(ctx context.Context, req ForkSessionRequest) (sessionID string, nativeFork bool, err error)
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

// ForkSession creates an isolated child chat for headless CLI mode (nativeFork=false)
// so the parent chat history is never mutated; the Driver supplies bounded
// parent transcript context on the child's first turn.
func (c *CLITransport) ForkSession(ctx context.Context, req ForkSessionRequest) (string, bool, error) {
	sid, err := c.CreateSession(ctx, req.CreateSessionRequest)
	if err != nil {
		return "", false, err
	}
	return sid, false, nil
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

func splitCursorCLIModelAndEffort(raw string) (model, reasoningEffort string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", ""
	}
	base, effort := splitColonOrAtEffort(trimmed)
	if supportsCursorReasoningEffort(base, effort) {
		return strings.ToLower(strings.TrimSpace(base)), effort
	}
	return trimmed, ""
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
	if model, reasoningEffort := splitCursorCLIModelAndEffort(req.Model); model != "" {
		args = append(args, "--model", model)
		if reasoningEffort != "" {
			args = append(args, "--reasoning-effort", reasoningEffort)
		}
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
		isErr, _ := m["is_error"].(bool)
		if isErr || ev.Subtype == "error" || m["error"] != nil {
			ev.IsError = true
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), strVal(m["message"]), strVal(m["text"]))
		}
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
		ev.Status = firstNonEmpty(strVal(m["status"]), ev.Subtype)
		tc := jMap(m["tool_call"])
		if tc == nil {
			tc = jMap(m["toolCall"])
		}
		ev.ToolName, ev.Text = extractCursorToolCall(tc, m)
		if isErr, _ := m["is_error"].(bool); isErr || isToolErrorStatus(ev.Status) || m["error"] != nil {
			ev.IsError = true
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), ev.Status)
		} else if tc != nil {
			if errMsg := extractCursorToolCallError(tc); errMsg != "" {
				ev.IsError = true
				ev.ErrorMessage = errMsg
			}
		}
		return ev, true

	case "tool_result":
		ev.Status = firstNonEmpty(strVal(m["status"]), ev.Subtype, "completed")
		ev.ToolName = firstNonEmpty(strVal(m["tool_name"]), strVal(m["tool"]), strVal(m["name"]))
		ev.Text = firstNonEmpty(strVal(m["output"]), strVal(m["text"]), strVal(m["content"]))
		isErr, _ := m["is_error"].(bool)
		if isErr || isToolErrorStatus(ev.Status) || m["error"] != nil {
			ev.IsError = true
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), ev.Status)
		}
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

func extractCursorToolCallError(tc map[string]any) string {
	if msg := extractErrorMsg(tc["error"]); msg != "" {
		return msg
	}
	if isErr, _ := tc["is_error"].(bool); isErr {
		return firstNonEmpty(strVal(tc["status"]), "tool_error")
	}
	for _, v := range tc {
		sub := jMap(v)
		if sub == nil {
			continue
		}
		if res := jMap(sub["result"]); res != nil {
			if msg := firstNonEmpty(extractErrorMsg(res["error"]), extractErrorMsg(res["failure"]), extractErrorMsg(res["rejected"])); msg != "" {
				return msg
			}
		}
	}
	return ""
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

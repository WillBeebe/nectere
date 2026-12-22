package claude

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

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const maxStderrTailBytes = 16 << 10

var (
	sentinel429Once sync.Once
	sentinel429Err  error

	claudeStrippedEnvKeys = map[string]struct{}{
		"CLAUDECODE":             {},
		"CLAUDE_CODE_ENTRYPOINT": {},
		"CLAUDE_CODE_SSE_PORT":   {},
		"CLAUDE_CODE_SESSION_ID": {},
	}
)

// RateLimitError represents an HTTP 429 / quota rate limit returned by Claude
// Code CLI and satisfies lsclient.IsRateLimitErr(err).
type RateLimitError struct {
	Method  string
	Code    int
	Message string
}

func (e *RateLimitError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("claude rate limit (%s, code %d): %s", e.Method, e.Code, e.Message)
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
		sentinel429Err = lsclient.New("http://"+ln.Addr().String(), "claude-probe").
			SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
				CascadeID: "claude-429-probe",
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
		strings.Contains(low, "code 429") ||
		strings.Contains(low, "error 429") ||
		strings.Contains(low, "error: 429") ||
		strings.Contains(low, "(429)") ||
		strings.Contains(low, " 429 ") ||
		strings.HasPrefix(low, "429 ") ||
		strings.HasSuffix(low, " 429") ||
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

// TurnRequest configures a single turn execution against Claude Code CLI.
type TurnRequest struct {
	SessionID      string
	ForkFromID     string
	Resume         bool
	Prompt         string
	SystemPrompt   string
	Model          string
	Effort         string
	WorkDir        string
	ReadOnly       bool
	ApprovalPolicy string
	MCPURL         string
	ExecToken      string
	ConfigDir      string
	MCPConfigPath  string
	SettingsPath   string
	ExtraEnv       map[string]string
}

// TurnEvent represents a normalized event parsed from Claude CLI stream-json NDJSON.
type TurnEvent struct {
	Type            string
	Subtype         string
	SessionID       string
	ItemID          string
	CallID          string
	Model           string
	ToolName        string
	Text            string
	Status          string
	TranscriptPath  string
	FailedMCPServer string
	IsDelta         bool
	IsError         bool
	IsRateLimit     bool
	ErrorMessage    string
	Timestamp       string
	Usage           *lsclient.TokenUsage
}

// TurnStream reads TurnEvents sequentially until io.EOF or error.
type TurnStream interface {
	Next(ctx context.Context) (TurnEvent, error)
	Close() error
}

// Transport abstracts Claude session turn execution (CLITransport or an
// injectable test mock).
type Transport interface {
	Initialize(ctx context.Context) error
	StartTurn(ctx context.Context, req TurnRequest) (TurnStream, error)
	CancelSession(ctx context.Context, sessionID string) error
	Close() error
}

// ModelLister is an optional Transport interface for listing available models.
type ModelLister interface {
	ListModels(ctx context.Context) ([]lsclient.ModelInfo, error)
}

// ListModelAliases reads the current Claude CLI model aliases from --help.
// A short timeout keeps catalog refresh from stalling Comlink capacity.
func (c *CLITransport) ListModelAliases(ctx context.Context) ([]string, error) {
	if c == nil || c.closed.Load() {
		return nil, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	qctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	bin := strings.TrimSpace(c.cfg.Binary)
	if bin == "" {
		bin = "claude"
	}
	cmd := exec.CommandContext(qctx, bin, "--help")
	cmd.Env = c.buildEnv(nil, "")
	out, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return parseClaudeHelpModelAliases(string(out)), nil
}

// CLIConfig configures CLITransport spawning headless `claude -p`.
type CLIConfig struct {
	Binary        string
	Args          []string
	WorkDir       string
	ExtraEnv      map[string]string
	ShutdownGrace time.Duration
	geteuid       func() int
}

// CLITransport implements Transport using headless `claude -p` subprocesses.
type CLITransport struct {
	cfg           CLIConfig
	shutdownGrace time.Duration
	geteuid       func() int
	closed        atomic.Bool
}

// NewCLITransport constructs a CLITransport for headless Claude Code CLI invocations.
func NewCLITransport(cfg CLIConfig) *CLITransport {
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	if strings.TrimSpace(cfg.Binary) == "" {
		cfg.Binary = "claude"
	}
	geteuid := cfg.geteuid
	if geteuid == nil {
		geteuid = os.Geteuid
	}
	return &CLITransport{
		cfg:           cfg,
		shutdownGrace: grace,
		geteuid:       geteuid,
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
	return nil
}

func (c *CLITransport) buildEnv(extra map[string]string, execToken string) []string {
	merged := make(map[string]string, len(c.cfg.ExtraEnv)+len(extra)+2)
	for k, v := range c.cfg.ExtraEnv {
		if _, blocked := claudeStrippedEnvKeys[strings.ToUpper(strings.TrimSpace(k))]; !blocked {
			merged[k] = v
		}
	}
	for k, v := range extra {
		if _, blocked := claudeStrippedEnvKeys[strings.ToUpper(strings.TrimSpace(k))]; !blocked {
			merged[k] = v
		}
	}
	if strings.TrimSpace(execToken) != "" {
		merged[activeconv.EnvExecToken] = strings.TrimSpace(execToken)
	}
	merged["NECTERE_WORKER_BEARER"] = "1"

	base := filterClaudeEnv(os.Environ())
	return activeconv.SanitizedSubprocessEnv(base, flattenEnvMap(merged))
}

func filterClaudeEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, blocked := claudeStrippedEnvKeys[strings.ToUpper(kv[:idx])]; blocked {
				continue
			}
		}
		out = append(out, kv)
	}
	return out
}

// Plan mode prevents a leased worker from submitting its result. Only a
// worker with a scoped MCP configuration and execution token gets reporting
// tools. The daemon still checks the role and lease on each request.
const readOnlyAllowedTools = "Read,Grep,Glob," +
	"mcp__nectere__nex_swarm_status,mcp__nectere__nex_board_read,mcp__nectere__nex_board_post," +
	"mcp__nectere__nex_blackboard_query,mcp__nectere__nex_artifact_read,mcp__nectere__nex_wait," +
	"mcp__nectere__nex_work_report,mcp__nectere__nex_witness_review,mcp__nectere__nex_verify_run," +
	"mcp__nectere__nex_accord_vote,mcp__nectere__nex_accord_attest,mcp__nectere__nex_accord_propose," +
	"mcp__nectere__nex_codex,mcp__nectere__nex_fari,mcp__nectere__nex_scriptum,mcp__nectere__nex_workspace"

// rootDefaultWorkerAllowedTools is used with --permission-mode dontAsk when
// running headless as uid=0 (where Claude CLI disallows bypassPermissions).
const rootDefaultWorkerAllowedTools = "Bash,Edit,Write,NotebookEdit,Read,Grep,Glob,WebFetch,WebSearch,mcp__nectere"

func resolveEffectivePermissionMode(req TurnRequest, euid int) (mode, disallowedTools, allowedTools string) {
	if isStrictPolicy(req.ApprovalPolicy) {
		return "plan", "Edit,Write,NotebookEdit", ""
	}
	if req.ReadOnly {
		if strings.TrimSpace(req.MCPURL) == "" || strings.TrimSpace(req.ExecToken) == "" ||
			(strings.TrimSpace(req.MCPConfigPath) == "" && strings.TrimSpace(req.ConfigDir) == "") {
			return "plan", "Edit,Write,NotebookEdit", ""
		}
		return "dontAsk", "Bash,Edit,Write,NotebookEdit", readOnlyAllowedTools
	}
	raw := strings.TrimSpace(req.ApprovalPolicy)
	if raw == "" {
		// Headless workers can't answer permission prompts, so no mode means
		// every write and MCP call is denied. Default to the documented yolo
		// policy; root can't use bypassPermissions, so fall back to dontAsk
		// with an explicit worker tool allowlist (including mcp__nectere).
		if euid == 0 {
			return "dontAsk", "", rootDefaultWorkerAllowedTools
		}
		return "bypassPermissions", "", ""
	}
	switch strings.ToLower(raw) {
	case "yolo", "bypasspermissions", "bypass-permissions", "bypass_permissions":
		return "bypassPermissions", "", ""
	case "auto":
		return "auto", "", ""
	case "acceptedits", "accept-edits", "accept_edits":
		return "acceptEdits", "", ""
	case "dontask", "dont-ask", "dont_ask":
		return "dontAsk", "", ""
	case "default":
		return "default", "", ""
	default:
		return raw, "", ""
	}
}

func validatePermissionForUID(mode string, euid int) error {
	if mode == "bypassPermissions" && euid == 0 {
		return errors.New("claude: --permission-mode bypassPermissions (yolo) is disallowed when running as uid=0 (root); run as a non-root user or use ApprovalPolicy=\"acceptEdits\", \"auto\", or \"dontAsk\"")
	}
	return nil
}

// BuildCLIArgs constructs the argument vector for `claude -p`.
// The prompt itself is piped via stdin by StartTurn rather than passed on argv.
func BuildCLIArgs(req TurnRequest, extraArgs []string) []string {
	return buildCLIArgs(req, extraArgs, os.Geteuid())
}

func buildCLIArgs(req TurnRequest, extraArgs []string, euid int) []string {
	args := []string{
		"-p",
		"--output-format", "stream-json",
		"--verbose",
		"--include-partial-messages",
	}

	sid := strings.TrimSpace(req.SessionID)
	forkFrom := strings.TrimSpace(req.ForkFromID)
	switch {
	case forkFrom != "":
		args = append(args, "--resume", forkFrom, "--fork-session")
		if sid != "" {
			args = append(args, "--session-id", sid)
		}
		if sp := strings.TrimSpace(req.SystemPrompt); sp != "" {
			args = append(args, "--append-system-prompt", sp)
		}
	case req.Resume:
		if sid != "" {
			args = append(args, "--resume", sid)
		}
	default:
		if sid != "" {
			args = append(args, "--session-id", sid)
		}
		if sp := strings.TrimSpace(req.SystemPrompt); sp != "" {
			args = append(args, "--append-system-prompt", sp)
		}
	}

	mcpPath := strings.TrimSpace(req.MCPConfigPath)
	settingsPath := strings.TrimSpace(req.SettingsPath)
	if cfgDir := strings.TrimSpace(req.ConfigDir); cfgDir != "" {
		if mcpPath == "" {
			mcpPath = filepath.Join(cfgDir, "mcp.json")
		}
		if settingsPath == "" {
			settingsPath = filepath.Join(cfgDir, "settings.json")
		}
	}
	if mcpPath != "" {
		args = append(args, "--mcp-config", mcpPath, "--strict-mcp-config")
	}
	if settingsPath != "" {
		args = append(args, "--settings", settingsPath)
	}

	if model := strings.TrimSpace(req.Model); model != "" {
		args = append(args, "--model", model)
	}
	if effort := strings.TrimSpace(req.Effort); effort != "" {
		args = append(args, "--effort", effort)
	}

	permMode, disallowed, allowed := resolveEffectivePermissionMode(req, euid)
	if permMode != "" {
		args = append(args, "--permission-mode", permMode)
	}
	if disallowed != "" {
		args = append(args, "--disallowedTools", disallowed)
	}
	if allowed != "" {
		args = append(args, "--allowedTools", allowed)
	}

	for _, a := range extraArgs {
		if t := strings.TrimSpace(a); t != "" {
			args = append(args, t)
		}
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

	euid := c.geteuid()
	permMode, _, _ := resolveEffectivePermissionMode(req, euid)
	if err := validatePermissionForUID(permMode, euid); err != nil {
		return nil, err
	}

	args := buildCLIArgs(req, c.cfg.Args, euid)
	cmd := exec.Command(c.cfg.Binary, args...)
	if wd := firstNonEmpty(req.WorkDir, c.cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = c.buildEnv(req.ExtraEnv, req.ExecToken)
	cmd.Stdin = strings.NewReader(req.Prompt)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("claude start turn stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("claude start turn stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("claude start %q: %w", c.cfg.Binary, err)
	}

	st := &cliTurnStream{
		cmd:           cmd,
		eventsCh:      make(chan TurnEvent, 64),
		cancelCh:      make(chan struct{}),
		doneCh:        make(chan struct{}),
		shutdownGrace: c.shutdownGrace,
		parser:        newClaudeStreamParser(),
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
			msg := fmt.Sprintf("claude exited (%v)", waitErr)
			if tail != "" {
				msg += ": " + tail
			}
			st.setFinalErr(wrapRateLimitIfNeeded("claude", tail, errors.New(msg)))
		}
		close(st.eventsCh)
		close(st.doneCh)
	}()

	return st, nil
}

type cliTurnStream struct {
	cmd           *exec.Cmd
	shutdownGrace time.Duration
	parser        *claudeStreamParser

	eventsCh chan TurnEvent
	cancelCh chan struct{}
	doneCh   chan struct{}

	stderrMu  sync.Mutex
	stderrBuf []byte

	errMu    sync.Mutex
	finalErr error

	closeOnce sync.Once
	closed    atomic.Bool
}

func (s *cliTurnStream) setFinalErr(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	if s.finalErr == nil {
		s.finalErr = err
	}
	s.errMu.Unlock()
}

func (s *cliTurnStream) getFinalErr() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.finalErr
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
			for _, ev := range s.parser.parseLine(trimmed) {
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
		if err := s.getFinalErr(); err != nil {
			return TurnEvent{}, err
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

// claudeStreamParser decodes Claude Code stream-json NDJSON lines of unbounded
// length into normalized TurnEvents while tracking stream_event message_start
// message IDs so deltas and consolidated assistant messages share ItemID.
type claudeStreamParser struct {
	currentMsgID string
	currentModel string
	blockTypes   map[int]string
}

func newClaudeStreamParser() *claudeStreamParser {
	return &claudeStreamParser{
		blockTypes: make(map[int]string),
	}
}

func (p *claudeStreamParser) parseLine(line []byte) []TurnEvent {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m == nil {
		return nil
	}
	typ := strings.ToLower(firstNonEmpty(strVal(m["type"]), strVal(m["event"])))
	if typ == "" {
		return nil
	}

	base := TurnEvent{
		Type:           typ,
		Subtype:        strings.ToLower(strVal(m["subtype"])),
		SessionID:      firstNonEmpty(strVal(m["session_id"]), strVal(m["sessionId"])),
		ItemID:         firstNonEmpty(strVal(m["uuid"]), strVal(m["item_id"]), strVal(m["id"])),
		Model:          strVal(m["model"]),
		TranscriptPath: firstNonEmpty(strVal(m["transcript_path"]), strVal(m["transcriptPath"])),
		Timestamp:      firstNonEmpty(strVal(m["timestamp"]), strVal(m["created_at"])),
	}

	switch typ {
	case "system":
		if failedName, failedStatus := findFailedMCPServer(m["mcp_servers"]); failedName != "" {
			base.FailedMCPServer = failedName
			base.Status = failedStatus
			base.IsError = true
			base.ErrorMessage = fmt.Sprintf("claude: mcp_server %q failed (status=%s)", failedName, failedStatus)
		}
		return []TurnEvent{base}

	case "stream_event":
		return p.parseStreamEvent(m, base)

	case "assistant":
		return p.parseAssistantLine(m, base)

	case "user":
		return parseUserLine(m, base)

	case "rate_limit_event":
		return parseRateLimitEvent(m, base)

	case "result":
		isErr, _ := m["is_error"].(bool)
		base.IsError = isErr || strings.HasPrefix(base.Subtype, "error")
		base.Text = firstNonEmpty(rawStrVal(m["result"]), rawStrVal(m["text"]), rawStrVal(m["message"]))
		if base.IsError {
			errMsg := firstNonEmpty(
				extractErrorMsg(m["error"]),
				firstStringInSlice(m["errors"]),
				strVal(m["error_message"]),
				base.Text,
				"claude turn failed",
			)
			base.ErrorMessage = errMsg
			if isRateLimitText(errMsg) {
				base.IsRateLimit = true
			}
		}
		if usageMap := jMap(m["usage"]); usageMap != nil {
			u := parseClaudeUsage(usageMap)
			if calls := int(int64Val(m, "num_turns", "numTurns")); calls > 0 {
				u.ModelCalls = calls
			}
			base.Usage = &u
		} else if modelUsage := jMap(m["modelUsage"]); len(modelUsage) > 0 {
			u := parseClaudeModelUsage(modelUsage)
			if calls := int(int64Val(m, "num_turns", "numTurns")); calls > 0 {
				u.ModelCalls = calls
			}
			base.Usage = &u
		}
		return []TurnEvent{base}

	case "error":
		base.IsError = true
		errMsg := firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["message"]), strVal(m["text"]), "claude error")
		base.ErrorMessage = errMsg
		base.IsRateLimit = isRateLimitErrorPayload(m["error"], errMsg)
		return []TurnEvent{base}

	default:
		base.Text = firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["message"]))
		return []TurnEvent{base}
	}
}

func (p *claudeStreamParser) parseStreamEvent(root map[string]any, base TurnEvent) []TurnEvent {
	evMap := jMap(root["event"])
	if evMap == nil {
		return nil
	}
	evType := strings.ToLower(strVal(evMap["type"]))
	switch evType {
	case "message_start":
		if msg := jMap(evMap["message"]); msg != nil {
			if id := strVal(msg["id"]); id != "" {
				p.currentMsgID = id
			}
			if mdl := strVal(msg["model"]); mdl != "" {
				p.currentModel = mdl
			}
		}
		clear(p.blockTypes)
		return nil

	case "content_block_start":
		idx := int(int64Val(evMap, "index"))
		cb := jMap(evMap["content_block"])
		if cb == nil {
			return nil
		}
		cbType := strings.ToLower(strVal(cb["type"]))
		p.blockTypes[idx] = cbType
		msgID := p.currentMsgID
		switch cbType {
		case "tool_use":
			callID := firstNonEmpty(strVal(cb["id"]), strVal(cb["tool_use_id"]))
			toolName := firstNonEmpty(strVal(cb["name"]), "tool_call")
			return []TurnEvent{{
				Type:      "tool_call",
				Subtype:   "started",
				SessionID: base.SessionID,
				ItemID:    msgID,
				CallID:    callID,
				Model:     firstNonEmpty(base.Model, p.currentModel),
				ToolName:  toolName,
				Text:      summarizeToolInput(cb["input"]),
				Status:    "inProgress",
				Timestamp: base.Timestamp,
			}}
		case "text":
			if txt := rawStrVal(cb["text"]); txt != "" {
				return []TurnEvent{{
					Type:      "assistant",
					SessionID: base.SessionID,
					ItemID:    msgID,
					Model:     firstNonEmpty(base.Model, p.currentModel),
					Text:      txt,
					IsDelta:   true,
					Timestamp: base.Timestamp,
				}}
			}
		case "thinking":
			if th := rawStrVal(cb["thinking"]); th != "" {
				return []TurnEvent{{
					Type:      "thinking",
					SessionID: base.SessionID,
					ItemID:    msgID,
					Model:     firstNonEmpty(base.Model, p.currentModel),
					Text:      th,
					IsDelta:   true,
					Timestamp: base.Timestamp,
				}}
			}
		}
		return nil

	case "content_block_delta":
		delta := jMap(evMap["delta"])
		if delta == nil {
			return nil
		}
		deltaType := strings.ToLower(strVal(delta["type"]))
		msgID := p.currentMsgID
		switch deltaType {
		case "text_delta":
			txt := rawStrVal(delta["text"])
			if txt == "" {
				return nil
			}
			return []TurnEvent{{
				Type:      "assistant",
				SessionID: base.SessionID,
				ItemID:    msgID,
				Model:     firstNonEmpty(base.Model, p.currentModel),
				Text:      txt,
				IsDelta:   true,
				Timestamp: base.Timestamp,
			}}
		case "thinking_delta":
			th := rawStrVal(delta["thinking"])
			if th == "" {
				return nil
			}
			return []TurnEvent{{
				Type:      "thinking",
				SessionID: base.SessionID,
				ItemID:    msgID,
				Model:     firstNonEmpty(base.Model, p.currentModel),
				Text:      th,
				IsDelta:   true,
				Timestamp: base.Timestamp,
			}}
		}
		return nil

	case "message_stop":
		p.currentMsgID = ""
		p.currentModel = ""
		clear(p.blockTypes)
		return nil

	default:
		return nil
	}
}

func (p *claudeStreamParser) parseAssistantLine(m map[string]any, base TurnEvent) []TurnEvent {
	var out []TurnEvent

	msgMap := jMap(m["message"])
	msgID := base.ItemID
	model := base.Model
	if msgMap != nil {
		if mid := strVal(msgMap["id"]); mid != "" {
			msgID = mid
		}
		if mdl := strVal(msgMap["model"]); mdl != "" {
			model = mdl
		}
	}

	if errVal, hasErr := m["error"]; hasErr && errVal != nil {
		errMsg := extractErrorMsg(errVal)
		if errMsg != "" {
			out = append(out, TurnEvent{
				Type:         "error",
				SessionID:    base.SessionID,
				ItemID:       msgID,
				Model:        model,
				IsError:      true,
				IsRateLimit:  isRateLimitErrorPayload(errVal, errMsg),
				ErrorMessage: errMsg,
				Timestamp:    base.Timestamp,
			})
		}
	}

	var textParts []string
	var thinkParts []string
	var toolEvents []TurnEvent

	if msgMap != nil {
		switch content := msgMap["content"].(type) {
		case string:
			if content != "" {
				textParts = append(textParts, content)
			}
		case []any:
			for _, el := range content {
				block := jMap(el)
				if block == nil {
					continue
				}
				bType := strings.ToLower(strVal(block["type"]))
				switch bType {
				case "text":
					if t := rawStrVal(block["text"]); t != "" {
						textParts = append(textParts, t)
					}
				case "thinking":
					if t := rawStrVal(block["thinking"]); t != "" {
						thinkParts = append(thinkParts, t)
					}
				case "tool_use":
					callID := firstNonEmpty(strVal(block["id"]), strVal(block["tool_use_id"]))
					toolName := firstNonEmpty(strVal(block["name"]), "tool_call")
					toolEvents = append(toolEvents, TurnEvent{
						Type:      "tool_call",
						Subtype:   "inProgress",
						SessionID: base.SessionID,
						ItemID:    msgID,
						CallID:    callID,
						Model:     model,
						ToolName:  toolName,
						Text:      summarizeToolInput(block["input"]),
						Status:    "inProgress",
						Timestamp: base.Timestamp,
					})
				}
			}
		}
		if len(textParts) == 0 {
			if t := rawStrVal(msgMap["text"]); t != "" {
				textParts = append(textParts, t)
			}
		}
	} else if t := firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["content"])); t != "" {
		textParts = append(textParts, t)
	}

	if len(thinkParts) > 0 {
		out = append(out, TurnEvent{
			Type:      "thinking",
			SessionID: base.SessionID,
			ItemID:    msgID,
			Model:     model,
			Text:      strings.Join(thinkParts, "\n"),
			Status:    "completed",
			Timestamp: base.Timestamp,
		})
	}
	if len(textParts) > 0 {
		out = append(out, TurnEvent{
			Type:      "assistant",
			SessionID: base.SessionID,
			ItemID:    msgID,
			Model:     model,
			Text:      strings.Join(textParts, ""),
			Status:    "completed",
			Timestamp: base.Timestamp,
		})
	}
	out = append(out, toolEvents...)
	return out
}

func parseUserLine(m map[string]any, base TurnEvent) []TurnEvent {
	msgMap := jMap(m["message"])
	if msgMap == nil {
		if t := firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["content"])); t != "" {
			base.Text = t
			return []TurnEvent{base}
		}
		return nil
	}

	var out []TurnEvent
	var userText []string
	switch content := msgMap["content"].(type) {
	case string:
		if content != "" {
			userText = append(userText, content)
		}
	case []any:
		for _, el := range content {
			block := jMap(el)
			if block == nil {
				continue
			}
			bType := strings.ToLower(strVal(block["type"]))
			switch bType {
			case "tool_result":
				callID := firstNonEmpty(strVal(block["tool_use_id"]), strVal(block["call_id"]), strVal(block["id"]))
				isErr, _ := block["is_error"].(bool)
				status := "completed"
				if isErr {
					status = "error"
				}
				out = append(out, TurnEvent{
					Type:      "tool_result",
					SessionID: base.SessionID,
					ItemID:    base.ItemID,
					CallID:    callID,
					Text:      extractToolResultText(block["content"]),
					IsError:   isErr,
					Status:    status,
					Timestamp: base.Timestamp,
				})
			case "text":
				if t := rawStrVal(block["text"]); t != "" {
					userText = append(userText, t)
				}
			}
		}
	}
	if len(userText) > 0 {
		ev := base
		ev.Text = strings.Join(userText, "\n")
		out = append(out, ev)
	}
	return out
}

func parseRateLimitEvent(m map[string]any, base TurnEvent) []TurnEvent {
	info := jMap(m["rate_limit_info"])
	statusStr := strings.ToLower(firstNonEmpty(strVal(info["status"]), strVal(m["status"])))
	errMsg := firstNonEmpty(extractErrorMsg(m["error"]), strVal(info["message"]), strVal(m["message"]), strVal(m["text"]))
	code := int(int64Val(m, "code", "status_code", "statusCode"))
	isErr, _ := m["is_error"].(bool)

	if (statusStr == "allowed" || statusStr == "allowed_warning") && !isErr && code != http.StatusTooManyRequests && errMsg == "" {
		return nil
	}

	if errMsg == "" {
		if info != nil {
			if rlType := strVal(info["rateLimitType"]); rlType != "" {
				errMsg = fmt.Sprintf("rate limit rejected (%s)", rlType)
			}
		}
		if errMsg == "" {
			errMsg = "rate limit exceeded (429)"
		}
	}
	base.Type = "rate_limit"
	base.IsError = true
	base.IsRateLimit = true
	base.ErrorMessage = errMsg
	return []TurnEvent{base}
}

func findFailedMCPServer(raw any) (name, status string) {
	arr, ok := raw.([]any)
	if !ok {
		return "", ""
	}
	for _, el := range arr {
		srv := jMap(el)
		if srv == nil {
			continue
		}
		srvName := strVal(srv["name"])
		if !strings.EqualFold(srvName, "nectere") {
			continue
		}
		srvStatus := strings.ToLower(strVal(srv["status"]))
		switch srvStatus {
		case "", "connected", "ok", "ready":
			return "", ""
		default:
			return srvName, srvStatus
		}
	}
	return "", ""
}

func extractToolResultText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []any:
		var parts []string
		for _, el := range x {
			if m := jMap(el); m != nil {
				if t := firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["content"])); t != "" {
					parts = append(parts, t)
				}
			} else if s := rawStrVal(el); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func summarizeToolInput(v any) string {
	m := jMap(v)
	if m == nil {
		return ""
	}
	if s := firstNonEmpty(strVal(m["command"]), strVal(m["file_path"]), strVal(m["path"]), strVal(m["pattern"]), strVal(m["query"])); s != "" {
		return s
	}
	if len(m) == 0 {
		return ""
	}
	b, err := json.Marshal(m)
	if err != nil {
		return ""
	}
	return string(b)
}

func isRateLimitErrorPayload(errVal any, errMsg string) bool {
	if isRateLimitText(errMsg) {
		return true
	}
	if m := jMap(errVal); m != nil {
		if int(int64Val(m, "status", "status_code", "code")) == http.StatusTooManyRequests {
			return true
		}
		typ := strings.ToLower(strVal(m["type"]))
		if strings.Contains(typ, "rate_limit") {
			return true
		}
	}
	return false
}

func extractErrorMsg(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		return firstNonEmpty(strVal(x["message"]), strVal(x["error"]), strVal(x["detail"]), strVal(x["type"]))
	default:
		return ""
	}
}

func firstStringInSlice(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	for _, el := range arr {
		if s := strVal(el); s != "" {
			return s
		}
		if m := jMap(el); m != nil {
			if s := extractErrorMsg(m); s != "" {
				return s
			}
		}
	}
	return ""
}

func parseClaudeUsage(m map[string]any) lsclient.TokenUsage {
	return lsclient.TokenUsage{
		InputTokens:      int64Val(m, "input_tokens", "inputTokens", "prompt_tokens"),
		CacheReadTokens:  int64Val(m, "cache_read_input_tokens", "cacheReadInputTokens", "cache_read_tokens", "cacheReadTokens", "cached_input_tokens"),
		CacheWriteTokens: int64Val(m, "cache_creation_input_tokens", "cacheCreationInputTokens", "cache_creation_tokens", "cacheCreationTokens", "cache_write_tokens", "cacheWriteTokens"),
		OutputTokens:     int64Val(m, "output_tokens", "outputTokens", "completion_tokens"),
		ThinkingTokens:   int64Val(m, "thinking_tokens", "thinkingTokens", "reasoning_tokens", "reasoningTokens"),
		ModelCalls:       max(int(int64Val(m, "model_calls", "modelCalls", "num_turns", "numTurns")), 1),
	}
}

func parseClaudeModelUsage(modelUsage map[string]any) lsclient.TokenUsage {
	var total lsclient.TokenUsage
	for _, raw := range modelUsage {
		if m := jMap(raw); m != nil {
			total.Add(parseClaudeUsage(m))
		}
	}
	total.ModelCalls = max(total.ModelCalls, 1)
	return total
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
func rawStrVal(v any) string    { s, _ := v.(string); return s }

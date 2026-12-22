package claudebidi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultInterruptTimeout = 2 * time.Second
	defaultShutdownGrace    = 2 * time.Second
	maxStderrTailBytes      = 16 << 10
)

var claudeStrippedEnvKeys = map[string]struct{}{
	"CLAUDECODE":                   {},
	"CLAUDE_CODE_ENTRYPOINT":       {},
	"CLAUDE_CODE_SSE_PORT":         {},
	"CLAUDE_CODE_SESSION_ID":       {},
	"ANTIGRAVITY_SIDECAR_UI_TOKEN": {},
	"ANTIGRAVITY_CSRF_TOKEN":       {},
	"ANTIGRAVITY_LS_ADDRESS":       {},
	"NECTERE_RUNTIME_FILE":         {},
	"ANTIGRAVITY_DAG_RUNTIME_FILE": {},
}

// BidiSession manages a live bidirectional `claude -p --input-format stream-json`
// subprocess over NDJSON stdin/stdout pipes.
type BidiSession struct {
	cmd              *exec.Cmd
	stdin            io.WriteCloser
	stdinMu          sync.Mutex
	interruptTimeout time.Duration
	shutdownGrace    time.Duration
	geteuid          func() int
	parser           *claudeStreamParser

	eventsCh chan TurnEvent
	cancelCh chan struct{}
	doneCh   chan struct{}

	reqSeq atomic.Uint64

	pendingMu       sync.Mutex
	pendingControls map[string]map[string]any
	pendingAcks     map[string]chan *controlAck

	interruptMu     sync.Mutex
	interruptTimer  *time.Timer
	interruptStopCh chan struct{}
	interruptReqID  string

	stderrMu  sync.Mutex
	stderrBuf []byte

	errMu    sync.Mutex
	finalErr error

	closeOnce sync.Once
	closed    atomic.Bool
}

// ResolveClaudeBinary resolves the Claude Code CLI binary path from explicit
// override, PATH lookup, or standard local install locations.
func ResolveClaudeBinary(explicit string) (string, error) {
	if ex := strings.TrimSpace(explicit); ex != "" {
		resolved, err := exec.LookPath(ex)
		if err != nil {
			return "", fmt.Errorf("claudebidi: binary %q not executable: %w", ex, err)
		}
		return resolved, nil
	}
	if resolved, err := exec.LookPath("claude"); err == nil {
		return resolved, nil
	}
	var candidates []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".local", "bin", "claude"),
			filepath.Join(home, ".claude", "local", "claude"),
			filepath.Join(home, ".npm-global", "bin", "claude"),
		)
	}
	candidates = append(candidates,
		"/usr/local/bin/claude",
		"/opt/homebrew/bin/claude",
	)
	for _, cand := range candidates {
		if isExecutableFile(cand) {
			return cand, nil
		}
	}
	return "", errors.New("claudebidi: unable to locate claude executable")
}

func isExecutableFile(p string) bool {
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return false
	}
	return info.Mode()&0o111 != 0
}

// NormalizePermissionMode canonicalizes permission mode aliases into Claude CLI flags.
func NormalizePermissionMode(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	switch strings.ToLower(trimmed) {
	case "yolo", "bypasspermissions", "bypass-permissions", "bypass_permissions":
		return "bypassPermissions"
	case "auto":
		return "auto"
	case "acceptedits", "accept-edits", "accept_edits":
		return "acceptEdits"
	case "dontask", "dont-ask", "dont_ask":
		return "dontAsk"
	case "plan", "strict", "read-only", "readonly":
		return "plan"
	case "default":
		return "default"
	default:
		return trimmed
	}
}

// ValidatePermissionForUID enforces that bypassPermissions is never used as root (euid == 0).
func ValidatePermissionForUID(mode string, euid int) error {
	if NormalizePermissionMode(mode) == "bypassPermissions" && euid == 0 {
		return ErrRootBypassDisallowed
	}
	return nil
}

// BuildBidiCLIArgs builds the command-line argument vector for bidirectional
// `claude -p --input-format stream-json --output-format stream-json`.
func BuildBidiCLIArgs(cfg BidiConfig) []string {
	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--include-partial-messages",
		"--permission-prompt-tool", "stdio",
	}

	sid := strings.TrimSpace(cfg.SessionID)
	forkFrom := strings.TrimSpace(cfg.ForkFromID)
	switch {
	case forkFrom != "":
		args = append(args, "--resume", forkFrom, "--fork-session")
		if sid != "" {
			args = append(args, "--session-id", sid)
		}
		if sp := strings.TrimSpace(cfg.SystemPrompt); sp != "" {
			args = append(args, "--append-system-prompt", sp)
		}
	case cfg.Resume:
		if sid != "" {
			args = append(args, "--resume", sid)
		}
	default:
		if sid != "" {
			args = append(args, "--session-id", sid)
		}
		if sp := strings.TrimSpace(cfg.SystemPrompt); sp != "" {
			args = append(args, "--append-system-prompt", sp)
		}
	}

	mcpConfigs := make([]string, 0, 1+len(cfg.ExtraMCPConfigs))
	if p := strings.TrimSpace(cfg.MCPConfigPath); p != "" {
		mcpConfigs = append(mcpConfigs, p)
	}
	for _, extra := range cfg.ExtraMCPConfigs {
		if p := strings.TrimSpace(extra); p != "" {
			mcpConfigs = append(mcpConfigs, p)
		}
	}
	for _, p := range mcpConfigs {
		args = append(args, "--mcp-config", p)
	}
	strict := !cfg.DisableStrictMCP && (cfg.StrictMCPConfig == nil || *cfg.StrictMCPConfig)
	if strict && len(mcpConfigs) > 0 {
		args = append(args, "--strict-mcp-config")
	}

	if sp := strings.TrimSpace(cfg.SettingsPath); sp != "" {
		args = append(args, "--settings", sp)
	}
	if model := strings.TrimSpace(cfg.Model); model != "" {
		args = append(args, "--model", model)
	}
	if effort := strings.TrimSpace(cfg.Effort); effort != "" {
		args = append(args, "--effort", effort)
	}
	if perm := NormalizePermissionMode(cfg.PermissionMode); perm != "" {
		args = append(args, "--permission-mode", perm)
	}

	var disallowed []string
	for _, tool := range cfg.DisallowedTools {
		if t := strings.TrimSpace(tool); t != "" {
			disallowed = append(disallowed, t)
		}
	}
	if len(disallowed) > 0 {
		args = append(args, "--disallowedTools", strings.Join(disallowed, ","))
	}

	for _, a := range cfg.ExtraArgs {
		if t := strings.TrimSpace(a); t != "" {
			args = append(args, t)
		}
	}
	return args
}

// BuildChildEnv constructs the sanitized subprocess environment without mutating
// the parent process environment.
func BuildChildEnv(baseEnv []string, cfg BidiConfig) []string {
	injected := make(map[string]string, len(cfg.ExtraEnv)+4)
	for k, v := range cfg.ExtraEnv {
		cleanKey := strings.TrimSpace(k)
		if cleanKey == "" {
			continue
		}
		if _, blocked := claudeStrippedEnvKeys[strings.ToUpper(cleanKey)]; blocked {
			continue
		}
		injected[cleanKey] = v
	}
	injected["NECTERE_WORKER_BEARER"] = "1"
	if tok := strings.TrimSpace(cfg.SidecarToken); tok != "" {
		injected["NECTERE_SIDECAR_TOKEN"] = tok
	}
	if cid := strings.TrimSpace(cfg.ConvID); cid != "" {
		injected["NECTERE_CONV_ID"] = cid
	}
	if sig := strings.TrimSpace(cfg.ConvSig); sig != "" {
		injected["NECTERE_CONV_SIG"] = sig
	}

	drop := make(map[string]struct{}, len(claudeStrippedEnvKeys)+len(injected))
	for k := range claudeStrippedEnvKeys {
		drop[k] = struct{}{}
	}
	for k := range injected {
		drop[strings.ToUpper(k)] = struct{}{}
	}

	out := make([]string, 0, len(baseEnv)+len(injected))
	for _, kv := range baseEnv {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, blocked := drop[strings.ToUpper(kv[:idx])]; blocked {
				continue
			}
		}
		out = append(out, kv)
	}

	keys := make([]string, 0, len(injected))
	for k := range injected {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		out = append(out, k+"="+injected[k])
	}
	return out
}

// StartBidiSession spawns a long-lived bidirectional Claude CLI subprocess.
func StartBidiSession(ctx context.Context, cfg BidiConfig) (*BidiSession, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if cfg.Resume && strings.TrimSpace(cfg.SessionID) == "" {
		return nil, ErrResumeRequiresSessionID
	}

	geteuid := cfg.GetEUID
	if geteuid == nil {
		geteuid = os.Geteuid
	}
	if err := ValidatePermissionForUID(cfg.PermissionMode, geteuid()); err != nil {
		return nil, err
	}

	bin, err := ResolveClaudeBinary(cfg.Binary)
	if err != nil {
		return nil, err
	}

	args := BuildBidiCLIArgs(cfg)
	cmd := exec.Command(bin, args...)
	if wd := strings.TrimSpace(cfg.WorkDir); wd != "" {
		cmd.Dir = wd
	}
	cmd.Env = BuildChildEnv(os.Environ(), cfg)
	configureProcAttr(cmd)

	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("claudebidi: stdin pipe: %w", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("claudebidi: stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("claudebidi: stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("claudebidi: start %q: %w", bin, err)
	}

	intTimeout := cfg.InterruptTimeout
	if intTimeout <= 0 {
		intTimeout = defaultInterruptTimeout
	}
	grace := cfg.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}

	s := &BidiSession{
		cmd:              cmd,
		stdin:            stdinPipe,
		interruptTimeout: intTimeout,
		shutdownGrace:    grace,
		geteuid:          geteuid,
		parser:           newClaudeStreamParser(),
		eventsCh:         make(chan TurnEvent, 256),
		cancelCh:         make(chan struct{}),
		doneCh:           make(chan struct{}),
		pendingControls:  make(map[string]map[string]any),
		pendingAcks:      make(map[string]chan *controlAck),
	}

	stdoutDone := make(chan struct{})
	stderrDone := make(chan struct{})

	go func() {
		defer close(stdoutDone)
		s.readStdout(stdoutPipe)
	}()
	go func() {
		defer close(stderrDone)
		s.drainStderr(stderrPipe)
	}()
	go func() {
		<-stdoutDone
		<-stderrDone
		waitErr := cmd.Wait()
		s.cancelInterruptTimer("")
		s.failAllPendingAcks()
		if waitErr != nil && !s.closed.Load() {
			tail := s.StderrTail()
			msg := fmt.Sprintf("claude exited (%v)", waitErr)
			if tail != "" {
				msg += ": " + tail
			}
			s.setFinalErr(errors.New(msg))
		}
		close(s.eventsCh)
		close(s.doneCh)
	}()

	return s, nil
}

// Events returns the channel of parsed TurnEvents. It is closed once stdout
// draining and process reaping complete.
func (s *BidiSession) Events() <-chan TurnEvent {
	if s == nil {
		ch := make(chan TurnEvent)
		close(ch)
		return ch
	}
	return s.eventsCh
}

// Done returns a channel closed after the subprocess terminates and all output
// streams have been drained.
func (s *BidiSession) Done() <-chan struct{} {
	if s == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return s.doneCh
}

// Err returns the terminal subprocess error, if any, after Done closes.
func (s *BidiSession) Err() error {
	if s == nil {
		return ErrClosed
	}
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.finalErr
}

// StderrTail returns the bounded tail (up to 16 KiB) of subprocess stderr.
func (s *BidiSession) StderrTail() string {
	if s == nil {
		return ""
	}
	s.stderrMu.Lock()
	defer s.stderrMu.Unlock()
	return strings.TrimSpace(string(s.stderrBuf))
}

func (s *BidiSession) setFinalErr(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	if s.finalErr == nil {
		s.finalErr = err
	}
	s.errMu.Unlock()
}

func (s *BidiSession) drainStderr(r io.Reader) {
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

func (s *BidiSession) readStdout(r io.Reader) {
	reader := bufio.NewReaderSize(r, 64*1024)
	for {
		line, err := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			events, ack := s.parser.parseLine(trimmed)
			if ack != nil {
				s.resolveAck(ack)
			}
			for _, ev := range events {
				if ev.Type == "control_request" {
					if ev.Subtype == "can_use_tool" {
						if ev.RequestID != "" {
							s.recordPendingControl(ev.RequestID, ev.ToolInput)
						}
					} else {
						if ev.RequestID != "" {
							sub := ev.Subtype
							if sub == "" {
								sub = "unknown"
							}
							_ = s.respondControlError(ev.RequestID, fmt.Sprintf("unsupported control_request subtype %q", sub))
						}
						continue
					}
				}
				if ev.Type == "result" {
					s.cancelInterruptTimer("")
				}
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

func (s *BidiSession) recordPendingControl(requestID string, input map[string]any) {
	if requestID == "" {
		return
	}
	s.pendingMu.Lock()
	s.pendingControls[requestID] = cloneAnyMap(input)
	s.pendingMu.Unlock()
}

func (s *BidiSession) takePendingControl(requestID string) (map[string]any, bool) {
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	orig, ok := s.pendingControls[requestID]
	delete(s.pendingControls, requestID)
	return orig, ok
}

func (s *BidiSession) registerAckWaiter(requestID string) chan *controlAck {
	ch := make(chan *controlAck, 1)
	s.pendingMu.Lock()
	s.pendingAcks[requestID] = ch
	s.pendingMu.Unlock()
	return ch
}

func (s *BidiSession) unregisterAckWaiter(requestID string) {
	s.pendingMu.Lock()
	delete(s.pendingAcks, requestID)
	s.pendingMu.Unlock()
}

func (s *BidiSession) resolveAck(ack *controlAck) {
	if ack == nil || ack.RequestID == "" {
		return
	}
	s.cancelInterruptTimer(ack.RequestID)
	s.pendingMu.Lock()
	ch := s.pendingAcks[ack.RequestID]
	delete(s.pendingAcks, ack.RequestID)
	s.pendingMu.Unlock()
	if ch != nil {
		select {
		case ch <- ack:
		default:
		}
	}
}

func (s *BidiSession) failAllPendingAcks() {
	s.pendingMu.Lock()
	for id, ch := range s.pendingAcks {
		delete(s.pendingAcks, id)
		close(ch)
	}
	clear(s.pendingControls)
	s.pendingMu.Unlock()
}

func (s *BidiSession) nextRequestID() string {
	return fmt.Sprintf("req-%d", s.reqSeq.Add(1))
}

func (s *BidiSession) writeJSONLine(ctx context.Context, payload any) error {
	if s == nil || s.closed.Load() {
		return ErrClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	select {
	case <-s.doneCh:
		return ErrClosed
	default:
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("claudebidi: marshal outgoing frame: %w", err)
	}
	raw = append(raw, '\n')

	s.stdinMu.Lock()
	defer s.stdinMu.Unlock()
	if s.closed.Load() || s.stdin == nil {
		return ErrClosed
	}
	if _, err := s.stdin.Write(raw); err != nil {
		return fmt.Errorf("claudebidi: write stdin: %w", err)
	}
	return nil
}

// SendUserMessage writes a bidirectional stream-json `user` message onto stdin.
func (s *BidiSession) SendUserMessage(ctx context.Context, text string) error {
	payload := map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": text,
		},
	}
	return s.writeJSONLine(ctx, payload)
}

// RespondControl answers an incoming `control_request` (e.g. `can_use_tool`) by
// writing a `control_response` frame onto stdin. When Behavior is "allow" and
// decision.UpdatedInput is nil, the original tool input map from the request is
// echoed as updatedInput (or {} if absent).
func (s *BidiSession) RespondControl(requestID string, decision ControlDecision) error {
	if strings.TrimSpace(requestID) == "" {
		return errors.New("claudebidi: request_id is required")
	}
	origInput, _ := s.takePendingControl(requestID)

	behavior := strings.ToLower(strings.TrimSpace(decision.Behavior))
	if behavior == "" {
		behavior = "deny"
	}

	var respPayload map[string]any
	switch behavior {
	case "allow":
		updated := decision.UpdatedInput
		if updated == nil {
			if origInput != nil {
				updated = cloneAnyMap(origInput)
			} else {
				updated = map[string]any{}
			}
		}
		respPayload = map[string]any{
			"behavior":     "allow",
			"updatedInput": updated,
		}
		if len(decision.UpdatedPermissions) > 0 {
			respPayload["updatedPermissions"] = decision.UpdatedPermissions
		}
	case "deny":
		msg := strings.TrimSpace(decision.Message)
		if msg == "" {
			msg = "Permission denied by user"
		}
		respPayload = map[string]any{
			"behavior": "deny",
			"message":  msg,
		}
		if decision.Interrupt {
			respPayload["interrupt"] = true
		}
	default:
		return fmt.Errorf("claudebidi: unsupported control behavior %q (want allow or deny)", decision.Behavior)
	}
	if decision.ToolUseID != "" {
		respPayload["toolUseID"] = decision.ToolUseID
	}

	frame := map[string]any{
		"type": "control_response",
		"response": map[string]any{
			"subtype":    "success",
			"request_id": requestID,
			"response":   respPayload,
		},
	}
	return s.writeJSONLine(context.Background(), frame)
}

func (s *BidiSession) respondControlError(requestID, errMsg string) error {
	if strings.TrimSpace(requestID) == "" {
		return errors.New("claudebidi: request_id is required")
	}
	msg := strings.TrimSpace(errMsg)
	if msg == "" {
		msg = "unsupported control_request subtype"
	}
	frame := map[string]any{
		"type": "control_response",
		"response": map[string]any{
			"subtype":    "error",
			"request_id": requestID,
			"error":      msg,
		},
	}
	return s.writeJSONLine(context.Background(), frame)
}

func (s *BidiSession) sendControlRequest(ctx context.Context, subtype string, fields map[string]any) (string, chan *controlAck, error) {
	reqID := s.nextRequestID()
	reqBody := map[string]any{
		"subtype": subtype,
	}
	for k, v := range fields {
		reqBody[k] = v
	}
	ackCh := s.registerAckWaiter(reqID)
	frame := map[string]any{
		"type":       "control_request",
		"request_id": reqID,
		"request":    reqBody,
	}
	if err := s.writeJSONLine(ctx, frame); err != nil {
		s.unregisterAckWaiter(reqID)
		return "", nil, err
	}
	return reqID, ackCh, nil
}

func (s *BidiSession) waitForControlAck(ctx context.Context, reqID string, ackCh chan *controlAck) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case ack, ok := <-ackCh:
		if !ok {
			return ErrClosed
		}
		if ack != nil && ack.Subtype == "error" {
			return errors.New(firstNonEmpty(ack.Error, "control request failed"))
		}
		return nil
	case <-s.doneCh:
		s.unregisterAckWaiter(reqID)
		return ErrClosed
	case <-ctx.Done():
		s.unregisterAckWaiter(reqID)
		return ctx.Err()
	}
}

// Interrupt sends a `control_request` with subtype `interrupt` and arms a 2s
// (or cfg.InterruptTimeout) fallback timer that delivers SIGINT to `-pgid` if
// the subprocess does not acknowledge or finish the turn first.
func (s *BidiSession) Interrupt(ctx context.Context) error {
	reqID, ackCh, err := s.sendControlRequest(ctx, "interrupt", nil)
	if err != nil {
		return err
	}
	s.startInterruptTimer(reqID, ackCh)
	return nil
}

func (s *BidiSession) startInterruptTimer(reqID string, ackCh chan *controlAck) {
	s.interruptMu.Lock()
	if s.interruptTimer != nil {
		s.interruptTimer.Stop()
	}
	if s.interruptStopCh != nil {
		close(s.interruptStopCh)
	}
	stopCh := make(chan struct{})
	timer := time.NewTimer(s.interruptTimeout)
	s.interruptTimer = timer
	s.interruptStopCh = stopCh
	s.interruptReqID = reqID
	s.interruptMu.Unlock()

	go func() {
		defer timer.Stop()
		select {
		case <-stopCh:
			s.unregisterAckWaiter(reqID)
		case <-s.doneCh:
			s.unregisterAckWaiter(reqID)
		case <-ackCh:
			s.cancelInterruptTimer(reqID)
		case <-timer.C:
			s.unregisterAckWaiter(reqID)
			s.interruptProcessGroup()
		}
	}()
}

func (s *BidiSession) cancelInterruptTimer(reqID string) {
	s.interruptMu.Lock()
	defer s.interruptMu.Unlock()
	if reqID != "" && s.interruptReqID != "" && s.interruptReqID != reqID {
		return
	}
	if s.interruptTimer != nil {
		s.interruptTimer.Stop()
		s.interruptTimer = nil
	}
	if s.interruptStopCh != nil {
		close(s.interruptStopCh)
		s.interruptStopCh = nil
	}
	s.interruptReqID = ""
}

// SetModel requests a live model change via control_request subtype `set_model`.
func (s *BidiSession) SetModel(ctx context.Context, model string) error {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return errors.New("claudebidi: model is required")
	}
	reqID, ackCh, err := s.sendControlRequest(ctx, "set_model", map[string]any{"model": trimmed})
	if err != nil {
		return err
	}
	return s.waitForControlAck(ctx, reqID, ackCh)
}

// SetPermissionMode requests a live permission mode change via control_request
// subtype `set_permission_mode`, rejecting bypassPermissions as root (euid == 0).
func (s *BidiSession) SetPermissionMode(ctx context.Context, mode string) error {
	norm := NormalizePermissionMode(mode)
	if norm == "" {
		return errors.New("claudebidi: permission mode is required")
	}
	geteuid := s.geteuid
	if geteuid == nil {
		geteuid = os.Geteuid
	}
	if err := ValidatePermissionForUID(norm, geteuid()); err != nil {
		return err
	}
	reqID, ackCh, err := s.sendControlRequest(ctx, "set_permission_mode", map[string]any{"mode": norm})
	if err != nil {
		return err
	}
	return s.waitForControlAck(ctx, reqID, ackCh)
}

// Close idempotently closes stdin, shuts down the subprocess group with SIGTERM
// and escalates to SIGKILL after ShutdownGrace if needed.
func (s *BidiSession) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.cancelInterruptTimer("")
		close(s.cancelCh)

		s.stdinMu.Lock()
		if s.stdin != nil {
			_ = s.stdin.Close()
			s.stdin = nil
		}
		s.stdinMu.Unlock()

		grace := s.shutdownGrace
		if grace <= 0 {
			grace = defaultShutdownGrace
		}
		// Give cooperative stdin-EOF readers a brief moment to exit cleanly.
		eofWait := min(100*time.Millisecond, grace/4)
		if eofWait > 0 {
			t := time.NewTimer(eofWait)
			select {
			case <-s.doneCh:
				t.Stop()
				return
			case <-t.C:
			}
		}

		s.terminateProcessGroup(grace)
	})
	return nil
}

func (s *BidiSession) terminateProcessGroup(grace time.Duration) {
	select {
	case <-s.doneCh:
		return
	default:
	}

	s.termProcessGroup()

	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-s.doneCh:
		return
	case <-timer.C:
		s.killProcessGroup()
		<-s.doneCh
	}
}

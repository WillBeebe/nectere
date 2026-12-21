package opencode

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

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
			if (errors.Is(err, ErrClosed) || errors.Is(err, io.EOF)) && !a.closed.Load() {
				stream.setFinalErr(io.ErrUnexpectedEOF)
			} else {
				stream.setFinalErr(err)
			}
			return
		}
		switch strings.ToLower(strings.TrimSpace(resp.StopReason)) {
		case "cancelled", "canceled":
			stream.push(TurnEvent{Type: "canceled", SessionID: sid})
			return
		case "error", "failed":
			stream.push(TurnEvent{Type: "result", SessionID: sid, IsError: true, ErrorMessage: "opencode acp prompt failed"})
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
		status := strVal(update["status"])
		isErr, _ := update["isError"].(bool)
		if b, _ := update["is_error"].(bool); b {
			isErr = true
		}
		errMsg := extractErrorMsg(update["error"])
		if errMsg != "" || isToolErrorStatus(status) {
			isErr = true
		}
		stream.push(TurnEvent{
			Type:         "tool_call",
			SessionID:    sid,
			CallID:       firstNonEmpty(strVal(update["toolCallId"]), strVal(update["callId"]), strVal(update["callID"])),
			ToolName:     firstNonEmpty(strVal(update["title"]), strVal(update["toolName"]), strVal(update["tool"]), strVal(update["kind"])),
			Status:       status,
			Text:         firstNonEmpty(strVal(update["rawOutput"]), strVal(update["output"])),
			IsError:      isErr,
			ErrorMessage: firstNonEmpty(errMsg, status),
		})
	case "error":
		stream.push(TurnEvent{
			Type:         "error",
			SessionID:    sid,
			IsError:      true,
			ErrorMessage: firstNonEmpty(extractErrorMsg(update["error"]), strVal(update["message"]), "opencode acp update error"),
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

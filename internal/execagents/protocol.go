package execagents

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	// ProtocolVersion is the Style #3 interactive executable agent NDJSON protocol version.
	ProtocolVersion = 1

	maxProtocolLineBytes = 8 << 20 // 8 MiB per stdin NDJSON frame
)

// TurnRequest represents one deterministic turn dispatched to a Style #3 engine.
type TurnRequest struct {
	ID            string            `json:"id,omitempty"`
	Type          string            `json:"type,omitempty"`
	SwarmID       string            `json:"swarm_id,omitempty"`
	TaskName      string            `json:"task_name,omitempty"`
	Prompt        string            `json:"prompt,omitempty"`
	Payload       json.RawMessage   `json:"payload,omitempty"`
	BoardSeq      uint64            `json:"board_seq,omitempty"`
	WorkspaceRoot string            `json:"workspace_root,omitempty"`
	Park          bool              `json:"park,omitempty"`
	Meta          map[string]string `json:"meta,omitempty"`
}

// TurnResponse is the structured zero-LLM-token output returned by an Engine.
type TurnResponse struct {
	Action   string `json:"action,omitempty"`
	Summary  string `json:"summary"`
	Data     any    `json:"data,omitempty"`
	MCPCalls int    `json:"mcp_calls,omitempty"`
}

// Engine is implemented by each deterministic Core-20 Style #3 agent.
type Engine interface {
	Name() string
	Capabilities() []string
	HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error)
}

// IncomingMessage is the wire envelope parsed from each stdin NDJSON line.
type IncomingMessage struct {
	ID            string                       `json:"id,omitempty"`
	Type          string                       `json:"type"`
	ExecAuth      *activeconv.ExecAuthEnvelope `json:"exec_auth,omitempty"`
	ExecToken     string                       `json:"exec_token,omitempty"`
	SwarmID       string                       `json:"swarm_id,omitempty"`
	TaskName      string                       `json:"task_name,omitempty"`
	Prompt        string                       `json:"prompt,omitempty"`
	Payload       json.RawMessage              `json:"payload,omitempty"`
	BoardSeq      uint64                       `json:"board_seq,omitempty"`
	WorkspaceRoot string                       `json:"workspace_root,omitempty"`
	Park          bool                         `json:"park,omitempty"`
	Meta          map[string]string            `json:"meta,omitempty"`
}

// OutgoingMessage is the wire envelope emitted as one stdout NDJSON line.
type OutgoingMessage struct {
	ID              string   `json:"id,omitempty"`
	Type            string   `json:"type"`
	OK              bool     `json:"ok"`
	Agent           string   `json:"agent,omitempty"`
	ProtocolVersion int      `json:"protocol_version,omitempty"`
	Capabilities    []string `json:"capabilities,omitempty"`
	Action          string   `json:"action,omitempty"`
	Summary         string   `json:"summary,omitempty"`
	Data            any      `json:"data,omitempty"`
	MCPCalls        int      `json:"mcp_calls,omitempty"`
	DurationMs      int64    `json:"duration_ms,omitempty"`
	UptimeMs        int64    `json:"uptime_ms,omitempty"`
	ZeroLLMTokens   bool     `json:"zero_llm_tokens"`
	Error           string   `json:"error,omitempty"`
}

// Runner executes the Style #3 interactive stdin/stdout JSON init/turn loop.
type Runner struct {
	engine        Engine
	clientFactory func(activeconv.ExecAuthEnvelope) (SidecarClient, error)
	getenv        func(string) string
	startedAt     time.Time

	mu            sync.RWMutex
	initialized   bool
	auth          activeconv.ExecAuthEnvelope
	client        SidecarClient
	workspaceRoot string
}

// NewRunner creates a Runner for engine using the default loopback HTTPClient.
func NewRunner(engine Engine) *Runner {
	return &Runner{
		engine: engine,
		clientFactory: func(env activeconv.ExecAuthEnvelope) (SidecarClient, error) {
			return NewHTTPClient(env)
		},
		getenv:    os.Getenv,
		startedAt: time.Now().UTC(),
	}
}

// WithClientFactory overrides sidecar client construction (primarily for tests).
func (r *Runner) WithClientFactory(fn func(activeconv.ExecAuthEnvelope) (SidecarClient, error)) *Runner {
	if fn != nil {
		r.clientFactory = fn
	}
	return r
}

// WithGetenv overrides environment variable lookup (primarily for tests).
func (r *Runner) WithGetenv(fn func(string) string) *Runner {
	if fn != nil {
		r.getenv = fn
	}
	return r
}

// SetClient directly injects a SidecarClient and ExecAuthEnvelope (for tests or oneshot callers).
func (r *Runner) SetClient(client SidecarClient, auth activeconv.ExecAuthEnvelope) {
	r.mu.Lock()
	r.client = client
	r.auth = auth.Normalize()
	if r.auth.WorkspaceRoot != "" {
		r.workspaceRoot = r.auth.WorkspaceRoot
	}
	r.initialized = true
	r.mu.Unlock()
}

// Serve runs the deterministic NDJSON init/turn loop reading from in and
// writing single-line JSON responses to out until EOF, shutdown, or ctx cancel.
func (r *Runner) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	if r == nil || r.engine == nil {
		return errors.New("execagents: nil runner or engine")
	}
	// Pre-load optional env-based exec auth if provided by spawner before stdin init.
	if envAuth, found, err := activeconv.ParseExecAuthEnvelopeFromEnv(r.getenv); found && err == nil {
		if cli, cerr := r.clientFactory(envAuth); cerr == nil {
			r.mu.Lock()
			if r.client == nil {
				r.auth = envAuth
				r.client = cli
				if envAuth.WorkspaceRoot != "" {
					r.workspaceRoot = envAuth.WorkspaceRoot
				}
			}
			r.mu.Unlock()
		}
	}

	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), maxProtocolLineBytes)
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)

	var writeMu sync.Mutex
	writeMsg := func(msg OutgoingMessage) error {
		msg.ZeroLLMTokens = true
		writeMu.Lock()
		defer writeMu.Unlock()
		return enc.Encode(msg)
	}

	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg IncomingMessage
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			_ = writeMsg(OutgoingMessage{
				Type:  "error",
				OK:    false,
				Agent: r.engine.Name(),
				Error: fmt.Sprintf("invalid JSON frame: %v", err),
			})
			continue
		}

		resp, shouldExit := r.handleMessage(ctx, msg)
		if err := writeMsg(resp); err != nil {
			return err
		}
		if shouldExit {
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("execagents: read stdin: %w", err)
	}
	return nil
}

// RunOnce processes a single JSON message (or raw payload treated as a turn) and returns its response.
func (r *Runner) RunOnce(ctx context.Context, raw []byte) OutgoingMessage {
	if r == nil || r.engine == nil {
		return OutgoingMessage{Type: "error", OK: false, ZeroLLMTokens: true, Error: "nil runner or engine"}
	}
	// Bootstrap env auth if present.
	if envAuth, found, err := activeconv.ParseExecAuthEnvelopeFromEnv(r.getenv); found {
		if err != nil {
			return OutgoingMessage{Type: "turn_result", OK: false, Agent: r.engine.Name(), ZeroLLMTokens: true, Error: err.Error()}
		}
		if cli, cerr := r.clientFactory(envAuth); cerr == nil {
			r.SetClient(cli, envAuth)
		}
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		msg := IncomingMessage{Type: "turn"}
		resp, _ := r.handleMessage(ctx, msg)
		resp.ZeroLLMTokens = true
		return resp
	}
	var msg IncomingMessage
	if err := json.Unmarshal(trimmed, &msg); err != nil {
		return OutgoingMessage{
			Type:          "turn_result",
			OK:            false,
			Agent:         r.engine.Name(),
			ZeroLLMTokens: true,
			Error:         fmt.Sprintf("invalid JSON input: %v", err),
		}
	}
	if strings.TrimSpace(msg.Type) == "" {
		// Treat raw JSON object without "type" as a direct turn payload.
		msg.Type = "turn"
		if len(msg.Payload) == 0 {
			msg.Payload = trimmed
		}
	}
	resp, _ := r.handleMessage(ctx, msg)
	resp.ZeroLLMTokens = true
	return resp
}

func (r *Runner) handleMessage(ctx context.Context, msg IncomingMessage) (OutgoingMessage, bool) {
	msgType := strings.ToLower(strings.TrimSpace(msg.Type))
	switch msgType {
	case "init":
		return r.handleInit(msg), false

	case "ping", "health":
		return OutgoingMessage{
			ID:              msg.ID,
			Type:            "pong",
			OK:              true,
			Agent:           r.engine.Name(),
			ProtocolVersion: ProtocolVersion,
			Capabilities:    r.engine.Capabilities(),
			UptimeMs:        time.Since(r.startedAt).Milliseconds(),
			ZeroLLMTokens:   true,
		}, false

	case "refresh_token":
		tok := strings.TrimSpace(msg.ExecToken)
		if tok == "" && msg.ExecAuth != nil {
			tok = strings.TrimSpace(msg.ExecAuth.ExecToken)
		}
		if tok == "" {
			return OutgoingMessage{
				ID:            msg.ID,
				Type:          "refresh_token_ack",
				OK:            false,
				Agent:         r.engine.Name(),
				ZeroLLMTokens: true,
				Error:         "exec_token is required",
			}, false
		}
		r.mu.Lock()
		r.auth.ExecToken = tok
		if r.client != nil {
			r.client.UpdateToken(tok)
		}
		r.mu.Unlock()
		return OutgoingMessage{
			ID:            msg.ID,
			Type:          "refresh_token_ack",
			OK:            true,
			Agent:         r.engine.Name(),
			ZeroLLMTokens: true,
		}, false

	case "shutdown", "stop", "exit":
		return OutgoingMessage{
			ID:            msg.ID,
			Type:          "shutdown_ack",
			OK:            true,
			Agent:         r.engine.Name(),
			ZeroLLMTokens: true,
		}, true

	case "turn", "prompt", "wake", "event", "dispatch":
		return r.handleTurn(ctx, msg), false

	default:
		return OutgoingMessage{
			ID:            msg.ID,
			Type:          "error",
			OK:            false,
			Agent:         r.engine.Name(),
			ZeroLLMTokens: true,
			Error:         fmt.Sprintf("unsupported message type %q", msg.Type),
		}, false
	}
}

func (r *Runner) handleInit(msg IncomingMessage) OutgoingMessage {
	var env activeconv.ExecAuthEnvelope
	var hasAuth bool
	if msg.ExecAuth != nil {
		if err := activeconv.ValidateExecAuthEnvelope(*msg.ExecAuth); err != nil {
			return OutgoingMessage{
				ID:            msg.ID,
				Type:          "init_ack",
				OK:            false,
				Agent:         r.engine.Name(),
				ZeroLLMTokens: true,
				Error:         err.Error(),
			}
		}
		env = msg.ExecAuth.Normalize()
		hasAuth = true
	} else {
		envAuth, found, err := activeconv.ParseExecAuthEnvelopeFromEnv(r.getenv)
		if err != nil {
			return OutgoingMessage{
				ID:            msg.ID,
				Type:          "init_ack",
				OK:            false,
				Agent:         r.engine.Name(),
				ZeroLLMTokens: true,
				Error:         err.Error(),
			}
		}
		if found {
			env = envAuth
			hasAuth = true
		}
	}

	var cli SidecarClient
	if hasAuth {
		var err error
		cli, err = r.clientFactory(env)
		if err != nil {
			return OutgoingMessage{
				ID:            msg.ID,
				Type:          "init_ack",
				OK:            false,
				Agent:         r.engine.Name(),
				ZeroLLMTokens: true,
				Error:         err.Error(),
			}
		}
	}

	r.mu.Lock()
	r.initialized = true
	if hasAuth {
		r.auth = env
		r.client = cli
	}
	if ws := strings.TrimSpace(msg.WorkspaceRoot); ws != "" {
		r.workspaceRoot = ws
	} else if env.WorkspaceRoot != "" {
		r.workspaceRoot = env.WorkspaceRoot
	}
	if swm := strings.TrimSpace(msg.SwarmID); swm != "" && r.auth.SwarmID == "" {
		r.auth.SwarmID = swm
	}
	r.mu.Unlock()

	return OutgoingMessage{
		ID:              msg.ID,
		Type:            "init_ack",
		OK:              true,
		Agent:           r.engine.Name(),
		ProtocolVersion: ProtocolVersion,
		Capabilities:    r.engine.Capabilities(),
		ZeroLLMTokens:   true,
	}
}

func (r *Runner) handleTurn(ctx context.Context, msg IncomingMessage) (out OutgoingMessage) {
	start := time.Now()
	defer func() {
		if rec := recover(); rec != nil {
			out = OutgoingMessage{
				ID:            msg.ID,
				Type:          "turn_result",
				OK:            false,
				Agent:         r.engine.Name(),
				DurationMs:    time.Since(start).Milliseconds(),
				ZeroLLMTokens: true,
				Error:         fmt.Sprintf("internal engine panic: %v", rec),
			}
		}
	}()

	// Allow inline per-turn token rotation if supplied.
	if tok := strings.TrimSpace(msg.ExecToken); tok != "" {
		r.mu.Lock()
		r.auth.ExecToken = tok
		if r.client != nil {
			r.client.UpdateToken(tok)
		}
		r.mu.Unlock()
	}

	r.mu.RLock()
	cli := r.client
	auth := r.auth
	wsRoot := r.workspaceRoot
	r.mu.RUnlock()

	if strings.TrimSpace(msg.WorkspaceRoot) != "" {
		wsRoot = strings.TrimSpace(msg.WorkspaceRoot)
	}
	swarmID := strings.TrimSpace(msg.SwarmID)
	if swarmID == "" {
		swarmID = auth.SwarmID
	}

	req := TurnRequest{
		ID:            msg.ID,
		Type:          msg.Type,
		SwarmID:       swarmID,
		TaskName:      strings.TrimSpace(msg.TaskName),
		Prompt:        msg.Prompt,
		Payload:       msg.Payload,
		BoardSeq:      msg.BoardSeq,
		WorkspaceRoot: wsRoot,
		Park:          msg.Park,
		Meta:          msg.Meta,
	}

	res, err := r.engine.HandleTurn(ctx, cli, auth, req)
	dur := time.Since(start).Milliseconds()
	if err != nil {
		return OutgoingMessage{
			ID:            msg.ID,
			Type:          "turn_result",
			OK:            false,
			Agent:         r.engine.Name(),
			Action:        res.Action,
			Summary:       res.Summary,
			Data:          res.Data,
			MCPCalls:      res.MCPCalls,
			DurationMs:    dur,
			ZeroLLMTokens: true,
			Error:         err.Error(),
		}
	}
	return OutgoingMessage{
		ID:            msg.ID,
		Type:          "turn_result",
		OK:            true,
		Agent:         r.engine.Name(),
		Action:        res.Action,
		Summary:       res.Summary,
		Data:          res.Data,
		MCPCalls:      res.MCPCalls,
		DurationMs:    dur,
		ZeroLLMTokens: true,
	}
}

// ServeStdio is a convenience wrapper serving an Engine over standard streams.
func ServeStdio(ctx context.Context, engine Engine, in io.Reader, out io.Writer) error {
	return NewRunner(engine).Serve(ctx, in, out)
}

// RunCLI executes the standard thin CLI entrypoint for a Style #3 executable
// binary: supports --version, --oneshot [--input <file>], and interactive
// NDJSON stdin/stdout protocol mode. Returns process exit code.
func RunCLI(binaryName string, engine Engine, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(binaryName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	showVersion := fs.Bool("version", false, "print binary version and exit")
	oneshot := fs.Bool("oneshot", false, "process a single JSON turn from stdin or --input and exit")
	inputFile := fs.String("input", "", "optional JSON input file for --oneshot mode")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if *showVersion {
		fmt.Fprintf(stdout, "%s %s\n", binaryName, activeconv.BinaryVersion)
		return 0
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runner := NewRunner(engine)
	if *oneshot {
		var raw []byte
		var err error
		if strings.TrimSpace(*inputFile) != "" {
			raw, err = os.ReadFile(strings.TrimSpace(*inputFile))
		} else {
			raw, err = io.ReadAll(io.LimitReader(stdin, maxProtocolLineBytes))
		}
		if err != nil {
			fmt.Fprintf(stderr, "%s: read input: %v\n", binaryName, err)
			return 1
		}
		resp := runner.RunOnce(ctx, raw)
		enc := json.NewEncoder(stdout)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(resp)
		if !resp.OK {
			return 1
		}
		return 0
	}

	if err := runner.Serve(ctx, stdin, stdout); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintf(stderr, "%s: %v\n", binaryName, err)
		return 1
	}
	return 0
}

// decodePayloadOrPrompt unmarshals req.Payload, falling back to a JSON object
// inside req.Prompt if Payload is empty.
func decodePayloadOrPrompt(req TurnRequest, dst any) error {
	raw := bytes.TrimSpace(req.Payload)
	if len(raw) == 0 {
		p := strings.TrimSpace(req.Prompt)
		if strings.HasPrefix(p, "{") {
			raw = []byte(p)
		}
	}
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

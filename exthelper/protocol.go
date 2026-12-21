// Package exthelper provides Nectere's JSON-lines runner and authenticated
// loopback client for zero-token helpers. Implement Engine and call RunCLI
// with the process arguments (excluding argv[0]) and standard streams.
// The sidecar issues the member identity during init. Helpers never need
// a host signing key.
package exthelper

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

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	// ProtocolVersion is the Style #3 interactive executable agent NDJSON protocol version.
	ProtocolVersion = 1
	// MaxProtocolLineBytes is the scanner limit for a single frame, including its newline.
	MaxProtocolLineBytes = 8 << 20
)

// ExecAuthEnvelope is the member-scoped identity delivered in an init frame.
// Never log the envelope or forward it to child processes.
type ExecAuthEnvelope = activeconv.ExecAuthEnvelope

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

// Engine is implemented by a deterministic zero-token helper.
type Engine interface {
	Name() string
	Capabilities() []string
	HandleTurn(ctx context.Context, client SidecarClient, auth ExecAuthEnvelope, req TurnRequest) (TurnResponse, error)
}

// IncomingMessage is the wire envelope parsed from each stdin NDJSON line.
type IncomingMessage struct {
	ID            string            `json:"id,omitempty"`
	Type          string            `json:"type"`
	ExecAuth      *ExecAuthEnvelope `json:"exec_auth,omitempty"`
	ExecToken     string            `json:"exec_token,omitempty"`
	SwarmID       string            `json:"swarm_id,omitempty"`
	TaskName      string            `json:"task_name,omitempty"`
	Prompt        string            `json:"prompt,omitempty"`
	Payload       json.RawMessage   `json:"payload,omitempty"`
	BoardSeq      uint64            `json:"board_seq,omitempty"`
	WorkspaceRoot string            `json:"workspace_root,omitempty"`
	Park          bool              `json:"park,omitempty"`
	Meta          map[string]string `json:"meta,omitempty"`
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
	clientFactory func(ExecAuthEnvelope) (SidecarClient, error)
	getenv        func(string) string
	startedAt     time.Time
	mu            sync.RWMutex
	initialized   bool
	auth          ExecAuthEnvelope
	client        SidecarClient
	workspaceRoot string
}

// NewRunner creates a Runner for engine using the default loopback HTTPClient.
func NewRunner(engine Engine) *Runner {
	return &Runner{
		engine:        engine,
		clientFactory: func(env ExecAuthEnvelope) (SidecarClient, error) { return NewHTTPClient(env) },
		getenv:        os.Getenv,
		startedAt:     time.Now().UTC(),
	}
}

func (r *Runner) WithClientFactory(fn func(ExecAuthEnvelope) (SidecarClient, error)) *Runner {
	if fn != nil {
		r.clientFactory = fn
	}
	return r
}

func (r *Runner) WithGetenv(fn func(string) string) *Runner {
	if fn != nil {
		r.getenv = fn
	}
	return r
}

// SetClient directly injects a SidecarClient and ExecAuthEnvelope.
func (r *Runner) SetClient(client SidecarClient, auth ExecAuthEnvelope) {
	r.mu.Lock()
	r.applyAuthLocked(client, auth.Normalize(), "", "", true)
	r.mu.Unlock()
}

func (r *Runner) applyAuthLocked(client SidecarClient, env ExecAuthEnvelope, wsOverride, swarmOverride string, markInit bool) {
	if markInit || client != nil {
		r.auth, r.client = env, client
		if markInit {
			r.initialized = true
		}
	}
	if ws := firstNonEmpty(wsOverride, env.WorkspaceRoot); ws != "" {
		r.workspaceRoot = ws
	}
	if swm := strings.TrimSpace(swarmOverride); swm != "" && r.auth.SwarmID == "" {
		r.auth.SwarmID = swm
	}
}

func (r *Runner) reply(id, typ string, err error) OutgoingMessage {
	var agent, errText string
	if r != nil && r.engine != nil {
		agent = r.engine.Name()
	}
	if err != nil {
		errText = err.Error()
	}
	return OutgoingMessage{ID: id, Type: typ, OK: err == nil, Agent: agent, ZeroLLMTokens: true, Error: errText}
}

func (r *Runner) rotateToken(tok string) {
	r.mu.Lock()
	r.auth.ExecToken = tok
	if r.client != nil {
		r.client.UpdateToken(tok)
	}
	r.mu.Unlock()
}

func (r *Runner) bootstrapEnv(overwrite bool) error {
	env, found, err := activeconv.ParseExecAuthEnvelopeFromEnv(r.getenv)
	if !found || err != nil {
		return err
	}
	if cli, cerr := r.clientFactory(env); cerr == nil {
		r.mu.Lock()
		if overwrite || r.client == nil {
			r.applyAuthLocked(cli, env, "", "", overwrite)
		}
		r.mu.Unlock()
	}
	return nil
}

// Serve runs the deterministic NDJSON init/turn loop reading from in and writing JSON responses to out.
func (r *Runner) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	if r == nil || r.engine == nil {
		return errors.New("execagents: nil runner or engine")
	}
	_ = r.bootstrapEnv(false)
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), MaxProtocolLineBytes)
	enc := newPlainJSONEncoder(out)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var msg IncomingMessage
		var resp OutgoingMessage
		var shouldExit bool
		if err := json.Unmarshal([]byte(line), &msg); err != nil {
			resp = r.reply("", "error", fmt.Errorf("invalid JSON frame: %v", err))
		} else {
			resp, shouldExit = r.handleMessage(ctx, msg)
		}
		resp.ZeroLLMTokens = true
		if err := enc.Encode(resp); err != nil {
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
		return r.reply("", "error", errors.New("nil runner or engine"))
	}
	if err := r.bootstrapEnv(true); err != nil {
		return r.reply("", "turn_result", err)
	}
	msg := IncomingMessage{Type: "turn"}
	if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 {
		if err := json.Unmarshal(trimmed, &msg); err != nil {
			return r.reply("", "turn_result", fmt.Errorf("invalid JSON input: %v", err))
		}
		if strings.TrimSpace(msg.Type) == "" {
			msg.Type = "turn"
			if len(msg.Payload) == 0 {
				msg.Payload = trimmed
			}
		}
	}
	resp, _ := r.handleMessage(ctx, msg)
	resp.ZeroLLMTokens = true
	return resp
}

func (r *Runner) handleMessage(ctx context.Context, msg IncomingMessage) (OutgoingMessage, bool) {
	switch strings.ToLower(strings.TrimSpace(msg.Type)) {
	case "init":
		return r.handleInit(msg), false
	case "ping", "health":
		m := r.reply(msg.ID, "pong", nil)
		m.ProtocolVersion, m.Capabilities, m.UptimeMs = ProtocolVersion, r.engine.Capabilities(), time.Since(r.startedAt).Milliseconds()
		return m, false
	case "refresh_token":
		var authTok string
		if msg.ExecAuth != nil {
			authTok = msg.ExecAuth.ExecToken
		}
		tok := firstNonEmpty(msg.ExecToken, authTok)
		if tok == "" {
			return r.reply(msg.ID, "refresh_token_ack", errors.New("exec_token is required")), false
		}
		r.rotateToken(tok)
		return r.reply(msg.ID, "refresh_token_ack", nil), false
	case "shutdown", "stop", "exit":
		return r.reply(msg.ID, "shutdown_ack", nil), true
	case "turn", "prompt", "wake", "event", "dispatch":
		return r.handleTurn(ctx, msg), false
	default:
		return r.reply(msg.ID, "error", fmt.Errorf("unsupported message type %q", msg.Type)), false
	}
}

func (r *Runner) handleInit(msg IncomingMessage) OutgoingMessage {
	var env ExecAuthEnvelope
	var found bool
	var err error
	if msg.ExecAuth != nil {
		if err = activeconv.ValidateExecAuthEnvelope(*msg.ExecAuth); err != nil {
			return r.reply(msg.ID, "init_ack", err)
		}
		env, found = msg.ExecAuth.Normalize(), true
	} else if env, found, err = activeconv.ParseExecAuthEnvelopeFromEnv(r.getenv); err != nil {
		return r.reply(msg.ID, "init_ack", err)
	}
	var cli SidecarClient
	if found {
		if cli, err = r.clientFactory(env); err != nil {
			return r.reply(msg.ID, "init_ack", err)
		}
	}
	r.mu.Lock()
	r.applyAuthLocked(cli, env, msg.WorkspaceRoot, msg.SwarmID, found)
	r.initialized = true
	r.mu.Unlock()
	m := r.reply(msg.ID, "init_ack", nil)
	m.ProtocolVersion, m.Capabilities = ProtocolVersion, r.engine.Capabilities()
	return m
}

func (r *Runner) handleTurn(ctx context.Context, msg IncomingMessage) (out OutgoingMessage) {
	start := time.Now()
	defer func() {
		if rec := recover(); rec != nil {
			out = r.reply(msg.ID, "turn_result", fmt.Errorf("internal engine panic: %v", rec))
			out.DurationMs = time.Since(start).Milliseconds()
		}
	}()
	if tok := strings.TrimSpace(msg.ExecToken); tok != "" {
		r.rotateToken(tok)
	}
	r.mu.RLock()
	cli, auth, wsRoot := r.client, r.auth, r.workspaceRoot
	r.mu.RUnlock()
	res, err := r.engine.HandleTurn(ctx, cli, auth, TurnRequest{
		ID: msg.ID, Type: msg.Type, SwarmID: firstNonEmpty(msg.SwarmID, auth.SwarmID),
		TaskName: strings.TrimSpace(msg.TaskName), Prompt: msg.Prompt, Payload: msg.Payload,
		BoardSeq: msg.BoardSeq, WorkspaceRoot: firstNonEmpty(msg.WorkspaceRoot, wsRoot), Park: msg.Park, Meta: msg.Meta,
	})
	out = r.reply(msg.ID, "turn_result", err)
	out.Action, out.Summary, out.Data, out.MCPCalls, out.DurationMs = res.Action, res.Summary, res.Data, res.MCPCalls, time.Since(start).Milliseconds()
	return out
}

// ServeStdio serves an Engine over standard streams.
func ServeStdio(ctx context.Context, engine Engine, in io.Reader, out io.Writer) error {
	return NewRunner(engine).Serve(ctx, in, out)
}

// RunCLI executes the thin CLI entrypoint (--version, --oneshot [--input <file>], or NDJSON loop).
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
	if !*oneshot {
		if err := runner.Serve(ctx, stdin, stdout); err != nil && !errors.Is(err, context.Canceled) {
			fmt.Fprintf(stderr, "%s: %v\n", binaryName, err)
			return 1
		}
		return 0
	}
	var raw []byte
	var err error
	if f := strings.TrimSpace(*inputFile); f != "" {
		raw, err = os.ReadFile(f)
	} else {
		raw, err = io.ReadAll(io.LimitReader(stdin, MaxProtocolLineBytes))
	}
	if err != nil {
		fmt.Fprintf(stderr, "%s: read input: %v\n", binaryName, err)
		return 1
	}
	resp := runner.RunOnce(ctx, raw)
	_ = newPlainJSONEncoder(stdout).Encode(resp)
	if !resp.OK {
		return 1
	}
	return 0
}

func newPlainJSONEncoder(w io.Writer) *json.Encoder {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc
}

// DecodePayload decodes the turn payload, falling back to a JSON object
// supplied as a prompt. An empty turn leaves dst unchanged.
func (req TurnRequest) DecodePayload(dst any) error {
	raw := bytes.TrimSpace(req.Payload)
	if len(raw) == 0 {
		if p := strings.TrimSpace(req.Prompt); strings.HasPrefix(p, "{") {
			raw = []byte(p)
		}
	}
	if len(raw) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func truncateString(s string, maxLen int) string {
	if maxLen <= 0 || len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

// SubprocessEnv removes host and member credentials before running a child.
func SubprocessEnv(base []string) []string {
	out := activeconv.SanitizedSubprocessEnv(base, nil)
	kept := out[:0]
	for _, s := range out {
		key, _, _ := strings.Cut(s, "=")
		if !strings.EqualFold(key, activeconv.EnvExecAuthEnvelope) && !strings.EqualFold(key, activeconv.EnvExecToken) {
			kept = append(kept, s)
		}
	}
	return kept
}

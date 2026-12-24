package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/modeldir"
	"github.com/WillBeebe/nexum/v3/nex"
)

// AuditEvent is a count-only audit record emitted by Host. It never contains
// raw question text or recalled note passages.
type AuditEvent struct {
	Kind          string    `json:"kind"`
	HostID        string    `json:"host_id"`
	SessionID     string    `json:"session_id"`
	Generation    uint64    `json:"generation"`
	Agent         string    `json:"agent,omitempty"`
	Scope         string    `json:"scope"`
	HitCount      int       `json:"hit_count"`
	Candidates    int       `json:"candidates"`
	TokensCharged uint64    `json:"tokens_charged"`
	Denied        bool      `json:"denied,omitempty"`
	Timestamp     time.Time `json:"timestamp"`
}

// MemoriaGrant is a host decision binding an exact agent principal to an
// explicit subset of permitted rooms.
type MemoriaGrant struct {
	Agent string
	Rooms []string
}

// RunConfig configures an opt-in MemoriaRun opened on a Host.
type RunConfig struct {
	Scope      string
	Binding    fari.ControlBinding
	ModelPin   ModelPin
	MaxCalls   uint64
	MaxTokens  uint64
	GrantRooms []string
}

// Backend abstracts live Fari transport (Modes 1 & 2) and offline signed
// archive replay (Mode 3).
type Backend interface {
	Scope() string
	Rooms() []string
	Recall(ctx context.Context, scope, agent string, q memread.Query) (RecallResponse, error)
	Finish(ctx context.Context) error
	Close() error
}

// Host is the dedicated opt-in Nectere Host that validates grants, enforces
// shared call/token budgets, issues principal-bound MemoriaReaders, emits
// count-only audit events, and tracks explicit signed OpFinish/OpFinished acks.
type Host struct {
	id      string
	clock   func() time.Time
	onAudit func(AuditEvent)

	mu     sync.Mutex
	events []AuditEvent
}

// NewHost creates a dedicated opt-in Nectere Host.
func NewHost(hostID string, clock func() time.Time, onAudit func(AuditEvent)) (*Host, error) {
	if strings.TrimSpace(hostID) == "" {
		return nil, ErrDenied
	}
	return &Host{
		id:      hostID,
		clock:   clock,
		onAudit: onAudit,
	}, nil
}

func (h *Host) now() time.Time {
	if h != nil && h.clock != nil {
		return h.clock().UTC()
	}
	return time.Now().UTC()
}

func (h *Host) emit(ev AuditEvent) {
	if h == nil {
		return
	}
	ev.HostID = h.id
	ev.Timestamp = h.now()
	h.mu.Lock()
	h.events = append(h.events, ev)
	cb := h.onAudit
	h.mu.Unlock()
	if cb != nil {
		cb(ev)
	}
}

// AuditEvents returns a snapshot copy of all count-only audit events emitted.
func (h *Host) AuditEvents() []AuditEvent {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.events)
}

// MemoriaRun belongs to the trusted Host. Only pass a MemoriaReader to a worker.
// All readers issued by a run share one call budget and one token budget.
type MemoriaRun struct {
	call   *memoryCall
	grants map[string][]string
}

type memoryCall struct {
	host       *Host
	backend    Backend
	scope      string
	binding    fari.ControlBinding
	mu         sync.Mutex
	callsRem   uint64
	tokensRem  uint64
	ended      bool
	finishedOk bool
}

// MemoriaReader binds the permitted principal and rooms before an agent can
// recall. Nil receivers fail closed with ErrDenied and never panic.
type MemoriaReader struct {
	call  *memoryCall
	agent string
	rooms []string
}

// OpenMemoria opens an opt-in MemoriaRun over backend after validating host,
// binding (principals, session, generation, parent, UTC expiry, limits, allowed
// scopes), grants, and budgets.
func (h *Host) OpenMemoria(backend Backend, grants []MemoriaGrant, cfg RunConfig) (*MemoriaRun, error) {
	if h == nil || strings.TrimSpace(h.id) == "" || backend == nil || len(grants) == 0 {
		return nil, ErrDenied
	}
	if !memread.ValidScope(cfg.Scope) || cfg.Scope != backend.Scope() {
		return nil, ErrScopeMismatch
	}
	if err := cfg.Binding.ValidateAt(h.now()); err != nil {
		return nil, err
	}
	if !cfg.Binding.Limits.AllowsScope(cfg.Scope) {
		return nil, ErrScopeMismatch
	}

	maxCalls := cfg.MaxCalls
	if maxCalls == 0 {
		maxCalls = cfg.Binding.Limits.MaxCalls
	}
	maxTokens := cfg.MaxTokens
	if maxTokens == 0 {
		maxTokens = cfg.Binding.Limits.MaxTokens
	}
	if maxCalls == 0 || maxTokens == 0 || maxCalls > cfg.Binding.Limits.MaxCalls || maxTokens > cfg.Binding.Limits.MaxTokens {
		return nil, ErrDenied
	}

	rooms := backend.Rooms()
	if len(rooms) == 0 {
		return nil, ErrDenied
	}
	slices.Sort(rooms)

	allowed := make(map[string][]string, len(grants))
	for _, g := range grants {
		if strings.TrimSpace(g.Agent) == "" || allowed[g.Agent] != nil || len(g.Rooms) == 0 || len(g.Rooms) > len(rooms) {
			return nil, ErrDenied
		}
		names := slices.Clone(g.Rooms)
		slices.Sort(names)
		for i, name := range names {
			if _, ok := slices.BinarySearch(rooms, name); !ok || (i > 0 && names[i-1] == name) {
				return nil, ErrScopeMismatch
			}
		}
		allowed[g.Agent] = names
	}

	return &MemoriaRun{
		call: &memoryCall{
			host:      h,
			backend:   backend,
			scope:     cfg.Scope,
			binding:   cfg.Binding.Clone(),
			callsRem:  maxCalls,
			tokensRem: maxTokens,
		},
		grants: allowed,
	}, nil
}

// OpenMemoriaLive opens a Mode 1 (in-process) or Mode 2 (2-local-processes)
// MemoriaRun over a bound fari.Session.
func (h *Host) OpenMemoriaLive(sess *fari.Session, grants []MemoriaGrant, cfg RunConfig) (*MemoriaRun, error) {
	if sess == nil {
		return nil, ErrDenied
	}
	if cfg.Binding.SessionID == "" {
		cfg.Binding = sess.Binding()
	}
	lb, err := newLiveBackend(sess, cfg.Scope, cfg.GrantRooms, cfg.ModelPin)
	if err != nil {
		return nil, err
	}
	return h.OpenMemoria(lb, grants, cfg)
}

// OpenMemoriaReplay opens a Mode 3 (disconnected-replay) MemoriaRun backed by a
// verified signed Archive and optional modeldir.ReplayAdapter with zero live peer.
func (h *Host) OpenMemoriaReplay(arch *Archive, expectedSigner nex.Public, replay *modeldir.ReplayAdapter, grants []MemoriaGrant, cfg RunConfig) (*MemoriaRun, error) {
	rb, err := newReplayBackend(arch, expectedSigner, replay, cfg.ModelPin)
	if err != nil {
		return nil, err
	}
	return h.OpenMemoria(rb, grants, cfg)
}

// Reader issues a principal-bound MemoriaReader for agent.
func (r *MemoriaRun) Reader(agent string) (*MemoriaReader, error) {
	if r == nil || r.call == nil || r.grants[agent] == nil {
		return nil, ErrDenied
	}
	return &MemoriaReader{
		call:  r.call,
		agent: agent,
		rooms: slices.Clone(r.grants[agent]),
	}, nil
}

// FinishedAcked reports whether Finish completed with an explicit signed peer ack.
func (r *MemoriaRun) FinishedAcked() bool {
	if r == nil || r.call == nil {
		return false
	}
	r.call.mu.Lock()
	defer r.call.mu.Unlock()
	return r.call.finishedOk
}

// Finish requests the peer's explicit signed OpFinished acknowledgement.
// Transport disconnect without OpFinished fails closed with ErrNotFinished.
func (r *MemoriaRun) Finish(ctx context.Context) error {
	if r == nil || r.call == nil {
		return ErrDenied
	}
	c := r.call
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return ErrRunEnded
	}
	c.ended = true
	c.mu.Unlock()

	err := c.backend.Finish(ctx)
	if err != nil {
		c.host.emit(AuditEvent{
			Kind:       "memoria_finish_failed",
			SessionID:  c.binding.SessionID,
			Generation: c.binding.Generation,
			Scope:      c.scope,
			Denied:     true,
		})
		if errors.Is(err, fari.ErrTransportDisconnected) || errors.Is(err, fari.ErrAckMissing) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
			return fmt.Errorf("%w: %v", ErrNotFinished, err)
		}
		return err
	}
	c.mu.Lock()
	c.finishedOk = true
	c.mu.Unlock()
	c.host.emit(AuditEvent{
		Kind:       "memoria_finished",
		SessionID:  c.binding.SessionID,
		Generation: c.binding.Generation,
		Scope:      c.scope,
	})
	return nil
}

// Close interrupts pending reads and marks the run ended.
func (r *MemoriaRun) Close() error {
	if r == nil || r.call == nil {
		return ErrDenied
	}
	c := r.call
	c.mu.Lock()
	c.ended = true
	c.mu.Unlock()
	return c.backend.Close()
}

// Agent returns the bound principal name (nil-receiver safe).
func (r *MemoriaReader) Agent() string {
	if r == nil {
		return ""
	}
	return r.agent
}

// Rooms returns a copy of this reader's permitted room names (nil-receiver safe).
func (r *MemoriaReader) Rooms() []string {
	if r == nil {
		return nil
	}
	return slices.Clone(r.rooms)
}

func (c *memoryCall) reserveCall(estTokens uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return ErrRunEnded
	}
	if !c.host.now().Before(c.binding.Expiry.UTC()) {
		return fari.ErrBindingExpired
	}
	if c.callsRem == 0 {
		return ErrCallBudget
	}
	if estTokens > c.tokensRem {
		return ErrTokenBudget
	}
	c.callsRem--
	c.tokensRem -= estTokens
	return nil
}

func (c *memoryCall) chargeAdditionalTokens(extra uint64) error {
	if extra == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return ErrRunEnded
	}
	if extra > c.tokensRem {
		c.tokensRem = 0
		return ErrTokenBudget
	}
	c.tokensRem -= extra
	return nil
}

// Recall executes a bounded Memoria recall for the reader's bound principal and
// permitted rooms. Nil receivers fail closed with ErrDenied and never panic.
func (r *MemoriaReader) Recall(ctx context.Context, q memread.Query) (RecallResponse, error) {
	if r == nil || r.call == nil {
		return RecallResponse{}, ErrDenied
	}
	if q.Flat || len(q.Rooms) == 0 || len(q.Rooms) > len(r.rooms) ||
		q.Limit < 1 || q.Limit > MaxRecallLimit ||
		len(q.Question) > MaxQuestionBytes || !utf8.ValidString(q.Question) || strings.TrimSpace(q.Question) == "" {
		r.call.host.emit(AuditEvent{
			Kind:       "memoria_recall_denied",
			SessionID:  r.call.binding.SessionID,
			Generation: r.call.binding.Generation,
			Agent:      r.agent,
			Scope:      r.call.scope,
			Denied:     true,
		})
		return RecallResponse{}, ErrDenied
	}

	rooms := slices.Clone(q.Rooms)
	slices.Sort(rooms)
	for i, name := range rooms {
		if _, ok := slices.BinarySearch(r.rooms, name); !ok || (i > 0 && rooms[i-1] == name) {
			r.call.host.emit(AuditEvent{
				Kind:       "memoria_recall_denied",
				SessionID:  r.call.binding.SessionID,
				Generation: r.call.binding.Generation,
				Agent:      r.agent,
				Scope:      r.call.scope,
				Denied:     true,
			})
			return RecallResponse{}, ErrScopeMismatch
		}
	}
	q.Rooms = rooms

	if err := ctx.Err(); err != nil {
		return RecallResponse{}, err
	}

	est := EstimateQueryTokens(q)
	if err := r.call.reserveCall(est); err != nil {
		r.call.host.emit(AuditEvent{
			Kind:       "memoria_recall_denied",
			SessionID:  r.call.binding.SessionID,
			Generation: r.call.binding.Generation,
			Agent:      r.agent,
			Scope:      r.call.scope,
			Denied:     true,
		})
		return RecallResponse{}, err
	}

	resp, err := r.call.backend.Recall(ctx, r.call.scope, r.agent, q)
	if err != nil {
		return RecallResponse{}, err
	}

	charged := resp.TokensCharged
	if charged == 0 {
		charged = ResponseTokenCost(q, resp.Result, resp.ModelReply)
		resp.TokensCharged = charged
	}
	if charged > est {
		if err := r.call.chargeAdditionalTokens(charged - est); err != nil {
			r.call.host.emit(AuditEvent{
				Kind:          "memoria_recall_denied",
				SessionID:     r.call.binding.SessionID,
				Generation:    r.call.binding.Generation,
				Agent:         r.agent,
				Scope:         r.call.scope,
				TokensCharged: charged,
				Denied:        true,
			})
			return RecallResponse{}, err
		}
	}

	r.call.host.emit(AuditEvent{
		Kind:          "memoria_recall",
		SessionID:     r.call.binding.SessionID,
		Generation:    r.call.binding.Generation,
		Agent:         r.agent,
		Scope:         r.call.scope,
		HitCount:      len(resp.Result.Hits),
		Candidates:    resp.Result.Candidates,
		TokensCharged: charged,
	})
	return resp, nil
}

// liveBackend wraps a bound fari.Session for Modes 1 & 2, enforcing strict
// ModelPin (ModelID & CardDigest) and receipt verification on every reply.
type liveBackend struct {
	sess    *fari.Session
	scope   string
	rooms   []string
	pin     ModelPin
	callSeq atomic.Uint64
	mu      sync.Mutex // serializes turns over the Fari session
}

func newLiveBackend(sess *fari.Session, scope string, rooms []string, pin ModelPin) (*liveBackend, error) {
	if sess == nil || !memread.ValidScope(scope) || len(rooms) == 0 {
		return nil, ErrDenied
	}
	cp := slices.Clone(rooms)
	slices.Sort(cp)
	return &liveBackend{
		sess:  sess,
		scope: scope,
		rooms: cp,
		pin:   pin,
	}, nil
}

func (b *liveBackend) Scope() string   { return b.scope }
func (b *liveBackend) Rooms() []string { return slices.Clone(b.rooms) }

func (b *liveBackend) Recall(ctx context.Context, scope, agent string, q memread.Query) (RecallResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	req := RecallRequest{
		Schema: WireSchemaV1,
		Scope:  scope,
		Agent:  agent,
		Query:  q,
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return RecallResponse{}, err
	}
	callID := fmt.Sprintf("recall-%d", b.callSeq.Add(1))
	replyMsg, err := b.sess.Query(ctx, scope, callID, payload)
	if err != nil {
		return RecallResponse{}, err
	}
	var resp RecallResponse
	if err := json.Unmarshal(replyMsg.Payload, &resp); err != nil {
		return RecallResponse{}, fmt.Errorf("%w: decode reply: %v", ErrDenied, err)
	}
	if resp.Schema != WireSchemaV1 || resp.Scope != scope {
		return RecallResponse{}, ErrScopeMismatch
	}
	if resp.ErrorCode != "" {
		return RecallResponse{}, fmt.Errorf("%w: peer rejected (%s)", ErrDenied, resp.ErrorCode)
	}
	if err := b.pin.VerifyReply(resp.ModelReply); err != nil {
		return RecallResponse{}, err
	}
	if resp.ModelReply != nil {
		inv := BuildModelInvocation(scope, q, resp.Result.Hits, resp.ModelReply.ModelID)
		if err := modeldir.VerifyReplyDigests(inv, *resp.ModelReply); err != nil {
			return RecallResponse{}, fmt.Errorf("%w: model reply digest mismatch: %v", ErrModelPinMismatch, err)
		}
	}
	reqDig := CanonicalRequestDigest(scope, agent, q)
	wantRec := ComputeResponseReceipt(scope, reqDig, resp.Result, resp.ModelReply, resp.TokensCharged, resp.ErrorCode)
	if resp.ReceiptDigest != wantRec {
		return RecallResponse{}, fmt.Errorf("%w: response receipt mismatch", ErrDenied)
	}
	return resp, nil
}

func (b *liveBackend) Finish(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sess.Finish(ctx)
}

func (b *liveBackend) Close() error {
	return b.sess.Close()
}

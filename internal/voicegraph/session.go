package voicegraph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faricore/stream"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph/internal/turnpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Continuation identifies one verified preview. Every part replaces DraftID.
// A new pinned mic identity distinguishes sessions even for a reused swarm ID.
type Continuation struct {
	StreamGeneration string `json:"stream_generation,omitempty"`
	DraftID          string `json:"draft_id,omitempty"`
}

// FrameResult captures the cryptographically verified Fari frame metadata
// produced for a single or multi-op spoken graph edit (provisional part,
// commit end/say, or cancel).
type FrameResult struct {
	Continuation
	Commit    bool        `json:"-"`         // checked permission to apply the verified batch
	Kind      string      `json:"kind"`      // say | part | end | cancel
	FrameID   string      `json:"frame_id"`  // Nexum frame digest
	Seq       int         `json:"seq"`       // monotonic Fari stream sequence
	Root      string      `json:"root"`      // verified Nexum causal graph root
	Pending   bool        `json:"pending"`   // true while a provisional <part> stream is open
	VerifyMs  float64     `json:"verify_ms"` // Fari sign + open verification time in ms
	Edit      GraphEdit   `json:"edit"`      // primary (first) edit for single-op consumers
	Edits     []GraphEdit `json:"edits"`     // full ordered multi-op batch carried by this frame
	Timestamp string      `json:"timestamp"`
}

// VoiceSession manages a live, pinned fari/stream/v1 session between a voice
// operator (mic/browser) and Nectere for a single swarm.
type VoiceSession struct {
	mu          sync.Mutex
	recognizing chan struct{}
	admitted    chan struct{}
	owner       chan struct{}
	swarmID     string
	micID       nex.Identity
	micPub      nex.Public
	nectereID   nex.Identity
	necterePub  nex.Public
	speaker     *stream.Stream
	listener    *stream.Stream
	turn        turnpolicy.State
	openPartID  string
	draftEdits  []GraphEdit
}

// NewVoiceSession creates a new pinned fari/stream/v1 voice session for swarmID.
func NewVoiceSession(swarmID string) (*VoiceSession, error) {
	micID, err := nex.NewIdentity()
	if err != nil {
		return nil, fmt.Errorf("create mic identity: %w", err)
	}
	nectereID, err := nex.NewIdentity()
	if err != nil {
		return nil, fmt.Errorf("create nectere identity: %w", err)
	}
	micPub, err := micID.Public()
	if err != nil {
		return nil, err
	}
	necterePub, err := nectereID.Public()
	if err != nil {
		return nil, err
	}
	callID := "voice-graph:" + swarmID
	bundle := nex.Hash("nectere.voice_graph.v1:" + swarmID)
	speaker, err := stream.NewV1(callID, bundle, micPub, necterePub)
	if err != nil {
		return nil, fmt.Errorf("init fari speaker stream: %w", err)
	}
	listener, err := stream.NewV1(callID, bundle, micPub, necterePub)
	if err != nil {
		return nil, fmt.Errorf("init fari listener stream: %w", err)
	}
	turn, err := turnpolicy.Initial(0)
	if err != nil {
		return nil, err
	}
	return &VoiceSession{
		turn:        turn,
		recognizing: make(chan struct{}, 8),
		admitted:    make(chan struct{}, 8),
		owner:       make(chan struct{}, 1),
		swarmID:     swarmID,
		micID:       micID,
		micPub:      micPub,
		nectereID:   nectereID,
		necterePub:  necterePub,
		speaker:     speaker,
		listener:    listener,
	}, nil
}

var (
	ErrVoiceBusy  = errors.New("voice turn capacity exhausted")
	ErrVoiceStale = errors.New("voice stream or draft does not match the requested continuation")
)

// Position binds a slow transcription or parse to this particular session
// and verified prefix. A new session with the same display name is distinct.
type Position struct {
	session *VoiceSession
	root    string
	draft   Continuation
}

// SwarmID identifies the swarm bound to this voice stream at creation.
func (vs *VoiceSession) SwarmID() string { return vs.swarmID }

func (vs *VoiceSession) Position() *Position {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	return &Position{session: vs, root: vs.listener.Root(), draft: vs.continuation()}
}

// Caller holds vs.mu.
func (vs *VoiceSession) continuation() Continuation {
	if vs.openPartID == "" {
		return Continuation{}
	}
	return Continuation{StreamGeneration: vs.micPub.ID(), DraftID: vs.openPartID}
}

// Check validates the client's intended draft against the prefix captured
// before upload. Deliver checks the prefix again after recognition.
func (p *Position) Check(kind string, expected Continuation) error {
	switch kind {
	case "part", "cancel":
	case "end":
		if p.draft.DraftID == "" {
			return ErrVoiceStale
		}
	case "say":
		if p.draft.DraftID != "" {
			return ErrVoiceStale
		}
	default:
		return errors.New("voice kind must be part, end, cancel or say")
	}
	if expected != p.draft || p.root != p.session.listener.Root() {
		return ErrVoiceStale
	}
	return nil
}

// ReserveRecognition bounds transcription and semantic parsing separately
// from delivery so saturation leaves cancellation available.
func (p *Position) ReserveRecognition() (release func(), err error) {
	select {
	case p.session.recognizing <- struct{}{}:
		return sync.OnceFunc(func() { <-p.session.recognizing }), nil
	default:
		return nil, ErrVoiceBusy
	}
}

// Deliver serializes the verified frame and its host effects together. A
// queued request can still be cancelled. Once verified, the effect must
// run exactly once even if the client stops waiting. The callback must
// not recursively submit a new turn to this session.
func (vs *VoiceSession) Deliver(ctx context.Context, from *Position, requestedKind string, edits []GraphEdit, apply func(FrameResult)) (FrameResult, error) {
	select {
	case vs.admitted <- struct{}{}:
		defer func() { <-vs.admitted }()
	default:
		return FrameResult{}, ErrVoiceBusy
	}
	select {
	case vs.owner <- struct{}{}:
		defer func() { <-vs.owner }()
	case <-ctx.Done():
		return FrameResult{}, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return FrameResult{}, err
	}
	if from != nil && (from.session != vs || from.root != vs.listener.Root()) {
		return FrameResult{}, ErrVoiceStale
	}
	frame, err := vs.issue(requestedKind, edits)
	if err == nil && apply != nil {
		apply(frame)
	}
	return frame, err
}

// Submit encodes a single edit into a signed fari/stream/v1 frame.
func (vs *VoiceSession) Submit(requestedKind string, edit GraphEdit) (FrameResult, error) {
	return vs.SubmitBatch(requestedKind, []GraphEdit{edit})
}

// SubmitBatch encodes 1..N ordered GraphEdits into ONE signed fari/stream/v1
// frame (kind: "part", "end", "cancel", or "say"), verifies it on the listener
// replica, and updates the provisional draft state.
func (vs *VoiceSession) SubmitBatch(requestedKind string, edits []GraphEdit) (FrameResult, error) {
	return vs.Deliver(context.Background(), nil, requestedKind, edits, nil)
}

func (vs *VoiceSession) issue(requestedKind string, edits []GraphEdit) (FrameResult, error) {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	start := time.Now()
	if len(edits) == 0 {
		edits = []GraphEdit{{Op: "noop"}}
	}
	primary := edits[0]

	// Plan a single pure turn under the session lock. No successor becomes
	// visible until the pinned listener has accepted this exact frame.
	event, err := turnpolicy.NewEvent(requestedKind, primary.Op == "cancel_draft", primary.Provisional)
	if err != nil {
		return FrameResult{}, fmt.Errorf("unsupported fari frame kind %q: %w", requestedKind, err)
	}
	step, err := turnpolicy.NextTurn(vs.turn, event)
	if err != nil {
		return FrameResult{}, err
	}
	reply := step.Reply()
	if !reply.Allowed() {
		return FrameResult{}, fmt.Errorf("unsupported fari frame kind %q", requestedKind)
	}
	if reply.Bind() != (vs.openPartID != "") || vs.turn.Pending() != vs.listener.Pending() {
		return FrameResult{}, errors.New("voice turn and stream disagree about pending draft")
	}
	kind := reply.Kind()
	normalized := cloneEdits(edits)
	if reply.Cancel() {
		normalized = []GraphEdit{{Op: "cancel_draft", Transcript: primary.Transcript, Reason: "voice cancel"}}
	}
	for i := range normalized {
		normalized[i].Provisional = step.State().Pending()
	}
	var replyTo string
	if reply.Bind() {
		replyTo = vs.openPartID
	}
	var tokens []uint16
	if kind != "cancel" {
		tokens = encodeBatchTokens(normalized)
		if len(tokens) == 0 {
			return FrameResult{}, errors.New("voice batch exceeds the signed payload limit")
		}
	}

	env, err := vs.speaker.Sign(vs.micID, kind, tokens, replyTo)
	if err != nil {
		return FrameResult{}, fmt.Errorf("fari sign %s: %w", kind, err)
	}
	frame, err := vs.listener.Open(vs.micPub.ID(), env)
	if err != nil {
		return FrameResult{}, fmt.Errorf("fari verify %s: %w", kind, err)
	}
	if vs.listener.Root() != vs.speaker.Root() {
		return FrameResult{}, errors.New("fari causal root mismatch between mic and nectere")
	}

	if frame.Kind != kind || step.State().Pending() != vs.listener.Pending() {
		return FrameResult{}, errors.New("voice turn and verified stream diverged")
	}
	vs.turn = step.State()
	vs.openPartID, vs.draftEdits = "", nil
	if vs.turn.Pending() {
		vs.openPartID = frame.ID
		vs.draftEdits = cloneEdits(normalized)
	}
	res := FrameResult{
		Continuation: vs.continuation(),
		Commit:       reply.Commit(),
		Kind:         frame.Kind,
		FrameID:      frame.ID,
		Seq:          frame.Seq,
		Root:         frame.Root,
		Pending:      vs.listener.Pending(),
		VerifyMs:     float64(time.Since(start).Microseconds()) / 1000.0,
		Edit:         normalized[0],
		Edits:        normalized,
		Timestamp:    time.Now().UTC().Format(time.RFC3339Nano),
	}
	return res, nil
}

func cloneEdit(e GraphEdit) GraphEdit {
	e.After = slices.Clone(e.After)
	e.Before = slices.Clone(e.Before)
	e.Subtasks = slices.Clone(e.Subtasks)
	e.Witnesses = slices.Clone(e.Witnesses)
	e.OwnedPaths = slices.Clone(e.OwnedPaths)
	if e.ReadOnly != nil {
		v := *e.ReadOnly
		e.ReadOnly = &v
	}
	return e
}

func cloneEdits(edits []GraphEdit) []GraphEdit {
	out := make([]GraphEdit, len(edits))
	for i, e := range edits {
		out[i] = cloneEdit(e)
	}
	return out
}

// Draft returns the primary open provisional GraphEdit, if any.
func (vs *VoiceSession) Draft() *GraphEdit {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if len(vs.draftEdits) == 0 {
		return nil
	}
	cp := cloneEdit(vs.draftEdits[0])
	return &cp
}

// Drafts returns all currently open provisional GraphEdits, if any.
func (vs *VoiceSession) Drafts() []GraphEdit {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if len(vs.draftEdits) == 0 {
		return nil
	}
	return cloneEdits(vs.draftEdits)
}

// SessionHub stores per-swarm VoiceSessions safely across concurrent HTTP calls.
type SessionHub struct {
	mu       sync.Mutex
	sessions map[string]*VoiceSession
}

// NewSessionHub creates an empty VoiceSession registry.
func NewSessionHub() *SessionHub {
	return &SessionHub{sessions: make(map[string]*VoiceSession)}
}

// GetOrCreate returns the pinned fari/stream/v1 session for swarmID.
func (h *SessionHub) GetOrCreate(swarmID string) (*VoiceSession, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if s, ok := h.sessions[swarmID]; ok {
		return s, nil
	}
	s, err := NewVoiceSession(swarmID)
	if err != nil {
		return nil, err
	}
	h.sessions[swarmID] = s
	return s, nil
}

// encodeBatchTokens deterministically packs 1..N compact JSON edits into Fari
// uint16 wire tokens (2 bytes per token, capped well below stream.MaxTokensV1 = 4096).
func encodeBatchTokens(edits []GraphEdit) []uint16 {
	// Include every field consumed by the DAG executor. Keep absent and
	// empty OwnedPaths distinct. The transcript stays outside the frame.
	type compactOp struct {
		Purpose            string   `json:"p,omitempty"`
		AcceptanceCriteria string   `json:"ac,omitempty"`
		OwnedPaths         []string `json:"paths"`
		Reason             string   `json:"reason,omitempty"`
		Op                 string   `json:"o"`
		Task               string   `json:"t,omitempty"`
		After              []string `json:"a,omitempty"`
		Before             []string `json:"b,omitempty"`
		Subtasks           []string `json:"s,omitempty"`
		Cascade            bool     `json:"c,omitempty"`
		CostTier           string   `json:"k,omitempty"`
		ReadOnly           *bool    `json:"r,omitempty"`
		Witnesses          []string `json:"w,omitempty"`
	}
	packed := make([]compactOp, 0, len(edits))
	for _, e := range edits {
		packed = append(packed, compactOp{
			Purpose: e.Purpose, AcceptanceCriteria: e.AcceptanceCriteria, OwnedPaths: e.OwnedPaths, Reason: e.Reason,
			Op:        e.Op,
			Task:      e.Task,
			After:     e.After,
			Before:    e.Before,
			Subtasks:  e.Subtasks,
			Cascade:   e.Cascade,
			CostTier:  e.CostTier,
			ReadOnly:  e.ReadOnly,
			Witnesses: e.Witnesses,
		})
	}
	raw, _ := json.Marshal(packed)
	if len(raw) == 0 {
		return []uint16{1}
	}
	const maxBytes = 4096
	if len(raw) > maxBytes {
		return nil // Never apply an edit omitted from the signed batch.
	}
	tokens := make([]uint16, 0, (len(raw)+1)/2)
	for i := 0; i < len(raw); i += 2 {
		hi := uint16(raw[i]) << 8
		var lo uint16
		if i+1 < len(raw) {
			lo = uint16(raw[i+1])
		}
		tokens = append(tokens, hi|lo)
	}
	return tokens
}

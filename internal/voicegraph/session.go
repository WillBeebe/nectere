package voicegraph

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// FrameResult captures the cryptographically verified Fari frame metadata
// produced for a single or multi-op spoken graph edit (provisional part,
// commit end/say, or cancel).
type FrameResult struct {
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
	mu           sync.Mutex
	swarmID      string
	micID        nex.Identity
	micPub       nex.Public
	nectereID    nex.Identity
	necterePub   nex.Public
	speaker      *fari.Stream
	listener     *fari.Stream
	openPartID   string
	draftEdits   []GraphEdit
	lastVerified *FrameResult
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
	speaker, err := fari.NewV1(callID, bundle, micPub, necterePub)
	if err != nil {
		return nil, fmt.Errorf("init fari speaker stream: %w", err)
	}
	listener, err := fari.NewV1(callID, bundle, micPub, necterePub)
	if err != nil {
		return nil, fmt.Errorf("init fari listener stream: %w", err)
	}
	return &VoiceSession{
		swarmID:    swarmID,
		micID:      micID,
		micPub:     micPub,
		nectereID:  nectereID,
		necterePub: necterePub,
		speaker:    speaker,
		listener:   listener,
	}, nil
}

// Submit encodes a single edit into a signed fari/stream/v1 frame.
func (vs *VoiceSession) Submit(requestedKind string, edit GraphEdit) (FrameResult, error) {
	return vs.SubmitBatch(requestedKind, []GraphEdit{edit})
}

// SubmitBatch encodes 1..N ordered GraphEdits into ONE signed fari/stream/v1
// frame (kind: "part", "end", "cancel", or "say"), verifies it on the listener
// replica, and updates the provisional draft state.
func (vs *VoiceSession) SubmitBatch(requestedKind string, edits []GraphEdit) (FrameResult, error) {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	start := time.Now()
	if len(edits) == 0 {
		edits = []GraphEdit{{Op: "noop"}}
	}
	primary := edits[0]

	kind := requestedKind
	if kind == "" {
		if primary.Op == "cancel_draft" {
			kind = "cancel"
		} else if primary.Provisional {
			kind = "part"
		} else if vs.openPartID != "" {
			kind = "end"
		} else {
			kind = "say"
		}
	}

	// Normalize state transitions so natural speech never deadlocks the stream:
	if kind == "cancel" && vs.openPartID == "" {
		kind = "say"
		edits = []GraphEdit{{Op: "cancel_draft", Transcript: primary.Transcript, Reason: "voice cancel"}}
	} else if kind == "end" && vs.openPartID == "" {
		kind = "say"
	} else if kind == "say" && vs.openPartID != "" {
		kind = "end"
	}

	normalized := make([]GraphEdit, len(edits))
	copy(normalized, edits)

	var tokens []uint16
	var replyTo string
	switch kind {
	case "part":
		for i := range normalized {
			normalized[i].Provisional = true
		}
		tokens = encodeBatchTokens(normalized)
		replyTo = vs.openPartID
	case "end":
		for i := range normalized {
			normalized[i].Provisional = false
		}
		tokens = encodeBatchTokens(normalized)
		replyTo = vs.openPartID
	case "cancel":
		normalized = []GraphEdit{{Op: "cancel_draft", Provisional: false, Transcript: primary.Transcript, Reason: "voice cancel"}}
		tokens = nil // Fari grammar requires empty payload on <cancel>
		replyTo = vs.openPartID
	case "say":
		for i := range normalized {
			normalized[i].Provisional = false
		}
		tokens = encodeBatchTokens(normalized)
		replyTo = ""
	default:
		return FrameResult{}, fmt.Errorf("unsupported fari frame kind %q", kind)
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

	switch kind {
	case "part":
		vs.openPartID = frame.ID
		vs.draftEdits = append([]GraphEdit(nil), normalized...)
	case "end", "cancel":
		vs.openPartID = ""
		vs.draftEdits = nil
	case "say":
		vs.draftEdits = nil
	}

	res := FrameResult{
		Kind:      frame.Kind,
		FrameID:   frame.ID,
		Seq:       frame.Seq,
		Root:      frame.Root,
		Pending:   vs.listener.Pending(),
		VerifyMs:  float64(time.Since(start).Microseconds()) / 1000.0,
		Edit:      normalized[0],
		Edits:     normalized,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	}
	vs.lastVerified = &res
	return res, nil
}

// Draft returns the primary open provisional GraphEdit, if any.
func (vs *VoiceSession) Draft() *GraphEdit {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if len(vs.draftEdits) == 0 {
		return nil
	}
	cp := vs.draftEdits[0]
	return &cp
}

// Drafts returns all currently open provisional GraphEdits, if any.
func (vs *VoiceSession) Drafts() []GraphEdit {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if len(vs.draftEdits) == 0 {
		return nil
	}
	return append([]GraphEdit(nil), vs.draftEdits...)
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
// uint16 wire tokens (2 bytes per token, capped well below fari.MaxTokensV1 = 4096).
func encodeBatchTokens(edits []GraphEdit) []uint16 {
	type compactOp struct {
		Op        string   `json:"o"`
		Task      string   `json:"t,omitempty"`
		After     []string `json:"a,omitempty"`
		Before    []string `json:"b,omitempty"`
		Subtasks  []string `json:"s,omitempty"`
		Cascade   bool     `json:"c,omitempty"`
		CostTier  string   `json:"k,omitempty"`
		ReadOnly  *bool    `json:"r,omitempty"`
		Witnesses []string `json:"w,omitempty"`
	}
	packed := make([]compactOp, 0, len(edits))
	for _, e := range edits {
		packed = append(packed, compactOp{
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
		raw = raw[:maxBytes]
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

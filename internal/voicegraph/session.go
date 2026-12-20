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
// produced for a single spoken graph edit (provisional part, commit end/say,
// or cancel).
type FrameResult struct {
	Kind      string    `json:"kind"`      // say | part | end | cancel
	FrameID   string    `json:"frame_id"`  // Nexum frame digest
	Seq       int       `json:"seq"`       // monotonic Fari stream sequence
	Root      string    `json:"root"`      // verified Nexum causal graph root
	Pending   bool      `json:"pending"`   // true while a provisional <part> stream is open
	VerifyMs  float64   `json:"verify_ms"` // Fari sign + open verification time in ms
	Edit      GraphEdit `json:"edit"`
	Timestamp string    `json:"timestamp"`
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
	draftEdit    *GraphEdit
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

// Submit encodes edit into a signed fari/stream/v1 frame (kind: "part", "end",
// "cancel", or "say"), verifies it on the listener replica, and updates the
// provisional draft state.
func (vs *VoiceSession) Submit(requestedKind string, edit GraphEdit) (FrameResult, error) {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	start := time.Now()
	kind := requestedKind
	if kind == "" {
		if edit.Op == "cancel_draft" {
			kind = "cancel"
		} else if edit.Provisional {
			kind = "part"
		} else if vs.openPartID != "" {
			kind = "end"
		} else {
			kind = "say"
		}
	}

	// Normalize state transitions so natural speech never deadlocks the stream:
	// - "cancel" with no open <part> becomes a verified <say> noop/cancel_draft
	// - "end" with no open <part> becomes a standalone <say>
	// - "say" while a <part> is open closes the open <part> via <end>
	if kind == "cancel" && vs.openPartID == "" {
		kind = "say"
		edit.Op = "cancel_draft"
	} else if kind == "end" && vs.openPartID == "" {
		kind = "say"
	} else if kind == "say" && vs.openPartID != "" {
		kind = "end"
	}

	var tokens []uint16
	var replyTo string
	switch kind {
	case "part":
		edit.Provisional = true
		tokens = encodeEditTokens(edit)
		replyTo = vs.openPartID
	case "end":
		edit.Provisional = false
		tokens = encodeEditTokens(edit)
		replyTo = vs.openPartID
	case "cancel":
		edit.Op = "cancel_draft"
		edit.Provisional = false
		tokens = nil // Fari grammar requires empty payload on <cancel>
		replyTo = vs.openPartID
	case "say":
		edit.Provisional = false
		tokens = encodeEditTokens(edit)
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
		cp := edit
		vs.draftEdit = &cp
	case "end", "cancel":
		vs.openPartID = ""
		vs.draftEdit = nil
	case "say":
		vs.draftEdit = nil
	}

	res := FrameResult{
		Kind:      frame.Kind,
		FrameID:   frame.ID,
		Seq:       frame.Seq,
		Root:      frame.Root,
		Pending:   vs.listener.Pending(),
		VerifyMs:  float64(time.Since(start).Microseconds()) / 1000.0,
		Edit:      edit,
		Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
	}
	vs.lastVerified = &res
	return res, nil
}

// Draft returns the currently open provisional GraphEdit, if any.
func (vs *VoiceSession) Draft() *GraphEdit {
	vs.mu.Lock()
	defer vs.mu.Unlock()
	if vs.draftEdit == nil {
		return nil
	}
	cp := *vs.draftEdit
	return &cp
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

// encodeEditTokens deterministically packs a compact JSON edit into Fari uint16
// wire tokens (2 bytes per token, capped well below fari.MaxTokensV1 = 4096).
func encodeEditTokens(edit GraphEdit) []uint16 {
	compact := struct {
		Op       string   `json:"o"`
		Task     string   `json:"t,omitempty"`
		After    []string `json:"a,omitempty"`
		Subtasks []string `json:"s,omitempty"`
	}{
		Op:       edit.Op,
		Task:     edit.Task,
		After:    edit.After,
		Subtasks: edit.Subtasks,
	}
	raw, _ := json.Marshal(compact)
	if len(raw) == 0 {
		return []uint16{1}
	}
	const maxBytes = 2048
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

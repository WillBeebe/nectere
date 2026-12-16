// Package fari implements the signed Fari v0 conversation protocol. Both
// endpoints pin the same call, vocabulary and ordered pair of signing keys.
// The application carries the signed envelopes over an encrypted channel
// and decides what the tokens mean. A verified frame grants no authority.
package fari

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/decision"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// Protocol identifies the signed record format.
	Protocol = "fari/stream/v0"
	// Prefix selects Fari envelopes in a Comlink binary data channel.
	Prefix = Protocol + "\n"
	// MaxTokens limits one wire frame.
	MaxTokens = 256
	// MaxStreamTokens limits a complete multipart utterance.
	MaxStreamTokens = 4096
	// A canonical envelope with 256 five-digit tokens fits in 2 KiB.
	maxEnvelope = 2048
)

// Frame is a verified turn. Sender is the author's Nexum public ID. An end
// frame contains the assembled tokens. Parts are provisional until then.
type Frame struct {
	ID      string   `json:"id"`
	Sender  string   `json:"sender"`
	Kind    string   `json:"kind"`
	Tokens  []uint16 `json:"tokens"`
	ReplyTo string   `json:"reply_to,omitempty"`
	Seq     int      `json:"seq"`
	Root    string   `json:"root"`
}

// Field order and spelling are part of the v0 wire and signing formats.
type turn struct {
	From    string   `json:"from"`
	Tokens  []uint16 `json:"tokens"`
	Kind    string   `json:"kind"`
	ReplyTo string   `json:"reply_to,omitempty"`
	Salt    string   `json:"salt"`
}

type envelope struct {
	turn
	Seq int    `json:"seq"`
	Sig []byte `json:"sig"`
}

type parts struct {
	last   string
	tokens []uint16
}

// Stream is one endpoint's in-memory replica. Construct with New. Methods
// are safe for concurrent access. The application must serialize turns
// across the pair and use a fresh call after uncertain delivery.
type Stream struct {
	mu       sync.RWMutex
	callID   string
	ledger   string
	authors  map[string]string
	graph    *decision.Graph
	last     string
	frames   map[string]Frame
	pending  map[string]parts
	answered map[string]bool
}

// New pins the call ID, prebound vocabulary digest (64 hex characters) and
// authors a and b in that order. The caller must obtain these independently
// of the messages it is verifying.
func New(callID, bundle string, a, b nex.Public) (*Stream, error) {
	if !utf8.ValidString(callID) || strings.TrimSpace(callID) == "" || !hexOfSize(bundle, 32) {
		return nil, errors.New("fari: expected a call ID and SHA-256 bundle digest")
	}
	ledger := nex.Hash([]string{Protocol, callID, bundle, a.ID(), b.ID()})
	graph, err := decision.New(ledger, []nex.Public{a, b})
	if err != nil {
		return nil, err
	}
	return &Stream{
		callID: callID, ledger: ledger, authors: map[string]string{"a": a.ID(), "b": b.ID()}, graph: graph,
		frames: make(map[string]Frame), pending: make(map[string]parts), answered: make(map[string]bool),
	}, nil
}

func hexOfSize(s string, size int) bool {
	if len(s) != size*2 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// Sign checks the grammar, signs the next turn and advances this replica.
// The returned plaintext envelope must travel over a private channel. A
// rejected turn leaves the stream unchanged.
func (s *Stream) Sign(key nex.Identity, kind string, tokens []uint16, replyTo string) ([]byte, error) {
	raw, _, err := s.sign("", key, kind, tokens, replyTo)
	return raw, err
}

func (s *Stream) sign(localID string, key nex.Identity, kind string, tokens []uint16, replyTo string) ([]byte, Frame, error) {
	if len(tokens) > MaxTokens {
		return nil, Frame{}, errors.New("fari: frame exceeds 256 tokens")
	}
	pub, err := key.Public()
	if err != nil {
		return nil, Frame{}, err
	}
	if localID != "" && pub.ID() != localID {
		return nil, Frame{}, errors.New("fari: wrong local author")
	}
	var salt [16]byte
	rand.Read(salt[:])
	t := turn{Tokens: append([]uint16{}, tokens...), Kind: kind, ReplyTo: replyTo, Salt: hex.EncodeToString(salt[:])}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch pub.ID() {
	case s.authors["a"]:
		t.From = "a"
	case s.authors["b"]:
		t.From = "b"
	default:
		return nil, Frame{}, errors.New("fari: unpinned signer")
	}
	if err := s.check(t); err != nil {
		return nil, Frame{}, err
	}
	node, err := decision.Sign(key, s.record(t))
	if err != nil {
		return nil, Frame{}, err
	}
	raw, err := json.Marshal(envelope{t, len(s.frames) + 1, node.Signature})
	if err != nil {
		return nil, Frame{}, err
	}
	frame, err := s.admit(t, node)
	if err != nil {
		return nil, Frame{}, err
	}
	return raw, frame, nil
}

// Open verifies a canonical signed envelope against the expected sender's
// Nexum public ID and this endpoint's history. Failure leaves it unchanged.
func (s *Stream) Open(senderID string, data []byte) (Frame, error) {
	var e envelope
	if len(data) > maxEnvelope || json.Unmarshal(data, &e) != nil {
		return Frame{}, errors.New("fari: invalid envelope")
	}
	// Reject unknown or duplicate fields, aliases and null token elements.
	canonical, err := json.Marshal(e)
	if err != nil || !bytes.Equal(canonical, data) {
		return Frame{}, errors.New("fari: noncanonical envelope")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if senderID == "" || senderID != s.authors[e.From] || e.Seq != len(s.frames)+1 {
		return Frame{}, errors.New("fari: unexpected sender or sequence")
	}
	if err := s.check(e.turn); err != nil {
		return Frame{}, err
	}
	return s.admit(e.turn, decision.Node{Record: s.record(e.turn), Signature: e.Sig})
}

func (s *Stream) record(t turn) decision.Record {
	author := s.authors[t.From]
	r := decision.Record{
		Ledger: s.ledger, Author: author, Scope: nex.Hash([]string{Protocol, t.From}),
		Content: nex.Hash(struct {
			Seq  int
			Turn turn
		}{len(s.frames) + 1, t}),
		Previous: s.graph.Head(author),
	}
	// Cite the preceding turn and any older referenced turn exactly once.
	if s.last != "" && s.last != r.Previous {
		r.Parents = append(r.Parents, s.last)
	}
	if t.ReplyTo != "" && t.ReplyTo != r.Previous && t.ReplyTo != s.last {
		r.Parents = append(r.Parents, t.ReplyTo)
		slices.Sort(r.Parents)
	}
	return r
}

func (s *Stream) admit(t turn, node decision.Node) (Frame, error) {
	if err := s.graph.Merge([]decision.Node{node}); err != nil {
		return Frame{}, err
	}
	frame := Frame{
		ID: node.ID(), Sender: node.Record.Author, Kind: t.Kind, ReplyTo: t.ReplyTo,
		Tokens: t.Tokens, Root: s.graph.Root(), Seq: len(s.frames) + 1,
	}
	switch t.Kind {
	case "part":
		s.pending[t.From] = parts{frame.ID, append(s.pending[t.From].tokens, t.Tokens...)}
	case "end":
		frame.Tokens = append(s.pending[t.From].tokens, t.Tokens...)
		delete(s.pending, t.From)
	case "cancel":
		delete(s.pending, t.From)
	case "clarify":
		s.answered[t.ReplyTo] = true
	}
	s.frames[frame.ID] = frame
	s.last = frame.ID
	frame.Tokens = slices.Clone(frame.Tokens)
	return frame, nil
}

// Root commits to the entire conversation prefix.
func (s *Stream) Root() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.graph.Root()
}

// CallID returns the original call ID used in this ledger's binding.
func (s *Stream) CallID() string {
	return s.callID
}

// Ledger identifies this call, bundle and ordered author pair. An offline
// verifier can construct a fresh Stream from its own pins to derive this ID.
func (s *Stream) Ledger() string {
	return s.ledger
}

// Decision returns a detached signed commitment for a verified frame. It
// includes the author's causal references but omits the token and salt opening.
// Verify the expected frame ID, ledger, speaker scope and author independently.
// Checking the signature alone cannot establish the history or the meaning.
func (s *Stream) Decision(id string) (decision.Node, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.graph.Node(id)
}

// Pending reports whether either endpoint has an unfinished multipart utterance.
func (s *Stream) Pending() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.pending) != 0
}

// Count returns the number of admitted frames.
func (s *Stream) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.frames)
}

// Last returns a detached copy of the latest frame, if present.
func (s *Stream) Last() (Frame, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.read(s.last)
}

// Read returns a detached copy of a verified frame by its decision ID.
func (s *Stream) Read(id string) (Frame, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.read(id)
}

func (s *Stream) read(id string) (Frame, bool) {
	f, ok := s.frames[id]
	f.Tokens = slices.Clone(f.Tokens)
	return f, ok
}

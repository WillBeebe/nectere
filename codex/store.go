package codex

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"sort"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	maxWireBytes = 48 << 10
	maxBatch     = 32
)

// Store is a single host's lower-level storage and replication service.
// Use [NewNode] to enforce a fixed roster and serve network reads.
type Store struct {
	ring        *Ring
	key         nex.Identity
	id, session string
	verify      func(Record) error
	writers     []string // sorted, pinned by NewNode

	mu      sync.Mutex
	entries map[string]Entry
}

// NewStore binds a member to one session. verify must be safe to call
// concurrently and check writer admission and authorship for this session.
// It must return an error for unauthorized or malformed records.
func NewStore(r *Ring, key nex.Identity, session string, verify func(Record) error) (*Store, error) {
	pub, err := key.Public()
	if err != nil || r == nil || !validID(session) || verify == nil {
		return nil, errors.New("codex: invalid store configuration")
	}
	id := pub.ID()
	if _, ok := r.keys[id]; !ok {
		return nil, errors.New("codex: not a member")
	}
	return &Store{ring: r, key: nex.Identity{Signing: slices.Clone(key.Signing)}, id: id, session: session, verify: verify, entries: make(map[string]Entry)}, nil
}

func (s *Store) allowed(writer string) bool {
	if s.writers == nil {
		return true
	}
	_, ok := slices.BinarySearch(s.writers, writer)
	return ok
}

// Keep application callbacks isolated from immutable stored and signed bytes.
func (s *Store) checkRecord(v Record) error {
	if !v.valid() || !s.allowed(v.Writer) {
		return errInvalid
	}
	v.Body = slices.Clone(v.Body)
	return s.verify(v)
}

// Entries returns detached certified local copies, including any for which
// an acknowledgment was lost. Uncertified records stay private.
func (s *Store) Entries() []Entry {
	return s.Lookup(nil)
}

// Lookup retrieves only the requested certified records. A nil selection
// requests all records, whereas an empty selection returns none.
func (s *Store) Lookup(writers []string) []Entry {
	s.mu.Lock()
	var out []Entry
	if writers == nil {
		for _, e := range s.entries {
			if e.Certificate.Writer != "" {
				out = append(out, e)
			}
		}
	} else {
		for _, id := range writers {
			if e := s.entries[id]; e.Certificate.Writer != "" {
				out = append(out, e)
			}
		}
	}
	s.mu.Unlock()
	// Stored bytes are immutable after Handle decodes them.
	for i := range out {
		out[i].Record.Body = slices.Clone(out[i].Record.Body)
		for j, v := range out[i].Certificate.Receipts {
			out[i].Certificate.Receipts[j].Signature = slices.Clone(v.Signature)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Record.Writer < out[j].Record.Writer })
	return out
}

type request struct {
	Ring, Session, Sender, Target string
	Writes                        []Record
	Commits                       []Certificate
	Signature                     []byte
}

type response struct {
	Receipts     []Receipt
	Confirmation []byte
}

func canonical(raw []byte, v any) bool {
	if len(raw) > maxWireBytes || json.Unmarshal(raw, v) != nil {
		return false
	}
	encoded, err := json.Marshal(v)
	return err == nil && bytes.Equal(encoded, raw)
}

var errInvalid = errors.New("codex: invalid replication request")

// Handle authenticates the gateway and signed request before checking
// authorship or altering local state. peerID is the transport peer's key ID.
func (s *Store) Handle(peerID string, raw []byte) ([]byte, error) {
	key, ok := s.ring.keys[peerID]
	var req request
	if !ok || !canonical(raw, &req) || req.Ring != s.ring.digest || req.Session != s.session || req.Sender != peerID || req.Target != s.id ||
		(req.Writes == nil) == (req.Commits == nil) || len(req.Writes)+len(req.Commits) == 0 || len(req.Writes)+len(req.Commits) > maxBatch {
		return nil, errInvalid
	}
	sig := req.Signature
	req.Signature = nil
	if err := nex.Verify(key, protocol+"/request", req, sig); err != nil {
		return nil, err
	}

	seen := make(map[string]bool)
	check := func(writer string) bool {
		owners := s.ring.Owners(s.session, writer)
		if seen[writer] || !slices.Contains(owners[:], s.id) {
			return false
		}
		seen[writer] = true
		return true
	}
	for _, v := range req.Writes {
		if !check(v.Writer) {
			return nil, errInvalid
		}
		if err := s.checkRecord(v); err != nil {
			return nil, err
		}
	}
	for _, c := range req.Commits {
		if !s.allowed(c.Writer) || !check(c.Writer) {
			return nil, errInvalid
		}
		if err := s.ring.verifyCertificate(s.session, c); err != nil {
			return nil, err
		}
	}
	if err := s.install(req); err != nil {
		return nil, err
	}

	var resp response
	for _, v := range req.Writes {
		msg := statement{s.ring.digest, s.session, v.Writer, v.digest(), s.id}
		resp.Receipts = append(resp.Receipts, Receipt{s.id, nex.Sign(s.key, protocol+"/receipt", msg)})
	}
	if req.Commits != nil {
		resp.Confirmation = nex.Sign(s.key, protocol+"/installed", req)
	}
	return json.Marshal(resp)
}

// Check and install the entire batch atomically. A pending record already
// reserves its writer slot, even when no certificate was returned.
func (s *Store) install(req request) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	added := 0
	for _, v := range req.Writes {
		prev, ok := s.entries[v.Writer]
		if !ok {
			added++
			continue
		}
		if !bytes.Equal(prev.Record.Body, v.Body) {
			return errors.New("codex: conflicting writer record")
		}
	}
	if len(s.entries)+added > MaxWriters {
		return errors.New("codex: writer limit")
	}
	for _, c := range req.Commits {
		prev, ok := s.entries[c.Writer]
		if !ok || prev.Record.digest() != c.Digest {
			return errors.New("codex: missing or conflicting record")
		}
	}
	for _, v := range req.Writes {
		if _, ok := s.entries[v.Writer]; !ok {
			s.entries[v.Writer] = Entry{Record: v}
		}
	}
	for _, c := range req.Commits {
		prev := s.entries[c.Writer]
		prev.Certificate = c
		s.entries[c.Writer] = prev
	}
	return nil
}

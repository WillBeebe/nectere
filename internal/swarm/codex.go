package swarm

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

// CodexRequest operates on one local session. Only get can name an
// individual writer. A put always uses the verified caller's identity.
type CodexRequest struct {
	Action  string   `json:"action"`
	Writers []string `json:"writers,omitempty"`
	Session string   `json:"session,omitempty"`
	Writer  string   `json:"writer,omitempty"`
	Value   string   `json:"value,omitempty"`
}

type CodexResponse struct {
	Action      string             `json:"action"`
	Active      bool               `json:"active"`
	Session     string             `json:"session,omitempty"`
	Ring        string             `json:"ring,omitempty"`
	Writers     []string           `json:"writers,omitempty"`
	Records     int                `json:"records"`
	Replicas    int                `json:"replicas"`
	Quorum      int                `json:"quorum"`
	Partitions  int                `json:"partitions"`
	Writer      string             `json:"writer,omitempty"`
	Value       string             `json:"value,omitempty"`
	Certificate *codex.Certificate `json:"certificate,omitempty"`
}

const codexValueDomain = "nectere/codex/value/v1"
const MaxCodexValueBytes = 8192

func (r CodexRequest) validate() error {
	if r.Action != "get" && r.Writer != "" {
		return errors.New("codex: writer is only valid for get")
	}
	if r.Action == "get" && r.Writer == "" {
		return errors.New("codex: get requires a writer")
	}
	if r.Action != "open" && r.Writers != nil {
		return errors.New("codex: writers is only valid for open")
	}
	if r.Action == "open" && r.Session != "" {
		return errors.New("codex: open creates a fresh session")
	}
	if r.Action != "put" && r.Value != "" {
		return errors.New("codex: value is only valid for put")
	}
	return nil
}

type codexValue struct {
	Value     []byte
	Signature []byte
}
type codexSession struct {
	db      *codex.Memory
	id      string
	writers map[string]string // member name to pinned public ID
	pins    map[string]nex.Public
	names   []string
	stored  map[string]bool
}

func (s *codexSession) verify(record codex.Record) error {
	pub, ok := s.pins[record.Writer]
	var body codexValue
	if !ok || json.Unmarshal(record.Body, &body) != nil || len(body.Value) == 0 || len(body.Value) > MaxCodexValueBytes || !utf8.Valid(body.Value) {
		return errors.New("codex: invalid signed value")
	}
	raw, err := json.Marshal(body)
	if err != nil || !bytes.Equal(raw, record.Body) {
		return errors.New("codex: noncanonical value")
	}
	return nex.Verify(pub, codexValueDomain, [3]string{s.id, record.Writer, string(body.Value)}, body.Signature)
}

func (ls *liveSwarm) closeCodexLocked() {
	if ls.codex != nil {
		ls.codex.db.Close()
		ls.codex = nil
	}
}

func (ls *liveSwarm) openCodexLocked(names []string) error {
	if ls.codex != nil {
		return errors.New("codex: session already open")
	}
	if len(names) == 0 || len(names) > codex.MaxWriters {
		return errors.New("codex: specify a nonempty writer roster")
	}
	s := &codexSession{names: slices.Clone(names), writers: map[string]string{}, pins: map[string]nex.Public{}, stored: map[string]bool{}}
	slices.Sort(s.names)
	ids := make([]string, 0, len(names))
	signers := make(map[string]bool)
	for _, name := range s.names {
		mem := ls.aggregate.Member(name)
		if mem == nil || mem.Name != name || mem.State == MemberStateKilled || mem.Transport == TransportComlink {
			return fmt.Errorf("codex: %q is not an active local member", name)
		}
		pub, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok || pub.ID() != mem.PublicID || signers[string(pub.Signing)] {
			return errors.New("codex: missing or duplicate writer key")
		}
		signers[string(pub.Signing)] = true
		s.writers[name] = mem.PublicID
		s.pins[mem.PublicID] = pub
		ids = append(ids, mem.PublicID)
	}
	db, err := codex.NewMemory()
	if err != nil {
		return err
	}
	s.db = db
	s.id = nex.Hash(struct {
		Domain, Swarm, Nonce, Ring string
		Writers                    map[string]string
	}{
		codexValueDomain, ls.swarmID, rand.Text(), db.Ring().Digest(), s.writers,
	})
	if err = db.Bind(s.id, ids, s.verify); err != nil {
		return err
	}
	ls.codex = s
	return nil
}

// Codex manages one local, volatile database per live swarm. Only the
// coordinator and the explicitly enrolled members may read its contents.
func (m *Manager) Codex(ctx context.Context, swarmID, callerConvID string, req CodexRequest) (*CodexResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(caller)
	if m.closing.Load() || !ls.active.Load() || mem == nil || mem.ConversationID != callerConvID || mem.State == MemberStateKilled || mem.Transport == TransportComlink {
		return nil, errors.New("codex: active local membership required")
	}
	coord := mem.Role == RoleCoordinator && ls.aggregate.CoordinatorConvID() == callerConvID
	if (req.Action == "open" || req.Action == "close") && !coord {
		return nil, errors.New("codex: coordinator required")
	}
	if err := req.validate(); err != nil {
		return nil, err
	}
	res := &CodexResponse{Action: req.Action, Replicas: codex.Replicas, Quorum: codex.Quorum, Partitions: codex.Partitions}
	if req.Action == "open" {
		if err = ls.openCodexLocked(req.Writers); err != nil {
			return nil, err
		}
	}
	s := ls.codex
	if s == nil {
		if req.Action == "status" {
			return res, nil
		}
		return nil, errors.New("codex: no open session")
	}
	enrolled := s.writers[caller] != "" && s.writers[caller] == mem.PublicID
	if !coord && !enrolled {
		return nil, errors.New("codex: caller is not a participant")
	}
	if req.Action != "open" && (req.Action != "status" || req.Session != "") && req.Session != s.id {
		return nil, errors.New("codex: current session required")
	}
	res.Session, res.Ring, res.Active = s.id, s.db.Ring().Digest(), true
	switch req.Action {
	case "open", "status":
		res.Writers = slices.Clone(s.names)
	case "close":
		ls.closeCodexLocked()
		res.Active = false
	case "put":
		if !enrolled {
			return nil, errors.New("codex: enrolled writer required")
		}
		if len(req.Value) == 0 || len(req.Value) > MaxCodexValueBytes || !utf8.ValidString(req.Value) {
			return nil, errors.New("codex: value must be 1–8192 UTF-8 bytes")
		}
		key, pub, ok, err := ls.vault.Identity(caller)
		if err != nil || !ok || pub.ID() != mem.PublicID {
			return nil, errors.New("codex: writer key changed")
		}
		sig := nex.Sign(key, codexValueDomain, [3]string{s.id, mem.PublicID, req.Value})
		body, err := json.Marshal(codexValue{[]byte(req.Value), sig})
		if err != nil {
			return nil, err
		}
		entry, err := s.db.Put(ctx, codex.Record{Writer: mem.PublicID, Body: body})
		if err != nil {
			return nil, err
		}
		s.stored[caller] = true
		res.Writer, res.Certificate = caller, &entry.Certificate
	case "get":
		entry, err := s.db.Get(s.writers[req.Writer])
		if err != nil {
			return nil, err
		}
		var body codexValue
		if err = json.Unmarshal(entry.Record.Body, &body); err != nil {
			return nil, err
		}
		res.Writer, res.Value, res.Certificate = req.Writer, string(body.Value), &entry.Certificate
	default:
		return nil, errors.New("codex: unknown action")
	}
	res.Records = len(s.stored)
	return res, nil
}

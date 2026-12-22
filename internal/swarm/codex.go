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

	"github.com/WillBeebe/nectere/v2/codex"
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
	db      *codexLocalDB
	id      string
	writers map[string]string // member name to pinned public ID
	pins    map[string]nex.Public
	names   []string
	stored  map[string]bool
	busy    bool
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
	s := ls.codex
	ls.codex = nil
	cleanupCodexSyncState(ls)
	// If a put is in flight outside ls.mu, let that returning operation close
	// the DB once finished so replica keys are never zeroed mid-persist.
	if s != nil && !s.busy {
		_ = s.db.Close()
	}
	// An ended swarm keeps nothing on disk. A daemon that is only stopping
	// leaves an active swarm's encrypted session in place for recovery.
	if !ls.active.Load() && ls.dir != "" {
		removeCodexSessionFile(ls.swarmID, ls.dir)
	}
}

func (ls *liveSwarm) buildCodexSessionLocked(names []string) (*codexSession, error) {
	if ls.codex != nil {
		return nil, errors.New("codex: session already open")
	}
	if len(names) == 0 || len(names) > codex.MaxWriters {
		return nil, errors.New("codex: specify a nonempty writer roster")
	}
	s := &codexSession{names: slices.Clone(names), writers: map[string]string{}, pins: map[string]nex.Public{}, stored: map[string]bool{}}
	slices.Sort(s.names)
	ids := make([]string, 0, len(names))
	signers := make(map[string]bool)
	for _, name := range s.names {
		mem := ls.aggregate.Member(name)
		if mem == nil || mem.Name != name || mem.State == MemberStateKilled || mem.Transport == TransportComlink {
			return nil, fmt.Errorf("codex: %q is not an active local member", name)
		}
		pub, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok || pub.ID() != mem.PublicID || signers[string(pub.Signing)] {
			return nil, errors.New("codex: missing or duplicate writer key")
		}
		signers[string(pub.Signing)] = true
		s.writers[name] = mem.PublicID
		s.pins[mem.PublicID] = pub
		ids = append(ids, mem.PublicID)
	}
	db, err := newCodexLocalDB(nil)
	if err != nil {
		return nil, err
	}
	s.db = db
	s.id = nex.Hash(struct {
		Domain, Swarm, Nonce, Ring string
		Writers                    map[string]string
	}{
		codexValueDomain, ls.swarmID, rand.Text(), db.Ring().Digest(), s.writers,
	})
	if err = db.Bind(s.id, ids, s.verify); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// Codex manages one local, restart-durable database per live swarm. Only the
// coordinator and the explicitly enrolled members may read its contents.
func (m *Manager) Codex(ctx context.Context, swarmID, callerConvID string, req CodexRequest) (*CodexResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	syncSt := codexSyncFor(ls)
	syncSt.mu.Lock()
	defer syncSt.mu.Unlock()
	if err := m.syncCodexSessionLocked(ctx, ls, syncSt); err != nil {
		return nil, err
	}

	ls.mu.Lock()
	mem := ls.aggregate.Member(caller)
	if m.closing.Load() || !ls.active.Load() || mem == nil || mem.ConversationID != callerConvID || mem.State == MemberStateKilled || mem.Transport == TransportComlink {
		ls.mu.Unlock()
		return nil, errors.New("codex: active local membership required")
	}
	coord := mem.Role == RoleCoordinator && ls.aggregate.CoordinatorConvID() == callerConvID
	if (req.Action == "open" || req.Action == "close") && !coord {
		ls.mu.Unlock()
		return nil, errors.New("codex: coordinator required")
	}
	if err := req.validate(); err != nil {
		ls.mu.Unlock()
		return nil, err
	}
	res := &CodexResponse{Action: req.Action, Replicas: codex.Replicas, Quorum: codex.Quorum, Partitions: codex.Partitions}
	if req.Action == "open" {
		cand, err := ls.buildCodexSessionLocked(req.Writers)
		if err != nil {
			ls.mu.Unlock()
			return nil, err
		}
		snap, err := cand.exportPersisted(ls.swarmID)
		if err != nil {
			ls.mu.Unlock()
			_ = cand.db.Close()
			return nil, err
		}
		ls.mu.Unlock()
		if err := m.persistCodexSnapshot(ls, snap); err != nil {
			_ = cand.db.Close()
			if !ls.active.Load() {
				removeCodexSessionFile(ls.swarmID, ls.dir)
			}
			return nil, err
		}
		ls.mu.Lock()
		if m.closing.Load() || !ls.active.Load() || ls.codex != nil {
			shouldRemove := !ls.active.Load() || ls.codex == nil
			ls.mu.Unlock()
			_ = cand.db.Close()
			if shouldRemove {
				removeCodexSessionFile(ls.swarmID, ls.dir)
			}
			return nil, errors.New("codex: swarm closed or session already open")
		}
		ls.codex = cand
		res.Session, res.Ring, res.Active, res.Writers = cand.id, cand.db.Ring().Digest(), true, slices.Clone(cand.names)
		ls.mu.Unlock()
		return res, nil
	}
	s := ls.codex
	if s == nil {
		ls.mu.Unlock()
		if req.Action == "status" {
			return res, nil
		}
		return nil, errors.New("codex: no open session")
	}
	enrolled := s.writers[caller] != "" && s.writers[caller] == mem.PublicID
	if !coord && !enrolled {
		ls.mu.Unlock()
		return nil, errors.New("codex: caller is not a participant")
	}
	if req.Action != "open" && (req.Action != "status" || req.Session != "") && req.Session != s.id {
		ls.mu.Unlock()
		return nil, errors.New("codex: current session required")
	}
	res.Session, res.Ring, res.Active = s.id, s.db.Ring().Digest(), true
	switch req.Action {
	case "status":
		res.Writers = slices.Clone(s.names)
		res.Records = len(s.stored)
		ls.mu.Unlock()
	case "close":
		old := ls.codex
		ls.codex = nil
		res.Active = false
		ls.mu.Unlock()
		if old != nil {
			_ = old.db.Close()
		}
		removeCodexSessionFile(ls.swarmID, ls.dir)
	case "put":
		if !enrolled {
			ls.mu.Unlock()
			return nil, errors.New("codex: enrolled writer required")
		}
		if len(req.Value) == 0 || len(req.Value) > MaxCodexValueBytes || !utf8.ValidString(req.Value) {
			ls.mu.Unlock()
			return nil, errors.New("codex: value must be 1–8192 UTF-8 bytes")
		}
		key, pub, ok, err := ls.vault.Identity(caller)
		if err != nil || !ok || pub.ID() != mem.PublicID {
			ls.mu.Unlock()
			return nil, errors.New("codex: writer key changed")
		}
		sig := nex.Sign(key, codexValueDomain, [3]string{s.id, mem.PublicID, req.Value})
		body, err := json.Marshal(codexValue{[]byte(req.Value), sig})
		if err != nil {
			ls.mu.Unlock()
			return nil, err
		}
		rec := codex.Record{Writer: mem.PublicID, Body: body}
		s.busy = true
		ls.mu.Unlock()

		entry, newlyAdded, keys, recs, opErr := s.db.PutAndExport(ctx, rec)
		if opErr == nil && newlyAdded {
			var snap persistedCodexSession
			snap, opErr = s.buildPersisted(ls.swarmID, keys, recs)
			if opErr == nil {
				opErr = m.persistCodexSnapshot(ls, snap)
			}
			if opErr != nil {
				s.db.RollbackWriter(rec.Writer)
			}
		}
		ls.mu.Lock()
		s.busy = false
		detached := ls.codex != s
		ended := !ls.active.Load()
		closing := m.closing.Load()
		if opErr != nil || closing || ended || detached {
			ls.mu.Unlock()
			if detached {
				_ = s.db.Close()
			}
			if ended {
				removeCodexSessionFile(ls.swarmID, ls.dir)
			}
			if opErr != nil {
				return nil, opErr
			}
			return nil, errors.New("codex: session closed during write")
		}
		s.stored[caller] = true
		res.Writer, res.Certificate, res.Records = caller, &entry.Certificate, len(s.stored)
		ls.mu.Unlock()
	case "get":
		entry, err := s.db.Get(s.writers[req.Writer])
		if err != nil {
			ls.mu.Unlock()
			return nil, err
		}
		var body codexValue
		if err = json.Unmarshal(entry.Record.Body, &body); err != nil {
			ls.mu.Unlock()
			return nil, err
		}
		res.Writer, res.Value, res.Certificate = req.Writer, string(body.Value), &entry.Certificate
		res.Records = len(s.stored)
		ls.mu.Unlock()
	default:
		ls.mu.Unlock()
		return nil, errors.New("codex: unknown action")
	}
	return res, nil
}

package continuity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/bridge"
)

const factDigestDomain = "continuity.fact.v1\x00"
const stateDigestDomain = "continuity.state.v1\x00"

var (
	roomNameRe = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	noteIDRe   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$`)
)

// SeedFact defines an initial fact committed during cluster bootstrap.
type SeedFact struct {
	ID   string `json:"id"`
	Room string `json:"room"`
	Text string `json:"text"`
}

// Fact represents a committed, non-withdrawn fact stored in Memoria.
type Fact struct {
	ID              string    `json:"id"`
	Room            string    `json:"room"`
	Text            string    `json:"text"`
	Version         uint64    `json:"version"`
	CommittedLogSeq uint64    `json:"committed_log_seq"`
	CommittedGen    uint64    `json:"committed_gen"`
	CommittedEpoch  uint64    `json:"committed_epoch"`
	CommittedAt     time.Time `json:"committed_at"`
	Digest          string    `json:"digest"`
}

// WithdrawalTombstone records a permanent, non-resurrectable retraction of a fact.
type WithdrawalTombstone struct {
	FactID          string    `json:"fact_id"`
	Room            string    `json:"room"`
	WithdrawnLogSeq uint64    `json:"withdrawn_log_seq"`
	WithdrawnGen    uint64    `json:"withdrawn_gen"`
	WithdrawnEpoch  uint64    `json:"withdrawn_epoch"`
	WithdrawnAt     time.Time `json:"withdrawn_at"`
	Reason          string    `json:"reason"`
}

// CommitRecord records a single linearizable write, withdrawal, or rollback.
type CommitRecord struct {
	LogSeq         uint64    `json:"log_seq"`
	Kind           string    `json:"kind"` // "commit", "withdraw", "rollback"
	Epoch          uint64    `json:"epoch"`
	Generation     uint64    `json:"generation"`
	OwnerID        string    `json:"owner_id"`
	NectereCoordID string    `json:"nectere_coord_id"`
	FactID         string    `json:"fact_id,omitempty"`
	Room           string    `json:"room,omitempty"`
	TargetSeq      uint64    `json:"target_seq,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	AdmittedAt     time.Time `json:"admitted_at"`
	CommittedAt    time.Time `json:"committed_at"`
	StateDigest    string    `json:"state_digest"`
}

// Checkpoint captures the committed fact state at a point in LogSeq.
type Checkpoint struct {
	CheckpointID     string    `json:"checkpoint_id"`
	LogSeq           uint64    `json:"log_seq"`
	CreatedGen       uint64    `json:"created_gen"`
	CreatedEpoch     uint64    `json:"created_epoch"`
	CreatedAt        time.Time `json:"created_at"`
	ActiveFactIDs    []string  `json:"active_fact_ids"`
	WithdrawnFactIDs []string  `json:"withdrawn_fact_ids"`
	StateDigest      string    `json:"state_digest"`
}

// StoreSnapshot is a consistent deep-copied view of FactStore state.
type StoreSnapshot struct {
	LogSeq      uint64                `json:"log_seq"`
	StateDigest string                `json:"state_digest"`
	Active      []Fact                `json:"active"`
	Withdrawn   []WithdrawalTombstone `json:"withdrawn"`
}

type timelineEntry struct {
	logSeq uint64
	kind   string // "commit", "withdraw", "rollback"
	fact   Fact
	factID string
}

// FactStore is the authoritative linearizable Memoria state store maintaining
// committed facts, permanent withdrawal tombstones, checkpoints, and commit log.
type FactStore struct {
	mu          sync.RWMutex
	logSeq      uint64
	active      map[string]Fact
	withdrawn   map[string]WithdrawalTombstone
	knownRoom   map[string]string
	commits     []CommitRecord
	timeline    []timelineEntry
	checkpoints map[string]Checkpoint
	stateDigest string
}

// NewFactStore initializes an empty FactStore.
func NewFactStore() *FactStore {
	s := &FactStore{
		active:      make(map[string]Fact),
		withdrawn:   make(map[string]WithdrawalTombstone),
		knownRoom:   make(map[string]string),
		checkpoints: make(map[string]Checkpoint),
	}
	s.stateDigest = computeStateDigestLocked(s.active, s.withdrawn)
	return s
}

func validateFactFields(factID, room, text string) error {
	if !noteIDRe.MatchString(factID) {
		return fmt.Errorf("%w: invalid fact id %q", ErrInvalidConfig, factID)
	}
	if !roomNameRe.MatchString(room) {
		return fmt.Errorf("%w: invalid room name %q", ErrInvalidConfig, room)
	}
	if len(text) > (64<<10) || !utf8.ValidString(text) || strings.TrimSpace(text) == "" {
		return fmt.Errorf("%w: invalid fact text", ErrInvalidConfig)
	}
	return nil
}

// Commit stores or updates a fact, failing closed if the fact ID was previously withdrawn.
func (s *FactStore) Commit(factID, room, text, ownerID, nectereID string, gen, epoch uint64, admittedAt, committedAt time.Time) (CommitRecord, error) {
	if err := validateFactFields(factID, room, text); err != nil {
		return CommitRecord{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, gone := s.withdrawn[factID]; gone {
		return CommitRecord{}, fmt.Errorf("%w: %s cannot be resurrected", ErrFactWithdrawn, factID)
	}
	if prevRoom, ok := s.knownRoom[factID]; ok && prevRoom != room {
		return CommitRecord{}, fmt.Errorf("%w: fact %q bound to room %q, cannot move to %q", ErrInvalidConfig, factID, prevRoom, room)
	}

	var nextVer uint64 = 1
	if prev, ok := s.active[factID]; ok {
		nextVer = prev.Version + 1
	}

	s.logSeq++
	f := Fact{
		ID:              factID,
		Room:            room,
		Text:            text,
		Version:         nextVer,
		CommittedLogSeq: s.logSeq,
		CommittedGen:    gen,
		CommittedEpoch:  epoch,
		CommittedAt:     committedAt.UTC(),
		Digest:          computeFactDigest(factID, room, text, nextVer),
	}
	s.active[factID] = f
	s.knownRoom[factID] = room
	s.timeline = append(s.timeline, timelineEntry{
		logSeq: s.logSeq,
		kind:   "commit",
		fact:   f,
		factID: factID,
	})
	s.stateDigest = computeStateDigestLocked(s.active, s.withdrawn)

	rec := CommitRecord{
		LogSeq:         s.logSeq,
		Kind:           "commit",
		Epoch:          epoch,
		Generation:     gen,
		OwnerID:        ownerID,
		NectereCoordID: nectereID,
		FactID:         factID,
		Room:           room,
		AdmittedAt:     admittedAt.UTC(),
		CommittedAt:    committedAt.UTC(),
		StateDigest:    s.stateDigest,
	}
	s.commits = append(s.commits, rec)
	return rec, nil
}

// Withdraw permanently retracts factID so no future generation, rollback, or
// cold reader can ever observe or resurrect it.
func (s *FactStore) Withdraw(factID, reason, ownerID, nectereID string, gen, epoch uint64, admittedAt, committedAt time.Time) (CommitRecord, error) {
	if !noteIDRe.MatchString(factID) {
		return CommitRecord{}, fmt.Errorf("%w: invalid fact id %q", ErrInvalidConfig, factID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, gone := s.withdrawn[factID]; gone {
		return CommitRecord{}, fmt.Errorf("%w: %s already withdrawn", ErrFactWithdrawn, factID)
	}
	f, ok := s.active[factID]
	if !ok {
		return CommitRecord{}, fmt.Errorf("%w: %s", ErrFactNotFound, factID)
	}

	s.logSeq++
	delete(s.active, factID)
	s.withdrawn[factID] = WithdrawalTombstone{
		FactID:          factID,
		Room:            f.Room,
		WithdrawnLogSeq: s.logSeq,
		WithdrawnGen:    gen,
		WithdrawnEpoch:  epoch,
		WithdrawnAt:     committedAt.UTC(),
		Reason:          reason,
	}
	s.timeline = append(s.timeline, timelineEntry{
		logSeq: s.logSeq,
		kind:   "withdraw",
		factID: factID,
	})
	s.stateDigest = computeStateDigestLocked(s.active, s.withdrawn)

	rec := CommitRecord{
		LogSeq:         s.logSeq,
		Kind:           "withdraw",
		Epoch:          epoch,
		Generation:     gen,
		OwnerID:        ownerID,
		NectereCoordID: nectereID,
		FactID:         factID,
		Room:           f.Room,
		Reason:         reason,
		AdmittedAt:     admittedAt.UTC(),
		CommittedAt:    committedAt.UTC(),
		StateDigest:    s.stateDigest,
	}
	s.commits = append(s.commits, rec)
	return rec, nil
}

// CreateCheckpoint records a named checkpoint at the current LogSeq.
func (s *FactStore) CreateCheckpoint(checkpointID string, gen, epoch uint64, now time.Time) (Checkpoint, error) {
	if strings.TrimSpace(checkpointID) == "" {
		return Checkpoint{}, fmt.Errorf("%w: empty checkpoint id", ErrInvalidConfig)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.checkpoints[checkpointID]; exists {
		return Checkpoint{}, fmt.Errorf("%w: duplicate checkpoint %q", ErrInvalidConfig, checkpointID)
	}
	cp := Checkpoint{
		CheckpointID:     checkpointID,
		LogSeq:           s.logSeq,
		CreatedGen:       gen,
		CreatedEpoch:     epoch,
		CreatedAt:        now.UTC(),
		ActiveFactIDs:    sortedFactIDs(s.active),
		WithdrawnFactIDs: sortedTombstoneIDs(s.withdrawn),
		StateDigest:      s.stateDigest,
	}
	s.checkpoints[checkpointID] = cp
	return cp, nil
}

// RollbackTo reverts committed facts after targetSeq while preserving all
// permanent withdrawal tombstones and keeping LogSeq, Epoch, and Generation monotonic.
func (s *FactStore) RollbackTo(targetSeq uint64, reason, ownerID, nectereID string, gen, epoch uint64, admittedAt, committedAt time.Time) (CommitRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if targetSeq > s.logSeq {
		return CommitRecord{}, fmt.Errorf("%w: target seq %d > current %d", ErrRollbackInvalid, targetSeq, s.logSeq)
	}

	// Keep active timeline entries <= targetSeq and replay them, then strip
	// any permanent withdrawal tombstones so retracted facts can never return.
	cut := 0
	for cut < len(s.timeline) && s.timeline[cut].logSeq <= targetSeq {
		cut++
	}
	kept := slices.Clone(s.timeline[:cut])

	rebuilt := make(map[string]Fact)
	for _, entry := range kept {
		switch entry.kind {
		case "commit":
			if _, gone := s.withdrawn[entry.factID]; !gone {
				rebuilt[entry.factID] = entry.fact
			}
		case "withdraw":
			delete(rebuilt, entry.factID)
		}
	}
	for goneID := range s.withdrawn {
		delete(rebuilt, goneID)
	}

	s.logSeq++
	s.active = rebuilt
	s.timeline = append(kept, timelineEntry{
		logSeq: s.logSeq,
		kind:   "rollback",
	})
	s.stateDigest = computeStateDigestLocked(s.active, s.withdrawn)

	rec := CommitRecord{
		LogSeq:         s.logSeq,
		Kind:           "rollback",
		Epoch:          epoch,
		Generation:     gen,
		OwnerID:        ownerID,
		NectereCoordID: nectereID,
		TargetSeq:      targetSeq,
		Reason:         reason,
		AdmittedAt:     admittedAt.UTC(),
		CommittedAt:    committedAt.UTC(),
		StateDigest:    s.stateDigest,
	}
	s.commits = append(s.commits, rec)
	return rec, nil
}

// LogSeq returns the current monotonic commit log sequence.
func (s *FactStore) LogSeq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.logSeq
}

// StateDigest returns the deterministic SHA-256 commitment over active facts and tombstones.
func (s *FactStore) StateDigest() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stateDigest
}

// Snapshot returns a consistent deep copy of current active facts and permanent tombstones.
func (s *FactStore) Snapshot() StoreSnapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshotLocked()
}

func (s *FactStore) snapshotLocked() StoreSnapshot {
	active := make([]Fact, 0, len(s.active))
	for _, f := range s.active {
		active = append(active, f)
	}
	slices.SortFunc(active, func(a, b Fact) int { return strings.Compare(a.ID, b.ID) })

	withdrawn := make([]WithdrawalTombstone, 0, len(s.withdrawn))
	for _, w := range s.withdrawn {
		withdrawn = append(withdrawn, w)
	}
	slices.SortFunc(withdrawn, func(a, b WithdrawalTombstone) int { return strings.Compare(a.FactID, b.FactID) })

	return StoreSnapshot{
		LogSeq:      s.logSeq,
		StateDigest: s.stateDigest,
		Active:      active,
		Withdrawn:   withdrawn,
	}
}

// CommitLog returns a copy of all linearizable commit/withdraw/rollback records.
func (s *FactStore) CommitLog() []CommitRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.commits)
}

// IsWithdrawn reports whether factID has a permanent withdrawal tombstone.
func (s *FactStore) IsWithdrawn(factID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.withdrawn[factID]
	return ok
}

// BuildGrant builds a cogitamus/memread.Grant over active non-withdrawn facts.
// Returns (Grant, false) if zero active facts remain.
func (s *FactStore) BuildGrant(scope string, version uint64) (memread.Grant, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return buildGrantFromFacts(scope, version, s.active)
}

// BuildGrantFromSnapshot builds a memread.Grant from a StoreSnapshot.
func BuildGrantFromSnapshot(scope string, version uint64, snap StoreSnapshot) (memread.Grant, bool) {
	m := make(map[string]Fact, len(snap.Active))
	withdrawn := make(map[string]bool, len(snap.Withdrawn))
	for _, w := range snap.Withdrawn {
		withdrawn[w.FactID] = true
	}
	for _, f := range snap.Active {
		if !withdrawn[f.ID] {
			m[f.ID] = f
		}
	}
	return buildGrantFromFacts(scope, version, m)
}

func buildGrantFromFacts(scope string, version uint64, active map[string]Fact) (memread.Grant, bool) {
	if !memread.ValidScope(scope) || len(active) == 0 {
		return memread.Grant{}, false
	}
	if version == 0 {
		version = 1
	}
	byRoom := make(map[string][]string)
	for _, f := range active {
		byRoom[f.Room] = append(byRoom[f.Room], f.ID)
	}
	roomNames := make([]string, 0, len(byRoom))
	for name := range byRoom {
		roomNames = append(roomNames, name)
	}
	slices.Sort(roomNames)

	rooms := make([]memread.Room, 0, len(roomNames))
	for _, name := range roomNames {
		ids := byRoom[name]
		slices.Sort(ids)
		rooms = append(rooms, memread.Room{Name: name, IDs: ids})
	}
	return memread.Grant{
		Scope:   scope,
		Version: version,
		Rooms:   rooms,
	}, true
}

// SearchFunc returns a bridge.SearchFunc reading live non-withdrawn facts from s.
func (s *FactStore) SearchFunc() bridge.SearchFunc {
	return func(ctx context.Context, req memread.Request) ([]memread.Hit, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		snap := s.Snapshot()
		return SearchSnapshot(snap)(ctx, req)
	}
}

// SearchSnapshot returns a bridge.SearchFunc bound strictly to snap (never
// returning any fact present in snap.Withdrawn).
func SearchSnapshot(snap StoreSnapshot) bridge.SearchFunc {
	byID := make(map[string]Fact, len(snap.Active))
	withdrawn := make(map[string]bool, len(snap.Withdrawn))
	for _, w := range snap.Withdrawn {
		withdrawn[w.FactID] = true
	}
	for _, f := range snap.Active {
		if !withdrawn[f.ID] {
			byID[f.ID] = f
		}
	}
	return func(ctx context.Context, req memread.Request) ([]memread.Hit, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		qLower := strings.ToLower(strings.TrimSpace(req.Question))
		hits := make([]memread.Hit, 0, len(req.IDs))
		for _, id := range req.IDs {
			if withdrawn[id] {
				continue
			}
			f, ok := byID[id]
			if !ok {
				continue
			}
			if qLower == "all" || qLower == "*" ||
				strings.Contains(strings.ToLower(f.Text), qLower) ||
				strings.Contains(strings.ToLower(f.ID), qLower) {
				hits = append(hits, memread.Hit{ID: f.ID, Text: f.Text})
			}
		}
		if len(hits) > req.Limit {
			hits = hits[:req.Limit]
		}
		if hits == nil {
			hits = []memread.Hit{}
		}
		return hits, nil
	}
}

// VerifyCommitLog validates strict linearizability and single-owner-per-epoch
// invariants across the commit log (zero split-brain writes).
func (s *FactStore) VerifyCommitLog() error {
	s.mu.RLock()
	commits := slices.Clone(s.commits)
	s.mu.RUnlock()

	type ownerTuple struct {
		gen   uint64
		owner string
	}
	epochOwner := make(map[uint64]ownerTuple)
	var prevEpoch uint64
	var prevGen uint64

	for i, rec := range commits {
		wantSeq := uint64(i + 1)
		if rec.LogSeq != wantSeq {
			return fmt.Errorf("%w: commit[%d] log_seq=%d, want %d", ErrSplitBrain, i, rec.LogSeq, wantSeq)
		}
		if rec.Epoch == 0 || rec.Generation == 0 || rec.OwnerID == "" {
			return fmt.Errorf("%w: commit[%d] missing epoch/generation/owner", ErrSplitBrain, i)
		}
		if i > 0 && rec.Epoch < prevEpoch {
			return fmt.Errorf("%w: commit[%d] epoch regressed %d < %d", ErrSplitBrain, i, rec.Epoch, prevEpoch)
		}
		if i > 0 && rec.Generation < prevGen {
			return fmt.Errorf("%w: commit[%d] generation regressed %d < %d", ErrSplitBrain, i, rec.Generation, prevGen)
		}
		cur := ownerTuple{gen: rec.Generation, owner: rec.OwnerID}
		if prev, ok := epochOwner[rec.Epoch]; ok && prev != cur {
			return fmt.Errorf("%w: epoch %d had conflicting owners %+v vs %+v", ErrSplitBrain, rec.Epoch, prev, cur)
		}
		epochOwner[rec.Epoch] = cur
		prevEpoch = rec.Epoch
		prevGen = rec.Generation
	}
	return nil
}

func computeFactDigest(id, room, text string, ver uint64) string {
	var buf bytes.Buffer
	buf.WriteString(factDigestDomain)
	writeStr(&buf, id)
	writeStr(&buf, room)
	writeStr(&buf, text)
	writeU64(&buf, ver)
	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func computeStateDigestLocked(active map[string]Fact, withdrawn map[string]WithdrawalTombstone) string {
	var buf bytes.Buffer
	buf.WriteString(stateDigestDomain)

	activeIDs := sortedFactIDs(active)
	writeU32(&buf, uint32(len(activeIDs)))
	for _, id := range activeIDs {
		f := active[id]
		writeStr(&buf, f.ID)
		writeStr(&buf, f.Room)
		writeStr(&buf, f.Text)
		writeU64(&buf, f.Version)
		writeStr(&buf, f.Digest)
	}

	goneIDs := sortedTombstoneIDs(withdrawn)
	writeU32(&buf, uint32(len(goneIDs)))
	for _, id := range goneIDs {
		w := withdrawn[id]
		writeStr(&buf, w.FactID)
		writeStr(&buf, w.Room)
		writeU64(&buf, w.WithdrawnLogSeq)
		writeStr(&buf, w.Reason)
	}

	sum := sha256.Sum256(buf.Bytes())
	return hex.EncodeToString(sum[:])
}

func sortedFactIDs(m map[string]Fact) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func sortedTombstoneIDs(m map[string]WithdrawalTombstone) []string {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

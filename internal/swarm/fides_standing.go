package swarm

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// StandingPlacementDeltaMin and StandingPlacementDeltaMax bound advisory
	// Fides standing placement deltas strictly to [-150..+150] (soft ranking only;
	// standing deltas never block mesh_only or override hard selectors).
	StandingPlacementDeltaMin int64 = -150
	StandingPlacementDeltaMax int64 = 150

	defaultMaxStandingSeenResults = 4096
)

// StandingDelta describes one verified terminal outcome to apply to LocalStandingStore.
// ResultHash is the idempotency key preventing replay double-counting.
type StandingDelta struct {
	ResultHash       string          `json:"result_hash"`
	TaskID           string          `json:"task_id,omitempty"`
	SwarmID          string          `json:"swarm_id,omitempty"`
	WorkerPubID      string          `json:"worker_pub_id,omitempty"`
	PrincipalID      string          `json:"principal_id,omitempty"`
	ComlinkPeerPubID string          `json:"comlink_peer_pub_id,omitempty"`
	Outcome          nex.TaskOutcome `json:"outcome"`
	Breach           bool            `json:"breach,omitempty"`
	WithDissent      bool            `json:"with_dissent,omitempty"`
	ObservedAt       time.Time       `json:"observed_at,omitempty"`
}

// SubjectStandingSummary aggregates verified terminal outcomes observed locally
// for one WorkerPubID, PrincipalID, or ComlinkPeerPubID.
type SubjectStandingSummary struct {
	SubjectID          string    `json:"subject_id"`
	Accepted           uint64    `json:"accepted"`
	Rejected           uint64    `json:"rejected"`
	Breached           uint64    `json:"breached"`
	Incomplete         uint64    `json:"incomplete"`
	WithDissent        uint64    `json:"with_dissent"`
	RecentRejectStreak int       `json:"recent_reject_streak"`
	RecentAcceptStreak int       `json:"recent_accept_streak"`
	LastResultHash     string    `json:"last_result_hash,omitempty"`
	UpdatedAt          time.Time `json:"updated_at,omitempty"`
}

// StandingWitnessFloor describes monotonic witness scrutiny escalation derived
// from LocalStandingStore. It can raise MinWitnessCount and require block_fast
// dissent handling, but never weakens baseline swarm or guided-review policy.
type StandingWitnessFloor struct {
	MinWitnessCount  int    `json:"min_witness_count"`
	RequireBlockFast bool   `json:"require_block_fast"`
	Reason           string `json:"reason,omitempty"`
}

// LocalStandingStore maintains a bounded, process-local, idempotent standing index
// updated automatically on verified Nexum terminal settlements.
type LocalStandingStore struct {
	mu           sync.RWMutex
	subjects     map[string]*SubjectStandingSummary
	seenResults  map[string]struct{}
	seenOrder    []string
	maxSeen      int
	principalMap map[string]string // workerPubID -> principalID
	peerMap      map[string]string // workerPubID -> comlinkPeerPubID
}

// NewLocalStandingStore constructs an empty LocalStandingStore with bounded
// resultHash deduplication history.
func NewLocalStandingStore() *LocalStandingStore {
	return newLocalStandingStoreWithCap(defaultMaxStandingSeenResults)
}

func newLocalStandingStoreWithCap(maxSeen int) *LocalStandingStore {
	if maxSeen <= 0 {
		maxSeen = defaultMaxStandingSeenResults
	}
	return &LocalStandingStore{
		subjects:     make(map[string]*SubjectStandingSummary),
		seenResults:  make(map[string]struct{}),
		maxSeen:      maxSeen,
		principalMap: make(map[string]string),
		peerMap:      make(map[string]string),
	}
}

// BindPrincipal associates a worker public ID with a durable principal ID so
// subsequent handoffs recorded for workerPubID also update principalID standing.
func (s *LocalStandingStore) BindPrincipal(workerPubID, principalID string) {
	if s == nil {
		return
	}
	w := strings.TrimSpace(workerPubID)
	p := strings.TrimSpace(principalID)
	if w == "" || p == "" || w == p {
		return
	}
	s.mu.Lock()
	s.principalMap[w] = p
	s.mu.Unlock()
}

// BindComlinkPeer associates a worker public ID with its remote Comlink peer ID
// so subsequent verified handoffs indexed for workerPubID also update peer standing
// and feed PeerStandingDeltas automatically.
func (s *LocalStandingStore) BindComlinkPeer(workerPubID, comlinkPeerPubID string) {
	if s == nil {
		return
	}
	w := strings.TrimSpace(workerPubID)
	peer := strings.TrimSpace(comlinkPeerPubID)
	if w == "" || peer == "" || w == peer {
		return
	}
	s.mu.Lock()
	s.peerMap[w] = peer
	s.mu.Unlock()
}

// RecordDelta applies one verified terminal outcome to all non-empty subject keys
// (WorkerPubID, PrincipalID, ComlinkPeerPubID), deduplicated by ResultHash so
// settlement/recovery replays never double-count into counters or RecentRejectStreak.
// Returns true iff the delta was newly applied.
func (s *LocalStandingStore) RecordDelta(delta StandingDelta) bool {
	if s == nil {
		return false
	}
	resHash := strings.TrimSpace(delta.ResultHash)
	if resHash == "" {
		return false
	}
	switch delta.Outcome {
	case nex.TaskAccepted, nex.TaskRejected, nex.TaskIncomplete:
	default:
		return false
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, dup := s.seenResults[resHash]; dup {
		return false
	}

	keys := s.collectSubjectKeysLocked(delta.WorkerPubID, delta.PrincipalID, delta.ComlinkPeerPubID)
	if len(keys) == 0 {
		return false
	}

	// Commit point: mark resultHash seen and update all associated subject summaries
	// atomically under s.mu so readers observe either the complete pre-state or post-state.
	s.markSeenLocked(resHash)
	obsAt := delta.ObservedAt
	if obsAt.IsZero() {
		obsAt = time.Now().UTC()
	}

	for _, key := range keys {
		sum := s.subjects[key]
		if sum == nil {
			sum = &SubjectStandingSummary{SubjectID: key}
			s.subjects[key] = sum
		}
		switch delta.Outcome {
		case nex.TaskAccepted:
			sum.Accepted++
			sum.RecentAcceptStreak++
			sum.RecentRejectStreak = 0
		case nex.TaskRejected:
			sum.Rejected++
			if delta.Breach {
				sum.Breached++
			}
			sum.RecentRejectStreak++
			sum.RecentAcceptStreak = 0
		case nex.TaskIncomplete:
			sum.Incomplete++
			sum.RecentAcceptStreak = 0
		}
		if delta.WithDissent {
			sum.WithDissent++
		}
		sum.LastResultHash = resHash
		sum.UpdatedAt = obsAt
	}
	return true
}

func (s *LocalStandingStore) collectSubjectKeysLocked(workerPubID, principalID, comlinkPeerPubID string) []string {
	var keys []string
	add := func(raw string) {
		k := strings.TrimSpace(raw)
		if k == "" || slices.Contains(keys, k) {
			return
		}
		keys = append(keys, k)
	}
	w := strings.TrimSpace(workerPubID)
	add(w)
	add(principalID)
	if w != "" {
		if bound, ok := s.principalMap[w]; ok {
			add(bound)
		}
		if boundPeer, ok := s.peerMap[w]; ok {
			add(boundPeer)
		}
	}
	add(comlinkPeerPubID)
	return keys
}

func (s *LocalStandingStore) markSeenLocked(resHash string) {
	if s.maxSeen > 0 && len(s.seenOrder) >= s.maxSeen {
		evict := s.seenOrder[0]
		s.seenOrder[0] = ""
		s.seenOrder = s.seenOrder[1:]
		delete(s.seenResults, evict)
	}
	s.seenResults[resHash] = struct{}{}
	s.seenOrder = append(s.seenOrder, resHash)
}

// RecordVerifiedHandoff cryptographically verifies h against (taskID, resultHash)
// via fides.ObserveVerifiedHandoff before recording its standing delta. Any
// verification failure leaves store state unchanged.
func (s *LocalStandingStore) RecordVerifiedHandoff(swarmID string, h nex.TaskHandoffV3, resultHash, principalID, comlinkPeerPubID string) (bool, error) {
	if s == nil {
		return false, errors.New("standing store is nil")
	}
	obs, err := fides.ObserveVerifiedHandoff(h, fides.HandoffPin{
		TaskID:     h.Claim.TaskID,
		ResultHash: strings.TrimSpace(resultHash),
	})
	if err != nil {
		return false, err
	}
	applied := s.RecordDelta(StandingDelta{
		ResultHash:       obs.ResultHash,
		TaskID:           obs.TaskID,
		SwarmID:          strings.TrimSpace(swarmID),
		WorkerPubID:      obs.WorkerID,
		PrincipalID:      strings.TrimSpace(principalID),
		ComlinkPeerPubID: strings.TrimSpace(comlinkPeerPubID),
		Outcome:          obs.Outcome,
		Breach:           obs.Breach,
		WithDissent:      obs.WithDissent,
		ObservedAt:       time.Now().UTC(),
	})
	return applied, nil
}

// LookupSubject returns a snapshot copy of the standing summary for subjectID.
func (s *LocalStandingStore) LookupSubject(subjectID string) (SubjectStandingSummary, bool) {
	if s == nil {
		return SubjectStandingSummary{}, false
	}
	k := strings.TrimSpace(subjectID)
	if k == "" {
		return SubjectStandingSummary{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	sum := s.subjects[k]
	if sum == nil {
		return SubjectStandingSummary{}, false
	}
	return *sum, true
}

// ClampStandingPlacementDelta clamps any raw standing score adjustment to [-150..+150].
func ClampStandingPlacementDelta(delta int64) int64 {
	if delta < StandingPlacementDeltaMin {
		return StandingPlacementDeltaMin
	}
	if delta > StandingPlacementDeltaMax {
		return StandingPlacementDeltaMax
	}
	return delta
}

func computeSubjectPlacementDelta(sum *SubjectStandingSummary) int64 {
	if sum == nil {
		return 0
	}
	var score int64
	if sum.Breached == 0 && sum.RecentRejectStreak == 0 {
		accBonus := int64(min(sum.Accepted, 10)) * 10
		score += accBonus
		if sum.RecentAcceptStreak >= 3 {
			streakBonus := int64(min(sum.RecentAcceptStreak-2, 5)) * 10
			score += streakBonus
		}
	}
	score -= int64(min(sum.Rejected, 10)) * 35
	score -= int64(min(sum.Breached, 10)) * 50
	score -= int64(min(sum.RecentRejectStreak, 10)) * 25
	score -= int64(min(sum.WithDissent, 10)) * 15
	score -= int64(min(sum.Incomplete, 10)) * 10
	return ClampStandingPlacementDelta(score)
}

// PlacementDelta computes the advisory placement score delta for one subject,
// clamped strictly to [-150..+150]. Unknown subjects return 0.
func (s *LocalStandingStore) PlacementDelta(subjectID string) int64 {
	if s == nil {
		return 0
	}
	k := strings.TrimSpace(subjectID)
	if k == "" {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return computeSubjectPlacementDelta(s.subjects[k])
}

// PlacementPenalties returns advisory placement score deltas clamped to [-150..+150]
// for the requested subjectIDs (or all indexed subjects when subjectIDs is empty).
func (s *LocalStandingStore) PlacementPenalties(subjectIDs []string) map[string]int64 {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.subjects) == 0 {
		return nil
	}
	out := make(map[string]int64)
	if len(subjectIDs) == 0 {
		for id, sum := range s.subjects {
			if d := computeSubjectPlacementDelta(sum); d != 0 {
				out[id] = d
			}
		}
	} else {
		for _, raw := range subjectIDs {
			id := strings.TrimSpace(raw)
			if id == "" {
				continue
			}
			if sum := s.subjects[id]; sum != nil {
				if d := computeSubjectPlacementDelta(sum); d != 0 {
					out[id] = d
				}
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func evaluateSubjectWitnessFloor(sum *SubjectStandingSummary) StandingWitnessFloor {
	if sum == nil {
		return StandingWitnessFloor{}
	}
	switch {
	case sum.Breached >= 2:
		return StandingWitnessFloor{MinWitnessCount: 3, RequireBlockFast: true, Reason: "standing_repeat_breach"}
	case sum.RecentRejectStreak >= 3:
		return StandingWitnessFloor{MinWitnessCount: 3, RequireBlockFast: true, Reason: "standing_reject_streak_3"}
	case sum.Breached >= 1:
		return StandingWitnessFloor{MinWitnessCount: 2, RequireBlockFast: true, Reason: "standing_breach"}
	case sum.RecentRejectStreak >= 2:
		return StandingWitnessFloor{MinWitnessCount: 2, RequireBlockFast: true, Reason: "standing_reject_streak_2"}
	case sum.Rejected >= 2 && sum.Rejected > sum.Accepted:
		return StandingWitnessFloor{MinWitnessCount: 2, RequireBlockFast: true, Reason: "standing_elevated_reject_ratio"}
	case sum.WithDissent >= 2 && sum.WithDissent >= sum.Accepted:
		return StandingWitnessFloor{MinWitnessCount: 2, RequireBlockFast: true, Reason: "standing_elevated_dissent_ratio"}
	default:
		return StandingWitnessFloor{}
	}
}

func mergeStandingWitnessFloors(a, b StandingWitnessFloor) StandingWitnessFloor {
	out := a
	if b.MinWitnessCount > out.MinWitnessCount {
		out.MinWitnessCount = b.MinWitnessCount
		out.Reason = b.Reason
	} else if b.MinWitnessCount == out.MinWitnessCount && out.Reason == "" {
		out.Reason = b.Reason
	}
	if b.RequireBlockFast {
		out.RequireBlockFast = true
		if out.Reason == "" {
			out.Reason = b.Reason
		}
	}
	return out
}

// WitnessFloor computes the monotonic witness scrutiny floor across all supplied
// subject identities (e.g. WorkerPubID, PrincipalID, ComlinkPeerPubID).
func (s *LocalStandingStore) WitnessFloor(subjectIDs ...string) StandingWitnessFloor {
	if s == nil {
		return StandingWitnessFloor{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var floor StandingWitnessFloor
	seen := make(map[string]struct{}, len(subjectIDs)+1)
	check := func(id string) {
		k := strings.TrimSpace(id)
		if k == "" {
			return
		}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		floor = mergeStandingWitnessFloors(floor, evaluateSubjectWitnessFloor(s.subjects[k]))
		if principal, ok := s.principalMap[k]; ok {
			if _, pdup := seen[principal]; !pdup {
				seen[principal] = struct{}{}
				floor = mergeStandingWitnessFloors(floor, evaluateSubjectWitnessFloor(s.subjects[principal]))
			}
		}
		if peer, ok := s.peerMap[k]; ok {
			if _, peerDup := seen[peer]; !peerDup {
				seen[peer] = struct{}{}
				floor = mergeStandingWitnessFloors(floor, evaluateSubjectWitnessFloor(s.subjects[peer]))
			}
		}
	}
	for _, id := range subjectIDs {
		check(id)
	}
	return floor
}

var (
	managerStandingStores sync.Map // *Manager -> *LocalStandingStore
	swarmStandingStores   sync.Map // swarmID -> *LocalStandingStore
	defaultStandingStore  = NewLocalStandingStore()
)

// StandingStore returns the LocalStandingStore associated with m (lazily allocated
// per Manager so tests and daemon instances stay isolated).
func (m *Manager) StandingStore() *LocalStandingStore {
	if m == nil {
		return defaultStandingStore
	}
	if v, ok := managerStandingStores.Load(m); ok {
		return v.(*LocalStandingStore)
	}
	created := NewLocalStandingStore()
	actual, _ := managerStandingStores.LoadOrStore(m, created)
	return actual.(*LocalStandingStore)
}

// SetStandingStore replaces the LocalStandingStore associated with m.
func (m *Manager) SetStandingStore(store *LocalStandingStore) {
	if m == nil {
		return
	}
	if store == nil {
		managerStandingStores.Delete(m)
		return
	}
	managerStandingStores.Store(m, store)
}

// BindSwarmStanding links swarmID to m's LocalStandingStore so settlement hooks
// in ls.projectHandoff -> indexOutcomeHandoff update m's store directly.
func (m *Manager) BindSwarmStanding(swarmID string) {
	id := strings.TrimSpace(swarmID)
	if m == nil || id == "" {
		return
	}
	swarmStandingStores.Store(id, m.StandingStore())
}

func standingStoreForSwarm(swarmID string) *LocalStandingStore {
	id := strings.TrimSpace(swarmID)
	if id == "" {
		return defaultStandingStore
	}
	if v, ok := swarmStandingStores.Load(id); ok {
		return v.(*LocalStandingStore)
	}
	created := NewLocalStandingStore()
	actual, _ := swarmStandingStores.LoadOrStore(id, created)
	return actual.(*LocalStandingStore)
}

// recordAutoStandingHandoff verifies a terminal Nexum V3 handoff via Fides and
// records it into the swarm's LocalStandingStore across all terminal outcomes
// (TaskAccepted, TaskRejected, breach, TaskIncomplete, WithDissent).
func recordAutoStandingHandoff(swarmID string, h nex.TaskHandoffV3, resultHash string) {
	if strings.TrimSpace(resultHash) == "" || strings.TrimSpace(h.Claim.TaskID) == "" {
		return
	}
	store := standingStoreForSwarm(swarmID)
	_, _ = store.RecordVerifiedHandoff(swarmID, h, resultHash, "", "")
}

// standingPlacementDeltasForSwarm returns merged clamped advisory placement deltas
// for m's LocalStandingStore and any unbound swarm-scoped standing store.
func (m *Manager) standingPlacementDeltasForSwarm(swarmID string) map[string]int64 {
	if m == nil {
		return nil
	}
	mgrStore := m.StandingStore()
	deltas := mgrStore.PlacementPenalties(nil)
	if id := strings.TrimSpace(swarmID); id != "" {
		if existing, ok := swarmStandingStores.Load(id); ok {
			swStore := existing.(*LocalStandingStore)
			if swStore != mgrStore {
				for k, v := range swStore.PlacementPenalties(nil) {
					if deltas == nil {
						deltas = make(map[string]int64)
					}
					if prev, exists := deltas[k]; !exists || v < prev {
						deltas[k] = v
					}
				}
			}
		}
	}
	return deltas
}

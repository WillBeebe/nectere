package latent

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

var (
	// ErrLatentTaintViolation marks a latent-state SoD violation in Nectere.
	// Oversight checks wrap nex.ErrCausalSoDViolation, nex.ErrForkTaintViolation,
	// and ErrLatentTaintViolation together so existing guards fail closed until
	// nectere/go.mod bumps to the nexum/v3 release carrying ActorIdentity.LatentTaintIDs.
	ErrLatentTaintViolation = errors.New("latent: latent-state taint violation")

	// ErrLatentPolicyDenied indicates the compiled Fari 2 latent policy rejected
	// or deferred a transfer, bound check, or probe request.
	ErrLatentPolicyDenied = errors.New("latent: policy denied")

	// ErrMemoriaPriorInvalid indicates a signed Memoria prior failed structural,
	// trust-anchor, expiry, equivocation, or Ed25519 signature verification.
	ErrMemoriaPriorInvalid = errors.New("latent: invalid signed memoria prior")
)

const (
	maxTaintIDsPerActor = 64
	maxTaintEdges       = 4096
	taintIDDomain       = "nectere.latent.taint.v1\x00"
)

// TaintEdge is an immutable audit record of a latent-state exchange between two
// enrolled actor public IDs under a shared taintID.
type TaintEdge struct {
	SenderID     string    `json:"sender_id"`
	PeerID       string    `json:"peer_id"`
	TaintID      string    `json:"taint_id"`
	PayloadKind  string    `json:"payload_kind"`
	PacketDigest string    `json:"packet_digest,omitempty"`
	RecordedAt   time.Time `json:"recorded_at"`
}

// TaintRegistry tracks transitive latent-state equivalence classes (Union-Find)
// inside a live swarm.
type TaintRegistry struct {
	mu      sync.RWMutex
	byActor map[string][]string // actorID -> unique taintIDs
	parent  map[string]string   // union-find parent keyed by "a:<actor>" or "t:<taint>"
	edges   []TaintEdge
}

// NewTaintRegistry returns an empty thread-safe TaintRegistry.
func NewTaintRegistry() *TaintRegistry {
	return &TaintRegistry{
		byActor: make(map[string][]string),
		parent:  make(map[string]string),
	}
}

// CanonicalTaintID derives a deterministic, domain-separated LatentTaintID for a
// swarm and latent transfer identifier (e.g. Fari frame ID, packet digest, or KV ref).
func CanonicalTaintID(swarmID, ref string) string {
	sum := sha256.Sum256([]byte(taintIDDomain + strings.TrimSpace(swarmID) + "\x00" + strings.TrimSpace(ref)))
	return "lt-" + hex.EncodeToString(sum[:16])
}

func (r *TaintRegistry) findLocked(k string) string {
	p, ok := r.parent[k]
	if !ok {
		r.parent[k] = k
		return k
	}
	if p != k {
		p = r.findLocked(p)
		r.parent[k] = p
	}
	return p
}

func (r *TaintRegistry) unionLocked(a, b string) {
	ra, rb := r.findLocked(a), r.findLocked(b)
	if ra != rb {
		if ra < rb {
			r.parent[rb] = ra
		} else {
			r.parent[ra] = rb
		}
	}
}

func (r *TaintRegistry) ensureInitLocked() {
	if r.byActor == nil {
		r.byActor = make(map[string][]string)
		r.parent = make(map[string]string)
	}
}

// Record joins senderID and peerID into the taintID equivalence class and logs a
// bounded TaintEdge. Repeated identical (actor, taintID) entries are idempotent.
func (r *TaintRegistry) Record(senderID, peerID, taintID, payloadKind, packetDigest string) error {
	senderID = strings.TrimSpace(senderID)
	peerID = strings.TrimSpace(peerID)
	taintID = strings.TrimSpace(taintID)
	if senderID == "" || peerID == "" || taintID == "" {
		return fmt.Errorf("%w: sender_id, peer_id, and taint_id are required", ErrLatentTaintViolation)
	}
	if len(taintID) > 256 {
		return fmt.Errorf("%w: taint_id exceeds 256 bytes", ErrLatentTaintViolation)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensureInitLocked()

	addSender := !slices.Contains(r.byActor[senderID], taintID)
	addPeer := peerID != senderID && !slices.Contains(r.byActor[peerID], taintID)
	if addSender && len(r.byActor[senderID]) >= maxTaintIDsPerActor {
		return fmt.Errorf("%w: actor %q reached latent taint cap (%d)", ErrLatentTaintViolation, senderID, maxTaintIDsPerActor)
	}
	if addPeer && len(r.byActor[peerID]) >= maxTaintIDsPerActor {
		return fmt.Errorf("%w: actor %q reached latent taint cap (%d)", ErrLatentTaintViolation, peerID, maxTaintIDsPerActor)
	}
	if addSender {
		r.byActor[senderID] = append(r.byActor[senderID], taintID)
	}
	if addPeer {
		r.byActor[peerID] = append(r.byActor[peerID], taintID)
	}
	tKey := "t:" + taintID
	r.unionLocked("a:"+senderID, tKey)
	r.unionLocked("a:"+peerID, tKey)
	if len(r.edges) >= maxTaintEdges {
		copy(r.edges, r.edges[1:])
		r.edges = r.edges[:len(r.edges)-1]
	}
	r.edges = append(r.edges, TaintEdge{
		SenderID:     senderID,
		PeerID:       peerID,
		TaintID:      taintID,
		PayloadKind:  payloadKind,
		PacketDigest: packetDigest,
		RecordedAt:   time.Now().UTC(),
	})
	return nil
}

// AreTainted reports whether actorA and actorB share a direct or transitive latent taint class.
func (r *TaintRegistry) AreTainted(actorA, actorB string) bool {
	if r == nil || actorA == "" || actorB == "" || actorA == actorB {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.byActor[actorA]; !ok {
		return false
	}
	if _, ok := r.byActor[actorB]; !ok {
		return false
	}
	return r.findLocked("a:"+actorA) == r.findLocked("a:"+actorB)
}

// IsTainted reports whether actorID has participated in any latent exchange.
func (r *TaintRegistry) IsTainted(actorID string) bool {
	if r == nil || actorID == "" {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byActor[actorID]) > 0
}

// TaintIDs returns a sorted copy of all LatentTaintIDs attached to actorID.
func (r *TaintRegistry) TaintIDs(actorID string) []string {
	if r == nil || actorID == "" {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := slices.Clone(r.byActor[actorID])
	slices.Sort(out)
	return out
}

// CheckOversight fails closed if candidateID shares a latent taint class with any writerID.
func (r *TaintRegistry) CheckOversight(stageID, candidateID, role string, writerIDs []string) error {
	if r == nil || candidateID == "" {
		return nil
	}
	for _, wID := range writerIDs {
		if r.AreTainted(candidateID, wID) {
			return fmt.Errorf("%w: %w: %w: %s %q on stage %q shares latent-state taint with writer %q",
				nex.ErrCausalSoDViolation, nex.ErrForkTaintViolation, ErrLatentTaintViolation,
				role, candidateID, stageID, wID)
		}
	}
	return nil
}

// Snapshot returns a copy of recorded TaintEdges and actor taint counts.
func (r *TaintRegistry) Snapshot() ([]TaintEdge, map[string][]string) {
	if r == nil {
		return nil, map[string][]string{}
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	edges := slices.Clone(r.edges)
	actors := make(map[string][]string, len(r.byActor))
	for k, v := range r.byActor {
		cp := slices.Clone(v)
		slices.Sort(cp)
		actors[k] = cp
	}
	return edges, actors
}

// RecordMemoriaPrior records causal taint edges binding consumerID to a verified
// Memoria prior publisher and any declared upstream contributors under a canonical
// room+snapshot taint class, so CheckOversight fails closed if a tainted actor
// later attempts oversight of a contributor's stage.
func (r *TaintRegistry) RecordMemoriaPrior(swarmID, consumerID, publisherID, room, snapshotDigest string, contributorIDs []string) (string, error) {
	if r == nil {
		return "", fmt.Errorf("%w: taint registry is nil", ErrLatentTaintViolation)
	}
	swarmID = strings.TrimSpace(swarmID)
	consumerID = strings.TrimSpace(consumerID)
	publisherID = strings.TrimSpace(publisherID)
	room = strings.TrimSpace(room)
	snapshotDigest = strings.TrimSpace(snapshotDigest)
	if swarmID == "" || consumerID == "" || publisherID == "" || room == "" || snapshotDigest == "" {
		return "", fmt.Errorf("%w: swarm_id, consumer_id, publisher_id, room, and snapshot_digest are required", ErrLatentTaintViolation)
	}
	taintID := CanonicalTaintID(swarmID, "memoria:"+room+":"+snapshotDigest)
	if err := r.Record(publisherID, consumerID, taintID, MemoriaTaintPayloadKind, snapshotDigest); err != nil {
		return "", err
	}
	for _, cid := range contributorIDs {
		cid = strings.TrimSpace(cid)
		if cid == "" || cid == publisherID {
			continue
		}
		if err := r.Record(cid, consumerID, taintID, MemoriaTaintPayloadKind, snapshotDigest); err != nil {
			return "", err
		}
	}
	return taintID, nil
}

package latent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// MemoriaPriorDomain is the domain-separated Ed25519 signing context for Memoria prior bridges.
	MemoriaPriorDomain      = "nectere.latent.memoria_prior.v1"
	MemoriaPriorVersion     = 1
	MemoriaTaintPayloadKind = "memoria_prior"
	MaxMemoriaPriorEntries  = 256
	MaxMemoriaContributors  = 128
	MaxMemoriaPriorTTL      = 30 * 24 * time.Hour
	maxMemoriaFutureSkew    = 5 * time.Minute
)

// MemoriaForecastEntry carries one pinned predictive prior forecast from a
// Memoria room snapshot using integer basis points (0..10000) for deterministic
// canonical signing across encoders.
type MemoriaForecastEntry struct {
	Key            string `json:"key"`
	UncertaintyBps uint16 `json:"uncertainty_bps,omitempty"`
	StallBps       uint16 `json:"stall_bps,omitempty"`
	DefectRiskBps  uint16 `json:"defect_risk_bps,omitempty"`
	SampleCount    uint64 `json:"sample_count"`
	PrecisionBps   uint16 `json:"precision_bps,omitempty"`
}

// ProbeScores converts a Memoria forecast entry's basis-point fields into
// bounded [0, 1] ProbeScores.
func (e MemoriaForecastEntry) ProbeScores() ProbeScores {
	return ProbeScores{
		Uncertainty: float64(min(e.UncertaintyBps, maxBasisPoints)) / float64(maxBasisPoints),
		Stall:       float64(min(e.StallBps, maxBasisPoints)) / float64(maxBasisPoints),
		DefectRisk:  float64(min(e.DefectRiskBps, maxBasisPoints)) / float64(maxBasisPoints),
	}
}

// MemoriaPrior is a publisher-signed envelope bridging a pinned Memoria room
// snapshot into Nectere's latent layer with explicit contributor attribution
// for causal SoD taint tracking.
type MemoriaPrior struct {
	Version        int                    `json:"version"`
	SwarmID        string                 `json:"swarm_id"`
	Room           string                 `json:"room"`
	SnapshotDigest string                 `json:"snapshot_digest"`
	PublisherID    string                 `json:"publisher_id"`
	PublisherPub   nex.Public             `json:"publisher_pub"`
	ContributorIDs []string               `json:"contributor_ids,omitempty"`
	Entries        []MemoriaForecastEntry `json:"entries"`
	IssuedAt       time.Time              `json:"issued_at"`
	ExpiresAt      time.Time              `json:"expires_at"`
	Signature      string                 `json:"signature"`
}

func isLowerHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func normalizeMemoriaPriorForSign(p MemoriaPrior) MemoriaPrior {
	out := p
	out.SwarmID = strings.TrimSpace(p.SwarmID)
	out.Room = strings.TrimSpace(p.Room)
	out.SnapshotDigest = strings.TrimSpace(p.SnapshotDigest)
	out.PublisherID = strings.TrimSpace(p.PublisherID)
	out.IssuedAt = p.IssuedAt.UTC()
	out.ExpiresAt = p.ExpiresAt.UTC()
	out.Signature = ""
	if len(p.ContributorIDs) > 0 {
		seen := make(map[string]bool, len(p.ContributorIDs))
		clean := make([]string, 0, len(p.ContributorIDs))
		for _, c := range p.ContributorIDs {
			c = strings.TrimSpace(c)
			if c == "" || seen[c] {
				continue
			}
			seen[c] = true
			clean = append(clean, c)
		}
		slices.Sort(clean)
		out.ContributorIDs = clean
	} else {
		out.ContributorIDs = nil
	}
	if len(p.Entries) > 0 {
		out.Entries = slices.Clone(p.Entries)
		for i := range out.Entries {
			out.Entries[i].Key = strings.TrimSpace(out.Entries[i].Key)
		}
		slices.SortFunc(out.Entries, func(a, b MemoriaForecastEntry) int {
			return strings.Compare(a.Key, b.Key)
		})
	} else {
		out.Entries = nil
	}
	return out
}

func validateMemoriaPriorBody(p MemoriaPrior) error {
	if p.Version != MemoriaPriorVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrMemoriaPriorInvalid, p.Version)
	}
	if p.SwarmID == "" || len(p.SwarmID) > 256 || strings.TrimSpace(p.SwarmID) != p.SwarmID {
		return fmt.Errorf("%w: swarm_id is required", ErrMemoriaPriorInvalid)
	}
	if p.Room == "" || len(p.Room) > 256 || strings.TrimSpace(p.Room) != p.Room {
		return fmt.Errorf("%w: room is required", ErrMemoriaPriorInvalid)
	}
	if !isLowerHexSHA256(p.SnapshotDigest) {
		return fmt.Errorf("%w: snapshot_digest must be 64-char lowercase hex SHA-256", ErrMemoriaPriorInvalid)
	}
	if len(p.ContributorIDs) > MaxMemoriaContributors {
		return fmt.Errorf("%w: contributor_ids (%d) exceeds cap (%d)", ErrMemoriaPriorInvalid, len(p.ContributorIDs), MaxMemoriaContributors)
	}
	if len(p.Entries) == 0 || len(p.Entries) > MaxMemoriaPriorEntries {
		return fmt.Errorf("%w: entries count %d must be in 1..%d", ErrMemoriaPriorInvalid, len(p.Entries), MaxMemoriaPriorEntries)
	}
	seenKeys := make(map[string]bool, len(p.Entries))
	for i, e := range p.Entries {
		if e.Key == "" || len(e.Key) > 256 || strings.TrimSpace(e.Key) != e.Key {
			return fmt.Errorf("%w: entries[%d] key is invalid", ErrMemoriaPriorInvalid, i)
		}
		if seenKeys[e.Key] {
			return fmt.Errorf("%w: duplicate entry key %q", ErrMemoriaPriorInvalid, e.Key)
		}
		seenKeys[e.Key] = true
		if e.SampleCount == 0 {
			return fmt.Errorf("%w: entries[%d] (%q) sample_count must be > 0", ErrMemoriaPriorInvalid, i, e.Key)
		}
		if e.UncertaintyBps > maxBasisPoints || e.StallBps > maxBasisPoints ||
			e.DefectRiskBps > maxBasisPoints || e.PrecisionBps > maxBasisPoints {
			return fmt.Errorf("%w: entries[%d] (%q) basis points must be in 0..10000", ErrMemoriaPriorInvalid, i, e.Key)
		}
	}
	if p.IssuedAt.IsZero() || p.ExpiresAt.IsZero() || !p.ExpiresAt.After(p.IssuedAt) {
		return fmt.Errorf("%w: issued_at and expires_at must form a positive validity window", ErrMemoriaPriorInvalid)
	}
	if p.ExpiresAt.Sub(p.IssuedAt) > MaxMemoriaPriorTTL {
		return fmt.Errorf("%w: validity window exceeds %s", ErrMemoriaPriorInvalid, MaxMemoriaPriorTTL)
	}
	return nil
}

// MemoriaPriorDigest returns the domain-separated canonical SHA-256 hex digest
// of the unsigned MemoriaPrior body.
func MemoriaPriorDigest(p MemoriaPrior) (string, error) {
	pre := p
	pre.Signature = ""
	raw, err := json.Marshal(pre)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, _ = h.Write([]byte(MemoriaPriorDomain + "\x00"))
	_, _ = h.Write(raw)
	return hex.EncodeToString(h.Sum(nil)), nil
}

// SignMemoriaPrior normalizes, validates, and signs a MemoriaPrior with the
// publisher's Nexum Ed25519 identity under MemoriaPriorDomain.
func SignMemoriaPrior(publisher nex.Identity, prior MemoriaPrior) (MemoriaPrior, error) {
	pub, err := publisher.Public()
	if err != nil {
		return MemoriaPrior{}, fmt.Errorf("%w: publisher public key: %v", ErrMemoriaPriorInvalid, err)
	}
	if err := pub.Validate(); err != nil {
		return MemoriaPrior{}, fmt.Errorf("%w: invalid publisher public key: %v", ErrMemoriaPriorInvalid, err)
	}
	signed := normalizeMemoriaPriorForSign(prior)
	if signed.Version == 0 {
		signed.Version = MemoriaPriorVersion
	}
	signed.PublisherPub = pub
	signed.PublisherID = pub.ID()
	if err := validateMemoriaPriorBody(signed); err != nil {
		return MemoriaPrior{}, err
	}
	sig := nex.Sign(publisher, MemoriaPriorDomain, signed)
	if len(sig) == 0 {
		return MemoriaPrior{}, fmt.Errorf("%w: empty Ed25519 signature", ErrMemoriaPriorInvalid)
	}
	signed.Signature = hex.EncodeToString(sig)
	return signed, nil
}

// VerifyMemoriaPrior performs fail-closed offline verification of a signed
// MemoriaPrior against caller-supplied trusted publisher public keys.
// Empty trustedPublishers always fails closed.
func VerifyMemoriaPrior(prior MemoriaPrior, trustedPublishers map[string]nex.Public, now time.Time) (string, error) {
	if len(trustedPublishers) == 0 {
		return "", fmt.Errorf("%w: explicit non-empty trusted publisher map is required", ErrMemoriaPriorInvalid)
	}
	if err := validateMemoriaPriorBody(prior); err != nil {
		return "", err
	}
	if !now.IsZero() {
		utc := now.UTC()
		if !utc.Before(prior.ExpiresAt.UTC()) {
			return "", fmt.Errorf("%w: prior expired at %s", ErrMemoriaPriorInvalid, prior.ExpiresAt.UTC().Format(time.RFC3339))
		}
		if prior.IssuedAt.UTC().After(utc.Add(maxMemoriaFutureSkew)) {
			return "", fmt.Errorf("%w: prior issued_at %s is too far in the future", ErrMemoriaPriorInvalid, prior.IssuedAt.UTC().Format(time.RFC3339))
		}
	}
	if err := prior.PublisherPub.Validate(); err != nil {
		return "", fmt.Errorf("%w: invalid publisher_pub: %v", ErrMemoriaPriorInvalid, err)
	}
	if prior.PublisherID == "" || prior.PublisherPub.ID() != prior.PublisherID {
		return "", fmt.Errorf("%w: publisher_id %q does not match publisher_pub.ID() %q", ErrMemoriaPriorInvalid, prior.PublisherID, prior.PublisherPub.ID())
	}
	trustedPub, ok := trustedPublishers[prior.PublisherID]
	if !ok {
		return "", fmt.Errorf("%w: publisher %q is not in trusted publisher set", ErrMemoriaPriorInvalid, prior.PublisherID)
	}
	if err := trustedPub.Validate(); err != nil {
		return "", fmt.Errorf("%w: invalid trusted publisher key %q: %v", ErrMemoriaPriorInvalid, prior.PublisherID, err)
	}
	if trustedPub.ID() != prior.PublisherID ||
		!slices.Equal(trustedPub.Signing, prior.PublisherPub.Signing) ||
		!slices.Equal(trustedPub.Encryption, prior.PublisherPub.Encryption) {
		return "", fmt.Errorf("%w: publisher_pub does not match trusted key for %q", ErrMemoriaPriorInvalid, prior.PublisherID)
	}
	sigHex := strings.TrimSpace(prior.Signature)
	if sigHex == "" {
		return "", fmt.Errorf("%w: missing signature", ErrMemoriaPriorInvalid)
	}
	sig, err := hex.DecodeString(sigHex)
	if err != nil || len(sig) == 0 {
		return "", fmt.Errorf("%w: invalid signature hex: %v", ErrMemoriaPriorInvalid, err)
	}
	pre := prior
	pre.Signature = ""
	if err := nex.Verify(trustedPub, MemoriaPriorDomain, pre, sig); err != nil {
		return "", fmt.Errorf("%w: Ed25519 verification failed: %v", ErrMemoriaPriorInvalid, err)
	}
	digest, err := MemoriaPriorDigest(prior)
	if err != nil {
		return "", fmt.Errorf("%w: compute digest: %v", ErrMemoriaPriorInvalid, err)
	}
	return digest, nil
}

// BridgedMemoriaPrior is a verified, taint-registered Memoria prior snapshot.
type BridgedMemoriaPrior struct {
	Prior       MemoriaPrior `json:"prior"`
	PriorDigest string       `json:"prior_digest"`
	TaintID     string       `json:"taint_id"`
	ConsumerID  string       `json:"consumer_id"`
	IngestedAt  time.Time    `json:"ingested_at"`
}

// LookupEntry returns the forecast entry matching key, if present.
func (b BridgedMemoriaPrior) LookupEntry(key string) (MemoriaForecastEntry, bool) {
	key = strings.TrimSpace(key)
	for _, e := range b.Prior.Entries {
		if e.Key == key {
			return e, true
		}
	}
	return MemoriaForecastEntry{}, false
}

// MemoriaPriorBridge verifies incoming signed Memoria priors against external
// publisher trust anchors, blocks oversight roles (verifier/coordinator) from
// consuming latent priors, detects equivocation on identical (swarm, room,
// snapshot_digest) tuples, and records transitive SoD taint edges.
type MemoriaPriorBridge struct {
	mu                sync.RWMutex
	trustedPublishers map[string]nex.Public
	taint             *TaintRegistry
	bySnapshot        map[string]BridgedMemoriaPrior
	latestByRoom      map[string]string
}

// NewMemoriaPriorBridge constructs a MemoriaPriorBridge backed by trusted
// publisher keys and a TaintRegistry (allocating one if nil).
func NewMemoriaPriorBridge(trustedPublishers map[string]nex.Public, taint *TaintRegistry) *MemoriaPriorBridge {
	cp := make(map[string]nex.Public, len(trustedPublishers))
	for k, v := range trustedPublishers {
		cp[k] = v
	}
	if taint == nil {
		taint = NewTaintRegistry()
	}
	return &MemoriaPriorBridge{
		trustedPublishers: cp,
		taint:             taint,
		bySnapshot:        make(map[string]BridgedMemoriaPrior),
		latestByRoom:      make(map[string]string),
	}
}

// Taint returns the bridge's underlying TaintRegistry for oversight SoD checks.
func (b *MemoriaPriorBridge) Taint() *TaintRegistry {
	if b == nil {
		return nil
	}
	return b.taint
}

func memoriaSnapshotKey(swarmID, room, snapshotDigest string) string {
	return swarmID + "\x00" + room + "\x00" + snapshotDigest
}

func memoriaRoomKey(swarmID, room string) string {
	return swarmID + "\x00" + room
}

// Ingest verifies prior, enforces worker-only latent consumption (denying
// oversight roles fail-closed), checks equivocation, and records taint edges
// linking consumerID to the publisher and all declared contributors.
func (b *MemoriaPriorBridge) Ingest(prior MemoriaPrior, consumerID, consumerRole string, now time.Time) (BridgedMemoriaPrior, error) {
	if b == nil {
		return BridgedMemoriaPrior{}, fmt.Errorf("%w: memoria bridge is nil", ErrMemoriaPriorInvalid)
	}
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return BridgedMemoriaPrior{}, fmt.Errorf("%w: consumer_id is required", ErrMemoriaPriorInvalid)
	}
	role := faritext.Keyword(consumerRole)
	if role != "worker" {
		return BridgedMemoriaPrior{}, fmt.Errorf("%w: consumer role %q is not permitted to ingest latent Memoria priors (worker-only SoD)", ErrLatentPolicyDenied, consumerRole)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	b.mu.RLock()
	trusted := b.trustedPublishers
	b.mu.RUnlock()

	digest, err := VerifyMemoriaPrior(prior, trusted, now)
	if err != nil {
		return BridgedMemoriaPrior{}, err
	}

	snapKey := memoriaSnapshotKey(prior.SwarmID, prior.Room, prior.SnapshotDigest)
	b.mu.Lock()
	defer b.mu.Unlock()

	if existing, ok := b.bySnapshot[snapKey]; ok && existing.PriorDigest != digest {
		return BridgedMemoriaPrior{}, fmt.Errorf("%w: equivocation detected for room %q snapshot %s (existing digest %s != %s)",
			ErrMemoriaPriorInvalid, prior.Room, prior.SnapshotDigest, existing.PriorDigest, digest)
	}

	taintID, err := b.taint.RecordMemoriaPrior(prior.SwarmID, consumerID, prior.PublisherID, prior.Room, prior.SnapshotDigest, prior.ContributorIDs)
	if err != nil {
		return BridgedMemoriaPrior{}, err
	}

	cloned := prior
	cloned.ContributorIDs = slices.Clone(prior.ContributorIDs)
	cloned.Entries = slices.Clone(prior.Entries)
	rec := BridgedMemoriaPrior{
		Prior:       cloned,
		PriorDigest: digest,
		TaintID:     taintID,
		ConsumerID:  consumerID,
		IngestedAt:  now.UTC(),
	}
	b.bySnapshot[snapKey] = rec
	b.latestByRoom[memoriaRoomKey(prior.SwarmID, prior.Room)] = snapKey
	return rec, nil
}

// Get returns a previously ingested verified prior for (swarmID, room, snapshotDigest).
func (b *MemoriaPriorBridge) Get(swarmID, room, snapshotDigest string) (BridgedMemoriaPrior, bool) {
	if b == nil {
		return BridgedMemoriaPrior{}, false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	rec, ok := b.bySnapshot[memoriaSnapshotKey(strings.TrimSpace(swarmID), strings.TrimSpace(room), strings.TrimSpace(snapshotDigest))]
	if !ok {
		return BridgedMemoriaPrior{}, false
	}
	rec.Prior.ContributorIDs = slices.Clone(rec.Prior.ContributorIDs)
	rec.Prior.Entries = slices.Clone(rec.Prior.Entries)
	return rec, true
}

// LatestForRoom returns the most recently ingested verified prior for (swarmID, room).
func (b *MemoriaPriorBridge) LatestForRoom(swarmID, room string) (BridgedMemoriaPrior, bool) {
	if b == nil {
		return BridgedMemoriaPrior{}, false
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	snapKey, ok := b.latestByRoom[memoriaRoomKey(strings.TrimSpace(swarmID), strings.TrimSpace(room))]
	if !ok {
		return BridgedMemoriaPrior{}, false
	}
	rec, ok := b.bySnapshot[snapKey]
	if !ok {
		return BridgedMemoriaPrior{}, false
	}
	rec.Prior.ContributorIDs = slices.Clone(rec.Prior.ContributorIDs)
	rec.Prior.Entries = slices.Clone(rec.Prior.Entries)
	return rec, true
}

// BlendProbeScores combines observed probe scores with a verified Memoria prior
// using sample-count and reader-precision weighting, clamped strictly to [0, 1].
func BlendProbeScores(observed ProbeScores, observedSamples uint64, prior MemoriaForecastEntry) ProbeScores {
	priorScores := prior.ProbeScores()
	prec := float64(prior.PrecisionBps) / float64(maxBasisPoints)
	if prior.PrecisionBps == 0 {
		prec = 1.0
	}
	priorWeight := float64(prior.SampleCount) * prec
	obsWeight := float64(observedSamples)
	denom := obsWeight + priorWeight
	if denom <= 0 {
		return ProbeScores{
			Uncertainty: clamp01(observed.Uncertainty),
			Stall:       clamp01(observed.Stall),
			DefectRisk:  clamp01(observed.DefectRisk),
		}
	}
	blend := func(obs, pr float64) float64 {
		return clamp01((clamp01(obs)*obsWeight + clamp01(pr)*priorWeight) / denom)
	}
	return ProbeScores{
		Uncertainty: blend(observed.Uncertainty, priorScores.Uncertainty),
		Stall:       blend(observed.Stall, priorScores.Stall),
		DefectRisk:  blend(observed.DefectRisk, priorScores.DefectRisk),
	}
}

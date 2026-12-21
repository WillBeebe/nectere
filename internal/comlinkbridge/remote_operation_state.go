package comlinkbridge

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// completeSnapshot runs under the session lock. Allocate the revision before
// releasing the operation lock, so an older snapshot cannot claim a revision
// newer than a child/nonce mutation that it did not include.
func (o *RemoteOperations) completeSnapshot(snap persistedFederationState) (persistedFederationState, uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, rec := range o.activeDispatches {
		snap.ActiveDispatches = append(snap.ActiveDispatches, *rec)
	}
	for _, rec := range o.remoteChildren {
		if rec != nil {
			snap.RemoteChildren = append(snap.RemoteChildren, *rec)
		}
	}
	for _, rec := range o.seenGrantNonces {
		snap.SeenGrantNonces = append(snap.SeenGrantNonces, rec)
	}
	return snap, o.persistence.nextRevision()
}
func (o *RemoteOperations) restore(snap persistedFederationState) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, rec := range snap.ActiveDispatches {
		key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
		if _, ok := o.activeDispatches[key]; !ok {
			cp := rec
			o.activeDispatches[key] = &cp
		}
	}
	for _, rec := range snap.RemoteChildren {
		if rec.ChildSwarmID != "" {
			if _, ok := o.remoteChildren[rec.ChildSwarmID]; !ok {
				cp := rec
				o.remoteChildren[rec.ChildSwarmID] = &cp
			}
		}
	}
	for _, rec := range snap.SeenGrantNonces {
		if rec.Key != "" {
			if _, ok := o.seenGrantNonces[rec.Key]; !ok {
				o.seenGrantNonces[rec.Key] = rec
			}
		}
	}
}
func (o *RemoteOperations) recordDispatch(rec RemoteDispatchRecord) {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := rec
	o.activeDispatches[dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)] = &cp
}
func (o *RemoteOperations) dispatches() []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]RemoteDispatchRecord, 0, len(o.activeDispatches))
	for _, r := range o.activeDispatches {
		if r != nil {
			out = append(out, *r)
		}
	}
	return out
}
func (o *RemoteOperations) dispatchPeer(swarmID, member, task string, generation uint64) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	if swarmID != "" && member != "" && task != "" {
		if r := o.activeDispatches[dispatchKey(swarmID, task, member)]; r != nil && r.PeerNumber != "" {
			return r.PeerNumber
		}
	}
	if swarmID != "" && (task != "" || member != "") {
		for _, r := range o.activeDispatches {
			if r == nil || r.SwarmID != swarmID || r.PeerNumber == "" {
				continue
			}
			if task != "" && r.TaskName != task {
				continue
			}
			if member != "" && r.MemberName != member {
				continue
			}
			if generation > 0 && r.Generation > 0 && r.Generation != generation {
				continue
			}
			return r.PeerNumber
		}
	}
	return ""
}
func (o *RemoteOperations) removeMemberDispatches(swarmID, member string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	removed := 0
	for key, r := range o.activeDispatches {
		if r.SwarmID == swarmID && r.MemberName == member {
			delete(o.activeDispatches, key)
			removed++
		}
	}
	return removed
}
func (o *RemoteOperations) removeStreamDispatches(peer string, streams map[streamKey]struct{}) []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []RemoteDispatchRecord
	for key, r := range o.activeDispatches {
		if r.PeerNumber == peer {
			if _, ok := streams[streamKey{r.SwarmID, normalizeMember(r.MemberName)}]; ok {
				out = append(out, *r)
				delete(o.activeDispatches, key)
			}
		}
	}
	return out
}
func (o *RemoteOperations) completeDispatches(swarmID, member string, generation uint64, tasks ...string) []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []RemoteDispatchRecord
	for _, task := range tasks {
		if task == "" {
			continue
		}
		key := dispatchKey(swarmID, task, member)
		if r := o.activeDispatches[key]; r != nil && (r.Generation == 0 || generation == 0 || r.Generation == generation) {
			out = append(out, *r)
			delete(o.activeDispatches, key)
		}
	}
	return out
}

type remoteCircuitLiveness struct {
	state                        CircuitState
	disconnectedAt, lastActivity time.Time
}

func (o *RemoteOperations) expireDispatches(now time.Time, timeout time.Duration, circuits map[string]remoteCircuitLiveness, held ...map[string]bool) []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []RemoteDispatchRecord
	for key, r := range o.activeDispatches {
		if len(held) > 0 && held[0][key] {
			continue
		}
		c, ok := circuits[r.PeerNumber]
		if ok && c.state == CircuitOnline {
			continue
		}
		since := r.DispatchedAt
		if ok {
			if !c.disconnectedAt.IsZero() && c.disconnectedAt.After(since) {
				since = c.disconnectedAt
			} else if c.disconnectedAt.IsZero() && !c.lastActivity.IsZero() && c.lastActivity.After(since) {
				since = c.lastActivity
			}
		}
		if now.Sub(since) <= timeout {
			continue
		}
		out = append(out, *r)
		delete(o.activeDispatches, key)
	}
	return out
}

// submitWorkReport receives already authenticated stream identity. The swarm
// port still performs current membership/lease/generation authorization.
func (o *RemoteOperations) submitWorkReport(swarmID, member, task, content string, op remoteOpMessage, expectedGen uint64) bool {
	if o.swarms == nil {
		return true
	}
	var err error
	var receipt *swarm.TaskRecord
	if submitter, ok := o.swarms.(remoteWorkReportGenSubmitter); ok && expectedGen > 0 {
		receipt, err = submitter.SubmitRemoteWorkReportForGeneration(swarmID, member, task, content, op.Summary, op.Slot, op.Outcome, op.Attestation, expectedGen)
	} else {
		receipt, err = o.swarms.SubmitRemoteWorkReport(swarmID, member, task, content, op.Summary, op.Slot, op.Outcome, op.Attestation)
	}
	if err != nil {
		log.Printf("[comlinkbridge/federation] SubmitRemoteWorkReport(%s/%s): %v", member, task, err)
		return false
	}
	if receipt != nil {
		if err := o.acknowledgeRemoteTask(swarmID, member, task, receipt.Generation, receipt); err != nil {
			return false
		}
	}
	return true
}

const (
	reviewOverflowCacheMaxBytes   = 16 << 20
	reviewOverflowCacheMaxEntries = 4096
	reviewOverflowCacheTTL        = 30 * time.Minute
)

type daemonIdentityProvider interface {
	daemonIdentity() nex.Identity
}

type reviewOverflowStore struct {
	mu          sync.RWMutex
	cache       *PacketCache
	signKey     ed25519.PrivateKey
	pubKey      ed25519.PublicKey
	authorID    string
	seals       map[string]PacketStreamSeal
	fallbackSeq atomic.Uint64
}

func (s *reviewOverflowStore) packetCache() *PacketCache {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cache
}

func (s *reviewOverflowStore) signingCredentials() (ed25519.PrivateKey, ed25519.PublicKey, string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.signKey, s.pubKey, s.authorID
}

func (s *reviewOverflowStore) authorPubKey() ed25519.PublicKey {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.pubKey
}

func reviewOverflowSealKey(swarmID, streamID string) string {
	return swarmID + "\x00" + streamID
}

func (s *reviewOverflowStore) putSeal(swarmID, streamID string, seal PacketStreamSeal) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.seals == nil {
		s.seals = make(map[string]PacketStreamSeal)
	}
	s.seals[reviewOverflowSealKey(swarmID, streamID)] = seal.Clone()
	s.mu.Unlock()
}

func (s *reviewOverflowStore) sealFor(swarmID, streamID string) (PacketStreamSeal, bool) {
	if s == nil {
		return PacketStreamSeal{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.seals == nil {
		return PacketStreamSeal{}, false
	}
	seal, ok := s.seals[reviewOverflowSealKey(swarmID, streamID)]
	if !ok {
		return PacketStreamSeal{}, false
	}
	return seal.Clone(), true
}

func (s *reviewOverflowStore) nextFallbackSeq() uint64 {
	return s.fallbackSeq.Add(1)
}

func (s *reviewOverflowStore) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	cache := s.cache
	s.cache = nil
	s.seals = nil
	s.mu.Unlock()
	if cache != nil {
		_ = cache.Close()
	}
}

var (
	reviewOverflowMu     sync.RWMutex
	reviewOverflowStores = make(map[weak.Pointer[RemoteOperations]]*reviewOverflowStore)
)

func cleanupReviewOverflowStore(wp weak.Pointer[RemoteOperations]) {
	reviewOverflowMu.Lock()
	store := reviewOverflowStores[wp]
	delete(reviewOverflowStores, wp)
	reviewOverflowMu.Unlock()
	store.close()
}

func resolveReviewOverflowSigningKey(delivery remoteDelivery) (ed25519.PrivateKey, ed25519.PublicKey, string, error) {
	if prov, ok := delivery.(daemonIdentityProvider); ok && prov != nil {
		id := prov.daemonIdentity()
		if len(id.Signing) == ed25519.PrivateKeySize {
			priv := ed25519.PrivateKey(slices.Clone(id.Signing))
			if pub, ok := priv.Public().(ed25519.PublicKey); ok && len(pub) == ed25519.PublicKeySize {
				return priv, pub, PacketAuthorID(pub), nil
			}
		}
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, "", fmt.Errorf("comlinkbridge: generate ephemeral review overflow key: %w", err)
	}
	return priv, pub, PacketAuthorID(pub), nil
}

func (o *RemoteOperations) getReviewOverflowStore() *reviewOverflowStore {
	if o == nil {
		return nil
	}
	defer runtime.KeepAlive(o)
	wp := weak.Make(o)
	reviewOverflowMu.RLock()
	store := reviewOverflowStores[wp]
	reviewOverflowMu.RUnlock()
	return store
}

func (o *RemoteOperations) ensureReviewOverflowStore() (*reviewOverflowStore, error) {
	if o == nil {
		return nil, ErrPacketCacheClosed
	}
	defer runtime.KeepAlive(o)
	wp := weak.Make(o)

	reviewOverflowMu.RLock()
	store := reviewOverflowStores[wp]
	reviewOverflowMu.RUnlock()
	if store != nil {
		if store.packetCache() == nil {
			return nil, ErrPacketCacheClosed
		}
		return store, nil
	}

	priv, pub, authorID, err := resolveReviewOverflowSigningKey(o.delivery)
	if err != nil {
		return nil, err
	}
	cache, err := NewPacketCache(PacketCacheConfig{
		MaxMemoryBytes:   reviewOverflowCacheMaxBytes,
		MaxMemoryEntries: reviewOverflowCacheMaxEntries,
		TTL:              reviewOverflowCacheTTL,
		DisableDiskSpill: true,
	})
	if err != nil {
		return nil, err
	}
	candidate := &reviewOverflowStore{
		cache:    cache,
		signKey:  priv,
		pubKey:   pub,
		authorID: authorID,
		seals:    make(map[string]PacketStreamSeal),
	}

	reviewOverflowMu.Lock()
	if existing := reviewOverflowStores[wp]; existing != nil {
		reviewOverflowMu.Unlock()
		_ = cache.Close()
		if existing.packetCache() == nil {
			return nil, ErrPacketCacheClosed
		}
		return existing, nil
	}
	reviewOverflowStores[wp] = candidate
	reviewOverflowMu.Unlock()

	runtime.AddCleanup(o, cleanupReviewOverflowStore, wp)
	return candidate, nil
}

func sanitizeReviewStreamSegment(s, fallback string, maxLen int) string {
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < maxLen; i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return fallback
	}
	return out
}

func deriveReviewOverflowStreamID(swarmID, taskName string, generation uint64, member, msgID string, fallbackSeq uint64) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00%s\x00%s", swarmID, taskName, generation, member, msgID)
	if strings.TrimSpace(msgID) == "" {
		_, _ = fmt.Fprintf(h, "\x00%d", fallbackSeq)
	}
	sum := h.Sum(nil)
	return fmt.Sprintf("rev-%s-%s-g%d-%s",
		sanitizeReviewStreamSegment(swarmID, "swarm", 12),
		sanitizeReviewStreamSegment(taskName, "task", 16),
		generation,
		hex.EncodeToString(sum[:8]),
	)
}

func truncateValidUTF8ReviewFallback(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return ""
	}
	cut := 0
	for i := range s {
		if i > maxBytes {
			break
		}
		cut = i
	}
	if cut == 0 {
		// Find byte length of first rune if single rune exceeds limit.
		for i := range s {
			if i > 0 {
				if i <= maxBytes {
					return s[:i]
				}
				return ""
			}
		}
		return ""
	}
	return s[:cut]
}

func (o *RemoteOperations) submitWitnessReview(swarmID, member string, op remoteOpMessage) {
	if o == nil || o.swarms == nil {
		return
	}
	defer runtime.KeepAlive(o)

	type reviewOverflowLog struct {
		streamID       string
		merkleRoot     string
		packets        int
		origBytes      int
		inlineBytes    int
		artifactDigest string
	}
	var overflowLog *reviewOverflowLog
	assessment := op.Assessment
	if len(assessment) > DefaultReviewInlineMaxBytes {
		store, err := o.ensureReviewOverflowStore()
		if err != nil {
			log.Printf("[comlinkbridge/federation] review overflow store(%s/%s): %v", member, op.TaskName, err)
			assessment = truncateValidUTF8ReviewFallback(assessment, DefaultReviewInlineMaxBytes)
		} else if cache := store.packetCache(); cache == nil {
			log.Printf("[comlinkbridge/federation] review overflow store(%s/%s): %v", member, op.TaskName, ErrPacketCacheClosed)
			assessment = truncateValidUTF8ReviewFallback(assessment, DefaultReviewInlineMaxBytes)
		} else {
			var fallbackSeq uint64
			if strings.TrimSpace(op.MsgID) == "" {
				fallbackSeq = store.nextFallbackSeq()
			}
			streamID := deriveReviewOverflowStreamID(swarmID, op.TaskName, op.Generation, member, op.MsgID, fallbackSeq)
			signKey, _, authorID := store.signingCredentials()
			// The packet cache is in-memory with a bounded TTL, so archive the complete
			// assessment in the swarm's ArtifactStore first and name that digest in the
			// inline footer. Without it the truncated review points at a stream nothing
			// can read back after expiry or a daemon restart.
			artifactDigest := ""
			if archiver, ok := o.swarms.(remoteReviewOverflowArchiver); ok {
				if dig, aErr := archiver.ArchiveRemoteReviewOverflow(swarmID, op.Assessment); aErr != nil {
					log.Printf("[comlinkbridge/federation] review overflow archive(%s/%s): %v", member, op.TaskName, aErr)
				} else {
					artifactDigest = dig
				}
			}
			inlineSummary, packets, seal, encErr := EncodeOversizedReviewWithArtifact(cache, streamID, authorID, signKey, op.Assessment, DefaultReviewInlineMaxBytes, artifactDigest)
			if encErr != nil {
				log.Printf("[comlinkbridge/federation] review overflow encode(%s/%s stream=%s): %v", member, op.TaskName, streamID, encErr)
				assessment = truncateValidUTF8ReviewFallback(assessment, DefaultReviewInlineMaxBytes)
			} else {
				store.putSeal(swarmID, streamID, seal)
				overflowLog = &reviewOverflowLog{
					streamID:       streamID,
					merkleRoot:     seal.MerkleRoot,
					packets:        len(packets),
					origBytes:      len(op.Assessment),
					inlineBytes:    len(inlineSummary),
					artifactDigest: artifactDigest,
				}
				assessment = inlineSummary
			}
		}
	}

	receipt, err := o.swarms.SubmitRemoteWitnessReview(swarmID, member, op.TaskName, op.Dissent, assessment, op.Attestation)
	if overflowLog != nil {
		logGen := op.Generation
		if logGen == 0 && receipt != nil {
			logGen = receipt.Generation
			if op.Dissent && receipt.Status == swarm.TaskStatusActive && logGen > 1 {
				logGen--
			}
		}
		log.Printf("[comlinkbridge/federation] review overflow cached swarm=%s task=%s gen=%d member=%s stream=%s root=%.12s packets=%d orig_bytes=%d inline_bytes=%d artifact=%.12s",
			swarmID, op.TaskName, logGen, member, overflowLog.streamID, overflowLog.merkleRoot, overflowLog.packets, overflowLog.origBytes, overflowLog.inlineBytes, overflowLog.artifactDigest)
	}
	if err != nil {
		log.Printf("[comlinkbridge/federation] SubmitRemoteWitnessReview(%s/%s): %v", member, op.TaskName, err)
	} else if receipt != nil {
		if err := o.acknowledgeRemoteTask(swarmID, member, op.TaskName, receipt.Generation, receipt); err != nil {
			log.Printf("[comlinkbridge/federation] witness receipt journal: %v", err)
		}
	}
}

// ReassembleCachedReview losslessly retrieves and verifies a cached oversized
// witness review stored during remote witness delivery for (swarmID, streamID).
func (o *RemoteOperations) ReassembleCachedReview(swarmID, streamID string) (string, bool, error) {
	if o == nil || strings.TrimSpace(streamID) == "" {
		return "", false, nil
	}
	defer runtime.KeepAlive(o)

	store := o.getReviewOverflowStore()
	if store == nil {
		return "", false, nil
	}
	cache := store.packetCache()
	if cache == nil {
		return "", false, ErrPacketCacheClosed
	}
	seal, ok := store.sealFor(swarmID, streamID)
	if !ok {
		return "", false, nil
	}
	full, err := ReassembleReviewFromCache(cache, seal, store.authorPubKey())
	if err != nil {
		return "", true, err
	}
	return full, true, nil
}

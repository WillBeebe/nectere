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
)

const (
	// DefaultKVBrokerMaxBytes caps total ephemeral in-memory KV bytes per broker (64 MiB).
	DefaultKVBrokerMaxBytes int64 = 64 << 20
	// HardKVBrokerMaxBytes is the maximum configurable byte budget (1 GiB).
	HardKVBrokerMaxBytes int64 = 1 << 30
)

// KVEntryMeta describes a same-host KV slice stored in KVBroker.
type KVEntryMeta struct {
	DigestHex        string    `json:"digest_sha256"`
	SwarmID          string    `json:"swarm_id"`
	SenderID         string    `json:"sender_id"`
	TaintID          string    `json:"taint_id"`
	ModelFingerprint string    `json:"model_fingerprint"`
	SeqLen           uint32    `json:"seq_len"`
	ByteSize         uint64    `json:"byte_size"`
	StoredAt         time.Time `json:"stored_at"`
}

// KVBrokerStats summarizes current KVBroker occupancy.
type KVBrokerStats struct {
	Entries   int   `json:"entries"`
	UsedBytes int64 `json:"used_bytes"`
	MaxBytes  int64 `json:"max_bytes"`
}

type kvEntry struct {
	meta KVEntryMeta
	data []byte
}

// KVBroker is a bounded, same-host, in-memory store for ephemeral KV-cache slices
// addressed by SHA-256. Callers pass only a compact 38-token KVRef over Fari v1
// and join sender + receiver into meta.TaintID before exposing the bytes.
type KVBroker struct {
	mu       sync.RWMutex
	maxBytes int64
	used     int64
	entries  map[string]kvEntry
}

// NewKVBroker constructs a KVBroker capped at maxBytes (default 64 MiB).
func NewKVBroker(maxBytes int64) *KVBroker {
	if maxBytes <= 0 {
		maxBytes = DefaultKVBrokerMaxBytes
	}
	if maxBytes > HardKVBrokerMaxBytes {
		maxBytes = HardKVBrokerMaxBytes
	}
	return &KVBroker{
		maxBytes: maxBytes,
		entries:  make(map[string]kvEntry),
	}
}

func kvKey(swarmID, digestHex string) string {
	return swarmID + "\x00" + digestHex
}

// Put stores an immutable clone of data keyed by its SHA-256 digest and returns metadata.
func (b *KVBroker) Put(swarmID, senderID, taintID, modelFP string, seqLen uint32, data []byte) (KVEntryMeta, error) {
	swarmID = strings.TrimSpace(swarmID)
	senderID = strings.TrimSpace(senderID)
	taintID = strings.TrimSpace(taintID)
	modelFP = strings.TrimSpace(modelFP)
	if swarmID == "" || senderID == "" || taintID == "" || modelFP == "" {
		return KVEntryMeta{}, errors.New("latent: kv put requires swarm_id, sender_id, taint_id, and model_fingerprint")
	}
	if len(data) == 0 {
		return KVEntryMeta{}, errors.New("latent: kv slice cannot be empty")
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	key := kvKey(swarmID, digest)

	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.entries[key]; ok {
		if existing.meta.ModelFingerprint != modelFP || existing.meta.SenderID != senderID || existing.meta.TaintID != taintID {
			return KVEntryMeta{}, errors.New("latent: kv digest already bound to different sender, taint, or model")
		}
		return existing.meta, nil
	}
	n := int64(len(data))
	if b.used+n > b.maxBytes {
		return KVEntryMeta{}, fmt.Errorf("latent: kv broker budget exceeded (%d + %d > %d bytes)", b.used, n, b.maxBytes)
	}
	meta := KVEntryMeta{
		DigestHex:        digest,
		SwarmID:          swarmID,
		SenderID:         senderID,
		TaintID:          taintID,
		ModelFingerprint: modelFP,
		SeqLen:           seqLen,
		ByteSize:         uint64(n),
		StoredAt:         time.Now().UTC(),
	}
	b.entries[key] = kvEntry{meta: meta, data: slices.Clone(data)}
	b.used += n
	return meta, nil
}

// Get retrieves an owned clone of a KV slice after checking swarm scope, exact
// model fingerprint match, and SHA-256 integrity.
func (b *KVBroker) Get(swarmID, modelFP, digestHex string) ([]byte, KVEntryMeta, error) {
	if b == nil {
		return nil, KVEntryMeta{}, errors.New("latent: nil kv broker")
	}
	digestHex = strings.ToLower(strings.TrimSpace(digestHex))
	key := kvKey(strings.TrimSpace(swarmID), digestHex)

	b.mu.RLock()
	entry, ok := b.entries[key]
	b.mu.RUnlock()
	if !ok {
		return nil, KVEntryMeta{}, errors.New("latent: kv slice not found")
	}
	if strings.TrimSpace(modelFP) == "" || entry.meta.ModelFingerprint != strings.TrimSpace(modelFP) {
		return nil, KVEntryMeta{}, fmt.Errorf("%w: kv slice model_fingerprint mismatch", ErrLatentPolicyDenied)
	}
	sum := sha256.Sum256(entry.data)
	if hex.EncodeToString(sum[:]) != digestHex {
		return nil, KVEntryMeta{}, errors.New("latent: kv slice SHA-256 integrity failure")
	}
	return slices.Clone(entry.data), entry.meta, nil
}

// DeleteSwarm releases all KV slices belonging to swarmID (or all entries if empty).
func (b *KVBroker) DeleteSwarm(swarmID string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, e := range b.entries {
		if swarmID == "" || e.meta.SwarmID == swarmID {
			b.used -= int64(len(e.data))
			delete(b.entries, k)
		}
	}
	if b.used < 0 {
		b.used = 0
	}
}

// Stats returns current entry count and byte usage.
func (b *KVBroker) Stats() KVBrokerStats {
	if b == nil {
		return KVBrokerStats{}
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return KVBrokerStats{Entries: len(b.entries), UsedBytes: b.used, MaxBytes: b.maxBytes}
}

package comlinkbridge

import (
	"bytes"
	"container/list"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultPacketCacheGoMemLimit matches Nectere's calibrated 128 MiB GOMEMLIMIT ceiling.
	DefaultPacketCacheGoMemLimit int64 = 128 << 20 // 128 MiB

	// DefaultPacketCacheMaxMemoryBytes reserves 1/4 of the 128 MiB GOMEMLIMIT for hot RAM packets.
	DefaultPacketCacheMaxMemoryBytes int64 = DefaultPacketCacheGoMemLimit / 4 // 32 MiB

	DefaultPacketCacheMaxDiskBytes   int64 = 512 << 20 // 512 MiB
	DefaultPacketCacheMaxDiskEntries       = 16384
	DefaultPacketCacheTTL                  = 5 * time.Minute

	packetSpillDirPrefix          = "nectere-packet-cache-"
	packetCacheEntryOverheadBytes = 256
)

var (
	ErrPacketCacheClosed   = errors.New("comlinkbridge: packet cache closed")
	ErrPacketCacheACL      = errors.New("comlinkbridge: packet cache per-swarm ACL denied")
	ErrPacketCacheConflict = errors.New("comlinkbridge: conflicting packet for (stream_id, seq)")
	ErrPacketCacheFull     = errors.New("comlinkbridge: packet cache memory/disk budget exceeded")
	ErrPacketUntrusted     = errors.New("comlinkbridge: packet author key is not trusted or pinned")
)

// PacketCacheConfig configures the bounded content-addressed LRU + disk-spill PacketCache.
type PacketCacheConfig struct {
	BaseDir              string
	SpillDir             string
	DisableDiskSpill     bool
	MaxMemoryBytes       int64
	ProcessMemLimitBytes int64 // optional explicit GOMEMLIMIT override (<=0 reads debug.SetMemoryLimit(-1), capped at 128 MiB)
	MaxMemoryEntries     int
	MaxDiskBytes         int64
	MaxDiskEntries       int
	TTL                  time.Duration
	EnforceSwarmACL      bool
	RequireSwarmID       bool
	NowFn                func() time.Time
	SwarmAuthorizer      func(swarmID, streamID, authorID string, pub ed25519.PublicKey) bool
}

// PacketCacheStats reports live RAM/disk occupancy, ACL rejections, and eviction counters.
type PacketCacheStats struct {
	RAMEntries        int   `json:"ram_entries"`
	DiskEntries       int   `json:"disk_entries"`
	UniqueBlobs       int   `json:"unique_blobs"`
	RAMBytes          int64 `json:"ram_bytes"`
	MaxMemoryBytes    int64 `json:"max_memory_bytes"`
	DiskBytes         int64 `json:"disk_bytes"`
	MaxDiskBytes      int64 `json:"max_disk_bytes"`
	Hits              int64 `json:"hits"`
	DiskHits          int64 `json:"disk_hits"`
	Misses            int64 `json:"misses"`
	Inserts           int64 `json:"inserts"`
	Spills            int64 `json:"spills"`
	TTLEvictions      int64 `json:"ttl_evictions"`
	CapacityEvictions int64 `json:"capacity_evictions"`
	RejectedInserts   int64 `json:"rejected_inserts"`
	ACLRejections     int64 `json:"acl_rejections"`
}

// PacketCacheKey uniquely identifies a packet slot within a swarm stream.
type PacketCacheKey struct {
	SwarmID  string
	StreamID string
	Seq      uint64
}

type packetStreamKey struct {
	SwarmID  string
	StreamID string
}

type packetBlob struct {
	sha256Hex string
	size      int64
	data      []byte
	ramRefs   int
	diskRefs  int
	diskPath  string
}

type packetCacheEntry struct {
	key       PacketCacheKey
	header    SignedPacket
	blob      *packetBlob
	overhead  int64
	inRAM     bool
	createdAt time.Time
	expiresAt time.Time
	lastUsed  time.Time
	lruElem   *list.Element
}

// CalibratePacketCacheMemoryLimit returns a strict RAM byte cap respecting
// processMemLimit (or runtime GOMEMLIMIT via debug.SetMemoryLimit(-1)), bounded
// against DefaultPacketCacheGoMemLimit (128 MiB).
func CalibratePacketCacheMemoryLimit(requestedMax, processMemLimit int64) int64 {
	activeLimit := processMemLimit
	if activeLimit <= 0 || activeLimit == math.MaxInt64 {
		rtLimit := debug.SetMemoryLimit(-1)
		if rtLimit > 0 && rtLimit < math.MaxInt64 {
			activeLimit = rtLimit
		} else {
			activeLimit = DefaultPacketCacheGoMemLimit
		}
	}
	if activeLimit > DefaultPacketCacheGoMemLimit && processMemLimit <= 0 {
		// Never size default packet RAM caps above the 128 MiB baseline target.
		activeLimit = DefaultPacketCacheGoMemLimit
	}
	safeCeiling := max(activeLimit/2, 1)
	if requestedMax <= 0 {
		return min(max(activeLimit/4, 1024), safeCeiling)
	}
	if requestedMax > safeCeiling {
		return safeCeiling
	}
	return requestedMax
}

// PacketCache provides a concurrency-safe, fail-closed, content-addressed two-tier
// (RAM LRU + disk spill) packet store keyed by (streamID, seq) and payloadSHA256,
// with per-swarm ACL scoping, TTL expiration, and bitset MissingRanges queries.
type PacketCache struct {
	mu               sync.Mutex
	closed           bool
	baseDir          string
	spillDir         string
	ownsSpillDir     bool
	dirEnsured       bool
	disableDiskSpill bool

	maxMemoryBytes   int64
	maxMemoryEntries int
	maxDiskBytes     int64
	maxDiskEntries   int
	ttl              time.Duration
	enforceSwarmACL  bool
	requireSwarmID   bool
	nowFn            func() time.Time
	swarmAuthorizer  func(swarmID, streamID, authorID string, pub ed25519.PublicKey) bool

	entries       map[PacketCacheKey]*packetCacheEntry
	streams       map[packetStreamKey]map[uint64]*packetCacheEntry
	streamSwarms  map[string]string
	digestEntries map[string]map[PacketCacheKey]*packetCacheEntry
	blobs         map[string]*packetBlob
	ramLRU        *list.List // front = MRU, back = LRU
	diskLRU       *list.List // front = MRU, back = LRU

	ramBytes  int64
	diskBytes int64

	allowedSwarms  map[string]bool
	revokedSwarms  map[string]bool
	trustedAuthors map[string]map[string][]ed25519.PublicKey // swarmID -> authorID ("" = any in swarm) -> keys
	manifests      map[packetStreamKey]PacketManifest

	hits              int64
	diskHits          int64
	misses            int64
	inserts           int64
	spills            int64
	ttlEvictions      int64
	capacityEvictions int64
	rejectedInserts   atomic.Int64
	aclRejections     atomic.Int64
}

// NewPacketCache constructs a bounded content-addressed PacketCache.
func NewPacketCache(cfg PacketCacheConfig) (*PacketCache, error) {
	maxMem := CalibratePacketCacheMemoryLimit(cfg.MaxMemoryBytes, cfg.ProcessMemLimitBytes)
	maxDisk := cfg.MaxDiskBytes
	if maxDisk <= 0 && !cfg.DisableDiskSpill {
		maxDisk = DefaultPacketCacheMaxDiskBytes
	}
	maxDiskEntries := cfg.MaxDiskEntries
	if maxDiskEntries <= 0 && !cfg.DisableDiskSpill {
		maxDiskEntries = DefaultPacketCacheMaxDiskEntries
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = DefaultPacketCacheTTL
	}
	nowFn := cfg.NowFn
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	baseDir := strings.TrimSpace(cfg.BaseDir)
	if baseDir != "" {
		baseDir = filepath.Clean(baseDir)
	}
	spillDir := strings.TrimSpace(cfg.SpillDir)
	ownsSpill := spillDir == "" && !cfg.DisableDiskSpill
	if spillDir != "" {
		spillDir = filepath.Clean(spillDir)
	}

	return &PacketCache{
		baseDir:          baseDir,
		spillDir:         spillDir,
		ownsSpillDir:     ownsSpill,
		disableDiskSpill: cfg.DisableDiskSpill,
		maxMemoryBytes:   maxMem,
		maxMemoryEntries: cfg.MaxMemoryEntries,
		maxDiskBytes:     maxDisk,
		maxDiskEntries:   maxDiskEntries,
		ttl:              ttl,
		enforceSwarmACL:  cfg.EnforceSwarmACL,
		requireSwarmID:   cfg.RequireSwarmID,
		nowFn:            nowFn,
		swarmAuthorizer:  cfg.SwarmAuthorizer,
		entries:          make(map[PacketCacheKey]*packetCacheEntry),
		streams:          make(map[packetStreamKey]map[uint64]*packetCacheEntry),
		streamSwarms:     make(map[string]string),
		digestEntries:    make(map[string]map[PacketCacheKey]*packetCacheEntry),
		blobs:            make(map[string]*packetBlob),
		ramLRU:           list.New(),
		diskLRU:          list.New(),
		allowedSwarms:    make(map[string]bool),
		revokedSwarms:    make(map[string]bool),
		trustedAuthors:   make(map[string]map[string][]ed25519.PublicKey),
		manifests:        make(map[packetStreamKey]PacketManifest),
	}, nil
}

func (c *PacketCache) nowUTC() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn().UTC()
	}
	return time.Now().UTC()
}

// SpillDir returns the active disk-spill directory path (empty until the first
// disk spill initializes a lazy temp directory when SpillDir was omitted).
func (c *PacketCache) SpillDir() string {
	if c == nil {
		return ""
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.spillDir
}

// AllowSwarm authorizes swarmID and optionally pins trusted Ed25519 author keys for it.
func (c *PacketCache) AllowSwarm(swarmID string, trustedAuthors ...ed25519.PublicKey) error {
	if c == nil {
		return ErrPacketCacheClosed
	}
	if !validPacketToken(swarmID, false) {
		return fmt.Errorf("%w: invalid swarm_id %q", ErrPacketCacheACL, swarmID)
	}
	for _, pub := range trustedAuthors {
		if err := validateEd25519PublicKey(pub); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrPacketCacheClosed
	}
	delete(c.revokedSwarms, swarmID)
	c.allowedSwarms[swarmID] = true
	for _, pub := range trustedAuthors {
		c.addTrustedAuthorLocked(swarmID, "", pub)
	}
	return nil
}

// RevokeSwarm revokes access to swarmID and purges all cached packets and manifests for it.
func (c *PacketCache) RevokeSwarm(swarmID string) int {
	if c == nil || swarmID == "" {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0
	}
	delete(c.allowedSwarms, swarmID)
	delete(c.trustedAuthors, swarmID)
	c.revokedSwarms[swarmID] = true

	for sk := range c.manifests {
		if sk.SwarmID == swarmID {
			delete(c.manifests, sk)
			if len(c.streams[sk]) == 0 && c.streamSwarms[sk.StreamID] == swarmID {
				delete(c.streamSwarms, sk.StreamID)
			}
		}
	}
	var toRemove []*packetCacheEntry
	for k, ent := range c.entries {
		if k.SwarmID == swarmID {
			toRemove = append(toRemove, ent)
		}
	}
	for _, ent := range toRemove {
		c.deleteEntryLocked(ent, false, false)
	}
	return len(toRemove)
}

// RegisterTrustedAuthor pins pub for (swarmID, authorID). If authorID == "", pub is trusted for any author in swarmID.
func (c *PacketCache) RegisterTrustedAuthor(swarmID, authorID string, pub ed25519.PublicKey) error {
	if c == nil {
		return ErrPacketCacheClosed
	}
	if !validPacketToken(swarmID, true) || !validPacketToken(authorID, true) {
		return fmt.Errorf("%w: invalid swarm/author id", ErrPacketCacheACL)
	}
	if err := validateEd25519PublicKey(pub); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrPacketCacheClosed
	}
	if swarmID != "" && c.revokedSwarms[swarmID] {
		return fmt.Errorf("%w: swarm %q revoked", ErrPacketCacheACL, swarmID)
	}
	c.addTrustedAuthorLocked(swarmID, authorID, pub)
	return nil
}

func (c *PacketCache) addTrustedAuthorLocked(swarmID, authorID string, pub ed25519.PublicKey) {
	byAuthor := c.trustedAuthors[swarmID]
	if byAuthor == nil {
		byAuthor = make(map[string][]ed25519.PublicKey)
		c.trustedAuthors[swarmID] = byAuthor
	}
	for _, existing := range byAuthor[authorID] {
		if bytes.Equal(existing, pub) {
			return
		}
	}
	byAuthor[authorID] = append(byAuthor[authorID], slices.Clone(pub))
}

func (c *PacketCache) resolveTrustedKeysLocked(swarmID, authorID string) []ed25519.PublicKey {
	var out []ed25519.PublicKey
	appendKeys := func(s string) {
		byAuthor := c.trustedAuthors[s]
		if byAuthor == nil {
			return
		}
		if authorID != "" {
			for _, k := range byAuthor[authorID] {
				out = append(out, slices.Clone(k))
			}
		}
		for _, k := range byAuthor[""] {
			out = append(out, slices.Clone(k))
		}
	}
	appendKeys(swarmID)
	if swarmID != "" {
		appendKeys("")
	}
	return out
}

func (c *PacketCache) checkAccessLocked(swarmID, streamID, authorID string, pub ed25519.PublicKey) error {
	if c.requireSwarmID && swarmID == "" {
		c.aclRejections.Add(1)
		return fmt.Errorf("%w: swarm_id is required", ErrPacketCacheACL)
	}
	if swarmID != "" && c.revokedSwarms[swarmID] {
		c.aclRejections.Add(1)
		return fmt.Errorf("%w: swarm %q is revoked", ErrPacketCacheACL, swarmID)
	}
	if c.enforceSwarmACL && !c.allowedSwarms[swarmID] {
		c.aclRejections.Add(1)
		return fmt.Errorf("%w: swarm %q not allowlisted", ErrPacketCacheACL, swarmID)
	}
	if streamID != "" {
		if ownerSwarm, bound := c.streamSwarms[streamID]; bound && ownerSwarm != swarmID {
			c.aclRejections.Add(1)
			return fmt.Errorf("%w: stream %q belongs to another swarm", ErrPacketCacheACL, streamID)
		}
	}
	if c.swarmAuthorizer != nil && !c.swarmAuthorizer(swarmID, streamID, authorID, pub) {
		c.aclRejections.Add(1)
		return fmt.Errorf("%w: authorizer denied swarm %q stream %q", ErrPacketCacheACL, swarmID, streamID)
	}
	return nil
}

// RegisterManifest verifies and pins a signed PacketManifest for (swarmID, manifest.StreamID)
// and retroactively checks any already-cached packets for that stream, evicting mismatches.
func (c *PacketCache) RegisterManifest(swarmID string, manifest PacketManifest, expectedAuthorPub ed25519.PublicKey) error {
	if c == nil {
		return ErrPacketCacheClosed
	}
	if manifest.SwarmID != swarmID {
		c.aclRejections.Add(1)
		return fmt.Errorf("%w: manifest swarm_id %q != %q", ErrPacketCacheACL, manifest.SwarmID, swarmID)
	}
	if err := VerifyPacketManifest(manifest, expectedAuthorPub); err != nil {
		c.rejectedInserts.Add(1)
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrPacketCacheClosed
	}
	if err := c.checkAccessLocked(swarmID, manifest.StreamID, manifest.AuthorID, expectedAuthorPub); err != nil {
		return err
	}
	sk := packetStreamKey{SwarmID: swarmID, StreamID: manifest.StreamID}
	if existing, exists := c.manifests[sk]; exists {
		if existing.MerkleRoot != "" && manifest.MerkleRoot != "" && existing.MerkleRoot != manifest.MerkleRoot {
			c.rejectedInserts.Add(1)
			return fmt.Errorf("%w: conflicting manifest merkle_root for stream %q", ErrPacketCacheConflict, manifest.StreamID)
		}
		if !bytes.Equal(existing.AuthorPubKey, manifest.AuthorPubKey) {
			c.rejectedInserts.Add(1)
			return fmt.Errorf("%w: conflicting manifest author for stream %q", ErrPacketCacheConflict, manifest.StreamID)
		}
	}

	// Retroactively validate any packets that arrived before the manifest.
	var badEntries []*packetCacheEntry
	var mismatchErr error
	for _, ent := range c.streams[sk] {
		if err := verifyHeaderAgainstManifest(ent.header, manifest); err != nil {
			badEntries = append(badEntries, ent)
			if mismatchErr == nil {
				mismatchErr = err
			}
		}
	}
	for _, bad := range badEntries {
		c.deleteEntryLocked(bad, false, false)
	}
	if mismatchErr != nil {
		c.rejectedInserts.Add(1)
		return mismatchErr
	}

	c.manifests[sk] = manifest.Clone()
	c.streamSwarms[manifest.StreamID] = swarmID
	return nil
}

func verifyHeaderAgainstManifest(pkt SignedPacket, manifest PacketManifest) error {
	if pkt.StreamID != manifest.StreamID || pkt.SwarmID != manifest.SwarmID || pkt.Kind != manifest.Kind {
		return fmt.Errorf("%w: packet metadata mismatch against manifest", ErrPacketManifest)
	}
	if manifest.TaskID != "" && pkt.TaskID != manifest.TaskID {
		return fmt.Errorf("%w: packet task_id mismatch against manifest", ErrPacketManifest)
	}
	if manifest.Generation > 0 && pkt.Generation != manifest.Generation {
		return fmt.Errorf("%w: packet generation mismatch against manifest", ErrPacketManifest)
	}
	if subtle.ConstantTimeCompare(pkt.AuthorPubKey, manifest.AuthorPubKey) != 1 {
		return fmt.Errorf("%w: packet author mismatch against manifest", ErrPacketSignature)
	}
	if manifest.TotalPackets > 0 && pkt.Seq >= manifest.TotalPackets {
		return fmt.Errorf("%w: seq %d >= manifest total_packets %d", ErrPacketManifest, pkt.Seq, manifest.TotalPackets)
	}
	if manifest.MerkleRoot != "" {
		if err := VerifySignedPacketMerkleProof(pkt, manifest.MerkleRoot, manifest.TotalPackets); err != nil {
			return err
		}
	}
	return nil
}

// Insert verifies pkt's SHA-256 digest and Ed25519 signature BEFORE touching cache state
// and inserts it under (pkt.SwarmID, pkt.StreamID, pkt.Seq) and pkt.PayloadSHA256.
// If expectedAuthorPub is nil, PacketCache requires a pinned trusted author key for pkt's swarm.
func (c *PacketCache) Insert(pkt SignedPacket, expectedAuthorPub ed25519.PublicKey) (bool, error) {
	return c.InsertForSwarm(pkt.SwarmID, pkt, expectedAuthorPub)
}

// InsertForSwarm enforces that pkt belongs to swarmID and verifies cryptography fail-closed before insert.
func (c *PacketCache) InsertForSwarm(swarmID string, pkt SignedPacket, expectedAuthorPub ed25519.PublicKey) (bool, error) {
	if c == nil {
		return false, ErrPacketCacheClosed
	}
	if pkt.SwarmID != swarmID {
		c.aclRejections.Add(1)
		return false, fmt.Errorf("%w: packet swarm_id %q != expected %q", ErrPacketCacheACL, pkt.SwarmID, swarmID)
	}

	// Fail-closed structural, SHA-256, Merkle self-check, and Ed25519 signature check BEFORE acquiring c.mu.
	if err := pkt.Validate(); err != nil {
		c.rejectedInserts.Add(1)
		return false, err
	}
	if len(expectedAuthorPub) > 0 {
		if err := VerifyPacket(pkt, expectedAuthorPub); err != nil {
			c.rejectedInserts.Add(1)
			return false, err
		}
	} else {
		c.mu.Lock()
		candidates := c.resolveTrustedKeysLocked(swarmID, pkt.AuthorID)
		c.mu.Unlock()
		if len(candidates) == 0 {
			c.rejectedInserts.Add(1)
			return false, ErrPacketUntrusted
		}
		verified := false
		for _, cand := range candidates {
			if VerifyPacket(pkt, cand) == nil {
				verified = true
				expectedAuthorPub = cand
				break
			}
		}
		if !verified {
			c.rejectedInserts.Add(1)
			return false, fmt.Errorf("%w: no pinned author key matched packet signature", ErrPacketSignature)
		}
	}

	if pkt.MerkleProof != nil && pkt.MerkleProof.Root != "" {
		if err := VerifySignedPacketMerkleProof(pkt, pkt.MerkleProof.Root, pkt.Total); err != nil {
			c.rejectedInserts.Add(1)
			return false, err
		}
	}

	pktHash := pkt.PacketHash()
	if pktHash == "" {
		c.rejectedInserts.Add(1)
		return false, fmt.Errorf("%w: failed to compute packet hash", ErrInvalidPacket)
	}
	payloadClone := slices.Clone(pkt.Payload)
	headerClone := pkt.HeaderCopy()
	overhead := packetEntryOverhead(headerClone)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false, ErrPacketCacheClosed
	}
	now := c.nowUTC()
	c.evictExpiredLocked(now)

	if err := c.checkAccessLocked(swarmID, headerClone.StreamID, headerClone.AuthorID, expectedAuthorPub); err != nil {
		return false, err
	}

	sk := packetStreamKey{SwarmID: swarmID, StreamID: headerClone.StreamID}
	if manifest, hasManifest := c.manifests[sk]; hasManifest {
		if err := verifyHeaderAgainstManifest(headerClone, manifest); err != nil {
			c.rejectedInserts.Add(1)
			return false, err
		}
	}

	key := PacketCacheKey{SwarmID: swarmID, StreamID: headerClone.StreamID, Seq: headerClone.Seq}
	if existing, exists := c.entries[key]; exists {
		if existing.header.PayloadSHA256 != headerClone.PayloadSHA256 ||
			existing.header.PacketHash() != pktHash ||
			!bytes.Equal(existing.header.AuthorPubKey, headerClone.AuthorPubKey) {
			c.rejectedInserts.Add(1)
			return false, fmt.Errorf("%w: conflicting packet at (%s, %d)", ErrPacketCacheConflict, headerClone.StreamID, headerClone.Seq)
		}
		existing.lastUsed = now
		existing.expiresAt = now.Add(c.ttl)
		if existing.inRAM && existing.lruElem != nil {
			c.ramLRU.MoveToFront(existing.lruElem)
		} else if !existing.inRAM && existing.lruElem != nil {
			c.diskLRU.MoveToFront(existing.lruElem)
		}
		return false, nil
	}

	blob := c.blobs[headerClone.PayloadSHA256]
	if blob == nil {
		blob = &packetBlob{
			sha256Hex: headerClone.PayloadSHA256,
			size:      int64(len(payloadClone)),
		}
		c.blobs[headerClone.PayloadSHA256] = blob
	}

	neededRAM, placeInRAM, err := c.reserveRAMForBlobLocked(blob, overhead, nil)
	if err != nil {
		if c.disableDiskSpill {
			c.cleanupOrphanBlobLocked(blob)
			return false, err
		}
		placeInRAM = false
	}

	if !placeInRAM {
		if c.disableDiskSpill {
			c.cleanupOrphanBlobLocked(blob)
			return false, fmt.Errorf("%w: entry (%d bytes) exceeds memory cap %d", ErrPacketCacheFull, neededRAM, c.maxMemoryBytes)
		}
		ent := &packetCacheEntry{
			key:       key,
			header:    headerClone,
			blob:      blob,
			overhead:  overhead,
			inRAM:     false,
			createdAt: now,
			expiresAt: now.Add(c.ttl),
			lastUsed:  now,
		}
		if err := c.attachToDiskLocked(ent, payloadClone); err != nil {
			c.cleanupOrphanBlobLocked(blob)
			return false, err
		}
		c.indexEntryLocked(ent)
		c.inserts++
		return true, nil
	}

	// Eviction inside reserveRAMForBlobLocked may have dropped all prior refs to
	// blob and removed it from c.blobs; ensure it stays indexed before adding ref.
	c.blobs[blob.sha256Hex] = blob
	if blob.ramRefs == 0 {
		blob.data = payloadClone
	}
	blob.ramRefs++
	ent := &packetCacheEntry{
		key:       key,
		header:    headerClone,
		blob:      blob,
		overhead:  overhead,
		inRAM:     true,
		createdAt: now,
		expiresAt: now.Add(c.ttl),
		lastUsed:  now,
	}
	ent.lruElem = c.ramLRU.PushFront(ent)
	c.ramBytes += neededRAM
	c.indexEntryLocked(ent)
	c.inserts++
	return true, nil
}

func (c *PacketCache) indexEntryLocked(ent *packetCacheEntry) {
	c.entries[ent.key] = ent
	sk := packetStreamKey{SwarmID: ent.key.SwarmID, StreamID: ent.key.StreamID}
	st := c.streams[sk]
	if st == nil {
		st = make(map[uint64]*packetCacheEntry)
		c.streams[sk] = st
	}
	st[ent.key.Seq] = ent
	c.streamSwarms[ent.key.StreamID] = ent.key.SwarmID

	byDigest := c.digestEntries[ent.header.PayloadSHA256]
	if byDigest == nil {
		byDigest = make(map[PacketCacheKey]*packetCacheEntry)
		c.digestEntries[ent.header.PayloadSHA256] = byDigest
	}
	byDigest[ent.key] = ent
}

// reserveRAMForBlobLocked reserves RAM for an entry with `overhead` referencing
// `blob`, looping after makeRAMRoomLocked in case eviction dropped another RAM
// ref to `blob` to 0 and changed its required RAM by `blob.size`.
func (c *PacketCache) reserveRAMForBlobLocked(blob *packetBlob, overhead int64, exclude *packetCacheEntry) (int64, bool, error) {
	if c.maxMemoryEntries > 0 && c.maxMemoryEntries < 1 {
		return overhead, false, nil
	}
	for {
		additionalBlobRAM := int64(0)
		if blob.ramRefs == 0 {
			additionalBlobRAM = blob.size
		}
		neededRAM := overhead + additionalBlobRAM
		if neededRAM > c.maxMemoryBytes {
			return neededRAM, false, nil
		}
		fitsBytes := c.ramBytes+neededRAM <= c.maxMemoryBytes
		fitsEntries := c.maxMemoryEntries == 0 || c.ramLRU.Len()+1 <= c.maxMemoryEntries
		if fitsBytes && fitsEntries {
			return neededRAM, true, nil
		}
		if err := c.makeRAMRoomLocked(neededRAM, 1, exclude); err != nil {
			return neededRAM, false, err
		}
	}
}

func (c *PacketCache) makeRAMRoomLocked(neededRAM int64, extraEntries int, exclude *packetCacheEntry) error {
	for (c.ramBytes+neededRAM > c.maxMemoryBytes ||
		(c.maxMemoryEntries > 0 && c.ramLRU.Len()+extraEntries > c.maxMemoryEntries)) &&
		c.ramLRU.Len() > 0 {
		victim := c.pickRAMVictimLocked(exclude)
		if victim == nil {
			break
		}
		if err := c.evictOrSpillRAMEntryLocked(victim); err != nil {
			return err
		}
	}
	if c.ramBytes+neededRAM > c.maxMemoryBytes ||
		(c.maxMemoryEntries > 0 && c.ramLRU.Len()+extraEntries > c.maxMemoryEntries) {
		return fmt.Errorf("%w: unable to reserve %d RAM bytes (cap=%d)", ErrPacketCacheFull, neededRAM, c.maxMemoryBytes)
	}
	return nil
}

func (c *PacketCache) pickRAMVictimLocked(exclude *packetCacheEntry) *packetCacheEntry {
	for elem := c.ramLRU.Back(); elem != nil; elem = elem.Prev() {
		ent := elem.Value.(*packetCacheEntry)
		if ent != exclude {
			return ent
		}
	}
	return nil
}

func (c *PacketCache) evictOrSpillRAMEntryLocked(ent *packetCacheEntry) error {
	if c.disableDiskSpill {
		c.deleteEntryLocked(ent, false, true)
		return nil
	}
	// Copy data before decrementing RAM ref because attachToDiskLocked needs payload bytes.
	payload := ent.blob.data
	if payload == nil && ent.blob.size > 0 && ent.blob.diskPath != "" {
		raw, err := os.ReadFile(ent.blob.diskPath)
		if err != nil {
			c.deleteEntryLocked(ent, false, true)
			return nil
		}
		payload = raw
	}
	if err := c.spillEntryFromRAMLocked(ent, payload); err != nil {
		// Fail open on disk spill capacity by evicting victim rather than failing RAM bounds.
		c.deleteEntryLocked(ent, false, true)
		return nil
	}
	c.spills++
	return nil
}

func (c *PacketCache) spillEntryFromRAMLocked(ent *packetCacheEntry, payload []byte) error {
	if err := c.attachToDiskLocked(ent, payload); err != nil {
		return err
	}
	if ent.lruElem != nil {
		c.ramLRU.Remove(ent.lruElem)
		ent.lruElem = nil
	}
	ent.inRAM = false
	c.ramBytes = max(c.ramBytes-ent.overhead, 0)
	ent.blob.ramRefs--
	if ent.blob.ramRefs <= 0 {
		ent.blob.ramRefs = 0
		ent.blob.data = nil
		c.ramBytes = max(c.ramBytes-ent.blob.size, 0)
	}
	ent.lruElem = c.diskLRU.PushFront(ent)
	return nil
}

func (c *PacketCache) attachToDiskLocked(ent *packetCacheEntry, payload []byte) error {
	blob := ent.blob
	var needNewFile bool
	var addDiskBytes int64
	for {
		needNewFile = blob.diskRefs == 0 || blob.diskPath == ""
		addDiskBytes = 0
		if needNewFile {
			addDiskBytes = blob.size
		}
		if c.maxDiskBytes > 0 && addDiskBytes > c.maxDiskBytes {
			return fmt.Errorf("%w: blob size %d exceeds disk cap %d", ErrPacketCacheFull, addDiskBytes, c.maxDiskBytes)
		}
		fitsBytes := c.maxDiskBytes <= 0 || c.diskBytes+addDiskBytes <= c.maxDiskBytes
		fitsEntries := c.maxDiskEntries <= 0 || c.diskLRU.Len()+1 <= c.maxDiskEntries
		if fitsBytes && fitsEntries {
			break
		}
		if c.diskLRU.Len() == 0 {
			return fmt.Errorf("%w: disk cap %d exceeded", ErrPacketCacheFull, c.maxDiskBytes)
		}
		back := c.diskLRU.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*packetCacheEntry)
		c.deleteEntryLocked(victim, false, true)
	}
	if c.maxDiskBytes > 0 && c.diskBytes+addDiskBytes > c.maxDiskBytes {
		return fmt.Errorf("%w: disk cap %d exceeded", ErrPacketCacheFull, c.maxDiskBytes)
	}
	if c.maxDiskEntries > 0 && c.diskLRU.Len()+1 > c.maxDiskEntries {
		return fmt.Errorf("%w: disk entry cap %d exceeded", ErrPacketCacheFull, c.maxDiskEntries)
	}

	if needNewFile {
		dir, err := c.ensureSpillDirLocked()
		if err != nil {
			return err
		}
		target := filepath.Join(dir, blob.sha256Hex+".bin")
		if err := writeSpillFileAtomic(dir, target, payload); err != nil {
			return err
		}
		blob.diskPath = target
		c.diskBytes += blob.size
	}
	// Eviction may have orphaned and deleted blob from c.blobs before rewriting.
	c.blobs[blob.sha256Hex] = blob
	blob.diskRefs++
	if !ent.inRAM && ent.lruElem == nil {
		ent.lruElem = c.diskLRU.PushFront(ent)
	}
	return nil
}

func (c *PacketCache) ensureSpillDirLocked() (string, error) {
	if c.closed {
		return "", ErrPacketCacheClosed
	}
	if c.ownsSpillDir {
		if c.spillDir != "" && c.dirEnsured {
			return c.spillDir, nil
		}
		if c.baseDir != "" {
			if err := os.MkdirAll(c.baseDir, 0o700); err != nil {
				return "", fmt.Errorf("create packet cache base dir: %w", err)
			}
		}
		dir, err := os.MkdirTemp(c.baseDir, packetSpillDirPrefix+"*")
		if err != nil {
			return "", fmt.Errorf("create packet cache spill dir: %w", err)
		}
		_ = os.Chmod(dir, 0o700)
		c.spillDir = dir
		c.dirEnsured = true
		return dir, nil
	}
	if !c.dirEnsured {
		if err := os.MkdirAll(c.spillDir, 0o700); err != nil {
			return "", fmt.Errorf("create packet cache spill dir: %w", err)
		}
		c.dirEnsured = true
	}
	return c.spillDir, nil
}

func writeSpillFileAtomic(dir, target string, payload []byte) error {
	f, err := os.CreateTemp(dir, "spill-*.tmp")
	if err != nil {
		return fmt.Errorf("create packet spill temp file: %w", err)
	}
	tmpPath := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if err := f.Chmod(0o600); err != nil {
		return fmt.Errorf("chmod packet spill temp file: %w", err)
	}
	if len(payload) > 0 {
		if _, err := f.Write(payload); err != nil {
			return fmt.Errorf("write packet spill temp file: %w", err)
		}
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close packet spill temp file: %w", err)
	}
	if err := os.Rename(tmpPath, target); err != nil {
		return fmt.Errorf("rename packet spill file: %w", err)
	}
	cleanup = false
	return nil
}

// Get retrieves a non-expired, ACL-authorized packet by (swarmID, streamID, seq).
func (c *PacketCache) Get(swarmID, streamID string, seq uint64) (SignedPacket, bool, error) {
	if c == nil {
		return SignedPacket{}, false, ErrPacketCacheClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return SignedPacket{}, false, ErrPacketCacheClosed
	}
	now := c.nowUTC()
	c.evictExpiredLocked(now)

	if err := c.checkAccessLocked(swarmID, streamID, "", nil); err != nil {
		return SignedPacket{}, false, err
	}
	ent, ok := c.entries[PacketCacheKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}]
	if !ok {
		c.misses++
		return SignedPacket{}, false, nil
	}
	return c.materializeEntryLocked(ent, now)
}

// GetBySHA256 retrieves a non-expired packet matching payloadSHA256 strictly within swarmID's ACL scope.
func (c *PacketCache) GetBySHA256(swarmID, payloadSHA256 string) (SignedPacket, bool, error) {
	if c == nil {
		return SignedPacket{}, false, ErrPacketCacheClosed
	}
	if !isValidSHA256Hex(payloadSHA256) {
		return SignedPacket{}, false, fmt.Errorf("%w: malformed payload_sha256", ErrPacketDigest)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return SignedPacket{}, false, ErrPacketCacheClosed
	}
	now := c.nowUTC()
	c.evictExpiredLocked(now)

	if err := c.checkAccessLocked(swarmID, "", "", nil); err != nil {
		return SignedPacket{}, false, err
	}
	byDigest := c.digestEntries[payloadSHA256]
	var chosen *packetCacheEntry
	for k, ent := range byDigest {
		if k.SwarmID != swarmID {
			continue
		}
		if chosen == nil || ent.lastUsed.After(chosen.lastUsed) {
			chosen = ent
		}
	}
	if chosen == nil {
		c.misses++
		return SignedPacket{}, false, nil
	}
	return c.materializeEntryLocked(chosen, now)
}

// GetPayloadBySHA256 returns only the verified payload bytes matching payloadSHA256 inside swarmID's ACL scope.
func (c *PacketCache) GetPayloadBySHA256(swarmID, payloadSHA256 string) ([]byte, bool, error) {
	pkt, ok, err := c.GetBySHA256(swarmID, payloadSHA256)
	if !ok || err != nil {
		return nil, ok, err
	}
	return pkt.Payload, true, nil
}

// Has reports whether a non-expired packet exists at (swarmID, streamID, seq) inside swarmID's ACL scope.
func (c *PacketCache) Has(swarmID, streamID string, seq uint64) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.evictExpiredLocked(c.nowUTC())
	if c.checkAccessLocked(swarmID, streamID, "", nil) != nil {
		return false
	}
	_, ok := c.entries[PacketCacheKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}]
	return ok
}

func (c *PacketCache) materializeEntryLocked(ent *packetCacheEntry, now time.Time) (SignedPacket, bool, error) {
	ent.lastUsed = now
	if ent.inRAM {
		if ent.lruElem != nil {
			c.ramLRU.MoveToFront(ent.lruElem)
		}
		out := ent.header.Clone()
		out.Payload = slices.Clone(ent.blob.data)
		c.hits++
		return out, true, nil
	}

	// Disk tier hit: read and verify SHA-256 against blob digest fail-closed.
	var payload []byte
	if ent.blob.ramRefs > 0 && ent.blob.data != nil {
		payload = slices.Clone(ent.blob.data)
	} else {
		raw, err := os.ReadFile(ent.blob.diskPath)
		if err != nil {
			c.deleteEntryLocked(ent, false, false)
			c.misses++
			return SignedPacket{}, false, fmt.Errorf("%w: read spilled packet: %v", ErrInvalidPacket, err)
		}
		sum := sha256.Sum256(raw)
		gotHex := hex.EncodeToString(sum[:])
		if subtle.ConstantTimeCompare([]byte(gotHex), []byte(ent.blob.sha256Hex)) != 1 {
			c.deleteEntryLocked(ent, false, false)
			c.misses++
			return SignedPacket{}, false, fmt.Errorf("%w: spilled payload digest mismatch", ErrPacketDigest)
		}
		payload = raw
	}

	// Promote back to RAM LRU if it fits within the RAM cap.
	// Detach from diskLRU before reserveRAMForBlobLocked so disk eviction during
	// promotion can never select ent itself.
	if ent.lruElem != nil {
		c.diskLRU.Remove(ent.lruElem)
		ent.lruElem = nil
	}
	neededRAM, canPromote, err := c.reserveRAMForBlobLocked(ent.blob, ent.overhead, ent)
	if err == nil && canPromote {
		c.blobs[ent.blob.sha256Hex] = ent.blob
		ent.blob.diskRefs--
		if ent.blob.diskRefs <= 0 {
			ent.blob.diskRefs = 0
			c.removeBlobDiskFileLocked(ent.blob)
		}
		if ent.blob.ramRefs == 0 {
			ent.blob.data = slices.Clone(payload)
		}
		ent.blob.ramRefs++
		ent.inRAM = true
		ent.lruElem = c.ramLRU.PushFront(ent)
		c.ramBytes += neededRAM
	} else {
		ent.lruElem = c.diskLRU.PushFront(ent)
		for c.maxDiskEntries > 0 && c.diskLRU.Len() > c.maxDiskEntries {
			back := c.diskLRU.Back()
			if back == nil || back.Value.(*packetCacheEntry) == ent {
				break
			}
			c.deleteEntryLocked(back.Value.(*packetCacheEntry), false, true)
		}
	}

	out := ent.header.Clone()
	out.Payload = payload
	c.hits++
	c.diskHits++
	return out, true, nil
}

// MissingRanges returns the sorted coalesced missing [Start, End) intervals in [0, total)
// for an unscoped streamID (failing closed if RequireSwarmID or EnforceSwarmACL is enabled).
func (c *PacketCache) MissingRanges(streamID string, total uint64) ([]PacketRange, error) {
	return c.MissingRangesScoped("", streamID, total)
}

// MissingRangesScoped builds an in-memory presence bitset over [0, total) for (swarmID, streamID)
// and returns all missing [Start, End) packet ranges, respecting TTL eviction and per-swarm ACLs.
func (c *PacketCache) MissingRangesScoped(swarmID, streamID string, total uint64) ([]PacketRange, error) {
	bitset, err := c.PresenceBitsetScoped(swarmID, streamID, total)
	if err != nil {
		return nil, err
	}
	return BitsetMissingRanges(0, total, bitset)
}

// PresenceBitsetScoped returns the canonical LSB-first presence bitset over [0, total)
// for all non-expired packets cached in (swarmID, streamID).
func (c *PacketCache) PresenceBitsetScoped(swarmID, streamID string, total uint64) ([]byte, error) {
	if c == nil {
		return nil, ErrPacketCacheClosed
	}
	if !validPacketToken(streamID, false) {
		return nil, fmt.Errorf("%w: invalid stream_id", ErrInvalidPacket)
	}
	if total > MaxPacketStreamCount {
		return nil, fmt.Errorf("%w: total %d exceeds max %d", ErrInvalidPacket, total, MaxPacketStreamCount)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrPacketCacheClosed
	}
	c.evictExpiredLocked(c.nowUTC())
	if err := c.checkAccessLocked(swarmID, streamID, "", nil); err != nil {
		return nil, err
	}
	if total == 0 {
		return nil, nil
	}
	bitset := make([]byte, (total+7)/8)
	st := c.streams[packetStreamKey{SwarmID: swarmID, StreamID: streamID}]
	for seq := range st {
		if seq < total {
			bitset[seq/8] |= 1 << (seq % 8)
		}
	}
	return bitset, nil
}

// HavePacketScoped builds an OpPacketHave payload for (swarmID, streamID) over [0, total).
func (c *PacketCache) HavePacketScoped(swarmID, streamID string, total uint64, encoding PacketBitsetEncoding) (PacketHave, error) {
	if encoding == "" {
		encoding = BitsetEncodingAuto
	}
	bitset, err := c.PresenceBitsetScoped(swarmID, streamID, total)
	if err != nil {
		return PacketHave{}, err
	}
	return newPacketHaveFromBitset(streamID, swarmID, 0, total, bitset, encoding)
}

// BuildAckScoped builds a cumulative + selective OpPacketAck payload for (swarmID, streamID) over [0, total).
func (c *PacketCache) BuildAckScoped(swarmID, streamID string, total uint64, echoTimestampMs int64, encoding PacketBitsetEncoding) (PacketAck, error) {
	bitset, err := c.PresenceBitsetScoped(swarmID, streamID, total)
	if err != nil {
		return PacketAck{}, err
	}
	seqs, err := DecodeSeqsFromBitset(0, total, bitset)
	if err != nil {
		return PacketAck{}, err
	}
	return NewPacketAckFromSeqs(streamID, swarmID, total, seqs, echoTimestampMs, c.nowUTC().UnixMilli(), encoding)
}

// EvictExpired removes all entries whose TTL has elapsed and frees their RAM and spill files.
func (c *PacketCache) EvictExpired() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0
	}
	return c.evictExpiredLocked(c.nowUTC())
}

func (c *PacketCache) evictExpiredLocked(now time.Time) int {
	evicted := 0
	var expired []*packetCacheEntry
	for _, ent := range c.entries {
		if !ent.expiresAt.IsZero() && !now.Before(ent.expiresAt) {
			expired = append(expired, ent)
		}
	}
	for _, ent := range expired {
		c.deleteEntryLocked(ent, true, false)
		evicted++
	}
	return evicted
}

// DeleteStream removes all cached entries and manifest for (swarmID, streamID), enforcing ACL checks.
func (c *PacketCache) DeleteStream(swarmID, streamID string) (int, error) {
	if c == nil {
		return 0, ErrPacketCacheClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, ErrPacketCacheClosed
	}
	if err := c.checkAccessLocked(swarmID, streamID, "", nil); err != nil {
		return 0, err
	}
	sk := packetStreamKey{SwarmID: swarmID, StreamID: streamID}
	delete(c.manifests, sk)
	st := c.streams[sk]
	removed := 0
	if len(st) > 0 {
		listCopy := make([]*packetCacheEntry, 0, len(st))
		for _, ent := range st {
			listCopy = append(listCopy, ent)
		}
		for _, ent := range listCopy {
			c.deleteEntryLocked(ent, false, false)
			removed++
		}
	}
	if len(c.streams[sk]) == 0 && c.streamSwarms[streamID] == swarmID {
		delete(c.streamSwarms, streamID)
	}
	return removed, nil
}

// AttachMerkleProof validates and attaches proof to a cached packet header that
// does not yet carry a MerkleProof (used when finalizing a live trickle stream).
func (c *PacketCache) AttachMerkleProof(swarmID, streamID string, seq uint64, proof PacketMerkleProof) bool {
	if c == nil || proof.Root == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.evictExpiredLocked(c.nowUTC())
	if c.checkAccessLocked(swarmID, streamID, "", nil) != nil {
		return false
	}
	ent, ok := c.entries[PacketCacheKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}]
	if !ok || ent.header.MerkleProof != nil {
		return false
	}
	sk := packetStreamKey{SwarmID: swarmID, StreamID: streamID}
	if mf, hasMF := c.manifests[sk]; hasMF && mf.MerkleRoot != "" {
		if subtle.ConstantTimeCompare([]byte(proof.Root), []byte(mf.MerkleRoot)) != 1 {
			return false
		}
		if mf.TotalPackets > 0 && proof.LeafCount != mf.TotalPackets {
			return false
		}
	}
	candidate := ent.header.HeaderCopy()
	candidate.MerkleProof = proof.Clone()
	if err := VerifySignedPacketMerkleProof(candidate, proof.Root, proof.LeafCount); err != nil {
		return false
	}
	newOverhead := packetEntryOverhead(candidate)
	delta := newOverhead - ent.overhead
	if ent.inRAM && delta > 0 && c.ramBytes+delta > c.maxMemoryBytes {
		if err := c.makeRAMRoomLocked(delta, 0, ent); err != nil {
			return false
		}
	}
	ent.header.MerkleProof = candidate.MerkleProof
	if ent.inRAM {
		c.ramBytes += delta
	}
	ent.overhead = newOverhead
	return true
}

// StreamPackets returns cloned copies of all non-expired cached packets for
// (swarmID, streamID), ordered by descending Seq.
func (c *PacketCache) StreamPackets(swarmID, streamID string) ([]SignedPacket, error) {
	if c == nil {
		return nil, ErrPacketCacheClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrPacketCacheClosed
	}
	now := c.nowUTC()
	c.evictExpiredLocked(now)
	if err := c.checkAccessLocked(swarmID, streamID, "", nil); err != nil {
		return nil, err
	}
	st := c.streams[packetStreamKey{SwarmID: swarmID, StreamID: streamID}]
	if len(st) == 0 {
		return nil, nil
	}
	entries := make([]*packetCacheEntry, 0, len(st))
	for _, ent := range st {
		entries = append(entries, ent)
	}
	slices.SortFunc(entries, func(a, b *packetCacheEntry) int {
		if a.key.Seq > b.key.Seq {
			return -1
		}
		if a.key.Seq < b.key.Seq {
			return 1
		}
		return 0
	})
	out := make([]SignedPacket, 0, len(entries))
	for _, ent := range entries {
		if _, exists := c.entries[ent.key]; !exists {
			continue
		}
		pkt, ok, err := c.materializeEntryLocked(ent, now)
		if err != nil || !ok {
			continue
		}
		out = append(out, pkt)
	}
	return out, nil
}

// DeleteEntryIfHash removes the cached entry at (swarmID, streamID, seq) only if
// its PacketHash matches packetHash.
func (c *PacketCache) DeleteEntryIfHash(swarmID, streamID string, seq uint64, packetHash string) bool {
	if c == nil || packetHash == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	ent, ok := c.entries[PacketCacheKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}]
	if !ok {
		return false
	}
	if subtle.ConstantTimeCompare([]byte(ent.header.PacketHash()), []byte(packetHash)) != 1 {
		return false
	}
	c.deleteEntryLocked(ent, false, false)
	return true
}

func (c *PacketCache) deleteEntryLocked(ent *packetCacheEntry, isTTL, isCapacity bool) {
	if ent == nil {
		return
	}
	if _, exists := c.entries[ent.key]; !exists {
		return
	}
	delete(c.entries, ent.key)

	sk := packetStreamKey{SwarmID: ent.key.SwarmID, StreamID: ent.key.StreamID}
	if st := c.streams[sk]; st != nil {
		delete(st, ent.key.Seq)
		if len(st) == 0 {
			delete(c.streams, sk)
			if _, hasManifest := c.manifests[sk]; !hasManifest {
				delete(c.streamSwarms, ent.key.StreamID)
			}
		}
	}
	if byDigest := c.digestEntries[ent.header.PayloadSHA256]; byDigest != nil {
		delete(byDigest, ent.key)
		if len(byDigest) == 0 {
			delete(c.digestEntries, ent.header.PayloadSHA256)
		}
	}

	if ent.inRAM {
		if ent.lruElem != nil {
			c.ramLRU.Remove(ent.lruElem)
			ent.lruElem = nil
		}
		c.ramBytes = max(c.ramBytes-ent.overhead, 0)
		ent.blob.ramRefs--
		if ent.blob.ramRefs <= 0 {
			ent.blob.ramRefs = 0
			ent.blob.data = nil
			c.ramBytes = max(c.ramBytes-ent.blob.size, 0)
		}
	} else {
		if ent.lruElem != nil {
			c.diskLRU.Remove(ent.lruElem)
			ent.lruElem = nil
		}
		ent.blob.diskRefs--
		if ent.blob.diskRefs <= 0 {
			ent.blob.diskRefs = 0
			c.removeBlobDiskFileLocked(ent.blob)
		}
	}
	c.cleanupOrphanBlobLocked(ent.blob)

	if isTTL {
		c.ttlEvictions++
	}
	if isCapacity {
		c.capacityEvictions++
	}
}

func (c *PacketCache) removeBlobDiskFileLocked(blob *packetBlob) {
	if blob == nil || blob.diskPath == "" {
		return
	}
	_ = os.Remove(blob.diskPath)
	blob.diskPath = ""
	c.diskBytes = max(c.diskBytes-blob.size, 0)
}

func (c *PacketCache) cleanupOrphanBlobLocked(blob *packetBlob) {
	if blob == nil || blob.ramRefs > 0 || blob.diskRefs > 0 {
		return
	}
	blob.data = nil
	c.removeBlobDiskFileLocked(blob)
	delete(c.blobs, blob.sha256Hex)
}

// Stats returns a point-in-time snapshot of PacketCache occupancy and counters.
func (c *PacketCache) Stats() PacketCacheStats {
	if c == nil {
		return PacketCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return PacketCacheStats{
		RAMEntries:        c.ramLRU.Len(),
		DiskEntries:       c.diskLRU.Len(),
		UniqueBlobs:       len(c.blobs),
		RAMBytes:          c.ramBytes,
		MaxMemoryBytes:    c.maxMemoryBytes,
		DiskBytes:         c.diskBytes,
		MaxDiskBytes:      c.maxDiskBytes,
		Hits:              c.hits,
		DiskHits:          c.diskHits,
		Misses:            c.misses,
		Inserts:           c.inserts,
		Spills:            c.spills,
		TTLEvictions:      c.ttlEvictions,
		CapacityEvictions: c.capacityEvictions,
		RejectedInserts:   c.rejectedInserts.Load(),
		ACLRejections:     c.aclRejections.Load(),
	}
}

// Close releases all cached packets and removes temporary disk spill files.
func (c *PacketCache) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	for _, blob := range c.blobs {
		blob.data = nil
		if blob.diskPath != "" {
			_ = os.Remove(blob.diskPath)
			blob.diskPath = ""
		}
	}
	c.entries = nil
	c.streams = nil
	c.streamSwarms = nil
	c.digestEntries = nil
	c.blobs = nil
	c.manifests = nil
	c.ramLRU.Init()
	c.diskLRU.Init()
	c.ramBytes = 0
	c.diskBytes = 0
	owns, ensured, dir := c.ownsSpillDir, c.dirEnsured, c.spillDir
	if owns {
		c.spillDir = ""
		c.dirEnsured = false
	}
	c.mu.Unlock()

	if owns && ensured && dir != "" {
		_ = os.RemoveAll(dir)
	}
	return nil
}

func packetEntryOverhead(hdr SignedPacket) int64 {
	n := int64(packetCacheEntryOverheadBytes)
	n += int64(len(hdr.StreamID) + len(hdr.SwarmID) + len(hdr.TaskID) + len(hdr.AuthorID))
	n += int64(len(hdr.PrevPacketHash) + len(hdr.PayloadSHA256) + len(hdr.TimestampUTC))
	n += int64(len(hdr.AuthorPubKey) + len(hdr.Signature))
	if hdr.MerkleProof != nil {
		n += int64(64 + len(hdr.MerkleProof.Siblings)*64)
	}
	return n
}

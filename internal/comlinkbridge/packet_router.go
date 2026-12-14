package comlinkbridge

import (
	"bytes"
	"container/list"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMeshHopTTL bounds multi-hop relay depth across partitioned topologies.
	DefaultMeshHopTTL = 8
	// MaxMeshHopTTL caps externally supplied HopTTL values to prevent forwarding loops.
	MaxMeshHopTTL = 32

	defaultRouterDedupCap         = 65536
	defaultRouterDedupTTL         = 2 * time.Minute
	defaultRouterPendingWantTTL   = 30 * time.Second
	defaultRouterWantFanoutCap    = 4096
	maxPendingSealedLivePerStream = 64
	maxPendingSealedLiveBytes     = 4 << 20 // 4 MiB
)

var errSealedLivePacketDeferred = fmt.Errorf("%w: live trickle packet awaits sealed chain tip linkage", ErrPacketMerkleProof)

var (
	ErrMeshTransportClosed  = errors.New("comlinkbridge: mesh packet transport closed")
	ErrMeshPeerUnreachable  = errors.New("comlinkbridge: mesh peer unreachable")
	ErrPacketLoopDropped    = errors.New("comlinkbridge: packet dropped by loop suppression")
	ErrPacketTTLExpired     = errors.New("comlinkbridge: packet hop TTL expired")
	ErrMeshByzantineReject  = errors.New("comlinkbridge: packet rejected by zero-trust verification")
	ErrMeshStreamAuthorPin  = errors.New("comlinkbridge: packet stream author key mismatch")
	ErrMeshRouterClosed     = errors.New("comlinkbridge: packet router closed")
	ErrMeshRelayUnavailable = errors.New("comlinkbridge: no non-quarantined relay path available")
)

// MeshPacketFrame wraps a PacketWireEnvelope with hop-by-hop relay metadata,
// lane assignment, and loop-suppression routing state for MeshPacketTransport.
type MeshPacketFrame struct {
	Envelope     PacketWireEnvelope `json:"envelope"`
	MsgID        string             `json:"msg_id,omitempty"`
	OriginPeer   string             `json:"origin_peer,omitempty"`
	FromPeer     string             `json:"from_peer,omitempty"`
	TargetPeer   string             `json:"target_peer,omitempty"`
	Lane         int                `json:"lane,omitempty"`
	AttemptID    uint64             `json:"attempt_id,omitempty"`
	HopTTL       int                `json:"hop_ttl,omitempty"`
	HopCount     int                `json:"hop_count,omitempty"`
	RoutePath    []string           `json:"route_path,omitempty"`
	RelayRequest bool               `json:"relay_request,omitempty"`
}

// Clone returns a deep detached copy of f so async transports never share mutable buffers.
func (f MeshPacketFrame) Clone() MeshPacketFrame {
	out := f
	out.Envelope = clonePacketWireEnvelope(f.Envelope)
	out.RoutePath = slices.Clone(f.RoutePath)
	return out
}

// Validate checks envelope validity, hop bounds, and token safety.
func (f MeshPacketFrame) Validate() error {
	if err := f.Envelope.Validate(); err != nil {
		return err
	}
	if !validPacketToken(f.MsgID, true) || !validPacketToken(f.OriginPeer, true) ||
		!validPacketToken(f.FromPeer, true) || !validPacketToken(f.TargetPeer, true) {
		return fmt.Errorf("%w: invalid relay peer/msg identifier", ErrInvalidPacketOp)
	}
	if f.HopTTL < 0 || f.HopTTL > MaxMeshHopTTL {
		return fmt.Errorf("%w: hop_ttl %d out of range [0,%d]", ErrInvalidPacketOp, f.HopTTL, MaxMeshHopTTL)
	}
	if f.HopCount < 0 || f.HopCount > MaxMeshHopTTL {
		return fmt.Errorf("%w: hop_count %d out of range [0,%d]", ErrInvalidPacketOp, f.HopCount, MaxMeshHopTTL)
	}
	if len(f.RoutePath) > MaxMeshHopTTL+1 {
		return fmt.Errorf("%w: route_path length %d exceeds max", ErrInvalidPacketOp, len(f.RoutePath))
	}
	for _, hop := range f.RoutePath {
		if !validPacketToken(hop, false) {
			return fmt.Errorf("%w: invalid hop token in route_path", ErrInvalidPacketOp)
		}
	}
	return nil
}

func clonePacketWireEnvelope(e PacketWireEnvelope) PacketWireEnvelope {
	out := e
	if e.Manifest != nil {
		cp := e.Manifest.Clone()
		out.Manifest = &cp
	}
	if e.Packet != nil {
		cp := e.Packet.Clone()
		out.Packet = &cp
	}
	if e.Have != nil {
		cp := *e.Have
		cp.Data = slices.Clone(e.Have.Data)
		out.Have = &cp
	}
	if e.Want != nil {
		cp := *e.Want
		cp.Ranges = slices.Clone(e.Want.Ranges)
		out.Want = &cp
	}
	if e.Ack != nil {
		cp := *e.Ack
		cp.SelectiveBitset = slices.Clone(e.Ack.SelectiveBitset)
		out.Ack = &cp
	}
	if e.Seal != nil {
		cp := e.Seal.Clone()
		out.Seal = &cp
	}
	return out
}

// MeshPacketDelivery represents an inbound MeshPacketFrame delivered from a direct neighbor.
type MeshPacketDelivery struct {
	FromPeer   string
	Lane       int
	ReceivedAt time.Time
	Frame      MeshPacketFrame
}

// MeshPacketTransport is the pluggable transport seam between PacketRouter/PacketSwarm
// and underlying network links (virtual in-memory chaos meshes, Comlink v2/v3 data lanes,
// or direct TCP transports).
type MeshPacketTransport interface {
	LocalPeerID() string
	Peers() []string
	Send(ctx context.Context, peerID string, lane int, frame MeshPacketFrame) error
	Subscribe(handler func(context.Context, MeshPacketDelivery)) (unsubscribe func())
}

func (f MeshPacketFrame) StreamIDOrEmpty() string {
	return f.Envelope.StreamID
}

// --- Zero-Trust Multi-Hop Packet Router ---

// RouterPacketVerifyEvent reports a verified packet accepted by PacketRouter.
type RouterPacketVerifyEvent struct {
	SwarmID   string
	StreamID  string
	Packet    SignedPacket
	FromPeer  string
	Lane      int
	AttemptID uint64
	At        time.Time
}

// RouterPacketRejectEvent reports a fail-closed cryptographic/Merkle/chain rejection.
type RouterPacketRejectEvent struct {
	SwarmID   string
	StreamID  string
	Seq       uint64
	FromPeer  string
	Lane      int
	AttemptID uint64
	Reason    string
	Err       error
	At        time.Time
}

// RouterHaveEvent reports decoded packet sequence availability advertised by a neighbor.
type RouterHaveEvent struct {
	SwarmID  string
	StreamID string
	FromPeer string
	Have     PacketHave
	Seqs     []uint64
	At       time.Time
}

// RouterManifestEvent reports a verified PacketManifest received by PacketRouter.
type RouterManifestEvent struct {
	SwarmID    string
	StreamID   string
	Manifest   PacketManifest
	FromPeer   string
	OriginPeer string
	HopCount   int
	At         time.Time
}

// RouterSealEvent reports a verified PacketStreamSeal received by PacketRouter.
type RouterSealEvent struct {
	SwarmID    string
	StreamID   string
	Seal       PacketStreamSeal
	FromPeer   string
	OriginPeer string
	HopCount   int
	At         time.Time
}

// RouterAckEvent reports a validated PacketAck received by PacketRouter.
type RouterAckEvent struct {
	SwarmID  string
	StreamID string
	Ack      PacketAck
	FromPeer string
	Lane     int
	At       time.Time
}

// PacketRouterConfig configures the zero-trust multi-hop relay PacketRouter.
type PacketRouterConfig struct {
	NodeID                       string
	Cache                        *PacketCache
	Transport                    MeshPacketTransport
	DefaultHopTTL                int
	LanesPerPeer                 int
	RequirePinnedAuthor          bool
	ByzantineQuarantineThreshold int
	DedupCap                     int
	DedupTTL                     time.Duration
	PendingWantTTL               time.Duration
	Now                          func() time.Time
	DefaultKindPolicy            *PacketKindPolicy
	PeerKindPolicies             map[string]*PacketKindPolicy

	OnManifest func(RouterManifestEvent)
	OnPacket   func(RouterPacketVerifyEvent)
	OnHave     func(RouterHaveEvent)
	OnSeal     func(RouterSealEvent)
	OnAck      func(RouterAckEvent)
	OnReject   func(RouterPacketRejectEvent)
}

// PacketRouterStats summarizes live relay forwarding, dedup, and Byzantine rejections.
type PacketRouterStats struct {
	ManifestsReceived      uint64 `json:"manifests_received"`
	ManifestsForwarded     uint64 `json:"manifests_forwarded"`
	PacketsVerified        uint64 `json:"packets_verified"`
	PacketsForwarded       uint64 `json:"packets_forwarded"`
	PacketsServedFromCache uint64 `json:"packets_served_from_cache"`
	WantsReceived          uint64 `json:"wants_received"`
	WantsForwarded         uint64 `json:"wants_forwarded"`
	HavesReceived          uint64 `json:"haves_received"`
	SealsVerified          uint64 `json:"seals_verified"`
	SealsForwarded         uint64 `json:"seals_forwarded"`
	LoopsSuppressed        uint64 `json:"loops_suppressed"`
	TTLExpired             uint64 `json:"ttl_expired"`
	RejectedPackets        uint64 `json:"rejected_packets"`
	UpstreamFailovers      uint64 `json:"upstream_failovers"`
}

type routerStreamKey struct {
	SwarmID  string
	StreamID string
}

type routerSeqKey struct {
	SwarmID  string
	StreamID string
	Seq      uint64
}

type routerDedupEntry struct {
	key       string
	expiresAt time.Time
	elem      *list.Element
}

type routerDedupCache struct {
	cap     int
	ttl     time.Duration
	entries map[string]*routerDedupEntry
	lru     *list.List
}

func newRouterDedupCache(capacity int, ttl time.Duration) *routerDedupCache {
	if capacity <= 0 {
		capacity = defaultRouterDedupCap
	}
	if ttl <= 0 {
		ttl = defaultRouterDedupTTL
	}
	return &routerDedupCache{
		cap:     capacity,
		ttl:     ttl,
		entries: make(map[string]*routerDedupEntry),
		lru:     list.New(),
	}
}

func (d *routerDedupCache) checkAndMark(key string, now time.Time) bool {
	if key == "" {
		return false
	}
	d.evictExpired(now)
	if ent, ok := d.entries[key]; ok {
		d.lru.MoveToFront(ent.elem)
		ent.expiresAt = now.Add(d.ttl)
		return true
	}
	for len(d.entries) >= d.cap && d.lru.Len() > 0 {
		back := d.lru.Back()
		if back == nil {
			break
		}
		victim := back.Value.(*routerDedupEntry)
		d.lru.Remove(back)
		delete(d.entries, victim.key)
	}
	ent := &routerDedupEntry{
		key:       key,
		expiresAt: now.Add(d.ttl),
	}
	ent.elem = d.lru.PushFront(ent)
	d.entries[key] = ent
	return false
}

func (d *routerDedupCache) evictExpired(now time.Time) {
	for d.lru.Len() > 0 {
		back := d.lru.Back()
		if back == nil {
			return
		}
		ent := back.Value.(*routerDedupEntry)
		if now.Before(ent.expiresAt) {
			return
		}
		d.lru.Remove(back)
		delete(d.entries, ent.key)
	}
}

type pendingWantWaiter struct {
	peer       string
	lane       int
	attemptID  uint64
	originPeer string
	routePath  []string
	hopTTL     int
	hopCount   int
	expiresAt  time.Time
}

type activeUpstreamWant struct {
	triedPeers map[string]bool
	lastPeer   string
	hopTTL     int
	hopCount   int
	routePath  []string
	originPeer string
	lastSentAt time.Time
	expiresAt  time.Time
}

type routerPeerHealth struct {
	invalidSigs uint64
	quarantined bool
}

type pendingSealedLiveEntry struct {
	del            MeshPacketDelivery
	frame          MeshPacketFrame
	pktHash        string
	authorPub      ed25519.PublicKey
	sizeBytes      int64
	expiresAt      time.Time
	alreadyEmitted bool
}

// PacketRouter implements zero-trust multi-hop relay routing for OpPacketManifest,
// OpPacketWant, OpPacketData, OpPacketHave, OpPacketAck, and OpPacketSeal with
// hop TTL enforcement, loop suppression, fail-closed Ed25519 + Merkle verification,
// and Byzantine sender penalty + upstream failover.
type PacketRouter struct {
	cfg       PacketRouterConfig
	nodeID    string
	cache     *PacketCache
	transport MeshPacketTransport
	unsubFn   func()
	msgSeq    atomic.Uint64

	mu                     sync.Mutex
	closed                 bool
	seenMsgs               *routerDedupCache
	seenData               *routerDedupCache
	seenWants              *routerDedupCache
	manifests              map[routerStreamKey]PacketManifest
	manifestMeta           map[routerStreamKey]routerManifestRouteInfo
	seals                  map[routerStreamKey]PacketStreamSeal
	sealMeta               map[routerStreamKey]routerManifestRouteInfo
	sealReconciled         map[routerStreamKey]bool
	sealedLiveExpected     map[routerStreamKey]map[uint64]string
	pendingSealedLive      map[routerStreamKey]map[uint64]pendingSealedLiveEntry
	pendingSealedLiveBytes int64
	pinnedAuthors          map[routerStreamKey]ed25519.PublicKey
	trustedAuthors         map[string]map[string][]ed25519.PublicKey // swarmID -> authorID ("" = any) -> keys
	peerHave               map[string]map[routerStreamKey]map[uint64]bool
	pendingWants           map[routerSeqKey][]pendingWantWaiter
	upstreamWants          map[routerSeqKey]*activeUpstreamWant
	badSeqPeers            map[routerSeqKey]map[string]bool
	peerHealth             map[string]*routerPeerHealth
	defaultKindPolicy      *PacketKindPolicy
	peerKindPolicies       map[string]*PacketKindPolicy
	streamKinds            map[routerStreamKey]PacketKind
	streamKindOrder        []routerStreamKey
	onManifestHooks        []func(RouterManifestEvent)
	onPacketHooks          []func(RouterPacketVerifyEvent)
	onHaveHooks            []func(RouterHaveEvent)
	onSealHooks            []func(RouterSealEvent)
	onAckHooks             []func(RouterAckEvent)
	onRejectHooks          []func(RouterPacketRejectEvent)

	stats routerAtomicStats
}

type routerManifestRouteInfo struct {
	fromPeer   string
	originPeer string
	hopCount   int
}

type routerAtomicStats struct {
	manifestsReceived      atomic.Uint64
	manifestsForwarded     atomic.Uint64
	packetsVerified        atomic.Uint64
	packetsForwarded       atomic.Uint64
	packetsServedFromCache atomic.Uint64
	wantsReceived          atomic.Uint64
	wantsForwarded         atomic.Uint64
	havesReceived          atomic.Uint64
	sealsVerified          atomic.Uint64
	sealsForwarded         atomic.Uint64
	loopsSuppressed        atomic.Uint64
	ttlExpired             atomic.Uint64
	rejectedPackets        atomic.Uint64
	upstreamFailovers      atomic.Uint64
}

// NewPacketRouter constructs and subscribes a zero-trust multi-hop PacketRouter.
func NewPacketRouter(cfg PacketRouterConfig) (*PacketRouter, error) {
	if cfg.Cache == nil {
		return nil, fmt.Errorf("%w: PacketCache is required", ErrInvalidPacket)
	}
	if cfg.Transport == nil {
		return nil, fmt.Errorf("%w: MeshPacketTransport is required", ErrInvalidPacket)
	}
	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = strings.TrimSpace(cfg.Transport.LocalPeerID())
	}
	if !validPacketToken(nodeID, false) {
		return nil, fmt.Errorf("%w: invalid router node_id %q", ErrInvalidPacket, nodeID)
	}
	if cfg.DefaultHopTTL <= 0 {
		cfg.DefaultHopTTL = DefaultMeshHopTTL
	}
	if cfg.DefaultHopTTL > MaxMeshHopTTL {
		cfg.DefaultHopTTL = MaxMeshHopTTL
	}
	if cfg.LanesPerPeer <= 0 {
		cfg.LanesPerPeer = DefaultSchedulerLanes
	}
	if cfg.LanesPerPeer > MaxComlinkDataLanes {
		cfg.LanesPerPeer = MaxComlinkDataLanes
	}
	if cfg.ByzantineQuarantineThreshold <= 0 {
		cfg.ByzantineQuarantineThreshold = DefaultSchedulerByzantineMax
	}
	if cfg.DedupCap <= 0 {
		cfg.DedupCap = defaultRouterDedupCap
	}
	if cfg.DedupTTL <= 0 {
		cfg.DedupTTL = defaultRouterDedupTTL
	}
	if cfg.PendingWantTTL <= 0 {
		cfg.PendingWantTTL = defaultRouterPendingWantTTL
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	if cfg.DefaultKindPolicy != nil {
		if err := cfg.DefaultKindPolicy.Validate(); err != nil {
			return nil, err
		}
	}
	for peerID, pol := range cfg.PeerKindPolicies {
		if !validPacketToken(strings.TrimSpace(peerID), false) {
			return nil, fmt.Errorf("%w: invalid peer_id %q in PeerKindPolicies", ErrInvalidPacket, peerID)
		}
		if pol != nil {
			if err := pol.Validate(); err != nil {
				return nil, err
			}
		}
	}

	r := &PacketRouter{
		cfg:                cfg,
		nodeID:             nodeID,
		cache:              cfg.Cache,
		transport:          cfg.Transport,
		seenMsgs:           newRouterDedupCache(cfg.DedupCap, cfg.DedupTTL),
		seenData:           newRouterDedupCache(cfg.DedupCap, cfg.DedupTTL),
		seenWants:          newRouterDedupCache(cfg.DedupCap, 250*time.Millisecond),
		manifests:          make(map[routerStreamKey]PacketManifest),
		manifestMeta:       make(map[routerStreamKey]routerManifestRouteInfo),
		seals:              make(map[routerStreamKey]PacketStreamSeal),
		sealMeta:           make(map[routerStreamKey]routerManifestRouteInfo),
		sealReconciled:     make(map[routerStreamKey]bool),
		sealedLiveExpected: make(map[routerStreamKey]map[uint64]string),
		pendingSealedLive:  make(map[routerStreamKey]map[uint64]pendingSealedLiveEntry),
		pinnedAuthors:      make(map[routerStreamKey]ed25519.PublicKey),
		trustedAuthors:     make(map[string]map[string][]ed25519.PublicKey),
		peerHave:           make(map[string]map[routerStreamKey]map[uint64]bool),
		pendingWants:       make(map[routerSeqKey][]pendingWantWaiter),
		upstreamWants:      make(map[routerSeqKey]*activeUpstreamWant),
		badSeqPeers:        make(map[routerSeqKey]map[string]bool),
		peerHealth:         make(map[string]*routerPeerHealth),
		peerKindPolicies:   make(map[string]*PacketKindPolicy),
		streamKinds:        make(map[routerStreamKey]PacketKind),
	}
	if cfg.DefaultKindPolicy != nil && !cfg.DefaultKindPolicy.IsEmpty() {
		cp := cfg.DefaultKindPolicy.Clone()
		r.defaultKindPolicy = &cp
	}
	for peerID, pol := range cfg.PeerKindPolicies {
		pid := strings.TrimSpace(peerID)
		if pol != nil && !pol.IsEmpty() {
			cp := pol.Clone()
			r.peerKindPolicies[pid] = &cp
		}
	}
	if cfg.OnManifest != nil {
		r.onManifestHooks = append(r.onManifestHooks, cfg.OnManifest)
	}
	if cfg.OnPacket != nil {
		r.onPacketHooks = append(r.onPacketHooks, cfg.OnPacket)
	}
	if cfg.OnHave != nil {
		r.onHaveHooks = append(r.onHaveHooks, cfg.OnHave)
	}
	if cfg.OnSeal != nil {
		r.onSealHooks = append(r.onSealHooks, cfg.OnSeal)
	}
	if cfg.OnAck != nil {
		r.onAckHooks = append(r.onAckHooks, cfg.OnAck)
	}
	if cfg.OnReject != nil {
		r.onRejectHooks = append(r.onRejectHooks, cfg.OnReject)
	}

	r.unsubFn = cfg.Transport.Subscribe(r.HandleDelivery)
	return r, nil
}

// Close detaches transport subscriptions and halts router forwarding.
func (r *PacketRouter) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	unsub := r.unsubFn
	r.unsubFn = nil
	r.pendingSealedLive = make(map[routerStreamKey]map[uint64]pendingSealedLiveEntry)
	r.pendingSealedLiveBytes = 0
	r.sealedLiveExpected = make(map[routerStreamKey]map[uint64]string)
	r.sealReconciled = make(map[routerStreamKey]bool)
	r.mu.Unlock()

	if unsub != nil {
		unsub()
	}
	return nil
}

// TrustAuthor pins pub as a trusted Ed25519 author key for (swarmID, authorID).
func (r *PacketRouter) TrustAuthor(swarmID, authorID string, pub ed25519.PublicKey) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := validateEd25519PublicKey(pub); err != nil {
		return err
	}
	if err := r.cache.RegisterTrustedAuthor(swarmID, authorID, pub); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	byAuthor := r.trustedAuthors[swarmID]
	if byAuthor == nil {
		byAuthor = make(map[string][]ed25519.PublicKey)
		r.trustedAuthors[swarmID] = byAuthor
	}
	for _, existing := range byAuthor[authorID] {
		if bytes.Equal(existing, pub) {
			return nil
		}
	}
	byAuthor[authorID] = append(byAuthor[authorID], slices.Clone(pub))
	return nil
}

// PinStreamAuthor pins pub as the sole allowed Ed25519 author for (swarmID, streamID).
func (r *PacketRouter) PinStreamAuthor(swarmID, streamID string, pub ed25519.PublicKey) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := validateEd25519PublicKey(pub); err != nil {
		return err
	}
	if !validPacketToken(streamID, false) || !validPacketToken(swarmID, true) {
		return fmt.Errorf("%w: invalid stream/swarm token", ErrInvalidPacket)
	}
	if err := r.cache.RegisterTrustedAuthor(swarmID, "", pub); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}
	if existing := r.pinnedAuthors[sk]; len(existing) > 0 && !bytes.Equal(existing, pub) {
		return fmt.Errorf("%w: conflicting author key pinned for stream %q", ErrMeshStreamAuthorPin, streamID)
	}
	r.pinnedAuthors[sk] = slices.Clone(pub)
	return nil
}

// RegisterLocalManifest verifies and pins a locally generated/fetched PacketManifest.
func (r *PacketRouter) RegisterLocalManifest(swarmID string, manifest PacketManifest, expectedAuthorPub ed25519.PublicKey) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if len(expectedAuthorPub) == 0 {
		expectedAuthorPub = manifest.AuthorPubKey
	}
	return r.verifyAndStoreManifest(context.Background(), swarmID, manifest, expectedAuthorPub, "", r.nodeID, 0)
}

// RegisterLocalSeal verifies and stores a locally generated/fetched PacketStreamSeal.
func (r *PacketRouter) RegisterLocalSeal(swarmID string, seal PacketStreamSeal, expectedAuthorPub ed25519.PublicKey) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if len(expectedAuthorPub) == 0 {
		expectedAuthorPub = seal.AuthorPubKey
	}
	return r.verifyAndStoreSeal(context.Background(), swarmID, seal, expectedAuthorPub, "", r.nodeID, 0, r.nowUTC())
}

// Manifest returns the verified PacketManifest for (swarmID, streamID) if known.
func (r *PacketRouter) Manifest(swarmID, streamID string) (PacketManifest, bool) {
	if r == nil {
		return PacketManifest{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.manifests[routerStreamKey{SwarmID: swarmID, StreamID: streamID}]
	if !ok {
		return PacketManifest{}, false
	}
	return m.Clone(), true
}

// ManifestRouteInfo reports whether the manifest arrived via multi-hop relay and from which neighbor.
func (r *PacketRouter) ManifestRouteInfo(swarmID, streamID string) (fromPeer, originPeer string, hopCount int, ok bool) {
	if r == nil {
		return "", "", 0, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	info, exists := r.manifestMeta[routerStreamKey{SwarmID: swarmID, StreamID: streamID}]
	if !exists {
		return "", "", 0, false
	}
	return info.fromPeer, info.originPeer, info.hopCount, true
}

// SealRouteInfo reports whether the seal arrived via multi-hop relay and from which neighbor.
func (r *PacketRouter) SealRouteInfo(swarmID, streamID string) (fromPeer, originPeer string, hopCount int, ok bool) {
	if r == nil {
		return "", "", 0, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	info, exists := r.sealMeta[routerStreamKey{SwarmID: swarmID, StreamID: streamID}]
	if !exists {
		return "", "", 0, false
	}
	return info.fromPeer, info.originPeer, info.hopCount, true
}

// Seal returns the verified PacketStreamSeal for (swarmID, streamID) if known.
func (r *PacketRouter) Seal(swarmID, streamID string) (PacketStreamSeal, bool) {
	if r == nil {
		return PacketStreamSeal{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.seals[routerStreamKey{SwarmID: swarmID, StreamID: streamID}]
	if !ok {
		return PacketStreamSeal{}, false
	}
	return s.Clone(), true
}

// PeerHaveSeqs returns a copy of advertised seq availability per neighbor peer for (swarmID, streamID).
func (r *PacketRouter) PeerHaveSeqs(swarmID, streamID string) map[string][]uint64 {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}
	out := make(map[string][]uint64)
	for peer, byStream := range r.peerHave {
		seqs := byStream[sk]
		if len(seqs) == 0 {
			continue
		}
		list := make([]uint64, 0, len(seqs))
		for seq := range seqs {
			list = append(list, seq)
		}
		slices.Sort(list)
		out[peer] = list
	}
	return out
}

// PeerHasSeq reports whether peerID advertised OpPacketHave containing seq for (swarmID, streamID).
func (r *PacketRouter) PeerHasSeq(peerID, swarmID, streamID string, seq uint64) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	byStream := r.peerHave[peerID]
	if byStream == nil {
		return false
	}
	seqs := byStream[routerStreamKey{SwarmID: swarmID, StreamID: streamID}]
	return seqs[seq]
}

// IsPeerQuarantined reports whether peerID has been quarantined by the router for Byzantine violations.
func (r *PacketRouter) IsPeerQuarantined(peerID string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	ph := r.peerHealth[peerID]
	return ph != nil && ph.quarantined
}

// UnquarantinePeer resets router quarantine state for peerID.
func (r *PacketRouter) UnquarantinePeer(peerID string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.peerHealth, peerID)
}

// EvictStream clears router manifest, seal, pinned author, route metadata, and streamKind state
// for (swarmID, streamID).
func (r *PacketRouter) EvictStream(swarmID, streamID string) {
	if r == nil {
		return
	}
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.manifests, sk)
	delete(r.manifestMeta, sk)
	delete(r.seals, sk)
	delete(r.sealMeta, sk)
	delete(r.sealReconciled, sk)
	delete(r.sealedLiveExpected, sk)
	r.purgePendingSealedLiveStreamLocked(sk)
	delete(r.pinnedAuthors, sk)
	delete(r.streamKinds, sk)
	for i := 0; i < len(r.streamKindOrder); i++ {
		if r.streamKindOrder[i] == sk {
			r.streamKindOrder = append(r.streamKindOrder[:i], r.streamKindOrder[i+1:]...)
			break
		}
	}
}

// Stats returns a point-in-time snapshot of router metrics.
func (r *PacketRouter) Stats() PacketRouterStats {
	if r == nil {
		return PacketRouterStats{}
	}
	return PacketRouterStats{
		ManifestsReceived:      r.stats.manifestsReceived.Load(),
		ManifestsForwarded:     r.stats.manifestsForwarded.Load(),
		PacketsVerified:        r.stats.packetsVerified.Load(),
		PacketsForwarded:       r.stats.packetsForwarded.Load(),
		PacketsServedFromCache: r.stats.packetsServedFromCache.Load(),
		WantsReceived:          r.stats.wantsReceived.Load(),
		WantsForwarded:         r.stats.wantsForwarded.Load(),
		HavesReceived:          r.stats.havesReceived.Load(),
		SealsVerified:          r.stats.sealsVerified.Load(),
		SealsForwarded:         r.stats.sealsForwarded.Load(),
		LoopsSuppressed:        r.stats.loopsSuppressed.Load(),
		TTLExpired:             r.stats.ttlExpired.Load(),
		RejectedPackets:        r.stats.rejectedPackets.Load(),
		UpstreamFailovers:      r.stats.upstreamFailovers.Load(),
	}
}

func (r *PacketRouter) addHooks(
	onManifest func(RouterManifestEvent),
	onPacket func(RouterPacketVerifyEvent),
	onHave func(RouterHaveEvent),
	onSeal func(RouterSealEvent),
	onAck func(RouterAckEvent),
	onReject func(RouterPacketRejectEvent),
) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if onManifest != nil {
		r.onManifestHooks = append(r.onManifestHooks, onManifest)
	}
	if onPacket != nil {
		r.onPacketHooks = append(r.onPacketHooks, onPacket)
	}
	if onHave != nil {
		r.onHaveHooks = append(r.onHaveHooks, onHave)
	}
	if onSeal != nil {
		r.onSealHooks = append(r.onSealHooks, onSeal)
	}
	if onAck != nil {
		r.onAckHooks = append(r.onAckHooks, onAck)
	}
	if onReject != nil {
		r.onRejectHooks = append(r.onRejectHooks, onReject)
	}
}

func (r *PacketRouter) nextMsgID(prefix string) string {
	seq := r.msgSeq.Add(1)
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s-%d-%s", prefix, r.nodeID, seq, hex.EncodeToString(b[:]))
}

func (r *PacketRouter) nowUTC() time.Time {
	if r != nil && r.cfg.Now != nil {
		return r.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *PacketRouter) effectiveHopTTL(ttl int) int {
	if ttl <= 0 {
		return r.cfg.DefaultHopTTL
	}
	if ttl > MaxMeshHopTTL {
		return MaxMeshHopTTL
	}
	return ttl
}

func (r *PacketRouter) recordReject(_ context.Context, swarmID, streamID string, seq uint64, fromPeer string, lane int, attemptID uint64, reason string, err error) {
	r.stats.rejectedPackets.Add(1)
	now := r.nowUTC()

	r.mu.Lock()
	if fromPeer != "" {
		ph := r.peerHealth[fromPeer]
		if ph == nil {
			ph = &routerPeerHealth{}
			r.peerHealth[fromPeer] = ph
		}
		ph.invalidSigs++
		if int(ph.invalidSigs) >= r.cfg.ByzantineQuarantineThreshold {
			ph.quarantined = true
		}
		if streamID != "" {
			seqKey := routerSeqKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}
			if r.badSeqPeers[seqKey] == nil {
				r.badSeqPeers[seqKey] = make(map[string]bool)
			}
			r.badSeqPeers[seqKey][fromPeer] = true
		}
	}
	hooks := slices.Clone(r.onRejectHooks)
	r.mu.Unlock()

	emitRejectHooks(swarmID, streamID, seq, fromPeer, lane, attemptID, reason, err, now, hooks)
}

func (r *PacketRouter) recordKindPolicyReject(_ context.Context, swarmID, streamID string, seq uint64, fromPeer string, lane int, attemptID uint64, reason string, err error) {
	r.stats.rejectedPackets.Add(1)
	now := r.nowUTC()

	r.mu.Lock()
	hooks := slices.Clone(r.onRejectHooks)
	r.mu.Unlock()

	emitRejectHooks(swarmID, streamID, seq, fromPeer, lane, attemptID, reason, err, now, hooks)
}

func emitRejectHooks(swarmID, streamID string, seq uint64, fromPeer string, lane int, attemptID uint64, reason string, err error, now time.Time, hooks []func(RouterPacketRejectEvent)) {
	ev := RouterPacketRejectEvent{
		SwarmID:   swarmID,
		StreamID:  streamID,
		Seq:       seq,
		FromPeer:  fromPeer,
		Lane:      lane,
		AttemptID: attemptID,
		Reason:    reason,
		Err:       err,
		At:        now,
	}
	for _, fn := range hooks {
		fn(ev)
	}
}

func (r *PacketRouter) emitManifest(ev RouterManifestEvent) {
	r.mu.Lock()
	hooks := slices.Clone(r.onManifestHooks)
	r.mu.Unlock()
	for _, fn := range hooks {
		fn(ev)
	}
}

func (r *PacketRouter) emitPacket(ev RouterPacketVerifyEvent) {
	r.mu.Lock()
	hooks := slices.Clone(r.onPacketHooks)
	r.mu.Unlock()
	for _, fn := range hooks {
		fn(ev)
	}
}

func (r *PacketRouter) emitHave(ev RouterHaveEvent) {
	r.mu.Lock()
	hooks := slices.Clone(r.onHaveHooks)
	r.mu.Unlock()
	for _, fn := range hooks {
		fn(ev)
	}
}

func (r *PacketRouter) emitSeal(ev RouterSealEvent) {
	r.mu.Lock()
	hooks := slices.Clone(r.onSealHooks)
	r.mu.Unlock()
	for _, fn := range hooks {
		fn(ev)
	}
}

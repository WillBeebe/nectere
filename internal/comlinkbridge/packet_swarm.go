package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultSeedHoldoff        = 150 * time.Millisecond
	defaultHaveDiscoveryGrace = 25 * time.Millisecond
	defaultWantBatchLimit     = 8
	defaultFetchSweepInterval = 5 * time.Millisecond
	defaultHaveCoalesceDelay  = 2 * time.Millisecond
)

var (
	ErrPacketSwarmClosed  = errors.New("comlinkbridge: packet swarm closed")
	ErrStreamNotFound     = errors.New("comlinkbridge: packet stream not found")
	ErrStreamSealMismatch = errors.New("comlinkbridge: packet stream seal verification failed")
)

// PacketMeshFetcher is the high-level content-mesh abstraction exported for
// git_sync, HA replication log catch-up, and internal/release distribution.
type PacketMeshFetcher interface {
	PublishStream(ctx context.Context, req PublishStreamRequest) (PublishStreamResult, error)
	FetchStream(ctx context.Context, req FetchStreamRequest) (FetchStreamResult, error)
	StreamProgress(swarmID, streamID string) (StreamProgress, error)
	SubscribePackets(ctx context.Context, filter PacketSubscriptionFilter) (<-chan PacketEvent, error)
}

// PublishStreamRequest configures 1x-seed P2P publishing of a static payload or
// pre-built signed packet stream across swarm peers.
type PublishStreamRequest struct {
	StreamID          string
	SwarmID           string
	TaskID            string
	Generation        uint64
	Kind              PacketKind
	MTU               int
	FinalSummary      string
	AuthorID          string
	AuthorPriv        ed25519.PrivateKey
	Payload           []byte
	Manifest          *PacketManifest
	Packets           []SignedPacket
	Seal              *PacketStreamSeal
	Peers             []string
	LocalOnly         bool
	ReplicationFactor int
}

// PublishStreamResult summarizes a completed PublishStream / SeedSwarm call.
type PublishStreamResult struct {
	StreamID     string           `json:"stream_id"`
	SwarmID      string           `json:"swarm_id,omitempty"`
	Manifest     PacketManifest   `json:"manifest"`
	Seal         PacketStreamSeal `json:"seal"`
	TotalPackets uint64           `json:"total_packets"`
	TotalBytes   uint64           `json:"total_bytes"`
	SeedPeers    []string         `json:"seed_peers,omitempty"`
	SeedDataSent uint64           `json:"seed_data_sent"`
}

// LiveStreamRequest opens an incremental live trickle stream (e.g. HA repl_log
// or real-time work output) that can push signed hash-chained packets and seal later.
type LiveStreamRequest struct {
	StreamID   string
	SwarmID    string
	TaskID     string
	Generation uint64
	Kind       PacketKind
	MTU        int
	AuthorID   string
	AuthorPriv ed25519.PrivateKey
	Peers      []string
	HopTTL     int
}

// FetchStreamRequest configures P2P + multi-hop relay fetching of a stream.
type FetchStreamRequest struct {
	SwarmID           string
	StreamID          string
	ExpectedAuthorPub ed25519.PublicKey
	ExpectedRoot      string
	ExpectedTotal     uint64
	ExpectedKind      PacketKind
	KindPolicy        *PacketKindPolicy
	WaitForSeal       bool
}

// FetchStreamResult returns the verified packets, seal, and reassembled payload.
type FetchStreamResult struct {
	StreamID         string            `json:"stream_id"`
	SwarmID          string            `json:"swarm_id,omitempty"`
	Manifest         *PacketManifest   `json:"manifest,omitempty"`
	Seal             *PacketStreamSeal `json:"seal,omitempty"`
	Packets          []SignedPacket    `json:"packets,omitempty"`
	Payload          []byte            `json:"payload,omitempty"`
	TotalSHA256      string            `json:"total_sha256,omitempty"`
	Verified         bool              `json:"verified"`
	PeersUsed        []string          `json:"peers_used,omitempty"`
	HedgesIssued     uint64            `json:"hedges_issued"`
	RejectedPackets  uint64            `json:"rejected_packets"`
	QuarantinedPeers []string          `json:"quarantined_peers,omitempty"`
}

// StreamProgress reports live progress, presence bitset, and peer/Byzantine state.
type StreamProgress struct {
	SwarmID          string        `json:"swarm_id,omitempty"`
	StreamID         string        `json:"stream_id"`
	KnownTotal       uint64        `json:"known_total"`
	ReceivedPackets  uint64        `json:"received_packets"`
	ReceivedBytes    uint64        `json:"received_bytes"`
	MissingRanges    []PacketRange `json:"missing_ranges,omitempty"`
	HaveBitset       *PacketHave   `json:"have_bitset,omitempty"`
	ManifestReceived bool          `json:"manifest_received"`
	Sealed           bool          `json:"sealed"`
	VerifiedComplete bool          `json:"verified_complete"`
	ActivePeers      []string      `json:"active_peers,omitempty"`
	QuarantinedPeers []string      `json:"quarantined_peers,omitempty"`
	HedgesIssued     uint64        `json:"hedges_issued,omitempty"`
	RejectedPackets  uint64        `json:"rejected_packets,omitempty"`
	LastError        string        `json:"last_error,omitempty"`
}

// PacketSubscriptionFilter scopes SubscribePackets notifications.
type PacketSubscriptionFilter struct {
	SwarmID        string
	StreamID       string
	Kinds          []PacketKind
	IncludePayload bool
	ReplayExisting bool
}

// PacketEvent delivers real-time manifest, verified packet, and seal events.
type PacketEvent struct {
	SwarmID    string            `json:"swarm_id,omitempty"`
	StreamID   string            `json:"stream_id"`
	Kind       PacketKind        `json:"kind,omitempty"`
	Seq        uint64            `json:"seq,omitempty"`
	Manifest   *PacketManifest   `json:"manifest,omitempty"`
	Packet     *SignedPacket     `json:"packet,omitempty"`
	Seal       *PacketStreamSeal `json:"seal,omitempty"`
	Complete   bool              `json:"complete,omitempty"`
	ReceivedAt time.Time         `json:"received_at"`
	FromPeer   string            `json:"from_peer,omitempty"`
}

// PacketSwarmConfig configures a PacketSwarm node layered over PacketCache,
// PacketRouter, MultipathPacketScheduler, and MeshPacketTransport.
type PacketSwarmConfig struct {
	NodeID             string
	Transport          MeshPacketTransport
	Cache              *PacketCache
	CacheConfig        PacketCacheConfig
	Router             *PacketRouter
	RouterConfig       PacketRouterConfig
	SchedulerConfig    PacketSchedulerConfig
	SigningKey         ed25519.PrivateKey
	Identity           *nex.Identity
	HaveEncoding       PacketBitsetEncoding
	DefaultHopTTL      int
	SeedHoldoff        time.Duration
	HaveDiscoveryGrace time.Duration
	DisableAutoHave    bool
}

type swarmStreamProgressState struct {
	verifiedComplete bool
	activePeers      []string
	quarantinedPeers []string
	hedgesIssued     uint64
	rejectedPackets  uint64
	lastError        string
}

type packetSubscriber struct {
	id     uint64
	filter PacketSubscriptionFilter
	ch     chan PacketEvent

	mu     sync.Mutex
	queue  []PacketEvent
	closed bool
	wakeCh chan struct{}
}

type fetchStreamEvent struct {
	kind     string // "manifest", "packet", "have", "seal", "reject"
	manifest *RouterManifestEvent
	packet   *RouterPacketVerifyEvent
	have     *RouterHaveEvent
	seal     *RouterSealEvent
	reject   *RouterPacketRejectEvent
}

type fetchObserver struct {
	mu     sync.Mutex
	events []fetchStreamEvent
	wakeCh chan struct{}
}

func newFetchObserver() *fetchObserver {
	return &fetchObserver{
		wakeCh: make(chan struct{}, 1),
	}
}

func (o *fetchObserver) push(ev fetchStreamEvent) {
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()
	select {
	case o.wakeCh <- struct{}{}:
	default:
	}
}

func (o *fetchObserver) drain() []fetchStreamEvent {
	o.mu.Lock()
	out := o.events
	o.events = nil
	o.mu.Unlock()
	return out
}

// PacketSwarm coordinates 1x-seed P2P swarming, K=4 multipath lane pulls via
// MultipathPacketScheduler, live trickle streaming, and zero-trust multi-hop relay.
type PacketSwarm struct {
	cfg        PacketSwarmConfig
	nodeID     string
	transport  MeshPacketTransport
	cache      *PacketCache
	ownsCache  bool
	router     *PacketRouter
	ownsRouter bool
	schedCfg   PacketSchedulerConfig

	mu              sync.Mutex
	closed          bool
	closeCh         chan struct{}
	seedPushStreams map[routerStreamKey]bool
	knownHighestSeq map[routerStreamKey]uint64
	streamProgress  map[routerStreamKey]swarmStreamProgressState
	fetchObservers  map[routerStreamKey]map[*fetchObserver]struct{}
	subs            map[uint64]*packetSubscriber
	nextSubID       uint64
	haveDirty       map[routerStreamKey]bool
	haveWakeCh      chan struct{}
	wg              sync.WaitGroup
}

var _ PacketMeshFetcher = (*PacketSwarm)(nil)

// NewPacketSwarm constructs a PacketSwarm wired onto PacketCache, PacketRouter,
// and MeshPacketTransport.
func NewPacketSwarm(cfg PacketSwarmConfig) (*PacketSwarm, error) {
	if cfg.Transport == nil {
		return nil, fmt.Errorf("%w: MeshPacketTransport is required", ErrInvalidPacket)
	}
	nodeID := strings.TrimSpace(cfg.NodeID)
	if nodeID == "" {
		nodeID = strings.TrimSpace(cfg.Transport.LocalPeerID())
	}
	if !validPacketToken(nodeID, false) {
		return nil, fmt.Errorf("%w: invalid swarm node_id %q", ErrInvalidPacket, nodeID)
	}

	if len(cfg.SigningKey) == 0 && cfg.Identity != nil && len(cfg.Identity.Signing) == ed25519.PrivateKeySize {
		cfg.SigningKey = slices.Clone(ed25519.PrivateKey(cfg.Identity.Signing))
	}

	cache := cfg.Cache
	ownsCache := false
	if cache == nil {
		cc := cfg.CacheConfig
		if cc.MaxMemoryBytes == 0 && cc.MaxDiskBytes == 0 {
			cc.DisableDiskSpill = true
		}
		var err error
		cache, err = NewPacketCache(cc)
		if err != nil {
			return nil, err
		}
		ownsCache = true
	}

	schedCfg := cfg.SchedulerConfig.normalized()

	router := cfg.Router
	ownsRouter := false
	if router == nil {
		rc := cfg.RouterConfig
		rc.NodeID = nodeID
		rc.Cache = cache
		rc.Transport = cfg.Transport
		if rc.DefaultHopTTL <= 0 {
			rc.DefaultHopTTL = cfg.DefaultHopTTL
		}
		if rc.LanesPerPeer <= 0 {
			rc.LanesPerPeer = schedCfg.LanesPerPeer
		}
		if rc.ByzantineQuarantineThreshold <= 0 {
			rc.ByzantineQuarantineThreshold = schedCfg.ByzantineQuarantineThreshold
		}
		var err error
		router, err = NewPacketRouter(rc)
		if err != nil {
			if ownsCache {
				_ = cache.Close()
			}
			return nil, err
		}
		ownsRouter = true
	}

	if cfg.HaveEncoding == "" {
		cfg.HaveEncoding = BitsetEncodingAuto
	}
	if cfg.DefaultHopTTL <= 0 {
		cfg.DefaultHopTTL = DefaultMeshHopTTL
	}
	if cfg.SeedHoldoff <= 0 {
		cfg.SeedHoldoff = defaultSeedHoldoff
	}
	if cfg.HaveDiscoveryGrace <= 0 {
		cfg.HaveDiscoveryGrace = defaultHaveDiscoveryGrace
	}

	s := &PacketSwarm{
		cfg:             cfg,
		nodeID:          nodeID,
		transport:       cfg.Transport,
		cache:           cache,
		ownsCache:       ownsCache,
		router:          router,
		ownsRouter:      ownsRouter,
		schedCfg:        schedCfg,
		closeCh:         make(chan struct{}),
		seedPushStreams: make(map[routerStreamKey]bool),
		knownHighestSeq: make(map[routerStreamKey]uint64),
		streamProgress:  make(map[routerStreamKey]swarmStreamProgressState),
		fetchObservers:  make(map[routerStreamKey]map[*fetchObserver]struct{}),
		subs:            make(map[uint64]*packetSubscriber),
		haveDirty:       make(map[routerStreamKey]bool),
		haveWakeCh:      make(chan struct{}, 1),
	}

	router.addHooks(
		s.onRouterManifest,
		s.onRouterPacket,
		s.onRouterHave,
		s.onRouterSeal,
		nil,
		s.onRouterReject,
	)

	if !cfg.DisableAutoHave {
		s.wg.Add(1)
		go s.runHaveBroadcaster()
	}
	return s, nil
}

// Close shuts down background workers, subscribers, and owned router/cache resources.
func (s *PacketSwarm) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.closeCh)
	subs := make([]*packetSubscriber, 0, len(s.subs))
	for _, sub := range s.subs {
		subs = append(subs, sub)
	}
	s.subs = make(map[uint64]*packetSubscriber)
	s.mu.Unlock()

	for _, sub := range subs {
		sub.stop()
	}
	s.wg.Wait()

	var firstErr error
	if s.ownsRouter && s.router != nil {
		if err := s.router.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.ownsCache && s.cache != nil {
		if err := s.cache.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Router returns the underlying PacketRouter.
func (s *PacketSwarm) Router() *PacketRouter {
	if s == nil {
		return nil
	}
	return s.router
}

// Cache returns the underlying PacketCache.
func (s *PacketSwarm) Cache() *PacketCache {
	if s == nil {
		return nil
	}
	return s.cache
}

// AllowSwarm authorizes swarmID and optionally pins trusted author keys.
func (s *PacketSwarm) AllowSwarm(swarmID string, trustedAuthors ...ed25519.PublicKey) error {
	if err := s.cache.AllowSwarm(swarmID, trustedAuthors...); err != nil {
		return err
	}
	for _, pub := range trustedAuthors {
		if err := s.router.TrustAuthor(swarmID, "", pub); err != nil {
			return err
		}
	}
	return nil
}

// TrustAuthor pins an author key for zero-trust verification.
func (s *PacketSwarm) TrustAuthor(swarmID, authorID string, pub ed25519.PublicKey) error {
	return s.router.TrustAuthor(swarmID, authorID, pub)
}

func (s *PacketSwarm) resolveSigningKey(explicit ed25519.PrivateKey) (ed25519.PrivateKey, ed25519.PublicKey, error) {
	priv := explicit
	if len(priv) == 0 {
		priv = s.cfg.SigningKey
	}
	if len(priv) != ed25519.PrivateKeySize {
		return nil, nil, fmt.Errorf("%w: signing Ed25519 private key required", ErrPacketSignature)
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return nil, nil, fmt.Errorf("%w: invalid Ed25519 public key", ErrPacketSignature)
	}
	return priv, pub, nil
}

// SeedSwarm packetizes payload and sprays disjoint chunk slices (seq % P) once
// across peers instead of uploading N full copies.
func (s *PacketSwarm) SeedSwarm(ctx context.Context, priv ed25519.PrivateKey, cfg PacketStreamConfig, payload []byte, peers []string) (PublishStreamResult, error) {
	return s.PublishStream(ctx, PublishStreamRequest{
		StreamID:     cfg.StreamID,
		SwarmID:      cfg.SwarmID,
		TaskID:       cfg.TaskID,
		Generation:   cfg.Generation,
		Kind:         cfg.Kind,
		MTU:          cfg.MTU,
		FinalSummary: cfg.FinalSummary,
		AuthorID:     cfg.AuthorID,
		AuthorPriv:   priv,
		Payload:      payload,
		Peers:        peers,
	})
}

// PublishStream packetizes (or validates pre-built packets), caches locally, announces
// OpPacketManifest, sprays disjoint chunk slices (seq % P) across P peers once, and seals.
func (s *PacketSwarm) PublishStream(ctx context.Context, req PublishStreamRequest) (PublishStreamResult, error) {
	if s == nil {
		return PublishStreamResult{}, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PublishStreamResult{}, err
	}

	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return PublishStreamResult{}, ErrPacketSwarmClosed
	}

	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		streamID = "stream-" + generatePacketRandomHex(8)
	}
	kind := req.Kind
	if kind == "" {
		kind = PacketKindArtifact
	}
	if !kind.Valid() {
		return PublishStreamResult{}, fmt.Errorf("%w: invalid packet kind %q", ErrInvalidPacket, kind)
	}

	var (
		manifest  PacketManifest
		packets   []SignedPacket
		seal      PacketStreamSeal
		authorPub ed25519.PublicKey
		err       error
	)

	if req.Manifest != nil && len(req.Packets) > 0 && req.Seal != nil {
		manifest = req.Manifest.Clone()
		packets = make([]SignedPacket, len(req.Packets))
		for i := range req.Packets {
			packets[i] = req.Packets[i].Clone()
		}
		seal = req.Seal.Clone()
		authorPub = slices.Clone(manifest.AuthorPubKey)
		if err := VerifyPacketStreamComplete(&manifest, packets, seal, authorPub); err != nil {
			return PublishStreamResult{}, err
		}
		streamID = manifest.StreamID
	} else {
		var priv ed25519.PrivateKey
		priv, authorPub, err = s.resolveSigningKey(req.AuthorPriv)
		if err != nil {
			return PublishStreamResult{}, err
		}
		manifest, packets, seal, err = PacketizePayload(priv, PacketStreamConfig{
			StreamID:     streamID,
			SwarmID:      req.SwarmID,
			TaskID:       req.TaskID,
			Generation:   req.Generation,
			Kind:         kind,
			MTU:          req.MTU,
			FinalSummary: req.FinalSummary,
			AuthorID:     req.AuthorID,
		}, req.Payload)
		if err != nil {
			return PublishStreamResult{}, err
		}
	}

	swarmID := manifest.SwarmID
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}

	if err := s.router.PinStreamAuthor(swarmID, streamID, authorPub); err != nil {
		return PublishStreamResult{}, err
	}
	if err := s.router.RegisterLocalManifest(swarmID, manifest, authorPub); err != nil {
		return PublishStreamResult{}, err
	}
	for i := range packets {
		if _, err := s.cache.InsertForSwarm(swarmID, packets[i], authorPub); err != nil {
			return PublishStreamResult{}, err
		}
	}
	if err := s.router.RegisterLocalSeal(swarmID, seal, authorPub); err != nil {
		return PublishStreamResult{}, err
	}

	var peers []string
	if !req.LocalOnly {
		peers = sanitizePeerList(req.Peers, s.nodeID)
		if len(peers) == 0 && req.Peers == nil {
			peers = sanitizePeerList(s.transport.Peers(), s.nodeID)
		}
		peers = s.router.FilterAllowedPeers(manifest.Kind, peers)
	}

	rep := req.ReplicationFactor
	if rep <= 0 {
		rep = 1
	}
	if len(peers) > 0 && rep > len(peers) {
		rep = len(peers)
	}

	s.mu.Lock()
	if len(peers) > 0 && rep == 1 {
		// Suppress eager OpPacketHave from the 1x seed publisher so peers swarm
		// slices from each other rather than collapsing back onto the seed.
		s.seedPushStreams[sk] = true
	}
	if len(packets) > 0 {
		s.knownHighestSeq[sk] = packets[len(packets)-1].Seq
	}
	s.streamProgress[sk] = swarmStreamProgressState{
		verifiedComplete: true,
		activePeers:      slices.Clone(peers),
	}
	s.mu.Unlock()

	now := time.Now().UTC()
	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    swarmID,
		StreamID:   streamID,
		Kind:       manifest.Kind,
		Manifest:   cloneManifestPtr(&manifest),
		ReceivedAt: now,
		FromPeer:   s.nodeID,
	})
	for i := range packets {
		pkt := packets[i].Clone()
		s.publishSubscriberEvent(PacketEvent{
			SwarmID:    swarmID,
			StreamID:   streamID,
			Kind:       pkt.Kind,
			Seq:        pkt.Seq,
			Packet:     &pkt,
			ReceivedAt: now,
			FromPeer:   s.nodeID,
		})
	}
	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    swarmID,
		StreamID:   streamID,
		Kind:       seal.Kind,
		Seal:       cloneSealPtr(&seal),
		Complete:   true,
		ReceivedAt: now,
		FromPeer:   s.nodeID,
	})

	var seedDataSent uint64
	if len(peers) > 0 {
		if err := s.router.BroadcastManifest(ctx, manifest, peers, s.cfg.DefaultHopTTL); err != nil {
			return PublishStreamResult{}, err
		}
		lanes := max(s.schedCfg.LanesPerPeer, 1)
		for i := range packets {
			if err := ctx.Err(); err != nil {
				return PublishStreamResult{}, err
			}
			pkt := packets[i]
			for r := 0; r < rep; r++ {
				targetIdx := (int(pkt.Seq) + r) % len(peers)
				target := peers[targetIdx]
				lane := (int((pkt.Seq+uint64(r))/uint64(len(peers))) + targetIdx) % lanes
				// HopTTL=1 and relay=false keep the 1x disjoint spray strictly 1-hop;
				// peers advertise OpPacketHave and pull missing slices P2P.
				if err := s.router.SendPacket(ctx, target, lane, pkt, 1, false); err != nil {
					return PublishStreamResult{}, err
				}
				seedDataSent++
			}
		}
		if err := s.router.BroadcastSeal(ctx, seal, peers, s.cfg.DefaultHopTTL); err != nil {
			return PublishStreamResult{}, err
		}
	}

	return PublishStreamResult{
		StreamID:     streamID,
		SwarmID:      swarmID,
		Manifest:     manifest,
		Seal:         seal,
		TotalPackets: uint64(len(packets)),
		TotalBytes:   seal.TotalBytes,
		SeedPeers:    peers,
		SeedDataSent: seedDataSent,
	}, nil
}

// LivePacketStream represents an open incremental stream for trickle packet emission + final seal.
type LivePacketStream struct {
	swarm         *PacketSwarm
	priv          ed25519.PrivateKey
	pub           ed25519.PublicKey
	manifest      PacketManifest
	mtu           int
	explicitPeers []string
	hopTTL        int
	authorID      string

	mu          sync.Mutex
	sealed      bool
	nextSeq     uint64
	prevHash    string
	totalBytes  uint64
	totalHasher hash.Hash
	hashes      []string
	seal        *PacketStreamSeal
}

// StreamID returns the live stream identifier.
func (l *LivePacketStream) StreamID() string {
	return l.manifest.StreamID
}

// Manifest returns a copy of the live stream's signed open manifest.
func (l *LivePacketStream) Manifest() PacketManifest {
	return l.manifest.Clone()
}

// OpenLiveStream opens a live trickle stream, registers its open manifest, and broadcasts OpPacketManifest.
func (s *PacketSwarm) OpenLiveStream(ctx context.Context, req LiveStreamRequest) (*LivePacketStream, error) {
	if s == nil {
		return nil, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	priv, pub, err := s.resolveSigningKey(req.AuthorPriv)
	if err != nil {
		return nil, err
	}
	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		streamID = "live-" + generatePacketRandomHex(8)
	}
	kind := req.Kind
	if kind == "" {
		kind = PacketKindReplLog
	}
	if !kind.Valid() {
		return nil, fmt.Errorf("%w: invalid packet kind %q", ErrInvalidPacket, kind)
	}
	mtu := req.MTU
	if mtu <= 0 {
		mtu = DefaultPacketMTU
	}
	if mtu > MaxPacketBulkBytes {
		return nil, fmt.Errorf("%w: MTU %d exceeds %d", ErrPacketTooLarge, mtu, MaxPacketBulkBytes)
	}
	hopTTL := req.HopTTL
	if hopTTL <= 0 {
		hopTTL = s.cfg.DefaultHopTTL
	}
	explicitPeers := sanitizePeerList(req.Peers, s.nodeID)
	broadcastPeers := explicitPeers
	if len(broadcastPeers) == 0 {
		broadcastPeers = sanitizePeerList(s.transport.Peers(), s.nodeID)
	}
	broadcastPeers = s.router.FilterAllowedPeers(kind, broadcastPeers)

	manifest, err := SignPacketManifest(priv, PacketManifest{
		Version:      PacketWireVersion,
		StreamID:     streamID,
		SwarmID:      req.SwarmID,
		TaskID:       req.TaskID,
		Generation:   req.Generation,
		Kind:         kind,
		TotalPackets: 0, // open live trickle stream until Seal()
		TotalBytes:   0,
		PayloadMTU:   mtu,
		GenesisHash:  GenesisPacketHash(streamID),
		TimestampUTC: time.Now().UTC().Format(time.RFC3339Nano),
		AuthorID:     req.AuthorID,
	})
	if err != nil {
		return nil, err
	}

	if err := s.router.PinStreamAuthor(req.SwarmID, streamID, pub); err != nil {
		return nil, err
	}
	if err := s.router.RegisterLocalManifest(req.SwarmID, manifest, pub); err != nil {
		return nil, err
	}

	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    req.SwarmID,
		StreamID:   streamID,
		Kind:       manifest.Kind,
		Manifest:   cloneManifestPtr(&manifest),
		ReceivedAt: time.Now().UTC(),
		FromPeer:   s.nodeID,
	})

	if len(broadcastPeers) > 0 {
		if err := s.router.BroadcastManifest(ctx, manifest, broadcastPeers, hopTTL); err != nil {
			return nil, err
		}
	}

	return &LivePacketStream{
		swarm:         s,
		priv:          slices.Clone(priv),
		pub:           slices.Clone(pub),
		manifest:      manifest,
		mtu:           mtu,
		explicitPeers: explicitPeers,
		hopTTL:        hopTTL,
		authorID:      manifest.AuthorID,
		prevHash:      GenesisPacketHash(streamID),
		totalHasher:   sha256.New(),
	}, nil
}

// PushPacket signs, chains, caches, and relays payload across the live trickle stream.
// If len(payload) > MTU, payload is automatically split into MTU-sized packets.
func (l *LivePacketStream) PushPacket(ctx context.Context, payload []byte) ([]SignedPacket, error) {
	if l == nil || l.swarm == nil {
		return nil, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var chunks [][]byte
	if len(payload) == 0 {
		chunks = [][]byte{nil}
	} else {
		for off := 0; off < len(payload); off += l.mtu {
			end := min(off+l.mtu, len(payload))
			chunks = append(chunks, payload[off:end])
		}
	}

	l.mu.Lock()
	if l.sealed {
		l.mu.Unlock()
		return nil, fmt.Errorf("%w: live stream %q already sealed", ErrPacketSeal, l.manifest.StreamID)
	}
	emitted := make([]SignedPacket, 0, len(chunks))
	for _, chunk := range chunks {
		signed, err := SignPacket(l.priv, SignedPacket{
			Version:        PacketWireVersion,
			StreamID:       l.manifest.StreamID,
			SwarmID:        l.manifest.SwarmID,
			TaskID:         l.manifest.TaskID,
			Generation:     l.manifest.Generation,
			Kind:           l.manifest.Kind,
			Seq:            l.nextSeq,
			Total:          0, // live trickle
			MaxPayloadSize: l.mtu,
			PrevPacketHash: l.prevHash,
			Payload:        chunk,
			TimestampUTC:   time.Now().UTC().Format(time.RFC3339Nano),
			AuthorID:       l.authorID,
		})
		if err != nil {
			l.mu.Unlock()
			return nil, err
		}
		h := signed.PacketHash()
		if _, err := l.swarm.cache.InsertForSwarm(l.manifest.SwarmID, signed, l.pub); err != nil {
			l.mu.Unlock()
			return nil, err
		}
		l.nextSeq++
		l.prevHash = h
		l.hashes = append(l.hashes, h)
		l.totalBytes += uint64(len(chunk))
		_, _ = l.totalHasher.Write(chunk)
		emitted = append(emitted, signed)
	}
	sk := routerStreamKey{SwarmID: l.manifest.SwarmID, StreamID: l.manifest.StreamID}
	lastSeq := l.nextSeq - 1
	l.mu.Unlock()

	l.swarm.mu.Lock()
	if cur, ok := l.swarm.knownHighestSeq[sk]; !ok || lastSeq > cur {
		l.swarm.knownHighestSeq[sk] = lastSeq
	}
	l.swarm.mu.Unlock()

	peers := l.targetPeers()
	lanes := max(l.swarm.schedCfg.LanesPerPeer, 1)
	now := time.Now().UTC()
	for i := range emitted {
		pkt := emitted[i].Clone()
		l.swarm.publishSubscriberEvent(PacketEvent{
			SwarmID:    pkt.SwarmID,
			StreamID:   pkt.StreamID,
			Kind:       pkt.Kind,
			Seq:        pkt.Seq,
			Packet:     &pkt,
			ReceivedAt: now,
			FromPeer:   l.swarm.nodeID,
		})
		if len(peers) > 0 {
			lane := int(pkt.Seq % uint64(lanes))
			if err := l.swarm.router.BroadcastPacket(ctx, pkt, lane, peers, l.hopTTL, true); err != nil {
				return emitted, err
			}
		}
	}
	if !l.swarm.cfg.DisableAutoHave {
		l.swarm.markHaveDirty(sk)
	}
	return emitted, nil
}

// Seal finalizes the live trickle stream by computing the Merkle root over all
// emitted packets, signing PacketStreamSeal, and broadcasting OpPacketSeal.
func (l *LivePacketStream) Seal(ctx context.Context, finalSummary string) (PacketStreamSeal, error) {
	if l == nil || l.swarm == nil {
		return PacketStreamSeal{}, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PacketStreamSeal{}, err
	}

	l.mu.Lock()
	if l.sealed {
		cp := l.seal.Clone()
		l.mu.Unlock()
		return cp, nil
	}
	if l.nextSeq == 0 {
		l.mu.Unlock()
		if _, err := l.PushPacket(ctx, nil); err != nil {
			return PacketStreamSeal{}, err
		}
		l.mu.Lock()
		if l.sealed {
			cp := l.seal.Clone()
			l.mu.Unlock()
			return cp, nil
		}
	}
	hashes := slices.Clone(l.hashes)
	totalPackets := l.nextSeq
	totalBytes := l.totalBytes
	totalSHA := hex.EncodeToString(l.totalHasher.Sum(nil))
	tipHash := hashes[len(hashes)-1]
	l.sealed = true
	l.mu.Unlock()

	tree, err := BuildPacketMerkleTree(hashes)
	if err != nil {
		return PacketStreamSeal{}, err
	}
	root := tree.Root()
	for seq := uint64(0); seq < totalPackets; seq++ {
		if proof, pErr := tree.Proof(seq); pErr == nil {
			l.swarm.cache.AttachMerkleProof(l.manifest.SwarmID, l.manifest.StreamID, seq, proof)
		}
	}

	seal, err := SignPacketStreamSeal(l.priv, PacketStreamSeal{
		Version:      PacketWireVersion,
		StreamID:     l.manifest.StreamID,
		SwarmID:      l.manifest.SwarmID,
		TaskID:       l.manifest.TaskID,
		Generation:   l.manifest.Generation,
		Kind:         l.manifest.Kind,
		TotalPackets: totalPackets,
		TotalBytes:   totalBytes,
		TotalSHA256:  totalSHA,
		MerkleRoot:   root,
		ChainTipHash: tipHash,
		FinalSummary: finalSummary,
		TimestampUTC: time.Now().UTC().Format(time.RFC3339Nano),
		AuthorID:     l.authorID,
	})
	if err != nil {
		return PacketStreamSeal{}, err
	}

	l.mu.Lock()
	cp := seal.Clone()
	l.seal = &cp
	l.mu.Unlock()

	if err := l.swarm.router.RegisterLocalSeal(l.manifest.SwarmID, seal, l.pub); err != nil {
		return PacketStreamSeal{}, err
	}

	sk := routerStreamKey{SwarmID: l.manifest.SwarmID, StreamID: l.manifest.StreamID}
	l.swarm.mu.Lock()
	st := l.swarm.streamProgress[sk]
	st.verifiedComplete = true
	l.swarm.streamProgress[sk] = st
	l.swarm.mu.Unlock()

	l.swarm.publishSubscriberEvent(PacketEvent{
		SwarmID:    seal.SwarmID,
		StreamID:   seal.StreamID,
		Kind:       seal.Kind,
		Seal:       cloneSealPtr(&seal),
		Complete:   true,
		ReceivedAt: time.Now().UTC(),
		FromPeer:   l.swarm.nodeID,
	})

	peers := l.targetPeers()
	if len(peers) > 0 {
		if err := l.swarm.router.BroadcastSeal(ctx, seal, peers, l.hopTTL); err != nil {
			return seal, err
		}
	}
	return seal, nil
}

func (l *LivePacketStream) targetPeers() []string {
	peers := l.explicitPeers
	if len(peers) == 0 {
		peers = sanitizePeerList(l.swarm.transport.Peers(), l.swarm.nodeID)
	}
	return l.swarm.router.FilterAllowedPeers(l.manifest.Kind, peers)
}

func validateFetchStreamKind(req FetchStreamRequest, kind PacketKind, source string) error {
	if !kind.Valid() {
		return fmt.Errorf("%w: invalid %s kind %q", ErrInvalidPacket, source, kind)
	}
	if req.ExpectedKind != "" && kind != req.ExpectedKind {
		if source == "seal" {
			return fmt.Errorf("%w: seal kind %q != expected %q", ErrPacketSeal, kind, req.ExpectedKind)
		}
		return fmt.Errorf("%w: %s kind %q != expected %q", ErrPacketManifest, source, kind, req.ExpectedKind)
	}
	if req.KindPolicy != nil {
		if err := req.KindPolicy.Allows(kind); err != nil {
			return err
		}
	}
	return nil
}

func effectiveFetchKindPolicy(reqPolicy, routerDefault *PacketKindPolicy) *PacketKindPolicy {
	if reqPolicy != nil && reqPolicy.IsEmpty() {
		reqPolicy = nil
	}
	if routerDefault != nil && routerDefault.IsEmpty() {
		routerDefault = nil
	}
	if reqPolicy == nil && routerDefault == nil {
		return nil
	}
	if reqPolicy == nil {
		cp := routerDefault.Clone()
		return &cp
	}
	if routerDefault == nil {
		cp := reqPolicy.Clone()
		return &cp
	}
	merged := intersectKindPolicies(*routerDefault, *reqPolicy)
	return &merged
}

func (s *PacketSwarm) checkFetchStreamPolicy(req FetchStreamRequest) error {
	if req.ExpectedKind != "" {
		if err := validateFetchStreamKind(req, req.ExpectedKind, "expected"); err != nil {
			return err
		}
	}
	if mf, ok := s.router.Manifest(req.SwarmID, req.StreamID); ok {
		if err := validateFetchStreamKind(req, mf.Kind, "manifest"); err != nil {
			return err
		}
	}
	if seal, ok := s.router.Seal(req.SwarmID, req.StreamID); ok {
		if err := validateFetchStreamKind(req, seal.Kind, "seal"); err != nil {
			return err
		}
	}
	if req.KindPolicy != nil || req.ExpectedKind != "" {
		if k, ok := s.router.StreamKind(req.SwarmID, req.StreamID); ok {
			if err := validateFetchStreamKind(req, k, "stream"); err != nil {
				return err
			}
		}
	}
	return nil
}

// FetchStream pulls missing packet ranges peer-to-peer (and across multi-hop relays)
// driven by MultipathPacketScheduler across K=4 lanes with hedged tail stealing and
// fail-closed Ed25519 + Merkle proof + seal verification.
func (s *PacketSwarm) FetchStream(ctx context.Context, req FetchStreamRequest) (FetchStreamResult, error) {
	if s == nil {
		return FetchStreamResult{}, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if !validPacketToken(req.StreamID, false) || !validPacketToken(req.SwarmID, true) {
		return FetchStreamResult{}, fmt.Errorf("%w: invalid stream/swarm token", ErrInvalidPacket)
	}
	if req.ExpectedKind != "" && !req.ExpectedKind.Valid() {
		return FetchStreamResult{}, fmt.Errorf("%w: invalid expected_kind %q", ErrInvalidPacket, req.ExpectedKind)
	}
	if req.KindPolicy != nil {
		if err := req.KindPolicy.Validate(); err != nil {
			return FetchStreamResult{}, err
		}
		cp := req.KindPolicy.Clone()
		req.KindPolicy = &cp
	}
	if defaultPol := s.router.DefaultKindPolicy(); defaultPol != nil {
		req.KindPolicy = effectiveFetchKindPolicy(req.KindPolicy, defaultPol)
	}
	if err := s.checkFetchStreamPolicy(req); err != nil {
		return FetchStreamResult{}, err
	}
	if len(req.ExpectedAuthorPub) > 0 {
		if err := s.router.PinStreamAuthor(req.SwarmID, req.StreamID, req.ExpectedAuthorPub); err != nil {
			return FetchStreamResult{}, err
		}
	}

	sk := routerStreamKey{SwarmID: req.SwarmID, StreamID: req.StreamID}
	obs := newFetchObserver()
	s.registerFetchObserver(sk, obs)
	defer s.unregisterFetchObserver(sk, obs)

	fc := newFetchCoordinator(s, req, obs)
	return fc.run(ctx)
}

type activeFetchAttempt struct {
	attemptID    uint64
	seq          uint64
	peerID       string
	lane         int
	dispatchedAt time.Time
	pathSRTT     time.Duration
}

type peerAttemptKey struct {
	peerID    string
	attemptID uint64
}

type fetchCoordinator struct {
	swarm *PacketSwarm
	req   FetchStreamRequest
	sk    routerStreamKey
	obs   *fetchObserver

	startAt         time.Time
	peerScheds      map[string]*MultipathPacketScheduler
	peerRequeued    map[string]map[uint64]bool
	rejectedByPeer  map[string]map[uint64]bool
	peerAttemptMeta map[peerAttemptKey]*activeFetchAttempt
	activeBySeq     map[uint64][]*activeFetchAttempt
	verifiedSeqs    map[uint64]bool
	quarantined     map[string]bool
	peersUsed       map[string]bool

	hedgesIssued    uint64
	rejectedPackets uint64
	observedKind    PacketKind
	deniedErr       error
	lastProgressAt  time.Time
	lastHaveAt      time.Time
}

func newFetchCoordinator(s *PacketSwarm, req FetchStreamRequest, obs *fetchObserver) *fetchCoordinator {
	now := s.schedCfg.Now()
	return &fetchCoordinator{
		swarm:           s,
		req:             req,
		sk:              routerStreamKey{SwarmID: req.SwarmID, StreamID: req.StreamID},
		obs:             obs,
		startAt:         now,
		lastProgressAt:  now,
		lastHaveAt:      now,
		peerScheds:      make(map[string]*MultipathPacketScheduler),
		peerRequeued:    make(map[string]map[uint64]bool),
		rejectedByPeer:  make(map[string]map[uint64]bool),
		peerAttemptMeta: make(map[peerAttemptKey]*activeFetchAttempt),
		activeBySeq:     make(map[uint64][]*activeFetchAttempt),
		verifiedSeqs:    make(map[uint64]bool),
		quarantined:     make(map[string]bool),
		peersUsed:       make(map[string]bool),
	}
}

func (f *fetchCoordinator) ensurePeerScheduler(peerID string, now time.Time) *MultipathPacketScheduler {
	if sched, ok := f.peerScheds[peerID]; ok {
		return sched
	}
	cfg := f.swarm.schedCfg
	sched := NewMultipathPacketScheduler(cfg)
	sched.RegisterPeer(peerID, cfg.LanesPerPeer)
	if f.swarm.router.IsPeerQuarantined(peerID) {
		f.quarantined[peerID] = true
		for i := 0; i < cfg.ByzantineQuarantineThreshold; i++ {
			sched.MarkInvalidSignature(peerID, 0, 0, now, "router pre-quarantined")
		}
	}
	f.peerScheds[peerID] = sched
	return sched
}

func (f *fetchCoordinator) cleanPeerSchedulerIfStale(peerID string, now time.Time) *MultipathPacketScheduler {
	return f.cleanPeerSchedulerForSeq(peerID, 0, false, now)
}

func (f *fetchCoordinator) cleanPeerSchedulerForSeq(peerID string, targetSeq uint64, hasTarget bool, now time.Time) *MultipathPacketScheduler {
	sched := f.ensurePeerScheduler(peerID, now)
	if sched.PendingCount() == 0 {
		delete(f.peerRequeued, peerID)
		return sched
	}
	requeued := f.peerRequeued[peerID]
	hasStale := len(requeued) == 0
	for seq := range requeued {
		if f.verifiedSeqs[seq] ||
			f.rejectedByPeer[peerID][seq] ||
			f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, seq) ||
			len(f.activeBySeq[seq]) > 0 ||
			(hasTarget && seq < targetSeq) {
			hasStale = true
			break
		}
	}
	if !hasStale {
		return sched
	}
	return f.rebuildPeerScheduler(peerID, now)
}

func (f *fetchCoordinator) rebuildPeerScheduler(peerID string, now time.Time) *MultipathPacketScheduler {
	sched := f.ensurePeerScheduler(peerID, now)
	// Preserve measured per-lane SRTT, Byzantine strike/quarantine state, and any
	// remaining live in-flight attempts cleanly while purging stale chunks from pendingHeap.
	oldStats, hasStats := sched.PeerStats(peerID)
	fresh := NewMultipathPacketScheduler(f.swarm.schedCfg)
	fresh.RegisterPeer(peerID, f.swarm.schedCfg.LanesPerPeer)
	if hasStats {
		for _, ls := range oldStats.Lanes {
			if ls.HasRTT && ls.SRTT > 0 {
				fresh.SeedLaneRTT(peerID, ls.Lane, ls.SRTT)
			}
		}
	}

	// Detach all tracked attempts for peerID before reassigning fresh AttemptIDs so
	// renumbered AttemptIDs never collide with old map keys during migration.
	var peerAtts []*activeFetchAttempt
	seenPtrs := make(map[*activeFetchAttempt]bool)
	for k, att := range f.peerAttemptMeta {
		if k.peerID == peerID || (att != nil && att.peerID == peerID) {
			delete(f.peerAttemptMeta, k)
			if att != nil && !seenPtrs[att] {
				seenPtrs[att] = true
				peerAtts = append(peerAtts, att)
			}
		}
	}
	// Defensively clear any un-indexed activeBySeq orphans owned by peerID.
	for _, list := range f.activeBySeq {
		for _, att := range list {
			if att != nil && att.peerID == peerID && !seenPtrs[att] {
				f.unlinkActiveBySeq(att)
			}
		}
	}

	isQuarantined := f.quarantined[peerID] || f.swarm.router.IsPeerQuarantined(peerID) || (hasStats && oldStats.Quarantined)
	if isQuarantined {
		f.quarantined[peerID] = true
		for _, att := range peerAtts {
			f.unlinkActiveBySeq(att)
		}
		strikes := uint64(0)
		if hasStats {
			strikes = oldStats.TotalInvalidSigs
		}
		if minStrikes := uint64(f.swarm.schedCfg.ByzantineQuarantineThreshold); strikes < minStrikes {
			strikes = minStrikes
		}
		for i := uint64(0); i < strikes; i++ {
			fresh.MarkInvalidSignature(peerID, 0, 0, now, "preserved quarantine")
		}
		delete(f.peerRequeued, peerID)
		f.peerScheds[peerID] = fresh
		return fresh
	}

	var candidates []*activeFetchAttempt
	for _, att := range peerAtts {
		if f.verifiedSeqs[att.seq] || f.rejectedByPeer[peerID][att.seq] || f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, att.seq) {
			f.unlinkActiveBySeq(att)
			continue
		}
		candidates = append(candidates, att)
	}

	// Keep at most one active attempt per seq on peerID before migrating into fresh.
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].seq != candidates[j].seq {
			return candidates[i].seq < candidates[j].seq
		}
		if !candidates[i].dispatchedAt.Equal(candidates[j].dispatchedAt) {
			return candidates[i].dispatchedAt.Before(candidates[j].dispatchedAt)
		}
		return candidates[i].attemptID < candidates[j].attemptID
	})
	liveAtts := make([]*activeFetchAttempt, 0, len(candidates))
	for _, att := range candidates {
		if len(liveAtts) > 0 && liveAtts[len(liveAtts)-1].seq == att.seq {
			f.unlinkActiveBySeq(att)
			continue
		}
		liveAtts = append(liveAtts, att)
	}

	// Migrate newest dispatchedAt first so NextAssignments(dispatchAt, 1) never
	// sweeps timeouts or triggers self-hedging on previously migrated attempts.
	sort.Slice(liveAtts, func(i, j int) bool {
		if !liveAtts[i].dispatchedAt.Equal(liveAtts[j].dispatchedAt) {
			return liveAtts[i].dispatchedAt.After(liveAtts[j].dispatchedAt)
		}
		return liveAtts[i].seq < liveAtts[j].seq
	})

	for _, att := range liveAtts {
		ps, ok := fresh.PeerStats(peerID)
		if !ok || peerAvailableCwnd(ps) <= 0 {
			f.unlinkActiveBySeq(att)
			continue
		}
		dispatchAt := att.dispatchedAt
		if dispatchAt.IsZero() {
			dispatchAt = now
		}
		if !fresh.EnqueueChunk(att.seq, f.swarm.schedCfg.DefaultChunkBytes) {
			f.unlinkActiveBySeq(att)
			continue
		}
		migrated := fresh.NextAssignments(dispatchAt, 1)
		matched := false
		for _, m := range migrated {
			if m.ChunkSeq == att.seq {
				att.attemptID = m.AttemptID
				att.lane = m.Lane
				att.pathSRTT = m.PathSRTT
				f.peerAttemptMeta[peerAttemptKey{peerID: peerID, attemptID: att.attemptID}] = att
				matched = true
				break
			}
		}
		if !matched {
			f.unlinkActiveBySeq(att)
		}
	}

	if hasStats && oldStats.TotalInvalidSigs > 0 {
		penaltyAt := time.Unix(1, 0)
		if !oldStats.BackoffUntil.IsZero() && now.Before(oldStats.BackoffUntil) {
			penaltyAt = now
		}
		for i := uint64(0); i < oldStats.TotalInvalidSigs; i++ {
			fresh.MarkInvalidSignature(peerID, 0, 0, penaltyAt, "preserved penalty")
		}
	}

	if fresh.PendingCount() == 0 {
		delete(f.peerRequeued, peerID)
	} else {
		f.peerRequeued[peerID] = make(map[uint64]bool)
		for _, att := range liveAtts {
			if _, active := f.peerAttemptMeta[peerAttemptKey{peerID: peerID, attemptID: att.attemptID}]; !active {
				f.peerRequeued[peerID][att.seq] = true
			}
		}
	}
	f.peerScheds[peerID] = fresh
	return fresh
}

func (f *fetchCoordinator) checkRunKindPolicy(mf PacketManifest, hasMF bool, seal PacketStreamSeal, hasSeal bool) error {
	if f.deniedErr != nil {
		return f.deniedErr
	}
	if f.observedKind != "" {
		if err := validateFetchStreamKind(f.req, f.observedKind, "stream"); err != nil {
			return err
		}
	}
	if hasMF {
		if err := validateFetchStreamKind(f.req, mf.Kind, "manifest"); err != nil {
			return err
		}
	}
	if hasSeal {
		if err := validateFetchStreamKind(f.req, seal.Kind, "seal"); err != nil {
			return err
		}
	}
	if f.req.KindPolicy != nil || f.req.ExpectedKind != "" {
		if k, ok := f.swarm.router.StreamKind(f.req.SwarmID, f.req.StreamID); ok {
			if err := validateFetchStreamKind(f.req, k, "stream"); err != nil {
				return err
			}
			if f.observedKind == "" {
				f.observedKind = k
			}
		}
	}
	return nil
}

func (f *fetchCoordinator) run(ctx context.Context) (FetchStreamResult, error) {
	sweepDur := f.swarm.schedCfg.MinRTO / 2
	if sweepDur <= 0 || sweepDur > defaultFetchSweepInterval {
		sweepDur = defaultFetchSweepInterval
	}
	ticker := time.NewTicker(sweepDur)
	defer ticker.Stop()

	for {
		now := f.swarm.schedCfg.Now()
		f.drainObserverEvents(now)
		if f.deniedErr != nil {
			return FetchStreamResult{}, f.deniedErr
		}
		f.sweepSchedulerTimeouts(now)

		for _, peerID := range sanitizePeerList(f.swarm.transport.Peers(), f.swarm.nodeID) {
			f.ensurePeerScheduler(peerID, now)
		}

		mf, hasMF := f.swarm.router.Manifest(f.req.SwarmID, f.req.StreamID)
		seal, hasSeal := f.swarm.router.Seal(f.req.SwarmID, f.req.StreamID)

		if err := f.checkRunKindPolicy(mf, hasMF, seal, hasSeal); err != nil {
			return FetchStreamResult{}, err
		}

		total := f.req.ExpectedTotal
		if hasMF && mf.TotalPackets > 0 {
			total = mf.TotalPackets
		}
		if hasSeal && seal.TotalPackets > 0 {
			total = seal.TotalPackets
		}

		if f.req.ExpectedRoot != "" && hasMF && mf.MerkleRoot != "" && mf.MerkleRoot != f.req.ExpectedRoot {
			return FetchStreamResult{}, fmt.Errorf("%w: manifest root %s != expected %s", ErrPacketManifest, mf.MerkleRoot, f.req.ExpectedRoot)
		}
		if f.req.ExpectedRoot != "" && hasSeal && seal.MerkleRoot != "" && seal.MerkleRoot != f.req.ExpectedRoot {
			return FetchStreamResult{}, fmt.Errorf("%w: seal root %s != expected %s", ErrPacketSeal, seal.MerkleRoot, f.req.ExpectedRoot)
		}

		kindReady := true
		if f.req.KindPolicy != nil && !f.req.KindPolicy.IsEmpty() && f.req.ExpectedKind == "" {
			kindReady = hasMF || hasSeal || f.observedKind != ""
		}

		if total > 0 && kindReady {
			missing, err := f.swarm.cache.MissingRangesScoped(f.req.SwarmID, f.req.StreamID, total)
			if err != nil {
				return FetchStreamResult{}, err
			}
			var missingSeqs []uint64
			for _, r := range missing {
				for seq := r.Start; seq < r.End; seq++ {
					missingSeqs = append(missingSeqs, seq)
				}
			}

			// Mark any cached sequences as verified cleanly.
			if len(missingSeqs) == 0 {
				needSeal := f.req.WaitForSeal || (hasMF && mf.TotalPackets == 0)
				if !needSeal || hasSeal {
					return f.assembleAndVerifyResult(mf, hasMF, seal, hasSeal, total)
				}
			} else {
				var mfPtr *PacketManifest
				if hasMF {
					mfPtr = &mf
				}
				f.dispatchPendingAndHedges(ctx, missingSeqs, mfPtr, now)
			}
		}

		f.publishProgressState()

		select {
		case <-ctx.Done():
			return FetchStreamResult{}, ctx.Err()
		case <-f.swarm.closeCh:
			return FetchStreamResult{}, ErrPacketSwarmClosed
		case <-f.obs.wakeCh:
		case <-ticker.C:
		}
	}
}

func (f *fetchCoordinator) drainObserverEvents(now time.Time) {
	events := f.obs.drain()
	for _, ev := range events {
		switch ev.kind {
		case "packet":
			p := ev.packet
			f.lastProgressAt = now
			if p != nil && p.Packet.Kind.Valid() {
				if f.observedKind == "" {
					f.observedKind = p.Packet.Kind
				}
				if err := validateFetchStreamKind(f.req, p.Packet.Kind, "packet"); err != nil && f.deniedErr == nil {
					f.deniedErr = err
				}
			}
			f.verifiedSeqs[p.Packet.Seq] = true
			if p.FromPeer != "" && p.FromPeer != f.swarm.nodeID {
				f.peersUsed[p.FromPeer] = true
				sched := f.ensurePeerScheduler(p.FromPeer, now)
				res := sched.MarkAckChunk(p.Packet.Seq, p.FromPeer, p.Lane, now)
				if res.Unknown {
					// Fallback if transport responded on a different lane or batched AttemptID.
					for _, att := range f.activeBySeq[p.Packet.Seq] {
						if att.peerID == p.FromPeer {
							res = sched.MarkAck(att.attemptID, now)
							break
						}
					}
				}
			}
			f.clearAttemptsForSeq(p.Packet.Seq)

		case "reject":
			rej := ev.reject
			f.rejectedPackets++
			if rej.FromPeer != "" && rej.FromPeer != f.swarm.nodeID {
				if f.rejectedByPeer[rej.FromPeer] == nil {
					f.rejectedByPeer[rej.FromPeer] = make(map[uint64]bool)
				}
				if rej.StreamID == f.req.StreamID {
					f.rejectedByPeer[rej.FromPeer][rej.Seq] = true
				}
				sched := f.ensurePeerScheduler(rej.FromPeer, now)
				attID := rej.AttemptID
				lane := rej.Lane
				if attID != 0 {
					att := f.peerAttemptMeta[peerAttemptKey{peerID: rej.FromPeer, attemptID: attID}]
					if att == nil || (rej.StreamID == f.req.StreamID && att.seq != rej.Seq) {
						attID = 0
					}
				}
				if attID == 0 && rej.StreamID == f.req.StreamID {
					for _, att := range f.activeBySeq[rej.Seq] {
						if att.peerID == rej.FromPeer {
							attID = att.attemptID
							lane = att.lane
							break
						}
					}
				}
				res := sched.MarkInvalidSignature(rej.FromPeer, lane, attID, now, rej.Reason)
				if res.Recorded {
					f.recordRequeued(rej.FromPeer, res.RequeuedChunks)
					for _, c := range res.CancelledAttempts {
						f.removeAttemptRecord(c.PeerID, c.AttemptID)
					}
					if attID != 0 {
						f.removeAttemptRecord(rej.FromPeer, attID)
					}
					if res.Quarantined {
						f.quarantined[rej.FromPeer] = true
					}
				}
				if rej.StreamID == f.req.StreamID {
					if errors.Is(rej.Err, ErrPacketKindDenied) && f.deniedErr == nil {
						if f.req.KindPolicy != nil || f.swarm.router.DefaultKindPolicy() != nil {
							f.deniedErr = rej.Err
						}
					}
					for _, att := range slices.Clone(f.activeBySeq[rej.Seq]) {
						if att.peerID == rej.FromPeer {
							f.removeAttemptRecord(att.peerID, att.attemptID)
						}
					}
				}
			}

		case "have":
			f.lastProgressAt = now
			f.lastHaveAt = now
		case "manifest":
			f.lastProgressAt = now
			if ev.manifest != nil && ev.manifest.Manifest.Kind.Valid() {
				f.observedKind = ev.manifest.Manifest.Kind
				if err := validateFetchStreamKind(f.req, ev.manifest.Manifest.Kind, "manifest"); err != nil && f.deniedErr == nil {
					f.deniedErr = err
				}
			}
		case "seal":
			f.lastProgressAt = now
			if ev.seal != nil && ev.seal.Seal.Kind.Valid() {
				f.observedKind = ev.seal.Seal.Kind
				if err := validateFetchStreamKind(f.req, ev.seal.Seal.Kind, "seal"); err != nil && f.deniedErr == nil {
					f.deniedErr = err
				}
			}
		}
	}
}

func (f *fetchCoordinator) sweepSchedulerTimeouts(now time.Time) {
	for peerID, sched := range f.peerScheds {
		f.sweepPeerTimeouts(peerID, sched, now)
	}
}

func (f *fetchCoordinator) sweepPeerTimeouts(peerID string, sched *MultipathPacketScheduler, now time.Time) bool {
	if sched == nil {
		return false
	}
	losses := sched.SweepTimeouts(now)
	swept := false
	for _, loss := range losses {
		if loss.Recorded {
			swept = true
			f.removeAttemptRecord(peerID, loss.AttemptID)
			if loss.Requeued {
				f.recordRequeued(peerID, []uint64{loss.ChunkSeq})
			}
		}
	}
	return swept
}

func (f *fetchCoordinator) recordRequeued(peerID string, seqs []uint64) {
	if len(seqs) == 0 {
		return
	}
	m := f.peerRequeued[peerID]
	if m == nil {
		m = make(map[uint64]bool, len(seqs))
		f.peerRequeued[peerID] = m
	}
	for _, seq := range seqs {
		m[seq] = true
	}
}

func (f *fetchCoordinator) clearRequeuedSeq(peerID string, seq uint64) {
	m := f.peerRequeued[peerID]
	if m == nil {
		return
	}
	delete(m, seq)
	if len(m) == 0 {
		delete(f.peerRequeued, peerID)
	}
}

func (f *fetchCoordinator) unlinkActiveBySeq(att *activeFetchAttempt) {
	if att == nil {
		return
	}
	list := f.activeBySeq[att.seq]
	for i, cur := range list {
		if cur == att {
			f.activeBySeq[att.seq] = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(f.activeBySeq[att.seq]) == 0 {
		delete(f.activeBySeq, att.seq)
	}
}

func (f *fetchCoordinator) removeAttemptRecord(peerID string, attemptID uint64) {
	if peerID == "" || attemptID == 0 {
		return
	}
	key := peerAttemptKey{peerID: peerID, attemptID: attemptID}
	att := f.peerAttemptMeta[key]
	if att == nil {
		return
	}
	delete(f.peerAttemptMeta, key)
	f.unlinkActiveBySeq(att)
}

func (f *fetchCoordinator) clearAttemptsForSeq(seq uint64) {
	for _, att := range f.activeBySeq[seq] {
		delete(f.peerAttemptMeta, peerAttemptKey{peerID: att.peerID, attemptID: att.attemptID})
	}
	delete(f.activeBySeq, seq)
}

func (f *fetchCoordinator) assignPeerChunk(
	peerID string,
	seq uint64,
	chunkSize int,
	now time.Time,
	onAssigned func(peer string, a PacketAssignment),
) bool {
	if f.verifiedSeqs[seq] || f.rejectedByPeer[peerID][seq] || f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, seq) {
		return false
	}
	sched := f.cleanPeerSchedulerForSeq(peerID, seq, true, now)
	if f.sweepPeerTimeouts(peerID, sched, now) {
		sched = f.cleanPeerSchedulerForSeq(peerID, seq, true, now)
	}
	ps, ok := sched.PeerStats(peerID)
	if !ok || ps.Quarantined || (!ps.BackoffUntil.IsZero() && now.Before(ps.BackoffUntil)) || peerAvailableCwnd(ps) <= 0 {
		return false
	}
	if !sched.EnqueueChunk(seq, chunkSize) && sched.PendingCount() == 0 {
		return false
	}
	assignments := sched.NextAssignments(now, 1)
	if len(assignments) == 0 {
		if sched.PendingCount() > 0 {
			f.rebuildPeerScheduler(peerID, now)
		}
		return false
	}
	assigned := false
	needsRebuild := false
	for _, a := range assignments {
		f.clearRequeuedSeq(peerID, a.ChunkSeq)
		if a.ChunkSeq != seq || a.IsHedge ||
			f.verifiedSeqs[a.ChunkSeq] ||
			f.rejectedByPeer[peerID][a.ChunkSeq] ||
			f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, a.ChunkSeq) {
			needsRebuild = true
			continue
		}
		onAssigned(peerID, a)
		assigned = true
	}
	if needsRebuild || sched.PendingCount() > 0 {
		f.rebuildPeerScheduler(peerID, now)
	}
	return assigned
}

func (f *fetchCoordinator) dispatchPendingAndHedges(ctx context.Context, missingSeqs []uint64, mf *PacketManifest, now time.Time) {
	neighbors := sanitizePeerList(f.swarm.transport.Peers(), f.swarm.nodeID)
	if len(neighbors) == 0 {
		return
	}
	fromPeer, originPeer, mfHops, hasMFRoute := f.swarm.router.ManifestRouteInfo(f.req.SwarmID, f.req.StreamID)
	if !hasMFRoute {
		fromPeer, originPeer, mfHops, hasMFRoute = f.swarm.router.SealRouteInfo(f.req.SwarmID, f.req.StreamID)
	}
	manifestOriginPeer := ""
	if hasMFRoute {
		manifestOriginPeer = originPeer
		if manifestOriginPeer == "" {
			manifestOriginPeer = fromPeer
		}
	}
	chunkSize := DefaultPacketMTU
	if mf != nil && mf.PayloadMTU > 0 {
		chunkSize = mf.PayloadMTU
	}

	var dispatched []*activeFetchAttempt
	enqueueDispatch := func(peer string, a PacketAssignment) {
		att := &activeFetchAttempt{
			attemptID:    a.AttemptID,
			seq:          a.ChunkSeq,
			peerID:       peer,
			lane:         a.Lane,
			dispatchedAt: now,
			pathSRTT:     a.PathSRTT,
		}
		f.peerAttemptMeta[peerAttemptKey{peerID: peer, attemptID: a.AttemptID}] = att
		f.activeBySeq[a.ChunkSeq] = append(f.activeBySeq[a.ChunkSeq], att)
		dispatched = append(dispatched, att)
	}

	// Phase 1: Assign all unassigned missing chunks to highest-scoring eligible peers.
	unassignedCount := 0
	for _, seq := range missingSeqs {
		if len(f.activeBySeq[seq]) > 0 {
			continue
		}
		unassignedCount++
		bestPeer, ok := f.selectBestPeerForSeq(seq, neighbors, mfHops, manifestOriginPeer, now, nil, false)
		if !ok {
			continue
		}
		f.assignPeerChunk(bestPeer, seq, chunkSize, now, enqueueDispatch)
	}

	// Phase 2: Hedged tail-packet stealing when pending work is empty or active attempts stall.
	maxHedges := f.swarm.schedCfg.MaxHedgesPerChunk
	hedgeMult := f.swarm.schedCfg.HedgeRTTMultiplier
	if unassignedCount == 0 || len(f.activeBySeq) > 0 {
		for _, seq := range missingSeqs {
			if f.verifiedSeqs[seq] || f.swarm.cache.Has(f.req.SwarmID, f.req.StreamID, seq) {
				continue
			}
			atts := f.activeBySeq[seq]
			if len(atts) == 0 || len(atts) >= 1+maxHedges {
				continue
			}
			exclude := make(map[string]bool, len(atts))
			for _, att := range atts {
				exclude[att.peerID] = true
			}
			altPeer, ok := f.selectBestPeerForSeq(seq, neighbors, mfHops, manifestOriginPeer, now, exclude, true)
			if !ok {
				continue
			}
			altSched := f.cleanPeerSchedulerForSeq(altPeer, seq, true, now)
			altStats, hasAlt := altSched.PeerStats(altPeer)
			if !hasAlt {
				continue
			}
			altSRTT := bestPeerSRTT(altStats, f.swarm.schedCfg.InitialRTT)

			stalledSelf := true
			fastSteal := true
			for _, att := range atts {
				attSRTT := max(att.pathSRTT, DefaultSchedulerMinRTT)
				if now.Sub(att.dispatchedAt) < time.Duration(float64(attSRTT)*hedgeMult) {
					stalledSelf = false
				}
				if altSRTT*2 > attSRTT || now.Sub(att.dispatchedAt) < time.Duration(float64(altSRTT)*hedgeMult) {
					fastSteal = false
				}
			}
			if !stalledSelf && !fastSteal {
				continue
			}
			f.assignPeerChunk(altPeer, seq, chunkSize, now, func(peer string, a PacketAssignment) {
				f.hedgesIssued++
				enqueueDispatch(peer, a)
			})
		}
	}

	// Build grouped OpPacketWant batches after Phase 1 and Phase 2 finish so any
	// mid-pass rebuildPeerScheduler renumbering or eviction is reflected accurately.
	type wantDispatchKey struct {
		peer string
		lane int
	}
	batches := make(map[wantDispatchKey][]*activeFetchAttempt)
	var batchKeys []wantDispatchKey
	for _, att := range dispatched {
		if att == nil {
			continue
		}
		key := peerAttemptKey{peerID: att.peerID, attemptID: att.attemptID}
		if f.peerAttemptMeta[key] != att {
			continue
		}
		k := wantDispatchKey{peer: att.peerID, lane: att.lane}
		if _, exists := batches[k]; !exists {
			batchKeys = append(batchKeys, k)
		}
		batches[k] = append(batches[k], att)
	}
	sort.Slice(batchKeys, func(i, j int) bool {
		if batchKeys[i].peer != batchKeys[j].peer {
			return batchKeys[i].peer < batchKeys[j].peer
		}
		return batchKeys[i].lane < batchKeys[j].lane
	})

	// Flush grouped OpPacketWant frames across assigned (peer, lane) paths.
	for _, k := range batchKeys {
		batchAtts := batches[k]
		sort.Slice(batchAtts, func(i, j int) bool {
			return batchAtts[i].seq < batchAtts[j].seq
		})
		for off := 0; off < len(batchAtts); off += defaultWantBatchLimit {
			end := min(off+defaultWantBatchLimit, len(batchAtts))
			chunkAtts := batchAtts[off:end]
			seqs := make([]uint64, len(chunkAtts))
			for i, att := range chunkAtts {
				seqs[i] = att.seq
			}
			ranges := seqsToPacketRanges(seqs)
			want, err := NewPacketWant(f.req.StreamID, f.req.SwarmID, ranges, uint64(len(chunkAtts)), now.UnixMilli())
			if err != nil {
				f.failDispatchedBatch(k.peer, chunkAtts, now)
				continue
			}
			if err := f.swarm.router.SendWant(ctx, k.peer, k.lane, chunkAtts[0].attemptID, want, f.swarm.cfg.DefaultHopTTL); err != nil {
				f.failDispatchedBatch(k.peer, chunkAtts, now)
			}
		}
	}
}

func (f *fetchCoordinator) failDispatchedBatch(peerID string, atts []*activeFetchAttempt, now time.Time) {
	sched := f.peerScheds[peerID]
	for _, att := range atts {
		f.removeAttemptRecord(att.peerID, att.attemptID)
		if sched != nil {
			loss := sched.MarkLoss(att.attemptID, now)
			if loss.Recorded && loss.Requeued {
				f.recordRequeued(peerID, []uint64{loss.ChunkSeq})
			}
		}
	}
}

func (f *fetchCoordinator) selectBestPeerForSeq(
	seq uint64,
	neighbors []string,
	mfHops int,
	manifestOriginPeer string,
	now time.Time,
	exclude map[string]bool,
	forHedge bool,
) (string, bool) {
	var haveCandidates []string
	var relayCandidates []string
	anyHaveHolder := false

	for _, p := range neighbors {
		if p == "" || p == f.swarm.nodeID || f.quarantined[p] || f.swarm.router.IsPeerQuarantined(p) {
			continue
		}
		if f.rejectedByPeer[p] != nil && f.rejectedByPeer[p][seq] {
			continue
		}
		hasSeq := f.swarm.router.PeerHasSeq(p, f.req.SwarmID, f.req.StreamID, seq)
		if hasSeq {
			anyHaveHolder = true
		}
		if exclude != nil && exclude[p] {
			continue
		}
		sched := f.ensurePeerScheduler(p, now)
		ps, ok := sched.PeerStats(p)
		if !ok || ps.Quarantined {
			f.quarantined[p] = true
			continue
		}
		if !ps.BackoffUntil.IsZero() && now.Before(ps.BackoffUntil) {
			continue
		}
		if peerAvailableCwnd(ps) <= 0 {
			continue
		}
		if hasSeq {
			haveCandidates = append(haveCandidates, p)
		} else {
			relayCandidates = append(relayCandidates, p)
		}
	}

	if len(haveCandidates) > 0 {
		return f.pickHighestScorePeer(haveCandidates, now)
	}
	if anyHaveHolder {
		// If another non-quarantined peer already holds seq (either busy on cwnd or already
		// serving the primary attempt), wait for it unless hedging after SeedHoldoff.
		if !forHedge && now.Sub(f.lastProgressAt) < f.swarm.cfg.SeedHoldoff {
			return "", false
		}
		if forHedge {
			return "", false
		}
	}
	if len(relayCandidates) == 0 {
		return "", false
	}

	// Only ask non-Have neighbors right away when this node has a single uplink
	// (e.g. partitioned A<->B<->C) or after brief Have discovery grace on multi-peer meshes.
	isSingleUplink := len(neighbors) == 1
	hasDirectOrigin := manifestOriginPeer != "" && slices.Contains(neighbors, manifestOriginPeer)
	isDirectRelay := mfHops > 0 && !hasDirectOrigin && now.Sub(f.startAt) >= min(f.swarm.cfg.HaveDiscoveryGrace, 10*time.Millisecond)
	if !isSingleUplink && !isDirectRelay && (now.Sub(f.lastProgressAt) < f.swarm.cfg.HaveDiscoveryGrace || now.Sub(f.lastHaveAt) < f.swarm.cfg.HaveDiscoveryGrace) {
		return "", false
	}
	if !isSingleUplink && hasDirectOrigin && now.Sub(f.lastProgressAt) < f.swarm.cfg.SeedHoldoff {
		// While directly connected to the stream origin and still making progress
		// within SeedHoldoff, wait for peer OpPacketHave advertisements instead of
		// querying the seed directly or sending speculative Wants to siblings that
		// would relay upstream back to the seed.
		return "", false
	}
	return f.pickHighestScorePeer(relayCandidates, now)
}

func (f *fetchCoordinator) pickHighestScorePeer(candidates []string, now time.Time) (string, bool) {
	bestPeer := ""
	bestScore := -1.0
	for _, p := range candidates {
		sched := f.ensurePeerScheduler(p, now)
		ps, ok := sched.PeerStats(p)
		if !ok {
			continue
		}
		sc := scorePeerFromSnapshot(ps, f.swarm.schedCfg, now)
		if bestPeer == "" || sc > bestScore+1e-9 || (math.Abs(sc-bestScore) <= 1e-9 && p < bestPeer) {
			bestPeer = p
			bestScore = sc
		}
	}
	if bestPeer == "" {
		return "", false
	}
	return bestPeer, true
}

func peerAvailableCwnd(ps PeerSnapshot) int {
	avail := 0
	for _, l := range ps.Lanes {
		if !l.Active {
			continue
		}
		if free := int(math.Floor(l.Cwnd)) - l.InFlight; free > 0 {
			avail += free
		}
	}
	return avail
}

func bestPeerSRTT(ps PeerSnapshot, fallback time.Duration) time.Duration {
	best := fallback
	set := false
	for _, l := range ps.Lanes {
		if !l.Active || l.SRTT <= 0 {
			continue
		}
		if !set || l.SRTT < best {
			best = l.SRTT
			set = true
		}
	}
	return max(best, DefaultSchedulerMinRTT)
}

func scorePeerFromSnapshot(ps PeerSnapshot, cfg PacketSchedulerConfig, now time.Time) float64 {
	best := 0.0
	chunkBytes := float64(max(cfg.DefaultChunkBytes, 1))
	healthFactor := math.Max(0.01, ps.HealthScore*ps.HealthScore)
	for _, l := range ps.Lanes {
		if !l.Active || int(math.Floor(l.Cwnd)) <= l.InFlight {
			continue
		}
		if !l.BackoffUntil.IsZero() && now.Before(l.BackoffUntil) {
			continue
		}
		srttSec := max(l.SRTT.Seconds(), DefaultSchedulerMinRTT.Seconds())
		windowRate := l.Cwnd / srttSec
		rateScore := windowRate
		if l.EwmaThroughputBPS > 0 {
			ewmaPkts := l.EwmaThroughputBPS / chunkBytes
			rateScore = 0.5*windowRate + 0.5*ewmaPkts
		}
		loadFactor := 1.0 / (1.0 + 0.15*float64(l.InFlight) + 0.05*float64(ps.InFlight))
		sc := rateScore * healthFactor * loadFactor
		if sc > best {
			best = sc
		}
	}
	return best
}

func (f *fetchCoordinator) publishProgressState() {
	active := make([]string, 0, len(f.peersUsed))
	for p := range f.peersUsed {
		active = append(active, p)
	}
	sort.Strings(active)

	var quarantined []string
	for p := range f.quarantined {
		quarantined = append(quarantined, p)
	}
	sort.Strings(quarantined)

	f.swarm.mu.Lock()
	st := f.swarm.streamProgress[f.sk]
	st.activePeers = active
	st.quarantinedPeers = quarantined
	st.hedgesIssued = f.hedgesIssued
	st.rejectedPackets = f.rejectedPackets
	f.swarm.streamProgress[f.sk] = st
	f.swarm.mu.Unlock()
}

func (f *fetchCoordinator) assembleAndVerifyResult(
	mf PacketManifest,
	hasMF bool,
	seal PacketStreamSeal,
	hasSeal bool,
	total uint64,
) (FetchStreamResult, error) {
	packets := make([]SignedPacket, total)
	var totalBytes uint64
	for seq := uint64(0); seq < total; seq++ {
		pkt, ok, err := f.swarm.cache.Get(f.req.SwarmID, f.req.StreamID, seq)
		if err != nil {
			return FetchStreamResult{}, err
		}
		if !ok {
			return FetchStreamResult{}, fmt.Errorf("%w: missing packet seq %d during assembly", ErrInvalidPacket, seq)
		}
		if err := validateFetchStreamKind(f.req, pkt.Kind, "packet"); err != nil {
			return FetchStreamResult{}, err
		}
		packets[seq] = pkt
		totalBytes += uint64(len(pkt.Payload))
	}

	if hasMF {
		if err := validateFetchStreamKind(f.req, mf.Kind, "manifest"); err != nil {
			return FetchStreamResult{}, err
		}
	}
	if hasSeal {
		if err := validateFetchStreamKind(f.req, seal.Kind, "seal"); err != nil {
			return FetchStreamResult{}, err
		}
	}

	expectedPub := slices.Clone(f.req.ExpectedAuthorPub)
	if len(expectedPub) == 0 && hasMF {
		expectedPub = slices.Clone(mf.AuthorPubKey)
	}
	if len(expectedPub) == 0 && hasSeal {
		expectedPub = slices.Clone(seal.AuthorPubKey)
	}
	if len(expectedPub) == 0 {
		expectedPub = slices.Clone(packets[0].AuthorPubKey)
	}

	var mfPtr *PacketManifest
	if hasMF {
		cp := mf.Clone()
		mfPtr = &cp
	}
	var sealPtr *PacketStreamSeal
	if hasSeal {
		cp := seal.Clone()
		sealPtr = &cp
		if err := VerifyPacketStreamComplete(mfPtr, packets, seal, expectedPub); err != nil {
			return FetchStreamResult{}, err
		}
	} else {
		if err := VerifyPacketChain(packets, expectedPub); err != nil {
			return FetchStreamResult{}, err
		}
		if mfPtr != nil && mfPtr.MerkleRoot != "" {
			hashes := make([]string, len(packets))
			for i := range packets {
				hashes[i] = packets[i].PacketHash()
				if err := VerifySignedPacketMerkleProof(packets[i], mfPtr.MerkleRoot, mfPtr.TotalPackets); err != nil {
					return FetchStreamResult{}, err
				}
			}
			gotRoot, err := ComputePacketMerkleRoot(hashes)
			if err != nil {
				return FetchStreamResult{}, err
			}
			if gotRoot != mfPtr.MerkleRoot {
				return FetchStreamResult{}, fmt.Errorf("%w: merkle root mismatch", ErrPacketMerkleProof)
			}
		}
	}

	payload := make([]byte, 0, totalBytes)
	for i := range packets {
		payload = append(payload, packets[i].Payload...)
	}
	sum := sha256.Sum256(payload)
	totalSHA := hex.EncodeToString(sum[:])
	if mfPtr != nil && mfPtr.TotalSHA256 != "" && mfPtr.TotalSHA256 != totalSHA {
		return FetchStreamResult{}, fmt.Errorf("%w: payload sha256 %s != manifest %s", ErrPacketDigest, totalSHA, mfPtr.TotalSHA256)
	}

	peersUsed := make([]string, 0, len(f.peersUsed))
	for p := range f.peersUsed {
		peersUsed = append(peersUsed, p)
	}
	sort.Strings(peersUsed)

	var quarantined []string
	for p := range f.quarantined {
		quarantined = append(quarantined, p)
	}
	sort.Strings(quarantined)

	f.swarm.mu.Lock()
	st := f.swarm.streamProgress[f.sk]
	st.verifiedComplete = true
	st.activePeers = peersUsed
	st.quarantinedPeers = quarantined
	st.hedgesIssued = f.hedgesIssued
	st.rejectedPackets = f.rejectedPackets
	f.swarm.streamProgress[f.sk] = st
	f.swarm.mu.Unlock()

	return FetchStreamResult{
		StreamID:         f.req.StreamID,
		SwarmID:          f.req.SwarmID,
		Manifest:         mfPtr,
		Seal:             sealPtr,
		Packets:          packets,
		Payload:          payload,
		TotalSHA256:      totalSHA,
		Verified:         true,
		PeersUsed:        peersUsed,
		HedgesIssued:     f.hedgesIssued,
		RejectedPackets:  f.rejectedPackets,
		QuarantinedPeers: quarantined,
	}, nil
}

// StreamProgress returns live stream reception, missing ranges, RLE/bitset Have
// state, and Byzantine quarantine metrics without blocking.
func (s *PacketSwarm) StreamProgress(swarmID, streamID string) (StreamProgress, error) {
	if s == nil {
		return StreamProgress{}, ErrPacketSwarmClosed
	}
	if !validPacketToken(streamID, false) || !validPacketToken(swarmID, true) {
		return StreamProgress{}, fmt.Errorf("%w: invalid stream/swarm token", ErrInvalidPacket)
	}

	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}
	mf, hasMF := s.router.Manifest(swarmID, streamID)
	seal, hasSeal := s.router.Seal(swarmID, streamID)

	s.mu.Lock()
	highSeq, hasHighSeq := s.knownHighestSeq[sk]
	st := s.streamProgress[sk]
	s.mu.Unlock()

	var knownTotal uint64
	if hasMF && mf.TotalPackets > 0 {
		knownTotal = mf.TotalPackets
	}
	if hasSeal && seal.TotalPackets > 0 {
		knownTotal = seal.TotalPackets
	}
	bitCount := knownTotal
	if bitCount == 0 && hasHighSeq {
		bitCount = highSeq + 1
	}

	var receivedCount uint64
	var receivedBytes uint64
	var missing []PacketRange
	var havePtr *PacketHave

	if bitCount > 0 {
		have, err := s.cache.HavePacketScoped(swarmID, streamID, bitCount, s.cfg.HaveEncoding)
		if err != nil {
			return StreamProgress{}, err
		}
		havePtr = &have
		seqs, err := have.DecodeSeqs()
		if err != nil {
			return StreamProgress{}, err
		}
		receivedCount = uint64(len(seqs))
		for _, seq := range seqs {
			if pkt, ok, gErr := s.cache.Get(swarmID, streamID, seq); gErr == nil && ok {
				receivedBytes += uint64(len(pkt.Payload))
			}
		}
		if knownTotal > 0 {
			missing, err = s.cache.MissingRangesScoped(swarmID, streamID, knownTotal)
			if err != nil {
				return StreamProgress{}, err
			}
		}
	}

	return StreamProgress{
		SwarmID:          swarmID,
		StreamID:         streamID,
		KnownTotal:       knownTotal,
		ReceivedPackets:  receivedCount,
		ReceivedBytes:    receivedBytes,
		MissingRanges:    missing,
		HaveBitset:       havePtr,
		ManifestReceived: hasMF,
		Sealed:           hasSeal,
		VerifiedComplete: st.verifiedComplete,
		ActivePeers:      slices.Clone(st.activePeers),
		QuarantinedPeers: slices.Clone(st.quarantinedPeers),
		HedgesIssued:     st.hedgesIssued,
		RejectedPackets:  st.rejectedPackets,
		LastError:        st.lastError,
	}, nil
}

// SubscribePackets streams verified manifests, packets, and seals matching filter
// until ctx cancels or PacketSwarm closes.
func (s *PacketSwarm) SubscribePackets(ctx context.Context, filter PacketSubscriptionFilter) (<-chan PacketEvent, error) {
	if s == nil {
		return nil, ErrPacketSwarmClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrPacketSwarmClosed
	}
	s.nextSubID++
	sub := &packetSubscriber{
		id:     s.nextSubID,
		filter: filter,
		ch:     make(chan PacketEvent, 64),
		wakeCh: make(chan struct{}, 1),
	}
	if filter.ReplayExisting && filter.StreamID != "" {
		s.queueReplayLocked(sub)
	}
	s.subs[sub.id] = sub
	s.mu.Unlock()

	s.wg.Add(1)
	go s.runSubscriber(ctx, sub)
	return sub.ch, nil
}

func (s *PacketSwarm) queueReplayLocked(sub *packetSubscriber) {
	swarmID := sub.filter.SwarmID
	streamID := sub.filter.StreamID
	mf, hasMF := s.router.Manifest(swarmID, streamID)
	seal, hasSeal := s.router.Seal(swarmID, streamID)
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}

	if hasMF && matchesPacketFilter(sub.filter, swarmID, streamID, mf.Kind) {
		sub.enqueue(PacketEvent{
			SwarmID:    swarmID,
			StreamID:   streamID,
			Kind:       mf.Kind,
			Manifest:   cloneManifestPtr(&mf),
			ReceivedAt: time.Now().UTC(),
			FromPeer:   s.nodeID,
		})
	}
	upper := uint64(0)
	if hasMF && mf.TotalPackets > 0 {
		upper = mf.TotalPackets
	}
	if hasSeal && seal.TotalPackets > 0 {
		upper = seal.TotalPackets
	}
	if upper == 0 {
		if hi, ok := s.knownHighestSeq[sk]; ok {
			upper = hi + 1
		}
	}
	for seq := uint64(0); seq < upper; seq++ {
		if pkt, ok, err := s.cache.Get(swarmID, streamID, seq); err == nil && ok {
			if matchesPacketFilter(sub.filter, swarmID, streamID, pkt.Kind) {
				cp := pkt.Clone()
				if !sub.filter.IncludePayload {
					cp.Payload = nil
				}
				sub.enqueue(PacketEvent{
					SwarmID:    swarmID,
					StreamID:   streamID,
					Kind:       cp.Kind,
					Seq:        cp.Seq,
					Packet:     &cp,
					ReceivedAt: time.Now().UTC(),
					FromPeer:   s.nodeID,
				})
			}
		}
	}
	if hasSeal && matchesPacketFilter(sub.filter, swarmID, streamID, seal.Kind) {
		sub.enqueue(PacketEvent{
			SwarmID:    swarmID,
			StreamID:   streamID,
			Kind:       seal.Kind,
			Seal:       cloneSealPtr(&seal),
			Complete:   true,
			ReceivedAt: time.Now().UTC(),
			FromPeer:   s.nodeID,
		})
	}
}

func (sub *packetSubscriber) enqueue(ev PacketEvent) {
	sub.mu.Lock()
	if sub.closed {
		sub.mu.Unlock()
		return
	}
	sub.queue = append(sub.queue, ev)
	sub.mu.Unlock()
	select {
	case sub.wakeCh <- struct{}{}:
	default:
	}
}

func (sub *packetSubscriber) stop() {
	sub.mu.Lock()
	sub.closed = true
	sub.queue = nil
	sub.mu.Unlock()
	select {
	case sub.wakeCh <- struct{}{}:
	default:
	}
}

func (s *PacketSwarm) runSubscriber(ctx context.Context, sub *packetSubscriber) {
	defer s.wg.Done()
	defer close(sub.ch)
	defer func() {
		s.mu.Lock()
		delete(s.subs, sub.id)
		s.mu.Unlock()
		sub.stop()
	}()

	for {
		sub.mu.Lock()
		if sub.closed {
			sub.mu.Unlock()
			return
		}
		batch := sub.queue
		sub.queue = nil
		sub.mu.Unlock()

		for _, ev := range batch {
			select {
			case sub.ch <- ev:
			case <-ctx.Done():
				return
			case <-s.closeCh:
				return
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		case <-sub.wakeCh:
		}
	}
}

func matchesPacketFilter(filter PacketSubscriptionFilter, swarmID, streamID string, kind PacketKind) bool {
	if filter.SwarmID != "" && filter.SwarmID != swarmID {
		return false
	}
	if filter.StreamID != "" && filter.StreamID != streamID {
		return false
	}
	if len(filter.Kinds) > 0 && kind != "" && !slices.Contains(filter.Kinds, kind) {
		return false
	}
	return true
}

func (s *PacketSwarm) publishSubscriberEvent(ev PacketEvent) {
	s.mu.Lock()
	subs := make([]*packetSubscriber, 0, len(s.subs))
	for _, sub := range s.subs {
		if matchesPacketFilter(sub.filter, ev.SwarmID, ev.StreamID, ev.Kind) {
			subs = append(subs, sub)
		}
	}
	s.mu.Unlock()

	for _, sub := range subs {
		cp := ev
		if ev.Manifest != nil {
			cp.Manifest = cloneManifestPtr(ev.Manifest)
		}
		if ev.Packet != nil {
			pcp := ev.Packet.Clone()
			if !sub.filter.IncludePayload {
				pcp.Payload = nil
			}
			cp.Packet = &pcp
		}
		if ev.Seal != nil {
			cp.Seal = cloneSealPtr(ev.Seal)
		}
		sub.enqueue(cp)
	}
}

func (s *PacketSwarm) registerFetchObserver(sk routerStreamKey, obs *fetchObserver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := s.fetchObservers[sk]
	if m == nil {
		m = make(map[*fetchObserver]struct{})
		s.fetchObservers[sk] = m
	}
	m[obs] = struct{}{}
}

func (s *PacketSwarm) unregisterFetchObserver(sk routerStreamKey, obs *fetchObserver) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.fetchObservers[sk]; m != nil {
		delete(m, obs)
		if len(m) == 0 {
			delete(s.fetchObservers, sk)
		}
	}
}

func (s *PacketSwarm) notifyObservers(sk routerStreamKey, ev fetchStreamEvent) {
	s.mu.Lock()
	m := s.fetchObservers[sk]
	list := make([]*fetchObserver, 0, len(m))
	for obs := range m {
		list = append(list, obs)
	}
	s.mu.Unlock()

	for _, obs := range list {
		obs.push(ev)
	}
}

func (s *PacketSwarm) onRouterManifest(ev RouterManifestEvent) {
	sk := routerStreamKey{SwarmID: ev.SwarmID, StreamID: ev.StreamID}
	s.notifyObservers(sk, fetchStreamEvent{kind: "manifest", manifest: &ev})
	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    ev.SwarmID,
		StreamID:   ev.StreamID,
		Kind:       ev.Manifest.Kind,
		Manifest:   cloneManifestPtr(&ev.Manifest),
		ReceivedAt: ev.At,
		FromPeer:   ev.FromPeer,
	})
}

func (s *PacketSwarm) onRouterPacket(ev RouterPacketVerifyEvent) {
	sk := routerStreamKey{SwarmID: ev.SwarmID, StreamID: ev.StreamID}
	s.mu.Lock()
	if cur, ok := s.knownHighestSeq[sk]; !ok || ev.Packet.Seq > cur {
		s.knownHighestSeq[sk] = ev.Packet.Seq
	}
	isSeedPush := s.seedPushStreams[sk]
	s.mu.Unlock()

	if !s.cfg.DisableAutoHave && !isSeedPush {
		s.markHaveDirty(sk)
	}

	s.notifyObservers(sk, fetchStreamEvent{kind: "packet", packet: &ev})
	pktCopy := ev.Packet.Clone()
	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    ev.SwarmID,
		StreamID:   ev.StreamID,
		Kind:       pktCopy.Kind,
		Seq:        pktCopy.Seq,
		Packet:     &pktCopy,
		ReceivedAt: ev.At,
		FromPeer:   ev.FromPeer,
	})
}

func (s *PacketSwarm) onRouterHave(ev RouterHaveEvent) {
	sk := routerStreamKey{SwarmID: ev.SwarmID, StreamID: ev.StreamID}
	s.notifyObservers(sk, fetchStreamEvent{kind: "have", have: &ev})
}

func (s *PacketSwarm) onRouterSeal(ev RouterSealEvent) {
	sk := routerStreamKey{SwarmID: ev.SwarmID, StreamID: ev.StreamID}
	s.mu.Lock()
	if cur, ok := s.knownHighestSeq[sk]; !ok || ev.Seal.TotalPackets > cur+1 {
		if ev.Seal.TotalPackets > 0 {
			s.knownHighestSeq[sk] = ev.Seal.TotalPackets - 1
		}
	}
	s.mu.Unlock()

	s.notifyObservers(sk, fetchStreamEvent{kind: "seal", seal: &ev})
	s.publishSubscriberEvent(PacketEvent{
		SwarmID:    ev.SwarmID,
		StreamID:   ev.StreamID,
		Kind:       ev.Seal.Kind,
		Seal:       cloneSealPtr(&ev.Seal),
		Complete:   true,
		ReceivedAt: ev.At,
		FromPeer:   ev.FromPeer,
	})
}

func (s *PacketSwarm) onRouterReject(ev RouterPacketRejectEvent) {
	sk := routerStreamKey{SwarmID: ev.SwarmID, StreamID: ev.StreamID}
	s.mu.Lock()
	st := s.streamProgress[sk]
	st.rejectedPackets++
	st.lastError = ev.Reason
	s.streamProgress[sk] = st
	// Notify observers across matching stream OR all active fetch observers if streamID empty.
	var targets []*fetchObserver
	if ev.StreamID != "" {
		for obs := range s.fetchObservers[sk] {
			targets = append(targets, obs)
		}
	} else {
		for _, m := range s.fetchObservers {
			for obs := range m {
				targets = append(targets, obs)
			}
		}
	}
	s.mu.Unlock()

	for _, obs := range targets {
		obs.push(fetchStreamEvent{kind: "reject", reject: &ev})
	}
}

func (s *PacketSwarm) markHaveDirty(sk routerStreamKey) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.haveDirty[sk] = true
	s.mu.Unlock()
	select {
	case s.haveWakeCh <- struct{}{}:
	default:
	}
}

func (s *PacketSwarm) runHaveBroadcaster() {
	defer s.wg.Done()
	for {
		select {
		case <-s.closeCh:
			return
		case <-s.haveWakeCh:
		}

		// Brief coalesce window so bursts of slice arrivals produce a single compact Have.
		timer := time.NewTimer(defaultHaveCoalesceDelay)
		select {
		case <-s.closeCh:
			timer.Stop()
			return
		case <-timer.C:
		}

		s.mu.Lock()
		dirty := s.haveDirty
		s.haveDirty = make(map[routerStreamKey]bool)
		s.mu.Unlock()

		for sk := range dirty {
			var bitCount uint64
			if mf, ok := s.router.Manifest(sk.SwarmID, sk.StreamID); ok && mf.TotalPackets > 0 {
				bitCount = mf.TotalPackets
			} else if seal, ok := s.router.Seal(sk.SwarmID, sk.StreamID); ok && seal.TotalPackets > 0 {
				bitCount = seal.TotalPackets
			} else {
				s.mu.Lock()
				if hi, ok := s.knownHighestSeq[sk]; ok {
					bitCount = hi + 1
				}
				s.mu.Unlock()
			}
			if bitCount == 0 {
				continue
			}
			peers := sanitizePeerList(s.transport.Peers(), s.nodeID)
			if len(peers) == 0 {
				continue
			}
			_ = s.router.BroadcastHave(context.Background(), sk.SwarmID, sk.StreamID, bitCount, s.cfg.HaveEncoding, peers)
		}
	}
}

func sanitizePeerList(peers []string, self string) []string {
	if len(peers) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(peers))
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		p = strings.TrimSpace(p)
		if p == "" || p == self || seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func cloneManifestPtr(m *PacketManifest) *PacketManifest {
	if m == nil {
		return nil
	}
	cp := m.Clone()
	return &cp
}

func cloneSealPtr(s *PacketStreamSeal) *PacketStreamSeal {
	if s == nil {
		return nil
	}
	cp := s.Clone()
	return &cp
}

func generatePacketRandomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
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

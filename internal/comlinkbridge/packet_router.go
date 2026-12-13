package comlinkbridge

import (
	"bytes"
	"container/list"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"sort"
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

	defaultRouterDedupCap       = 65536
	defaultRouterDedupTTL       = 2 * time.Minute
	defaultRouterPendingWantTTL = 30 * time.Second
	defaultRouterWantFanoutCap  = 4096
)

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

// --- Virtual In-Memory Chaos/Partitioned Mesh Transport ---

// MeshFrameInterceptor inspects, mutates, or drops frames traversing a virtual link.
// Returning keep=false drops the frame silently on the wire.
type MeshFrameInterceptor func(fromPeer, toPeer string, lane int, frame MeshPacketFrame) (out MeshPacketFrame, keep bool)

// InMemoryMeshLinkOptions configures latency, loss, bandwidth, and fault injection on a virtual link.
type InMemoryMeshLinkOptions struct {
	Latency      time.Duration
	Jitter       time.Duration
	DropRate     float64
	BandwidthBPS float64
	Interceptor  MeshFrameInterceptor
}

// InMemoryNodeTrafficStats reports exact wire frames sent/delivered/dropped for a virtual node.
type InMemoryNodeTrafficStats struct {
	DataFramesSent    uint64
	ControlFramesSent uint64
	BytesSent         uint64
	FramesDelivered   uint64
	FramesDropped     uint64
	FramesSentByOp    map[string]uint64
}

type inMemoryLink struct {
	mu        sync.Mutex
	opts      InMemoryMeshLinkOptions
	busyUntil time.Time
	rng       *mrand.Rand
}

type inMemoryQueuedDelivery struct {
	delivery MeshPacketDelivery
}

type inMemoryLaneWorker struct {
	mu       sync.Mutex
	queue    []inMemoryQueuedDelivery
	notifyCh chan struct{}
}

// InMemoryPacketMesh implements a race-safe virtual multi-node mesh with arbitrary
// topologies (including partitioned A<->B<->C graphs, cycles, asymmetric latencies,
// K=4 independent non-blocking lane queues, and Byzantine wire interceptors).
type InMemoryPacketMesh struct {
	mu        sync.RWMutex
	closed    bool
	closeCh   chan struct{}
	lanes     int
	nodes     map[string]*InMemoryMeshEndpoint
	links     map[string]map[string]*inMemoryLink
	linkSeed  atomic.Uint64
	wg        sync.WaitGroup
	ctx       context.Context
	cancelCtx context.CancelFunc
}

// NewInMemoryPacketMesh creates a virtual packet mesh with K striped lanes per link.
func NewInMemoryPacketMesh(lanes int) *InMemoryPacketMesh {
	if lanes <= 0 {
		lanes = DefaultSchedulerLanes
	}
	if lanes > MaxComlinkDataLanes {
		lanes = MaxComlinkDataLanes
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &InMemoryPacketMesh{
		closeCh:   make(chan struct{}),
		lanes:     lanes,
		nodes:     make(map[string]*InMemoryMeshEndpoint),
		links:     make(map[string]map[string]*inMemoryLink),
		ctx:       ctx,
		cancelCtx: cancel,
	}
}

// AddNode registers (or returns) a virtual endpoint for peerID.
func (m *InMemoryPacketMesh) AddNode(peerID string) *InMemoryMeshEndpoint {
	peerID = strings.TrimSpace(peerID)
	m.mu.Lock()
	defer m.mu.Unlock()
	if ep, ok := m.nodes[peerID]; ok {
		return ep
	}
	ep := &InMemoryMeshEndpoint{
		mesh:           m,
		peerID:         peerID,
		subs:           make(map[uint64]func(context.Context, MeshPacketDelivery)),
		laneWorkers:    make([]*inMemoryLaneWorker, m.lanes),
		framesSentByOp: make(map[string]uint64),
	}
	for lane := range m.lanes {
		w := &inMemoryLaneWorker{
			notifyCh: make(chan struct{}, 1),
		}
		ep.laneWorkers[lane] = w
		m.wg.Add(1)
		go ep.runLaneWorker(w)
	}
	m.nodes[peerID] = ep
	return ep
}

// ConnectBidirectional establishes bidirectional links between peerA and peerB.
func (m *InMemoryPacketMesh) ConnectBidirectional(peerA, peerB string, opts *InMemoryMeshLinkOptions) {
	m.ConnectDirectional(peerA, peerB, opts)
	m.ConnectDirectional(peerB, peerA, opts)
}

// ConnectDirectional creates or updates a directed link fromPeer -> toPeer.
func (m *InMemoryPacketMesh) ConnectDirectional(fromPeer, toPeer string, opts *InMemoryMeshLinkOptions) {
	fromPeer = strings.TrimSpace(fromPeer)
	toPeer = strings.TrimSpace(toPeer)
	if fromPeer == "" || toPeer == "" || fromPeer == toPeer {
		return
	}
	m.AddNode(fromPeer)
	m.AddNode(toPeer)

	var o InMemoryMeshLinkOptions
	if opts != nil {
		o = *opts
	}
	seed := m.linkSeed.Add(1)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	if m.links[fromPeer] == nil {
		m.links[fromPeer] = make(map[string]*inMemoryLink)
	}
	m.links[fromPeer][toPeer] = &inMemoryLink{
		opts: o,
		rng:  mrand.New(mrand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
	}
}

// Disconnect removes both directional links between peerA and peerB.
func (m *InMemoryPacketMesh) Disconnect(peerA, peerB string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.links[peerA] != nil {
		delete(m.links[peerA], peerB)
	}
	if m.links[peerB] != nil {
		delete(m.links[peerB], peerA)
	}
}

// SetInterceptor installs or clears a wire fault-injection interceptor on fromPeer -> toPeer.
func (m *InMemoryPacketMesh) SetInterceptor(fromPeer, toPeer string, fn MeshFrameInterceptor) {
	m.mu.RLock()
	var lnk *inMemoryLink
	if m.links[fromPeer] != nil {
		lnk = m.links[fromPeer][toPeer]
	}
	m.mu.RUnlock()
	if lnk == nil {
		return
	}
	lnk.mu.Lock()
	lnk.opts.Interceptor = fn
	lnk.mu.Unlock()
}

// TrafficStats returns exact wire counters for peerID.
func (m *InMemoryPacketMesh) TrafficStats(peerID string) InMemoryNodeTrafficStats {
	m.mu.RLock()
	ep := m.nodes[peerID]
	m.mu.RUnlock()
	if ep == nil {
		return InMemoryNodeTrafficStats{}
	}
	return ep.TrafficStats()
}

// Close shuts down all lane workers and releases virtual mesh resources cleanly.
func (m *InMemoryPacketMesh) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	close(m.closeCh)
	m.cancelCtx()
	m.mu.Unlock()
	m.wg.Wait()
	return nil
}

// InMemoryMeshEndpoint implements MeshPacketTransport for a single virtual node.
type InMemoryMeshEndpoint struct {
	mesh        *InMemoryPacketMesh
	peerID      string
	subMu       sync.RWMutex
	nextSubID   uint64
	subs        map[uint64]func(context.Context, MeshPacketDelivery)
	laneWorkers []*inMemoryLaneWorker

	statsMu        sync.Mutex
	dataSent       uint64
	ctrlSent       uint64
	bytesSent      uint64
	delivered      uint64
	dropped        uint64
	framesSentByOp map[string]uint64
}

func (e *InMemoryMeshEndpoint) LocalPeerID() string {
	return e.peerID
}

func (e *InMemoryMeshEndpoint) Peers() []string {
	if e == nil || e.mesh == nil {
		return nil
	}
	e.mesh.mu.RLock()
	defer e.mesh.mu.RUnlock()
	adj := e.mesh.links[e.peerID]
	if len(adj) == 0 {
		return nil
	}
	peers := make([]string, 0, len(adj))
	for p := range adj {
		peers = append(peers, p)
	}
	sort.Strings(peers)
	return peers
}

func (e *InMemoryMeshEndpoint) Subscribe(handler func(context.Context, MeshPacketDelivery)) func() {
	if e == nil || handler == nil {
		return func() {}
	}
	e.subMu.Lock()
	e.nextSubID++
	id := e.nextSubID
	e.subs[id] = handler
	e.subMu.Unlock()
	return func() {
		e.subMu.Lock()
		delete(e.subs, id)
		e.subMu.Unlock()
	}
}

func (e *InMemoryMeshEndpoint) TrafficStats() InMemoryNodeTrafficStats {
	e.statsMu.Lock()
	defer e.statsMu.Unlock()
	byOp := make(map[string]uint64, len(e.framesSentByOp))
	for k, v := range e.framesSentByOp {
		byOp[k] = v
	}
	return InMemoryNodeTrafficStats{
		DataFramesSent:    e.dataSent,
		ControlFramesSent: e.ctrlSent,
		BytesSent:         e.bytesSent,
		FramesDelivered:   e.delivered,
		FramesDropped:     e.dropped,
		FramesSentByOp:    byOp,
	}
}

func (e *InMemoryMeshEndpoint) Send(ctx context.Context, peerID string, lane int, frame MeshPacketFrame) error {
	if e == nil || e.mesh == nil {
		return ErrMeshTransportClosed
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	m := e.mesh
	m.mu.RLock()
	closed := m.closed
	var lnk *inMemoryLink
	if m.links[e.peerID] != nil {
		lnk = m.links[e.peerID][peerID]
	}
	target := m.nodes[peerID]
	numLanes := m.lanes
	m.mu.RUnlock()

	if closed {
		return ErrMeshTransportClosed
	}
	if lnk == nil || target == nil {
		return fmt.Errorf("%w: %s -> %s", ErrMeshPeerUnreachable, e.peerID, peerID)
	}
	if lane < 0 {
		lane = 0
	}
	if numLanes > 0 {
		lane = lane % numLanes
	}

	wire := frame.Clone()
	wire.FromPeer = e.peerID
	wire.Lane = lane
	if wire.OriginPeer == "" {
		wire.OriginPeer = e.peerID
	}

	frameBytes := estimateMeshFrameBytes(wire)
	e.recordSentFrame(wire.Envelope.NectereOp, frameBytes)

	lnk.mu.Lock()
	opts := lnk.opts
	dropped := opts.DropRate > 0 && lnk.rng.Float64() < opts.DropRate
	var jitterDur time.Duration
	if !dropped && opts.Jitter > 0 {
		jitterDur = time.Duration(lnk.rng.Int64N(int64(opts.Jitter) + 1))
	}
	var serDelay time.Duration
	if !dropped && opts.BandwidthBPS > 0 {
		now := time.Now()
		start := now
		if lnk.busyUntil.After(start) {
			start = lnk.busyUntil
		}
		serDur := time.Duration(float64(frameBytes) / opts.BandwidthBPS * float64(time.Second))
		if serDur < time.Microsecond {
			serDur = time.Microsecond
		}
		lnk.busyUntil = start.Add(serDur)
		serDelay = start.Add(serDur).Sub(now)
	}
	lnk.mu.Unlock()

	if dropped {
		e.recordDrop()
		return nil
	}
	if opts.Interceptor != nil {
		mod, keep := opts.Interceptor(e.peerID, peerID, lane, wire.Clone())
		if !keep {
			e.recordDrop()
			return nil
		}
		wire = mod.Clone()
	}

	totalDelay := opts.Latency + jitterDur + serDelay
	del := MeshPacketDelivery{
		FromPeer:   e.peerID,
		Lane:       lane,
		ReceivedAt: time.Now().UTC(),
		Frame:      wire,
	}
	if totalDelay <= 0 {
		target.enqueueLaneDelivery(lane, del)
		return nil
	}

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		timer := time.NewTimer(totalDelay)
		defer timer.Stop()
		select {
		case <-timer.C:
			del.ReceivedAt = time.Now().UTC()
			target.enqueueLaneDelivery(lane, del)
		case <-m.closeCh:
		}
	}()
	return nil
}

func (e *InMemoryMeshEndpoint) recordSentFrame(op string, nbytes uint64) {
	e.statsMu.Lock()
	defer e.statsMu.Unlock()
	if op == OpPacketData {
		e.dataSent++
	} else {
		e.ctrlSent++
	}
	e.bytesSent += nbytes
	e.framesSentByOp[op]++
}

func (e *InMemoryMeshEndpoint) recordDrop() {
	e.statsMu.Lock()
	e.dropped++
	e.statsMu.Unlock()
}

func (e *InMemoryMeshEndpoint) recordDelivered() {
	e.statsMu.Lock()
	e.delivered++
	e.statsMu.Unlock()
}

func (e *InMemoryMeshEndpoint) enqueueLaneDelivery(lane int, del MeshPacketDelivery) {
	if lane < 0 || lane >= len(e.laneWorkers) {
		lane = 0
	}
	w := e.laneWorkers[lane]
	w.mu.Lock()
	w.queue = append(w.queue, inMemoryQueuedDelivery{delivery: del})
	w.mu.Unlock()
	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

func (e *InMemoryMeshEndpoint) runLaneWorker(w *inMemoryLaneWorker) {
	defer e.mesh.wg.Done()
	for {
		w.mu.Lock()
		batch := w.queue
		w.queue = nil
		w.mu.Unlock()

		for _, item := range batch {
			e.dispatchToSubs(item.delivery)
		}

		select {
		case <-e.mesh.closeCh:
			return
		case <-w.notifyCh:
		}
	}
}

func (e *InMemoryMeshEndpoint) dispatchToSubs(del MeshPacketDelivery) {
	e.recordDelivered()
	e.subMu.RLock()
	subs := make([]func(context.Context, MeshPacketDelivery), 0, len(e.subs))
	for _, fn := range e.subs {
		subs = append(subs, fn)
	}
	e.subMu.RUnlock()

	for _, fn := range subs {
		fn(e.mesh.ctx, MeshPacketDelivery{
			FromPeer:   del.FromPeer,
			Lane:       del.Lane,
			ReceivedAt: del.ReceivedAt,
			Frame:      del.Frame.Clone(),
		})
	}
}

func estimateMeshFrameBytes(f MeshPacketFrame) uint64 {
	n := uint64(128 + len(f.MsgID) + len(f.StreamIDOrEmpty()) + len(f.FromPeer) + len(f.OriginPeer))
	if f.Envelope.Packet != nil {
		n += uint64(len(f.Envelope.Packet.Payload) + 256)
	}
	if f.Envelope.Have != nil {
		n += uint64(len(f.Envelope.Have.Data) + 64)
	}
	if f.Envelope.Want != nil {
		n += uint64(len(f.Envelope.Want.Ranges)*16 + 64)
	}
	if f.Envelope.Ack != nil {
		n += uint64(len(f.Envelope.Ack.SelectiveBitset) + 64)
	}
	return n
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

	mu                sync.Mutex
	closed            bool
	seenMsgs          *routerDedupCache
	seenData          *routerDedupCache
	seenWants         *routerDedupCache
	manifests         map[routerStreamKey]PacketManifest
	manifestMeta      map[routerStreamKey]routerManifestRouteInfo
	seals             map[routerStreamKey]PacketStreamSeal
	pinnedAuthors     map[routerStreamKey]ed25519.PublicKey
	trustedAuthors    map[string]map[string][]ed25519.PublicKey // swarmID -> authorID ("" = any) -> keys
	peerHave          map[string]map[routerStreamKey]map[uint64]bool
	pendingWants      map[routerSeqKey][]pendingWantWaiter
	upstreamWants     map[routerSeqKey]*activeUpstreamWant
	badSeqPeers       map[routerSeqKey]map[string]bool
	peerHealth        map[string]*routerPeerHealth
	defaultKindPolicy *PacketKindPolicy
	peerKindPolicies  map[string]*PacketKindPolicy
	streamKinds       map[routerStreamKey]PacketKind
	streamKindOrder   []routerStreamKey
	onManifestHooks   []func(RouterManifestEvent)
	onPacketHooks     []func(RouterPacketVerifyEvent)
	onHaveHooks       []func(RouterHaveEvent)
	onSealHooks       []func(RouterSealEvent)
	onAckHooks        []func(RouterAckEvent)
	onRejectHooks     []func(RouterPacketRejectEvent)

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
		cfg:              cfg,
		nodeID:           nodeID,
		cache:            cfg.Cache,
		transport:        cfg.Transport,
		seenMsgs:         newRouterDedupCache(cfg.DedupCap, cfg.DedupTTL),
		seenData:         newRouterDedupCache(cfg.DedupCap, cfg.DedupTTL),
		seenWants:        newRouterDedupCache(cfg.DedupCap, 250*time.Millisecond),
		manifests:        make(map[routerStreamKey]PacketManifest),
		manifestMeta:     make(map[routerStreamKey]routerManifestRouteInfo),
		seals:            make(map[routerStreamKey]PacketStreamSeal),
		pinnedAuthors:    make(map[routerStreamKey]ed25519.PublicKey),
		trustedAuthors:   make(map[string]map[string][]ed25519.PublicKey),
		peerHave:         make(map[string]map[routerStreamKey]map[uint64]bool),
		pendingWants:     make(map[routerSeqKey][]pendingWantWaiter),
		upstreamWants:    make(map[routerSeqKey]*activeUpstreamWant),
		badSeqPeers:      make(map[routerSeqKey]map[string]bool),
		peerHealth:       make(map[string]*routerPeerHealth),
		peerKindPolicies: make(map[string]*PacketKindPolicy),
		streamKinds:      make(map[routerStreamKey]PacketKind),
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
	if err := r.verifyAndStoreManifest(swarmID, manifest, expectedAuthorPub, "", r.nodeID, 0); err != nil {
		return err
	}
	return nil
}

// RegisterLocalSeal verifies and stores a locally generated/fetched PacketStreamSeal.
func (r *PacketRouter) RegisterLocalSeal(swarmID string, seal PacketStreamSeal, expectedAuthorPub ed25519.PublicKey) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if len(expectedAuthorPub) == 0 {
		expectedAuthorPub = seal.AuthorPubKey
	}
	return r.verifyAndStoreSeal(swarmID, seal, expectedAuthorPub)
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

// SetDefaultKindPolicy sets (or clears when nil/empty) the node-default PacketKindPolicy
// enforced across all peers on this router.
func (r *PacketRouter) SetDefaultKindPolicy(policy *PacketKindPolicy) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	if policy == nil || policy.IsEmpty() {
		r.defaultKindPolicy = nil
		return nil
	}
	cp := policy.Clone()
	r.defaultKindPolicy = &cp
	return nil
}

// DefaultKindPolicy returns a clone of the node-default PacketKindPolicy, or nil if unset.
func (r *PacketRouter) DefaultKindPolicy() *PacketKindPolicy {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil || r.defaultKindPolicy.IsEmpty() {
		return nil
	}
	cp := r.defaultKindPolicy.Clone()
	return &cp
}

// SetPeerKindPolicy sets (or clears when nil/empty) a peer-scoped PacketKindPolicy
// intersected with the node-default policy for peerID.
func (r *PacketRouter) SetPeerKindPolicy(peerID string, policy *PacketKindPolicy) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	peerID = strings.TrimSpace(peerID)
	if !validPacketToken(peerID, false) {
		return fmt.Errorf("%w: invalid peer_id %q", ErrInvalidPacket, peerID)
	}
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	if policy == nil || policy.IsEmpty() {
		delete(r.peerKindPolicies, peerID)
		return nil
	}
	cp := policy.Clone()
	r.peerKindPolicies[peerID] = &cp
	return nil
}

// PeerKindPolicy returns a clone of the effective PacketKindPolicy for peerID, or nil if unrestricted.
func (r *PacketRouter) PeerKindPolicy(peerID string) *PacketKindPolicy {
	if r == nil {
		return nil
	}
	return r.effectiveKindPolicy(strings.TrimSpace(peerID))
}

// StreamKind returns the verified PacketKind known for (swarmID, streamID), if any.
func (r *PacketRouter) StreamKind(swarmID, streamID string) (PacketKind, bool) {
	if r == nil {
		return "", false
	}
	return r.lookupStreamKind(routerStreamKey{SwarmID: swarmID, StreamID: streamID})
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
	delete(r.pinnedAuthors, sk)
	delete(r.streamKinds, sk)
	for i := 0; i < len(r.streamKindOrder); i++ {
		if r.streamKindOrder[i] == sk {
			r.streamKindOrder = append(r.streamKindOrder[:i], r.streamKindOrder[i+1:]...)
			break
		}
	}
}

// FilterAllowedPeers returns the subset of peers whose effective PacketKindPolicy permits kind.
func (r *PacketRouter) FilterAllowedPeers(kind PacketKind, peers []string) []string {
	if r == nil || len(peers) == 0 {
		return peers
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		return peers
	}
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || trimmed == r.nodeID {
			continue
		}
		if r.checkPeerKindLocked(trimmed, kind) == nil {
			out = append(out, p)
		}
	}
	return out
}

func (r *PacketRouter) filterAllowedPeersForStream(sk routerStreamKey, peers []string) []string {
	if r == nil || len(peers) == 0 {
		return peers
	}
	r.mu.Lock()
	noPolicies := r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0
	r.mu.Unlock()
	if noPolicies {
		return peers
	}
	kind, hasKind := r.lookupStreamKind(sk)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		return peers
	}
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || trimmed == r.nodeID {
			continue
		}
		pol := r.effectiveKindPolicyLocked(trimmed)
		if pol != nil {
			if hasKind {
				if pol.Allows(kind) != nil {
					continue
				}
			} else if len(pol.AllowedKinds) > 0 {
				continue
			}
		}
		out = append(out, p)
	}
	return out
}

func intersectKindPolicies(a, b PacketKindPolicy) PacketKindPolicy {
	var denied []PacketKind
	addDenied := func(k PacketKind) {
		if k.Valid() && !slices.Contains(denied, k) {
			denied = append(denied, k)
		}
	}
	for _, k := range a.DeniedKinds {
		addDenied(k)
	}
	for _, k := range b.DeniedKinds {
		addDenied(k)
	}
	if len(a.AllowedKinds) == 0 && len(b.AllowedKinds) == 0 {
		return PacketKindPolicy{DeniedKinds: denied}
	}
	var allowed []PacketKind
	for _, k := range AllPacketKinds() {
		if slices.Contains(denied, k) {
			continue
		}
		if len(a.AllowedKinds) > 0 && !slices.Contains(a.AllowedKinds, k) {
			continue
		}
		if len(b.AllowedKinds) > 0 && !slices.Contains(b.AllowedKinds, k) {
			continue
		}
		allowed = append(allowed, k)
	}
	if len(allowed) == 0 {
		// Disjoint non-empty allowlists must deny all kinds rather than turning
		// into an empty AllowedKinds slice (which means allow-all).
		return PacketKindPolicy{DeniedKinds: AllPacketKinds()}
	}
	return PacketKindPolicy{
		AllowedKinds: allowed,
		DeniedKinds:  denied,
	}
}

func (r *PacketRouter) effectiveKindPolicyLocked(peerID string) *PacketKindPolicy {
	def := r.defaultKindPolicy
	if def != nil && def.IsEmpty() {
		def = nil
	}
	var peer *PacketKindPolicy
	if peerID != "" {
		peer = r.peerKindPolicies[peerID]
		if peer != nil && peer.IsEmpty() {
			peer = nil
		}
	}
	if def == nil && peer == nil {
		return nil
	}
	if def == nil {
		cp := peer.Clone()
		return &cp
	}
	if peer == nil {
		cp := def.Clone()
		return &cp
	}
	merged := intersectKindPolicies(*def, *peer)
	return &merged
}

func (r *PacketRouter) effectiveKindPolicy(peerID string) *PacketKindPolicy {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		return nil
	}
	return r.effectiveKindPolicyLocked(peerID)
}

func (r *PacketRouter) checkPeerKindLocked(peerID string, kind PacketKind) error {
	pol := r.effectiveKindPolicyLocked(peerID)
	if pol == nil {
		return nil
	}
	return pol.Allows(kind)
}

func (r *PacketRouter) checkPeerKindPolicy(peerID string, kind PacketKind) error {
	r.mu.Lock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		r.mu.Unlock()
		return nil
	}
	err := r.checkPeerKindLocked(peerID, kind)
	r.mu.Unlock()
	return err
}

func (r *PacketRouter) recordStreamKindLocked(sk routerStreamKey, kind PacketKind) {
	if !kind.Valid() || sk.StreamID == "" {
		return
	}
	if existing, ok := r.streamKinds[sk]; ok {
		if existing != kind {
			r.streamKinds[sk] = kind
		}
		return
	}
	for len(r.streamKinds) >= defaultRouterDedupCap && len(r.streamKindOrder) > 0 {
		victim := r.streamKindOrder[0]
		r.streamKindOrder = r.streamKindOrder[1:]
		delete(r.streamKinds, victim)
	}
	r.streamKinds[sk] = kind
	r.streamKindOrder = append(r.streamKindOrder, sk)
}

func (r *PacketRouter) recordStreamKind(sk routerStreamKey, kind PacketKind) {
	if !kind.Valid() || sk.StreamID == "" {
		return
	}
	r.mu.Lock()
	r.recordStreamKindLocked(sk, kind)
	r.mu.Unlock()
}

func (r *PacketRouter) lookupStreamKindLocked(sk routerStreamKey) (PacketKind, bool) {
	if k, ok := r.streamKinds[sk]; ok && k.Valid() {
		return k, true
	}
	if mf, ok := r.manifests[sk]; ok && mf.Kind.Valid() {
		return mf.Kind, true
	}
	if seal, ok := r.seals[sk]; ok && seal.Kind.Valid() {
		return seal.Kind, true
	}
	return "", false
}

func (r *PacketRouter) lookupStreamKind(sk routerStreamKey) (PacketKind, bool) {
	r.mu.Lock()
	k, ok := r.lookupStreamKindLocked(sk)
	r.mu.Unlock()
	if ok {
		return k, true
	}
	if r.cache != nil {
		if pkt, cached, err := r.cache.Get(sk.SwarmID, sk.StreamID, 0); err == nil && cached && pkt.Kind.Valid() {
			r.recordStreamKind(sk, pkt.Kind)
			return pkt.Kind, true
		}
	}
	return "", false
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

// BroadcastManifest announces a verified PacketManifest across the target peers (or all neighbors).
func (r *PacketRouter) BroadcastManifest(ctx context.Context, manifest PacketManifest, peers []string, hopTTL int) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := manifest.Validate(); err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("mf")
	now := r.nowUTC()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	r.seenMsgs.checkAndMark(OpPacketManifest+"\x00"+msgID, now)
	r.mu.Unlock()

	env := NewPacketManifestEnvelope(msgID, now.UnixMilli(), manifest)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		HopTTL:     ttl,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	targets := r.FilterAllowedPeers(manifest.Kind, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, 0, frame)
}

// BroadcastSeal announces a verified PacketStreamSeal across the target peers (or all neighbors).
func (r *PacketRouter) BroadcastSeal(ctx context.Context, seal PacketStreamSeal, peers []string, hopTTL int) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := seal.Validate(); err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("seal")
	now := r.nowUTC()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	r.seenMsgs.checkAndMark(OpPacketSeal+"\x00"+msgID, now)
	r.mu.Unlock()

	env := NewPacketSealEnvelope(msgID, now.UnixMilli(), seal)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		HopTTL:     ttl,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	targets := r.FilterAllowedPeers(seal.Kind, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, 0, frame)
}

// BroadcastHave builds and emits a 1-hop OpPacketHave (RLE/bitset auto-selected) to peers.
func (r *PacketRouter) BroadcastHave(ctx context.Context, swarmID, streamID string, total uint64, encoding PacketBitsetEncoding, peers []string) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if encoding == "" {
		encoding = BitsetEncodingAuto
	}
	have, err := r.cache.HavePacketScoped(swarmID, streamID, total, encoding)
	if err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	msgID := r.nextMsgID("have")
	now := r.nowUTC()
	env := NewPacketHaveEnvelope(msgID, now.UnixMilli(), have)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		HopTTL:     1,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	targets := r.filterAllowedPeersForStream(routerStreamKey{SwarmID: swarmID, StreamID: streamID}, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, 0, frame)
}

// SendPacket transmits a single SignedPacket to peerID over lane with hop TTL & relay flag.
func (r *PacketRouter) SendPacket(ctx context.Context, peerID string, lane int, pkt SignedPacket, hopTTL int, relay bool) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := pkt.Validate(); err != nil {
		return err
	}
	if err := r.checkPeerKindPolicy(peerID, pkt.Kind); err != nil {
		return err
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("pkt")
	now := r.nowUTC()
	if relay {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return ErrMeshRouterClosed
		}
		r.seenMsgs.checkAndMark(OpPacketData+"\x00"+msgID, now)
		r.seenData.checkAndMark(fmt.Sprintf("%s\x00%s\x00%d\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, r.nodeID), now)
		r.mu.Unlock()
	}
	env := NewPacketDataEnvelope(msgID, now.UnixMilli(), pkt)
	frame := MeshPacketFrame{
		Envelope:     env,
		MsgID:        msgID,
		OriginPeer:   r.nodeID,
		FromPeer:     r.nodeID,
		TargetPeer:   peerID,
		Lane:         lane,
		HopTTL:       ttl,
		HopCount:     0,
		RoutePath:    []string{r.nodeID},
		RelayRequest: relay,
	}
	return r.transport.Send(ctx, peerID, lane, frame)
}

// BroadcastPacket transmits pkt to all target peers (used for live trickle push).
func (r *PacketRouter) BroadcastPacket(ctx context.Context, pkt SignedPacket, lane int, peers []string, hopTTL int, relay bool) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := pkt.Validate(); err != nil {
		return err
	}
	if len(peers) == 0 {
		peers = r.transport.Peers()
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("pkt")
	now := r.nowUTC()
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return ErrMeshRouterClosed
	}
	r.seenMsgs.checkAndMark(OpPacketData+"\x00"+msgID, now)
	r.seenData.checkAndMark(fmt.Sprintf("%s\x00%s\x00%d\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, r.nodeID), now)
	r.mu.Unlock()

	env := NewPacketDataEnvelope(msgID, now.UnixMilli(), pkt)
	frame := MeshPacketFrame{
		Envelope:     env,
		MsgID:        msgID,
		OriginPeer:   r.nodeID,
		FromPeer:     r.nodeID,
		Lane:         lane,
		HopTTL:       ttl,
		HopCount:     0,
		RoutePath:    []string{r.nodeID},
		RelayRequest: relay,
	}
	targets := r.FilterAllowedPeers(pkt.Kind, peers)
	if len(targets) == 0 {
		return nil
	}
	return r.sendToPeers(ctx, targets, lane, frame)
}

// SendWant transmits an OpPacketWant request to peerID on lane.
func (r *PacketRouter) SendWant(ctx context.Context, peerID string, lane int, attemptID uint64, want PacketWant, hopTTL int) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := want.Validate(); err != nil {
		return err
	}
	if pol := r.effectiveKindPolicy(peerID); pol != nil {
		if kind, ok := r.lookupStreamKind(routerStreamKey{SwarmID: want.SwarmID, StreamID: want.StreamID}); ok {
			if err := pol.Allows(kind); err != nil {
				return err
			}
		}
	}
	ttl := r.effectiveHopTTL(hopTTL)
	msgID := r.nextMsgID("want")
	now := r.nowUTC()
	env := NewPacketWantEnvelope(msgID, now.UnixMilli(), want)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		TargetPeer: peerID,
		Lane:       lane,
		AttemptID:  attemptID,
		HopTTL:     ttl,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	return r.transport.Send(ctx, peerID, lane, frame)
}

// SendAck transmits an OpPacketAck to peerID on lane.
func (r *PacketRouter) SendAck(ctx context.Context, peerID string, lane int, ack PacketAck) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if err := ack.Validate(); err != nil {
		return err
	}
	msgID := r.nextMsgID("ack")
	now := r.nowUTC()
	env := NewPacketAckEnvelope(msgID, now.UnixMilli(), ack)
	frame := MeshPacketFrame{
		Envelope:   env,
		MsgID:      msgID,
		OriginPeer: r.nodeID,
		FromPeer:   r.nodeID,
		TargetPeer: peerID,
		Lane:       lane,
		HopTTL:     1,
		HopCount:   0,
		RoutePath:  []string{r.nodeID},
	}
	return r.transport.Send(ctx, peerID, lane, frame)
}

func (r *PacketRouter) sendToPeers(ctx context.Context, peers []string, lane int, frame MeshPacketFrame) error {
	var firstErr error
	for _, p := range peers {
		p = strings.TrimSpace(p)
		if p == "" || p == r.nodeID {
			continue
		}
		if err := r.transport.Send(ctx, p, lane, frame.Clone()); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// HandleDelivery processes an inbound MeshPacketDelivery from transport fail-closed.
func (r *PacketRouter) HandleDelivery(ctx context.Context, del MeshPacketDelivery) {
	if r == nil {
		return
	}
	now := r.nowUTC()
	frame := del.Frame.Clone()
	if err := frame.Validate(); err != nil {
		if frame.Envelope.NectereOp == OpPacketData && frame.Envelope.Packet != nil {
			pkt := frame.Envelope.Packet
			r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, err.Error(), err)
			r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
			return
		}
		r.recordReject(ctx, frame.Envelope.SwarmID, frame.Envelope.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "malformed mesh frame", err)
		return
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	if slices.Contains(frame.RoutePath, r.nodeID) {
		r.stats.loopsSuppressed.Add(1)
		r.mu.Unlock()
		return
	}
	if frame.HopTTL <= 0 {
		r.stats.ttlExpired.Add(1)
		r.mu.Unlock()
		return
	}
	if frame.MsgID != "" {
		msgKey := frame.Envelope.NectereOp + "\x00" + frame.MsgID
		if r.seenMsgs.checkAndMark(msgKey, now) {
			r.stats.loopsSuppressed.Add(1)
			r.mu.Unlock()
			return
		}
	}
	r.mu.Unlock()

	switch frame.Envelope.NectereOp {
	case OpPacketManifest:
		r.handleManifest(ctx, del, frame, now)
	case OpPacketData:
		r.handleData(ctx, del, frame, now)
	case OpPacketHave:
		r.handleHave(ctx, del, frame, now)
	case OpPacketWant:
		r.handleWant(ctx, del, frame, now)
	case OpPacketAck:
		r.handleAck(ctx, del, frame, now)
	case OpPacketSeal:
		r.handleSeal(ctx, del, frame, now)
	}
}

func (r *PacketRouter) resolveCandidateAuthorKeys(swarmID, streamID, authorID string, presentedPub ed25519.PublicKey) ([]ed25519.PublicKey, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}
	if pinned := r.pinnedAuthors[sk]; len(pinned) > 0 {
		if len(presentedPub) > 0 && !bytes.Equal(pinned, presentedPub) {
			return nil, true, fmt.Errorf("%w: presented key does not match pinned stream author", ErrMeshStreamAuthorPin)
		}
		return []ed25519.PublicKey{slices.Clone(pinned)}, true, nil
	}
	if mf, hasMF := r.manifests[sk]; hasMF && len(mf.AuthorPubKey) > 0 {
		if len(presentedPub) > 0 && !bytes.Equal(mf.AuthorPubKey, presentedPub) {
			return nil, true, fmt.Errorf("%w: presented key does not match manifest author", ErrPacketSignature)
		}
		return []ed25519.PublicKey{slices.Clone(mf.AuthorPubKey)}, true, nil
	}

	var trusted []ed25519.PublicKey
	collect := func(s string) {
		byAuthor := r.trustedAuthors[s]
		if byAuthor == nil {
			return
		}
		if authorID != "" {
			for _, k := range byAuthor[authorID] {
				trusted = append(trusted, slices.Clone(k))
			}
		}
		for _, k := range byAuthor[""] {
			trusted = append(trusted, slices.Clone(k))
		}
	}
	collect(swarmID)
	if swarmID != "" {
		collect("")
	}
	if len(trusted) > 0 {
		return trusted, true, nil
	}
	if r.cfg.RequirePinnedAuthor {
		return nil, true, ErrPacketUntrusted
	}
	return nil, false, nil
}

func (r *PacketRouter) verifyAndStoreManifest(swarmID string, manifest PacketManifest, presentedPub ed25519.PublicKey, fromPeer, originPeer string, hopCount int) error {
	if manifest.SwarmID != swarmID {
		return fmt.Errorf("%w: manifest swarm_id %q != %q", ErrPacketCacheACL, manifest.SwarmID, swarmID)
	}
	candidates, pinned, err := r.resolveCandidateAuthorKeys(swarmID, manifest.StreamID, manifest.AuthorID, presentedPub)
	if err != nil {
		return err
	}
	var verifiedPub ed25519.PublicKey
	if pinned {
		var lastErr error
		for _, cand := range candidates {
			if vErr := VerifyPacketManifest(manifest, cand); vErr == nil {
				verifiedPub = cand
				break
			} else {
				lastErr = vErr
			}
		}
		if len(verifiedPub) == 0 {
			if lastErr == nil {
				lastErr = ErrPacketUntrusted
			}
			return lastErr
		}
	} else {
		if err := VerifyPacketManifest(manifest, manifest.AuthorPubKey); err != nil {
			return err
		}
		verifiedPub = slices.Clone(manifest.AuthorPubKey)
	}

	if err := r.cache.RegisterManifest(swarmID, manifest, verifiedPub); err != nil {
		// PacketCache.RegisterManifest evicts invalid pre-manifest packets and returns the first
		// mismatch error before storing the manifest; retry once unless it was a manifest conflict.
		if !errors.Is(err, ErrPacketCacheConflict) && !errors.Is(err, ErrPacketCacheACL) && !errors.Is(err, ErrPacketCacheClosed) {
			if retryErr := r.cache.RegisterManifest(swarmID, manifest, verifiedPub); retryErr != nil {
				return retryErr
			}
		} else {
			return err
		}
	}

	sk := routerStreamKey{SwarmID: swarmID, StreamID: manifest.StreamID}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	if existing, exists := r.manifests[sk]; exists {
		if existing.MerkleRoot != "" && manifest.MerkleRoot != "" && existing.MerkleRoot != manifest.MerkleRoot {
			return fmt.Errorf("%w: conflicting manifest merkle_root", ErrPacketCacheConflict)
		}
		if !bytes.Equal(existing.AuthorPubKey, manifest.AuthorPubKey) {
			return fmt.Errorf("%w: conflicting manifest author", ErrPacketCacheConflict)
		}
		// Keep earliest route metadata if already stored, unless new is closer.
		if info, hasInfo := r.manifestMeta[sk]; !hasInfo || (hopCount < info.hopCount && fromPeer != "") {
			r.manifestMeta[sk] = routerManifestRouteInfo{
				fromPeer:   fromPeer,
				originPeer: originPeer,
				hopCount:   hopCount,
			}
		}
		r.recordStreamKindLocked(sk, manifest.Kind)
		return nil
	}
	r.manifests[sk] = manifest.Clone()
	r.manifestMeta[sk] = routerManifestRouteInfo{
		fromPeer:   fromPeer,
		originPeer: originPeer,
		hopCount:   hopCount,
	}
	r.recordStreamKindLocked(sk, manifest.Kind)
	return nil
}

func (r *PacketRouter) verifyAndStoreSeal(swarmID string, seal PacketStreamSeal, presentedPub ed25519.PublicKey) error {
	if seal.SwarmID != swarmID {
		return fmt.Errorf("%w: seal swarm_id %q != %q", ErrPacketCacheACL, seal.SwarmID, swarmID)
	}
	candidates, pinned, err := r.resolveCandidateAuthorKeys(swarmID, seal.StreamID, seal.AuthorID, presentedPub)
	if err != nil {
		return err
	}
	var verifiedPub ed25519.PublicKey
	if pinned {
		var lastErr error
		for _, cand := range candidates {
			if vErr := VerifyPacketStreamSeal(seal, cand); vErr == nil {
				verifiedPub = cand
				break
			} else {
				lastErr = vErr
			}
		}
		if len(verifiedPub) == 0 {
			if lastErr == nil {
				lastErr = ErrPacketUntrusted
			}
			return lastErr
		}
	} else {
		if err := VerifyPacketStreamSeal(seal, seal.AuthorPubKey); err != nil {
			return err
		}
		verifiedPub = slices.Clone(seal.AuthorPubKey)
	}

	sk := routerStreamKey{SwarmID: swarmID, StreamID: seal.StreamID}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	if mf, hasMF := r.manifests[sk]; hasMF {
		if mf.TaskID != seal.TaskID || mf.Generation != seal.Generation || mf.Kind != seal.Kind {
			return fmt.Errorf("%w: seal metadata mismatch against manifest", ErrPacketSeal)
		}
		if !bytes.Equal(mf.AuthorPubKey, verifiedPub) {
			return fmt.Errorf("%w: seal author mismatch against manifest", ErrPacketSignature)
		}
		if mf.TotalPackets > 0 && mf.TotalPackets != seal.TotalPackets {
			return fmt.Errorf("%w: seal total_packets %d != manifest %d", ErrPacketSeal, seal.TotalPackets, mf.TotalPackets)
		}
		if mf.TotalBytes > 0 && mf.TotalBytes != seal.TotalBytes {
			return fmt.Errorf("%w: seal total_bytes %d != manifest %d", ErrPacketSeal, seal.TotalBytes, mf.TotalBytes)
		}
		if mf.TotalSHA256 != "" && subtle.ConstantTimeCompare([]byte(mf.TotalSHA256), []byte(seal.TotalSHA256)) != 1 {
			return fmt.Errorf("%w: seal total_sha256 mismatch against manifest", ErrPacketSeal)
		}
		if mf.MerkleRoot != "" && subtle.ConstantTimeCompare([]byte(mf.MerkleRoot), []byte(seal.MerkleRoot)) != 1 {
			return fmt.Errorf("%w: seal merkle_root mismatch against manifest", ErrPacketSeal)
		}
	}
	if existing, exists := r.seals[sk]; exists {
		if existing.SealedRootDigest != seal.SealedRootDigest {
			return fmt.Errorf("%w: conflicting stream seal", ErrPacketSeal)
		}
		r.recordStreamKindLocked(sk, seal.Kind)
		return nil
	}
	r.seals[sk] = seal.Clone()
	r.recordStreamKindLocked(sk, seal.Kind)
	return nil
}

func (r *PacketRouter) handleManifest(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	mf := frame.Envelope.Manifest
	r.stats.manifestsReceived.Add(1)
	if err := r.checkPeerKindPolicy(del.FromPeer, mf.Kind); err != nil {
		r.recordKindPolicyReject(ctx, mf.SwarmID, mf.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "manifest kind denied by policy", err)
		return
	}
	if err := r.verifyAndStoreManifest(mf.SwarmID, *mf, mf.AuthorPubKey, del.FromPeer, frame.OriginPeer, frame.HopCount); err != nil {
		r.recordReject(ctx, mf.SwarmID, mf.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "invalid manifest", err)
		return
	}

	r.emitManifest(RouterManifestEvent{
		SwarmID:    mf.SwarmID,
		StreamID:   mf.StreamID,
		Manifest:   mf.Clone(),
		FromPeer:   del.FromPeer,
		OriginPeer: frame.OriginPeer,
		HopCount:   frame.HopCount,
		At:         now,
	})

	if frame.HopTTL > 1 {
		targets := r.forwardTargetsForKind(mf.Kind, del.FromPeer, frame.RoutePath, "", nil)
		if len(targets) > 0 {
			fwd := frame.Clone()
			fwd.HopTTL--
			fwd.HopCount++
			fwd.FromPeer = r.nodeID
			fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
			if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
				r.stats.manifestsForwarded.Add(1)
			}
		}
	}
}

func (r *PacketRouter) handleSeal(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	seal := frame.Envelope.Seal
	if err := r.checkPeerKindPolicy(del.FromPeer, seal.Kind); err != nil {
		r.recordKindPolicyReject(ctx, seal.SwarmID, seal.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "seal kind denied by policy", err)
		return
	}
	if err := r.verifyAndStoreSeal(seal.SwarmID, *seal, seal.AuthorPubKey); err != nil {
		r.recordReject(ctx, seal.SwarmID, seal.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "invalid stream seal", err)
		return
	}
	r.stats.sealsVerified.Add(1)

	r.emitSeal(RouterSealEvent{
		SwarmID:    seal.SwarmID,
		StreamID:   seal.StreamID,
		Seal:       seal.Clone(),
		FromPeer:   del.FromPeer,
		OriginPeer: frame.OriginPeer,
		HopCount:   frame.HopCount,
		At:         now,
	})

	if frame.HopTTL > 1 {
		targets := r.forwardTargetsForKind(seal.Kind, del.FromPeer, frame.RoutePath, "", nil)
		if len(targets) > 0 {
			fwd := frame.Clone()
			fwd.HopTTL--
			fwd.HopCount++
			fwd.FromPeer = r.nodeID
			fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
			if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
				r.stats.sealsForwarded.Add(1)
			}
		}
	}
}

func (r *PacketRouter) handleHave(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	h := frame.Envelope.Have
	seqs, err := h.DecodeSeqs()
	if err != nil {
		r.recordReject(ctx, h.SwarmID, h.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "malformed packet_have", err)
		return
	}
	sk := routerStreamKey{SwarmID: h.SwarmID, StreamID: h.StreamID}
	if pol := r.effectiveKindPolicy(del.FromPeer); pol != nil {
		kind, hasKind := r.lookupStreamKind(sk)
		if hasKind {
			if pErr := pol.Allows(kind); pErr != nil {
				r.recordKindPolicyReject(ctx, h.SwarmID, h.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "packet_have kind denied by policy", pErr)
				return
			}
		} else if len(pol.AllowedKinds) > 0 {
			return
		}
	}
	r.stats.havesReceived.Add(1)
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	byStream := r.peerHave[del.FromPeer]
	if byStream == nil {
		byStream = make(map[routerStreamKey]map[uint64]bool)
		r.peerHave[del.FromPeer] = byStream
	}
	set := byStream[sk]
	if set == nil {
		set = make(map[uint64]bool, len(seqs))
		byStream[sk] = set
	}
	for _, seq := range seqs {
		set[seq] = true
	}
	r.mu.Unlock()

	r.emitHave(RouterHaveEvent{
		SwarmID:  h.SwarmID,
		StreamID: h.StreamID,
		FromPeer: del.FromPeer,
		Have:     *h,
		Seqs:     seqs,
		At:       now,
	})
}

func (r *PacketRouter) handleAck(_ context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	ack := frame.Envelope.Ack
	r.mu.Lock()
	hooks := slices.Clone(r.onAckHooks)
	r.mu.Unlock()
	ev := RouterAckEvent{
		SwarmID:  ack.SwarmID,
		StreamID: ack.StreamID,
		Ack:      *ack,
		FromPeer: del.FromPeer,
		Lane:     del.Lane,
		At:       now,
	}
	for _, fn := range hooks {
		fn(ev)
	}
}

func (r *PacketRouter) verifyIncomingPacketFailClosed(pkt SignedPacket) (ed25519.PublicKey, error) {
	if err := pkt.Validate(); err != nil {
		return nil, err
	}
	candidates, pinned, err := r.resolveCandidateAuthorKeys(pkt.SwarmID, pkt.StreamID, pkt.AuthorID, pkt.AuthorPubKey)
	if err != nil {
		return nil, err
	}
	var authorPub ed25519.PublicKey
	if pinned {
		var lastErr error
		for _, cand := range candidates {
			if vErr := VerifyPacket(pkt, cand); vErr == nil {
				authorPub = cand
				break
			} else {
				lastErr = vErr
			}
		}
		if len(authorPub) == 0 {
			if lastErr == nil {
				lastErr = ErrPacketSignature
			}
			return nil, lastErr
		}
	} else {
		if err := VerifyPacket(pkt, pkt.AuthorPubKey); err != nil {
			return nil, err
		}
		authorPub = slices.Clone(pkt.AuthorPubKey)
	}

	r.mu.Lock()
	sk := routerStreamKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID}
	mf, hasMF := r.manifests[sk]
	seal, hasSeal := r.seals[sk]
	r.mu.Unlock()

	expectedRoot := ""
	expectedTotal := uint64(0)
	if hasMF {
		if mf.TaskID != "" && pkt.TaskID != mf.TaskID {
			return nil, fmt.Errorf("%w: packet task_id mismatch against manifest", ErrPacketManifest)
		}
		if mf.Generation > 0 && pkt.Generation != mf.Generation {
			return nil, fmt.Errorf("%w: packet generation mismatch against manifest", ErrPacketManifest)
		}
		if mf.Kind != pkt.Kind {
			return nil, fmt.Errorf("%w: packet kind mismatch against manifest", ErrPacketManifest)
		}
		if mf.TotalPackets > 0 && pkt.Seq >= mf.TotalPackets {
			return nil, fmt.Errorf("%w: seq %d >= total_packets %d", ErrPacketManifest, pkt.Seq, mf.TotalPackets)
		}
		if mf.MerkleRoot != "" {
			expectedRoot = mf.MerkleRoot
			expectedTotal = mf.TotalPackets
		}
	}
	if expectedRoot == "" && hasSeal && seal.MerkleRoot != "" {
		expectedRoot = seal.MerkleRoot
		expectedTotal = seal.TotalPackets
	}
	if expectedRoot != "" {
		if err := VerifySignedPacketMerkleProof(pkt, expectedRoot, expectedTotal); err != nil {
			return nil, err
		}
	} else if pkt.MerkleProof != nil && pkt.MerkleProof.Root != "" {
		if err := VerifySignedPacketMerkleProof(pkt, pkt.MerkleProof.Root, pkt.Total); err != nil {
			return nil, err
		}
	}

	// Verify PrevPacketHash chain link against genesis or adjacent cached packets.
	if pkt.Seq == 0 {
		wantGenesis := GenesisPacketHash(pkt.StreamID)
		if subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(wantGenesis)) != 1 {
			return nil, fmt.Errorf("%w: seq 0 prev_packet_hash != genesis", ErrPacketChain)
		}
	} else {
		if prevPkt, ok, gErr := r.cache.Get(pkt.SwarmID, pkt.StreamID, pkt.Seq-1); gErr == nil && ok {
			wantPrev := prevPkt.PacketHash()
			if subtle.ConstantTimeCompare([]byte(pkt.PrevPacketHash), []byte(wantPrev)) != 1 {
				return nil, fmt.Errorf("%w: prev_packet_hash break at seq %d", ErrPacketChain, pkt.Seq)
			}
		}
		if nextPkt, ok, gErr := r.cache.Get(pkt.SwarmID, pkt.StreamID, pkt.Seq+1); gErr == nil && ok {
			curHash := pkt.PacketHash()
			if subtle.ConstantTimeCompare([]byte(nextPkt.PrevPacketHash), []byte(curHash)) != 1 {
				return nil, fmt.Errorf("%w: forward chain break at seq %d", ErrPacketChain, pkt.Seq)
			}
		}
	}
	return authorPub, nil
}

func (r *PacketRouter) handleData(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	pkt := *frame.Envelope.Packet

	if err := r.checkPeerKindPolicy(del.FromPeer, pkt.Kind); err != nil {
		r.recordKindPolicyReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, "packet kind denied by policy", err)
		return
	}

	// Fail-closed cryptographic & Merkle verification BEFORE touching cache or forwarding.
	authorPub, err := r.verifyIncomingPacketFailClosed(pkt)
	if err != nil {
		r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, err.Error(), err)
		r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
		return
	}

	if _, insErr := r.cache.InsertForSwarm(pkt.SwarmID, pkt, authorPub); insErr != nil {
		r.recordReject(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, insErr.Error(), insErr)
		r.failoverPendingWantUpstream(ctx, pkt.SwarmID, pkt.StreamID, pkt.Seq, del.FromPeer, now)
		return
	}
	r.recordStreamKind(routerStreamKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID}, pkt.Kind)
	r.stats.packetsVerified.Add(1)

	r.emitPacket(RouterPacketVerifyEvent{
		SwarmID:   pkt.SwarmID,
		StreamID:  pkt.StreamID,
		Packet:    pkt.Clone(),
		FromPeer:  del.FromPeer,
		Lane:      del.Lane,
		AttemptID: frame.AttemptID,
		At:        now,
	})

	// Satisfy any pending downstream OpPacketWant waiters (multi-hop PIT delivery).
	seqKey := routerSeqKey{SwarmID: pkt.SwarmID, StreamID: pkt.StreamID, Seq: pkt.Seq}
	r.mu.Lock()
	waiters := r.pendingWants[seqKey]
	if len(waiters) > 0 {
		delete(r.pendingWants, seqKey)
	}
	delete(r.upstreamWants, seqKey)
	r.mu.Unlock()

	deliveredPeers := make(map[string]bool, len(waiters)+1)
	deliveredPeers[del.FromPeer] = true
	for _, w := range waiters {
		if now.After(w.expiresAt) || w.peer == "" || w.peer == r.nodeID || deliveredPeers[w.peer] {
			continue
		}
		if w.hopTTL <= 0 || slices.Contains(frame.RoutePath, w.peer) {
			continue
		}
		if r.checkPeerKindPolicy(w.peer, pkt.Kind) != nil {
			continue
		}
		deliveredPeers[w.peer] = true
		fwd := frame.Clone()
		fwd.MsgID = r.nextMsgID("dp")
		fwd.FromPeer = r.nodeID
		fwd.TargetPeer = w.peer
		fwd.Lane = w.lane
		fwd.AttemptID = w.attemptID
		fwd.HopTTL = max(w.hopTTL, 1)
		fwd.HopCount++
		fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
		fwd.RelayRequest = false
		if r.transport.Send(ctx, w.peer, w.lane, fwd) == nil {
			r.stats.packetsForwarded.Add(1)
		}
	}

	if frame.HopTTL <= 1 {
		return
	}

	// Targeted forwarding if TargetPeer is another node not yet satisfied by pendingWants.
	if frame.TargetPeer != "" && frame.TargetPeer != r.nodeID && !deliveredPeers[frame.TargetPeer] {
		dataKey := fmt.Sprintf("%s\x00%s\x00%d\x00%s\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, frame.OriginPeer, frame.TargetPeer)
		r.mu.Lock()
		dup := r.seenData.checkAndMark(dataKey, now)
		r.mu.Unlock()
		if !dup {
			targets := r.forwardTargetsForKind(pkt.Kind, del.FromPeer, frame.RoutePath, frame.TargetPeer, deliveredPeers)
			if len(targets) > 0 {
				fwd := frame.Clone()
				fwd.MsgID = r.nextMsgID("dt")
				fwd.FromPeer = r.nodeID
				fwd.HopTTL--
				fwd.HopCount++
				fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
				if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
					r.stats.packetsForwarded.Add(1)
				}
			}
		}
		return
	}

	// Unsolicited multi-hop trickle broadcast (when RelayRequest is true).
	if frame.RelayRequest {
		dataKey := fmt.Sprintf("%s\x00%s\x00%d\x00%s", pkt.SwarmID, pkt.StreamID, pkt.Seq, frame.OriginPeer)
		r.mu.Lock()
		dup := r.seenData.checkAndMark(dataKey, now)
		r.mu.Unlock()
		if dup {
			r.stats.loopsSuppressed.Add(1)
			return
		}
		targets := r.forwardTargetsForKind(pkt.Kind, del.FromPeer, frame.RoutePath, "", deliveredPeers)
		if len(targets) > 0 {
			fwd := frame.Clone()
			fwd.MsgID = r.nextMsgID("dr")
			fwd.FromPeer = r.nodeID
			fwd.HopTTL--
			fwd.HopCount++
			fwd.RoutePath = append(fwd.RoutePath, r.nodeID)
			if r.sendToPeers(ctx, targets, del.Lane, fwd) == nil {
				r.stats.packetsForwarded.Add(1)
			}
		}
	}
}

func (r *PacketRouter) handleWant(ctx context.Context, del MeshPacketDelivery, frame MeshPacketFrame, now time.Time) {
	want := frame.Envelope.Want
	r.stats.wantsReceived.Add(1)
	sk := routerStreamKey{SwarmID: want.SwarmID, StreamID: want.StreamID}

	pol := r.effectiveKindPolicy(del.FromPeer)
	var (
		streamKind PacketKind
		hasKind    bool
	)
	if pol != nil {
		streamKind, hasKind = r.lookupStreamKind(sk)
		if hasKind {
			if err := pol.Allows(streamKind); err != nil {
				r.recordKindPolicyReject(ctx, want.SwarmID, want.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "want stream kind denied by policy", err)
				return
			}
		}
	}

	budget := uint64(defaultRouterWantFanoutCap)
	if want.MaxPackets > 0 && want.MaxPackets < budget {
		budget = want.MaxPackets
	}
	var missing []uint64
	var replies []SignedPacket
	var consumed uint64

	for _, rng := range want.Ranges {
		for seq := rng.Start; seq < rng.End && consumed < budget; seq++ {
			consumed++
			if pkt, ok, err := r.cache.Get(want.SwarmID, want.StreamID, seq); err == nil && ok {
				replies = append(replies, pkt)
				continue
			}
			missing = append(missing, seq)
		}
		if consumed >= budget {
			break
		}
	}

	if pol != nil {
		for _, pkt := range replies {
			if !hasKind {
				streamKind = pkt.Kind
				hasKind = true
			}
			if err := pol.Allows(pkt.Kind); err != nil {
				r.recordKindPolicyReject(ctx, want.SwarmID, want.StreamID, pkt.Seq, del.FromPeer, del.Lane, frame.AttemptID, "want cached packet kind denied by policy", err)
				return
			}
		}
		if hasKind {
			r.recordStreamKind(sk, streamKind)
		} else if len(pol.AllowedKinds) > 0 {
			r.recordKindPolicyReject(ctx, want.SwarmID, want.StreamID, 0, del.FromPeer, del.Lane, frame.AttemptID, "want denied: unknown stream kind under allowlist policy", ErrPacketKindDenied)
			return
		}
	}

	// Serve any locally cached packets immediately back to the requesting neighbor.
	for _, pkt := range replies {
		r.stats.packetsServedFromCache.Add(1)
		replyMsgID := r.nextMsgID("hit")
		replyFrame := MeshPacketFrame{
			Envelope:   NewPacketDataEnvelope(replyMsgID, now.UnixMilli(), pkt),
			MsgID:      replyMsgID,
			OriginPeer: r.nodeID,
			FromPeer:   r.nodeID,
			TargetPeer: del.FromPeer,
			Lane:       del.Lane,
			AttemptID:  frame.AttemptID,
			HopTTL:     1,
			HopCount:   0,
			RoutePath:  []string{r.nodeID},
		}
		_ = r.transport.Send(ctx, del.FromPeer, del.Lane, replyFrame)
	}

	if len(missing) == 0 || frame.HopTTL <= 1 {
		return
	}

	origin := frame.OriginPeer
	if origin == "" {
		origin = del.FromPeer
	}
	byUpstream := make(map[string][]uint64)

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.evictExpiredPendingWantsLocked(now)
	if !hasKind {
		streamKind, hasKind = r.lookupStreamKindLocked(sk)
	}
	neighbors := r.transport.Peers()
	for _, seq := range missing {
		seqKey := routerSeqKey{SwarmID: want.SwarmID, StreamID: want.StreamID, Seq: seq}
		waiters := r.pendingWants[seqKey]
		alreadyWaiting := false
		for i := range waiters {
			if waiters[i].peer == del.FromPeer && waiters[i].lane == del.Lane {
				waiters[i].attemptID = frame.AttemptID
				waiters[i].expiresAt = now.Add(r.cfg.PendingWantTTL)
				waiters[i].hopTTL = frame.HopTTL - 1
				alreadyWaiting = true
				break
			}
		}
		if !alreadyWaiting {
			r.pendingWants[seqKey] = append(waiters, pendingWantWaiter{
				peer:       del.FromPeer,
				lane:       del.Lane,
				attemptID:  frame.AttemptID,
				originPeer: origin,
				routePath:  slices.Clone(frame.RoutePath),
				hopTTL:     frame.HopTTL - 1,
				hopCount:   frame.HopCount + 1,
				expiresAt:  now.Add(r.cfg.PendingWantTTL),
			})
		}

		// Suppress duplicate upstream forwarding across diamond/cycle paths while allowing
		// legitimate retries from an existing waiter after a brief cooldown (15ms).
		wantDedupKey := fmt.Sprintf("%s\x00%s\x00%d\x00%s", want.SwarmID, want.StreamID, seq, origin)
		if up := r.upstreamWants[seqKey]; up != nil && now.Before(up.expiresAt) {
			if !alreadyWaiting || now.Sub(up.lastSentAt) < 15*time.Millisecond {
				r.seenWants.checkAndMark(wantDedupKey, now)
				r.stats.loopsSuppressed.Add(1)
				continue
			}
			// Legitimate retry after drop/timeout: rotate away from previously tried upstream if others exist.
		}
		r.seenWants.checkAndMark(wantDedupKey, now)

		upEntry := r.upstreamWants[seqKey]
		var exclude map[string]bool
		if upEntry != nil && len(upEntry.triedPeers) > 0 {
			exclude = upEntry.triedPeers
		}
		chosenUp := r.pickUpstreamPeersLocked(sk, seq, streamKind, hasKind, neighbors, del.FromPeer, frame.RoutePath, origin, exclude)
		if len(chosenUp) == 0 && len(exclude) > 0 {
			// All upstream paths were previously tried (e.g. packet loss on single path): allow retrying all valid upstreams.
			chosenUp = r.pickUpstreamPeersLocked(sk, seq, streamKind, hasKind, neighbors, del.FromPeer, frame.RoutePath, origin, nil)
		}
		if len(chosenUp) == 0 {
			continue
		}
		if upEntry == nil {
			upEntry = &activeUpstreamWant{
				triedPeers: make(map[string]bool),
			}
			r.upstreamWants[seqKey] = upEntry
		}
		upEntry.hopTTL = frame.HopTTL - 1
		upEntry.hopCount = frame.HopCount + 1
		upEntry.routePath = slices.Clone(frame.RoutePath)
		upEntry.originPeer = origin
		upEntry.lastSentAt = now
		upEntry.expiresAt = now.Add(r.cfg.PendingWantTTL)
		for _, u := range chosenUp {
			upEntry.triedPeers[u] = true
			upEntry.lastPeer = u
			byUpstream[u] = append(byUpstream[u], seq)
		}
	}
	r.mu.Unlock()

	for upPeer, seqs := range byUpstream {
		ranges := seqsToPacketRanges(seqs)
		if len(ranges) == 0 {
			continue
		}
		subWant, wErr := NewPacketWant(want.StreamID, want.SwarmID, ranges, uint64(len(seqs)), now.UnixMilli())
		if wErr != nil {
			continue
		}
		fwd := MeshPacketFrame{
			Envelope:   NewPacketWantEnvelope(r.nextMsgID("fw"), now.UnixMilli(), subWant),
			MsgID:      r.nextMsgID("fw"),
			OriginPeer: origin,
			FromPeer:   r.nodeID,
			TargetPeer: upPeer,
			Lane:       del.Lane,
			HopTTL:     frame.HopTTL - 1,
			HopCount:   frame.HopCount + 1,
			RoutePath:  append(slices.Clone(frame.RoutePath), r.nodeID),
		}
		if r.transport.Send(ctx, upPeer, del.Lane, fwd) == nil {
			r.stats.wantsForwarded.Add(1)
		}
	}
}

func (r *PacketRouter) failoverPendingWantUpstream(ctx context.Context, swarmID, streamID string, seq uint64, badPeer string, now time.Time) {
	seqKey := routerSeqKey{SwarmID: swarmID, StreamID: streamID, Seq: seq}
	sk := routerStreamKey{SwarmID: swarmID, StreamID: streamID}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	waiters := r.pendingWants[seqKey]
	if len(waiters) == 0 {
		r.mu.Unlock()
		return
	}
	streamKind, hasKind := r.lookupStreamKindLocked(sk)
	if hasKind {
		hasAllowedWaiter := false
		for _, w := range waiters {
			if r.checkPeerKindLocked(w.peer, streamKind) == nil {
				hasAllowedWaiter = true
				break
			}
		}
		if !hasAllowedWaiter {
			delete(r.pendingWants, seqKey)
			r.mu.Unlock()
			return
		}
	}
	up := r.upstreamWants[seqKey]
	var excludeTried map[string]bool
	if up != nil {
		excludeTried = up.triedPeers
	}
	var routePath []string
	var origin string
	hopTTL := r.cfg.DefaultHopTTL - 1
	hopCount := 1
	lane := 0
	var skipFrom string
	if len(waiters) > 0 {
		routePath = waiters[0].routePath
		origin = waiters[0].originPeer
		hopTTL = waiters[0].hopTTL
		hopCount = waiters[0].hopCount
		lane = waiters[0].lane
		skipFrom = waiters[0].peer
	}
	if up != nil {
		routePath = up.routePath
		origin = up.originPeer
		hopTTL = up.hopTTL
		hopCount = up.hopCount
	}
	if hopTTL <= 0 {
		r.mu.Unlock()
		return
	}

	neighbors := r.transport.Peers()
	chosen := r.pickUpstreamPeersLocked(sk, seq, streamKind, hasKind, neighbors, skipFrom, routePath, origin, excludeTried)
	if len(chosen) == 0 {
		r.mu.Unlock()
		return
	}
	if up == nil {
		up = &activeUpstreamWant{triedPeers: make(map[string]bool)}
		r.upstreamWants[seqKey] = up
	}
	up.triedPeers[badPeer] = true
	for _, u := range chosen {
		up.triedPeers[u] = true
		up.lastPeer = u
	}
	up.expiresAt = now.Add(r.cfg.PendingWantTTL)
	r.mu.Unlock()

	subWant, wErr := NewPacketWant(streamID, swarmID, []PacketRange{{Start: seq, End: seq + 1}}, 1, now.UnixMilli())
	if wErr != nil {
		return
	}
	for _, u := range chosen {
		fwd := MeshPacketFrame{
			Envelope:   NewPacketWantEnvelope(r.nextMsgID("fo"), now.UnixMilli(), subWant),
			MsgID:      r.nextMsgID("fo"),
			OriginPeer: origin,
			FromPeer:   r.nodeID,
			TargetPeer: u,
			Lane:       lane,
			HopTTL:     hopTTL,
			HopCount:   hopCount,
			RoutePath:  append(slices.Clone(routePath), r.nodeID),
		}
		if r.transport.Send(ctx, u, lane, fwd) == nil {
			r.stats.upstreamFailovers.Add(1)
			r.stats.wantsForwarded.Add(1)
		}
	}
}

func (r *PacketRouter) pickUpstreamPeersLocked(
	sk routerStreamKey,
	seq uint64,
	streamKind PacketKind,
	hasKind bool,
	neighbors []string,
	fromPeer string,
	routePath []string,
	origin string,
	excludeTried map[string]bool,
) []string {
	seqKey := routerSeqKey{SwarmID: sk.SwarmID, StreamID: sk.StreamID, Seq: seq}
	badForSeq := r.badSeqPeers[seqKey]

	var havePeers []string
	var fallbackPeers []string
	mfRoute, hasMFRoute := r.manifestMeta[sk]

	for _, p := range neighbors {
		if p == "" || p == r.nodeID || p == fromPeer || p == origin {
			continue
		}
		if slices.Contains(routePath, p) {
			continue
		}
		if excludeTried != nil && excludeTried[p] {
			continue
		}
		if badForSeq != nil && badForSeq[p] {
			continue
		}
		if ph := r.peerHealth[p]; ph != nil && ph.quarantined {
			continue
		}
		if hasKind {
			if r.checkPeerKindLocked(p, streamKind) != nil {
				continue
			}
		} else if pol := r.effectiveKindPolicyLocked(p); pol != nil && len(pol.AllowedKinds) > 0 {
			continue
		}
		if byStream := r.peerHave[p]; byStream != nil && byStream[sk][seq] {
			havePeers = append(havePeers, p)
		} else {
			fallbackPeers = append(fallbackPeers, p)
		}
	}

	if len(havePeers) > 0 {
		sort.Strings(havePeers)
		return []string{havePeers[0]}
	}
	if len(fallbackPeers) == 0 {
		return nil
	}
	if hasMFRoute && mfRoute.fromPeer != "" && slices.Contains(fallbackPeers, mfRoute.fromPeer) {
		// In partitioned or tree topologies where manifest arrived from a specific upstream
		// neighbor, try that neighbor first before flooding alternatives.
		return []string{mfRoute.fromPeer}
	}
	sort.Strings(fallbackPeers)
	return fallbackPeers
}

func (r *PacketRouter) forwardTargetsForKind(kind PacketKind, fromPeer string, routePath []string, targetPeer string, alreadyDelivered map[string]bool) []string {
	if targetPeer != "" && r.checkPeerKindPolicy(targetPeer, kind) != nil {
		return nil
	}
	return r.FilterAllowedPeers(kind, r.forwardTargets(fromPeer, routePath, targetPeer, alreadyDelivered))
}

func (r *PacketRouter) forwardTargets(fromPeer string, routePath []string, targetPeer string, alreadyDelivered map[string]bool) []string {
	peers := r.transport.Peers()
	if targetPeer != "" {
		if slices.Contains(peers, targetPeer) && targetPeer != fromPeer && targetPeer != r.nodeID &&
			!slices.Contains(routePath, targetPeer) && !alreadyDelivered[targetPeer] && !r.IsPeerQuarantined(targetPeer) {
			return []string{targetPeer}
		}
	}
	var out []string
	for _, p := range peers {
		if p == "" || p == r.nodeID || p == fromPeer {
			continue
		}
		if slices.Contains(routePath, p) || alreadyDelivered[p] || r.IsPeerQuarantined(p) {
			continue
		}
		out = append(out, p)
	}
	return out
}

func (r *PacketRouter) evictExpiredPendingWantsLocked(now time.Time) {
	for k, waiters := range r.pendingWants {
		kept := waiters[:0]
		for _, w := range waiters {
			if now.Before(w.expiresAt) {
				kept = append(kept, w)
			}
		}
		if len(kept) == 0 {
			delete(r.pendingWants, k)
		} else {
			r.pendingWants[k] = kept
		}
	}
	for k, up := range r.upstreamWants {
		if !now.Before(up.expiresAt) {
			delete(r.upstreamWants, k)
		}
	}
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

func seqsToPacketRanges(seqs []uint64) []PacketRange {
	if len(seqs) == 0 {
		return nil
	}
	cp := slices.Clone(seqs)
	slices.Sort(cp)
	var ranges []PacketRange
	start := cp[0]
	end := cp[0] + 1
	for _, seq := range cp[1:] {
		if seq <= end {
			if seq+1 > end {
				end = seq + 1
			}
		} else {
			ranges = append(ranges, PacketRange{Start: start, End: end})
			start = seq
			end = seq + 1
		}
	}
	ranges = append(ranges, PacketRange{Start: start, End: end})
	return ranges
}

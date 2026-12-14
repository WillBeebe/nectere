package comlinkbridge

import (
	"context"
	"fmt"
	mrand "math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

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

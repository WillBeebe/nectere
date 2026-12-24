package comlinkbridge

import (
	"container/heap"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge/internal/pktw5"
)

const (
	// DefaultSchedulerLanes matches Comlink's K=4 striped data lanes per peer.
	DefaultSchedulerLanes = DefaultComlinkDataLanes

	DefaultSchedulerInitialRTT    = 50 * time.Millisecond
	DefaultSchedulerMinRTT        = 100 * time.Microsecond
	DefaultSchedulerMinRTO        = 15 * time.Millisecond
	DefaultSchedulerMaxRTO        = 10 * time.Second
	DefaultSchedulerInitialCwnd   = 2.0
	DefaultSchedulerMinCwnd       = 1.0
	DefaultSchedulerMaxCwnd       = 64.0
	DefaultSchedulerSSThresh      = 16.0
	DefaultSchedulerDecrease      = 0.5
	DefaultSchedulerAIIncrement   = 1.0
	DefaultSchedulerRTTAlpha      = 0.125 // RFC 6298 SRTT smoothing factor (1/8)
	DefaultSchedulerRTTBeta       = 0.25  // RFC 6298 RTTVAR smoothing factor (1/4)
	DefaultSchedulerThroughputEMA = 0.25  // EWMA weight for per-(peer, lane) throughput samples
	DefaultSchedulerHedgeFactor   = 2.0   // Hedged tail stealing triggers past 2x SRTT
	DefaultSchedulerMaxHedges     = 2
	DefaultSchedulerLossBackoffAt = 3
	DefaultSchedulerBaseBackoff   = 50 * time.Millisecond
	DefaultSchedulerMaxBackoff    = 5 * time.Second
	DefaultSchedulerByzantineMax  = 3

	maxTrackedCancelledAttempts = 4096
)

// PacketSchedulerConfig configures the congestion-aware AIMD/SRTT multipath
// scheduler across K=4 lanes x N peers. Zero-value fields take safe defaults.
type PacketSchedulerConfig struct {
	LanesPerPeer                 int
	DefaultChunkBytes            int
	InitialRTT                   time.Duration
	MinRTO                       time.Duration
	MaxRTO                       time.Duration
	InitialCwnd                  float64
	MinCwnd                      float64
	MaxCwnd                      float64
	InitialSSThresh              float64
	MultiplicativeDecrease       float64
	AdditiveIncrease             float64
	RTTAlpha                     float64
	RTTBeta                      float64
	ThroughputAlpha              float64
	HedgeRTTMultiplier           float64
	MaxHedgesPerChunk            int
	LossBackoffThreshold         int
	BaseBackoff                  time.Duration
	MaxBackoff                   time.Duration
	ByzantineQuarantineThreshold int
	Now                          func() time.Time
}

func (c PacketSchedulerConfig) normalized() PacketSchedulerConfig {
	out, err := pktw5.TryNormalizeSchedulerConfig(
		pktw5.SchedCfg{
			LanesPerPeer:      int64(c.LanesPerPeer),
			DefaultChunkBytes: int64(c.DefaultChunkBytes),
			InitialRttNs:      int64(c.InitialRTT),
			MinRtoNs:          int64(c.MinRTO),
			MaxRtoNs:          int64(c.MaxRTO),
			InitialCwnd:       c.InitialCwnd,
			MinCwnd:           c.MinCwnd,
			MaxCwnd:           c.MaxCwnd,
			InitialSsthresh:   c.InitialSSThresh,
			MultDecrease:      c.MultiplicativeDecrease,
			AddIncrease:       c.AdditiveIncrease,
			RttAlpha:          c.RTTAlpha,
			RttBeta:           c.RTTBeta,
			ThroughputAlpha:   c.ThroughputAlpha,
			HedgeMult:         c.HedgeRTTMultiplier,
			MaxHedges:         int64(c.MaxHedgesPerChunk),
			LossBackoffAt:     int64(c.LossBackoffThreshold),
			BaseBackoffNs:     int64(c.BaseBackoff),
			MaxBackoffNs:      int64(c.MaxBackoff),
			ByzantineMax:      int64(c.ByzantineQuarantineThreshold),
		},
		int64(MaxComlinkDataLanes), int64(ChunkRawBytes),
		int64(DefaultSchedulerInitialRTT), int64(DefaultSchedulerMinRTO), int64(DefaultSchedulerMaxRTO),
		int64(DefaultSchedulerBaseBackoff), int64(DefaultSchedulerMaxBackoff),
	)
	if err == nil {
		c.LanesPerPeer = int(out.LanesPerPeer)
		c.DefaultChunkBytes = int(out.DefaultChunkBytes)
		c.InitialRTT = time.Duration(out.InitialRttNs)
		c.MinRTO = time.Duration(out.MinRtoNs)
		c.MaxRTO = time.Duration(out.MaxRtoNs)
		c.InitialCwnd = out.InitialCwnd
		c.MinCwnd = out.MinCwnd
		c.MaxCwnd = out.MaxCwnd
		c.InitialSSThresh = out.InitialSsthresh
		c.MultiplicativeDecrease = out.MultDecrease
		c.AdditiveIncrease = out.AddIncrease
		c.RTTAlpha = out.RttAlpha
		c.RTTBeta = out.RttBeta
		c.ThroughputAlpha = out.ThroughputAlpha
		c.HedgeRTTMultiplier = out.HedgeMult
		c.MaxHedgesPerChunk = int(out.MaxHedges)
		c.LossBackoffThreshold = int(out.LossBackoffAt)
		c.BaseBackoff = time.Duration(out.BaseBackoffNs)
		c.MaxBackoff = time.Duration(out.MaxBackoffNs)
		c.ByzantineQuarantineThreshold = int(out.ByzantineMax)
	} else {
		c.LanesPerPeer = DefaultSchedulerLanes
		c.DefaultChunkBytes = ChunkRawBytes
		c.InitialRTT = DefaultSchedulerInitialRTT
		c.MinRTO = DefaultSchedulerMinRTO
		c.MaxRTO = DefaultSchedulerMaxRTO
		c.InitialCwnd = DefaultSchedulerInitialCwnd
		c.MinCwnd = DefaultSchedulerMinCwnd
		c.MaxCwnd = DefaultSchedulerMaxCwnd
		c.InitialSSThresh = DefaultSchedulerSSThresh
		c.MultiplicativeDecrease = DefaultSchedulerDecrease
		c.AdditiveIncrease = DefaultSchedulerAIIncrement
		c.RTTAlpha = DefaultSchedulerRTTAlpha
		c.RTTBeta = DefaultSchedulerRTTBeta
		c.ThroughputAlpha = DefaultSchedulerThroughputEMA
		c.HedgeRTTMultiplier = DefaultSchedulerHedgeFactor
		c.MaxHedgesPerChunk = DefaultSchedulerMaxHedges
		c.LossBackoffThreshold = DefaultSchedulerLossBackoffAt
		c.BaseBackoff = DefaultSchedulerBaseBackoff
		c.MaxBackoff = DefaultSchedulerMaxBackoff
		c.ByzantineQuarantineThreshold = DefaultSchedulerByzantineMax
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

// PacketAssignment describes a scheduled chunk transmission on a specific (peer, lane).
type PacketAssignment struct {
	AttemptID    uint64
	ChunkSeq     uint64
	SizeBytes    int
	PeerID       string
	Lane         int
	IsHedge      bool
	AttemptNum   int
	DispatchedAt time.Time
	Deadline     time.Time
	PathSRTT     time.Duration
}

// CancelledAttempt identifies an in-flight duplicate attempt cancelled once
// another attempt verified and completed the chunk.
type CancelledAttempt struct {
	AttemptID    uint64
	ChunkSeq     uint64
	PeerID       string
	Lane         int
	DispatchedAt time.Time
}

// AckResult summarizes the state transition for a verified chunk acknowledgement.
type AckResult struct {
	Accepted            bool
	Duplicate           bool
	Cancelled           bool
	Unknown             bool
	ChunkSeq            uint64
	PeerID              string
	Lane                int
	RTTSample           time.Duration
	CancelledDuplicates []CancelledAttempt
}

// LossResult summarizes the state transition for a dropped or timed-out attempt.
type LossResult struct {
	Recorded  bool
	TimedOut  bool
	Duplicate bool
	ChunkSeq  uint64
	PeerID    string
	Lane      int
	AttemptID uint64
	Requeued  bool
	BackedOff bool
	NewCwnd   float64
}

// InvalidSignatureResult summarizes Byzantine penalty and quarantine enforcement.
type InvalidSignatureResult struct {
	Recorded              bool
	PeerID                string
	Lane                  int
	AttemptID             uint64
	ChunkSeq              uint64
	TotalInvalidSigs      uint64
	ConsecutiveInvalidSig int
	HealthScore           float64
	Quarantined           bool
	NewlyQuarantined      bool
	RequeuedChunks        []uint64
	CancelledAttempts     []CancelledAttempt
}

// LaneSnapshot is a point-in-time read-only view of one (peer, lane) path.
type LaneSnapshot struct {
	PeerID            string
	Lane              int
	Active            bool
	Cwnd              float64
	SSThresh          float64
	InSlowStart       bool
	InFlight          int
	SRTT              time.Duration
	RTTVAR            time.Duration
	RTO               time.Duration
	HasRTT            bool
	EwmaThroughputBPS float64
	TotalAcks         uint64
	TotalLosses       uint64
	TotalBytesAcked   uint64
	ConsecutiveLosses int
	BackoffUntil      time.Time
}

// PeerSnapshot is a point-in-time read-only view of one peer across its lanes.
type PeerSnapshot struct {
	PeerID                string
	Online                bool
	Quarantined           bool
	QuarantinedAt         time.Time
	QuarantineReason      string
	HealthScore           float64
	LossRateEWMA          float64
	TotalAcks             uint64
	TotalLosses           uint64
	TotalInvalidSigs      uint64
	ConsecutiveInvalidSig int
	ConsecutiveLosses     int
	BackoffUntil          time.Time
	InFlight              int
	Lanes                 []LaneSnapshot
}

// SchedulerSnapshot provides an immutable diagnostic view of scheduler state.
type SchedulerSnapshot struct {
	PendingCount       int
	InFlightChunks     int
	InFlightAttempts   int
	VerifiedCount      int
	TotalHedgesIssued  uint64
	TotalCancelledDups uint64
	TotalTimeouts      uint64
	Peers              []PeerSnapshot
}

type chunkSeqMinHeap []uint64

func (h chunkSeqMinHeap) Len() int           { return len(h) }
func (h chunkSeqMinHeap) Less(i, j int) bool { return h[i] < h[j] }
func (h chunkSeqMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *chunkSeqMinHeap) Push(x any)        { *h = append(*h, x.(uint64)) }
func (h *chunkSeqMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type schedulerLane struct {
	index             int
	active            bool
	cwnd              float64
	ssthresh          float64
	inFlight          int
	srtt              time.Duration
	rttvar            time.Duration
	hasRTT            bool
	rto               time.Duration
	ewmaThroughputBPS float64
	hasThroughput     bool
	rateWindowStart   time.Time
	rateWindowBytes   uint64
	lastAckAt         time.Time
	consecutiveLosses int
	backoffUntil      time.Time
	totalAcks         uint64
	totalLosses       uint64
	totalBytesAcked   uint64
}

type schedulerPeer struct {
	peerID                string
	online                bool
	quarantined           bool
	quarantinedAt         time.Time
	quarantineReason      string
	healthScore           float64
	lossRateEWMA          float64
	totalAcks             uint64
	totalLosses           uint64
	totalInvalidSigs      uint64
	consecutiveInvalidSig int
	consecutiveLosses     int
	backoffUntil          time.Time
	inFlight              int
	lanes                 []*schedulerLane
}

type schedulerAttempt struct {
	id           uint64
	chunkSeq     uint64
	sizeBytes    int
	peerID       string
	lane         int
	attemptNum   int
	isHedge      bool
	dispatchedAt time.Time
	deadline     time.Time
	pathSRTT     time.Duration
}

type schedulerChunk struct {
	seq        uint64
	sizeBytes  int
	verified   bool
	inPending  bool
	hedgeCount int
	totalSent  int
	attempts   []*schedulerAttempt
}

type cancelledAttemptRecord struct {
	attemptID    uint64
	chunkSeq     uint64
	peerID       string
	lane         int
	dispatchedAt time.Time
}

// MultipathPacketScheduler stripes pending chunk sequence numbers across K=4
// lanes x N peers using per-(peer, lane) AIMD cwnd, RFC 6298 SRTT/RTTVAR,
// EWMA throughput, hedged tail-packet stealing beyond 2x SRTT, and Byzantine
// invalid-signature backoff/quarantine.
type MultipathPacketScheduler struct {
	mu  sync.Mutex
	cfg PacketSchedulerConfig

	peers              map[string]*schedulerPeer
	peerOrder          []string
	chunks             map[uint64]*schedulerChunk
	inFlightChunks     map[uint64]*schedulerChunk
	activeAttempts     map[uint64]*schedulerAttempt
	pendingHeap        chunkSeqMinHeap
	cancelledAttempts  map[uint64]cancelledAttemptRecord
	cancelledOrder     []uint64
	nextAttemptID      uint64
	verifiedCount      int
	totalHedgesIssued  uint64
	totalCancelledDups uint64
	totalTimeouts      uint64
}

// NewMultipathPacketScheduler creates a multipath packet scheduler with cfg.
func NewMultipathPacketScheduler(cfg PacketSchedulerConfig) *MultipathPacketScheduler {
	norm := cfg.normalized()
	return &MultipathPacketScheduler{
		cfg:               norm,
		peers:             make(map[string]*schedulerPeer),
		chunks:            make(map[uint64]*schedulerChunk),
		inFlightChunks:    make(map[uint64]*schedulerChunk),
		activeAttempts:    make(map[uint64]*schedulerAttempt),
		cancelledAttempts: make(map[uint64]cancelledAttemptRecord),
	}
}

func (s *MultipathPacketScheduler) nowOrDefault(t time.Time) time.Time {
	if !t.IsZero() {
		return t
	}
	return s.cfg.Now()
}

func (s *MultipathPacketScheduler) computeRTOLocked(srtt, rttvar time.Duration) time.Duration {
	rtoNs, err := pktw5.TryComputeRtoNs(int64(srtt), int64(rttvar), int64(s.cfg.InitialRTT), s.cfg.HedgeRTTMultiplier, int64(s.cfg.MinRTO), int64(s.cfg.MaxRTO))
	if err != nil {
		return s.cfg.MaxRTO
	}
	return time.Duration(rtoNs)
}

func (s *MultipathPacketScheduler) newLaneLocked(idx int) *schedulerLane {
	srtt := s.cfg.InitialRTT
	rttvar := srtt / 2
	return &schedulerLane{
		index:    idx,
		active:   true,
		cwnd:     s.cfg.InitialCwnd,
		ssthresh: s.cfg.InitialSSThresh,
		srtt:     srtt,
		rttvar:   rttvar,
		rto:      s.computeRTOLocked(srtt, rttvar),
	}
}

// RegisterPeer registers or updates a peer with the given number of striped lanes
// (defaulting to cfg.LanesPerPeer, typically K=4).
func (s *MultipathPacketScheduler) RegisterPeer(peerID string, lanes int) {
	peerID = strings.TrimSpace(peerID)
	if peerID == "" {
		return
	}
	normLanes, lErr := pktw5.TryNormalizeRegisterLanes(int64(lanes), int64(s.cfg.LanesPerPeer), int64(MaxComlinkDataLanes))
	if lErr != nil {
		return
	}
	lanes = int(normLanes)

	s.mu.Lock()
	defer s.mu.Unlock()

	p, exists := s.peers[peerID]
	if !exists {
		p = &schedulerPeer{
			peerID:      peerID,
			online:      true,
			healthScore: 1.0,
			lanes:       make([]*schedulerLane, lanes),
		}
		for i := range lanes {
			p.lanes[i] = s.newLaneLocked(i)
		}
		s.peers[peerID] = p
		s.peerOrder = append(s.peerOrder, peerID)
		sort.Strings(s.peerOrder)
		return
	}
	p.online = true
	for i := len(p.lanes); i < lanes; i++ {
		p.lanes = append(p.lanes, s.newLaneLocked(i))
	}
}

// UnregisterPeer removes a peer and re-queues any unverified in-flight attempts on it.
func (s *MultipathPacketScheduler) UnregisterPeer(peerID string) {
	peerID = strings.TrimSpace(peerID)
	if peerID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	p, exists := s.peers[peerID]
	if !exists {
		return
	}
	s.abortPeerAttemptsLocked(p, nil, nil)
	delete(s.peers, peerID)
	for i, id := range s.peerOrder {
		if id == peerID {
			s.peerOrder = append(s.peerOrder[:i], s.peerOrder[i+1:]...)
			break
		}
	}
}

// SetPeerOnline toggles peer availability. Taking a peer offline cancels its
// unverified in-flight attempts and re-queues any chunks without other attempts.
func (s *MultipathPacketScheduler) SetPeerOnline(peerID string, online bool) {
	peerID = strings.TrimSpace(peerID)
	if peerID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.peers[peerID]
	if p == nil {
		return
	}
	p.online = online
	if !online {
		s.abortPeerAttemptsLocked(p, nil, nil)
	}
}

// SetLaneActive toggles an individual lane on peerID. Disabling a lane
// re-queues unverified in-flight chunks stuck on that lane.
func (s *MultipathPacketScheduler) SetLaneActive(peerID string, lane int, active bool) {
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.peers[peerID]
	if p == nil || lane < 0 || lane >= len(p.lanes) {
		return
	}
	p.lanes[lane].active = active
	if !active {
		s.abortLaneAttemptsLocked(peerID, lane)
	}
}

// SeedLaneRTT sets an initial SRTT baseline for one lane (or all lanes if lane < 0)
// before live ACK samples arrive.
func (s *MultipathPacketScheduler) SeedLaneRTT(peerID string, lane int, rtt time.Duration) {
	normNs, err := pktw5.TryNormalizeSeedRttNs(int64(rtt), int64(DefaultSchedulerMinRTT))
	if err != nil || normNs <= 0 {
		return
	}
	rtt = time.Duration(normNs)
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.peers[peerID]
	if p == nil {
		return
	}
	apply := func(l *schedulerLane) {
		l.srtt = rtt
		l.rttvar = rtt / 2
		l.hasRTT = true
		l.rto = s.computeRTOLocked(l.srtt, l.rttvar)
	}
	if lane < 0 {
		for _, l := range p.lanes {
			apply(l)
		}
		return
	}
	if lane < len(p.lanes) {
		apply(p.lanes[lane])
	}
}

// UnquarantinePeer clears Byzantine quarantine state on peerID and resets its
// invalid-signature strike counters to baseline health.
func (s *MultipathPacketScheduler) UnquarantinePeer(peerID string) {
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()

	p := s.peers[peerID]
	if p == nil {
		return
	}
	p.quarantined = false
	p.quarantinedAt = time.Time{}
	p.quarantineReason = ""
	p.consecutiveInvalidSig = 0
	p.totalInvalidSigs = 0
	p.consecutiveLosses = 0
	p.backoffUntil = time.Time{}
	p.lossRateEWMA = 0
	p.healthScore = 1.0
	for _, l := range p.lanes {
		l.cwnd = s.cfg.InitialCwnd
		l.ssthresh = s.cfg.InitialSSThresh
		l.consecutiveLosses = 0
		l.backoffUntil = time.Time{}
	}
}

// EnqueueChunk schedules chunk seq of sizeBytes if it has not already been
// queued or verified. Returns true if newly enqueued.
func (s *MultipathPacketScheduler) EnqueueChunk(seq uint64, sizeBytes int) bool {
	if sizeBytes <= 0 {
		sizeBytes = s.cfg.DefaultChunkBytes
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enqueueChunkLocked(seq, sizeBytes)
}

// EnqueueRange schedules count contiguous chunks starting at startSeq.
// Returns the number of newly enqueued chunks.
func (s *MultipathPacketScheduler) EnqueueRange(startSeq uint64, count int, sizeBytes int) int {
	if count <= 0 {
		return 0
	}
	if sizeBytes <= 0 {
		sizeBytes = s.cfg.DefaultChunkBytes
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	added := 0
	for i := range count {
		if s.enqueueChunkLocked(startSeq+uint64(i), sizeBytes) {
			added++
		}
	}
	return added
}

// EnqueueFrames enqueues Comlink ChunkFrame indices into the scheduler, mapping
// each frame's Index to its sequence number and decoded/wire payload size.
func (s *MultipathPacketScheduler) EnqueueFrames(frames []ChunkFrame) int {
	if len(frames) == 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	added := 0
	for i := range frames {
		sz, err := pktw5.TryComputeFrameChunkSize(int64(frames[i].Index), int64(len(frames[i].DataB64)), int64(s.cfg.DefaultChunkBytes))
		if err != nil || sz <= 0 {
			continue
		}
		if s.enqueueChunkLocked(uint64(frames[i].Index), int(sz)) {
			added++
		}
	}
	return added
}

func (s *MultipathPacketScheduler) enqueueChunkLocked(seq uint64, sizeBytes int) bool {
	if ch, exists := s.chunks[seq]; exists {
		if ch.verified || ch.inPending || len(ch.attempts) > 0 {
			return false
		}
		ch.sizeBytes = sizeBytes
		ch.inPending = true
		heap.Push(&s.pendingHeap, seq)
		return true
	}
	s.chunks[seq] = &schedulerChunk{
		seq:       seq,
		sizeBytes: sizeBytes,
		inPending: true,
	}
	heap.Push(&s.pendingHeap, seq)
	return true
}

// LaneStats returns a snapshot of a single (peer, lane) path.
func (s *MultipathPacketScheduler) LaneStats(peerID string, lane int) (LaneSnapshot, bool) {
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.peers[peerID]
	if p == nil || lane < 0 || lane >= len(p.lanes) {
		return LaneSnapshot{}, false
	}
	return laneSnapshotFrom(peerID, p.lanes[lane]), true
}

// PeerStats returns a snapshot of a peer and all of its lanes.
func (s *MultipathPacketScheduler) PeerStats(peerID string) (PeerSnapshot, bool) {
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.peers[peerID]
	if p == nil {
		return PeerSnapshot{}, false
	}
	return peerSnapshotFrom(p), true
}

// Snapshot returns a complete immutable view of the scheduler state.
func (s *MultipathPacketScheduler) Snapshot() SchedulerSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	peers := make([]PeerSnapshot, 0, len(s.peerOrder))
	for _, id := range s.peerOrder {
		if p := s.peers[id]; p != nil {
			peers = append(peers, peerSnapshotFrom(p))
		}
	}
	return SchedulerSnapshot{
		PendingCount:       s.pendingHeap.Len(),
		InFlightChunks:     len(s.inFlightChunks),
		InFlightAttempts:   len(s.activeAttempts),
		VerifiedCount:      s.verifiedCount,
		TotalHedgesIssued:  s.totalHedgesIssued,
		TotalCancelledDups: s.totalCancelledDups,
		TotalTimeouts:      s.totalTimeouts,
		Peers:              peers,
	}
}

func (s *MultipathPacketScheduler) PendingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pendingHeap.Len()
}

func (s *MultipathPacketScheduler) InFlightCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.activeAttempts)
}

func (s *MultipathPacketScheduler) VerifiedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.verifiedCount
}

func (s *MultipathPacketScheduler) IsComplete() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.chunks) > 0 && s.verifiedCount == len(s.chunks) && s.pendingHeap.Len() == 0 && len(s.activeAttempts) == 0
}

func laneSnapshotFrom(peerID string, l *schedulerLane) LaneSnapshot {
	return LaneSnapshot{
		PeerID:            peerID,
		Lane:              l.index,
		Active:            l.active,
		Cwnd:              l.cwnd,
		SSThresh:          l.ssthresh,
		InSlowStart:       l.cwnd < l.ssthresh,
		InFlight:          l.inFlight,
		SRTT:              l.srtt,
		RTTVAR:            l.rttvar,
		RTO:               l.rto,
		HasRTT:            l.hasRTT,
		EwmaThroughputBPS: l.ewmaThroughputBPS,
		TotalAcks:         l.totalAcks,
		TotalLosses:       l.totalLosses,
		TotalBytesAcked:   l.totalBytesAcked,
		ConsecutiveLosses: l.consecutiveLosses,
		BackoffUntil:      l.backoffUntil,
	}
}

func peerSnapshotFrom(p *schedulerPeer) PeerSnapshot {
	lanes := make([]LaneSnapshot, len(p.lanes))
	for i, l := range p.lanes {
		lanes[i] = laneSnapshotFrom(p.peerID, l)
	}
	return PeerSnapshot{
		PeerID:                p.peerID,
		Online:                p.online,
		Quarantined:           p.quarantined,
		QuarantinedAt:         p.quarantinedAt,
		QuarantineReason:      p.quarantineReason,
		HealthScore:           p.healthScore,
		LossRateEWMA:          p.lossRateEWMA,
		TotalAcks:             p.totalAcks,
		TotalLosses:           p.totalLosses,
		TotalInvalidSigs:      p.totalInvalidSigs,
		ConsecutiveInvalidSig: p.consecutiveInvalidSig,
		ConsecutiveLosses:     p.consecutiveLosses,
		BackoffUntil:          p.backoffUntil,
		InFlight:              p.inFlight,
		Lanes:                 lanes,
	}
}

func clampFloat(v, minV, maxV float64) float64 {
	res, err := pktw5.TryClampF64(v, minV, maxV)
	if err != nil {
		return v
	}
	return res
}

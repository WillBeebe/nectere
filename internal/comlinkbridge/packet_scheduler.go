package comlinkbridge

import (
	"container/heap"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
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
	if c.LanesPerPeer <= 0 {
		c.LanesPerPeer = DefaultSchedulerLanes
	}
	if c.LanesPerPeer > MaxComlinkDataLanes {
		c.LanesPerPeer = MaxComlinkDataLanes
	}
	if c.DefaultChunkBytes <= 0 {
		c.DefaultChunkBytes = ChunkRawBytes
	}
	if c.InitialRTT <= 0 {
		c.InitialRTT = DefaultSchedulerInitialRTT
	}
	if c.MinRTO <= 0 {
		c.MinRTO = DefaultSchedulerMinRTO
	}
	if c.MaxRTO <= 0 {
		c.MaxRTO = DefaultSchedulerMaxRTO
	}
	if c.MaxRTO < c.MinRTO {
		c.MaxRTO = c.MinRTO
	}
	if c.MinCwnd <= 0 {
		c.MinCwnd = DefaultSchedulerMinCwnd
	}
	if c.MaxCwnd <= 0 {
		c.MaxCwnd = DefaultSchedulerMaxCwnd
	}
	if c.MaxCwnd < c.MinCwnd {
		c.MaxCwnd = c.MinCwnd
	}
	if c.InitialCwnd <= 0 {
		c.InitialCwnd = DefaultSchedulerInitialCwnd
	}
	c.InitialCwnd = clampFloat(c.InitialCwnd, c.MinCwnd, c.MaxCwnd)
	if c.InitialSSThresh <= 0 {
		c.InitialSSThresh = DefaultSchedulerSSThresh
	}
	if c.InitialSSThresh < c.MinCwnd {
		c.InitialSSThresh = c.MinCwnd
	}
	if c.MultiplicativeDecrease <= 0 || c.MultiplicativeDecrease >= 1 {
		c.MultiplicativeDecrease = DefaultSchedulerDecrease
	}
	if c.AdditiveIncrease <= 0 {
		c.AdditiveIncrease = DefaultSchedulerAIIncrement
	}
	if c.RTTAlpha <= 0 || c.RTTAlpha >= 1 {
		c.RTTAlpha = DefaultSchedulerRTTAlpha
	}
	if c.RTTBeta <= 0 || c.RTTBeta >= 1 {
		c.RTTBeta = DefaultSchedulerRTTBeta
	}
	if c.ThroughputAlpha <= 0 || c.ThroughputAlpha >= 1 {
		c.ThroughputAlpha = DefaultSchedulerThroughputEMA
	}
	if c.HedgeRTTMultiplier <= 1.0 {
		c.HedgeRTTMultiplier = DefaultSchedulerHedgeFactor
	}
	if c.MaxHedgesPerChunk <= 0 {
		c.MaxHedgesPerChunk = DefaultSchedulerMaxHedges
	}
	if c.LossBackoffThreshold <= 0 {
		c.LossBackoffThreshold = DefaultSchedulerLossBackoffAt
	}
	if c.BaseBackoff <= 0 {
		c.BaseBackoff = DefaultSchedulerBaseBackoff
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = DefaultSchedulerMaxBackoff
	}
	if c.MaxBackoff < c.BaseBackoff {
		c.MaxBackoff = c.BaseBackoff
	}
	if c.ByzantineQuarantineThreshold <= 0 {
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
	if srtt <= 0 {
		srtt = s.cfg.InitialRTT
	}
	if rttvar <= 0 {
		rttvar = srtt / 2
	}
	// Ensure RTO strictly exceeds the 2x-SRTT hedge window so hedged tail
	// stealing has room to act before hard RTO expiration.
	hedgeFloor := time.Duration(float64(srtt) * (s.cfg.HedgeRTTMultiplier + 0.5))
	rto := max(srtt+4*rttvar, hedgeFloor, s.cfg.MinRTO)
	if rto > s.cfg.MaxRTO {
		rto = s.cfg.MaxRTO
	}
	return rto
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
	if lanes <= 0 {
		lanes = s.cfg.LanesPerPeer
	}
	if lanes > MaxComlinkDataLanes {
		lanes = MaxComlinkDataLanes
	}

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
	if rtt <= 0 {
		return
	}
	if rtt < DefaultSchedulerMinRTT {
		rtt = DefaultSchedulerMinRTT
	}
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
		if frames[i].Index < 0 {
			continue
		}
		sz := len(frames[i].DataB64)
		if sz <= 0 {
			sz = s.cfg.DefaultChunkBytes
		} else {
			sz = max((sz*3)/4, 1)
		}
		if s.enqueueChunkLocked(uint64(frames[i].Index), sz) {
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

type candidatePath struct {
	peer  *schedulerPeer
	lane  *schedulerLane
	score float64
}

func (s *MultipathPacketScheduler) isLaneEligibleLocked(p *schedulerPeer, l *schedulerLane, now time.Time) bool {
	if p == nil || l == nil || !p.online || p.quarantined || !l.active {
		return false
	}
	if !p.backoffUntil.IsZero() && now.Before(p.backoffUntil) {
		return false
	}
	if !l.backoffUntil.IsZero() && now.Before(l.backoffUntil) {
		return false
	}
	return int(math.Floor(l.cwnd)) > l.inFlight
}

func (s *MultipathPacketScheduler) scoreLaneLocked(p *schedulerPeer, l *schedulerLane, now time.Time) float64 {
	srttSec := l.srtt.Seconds()
	if srttSec < DefaultSchedulerMinRTT.Seconds() {
		srttSec = DefaultSchedulerMinRTT.Seconds()
	}
	windowRate := l.cwnd / srttSec
	rateScore := windowRate
	if l.hasThroughput && l.ewmaThroughputBPS > 0 {
		chunkBytes := float64(max(s.cfg.DefaultChunkBytes, 1))
		ewmaPktsPerSec := l.ewmaThroughputBPS / chunkBytes
		rateScore = 0.5*windowRate + 0.5*ewmaPktsPerSec
	}
	healthFactor := math.Max(0.01, p.healthScore*p.healthScore)
	loadFactor := 1.0 / (1.0 + 0.15*float64(l.inFlight) + 0.05*float64(p.inFlight))
	stallPenalty := 1.0
	if l.inFlight > 0 {
		// Mildly deprioritize a lane already holding stale unacked traffic.
		hedgeDur := time.Duration(float64(l.srtt) * s.cfg.HedgeRTTMultiplier)
		if !l.lastAckAt.IsZero() && now.Sub(l.lastAckAt) > hedgeDur {
			stallPenalty = 0.5
		}
	}
	return rateScore * healthFactor * loadFactor * stallPenalty
}

func (s *MultipathPacketScheduler) selectBestCandidateLocked(now time.Time, excludeAttempts []*schedulerAttempt, preferDistinctPeer bool) (*schedulerPeer, *schedulerLane, bool) {
	var (
		bestDistinct *candidatePath
		bestAny      *candidatePath
	)

	better := func(cand, cur *candidatePath) bool {
		if cur == nil {
			return true
		}
		if math.Abs(cand.score-cur.score) > 1e-9 {
			return cand.score > cur.score
		}
		if cand.lane.inFlight != cur.lane.inFlight {
			return cand.lane.inFlight < cur.lane.inFlight
		}
		if cand.peer.inFlight != cur.peer.inFlight {
			return cand.peer.inFlight < cur.peer.inFlight
		}
		if cand.lane.srtt != cur.lane.srtt {
			return cand.lane.srtt < cur.lane.srtt
		}
		if cand.peer.peerID != cur.peer.peerID {
			return cand.peer.peerID < cur.peer.peerID
		}
		return cand.lane.index < cur.lane.index
	}

	for _, peerID := range s.peerOrder {
		p := s.peers[peerID]
		if p == nil || !p.online || p.quarantined {
			continue
		}
		if !p.backoffUntil.IsZero() && now.Before(p.backoffUntil) {
			continue
		}
		peerAlreadyUsed := false
		for _, att := range excludeAttempts {
			if att.peerID == peerID {
				peerAlreadyUsed = true
				break
			}
		}
		for _, l := range p.lanes {
			if !s.isLaneEligibleLocked(p, l, now) {
				continue
			}
			laneAlreadyUsed := false
			for _, att := range excludeAttempts {
				if att.peerID == peerID && att.lane == l.index {
					laneAlreadyUsed = true
					break
				}
			}
			if laneAlreadyUsed {
				continue
			}
			cand := &candidatePath{
				peer:  p,
				lane:  l,
				score: s.scoreLaneLocked(p, l, now),
			}
			if !peerAlreadyUsed && better(cand, bestDistinct) {
				bestDistinct = cand
			}
			if better(cand, bestAny) {
				bestAny = cand
			}
		}
	}

	if preferDistinctPeer && bestDistinct != nil {
		return bestDistinct.peer, bestDistinct.lane, true
	}
	if bestDistinct != nil {
		return bestDistinct.peer, bestDistinct.lane, true
	}
	if bestAny != nil {
		return bestAny.peer, bestAny.lane, true
	}
	return nil, nil, false
}

func (s *MultipathPacketScheduler) dispatchAttemptLocked(ch *schedulerChunk, p *schedulerPeer, l *schedulerLane, now time.Time, isHedge bool) PacketAssignment {
	if l.inFlight == 0 && l.rateWindowBytes == 0 && l.rateWindowStart.IsZero() {
		l.rateWindowStart = now
	} else if l.inFlight == 0 && l.rateWindowBytes == 0 && !l.lastAckAt.IsZero() {
		idleFloor := max(2*l.srtt, 20*time.Millisecond)
		if now.Sub(l.lastAckAt) > idleFloor {
			l.rateWindowStart = now
		}
	}

	s.nextAttemptID++
	ch.totalSent++
	if isHedge {
		ch.hedgeCount++
		s.totalHedgesIssued++
	}
	rto := s.computeRTOLocked(l.srtt, l.rttvar)
	l.rto = rto
	att := &schedulerAttempt{
		id:           s.nextAttemptID,
		chunkSeq:     ch.seq,
		sizeBytes:    ch.sizeBytes,
		peerID:       p.peerID,
		lane:         l.index,
		attemptNum:   ch.totalSent,
		isHedge:      isHedge,
		dispatchedAt: now,
		deadline:     now.Add(rto),
		pathSRTT:     l.srtt,
	}
	ch.attempts = append(ch.attempts, att)
	s.inFlightChunks[ch.seq] = ch
	s.activeAttempts[att.id] = att
	l.inFlight++
	p.inFlight++

	return PacketAssignment{
		AttemptID:    att.id,
		ChunkSeq:     att.chunkSeq,
		SizeBytes:    att.sizeBytes,
		PeerID:       att.peerID,
		Lane:         att.lane,
		IsHedge:      att.isHedge,
		AttemptNum:   att.attemptNum,
		DispatchedAt: att.dispatchedAt,
		Deadline:     att.deadline,
		PathSRTT:     att.pathSRTT,
	}
}

// NextAssignments sweeps expired attempt deadlines, recovers stalled in-flight
// chunks past 2x SRTT, dynamically stripes pending chunks across the highest-capacity
// unblocked (peer, lane) pairs, and performs hedged tail-packet stealing onto
// faster peers/lanes when the pending queue drains.
// Passing maxCount <= 0 schedules until all unblocked cwnd slots or work are filled.
func (s *MultipathPacketScheduler) NextAssignments(now time.Time, maxCount int) []PacketAssignment {
	s.mu.Lock()
	defer s.mu.Unlock()

	now = s.nowOrDefault(now)
	_ = s.sweepTimeoutsLocked(now)

	var assignments []PacketAssignment
	atLimit := func() bool {
		return maxCount > 0 && len(assignments) >= maxCount
	}

	// Phase 1: Stall-recovery hedging for in-flight chunks whose active attempts
	// have all exceeded 2x their assigned path SRTT.
	if len(s.inFlightChunks) > 0 && !atLimit() {
		seqs := s.sortedInFlightSeqsLocked()
		for _, seq := range seqs {
			if atLimit() {
				break
			}
			ch := s.inFlightChunks[seq]
			if ch == nil || ch.verified || len(ch.attempts) == 0 || ch.hedgeCount >= s.cfg.MaxHedgesPerChunk {
				continue
			}
			if !s.allAttemptsExceededSelfHedgeLocked(ch, now) {
				continue
			}
			p, l, ok := s.selectBestCandidateLocked(now, ch.attempts, true)
			if !ok {
				continue
			}
			assignments = append(assignments, s.dispatchAttemptLocked(ch, p, l, now, true))
		}
	}

	// Phase 2: Dynamic striping of fresh pending chunks (lowest seq first).
	for s.pendingHeap.Len() > 0 && !atLimit() {
		p, l, ok := s.selectBestCandidateLocked(now, nil, false)
		if !ok {
			break
		}
		seq := heap.Pop(&s.pendingHeap).(uint64)
		ch := s.chunks[seq]
		if ch == nil || ch.verified {
			continue
		}
		ch.inPending = false
		assignments = append(assignments, s.dispatchAttemptLocked(ch, p, l, now, false))
	}

	// Phase 3: Hedged tail-packet stealing onto strictly faster peers/lanes when
	// no unattempted pending chunks remain and active attempts exceed 2x candidate SRTT.
	if s.pendingHeap.Len() == 0 && len(s.inFlightChunks) > 0 && !atLimit() {
		seqs := s.sortedInFlightSeqsLocked()
		for _, seq := range seqs {
			if atLimit() {
				break
			}
			ch := s.inFlightChunks[seq]
			if ch == nil || ch.verified || len(ch.attempts) == 0 || ch.hedgeCount >= s.cfg.MaxHedgesPerChunk {
				continue
			}
			p, l, ok := s.selectBestCandidateLocked(now, ch.attempts, true)
			if !ok {
				continue
			}
			if !s.eligibleForFastTailStealLocked(ch, l, now) {
				continue
			}
			assignments = append(assignments, s.dispatchAttemptLocked(ch, p, l, now, true))
		}
	}

	return assignments
}

func (s *MultipathPacketScheduler) sortedInFlightSeqsLocked() []uint64 {
	seqs := make([]uint64, 0, len(s.inFlightChunks))
	for seq := range s.inFlightChunks {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)
	return seqs
}

func (s *MultipathPacketScheduler) allAttemptsExceededSelfHedgeLocked(ch *schedulerChunk, now time.Time) bool {
	if len(ch.attempts) == 0 {
		return false
	}
	for _, att := range ch.attempts {
		srtt := att.pathSRTT
		if srtt <= 0 {
			srtt = s.cfg.InitialRTT
		}
		thresh := time.Duration(float64(srtt) * s.cfg.HedgeRTTMultiplier)
		if now.Sub(att.dispatchedAt) < thresh {
			return false
		}
	}
	return true
}

func (s *MultipathPacketScheduler) eligibleForFastTailStealLocked(ch *schedulerChunk, candLane *schedulerLane, now time.Time) bool {
	if len(ch.attempts) == 0 || candLane == nil {
		return false
	}
	candSRTT := candLane.srtt
	if candSRTT <= 0 {
		candSRTT = s.cfg.InitialRTT
	}
	thresh := time.Duration(float64(candSRTT) * s.cfg.HedgeRTTMultiplier)
	for _, att := range ch.attempts {
		attSRTT := att.pathSRTT
		if attSRTT <= 0 {
			attSRTT = s.cfg.InitialRTT
		}
		// Only fast-steal onto a path at least 2x faster than every active attempt's path.
		if candSRTT*2 > attSRTT {
			return false
		}
		if now.Sub(att.dispatchedAt) < thresh {
			return false
		}
	}
	return true
}

// SweepTimeouts expires all in-flight attempts whose Deadline <= now, applying
// AIMD multiplicative decrease and re-queuing orphaned chunks.
func (s *MultipathPacketScheduler) SweepTimeouts(now time.Time) []LossResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sweepTimeoutsLocked(s.nowOrDefault(now))
}

func (s *MultipathPacketScheduler) sweepTimeoutsLocked(now time.Time) []LossResult {
	if len(s.activeAttempts) == 0 {
		return nil
	}
	var expiredIDs []uint64
	for id, att := range s.activeAttempts {
		if !now.Before(att.deadline) {
			expiredIDs = append(expiredIDs, id)
		}
	}
	if len(expiredIDs) == 0 {
		return nil
	}
	slices.Sort(expiredIDs)
	out := make([]LossResult, 0, len(expiredIDs))
	for _, id := range expiredIDs {
		s.totalTimeouts++
		out = append(out, s.markLossLocked(id, now, true))
	}
	return out
}

// MarkAck records a verified acknowledgement for attemptID at now, updating SRTT,
// RTTVAR, EWMA throughput, AIMD cwnd, and peer health score, and cleanly
// cancelling any duplicate in-flight attempts for the same chunk.
func (s *MultipathPacketScheduler) MarkAck(attemptID uint64, now time.Time) AckResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markAckLocked(attemptID, s.nowOrDefault(now))
}

// MarkAckChunk finds the active attempt matching (chunkSeq, peerID, lane) and
// delegates to MarkAck. If the chunk is already verified, returns Duplicate=true.
func (s *MultipathPacketScheduler) MarkAckChunk(chunkSeq uint64, peerID string, lane int, now time.Time) AckResult {
	peerID = strings.TrimSpace(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	now = s.nowOrDefault(now)

	ch := s.chunks[chunkSeq]
	if ch == nil {
		return AckResult{Unknown: true, ChunkSeq: chunkSeq, PeerID: peerID, Lane: lane}
	}
	if ch.verified {
		return AckResult{Duplicate: true, Cancelled: true, ChunkSeq: chunkSeq, PeerID: peerID, Lane: lane}
	}
	for _, att := range ch.attempts {
		if att.peerID == peerID && att.lane == lane {
			return s.markAckLocked(att.id, now)
		}
	}
	return AckResult{Unknown: true, ChunkSeq: chunkSeq, PeerID: peerID, Lane: lane}
}

func (s *MultipathPacketScheduler) markAckLocked(attemptID uint64, now time.Time) AckResult {
	att := s.activeAttempts[attemptID]
	if att == nil {
		if rec, ok := s.cancelledAttempts[attemptID]; ok {
			return AckResult{
				Duplicate: true,
				Cancelled: true,
				ChunkSeq:  rec.chunkSeq,
				PeerID:    rec.peerID,
				Lane:      rec.lane,
			}
		}
		return AckResult{Unknown: true}
	}

	s.removeAttemptLocked(att)
	rtt := now.Sub(att.dispatchedAt)
	if rtt < DefaultSchedulerMinRTT {
		rtt = DefaultSchedulerMinRTT
	}

	p := s.peers[att.peerID]
	var l *schedulerLane
	if p != nil && att.lane >= 0 && att.lane < len(p.lanes) {
		l = p.lanes[att.lane]
	}

	ch := s.chunks[att.chunkSeq]
	if ch == nil || ch.verified {
		return AckResult{
			Duplicate: true,
			Cancelled: true,
			ChunkSeq:  att.chunkSeq,
			PeerID:    att.peerID,
			Lane:      att.lane,
			RTTSample: rtt,
		}
	}

	// Update winner path metrics.
	if p != nil && l != nil {
		s.recordPathSuccessLocked(p, l, att.sizeBytes, rtt, now)
	}

	ch.verified = true
	s.verifiedCount++
	delete(s.inFlightChunks, ch.seq)

	// Cleanly cancel all remaining duplicate in-flight attempts for this chunk.
	var cancelled []CancelledAttempt
	if len(ch.attempts) > 0 {
		remaining := append([]*schedulerAttempt(nil), ch.attempts...)
		cancelled = make([]CancelledAttempt, 0, len(remaining))
		for _, dup := range remaining {
			s.recordCancelledAttemptLocked(dup)
			s.removeAttemptLocked(dup)
			s.totalCancelledDups++
			s.applyHedgeLossPenaltyLocked(dup, now)
			cancelled = append(cancelled, CancelledAttempt{
				AttemptID:    dup.id,
				ChunkSeq:     dup.chunkSeq,
				PeerID:       dup.peerID,
				Lane:         dup.lane,
				DispatchedAt: dup.dispatchedAt,
			})
		}
	}

	return AckResult{
		Accepted:            true,
		ChunkSeq:            att.chunkSeq,
		PeerID:              att.peerID,
		Lane:                att.lane,
		RTTSample:           rtt,
		CancelledDuplicates: cancelled,
	}
}

func (s *MultipathPacketScheduler) recordPathSuccessLocked(p *schedulerPeer, l *schedulerLane, ackBytes int, rtt time.Duration, now time.Time) {
	// 1. RFC 6298 SRTT & RTTVAR
	if !l.hasRTT {
		l.srtt = rtt
		l.rttvar = rtt / 2
		l.hasRTT = true
	} else {
		diff := l.srtt - rtt
		if diff < 0 {
			diff = -diff
		}
		beta := s.cfg.RTTBeta
		alpha := s.cfg.RTTAlpha
		l.rttvar = time.Duration((1-beta)*float64(l.rttvar) + beta*float64(diff))
		l.srtt = time.Duration((1-alpha)*float64(l.srtt) + alpha*float64(rtt))
		if l.srtt < DefaultSchedulerMinRTT {
			l.srtt = DefaultSchedulerMinRTT
		}
	}
	l.rto = s.computeRTOLocked(l.srtt, l.rttvar)

	// 2. AIMD cwnd: slow-start (cwnd < ssthresh) vs additive increase (cwnd >= ssthresh)
	if l.cwnd < l.ssthresh {
		l.cwnd = clampFloat(l.cwnd+1.0, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	} else {
		inc := s.cfg.AdditiveIncrease / math.Max(l.cwnd, 1.0)
		l.cwnd = clampFloat(l.cwnd+inc, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	}

	// 3. Windowed EWMA throughput
	if ackBytes <= 0 {
		ackBytes = s.cfg.DefaultChunkBytes
	}
	l.totalAcks++
	l.totalBytesAcked += uint64(ackBytes)
	l.consecutiveLosses = 0
	l.backoffUntil = time.Time{}

	if l.rateWindowStart.IsZero() {
		l.rateWindowStart = now.Add(-rtt)
	}
	l.rateWindowBytes += uint64(ackBytes)
	windowDur := now.Sub(l.rateWindowStart)
	flushThreshold := time.Duration(float64(max(l.srtt, time.Millisecond)) * 0.85)
	if !l.hasThroughput {
		effDur := max(windowDur, rtt)
		sampleBPS := float64(l.rateWindowBytes) / effDur.Seconds()
		l.ewmaThroughputBPS = sampleBPS
		l.hasThroughput = true
		l.rateWindowBytes = 0
		l.rateWindowStart = now
	} else if windowDur >= flushThreshold && windowDur >= DefaultSchedulerMinRTT {
		sampleBPS := float64(l.rateWindowBytes) / windowDur.Seconds()
		gamma := s.cfg.ThroughputAlpha
		l.ewmaThroughputBPS = (1-gamma)*l.ewmaThroughputBPS + gamma*sampleBPS
		l.rateWindowBytes = 0
		l.rateWindowStart = now
	}
	l.lastAckAt = now

	// 4. Peer health recovery
	p.totalAcks++
	p.consecutiveLosses = 0
	p.backoffUntil = time.Time{}
	p.lossRateEWMA *= 0.90
	p.healthScore = s.computePeerHealthLocked(p, true)
}

func (s *MultipathPacketScheduler) computePeerHealthLocked(p *schedulerPeer, recover bool) float64 {
	if p.quarantined {
		return 0.0
	}
	maxCap := 1.0
	if p.totalInvalidSigs > 0 {
		maxCap = math.Max(0.10, 1.0-0.35*float64(p.totalInvalidSigs))
	}
	target := clampFloat((1.0-1.5*p.lossRateEWMA)*math.Pow(0.85, float64(min(p.consecutiveLosses, 10))), 0.02, maxCap)
	if recover {
		if p.healthScore < target {
			next := p.healthScore + 0.15*(target-p.healthScore)
			if target-next < 0.01 && p.lossRateEWMA < 0.01 {
				next = target
			}
			return clampFloat(next, 0.02, maxCap)
		}
		return clampFloat(p.healthScore, 0.02, maxCap)
	}
	return clampFloat(min(p.healthScore, target), 0.02, maxCap)
}

func (s *MultipathPacketScheduler) applyHedgeLossPenaltyLocked(dup *schedulerAttempt, now time.Time) {
	p := s.peers[dup.peerID]
	if p == nil || dup.lane < 0 || dup.lane >= len(p.lanes) {
		return
	}
	l := p.lanes[dup.lane]

	// Flush pending bytes before decaying throughput so prior burst isn't lost.
	if l.rateWindowBytes > 0 && !l.lastAckAt.IsZero() && l.lastAckAt.After(l.rateWindowStart) {
		dur := max(l.lastAckAt.Sub(l.rateWindowStart), l.srtt, DefaultSchedulerMinRTT)
		sampleBPS := float64(l.rateWindowBytes) / dur.Seconds()
		if !l.hasThroughput {
			l.ewmaThroughputBPS = sampleBPS
			l.hasThroughput = true
		} else {
			gamma := s.cfg.ThroughputAlpha
			l.ewmaThroughputBPS = (1-gamma)*l.ewmaThroughputBPS + gamma*sampleBPS
		}
		l.rateWindowBytes = 0
		l.rateWindowStart = now
	}

	// Multiplicative decrease on slow/stalled lane.
	l.ssthresh = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	l.cwnd = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
	if l.hasThroughput {
		l.ewmaThroughputBPS *= s.cfg.MultiplicativeDecrease
	}

	// Only count as consecutive drop/backoff if this duplicate exceeded 2x its OWN path SRTT
	// (indicating a blackholed/dropped path rather than a merely slower healthy backup).
	selfHedgeThresh := time.Duration(float64(max(dup.pathSRTT, DefaultSchedulerMinRTT)) * s.cfg.HedgeRTTMultiplier)
	if now.Sub(dup.dispatchedAt) >= selfHedgeThresh {
		l.consecutiveLosses++
		l.totalLosses++
		p.totalLosses++
		p.consecutiveLosses++
		p.lossRateEWMA = clampFloat(0.85*p.lossRateEWMA+0.15, 0, 1)
		p.healthScore = s.computePeerHealthLocked(p, false)
		if p.consecutiveLosses >= s.cfg.LossBackoffThreshold {
			if until := now.Add(s.computeBackoffLocked(p.consecutiveLosses - s.cfg.LossBackoffThreshold)); until.After(p.backoffUntil) {
				p.backoffUntil = until
			}
		}
	}
}

func (s *MultipathPacketScheduler) computeBackoffLocked(exponent int) time.Duration {
	shift := min(max(exponent, 0), 8)
	return min(s.cfg.BaseBackoff<<shift, s.cfg.MaxBackoff)
}

// MarkLoss records a packet loss or timeout for attemptID, applies AIMD
// multiplicative decrease and exponential backoff on repeated drops, and
// re-queues the chunk if no other in-flight attempt remains.
func (s *MultipathPacketScheduler) MarkLoss(attemptID uint64, now time.Time) LossResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.markLossLocked(attemptID, s.nowOrDefault(now), false)
}

func (s *MultipathPacketScheduler) markLossLocked(attemptID uint64, now time.Time, timedOut bool) LossResult {
	att := s.activeAttempts[attemptID]
	if att == nil {
		if rec, ok := s.cancelledAttempts[attemptID]; ok {
			return LossResult{
				Duplicate: true,
				ChunkSeq:  rec.chunkSeq,
				PeerID:    rec.peerID,
				Lane:      rec.lane,
				AttemptID: attemptID,
			}
		}
		return LossResult{AttemptID: attemptID}
	}

	s.removeAttemptLocked(att)
	if timedOut {
		s.recordCancelledAttemptLocked(att)
	}

	var newCwnd float64
	var backedOff bool
	p := s.peers[att.peerID]
	if p != nil && att.lane >= 0 && att.lane < len(p.lanes) {
		l := p.lanes[att.lane]
		l.ssthresh = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
		l.cwnd = clampFloat(l.cwnd*s.cfg.MultiplicativeDecrease, s.cfg.MinCwnd, s.cfg.MaxCwnd)
		if l.hasThroughput {
			l.ewmaThroughputBPS *= s.cfg.MultiplicativeDecrease
		}
		l.totalLosses++
		l.consecutiveLosses++
		newCwnd = l.cwnd

		p.totalLosses++
		p.consecutiveLosses++
		p.lossRateEWMA = clampFloat(0.85*p.lossRateEWMA+0.15, 0, 1)
		p.healthScore = s.computePeerHealthLocked(p, false)

		if p.consecutiveLosses >= s.cfg.LossBackoffThreshold {
			if until := now.Add(s.computeBackoffLocked(p.consecutiveLosses - s.cfg.LossBackoffThreshold)); until.After(p.backoffUntil) {
				p.backoffUntil = until
			}
			backedOff = true
		}
		if l.consecutiveLosses >= s.cfg.LossBackoffThreshold {
			if until := now.Add(s.computeBackoffLocked(l.consecutiveLosses - s.cfg.LossBackoffThreshold)); until.After(l.backoffUntil) {
				l.backoffUntil = until
			}
		}
	}

	requeued := false
	ch := s.chunks[att.chunkSeq]
	if ch != nil && !ch.verified && len(ch.attempts) == 0 && !ch.inPending {
		ch.inPending = true
		heap.Push(&s.pendingHeap, ch.seq)
		requeued = true
	}

	return LossResult{
		Recorded:  true,
		TimedOut:  timedOut,
		ChunkSeq:  att.chunkSeq,
		PeerID:    att.peerID,
		Lane:      att.lane,
		AttemptID: attemptID,
		Requeued:  requeued,
		BackedOff: backedOff,
		NewCwnd:   newCwnd,
	}
}

// MarkInvalidSignature flags an invalid cryptographic signature (or corrupt
// chunk payload) from peerID (optionally tied to attemptID). It never marks the
// chunk verified, immediately slashes health/cwnd + applies backoff, re-queues
// the affected chunk, and quarantines the peer once ByzantineQuarantineThreshold
// is reached (cancelling and re-queuing all remaining in-flight chunks on it).
func (s *MultipathPacketScheduler) MarkInvalidSignature(peerID string, lane int, attemptID uint64, now time.Time, reason string) InvalidSignatureResult {
	peerID = strings.TrimSpace(peerID)
	reason = strings.TrimSpace(reason)

	s.mu.Lock()
	defer s.mu.Unlock()
	now = s.nowOrDefault(now)

	var chunkSeq uint64
	var requeued []uint64
	var cancelled []CancelledAttempt

	if attemptID != 0 {
		if att := s.activeAttempts[attemptID]; att != nil {
			peerID = att.peerID
			lane = att.lane
			chunkSeq = att.chunkSeq
			s.recordCancelledAttemptLocked(att)
			s.removeAttemptLocked(att)
			cancelled = append(cancelled, CancelledAttempt{
				AttemptID:    att.id,
				ChunkSeq:     att.chunkSeq,
				PeerID:       att.peerID,
				Lane:         att.lane,
				DispatchedAt: att.dispatchedAt,
			})
			if ch := s.chunks[att.chunkSeq]; ch != nil && !ch.verified && len(ch.attempts) == 0 && !ch.inPending {
				ch.inPending = true
				heap.Push(&s.pendingHeap, ch.seq)
				requeued = append(requeued, ch.seq)
			}
		} else if rec, ok := s.cancelledAttempts[attemptID]; ok {
			if peerID == "" {
				peerID = rec.peerID
			}
			if lane < 0 {
				lane = rec.lane
			}
			chunkSeq = rec.chunkSeq
		}
	}

	p := s.peers[peerID]
	if p == nil {
		return InvalidSignatureResult{
			PeerID:            peerID,
			Lane:              lane,
			AttemptID:         attemptID,
			ChunkSeq:          chunkSeq,
			RequeuedChunks:    requeued,
			CancelledAttempts: cancelled,
		}
	}

	wasQuarantined := p.quarantined
	p.totalInvalidSigs++
	p.consecutiveInvalidSig++
	p.lossRateEWMA = clampFloat(0.70*p.lossRateEWMA+0.30, 0, 1)
	p.healthScore = clampFloat(p.healthScore*0.40-0.15, 0.0, 1.0)

	if lane >= 0 && lane < len(p.lanes) {
		l := p.lanes[lane]
		l.cwnd = s.cfg.MinCwnd
		l.ssthresh = s.cfg.MinCwnd
		l.ewmaThroughputBPS *= 0.25
		l.totalLosses++
		l.consecutiveLosses++
	}

	if until := now.Add(s.computeBackoffLocked(p.consecutiveInvalidSig - 1)); until.After(p.backoffUntil) {
		p.backoffUntil = until
	}

	newlyQuarantined := false
	if int(p.totalInvalidSigs) >= s.cfg.ByzantineQuarantineThreshold ||
		p.consecutiveInvalidSig >= s.cfg.ByzantineQuarantineThreshold {
		if !wasQuarantined {
			newlyQuarantined = true
			p.quarantinedAt = now
		}
		p.quarantined = true
		if reason != "" {
			p.quarantineReason = reason
		} else if p.quarantineReason == "" {
			p.quarantineReason = "byzantine: repeated invalid signatures"
		}
		p.healthScore = 0.0
		s.abortPeerAttemptsLocked(p, &requeued, &cancelled)
	}

	return InvalidSignatureResult{
		Recorded:              true,
		PeerID:                p.peerID,
		Lane:                  lane,
		AttemptID:             attemptID,
		ChunkSeq:              chunkSeq,
		TotalInvalidSigs:      p.totalInvalidSigs,
		ConsecutiveInvalidSig: p.consecutiveInvalidSig,
		HealthScore:           p.healthScore,
		Quarantined:           p.quarantined,
		NewlyQuarantined:      newlyQuarantined,
		RequeuedChunks:        requeued,
		CancelledAttempts:     cancelled,
	}
}

func (s *MultipathPacketScheduler) removeAttemptLocked(att *schedulerAttempt) {
	if att == nil {
		return
	}
	delete(s.activeAttempts, att.id)
	if ch := s.chunks[att.chunkSeq]; ch != nil {
		for i, cur := range ch.attempts {
			if cur == att {
				ch.attempts = append(ch.attempts[:i], ch.attempts[i+1:]...)
				break
			}
		}
		if len(ch.attempts) == 0 {
			delete(s.inFlightChunks, ch.seq)
		}
	}
	if p := s.peers[att.peerID]; p != nil {
		if p.inFlight > 0 {
			p.inFlight--
		}
		if att.lane >= 0 && att.lane < len(p.lanes) && p.lanes[att.lane].inFlight > 0 {
			p.lanes[att.lane].inFlight--
		}
	}
}

func (s *MultipathPacketScheduler) recordCancelledAttemptLocked(att *schedulerAttempt) {
	if att == nil {
		return
	}
	if _, exists := s.cancelledAttempts[att.id]; exists {
		return
	}
	if len(s.cancelledOrder) >= maxTrackedCancelledAttempts {
		evict := s.cancelledOrder[0]
		s.cancelledOrder = s.cancelledOrder[1:]
		delete(s.cancelledAttempts, evict)
	}
	s.cancelledOrder = append(s.cancelledOrder, att.id)
	s.cancelledAttempts[att.id] = cancelledAttemptRecord{
		attemptID:    att.id,
		chunkSeq:     att.chunkSeq,
		peerID:       att.peerID,
		lane:         att.lane,
		dispatchedAt: att.dispatchedAt,
	}
}

func (s *MultipathPacketScheduler) abortPeerAttemptsLocked(p *schedulerPeer, requeuedOut *[]uint64, cancelledOut *[]CancelledAttempt) {
	if p == nil {
		return
	}
	s.abortAttemptsMatchingLocked(func(att *schedulerAttempt) bool {
		return att.peerID == p.peerID
	}, requeuedOut, cancelledOut)
}

func (s *MultipathPacketScheduler) abortLaneAttemptsLocked(peerID string, lane int) {
	s.abortAttemptsMatchingLocked(func(att *schedulerAttempt) bool {
		return att.peerID == peerID && att.lane == lane
	}, nil, nil)
}

func (s *MultipathPacketScheduler) abortAttemptsMatchingLocked(match func(*schedulerAttempt) bool, requeuedOut *[]uint64, cancelledOut *[]CancelledAttempt) {
	var toAbort []*schedulerAttempt
	for _, att := range s.activeAttempts {
		if match(att) {
			toAbort = append(toAbort, att)
		}
	}
	sort.Slice(toAbort, func(i, j int) bool { return toAbort[i].id < toAbort[j].id })
	for _, att := range toAbort {
		s.recordCancelledAttemptLocked(att)
		s.removeAttemptLocked(att)
		if cancelledOut != nil {
			*cancelledOut = append(*cancelledOut, CancelledAttempt{
				AttemptID:    att.id,
				ChunkSeq:     att.chunkSeq,
				PeerID:       att.peerID,
				Lane:         att.lane,
				DispatchedAt: att.dispatchedAt,
			})
		}
		if ch := s.chunks[att.chunkSeq]; ch != nil && !ch.verified && len(ch.attempts) == 0 && !ch.inPending {
			ch.inPending = true
			heap.Push(&s.pendingHeap, ch.seq)
			if requeuedOut != nil {
				*requeuedOut = append(*requeuedOut, ch.seq)
			}
		}
	}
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
	if v < minV {
		return minV
	}
	if v > maxV {
		return maxV
	}
	return v
}

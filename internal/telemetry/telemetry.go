package telemetry

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxToolEntries   = 256
	maxOpEntries     = 128
	maxReasonEntries = 64
	maxDBSizeSlots   = 4096
)

var (
	defaultOnce sync.Once
	defaultInst *Metrics
)

// Default returns the process-wide default Metrics instance.
func Default() *Metrics {
	defaultOnce.Do(func() {
		defaultInst = New()
	})
	return defaultInst
}

// Metrics aggregates all Phase 1 local telemetry collectors and the Phase 2
// event sink seam.
type Metrics struct {
	MCP      *MCPMetrics
	Wake     *WakeMetrics
	Watchdog *WatchdogMetrics
	Nexum    *NexumMetrics
	Comlink  *ComlinkMetrics

	sinkMu sync.RWMutex
	sink   Sink
}

// New constructs an isolated Metrics instance with all 5 collectors and NopSink.
func New() *Metrics {
	return &Metrics{
		MCP:      newMCPMetrics(),
		Wake:     newWakeMetrics(),
		Watchdog: &WatchdogMetrics{},
		Nexum:    newNexumMetrics(),
		Comlink:  newComlinkMetrics(),
		sink:     NopSink{},
	}
}

// SetSink configures the Phase 2 event sink. Passing nil resets to NopSink.
func (m *Metrics) SetSink(s Sink) {
	if m == nil {
		return
	}
	if s == nil {
		s = NopSink{}
	}
	m.sinkMu.Lock()
	m.sink = s
	m.sinkMu.Unlock()
}

// Sink returns the active Phase 2 event sink (NopSink if nil).
func (m *Metrics) Sink() Sink {
	if m == nil {
		return NopSink{}
	}
	m.sinkMu.RLock()
	s := m.sink
	m.sinkMu.RUnlock()
	if s == nil {
		return NopSink{}
	}
	return s
}

// Emit sanitizes and forwards a Phase 2 event to the configured Sink.
func (m *Metrics) Emit(ev Event) {
	if m == nil || IsDisabled() {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	ev.Component = SanitizeOrOther(ev.Component)
	ev.Action = SanitizeOrOther(ev.Action)
	if strings.TrimSpace(ev.Outcome) != "" {
		ev.Outcome = SanitizeOrOther(ev.Outcome)
	} else {
		ev.Outcome = ""
	}
	if ev.DurationMs < 0 {
		ev.DurationMs = 0
	}
	if ev.Bytes < 0 {
		ev.Bytes = 0
	}
	ev.Extra = SanitizeExtra(ev.Extra)
	m.Sink().Emit(ev)
}

// Snapshot is an immutable, JSON-serializable snapshot of all collectors.
type Snapshot struct {
	CollectedAt time.Time        `json:"collected_at"`
	Disabled    bool             `json:"disabled"`
	MCP         MCPSnapshot      `json:"mcp"`
	Wake        WakeSnapshot     `json:"wake"`
	Watchdog    WatchdogSnapshot `json:"watchdog"`
	Nexum       NexumSnapshot    `json:"nexum"`
	Comlink     ComlinkSnapshot  `json:"comlink"`
}

// Snapshot returns a point-in-time snapshot of all collectors. Safe on nil receiver.
func (m *Metrics) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{}
	}
	return Snapshot{
		CollectedAt: time.Now().UTC(),
		Disabled:    IsDisabled(),
		MCP:         m.MCP.Snapshot(),
		Wake:        m.Wake.Snapshot(),
		Watchdog:    m.Watchdog.Snapshot(),
		Nexum:       m.Nexum.Snapshot(),
		Comlink:     m.Comlink.Snapshot(),
	}
}

// counterMap is a bounded, leaf-locked map of atomic counters keyed by sanitized tokens.
type counterMap struct {
	mu      sync.RWMutex
	maxKeys int
	items   map[string]*atomic.Uint64
}

func newCounterMap(maxKeys int) *counterMap {
	return &counterMap{
		maxKeys: maxKeys,
		items:   make(map[string]*atomic.Uint64),
	}
}

func (c *counterMap) add(key string, delta uint64) {
	if c == nil || delta == 0 {
		return
	}
	tok := SanitizeOrOther(key)

	c.mu.RLock()
	ctr := c.items[tok]
	c.mu.RUnlock()
	if ctr != nil {
		ctr.Add(delta)
		return
	}

	c.mu.Lock()
	if ctr = c.items[tok]; ctr == nil {
		if len(c.items) >= c.maxKeys {
			tok = otherToken
			if ctr = c.items[tok]; ctr == nil {
				ctr = &atomic.Uint64{}
				c.items[tok] = ctr
			}
		} else {
			ctr = &atomic.Uint64{}
			c.items[tok] = ctr
		}
	}
	c.mu.Unlock()
	ctr.Add(delta)
}

func (c *counterMap) snapshot() map[string]uint64 {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]uint64, len(c.items))
	for k, v := range c.items {
		if n := v.Load(); n > 0 {
			out[k] = n
		}
	}
	return out
}

// --- 1. MCP Collector ---

type mcpToolEntry struct {
	calls   atomic.Uint64
	errors  atomic.Uint64
	latency DurationHist
}

// MCPToolSnapshot is a point-in-time snapshot for a single MCP tool.
type MCPToolSnapshot struct {
	Calls   uint64               `json:"calls"`
	Errors  uint64               `json:"errors"`
	Latency DurationHistSnapshot `json:"latency"`
}

// MCPSnapshot is a point-in-time snapshot of MCPMetrics.
type MCPSnapshot struct {
	TotalCalls   uint64                     `json:"total_calls"`
	TotalErrors  uint64                     `json:"total_errors"`
	Latency      DurationHistSnapshot       `json:"latency"`
	ByTool       map[string]MCPToolSnapshot `json:"by_tool"`
	ErrorClasses map[string]uint64          `json:"error_classes"`
}

// MCPMetrics tracks per-tool MCP call latency and normalized error classes.
type MCPMetrics struct {
	totalCalls  atomic.Uint64
	totalErrors atomic.Uint64
	latency     DurationHist
	errClasses  *counterMap

	mu     sync.RWMutex
	byTool map[string]*mcpToolEntry
}

func newMCPMetrics() *MCPMetrics {
	return &MCPMetrics{
		errClasses: newCounterMap(maxReasonEntries),
		byTool:     make(map[string]*mcpToolEntry),
	}
}

// ObserveCall records an MCP tool invocation using ClassifyMCPError(err).
// Safe on nil receiver.
func (m *MCPMetrics) ObserveCall(tool string, d time.Duration, err error) {
	if m == nil || IsDisabled() {
		return
	}
	m.ObserveCallClass(tool, d, ClassifyMCPError(err))
}

// ObserveCallClass records an MCP tool invocation with an explicit error class.
// Empty or "none" error classes are treated as non-errors. Safe on nil receiver.
func (m *MCPMetrics) ObserveCallClass(tool string, d time.Duration, errClass string) {
	if m == nil || IsDisabled() {
		return
	}
	normTool := SanitizeOrOther(tool)
	trimmedErr := strings.TrimSpace(errClass)
	isErr := false
	normErr := "none"
	if trimmedErr != "" && !strings.EqualFold(trimmedErr, "none") {
		normErr = SanitizeOrOther(trimmedErr)
		isErr = normErr != "none"
	}

	m.totalCalls.Add(1)
	m.latency.Observe(d)
	if isErr {
		m.totalErrors.Add(1)
		m.errClasses.add(normErr, 1)
	}

	entry := m.getOrCreateTool(normTool)
	entry.calls.Add(1)
	if isErr {
		entry.errors.Add(1)
	}
	entry.latency.Observe(d)
}

func (m *MCPMetrics) getOrCreateTool(normTool string) *mcpToolEntry {
	m.mu.RLock()
	entry := m.byTool[normTool]
	m.mu.RUnlock()
	if entry != nil {
		return entry
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.byTool == nil {
		m.byTool = make(map[string]*mcpToolEntry)
	}
	if entry = m.byTool[normTool]; entry != nil {
		return entry
	}
	if len(m.byTool) >= maxToolEntries {
		normTool = otherToken
		if entry = m.byTool[normTool]; entry != nil {
			return entry
		}
	}
	entry = &mcpToolEntry{}
	m.byTool[normTool] = entry
	return entry
}

// Snapshot returns a point-in-time copy of MCPMetrics. Safe on nil receiver.
func (m *MCPMetrics) Snapshot() MCPSnapshot {
	if m == nil {
		return MCPSnapshot{}
	}
	m.mu.RLock()
	byTool := make(map[string]MCPToolSnapshot, len(m.byTool))
	for k, v := range m.byTool {
		byTool[k] = MCPToolSnapshot{
			Calls:   v.calls.Load(),
			Errors:  v.errors.Load(),
			Latency: v.latency.Snapshot(),
		}
	}
	m.mu.RUnlock()

	return MCPSnapshot{
		TotalCalls:   m.totalCalls.Load(),
		TotalErrors:  m.totalErrors.Load(),
		Latency:      m.latency.Snapshot(),
		ByTool:       byTool,
		ErrorClasses: m.errClasses.snapshot(),
	}
}

// --- 2. WakeRouter Collector ---

// WakeSnapshot is a point-in-time snapshot of WakeMetrics.
type WakeSnapshot struct {
	CoalescedTotal   uint64               `json:"coalesced_total"`
	RetriesTotal     uint64               `json:"retries_total"`
	DeferralsTotal   uint64               `json:"deferrals_total"`
	WakeToStep       DurationHistSnapshot `json:"wake_to_step"`
	RetryReasons     map[string]uint64    `json:"retry_reasons"`
	DeferralReasons  map[string]uint64    `json:"deferral_reasons"`
	DispatchOutcomes map[string]uint64    `json:"dispatch_outcomes"`
}

// WakeMetrics tracks WakeRouter burst coalescing, retries, deferrals, and
// wake-to-step latency.
type WakeMetrics struct {
	coalescedTotal   atomic.Uint64
	retriesTotal     atomic.Uint64
	deferralsTotal   atomic.Uint64
	wakeToStep       DurationHist
	retryReasons     *counterMap
	deferralReasons  *counterMap
	dispatchOutcomes *counterMap
}

func newWakeMetrics() *WakeMetrics {
	return &WakeMetrics{
		retryReasons:     newCounterMap(maxReasonEntries),
		deferralReasons:  newCounterMap(maxReasonEntries),
		dispatchOutcomes: newCounterMap(maxReasonEntries),
	}
}

// ObserveCoalesced records n coalesced wake events. Safe on nil receiver.
func (w *WakeMetrics) ObserveCoalesced(n uint64) {
	if w == nil || IsDisabled() || n == 0 {
		return
	}
	w.coalescedTotal.Add(n)
}

// ObserveRetry records a wake retry with a sanitized reason. Safe on nil receiver.
func (w *WakeMetrics) ObserveRetry(reason string) {
	if w == nil || IsDisabled() {
		return
	}
	w.retriesTotal.Add(1)
	w.retryReasons.add(reason, 1)
}

// ObserveDeferral records a wake deferral with a sanitized reason. Safe on nil receiver.
func (w *WakeMetrics) ObserveDeferral(reason string) {
	if w == nil || IsDisabled() {
		return
	}
	w.deferralsTotal.Add(1)
	w.deferralReasons.add(reason, 1)
}

// ObserveWakeToStep records latency from wake delivery to step execution. Safe on nil receiver.
func (w *WakeMetrics) ObserveWakeToStep(d time.Duration) {
	if w == nil || IsDisabled() {
		return
	}
	w.wakeToStep.Observe(d)
}

// ObserveDispatch records a wake dispatch outcome. Safe on nil receiver.
func (w *WakeMetrics) ObserveDispatch(outcome string) {
	if w == nil || IsDisabled() {
		return
	}
	w.dispatchOutcomes.add(outcome, 1)
}

// Snapshot returns a point-in-time copy of WakeMetrics. Safe on nil receiver.
func (w *WakeMetrics) Snapshot() WakeSnapshot {
	if w == nil {
		return WakeSnapshot{}
	}
	return WakeSnapshot{
		CoalescedTotal:   w.coalescedTotal.Load(),
		RetriesTotal:     w.retriesTotal.Load(),
		DeferralsTotal:   w.deferralsTotal.Load(),
		WakeToStep:       w.wakeToStep.Snapshot(),
		RetryReasons:     w.retryReasons.snapshot(),
		DeferralReasons:  w.deferralReasons.snapshot(),
		DispatchOutcomes: w.dispatchOutcomes.snapshot(),
	}
}

// --- 3. SwarmWatchdog Collector ---

// WatchdogSnapshot is a point-in-time snapshot of WatchdogMetrics.
type WatchdogSnapshot struct {
	WitnessRewokes     uint64               `json:"witness_rewokes"`
	WitnessEscalations uint64               `json:"witness_escalations"`
	ActiveRecoveries   uint64               `json:"active_recoveries"`
	ActiveEscalations  uint64               `json:"active_escalations"`
	TickLatency        DurationHistSnapshot `json:"tick_latency"`
}

// WatchdogMetrics tracks SwarmWatchdog witness stall rewokes/escalations and
// active-lease recoveries/escalations.
type WatchdogMetrics struct {
	witnessRewokes     atomic.Uint64
	witnessEscalations atomic.Uint64
	activeRecoveries   atomic.Uint64
	activeEscalations  atomic.Uint64
	tickLatency        DurationHist
}

// ObserveWitnessRewoke increments witness stall rewoke count. Safe on nil receiver.
func (w *WatchdogMetrics) ObserveWitnessRewoke() {
	if w == nil || IsDisabled() {
		return
	}
	w.witnessRewokes.Add(1)
}

// ObserveWitnessEscalation increments witness stall escalation count. Safe on nil receiver.
func (w *WatchdogMetrics) ObserveWitnessEscalation() {
	if w == nil || IsDisabled() {
		return
	}
	w.witnessEscalations.Add(1)
}

// ObserveActiveRecovery increments active-lease recovery count. Safe on nil receiver.
func (w *WatchdogMetrics) ObserveActiveRecovery() {
	if w == nil || IsDisabled() {
		return
	}
	w.activeRecoveries.Add(1)
}

// ObserveActiveEscalation increments active-lease escalation count. Safe on nil receiver.
func (w *WatchdogMetrics) ObserveActiveEscalation() {
	if w == nil || IsDisabled() {
		return
	}
	w.activeEscalations.Add(1)
}

// ObserveTick records a watchdog tick duration. Safe on nil receiver.
func (w *WatchdogMetrics) ObserveTick(d time.Duration) {
	if w == nil || IsDisabled() {
		return
	}
	w.tickLatency.Observe(d)
}

// Snapshot returns a point-in-time copy of WatchdogMetrics. Safe on nil receiver.
func (w *WatchdogMetrics) Snapshot() WatchdogSnapshot {
	if w == nil {
		return WatchdogSnapshot{}
	}
	return WatchdogSnapshot{
		WitnessRewokes:     w.witnessRewokes.Load(),
		WitnessEscalations: w.witnessEscalations.Load(),
		ActiveRecoveries:   w.activeRecoveries.Load(),
		ActiveEscalations:  w.activeEscalations.Load(),
		TickLatency:        w.tickLatency.Snapshot(),
	}
}

// --- 4. Nexum Ops Collector ---

// NexumSnapshot is a point-in-time snapshot of NexumMetrics.
// Note: DBSizeBuckets aggregates slot counts by bucket without exposing slotKeys.
type NexumSnapshot struct {
	PaillierKeygen    DurationHistSnapshot `json:"paillier_keygen"`
	PaillierEncrypt   DurationHistSnapshot `json:"paillier_encrypt"`
	PaillierProve     DurationHistSnapshot `json:"paillier_prove"`
	PaillierTally     DurationHistSnapshot `json:"paillier_tally"`
	VerifySwarmProofs DurationHistSnapshot `json:"verify_swarm_proofs"`
	WALFlush          DurationHistSnapshot `json:"wal_flush"`
	DBSizeBuckets     map[string]uint64    `json:"db_size_buckets"`
}

// NexumMetrics tracks Paillier crypto timings, VerifySwarmProofs duration,
// SQLite WAL flush latency, and SQLite DB size buckets.
type NexumMetrics struct {
	paillierKeygen    DurationHist
	paillierEncrypt   DurationHist
	paillierProve     DurationHist
	paillierTally     DurationHist
	verifySwarmProofs DurationHist
	walFlush          DurationHist

	dbMu    sync.RWMutex
	dbSlots map[string]string
}

func newNexumMetrics() *NexumMetrics {
	return &NexumMetrics{
		dbSlots: make(map[string]string),
	}
}

// ObservePaillierKeygen records Paillier keygen duration. Safe on nil receiver.
func (n *NexumMetrics) ObservePaillierKeygen(d time.Duration) {
	if n == nil || IsDisabled() {
		return
	}
	n.paillierKeygen.Observe(d)
}

// ObservePaillierEncrypt records Paillier encrypt duration. Safe on nil receiver.
func (n *NexumMetrics) ObservePaillierEncrypt(d time.Duration) {
	if n == nil || IsDisabled() {
		return
	}
	n.paillierEncrypt.Observe(d)
}

// ObservePaillierProve records Paillier proof generation duration. Safe on nil receiver.
func (n *NexumMetrics) ObservePaillierProve(d time.Duration) {
	if n == nil || IsDisabled() {
		return
	}
	n.paillierProve.Observe(d)
}

// ObservePaillierTally records Paillier tally duration. Safe on nil receiver.
func (n *NexumMetrics) ObservePaillierTally(d time.Duration) {
	if n == nil || IsDisabled() {
		return
	}
	n.paillierTally.Observe(d)
}

// ObserveVerifySwarmProofs records VerifySwarmProofs duration. Safe on nil receiver.
func (n *NexumMetrics) ObserveVerifySwarmProofs(d time.Duration) {
	if n == nil || IsDisabled() {
		return
	}
	n.verifySwarmProofs.Observe(d)
}

// ObserveWALFlush records SQLite WAL flush latency. Safe on nil receiver.
func (n *NexumMetrics) ObserveWALFlush(d time.Duration) {
	if n == nil || IsDisabled() {
		return
	}
	n.walFlush.Observe(d)
}

// ObserveDBSize records the latest DB size bucket for slotKey, capped at 4096
// distinct slots. slotKey is never exported in Snapshot or JSON. Safe on nil receiver.
func (n *NexumMetrics) ObserveDBSize(slotKey string, bytes int64) {
	if n == nil || IsDisabled() {
		return
	}
	if slotKey == "" {
		slotKey = "_default"
	}
	bucket := DBSizeBucket(bytes)

	n.dbMu.Lock()
	if n.dbSlots == nil {
		n.dbSlots = make(map[string]string)
	}
	if _, exists := n.dbSlots[slotKey]; exists || len(n.dbSlots) < maxDBSizeSlots {
		n.dbSlots[slotKey] = bucket
	}
	n.dbMu.Unlock()
}

// Snapshot returns a point-in-time copy of NexumMetrics. Safe on nil receiver.
func (n *NexumMetrics) Snapshot() NexumSnapshot {
	if n == nil {
		return NexumSnapshot{}
	}
	n.dbMu.RLock()
	buckets := make(map[string]uint64)
	for _, b := range n.dbSlots {
		buckets[b]++
	}
	n.dbMu.RUnlock()

	return NexumSnapshot{
		PaillierKeygen:    n.paillierKeygen.Snapshot(),
		PaillierEncrypt:   n.paillierEncrypt.Snapshot(),
		PaillierProve:     n.paillierProve.Snapshot(),
		PaillierTally:     n.paillierTally.Snapshot(),
		VerifySwarmProofs: n.verifySwarmProofs.Snapshot(),
		WALFlush:          n.walFlush.Snapshot(),
		DBSizeBuckets:     buckets,
	}
}

// --- 5. Comlink Bridge Collector ---

type comlinkOpEntry struct {
	count atomic.Uint64
	bytes ByteHist
}

// ComlinkOpSnapshot is a point-in-time snapshot for a single nectere_op.
type ComlinkOpSnapshot struct {
	Count uint64           `json:"count"`
	Bytes ByteHistSnapshot `json:"bytes"`
}

// ComlinkSnapshot is a point-in-time snapshot of ComlinkMetrics.
type ComlinkSnapshot struct {
	Reconnects         uint64                       `json:"reconnects"`
	Redials            uint64                       `json:"redials"`
	DisconnectReasons  map[string]uint64            `json:"disconnect_reasons"`
	ChunkTransfers     DurationHistSnapshot         `json:"chunk_transfers"`
	ChunkBytes         ByteHistSnapshot             `json:"chunk_bytes"`
	ChunkResumes       uint64                       `json:"chunk_resumes"`
	FramesByOp         map[string]ComlinkOpSnapshot `json:"frames_by_op"`
	RingDropsByTier    map[string]uint64            `json:"ring_drops_by_tier"`
	BackpressureEvents uint64                       `json:"backpressure_events"`
	SentinelErrors     map[string]uint64            `json:"sentinel_errors"`
}

// ComlinkMetrics tracks Comlink bridge reconnects/redials, disconnect reasons,
// chunk transfers/resumes, per-nectere_op frame counts/sizes, ring drops,
// backpressure, and sentinel error classes.
type ComlinkMetrics struct {
	reconnects         atomic.Uint64
	redials            atomic.Uint64
	disconnectReasons  *counterMap
	chunkTransfers     DurationHist
	chunkBytes         ByteHist
	chunkResumes       atomic.Uint64
	ringDropsByTier    *counterMap
	backpressureEvents atomic.Uint64
	sentinelErrors     *counterMap

	opMu       sync.RWMutex
	framesByOp map[string]*comlinkOpEntry
}

func newComlinkMetrics() *ComlinkMetrics {
	return &ComlinkMetrics{
		disconnectReasons: newCounterMap(maxReasonEntries),
		ringDropsByTier:   newCounterMap(maxReasonEntries),
		sentinelErrors:    newCounterMap(maxReasonEntries),
		framesByOp:        make(map[string]*comlinkOpEntry),
	}
}

// ObserveReconnect increments the reconnect counter. Safe on nil receiver.
func (c *ComlinkMetrics) ObserveReconnect() {
	if c == nil || IsDisabled() {
		return
	}
	c.reconnects.Add(1)
}

// ObserveRedial increments the redial counter and records the sanitized reason.
// Safe on nil receiver.
func (c *ComlinkMetrics) ObserveRedial(reason string) {
	if c == nil || IsDisabled() {
		return
	}
	c.redials.Add(1)
	if strings.TrimSpace(reason) != "" {
		c.disconnectReasons.add(reason, 1)
	}
}

// ObserveDisconnect records a sanitized disconnect reason. Safe on nil receiver.
func (c *ComlinkMetrics) ObserveDisconnect(reason string) {
	if c == nil || IsDisabled() {
		return
	}
	c.disconnectReasons.add(reason, 1)
}

// ObserveChunkTransfer records chunk transfer duration, byte size, and whether
// it resumed after redial. Safe on nil receiver.
func (c *ComlinkMetrics) ObserveChunkTransfer(d time.Duration, bytes int64, resumed bool) {
	if c == nil || IsDisabled() {
		return
	}
	c.chunkTransfers.Observe(d)
	c.chunkBytes.Observe(bytes)
	if resumed {
		c.chunkResumes.Add(1)
	}
}

// ObserveFrame records a frame for a sanitized nectere_op and its byte size.
// Safe on nil receiver.
func (c *ComlinkMetrics) ObserveFrame(nectereOp string, bytes int64) {
	if c == nil || IsDisabled() {
		return
	}
	op := SanitizeOrOther(nectereOp)
	entry := c.getOrCreateOp(op)
	entry.count.Add(1)
	entry.bytes.Observe(bytes)
}

func (c *ComlinkMetrics) getOrCreateOp(op string) *comlinkOpEntry {
	c.opMu.RLock()
	entry := c.framesByOp[op]
	c.opMu.RUnlock()
	if entry != nil {
		return entry
	}

	c.opMu.Lock()
	defer c.opMu.Unlock()
	if c.framesByOp == nil {
		c.framesByOp = make(map[string]*comlinkOpEntry)
	}
	if entry = c.framesByOp[op]; entry != nil {
		return entry
	}
	if len(c.framesByOp) >= maxOpEntries {
		op = otherToken
		if entry = c.framesByOp[op]; entry != nil {
			return entry
		}
	}
	entry = &comlinkOpEntry{}
	c.framesByOp[op] = entry
	return entry
}

// ObserveRingDrop records dropped frames for a sanitized ring tier. Safe on nil receiver.
func (c *ComlinkMetrics) ObserveRingDrop(tier string, count uint64) {
	if c == nil || IsDisabled() || count == 0 {
		return
	}
	c.ringDropsByTier.add(tier, count)
}

// ObserveBackpressure increments backpressure event count. Safe on nil receiver.
func (c *ComlinkMetrics) ObserveBackpressure() {
	if c == nil || IsDisabled() {
		return
	}
	c.backpressureEvents.Add(1)
}

// ObserveSentinelError records a sanitized sentinel error class. Safe on nil receiver.
func (c *ComlinkMetrics) ObserveSentinelError(errClass string) {
	if c == nil || IsDisabled() {
		return
	}
	c.sentinelErrors.add(errClass, 1)
}

// Snapshot returns a point-in-time copy of ComlinkMetrics. Safe on nil receiver.
func (c *ComlinkMetrics) Snapshot() ComlinkSnapshot {
	if c == nil {
		return ComlinkSnapshot{}
	}
	c.opMu.RLock()
	framesByOp := make(map[string]ComlinkOpSnapshot, len(c.framesByOp))
	for k, v := range c.framesByOp {
		framesByOp[k] = ComlinkOpSnapshot{
			Count: v.count.Load(),
			Bytes: v.bytes.Snapshot(),
		}
	}
	c.opMu.RUnlock()

	return ComlinkSnapshot{
		Reconnects:         c.reconnects.Load(),
		Redials:            c.redials.Load(),
		DisconnectReasons:  c.disconnectReasons.snapshot(),
		ChunkTransfers:     c.chunkTransfers.Snapshot(),
		ChunkBytes:         c.chunkBytes.Snapshot(),
		ChunkResumes:       c.chunkResumes.Load(),
		FramesByOp:         framesByOp,
		RingDropsByTier:    c.ringDropsByTier.snapshot(),
		BackpressureEvents: c.backpressureEvents.Load(),
		SentinelErrors:     c.sentinelErrors.snapshot(),
	}
}

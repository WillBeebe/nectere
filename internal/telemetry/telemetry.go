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

var defaultOnce sync.Once
var defaultInst *Metrics

func Default() *Metrics {
	defaultOnce.Do(func() { defaultInst = New() })
	return defaultInst
}

type Metrics struct {
	GraphLaunch GraphLaunchMetrics
	MCP         *MCPMetrics
	Wake        *WakeMetrics
	Watchdog    *WatchdogMetrics
	Nexum       *NexumMetrics
	Comlink     *ComlinkMetrics
	usage       sync.Map // fixed operation names to *atomic.Uint64
	sinkMu      sync.RWMutex
	sink        Sink
}

func New() *Metrics {
	return &Metrics{
		MCP: &MCPMetrics{}, Wake: &WakeMetrics{}, Watchdog: &WatchdogMetrics{},
		Nexum: &NexumMetrics{}, Comlink: &ComlinkMetrics{}, sink: NopSink{},
	}
}

func active[T any](p *T) bool { return p != nil && !IsDisabled() }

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

func (m *Metrics) Sink() Sink {
	if m != nil {
		m.sinkMu.RLock()
		defer m.sinkMu.RUnlock()
		if m.sink != nil {
			return m.sink
		}
	}
	return NopSink{}
}

func (m *Metrics) Emit(ev Event) {
	if !active(m) {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	ev.Component, ev.Action = SanitizeOrOther(ev.Component), SanitizeOrOther(ev.Action)
	if ev.Outcome = strings.TrimSpace(ev.Outcome); ev.Outcome != "" {
		ev.Outcome = SanitizeOrOther(ev.Outcome)
	}
	ev.DurationMs, ev.Bytes, ev.Extra = max(ev.DurationMs, 0), max(ev.Bytes, 0), SanitizeExtra(ev.Extra)
	m.Sink().Emit(ev)
}

type Snapshot struct {
	GraphLaunch GraphLaunchSnapshot `json:"graph_launch_to_ack"`
	CollectedAt time.Time           `json:"collected_at"`
	Disabled    bool                `json:"disabled"`
	MCP         MCPSnapshot         `json:"mcp"`
	Wake        WakeSnapshot        `json:"wake"`
	Watchdog    WatchdogSnapshot    `json:"watchdog"`
	Nexum       NexumSnapshot       `json:"nexum"`
	Comlink     ComlinkSnapshot     `json:"comlink"`
	Usage       map[string]uint64   `json:"usage,omitempty"`
}

func (m *Metrics) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{}
	}
	return Snapshot{
		CollectedAt: time.Now().UTC(), Disabled: IsDisabled(), MCP: m.MCP.Snapshot(),
		Wake: m.Wake.Snapshot(), Watchdog: m.Watchdog.Snapshot(), Nexum: m.Nexum.Snapshot(),
		Comlink: m.Comlink.Snapshot(), Usage: m.usageSnapshot(), GraphLaunch: m.GraphLaunch.Snapshot(),
	}
}

type cappedMap[V any] struct {
	mu    sync.RWMutex
	items map[string]V
}

func (c *cappedMap[V]) getOrCreate(key string, maxKeys int, fallback string, init func() V) V {
	c.mu.RLock()
	v, ok := c.items[key]
	c.mu.RUnlock()
	if ok {
		return v
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.items == nil {
		c.items = make(map[string]V)
	}
	if _, exists := c.items[key]; !exists && maxKeys > 0 && len(c.items) >= maxKeys && fallback != "" {
		key = fallback
	}
	if v, ok = c.items[key]; ok {
		return v
	}
	v = init()
	c.items[key] = v
	return v
}

func snapshotCapped[V, S any](c *cappedMap[V], conv func(V) (S, bool)) map[string]S {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]S, len(c.items))
	for k, v := range c.items {
		if s, keep := conv(v); keep {
			out[k] = s
		}
	}
	return out
}

func addCounter(c *cappedMap[*atomic.Uint64], key string, maxKeys int, delta uint64) {
	if delta > 0 {
		c.getOrCreate(SanitizeOrOther(key), maxKeys, otherToken, func() *atomic.Uint64 { return &atomic.Uint64{} }).Add(delta)
	}
}

func snapshotCounters(c *cappedMap[*atomic.Uint64]) map[string]uint64 {
	return snapshotCapped(c, func(v *atomic.Uint64) (uint64, bool) { n := v.Load(); return n, n > 0 })
}

type mcpToolEntry struct {
	calls, errors atomic.Uint64
	latency       DurationHist
}
type MCPToolSnapshot struct {
	Calls   uint64               `json:"calls"`
	Errors  uint64               `json:"errors"`
	Latency DurationHistSnapshot `json:"latency"`
}
type MCPSnapshot struct {
	TotalCalls   uint64                     `json:"total_calls"`
	TotalErrors  uint64                     `json:"total_errors"`
	Latency      DurationHistSnapshot       `json:"latency"`
	ByTool       map[string]MCPToolSnapshot `json:"by_tool"`
	ErrorClasses map[string]uint64          `json:"error_classes"`
}
type MCPMetrics struct {
	totalCalls, totalErrors atomic.Uint64
	latency                 DurationHist
	errClasses              cappedMap[*atomic.Uint64]
	byTool                  cappedMap[*mcpToolEntry]
}

func (m *MCPMetrics) ObserveCall(tool string, d time.Duration, err error) {
	m.ObserveCallClass(tool, d, ClassifyMCPError(err))
}

func (m *MCPMetrics) ObserveCallClass(tool string, d time.Duration, errClass string) {
	if !active(m) {
		return
	}
	m.totalCalls.Add(1)
	m.latency.Observe(d)
	e := m.byTool.getOrCreate(SanitizeOrOther(tool), maxToolEntries, otherToken, func() *mcpToolEntry { return &mcpToolEntry{} })
	e.calls.Add(1)
	e.latency.Observe(d)
	if norm := SanitizeOrOther(errClass); strings.TrimSpace(errClass) != "" && !strings.EqualFold(strings.TrimSpace(errClass), "none") && norm != "none" {
		m.totalErrors.Add(1)
		e.errors.Add(1)
		addCounter(&m.errClasses, norm, maxReasonEntries, 1)
	}
}

func (m *MCPMetrics) Snapshot() MCPSnapshot {
	if m == nil {
		return MCPSnapshot{}
	}
	return MCPSnapshot{
		m.totalCalls.Load(), m.totalErrors.Load(), m.latency.Snapshot(),
		snapshotCapped(&m.byTool, func(v *mcpToolEntry) (MCPToolSnapshot, bool) {
			return MCPToolSnapshot{v.calls.Load(), v.errors.Load(), v.latency.Snapshot()}, true
		}),
		snapshotCounters(&m.errClasses),
	}
}

type WakeSnapshot struct {
	CoalescedTotal     uint64               `json:"coalesced_total"`
	RetriesTotal       uint64               `json:"retries_total"`
	DeferralsTotal     uint64               `json:"deferrals_total"`
	WakeToStep         DurationHistSnapshot `json:"wake_to_step"`
	RetryReasons       map[string]uint64    `json:"retry_reasons"`
	DeferralReasons    map[string]uint64    `json:"deferral_reasons"`
	WorkspaceDecisions map[string]uint64    `json:"workspace_decisions,omitempty"`
	DispatchOutcomes   map[string]uint64    `json:"dispatch_outcomes"`
}
type WakeMetrics struct {
	counters   [3]atomic.Uint64             // 0=coalesced 1=retries 2=deferrals
	maps       [5]cappedMap[*atomic.Uint64] // 1=retry 2=deferral 3=dispatch 4=workspace decision
	wakeToStep DurationHist
}

func (w *WakeMetrics) ObserveCoalesced(n uint64) {
	if active(w) && n > 0 {
		w.counters[0].Add(n)
	}
}
func (w *WakeMetrics) incReason(idx int, reason string) {
	if active(w) {
		if idx < len(w.counters) {
			w.counters[idx].Add(1)
		}
		addCounter(&w.maps[idx], reason, maxReasonEntries, 1)
	}
}
func (w *WakeMetrics) ObserveWorkspaceDecision(decision string) { w.incReason(4, decision) }
func (w *WakeMetrics) ObserveRetry(reason string)               { w.incReason(1, reason) }
func (w *WakeMetrics) ObserveDeferral(reason string)            { w.incReason(2, reason) }
func (w *WakeMetrics) ObserveDispatch(outcome string)           { w.incReason(3, outcome) }
func (w *WakeMetrics) ObserveWakeToStep(d time.Duration) {
	if active(w) {
		w.wakeToStep.Observe(d)
	}
}
func (w *WakeMetrics) Snapshot() WakeSnapshot {
	if w == nil {
		return WakeSnapshot{}
	}
	return WakeSnapshot{w.counters[0].Load(), w.counters[1].Load(), w.counters[2].Load(), w.wakeToStep.Snapshot(), snapshotCounters(&w.maps[1]), snapshotCounters(&w.maps[2]), snapshotCounters(&w.maps[4]), snapshotCounters(&w.maps[3])}
}

type WatchdogSnapshot struct {
	WitnessRewokes     uint64               `json:"witness_rewokes"`
	WitnessEscalations uint64               `json:"witness_escalations"`
	ActiveRecoveries   uint64               `json:"active_recoveries"`
	ActiveEscalations  uint64               `json:"active_escalations"`
	TickLatency        DurationHistSnapshot `json:"tick_latency"`
}
type WatchdogMetrics struct {
	counters    [4]atomic.Uint64 // 0=rewokes 1=witnessEsc 2=activeRec 3=activeEsc
	tickLatency DurationHist
}

func (w *WatchdogMetrics) inc(idx int) {
	if active(w) {
		w.counters[idx].Add(1)
	}
}
func (w *WatchdogMetrics) ObserveWitnessRewoke()     { w.inc(0) }
func (w *WatchdogMetrics) ObserveWitnessEscalation() { w.inc(1) }
func (w *WatchdogMetrics) ObserveActiveRecovery()    { w.inc(2) }
func (w *WatchdogMetrics) ObserveActiveEscalation()  { w.inc(3) }
func (w *WatchdogMetrics) ObserveTick(d time.Duration) {
	if active(w) {
		w.tickLatency.Observe(d)
	}
}
func (w *WatchdogMetrics) Snapshot() WatchdogSnapshot {
	if w == nil {
		return WatchdogSnapshot{}
	}
	return WatchdogSnapshot{w.counters[0].Load(), w.counters[1].Load(), w.counters[2].Load(), w.counters[3].Load(), w.tickLatency.Snapshot()}
}

type NexumSnapshot struct {
	PaillierKeygen    DurationHistSnapshot `json:"paillier_keygen"`
	PaillierEncrypt   DurationHistSnapshot `json:"paillier_encrypt"`
	PaillierProve     DurationHistSnapshot `json:"paillier_prove"`
	PaillierTally     DurationHistSnapshot `json:"paillier_tally"`
	VerifySwarmProofs DurationHistSnapshot `json:"verify_swarm_proofs"`
	WALFlush          DurationHistSnapshot `json:"wal_flush"`
	FlushDirty        DurationHistSnapshot `json:"flush_dirty"`
	FlushDirtyErrors  uint64               `json:"flush_dirty_errors,omitempty"`
	DBSizeBuckets     map[string]uint64    `json:"db_size_buckets"`
}
type NexumMetrics struct {
	hists            [7]DurationHist // 0=keygen 1=encrypt 2=prove 3=tally 4=verify 5=wal 6=flush_dirty
	flushDirtyErrors atomic.Uint64
	dbSlots          cappedMap[string]
}

func (n *NexumMetrics) obs(idx int, d time.Duration) {
	if active(n) {
		n.hists[idx].Observe(d)
	}
}
func (n *NexumMetrics) ObservePaillierKeygen(d time.Duration)    { n.obs(0, d) }
func (n *NexumMetrics) ObservePaillierEncrypt(d time.Duration)   { n.obs(1, d) }
func (n *NexumMetrics) ObservePaillierProve(d time.Duration)     { n.obs(2, d) }
func (n *NexumMetrics) ObservePaillierTally(d time.Duration)     { n.obs(3, d) }
func (n *NexumMetrics) ObserveVerifySwarmProofs(d time.Duration) { n.obs(4, d) }
func (n *NexumMetrics) ObserveWALFlush(d time.Duration)          { n.obs(5, d) }

// ObserveFlushDirty records a FlushDirty persistence pass duration and any flush error.
func (n *NexumMetrics) ObserveFlushDirty(d time.Duration, err error) {
	if !active(n) {
		return
	}
	n.hists[6].Observe(d)
	if err != nil {
		n.flushDirtyErrors.Add(1)
	}
}

func (n *NexumMetrics) ObserveDBSize(slotKey string, bytes int64) {
	if !active(n) {
		return
	}
	if slotKey == "" {
		slotKey = "_default"
	}
	n.dbSlots.mu.Lock()
	defer n.dbSlots.mu.Unlock()
	if n.dbSlots.items == nil {
		n.dbSlots.items = make(map[string]string)
	}
	if _, exists := n.dbSlots.items[slotKey]; exists || len(n.dbSlots.items) < maxDBSizeSlots {
		n.dbSlots.items[slotKey] = DBSizeBucket(bytes)
	}
}

func (n *NexumMetrics) Snapshot() NexumSnapshot {
	if n == nil {
		return NexumSnapshot{}
	}
	buckets := make(map[string]uint64)
	n.dbSlots.mu.RLock()
	for _, b := range n.dbSlots.items {
		buckets[b]++
	}
	n.dbSlots.mu.RUnlock()
	return NexumSnapshot{
		PaillierKeygen:    n.hists[0].Snapshot(),
		PaillierEncrypt:   n.hists[1].Snapshot(),
		PaillierProve:     n.hists[2].Snapshot(),
		PaillierTally:     n.hists[3].Snapshot(),
		VerifySwarmProofs: n.hists[4].Snapshot(),
		WALFlush:          n.hists[5].Snapshot(),
		FlushDirty:        n.hists[6].Snapshot(),
		FlushDirtyErrors:  n.flushDirtyErrors.Load(),
		DBSizeBuckets:     buckets,
	}
}

type comlinkOpEntry struct {
	count atomic.Uint64
	bytes ByteHist
}
type ComlinkOpSnapshot struct {
	Count uint64           `json:"count"`
	Bytes ByteHistSnapshot `json:"bytes"`
}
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
type ComlinkMetrics struct {
	counters       [4]atomic.Uint64             // 0=reconnects 1=redials 2=chunkResumes 3=backpressure
	maps           [3]cappedMap[*atomic.Uint64] // 0=disconnect 1=ringDrop 2=sentinel
	chunkTransfers DurationHist
	chunkBytes     ByteHist
	framesByOp     cappedMap[*comlinkOpEntry]
}

func (c *ComlinkMetrics) inc(idx int) {
	if active(c) {
		c.counters[idx].Add(1)
	}
}
func (c *ComlinkMetrics) addMap(idx int, key string, delta uint64) {
	if active(c) {
		addCounter(&c.maps[idx], key, maxReasonEntries, delta)
	}
}
func (c *ComlinkMetrics) ObserveReconnect()                  { c.inc(0) }
func (c *ComlinkMetrics) ObserveBackpressure()               { c.inc(3) }
func (c *ComlinkMetrics) ObserveDisconnect(r string)         { c.addMap(0, r, 1) }
func (c *ComlinkMetrics) ObserveRingDrop(t string, n uint64) { c.addMap(1, t, n) }
func (c *ComlinkMetrics) ObserveSentinelError(e string)      { c.addMap(2, e, 1) }
func (c *ComlinkMetrics) ObserveRedial(reason string) {
	c.inc(1)
	if strings.TrimSpace(reason) != "" {
		c.addMap(0, reason, 1)
	}
}
func (c *ComlinkMetrics) ObserveChunkTransfer(d time.Duration, bytes int64, resumed bool) {
	if active(c) {
		c.chunkTransfers.Observe(d)
		c.chunkBytes.Observe(bytes)
		if resumed {
			c.counters[2].Add(1)
		}
	}
}
func (c *ComlinkMetrics) ObserveFrame(nectereOp string, bytes int64) {
	if active(c) {
		entry := c.framesByOp.getOrCreate(SanitizeOrOther(nectereOp), maxOpEntries, otherToken, func() *comlinkOpEntry { return &comlinkOpEntry{} })
		entry.count.Add(1)
		entry.bytes.Observe(bytes)
	}
}
func (c *ComlinkMetrics) Snapshot() ComlinkSnapshot {
	if c == nil {
		return ComlinkSnapshot{}
	}
	return ComlinkSnapshot{
		c.counters[0].Load(), c.counters[1].Load(), snapshotCounters(&c.maps[0]),
		c.chunkTransfers.Snapshot(), c.chunkBytes.Snapshot(), c.counters[2].Load(),
		snapshotCapped(&c.framesByOp, func(v *comlinkOpEntry) (ComlinkOpSnapshot, bool) {
			return ComlinkOpSnapshot{v.count.Load(), v.bytes.Snapshot()}, true
		}),
		snapshotCounters(&c.maps[1]), c.counters[3].Load(), snapshotCounters(&c.maps[2]),
	}
}

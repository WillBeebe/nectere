package server

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultSwarmSnapshotCacheSize     = 64
	defaultSwarmSnapshotCacheMaxBytes = 16 << 20
	defaultSwarmDeltaRingSize         = 64
	gzipMinJSONBytes                  = 1024
	maxUIMemberSubscriptions          = 8
	maxUITaskOwnedPaths               = 4
	maxUITaskTextRunes                = 160
	maxUIAttentionEntries             = 30
	maxTrackedInvalidationSwarms      = 256

	swarmViewFull = ""
	swarmViewUI   = "ui"
)

type swarmSnapshotCacheKey struct {
	swarmID           string
	view              string // "" (full) or "ui"
	status            string
	planHead          string
	sinceSeq          uint64
	boardSeq          uint64
	height            uint64
	updatedAtUnixNano int64
	steeringEpoch     uint64
	invalidationEpoch uint64
	activityRev       uint64
	memberCount       int
	taskCount         int
	blackboardCount   int
	operator          bool // isolates operator-only outcome deliveries and routing from scoped exec tokens
	archived          bool
	paused            bool
}

func makeSwarmSnapshotCacheKey(snap *swarm.SwarmSnapshot, view string, operator bool, blackboardCount int, invEpoch uint64) swarmSnapshotCacheKey {
	var updatedNano int64
	if !snap.UpdatedAt.IsZero() {
		updatedNano = snap.UpdatedAt.UnixNano()
	}
	return swarmSnapshotCacheKey{
		swarmID:           snap.SwarmID,
		view:              view,
		status:            snap.Status,
		planHead:          snap.NexumPlanHead,
		boardSeq:          snap.BoardSeq,
		height:            snap.Height,
		updatedAtUnixNano: updatedNano,
		steeringEpoch:     snap.SteeringEpoch,
		invalidationEpoch: invEpoch,
		memberCount:       len(snap.Members),
		taskCount:         len(snap.Tasks),
		blackboardCount:   blackboardCount,
		operator:          operator,
		archived:          snap.Archived,
		paused:            snap.Paused,
	}
}

func appendLenPrefixedString(dst []byte, s string) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}

func (k swarmSnapshotCacheKey) etag() string {
	var scratch [512]byte
	buf := scratch[:0]
	buf = appendLenPrefixedString(buf, k.swarmID)
	buf = appendLenPrefixedString(buf, k.view)
	buf = appendLenPrefixedString(buf, k.status)
	buf = appendLenPrefixedString(buf, k.planHead)
	buf = binary.LittleEndian.AppendUint64(buf, k.sinceSeq)
	buf = binary.LittleEndian.AppendUint64(buf, k.boardSeq)
	buf = binary.LittleEndian.AppendUint64(buf, k.height)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(k.updatedAtUnixNano))
	buf = binary.LittleEndian.AppendUint64(buf, k.steeringEpoch)
	buf = binary.LittleEndian.AppendUint64(buf, k.invalidationEpoch)
	if k.activityRev != 0 {
		buf = binary.LittleEndian.AppendUint64(buf, k.activityRev)
	}
	buf = binary.LittleEndian.AppendUint64(buf, uint64(k.memberCount))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(k.taskCount))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(k.blackboardCount))
	var flags byte
	if k.operator {
		flags |= 1 << 0
	}
	if k.archived {
		flags |= 1 << 1
	}
	if k.paused {
		flags |= 1 << 2
	}
	buf = append(buf, flags)
	sum := sha256.Sum256(buf)
	var out [34]byte
	out[0] = '"'
	hex.Encode(out[1:33], sum[:16])
	out[33] = '"'
	return string(out[:])
}

type swarmVariantKey struct {
	swarmID  string
	view     string
	sinceSeq uint64
	operator bool
}

func (k swarmSnapshotCacheKey) variant() swarmVariantKey {
	return swarmVariantKey{swarmID: k.swarmID, view: k.view, sinceSeq: k.sinceSeq, operator: k.operator}
}

type cachedSwarmPayload struct {
	raw     []byte
	etag    string
	gzOnce  sync.Once
	gz      []byte
	gzMu    sync.Mutex
	gzReady bool
	onGzip  func(int64)
}

func (p *cachedSwarmPayload) gzipBytes() []byte {
	p.gzOnce.Do(func() {
		gz := gzipJSONBytes(p.raw)
		p.gzMu.Lock()
		p.gz = gz
		p.gzReady = true
		cb := p.onGzip
		p.onGzip = nil
		p.gzMu.Unlock()
		if cb != nil && len(gz) > 0 {
			cb(int64(len(gz)))
		}
	})
	return p.gz
}

func (p *cachedSwarmPayload) attachGzipAccounting(cb func(int64)) int64 {
	p.gzMu.Lock()
	if p.gzReady {
		n := int64(len(p.gz))
		p.gzMu.Unlock()
		return n
	}
	p.onGzip = cb
	p.gzMu.Unlock()
	return 0
}

var (
	errDeltaBaselineMissing = errors.New("delta baseline missing")
	emptyJSONArray          = json.RawMessage("[]")
	nullJSONValue           = json.RawMessage("null")
)

type snapshotCacheStats struct {
	Entries        int
	Bytes          int64
	MaxBytes       int64
	DeltaEntries   int
	PayloadEntries int
	PayloadBytes   int64
	DeltaBytes     int64
}

type snapshotInFlight struct {
	done    chan struct{}
	payload *cachedSwarmPayload
	err     error
}

type swarmSnapshotCacheEntry struct {
	key            swarmSnapshotCacheKey
	payload        *cachedSwarmPayload
	accountedBytes int64
}

type swarmDeltaBaselineMeta struct {
	hasMeta        bool
	operator       bool
	effectiveStats swarm.EffectiveTaskStats
	readyTasks     []string
	orphanHints    []swarm.OrphanTaskHint
	hasOutcome     bool
	outcomeSig     [32]byte
	hasRouting     bool
	routingNonNil  bool
	routingSig     [32]byte
}

type swarmDeltaBaselineEntry struct {
	swarmID           string
	boardSeq          uint64
	invalidationEpoch uint64
	proj              *uiSwarmSnapshot
	meta              swarmDeltaBaselineMeta
	approxBytes       int64
}

type swarmSnapshotCache struct {
	hasInvalidations atomic.Bool
	count            atomic.Int32
	mu               sync.Mutex
	maxEntries       int
	maxBytes         int64
	maxDeltaPerSwarm int
	totalBytes       int64
	deltaBytes       int64
	deltaCount       int
	ll               *list.List
	entries          map[swarmSnapshotCacheKey]*list.Element
	byVariant        map[swarmVariantKey]*list.Element
	inFlight         map[swarmSnapshotCacheKey]*snapshotInFlight
	deltaLL          *list.List
	deltaRings       map[string][]*list.Element
	globalEpoch      uint64
	swarmEpochs      map[string]uint64
}

func newSwarmSnapshotCache(maxEntries int) *swarmSnapshotCache {
	return newSwarmSnapshotCacheWithMaxBytes(maxEntries, defaultSwarmSnapshotCacheMaxBytes)
}

func newSwarmSnapshotCacheWithMaxBytes(maxEntries int, maxBytes int64) *swarmSnapshotCache {
	if maxEntries <= 0 {
		maxEntries = defaultSwarmSnapshotCacheSize
	}
	if maxBytes <= 0 {
		maxBytes = defaultSwarmSnapshotCacheMaxBytes
	}
	return &swarmSnapshotCache{
		maxEntries:       maxEntries,
		maxBytes:         maxBytes,
		maxDeltaPerSwarm: defaultSwarmDeltaRingSize,
		ll:               list.New(),
		entries:          make(map[swarmSnapshotCacheKey]*list.Element, maxEntries),
		byVariant:        make(map[swarmVariantKey]*list.Element, maxEntries),
		inFlight:         make(map[swarmSnapshotCacheKey]*snapshotInFlight),
		deltaLL:          list.New(),
		deltaRings:       make(map[string][]*list.Element),
	}
}

func (c *swarmSnapshotCache) Stats() snapshotCacheStats {
	if c == nil {
		return snapshotCacheStats{}
	}
	c.mu.Lock()
	payloadBytes := c.totalBytes - c.deltaBytes
	if payloadBytes < 0 {
		payloadBytes = 0
	}
	st := snapshotCacheStats{
		Entries:        len(c.entries) + c.deltaCount,
		Bytes:          c.totalBytes,
		MaxBytes:       c.maxBytes,
		DeltaEntries:   c.deltaCount,
		PayloadEntries: len(c.entries),
		PayloadBytes:   payloadBytes,
		DeltaBytes:     c.deltaBytes,
	}
	c.mu.Unlock()
	return st
}

func (c *swarmSnapshotCache) epochFor(swarmID string) uint64 {
	if c == nil || !c.hasInvalidations.Load() {
		return 0
	}
	c.mu.Lock()
	ep := c.currentEpochLocked(swarmID)
	c.mu.Unlock()
	return ep
}

func (c *swarmSnapshotCache) currentEpochLocked(swarmID string) uint64 {
	return c.globalEpoch + c.swarmEpochs[swarmID]
}

func (c *swarmSnapshotCache) removeElementLocked(el *list.Element) {
	if el == nil {
		return
	}
	ent := el.Value.(*swarmSnapshotCacheEntry)
	c.ll.Remove(el)
	delete(c.entries, ent.key)
	vk := ent.key.variant()
	if c.byVariant[vk] == el {
		delete(c.byVariant, vk)
	}
	c.totalBytes -= ent.accountedBytes
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
}

func (c *swarmSnapshotCache) removeDeltaElementLocked(el *list.Element) {
	if el == nil {
		return
	}
	ent := el.Value.(*swarmDeltaBaselineEntry)
	c.deltaLL.Remove(el)
	c.totalBytes -= ent.approxBytes
	if c.totalBytes < 0 {
		c.totalBytes = 0
	}
	c.deltaBytes -= ent.approxBytes
	if c.deltaBytes < 0 {
		c.deltaBytes = 0
	}
	if c.deltaCount > 0 {
		c.deltaCount--
	}
	ring := c.deltaRings[ent.swarmID]
	for i, item := range ring {
		if item == el {
			ring = append(ring[:i], ring[i+1:]...)
			break
		}
	}
	if len(ring) == 0 {
		delete(c.deltaRings, ent.swarmID)
	} else {
		c.deltaRings[ent.swarmID] = ring
	}
}

func (c *swarmSnapshotCache) evictToBudgetLocked(keep *list.Element) {
	for c.ll.Len() > c.maxEntries {
		oldest := c.ll.Back()
		if oldest == nil {
			break
		}
		if oldest == keep && c.ll.Len() > 1 {
			oldest = oldest.Prev()
		}
		if oldest == nil {
			break
		}
		c.removeElementLocked(oldest)
	}
	for c.totalBytes > c.maxBytes {
		var victim *list.Element
		if c.ll.Len() > 0 {
			back := c.ll.Back()
			if back == keep && c.ll.Len() > 1 {
				victim = back.Prev()
			} else if back != keep {
				victim = back
			}
		}
		if victim != nil {
			c.removeElementLocked(victim)
			continue
		}
		if oldestDelta := c.deltaLL.Back(); oldestDelta != nil {
			c.removeDeltaElementLocked(oldestDelta)
			continue
		}
		if keep != nil && c.ll.Len() > 0 {
			c.removeElementLocked(keep)
			keep = nil
			continue
		}
		break
	}
	c.count.Store(int32(c.ll.Len()))
}

func (c *swarmSnapshotCache) onPayloadGzipped(ent *swarmSnapshotCacheEntry, gzBytes int64) {
	if c == nil || ent == nil || gzBytes <= 0 {
		return
	}
	c.mu.Lock()
	el, ok := c.entries[ent.key]
	if !ok || el.Value.(*swarmSnapshotCacheEntry) != ent {
		c.mu.Unlock()
		return
	}
	ent.accountedBytes += gzBytes
	c.totalBytes += gzBytes
	if c.totalBytes > c.maxBytes {
		c.evictToBudgetLocked(el)
	}
	c.mu.Unlock()
}

func (c *swarmSnapshotCache) get(key swarmSnapshotCacheKey) *cachedSwarmPayload {
	if c == nil || c.count.Load() == 0 {
		return nil
	}
	c.mu.Lock()
	el, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	c.ll.MoveToFront(el)
	payload := el.Value.(*swarmSnapshotCacheEntry).payload
	c.mu.Unlock()
	return payload
}

// getOrBuild deduplicates concurrent cold-key builds/marshals via in-flight
// singleflight so N concurrent cold misses only project and marshal once.
func (c *swarmSnapshotCache) getOrBuild(key swarmSnapshotCacheKey, build func() (*cachedSwarmPayload, error)) (*cachedSwarmPayload, error) {
	if build == nil {
		return nil, nil
	}
	if c == nil {
		return build()
	}
	c.mu.Lock()
	if el, ok := c.entries[key]; ok {
		c.ll.MoveToFront(el)
		payload := el.Value.(*swarmSnapshotCacheEntry).payload
		c.mu.Unlock()
		return payload, nil
	}
	if flight, ok := c.inFlight[key]; ok {
		c.mu.Unlock()
		<-flight.done
		return flight.payload, flight.err
	}
	flight := &snapshotInFlight{done: make(chan struct{})}
	c.inFlight[key] = flight
	c.mu.Unlock()

	var (
		payload *cachedSwarmPayload
		err     error
		built   bool
	)
	defer func() {
		if !built {
			c.mu.Lock()
			if c.inFlight[key] == flight {
				delete(c.inFlight, key)
			}
			close(flight.done)
			c.mu.Unlock()
		}
	}()

	payload, err = build()
	if err == nil && payload != nil {
		payload = c.put(key, payload)
	}
	c.mu.Lock()
	flight.payload = payload
	flight.err = err
	if c.inFlight[key] == flight {
		delete(c.inFlight, key)
	}
	built = true
	close(flight.done)
	c.mu.Unlock()
	return payload, err
}

// put inserts payload under key (or returns the already-cached payload so
// concurrent misses share its lazy gzip work), evicting any older variant for
// the same (swarmID, view, operator) and enforcing entry and byte budgets.
func (c *swarmSnapshotCache) put(key swarmSnapshotCacheKey, payload *cachedSwarmPayload) *cachedSwarmPayload {
	if c == nil || payload == nil {
		return payload
	}
	c.mu.Lock()
	if c.currentEpochLocked(key.swarmID) != key.invalidationEpoch {
		c.mu.Unlock()
		return payload
	}
	if el, ok := c.entries[key]; ok {
		c.ll.MoveToFront(el)
		existing := el.Value.(*swarmSnapshotCacheEntry).payload
		c.mu.Unlock()
		return existing
	}

	vk := key.variant()
	if prevEl, ok := c.byVariant[vk]; ok {
		prevEnt := prevEl.Value.(*swarmSnapshotCacheEntry)
		if prevEnt.key.invalidationEpoch == key.invalidationEpoch &&
			(prevEnt.key.boardSeq > key.boardSeq || (prevEnt.key.boardSeq == key.boardSeq && prevEnt.key.activityRev > key.activityRev)) {
			c.mu.Unlock()
			return payload
		}
		c.removeElementLocked(prevEl)
	}

	ent := &swarmSnapshotCacheEntry{
		key:            key,
		payload:        payload,
		accountedBytes: int64(len(payload.raw)),
	}
	gzBytes := payload.attachGzipAccounting(func(n int64) {
		c.onPayloadGzipped(ent, n)
	})
	ent.accountedBytes += gzBytes
	if ent.accountedBytes > c.maxBytes {
		c.count.Store(int32(c.ll.Len()))
		c.mu.Unlock()
		return payload
	}

	el := c.ll.PushFront(ent)
	c.entries[key] = el
	c.byVariant[vk] = el
	c.totalBytes += ent.accountedBytes
	c.evictToBudgetLocked(el)
	c.mu.Unlock()
	return payload
}

// putUIBaseline stores a compact projected UI snapshot in the bounded per-swarm
// baseline ring (at most defaultSwarmDeltaRingSize recent board_seq entries per
// swarm, accounted under the shared cache byte cap) for ?since_seq= deltas.
func (c *swarmSnapshotCache) putUIBaseline(proj *uiSwarmSnapshot, invEpoch uint64, approxBytes int64) {
	c.putUIBaselineWithMeta(proj, swarmDeltaBaselineMeta{}, invEpoch, approxBytes)
}

func (c *swarmSnapshotCache) putUIBaselineWithMeta(proj *uiSwarmSnapshot, meta swarmDeltaBaselineMeta, invEpoch uint64, approxBytes int64) {
	if c == nil || proj == nil || proj.SwarmID == "" {
		return
	}
	if approxBytes <= 0 {
		approxBytes = estimateUISwarmSnapshotBytes(proj)
	}
	c.mu.Lock()
	if c.currentEpochLocked(proj.SwarmID) != invEpoch {
		c.mu.Unlock()
		return
	}
	if approxBytes > c.maxBytes {
		c.mu.Unlock()
		return
	}
	ring := c.deltaRings[proj.SwarmID]
	for _, el := range ring {
		ent := el.Value.(*swarmDeltaBaselineEntry)
		if ent.boardSeq == proj.BoardSeq {
			c.totalBytes -= ent.approxBytes
			c.deltaBytes -= ent.approxBytes
			ent.invalidationEpoch = invEpoch
			ent.proj = proj
			if meta.hasMeta || !ent.meta.hasMeta {
				ent.meta = meta
			}
			ent.approxBytes = approxBytes
			c.totalBytes += approxBytes
			c.deltaBytes += approxBytes
			c.deltaLL.MoveToFront(el)
			if c.totalBytes > c.maxBytes {
				c.evictToBudgetLocked(nil)
			}
			c.mu.Unlock()
			return
		}
	}
	for len(ring) >= c.maxDeltaPerSwarm {
		c.removeDeltaElementLocked(ring[0])
		ring = c.deltaRings[proj.SwarmID]
	}
	ent := &swarmDeltaBaselineEntry{
		swarmID:           proj.SwarmID,
		boardSeq:          proj.BoardSeq,
		invalidationEpoch: invEpoch,
		proj:              proj,
		meta:              meta,
		approxBytes:       approxBytes,
	}
	el := c.deltaLL.PushFront(ent)
	c.deltaRings[proj.SwarmID] = append(c.deltaRings[proj.SwarmID], el)
	c.totalBytes += approxBytes
	c.deltaBytes += approxBytes
	c.deltaCount++
	if c.totalBytes > c.maxBytes {
		c.evictToBudgetLocked(nil)
	}
	c.mu.Unlock()
}

// getUIBaseline returns the cached projected UI snapshot for (swarmID, boardSeq, invEpoch).
func (c *swarmSnapshotCache) getUIBaseline(swarmID string, boardSeq uint64, invEpoch uint64) *uiSwarmSnapshot {
	ent := c.getUIBaselineEntry(swarmID, boardSeq, invEpoch)
	if ent == nil {
		return nil
	}
	return ent.proj
}

func (c *swarmSnapshotCache) getUIBaselineEntry(swarmID string, boardSeq uint64, invEpoch uint64) *swarmDeltaBaselineEntry {
	if c == nil || swarmID == "" {
		return nil
	}
	c.mu.Lock()
	if c.currentEpochLocked(swarmID) != invEpoch {
		c.mu.Unlock()
		return nil
	}
	for _, el := range c.deltaRings[swarmID] {
		ent := el.Value.(*swarmDeltaBaselineEntry)
		if ent.boardSeq == boardSeq && ent.invalidationEpoch == invEpoch {
			c.deltaLL.MoveToFront(el)
			cp := *ent
			c.mu.Unlock()
			return &cp
		}
	}
	c.mu.Unlock()
	return nil
}

// invalidate drops cached entries and delta baselines for swarmID and advances
// its epoch so even cold-cache ETag checks reflect out-of-snapshot mutations.
func (c *swarmSnapshotCache) invalidate(swarmID string) {
	if c == nil || swarmID == "" {
		return
	}
	c.mu.Lock()
	c.hasInvalidations.Store(true)
	if c.swarmEpochs == nil {
		c.swarmEpochs = make(map[string]uint64)
	}
	if _, exists := c.swarmEpochs[swarmID]; !exists && len(c.swarmEpochs) >= maxTrackedInvalidationSwarms {
		c.bumpGlobalEpochLocked()
	} else {
		c.swarmEpochs[swarmID]++
	}
	for el := c.ll.Front(); el != nil; {
		next := el.Next()
		ent := el.Value.(*swarmSnapshotCacheEntry)
		if ent.key.swarmID == swarmID {
			c.removeElementLocked(el)
		}
		el = next
	}
	for _, el := range append([]*list.Element(nil), c.deltaRings[swarmID]...) {
		c.removeDeltaElementLocked(el)
	}
	c.count.Store(int32(c.ll.Len()))
	c.mu.Unlock()
}

// evictSwarmBefore reclaims obsolete board_seq payload entries when a swarm
// advances so a single active 1k-member swarm does not retain stale snapshots.
func (c *swarmSnapshotCache) evictSwarmBefore(swarmID string, boardSeq uint64) {
	if c == nil || swarmID == "" || boardSeq == 0 || c.count.Load() == 0 {
		return
	}
	c.mu.Lock()
	for el := c.ll.Front(); el != nil; {
		next := el.Next()
		ent := el.Value.(*swarmSnapshotCacheEntry)
		if ent.key.swarmID == swarmID && ent.key.boardSeq < boardSeq {
			c.removeElementLocked(el)
		}
		el = next
	}
	c.count.Store(int32(c.ll.Len()))
	c.mu.Unlock()
}

func (c *swarmSnapshotCache) bumpGlobalEpochLocked() {
	var maxLocal uint64
	for _, v := range c.swarmEpochs {
		if v > maxLocal {
			maxLocal = v
		}
	}
	c.globalEpoch += maxLocal + 1
	clear(c.swarmEpochs)
}

func (c *swarmSnapshotCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.hasInvalidations.Store(true)
	c.bumpGlobalEpochLocked()
	c.ll.Init()
	clear(c.entries)
	clear(c.byVariant)
	c.deltaLL.Init()
	clear(c.deltaRings)
	c.totalBytes = 0
	c.deltaBytes = 0
	c.deltaCount = 0
	c.count.Store(0)
	c.mu.Unlock()
}

func (c *swarmSnapshotCache) len() int {
	if c == nil {
		return 0
	}
	return int(c.count.Load())
}

// Compact ?view=ui projection types. Embedding the canonical swarm structs
// preserves every non-omitted field and JSON tag automatically while shallow
// copies and slab allocation avoid mutating the cached *swarm.SwarmSnapshot.

type uiSwarmSnapshot struct {
	swarm.SwarmSnapshot
	PlanPreview               []cogitamus.PlanTask       `json:"plan_preview,omitempty"`
	Members                   map[string]*uiMemberRecord `json:"members"`
	Tasks                     map[string]*uiTaskRecord   `json:"tasks"`
	Accords                   map[string]*uiAccordRecord `json:"accords,omitempty"`
	AttentionTotal            int                        `json:"attention_total,omitempty"`
	SeededBlackboardOmitted   bool                       `json:"seeded_blackboard_omitted,omitempty"`
	ConstitutionalL0Omitted   bool                       `json:"constitutional_l0_omitted,omitempty"`
	SteeringDirectivesOmitted bool                       `json:"steering_directives_omitted,omitempty"`
	OriginHost                string                     `json:"origin_host,omitempty"`
	OriginPeer                string                     `json:"origin_peer,omitempty"`
	OriginHostKind            string                     `json:"origin_host_kind,omitempty"`
	IsLocal                   bool                       `json:"is_local,omitempty"`
	IsRemote                  bool                       `json:"is_remote,omitempty"`
	ReadOnly                  bool                       `json:"read_only,omitempty"`
	HistorySource             string                     `json:"history_source,omitempty"`
	SyncedAt                  string                     `json:"synced_at,omitempty"`
}

type uiMemberRecord struct {
	swarm.MemberRecord
	BriefOmitted         bool   `json:"brief_omitted,omitempty"`
	SubscriptionsOmitted bool   `json:"subscriptions_omitted,omitempty"`
	PinDecisionOmitted   bool   `json:"pin_decision_omitted,omitempty"`
	LastStepSummary      string `json:"last_step_summary,omitempty"`
}

type uiTaskRecord struct {
	swarm.TaskRecord
	Scope           string           `json:"scope,omitempty"`
	Reviews         []uiReviewRecord `json:"reviews,omitempty"`
	OwnedPathsCount int              `json:"owned_paths_count,omitempty"`
	DetailOmitted   bool             `json:"detail_omitted,omitempty"`
}

// uiReviewRecord mirrors swarm.ReviewRecord without assessment,
// challenge_assessment, or attestation (assessment lacks omitempty on the
// canonical type, so an explicit struct omits it cleanly from JSON).
type uiReviewRecord struct {
	Witness           string             `json:"witness"`
	WitnessID         string             `json:"witness_id"`
	AssessmentHash    string             `json:"assessment_hash"`
	ReviewSeverity    nex.ReviewSeverity `json:"review_severity,omitempty"`
	ModelFamily       string             `json:"model_family,omitempty"`
	ChallengeDigest   string             `json:"challenge_digest,omitempty"`
	ReceiptHash       string             `json:"receipt_hash"`
	Timestamp         time.Time          `json:"timestamp"`
	ReviewScore       float64            `json:"review_score,omitempty"`
	ProtocolVersion   int                `json:"protocol_version,omitempty"`
	Dissent           bool               `json:"dissent"`
	AssessmentOmitted bool               `json:"assessment_omitted,omitempty"`
}

// uiAccordBallotRecord omits free-form Rationale text from compact UI views.
type uiAccordBallotRecord struct {
	Voter       string    `json:"voter"`
	Sealed      bool      `json:"sealed"`
	OptionID    string    `json:"option_id,omitempty"`
	Position    string    `json:"position,omitempty"`
	Finalized   bool      `json:"finalized,omitempty"`
	ReceiptHash string    `json:"receipt_hash"`
	Timestamp   time.Time `json:"timestamp"`
}

// uiAccordVetoRecord omits free-form Reason text (which lacks omitempty on
// swarm.AccordVetoRecord) from compact UI views.
type uiAccordVetoRecord struct {
	Voter       string    `json:"voter"`
	OptionID    string    `json:"option_id"`
	EvidenceIDs []string  `json:"evidence_ids,omitempty"`
	ReceiptHash string    `json:"receipt_hash"`
	Timestamp   time.Time `json:"timestamp"`
}

type uiAccordRecord struct {
	swarm.AccordRecord
	Ballots                []uiAccordBallotRecord `json:"ballots,omitempty"`
	Vetoes                 []uiAccordVetoRecord   `json:"vetoes,omitempty"`
	WinningOptionID        string                 `json:"winning_option_id,omitempty"`
	OutcomeHash            string                 `json:"outcome_hash,omitempty"`
	BallotCount            int                    `json:"ballot_count,omitempty"`
	VetoCount              int                    `json:"veto_count,omitempty"`
	ReleasedRationaleCount int                    `json:"released_rationale_count,omitempty"`
	DetailOmitted          bool                   `json:"detail_omitted,omitempty"`
}

type uiSwarmDelta struct {
	Delta           bool           `json:"delta"`
	SwarmID         string         `json:"swarm_id"`
	FromSeq         int64          `json:"from_seq"`
	BoardSeq        int64          `json:"board_seq"`
	UpdatedAt       string         `json:"updated_at,omitempty"`
	Patch           map[string]any `json:"patch,omitempty"`
	TasksUpsert     map[string]any `json:"tasks_upsert,omitempty"`
	TasksDelete     []string       `json:"tasks_delete,omitempty"`
	MembersUpsert   map[string]any `json:"members_upsert,omitempty"`
	MembersDelete   []string       `json:"members_delete,omitempty"`
	AccordsUpsert   map[string]any `json:"accords_upsert,omitempty"`
	AccordsDelete   []string       `json:"accords_delete,omitempty"`
	EffectiveStats  any            `json:"effective_stats,omitempty"`
	ReadyTasks      any            `json:"ready_tasks,omitempty"`
	OrphanHints     any            `json:"orphan_hints,omitempty"`
	BlackboardCount *int           `json:"blackboard_count,omitempty"`
	Outcome         any            `json:"outcome,omitempty"`
	Routing         any            `json:"routing,omitempty"`
}

func estimateUISwarmSnapshotBytes(proj *uiSwarmSnapshot) int64 {
	if proj == nil {
		return 0
	}
	// Lightweight structural estimate so baseline ring accounting stays O(N) without extra marshaling.
	n := int64(512 + len(proj.Title) + len(proj.GoalPurpose) + len(proj.Constraints))
	for _, step := range proj.PlanPreview {
		n += int64(80 + len(step.Name) + len(step.Purpose) + len(step.Acceptance) + 16*len(step.DependsOn))
	}
	n += int64(len(proj.Members)) * 384
	n += int64(len(proj.Tasks)) * 512
	n += int64(len(proj.Accords)) * 384
	n += int64(len(proj.Attention)) * 256
	return n
}

func parseSwarmView(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), swarmViewUI) {
		return swarmViewUI
	}
	return swarmViewFull
}

// truncateUTF8Runes returns s shortened to at most maxRunes UTF-8 runes without
// splitting a multi-byte sequence, plus whether truncation occurred.
func truncateUTF8Runes(s string, maxRunes int) (string, bool) {
	if maxRunes <= 0 {
		return "", s != ""
	}
	if len(s) <= maxRunes {
		return s, false
	}
	runes := 0
	for i := range s {
		if runes == maxRunes {
			return s[:i], true
		}
		runes++
	}
	return s, false
}

// projectSwarmForUI builds a compact read-only view of snap without mutating
// snap or any of its nested maps, slices, or records.
func projectSwarmForUI(snap *swarm.SwarmSnapshot) *uiSwarmSnapshot {
	if snap == nil {
		return nil
	}
	out := &uiSwarmSnapshot{SwarmSnapshot: *snap}
	// A local root may be visible before the first signed revision. Decode
	// the same goal for display only, outside task and readiness state.
	root := snap.Lineage == nil || (snap.Lineage.Depth == 0 && snap.Lineage.ParentSwarmID == "")
	if root && snap.Planner == swarm.PlannerCogitamus && snap.Status == swarm.SwarmStatusActive &&
		!snap.Paused && !snap.Archived && len(snap.Tasks) == 0 && len(snap.TaskOrder) == 0 {
		if plan, err := cogitamus.PlanWithConstraints(snap.GoalPurpose, snap.Constraints); err == nil {
			out.PlanPreview = plan
		}
	}
	// Clear shadowed embedded maps so cached UI baselines never retain heavy raw records.
	out.SwarmSnapshot.Members = nil
	out.SwarmSnapshot.Tasks = nil
	out.SwarmSnapshot.Accords = nil

	if len(snap.SeededBlackboard) > 0 {
		out.SeededBlackboardOmitted = true
	}
	out.SwarmSnapshot.SeededBlackboard = nil
	if snap.ConstitutionalL0 != "" {
		out.ConstitutionalL0Omitted = true
	}
	out.SwarmSnapshot.ConstitutionalL0 = ""
	if len(snap.SteeringDirectives) > 0 {
		out.SteeringDirectivesOmitted = true
	}
	out.SwarmSnapshot.SteeringDirectives = nil

	if snap.Members != nil {
		members := make(map[string]*uiMemberRecord, len(snap.Members))
		slab := make([]uiMemberRecord, len(snap.Members))
		idx := 0
		for k, m := range snap.Members {
			if m == nil {
				members[k] = nil
				continue
			}
			dst := &slab[idx]
			idx++
			dst.MemberRecord = *m
			if dst.Brief != "" {
				dst.Brief = ""
				dst.BriefOmitted = true
			}
			if len(dst.Subscriptions) > maxUIMemberSubscriptions {
				dst.Subscriptions = nil
				dst.SubscriptionsOmitted = true
			}
			if dst.PinDecision != (model.PinDecision{}) {
				dst.PinDecision = model.PinDecision{}
				dst.PinDecisionOmitted = true
			}
			members[k] = dst
		}
		out.Members = members
	}

	if snap.Tasks != nil {
		totalReviews := 0
		for _, t := range snap.Tasks {
			if t != nil {
				totalReviews += len(t.Reviews)
			}
		}
		tasks := make(map[string]*uiTaskRecord, len(snap.Tasks))
		taskSlab := make([]uiTaskRecord, len(snap.Tasks))
		var reviewSlab []uiReviewRecord
		if totalReviews > 0 {
			reviewSlab = make([]uiReviewRecord, totalReviews)
		}
		tIdx, rIdx := 0, 0
		for k, t := range snap.Tasks {
			if t == nil {
				tasks[k] = nil
				continue
			}
			dst := &taskSlab[tIdx]
			tIdx++
			dst.TaskRecord = *t
			dst.TaskRecord.Reviews = nil

			stripped := false
			if dst.Lease != nil {
				dst.Lease = nil
				stripped = true
			}
			if dst.Result != nil {
				dst.Result = nil
				stripped = true
			}
			if dst.ReportAttestation != nil {
				dst.ReportAttestation = nil
				stripped = true
			}
			if len(dst.Artifacts) > 0 {
				stripped = true
			}
			dst.Artifacts = nil
			if len(dst.PhaseDurationsMs) > 0 {
				stripped = true
			}
			dst.PhaseDurationsMs = nil
			if dst.LifecycleReceipt != nil {
				dst.LifecycleReceipt = nil
				stripped = true
			}
			if dst.TaskRecord.Scope != "" {
				dst.TaskRecord.Scope = ""
				dst.Scope = ""
				stripped = true
			}
			if len(dst.ContextRefs) > 0 {
				stripped = true
			}
			dst.ContextRefs = nil
			if len(dst.ReadPaths) > 0 {
				stripped = true
			}
			dst.ReadPaths = nil
			if dst.ResolutionReason != "" {
				dst.ResolutionReason = ""
				stripped = true
			}
			if dst.HoldReason != "" {
				dst.HoldReason = ""
				stripped = true
			}
			if dst.PriorSplitCalibration != "" {
				dst.PriorSplitCalibration = ""
				stripped = true
			}
			if len(dst.SuccessorSpecs) > 0 {
				stripped = true
			}
			dst.SuccessorSpecs = nil
			if len(dst.MissingObligations) > 0 {
				stripped = true
			}
			dst.MissingObligations = nil
			if len(dst.OwnedPaths) > maxUITaskOwnedPaths {
				dst.OwnedPathsCount = len(dst.OwnedPaths)
				dst.OwnedPaths = nil
				stripped = true
			}

			if s, trunc := truncateUTF8Runes(dst.ReportSummary, maxUITaskTextRunes); trunc {
				dst.ReportSummary = s
				stripped = true
			}
			if s, trunc := truncateUTF8Runes(dst.Purpose, maxUITaskTextRunes); trunc {
				dst.Purpose = s
				stripped = true
			}
			if s, trunc := truncateUTF8Runes(dst.AcceptanceCriteria, maxUITaskTextRunes); trunc {
				dst.AcceptanceCriteria = s
				stripped = true
			}

			if n := len(t.Reviews); n > 0 {
				revs := reviewSlab[rIdx : rIdx+n : rIdx+n]
				rIdx += n
				for i := range t.Reviews {
					r := &t.Reviews[i]
					assessOmitted := r.Assessment != "" || r.ChallengeAssessment != ""
					if assessOmitted || r.Attestation != nil {
						stripped = true
					}
					revs[i] = uiReviewRecord{
						Witness:           r.Witness,
						WitnessID:         r.WitnessID,
						AssessmentHash:    r.AssessmentHash,
						ReviewSeverity:    r.ReviewSeverity,
						ModelFamily:       r.ModelFamily,
						ChallengeDigest:   r.ChallengeDigest,
						ReceiptHash:       r.ReceiptHash,
						Timestamp:         r.Timestamp,
						ReviewScore:       r.ReviewScore,
						ProtocolVersion:   r.ProtocolVersion,
						Dissent:           r.Dissent,
						AssessmentOmitted: assessOmitted,
					}
				}
				dst.Reviews = revs
			}

			dst.DetailOmitted = stripped
			tasks[k] = dst
		}
		out.Tasks = tasks
	}

	if snap.Accords != nil {
		totalBallots, totalVetoes := 0, 0
		for _, a := range snap.Accords {
			if a != nil {
				totalBallots += len(a.Ballots)
				totalVetoes += len(a.Vetoes)
			}
		}
		accords := make(map[string]*uiAccordRecord, len(snap.Accords))
		accordSlab := make([]uiAccordRecord, len(snap.Accords))
		var ballotSlab []uiAccordBallotRecord
		if totalBallots > 0 {
			ballotSlab = make([]uiAccordBallotRecord, totalBallots)
		}
		var vetoSlab []uiAccordVetoRecord
		if totalVetoes > 0 {
			vetoSlab = make([]uiAccordVetoRecord, totalVetoes)
		}
		aIdx, bIdx, vIdx := 0, 0, 0
		for k, a := range snap.Accords {
			if a == nil {
				accords[k] = nil
				continue
			}
			dst := &accordSlab[aIdx]
			aIdx++
			dst.AccordRecord = *a
			dst.AccordRecord.Ballots = nil
			dst.AccordRecord.Vetoes = nil

			if a.Outcome != nil && a.Outcome.WinningOptionID != "" {
				dst.WinningOptionID = a.Outcome.WinningOptionID
			} else if a.GateResolution != nil && a.GateResolution.WinningOptionID != "" {
				dst.WinningOptionID = a.GateResolution.WinningOptionID
			}
			if a.GateResolution != nil && a.GateResolution.OutcomeHash != "" {
				dst.OutcomeHash = a.GateResolution.OutcomeHash
			}

			stripped := false
			if dst.Outcome != nil {
				dst.Outcome = nil
				stripped = true
			}
			if dst.GateResolution != nil {
				dst.GateResolution = nil
				stripped = true
			}
			if len(dst.ReleasedRationales) > 0 {
				dst.ReleasedRationaleCount = len(dst.ReleasedRationales)
				stripped = true
			}
			dst.ReleasedRationales = nil
			if len(dst.SuccessorSpecs) > 0 {
				stripped = true
			}
			dst.SuccessorSpecs = nil
			if len(dst.GuardStatuses) > 0 {
				stripped = true
			}
			dst.GuardStatuses = nil
			if len(dst.ActuatedResults) > 0 {
				stripped = true
			}
			dst.ActuatedResults = nil

			if n := len(a.Ballots); n > 0 {
				dst.BallotCount = n
				bs := ballotSlab[bIdx : bIdx+n : bIdx+n]
				bIdx += n
				for i := range a.Ballots {
					b := &a.Ballots[i]
					if b.Rationale != "" {
						stripped = true
					}
					bs[i] = uiAccordBallotRecord{
						Voter:       b.Voter,
						Sealed:      b.Sealed,
						OptionID:    b.OptionID,
						Position:    b.Position,
						Finalized:   b.Finalized,
						ReceiptHash: b.ReceiptHash,
						Timestamp:   b.Timestamp,
					}
				}
				dst.Ballots = bs
			}

			if n := len(a.Vetoes); n > 0 {
				dst.VetoCount = n
				vs := vetoSlab[vIdx : vIdx+n : vIdx+n]
				vIdx += n
				for i := range a.Vetoes {
					v := &a.Vetoes[i]
					if v.Reason != "" {
						stripped = true
					}
					vs[i] = uiAccordVetoRecord{
						Voter:       v.Voter,
						OptionID:    v.OptionID,
						EvidenceIDs: v.EvidenceIDs,
						ReceiptHash: v.ReceiptHash,
						Timestamp:   v.Timestamp,
					}
				}
				dst.Vetoes = vs
			}

			dst.DetailOmitted = stripped
			accords[k] = dst
		}
		out.Accords = accords
	}

	if len(snap.Attention) > maxUIAttentionEntries {
		out.AttentionTotal = len(snap.Attention)
		out.Attention = snap.Attention[len(snap.Attention)-maxUIAttentionEntries:]
	}
	return out
}

func ptrEqual[T comparable](a, b *T) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}

func ptrEqualFunc[T any](a, b *T, eq func(T, T) bool) bool {
	return a == b || (a != nil && b != nil && eq(*a, *b))
}

func ptrJSONEqual[T any](a, b *T) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return jsonValuesEqual(a, b)
}

func sliceFastEqual[T comparable](a, b []T) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0] || slices.Equal(a, b))
}

func sliceFastEqualFunc[T any](a, b []T, eq func(T, T) bool) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0] || slices.EqualFunc(a, b, eq))
}

func sliceJSONEqual[T any](a, b []T) bool {
	if len(a) != len(b) {
		return false
	}
	return len(a) == 0 || &a[0] == &b[0] || jsonValuesEqual(a, b)
}

func jsonValuesEqual(a, b any) bool {
	ab, aerr := json.Marshal(a)
	bb, berr := json.Marshal(b)
	return aerr == nil && berr == nil && bytes.Equal(ab, bb)
}

func timePtrEqual(a, b *time.Time) bool {
	return a == b || (a != nil && b != nil && a.Equal(*b))
}

func effectiveTaskStatsEqual(a, b swarm.EffectiveTaskStats) bool {
	return a.TotalTasks == b.TotalTasks && a.EffectiveTotal == b.EffectiveTotal &&
		a.Accepted == b.Accepted && a.Active == b.Active && a.Pending == b.Pending &&
		a.Held == b.Held && a.Blocked == b.Blocked && a.Failed == b.Failed &&
		a.Skipped == b.Skipped && a.IssueCount == b.IssueCount &&
		sliceFastEqual(a.TaskBuckets, b.TaskBuckets) && maps.Equal(a.AllTaskBuckets, b.AllTaskBuckets)
}

func orphanHintsEqual(a, b []swarm.OrphanTaskHint) bool {
	return sliceFastEqualFunc(a, b, func(x, y swarm.OrphanTaskHint) bool {
		return x.TaskName == y.TaskName && x.Status == y.Status &&
			sliceFastEqual(x.CoveredByTasks, y.CoveredByTasks) && sliceFastEqual(x.CoveredPaths, y.CoveredPaths)
	})
}

func uiMemberRecordsEqual(a, b *uiMemberRecord) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.State != b.State || a.LastStepSummary != b.LastStepSummary || !a.LastActiveAt.Equal(b.LastActiveAt) || a.LastReadSeq != b.LastReadSeq ||
		a.PostCount != b.PostCount || a.RelevantBoardSeq != b.RelevantBoardSeq || a.HasLeasedTask != b.HasLeasedTask ||
		a.PendingWakeSeq != b.PendingWakeSeq || a.LastWokenSeq != b.LastWokenSeq || a.LastSeenPromptSeq != b.LastSeenPromptSeq ||
		a.TasksCompleted != b.TasksCompleted || a.ReviewsCompleted != b.ReviewsCompleted ||
		a.BriefOmitted != b.BriefOmitted || a.SubscriptionsOmitted != b.SubscriptionsOmitted || a.PinDecisionOmitted != b.PinDecisionOmitted {
		return false
	}
	return a.Name == b.Name && a.Role == b.Role && a.Agent == b.Agent && a.QuotaClass == b.QuotaClass &&
		a.ConversationID == b.ConversationID && a.ForkSourceConvID == b.ForkSourceConvID && a.ForkRootConvID == b.ForkRootConvID &&
		a.PublicID == b.PublicID && a.ModelRequested == b.ModelRequested && a.PinDecision == b.PinDecision &&
		a.ModelEnum == b.ModelEnum && a.ModelLabel == b.ModelLabel && a.ModelFamily == b.ModelFamily &&
		a.ProviderFamily == b.ProviderFamily && a.CostTier == b.CostTier && a.BucketID == b.BucketID &&
		a.OriginalModel == b.OriginalModel && a.AnnealingMode == b.AnnealingMode && a.InitialModel == b.InitialModel &&
		a.AnnealedFrom == b.AnnealedFrom && a.Transport == b.Transport && a.ActualTransport == b.ActualTransport &&
		a.HostKind == b.HostKind && a.PreferredHostKind == b.PreferredHostKind && a.ComlinkPeer == b.ComlinkPeer &&
		a.ComlinkCallID == b.ComlinkCallID && a.ExecTokenID == b.ExecTokenID && a.PermissionPolicy == b.PermissionPolicy &&
		a.WorkspaceMode == b.WorkspaceMode && a.WakeMode == b.WakeMode && a.Brief == b.Brief && a.TaskPrefix == b.TaskPrefix &&
		a.AnnealBlockedGen == b.AnnealBlockedGen && a.ExecTokenGeneration == b.ExecTokenGeneration &&
		a.HorizontalSwitches == b.HorizontalSwitches && a.EscalationRung == b.EscalationRung &&
		a.AnnealStep == b.AnnealStep && a.TaperSwitches == b.TaperSwitches &&
		a.QuestionsAnswered == b.QuestionsAnswered && a.PermissionsSolved == b.PermissionsSolved &&
		a.FallbackFrom3P == b.FallbackFrom3P && a.TransportFallback == b.TransportFallback &&
		a.AllowSpillover == b.AllowSpillover && a.ContractPosted == b.ContractPosted &&
		a.StepAnnealEligible == b.StepAnnealEligible && a.ExplicitModelPin == b.ExplicitModelPin &&
		a.WaitingExplicit == b.WaitingExplicit && a.StartParked == b.StartParked &&
		a.KickoffDelivered == b.KickoffDelivered && a.Inherited == b.Inherited &&
		a.NeedsRotation == b.NeedsRotation && a.LastTaskReadOnly == b.LastTaskReadOnly &&
		a.LastModelSwitchAt.Equal(b.LastModelSwitchAt) && a.CreatedAt.Equal(b.CreatedAt) &&
		timePtrEqual(a.ExecTokenExpiresAt, b.ExecTokenExpiresAt) && ptrEqual(a.Worktree, b.Worktree) &&
		sliceFastEqual(a.Permissions, b.Permissions) && sliceFastEqual(a.CapabilityTags, b.CapabilityTags) &&
		sliceFastEqual(a.Subscriptions, b.Subscriptions)
}

func uiTaskRecordsEqual(a, b *uiTaskRecord) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if !a.UpdatedAt.Equal(b.UpdatedAt) || a.Status != b.Status || a.Generation != b.Generation ||
		a.Assignee != b.Assignee || a.Outcome != b.Outcome || a.ReportHash != b.ReportHash ||
		a.ReportOutcome != b.ReportOutcome || a.ResultHash != b.ResultHash || a.ProtocolHead != b.ProtocolHead ||
		a.DetailOmitted != b.DetailOmitted || a.OwnedPathsCount != b.OwnedPathsCount || a.Scope != b.Scope ||
		len(a.Reviews) != len(b.Reviews) {
		return false
	}
	return a.ModelGuide == b.ModelGuide && a.ClaimModelSHA256 == b.ClaimModelSHA256 && a.Name == b.Name &&
		a.Purpose == b.Purpose && a.AcceptanceCriteria == b.AcceptanceCriteria &&
		a.ReproductionSHA256 == b.ReproductionSHA256 && a.AggregationSHA256 == b.AggregationSHA256 &&
		a.CounterexampleSHA256 == b.CounterexampleSHA256 && a.TaskRecord.Scope == b.TaskRecord.Scope &&
		a.CostTier == b.CostTier && a.RequiredAgent == b.RequiredAgent && a.DelegatedChildSwarmID == b.DelegatedChildSwarmID &&
		a.DissentPolicy == b.DissentPolicy && a.TaskID == b.TaskID && a.ProtocolID == b.ProtocolID &&
		a.ReportSummary == b.ReportSummary && a.PriorSplitCalibration == b.PriorSplitCalibration &&
		a.ResolutionOutcome == b.ResolutionOutcome && a.ResolutionDisposition == b.ResolutionDisposition &&
		a.ResolutionReason == b.ResolutionReason && a.StreamingRootDigest == b.StreamingRootDigest &&
		a.SpeculativeGroup == b.SpeculativeGroup && a.SpeculativeAttemptID == b.SpeculativeAttemptID &&
		a.CausalStageID == b.CausalStageID && a.SupersededFrom == b.SupersededFrom &&
		a.BypassedByTask == b.BypassedByTask && a.BypassedByGate == b.BypassedByGate &&
		a.HoldReason == b.HoldReason && a.PreHoldStatus == b.PreHoldStatus &&
		a.AttemptHeight == b.AttemptHeight && a.WorkByHeight == b.WorkByHeight && a.ReturnByHeight == b.ReturnByHeight &&
		a.PriorSplitGeneration == b.PriorSplitGeneration && a.EpochHeight == b.EpochHeight &&
		a.ChallengeCount == b.ChallengeCount && a.InfraRetryCount == b.InfraRetryCount &&
		a.CodeReworkCount == b.CodeReworkCount && a.ProtocolVersion == b.ProtocolVersion &&
		a.StreamingChunks == b.StreamingChunks && a.SpecRevision == b.SpecRevision &&
		a.GraphDifficultyPrior == b.GraphDifficultyPrior && a.HeavyCompute == b.HeavyCompute &&
		a.ReadOnly == b.ReadOnly && a.DissentPolicyExplicit == b.DissentPolicyExplicit &&
		a.PlanRegistered == b.PlanRegistered && a.SpeculativeWinner == b.SpeculativeWinner &&
		a.WitnessWakeSkipped == b.WitnessWakeSkipped && a.FinalReheatGranted == b.FinalReheatGranted &&
		a.ReportModelStable == b.ReportModelStable && a.CreatedAt.Equal(b.CreatedAt) &&
		timePtrEqual(a.ReportedAt, b.ReportedAt) && timePtrEqual(a.ClaimedAt, b.ClaimedAt) &&
		timePtrEqual(a.FirstReadyAt, b.FirstReadyAt) && timePtrEqual(a.PhaseEnteredAt, b.PhaseEnteredAt) &&
		sliceFastEqual(a.CapabilityTags, b.CapabilityTags) && sliceFastEqual(a.OwnedPaths, b.OwnedPaths) &&
		sliceFastEqual(a.ReadPaths, b.ReadPaths) && sliceFastEqual(a.ChildSwarmIDs, b.ChildSwarmIDs) &&
		sliceFastEqual(a.ChildRollupDigests, b.ChildRollupDigests) && sliceFastEqual(a.Outputs, b.Outputs) &&
		sliceFastEqual(a.FailureOutputs, b.FailureOutputs) && sliceFastEqual(a.PendingDeps, b.PendingDeps) &&
		sliceJSONEqual(a.PinnedDeps, b.PinnedDeps) && sliceFastEqual(a.ContextRefs, b.ContextRefs) &&
		sliceFastEqual(a.GateDeps, b.GateDeps) && sliceFastEqual(a.RequiredWitnesses, b.RequiredWitnesses) &&
		sliceFastEqual(a.PriorSplitApprovers, b.PriorSplitApprovers) && sliceFastEqual(a.SuccessorSpecs, b.SuccessorSpecs) &&
		sliceFastEqual(a.MissingObligations, b.MissingObligations) && sliceFastEqual(a.SupersededBy, b.SupersededBy) &&
		sliceFastEqual(a.PriorTaskIDs, b.PriorTaskIDs) &&
		ptrEqualFunc(a.PendingReclaim, b.PendingReclaim, func(x, y model.PendingReclaimSpec) bool {
			return x.Caller == y.Caller && x.Assignee == y.Assignee && x.Reason == y.Reason &&
				x.QueuedAt.Equal(y.QueuedAt) && sliceFastEqual(x.Witnesses, y.Witnesses)
		}) &&
		sliceFastEqualFunc(a.Reviews, b.Reviews, func(x, y uiReviewRecord) bool {
			return x.Witness == y.Witness && x.WitnessID == y.WitnessID && x.AssessmentHash == y.AssessmentHash &&
				x.ReviewSeverity == y.ReviewSeverity && x.ModelFamily == y.ModelFamily &&
				x.ChallengeDigest == y.ChallengeDigest && x.ReceiptHash == y.ReceiptHash &&
				x.Timestamp.Equal(y.Timestamp) && x.ReviewScore == y.ReviewScore &&
				x.ProtocolVersion == y.ProtocolVersion && x.Dissent == y.Dissent &&
				x.AssessmentOmitted == y.AssessmentOmitted
		}) &&
		maps.Equal(a.PhaseDurationsMs, b.PhaseDurationsMs) &&
		(len(a.Artifacts) == 0 && len(b.Artifacts) == 0 || (len(a.Artifacts) == len(b.Artifacts) && jsonValuesEqual(a.Artifacts, b.Artifacts))) &&
		sliceJSONEqual(a.TaskRecord.Reviews, b.TaskRecord.Reviews) &&
		ptrJSONEqual(a.Lease, b.Lease) && ptrJSONEqual(a.ReportAttestation, b.ReportAttestation) &&
		ptrJSONEqual(a.Result, b.Result) && ptrJSONEqual(a.LifecycleReceipt, b.LifecycleReceipt)
}

func uiAccordRecordsEqual(a, b *uiAccordRecord) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if !a.UpdatedAt.Equal(b.UpdatedAt) || a.Phase != b.Phase || a.Head != b.Head || a.Height != b.Height ||
		a.BallotCount != b.BallotCount || a.VetoCount != b.VetoCount || a.WinningOptionID != b.WinningOptionID ||
		a.OutcomeHash != b.OutcomeHash || a.ReleasedRationaleCount != b.ReleasedRationaleCount ||
		a.DetailOmitted != b.DetailOmitted {
		return false
	}
	return a.GateID == b.GateID && a.AccordID == b.AccordID && a.Purpose == b.Purpose && a.Domain == b.Domain &&
		a.Privacy == b.Privacy && a.BallotMode == b.BallotMode && a.PolicyHash == b.PolicyHash &&
		a.PromotedFromGateID == b.PromotedFromGateID && a.PromotedFromAccordID == b.PromotedFromAccordID &&
		a.PromotedFromHead == b.PromotedFromHead && a.PromotedFromOutcomeHash == b.PromotedFromOutcomeHash &&
		a.RationaleReleaseSuppressedReason == b.RationaleReleaseSuppressedReason &&
		a.ConsensusMode == b.ConsensusMode && a.FreezePhase == b.FreezePhase &&
		a.FreezeCommitmentDigest == b.FreezeCommitmentDigest && a.EpochHead == b.EpochHead &&
		a.FallbackWinner == b.FallbackWinner && a.FallbackReason == b.FallbackReason &&
		a.ProposalByHeight == b.ProposalByHeight && a.VoteByHeight == b.VoteByHeight &&
		a.ResolveByHeight == b.ResolveByHeight && a.EpochHeight == b.EpochHeight &&
		a.TamperedRationales == b.TamperedRationales && a.ProtocolVersion == b.ProtocolVersion &&
		a.ThresholdT == b.ThresholdT && a.ThresholdN == b.ThresholdN && a.MinProposals == b.MinProposals &&
		a.AllowProposals == b.AllowProposals && a.AllowVeto == b.AllowVeto && a.AutoResolve == b.AutoResolve &&
		a.RevealRationaleAuthors == b.RevealRationaleAuthors && a.AutoActuateBinding == b.AutoActuateBinding &&
		a.AllowSuccessors == b.AllowSuccessors && a.SealedProofOK == b.SealedProofOK &&
		a.CreatedAt.Equal(b.CreatedAt) &&
		ptrEqualFunc(a.ProposalPolicy, b.ProposalPolicy, func(x, y model.AccordProposalPolicy) bool {
			return x.RequireClose == y.RequireClose && x.MinProposals == y.MinProposals &&
				x.Deadline.Equal(y.Deadline) && x.GenesisOptions == y.GenesisOptions && x.Closed == y.Closed &&
				x.FreezePhase == y.FreezePhase && x.FreezeCommitmentDigest == y.FreezeCommitmentDigest &&
				x.ThresholdT == y.ThresholdT && x.ThresholdN == y.ThresholdN
		}) &&
		sliceFastEqual(a.SubcommitteeMembers, b.SubcommitteeMembers) && sliceFastEqual(a.DeriveFromTasks, b.DeriveFromTasks) &&
		sliceFastEqual(a.Voters, b.Voters) && sliceFastEqual(a.EvidenceTasks, b.EvidenceTasks) &&
		sliceFastEqual(a.EvidenceProtocols, b.EvidenceProtocols) && sliceJSONEqual(a.MandatoryRoles, b.MandatoryRoles) &&
		maps.Equal(a.Weights, b.Weights) && maps.Equal(a.FinalizedVoters, b.FinalizedVoters) &&
		maps.EqualFunc(a.VoterRoles, b.VoterRoles, sliceFastEqual[string]) &&
		sliceFastEqualFunc(a.Options, b.Options, func(x, y model.AccordOptionSpec) bool {
			return x.ID == y.ID && x.Title == y.Title && x.Disposition == y.Disposition &&
				x.RequireAccepted == y.RequireAccepted && x.RequireNoWitnessDissent == y.RequireNoWitnessDissent &&
				sliceFastEqual(x.RequireEvidenceTasks, y.RequireEvidenceTasks) &&
				sliceFastEqual(x.ExtraMandatoryRoles, y.ExtraMandatoryRoles)
		}) &&
		sliceFastEqualFunc(a.Ballots, b.Ballots, func(x, y uiAccordBallotRecord) bool {
			return x.Voter == y.Voter && x.Sealed == y.Sealed && x.OptionID == y.OptionID &&
				x.Position == y.Position && x.Finalized == y.Finalized &&
				x.ReceiptHash == y.ReceiptHash && x.Timestamp.Equal(y.Timestamp)
		}) &&
		sliceFastEqualFunc(a.Vetoes, b.Vetoes, func(x, y uiAccordVetoRecord) bool {
			return x.Voter == y.Voter && x.OptionID == y.OptionID && x.ReceiptHash == y.ReceiptHash &&
				x.Timestamp.Equal(y.Timestamp) && sliceFastEqual(x.EvidenceIDs, y.EvidenceIDs)
		}) &&
		sliceFastEqual(a.ReleasedRationales, b.ReleasedRationales) &&
		sliceJSONEqual(a.SuccessorSpecs, b.SuccessorSpecs) && sliceJSONEqual(a.GuardStatuses, b.GuardStatuses) &&
		sliceJSONEqual(a.ActuatedResults, b.ActuatedResults) && sliceJSONEqual(a.AccordRecord.Ballots, b.AccordRecord.Ballots) &&
		sliceJSONEqual(a.AccordRecord.Vetoes, b.AccordRecord.Vetoes) &&
		ptrJSONEqual(a.Outcome, b.Outcome) && ptrJSONEqual(a.GateResolution, b.GateResolution)
}

func attentionEventEqual(a, b model.AttentionEvent) bool {
	return a.ID == b.ID && a.Pending == b.Pending && a.Revision == b.Revision && a.DecisionState == b.DecisionState &&
		a.Timestamp.Equal(b.Timestamp) && a.RequestDigest == b.RequestDigest && a.DecisionDigest == b.DecisionDigest &&
		a.MemberName == b.MemberName && a.ConversationID == b.ConversationID && a.TaskName == b.TaskName &&
		a.GateID == b.GateID && a.Kind == b.Kind && a.Summary == b.Summary && a.Detail == b.Detail &&
		a.TrajectoryID == b.TrajectoryID && a.StepIndex == b.StepIndex &&
		sliceFastEqualFunc(a.Questions, b.Questions, func(x, y lsclient.AskQuestionEntry) bool {
			return x.Question == y.Question && x.IsMultiSelect == y.IsMultiSelect &&
				x.WriteInResponse == y.WriteInResponse && x.Skipped == y.Skipped &&
				sliceFastEqual(x.Options, y.Options) && sliceFastEqual(x.SelectedOptionIDs, y.SelectedOptionIDs)
		})
}

func runtimeMetricsEqual(a, b *model.SwarmRuntimeMetrics) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.PeakConcurrentWorking == b.PeakConcurrentWorking && a.PeakConcurrentWaiting == b.PeakConcurrentWaiting &&
		a.PeakTotalMembers == b.PeakTotalMembers && a.WorkingMemberMs == b.WorkingMemberMs &&
		a.WaitingMemberMs == b.WaitingMemberMs && timePtrEqual(a.LastSampleAt, b.LastSampleAt)
}

func swarmLineageEqual(a, b *model.SwarmLineage) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.RootSwarmID == b.RootSwarmID && a.ParentSwarmID == b.ParentSwarmID && a.ParentTaskName == b.ParentTaskName &&
		a.ParentTaskID == b.ParentTaskID && a.ParentGeneration == b.ParentGeneration && a.ParentMember == b.ParentMember &&
		a.ParentCoordinatorID == b.ParentCoordinatorID && a.ParentCoordConvID == b.ParentCoordConvID &&
		a.VerifierPoolSwarmID == b.VerifierPoolSwarmID && a.Depth == b.Depth &&
		a.DelegationGrantHash == b.DelegationGrantHash && a.RemoteParentPeer == b.RemoteParentPeer &&
		a.LastActivityAt.Equal(b.LastActivityAt) && sliceFastEqual(a.AncestorTasks, b.AncestorTasks) &&
		sliceFastEqual(a.AncestorWitnessIDs, b.AncestorWitnessIDs) && sliceFastEqual(a.PathEnvelope, b.PathEnvelope) &&
		sliceFastEqual(a.LineageConvIDs, b.LineageConvIDs) && sliceFastEqual(a.ChildSwarmIDs, b.ChildSwarmIDs) &&
		ptrJSONEqual(a.ParentLease, b.ParentLease) && ptrJSONEqual(a.SubLeaseEnvelope, b.SubLeaseEnvelope) &&
		ptrJSONEqual(a.DelegationGrant, b.DelegationGrant) && sliceJSONEqual(a.GrantChain, b.GrantChain)
}

func diffUIRecordMap[T any](prev, cur map[string]*T, eq func(a, b *T) bool) (map[string]any, []string) {
	var upsert map[string]any
	for k, curVal := range cur {
		prevVal, existed := prev[k]
		if !existed || !eq(prevVal, curVal) {
			if upsert == nil {
				upsert = make(map[string]any)
			}
			upsert[k] = curVal
		}
	}
	var deleted []string
	for k := range prev {
		if _, exists := cur[k]; !exists {
			deleted = append(deleted, k)
		}
	}
	if len(deleted) > 1 {
		sort.Strings(deleted)
	}
	return upsert, deleted
}

func diffFieldIf(patch *map[string]any, key string, changed bool, cur any) {
	if changed {
		if *patch == nil {
			*patch = make(map[string]any)
		}
		(*patch)[key] = cur
	}
}

func diffScalarField[T comparable](patch *map[string]any, key string, prev, cur T) {
	diffFieldIf(patch, key, prev != cur, cur)
}

// buildSwarmUIDelta computes a compact JSON delta from a cached projected UI
// baseline prev to the current projected UI snapshot cur. Returns (nil, false)
// when prev/cur are incompatible so callers fall back cleanly to a full response.
func buildSwarmUIDelta(prev, cur *uiSwarmSnapshot) (*uiSwarmDelta, bool) {
	if prev == nil || cur == nil || cur.SwarmID == "" || cur.SwarmID != prev.SwarmID || cur.BoardSeq < prev.BoardSeq {
		return nil, false
	}
	delta := &uiSwarmDelta{
		Delta:    true,
		SwarmID:  cur.SwarmID,
		FromSeq:  int64(prev.BoardSeq),
		BoardSeq: int64(cur.BoardSeq),
	}
	if !cur.UpdatedAt.IsZero() {
		delta.UpdatedAt = cur.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}

	var patch map[string]any
	diffScalarField(&patch, "title", prev.Title, cur.Title)
	diffScalarField(&patch, "goal_purpose", prev.GoalPurpose, cur.GoalPurpose)
	diffScalarField(&patch, "constraints", prev.Constraints, cur.Constraints)
	diffScalarField(&patch, "planner", prev.Planner, cur.Planner)
	diffFieldIf(&patch, "plan_preview", !sliceJSONEqual(prev.PlanPreview, cur.PlanPreview), cur.PlanPreview)
	diffScalarField(&patch, "status", prev.Status, cur.Status)
	diffScalarField(&patch, "permission_policy", prev.PermissionPolicy, cur.PermissionPolicy)
	diffScalarField(&patch, "placement_policy", prev.PlacementPolicy, cur.PlacementPolicy)
	diffScalarField(&patch, "annealing_mode", prev.AnnealingMode, cur.AnnealingMode)
	diffScalarField(&patch, "default_witness_strategy", prev.DefaultWitnessStrategy, cur.DefaultWitnessStrategy)
	diffScalarField(&patch, "path_lease_mode", prev.PathLeaseMode, cur.PathLeaseMode)
	diffScalarField(&patch, "constitutional_l0_hash", prev.ConstitutionalL0Hash, cur.ConstitutionalL0Hash)
	diffScalarField(&patch, "prune_reason", prev.PruneReason, cur.PruneReason)
	diffScalarField(&patch, "prune_disposition", prev.PruneDisposition, cur.PruneDisposition)
	diffScalarField(&patch, "coordinator_conversation_id", prev.CoordinatorConvID, cur.CoordinatorConvID)
	diffScalarField(&patch, "supervisor_conversation_id", prev.SupervisorConvID, cur.SupervisorConvID)
	diffScalarField(&patch, "nexum_goal_id", prev.NexumGoalID, cur.NexumGoalID)
	diffScalarField(&patch, "nexum_plan_head", prev.NexumPlanHead, cur.NexumPlanHead)
	diffScalarField(&patch, "goal_store_mode", prev.GoalStoreMode, cur.GoalStoreMode)
	diffScalarField(&patch, "consensus_mode", prev.ConsensusMode, cur.ConsensusMode)
	diffScalarField(&patch, "epoch_head", prev.EpochHead, cur.EpochHead)
	diffScalarField(&patch, "state_root", prev.StateRoot, cur.StateRoot)
	diffScalarField(&patch, "steering_epoch", prev.SteeringEpoch, cur.SteeringEpoch)
	diffScalarField(&patch, "height", prev.Height, cur.Height)
	diffScalarField(&patch, "epoch_height", prev.EpochHeight, cur.EpochHeight)
	diffScalarField(&patch, "max_auto_rework", prev.MaxAutoRework, cur.MaxAutoRework)
	diffScalarField(&patch, "infra_retry_budget", prev.InfraRetryBudget, cur.InfraRetryBudget)
	diffScalarField(&patch, "wtu_offload_ctx_tokens", prev.WTUOffloadCtxTokens, cur.WTUOffloadCtxTokens)
	diffScalarField(&patch, "default_witness_count", prev.DefaultWitnessCount, cur.DefaultWitnessCount)
	diffScalarField(&patch, "allow_prefix_steal_after_sec", prev.AllowPrefixStealAfterSec, cur.AllowPrefixStealAfterSec)
	diffScalarField(&patch, "protocol_version", prev.ProtocolVersion, cur.ProtocolVersion)
	diffScalarField(&patch, "threshold_t", prev.ThresholdT, cur.ThresholdT)
	diffScalarField(&patch, "threshold_n", prev.ThresholdN, cur.ThresholdN)
	diffScalarField(&patch, "auto_settle", prev.AutoSettle, cur.AutoSettle)
	diffScalarField(&patch, "auto_dispatch", prev.AutoDispatch, cur.AutoDispatch)
	diffScalarField(&patch, "auto_escalate", prev.AutoEscalate, cur.AutoEscalate)
	diffScalarField(&patch, "auto_depth_decay", prev.AutoDepthDecay, cur.AutoDepthDecay)
	diffScalarField(&patch, "require_strict_cross_family", prev.RequireStrictCrossFamily, cur.RequireStrictCrossFamily)
	diffScalarField(&patch, "guided_review", prev.GuidedReview, cur.GuidedReview)
	diffScalarField(&patch, "archived", prev.Archived, cur.Archived)
	diffScalarField(&patch, "paused", prev.Paused, cur.Paused)
	diffScalarField(&patch, "attention_total", prev.AttentionTotal, cur.AttentionTotal)
	diffScalarField(&patch, "seeded_blackboard_omitted", prev.SeededBlackboardOmitted, cur.SeededBlackboardOmitted)
	diffScalarField(&patch, "constitutional_l0_omitted", prev.ConstitutionalL0Omitted, cur.ConstitutionalL0Omitted)
	diffScalarField(&patch, "steering_directives_omitted", prev.SteeringDirectivesOmitted, cur.SteeringDirectivesOmitted)

	diffFieldIf(&patch, "task_order", !sliceFastEqual(prev.TaskOrder, cur.TaskOrder), cur.TaskOrder)
	diffFieldIf(&patch, "accord_order", !sliceFastEqual(prev.AccordOrder, cur.AccordOrder), cur.AccordOrder)
	diffFieldIf(&patch, "attention", !sliceFastEqualFunc(prev.Attention, cur.Attention, attentionEventEqual), cur.Attention)
	diffFieldIf(&patch, "lineage", !swarmLineageEqual(prev.Lineage, cur.Lineage), cur.Lineage)
	diffFieldIf(&patch, "recursion", !ptrEqual(prev.Recursion, cur.Recursion), cur.Recursion)
	diffFieldIf(&patch, "budget", !ptrEqual(prev.Budget, cur.Budget), cur.Budget)
	diffFieldIf(&patch, "auto_pause_policy", !ptrEqual(prev.AutoPausePolicy, cur.AutoPausePolicy), cur.AutoPausePolicy)
	diffFieldIf(&patch, "dynamic_model_policy", !ptrEqual(prev.DynamicModelPolicy, cur.DynamicModelPolicy), cur.DynamicModelPolicy)
	diffFieldIf(&patch, "runtime_metrics", !runtimeMetricsEqual(prev.RuntimeMetrics, cur.RuntimeMetrics), cur.RuntimeMetrics)
	diffFieldIf(&patch, "workspace_uris", !sliceFastEqual(prev.WorkspaceURIs, cur.WorkspaceURIs), cur.WorkspaceURIs)
	diffFieldIf(&patch, "delivery_targets", !sliceFastEqual(prev.DeliveryTargets, cur.DeliveryTargets), cur.DeliveryTargets)
	diffFieldIf(&patch, "escalation_ladder", !sliceFastEqual(prev.EscalationLadder, cur.EscalationLadder), cur.EscalationLadder)
	diffFieldIf(&patch, "pruned_at", !timePtrEqual(prev.PrunedAt, cur.PrunedAt), cur.PrunedAt)
	diffFieldIf(&patch, "created_at", !prev.CreatedAt.Equal(cur.CreatedAt), cur.CreatedAt)

	delta.Patch = patch
	delta.TasksUpsert, delta.TasksDelete = diffUIRecordMap(prev.Tasks, cur.Tasks, uiTaskRecordsEqual)
	delta.MembersUpsert, delta.MembersDelete = diffUIRecordMap(prev.Members, cur.Members, uiMemberRecordsEqual)
	delta.AccordsUpsert, delta.AccordsDelete = diffUIRecordMap(prev.Accords, cur.Accords, uiAccordRecordsEqual)
	return delta, true
}

func makeSwarmDeltaBaselineMeta(operator bool, stats swarm.EffectiveTaskStats, ready []string, orphans []swarm.OrphanTaskHint, resp map[string]any) swarmDeltaBaselineMeta {
	bm := swarmDeltaBaselineMeta{
		hasMeta:        true,
		operator:       operator,
		effectiveStats: stats,
		readyTasks:     ready,
		orphanHints:    orphans,
	}
	if out, has := resp["outcome"]; has && out != nil {
		// Compare outcome semantically without ViewRevision/ViewToken, which
		// increment on every board_seq tick even when no outcome fact changed.
		sigVal := out
		if o, ok := out.(swarm.Outcome); ok {
			o.ViewRevision = 0
			o.ViewToken = ""
			sigVal = o
		}
		if b, err := json.Marshal(sigVal); err == nil {
			bm.hasOutcome = true
			bm.outcomeSig = sha256.Sum256(b)
		}
	}
	if routing, has := resp["routing"]; has {
		bm.hasRouting = true
		if routing != nil {
			if b, err := json.Marshal(routing); err == nil {
				bm.routingNonNil = true
				bm.routingSig = sha256.Sum256(b)
			}
		}
	}
	return bm
}

func cacheUIBaselineFromResponse(cache *swarmSnapshotCache, response map[string]any, operator bool, invEpoch uint64, rawLen int64) {
	if proj, ok := response["swarm"].(*uiSwarmSnapshot); ok && proj != nil {
		stats, _ := response["effective_stats"].(swarm.EffectiveTaskStats)
		ready, _ := response["ready_tasks"].([]string)
		orphans, _ := response["orphan_hints"].([]swarm.OrphanTaskHint)
		cache.putUIBaselineWithMeta(proj, makeSwarmDeltaBaselineMeta(operator, stats, ready, orphans, response), invEpoch, rawLen)
	}
}

func computeSwarmReadinessAndOrphans(m *swarm.Manager, snap *swarm.SwarmSnapshot) ([]string, swarm.EffectiveTaskStats, []swarm.OrphanTaskHint) {
	var ready []string
	switch {
	case snap.Paused:
		ready = []string{}
	case hasNonTerminalOrUnheldTask(snap):
		ready, _ = m.ReadyTasks(snap.SwarmID)
	}
	stats := swarm.ComputeEffectiveTaskStats(snap)
	orphans := []swarm.OrphanTaskHint{}
	if mayHaveOrphanTaskHints(snap) {
		orphans = nonNilSlice(swarm.DetectOrphanTaskHints(snap))
	}
	return ready, stats, orphans
}

func buildSwarmUIDeltaEnvelope(m *swarm.Manager, snap *swarm.SwarmSnapshot, prev *swarmDeltaBaselineEntry, r *http.Request, operator bool, bbCount int) (*uiSwarmDelta, *uiSwarmSnapshot, swarmDeltaBaselineMeta, bool) {
	return buildSwarmUIDeltaEnvelopeWithAnnotate(m, snap, prev, r, operator, bbCount, nil)
}

func buildSwarmUIDeltaEnvelopeWithAnnotate(m *swarm.Manager, snap *swarm.SwarmSnapshot, prev *swarmDeltaBaselineEntry, r *http.Request, operator bool, bbCount int, annotate func(*uiSwarmSnapshot)) (*uiSwarmDelta, *uiSwarmSnapshot, swarmDeltaBaselineMeta, bool) {
	if snap == nil || prev == nil {
		return nil, nil, swarmDeltaBaselineMeta{}, false
	}
	cur := projectSwarmForUI(snap)
	if annotate != nil {
		annotate(cur)
	}
	delta, ok := buildSwarmUIDelta(prev.proj, cur)
	if !ok {
		return nil, cur, swarmDeltaBaselineMeta{}, false
	}
	ready, stats, orphans := computeSwarmReadinessAndOrphans(m, snap)
	meta := swarmOutcomeResponseWithStats(m, snap, stats, r)
	curMeta := makeSwarmDeltaBaselineMeta(operator, stats, ready, orphans, meta)
	canDiff := prev.meta.hasMeta && prev.meta.operator == operator

	if !canDiff || !effectiveTaskStatsEqual(prev.meta.effectiveStats, curMeta.effectiveStats) {
		delta.EffectiveStats = stats
	}
	if !canDiff || !sliceFastEqual(prev.meta.readyTasks, curMeta.readyTasks) {
		if len(ready) == 0 {
			delta.ReadyTasks = emptyJSONArray
		} else {
			delta.ReadyTasks = ready
		}
	}
	if !canDiff || !orphanHintsEqual(prev.meta.orphanHints, curMeta.orphanHints) {
		if len(orphans) == 0 {
			delta.OrphanHints = emptyJSONArray
		} else {
			delta.OrphanHints = orphans
		}
	}
	bb := bbCount
	delta.BlackboardCount = &bb
	if !canDiff {
		if curMeta.hasOutcome {
			delta.Outcome = meta["outcome"]
		}
		if curMeta.hasRouting && curMeta.routingNonNil {
			delta.Routing = meta["routing"]
		}
	} else {
		if prev.meta.hasOutcome != curMeta.hasOutcome || prev.meta.outcomeSig != curMeta.outcomeSig ||
			prev.proj.NexumPlanHead != cur.NexumPlanHead || prev.proj.PermissionPolicy != cur.PermissionPolicy || prev.proj.SteeringEpoch != cur.SteeringEpoch {
			if curMeta.hasOutcome {
				delta.Outcome = meta["outcome"]
			} else {
				delta.Outcome = nullJSONValue
			}
		}
		if prev.meta.hasRouting != curMeta.hasRouting || prev.meta.routingNonNil != curMeta.routingNonNil || prev.meta.routingSig != curMeta.routingSig {
			if curMeta.hasRouting && curMeta.routingNonNil {
				delta.Routing = meta["routing"]
			} else {
				delta.Routing = nullJSONValue
			}
		}
	}
	return delta, cur, curMeta, true
}

func hasNonTerminalOrUnheldTask(snap *swarm.SwarmSnapshot) bool {
	if snap == nil || len(snap.Tasks) == 0 {
		return false
	}
	for _, t := range snap.Tasks {
		if t != nil && t.Status != swarm.TaskStatusWaitingHold && !swarm.IsTaskTerminalStatus(t.Status) {
			return true
		}
	}
	return false
}

func mayHaveOrphanTaskHints(snap *swarm.SwarmSnapshot) bool {
	if snap == nil || len(snap.Tasks) == 0 {
		return false
	}
	var hasAccepted, hasCandidate bool
	for _, t := range snap.Tasks {
		if t == nil || len(t.OwnedPaths) == 0 {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(t.Status)) {
		case swarm.TaskStatusAccepted:
			hasAccepted = true
		case swarm.TaskStatusUnclaimed, swarm.TaskStatusWaitingDeps, swarm.TaskStatusWaitingGate, swarm.TaskStatusWaitingPaths, swarm.TaskStatusWaitingHold:
			hasCandidate = true
		}
		if hasAccepted && hasCandidate {
			return true
		}
	}
	return false
}

func buildSwarmDetailResponse(m *swarm.Manager, snap *swarm.SwarmSnapshot, r *http.Request, view string, bbCount int) map[string]any {
	ready, stats, orphans := computeSwarmReadinessAndOrphans(m, snap)
	response := swarmOutcomeResponseWithStats(m, snap, stats, r)
	if view == swarmViewUI {
		response["swarm"] = projectSwarmForUI(snap)
		response["view"] = swarmViewUI
	}
	response["ready_tasks"] = ready
	response["orphan_hints"] = orphans
	response["blackboard_count"] = bbCount
	return response
}

func gzipJSONBytes(raw []byte) []byte {
	if len(raw) < gzipMinJSONBytes {
		return nil
	}
	return gzipStaticBytes(raw)
}

func writeEncodedJSONBytes(w http.ResponseWriter, r *http.Request, status int, raw []byte, lazyGzip func() []byte) {
	w.Header().Set("X-Uncompressed-Bytes", strconv.Itoa(len(raw)))
	if w.Header().Get("ETag") != "" {
		if cc := w.Header().Get("Cache-Control"); cc == "" || cc == "no-store" {
			w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
		}
	}
	body := raw
	if r != nil && len(raw) >= gzipMinJSONBytes && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		if gz := lazyGzip(); len(gz) > 0 {
			w.Header().Set("Content-Encoding", "gzip")
			body = gz
		}
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeJSONCompressed(w http.ResponseWriter, r *http.Request, status int, v any, withETag bool) {
	raw, err := json.Marshal(v)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "failed to encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Vary", "Accept-Encoding")
	if withETag {
		if cc := w.Header().Get("Cache-Control"); cc == "" || cc == "no-store" {
			w.Header().Set("Cache-Control", "private, max-age=0, must-revalidate")
		}
		etag := computeETag(raw)
		w.Header().Set("ETag", etag)
		if matchesETag(r, etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	} else if w.Header().Get("Cache-Control") == "" {
		w.Header().Set("Cache-Control", "no-store")
	}
	writeEncodedJSONBytes(w, r, status, raw, func() []byte { return gzipJSONBytes(raw) })
}

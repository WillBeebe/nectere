package server

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	defaultSwarmSnapshotCacheSize     = 64
	defaultSwarmSnapshotCacheMaxBytes = 16 << 20
	defaultSwarmDeltaRingSize         = 8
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
	boardSeq          uint64
	height            uint64
	updatedAtUnixNano int64
	steeringEpoch     uint64
	invalidationEpoch uint64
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
	buf = binary.LittleEndian.AppendUint64(buf, k.boardSeq)
	buf = binary.LittleEndian.AppendUint64(buf, k.height)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(k.updatedAtUnixNano))
	buf = binary.LittleEndian.AppendUint64(buf, k.steeringEpoch)
	buf = binary.LittleEndian.AppendUint64(buf, k.invalidationEpoch)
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
	operator bool
}

func (k swarmSnapshotCacheKey) variant() swarmVariantKey {
	return swarmVariantKey{swarmID: k.swarmID, view: k.view, operator: k.operator}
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

type snapshotCacheStats struct {
	Entries      int
	Bytes        int64
	MaxBytes     int64
	DeltaEntries int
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

type swarmDeltaBaselineEntry struct {
	swarmID           string
	boardSeq          uint64
	invalidationEpoch uint64
	proj              *uiSwarmSnapshot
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
	st := snapshotCacheStats{
		Entries:      len(c.entries),
		Bytes:        c.totalBytes,
		MaxBytes:     c.maxBytes,
		DeltaEntries: c.deltaCount,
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
		if prevEnt.key.invalidationEpoch == key.invalidationEpoch && prevEnt.key.boardSeq > key.boardSeq {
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
// baseline ring (at most 8 recent board_seq entries per swarm, accounted under
// the shared cache byte cap) for ?since_seq= delta computation.
func (c *swarmSnapshotCache) putUIBaseline(proj *uiSwarmSnapshot, invEpoch uint64, approxBytes int64) {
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
			ent.invalidationEpoch = invEpoch
			ent.proj = proj
			ent.approxBytes = approxBytes
			c.totalBytes += approxBytes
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
		approxBytes:       approxBytes,
	}
	el := c.deltaLL.PushFront(ent)
	c.deltaRings[proj.SwarmID] = append(c.deltaRings[proj.SwarmID], el)
	c.totalBytes += approxBytes
	c.deltaCount++
	if c.totalBytes > c.maxBytes {
		c.evictToBudgetLocked(nil)
	}
	c.mu.Unlock()
}

// getUIBaseline returns the cached projected UI snapshot for (swarmID, boardSeq, invEpoch).
func (c *swarmSnapshotCache) getUIBaseline(swarmID string, boardSeq uint64, invEpoch uint64) *uiSwarmSnapshot {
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
			proj := ent.proj
			c.mu.Unlock()
			return proj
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
	BriefOmitted         bool `json:"brief_omitted,omitempty"`
	SubscriptionsOmitted bool `json:"subscriptions_omitted,omitempty"`
	PinDecisionOmitted   bool `json:"pin_decision_omitted,omitempty"`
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

func uiRecordsEqual[T any](a, b *T) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return reflect.DeepEqual(a, b)
}

func diffUIRecordMap[T any](prev, cur map[string]*T) (map[string]any, []string) {
	var upsert map[string]any
	for k, curVal := range cur {
		prevVal, existed := prev[k]
		if !existed || !uiRecordsEqual(prevVal, curVal) {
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

func diffScalarField[T comparable](patch *map[string]any, key string, prev, cur T) {
	if prev != cur {
		if *patch == nil {
			*patch = make(map[string]any)
		}
		(*patch)[key] = cur
	}
}

func diffDeepField(patch *map[string]any, key string, prev, cur any) {
	if !reflect.DeepEqual(prev, cur) {
		if *patch == nil {
			*patch = make(map[string]any)
		}
		(*patch)[key] = cur
	}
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

	diffDeepField(&patch, "task_order", prev.TaskOrder, cur.TaskOrder)
	diffDeepField(&patch, "accord_order", prev.AccordOrder, cur.AccordOrder)
	diffDeepField(&patch, "attention", prev.Attention, cur.Attention)
	diffDeepField(&patch, "lineage", prev.Lineage, cur.Lineage)
	diffDeepField(&patch, "recursion", prev.Recursion, cur.Recursion)
	diffDeepField(&patch, "budget", prev.Budget, cur.Budget)
	diffDeepField(&patch, "auto_pause_policy", prev.AutoPausePolicy, cur.AutoPausePolicy)
	diffDeepField(&patch, "dynamic_model_policy", prev.DynamicModelPolicy, cur.DynamicModelPolicy)
	diffDeepField(&patch, "runtime_metrics", prev.RuntimeMetrics, cur.RuntimeMetrics)
	diffDeepField(&patch, "workspace_uris", prev.WorkspaceURIs, cur.WorkspaceURIs)
	diffDeepField(&patch, "delivery_targets", prev.DeliveryTargets, cur.DeliveryTargets)
	diffDeepField(&patch, "escalation_ladder", prev.EscalationLadder, cur.EscalationLadder)
	diffDeepField(&patch, "pruned_at", prev.PrunedAt, cur.PrunedAt)
	if !prev.CreatedAt.Equal(cur.CreatedAt) {
		if patch == nil {
			patch = make(map[string]any)
		}
		patch["created_at"] = cur.CreatedAt
	}

	delta.Patch = patch
	delta.TasksUpsert, delta.TasksDelete = diffUIRecordMap(prev.Tasks, cur.Tasks)
	delta.MembersUpsert, delta.MembersDelete = diffUIRecordMap(prev.Members, cur.Members)
	delta.AccordsUpsert, delta.AccordsDelete = diffUIRecordMap(prev.Accords, cur.Accords)
	return delta, true
}

func buildSwarmUIDeltaEnvelope(m *swarm.Manager, snap *swarm.SwarmSnapshot, prev *uiSwarmSnapshot, r *http.Request, bbCount int) (*uiSwarmDelta, *uiSwarmSnapshot, bool) {
	if snap == nil {
		return nil, nil, false
	}
	cur := projectSwarmForUI(snap)
	delta, ok := buildSwarmUIDelta(prev, cur)
	if !ok {
		return nil, cur, false
	}
	var ready []string
	switch {
	case snap.Paused:
		ready = []string{}
	case hasNonTerminalOrUnheldTask(snap):
		ready, _ = m.ReadyTasks(snap.SwarmID)
	}
	stats := swarm.ComputeEffectiveTaskStats(snap)
	meta := swarmOutcomeResponseWithStats(m, snap, stats, r)
	delta.EffectiveStats = stats
	delta.ReadyTasks = ready
	if mayHaveOrphanTaskHints(snap) {
		delta.OrphanHints = nonNilSlice(swarm.DetectOrphanTaskHints(snap))
	} else {
		delta.OrphanHints = []swarm.OrphanTaskHint{}
	}
	bb := bbCount
	delta.BlackboardCount = &bb
	delta.Outcome = meta["outcome"]
	if routing, has := meta["routing"]; has {
		delta.Routing = routing
	}
	return delta, cur, true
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
	var ready []string
	switch {
	case snap.Paused:
		ready = []string{}
	case hasNonTerminalOrUnheldTask(snap):
		ready, _ = m.ReadyTasks(snap.SwarmID)
	}
	stats := swarm.ComputeEffectiveTaskStats(snap)
	response := swarmOutcomeResponseWithStats(m, snap, stats, r)
	if view == swarmViewUI {
		response["swarm"] = projectSwarmForUI(snap)
		response["view"] = swarmViewUI
	}
	response["ready_tasks"] = ready
	if mayHaveOrphanTaskHints(snap) {
		response["orphan_hints"] = nonNilSlice(swarm.DetectOrphanTaskHints(snap))
	} else {
		response["orphan_hints"] = []swarm.OrphanTaskHint{}
	}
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

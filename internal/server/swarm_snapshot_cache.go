package server

import (
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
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
	defaultSwarmSnapshotCacheSize = 64
	gzipMinJSONBytes              = 1024
	maxUIMemberSubscriptions      = 8
	maxUITaskTextRunes            = 160
	maxUIAttentionEntries         = 30
	maxTrackedInvalidationSwarms  = 256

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

type cachedSwarmPayload struct {
	raw    []byte
	etag   string
	gzOnce sync.Once
	gz     []byte
}

func (p *cachedSwarmPayload) gzipBytes() []byte {
	p.gzOnce.Do(func() {
		p.gz = gzipJSONBytes(p.raw)
	})
	return p.gz
}

type swarmSnapshotCacheEntry struct {
	key     swarmSnapshotCacheKey
	payload *cachedSwarmPayload
}

type swarmSnapshotCache struct {
	hasInvalidations atomic.Bool
	count            atomic.Int32
	mu               sync.Mutex
	maxEntries       int
	ll               *list.List
	entries          map[swarmSnapshotCacheKey]*list.Element
	globalEpoch      uint64
	swarmEpochs      map[string]uint64
}

func newSwarmSnapshotCache(maxEntries int) *swarmSnapshotCache {
	if maxEntries <= 0 {
		maxEntries = defaultSwarmSnapshotCacheSize
	}
	return &swarmSnapshotCache{
		maxEntries: maxEntries,
		ll:         list.New(),
		entries:    make(map[swarmSnapshotCacheKey]*list.Element, maxEntries),
	}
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

// put inserts payload under key (or returns the already-cached payload so
// concurrent misses share its lazy gzip work), evicting the LRU entry when full.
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
	el := c.ll.PushFront(&swarmSnapshotCacheEntry{key: key, payload: payload})
	c.entries[key] = el
	for c.ll.Len() > c.maxEntries {
		oldest := c.ll.Back()
		if oldest == nil {
			break
		}
		c.ll.Remove(oldest)
		delete(c.entries, oldest.Value.(*swarmSnapshotCacheEntry).key)
	}
	c.count.Store(int32(c.ll.Len()))
	c.mu.Unlock()
	return payload
}

// invalidate drops cached entries for swarmID and advances its epoch so even
// cold-cache ETag checks reflect out-of-snapshot mutations (e.g. routing decline).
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
			c.ll.Remove(el)
			delete(c.entries, ent.key)
		}
		el = next
	}
	c.count.Store(int32(c.ll.Len()))
	c.mu.Unlock()
}

// evictSwarmBefore reclaims obsolete board_seq entries when a swarm advances so
// a single active 1k-member swarm does not retain 64 stale multi-MB snapshots.
func (c *swarmSnapshotCache) evictSwarmBefore(swarmID string, boardSeq uint64) {
	if c == nil || swarmID == "" || boardSeq == 0 || c.count.Load() == 0 {
		return
	}
	c.mu.Lock()
	for el := c.ll.Front(); el != nil; {
		next := el.Next()
		ent := el.Value.(*swarmSnapshotCacheEntry)
		if ent.key.swarmID == swarmID && ent.key.boardSeq < boardSeq {
			c.ll.Remove(el)
			delete(c.entries, ent.key)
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
	Members        map[string]*uiMemberRecord `json:"members"`
	Tasks          map[string]*uiTaskRecord   `json:"tasks"`
	AttentionTotal int                        `json:"attention_total,omitempty"`
}

type uiMemberRecord struct {
	swarm.MemberRecord
	BriefOmitted         bool `json:"brief_omitted,omitempty"`
	SubscriptionsOmitted bool `json:"subscriptions_omitted,omitempty"`
	PinDecisionOmitted   bool `json:"pin_decision_omitted,omitempty"`
}

type uiTaskRecord struct {
	swarm.TaskRecord
	Reviews       []uiReviewRecord `json:"reviews,omitempty"`
	DetailOmitted bool             `json:"detail_omitted,omitempty"`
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

	if len(snap.Attention) > maxUIAttentionEntries {
		out.AttentionTotal = len(snap.Attention)
		out.Attention = snap.Attention[len(snap.Attention)-maxUIAttentionEntries:]
	}
	return out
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
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Accept-Encoding")
	if withETag {
		etag := computeETag(raw)
		w.Header().Set("ETag", etag)
		if matchesETag(r, etag) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	writeEncodedJSONBytes(w, r, status, raw, func() []byte { return gzipJSONBytes(raw) })
}

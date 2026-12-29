package swarm

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

const (
	// UsageSegmentSchemaVersion is the current schema version written to jev_quota_usage_segments.
	UsageSegmentSchemaVersion = 1

	// usageResetAnchorJitterTol prevents small provider reset_at clock jitter from
	// falsely flagging crosses_reset within the same quota window.
	usageResetAnchorJitterTol = 5 * time.Minute

	// UsageRole* classify member role groups persisted on UsageSegment.RoleGroup.
	UsageRoleWorker      = "worker"
	UsageRoleVerifier    = "verifier"
	UsageRoleCoordinator = "coordinator"
	UsageRoleDAGNode     = "dag_node"

	// UsageClose* identify lifecycle transitions that close a UsageSegment.
	UsageCloseModelSwitch   = "model_switch"
	UsageCloseReport        = "report"
	UsageCloseReview        = "review"
	UsageCloseHandoff       = "handoff"
	UsageCloseCancel        = "cancel"
	UsageCloseRetire        = "retire"
	UsageCloseResetBoundary = "reset_boundary"

	// UsageInvalid* identify exact invalidity_reason codes per phase1a-decisions-telemetry.
	UsageInvalidUnknownCounter        = "unknown_counter"
	UsageInvalidMissingVerifierBound  = "missing_verifier_boundary"
	UsageInvalidOverlap               = "overlap"
	UsageInvalidStaleUsage            = "stale_usage"
	UsageInvalidRemoteGap             = "remote_gap"
	UsageInvalidCounterReset          = "counter_reset"
	UsageInvalidUnobservedModelSwitch = "unobserved_model_switch"
	UsageInvalidCrossesReset          = "crosses_reset"
)

// usageSegmentRegistry tracks active non-exec usage windows across all roles so
// shared-conversation overlap, member retirement, model switches, and bucket
// reset boundaries close and split segments without acquiring ls.mu from reset hooks.
// Pointer-containing fields precede scalar fields for GC efficiency.
type usageSegmentRegistry struct {
	byConv        map[string][]*experimentUsageWindow
	byMember      map[string]*experimentUsageWindow
	all           map[*experimentUsageWindow]struct{}
	seenConv      map[string]struct{}
	freshZeroConv map[string]struct{}
	convSeq       map[string]uint64
	mu            sync.Mutex
	bootNs        int64
	seq           atomic.Uint64
}

func newUsageSegmentRegistry() *usageSegmentRegistry {
	return &usageSegmentRegistry{
		byConv:        make(map[string][]*experimentUsageWindow),
		byMember:      make(map[string]*experimentUsageWindow),
		all:           make(map[*experimentUsageWindow]struct{}),
		seenConv:      make(map[string]struct{}),
		freshZeroConv: make(map[string]struct{}),
		convSeq:       make(map[string]uint64),
		bootNs:        time.Now().UTC().UnixNano(),
	}
}

func (r *usageSegmentRegistry) nextSegmentID(swarmID, taskName, memberName, roleGroup string, gen uint64) string {
	n := r.seq.Add(1)
	return fmt.Sprintf("seg:%s:%s:%s:%s:g%d:%d:%d", swarmID, taskName, memberName, roleGroup, gen, r.bootNs, n)
}

func (r *usageSegmentRegistry) clear() {
	if r == nil {
		return
	}
	r.mu.Lock()
	clear(r.byConv)
	clear(r.byMember)
	clear(r.all)
	clear(r.seenConv)
	clear(r.freshZeroConv)
	clear(r.convSeq)
	r.mu.Unlock()
}

// markFreshUnforkedConversation records that convID was just created by an
// un-forked StartCascade call without polluting UsageTracker with a synthetic
// zero counter (which would misreport absent executing workers as covered in
// SampleQuotaBurnAttribution).
func (m *Manager) markFreshUnforkedConversation(convID string) {
	cid := strings.TrimSpace(convID)
	if m == nil || cid == "" {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	reg := rt.segments()
	reg.mu.Lock()
	if _, seen := reg.seenConv[cid]; !seen {
		if reg.freshZeroConv == nil {
			reg.freshZeroConv = make(map[string]struct{})
		}
		reg.freshZeroConv[cid] = struct{}{}
	}
	reg.mu.Unlock()
}

// Experiment windows use actual per-model token and call counters and emit
// immutable append-only UsageSegments off ls.mu.
// Pointer-containing fields precede scalar fields for GC efficiency.
type experimentUsageWindow struct {
	segmentID     string
	scopeKey      string
	swarmID       string
	taskName      string
	memberName    string
	roleGroup     string
	convID        string
	modelEnum     string
	modelLabel    string
	modelReq      string
	modelIdentity string
	bucketID      string
	unit          string
	startedAt     time.Time
	resetAt       time.Time
	startUsage    lsclient.TokenUsage
	start         uint64
	attemptGen    uint64
	usageEpoch    int64
	weight        float64
	priorWTU      float64
	startKnown    bool
	startStale    bool
	remote        bool
	exec          bool
	priorInvalid  bool
	closed        bool
	overlap       atomic.Bool
}

// The owning swarm lock serializes a task's windows. Carry only totals across
// generations. Each wake pins its own model so rotating a witness later cannot
// reprice a completed review.
// Pointer-containing fields precede scalar fields for GC efficiency.
type experimentTaskUsage struct {
	worker          *experimentUsageWindow
	reviews         map[string]*experimentUsageWindow
	generation      uint64
	workerWTU       float64
	verifierWTU     float64
	missingWorker   bool
	missingVerifier bool
}

type usageCounterSnapshot struct {
	usage lsclient.TokenUsage
	epoch int64
	known bool
	stale bool
}

func expMemberMapKey(swarmID, memberName string) string {
	return swarmID + "\x00" + memberName
}

func usageModelIdentity(enum, label, req string) string {
	return strings.TrimSpace(enum) + "|" + strings.TrimSpace(label) + "|" + strings.TrimSpace(req)
}

func usageRoleGroupForMember(mem *MemberRecord, explicit string) string {
	switch strings.ToLower(strings.TrimSpace(explicit)) {
	case UsageRoleCoordinator:
		return UsageRoleCoordinator
	case UsageRoleVerifier:
		return UsageRoleVerifier
	case UsageRoleDAGNode:
		return UsageRoleDAGNode
	case UsageRoleWorker:
		return UsageRoleWorker
	}
	if mem == nil {
		return UsageRoleWorker
	}
	switch strings.ToLower(strings.TrimSpace(mem.Role)) {
	case RoleCoordinator:
		return UsageRoleCoordinator
	case RoleVerifier:
		return UsageRoleVerifier
	case UsageRoleDAGNode:
		return UsageRoleDAGNode
	default:
		return UsageRoleWorker
	}
}

func usageSegmentScopeKey(mem *MemberRecord) string {
	if isComlinkMember(mem) {
		return "comlink:" + nonEmpty(strings.TrimSpace(mem.ComlinkPeer), "remote")
	}
	return nonEmpty(strings.TrimSpace(os.Getenv("NECTERE_HOST_LABEL")), "local")
}

func (m *Manager) resolveUsageBucketAndUnit(mem *MemberRecord, enum, label, req string) (bucketID, unit string) {
	if mem != nil {
		bucketID = strings.TrimSpace(mem.BucketID)
		if m != nil && m.bucketCtrl != nil {
			if b := m.bucketCtrl.BucketForModel(nonEmpty(enum, req), label); b != "" {
				bucketID = b
			} else if bucketID == "" {
				bucketID = m.memberBucketID(mem)
			}
		}
	} else if m != nil && m.bucketCtrl != nil {
		bucketID = m.bucketCtrl.BucketForModel(nonEmpty(enum, req), label)
	}
	if bucketID != "" {
		if spec, ok := modelprofile.Active().BucketForID(bucketID); ok && strings.TrimSpace(spec.Unit) != "" {
			return bucketID, strings.TrimSpace(spec.Unit)
		}
	}
	if mem != nil && isWTUMemberModel(mem) {
		return bucketID, "WTU"
	}
	if m != nil && m.bucketCtrl != nil && bucketID != "" {
		if st, ok := m.bucketCtrl.Status(bucketID); ok && Is3PQuotaFamily(st.Family) {
			return bucketID, "WTU"
		}
	}
	return bucketID, "calls"
}

func (m *Manager) expQuotaNow() time.Time {
	if m != nil && m.bucketCtrl != nil {
		return m.bucketCtrl.now().UTC()
	}
	return time.Now().UTC()
}

func (m *Manager) readUsageCounterSnapshotRaw(swarmID, memberName, convID, taskName string, gen uint64, remote bool) usageCounterSnapshot {
	if m == nil {
		return usageCounterSnapshot{}
	}
	if remote {
		if m.dynamicModel != nil {
			if usage, ok := m.dynamicModel.latestRemoteUsage(swarmID, memberName, convID, taskName, gen); ok {
				return usageCounterSnapshot{
					usage: usage,
					known: true,
				}
			}
		}
		return usageCounterSnapshot{}
	}
	if convID == "" || m.usageTracker == nil {
		return usageCounterSnapshot{}
	}
	ut := m.usageTracker
	now := ut.now()
	ut.mu.Lock()
	entry, ok := ut.cache["conv:"+convID]
	epoch := int64(ut.tokenEpoch.Load())
	ut.mu.Unlock()
	if !ok {
		return usageCounterSnapshot{epoch: epoch}
	}
	stale := !entry.expires.IsZero() && now.After(entry.expires) &&
		(entry.lastAccess.IsZero() || now.Sub(entry.lastAccess) > usageConvTTL)
	return usageCounterSnapshot{
		usage: entry.highWater,
		epoch: epoch,
		known: true,
		stale: stale,
	}
}

func (m *Manager) readUsageCounterSnapshot(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) usageCounterSnapshot {
	if m == nil || mem == nil {
		return usageCounterSnapshot{}
	}
	var (
		swarmID  string
		taskName string
		gen      uint64
	)
	if ls != nil {
		swarmID = ls.aggregate.SwarmID()
	}
	if rec != nil {
		taskName = rec.Name
		gen = rec.Generation
	}
	return m.readUsageCounterSnapshotRaw(swarmID, mem.Name, mem.ConversationID, taskName, gen, isComlinkMember(mem))
}

func (m *Manager) experimentTokens(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) uint64 {
	return convTotalTokens(m.readUsageCounterSnapshot(ls, rec, mem).usage)
}

// isProvenFreshZeroConvLocked reports whether mem's conversation is independently
// proven to begin at zero prior usage even before its first UsageTracker sample.
// Reused, coordinator, inherited, forked, remote, already-woken, or previously
// observed conversations return false so missing baselines fail closed rather than
// crediting historical turns.
func isProvenFreshZeroConvLocked(r *usageSegmentRegistry, mem *MemberRecord, remote bool) bool {
	if r == nil || mem == nil || remote || strings.TrimSpace(mem.ConversationID) == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(mem.Role), RoleCoordinator) {
		return false
	}
	if mem.Inherited || strings.TrimSpace(mem.ForkSourceConvID) != "" || strings.TrimSpace(mem.ForkRootConvID) != "" {
		return false
	}
	if _, seen := r.seenConv[mem.ConversationID]; seen {
		return false
	}
	if _, marked := r.freshZeroConv[mem.ConversationID]; marked &&
		mem.TasksCompleted == 0 && mem.ReviewsCompleted == 0 && mem.PostCount == 0 &&
		mem.QuestionsAnswered == 0 && mem.PermissionsSolved == 0 &&
		!mem.ContractPosted && !mem.StepAnnealEligible {
		return true
	}
	if !mem.StartParked || mem.KickoffDelivered {
		return false
	}
	if mem.TasksCompleted > 0 || mem.ReviewsCompleted > 0 || mem.PostCount > 0 ||
		mem.QuestionsAnswered > 0 || mem.PermissionsSolved > 0 || mem.LastWokenSeq > 0 ||
		mem.PendingWakeSeq > 0 || mem.ContractPosted || mem.StepAnnealEligible {
		return false
	}
	return true
}

func (r *usageSegmentRegistry) registerWindowLocked(w *experimentUsageWindow) {
	if r == nil || w == nil {
		return
	}
	r.all[w] = struct{}{}
	if !w.exec && w.convID != "" {
		r.seenConv[w.convID] = struct{}{}
		delete(r.freshZeroConv, w.convID)
		r.convSeq[w.convID]++
		active := append(r.byConv[w.convID], w)
		r.byConv[w.convID] = active
		if len(active) > 1 {
			for _, other := range active {
				other.overlap.Store(true)
			}
		}
	}
}

func (r *usageSegmentRegistry) unregisterWindowLocked(w *experimentUsageWindow) {
	if r == nil || w == nil {
		return
	}
	delete(r.all, w)
	if w.convID != "" {
		if active := r.byConv[w.convID]; len(active) > 0 {
			filtered := slices.DeleteFunc(active, func(x *experimentUsageWindow) bool { return x == w })
			if len(filtered) == 0 {
				delete(r.byConv, w.convID)
			} else {
				r.byConv[w.convID] = filtered
			}
		}
	}
	if w.swarmID != "" && w.memberName != "" {
		mk := expMemberMapKey(w.swarmID, w.memberName)
		if r.byMember[mk] == w {
			delete(r.byMember, mk)
		}
	}
}

func (m *Manager) openUsageWindow(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, taskName, roleGroup string, gen uint64, now time.Time) *experimentUsageWindow {
	if m == nil || mem == nil {
		return nil
	}
	rt := m.expRuntime()
	if rt == nil {
		return nil
	}
	var swarmID string
	if ls != nil {
		swarmID = ls.aggregate.SwarmID()
	}
	if taskName == "" && rec != nil {
		taskName = rec.Name
	}
	if gen == 0 && rec != nil {
		gen = rec.Generation
	}
	if now.IsZero() {
		now = m.expQuotaNow()
	}
	rg := usageRoleGroupForMember(mem, roleGroup)
	remote := isComlinkMember(mem)
	exec := mem.Transport == TransportExec || activeconv.IsExecConvID(mem.ConversationID)
	bucketID, unit := m.resolveUsageBucketAndUnit(mem, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
	var resetAt time.Time
	if m.bucketCtrl != nil && bucketID != "" {
		resetAt = m.bucketCtrl.ResetAt(bucketID)
	}
	scopeKey := usageSegmentScopeKey(mem)
	modelID := usageModelIdentity(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
	weight := ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)

	// Serialize baseline counter sampling with registry membership under reg.mu so
	// no concurrent close on the same conversation can sample after this window opens
	// without triggering overlap, and fresh-zero proof checks seenConv atomically.
	reg := rt.segments()
	reg.mu.Lock()
	snap := m.readUsageCounterSnapshotRaw(swarmID, mem.Name, mem.ConversationID, taskName, gen, remote)
	startKnown := snap.known
	if !startKnown && !exec && isProvenFreshZeroConvLocked(reg, mem, remote) {
		startKnown = true
	}
	w := &experimentUsageWindow{
		segmentID:     reg.nextSegmentID(swarmID, taskName, mem.Name, rg, gen),
		scopeKey:      scopeKey,
		swarmID:       swarmID,
		taskName:      taskName,
		memberName:    mem.Name,
		roleGroup:     rg,
		convID:        mem.ConversationID,
		modelEnum:     mem.ModelEnum,
		modelLabel:    mem.ModelLabel,
		modelReq:      mem.ModelRequested,
		modelIdentity: modelID,
		bucketID:      bucketID,
		unit:          unit,
		startedAt:     now.UTC(),
		resetAt:       resetAt,
		startUsage:    snap.usage,
		start:         convTotalTokens(snap.usage),
		attemptGen:    gen,
		usageEpoch:    snap.epoch,
		weight:        weight,
		startKnown:    startKnown,
		startStale:    snap.stale,
		remote:        remote,
		exec:          exec,
	}
	reg.registerWindowLocked(w)
	reg.mu.Unlock()
	return w
}

func (m *Manager) startExperimentWindow(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) *experimentUsageWindow {
	return m.openUsageWindow(ls, rec, mem, "", "", 0, m.expQuotaNow())
}

type usageSegmentCloseState struct {
	segmentID     string
	scopeKey      string
	swarmID       string
	taskName      string
	memberName    string
	roleGroup     string
	convID        string
	modelEnum     string
	modelLabel    string
	modelIdentity string
	bucketID      string
	unit          string
	startedAt     time.Time
	resetAt       time.Time
	startUsage    lsclient.TokenUsage
	attemptGen    uint64
	usageEpoch    int64
	weight        float64
	startKnown    bool
	startStale    bool
	remote        bool
	exec          bool
	overlap       bool
}

func buildClosedUsageSegment(
	st usageSegmentCloseState,
	endSnap usageCounterSnapshot,
	endModelIdentity string,
	endResetAt time.Time,
	closeReason string,
	endedAt time.Time,
) (seg decisions.UsageSegment, wtuEst float64, wtuValid bool) {
	if endedAt.IsZero() {
		endedAt = time.Now().UTC()
	}
	endedNs := endedAt.UTC().UnixNano()
	startedNs := st.startedAt.UTC().UnixNano()
	if startedNs <= 0 || startedNs > endedNs {
		startedNs = endedNs
	}
	epoch := endSnap.epoch
	if epoch <= 0 {
		epoch = st.usageEpoch
	}
	seg = decisions.UsageSegment{
		SegmentID:     st.segmentID,
		SchemaVersion: UsageSegmentSchemaVersion,
		ScopeKey:      st.scopeKey,
		SwarmID:       st.swarmID,
		TaskName:      st.taskName,
		MemberName:    st.memberName,
		RoleGroup:     st.roleGroup,
		ConvID:        st.convID,
		UsageEpoch:    epoch,
		AttemptGen:    st.attemptGen,
		ModelEnum:     st.modelEnum,
		ModelLabel:    st.modelLabel,
		BucketID:      st.bucketID,
		Unit:          st.unit,
		StartedAtNs:   startedNs,
		EndedAtNs:     endedNs,
		CloseReason:   closeReason,
		WTUWeight:     st.weight,
		CreatedAtNs:   endedNs,
	}

	if st.overlap {
		seg.InvalidityReason = UsageInvalidOverlap
		return seg, 0, false
	}
	if st.exec {
		seg.CallsValid = true
		seg.WTUValid = true
		return seg, 0, true
	}
	if endModelIdentity != "" && st.modelIdentity != "" && endModelIdentity != st.modelIdentity {
		seg.InvalidityReason = UsageInvalidUnobservedModelSwitch
		return seg, 0, false
	}
	if st.remote && (!st.startKnown || !endSnap.known) {
		seg.InvalidityReason = UsageInvalidRemoteGap
		return seg, 0, false
	}
	if (endSnap.epoch > 0 && st.usageEpoch > 0 && endSnap.epoch < st.usageEpoch) ||
		(st.startKnown && endSnap.known && (endSnap.usage.InputTokens < st.startUsage.InputTokens ||
			endSnap.usage.OutputTokens < st.startUsage.OutputTokens ||
			endSnap.usage.CacheReadTokens < st.startUsage.CacheReadTokens ||
			endSnap.usage.ModelCalls < st.startUsage.ModelCalls)) {
		seg.InvalidityReason = UsageInvalidCounterReset
		return seg, 0, false
	}
	if st.startStale || endSnap.stale {
		seg.InvalidityReason = UsageInvalidStaleUsage
		return seg, 0, false
	}
	crossesReset := false
	if !st.resetAt.IsZero() {
		if closeReason == UsageCloseResetBoundary {
			crossesReset = endedAt.After(st.resetAt)
		} else {
			crossesReset = endedAt.After(st.resetAt) || (!endResetAt.IsZero() && endResetAt.Sub(st.resetAt) > usageResetAnchorJitterTol)
		}
	}
	if crossesReset {
		seg.CrossesReset = true
		seg.InvalidityReason = UsageInvalidCrossesReset
		return seg, 0, false
	}
	if st.convID == "" || !st.startKnown || !endSnap.known {
		seg.InvalidityReason = UsageInvalidUnknownCounter
		return seg, 0, false
	}

	dIn := uint64(max(int64(0), endSnap.usage.InputTokens-st.startUsage.InputTokens))
	dOut := uint64(max(int64(0), endSnap.usage.OutputTokens-st.startUsage.OutputTokens))
	dCache := uint64(max(int64(0), endSnap.usage.CacheReadTokens-st.startUsage.CacheReadTokens))
	// Actual per-model call delta only; never infer calls from steps, turns, or tokens.
	dCalls := max(0, endSnap.usage.ModelCalls-st.startUsage.ModelCalls)
	dTok := dIn + dOut

	seg.InputTokens = dIn
	seg.OutputTokens = dOut
	seg.CacheReadTokens = dCache
	seg.ModelCalls = dCalls

	wtuValid = dTok > 0
	callsValid := dCalls > 0
	if wtuValid {
		wtuEst = weightedTokenUnits(dTok, st.weight)
		seg.WTUEst = wtuEst
	}
	seg.WTUValid = wtuValid
	seg.CallsValid = callsValid

	isCallUnit := strings.EqualFold(st.unit, "calls")
	if (!wtuValid && !callsValid) || (isCallUnit && !callsValid) || (!isCallUnit && !wtuValid) {
		seg.InvalidityReason = UsageInvalidUnknownCounter
	}
	return seg, wtuEst, wtuValid
}

func (m *Manager) endExperimentWindowWithReason(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, w *experimentUsageWindow, closeReason string, overrideModelIdentity string, now time.Time) (float64, bool) {
	if m == nil || w == nil {
		return 0, false
	}
	rt := m.expRuntime()
	if rt == nil {
		return 0, false
	}

	// Capture member identity under caller's lock (if any) before claiming close.
	var (
		hasMem     bool
		memConvID  string
		endModelID string
	)
	if mem != nil {
		hasMem = true
		memConvID = mem.ConversationID
		endModelID = usageModelIdentity(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
	}
	if overrideModelIdentity != "" {
		endModelID = overrideModelIdentity
	}

	var endResetAt time.Time
	if m.bucketCtrl != nil && w.bucketID != "" {
		endResetAt = m.bucketCtrl.ResetAt(w.bucketID)
	}
	if now.IsZero() {
		now = m.expQuotaNow()
	}

	// Atomically sample endSnap AND close/unregister w under reg.mu so:
	// 1. No SplitUsageSegmentsOnResetBoundary can advance w.startUsage past endSnap.
	// 2. No newly opened window on the same convID can sample before endSnap without
	//    observing w in reg.byConv and marking both windows overlapping.
	reg := rt.segments()
	reg.mu.Lock()
	if w.closed {
		reg.mu.Unlock()
		return 0, false
	}
	var endSnap usageCounterSnapshot
	if !hasMem || memConvID == w.convID {
		endSnap = m.readUsageCounterSnapshotRaw(w.swarmID, w.memberName, w.convID, w.taskName, w.attemptGen, w.remote)
	}
	w.closed = true
	st := usageSegmentCloseState{
		segmentID:     w.segmentID,
		scopeKey:      w.scopeKey,
		swarmID:       w.swarmID,
		taskName:      w.taskName,
		memberName:    w.memberName,
		roleGroup:     w.roleGroup,
		convID:        w.convID,
		modelEnum:     w.modelEnum,
		modelLabel:    w.modelLabel,
		modelIdentity: w.modelIdentity,
		bucketID:      w.bucketID,
		unit:          w.unit,
		startedAt:     w.startedAt,
		resetAt:       w.resetAt,
		startUsage:    w.startUsage,
		attemptGen:    w.attemptGen,
		usageEpoch:    w.usageEpoch,
		weight:        w.weight,
		startKnown:    w.startKnown,
		startStale:    w.startStale,
		remote:        w.remote,
		exec:          w.exec,
		overlap:       w.overlap.Load(),
	}
	priorWTU := w.priorWTU
	priorInvalid := w.priorInvalid
	closeConvSeq := reg.convSeq[w.convID]
	reg.unregisterWindowLocked(w)
	reg.mu.Unlock()

	seg, segWTU, segWTUValid := buildClosedUsageSegment(st, endSnap, endModelID, endResetAt, closeReason, now)
	var refresh *expUsageSegmentRefresh
	if !st.remote && !st.exec && !st.overlap && !st.startStale && !endSnap.stale &&
		st.convID != "" && m.ls != nil && seg.InvalidityReason == UsageInvalidUnknownCounter {
		if _, ok := m.ls.(lsclient.TokenUsageProvider); ok {
			refresh = &expUsageSegmentRefresh{
				Manager:      m,
				CloseState:   st,
				EndModelID:   endModelID,
				CloseReason:  closeReason,
				EndResetAt:   endResetAt,
				EndedAt:      now,
				CloseConvSeq: closeConvSeq,
			}
		}
	}
	m.enqueueUsageSegmentWithRefresh(seg, refresh)
	return priorWTU + segWTU, !priorInvalid && segWTUValid
}

// refreshClosedUsageSegmentOffLock polls the language server once off ls.mu when
// a closed local segment had no fresh UsageTracker entry at close time. It checks
// usageSegmentRegistry.convSeq both before and after the RPC so turns from a
// subsequently opened window on the same conversation can never bleed into seg.
func (m *Manager) refreshClosedUsageSegmentOffLock(seg decisions.UsageSegment, ref *expUsageSegmentRefresh) decisions.UsageSegment {
	if m == nil || ref == nil || m.closing.Load() || m.ls == nil {
		return seg
	}
	st := ref.CloseState
	if st.remote || st.exec || st.overlap || st.convID == "" {
		return seg
	}
	up, ok := m.ls.(lsclient.TokenUsageProvider)
	if !ok {
		return seg
	}
	rt := m.expRuntime()
	if rt == nil {
		return seg
	}
	reg := rt.segments()
	canApply := func() bool {
		reg.mu.Lock()
		defer reg.mu.Unlock()
		return reg.convSeq[st.convID] == ref.CloseConvSeq && len(reg.byConv[st.convID]) == 0
	}
	if !canApply() {
		return seg
	}
	uCtx, uCancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	u, err := up.GetCascadeTokenUsage(uCtx, st.convID)
	uCancel()
	if err != nil || u == nil {
		return seg
	}
	var clamped lsclient.TokenUsage
	var epoch int64
	if m.usageTracker != nil {
		clamped = m.usageTracker.ApplyMonotonicUsage(st.convID, *u)
		epoch = int64(m.usageTracker.TokenEpoch())
	} else {
		clamped = *u
	}
	// Re-check after RPC: if another window opened on convID while polling, keep
	// the refreshed high-water mark for future segments but do not overwrite seg.
	if !canApply() {
		return seg
	}
	freshSnap := usageCounterSnapshot{
		usage: clamped,
		epoch: epoch,
		known: true,
	}
	updated, _, _ := buildClosedUsageSegment(st, freshSnap, ref.EndModelID, ref.EndResetAt, ref.CloseReason, ref.EndedAt)
	return updated
}

func (m *Manager) endExperimentWindow(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, w *experimentUsageWindow) (float64, bool) {
	return m.endExperimentWindowWithReason(ls, rec, mem, w, UsageCloseReport, "", m.expQuotaNow())
}

func (m *Manager) experimentUsageLocked(ls *liveSwarm, rec *TaskRecord) (*expManagerRuntime, *experimentTaskUsage) {
	if m == nil || m.experiments.Load() == nil || ls == nil || rec == nil {
		return nil, nil
	}
	rt := m.expRuntime()
	raw, ok := rt.claimTelemetry.Load(expTaskMapKey(ls.aggregate.SwarmID(), rec.Name))
	if !ok {
		return nil, nil
	}
	u := raw.(claimTelemetrySnap).usage
	if u == nil || u.generation != rec.Generation {
		return nil, nil
	}
	return rt, u
}

// hasActiveExperimentReviewWindowLocked reports whether convID currently holds
// an active, non-orphaned experiment usage window while an experiment registry
// is loaded. Used to avoid dispatching overlapping review wakes onto a single
// verifier conversation whose monotonic token counter cannot attribute split
// per-task deltas. Caller must hold ls.mu when ls is non-nil.
func (m *Manager) hasActiveExperimentReviewWindowLocked(ls *liveSwarm, convID string) bool {
	if m == nil || m.experiments.Load() == nil || strings.TrimSpace(convID) == "" {
		return false
	}
	rt := m.expRuntime()
	if rt == nil {
		return false
	}
	reg := rt.segments()
	reg.mu.Lock()
	active := reg.byConv[convID]
	if len(active) == 0 {
		reg.mu.Unlock()
		return false
	}
	snapshot := slices.Clone(active)
	reg.mu.Unlock()
	for _, w := range snapshot {
		if w == nil || w.closed || w.exec {
			continue
		}
		if ls != nil && w.swarmID == ls.swarmID && w.roleGroup == UsageRoleVerifier && w.taskName != "" {
			tk := ls.aggregate.Task(w.taskName)
			if tk == nil || tk.Status != TaskStatusReported || tk.Generation != w.attemptGen {
				continue
			}
		}
		return true
	}
	return false
}

// startExperimentReviewForWake opens a verifier's experiment usage window for
// a TurnLoop-dispatched review wake immediately after turn-guard routing and
// before ScheduleEvent, verifying the task is still reported at the same
// generation and no longer deferred behind Flash pre-check. Caller must NOT
// hold ls.mu.
func (m *Manager) startExperimentReviewForWake(wk wakeRequest) {
	if m == nil || m.experiments.Load() == nil || wk.swarmID == "" || wk.taskName == "" || wk.memberName == "" {
		return
	}
	ls, err := m.getLive(wk.swarmID)
	if err != nil {
		return
	}
	if err := m.lockHydrated(ls); err != nil {
		return
	}
	defer ls.mu.Unlock()
	rec := ls.aggregate.Task(wk.taskName)
	if rec == nil || rec.Status != TaskStatusReported {
		return
	}
	if wk.generation > 0 && rec.Generation != wk.generation {
		return
	}
	if m.IsPrecheckWitnessDeferred(wk.swarmID, rec.Name, rec.Generation, wk.memberName, m.nowForLineage().UTC()) {
		return
	}
	m.startExperimentReviewsLocked(ls, rec, []string{wk.memberName})
}

// Record only witnesses actually dispatched, after any verifier tiering. A
// deferred precheck witness gets a baseline only when subsequently released.
func (m *Manager) startExperimentReviewsLocked(ls *liveSwarm, rec *TaskRecord, names []string) {
	_, u := m.experimentUsageLocked(ls, rec)
	if u == nil {
		return
	}
	now := m.expQuotaNow()
	for _, name := range names {
		if !slices.Contains(rec.RequiredWitnesses, name) || u.reviews[name] != nil {
			continue
		}
		if slices.ContainsFunc(rec.Reviews, func(r ReviewRecord) bool { return r.Witness == name }) {
			continue
		}
		mem := ls.aggregate.Member(name)
		if mem == nil || mem.State == MemberStateKilled {
			continue
		}
		w := m.openUsageWindow(ls, rec, mem, rec.Name, UsageRoleVerifier, rec.Generation, now)
		if u.reviews == nil {
			u.reviews = make(map[string]*experimentUsageWindow)
		}
		u.reviews[name] = w
	}
}

func (m *Manager) endExperimentReviewWithReasonLocked(ls *liveSwarm, rec *TaskRecord, name, closeReason string) {
	rt, u := m.experimentUsageLocked(ls, rec)
	if u == nil {
		return
	}
	w := u.reviews[name]
	if w != nil {
		delete(u.reviews, name)
	}
	mem := ls.aggregate.Member(name)
	if w == nil {
		now := m.expQuotaNow()
		nowNs := now.UnixNano()
		swarmID := ls.aggregate.SwarmID()
		var convID, modelEnum, modelLabel, bucketID, unit string
		var weight float64
		if mem != nil {
			convID = mem.ConversationID
			modelEnum = mem.ModelEnum
			modelLabel = mem.ModelLabel
			bucketID, unit = m.resolveUsageBucketAndUnit(mem, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
			weight = ModelWTUWeight(mem.ModelLabel, mem.ModelEnum, mem.ModelRequested)
		}
		m.enqueueUsageSegment(decisions.UsageSegment{
			SegmentID:        rt.segments().nextSegmentID(swarmID, rec.Name, name, UsageRoleVerifier, rec.Generation),
			SchemaVersion:    UsageSegmentSchemaVersion,
			ScopeKey:         usageSegmentScopeKey(mem),
			SwarmID:          swarmID,
			TaskName:         rec.Name,
			MemberName:       name,
			RoleGroup:        UsageRoleVerifier,
			ConvID:           convID,
			AttemptGen:       rec.Generation,
			ModelEnum:        modelEnum,
			ModelLabel:       modelLabel,
			BucketID:         bucketID,
			Unit:             unit,
			StartedAtNs:      nowNs,
			EndedAtNs:        nowNs,
			CloseReason:      closeReason,
			WTUWeight:        weight,
			InvalidityReason: UsageInvalidMissingVerifierBound,
			CreatedAtNs:      nowNs,
		})
		u.missingVerifier = true
		return
	}
	units, valid := m.endExperimentWindowWithReason(ls, rec, mem, w, closeReason, "", m.expQuotaNow())
	u.verifierWTU += units
	u.missingVerifier = u.missingVerifier || !valid
}

func (m *Manager) endExperimentReviewLocked(ls *liveSwarm, rec *TaskRecord, name string) {
	m.endExperimentReviewWithReasonLocked(ls, rec, name, UsageCloseReview)
}

func (m *Manager) endExperimentWorkerWithReasonLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, closeReason string) {
	_, u := m.experimentUsageLocked(ls, rec)
	if u == nil || u.worker == nil {
		return
	}
	w := u.worker
	u.worker = nil
	units, valid := m.endExperimentWindowWithReason(ls, rec, mem, w, closeReason, "", m.expQuotaNow())
	u.workerWTU += units
	u.missingWorker = u.missingWorker || !valid
}

func (m *Manager) endExperimentWorkerLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord) {
	m.endExperimentWorkerWithReasonLocked(ls, rec, mem, UsageCloseReport)
}

// StartMemberUsageSegmentLocked opens an append-only usage segment for a member-level
// lifecycle (e.g., coordinator, dag_node, or standalone worker/verifier outside a task claim).
func (m *Manager) StartMemberUsageSegmentLocked(ls *liveSwarm, mem *MemberRecord, taskName, roleGroup string, now time.Time) {
	if m == nil || ls == nil || mem == nil || m.resolveExperimentStore() == nil {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	if now.IsZero() {
		now = m.expQuotaNow()
	}
	swarmID := ls.aggregate.SwarmID()
	mk := expMemberMapKey(swarmID, mem.Name)
	reg := rt.segments()
	reg.mu.Lock()
	prev := reg.byMember[mk]
	reg.mu.Unlock()
	if prev != nil {
		_, _ = m.endExperimentWindowWithReason(ls, nil, mem, prev, UsageCloseHandoff, "", now)
	}
	w := m.openUsageWindow(ls, nil, mem, taskName, roleGroup, 0, now)
	if w != nil {
		reg.mu.Lock()
		if !w.closed {
			reg.byMember[mk] = w
		}
		reg.mu.Unlock()
	}
}

// OnExperimentModelSwitchLocked closes any active usage segment for mem under the
// previous model identity with close_reason="model_switch" and immediately opens a
// fresh segment pinned to mem's updated model, preserving cumulative WTU on active tasks.
func (m *Manager) OnExperimentModelSwitchLocked(ls *liveSwarm, rec *TaskRecord, mem *MemberRecord, prevEnum, prevLabel, prevReq string, now time.Time) {
	if m == nil || ls == nil || mem == nil {
		return
	}
	if now.IsZero() {
		now = m.expQuotaNow()
	}
	prevID := usageModelIdentity(prevEnum, prevLabel, prevReq)
	curID := usageModelIdentity(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
	if prevID != "" && curID != "" && prevID == curID {
		return
	}
	if rec != nil {
		if _, u := m.experimentUsageLocked(ls, rec); u != nil {
			if u.worker != nil && u.worker.memberName == mem.Name {
				w := u.worker
				u.worker = nil
				units, valid := m.endExperimentWindowWithReason(ls, rec, mem, w, UsageCloseModelSwitch, prevID, now)
				u.workerWTU += units
				u.missingWorker = u.missingWorker || !valid
				u.worker = m.openUsageWindow(ls, rec, mem, rec.Name, w.roleGroup, rec.Generation, now)
				return
			}
			if rw := u.reviews[mem.Name]; rw != nil {
				delete(u.reviews, mem.Name)
				units, valid := m.endExperimentWindowWithReason(ls, rec, mem, rw, UsageCloseModelSwitch, prevID, now)
				u.verifierWTU += units
				u.missingVerifier = u.missingVerifier || !valid
				u.reviews[mem.Name] = m.openUsageWindow(ls, rec, mem, rec.Name, UsageRoleVerifier, rec.Generation, now)
				return
			}
		}
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	swarmID := ls.aggregate.SwarmID()
	// When caller did not pass a specific TaskRecord (e.g. SwitchModel, thermostat
	// anneal, horizontal cascade, or 3P restore), split any active task worker or
	// verifier segments held by mem across this swarm so the post-switch segment
	// pins to the updated model instead of closing as unobserved_model_switch.
	prefix := swarmID + "\x00"
	splitTask := false
	rt.claimTelemetry.Range(func(k, v any) bool {
		ks, ok := k.(string)
		if !ok || !strings.HasPrefix(ks, prefix) {
			return true
		}
		u := v.(claimTelemetrySnap).usage
		if u == nil {
			return true
		}
		taskName := strings.TrimPrefix(ks, prefix)
		tRec := ls.aggregate.Task(taskName)
		if u.worker != nil && u.worker.memberName == mem.Name {
			w := u.worker
			u.worker = nil
			units, valid := m.endExperimentWindowWithReason(ls, tRec, mem, w, UsageCloseModelSwitch, prevID, now)
			u.workerWTU += units
			u.missingWorker = u.missingWorker || !valid
			u.worker = m.openUsageWindow(ls, tRec, mem, taskName, w.roleGroup, w.attemptGen, now)
			splitTask = true
		}
		if rw := u.reviews[mem.Name]; rw != nil {
			delete(u.reviews, mem.Name)
			units, valid := m.endExperimentWindowWithReason(ls, tRec, mem, rw, UsageCloseModelSwitch, prevID, now)
			u.verifierWTU += units
			u.missingVerifier = u.missingVerifier || !valid
			u.reviews[mem.Name] = m.openUsageWindow(ls, tRec, mem, taskName, UsageRoleVerifier, rw.attemptGen, now)
			splitTask = true
		}
		return true
	})
	if splitTask {
		return
	}
	mk := expMemberMapKey(swarmID, mem.Name)
	reg := rt.segments()
	reg.mu.Lock()
	mw := reg.byMember[mk]
	reg.mu.Unlock()
	if mw != nil {
		taskName := mw.taskName
		roleGroup := mw.roleGroup
		gen := mw.attemptGen
		_, _ = m.endExperimentWindowWithReason(ls, rec, mem, mw, UsageCloseModelSwitch, prevID, now)
		next := m.openUsageWindow(ls, rec, mem, taskName, roleGroup, gen, now)
		if next != nil {
			reg.mu.Lock()
			if !next.closed {
				reg.byMember[mk] = next
			}
			reg.mu.Unlock()
		}
	}
}

// RetireMemberUsageSegmentsLocked closes all open usage segments owned by mem
// (member-level, active task worker, and active review windows) with closeReason
// (defaulting to UsageCloseRetire).
func (m *Manager) RetireMemberUsageSegmentsLocked(ls *liveSwarm, mem *MemberRecord, closeReason string, now time.Time) {
	if m == nil || ls == nil || mem == nil {
		return
	}
	rt := m.expRuntime()
	if rt == nil {
		return
	}
	if strings.TrimSpace(closeReason) == "" {
		closeReason = UsageCloseRetire
	}
	if now.IsZero() {
		now = m.expQuotaNow()
	}
	swarmID := ls.aggregate.SwarmID()

	// Close any task-bound worker or review windows held by this member.
	prefix := swarmID + "\x00"
	rt.claimTelemetry.Range(func(k, v any) bool {
		ks, ok := k.(string)
		if !ok || !strings.HasPrefix(ks, prefix) {
			return true
		}
		u := v.(claimTelemetrySnap).usage
		if u == nil {
			return true
		}
		taskName := strings.TrimPrefix(ks, prefix)
		rec := ls.aggregate.Task(taskName)
		if u.worker != nil && u.worker.memberName == mem.Name {
			w := u.worker
			u.worker = nil
			units, valid := m.endExperimentWindowWithReason(ls, rec, mem, w, closeReason, "", now)
			u.workerWTU += units
			u.missingWorker = u.missingWorker || !valid
		}
		if rw := u.reviews[mem.Name]; rw != nil {
			delete(u.reviews, mem.Name)
			units, valid := m.endExperimentWindowWithReason(ls, rec, mem, rw, closeReason, "", now)
			u.verifierWTU += units
			u.missingVerifier = u.missingVerifier || !valid
		}
		return true
	})

	// Close any standalone member/coordinator segment.
	reg := rt.segments()
	mk := expMemberMapKey(swarmID, mem.Name)
	reg.mu.Lock()
	mw := reg.byMember[mk]
	reg.mu.Unlock()
	if mw != nil {
		_, _ = m.endExperimentWindowWithReason(ls, nil, mem, mw, closeReason, "", now)
	}
}

// SplitUsageSegmentsOnResetBoundary atomically splits every currently open usage
// segment belonging to bucketID at a quota reset boundary without acquiring ls.mu.
// Each pre-reset segment is emitted with close_reason="reset_boundary" (flagged
// crosses_reset when now > prior resetAt) and the active window advances in-place
// with a fresh segment_id, new resetAt, and baseline counters at the split point.
func (m *Manager) SplitUsageSegmentsOnResetBoundary(bucketID string, newResetAt, now time.Time) int {
	if m == nil {
		return 0
	}
	bid := strings.TrimSpace(bucketID)
	if bid == "" {
		return 0
	}
	rt := m.expRuntime()
	if rt == nil {
		return 0
	}
	if now.IsZero() {
		now = m.expQuotaNow()
	}

	var emitted []decisions.UsageSegment
	reg := rt.segments()
	reg.mu.Lock()
	for w := range reg.all {
		if w == nil || w.closed || !strings.EqualFold(w.bucketID, bid) {
			continue
		}
		snap := m.readUsageCounterSnapshotRaw(w.swarmID, w.memberName, w.convID, w.taskName, w.attemptGen, w.remote)
		st := usageSegmentCloseState{
			segmentID:     w.segmentID,
			scopeKey:      w.scopeKey,
			swarmID:       w.swarmID,
			taskName:      w.taskName,
			memberName:    w.memberName,
			roleGroup:     w.roleGroup,
			convID:        w.convID,
			modelEnum:     w.modelEnum,
			modelLabel:    w.modelLabel,
			modelIdentity: w.modelIdentity,
			bucketID:      w.bucketID,
			unit:          w.unit,
			startedAt:     w.startedAt,
			resetAt:       w.resetAt,
			startUsage:    w.startUsage,
			attemptGen:    w.attemptGen,
			usageEpoch:    w.usageEpoch,
			weight:        w.weight,
			startKnown:    w.startKnown,
			startStale:    w.startStale,
			remote:        w.remote,
			exec:          w.exec,
			overlap:       w.overlap.Load(),
		}
		seg, segWTU, segWTUValid := buildClosedUsageSegment(st, snap, st.modelIdentity, newResetAt, UsageCloseResetBoundary, now)
		emitted = append(emitted, seg)

		w.priorWTU += segWTU
		w.priorInvalid = w.priorInvalid || !segWTUValid
		w.segmentID = reg.nextSegmentID(w.swarmID, w.taskName, w.memberName, w.roleGroup, w.attemptGen)
		w.startedAt = now.UTC()
		w.resetAt = newResetAt
		w.startUsage = snap.usage
		w.start = convTotalTokens(snap.usage)
		w.startKnown = snap.known
		w.startStale = snap.stale
		w.overlap.Store(!w.exec && w.convID != "" && len(reg.byConv[w.convID]) > 1)
		if snap.epoch > 0 {
			w.usageEpoch = snap.epoch
		}
	}
	reg.mu.Unlock()

	for _, seg := range emitted {
		m.enqueueUsageSegment(seg)
	}
	return len(emitted)
}

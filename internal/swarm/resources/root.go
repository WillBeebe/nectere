package resources

import (
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// TokenChange is a monotonic usage update supplied by the usage owner.
type TokenChange struct {
	ConversationID string
	Total          uint64
}

// TokenUsageSource supplies detached token observations. Implementations must be
// comparable values and must never call aggregate or Manager locks.
type TokenUsageSource interface {
	TokenEpoch() uint64
	TokenChangesSince(uint64) ([]TokenChange, uint64, bool)
	TokensForConvsWithEpoch([]string) (map[string]uint64, uint64)
}

type PoolVerifierInfo struct {
	Name             string
	ConvID           string
	ForkSourceConvID string
	ForkRootConvID   string
	PublicID         string
	ModelEnum        string
	ModelLabel       string
	ModelRequested   string
	ModelFamily      string
	CostTier         string
	Transport        string
	ComlinkPeer      string
	ComlinkCallID    string
	InFlight         int
	ReviewsCompleted int
	Killed           bool
}

type childBudgetCap struct {
	BaselineTokens    uint64
	OptionalCapTokens uint64
	OptionalCapUnits  uint64
	UsedWeightedUnits uint64
	Convs             map[string]struct{}
}

// SlotReservation is an atomic tree-member slot reservation returned by
// ReserveTreeMemberSlots. Call Commit(swarmID, uniqueID) once the member's
// ConversationID/remote ID is materialized, and defer Release() on every error exit.
type SlotReservation struct {
	tracker   *RootResources
	mu        sync.Mutex
	remaining int
}

// Commit converts 1 reserved slot into a ref-counted uniqueID membership in swarmID.
func (r *SlotReservation) Commit(swarmID, uniqueID string) {
	if r == nil || r.tracker == nil {
		return
	}
	r.mu.Lock()
	if r.remaining <= 0 {
		r.mu.Unlock()
		return
	}
	r.remaining--
	r.mu.Unlock()
	r.tracker.commitSlot(swarmID, uniqueID)
}

// Release returns all uncommitted slots back to the RootResources (idempotent).
func (r *SlotReservation) Release() {
	if r == nil || r.tracker == nil {
		return
	}
	r.mu.Lock()
	rem := r.remaining
	r.remaining = 0
	r.mu.Unlock()
	if rem > 0 {
		r.tracker.releasePendingSlots(rem)
	}
}

// RootResources is a per-root-tree leaf-locked coordinator for model.TreeBudget,
// unique-ConversationID slot reservations, active swarm ceilings, child-spawn
// rate limiting, runaway-branch circuit breaking, lock-free subtree activity
// timestamps, IdleTTL pause accounting, and lazy verifier pool metadata.
// Strict lock invariant: RootResources.mu NEVER acquires Manager.mu or any ls.mu.
type RootResources struct {
	mu                  sync.RWMutex
	rootSwarmID         string
	maxTreeMembers      int
	maxActiveSwarms     int
	maxConcurrentActive int

	// Unique member & active swarm accounting
	memberRefs      map[string]map[string]struct{} // uniqueID -> set of swarmIDs
	pendingSlots    int
	activeSwarms    map[string]struct{}
	activeExecConvs map[string]map[string]struct{} // uniqueID -> set of "swarmID:taskName"

	// Immutable parent topology + lock-free atomic activity timestamps
	parentID             map[string]string
	lastActivityUnixNano map[string]*atomic.Int64
	swarmActivityMirrors map[string]*atomic.Int64 // mirrors liveSwarm.lastActivityUnixNano

	// IdleTTL pause-aware accrual state
	idleAccrued     map[string]time.Duration
	idleLastSeenAct map[string]int64
	idleLastPollAt  map[string]time.Time

	// Shared root model.TreeBudget pool + NX-4 chargeledger ScopeLedger + optional child caps + O(1) incremental token cache
	budget             model.TreeBudget
	scopeLedger        *chargeledger.ScopeLedger
	childCaps          map[string]*childBudgetCap
	remoteTokens       map[string]uint64
	treeConvs          map[string]struct{}
	cachedRemoteTokens uint64
	cachedLocalTokens  uint64
	localConvTokens    map[string]uint64
	pendingLocalConvs  map[string]struct{}
	syncedUT           TokenUsageSource
	syncedUTEpoch      uint64

	// Child-spawn token bucket (burst 20, refill 10/sec)
	bucketTokens float64
	bucketBurst  float64
	bucketRefill float64
	bucketLast   time.Time

	// Per-parent runaway-branch breaker (>=10 consecutive 0-task exits in 10s)
	parentFailTimes    map[string][]time.Time
	parentBreakerUntil map[string]time.Time

	// Leaf verifierPoolState mirror (zero parent ls.mu or Manager.mu on child witness selection)

	poolCoordConv     map[string]string
	poolVerifiers     map[string]map[string]*PoolVerifierInfo
	poolScaleInFlight map[string]*atomic.Bool
	poolScaleLastAt   map[string]time.Time
}

func NewRootResources(rootSwarmID string, policy model.RecursionPolicy, budget model.TreeBudget, now time.Time) *RootResources {
	p := policy
	if now.IsZero() {
		now = time.Now().UTC()
	}
	sl, _ := newScopeLedgerForRoot(rootSwarmID, budget.MaxTokens)
	return &RootResources{
		rootSwarmID:          rootSwarmID,
		maxTreeMembers:       p.MaxTreeMembers,
		maxActiveSwarms:      p.MaxActiveSwarms,
		maxConcurrentActive:  p.MaxConcurrentActive,
		memberRefs:           make(map[string]map[string]struct{}),
		activeSwarms:         make(map[string]struct{}),
		activeExecConvs:      make(map[string]map[string]struct{}),
		parentID:             make(map[string]string),
		lastActivityUnixNano: make(map[string]*atomic.Int64),
		swarmActivityMirrors: make(map[string]*atomic.Int64),
		idleAccrued:          make(map[string]time.Duration),
		idleLastSeenAct:      make(map[string]int64),
		idleLastPollAt:       make(map[string]time.Time),
		budget:               budget,
		scopeLedger:          sl,
		childCaps:            make(map[string]*childBudgetCap),
		remoteTokens:         make(map[string]uint64),
		treeConvs:            make(map[string]struct{}),
		localConvTokens:      make(map[string]uint64),
		pendingLocalConvs:    make(map[string]struct{}),
		bucketTokens:         float64(model.DefaultChildSpawnBurst),
		bucketBurst:          float64(model.DefaultChildSpawnBurst),
		bucketRefill:         float64(model.DefaultChildSpawnRefillPerSec),
		bucketLast:           now,
		parentFailTimes:      make(map[string][]time.Time),
		parentBreakerUntil:   make(map[string]time.Time),
		poolCoordConv:        make(map[string]string),
		poolVerifiers:        make(map[string]map[string]*PoolVerifierInfo),
		poolScaleInFlight:    make(map[string]*atomic.Bool),
		poolScaleLastAt:      make(map[string]time.Time),
	}
}

func (t *RootResources) RegisterSwarm(swarmID, parentSwarmID string, lsAct *atomic.Int64, active bool, now time.Time) {
	if t == nil || swarmID == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ns := now.UnixNano()
	t.mu.Lock()
	if parentSwarmID != "" {
		t.parentID[swarmID] = parentSwarmID
	}
	act := t.lastActivityUnixNano[swarmID]
	if act == nil {
		act = &atomic.Int64{}
		act.Store(ns)
		t.lastActivityUnixNano[swarmID] = act
	} else if act.Load() < ns {
		act.Store(ns)
	}
	if lsAct != nil {
		t.swarmActivityMirrors[swarmID] = lsAct
		if lsAct.Load() < ns {
			lsAct.Store(ns)
		}
	}
	if active {
		t.activeSwarms[swarmID] = struct{}{}
	}
	if _, seen := t.idleLastSeenAct[swarmID]; !seen {
		t.idleLastSeenAct[swarmID] = act.Load()
		t.idleLastPollAt[swarmID] = now
	}
	t.mu.Unlock()
}

func (t *RootResources) ReserveActiveSwarm(swarmID string) error {
	if t == nil || swarmID == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, exists := t.activeSwarms[swarmID]; exists {
		return nil
	}
	limit := t.maxActiveSwarms
	if limit <= 0 {
		limit = model.DefaultMaxActiveSwarmsPerTree
	}
	if len(t.activeSwarms) >= limit {
		return fmt.Errorf("active swarm limit reached (%d/%d active swarms in tree %s)", len(t.activeSwarms), limit, t.rootSwarmID)
	}
	t.activeSwarms[swarmID] = struct{}{}
	return nil
}

func (t *RootResources) ReleaseActiveSwarm(swarmID string) {
	if t == nil || swarmID == "" {
		return
	}
	t.mu.Lock()
	delete(t.activeSwarms, swarmID)
	delete(t.idleAccrued, swarmID)
	delete(t.idleLastSeenAct, swarmID)
	delete(t.idleLastPollAt, swarmID)
	t.mu.Unlock()
}

func (t *RootResources) IsSwarmActive(swarmID string) bool {
	if t == nil || swarmID == "" {
		return false
	}
	t.mu.RLock()
	_, ok := t.activeSwarms[swarmID]
	t.mu.RUnlock()
	return ok
}

func (t *RootResources) ActiveSwarmCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.activeSwarms)
	t.mu.RUnlock()
	return n
}

func (t *RootResources) ActiveChildCount(parentSwarmID string) int {
	if t == nil || parentSwarmID == "" {
		return 0
	}
	t.mu.RLock()
	count := 0
	for cid := range t.activeSwarms {
		if t.parentID[cid] == parentSwarmID {
			count++
		}
	}
	t.mu.RUnlock()
	return count
}

// ReserveTreeMemberSlots atomically reserves pendingCount unique member slots
// against MaxTreeMembers BEFORE calling StartCascade or RegisterRemoteMember.
func (t *RootResources) ReserveTreeMemberSlots(pendingCount int) (*SlotReservation, error) {
	if t == nil || pendingCount <= 0 {
		return &SlotReservation{}, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	limit := t.maxTreeMembers
	if limit <= 0 {
		limit = model.DefaultMaxTreeMembers
	}
	if len(t.memberRefs)+t.pendingSlots+pendingCount > limit {
		return nil, fmt.Errorf("tree member limit exceeded: %d unique + %d pending + %d requested > max_tree_members %d (root=%s)",
			len(t.memberRefs), t.pendingSlots, pendingCount, limit, t.rootSwarmID)
	}
	t.pendingSlots += pendingCount
	return &SlotReservation{tracker: t, remaining: pendingCount}, nil
}

func (t *RootResources) commitSlot(swarmID, uniqueID string) {
	if t == nil {
		return
	}
	uniqueID = strings.TrimSpace(uniqueID)
	t.mu.Lock()
	if t.pendingSlots > 0 {
		t.pendingSlots--
	}
	if uniqueID != "" && swarmID != "" {
		t.addMemberRefLocked(swarmID, uniqueID)
	}
	t.mu.Unlock()
}

func (t *RootResources) releasePendingSlots(n int) {
	if t == nil || n <= 0 {
		return
	}
	t.mu.Lock()
	t.pendingSlots -= n
	if t.pendingSlots < 0 {
		t.pendingSlots = 0
	}
	t.mu.Unlock()
}

func (t *RootResources) addMemberRefLocked(swarmID, uniqueID string) {
	if uniqueID == "" || swarmID == "" {
		return
	}
	refs := t.memberRefs[uniqueID]
	if refs == nil {
		refs = make(map[string]struct{})
		t.memberRefs[uniqueID] = refs
	}
	refs[swarmID] = struct{}{}
	t.treeConvs[uniqueID] = struct{}{}
	if _, isRemote := t.remoteTokens[uniqueID]; !isRemote {
		if _, tracked := t.localConvTokens[uniqueID]; !tracked {
			if t.pendingLocalConvs == nil {
				t.pendingLocalConvs = make(map[string]struct{})
			}
			t.pendingLocalConvs[uniqueID] = struct{}{}
		}
	}
	if capRec := t.childCaps[swarmID]; capRec != nil {
		if capRec.Convs == nil {
			capRec.Convs = make(map[string]struct{})
		}
		capRec.Convs[uniqueID] = struct{}{}
	}
}

func (t *RootResources) RegisterExistingMember(swarmID, uniqueID string) {
	if t == nil || swarmID == "" || strings.TrimSpace(uniqueID) == "" {
		return
	}
	t.mu.Lock()
	t.addMemberRefLocked(swarmID, strings.TrimSpace(uniqueID))
	t.mu.Unlock()
}

func (t *RootResources) DetachMember(swarmID, uniqueID string) {
	if t == nil || swarmID == "" || strings.TrimSpace(uniqueID) == "" {
		return
	}
	uniqueID = strings.TrimSpace(uniqueID)
	t.mu.Lock()
	if refs := t.memberRefs[uniqueID]; refs != nil {
		delete(refs, swarmID)
		if len(refs) == 0 {
			delete(t.memberRefs, uniqueID)
		}
	}
	t.mu.Unlock()
}

func (t *RootResources) UniqueMemberCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.memberRefs) + t.pendingSlots
	t.mu.RUnlock()
	return n
}

func (t *RootResources) PendingSlotCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := t.pendingSlots
	t.mu.RUnlock()
	return n
}

func (t *RootResources) TryAcquireConcurrentActive(swarmID, convID, key string) bool {
	if t == nil || strings.TrimSpace(convID) == "" {
		return true
	}
	fullKey := swarmID + ":" + key
	t.mu.Lock()
	defer t.mu.Unlock()
	if refs, exists := t.activeExecConvs[convID]; exists {
		refs[fullKey] = struct{}{}
		return true
	}
	limit := t.maxConcurrentActive
	if limit <= 0 {
		limit = model.DefaultMaxConcurrentActive
	}
	if len(t.activeExecConvs) >= limit {
		return false
	}
	t.activeExecConvs[convID] = map[string]struct{}{fullKey: {}}
	return true
}

func (t *RootResources) ReleaseConcurrentActive(swarmID, convID, key string) {
	if t == nil || strings.TrimSpace(convID) == "" {
		return
	}
	fullKey := swarmID + ":" + key
	t.mu.Lock()
	if refs := t.activeExecConvs[convID]; refs != nil {
		delete(refs, fullKey)
		if len(refs) == 0 {
			delete(t.activeExecConvs, convID)
		}
	}
	t.mu.Unlock()
}

func (t *RootResources) ReleaseSwarmConcurrentActive(swarmID string) {
	if t == nil || swarmID == "" {
		return
	}
	prefix := swarmID + ":"
	t.mu.Lock()
	for cid, refs := range t.activeExecConvs {
		for k := range refs {
			if strings.HasPrefix(k, prefix) {
				delete(refs, k)
			}
		}
		if len(refs) == 0 {
			delete(t.activeExecConvs, cid)
		}
	}
	t.mu.Unlock()
}

func (t *RootResources) ConcurrentActiveCount() int {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	n := len(t.activeExecConvs)
	t.mu.RUnlock()
	return n
}

// AllowChildSpawn enforces the per-root child-spawn token bucket (burst 20, refill 10/sec).
func (t *RootResources) AllowChildSpawn(now time.Time) error {
	if t == nil {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.bucketLast.IsZero() && now.After(t.bucketLast) {
		elapsed := now.Sub(t.bucketLast).Seconds()
		t.bucketTokens += elapsed * t.bucketRefill
		if t.bucketTokens > t.bucketBurst {
			t.bucketTokens = t.bucketBurst
		}
		t.bucketLast = now
	} else if t.bucketLast.IsZero() {
		t.bucketLast = now
	}
	if t.bucketTokens < 1.0 {
		return fmt.Errorf("child swarm spawn rate limit exceeded (burst=%d refill=%d/s on root %s)",
			int(t.bucketBurst), int(t.bucketRefill), t.rootSwarmID)
	}
	t.bucketTokens -= 1.0
	return nil
}

// RecordChildOutcome updates the per-parent runaway-branch circuit breaker:
// >= 10 consecutive child exits/prunes with 0 completed tasks within 10s pauses
// further sprouting from that parent. Any child completing >= 1 task resets it.
func (t *RootResources) RecordChildOutcome(parentSwarmID string, completedTasks int, now time.Time) bool {
	return t.RecordChildOutcomeWithDisposition(parentSwarmID, completedTasks, "", now)
}

// RecordChildOutcomeWithDisposition updates the per-parent runaway-branch circuit breaker
// while exempting intentional model.PruneDispositionTournamentEliminated prunes from
// counting toward model.RunawayChildFailThreshold.
func (t *RootResources) RecordChildOutcomeWithDisposition(parentSwarmID string, completedTasks int, disposition string, now time.Time) bool {
	if t == nil || parentSwarmID == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(disposition), model.PruneDispositionTournamentEliminated) {
		return false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if completedTasks > 0 {
		delete(t.parentFailTimes, parentSwarmID)
		delete(t.parentBreakerUntil, parentSwarmID)
		return false
	}
	cutoff := now.Add(-model.RunawayChildFailWindow)
	prev := t.parentFailTimes[parentSwarmID]
	kept := prev[:0]
	for _, ts := range prev {
		if !ts.Before(cutoff) {
			kept = append(kept, ts)
		}
	}
	kept = append(kept, now)
	t.parentFailTimes[parentSwarmID] = kept
	if len(kept) >= model.RunawayChildFailThreshold {
		t.parentBreakerUntil[parentSwarmID] = now.Add(model.RunawayChildFailWindow)
		return true
	}
	return false
}

// CheckParentBreaker returns an error if parentSwarmID's runaway-branch breaker is tripped.
func (t *RootResources) CheckParentBreaker(parentSwarmID string, now time.Time) error {
	if t == nil || parentSwarmID == "" {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if until, ok := t.parentBreakerUntil[parentSwarmID]; ok {
		if now.Before(until) {
			return fmt.Errorf("runaway-branch breaker tripped for parent %s (>= %d consecutive 0-task child exits within %s; retry after %s)",
				parentSwarmID, model.RunawayChildFailThreshold, model.RunawayChildFailWindow, until.Format(time.RFC3339))
		}
		delete(t.parentBreakerUntil, parentSwarmID)
		delete(t.parentFailTimes, parentSwarmID)
	}
	return nil
}

// TouchSubtreeActivity bumps lastActivityUnixNano for swarmID and every ancestor up
// to the root strictly via RLock + atomic max-CAS (acquires ZERO ls.mu locks!).
func (t *RootResources) TouchSubtreeActivity(swarmID string, now time.Time) {
	if t == nil || swarmID == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	ns := now.UnixNano()
	t.mu.RLock()
	cur := swarmID
	for hops := 0; cur != "" && hops <= model.HardMaxRecursionDepth+1; hops++ {
		if ptr := t.lastActivityUnixNano[cur]; ptr != nil {
			atomicMaxInt64(ptr, ns)
		}
		if mirror := t.swarmActivityMirrors[cur]; mirror != nil {
			atomicMaxInt64(mirror, ns)
		}
		cur = t.parentID[cur]
	}
	t.mu.RUnlock()
}

func atomicMaxInt64(dst *atomic.Int64, val int64) {
	for {
		cur := dst.Load()
		if val <= cur {
			return
		}
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}

func (t *RootResources) LastActivityUnixNano(swarmID string) int64 {
	if t == nil || swarmID == "" {
		return 0
	}
	t.mu.RLock()
	ptr := t.lastActivityUnixNano[swarmID]
	t.mu.RUnlock()
	if ptr == nil {
		return 0
	}
	return ptr.Load()
}

// AdvanceIdleAndCheckExpired updates pause-aware idle TTL accrual for swarmID:
//   - If subtree activity advanced since last check, idle accrual resets to 0.
//   - If paused (child swarm is purely admission-queued behind NECTERE_MAX_LOCAL_ACTIVE,
//     MaxConcurrentActive, AIMD, waiting_gate, or waiting_paths), accrual does not advance.
//   - Otherwise accrues (now - lastPollAt) and returns expired=true once accrued >= idleTTL.
func (t *RootResources) AdvanceIdleAndCheckExpired(swarmID string, now time.Time, idleTTL time.Duration, paused bool) (bool, time.Duration) {
	if t == nil || swarmID == "" || idleTTL <= 0 {
		return false, 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var actNs int64
	if ptr := t.lastActivityUnixNano[swarmID]; ptr != nil {
		actNs = ptr.Load()
	}
	lastSeen, hasSeen := t.idleLastSeenAct[swarmID]
	if !hasSeen || actNs > lastSeen {
		t.idleLastSeenAct[swarmID] = actNs
		t.idleAccrued[swarmID] = 0
		t.idleLastPollAt[swarmID] = now
		return false, 0
	}
	lastPoll := t.idleLastPollAt[swarmID]
	if lastPoll.IsZero() {
		t.idleLastPollAt[swarmID] = now
		return false, t.idleAccrued[swarmID]
	}
	if now.After(lastPoll) {
		if !paused {
			t.idleAccrued[swarmID] += now.Sub(lastPoll)
		}
		t.idleLastPollAt[swarmID] = now
	}
	acc := t.idleAccrued[swarmID]
	return acc >= idleTTL, acc
}

// --- Shared Root model.TreeBudget Pool ---

func (t *RootResources) SetRootBudget(b model.TreeBudget) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.budget = b
	if b.MaxTokens > 0 && t.scopeLedger == nil {
		if sl, err := newScopeLedgerForRoot(t.rootSwarmID, b.MaxTokens); err == nil {
			t.scopeLedger = sl
		}
	}
	t.syncBudgetLedgerFieldsLocked()
	t.mu.Unlock()
}

func (t *RootResources) BudgetSnapshot() model.TreeBudget {
	if t == nil {
		return model.TreeBudget{}
	}
	t.mu.RLock()
	b := t.budget
	t.mu.RUnlock()
	return b
}

// LiveUsedTokens returns the current monotonic sum of tracked local high-water
// and remote token counts without mutating t.budget or consuming Warned80.
func (t *RootResources) LiveUsedTokens(ut TokenUsageSource) uint64 {
	if t == nil {
		return 0
	}
	var utEpoch uint64
	if ut != nil {
		utEpoch = ut.TokenEpoch()
	}
	t.mu.RLock()
	fastHit := ut == nil || (t.syncedUT == ut && t.syncedUTEpoch == utEpoch && len(t.pendingLocalConvs) == 0)
	if fastHit {
		total := t.cachedLocalTokens + t.cachedRemoteTokens
		if t.budget.UsedTokens > total {
			total = t.budget.UsedTokens
		}
		t.mu.RUnlock()
		return total
	}
	t.mu.RUnlock()

	t.mu.Lock()
	total := t.syncLocalTokensLocked(ut)
	if t.budget.UsedTokens > total {
		total = t.budget.UsedTokens
	}
	t.mu.Unlock()
	return total
}

func (t *RootResources) RegisterChildBudget(childSwarmID string, b model.TreeBudget) {
	if t == nil || childSwarmID == "" {
		return
	}
	if b.OptionalCapTokens == 0 && b.OptionalCapUnits == 0 {
		return
	}
	t.mu.Lock()
	t.childCaps[childSwarmID] = &childBudgetCap{
		BaselineTokens:    b.BaselineTokens,
		OptionalCapTokens: b.OptionalCapTokens,
		OptionalCapUnits:  b.OptionalCapUnits,
		Convs:             make(map[string]struct{}),
	}
	t.mu.Unlock()
}

func (t *RootResources) RecordWeightedUnits(swarmID string, w uint64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.budget.UsedWeightedUnits += w
	if capRec := t.childCaps[swarmID]; capRec != nil {
		capRec.UsedWeightedUnits += w
	}
	t.mu.Unlock()
}

func (t *RootResources) RecordRemoteTokenUsage(convID string, totalTokens uint64) {
	if t == nil || strings.TrimSpace(convID) == "" {
		return
	}
	convID = strings.TrimSpace(convID)
	t.mu.Lock()
	prev, wasRemote := t.remoteTokens[convID]
	if !wasRemote {
		if prevLocal, hadLocal := t.localConvTokens[convID]; hadLocal {
			if t.cachedLocalTokens >= prevLocal {
				t.cachedLocalTokens -= prevLocal
			} else {
				t.cachedLocalTokens = 0
			}
			delete(t.localConvTokens, convID)
		}
		delete(t.pendingLocalConvs, convID)
		t.remoteTokens[convID] = totalTokens
		t.cachedRemoteTokens += totalTokens
	} else if totalTokens > prev {
		t.remoteTokens[convID] = totalTokens
		t.cachedRemoteTokens += totalTokens - prev
	}
	t.treeConvs[convID] = struct{}{}
	t.mu.Unlock()
}

// syncLocalTokensLocked updates cachedLocalTokens in O(changed + newly_added) without
// rescanning all treeConvs when syncedUT matches ut and the bounded change ring has not wrapped.
func (t *RootResources) syncLocalTokensLocked(ut TokenUsageSource) uint64 {
	if ut == nil {
		return t.cachedLocalTokens + t.cachedRemoteTokens
	}
	utEpoch := ut.TokenEpoch()
	if t.syncedUT == ut && t.syncedUTEpoch == utEpoch && len(t.pendingLocalConvs) == 0 {
		return t.cachedLocalTokens + t.cachedRemoteTokens
	}

	if t.localConvTokens == nil {
		t.localConvTokens = make(map[string]uint64)
	}

	if t.syncedUT == ut {
		resyncFull := false
		if utEpoch != t.syncedUTEpoch {
			changes, curEpoch, ok := ut.TokenChangesSince(t.syncedUTEpoch)
			if !ok {
				resyncFull = true
			} else {
				for _, ch := range changes {
					if _, inTree := t.treeConvs[ch.ConversationID]; !inTree {
						continue
					}
					if _, isRemote := t.remoteTokens[ch.ConversationID]; isRemote {
						continue
					}
					if prev := t.localConvTokens[ch.ConversationID]; ch.Total > prev {
						t.localConvTokens[ch.ConversationID] = ch.Total
						t.cachedLocalTokens += ch.Total - prev
					}
					delete(t.pendingLocalConvs, ch.ConversationID)
				}
				t.syncedUTEpoch = curEpoch
			}
		}
		if !resyncFull {
			if len(t.pendingLocalConvs) > 0 {
				pending := make([]string, 0, len(t.pendingLocalConvs))
				for cid := range t.pendingLocalConvs {
					if _, isRemote := t.remoteTokens[cid]; isRemote {
						continue
					}
					pending = append(pending, cid)
				}
				if len(pending) > 0 {
					toks, _ := ut.TokensForConvsWithEpoch(pending)
					for _, cid := range pending {
						if tok := toks[cid]; tok > t.localConvTokens[cid] {
							t.cachedLocalTokens += tok - t.localConvTokens[cid]
							t.localConvTokens[cid] = tok
						}
					}
				}
				clear(t.pendingLocalConvs)
			}
			return t.cachedLocalTokens + t.cachedRemoteTokens
		}
	}

	// Cold start, switched UsageTracker, or change ring overflow: one-time resync.
	localConvs := make([]string, 0, len(t.treeConvs))
	for cid := range t.treeConvs {
		if _, isRemote := t.remoteTokens[cid]; isRemote {
			continue
		}
		localConvs = append(localConvs, cid)
	}
	toks, snapEpoch := ut.TokensForConvsWithEpoch(localConvs)
	for _, cid := range localConvs {
		if tok := toks[cid]; tok > t.localConvTokens[cid] {
			t.cachedLocalTokens += tok - t.localConvTokens[cid]
			t.localConvTokens[cid] = tok
		}
	}
	clear(t.pendingLocalConvs)
	t.syncedUT = ut
	t.syncedUTEpoch = snapEpoch
	return t.cachedLocalTokens + t.cachedRemoteTokens
}

func (t *RootResources) computeTotalTokensLocked(ut TokenUsageSource) uint64 {
	total := t.syncLocalTokensLocked(ut)
	if total > t.budget.UsedTokens {
		t.budget.UsedTokens = total
	}
	return t.budget.UsedTokens
}

func (t *RootResources) SyncUsageTokens(ut TokenUsageSource) (used uint64, maxTok uint64, crossed80 bool, exceeded bool) {
	if t == nil {
		return 0, 0, false, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	used = t.computeTotalTokensLocked(ut)
	maxTok = t.budget.MaxTokens
	hit80 := (t.budget.MaxTokens > 0 && used*100 >= t.budget.MaxTokens*80) ||
		(t.budget.MaxWeightedUnits > 0 && t.budget.UsedWeightedUnits*100 >= t.budget.MaxWeightedUnits*80)
	if hit80 && !t.budget.Warned80 {
		t.budget.Warned80 = true
		crossed80 = true
	}
	exceeded = (t.budget.MaxTokens > 0 && used >= t.budget.MaxTokens) ||
		(t.budget.MaxWeightedUnits > 0 && t.budget.UsedWeightedUnits >= t.budget.MaxWeightedUnits)
	return used, maxTok, crossed80, exceeded
}

func (t *RootResources) IsBudgetExceeded(swarmID string, ut TokenUsageSource) (bool, string) {
	if t == nil {
		return false, ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	used := t.computeTotalTokensLocked(ut)
	if t.budget.MaxTokens > 0 && used >= t.budget.MaxTokens {
		return true, fmt.Sprintf("root tree token budget exceeded (%d/%d tokens on root %s)", used, t.budget.MaxTokens, t.rootSwarmID)
	}
	if t.budget.MaxWeightedUnits > 0 && t.budget.UsedWeightedUnits >= t.budget.MaxWeightedUnits {
		return true, fmt.Sprintf("root tree weighted unit budget exceeded (%d/%d units on root %s)", t.budget.UsedWeightedUnits, t.budget.MaxWeightedUnits, t.rootSwarmID)
	}
	if capRec := t.childCaps[swarmID]; capRec != nil {
		if capRec.OptionalCapUnits > 0 && capRec.UsedWeightedUnits >= capRec.OptionalCapUnits {
			return true, fmt.Sprintf("child swarm %s optional weighted unit cap exceeded (%d/%d units)", swarmID, capRec.UsedWeightedUnits, capRec.OptionalCapUnits)
		}
		if capRec.OptionalCapTokens > 0 {
			var childUsed uint64
			for cid := range capRec.Convs {
				if rTok, ok := t.remoteTokens[cid]; ok {
					childUsed += rTok
				} else {
					childUsed += t.localConvTokens[cid]
				}
			}
			var delta uint64
			if childUsed > capRec.BaselineTokens {
				delta = childUsed - capRec.BaselineTokens
			}
			if delta >= capRec.OptionalCapTokens {
				return true, fmt.Sprintf("child swarm %s optional token cap exceeded (%d/%d tokens above baseline)", swarmID, delta, capRec.OptionalCapTokens)
			}
		}
	}
	return false, ""
}

// --- Leaf verifierPoolState Mirror ---

func (t *RootResources) PoolCoordConv(poolSwarmID string) string {
	if t == nil || poolSwarmID == "" {
		return ""
	}
	t.mu.RLock()
	c := t.poolCoordConv[poolSwarmID]
	t.mu.RUnlock()
	return c
}

func (t *RootResources) UpsertPoolVerifier(poolSwarmID string, info PoolVerifierInfo) {
	if t == nil || poolSwarmID == "" || info.Name == "" {
		return
	}
	t.mu.Lock()
	byName := t.poolVerifiers[poolSwarmID]
	if byName == nil {
		byName = make(map[string]*PoolVerifierInfo)
		t.poolVerifiers[poolSwarmID] = byName
	}
	if prev := byName[info.Name]; prev != nil {
		// Preserve live InFlight / ReviewsCompleted counters when metadata refreshes.
		if info.InFlight == 0 {
			info.InFlight = prev.InFlight
		}
		if info.ReviewsCompleted < prev.ReviewsCompleted {
			info.ReviewsCompleted = prev.ReviewsCompleted
		}
	}
	cp := info
	byName[info.Name] = &cp
	t.mu.Unlock()
}

func (t *RootResources) MarkPoolVerifierKilled(poolSwarmID, memberName string) {
	if t == nil || poolSwarmID == "" || memberName == "" {
		return
	}
	t.mu.Lock()
	if byName := t.poolVerifiers[poolSwarmID]; byName != nil {
		if v := byName[memberName]; v != nil {
			v.Killed = true
		}
	}
	t.mu.Unlock()
}

func (t *RootResources) ListPoolVerifiers(poolSwarmID string) []PoolVerifierInfo {
	if t == nil || poolSwarmID == "" {
		return nil
	}
	t.mu.RLock()
	byName := t.poolVerifiers[poolSwarmID]
	out := make([]PoolVerifierInfo, 0, len(byName))
	for _, v := range byName {
		if v != nil && !v.Killed {
			out = append(out, *v)
		}
	}
	t.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (t *RootResources) AdjustPoolVerifierInFlight(poolSwarmID, memberName string, delta int) {
	if t == nil || poolSwarmID == "" || memberName == "" || delta == 0 {
		return
	}
	t.mu.Lock()
	if byName := t.poolVerifiers[poolSwarmID]; byName != nil {
		if v := byName[memberName]; v != nil {
			v.InFlight += delta
			if v.InFlight < 0 {
				v.InFlight = 0
			}
		}
	}
	t.mu.Unlock()
}

func (t *RootResources) IncrementPoolVerifierCompleted(poolSwarmID, memberName string) {
	if t == nil || poolSwarmID == "" || memberName == "" {
		return
	}
	t.mu.Lock()
	if byName := t.poolVerifiers[poolSwarmID]; byName != nil {
		if v := byName[memberName]; v != nil {
			v.ReviewsCompleted++
			if v.InFlight > 0 {
				v.InFlight--
			}
		}
	}
	t.mu.Unlock()
}

// TryBeginPoolAutoScale enforces the per-(poolSwarmID, family) atomic inFlight gate,
// 30s cooldown, and model.MaxPoolVerifiersPerFamily (8) ceiling.
func (t *RootResources) TryBeginPoolAutoScale(poolSwarmID, family string, now time.Time) (bool, func(), string, int) {
	if t == nil || poolSwarmID == "" || family == "" {
		return false, nil, "", 0
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	key := poolSwarmID + ":" + family
	t.mu.Lock()
	gate := t.poolScaleInFlight[key]
	if gate == nil {
		gate = &atomic.Bool{}
		t.poolScaleInFlight[key] = gate
	}
	lastAt := t.poolScaleLastAt[key]
	if !lastAt.IsZero() && now.Sub(lastAt) < model.LazyVerifierAutoScaleCooldown {
		t.mu.Unlock()
		return false, nil, "", 0
	}
	famCount := 0
	for _, v := range t.poolVerifiers[poolSwarmID] {
		if v != nil && !v.Killed && v.ModelFamily == family {
			famCount++
		}
	}
	if famCount >= model.MaxPoolVerifiersPerFamily {
		t.mu.Unlock()
		return false, nil, "", famCount
	}
	if !gate.CompareAndSwap(false, true) {
		t.mu.Unlock()
		return false, nil, "", famCount
	}
	t.poolScaleLastAt[key] = now
	coordConv := t.poolCoordConv[poolSwarmID]
	t.mu.Unlock()
	return true, func() { gate.Store(false) }, coordConv, famCount
}

func (t *RootResources) ConcurrentActiveLimit() int {
	if t == nil {
		return 0
	}
	return t.maxConcurrentActive
}
func (t *RootResources) SetPoolCoordinator(poolSwarmID, conversationID string) {
	if t == nil || poolSwarmID == "" || conversationID == "" {
		return
	}
	t.mu.Lock()
	t.poolCoordConv[poolSwarmID] = conversationID
	t.mu.Unlock()
}

// Conversations returns a detached set of conversation identities tracked by this tree.
func (t *RootResources) Conversations() []string {
	if t == nil {
		return nil
	}
	t.mu.RLock()
	out := make([]string, 0, len(t.treeConvs))
	for id := range t.treeConvs {
		out = append(out, id)
	}
	t.mu.RUnlock()
	sort.Strings(out)
	return out
}
func (t *RootResources) RemoteTokensForConvs(ids []string) uint64 {
	if t == nil {
		return 0
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	var total uint64
	for _, id := range ids {
		total += t.remoteTokens[id]
	}
	return total
}

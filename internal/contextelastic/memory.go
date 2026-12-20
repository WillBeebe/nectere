package contextelastic

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"
)

// BackingStore resolves authorized original payloads for L3 recovery without
// storing raw content in working-set metadata. Implementations must not extend
// retention or persist payloads under ZDR/NoStore policies.
type BackingStore interface {
	FetchExact(handle ScopeHandle, sourceVersion uint64) ([]byte, bool, error)
}

// MemoryBackingStore is an optional in-memory BackingStore for deterministic
// offline recovery tests and direct-driver projections.
type MemoryBackingStore struct {
	entries map[backingKey][]byte
}

type backingKey struct {
	handleID string
	version  uint64
}

// NewMemoryBackingStore creates an empty in-memory backing store.
func NewMemoryBackingStore() *MemoryBackingStore {
	return &MemoryBackingStore{entries: make(map[backingKey][]byte)}
}

// Put stores an immutable copy of payload for handle and sourceVersion unless
// zero-retention/no-store forbids caching.
func (s *MemoryBackingStore) Put(handle ScopeHandle, sourceVersion uint64, payload []byte) error {
	if err := handle.Validate(); err != nil {
		return err
	}
	if sourceVersion == 0 {
		return fmt.Errorf("%w: source_version must be >= 1", ErrInvalidRecord)
	}
	if handle.ZeroRetention || handle.NoStore {
		return fmt.Errorf("%w: zero-retention/no-store handle %s cannot be cached in backing store", ErrPolicyDenied, handle.HandleID)
	}
	if s.entries == nil {
		s.entries = make(map[backingKey][]byte)
	}
	s.entries[backingKey{handleID: handle.HandleID, version: sourceVersion}] = slices.Clone(payload)
	return nil
}

// FetchExact returns a copy of the exact versioned payload if present.
func (s *MemoryBackingStore) FetchExact(handle ScopeHandle, sourceVersion uint64) ([]byte, bool, error) {
	if s == nil || s.entries == nil {
		return nil, false, nil
	}
	raw, ok := s.entries[backingKey{handleID: handle.HandleID, version: sourceVersion}]
	if !ok {
		return nil, false, nil
	}
	return slices.Clone(raw), true, nil
}

// AuthzContext carries live authorization and retention context rechecked on
// every materialization or L4 publication.
type AuthzContext struct {
	Now                  time.Time
	CallerScopeID        string
	CallerRole           string
	CallerPurpose        string
	HostZDR              bool
	HostNoStore          bool
	AllowRetentionExtend bool
}

// AuthzChecker validates handle, caller, retention, and ZDR invariants.
type AuthzChecker struct{}

// CheckPersist enforces zero-data-retention and no-store policies before caching
// or persisting any backing payload or derived artifact.
func (AuthzChecker) CheckPersist(handle ScopeHandle, ctx AuthzContext) error {
	if err := handle.Validate(); err != nil {
		return err
	}
	if ctx.AllowRetentionExtend {
		return fmt.Errorf("%w: retention extension is forbidden", ErrPolicyDenied)
	}
	if handle.ZeroRetention || handle.NoStore || ctx.HostZDR || ctx.HostNoStore {
		return fmt.Errorf("%w: zero-retention/no-store forbids extra persistence for %s", ErrPolicyDenied, handle.HandleID)
	}
	return nil
}

// CheckMaterialize intersects origin permissions, caller scope/role/purpose,
// expiry, revocation, and ZDR/no-store constraints. Missing/expired evidence
// never extends retention.
func (AuthzChecker) CheckMaterialize(handle ScopeHandle, ctx AuthzContext) error {
	if err := handle.CanMaterialize(ctx.Now, ctx.CallerScopeID, ctx.CallerRole, ctx.CallerPurpose); err != nil {
		return err
	}
	if ctx.AllowRetentionExtend {
		return fmt.Errorf("%w: retention extension is forbidden", ErrPolicyDenied)
	}
	if (handle.ZeroRetention || ctx.HostZDR) && !handle.ExpiresAt.IsZero() && ctx.Now.After(handle.ExpiresAt) {
		return fmt.Errorf("%w: zero-retention handle %s expired", ErrAuthorityDenied, handle.HandleID)
	}
	return nil
}

// ProtocolGroup represents an atomic interaction unit (such as an assistant
// tool_use message and all paired tool responses, errors, and parallel calls).
type ProtocolGroup struct {
	GroupID           string   `json:"group_id"`
	BlockIDs          []string `json:"block_ids"`
	ExpectedResponses int      `json:"expected_responses"`
	ReceivedResponses int      `json:"received_responses"`
	HasErrorResponse  bool     `json:"has_error_response,omitempty"`
	Complete          bool     `json:"complete"`
}

// Validate checks group ID, opaque member block IDs, and completion consistency.
func (g ProtocolGroup) Validate() error {
	if err := ValidateOpaqueToken("protocol_group.group_id", g.GroupID, true); err != nil {
		return err
	}
	if g.ExpectedResponses < 0 || g.ReceivedResponses < 0 {
		return fmt.Errorf("%w: protocol_group response counts must be >= 0", ErrInvalidRecord)
	}
	if len(g.BlockIDs) == 0 {
		return fmt.Errorf("%w: protocol_group %s must reference at least one block", ErrInvalidRecord, g.GroupID)
	}
	for i, id := range g.BlockIDs {
		if err := ValidateOpaqueToken(fmt.Sprintf("protocol_group.block_ids[%d]", i), id, true); err != nil {
			return err
		}
	}
	if g.Complete && g.ReceivedResponses < g.ExpectedResponses {
		return fmt.Errorf("%w: protocol_group %s marked complete with pending responses (%d < %d)",
			ErrInvalidRecord, g.GroupID, g.ReceivedResponses, g.ExpectedResponses)
	}
	return nil
}

// IsAtomicComplete reports whether the group is whole and safe from splitting.
func (g ProtocolGroup) IsAtomicComplete() bool {
	return g.Complete && g.ReceivedResponses >= g.ExpectedResponses
}

// Clone returns a deep copy of g.
func (g ProtocolGroup) Clone() ProtocolGroup {
	out := g
	out.BlockIDs = slices.Clone(g.BlockIDs)
	return out
}

// MemoryRecord wraps BlockMeta with non-raw lifecycle tracking metadata.
type MemoryRecord struct {
	Meta             BlockMeta `json:"meta"`
	SourceKey        string    `json:"source_key"`
	Historical       bool      `json:"historical,omitempty"`
	ProtectUntilTurn uint64    `json:"protect_until_turn,omitempty"`
	RestoreCount     int       `json:"restore_count,omitempty"`
	MissCount        int       `json:"miss_count,omitempty"`
}

// Clone returns a deep copy of r.
func (r MemoryRecord) Clone() MemoryRecord {
	out := r
	out.Meta = r.Meta.Clone()
	return out
}

// MemoryPolicyConfig bounds cooldowns, retry limits, and protection windows.
type MemoryPolicyConfig struct {
	RestoreCooldown       time.Duration
	MaxRestoreRetries     int
	RepeatedMissThreshold int
	PostRestoreProtect    uint64
}

// DefaultMemoryPolicyConfig returns conservative default memory safety bounds.
func DefaultMemoryPolicyConfig() MemoryPolicyConfig {
	return MemoryPolicyConfig{
		RestoreCooldown:       30 * time.Second,
		MaxRestoreRetries:     3,
		RepeatedMissThreshold: 2,
		PostRestoreProtect:    4,
	}
}

// RestoreRequest requests authorized exact-version evidence recovery.
type RestoreRequest struct {
	Now                   time.Time
	BlockID               string
	ExpectedSourceVersion uint64
	Authz                 AuthzContext
	CurrentTurn           uint64
	Reason                ReasonCode
}

// RestoreResult reports the outcome of an authorized recovery attempt without
// fabricating missing or expired data.
type RestoreResult struct {
	Block               BlockMeta  `json:"block"`
	Payload             []byte     `json:"-"`
	Trust               TrustClass `json:"trust"`
	ExactVersionMatched bool       `json:"exact_version_matched"`
	Historical          bool       `json:"historical"`
	CooldownActive      bool       `json:"cooldown_active,omitempty"`
	EvictionDisabled    bool       `json:"eviction_disabled,omitempty"`
	Missing             bool       `json:"missing,omitempty"`
	CostTokens          int64      `json:"cost_tokens"`
}

// L4ApprovalRequest gates publication into L4 persistent verified lessons.
// Evicted material never flows automatically into L4.
type L4ApprovalRequest struct {
	BlockID         string
	LessonID        string
	ScopeID         string
	Trust           TrustClass
	Approved        bool
	VerifiedOutcome bool
	NotHeldOutEval  bool
	ZeroRetention   bool
	NoStore         bool
	Now             time.Time
	ExpiresAt       time.Time
	Summary         string
}

// L4Lesson records an approved, scoped, expiring verified L4 entry.
type L4Lesson struct {
	LessonID   string     `json:"lesson_id"`
	ScopeID    string     `json:"scope_id"`
	BlockID    string     `json:"block_id"`
	Trust      TrustClass `json:"trust"`
	Summary    string     `json:"summary"`
	ApprovedAt time.Time  `json:"approved_at"`
	ExpiresAt  time.Time  `json:"expires_at"`
}

// MemoryInventory is a versioned copy-on-write L0-L4 working-set inventory.
// Reads and snapshots are isolated from subsequent mutations.
type MemoryInventory struct {
	revision        uint64
	cfg             MemoryPolicyConfig
	authz           AuthzChecker
	records         map[string]MemoryRecord
	order           []string
	groups          map[string]ProtocolGroup
	evictionBlocked map[string]bool
	lastRestoreAt   map[string]time.Time
	l4Lessons       map[string]L4Lesson
}

// NewMemoryInventory initializes a clean versioned L0-L4 inventory.
func NewMemoryInventory(cfg MemoryPolicyConfig) *MemoryInventory {
	if cfg.RestoreCooldown <= 0 {
		cfg.RestoreCooldown = DefaultMemoryPolicyConfig().RestoreCooldown
	}
	if cfg.MaxRestoreRetries <= 0 {
		cfg.MaxRestoreRetries = DefaultMemoryPolicyConfig().MaxRestoreRetries
	}
	if cfg.RepeatedMissThreshold <= 0 {
		cfg.RepeatedMissThreshold = DefaultMemoryPolicyConfig().RepeatedMissThreshold
	}
	if cfg.PostRestoreProtect == 0 {
		cfg.PostRestoreProtect = DefaultMemoryPolicyConfig().PostRestoreProtect
	}
	return &MemoryInventory{
		revision:        1,
		cfg:             cfg,
		records:         make(map[string]MemoryRecord),
		groups:          make(map[string]ProtocolGroup),
		evictionBlocked: make(map[string]bool),
		lastRestoreAt:   make(map[string]time.Time),
		l4Lessons:       make(map[string]L4Lesson),
	}
}

// Revision returns the monotonic working-set inventory revision.
func (m *MemoryInventory) Revision() uint64 { return m.revision }

// Clone returns a deep copy-on-write independent copy of the inventory.
func (m *MemoryInventory) Clone() *MemoryInventory {
	out := &MemoryInventory{
		revision:        m.revision,
		cfg:             m.cfg,
		authz:           m.authz,
		records:         make(map[string]MemoryRecord, len(m.records)),
		order:           slices.Clone(m.order),
		groups:          make(map[string]ProtocolGroup, len(m.groups)),
		evictionBlocked: maps.Clone(m.evictionBlocked),
		lastRestoreAt:   maps.Clone(m.lastRestoreAt),
		l4Lessons:       maps.Clone(m.l4Lessons),
	}
	for k, v := range m.records {
		out.records[k] = v.Clone()
	}
	for k, g := range m.groups {
		out.groups[k] = g.Clone()
	}
	return out
}

// PutBlock inserts or updates a validated block in copy-on-write fashion.
func (m *MemoryInventory) PutBlock(meta BlockMeta, sourceKey string) (*MemoryInventory, error) {
	if err := meta.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(sourceKey) == "" {
		sourceKey = meta.Scope.HandleID
	}
	if err := ValidateOpaqueToken("memory.source_key", sourceKey, true); err != nil {
		return nil, err
	}
	next := m.Clone()
	rec, exists := next.records[meta.BlockID]
	if !exists {
		next.order = append(next.order, meta.BlockID)
	}
	rec.Meta = meta.Clone()
	rec.SourceKey = sourceKey
	next.records[meta.BlockID] = rec
	next.revision++
	return next, nil
}

// RegisterGroup records or updates an atomic protocol group (assistant tool calls
// plus all paired responses and errors) and validates member existence.
func (m *MemoryInventory) RegisterGroup(group ProtocolGroup) (*MemoryInventory, error) {
	if err := group.Validate(); err != nil {
		return nil, err
	}
	for _, id := range group.BlockIDs {
		rec, ok := m.records[id]
		if !ok {
			return nil, fmt.Errorf("%w: protocol_group %s references unknown block %s", ErrInvalidRecord, group.GroupID, id)
		}
		if rec.Meta.ProtocolGroupID != "" && rec.Meta.ProtocolGroupID != group.GroupID {
			return nil, fmt.Errorf("%w: block %s already belongs to group %s", ErrPolicyDenied, id, rec.Meta.ProtocolGroupID)
		}
	}
	next := m.Clone()
	for _, id := range group.BlockIDs {
		rec := next.records[id]
		rec.Meta.ProtocolGroupID = group.GroupID
		next.records[id] = rec
	}
	next.groups[group.GroupID] = group.Clone()
	next.revision++
	return next, nil
}

// Get returns a defensive copy of a block record.
func (m *MemoryInventory) Get(blockID string) (MemoryRecord, bool) {
	rec, ok := m.records[blockID]
	if !ok {
		return MemoryRecord{}, false
	}
	return rec.Clone(), true
}

// EvictionDisabled reports whether repeated misses have locked eviction for sourceKey.
func (m *MemoryInventory) EvictionDisabled(sourceKey string) bool {
	return m.evictionBlocked[sourceKey]
}

// SupersedePin replaces a pinned L0 block only with an explicit authoritative
// successor block, preserving the original as historical/superseded.
func (m *MemoryInventory) SupersedePin(oldBlockID string, replacement BlockMeta, sourceKey string) (*MemoryInventory, error) {
	oldRec, ok := m.records[oldBlockID]
	if !ok {
		return nil, fmt.Errorf("%w: unknown block %s", ErrInvalidRecord, oldBlockID)
	}
	if replacement.Trust != TrustAuthoritative && replacement.Trust != TrustVerified {
		return nil, fmt.Errorf("%w: superseding a pin requires authoritative or verified replacement", ErrAuthorityDenied)
	}
	if replacement.SupersedesID != oldBlockID {
		return nil, fmt.Errorf("%w: replacement supersedes_id must reference %s", ErrInvalidRecord, oldBlockID)
	}
	if err := replacement.Validate(); err != nil {
		return nil, err
	}
	next, err := m.PutBlock(replacement, sourceKey)
	if err != nil {
		return nil, err
	}
	oldRec = next.records[oldBlockID]
	oldRec.Meta.PinReasons = nil
	oldRec.Meta.Liveness = LivenessSuperseded
	oldRec.Meta.Tier = TierL2
	oldRec.Historical = true
	next.records[oldBlockID] = oldRec
	next.revision++
	return next, nil
}

// MarkSourceUpdated marks older versions of sourceKey as historical and superseded
// without overwriting or pretending a stale file is the latest version.
func (m *MemoryInventory) MarkSourceUpdated(sourceKey string, latestVersion uint64) (*MemoryInventory, []string) {
	next := m.Clone()
	var superseded []string
	for _, id := range next.order {
		rec := next.records[id]
		if rec.SourceKey != sourceKey || rec.Meta.SourceVersion >= latestVersion {
			continue
		}
		rec.Historical = true
		if len(rec.Meta.PinReasons) == 0 && rec.Meta.Liveness != LivenessPinned {
			rec.Meta.Liveness = LivenessSuperseded
		}
		next.records[id] = rec
		superseded = append(superseded, id)
	}
	if len(superseded) > 0 {
		next.revision++
	}
	return next, superseded
}

// PruneExpired marks expired handles/blocks non-restorable without extending retention.
func (m *MemoryInventory) PruneExpired(now time.Time) (*MemoryInventory, []string) {
	next := m.Clone()
	var expired []string
	for _, id := range next.order {
		rec := next.records[id]
		exp := rec.Meta.ExpiresAt
		if !rec.Meta.Scope.ExpiresAt.IsZero() && (exp.IsZero() || rec.Meta.Scope.ExpiresAt.Before(exp)) {
			exp = rec.Meta.Scope.ExpiresAt
		}
		if !exp.IsZero() && !now.Before(exp) {
			rec.Meta.RestoreAvailable = false
			rec.Meta.Scope.Revoked = true
			next.records[id] = rec
			expired = append(expired, id)
		}
	}
	if len(expired) > 0 {
		next.revision++
	}
	return next, expired
}

// DemoteGroup atomically demotes an entire protocol group (or standalone ungrouped
// block) to targetTier. Rejects L0 pins, incomplete/pending groups, partial subsets,
// irrecoverable blocks, protected post-restore windows, and sources locked against
// eviction due to repeated misses.
func (m *MemoryInventory) DemoteGroup(blockIDs []string, targetTier Tier, currentTurn uint64) (*MemoryInventory, error) {
	if len(blockIDs) == 0 {
		return nil, fmt.Errorf("%w: demote requires at least one block_id", ErrInvalidRecord)
	}
	if !targetTier.Valid() || targetTier == TierL0 || targetTier == TierL4 {
		return nil, fmt.Errorf("%w: demote target tier must be L1, L2, or L3 (L4 requires explicit approval)", ErrPolicyDenied)
	}
	wantSet := make(map[string]struct{}, len(blockIDs))
	groupsToCheck := make(map[string]struct{})
	for _, id := range blockIDs {
		rec, ok := m.records[id]
		if !ok {
			return nil, fmt.Errorf("%w: unknown block %s", ErrInvalidRecord, id)
		}
		if rec.Meta.Tier == TierL0 || rec.Meta.Liveness == LivenessPinned || len(rec.Meta.PinReasons) > 0 {
			return nil, fmt.Errorf("%w: block %s is L0 pinned", ErrPolicyDenied, id)
		}
		if targetTier.Rank() <= rec.Meta.Tier.Rank() {
			return nil, fmt.Errorf("%w: target tier %s is not colder than %s", ErrPolicyDenied, targetTier, rec.Meta.Tier)
		}
		if !rec.Meta.RestoreAvailable {
			return nil, fmt.Errorf("%w: block %s lacks verified restore availability", ErrPolicyDenied, id)
		}
		if m.evictionBlocked[rec.SourceKey] {
			return nil, fmt.Errorf("%w: eviction disabled for source %s after repeated misses", ErrPolicyDenied, rec.SourceKey)
		}
		if rec.ProtectUntilTurn > 0 && currentTurn <= rec.ProtectUntilTurn {
			return nil, fmt.Errorf("%w: restored block %s protected until turn %d", ErrPolicyDenied, id, rec.ProtectUntilTurn)
		}
		wantSet[id] = struct{}{}
		if rec.Meta.ProtocolGroupID != "" {
			groupsToCheck[rec.Meta.ProtocolGroupID] = struct{}{}
		}
	}
	for gid := range groupsToCheck {
		grp, ok := m.groups[gid]
		if !ok {
			return nil, fmt.Errorf("%w: unregistered protocol group %s cannot be split", ErrPolicyDenied, gid)
		}
		if !grp.IsAtomicComplete() {
			return nil, fmt.Errorf("%w: incomplete/pending protocol group %s cannot be demoted", ErrPolicyDenied, gid)
		}
		for _, memberID := range grp.BlockIDs {
			if _, included := wantSet[memberID]; !included {
				return nil, fmt.Errorf("%w: partial demote would split protocol group %s (missing %s)", ErrPolicyDenied, gid, memberID)
			}
		}
	}

	next := m.Clone()
	for id := range wantSet {
		rec := next.records[id]
		rec.Meta.Tier = targetTier
		next.records[id] = rec
	}
	next.revision++
	return next, nil
}

// Restore performs authorized, exact-version recovery from store, preserving
// original TrustClass, marking historical versions explicitly, enforcing
// cooldown & retry caps, promoting restored blocks to L1 protection, and
// disabling future eviction on repeated misses.
func (m *MemoryInventory) Restore(req RestoreRequest, store BackingStore) (*MemoryInventory, RestoreResult, error) {
	rec, ok := m.records[req.BlockID]
	if !ok {
		return m, RestoreResult{Missing: true}, fmt.Errorf("%w: unknown block %s", ErrInvalidRecord, req.BlockID)
	}
	if err := m.authz.CheckMaterialize(rec.Meta.Scope, req.Authz); err != nil {
		return m, RestoreResult{}, err
	}
	if !rec.Meta.ExpiresAt.IsZero() && !req.Now.Before(rec.Meta.ExpiresAt) {
		return m, RestoreResult{Missing: true}, fmt.Errorf("%w: block %s expired", ErrAuthorityDenied, req.BlockID)
	}
	targetVer := req.ExpectedSourceVersion
	if targetVer == 0 {
		targetVer = rec.Meta.SourceVersion
	}
	if targetVer != rec.Meta.SourceVersion {
		return m, RestoreResult{Missing: true}, fmt.Errorf("%w: requested version %d != block %s version %d",
			ErrInvalidRecord, targetVer, req.BlockID, rec.Meta.SourceVersion)
	}

	next := m.Clone()
	upd := next.records[req.BlockID]
	upd.MissCount++
	if upd.MissCount >= next.cfg.RepeatedMissThreshold {
		next.evictionBlocked[upd.SourceKey] = true
	}

	if lastAt, hasLast := next.lastRestoreAt[upd.SourceKey]; hasLast && !req.Now.IsZero() && req.Now.Sub(lastAt) < next.cfg.RestoreCooldown {
		next.records[req.BlockID] = upd
		next.revision++
		return next, RestoreResult{
			Block:            upd.Meta.Clone(),
			Trust:            upd.Meta.Trust,
			Historical:       upd.Historical,
			CooldownActive:   true,
			EvictionDisabled: next.evictionBlocked[upd.SourceKey],
		}, fmt.Errorf("%w: restore cooldown active for source %s", ErrPolicyDenied, upd.SourceKey)
	}
	if upd.RestoreCount >= next.cfg.MaxRestoreRetries {
		next.evictionBlocked[upd.SourceKey] = true
		next.records[req.BlockID] = upd
		next.revision++
		return next, RestoreResult{
			Block:            upd.Meta.Clone(),
			Trust:            upd.Meta.Trust,
			Historical:       upd.Historical,
			EvictionDisabled: true,
		}, fmt.Errorf("%w: max restore retries exceeded for block %s", ErrPolicyDenied, req.BlockID)
	}

	if !upd.Meta.RestoreAvailable || store == nil {
		next.records[req.BlockID] = upd
		next.revision++
		return next, RestoreResult{
			Block:            upd.Meta.Clone(),
			Trust:            upd.Meta.Trust,
			Historical:       upd.Historical,
			Missing:          true,
			EvictionDisabled: next.evictionBlocked[upd.SourceKey],
		}, fmt.Errorf("%w: backing unavailable for block %s", ErrPolicyDenied, req.BlockID)
	}

	payload, found, err := store.FetchExact(upd.Meta.Scope, targetVer)
	if err != nil {
		return next, RestoreResult{}, err
	}
	if !found {
		next.records[req.BlockID] = upd
		next.revision++
		return next, RestoreResult{
			Block:            upd.Meta.Clone(),
			Trust:            upd.Meta.Trust,
			Historical:       upd.Historical,
			Missing:          true,
			EvictionDisabled: next.evictionBlocked[upd.SourceKey],
		}, fmt.Errorf("%w: exact version %d missing for block %s", ErrPolicyDenied, targetVer, req.BlockID)
	}

	upd.RestoreCount++
	upd.Meta.Tier = TierL1
	if !upd.Historical && upd.Meta.Liveness != LivenessPinned {
		upd.Meta.Liveness = LivenessLive
	}
	upd.Meta.LastExplicitUse = max(upd.Meta.LastExplicitUse, req.CurrentTurn)
	upd.ProtectUntilTurn = req.CurrentTurn + next.cfg.PostRestoreProtect
	if upd.Meta.OriginalTokens > 0 {
		upd.Meta.TokenEstimate = upd.Meta.OriginalTokens
		upd.Meta.Shortened = false
	}
	next.records[req.BlockID] = upd
	if !req.Now.IsZero() {
		next.lastRestoreAt[upd.SourceKey] = req.Now
	}
	next.revision++

	return next, RestoreResult{
		Block:               upd.Meta.Clone(),
		Payload:             payload,
		Trust:               upd.Meta.Trust,
		ExactVersionMatched: true,
		Historical:          upd.Historical,
		EvictionDisabled:    next.evictionBlocked[upd.SourceKey],
		CostTokens:          upd.Meta.TokenEstimate,
	}, nil
}

// PromoteToL4 gates explicit, verified, scoped, expiring lesson promotion into L4.
// Evicted, unapproved, unverified, held-out, non-expiring, or ZDR/no-store items fail closed.
func (m *MemoryInventory) PromoteToL4(req L4ApprovalRequest) (*MemoryInventory, L4Lesson, error) {
	if err := ValidateOpaqueToken("l4.lesson_id", req.LessonID, true); err != nil {
		return m, L4Lesson{}, err
	}
	if err := ValidateOpaqueToken("l4.scope_id", req.ScopeID, true); err != nil {
		return m, L4Lesson{}, err
	}
	if err := ValidateOpaqueToken("l4.block_id", req.BlockID, true); err != nil {
		return m, L4Lesson{}, err
	}
	if err := ValidateRedactedText("l4.summary", req.Summary); err != nil {
		return m, L4Lesson{}, err
	}
	if !req.Approved || !req.VerifiedOutcome {
		return m, L4Lesson{}, fmt.Errorf("%w: L4 promotion requires explicit approval and verified outcome", ErrAuthorityDenied)
	}
	if !req.NotHeldOutEval {
		return m, L4Lesson{}, fmt.Errorf("%w: cannot mix held-out evaluation data into L4 lessons", ErrPolicyDenied)
	}
	if req.ZeroRetention || req.NoStore {
		return m, L4Lesson{}, fmt.Errorf("%w: zero-retention/no-store forbids L4 persistence", ErrPolicyDenied)
	}
	if req.Trust != TrustAuthoritative && req.Trust != TrustVerified {
		return m, L4Lesson{}, fmt.Errorf("%w: L4 requires authoritative or verified trust, got %q", ErrAuthorityDenied, req.Trust)
	}
	if req.Now.IsZero() || req.ExpiresAt.IsZero() || !req.ExpiresAt.After(req.Now) {
		return m, L4Lesson{}, fmt.Errorf("%w: L4 lesson requires positive future expiry", ErrInvalidRecord)
	}
	lesson := L4Lesson{
		LessonID:   req.LessonID,
		ScopeID:    req.ScopeID,
		BlockID:    req.BlockID,
		Trust:      req.Trust,
		Summary:    req.Summary,
		ApprovedAt: req.Now,
		ExpiresAt:  req.ExpiresAt,
	}
	next := m.Clone()
	next.l4Lessons[lesson.LessonID] = lesson
	next.revision++
	return next, lesson, nil
}

// OrderedRecords returns a deterministic copy of all records in insertion order.
func (m *MemoryInventory) OrderedRecords() []MemoryRecord {
	out := make([]MemoryRecord, 0, len(m.order))
	for _, id := range m.order {
		if rec, ok := m.records[id]; ok {
			out = append(out, rec.Clone())
		}
	}
	return out
}

// ActiveL4Lessons returns non-expired L4 lessons sorted by LessonID.
func (m *MemoryInventory) ActiveL4Lessons(now time.Time) []L4Lesson {
	if now.IsZero() {
		return nil
	}
	out := make([]L4Lesson, 0, len(m.l4Lessons))
	for _, lesson := range m.l4Lessons {
		if now.Before(lesson.ExpiresAt) {
			out = append(out, lesson)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].LessonID < out[j].LessonID })
	return out
}

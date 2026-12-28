package evidence

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// AdviceFenceStoreSchema versions the persisted host-side advice fence,
	// Eventum notification intent log, and immutable decision audit history.
	AdviceFenceStoreSchema = "nectere/advice-fence-store/v1"

	adviceCorrectionHeadSchema = "nectere/advice-correction-head/v1"

	maxFenceTokenBytes = 128
	maxFenceClaims     = 256
)

var (
	// ErrAdviceFenced indicates advice for the requested branch is synchronously
	// fenced pending a verified rebuild and cannot serve a prior generation.
	ErrAdviceFenced = errors.New("turnloop/evidence: advice fenced pending verified rebuild")
	// ErrRemoteSourcePartitioned indicates a remote source is unavailable or
	// partitioned and requires a current verified version before reuse.
	ErrRemoteSourcePartitioned = errors.New("turnloop/evidence: remote source unavailable; current verified version required")
	// ErrFenceRollback indicates a reapproval attempted to reuse or roll back
	// to a fenced or superseded generation or stale claim revision.
	ErrFenceRollback = errors.New("turnloop/evidence: advisory generation or claim revision rollback rejected")
	// ErrBranchNotRegistered indicates no branch binding exists for the requested key.
	ErrBranchNotRegistered = errors.New("turnloop/evidence: branch advice binding not found")
	// ErrInvalidFenceInput indicates malformed, empty, or unsafe fence input.
	ErrInvalidFenceInput = errors.New("turnloop/evidence: invalid advice fence input")
)

// BranchAdviceKey uniquely identifies one review/advice branch inside a tenant
// and scope. Distinct tenants or scopes using the same branch label stay isolated.
type BranchAdviceKey struct {
	Tenant   string `json:"tenant"`
	Scope    string `json:"scope"`
	BranchID string `json:"branch_id"`
}

func (k BranchAdviceKey) canonical() string {
	return k.Tenant + "|" + k.Scope + "|" + k.BranchID
}

func (k BranchAdviceKey) validate() error {
	if err := validateFenceToken("tenant", k.Tenant); err != nil {
		return err
	}
	if err := validateFenceToken("scope", k.Scope); err != nil {
		return err
	}
	return validateFenceToken("branch_id", k.BranchID)
}

// SourceCorrectionHead records the latest durable correction head applied to a
// branch for one source claim.
type SourceCorrectionHead struct {
	SourceClaimID  string `json:"source_claim_id"`
	Revision       uint64 `json:"revision"`
	EvidenceDigest string `json:"evidence_digest"`
	IntentID       string `json:"intent_id"`
	Partitioned    bool   `json:"partitioned,omitempty"`
}

// BranchCorrectionHead reports the exact correction head assigned to one
// fenced branch during ApplyCorrectionCommit.
type BranchCorrectionHead struct {
	Key                  BranchAdviceKey `json:"key"`
	CorrectionSeq        uint64          `json:"correction_seq"`
	CorrectionHeadSHA256 string          `json:"correction_head_sha256"`
	EvidenceDigest       string          `json:"evidence_digest"`
}

// BranchAdviceBinding records a host-pinned advisory view binding for one branch,
// along with its synchronous fence floor, partition posture, and refresh counter.
type BranchAdviceBinding struct {
	Key                          BranchAdviceKey                 `json:"key"`
	Room                         string                          `json:"room"`
	ObservedGeneration           uint64                          `json:"observed_generation"`
	AdvisoryGeneration           uint64                          `json:"advisory_generation"`
	PolicyVersion                string                          `json:"policy_version"`
	DecisionID                   string                          `json:"decision_id"`
	AdvicePinSHA256              string                          `json:"advice_pin_sha256"`
	ClaimRevisions               map[string]uint64               `json:"claim_revisions"`
	MinClaimRevisions            map[string]uint64               `json:"min_claim_revisions,omitempty"`
	Fenced                       bool                            `json:"fenced"`
	FencedAtGen                  uint64                          `json:"fenced_at_gen,omitempty"`
	FencedReason                 string                          `json:"fenced_reason,omitempty"`
	Partitioned                  bool                            `json:"partitioned,omitempty"`
	PartitionReason              string                          `json:"partition_reason,omitempty"`
	RemoteVerified               bool                            `json:"remote_verified,omitempty"`
	RemoteVersionDigest          string                          `json:"remote_version_digest,omitempty"`
	CorrectionSeq                uint64                          `json:"correction_seq,omitempty"`
	CorrectionHeadSHA256         string                          `json:"correction_head_sha256,omitempty"`
	VerifiedCorrectionHeadSHA256 string                          `json:"verified_correction_head_sha256,omitempty"`
	PendingCorrectionDigest      string                          `json:"pending_correction_digest,omitempty"`
	SourceHeads                  map[string]SourceCorrectionHead `json:"source_heads,omitempty"`
	RefreshCount                 uint64                          `json:"refresh_count"`
}

// Clone returns a deep copy of b.
func (b BranchAdviceBinding) Clone() BranchAdviceBinding {
	cp := b
	cp.ClaimRevisions = maps.Clone(b.ClaimRevisions)
	cp.MinClaimRevisions = maps.Clone(b.MinClaimRevisions)
	cp.SourceHeads = maps.Clone(b.SourceHeads)
	return cp
}

// NotifyIntentRecord persists the host's durable intent to notify Eventum of a
// source correction in the same local host commit that synchronously fences
// affected advice. Because Eventum owns a separate durable store, delivery and
// acknowledgment reconcile asynchronously without assuming cross-store atomicity.
type NotifyIntentRecord struct {
	IntentID        string    `json:"intent_id"`
	Tenant          string    `json:"tenant"`
	Scope           string    `json:"scope"`
	SourceClaimID   string    `json:"source_claim_id"`
	PriorRevision   uint64    `json:"prior_revision"`
	CurrentRevision uint64    `json:"current_revision"`
	EvidenceDigest  string    `json:"evidence_digest"`
	EventumEventID  string    `json:"eventum_event_id"`
	OccurredAtUTC   time.Time `json:"occurred_at_utc"`
	Delivered       bool      `json:"delivered"`
	Acknowledged    bool      `json:"acknowledged"`
	Attempts        int       `json:"attempts"`
}

// DecisionAuditRecord is an append-only immutable record preserving an earlier
// decision and its pinned observed/advisory support for post-correction audit.
type DecisionAuditRecord struct {
	AuditID            string            `json:"audit_id"`
	Key                BranchAdviceKey   `json:"key"`
	DecisionID         string            `json:"decision_id"`
	SlotID             string            `json:"slot_id,omitempty"`
	ObservedGeneration uint64            `json:"observed_generation"`
	AdvisoryGeneration uint64            `json:"advisory_generation"`
	PolicyVersion      string            `json:"policy_version"`
	AdvicePinSHA256    string            `json:"advice_pin_sha256"`
	SupportDigest      string            `json:"support_digest,omitempty"`
	ClaimRevisions     map[string]uint64 `json:"claim_revisions"`
	RecordedAtUTC      time.Time         `json:"recorded_at_utc"`
	Historical         bool              `json:"historical"`
}

// Clone returns a deep copy of r.
func (r DecisionAuditRecord) Clone() DecisionAuditRecord {
	cp := r
	cp.ClaimRevisions = maps.Clone(r.ClaimRevisions)
	return cp
}

// CorrectionCommitRequest describes one host-side source correction commit.
type CorrectionCommitRequest struct {
	IntentID                string
	Tenant                  string
	Scope                   string
	SourceClaimID           string
	AffectedClaims          []string
	PriorRevision           uint64
	CurrentRevision         uint64
	EvidenceDigest          string
	EventumEventID          string
	Reason                  string
	RemoteSourceUnavailable bool
	PartitionReason         string
	OccurredAtUTC           time.Time
}

// CorrectionCommitResult reports the exact synchronous outcome of a host
// correction commit, including honest partition uncertainty when remote sources
// cannot be reached.
type CorrectionCommitResult struct {
	FencedBranches                      []BranchAdviceKey      `json:"fenced_branches"`
	UntouchedBranches                   []BranchAdviceKey      `json:"untouched_branches"`
	BranchHeads                         []BranchCorrectionHead `json:"branch_heads,omitempty"`
	Intent                              NotifyIntentRecord     `json:"intent"`
	PartitionUncertainty                bool                   `json:"partition_uncertainty"`
	ClaimedInstantCrossHostInvalidation bool                   `json:"claimed_instant_cross_host_invalidation"`
}

// BranchReapprovalRequest supplies verified replacement inputs to reapprove a
// previously fenced branch after selective rebuild.
type BranchReapprovalRequest struct {
	Key                    BranchAdviceKey
	ObservedGeneration     uint64
	AdvisoryGeneration     uint64
	PolicyVersion          string
	DecisionID             string
	AdvicePinSHA256        string
	ClaimRevisions         map[string]uint64
	ExpectedCorrectionHead string
	RemoteSourceVerified   bool
	RemoteVersionDigest    string
	VerifiedSourceDigests  map[string]string
	RequiredInputsVerified bool
}

type persistedAdviceFenceState struct {
	Schema   string                         `json:"schema"`
	Branches map[string]BranchAdviceBinding `json:"branches"`
	Intents  []NotifyIntentRecord           `json:"intents,omitempty"`
	Audits   []DecisionAuditRecord          `json:"audits,omitempty"`
}

// AdviceFenceStore maintains durable host-side synchronous advice fences,
// pending Eventum notification intents, and immutable historical decision audit
// records. It is disabled by default unless explicitly opened by a caller.
type AdviceFenceStore struct {
	mu       sync.RWMutex
	path     string
	branches map[string]BranchAdviceBinding
	intents  []NotifyIntentRecord
	audits   []DecisionAuditRecord
}

// OpenAdviceFenceStore opens or initializes a durable AdviceFenceStore at path.
// If path is empty, the store runs in memory only.
func OpenAdviceFenceStore(path string) (*AdviceFenceStore, error) {
	s := &AdviceFenceStore{
		path:     strings.TrimSpace(path),
		branches: make(map[string]BranchAdviceBinding),
	}
	if s.path == "" {
		return s, nil
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, fmt.Errorf("read advice fence store: %w", err)
	}
	if len(raw) == 0 {
		return s, nil
	}
	var st persistedAdviceFenceState
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&st); err != nil {
		return nil, fmt.Errorf("decode advice fence store: %w", err)
	}
	if st.Schema != AdviceFenceStoreSchema {
		return nil, fmt.Errorf("%w: unsupported fence store schema %q", ErrInvalidFenceInput, st.Schema)
	}
	if st.Branches != nil {
		for k, b := range st.Branches {
			cp, err := normalizeLoadedBranch(b)
			if err != nil {
				return nil, fmt.Errorf("invalid persisted branch %q: %w", k, err)
			}
			s.branches[cp.Key.canonical()] = cp
		}
	}
	s.intents = slices.Clone(st.Intents)
	s.audits = make([]DecisionAuditRecord, len(st.Audits))
	for i, a := range st.Audits {
		s.audits[i] = a.Clone()
	}
	return s, nil
}

// RegisterBranch pins an initial branch binding and persists it durably.
func (s *AdviceFenceStore) RegisterBranch(binding BranchAdviceBinding) error {
	if s == nil {
		return fmt.Errorf("%w: nil store", ErrInvalidFenceInput)
	}
	if err := binding.Key.validate(); err != nil {
		return err
	}
	if err := validateRoomName(binding.Room); err != nil {
		return fmt.Errorf("%w: room: %v", ErrInvalidFenceInput, err)
	}
	if binding.ObservedGeneration == 0 || binding.AdvisoryGeneration == 0 {
		return fmt.Errorf("%w: observed and advisory generations must be >= 1", ErrInvalidFenceInput)
	}
	if err := validateFenceToken("policy_version", binding.PolicyVersion); err != nil {
		return err
	}
	if err := validateFenceToken("decision_id", binding.DecisionID); err != nil {
		return err
	}
	if !isLowerHex64(binding.AdvicePinSHA256) {
		return fmt.Errorf("%w: advice_pin_sha256 must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if err := validateClaimMap("claim_id", binding.ClaimRevisions, false); err != nil {
		return err
	}
	if err := validateClaimMap("min_claim_id", binding.MinClaimRevisions, true); err != nil {
		return err
	}
	if binding.Fenced || binding.Partitioned || binding.CorrectionSeq != 0 ||
		binding.CorrectionHeadSHA256 != "" || binding.VerifiedCorrectionHeadSHA256 != "" ||
		binding.PendingCorrectionDigest != "" || len(binding.SourceHeads) > 0 {
		return fmt.Errorf("%w: initial branch registration must be unfenced and without prior correction head", ErrInvalidFenceInput)
	}
	normFloors := normalizeClaimFloors(binding.ClaimRevisions, binding.MinClaimRevisions)
	if len(normFloors) > maxFenceClaims {
		return fmt.Errorf("%w: normalized claim floor count %d exceeds %d", ErrInvalidFenceInput, len(normFloors), maxFenceClaims)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	k := binding.Key.canonical()
	if _, exists := s.branches[k]; exists {
		return fmt.Errorf("%w: branch %s already registered", ErrInvalidFenceInput, k)
	}
	cp := binding.Clone()
	cp.MinClaimRevisions = normFloors
	s.branches[k] = cp
	if err := s.persistLocked(); err != nil {
		delete(s.branches, k)
		return err
	}
	return nil
}

// RecordDecisionAudit appends an immutable historical decision and support
// snapshot to the durable audit log. Existing audit entries are never mutated.
func (s *AdviceFenceStore) RecordDecisionAudit(rec DecisionAuditRecord) error {
	if s == nil {
		return fmt.Errorf("%w: nil store", ErrInvalidFenceInput)
	}
	if err := rec.Key.validate(); err != nil {
		return err
	}
	if err := validateFenceToken("audit_id", rec.AuditID); err != nil {
		return err
	}
	if err := validateFenceToken("decision_id", rec.DecisionID); err != nil {
		return err
	}
	if rec.SlotID != "" {
		if err := validateFenceToken("slot_id", rec.SlotID); err != nil {
			return err
		}
	}
	if err := validateFenceToken("policy_version", rec.PolicyVersion); err != nil {
		return err
	}
	if !isLowerHex64(rec.AdvicePinSHA256) {
		return fmt.Errorf("%w: advice_pin_sha256 must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if rec.SupportDigest != "" && !isLowerHex64(rec.SupportDigest) {
		return fmt.Errorf("%w: support_digest must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if rec.RecordedAtUTC.IsZero() {
		return fmt.Errorf("%w: recorded_at_utc is required", ErrInvalidFenceInput)
	}
	if len(rec.ClaimRevisions) == 0 || len(rec.ClaimRevisions) > maxFenceClaims {
		return fmt.Errorf("%w: claim_revisions count %d outside [1,%d]", ErrInvalidFenceInput, len(rec.ClaimRevisions), maxFenceClaims)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.audits {
		if existing.AuditID == rec.AuditID {
			return fmt.Errorf("%w: duplicate immutable audit_id %q", ErrInvalidFenceInput, rec.AuditID)
		}
	}
	cp := rec.Clone()
	cp.RecordedAtUTC = cp.RecordedAtUTC.UTC()
	s.audits = append(s.audits, cp)
	if err := s.persistLocked(); err != nil {
		s.audits = s.audits[:len(s.audits)-1]
		return err
	}
	return nil
}

// ApplyCorrectionCommit synchronously fences every branch in (Tenant, Scope)
// depending on SourceClaimID or AffectedClaims and persists a durable Eventum
// notification intent in the same local host commit. Unrelated scopes/branches
// are never modified. When RemoteSourceUnavailable is true, affected branches
// are marked partitioned fail-closed and ClaimedInstantCrossHostInvalidation
// is guaranteed false.
func (s *AdviceFenceStore) ApplyCorrectionCommit(req CorrectionCommitRequest) (CorrectionCommitResult, error) {
	if s == nil {
		return CorrectionCommitResult{}, fmt.Errorf("%w: nil store", ErrInvalidFenceInput)
	}
	if err := validateFenceToken("intent_id", req.IntentID); err != nil {
		return CorrectionCommitResult{}, err
	}
	if err := validateFenceToken("tenant", req.Tenant); err != nil {
		return CorrectionCommitResult{}, err
	}
	if err := validateFenceToken("scope", req.Scope); err != nil {
		return CorrectionCommitResult{}, err
	}
	if err := validateFenceToken("source_claim_id", req.SourceClaimID); err != nil {
		return CorrectionCommitResult{}, err
	}
	if err := validateFenceToken("eventum_event_id", req.EventumEventID); err != nil {
		return CorrectionCommitResult{}, err
	}
	if !isLowerHex64(req.EvidenceDigest) {
		return CorrectionCommitResult{}, fmt.Errorf("%w: evidence_digest must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if req.CurrentRevision == 0 || req.CurrentRevision <= req.PriorRevision {
		return CorrectionCommitResult{}, fmt.Errorf("%w: current_revision %d must exceed prior_revision %d", ErrInvalidFenceInput, req.CurrentRevision, req.PriorRevision)
	}
	if req.OccurredAtUTC.IsZero() {
		return CorrectionCommitResult{}, fmt.Errorf("%w: occurred_at_utc is required", ErrInvalidFenceInput)
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "source_corrected"
	}
	if err := validateFenceToken("reason", reason); err != nil {
		return CorrectionCommitResult{}, err
	}
	partReason := strings.TrimSpace(req.PartitionReason)
	if req.RemoteSourceUnavailable {
		if partReason == "" {
			partReason = "remote_source_unavailable"
		}
		if err := validateFenceToken("partition_reason", partReason); err != nil {
			return CorrectionCommitResult{}, err
		}
	}

	affectedSet := map[string]bool{req.SourceClaimID: true}
	for _, cid := range req.AffectedClaims {
		if err := validateFenceToken("affected_claim", cid); err != nil {
			return CorrectionCommitResult{}, err
		}
		affectedSet[cid] = true
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, existing := range s.intents {
		if existing.IntentID == req.IntentID {
			return CorrectionCommitResult{}, fmt.Errorf("%w: duplicate intent_id %q", ErrInvalidFenceInput, req.IntentID)
		}
	}

	prevBranches := make(map[string]BranchAdviceBinding, len(s.branches))
	for k, v := range s.branches {
		prevBranches[k] = v.Clone()
	}
	prevIntentsLen := len(s.intents)

	var fenced, untouched []BranchAdviceKey
	var branchHeads []BranchCorrectionHead
	for k, b := range s.branches {
		if b.Key.Tenant != req.Tenant || b.Key.Scope != req.Scope {
			untouched = append(untouched, b.Key)
			continue
		}
		hit := false
		for cid := range b.ClaimRevisions {
			if affectedSet[cid] {
				hit = true
				break
			}
		}
		if !hit {
			untouched = append(untouched, b.Key)
			continue
		}
		b = b.Clone()
		b.MinClaimRevisions = normalizeClaimFloors(b.ClaimRevisions, b.MinClaimRevisions)
		if b.SourceHeads == nil {
			b.SourceHeads = make(map[string]SourceCorrectionHead)
		}
		if prevSH, hasPrev := b.SourceHeads[req.SourceClaimID]; hasPrev {
			if req.CurrentRevision < prevSH.Revision {
				s.branches = prevBranches
				return CorrectionCommitResult{}, fmt.Errorf("%w: correction for source %q revision %d regresses below prior correction revision %d",
					ErrFenceRollback, req.SourceClaimID, req.CurrentRevision, prevSH.Revision)
			}
			if req.CurrentRevision == prevSH.Revision && req.EvidenceDigest != prevSH.EvidenceDigest {
				s.branches = prevBranches
				return CorrectionCommitResult{}, fmt.Errorf("%w: conflicting evidence digest for source %q at revision %d",
					ErrFenceRollback, req.SourceClaimID, req.CurrentRevision)
			}
		}
		if minRev, tracked := b.MinClaimRevisions[req.SourceClaimID]; tracked && req.CurrentRevision < minRev {
			s.branches = prevBranches
			return CorrectionCommitResult{}, fmt.Errorf("%w: correction for source %q revision %d below floor %d",
				ErrFenceRollback, req.SourceClaimID, req.CurrentRevision, minRev)
		}

		b.Fenced = true
		if b.AdvisoryGeneration > b.FencedAtGen {
			b.FencedAtGen = b.AdvisoryGeneration
		}
		b.FencedReason = reason
		if _, tracked := b.MinClaimRevisions[req.SourceClaimID]; tracked && req.CurrentRevision > b.MinClaimRevisions[req.SourceClaimID] {
			b.MinClaimRevisions[req.SourceClaimID] = req.CurrentRevision
		}
		srcPartitioned := req.RemoteSourceUnavailable
		if prevSH, hasPrev := b.SourceHeads[req.SourceClaimID]; hasPrev && prevSH.Partitioned {
			srcPartitioned = true
		}
		b.SourceHeads[req.SourceClaimID] = SourceCorrectionHead{
			SourceClaimID:  req.SourceClaimID,
			Revision:       req.CurrentRevision,
			EvidenceDigest: req.EvidenceDigest,
			IntentID:       req.IntentID,
			Partitioned:    srcPartitioned,
		}
		b.CorrectionSeq++
		b.CorrectionHeadSHA256 = computeCorrectionHead(b.CorrectionHeadSHA256, b.CorrectionSeq, b.Key, req)
		b.PendingCorrectionDigest = req.EvidenceDigest
		if req.RemoteSourceUnavailable {
			b.Partitioned = true
			b.PartitionReason = partReason
		}
		// Any newer correction invalidates prior remote verification proofs under lock.
		b.RemoteVerified = false
		b.RemoteVersionDigest = ""
		b.VerifiedCorrectionHeadSHA256 = ""

		s.branches[k] = b
		fenced = append(fenced, b.Key)
		branchHeads = append(branchHeads, BranchCorrectionHead{
			Key:                  b.Key,
			CorrectionSeq:        b.CorrectionSeq,
			CorrectionHeadSHA256: b.CorrectionHeadSHA256,
			EvidenceDigest:       req.EvidenceDigest,
		})
	}

	// Mark prior audit entries for fenced branches as explicitly historical
	// without modifying any of their pinned decision/support fields.
	fencedKeySet := make(map[string]bool, len(fenced))
	for _, fk := range fenced {
		fencedKeySet[fk.canonical()] = true
	}
	prevAudits := slices.Clone(s.audits)
	for i := range s.audits {
		if fencedKeySet[s.audits[i].Key.canonical()] {
			s.audits[i].Historical = true
		}
	}

	intent := NotifyIntentRecord{
		IntentID:        req.IntentID,
		Tenant:          req.Tenant,
		Scope:           req.Scope,
		SourceClaimID:   req.SourceClaimID,
		PriorRevision:   req.PriorRevision,
		CurrentRevision: req.CurrentRevision,
		EvidenceDigest:  req.EvidenceDigest,
		EventumEventID:  req.EventumEventID,
		OccurredAtUTC:   req.OccurredAtUTC.UTC(),
	}
	s.intents = append(s.intents, intent)

	if err := s.persistLocked(); err != nil {
		s.branches = prevBranches
		s.intents = s.intents[:prevIntentsLen]
		s.audits = prevAudits
		return CorrectionCommitResult{}, err
	}

	sortBranchKeys(fenced)
	sortBranchKeys(untouched)
	slices.SortFunc(branchHeads, func(a, b BranchCorrectionHead) int {
		return strings.Compare(a.Key.canonical(), b.Key.canonical())
	})
	return CorrectionCommitResult{
		FencedBranches:                      fenced,
		UntouchedBranches:                   untouched,
		BranchHeads:                         branchHeads,
		Intent:                              intent,
		PartitionUncertainty:                req.RemoteSourceUnavailable,
		ClaimedInstantCrossHostInvalidation: false,
	}, nil
}

// CheckBranchAdvice evaluates advisory eligibility for key fail-closed:
// fenced or partitioned-unverified branches ALWAYS abstain without falling
// back to a prior generation; unfenced branches delegate to CheckMemoriaPin.
func (s *AdviceFenceStore) CheckBranchAdvice(key BranchAdviceKey, pin *contract.MemoriaPin, nowUTC time.Time) AdvisoryCheckResult {
	if s == nil {
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonMissingEvidence,
			Detail:    "advice fence store unavailable",
		}
	}
	s.mu.RLock()
	b, ok := s.branches[key.canonical()]
	s.mu.RUnlock()
	if !ok {
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonMissingEvidence,
			Detail:    "branch advice binding not registered",
		}
	}
	if b.Partitioned {
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonMissingEvidence,
			Room:      b.Room,
			Detail:    "remote source unavailable; current verified version required",
		}
	}
	if b.Fenced || (b.CorrectionHeadSHA256 != "" && b.VerifiedCorrectionHeadSHA256 != b.CorrectionHeadSHA256) {
		return AdvisoryCheckResult{
			Abstained: true,
			Reason:    contract.ReasonStaleAuthority,
			Room:      b.Room,
			Detail:    "advice fenced pending verified rebuild",
		}
	}
	if pin != nil && (pin.Room != b.Room || pin.VersionSHA256 != b.AdvicePinSHA256) {
		return AdvisoryCheckResult{
			Abstained:     true,
			Reason:        contract.ReasonStaleAuthority,
			Room:          SanitizeMetricLabel(pin.Room),
			VersionSHA256: pin.VersionSHA256,
			Detail:        "pinned advice disagrees with current approved branch pin",
		}
	}
	return CheckMemoriaPin(pin, nowUTC)
}

// ReapproveBranch admits a verified replacement advisory generation for a
// fenced branch, enforcing monotonic generation and normalized claim-revision
// floors across all registered claims, and binding verified remote/partition
// proofs to the exact current correction head under lock.
func (s *AdviceFenceStore) ReapproveBranch(req BranchReapprovalRequest) error {
	if s == nil {
		return fmt.Errorf("%w: nil store", ErrInvalidFenceInput)
	}
	if err := req.Key.validate(); err != nil {
		return err
	}
	if !req.RequiredInputsVerified {
		return fmt.Errorf("%w: required inputs not verified", ErrAdviceFenced)
	}
	if !isLowerHex64(req.AdvicePinSHA256) {
		return fmt.Errorf("%w: advice_pin_sha256 must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if err := validateFenceToken("policy_version", req.PolicyVersion); err != nil {
		return err
	}
	if err := validateFenceToken("decision_id", req.DecisionID); err != nil {
		return err
	}
	if err := validateClaimMap("claim_id", req.ClaimRevisions, false); err != nil {
		return err
	}
	if req.ExpectedCorrectionHead != "" && !isLowerHex64(req.ExpectedCorrectionHead) {
		return fmt.Errorf("%w: expected_correction_head must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if req.RemoteVersionDigest != "" && !isLowerHex64(req.RemoteVersionDigest) {
		return fmt.Errorf("%w: remote_version_digest must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	for cid, dig := range req.VerifiedSourceDigests {
		if err := validateFenceToken("verified_source_claim", cid); err != nil {
			return err
		}
		if !isLowerHex64(dig) {
			return fmt.Errorf("%w: verified source %q digest must be lowercase 64-hex", ErrInvalidFenceInput, cid)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	k := req.Key.canonical()
	b, ok := s.branches[k]
	if !ok {
		return ErrBranchNotRegistered
	}

	// Bind reapproval and verified proof to the exact current correction head under lock.
	if b.CorrectionHeadSHA256 != "" {
		if req.ExpectedCorrectionHead != b.CorrectionHeadSHA256 {
			if b.Partitioned {
				return fmt.Errorf("%w: verified proof correction head %q does not match current correction head %q (seq=%d)",
					ErrRemoteSourcePartitioned, req.ExpectedCorrectionHead, b.CorrectionHeadSHA256, b.CorrectionSeq)
			}
			return fmt.Errorf("%w: reapproval correction head %q does not match current correction head %q (seq=%d)",
				ErrFenceRollback, req.ExpectedCorrectionHead, b.CorrectionHeadSHA256, b.CorrectionSeq)
		}
	} else if req.ExpectedCorrectionHead != "" {
		return fmt.Errorf("%w: unexpected correction head %q for uncorrected branch", ErrFenceRollback, req.ExpectedCorrectionHead)
	}

	if b.Partitioned {
		if !req.RemoteSourceVerified || !isLowerHex64(req.RemoteVersionDigest) {
			return ErrRemoteSourcePartitioned
		}
		partSources := partitionedSourceHeads(b.SourceHeads)
		if b.CorrectionHeadSHA256 == "" || len(partSources) == 0 {
			return fmt.Errorf("%w: partitioned branch missing bound source correction head", ErrRemoteSourcePartitioned)
		}
		if len(partSources) == 1 {
			sh := partSources[0]
			if req.RemoteVersionDigest != sh.EvidenceDigest {
				return fmt.Errorf("%w: remote version digest %s does not match current source %q revision %d digest %s",
					ErrRemoteSourcePartitioned, req.RemoteVersionDigest, sh.SourceClaimID, sh.Revision, sh.EvidenceDigest)
			}
			if d, ok := req.VerifiedSourceDigests[sh.SourceClaimID]; ok && d != sh.EvidenceDigest {
				return fmt.Errorf("%w: verified source %q digest %s does not match current digest %s",
					ErrRemoteSourcePartitioned, sh.SourceClaimID, d, sh.EvidenceDigest)
			}
		} else {
			if b.PendingCorrectionDigest != "" && req.RemoteVersionDigest != b.PendingCorrectionDigest {
				return fmt.Errorf("%w: remote version digest %s does not match current pending correction digest %s",
					ErrRemoteSourcePartitioned, req.RemoteVersionDigest, b.PendingCorrectionDigest)
			}
			for _, sh := range partSources {
				gotDig, present := req.VerifiedSourceDigests[sh.SourceClaimID]
				if !present || gotDig != sh.EvidenceDigest {
					return fmt.Errorf("%w: missing or stale verified digest for partitioned source %q revision %d",
						ErrRemoteSourcePartitioned, sh.SourceClaimID, sh.Revision)
				}
			}
		}
	}

	if req.AdvisoryGeneration <= b.FencedAtGen || req.AdvisoryGeneration <= b.AdvisoryGeneration {
		return fmt.Errorf("%w: advisory generation %d must exceed current=%d and fenced=%d",
			ErrFenceRollback, req.AdvisoryGeneration, b.AdvisoryGeneration, b.FencedAtGen)
	}
	if req.ObservedGeneration < b.ObservedGeneration {
		return fmt.Errorf("%w: observed generation %d below prior %d", ErrFenceRollback, req.ObservedGeneration, b.ObservedGeneration)
	}

	// Enforce normalized floors across ALL registered claims plus current revisions.
	effectiveFloors := normalizeClaimFloors(b.ClaimRevisions, b.MinClaimRevisions)
	for cid, sh := range b.SourceHeads {
		if _, tracked := effectiveFloors[cid]; tracked && sh.Revision > effectiveFloors[cid] {
			effectiveFloors[cid] = sh.Revision
		}
	}
	floorKeys := make([]string, 0, len(effectiveFloors))
	for cid := range effectiveFloors {
		floorKeys = append(floorKeys, cid)
	}
	slices.Sort(floorKeys)
	for _, cid := range floorKeys {
		minRev := effectiveFloors[cid]
		gotRev, present := req.ClaimRevisions[cid]
		if !present {
			return fmt.Errorf("%w: required claim %q omitted on reapproval (required floor %d)", ErrFenceRollback, cid, minRev)
		}
		if gotRev < minRev {
			return fmt.Errorf("%w: claim %q revision %d below required floor %d", ErrFenceRollback, cid, gotRev, minRev)
		}
	}
	nextFloors := normalizeClaimFloors(req.ClaimRevisions, effectiveFloors)
	if len(nextFloors) > maxFenceClaims {
		return fmt.Errorf("%w: merged claim floor count %d exceeds %d", ErrInvalidFenceInput, len(nextFloors), maxFenceClaims)
	}

	prev := b.Clone()
	b = b.Clone()
	b.ObservedGeneration = req.ObservedGeneration
	b.AdvisoryGeneration = req.AdvisoryGeneration
	b.PolicyVersion = req.PolicyVersion
	b.DecisionID = req.DecisionID
	b.AdvicePinSHA256 = req.AdvicePinSHA256
	b.ClaimRevisions = maps.Clone(req.ClaimRevisions)
	b.MinClaimRevisions = nextFloors
	b.Fenced = false
	b.FencedReason = ""
	b.VerifiedCorrectionHeadSHA256 = b.CorrectionHeadSHA256
	b.PendingCorrectionDigest = ""
	if b.Partitioned {
		b.Partitioned = false
		b.PartitionReason = ""
		b.RemoteVerified = true
		b.RemoteVersionDigest = req.RemoteVersionDigest
		for sid, sh := range b.SourceHeads {
			sh.Partitioned = false
			b.SourceHeads[sid] = sh
		}
	}
	b.RefreshCount++
	s.branches[k] = b
	if err := s.persistLocked(); err != nil {
		s.branches[k] = prev
		return err
	}
	return nil
}

// MarkIntentDelivered records a durable Eventum delivery attempt for intentID.
func (s *AdviceFenceStore) MarkIntentDelivered(intentID string) error {
	return s.updateIntent(intentID, true, false)
}

// MarkIntentAcknowledged marks intentID durably acknowledged after consumer commit.
func (s *AdviceFenceStore) MarkIntentAcknowledged(intentID string) error {
	return s.updateIntent(intentID, true, true)
}

func (s *AdviceFenceStore) updateIntent(intentID string, delivered, acked bool) error {
	if s == nil {
		return fmt.Errorf("%w: nil store", ErrInvalidFenceInput)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.intents {
		if s.intents[i].IntentID == intentID {
			prev := s.intents[i]
			s.intents[i].Attempts++
			if delivered {
				s.intents[i].Delivered = true
			}
			if acked {
				s.intents[i].Acknowledged = true
			}
			if err := s.persistLocked(); err != nil {
				s.intents[i] = prev
				return err
			}
			return nil
		}
	}
	return fmt.Errorf("%w: intent %q not found", ErrInvalidFenceInput, intentID)
}

// PendingIntents returns all durable notification intents not yet acknowledged.
func (s *AdviceFenceStore) PendingIntents() []NotifyIntentRecord {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []NotifyIntentRecord
	for _, in := range s.intents {
		if !in.Acknowledged {
			out = append(out, in)
		}
	}
	return out
}

// Branch returns a defensive copy of the binding for key.
func (s *AdviceFenceStore) Branch(key BranchAdviceKey) (BranchAdviceBinding, bool) {
	if s == nil {
		return BranchAdviceBinding{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.branches[key.canonical()]
	if !ok {
		return BranchAdviceBinding{}, false
	}
	return b.Clone(), true
}

// HistoricalDecisions returns defensive copies of all persisted decision audit records.
func (s *AdviceFenceStore) HistoricalDecisions() []DecisionAuditRecord {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]DecisionAuditRecord, len(s.audits))
	for i, a := range s.audits {
		out[i] = a.Clone()
	}
	return out
}

func (s *AdviceFenceStore) persistLocked() error {
	if s.path == "" {
		return nil
	}
	st := persistedAdviceFenceState{
		Schema:   AdviceFenceStoreSchema,
		Branches: s.branches,
		Intents:  s.intents,
		Audits:   s.audits,
	}
	if err := AuditPublicPayload(st); err != nil {
		return fmt.Errorf("advice fence store hygiene audit failed: %w", err)
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("marshal advice fence store: %w", err)
	}
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("mkdir advice fence dir: %w", err)
	}
	tmp := s.path + ".tmp"
	if err := writeFsyncFile(tmp, raw, 0o640); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("write advice fence tmp: %w", err)
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("commit advice fence store: %w", err)
	}
	_ = syncDir(dir)
	return nil
}

func validateFenceToken(field, val string) error {
	s := strings.TrimSpace(val)
	if s == "" || s != val || len(s) > maxFenceTokenBytes || !utf8.ValidString(s) {
		return fmt.Errorf("%w: invalid %s %q", ErrInvalidFenceInput, field, val)
	}
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || r == '/' || r == '\\' || r == '|' {
			return fmt.Errorf("%w: %s contains disallowed character", ErrInvalidFenceInput, field)
		}
	}
	if err := contract.ValidatePublicText(field, s); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidFenceInput, err)
	}
	return nil
}

func sortBranchKeys(keys []BranchAdviceKey) {
	slices.SortFunc(keys, func(a, b BranchAdviceKey) int {
		return strings.Compare(a.canonical(), b.canonical())
	})
}

func validateClaimMap(field string, claims map[string]uint64, allowEmpty bool) error {
	if !allowEmpty && len(claims) == 0 {
		return fmt.Errorf("%w: %s count 0 outside [1,%d]", ErrInvalidFenceInput, field, maxFenceClaims)
	}
	if len(claims) > maxFenceClaims {
		return fmt.Errorf("%w: %s count %d exceeds %d", ErrInvalidFenceInput, field, len(claims), maxFenceClaims)
	}
	for cid, rev := range claims {
		if err := validateFenceToken(field, cid); err != nil {
			return err
		}
		if rev == 0 {
			return fmt.Errorf("%w: %s %q revision must be >= 1", ErrInvalidFenceInput, field, cid)
		}
	}
	return nil
}

func normalizeClaimFloors(current, floors map[string]uint64) map[string]uint64 {
	out := make(map[string]uint64, len(current)+len(floors))
	for cid, rev := range floors {
		if rev > out[cid] {
			out[cid] = rev
		}
	}
	for cid, rev := range current {
		if rev > out[cid] {
			out[cid] = rev
		}
	}
	return out
}

func normalizeLoadedBranch(b BranchAdviceBinding) (BranchAdviceBinding, error) {
	if err := b.Key.validate(); err != nil {
		return BranchAdviceBinding{}, err
	}
	if err := validateClaimMap("claim_id", b.ClaimRevisions, false); err != nil {
		return BranchAdviceBinding{}, err
	}
	if err := validateClaimMap("min_claim_id", b.MinClaimRevisions, true); err != nil {
		return BranchAdviceBinding{}, err
	}
	if b.CorrectionHeadSHA256 != "" && !isLowerHex64(b.CorrectionHeadSHA256) {
		return BranchAdviceBinding{}, fmt.Errorf("%w: correction_head_sha256 must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if b.VerifiedCorrectionHeadSHA256 != "" && !isLowerHex64(b.VerifiedCorrectionHeadSHA256) {
		return BranchAdviceBinding{}, fmt.Errorf("%w: verified_correction_head_sha256 must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	if b.PendingCorrectionDigest != "" && !isLowerHex64(b.PendingCorrectionDigest) {
		return BranchAdviceBinding{}, fmt.Errorf("%w: pending_correction_digest must be lowercase 64-hex", ErrInvalidFenceInput)
	}
	cp := b.Clone()
	cp.MinClaimRevisions = normalizeClaimFloors(cp.ClaimRevisions, cp.MinClaimRevisions)
	for cid, sh := range cp.SourceHeads {
		if err := validateFenceToken("source_claim_id", cid); err != nil {
			return BranchAdviceBinding{}, err
		}
		if sh.SourceClaimID == "" {
			sh.SourceClaimID = cid
		}
		if sh.SourceClaimID != cid || sh.Revision == 0 || !isLowerHex64(sh.EvidenceDigest) {
			return BranchAdviceBinding{}, fmt.Errorf("%w: invalid persisted source head for %q", ErrInvalidFenceInput, cid)
		}
		if err := validateFenceToken("intent_id", sh.IntentID); err != nil {
			return BranchAdviceBinding{}, err
		}
		cp.SourceHeads[cid] = sh
		if _, tracked := cp.MinClaimRevisions[cid]; tracked && sh.Revision > cp.MinClaimRevisions[cid] {
			cp.MinClaimRevisions[cid] = sh.Revision
		}
	}
	if len(cp.MinClaimRevisions) > maxFenceClaims {
		return BranchAdviceBinding{}, fmt.Errorf("%w: normalized claim floor count %d exceeds %d", ErrInvalidFenceInput, len(cp.MinClaimRevisions), maxFenceClaims)
	}
	return cp, nil
}

func partitionedSourceHeads(heads map[string]SourceCorrectionHead) []SourceCorrectionHead {
	var out []SourceCorrectionHead
	for _, sh := range heads {
		if sh.Partitioned {
			out = append(out, sh)
		}
	}
	slices.SortFunc(out, func(a, b SourceCorrectionHead) int {
		return strings.Compare(a.SourceClaimID, b.SourceClaimID)
	})
	return out
}

func computeCorrectionHead(prevHead string, seq uint64, key BranchAdviceKey, req CorrectionCommitRequest) string {
	payload := struct {
		Schema                  string `json:"schema"`
		PrevHead                string `json:"prev_head"`
		CorrectionSeq           uint64 `json:"correction_seq"`
		Tenant                  string `json:"tenant"`
		Scope                   string `json:"scope"`
		BranchID                string `json:"branch_id"`
		IntentID                string `json:"intent_id"`
		SourceClaimID           string `json:"source_claim_id"`
		PriorRevision           uint64 `json:"prior_revision"`
		CurrentRevision         uint64 `json:"current_revision"`
		EvidenceDigest          string `json:"evidence_digest"`
		RemoteSourceUnavailable bool   `json:"remote_source_unavailable"`
	}{
		Schema:                  adviceCorrectionHeadSchema,
		PrevHead:                prevHead,
		CorrectionSeq:           seq,
		Tenant:                  key.Tenant,
		Scope:                   key.Scope,
		BranchID:                key.BranchID,
		IntentID:                req.IntentID,
		SourceClaimID:           req.SourceClaimID,
		PriorRevision:           req.PriorRevision,
		CurrentRevision:         req.CurrentRevision,
		EvidenceDigest:          req.EvidenceDigest,
		RemoteSourceUnavailable: req.RemoteSourceUnavailable,
	}
	raw, _ := json.Marshal(payload)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

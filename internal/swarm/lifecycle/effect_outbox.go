package lifecycle

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/adapter"
)

const (
	EffectNamespaceBlackboard      = "blackboard"
	EffectNamespaceAccordActuation = "accord_actuation"
	EffectNamespaceComlinkDispatch = "comlink_dispatch"
	EffectNamespaceWebhook         = "webhook"
	EffectNamespaceCI              = "ci"
	EffectNamespaceRelease         = "release"
	EffectNamespaceGitPush         = "git_push"

	EffectActionIntend    = "intend"
	EffectActionApply     = "apply"
	EffectActionStatus    = "status"
	EffectActionList      = "list"
	EffectActionReconcile = "reconcile"
)

var (
	ErrUnregisteredEffectNamespace  = errors.New("effect outbox: unregistered destination namespace")
	ErrExternalEffectUnauthorized   = errors.New("effect outbox: caller unauthorized for external effects")
	ErrEffectQuarantined            = errors.New("effect outbox: effect is quarantined and requires operator intervention")
	ErrExternalCustodianUnavailable = errors.New("effect outbox: external custodian required but not configured")
	ErrExternalCustodianPolicy      = errors.New("effect outbox: invalid external custodian policy")
	ErrExternalCustodianActionCard  = errors.New("effect outbox: verified action card approval required for namespace")
	ErrActionCardRequired           = ErrExternalCustodianActionCard
)

type ExternalEffectRecord struct {
	EffectID            string          `json:"effect_id"`
	SwarmID             string          `json:"swarm_id"`
	Namespace           string          `json:"namespace"`
	Action              string          `json:"action,omitempty"`
	AgreementID         string          `json:"agreement_id"`
	AccordGateID        string          `json:"accord_gate_id,omitempty"`
	AccordID            string          `json:"accord_id,omitempty"`
	AccordHead          string          `json:"accord_head,omitempty"`
	WinningOptionID     string          `json:"winning_option_id,omitempty"`
	WinningCommitment   string          `json:"winning_commitment,omitempty"`
	TaskName            string          `json:"task_name,omitempty"`
	SourceTasks         []string        `json:"source_tasks,omitempty"`
	IdempotencyKey      string          `json:"idempotency_key,omitempty"`
	EffectType          string          `json:"effect_type,omitempty"`
	Target              string          `json:"target,omitempty"`
	Payload             json.RawMessage `json:"payload,omitempty"`
	PayloadSHA256       string          `json:"payload_sha256,omitempty"`
	Evidence            string          `json:"evidence,omitempty"`
	Digest              string          `json:"digest"`
	Phase               string          `json:"phase"`
	AdapterPhase        string          `json:"adapter_phase,omitempty"`
	PhaseHistory        []string        `json:"phase_history,omitempty"`
	Attempts            int             `json:"attempts"`
	Confirmed           bool            `json:"confirmed"`
	ConfirmEvidence     string          `json:"confirm_evidence,omitempty"`
	Reconcile           bool            `json:"reconcile"`
	QuarantineReason    string          `json:"quarantine_reason,omitempty"`
	QuarantineNotified  bool            `json:"quarantine_notified,omitempty"`
	FenceGeneration     uint64          `json:"fence_generation,omitempty"`
	FenceOwner          string          `json:"fence_owner,omitempty"`
	OutboxOperationID   string          `json:"outbox_operation_id,omitempty"`
	ReceiptHash         string          `json:"receipt_hash,omitempty"`
	CheckpointHead      string          `json:"checkpoint_head,omitempty"`
	CustodianPeerID     string          `json:"custodian_peer_id,omitempty"`
	CustodianPolicyHash string          `json:"custodian_policy_hash,omitempty"`
	ExternalReceiptID   string          `json:"external_receipt_id,omitempty"`
	CustodianReceiptSig string          `json:"custodian_receipt_sig,omitempty"`
	ActionCardVerified  bool            `json:"action_card_verified,omitempty"`
	RequestedBy         string          `json:"requested_by,omitempty"`
	DryRun              bool            `json:"dry_run,omitempty"`
	CreatedAt           time.Time       `json:"created_at"`
	UpdatedAt           time.Time       `json:"updated_at"`
	ReconciledAt        *time.Time      `json:"reconciled_at,omitempty"`
}

// ExternalCustodianPeer binds an effect namespace to an out-of-process remote
// custodian peer and expected policy hash without importing internal/comlinkbridge.
type ExternalCustodianPeer struct {
	PeerID             string `json:"peer_id"`
	ExpectedPolicyHash string `json:"expected_policy_hash"`
	RequireActionCard  bool   `json:"require_action_card"`
}

type ExternalCustodianApplyRequest struct {
	SwarmID            string         `json:"swarm_id"`
	EffectID           string         `json:"effect_id"`
	Namespace          string         `json:"namespace"`
	IdempotencyKey     string         `json:"idempotency_key,omitempty"`
	PeerID             string         `json:"peer_id"`
	ExpectedPolicyHash string         `json:"expected_policy_hash"`
	RequireActionCard  bool           `json:"require_action_card"`
	EffectType         string         `json:"effect_type,omitempty"`
	Target             string         `json:"target,omitempty"`
	Payload            map[string]any `json:"payload,omitempty"`
	FenceGeneration    uint64         `json:"fence_generation,omitempty"`
	FenceOwner         string         `json:"fence_owner,omitempty"`
	Digest             string         `json:"digest,omitempty"`
}

type ExternalCustodianApplyResult struct {
	Confirmed          bool           `json:"confirmed"`
	CustodianPeerID    string         `json:"custodian_peer_id,omitempty"`
	PolicyHash         string         `json:"policy_hash,omitempty"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	ReceiptSignature   string         `json:"receipt_signature,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
}

// CloneExternalEffectRecord returns a deep copy of r's mutable slices and pointers.
func CloneExternalEffectRecord(r ExternalEffectRecord) ExternalEffectRecord {
	cp := r
	cp.Payload, cp.PhaseHistory, cp.SourceTasks = slices.Clone(r.Payload), slices.Clone(r.PhaseHistory), slices.Clone(r.SourceTasks)
	if r.ReconciledAt != nil {
		t := *r.ReconciledAt
		cp.ReconciledAt = &t
	}
	return cp
}

// AppendEffectPhaseHistory appends phase when non-empty and distinct from the previous entry.
func AppendEffectPhaseHistory(rec *ExternalEffectRecord, phase string) {
	if rec != nil && phase != "" && (len(rec.PhaseHistory) == 0 || rec.PhaseHistory[len(rec.PhaseHistory)-1] != phase) {
		rec.PhaseHistory = append(rec.PhaseHistory, phase)
	}
}

// NormalizeEffectNamespace canonicalizes a namespace string.
func NormalizeEffectNamespace(ns string) string { return strings.ToLower(strings.TrimSpace(ns)) }

// IsValidEffectNamespace reports whether ns names a recognized external effect namespace.
func IsValidEffectNamespace(ns string) bool {
	in := DefaultDecideEffectNamespaceInput()
	in.Namespace = safeLifecycleText(NormalizeEffectNamespace(ns))
	res, err := DecideEffectNamespace(in)
	return err == nil && res == "yes"
}

// IsValidLowerHex64 reports whether s is a 64-character lowercase hexadecimal string.
func IsValidLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ValidateEffectID validates an effect, swarm, agreement, or fence owner identifier.
func ValidateEffectID(id string) error {
	if len(id) < 1 || len(id) > 128 || strings.TrimSpace(id) != id || !utf8.ValidString(id) || strings.ContainsAny(id, "/\\\x00") {
		return adapter.ErrItem
	}
	return nil
}

// ShortDigest returns at most n leading bytes of s.
func ShortDigest(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

func sha256JSON(v any) string {
	raw, _ := json.Marshal(v)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func sha256Pipe(parts ...string) string {
	trimmed := make([]string, len(parts))
	for i, p := range parts {
		trimmed[i] = strings.TrimSpace(p)
	}
	sum := sha256.Sum256([]byte(strings.Join(trimmed, "|")))
	return hex.EncodeToString(sum[:])
}

// NormalizeEffectPayload canonicalizes a JSON payload and returns its SHA-256 hex digest.
func NormalizeEffectPayload(raw json.RawMessage) (json.RawMessage, string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, "", nil
	}
	var anyVal any
	if err := json.Unmarshal([]byte(trimmed), &anyVal); err != nil {
		return nil, "", err
	}
	canonical, err := json.Marshal(anyVal)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(canonical)
	return json.RawMessage(canonical), hex.EncodeToString(sum[:]), nil
}

// DeriveExternalEffectID deterministically derives an effect_id from idempotency key or payload coordinates.
func DeriveExternalEffectID(namespace, agreementID, idempotencyKey, action, target, payloadSHA256 string) string {
	ns := NormalizeEffectNamespace(namespace)
	if key := strings.TrimSpace(idempotencyKey); key != "" {
		return "eff-" + ShortDigest(sha256Pipe("nectere/effect-id/v1", ns, "idem", key), 32)
	}
	return "eff-" + ShortDigest(sha256Pipe("nectere/effect-id/v1", ns, agreementID, action, target, payloadSHA256), 32)
}

// AccordActuationEffectID deterministically derives the fenced effect_id for a resolved Accord binding.
func AccordActuationEffectID(accordID, head, winningCommitment string) string {
	return "accord-act-" + ShortDigest(sha256Pipe("nectere/accord-actuation/v1", accordID, head, winningCommitment), 32)
}

// ComputeEffectEvidenceDigest computes the canonical SHA-256 evidence digest bound into adapter.EffectIntent.
func ComputeEffectEvidenceDigest(namespace, action, target, accordHead, winningCommitment, payloadSHA256, evidence string) string {
	return sha256JSON(struct {
		Namespace         string `json:"namespace"`
		Action            string `json:"action,omitempty"`
		Target            string `json:"target,omitempty"`
		AccordHead        string `json:"accord_head,omitempty"`
		WinningCommitment string `json:"winning_commitment,omitempty"`
		PayloadSHA256     string `json:"payload_sha256"`
		Evidence          string `json:"evidence,omitempty"`
	}{
		Namespace:         namespace,
		Action:            strings.TrimSpace(action),
		Target:            strings.TrimSpace(target),
		AccordHead:        strings.TrimSpace(accordHead),
		WinningCommitment: strings.TrimSpace(winningCommitment),
		PayloadSHA256:     payloadSHA256,
		Evidence:          strings.TrimSpace(evidence),
	})
}

// ComputeExternalEffectReceiptHash computes the canonical SHA-256 receipt digest for a record.
func ComputeExternalEffectReceiptHash(rec ExternalEffectRecord) string {
	return sha256JSON(struct {
		SwarmID             string `json:"swarm_id"`
		EffectID            string `json:"effect_id"`
		Namespace           string `json:"namespace"`
		Digest              string `json:"digest"`
		Phase               string `json:"phase"`
		ConfirmEvidence     string `json:"confirm_evidence"`
		FenceGeneration     uint64 `json:"fence_generation"`
		CustodianPeerID     string `json:"custodian_peer_id,omitempty"`
		CustodianPolicyHash string `json:"custodian_policy_hash,omitempty"`
		ExternalReceiptID   string `json:"external_receipt_id,omitempty"`
		CustodianReceiptSig string `json:"custodian_receipt_sig,omitempty"`
		ActionCardVerified  bool   `json:"action_card_verified,omitempty"`
	}{
		rec.SwarmID, rec.EffectID, rec.Namespace, rec.Digest, rec.Phase, rec.ConfirmEvidence, rec.FenceGeneration,
		rec.CustodianPeerID, rec.CustodianPolicyHash, rec.ExternalReceiptID, rec.CustodianReceiptSig, rec.ActionCardVerified,
	})
}

// EffectCheckpointHead builds the deterministic coordinator checkpoint head for a confirmed effect.
func EffectCheckpointHead(effectID, digest string) string {
	return fmt.Sprintf("effect:%s:%s", effectID, ShortDigest(digest, 16))
}

// GenerationCheckpointHead builds the deterministic coordinator checkpoint head for a fence generation.
func GenerationCheckpointHead(swarmID string, gen uint64) string {
	return fmt.Sprintf("checkpoint:%s:g%d", swarmID, gen)
}

// DefaultExternalCustodianPeer builds an ExternalCustodianPeer with fail-closed
// ActionCard enforcement strictly on EffectNamespaceRelease.
func DefaultExternalCustodianPeer(namespace, peerID, expectedPolicyHash string) ExternalCustodianPeer {
	ns := NormalizeEffectNamespace(namespace)
	return ExternalCustodianPeer{
		PeerID:             strings.TrimSpace(peerID),
		ExpectedPolicyHash: strings.TrimSpace(expectedPolicyHash),
		RequireActionCard:  ns == EffectNamespaceRelease,
	}
}

// ValidateExternalCustodianPeer validates and normalizes a namespace/peer binding,
// enforcing fail-closed ActionCard approval on EffectNamespaceRelease.
func ValidateExternalCustodianPeer(namespace string, peer ExternalCustodianPeer) (string, ExternalCustodianPeer, error) {
	ns := NormalizeEffectNamespace(namespace)
	if !IsValidEffectNamespace(ns) {
		return "", ExternalCustodianPeer{}, fmt.Errorf("%w: invalid namespace %q", ErrExternalCustodianPolicy, namespace)
	}
	peerID := strings.TrimSpace(peer.PeerID)
	if peerID == "" || len(peerID) > 256 || !utf8.ValidString(peerID) || strings.ContainsAny(peerID, "\r\n\x00") {
		return "", ExternalCustodianPeer{}, fmt.Errorf("%w: peer_id must be 1..256 valid characters", ErrExternalCustodianPolicy)
	}
	if !IsValidLowerHex64(peer.ExpectedPolicyHash) {
		return "", ExternalCustodianPeer{}, fmt.Errorf("%w: expected_policy_hash must be 64-char lowercase hex", ErrExternalCustodianPolicy)
	}
	return ns, ExternalCustodianPeer{
		PeerID:             peerID,
		ExpectedPolicyHash: peer.ExpectedPolicyHash,
		RequireActionCard:  peer.RequireActionCard || ns == EffectNamespaceRelease,
	}, nil
}

// BuildExternalCustodianApplyRequest validates the JSON object payload and constructs
// the fenced custodian apply request.
func BuildExternalCustodianApplyRequest(swarmID, effectID, ns string, peer ExternalCustodianPeer, curRec, record ExternalEffectRecord, fence adapter.Fence) (ExternalCustodianApplyRequest, error) {
	var payloadMap map[string]any
	if len(curRec.Payload) > 0 {
		if err := json.Unmarshal(curRec.Payload, &payloadMap); err != nil {
			return ExternalCustodianApplyRequest{}, fmt.Errorf("%w: invalid custodian payload JSON object: %v", adapter.ErrEffectRejected, err)
		}
	}
	return ExternalCustodianApplyRequest{
		SwarmID:            swarmID,
		EffectID:           effectID,
		Namespace:          ns,
		IdempotencyKey:     curRec.IdempotencyKey,
		PeerID:             peer.PeerID,
		ExpectedPolicyHash: peer.ExpectedPolicyHash,
		RequireActionCard:  peer.RequireActionCard || ns == EffectNamespaceRelease,
		EffectType:         cmp.Or(curRec.EffectType, curRec.Action),
		Target:             curRec.Target,
		Payload:            payloadMap,
		FenceGeneration:    fence.Generation,
		FenceOwner:         fence.Owner,
		Digest:             cmp.Or(curRec.Digest, record.Digest),
	}, nil
}

// ValidateExternalCustodianResult enforces fail-closed ActionCard, policy hash, and confirmation checks.
func ValidateExternalCustodianResult(requireActionCard bool, expectedPolicyHash string, res ExternalCustodianApplyResult) error {
	if requireActionCard && !res.ActionCardVerified {
		return ErrExternalCustodianActionCard
	}
	if res.PolicyHash != "" && res.PolicyHash != expectedPolicyHash {
		return fmt.Errorf("%w: got %q want %q", ErrExternalCustodianPolicy, res.PolicyHash, expectedPolicyHash)
	}
	if !res.Confirmed {
		return errors.New("effect outbox: external custodian did not confirm effect")
	}
	return nil
}

// ApplyCustodianResultMetadata projects remote custodian receipt metadata onto rec.
func ApplyCustodianResultMetadata(rec *ExternalEffectRecord, peer ExternalCustodianPeer, res ExternalCustodianApplyResult) {
	if rec == nil {
		return
	}
	rec.CustodianPeerID = cmp.Or(strings.TrimSpace(res.CustodianPeerID), peer.PeerID)
	rec.ExternalReceiptID = strings.TrimSpace(res.ExternalReceiptID)
	rec.CustodianReceiptSig = strings.TrimSpace(res.ReceiptSignature)
	rec.ActionCardVerified = res.ActionCardVerified
	if rec.Phase == adapter.EffectPhaseConfirmed {
		rec.CustodianPolicyHash = cmp.Or(strings.TrimSpace(res.PolicyHash), peer.ExpectedPolicyHash)
		rec.ConfirmEvidence = "custodian:" + cmp.Or(rec.ExternalReceiptID, rec.CustodianPeerID, rec.Digest)
	} else {
		rec.CustodianPolicyHash = strings.TrimSpace(res.PolicyHash)
	}
}

// NormalizeOutboundItem fills default envelope fields on an adapter.OutboundItem.
func NormalizeOutboundItem(item adapter.OutboundItem, swarmID, agreementID, effectID, namespace string, now time.Time) adapter.OutboundItem {
	item.Version = cmp.Or(item.Version, adapter.Version)
	item.Tenant = cmp.Or(item.Tenant, swarmID)
	item.AgreementID = cmp.Or(item.AgreementID, agreementID)
	item.OperationID = cmp.Or(item.OperationID, effectID)
	item.Destination = cmp.Or(item.Destination, namespace)
	if item.CreatedAt.IsZero() {
		item.CreatedAt = now
	}
	return item
}

// ValidateLoadedEffectForAction checks existence, namespace consistency, and quarantine state.
func ValidateLoadedEffectForAction(rec ExternalEffectRecord, swarmID, effectID, reqNS string, rejectQuarantined bool) (string, error) {
	if rec.EffectID == "" {
		return "", fmt.Errorf("%w: effect %q in swarm %q", adapter.ErrNotFound, effectID, swarmID)
	}
	ns := NormalizeEffectNamespace(cmp.Or(reqNS, rec.Namespace))
	if reqNS != "" && rec.Namespace != "" && ns != rec.Namespace {
		return "", fmt.Errorf("%w: effect %q registered under namespace %q, got %q", adapter.ErrConflict, effectID, rec.Namespace, ns)
	}
	if rejectQuarantined && rec.Phase == adapter.EffectPhaseQuarantined {
		return "", fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, rec.QuarantineReason)
	}
	return ns, nil
}

// ValidateExistingEffectForEnqueue rejects quarantined or namespace-conflicting duplicates before intending.
func ValidateExistingEffectForEnqueue(existing ExternalEffectRecord, effectID, ns string) error {
	if existing.EffectID == "" {
		return nil
	}
	if existing.Phase == adapter.EffectPhaseQuarantined {
		return fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, existing.QuarantineReason)
	}
	if existing.Namespace != "" && existing.Namespace != ns {
		return fmt.Errorf("%w: effect %q bound to namespace %q, got %q", adapter.ErrConflict, effectID, existing.Namespace, ns)
	}
	return nil
}

// IntendEffectInput carries detached validated inputs for creating or idempotently updating an intended record.
type IntendEffectInput struct {
	EffectID          string
	SwarmID           string
	Namespace         string
	Action            string
	AgreementID       string
	AccordGateID      string
	AccordID          string
	AccordHead        string
	WinningOptionID   string
	WinningCommitment string
	TaskName          string
	SourceTasks       []string
	IdempotencyKey    string
	EffectType        string
	Target            string
	CanonicalPayload  json.RawMessage
	PayloadSHA256     string
	Evidence          string
	OutboxOperationID string
	RequestedBy       string
	DryRun            bool
	AdapterRecord     adapter.EffectRecord
	Now               time.Time
}

// ApplyEffectIntendTransition creates a new manifest record or idempotently refreshes an existing one,
// retaining any previously assigned OutboxOperationID across retries and duplicates.
func ApplyEffectIntendTransition(rec *ExternalEffectRecord, in IntendEffectInput) (isNew bool) {
	if rec == nil {
		return false
	}
	if rec.EffectID == "" {
		*rec = ExternalEffectRecord{
			EffectID:          in.EffectID,
			SwarmID:           in.SwarmID,
			Namespace:         in.Namespace,
			Action:            strings.TrimSpace(in.Action),
			AgreementID:       in.AgreementID,
			AccordGateID:      in.AccordGateID,
			AccordID:          in.AccordID,
			AccordHead:        in.AccordHead,
			WinningOptionID:   in.WinningOptionID,
			WinningCommitment: in.WinningCommitment,
			TaskName:          strings.TrimSpace(in.TaskName),
			SourceTasks:       normalizeSourceTasks(in.SourceTasks),
			IdempotencyKey:    strings.TrimSpace(in.IdempotencyKey),
			EffectType:        strings.TrimSpace(in.EffectType),
			Target:            strings.TrimSpace(in.Target),
			Payload:           in.CanonicalPayload,
			PayloadSHA256:     in.PayloadSHA256,
			Evidence:          in.Evidence,
			OutboxOperationID: in.OutboxOperationID,
			RequestedBy:       in.RequestedBy,
			DryRun:            in.DryRun,
			CreatedAt:         in.Now,
		}
		isNew = true
	} else {
		if in.OutboxOperationID != "" && rec.OutboxOperationID == "" {
			rec.OutboxOperationID = in.OutboxOperationID
		}
		if len(in.SourceTasks) > 0 && len(rec.SourceTasks) == 0 {
			rec.SourceTasks = normalizeSourceTasks(in.SourceTasks)
		}
	}
	SyncEffectRecordFromAdapter(rec, in.AdapterRecord, in.Now)
	return isNew
}

func normalizeSourceTasks(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, raw := range in {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// CheckEffectApplyPrecondition checks whether rec is already confirmed or blocked by quarantine.
func CheckEffectApplyPrecondition(rec ExternalEffectRecord, effectID string) (alreadyConfirmed bool, err error) {
	if rec.Phase == adapter.EffectPhaseQuarantined {
		return false, fmt.Errorf("%w: effect %q (%s)", ErrEffectQuarantined, effectID, rec.QuarantineReason)
	}
	if rec.Phase == adapter.EffectPhaseConfirmed && rec.Confirmed {
		return true, nil
	}
	return false, nil
}

// TransitionEffectDispatching marks rec as dispatching under fence prior to destination execution.
func TransitionEffectDispatching(rec *ExternalEffectRecord, fence adapter.Fence, custodianPeerID string, now time.Time) {
	if rec == nil {
		return
	}
	rec.Phase = adapter.EffectPhaseDispatching
	rec.Reconcile = true
	rec.DryRun = false
	rec.UpdatedAt = now
	rec.FenceGeneration = fence.Generation
	rec.FenceOwner = fence.Owner
	if custodianPeerID != "" {
		rec.CustodianPeerID = custodianPeerID
	}
	AppendEffectPhaseHistory(rec, adapter.EffectPhaseDispatching)
}

// EffectApplyOutcomeInput captures post-execution adapter and custodian observations.
type EffectApplyOutcomeInput struct {
	AdapterRecord    adapter.EffectRecord
	HasAdapterRecord bool
	ApplyErr         error
	Fence            adapter.Fence
	HasCustodianPeer bool
	CustodianCalled  bool
	CustodianPeer    ExternalCustodianPeer
	CustodianResult  ExternalCustodianApplyResult
	Now              time.Time
}

// ApplyEffectDispatchOutcome projects destination/adapter execution results onto rec while
// ensuring confirmed records never regress and unknown outcomes remain held without receipts.
func ApplyEffectDispatchOutcome(rec *ExternalEffectRecord, in EffectApplyOutcomeInput) {
	if rec == nil {
		return
	}
	wasConfirmed := rec.Phase == adapter.EffectPhaseConfirmed && rec.Confirmed
	if in.HasAdapterRecord {
		SyncEffectRecordFromAdapter(rec, in.AdapterRecord, in.Now)
	} else if in.ApplyErr != nil && !wasConfirmed {
		rec.Phase = adapter.EffectPhaseUnknown
		rec.Reconcile = true
		rec.UpdatedAt = in.Now
		AppendEffectPhaseHistory(rec, adapter.EffectPhaseUnknown)
	}
	if !wasConfirmed {
		rec.FenceGeneration = in.Fence.Generation
		rec.FenceOwner = in.Fence.Owner
	}
	if in.HasCustodianPeer && in.CustodianCalled && !wasConfirmed {
		ApplyCustodianResultMetadata(rec, in.CustodianPeer, in.CustodianResult)
	}
	if rec.Phase == adapter.EffectPhaseConfirmed {
		rec.ReceiptHash = ComputeExternalEffectReceiptHash(*rec)
	} else {
		rec.Confirmed = false
		rec.ConfirmEvidence = ""
		rec.ReceiptHash = ""
	}
}

// SyncEffectRecordFromAdapter synchronizes manifest fields from an adapter.EffectRecord
// while preserving sticky quarantine state.
func SyncEffectRecordFromAdapter(rec *ExternalEffectRecord, aRec adapter.EffectRecord, now time.Time) {
	if rec == nil {
		return
	}
	rec.Digest = cmp.Or(aRec.Digest, rec.Digest)
	rec.AdapterPhase = aRec.Phase
	rec.Attempts = aRec.Attempts
	rec.Namespace = cmp.Or(rec.Namespace, aRec.Namespace)
	if rec.Phase == adapter.EffectPhaseQuarantined {
		rec.Confirmed = false
		rec.ConfirmEvidence = ""
		rec.Reconcile = true
		return
	}
	rec.Phase = aRec.Phase
	rec.Confirmed = aRec.Confirmed && aRec.Phase == adapter.EffectPhaseConfirmed
	if rec.Confirmed {
		rec.ConfirmEvidence = cmp.Or(rec.ConfirmEvidence, aRec.ConfirmEvidence)
	} else {
		rec.ConfirmEvidence = aRec.ConfirmEvidence
	}
	rec.Reconcile = aRec.Reconcile
	AppendEffectPhaseHistory(rec, rec.Phase)
	if !now.IsZero() {
		rec.UpdatedAt = now
	}
}

// SyncEffectRecordWithReceipt syncs from adapter and ensures confirmed records carry a receipt hash.
func SyncEffectRecordWithReceipt(rec *ExternalEffectRecord, aRec adapter.EffectRecord, now time.Time, forceReceipt bool) {
	if rec == nil {
		return
	}
	SyncEffectRecordFromAdapter(rec, aRec, now)
	if rec.Confirmed {
		rec.DryRun = false
		if forceReceipt || rec.ReceiptHash == "" {
			rec.ReceiptHash = ComputeExternalEffectReceiptHash(*rec)
		}
	}
}

// ApplyExternalEffectReceipt records confirm evidence and deterministic receipt hash on rec.
func ApplyExternalEffectReceipt(rec *ExternalEffectRecord, confirmEvidence, receiptHash string, now time.Time) {
	if rec == nil {
		return
	}
	rec.ConfirmEvidence = cmp.Or(strings.TrimSpace(confirmEvidence), rec.ConfirmEvidence)
	rec.ReceiptHash = cmp.Or(strings.TrimSpace(receiptHash), ComputeExternalEffectReceiptHash(*rec))
	rec.UpdatedAt = now
}

// ApplyEffectQuarantine transitions rec into sticky quarantine and reports whether an alert was already sent.
func ApplyEffectQuarantine(rec *ExternalEffectRecord, reason string, now time.Time) (alreadyNotified bool) {
	if rec == nil {
		return true
	}
	alreadyNotified = rec.QuarantineNotified
	rec.Phase = adapter.EffectPhaseQuarantined
	rec.Confirmed = false
	rec.ConfirmEvidence = ""
	rec.Reconcile = true
	rec.QuarantineReason = strings.TrimSpace(reason)
	rec.QuarantineNotified = true
	rec.ReconciledAt = &now
	rec.UpdatedAt = now
	AppendEffectPhaseHistory(rec, adapter.EffectPhaseQuarantined)
	return alreadyNotified
}

// ApplyEffectDeferToUnknown holds an unresolved dispatching effect in unknown state for later reconciliation.
func ApplyEffectDeferToUnknown(rec *ExternalEffectRecord, now time.Time) {
	if rec == nil {
		return
	}
	if rec.Phase == adapter.EffectPhaseDispatching {
		rec.Phase = adapter.EffectPhaseUnknown
		AppendEffectPhaseHistory(rec, adapter.EffectPhaseUnknown)
	}
	rec.Reconcile = true
	rec.UpdatedAt = now
}

// ApplyEffectReconciledConfirmation records a successful crash-reconciliation confirmation with fence metadata.
func ApplyEffectReconciledConfirmation(rec *ExternalEffectRecord, synced adapter.EffectRecord, fence adapter.Fence, reconciledAt time.Time) {
	if rec == nil {
		return
	}
	SyncEffectRecordWithReceipt(rec, synced, reconciledAt, true)
	rec.FenceGeneration = fence.Generation
	rec.FenceOwner = fence.Owner
	rec.ReconciledAt = &reconciledAt
}

// MatchesEffectFilter reports whether rec satisfies normalized namespace and phase list filters.
func MatchesEffectFilter(rec ExternalEffectRecord, nsFilter, phaseFilter string) bool {
	if nsFilter != "" && rec.Namespace != nsFilter {
		return false
	}
	if phaseFilter != "" && rec.Phase != phaseFilter {
		return false
	}
	return true
}

// EffectReconcileAction describes the deterministic next step for an outbox record during reconciliation.
type EffectReconcileAction string

const (
	EffectReconcileSkip            EffectReconcileAction = "skip"
	EffectReconcileConfirmFromSync EffectReconcileAction = "confirm_from_sync"
	EffectReconcilePersistIntended EffectReconcileAction = "persist_intended"
	EffectReconcileQuarantine      EffectReconcileAction = "quarantine"
	EffectReconcileDefer           EffectReconcileAction = "defer"
	EffectReconcileReplayOrQuery   EffectReconcileAction = "replay_or_query"
)

// EffectReconcileDecision is the pure result of evaluating one effect record for reconciliation.
type EffectReconcileDecision struct {
	Action           EffectReconcileAction
	UpdatedRecord    ExternalEffectRecord
	RecordChanged    bool
	QuarantineReason string
}

// EvaluateEffectSyncPhase evaluates adapter synchronization and phase eligibility for one manifest record
// without requiring destination or custodian lookups (safe to run under the manifest lock).
func EvaluateEffectSyncPhase(
	record ExternalEffectRecord,
	aRec adapter.EffectRecord,
	hasAdapterRecord bool,
	nsFilter string,
	now time.Time,
) EffectReconcileDecision {
	if record.EffectID == "" || (nsFilter != "" && NormalizeEffectNamespace(record.Namespace) != nsFilter) {
		return EffectReconcileDecision{Action: EffectReconcileSkip}
	}
	rec := CloneExternalEffectRecord(record)
	prevPhase := rec.Phase
	changed := false
	if hasAdapterRecord {
		SyncEffectRecordFromAdapter(&rec, aRec, now)
		changed = true
	}
	phase := rec.Phase
	if (prevPhase == adapter.EffectPhaseIntended || prevPhase == adapter.EffectPhaseDispatching || prevPhase == adapter.EffectPhaseUnknown) && phase == adapter.EffectPhaseConfirmed {
		reconciledAt := now
		rec.DryRun = false
		rec.ReconciledAt = &reconciledAt
		rec.ReceiptHash = ComputeExternalEffectReceiptHash(rec)
		return EffectReconcileDecision{
			Action:        EffectReconcileConfirmFromSync,
			UpdatedRecord: rec,
			RecordChanged: true,
		}
	}
	if prevPhase == adapter.EffectPhaseDispatching && phase == adapter.EffectPhaseIntended {
		return EffectReconcileDecision{
			Action:        EffectReconcilePersistIntended,
			UpdatedRecord: rec,
			RecordChanged: true,
		}
	}
	if phase == adapter.EffectPhaseQuarantined {
		return EffectReconcileDecision{
			Action:           EffectReconcileQuarantine,
			UpdatedRecord:    rec,
			RecordChanged:    changed,
			QuarantineReason: cmp.Or(rec.QuarantineReason, "quarantined by adapter vault normalization"),
		}
	}
	if phase != adapter.EffectPhaseDispatching && phase != adapter.EffectPhaseUnknown {
		return EffectReconcileDecision{
			Action:        EffectReconcileSkip,
			UpdatedRecord: rec,
			RecordChanged: changed,
		}
	}
	return EffectReconcileDecision{
		Action:        EffectReconcileReplayOrQuery,
		UpdatedRecord: rec,
		RecordChanged: changed,
	}
}

// EvaluateEffectReconcileRoute determines whether an in-doubt effect should be deferred,
// quarantined, or replayed/queried against its registered destination.
func EvaluateEffectReconcileRoute(
	record ExternalEffectRecord,
	hasCustodianPeer bool,
	custodianPeerID string,
	hasDestination bool,
	deferUnregistered bool,
	now time.Time,
) EffectReconcileDecision {
	rec := CloneExternalEffectRecord(record)
	ns := rec.Namespace
	if hasCustodianPeer {
		if deferUnregistered {
			ApplyEffectDeferToUnknown(&rec, now)
			return EffectReconcileDecision{
				Action:        EffectReconcileDefer,
				UpdatedRecord: rec,
				RecordChanged: true,
			}
		}
		return EffectReconcileDecision{
			Action:           EffectReconcileQuarantine,
			UpdatedRecord:    rec,
			QuarantineReason: fmt.Sprintf("external custodian effect %s (%s) for peer %s requires remote custodian reconciliation", rec.EffectID, ns, custodianPeerID),
		}
	}
	if !hasDestination {
		if deferUnregistered {
			ApplyEffectDeferToUnknown(&rec, now)
			return EffectReconcileDecision{
				Action:        EffectReconcileDefer,
				UpdatedRecord: rec,
				RecordChanged: true,
			}
		}
		return EffectReconcileDecision{
			Action:           EffectReconcileQuarantine,
			UpdatedRecord:    rec,
			QuarantineReason: fmt.Sprintf("unregistered destination namespace %q during reconciliation", ns),
		}
	}
	return EffectReconcileDecision{
		Action:        EffectReconcileReplayOrQuery,
		UpdatedRecord: rec,
	}
}

// EffectReconcileEvalInput bundles all detached inputs for single-call reconciliation evaluation.
type EffectReconcileEvalInput struct {
	Record            ExternalEffectRecord
	AdapterRecord     adapter.EffectRecord
	HasAdapterRecord  bool
	NamespaceFilter   string
	HasCustodianPeer  bool
	CustodianPeerID   string
	HasDestination    bool
	DeferUnregistered bool
	Now               time.Time
}

// EvaluateEffectReconciliation combines adapter sync evaluation and destination routing into
// one pure reconciliation decision.
func EvaluateEffectReconciliation(in EffectReconcileEvalInput) EffectReconcileDecision {
	syncDec := EvaluateEffectSyncPhase(in.Record, in.AdapterRecord, in.HasAdapterRecord, NormalizeEffectNamespace(in.NamespaceFilter), in.Now)
	if syncDec.Action != EffectReconcileReplayOrQuery {
		return syncDec
	}
	routeDec := EvaluateEffectReconcileRoute(syncDec.UpdatedRecord, in.HasCustodianPeer, in.CustodianPeerID, in.HasDestination, in.DeferUnregistered, in.Now)
	routeDec.RecordChanged = routeDec.RecordChanged || syncDec.RecordChanged
	return routeDec
}

// ClassifyReconcileFailureReason formats a deterministic quarantine reason from observed query/replay results.
func ClassifyReconcileFailureReason(ns, effectID string, wasQueried bool, queryOutcome adapter.DestinationOutcome, queryErr error, executed bool, applyErr error) string {
	switch {
	case wasQueried && queryErr != nil:
		return fmt.Sprintf("reconcile query failed for %s (%s): %v", effectID, ns, queryErr)
	case wasQueried && queryOutcome == adapter.OutcomeUnknown:
		return fmt.Sprintf("ambiguous destination outcome %q during crash reconciliation for %s (%s): %v", queryOutcome, effectID, ns, applyErr)
	case executed:
		return fmt.Sprintf("reconcile replay failed for %s (%s): %v", effectID, ns, applyErr)
	default:
		return fmt.Sprintf("reconcile failed for %s (%s): %v", effectID, ns, applyErr)
	}
}

package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

// NX-3 raised scale cap constants matching Nexum v2.5+ NX-3 kernel limits.
const (
	MaxAccordParticipants = 256
	MaxAccordVoters       = MaxAccordParticipants - 1 // 255 non-coordinator voters + 1 independent @coordinator resolver
	MaxAccordEvents       = 4096
	MaxPlanTasks          = 2048
	MaxPlanGates          = 128

	maxReturnSuccessorSpecs = 16
)

// EvidenceProtocolSpec declares an upstream ProtocolVersionV2 ProtocolBundle
// evidence slot (nex.EvidenceProtocolBundle) on an Accord. It unmarshals from
// either a structured JSON object or a bare string (64-char hex protocol ID or task name).
type EvidenceProtocolSpec struct {
	ID                string `json:"id"`
	ProtocolID        string `json:"protocol_id,omitempty"`
	TaskName          string `json:"task_name,omitempty"`
	ExpectedHead      string `json:"expected_head,omitempty"`
	ExpectedAuthority string `json:"expected_authority,omitempty"`
}

// UnmarshalJSON accepts either a bare string (protocol ID or task name) or a JSON object.
func (e *EvidenceProtocolSpec) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if len(trimmed) >= 2 && trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if isHex64(s) {
			low := strings.ToLower(s)
			e.ProtocolID = low
			e.ID = "proto-" + low[:12]
		} else {
			e.TaskName = sanitizeName(s)
			e.ID = sanitizeName(s)
		}
		return nil
	}
	type alias EvidenceProtocolSpec
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*e = EvidenceProtocolSpec(a)
	return nil
}

// AccordActuationResult records the outcome of offline-verified NX-1 OptionBinding
// actuation when a decided Accord executes its WinningBinding.
type AccordActuationResult struct {
	GateID             string          `json:"gate_id"`
	AccordID           string          `json:"accord_id"`
	Head               string          `json:"head"`
	WinningOptionID    string          `json:"winning_option_id"`
	WinningCommitment  string          `json:"winning_commitment"`
	BindingKind        nex.BindingKind `json:"binding_kind"`
	Disposition        string          `json:"disposition,omitempty"`
	ActionHash         string          `json:"action_hash,omitempty"`
	ParametersHash     string          `json:"parameters_hash,omitempty"`
	Verified           bool            `json:"verified"`
	Actuated           bool            `json:"actuated"`
	CreatedTaskName    string          `json:"created_task_name,omitempty"`
	CreatedTaskID      string          `json:"created_task_id,omitempty"`
	ProtocolIDs        []string        `json:"protocol_ids,omitempty"`
	AffectedTasks      []string        `json:"affected_tasks,omitempty"`
	AppliedDisposition string          `json:"applied_disposition,omitempty"`
	Error              string          `json:"error,omitempty"`
	Summary            string          `json:"summary,omitempty"`
	ActuatedAt         time.Time       `json:"actuated_at"`
}

// AccordActuationOptions controls optional successor-protocol verification during
// offline OptionBinding authorization.
type AccordActuationOptions struct {
	AllowSuccessors bool
	EvidenceID      string
	SuccessorSpecs  []nex.ProtocolSpec
}

type pendingProtocolAttest struct {
	slotID string
	bundle nex.ProtocolBundle
}

// ExportProofsRequest selects offline-verifiable cryptographic proofs to export
// from a swarm (and optionally its descendant child swarms).
type ExportProofsRequest struct {
	SwarmID         string   `json:"swarm_id"`
	TaskNames       []string `json:"task_names,omitempty"`
	AccordGateIDs   []string `json:"accord_gate_ids,omitempty"`
	IncludeChildren bool     `json:"include_children,omitempty"`
}

// ExportedTaskHandoff pairs a finalized task's verified TaskHandoff with its metadata.
type ExportedTaskHandoff struct {
	TaskName   string          `json:"task_name"`
	TaskID     string          `json:"task_id"`
	ProtocolID string          `json:"protocol_id"`
	Head       string          `json:"head"`
	ResultHash string          `json:"result_hash"`
	Outcome    nex.TaskOutcome `json:"outcome"`
	Verified   bool            `json:"verified"`
	Error      string          `json:"error,omitempty"`
	Handoff    nex.TaskHandoff `json:"handoff"`
}

// ExportedAccordBundle pairs an Accord's exported AccordBundle with offline
// VerifyAccordBundle verification status and evaluated OptionGuardStatuses.
type ExportedAccordBundle struct {
	GateID        string                  `json:"gate_id"`
	AccordID      string                  `json:"accord_id"`
	Phase         nex.AccordPhase         `json:"phase"`
	Head          string                  `json:"head"`
	Sealed        bool                    `json:"sealed,omitempty"`
	Verified      bool                    `json:"verified"`
	Error         string                  `json:"error,omitempty"`
	GuardStatuses []nex.OptionGuardStatus `json:"guard_statuses,omitempty"`
	Bundle        nex.AccordBundle        `json:"bundle"`
}

// ExportedEvidenceProtocolBundle pairs a ProtocolBundle attested on an Accord
// (or created via Accord actuation) with offline VerifyProtocolBundle status.
type ExportedEvidenceProtocolBundle struct {
	GateID     string             `json:"gate_id,omitempty"`
	EvidenceID string             `json:"evidence_id,omitempty"`
	ProtocolID string             `json:"protocol_id"`
	Head       string             `json:"head"`
	Phase      string             `json:"phase"`
	Verified   bool               `json:"verified"`
	Error      string             `json:"error,omitempty"`
	Bundle     nex.ProtocolBundle `json:"bundle"`
}

// ExportedChildRollup pairs a descendant child swarm's signed ChildSwarmProofRollup
// (and optional nested ProofExportBundle) with verification status.
type ExportedChildRollup struct {
	ChildSwarmID   string                 `json:"child_swarm_id"`
	ParentTaskName string                 `json:"parent_task_name,omitempty"`
	RollupSHA256   string                 `json:"rollup_sha256,omitempty"`
	Verified       bool                   `json:"verified"`
	Error          string                 `json:"error,omitempty"`
	Rollup         *ChildSwarmProofRollup `json:"rollup,omitempty"`
	ChildProofs    *ProofExportBundle     `json:"child_proofs,omitempty"`
}

// ProofExportBundle is the complete offline-verifiable proof export returned by
// ExportSwarmProofs and the read-only nex_proof_export MCP tool.
type ProofExportBundle struct {
	SwarmID                 string                           `json:"swarm_id"`
	GoalID                  string                           `json:"goal_id"`
	PlanHead                string                           `json:"plan_head"`
	ExportedAtUTC           time.Time                        `json:"exported_at_utc"`
	AllVerified             bool                             `json:"all_verified"`
	TaskHandoffs            []ExportedTaskHandoff            `json:"task_handoffs,omitempty"`
	AccordBundles           []ExportedAccordBundle           `json:"accord_bundles,omitempty"`
	EvidenceProtocolBundles []ExportedEvidenceProtocolBundle `json:"evidence_protocol_bundles,omitempty"`
	LifecycleReceipts       []TaskLifecycleReceipt           `json:"lifecycle_receipts,omitempty"`
	// ClaimedLifecycleAuthorities is informational metadata exported alongside receipts.
	// It is NEVER trusted automatically during offline verification; callers MUST supply
	// an external trust anchor map to VerifyExportedLifecycleReceipts.
	ClaimedLifecycleAuthorities map[string]nex.Public `json:"claimed_lifecycle_authorities,omitempty"`
	ChildRollups                []ExportedChildRollup `json:"child_rollups,omitempty"`
}

func resolveSwarmTrustedLifecycleAuthorities(stores *NexumStores, snap *SwarmSnapshot, vaultTrusted map[string]nex.Public) (map[string]nex.Public, error) {
	trusted := make(map[string]nex.Public)
	if snap == nil {
		return trusted, nil
	}
	if stores != nil && stores.Goals != nil && snap.NexumGoalID != "" {
		plan, err := stores.Goals.View(snap.NexumGoalID)
		if err != nil {
			return nil, fmt.Errorf("load GoalPlan %s: %w", snap.NexumGoalID, err)
		}
		if err := nex.VerifyGoalPlan(plan, snap.NexumGoalID, snap.NexumPlanHead); err != nil {
			return nil, fmt.Errorf("VerifyGoalPlan failed: %w", err)
		}
		for id, pub := range CollectTrustedLifecycleAuthorities(snap, plan.Spec.Planners...) {
			trusted[id] = pub
		}
		// Add verified RolePlanner keys whose PublicID matches snap.Members (coordinator
		// key must still remain anchored via GoalSpec.Planners above).
		for _, mem := range snap.Members {
			if mem == nil || mem.Role != RolePlanner || strings.TrimSpace(mem.PublicID) == "" {
				continue
			}
			if pub, ok := vaultTrusted[strings.TrimSpace(mem.PublicID)]; ok {
				if err := pub.Validate(); err == nil && pub.ID() == mem.PublicID {
					trusted[pub.ID()] = pub
				}
			}
		}
		return trusted, nil
	}
	var fallback []nex.Public
	for _, pub := range vaultTrusted {
		fallback = append(fallback, pub)
	}
	return CollectTrustedLifecycleAuthorities(snap, fallback...), nil
}

func verifySwarmTaskLifecycleReceipt(t *TaskRecord, swarmID string, r *TaskLifecycleReceipt, trusted map[string]nex.Public) error {
	if err := VerifyTaskLifecycleReceipt(r, trusted); err != nil {
		return err
	}
	if swarmID != "" && r.SwarmID != swarmID {
		return fmt.Errorf("lifecycle receipt swarm_id %q does not match swarm %q", r.SwarmID, swarmID)
	}
	if t != nil {
		if r.TaskName != t.Name {
			return fmt.Errorf("lifecycle receipt task_name %q does not match task %q", r.TaskName, t.Name)
		}
		if t.TaskID != "" && r.TaskID != "" && r.TaskID != t.TaskID {
			return fmt.Errorf("lifecycle receipt task_id %q does not match task %q task_id %q", r.TaskID, t.Name, t.TaskID)
		}
		if IsTaskOmittedFromActiveTotal(t.Status) && r.ToStatus != t.Status {
			return fmt.Errorf("lifecycle receipt to_status %q does not match task %q status %q", r.ToStatus, t.Name, t.Status)
		}
	}
	return nil
}

func verifySwarmLifecycleItems(snap *SwarmSnapshot, stores *NexumStores, vaultTrusted map[string]nex.Public, includeRawJSON bool) []ProofVerificationItem {
	tasks := orderedTasksFromSnapshot(snap)
	if len(tasks) == 0 {
		return nil
	}
	var candidates []*TaskRecord
	for _, t := range tasks {
		if t != nil && (t.LifecycleReceipt != nil || IsTaskOmittedFromActiveTotal(t.Status)) {
			candidates = append(candidates, t)
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	trusted, authErr := resolveSwarmTrustedLifecycleAuthorities(stores, snap, vaultTrusted)
	items := make([]ProofVerificationItem, 0, len(candidates))
	for _, t := range candidates {
		item := ProofVerificationItem{
			Kind:    "task_lifecycle",
			Name:    t.Name,
			ID:      nonEmpty(t.TaskID, snap.SwarmID+":"+t.Name),
			Outcome: t.Status,
		}
		if t.LifecycleReceipt == nil {
			item.Error = fmt.Sprintf("task %q in terminal status %q is missing signed TaskLifecycleReceipt", t.Name, t.Status)
			items = append(items, item)
			continue
		}
		r := *cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt)
		item.ID = nonEmpty(r.TaskID, item.ID)
		item.Head = nex.Hash(r)
		item.Outcome = nonEmpty(r.ToStatus, t.Status)
		if includeRawJSON {
			if raw, err := json.Marshal(r); err == nil {
				item.ExportJSON = string(raw)
			}
		}
		if authErr != nil {
			item.Error = fmt.Sprintf("trusted lifecycle authorities unavailable: %v", authErr)
			items = append(items, item)
			continue
		}
		if err := verifySwarmTaskLifecycleReceipt(t, snap.SwarmID, &r, trusted); err != nil {
			item.Error = err.Error()
			items = append(items, item)
			continue
		}
		item.Verified = true
		items = append(items, item)
	}
	return items
}

// VerifyExportedLifecycleReceipts performs completely offline Ed25519 verification
// across every TaskLifecycleReceipt in an exported ProofExportBundle using strictly the
// caller-supplied external trust anchor map (never bundle.ClaimedLifecycleAuthorities).
// Empty or nil trusted maps fail closed.
func VerifyExportedLifecycleReceipts(bundle *ProofExportBundle, trusted map[string]nex.Public) error {
	if bundle == nil {
		return errors.New("proof export bundle is nil")
	}
	if len(trusted) == 0 {
		return errors.New("offline lifecycle receipt verification requires explicit non-empty trusted authority key map")
	}
	if len(bundle.LifecycleReceipts) == 0 {
		return nil
	}
	var errs []error
	for i := range bundle.LifecycleReceipts {
		r := bundle.LifecycleReceipts[i]
		if err := VerifyTaskLifecycleReceipt(&r, trusted); err != nil {
			errs = append(errs, fmt.Errorf("lifecycle_receipts[%d] (%s): %w", i, r.TaskName, err))
			continue
		}
		if bundle.SwarmID != "" && r.SwarmID != bundle.SwarmID {
			errs = append(errs, fmt.Errorf("lifecycle_receipts[%d] (%s): swarm_id %q does not match bundle %q", i, r.TaskName, r.SwarmID, bundle.SwarmID))
		}
	}
	return errors.Join(errs...)
}

func cloneNexProtocolSpec(ps nex.ProtocolSpec) nex.ProtocolSpec {
	cp := ps
	if len(ps.Participants) > 0 {
		cp.Participants = make([]nex.Public, len(ps.Participants))
		for i, p := range ps.Participants {
			cp.Participants[i] = nex.Public{
				Signing:    slices.Clone(p.Signing),
				Encryption: slices.Clone(p.Encryption),
			}
		}
	}
	if len(ps.Roles) > 0 {
		cp.Roles = make([]nex.RoleGrant, len(ps.Roles))
		for i, r := range ps.Roles {
			rCp := r
			rCp.Permissions = slices.Clone(r.Permissions)
			cp.Roles[i] = rCp
		}
	}
	cp.Resources = slices.Clone(ps.Resources)
	cp.RequiredWitnesses = slices.Clone(ps.RequiredWitnesses)
	cp.Return.SuccessArtifacts = slices.Clone(ps.Return.SuccessArtifacts)
	cp.Return.FailureArtifacts = slices.Clone(ps.Return.FailureArtifacts)
	cp.Return.AllowedDisposition = slices.Clone(ps.Return.AllowedDisposition)
	return cp
}

func cloneNexTaskSpec(ts nex.TaskSpec) nex.TaskSpec {
	cp := ts
	cp.Authority = nex.Public{
		Signing:    slices.Clone(ts.Authority.Signing),
		Encryption: slices.Clone(ts.Authority.Encryption),
	}
	cp.Outputs = slices.Clone(ts.Outputs)
	cp.FailureOutputs = slices.Clone(ts.FailureOutputs)
	cp.Dependencies = slices.Clone(ts.Dependencies)
	cp.PlannedDependencies = slices.Clone(ts.PlannedDependencies)
	cp.GateDependencies = slices.Clone(ts.GateDependencies)
	return cp
}

func cloneGuardStatuses(in []nex.OptionGuardStatus) []nex.OptionGuardStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.OptionGuardStatus, len(in))
	for i, g := range in {
		cp := g
		cp.SatisfiedEvidenceIDs = slices.Clone(g.SatisfiedEvidenceIDs)
		cp.FailedPredicates = slices.Clone(g.FailedPredicates)
		out[i] = cp
	}
	return out
}

func cloneActuatedResults(in []AccordActuationResult) []AccordActuationResult {
	if len(in) == 0 {
		return nil
	}
	out := make([]AccordActuationResult, len(in))
	for i, r := range in {
		cp := r
		cp.ProtocolIDs = slices.Clone(r.ProtocolIDs)
		cp.AffectedTasks = slices.Clone(r.AffectedTasks)
		out[i] = cp
	}
	return out
}

func cloneProtocolSpecs(in []nex.ProtocolSpec) []nex.ProtocolSpec {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.ProtocolSpec, len(in))
	for i, ps := range in {
		out[i] = cloneNexProtocolSpec(ps)
	}
	return out
}

func evaluateEvidencePredicateFromView(p nex.EvidencePredicate, facts map[string]nex.VerifiedEvidenceFact) (passed bool, attestedRef bool, reason string) {
	fact, ok := facts[p.EvidenceID]
	switch p.Op {
	case nex.GuardAttested:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		return true, true, ""
	case nex.GuardNotAttested:
		if ok {
			return false, false, "evidence_already_attested"
		}
		return true, false, ""
	case nex.GuardOutcomeIn:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if slices.Contains(p.Outcomes, fact.Outcome) {
			return true, true, ""
		}
		return false, false, "outcome_mismatch"
	case nex.GuardArtifactSlot:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if !slices.Contains(p.Outcomes, fact.Outcome) {
			return false, false, "outcome_mismatch"
		}
		for _, a := range fact.Artifacts {
			if a.Slot == p.Slot && (p.Digest == "" || a.Digest == p.Digest) {
				return true, true, ""
			}
		}
		return false, false, "artifact_slot_missing"
	case nex.GuardNoWitnessDissent:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.ProtocolPhase != "complete" {
			return false, false, "protocol_not_complete"
		}
		if len(fact.MissingWitnesses) > 0 {
			return false, false, "missing_witnesses"
		}
		if fact.HasWitnessDissent {
			return false, false, "witness_dissent_present"
		}
		return true, true, ""
	case nex.GuardHasWitnessDissent:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.HasWitnessDissent {
			return true, true, ""
		}
		return false, false, "no_witness_dissent"
	case nex.GuardWitnessReviewed:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if slices.Contains(fact.ReviewingWitnesses, p.ActorID) {
			return true, true, ""
		}
		return false, false, "witness_did_not_review"
	case nex.GuardWitnessApproved:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if !slices.Contains(fact.ReviewingWitnesses, p.ActorID) {
			return false, false, "witness_did_not_review"
		}
		if slices.Contains(fact.DissentingWitnesses, p.ActorID) {
			return false, false, "witness_dissented"
		}
		return true, true, ""
	case nex.GuardParticipantPresent:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if slices.Contains(fact.Participants, p.ActorID) {
			return true, true, ""
		}
		return false, false, "participant_not_present"
	case nex.GuardAuthorityMatch:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.AuthorityID == p.ActorID {
			return true, true, ""
		}
		return false, false, "authority_mismatch"
	case nex.GuardDispositionIn:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.Disposition != "" && slices.Contains(p.Dispositions, fact.Disposition) {
			return true, true, ""
		}
		return false, false, "disposition_mismatch"
	case nex.GuardMinGeneration:
		if !ok {
			return false, false, "evidence_not_attested"
		}
		if fact.Generation >= p.MinGeneration {
			return true, true, ""
		}
		return false, false, "generation_below_minimum"
	default:
		return false, false, "evidence_not_attested"
	}
}

// evaluateOptionGuardsFromView computes deterministic OptionGuardStatus slices
// directly from an already-verified or transactional nex.AccordView without replaying events.
func evaluateOptionGuardsFromView(view nex.AccordView) []nex.OptionGuardStatus {
	if len(view.Options) == 0 {
		return nil
	}
	facts := make(map[string]nex.VerifiedEvidenceFact, len(view.Evidence))
	for _, f := range view.Evidence {
		facts[f.EvidenceID] = f
	}
	out := make([]nex.OptionGuardStatus, len(view.Options))
	for idx, ro := range view.Options {
		opt := ro.Option
		status := nex.OptionGuardStatus{
			OptionID: opt.ID,
			Passed:   true,
		}
		satisfiedSet := make(map[string]bool)
		for i, p := range opt.Guard.AllOf {
			ok, attestedRef, reason := evaluateEvidencePredicateFromView(p, facts)
			if ok {
				if attestedRef {
					satisfiedSet[p.EvidenceID] = true
				}
			} else {
				status.Passed = false
				status.FailedPredicates = append(status.FailedPredicates, nex.PredicateFailure{
					Clause:     "all_of",
					Index:      i,
					EvidenceID: p.EvidenceID,
					Op:         p.Op,
					Reason:     reason,
				})
			}
		}
		if len(opt.Guard.AnyOf) > 0 {
			anyPassed := false
			var anyFailures []nex.PredicateFailure
			for i, p := range opt.Guard.AnyOf {
				ok, attestedRef, reason := evaluateEvidencePredicateFromView(p, facts)
				if ok {
					anyPassed = true
					if attestedRef {
						satisfiedSet[p.EvidenceID] = true
					}
				} else {
					anyFailures = append(anyFailures, nex.PredicateFailure{
						Clause:     "any_of",
						Index:      i,
						EvidenceID: p.EvidenceID,
						Op:         p.Op,
						Reason:     reason,
					})
				}
			}
			if !anyPassed {
				status.Passed = false
				status.FailedPredicates = append(status.FailedPredicates, anyFailures...)
			}
		}
		if len(satisfiedSet) > 0 {
			status.SatisfiedEvidenceIDs = make([]string, 0, len(satisfiedSet))
			for id := range satisfiedSet {
				status.SatisfiedEvidenceIDs = append(status.SatisfiedEvidenceIDs, id)
			}
			slices.Sort(status.SatisfiedEvidenceIDs)
		}
		if len(status.FailedPredicates) == 0 {
			status.FailedPredicates = nil
		}
		out[idx] = status
	}
	return out
}

// EvaluateAccordBundleGuards verifies an exported AccordBundle offline via
// VerifyAccordBundleCached and evaluates OptionGuards directly from the verified AccordView.
func EvaluateAccordBundleGuards(bundle nex.AccordBundle, expectedAccordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if expectedAccordID != "" && !isHex64(expectedAccordID) {
		return nil, nex.ErrAccordStale
	}
	if expectedHead != "" && !isHex64(expectedHead) {
		return nil, nex.ErrAccordStale
	}
	view, err := VerifyAccordBundleCached(DefaultProofCache(), bundle, expectedAccordID, expectedHead)
	if err != nil {
		return nil, err
	}
	return evaluateOptionGuardsFromView(view), nil
}

func evaluateAccordGuardsFromStore(stores *NexumStores, accordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if stores == nil || stores.Accords == nil || accordID == "" {
		return nil, errors.New("accord store unavailable")
	}
	view, err := stores.Accords.View(accordID)
	if err != nil {
		return nil, err
	}
	if expectedHead != "" && view.Head != expectedHead {
		return nil, nex.ErrAccordStale
	}
	return evaluateOptionGuardsFromView(view), nil
}

// EvaluateAccordGuards reads the durable AccordView for gateID and evaluates OptionGuards.
func (m *Manager) EvaluateAccordGuards(swarmID, gateID string) ([]nex.OptionGuardStatus, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return nil, errors.New("gate_id is required")
	}
	ls.mu.RLock()
	rec, ok := ls.state.Accords[gID]
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	accordID := rec.AccordID
	head := rec.Head
	ls.mu.RUnlock()

	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for EvaluateAccordGuards(%q): %w", gID, err)
	}
	defer releaseStores()
	return evaluateAccordGuardsFromStore(stores, accordID, head)
}

// resolveEvidenceProtocolsLocked resolves declared EvidenceProtocolBundle slots on OpenAccord.
// Terminal protocols are pinned and queued for immediate attestation; active/in-flight protocols
// are declared as deferred slots with RequiredAttester=coordPub.ID(). Caller must hold ls.mu.
func (ls *liveSwarm) resolveEvidenceProtocolsLocked(
	stores *NexumStores,
	coordPub nex.Public,
	raw []EvidenceProtocolSpec,
	seen map[string]bool,
) (slots []nex.EvidenceSlot, norm []EvidenceProtocolSpec, immediate []pendingProtocolAttest, deferred []string, err error) {
	for _, ep := range raw {
		protoID := strings.ToLower(strings.TrimSpace(ep.ProtocolID))
		taskName := sanitizeName(ep.TaskName)
		if protoID == "" && taskName != "" {
			tRec, exists := ls.state.Tasks[taskName]
			if !exists || tRec == nil {
				return nil, nil, nil, nil, fmt.Errorf("evidence protocol task %q not found", ep.TaskName)
			}
			if tRec.ProtocolID == "" {
				return nil, nil, nil, nil, fmt.Errorf("evidence protocol task %q has no active or finalized protocol yet", taskName)
			}
			protoID = strings.ToLower(strings.TrimSpace(tRec.ProtocolID))
		}
		if !isHex64(protoID) {
			return nil, nil, nil, nil, fmt.Errorf("evidence protocol requires a valid 64-char hex protocol_id or claimed task_name (got id=%q protocol_id=%q task_name=%q)", ep.ID, ep.ProtocolID, ep.TaskName)
		}

		slotID := sanitizeName(ep.ID)
		if slotID == "" {
			if taskName != "" && !seen[taskName] {
				slotID = taskName
			} else if taskName != "" {
				slotID = sanitizeName("proto-" + taskName)
			} else {
				slotID = "proto-" + protoID[:12]
			}
		}
		if slotID == "" {
			return nil, nil, nil, nil, fmt.Errorf("evidence protocol slot id is empty for protocol %s", protoID)
		}
		if seen[slotID] {
			continue
		}
		seen[slotID] = true

		expectedAuth := strings.TrimSpace(ep.ExpectedAuthority)
		if expectedAuth != "" {
			resolvedAuth, authErr := ls.resolvePredicateActorIDLocked(expectedAuth)
			if authErr != nil {
				return nil, nil, nil, nil, fmt.Errorf("evidence protocol %q expected_authority: %w", slotID, authErr)
			}
			expectedAuth = resolvedAuth
		}
		expectedHead := strings.ToLower(strings.TrimSpace(ep.ExpectedHead))
		if expectedHead != "" && !isHex64(expectedHead) {
			return nil, nil, nil, nil, fmt.Errorf("evidence protocol %q expected_head must be 64-char hex (got %q)", slotID, ep.ExpectedHead)
		}

		var exported *nex.ProtocolBundle
		var terminalHead string
		if stores != nil && stores.Protocols != nil {
			if pBundle, expErr := stores.Protocols.Export(protoID); expErr == nil {
				if expectedAuth == "" {
					expectedAuth = pBundle.Spec.Initiator
				}
				if len(pBundle.Events) > 0 {
					lastHead := pBundle.Events[len(pBundle.Events)-1].ReceiptHash
					if pView, vErr := nex.VerifyProtocolBundle(pBundle, protoID, lastHead); vErr == nil &&
						(pView.Phase == "complete" || pView.Phase == "incomplete") {
						if expectedHead == "" || expectedHead == lastHead {
							pbCopy := pBundle
							exported = &pbCopy
							terminalHead = lastHead
						}
					}
				}
			}
		}
		if expectedAuth == "" {
			expectedAuth = coordPub.ID()
		}

		cleanSpec := EvidenceProtocolSpec{
			ID:                slotID,
			ProtocolID:        protoID,
			TaskName:          taskName,
			ExpectedHead:      expectedHead,
			ExpectedAuthority: expectedAuth,
		}
		if exported != nil {
			cleanSpec.ExpectedHead = terminalHead
			slots = append(slots, nex.EvidenceSlot{
				ID:                slotID,
				Kind:              nex.EvidenceProtocolBundle,
				ProtocolID:        protoID,
				ExpectedAuthority: expectedAuth,
				ExpectedHead:      terminalHead,
				RequiredAttester:  coordPub.ID(),
			})
			immediate = append(immediate, pendingProtocolAttest{slotID: slotID, bundle: *exported})
		} else {
			slots = append(slots, nex.EvidenceSlot{
				ID:                slotID,
				Kind:              nex.EvidenceProtocolBundle,
				ProtocolID:        protoID,
				ExpectedAuthority: expectedAuth,
				ExpectedHead:      expectedHead,
				RequiredAttester:  coordPub.ID(),
			})
			deferred = append(deferred, slotID)
		}
		norm = append(norm, cleanSpec)
	}
	return slots, norm, immediate, deferred, nil
}

func (ls *liveSwarm) findEvidenceProtocolSlotLocked(rec *AccordRecord, rawKey string) (*EvidenceProtocolSpec, bool) {
	if rec == nil || len(rec.EvidenceProtocols) == 0 {
		return nil, false
	}
	trimmed := strings.TrimSpace(rawKey)
	clean := sanitizeName(trimmed)
	low := strings.ToLower(trimmed)
	for i := range rec.EvidenceProtocols {
		ep := &rec.EvidenceProtocols[i]
		if (clean != "" && (ep.ID == clean || ep.TaskName == clean)) || (low != "" && strings.ToLower(ep.ProtocolID) == low) {
			return ep, true
		}
	}
	return nil, false
}

// attestProtocolBundleEvidenceOffLock attests a finalized ProtocolBundle onto an open
// Accord whose EvidenceProtocolBundle slot was declared upfront, keeping stores.Accords.Transact
// and quorum AutoResolve off ls.mu. Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (ls *liveSwarm) attestProtocolBundleEvidenceOffLock(gateID, slotKey string) (bool, error) {
	gID := sanitizeName(gateID)
	ls.mu.RLock()
	rec, ok := ls.state.Accords[gID]
	if !ok || rec == nil {
		ls.mu.RUnlock()
		return false, fmt.Errorf("accord %q not found", gID)
	}
	if rec.Phase != nex.AccordPhaseOpen {
		phase := rec.Phase
		ls.mu.RUnlock()
		return false, fmt.Errorf("accord %q is already %s", rec.GateID, phase)
	}
	ep, found := ls.findEvidenceProtocolSlotLocked(rec, slotKey)
	accordID := rec.AccordID
	h := rec.Height
	voteByHeight := rec.VoteByHeight
	totalSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	ls.mu.RUnlock()

	if !found {
		return false, fmt.Errorf("protocol evidence slot %q is not declared on accord %q", slotKey, gID)
	}
	stores, _, releaseStores, err := ls.mgr.acquireSwarmStores(ls)
	if err != nil {
		return false, fmt.Errorf("acquire swarm stores for protocol attest %q: %w", ep.ID, err)
	}
	defer releaseStores()

	pBundle, err := stores.Protocols.Export(ep.ProtocolID)
	if err != nil {
		return false, fmt.Errorf("export protocol bundle %s for slot %q: %w", ep.ProtocolID, ep.ID, err)
	}
	if len(pBundle.Events) == 0 {
		return false, fmt.Errorf("protocol %s for slot %q has no events yet", ep.ProtocolID, ep.ID)
	}
	pHead := pBundle.Events[len(pBundle.Events)-1].ReceiptHash
	pView, err := VerifyProtocolBundleCached(DefaultProofCache(), pBundle, ep.ProtocolID, pHead)
	if err != nil {
		return false, fmt.Errorf("verify protocol bundle %s for slot %q: %w", ep.ProtocolID, ep.ID, err)
	}
	if pView.Phase != "complete" && pView.Phase != "incomplete" {
		return false, fmt.Errorf("protocol %s for slot %q is not terminal yet (phase=%s)", ep.ProtocolID, ep.ID, pView.Phase)
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return false, errors.New("coordinator identity missing")
	}
	if h < 1 {
		h = 1
	}
	if h >= voteByHeight {
		return false, fmt.Errorf("accord %q voting window closed; cannot attest protocol slot %q", gID, ep.ID)
	}

	accordScope := "swarm/accord/" + gID
	didApply := false
	txView, err := stores.Accords.Transact(accordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		for _, ev := range view.Evidence {
			if ev.EvidenceID == ep.ID {
				return nex.AccordCommand{}, nil, false, nil
			}
		}
		cmd := newAccordCommand(accordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-proto-"+ep.ID), h)
		pbCopy := pBundle
		cmd.Attest = &nex.AttestPayload{EvidenceID: ep.ID, Protocol: &pbCopy}
		sig, sErr := nex.SignAccordCommand(coordID, cmd)
		if sErr != nil {
			return nex.AccordCommand{}, nil, false, sErr
		}
		didApply = true
		return cmd, sig, true, nil
	})
	if err != nil {
		return false, fmt.Errorf("nexum Accord attest protocol %q on %q: %w", ep.ID, gID, err)
	}
	if !didApply {
		return false, nil
	}

	guards := evaluateOptionGuardsFromView(txView)

	ls.mu.Lock()
	cur := ls.state.Accords[gID]
	if cur == nil {
		ls.mu.Unlock()
		return true, fmt.Errorf("accord %q disappeared during protocol attest", gID)
	}
	now := time.Now().UTC()
	cur.Head = txView.Head
	if cur.Height < h+1 {
		cur.Height = h + 1
	}
	cur.UpdatedAt = now
	cur.GuardStatuses = guards
	ls.state.UpdatedAt = now

	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_evidence_attested",
		Author:       RoleCoordinator,
		TaskName:     ep.TaskName,
		AccordGateID: cur.GateID,
		Text:         fmt.Sprintf("Attested verified EvidenceProtocolBundle %q (protocol=%.12s, phase=%s) onto Accord %q", ep.ID, ep.ProtocolID, pView.Phase, cur.GateID),
		ReceiptHash:  txView.Head,
		Head:         txView.Head,
		Meta: map[string]string{
			"evidence_id": ep.ID,
			"kind":        string(nex.EvidenceProtocolBundle),
			"protocol_id": shortStr(ep.ProtocolID, 16),
			"phase":       pView.Phase,
			"attested":    fmt.Sprintf("%d/%d", len(txView.Evidence), totalSlots),
		},
	})
	ls.dirtySet.MarkAccord(cur.GateID)
	ls.dirtySet.MarkMeta()
	_ = ls.flushDirtyLocked()

	shouldAutoResolve := false
	if cur.AutoResolve && cur.Phase == nex.AccordPhaseOpen {
		votedActors := make(map[string]bool, len(cur.Ballots))
		for _, b := range cur.Ballots {
			votedActors[b.Voter] = true
		}
		if len(votedActors) >= len(cur.Voters) {
			shouldAutoResolve = true
		}
	}
	ls.mu.Unlock()

	if shouldAutoResolve {
		spec, specErr := loadAccordSpecFromStores(stores, accordID)
		allEvidenceReady := len(txView.Evidence) >= totalSlots
		if specErr == nil {
			allEvidenceReady = !hasPendingDeferredEvidence(spec, txView)
		}
		if allEvidenceReady {
			if err := ls.resolveAccordOffLock(gID, "automatic resolution once all ballots and deferred evidence were attested"); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

func hasAttestedSuccessorHashes(view nex.AccordView, evidenceID string) bool {
	for _, fact := range view.Evidence {
		if evidenceID != "" && fact.EvidenceID != evidenceID {
			continue
		}
		if fact.ProtocolPhase == "complete" && len(fact.SuccessorSpecs) > 0 {
			return true
		}
	}
	return false
}

func collectAttestedSuccessorHashesFromView(view nex.AccordView, evidenceID string) ([]string, error) {
	if evidenceID != "" {
		if strings.TrimSpace(evidenceID) == "" || len(evidenceID) > 64 {
			return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
		}
		for _, fact := range view.Evidence {
			if fact.EvidenceID != evidenceID {
				continue
			}
			if fact.ProtocolPhase != "complete" || len(fact.SuccessorSpecs) == 0 {
				return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
			}
			return slices.Clone(fact.SuccessorSpecs), nil
		}
		return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
	}
	seen := make(map[string]bool)
	var out []string
	for _, fact := range view.Evidence {
		if fact.ProtocolPhase != "complete" || len(fact.SuccessorSpecs) == 0 {
			continue
		}
		for _, h := range fact.SuccessorSpecs {
			if !isHex64(h) {
				return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
			}
			if !seen[h] {
				seen[h] = true
				out = append(out, h)
			}
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: %w", nex.ErrAccordBinding, nex.ErrAccordEvidence)
	}
	slices.Sort(out)
	return out, nil
}

func authorizeAccordBindingFromView(
	view nex.AccordView,
	opts AccordActuationOptions,
	now time.Time,
) (*AccordActuationResult, error) {
	res := &AccordActuationResult{
		AccordID:   view.ID,
		Head:       view.Head,
		ActuatedAt: now,
	}
	if view.Phase != nex.AccordPhaseDecided || view.Outcome == nil || view.Outcome.WinningBinding == nil {
		res.Error = fmt.Sprintf("accord is not decided with a winning binding (phase=%s)", view.Phase)
		return res, fmt.Errorf("%w: accord phase=%s", nex.ErrAccordBinding, view.Phase)
	}

	wb := view.Outcome.WinningBinding
	res.WinningOptionID = view.Outcome.WinningOptionID
	res.WinningCommitment = view.Outcome.WinningCommitment
	res.BindingKind = wb.Kind

	if wb.Commitment() == "" || wb.Commitment() != view.Outcome.WinningCommitment {
		res.Error = "winning binding commitment mismatch"
		return res, fmt.Errorf("%w: winning binding commitment mismatch", nex.ErrAccordBinding)
	}

	switch wb.Kind {
	case nex.BindingTaskSpec:
		if wb.TaskSpec == nil {
			res.Error = "binding task_spec is nil"
			return res, nex.ErrAccordBinding
		}
		if wb.TaskSpec.ID() != view.Outcome.WinningCommitment {
			res.Error = "AuthorizeTaskFromAccord failed: task commitment mismatch"
			return res, nex.ErrAccordBinding
		}
		res.Verified = true
		res.CreatedTaskID = wb.TaskSpec.ID()
		return res, nil

	case nex.BindingProtocolSpec:
		if wb.ProtocolSpec == nil {
			res.Error = "binding protocol_spec is nil"
			return res, nex.ErrAccordBinding
		}
		spec := cloneNexProtocolSpec(*wb.ProtocolSpec)
		if opts.AllowSuccessors && hasAttestedSuccessorHashes(view, opts.EvidenceID) {
			proposedHashes, err := collectAttestedSuccessorHashesFromView(view, opts.EvidenceID)
			if err != nil {
				res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", err)
				return res, err
			}
			if err := nex.ValidateSuccessorSpecs(proposedHashes, []nex.ProtocolSpec{spec}); err != nil {
				res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", err)
				return res, err
			}
		}
		if nex.Hash(spec) != view.Outcome.WinningCommitment {
			res.Error = "AuthorizeProtocolFromAccord failed: commitment mismatch"
			return res, nex.ErrAccordBinding
		}
		if _, err := nex.NewProtocol(spec); err != nil {
			res.Error = fmt.Sprintf("AuthorizeProtocolFromAccord failed: %v", err)
			return res, err
		}
		res.Verified = true
		res.ProtocolIDs = []string{nex.Hash(spec)}
		return res, nil

	case nex.BindingDisposition:
		res.Disposition = wb.Disposition
		res.ActionHash = wb.ActionHash
		res.ParametersHash = wb.ParametersHash
		candidate := nex.OptionBinding{
			Kind:           nex.BindingDisposition,
			Disposition:    wb.Disposition,
			ActionHash:     wb.ActionHash,
			ParametersHash: wb.ParametersHash,
		}
		if candidate.Commitment() == "" || candidate.Commitment() != view.Outcome.WinningCommitment {
			res.Error = "AuthorizeDispositionFromAccord failed: commitment mismatch"
			return res, nex.ErrAccordBinding
		}
		if opts.AllowSuccessors && len(opts.SuccessorSpecs) > 0 && (wb.Disposition == "continue" || wb.Disposition == "retry") {
			proposedHashes, err := collectAttestedSuccessorHashesFromView(view, opts.EvidenceID)
			if err != nil {
				res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", err)
				return res, err
			}
			if err := nex.ValidateSuccessorSpecs(proposedHashes, opts.SuccessorSpecs); err != nil {
				res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", err)
				return res, err
			}
			wantActionHash, err := nex.SuccessorSpecsCommitment(opts.SuccessorSpecs)
			if err != nil || wb.ActionHash != wantActionHash {
				res.Error = "AuthorizeSuccessorsFromAccord failed: action_hash mismatch"
				return res, nex.ErrAccordBinding
			}
			ids := make([]string, len(opts.SuccessorSpecs))
			for i, s := range opts.SuccessorSpecs {
				if _, pErr := nex.NewProtocol(s); pErr != nil {
					res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", pErr)
					return res, pErr
				}
				ids[i] = nex.Hash(s)
			}
			res.ProtocolIDs = ids
		}
		res.Verified = true
		return res, nil

	default:
		res.Error = fmt.Sprintf("unsupported binding kind %q", wb.Kind)
		return res, fmt.Errorf("%w: unsupported binding kind %q", nex.ErrAccordBinding, wb.Kind)
	}
}

// VerifyAndAuthorizeAccordBinding runs single-pass offline verification via
// VerifyAccordBundleCached and validates the binding purely from the verified AccordView,
// failing closed on any tamper, commitment mismatch, non-decided phase, or unproposed successor.
func VerifyAndAuthorizeAccordBinding(
	bundle nex.AccordBundle,
	expectedAccordID, expectedHead string,
	opts AccordActuationOptions,
) (*AccordActuationResult, nex.AccordView, error) {
	now := time.Now().UTC()
	view, err := VerifyAccordBundleCached(DefaultProofCache(), bundle, expectedAccordID, expectedHead)
	if err != nil {
		return &AccordActuationResult{
			AccordID:   expectedAccordID,
			Head:       expectedHead,
			ActuatedAt: now,
			Error:      fmt.Sprintf("offline VerifyAccordBundle failed: %v", err),
		}, nex.AccordView{}, fmt.Errorf("offline VerifyAccordBundle failed: %w", err)
	}
	res, authErr := authorizeAccordBindingFromView(view, opts, now)
	res.AccordID = expectedAccordID
	res.Head = expectedHead
	return res, view, authErr
}

// actuateDecidedAccordOffLock verifies bundle (or uses caller-supplied preVerifiedView)
// and creates authorized v2 protocols completely off ls.mu, acquiring ls.mu only briefly
// to commit Task/Disposition state and append the commitment card.
// Caller must hold accordOpLock(gateID) and MUST NOT hold ls.mu.
func (ls *liveSwarm) actuateDecidedAccordOffLock(
	gateID string,
	recSnapshot AccordRecord,
	stores *NexumStores,
	bundle nex.AccordBundle,
	preVerifiedView *nex.AccordView,
	head string,
	now time.Time,
) (*AccordActuationResult, error) {
	gID := sanitizeName(gateID)
	accordID := recSnapshot.AccordID
	opts := AccordActuationOptions{
		AllowSuccessors: recSnapshot.AllowSuccessors,
		SuccessorSpecs:  cloneProtocolSpecs(recSnapshot.SuccessorSpecs),
	}

	var (
		res  *AccordActuationResult
		view nex.AccordView
		err  error
	)
	if preVerifiedView != nil && preVerifiedView.ID == accordID && (head == "" || preVerifiedView.Head == head) {
		view = *preVerifiedView
		res, err = authorizeAccordBindingFromView(view, opts, now)
		res.AccordID = accordID
		res.Head = head
	} else {
		res, view, err = VerifyAndAuthorizeAccordBinding(bundle, accordID, head, opts)
	}
	res.GateID = recSnapshot.GateID
	res.ActuatedAt = now

	if err == nil {
		switch res.BindingKind {
		case nex.BindingProtocolSpec:
			spec := cloneNexProtocolSpec(*view.Outcome.WinningBinding.ProtocolSpec)
			id, cErr := stores.Protocols.Create(spec)
			if cErr != nil && !errors.Is(cErr, nex.ErrExists) {
				err = fmt.Errorf("CreateProtocolFromAccord: %w", cErr)
				res.Error = err.Error()
			} else {
				if id != "" {
					res.ProtocolIDs = []string{id}
				} else {
					res.ProtocolIDs = []string{nex.Hash(spec)}
				}
				res.Actuated = true
				if opts.AllowSuccessors && hasAttestedSuccessorHashes(view, opts.EvidenceID) {
					res.Summary = fmt.Sprintf("Authorized and created successor protocol %.12s from decided Accord %q", shortStr(res.ProtocolIDs[0], 12), recSnapshot.GateID)
				} else {
					res.Summary = fmt.Sprintf("Authorized and created v2 protocol %.12s from decided Accord %q", shortStr(res.ProtocolIDs[0], 12), recSnapshot.GateID)
				}
			}
		case nex.BindingDisposition:
			if opts.AllowSuccessors && len(opts.SuccessorSpecs) > 0 && (res.Disposition == "continue" || res.Disposition == "retry") {
				ids := make([]string, 0, len(opts.SuccessorSpecs))
				for _, s := range opts.SuccessorSpecs {
					id, cErr := stores.Protocols.Create(cloneNexProtocolSpec(s))
					if cErr != nil && !errors.Is(cErr, nex.ErrExists) {
						err = fmt.Errorf("CreateSuccessorsFromAccord: %w", cErr)
						res.Error = err.Error()
						break
					}
					if id == "" {
						id = nex.Hash(s)
					}
					ids = append(ids, id)
				}
				if err == nil && len(ids) > 0 {
					res.ProtocolIDs = ids
				}
			}
		}
	}

	ls.mu.Lock()
	rec := ls.state.Accords[gID]
	if rec == nil {
		ls.mu.Unlock()
		if err != nil {
			return res, err
		}
		return res, fmt.Errorf("accord %q disappeared during actuation", gID)
	}
	if err != nil {
		res.Actuated = false
		if res.Error == "" {
			res.Error = err.Error()
		}
		rec.ActuatedResults = append(rec.ActuatedResults, *res)
		ls.dirtySet.MarkAccord(rec.GateID)
		ls.dirtySet.MarkMeta()
		ls.mu.Unlock()
		return res, err
	}

	switch res.BindingKind {
	case nex.BindingTaskSpec:
		if actErr := ls.actuateTaskSpecLocked(rec, stores, cloneNexTaskSpec(*view.Outcome.WinningBinding.TaskSpec), res, now); actErr != nil {
			res.Actuated = false
			res.Error = actErr.Error()
			rec.ActuatedResults = append(rec.ActuatedResults, *res)
			ls.dirtySet.MarkAccord(rec.GateID)
			ls.dirtySet.MarkMeta()
			ls.mu.Unlock()
			return res, actErr
		}
	case nex.BindingDisposition:
		ls.actuateDispositionLocked(rec, res, now)
	}

	rec.ActuatedResults = append(rec.ActuatedResults, *res)
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
	ls.dirtySet.MarkAccord(rec.GateID)
	ls.dirtySet.MarkMeta()

	meta := map[string]string{
		"binding_kind":       string(res.BindingKind),
		"winning_option":     res.WinningOptionID,
		"winning_commitment": shortStr(res.WinningCommitment, 16),
		"actuated":           fmt.Sprintf("%t", res.Actuated),
	}
	if res.CreatedTaskName != "" {
		meta["created_task"] = res.CreatedTaskName
		meta["created_task_id"] = shortStr(res.CreatedTaskID, 16)
	}
	if len(res.ProtocolIDs) > 0 {
		meta["protocol_ids"] = strings.Join(res.ProtocolIDs, ",")
	}
	if res.AppliedDisposition != "" {
		meta["disposition"] = res.AppliedDisposition
	}
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_binding_actuated",
		Author:       RoleCoordinator,
		TaskName:     res.CreatedTaskName,
		AccordGateID: rec.GateID,
		Text:         nonEmpty(res.Summary, fmt.Sprintf("Actuated %s binding from decided Accord %q (option=%q)", res.BindingKind, rec.GateID, res.WinningOptionID)),
		ReceiptHash:  head,
		Head:         head,
		Meta:         meta,
	})
	ls.mu.Unlock()
	return res, nil
}

// actuateTaskSpecLocked anchors an Accord-authorized TaskSpec verbatim into GoalStore
// and materializes a live claimable TaskRecord in ls.state. Caller must hold ls.mu.
func (ls *liveSwarm) actuateTaskSpecLocked(
	rec *AccordRecord,
	stores *NexumStores,
	taskSpec nex.TaskSpec,
	res *AccordActuationResult,
	now time.Time,
) error {
	taskID := taskSpec.ID()
	// Idempotent: if a task with this exact TaskID is already present, report it cleanly.
	for _, existingName := range ls.state.TaskOrder {
		if existing := ls.state.Tasks[existingName]; existing != nil && existing.TaskID == taskID {
			res.CreatedTaskName = existing.Name
			res.CreatedTaskID = taskID
			res.Actuated = true
			res.Summary = fmt.Sprintf("Authorized task %q (%.12s) already anchored from Accord %q", existing.Name, taskID, rec.GateID)
			return nil
		}
	}

	if taskSpec.GoalID != ls.state.NexumGoalID {
		return fmt.Errorf("%w: bound task goal_id %s does not match swarm goal_id %s", nex.ErrAccordBinding, taskSpec.GoalID, ls.state.NexumGoalID)
	}

	coordID, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
	if err != nil || !ok {
		return errors.New("coordinator identity missing for BindingTaskSpec actuation")
	}

	// Anchor verbatim taskSpec into GoalStore unless already present in GoalPlan.
	if _, loadErr := stores.Goals.Task(ls.state.NexumGoalID, taskID); loadErr != nil {
		rev := nex.PlanRevision{
			GoalID:    ls.state.NexumGoalID,
			Head:      ls.state.NexumPlanHead,
			Planner:   coordPub.ID(),
			RequestID: sanitizeName(fmt.Sprintf("actuate-task-%s-%s", rec.GateID, res.WinningOptionID)),
			Tasks:     []nex.TaskSpec{taskSpec},
		}
		newHead, applyErr := stores.Goals.Apply(rev, nex.Sign(coordID, nex.PlanSignatureDomain, rev))
		if applyErr != nil {
			return fmt.Errorf("GoalStore.Apply(actuate BindingTaskSpec): %w", applyErr)
		}
		ls.state.NexumPlanHead = newHead
	}

	// Derive a deterministic, collision-free TaskRecord name.
	baseName := sanitizeName(strings.TrimPrefix(taskSpec.Nonce, "task-"))
	if baseName == "" {
		baseName = sanitizeName(fmt.Sprintf("actuated-%s-%s", rec.GateID, res.WinningOptionID))
	}
	taskName := baseName
	for suffix := 2; ls.state.Tasks[taskName] != nil; suffix++ {
		taskName = sanitizeName(fmt.Sprintf("%s-%d", baseName, suffix))
	}

	var gateDeps []TaskGateDepSpec
	for _, gd := range taskSpec.GateDependencies {
		gateDeps = append(gateDeps, TaskGateDepSpec{
			GateID:        gd.GateID,
			RequiredPhase: gd.RequiredPhase,
			OptionID:      gd.OptionID,
		})
	}
	outs := slices.Clone(taskSpec.Outputs)
	if len(outs) == 0 {
		outs = []string{"output"}
	}
	failOuts := slices.Clone(taskSpec.FailureOutputs)
	if len(failOuts) == 0 {
		failOuts = []string{"partial"}
	}

	newTask := &TaskRecord{
		Name:               taskName,
		Purpose:            taskSpec.Purpose,
		AcceptanceCriteria: fmt.Sprintf("Satisfy Accord %q (%s) authorized TaskSpec %s", rec.GateID, res.WinningOptionID, shortStr(taskID, 16)),
		Scope:              taskSpec.Scope,
		Outputs:            outs,
		FailureOutputs:     failOuts,
		PinnedDeps:         slices.Clone(taskSpec.Dependencies),
		GateDeps:           gateDeps,
		DissentPolicy:      "block",
		TaskID:             taskID,
		PlanRegistered:     true,
		Artifacts:          make(map[string]nex.ArtifactRef),
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	initialStatus := TaskStatusUnclaimed
	if len(gateDeps) > 0 {
		gReady, gMismatch := ls.evaluateGateDepsLocked(newTask)
		switch {
		case gReady:
			initialStatus = TaskStatusUnclaimed
		case gMismatch:
			initialStatus = TaskStatusBlocked
		default:
			initialStatus = TaskStatusWaitingGate
		}
	}
	initTaskPhaseLocked(newTask, initialStatus, now)
	if ls.state.Tasks == nil {
		ls.state.Tasks = make(map[string]*TaskRecord)
	}
	ls.state.Tasks[taskName] = newTask
	ls.state.TaskOrder = append(ls.state.TaskOrder, taskName)
	ls.dirtySet.MarkTask(taskName)

	res.CreatedTaskName = taskName
	res.CreatedTaskID = taskID
	res.Actuated = true
	res.Summary = fmt.Sprintf("Authorized and created task %q (task_id=%.12s, status=%s) from decided Accord %q option %q",
		taskName, taskID, initialStatus, rec.GateID, res.WinningOptionID)
	return nil
}

// actuateDispositionLocked applies an offline-verified BindingDisposition decision
// onto live swarm state and attention records. Caller must hold ls.mu.
func (ls *liveSwarm) actuateDispositionLocked(rec *AccordRecord, res *AccordActuationResult, now time.Time) {
	disp := strings.ToLower(strings.TrimSpace(res.Disposition))
	res.AppliedDisposition = disp
	res.Actuated = true

	switch disp {
	case "refuse":
		// Block any still-unclaimed/waiting evidence tasks bound to this Accord.
		for _, tn := range rec.EvidenceTasks {
			t := ls.state.Tasks[tn]
			if t == nil {
				continue
			}
			if t.Status == TaskStatusUnclaimed || t.Status == TaskStatusWaitingDeps || t.Status == TaskStatusWaitingGate {
				setTaskStatusLocked(t, TaskStatusBlocked, now)
				t.ResolutionDisposition = "refuse"
				t.ResolutionReason = fmt.Sprintf("refused by decided Accord %q (option=%s)", rec.GateID, res.WinningOptionID)
				t.UpdatedAt = now
				ls.dirtySet.MarkTask(tn)
				res.AffectedTasks = append(res.AffectedTasks, tn)
			}
		}
		evID := fmt.Sprintf("accord-refused-%s-%d", rec.GateID, ls.state.BoardSeq+1)
		ls.state.Attention = append(ls.state.Attention, AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    rec.GateID,
			Kind:      "accord_refused",
			Summary:   fmt.Sprintf("Accord %q actuated disposition=refuse (option=%s)", rec.GateID, res.WinningOptionID),
			Detail:    fmt.Sprintf("Winning commitment %s authorized refusal; affected_tasks=%v", shortStr(res.WinningCommitment, 16), res.AffectedTasks),
			Pending:   true,
		})
		if len(ls.state.Attention) > maxAttentionEvents {
			ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
		}
		res.Summary = fmt.Sprintf("Actuated disposition=refuse from decided Accord %q (option=%q, blocked_tasks=%d)", rec.GateID, res.WinningOptionID, len(res.AffectedTasks))

	case "renegotiate":
		evID := fmt.Sprintf("accord-renegotiate-%s-%d", rec.GateID, ls.state.BoardSeq+1)
		ls.state.Attention = append(ls.state.Attention, AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    rec.GateID,
			Kind:      "accord_renegotiate",
			Summary:   fmt.Sprintf("Accord %q actuated disposition=renegotiate (option=%s)", rec.GateID, res.WinningOptionID),
			Detail:    fmt.Sprintf("Winning commitment %s authorized renegotiation; coordinate revised successor specs via @coordinator / spec-defect-renegotiator.", shortStr(res.WinningCommitment, 16)),
			Pending:   true,
		})
		if len(ls.state.Attention) > maxAttentionEvents {
			ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
		}
		res.Summary = fmt.Sprintf("Actuated disposition=renegotiate from decided Accord %q (option=%q, commitment=%.12s)", rec.GateID, res.WinningOptionID, res.WinningCommitment)

	case "hold":
		evID := fmt.Sprintf("accord-hold-%s-%d", rec.GateID, ls.state.BoardSeq+1)
		ls.state.Attention = append(ls.state.Attention, AttentionEvent{
			ID:        evID,
			Timestamp: now,
			GateID:    rec.GateID,
			Kind:      "accord_hold",
			Summary:   fmt.Sprintf("Accord %q actuated disposition=hold (option=%s)", rec.GateID, res.WinningOptionID),
			Pending:   true,
		})
		if len(ls.state.Attention) > maxAttentionEvents {
			ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
		}
		res.Summary = fmt.Sprintf("Actuated disposition=hold from decided Accord %q (option=%q)", rec.GateID, res.WinningOptionID)

	default:
		if len(res.ProtocolIDs) > 0 {
			res.Summary = fmt.Sprintf("Actuated disposition=%s and created %d successor protocol(s) from decided Accord %q (option=%q)",
				disp, len(res.ProtocolIDs), rec.GateID, res.WinningOptionID)
		} else {
			res.Summary = fmt.Sprintf("Actuated disposition=%s from decided Accord %q (option=%q, commitment=%.12s)",
				disp, rec.GateID, res.WinningOptionID, res.WinningCommitment)
		}
	}
}

// ActuateAccordBinding verifies an explicitly supplied AccordBundle offline against
// expectedHead (or the stored Accord's head when empty) and actuates its decided
// WinningBinding under the per-accord mutex, keeping verification and ProtocolStore creation off ls.mu.
func (m *Manager) ActuateAccordBinding(
	swarmID, callerConvID, gateID string,
	bundle nex.AccordBundle,
	expectedHead string,
	successors []nex.ProtocolSpec,
) (*AccordActuationResult, error) {
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return nil, err
	}
	if caller != RoleCoordinator {
		return nil, errors.New("only @coordinator may actuate an Accord binding")
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return nil, errors.New("gate_id is required")
	}

	opLock := ls.getAccordOpLock(gID)
	opLock.Lock()
	defer opLock.Unlock()

	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for ActuateAccordBinding(%q): %w", gID, err)
	}
	defer releaseStores()

	ls.mu.Lock()
	rec, ok := ls.state.Accords[gID]
	if !ok || rec == nil {
		ls.mu.Unlock()
		return nil, fmt.Errorf("accord %q not found", gID)
	}
	head := strings.TrimSpace(expectedHead)
	if head == "" {
		head = rec.Head
	}
	prevSucc := rec.SuccessorSpecs
	if len(successors) > 0 {
		rec.SuccessorSpecs = cloneProtocolSpecs(successors)
	}
	recSnapshot := cloneAccord(rec)
	ls.mu.Unlock()

	res, actErr := ls.actuateDecidedAccordOffLock(gID, *recSnapshot, stores, bundle, nil, head, time.Now().UTC())
	if actErr != nil && len(successors) > 0 {
		ls.mu.Lock()
		if cur := ls.state.Accords[gID]; cur != nil {
			cur.SuccessorSpecs = prevSucc
		}
		ls.mu.Unlock()
	}
	ls.mu.Lock()
	ls.dirtySet.MarkAccord(gID)
	ls.dirtySet.MarkMeta()
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()
	return res, actErr
}

func (ls *liveSwarm) findSpecDefectRenegotiatorsLocked() []string {
	var out []string
	for name, mem := range ls.state.Members {
		if mem == nil || mem.State == MemberStateKilled || name == RoleCoordinator {
			continue
		}
		agentLow := strings.ToLower(strings.TrimSpace(mem.Agent))
		nameLow := strings.ToLower(strings.TrimSpace(name))
		if agentLow == "spec-defect-renegotiator" ||
			strings.Contains(agentLow, "renegotiator") ||
			strings.Contains(nameLow, "renegotiator") {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// routeWorkSpecDefectLocked routes a reviewed task whose WorkReport.Outcome is
// nex.WorkSpecDefect ("specification_defect_reported") cleanly OUT of blind
// AutoSettle accept/rework/escalation loops so @coordinator or spec-defect-renegotiator
// can resolve with disposition="renegotiate"|"refuse" and optional successor_specs[].
// Caller must hold ls.mu.
func (ls *liveSwarm) routeWorkSpecDefectLocked(
	rec *TaskRecord,
	caller, verdictLabel, assessment string,
	entrySeq uint64,
	now time.Time,
	deferPersist bool,
) (*TaskRecord, []wakeRequest) {
	taskName := rec.Name
	renegotiators := ls.findSpecDefectRenegotiatorsLocked()
	mentions := []string{RoleCoordinator}
	mentions = append(mentions, renegotiators...)

	evID := fmt.Sprintf("spec-defect-renegotiate-%s-g%d", taskName, rec.Generation)
	summary := fmt.Sprintf("Task %q reported specification_defect_reported (gen=%d, witness @%s %s) — routed out of blind AutoSettle rework for renegotiation",
		taskName, rec.Generation, caller, verdictLabel)
	detail := fmt.Sprintf("Report summary: %s | Witness @%s assessment: %s",
		truncateText(rec.ReportSummary, 200), caller, truncateText(assessment, 240))

	alreadyPending := false
	for i := range ls.state.Attention {
		if ls.state.Attention[i].ID == evID && ls.state.Attention[i].Pending {
			alreadyPending = true
			break
		}
	}
	if !alreadyPending {
		ls.state.Attention = append(ls.state.Attention, AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: rec.Assignee,
			TaskName:   taskName,
			Kind:       "spec_defect_renegotiate",
			Summary:    summary,
			Detail:     detail,
			Pending:    true,
		})
		if len(ls.state.Attention) > maxAttentionEvents {
			ls.state.Attention = ls.state.Attention[len(ls.state.Attention)-maxAttentionEvents:]
		}
		if ls.mgr != nil {
			ls.mgr.notifyEscalation(EscalationEvent{
				SwarmID:    ls.state.SwarmID,
				EventID:    evID,
				Kind:       "spec_defect_renegotiate",
				MemberName: rec.Assignee,
				TaskName:   taskName,
				Summary:    summary,
				Detail:     detail,
			})
		}
	}

	routedEntry, _ := ls.appendBoardLocked(BoardEntry{
		Kind:     BoardKindCommitment,
		Action:   "spec_defect_routed",
		Author:   RoleCoordinator,
		Mentions: mentions,
		TaskName: taskName,
		Channel:  "task:" + taskName,
		Text:     summary + " -> resolve via nex_task_resolve(outcome=\"reject\", disposition=\"renegotiate\"|\"refuse\", successor_specs=[...])",
		Head:     rec.ProtocolHead,
		Meta: map[string]string{
			"work_outcome": string(nex.WorkSpecDefect),
			"generation":   fmt.Sprintf("%d", rec.Generation),
			"channel":      "task:" + taskName,
		},
	})
	if routedEntry.Seq > entrySeq {
		entrySeq = routedEntry.Seq
	}
	ls.dirtySet.MarkMeta()
	ls.dirtySet.MarkTask(taskName)
	if !deferPersist {
		_ = ls.flushDirtyLocked()
	}

	actionHint := fmt.Sprintf("- SPEC DEFECT RENEGOTIATION on %q (gen=%d, report_outcome=%s, witness @%s %s): %s -> bypassed blind AutoSettle rework. Resolve via `nex_task_resolve(swarm_id=%q, task_name=%q, outcome=\"reject\", disposition=\"renegotiate\", successor_specs=[...], reason=\"...\")` (or `disposition=\"refuse\"`).",
		taskName, rec.Generation, nex.WorkSpecDefect, caller, verdictLabel, truncateText(assessment, 180), ls.state.SwarmID, taskName)

	var wakes []wakeRequest
	for _, target := range mentions {
		if target == caller {
			continue
		}
		mem := ls.state.Members[target]
		if mem == nil || mem.State == MemberStateKilled || mem.ConversationID == "" {
			continue
		}
		wakes = append(wakes, wakeRequest{
			swarmID:      ls.state.SwarmID,
			memberName:   target,
			convID:       mem.ConversationID,
			modelEnum:    mem.ModelEnum,
			seq:          entrySeq,
			reason:       fmt.Sprintf("specification_defect_reported on task %q requires renegotiation", taskName),
			actionPrompt: actionHint,
			urgent:       true,
			commitment:   true,
		})
	}
	return cloneTask(rec), wakes
}

type proofExportVisited struct {
	mu      sync.Mutex
	visited map[string]bool
}

func (v *proofExportVisited) claim(swarmID string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.visited[swarmID] {
		return false
	}
	v.visited[swarmID] = true
	return true
}

func runParallelRange(n, workers int, fn func(i int)) {
	if n <= 0 {
		return
	}
	if n == 1 || workers == 1 {
		for i := range n {
			fn(i)
		}
		return
	}
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	par := min(workers, n)
	var wg sync.WaitGroup
	jobs := make(chan int, n)
	for i := range n {
		jobs <- i
	}
	close(jobs)
	for range par {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				fn(idx)
			}
		}()
	}
	wg.Wait()
}

// ExportSwarmProofs performs a strictly read-only export and parallel offline
// cryptographic verification (backed by VerifiedProofCache) of TaskHandoffs,
// AccordBundles, EvidenceProtocolBundles, and optional descendant ChildSwarmProofRollups.
func (m *Manager) ExportSwarmProofs(req ExportProofsRequest) (*ProofExportBundle, error) {
	return m.exportSwarmProofsRecursive(req, &proofExportVisited{visited: make(map[string]bool)})
}

func (m *Manager) exportSwarmProofsRecursive(req ExportProofsRequest, visited *proofExportVisited) (*ProofExportBundle, error) {
	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	if !visited.claim(swarmID) {
		return nil, nil
	}

	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureVaultAndArtifacts(ls); err != nil {
		return nil, err
	}
	stores, _, releaseStores, err := m.acquireSwarmStores(ls)
	if err != nil {
		return nil, fmt.Errorf("acquire swarm stores for ExportSwarmProofs(%s): %w", swarmID, err)
	}
	defer releaseStores()

	ls.mu.RLock()
	snap := cloneSwarmSnapshot(ls.state)
	vault := ls.vault
	arts := ls.artifacts
	vaultTrusted := ls.trustedLifecycleAuthoritiesLocked()
	ls.mu.RUnlock()

	out := &ProofExportBundle{
		SwarmID:       snap.SwarmID,
		GoalID:        snap.NexumGoalID,
		PlanHead:      snap.NexumPlanHead,
		ExportedAtUTC: time.Now().UTC(),
		AllVerified:   true,
	}

	// Build task selection list.
	var taskNames []string
	if len(req.TaskNames) > 0 {
		seen := make(map[string]bool, len(req.TaskNames))
		for _, raw := range req.TaskNames {
			tn := sanitizeName(raw)
			if tn == "" || seen[tn] {
				continue
			}
			if _, ok := snap.Tasks[tn]; !ok {
				return nil, fmt.Errorf("task %q not found in swarm %s", raw, swarmID)
			}
			seen[tn] = true
			taskNames = append(taskNames, tn)
		}
	} else {
		taskNames = slices.Clone(snap.TaskOrder)
	}

	// 1. Export & parallel batch offline-verify finalized TaskHandoffs + unique Artifacts.
	type exportedTaskJob struct {
		itemIdx    int
		taskID     string
		resultHash string
		handoff    nex.TaskHandoff
	}
	var (
		handoffJobs   []exportedTaskJob
		batchHandoffs []nex.TaskHandoff
		batchTaskIDs  []string
		batchHashes   []string
	)
	for _, tn := range taskNames {
		t := snap.Tasks[tn]
		if t == nil || t.Result == nil {
			continue
		}
		item := ExportedTaskHandoff{
			TaskName:   t.Name,
			TaskID:     t.TaskID,
			ProtocolID: t.ProtocolID,
			Head:       t.Result.Head,
			ResultHash: nex.Hash(*t.Result),
			Outcome:    t.Result.Outcome,
		}
		claimReq, claimSig, ok := vault.Claim(t.ProtocolID)
		if !ok {
			item.Error = "missing claim signature in vault"
			out.AllVerified = false
			out.TaskHandoffs = append(out.TaskHandoffs, item)
			continue
		}
		ho, expErr := stores.Coordination.ExportHandoffRaw(claimReq, claimSig)
		if expErr != nil {
			item.Error = expErr.Error()
			out.AllVerified = false
			out.TaskHandoffs = append(out.TaskHandoffs, item)
			continue
		}
		item.Handoff = ho
		idx := len(out.TaskHandoffs)
		out.TaskHandoffs = append(out.TaskHandoffs, item)
		handoffJobs = append(handoffJobs, exportedTaskJob{
			itemIdx:    idx,
			taskID:     t.TaskID,
			resultHash: item.ResultHash,
			handoff:    ho,
		})
		batchHandoffs = append(batchHandoffs, ho)
		batchTaskIDs = append(batchTaskIDs, t.TaskID)
		batchHashes = append(batchHashes, item.ResultHash)
	}

	if len(handoffJobs) > 0 {
		proofCache := DefaultProofCache()
		verResults, verErrs := VerifyTaskHandoffsPerItemCached(proofCache, batchHandoffs, batchTaskIDs, batchHashes, runtime.GOMAXPROCS(0))

		uniqueDigests := make([]string, 0)
		seenDigest := make(map[string]bool)
		for j := range handoffJobs {
			if verErrs[j] != nil {
				continue
			}
			for _, art := range verResults[j].Artifacts {
				if !seenDigest[art.Digest] {
					seenDigest[art.Digest] = true
					uniqueDigests = append(uniqueDigests, art.Digest)
				}
			}
		}
		artErrByDigest := make(map[string]error, len(uniqueDigests))
		if len(uniqueDigests) > 0 {
			artErrs := make([]error, len(uniqueDigests))
			runParallelRange(len(uniqueDigests), runtime.GOMAXPROCS(0), func(i int) {
				artErrs[i] = VerifyArtifactStoreCached(proofCache, arts, uniqueDigests[i])
			})
			for i, d := range uniqueDigests {
				if artErrs[i] != nil {
					artErrByDigest[d] = artErrs[i]
				}
			}
		}

		for j, job := range handoffJobs {
			item := &out.TaskHandoffs[job.itemIdx]
			if verErrs[j] != nil {
				item.Error = verErrs[j].Error()
				out.AllVerified = false
				continue
			}
			artOK := true
			for _, art := range verResults[j].Artifacts {
				if gErr := artErrByDigest[art.Digest]; gErr != nil {
					artOK = false
					item.Error = fmt.Sprintf("artifact %s (%s) verification failed: %v", art.Slot, art.Digest, gErr)
					out.AllVerified = false
					break
				}
			}
			item.Verified = artOK
		}
	}

	// Build accord selection list.
	var gateIDs []string
	if len(req.AccordGateIDs) > 0 {
		seen := make(map[string]bool, len(req.AccordGateIDs))
		for _, raw := range req.AccordGateIDs {
			gid := sanitizeName(raw)
			if gid == "" || seen[gid] {
				continue
			}
			if _, ok := snap.Accords[gid]; !ok {
				return nil, fmt.Errorf("accord %q not found in swarm %s", raw, swarmID)
			}
			seen[gid] = true
			gateIDs = append(gateIDs, gid)
		}
	} else {
		gateIDs = slices.Clone(snap.AccordOrder)
	}

	// 2. Export & parallel offline-verify AccordBundles + attested/associated EvidenceProtocolBundles.
	type accordVerifyJob struct {
		itemIdx  int
		accordID string
		head     string
		bundle   nex.AccordBundle
	}
	type protoVerifyJob struct {
		itemIdx    int
		protocolID string
		head       string
		bundle     nex.ProtocolBundle
	}
	var (
		accordJobs []accordVerifyJob
		protoJobs  []protoVerifyJob
	)
	seenProtoEv := make(map[string]bool)
	for _, gid := range gateIDs {
		ac := snap.Accords[gid]
		if ac == nil || ac.AccordID == "" {
			continue
		}
		item := ExportedAccordBundle{
			GateID:   ac.GateID,
			AccordID: ac.AccordID,
			Phase:    ac.Phase,
			Head:     ac.Head,
			Sealed:   ac.Privacy == nex.BallotPrivacySealedPaillier,
		}
		bundle, expErr := stores.Accords.Export(ac.AccordID)
		if expErr != nil {
			item.Error = expErr.Error()
			out.AllVerified = false
			out.AccordBundles = append(out.AccordBundles, item)
			continue
		}
		item.Bundle = bundle
		aIdx := len(out.AccordBundles)
		out.AccordBundles = append(out.AccordBundles, item)
		accordJobs = append(accordJobs, accordVerifyJob{
			itemIdx:  aIdx,
			accordID: ac.AccordID,
			head:     ac.Head,
			bundle:   bundle,
		})

		slotProtoID := make(map[string]string, len(bundle.Spec.Evidence))
		for _, slot := range bundle.Spec.Evidence {
			if slot.Kind == nex.EvidenceProtocolBundle {
				slotProtoID[slot.ID] = slot.ProtocolID
			}
		}
		for _, ev := range bundle.Events {
			if ev.Command.Action != "attest" || ev.Command.Attest == nil || ev.Command.Attest.Protocol == nil {
				continue
			}
			evID := ev.Command.Attest.EvidenceID
			pb := *ev.Command.Attest.Protocol
			protoID := slotProtoID[evID]
			if protoID == "" {
				protoID = nex.Hash(pb.Spec)
			}
			dedupKey := gid + ":" + evID + ":" + protoID
			if seenProtoEv[dedupKey] {
				continue
			}
			seenProtoEv[dedupKey] = true

			pHead := ""
			if len(pb.Events) > 0 {
				pHead = pb.Events[len(pb.Events)-1].ReceiptHash
			}
			epIdx := len(out.EvidenceProtocolBundles)
			out.EvidenceProtocolBundles = append(out.EvidenceProtocolBundles, ExportedEvidenceProtocolBundle{
				GateID:     gid,
				EvidenceID: evID,
				ProtocolID: protoID,
				Head:       pHead,
				Bundle:     pb,
			})
			protoJobs = append(protoJobs, protoVerifyJob{
				itemIdx:    epIdx,
				protocolID: protoID,
				head:       pHead,
				bundle:     pb,
			})
		}

		for _, ep := range ac.EvidenceProtocols {
			dedupKey := gid + ":" + ep.ID + ":" + ep.ProtocolID
			if seenProtoEv[dedupKey] || ep.ProtocolID == "" {
				continue
			}
			pb, pErr := stores.Protocols.Export(ep.ProtocolID)
			if pErr != nil {
				continue
			}
			seenProtoEv[dedupKey] = true
			pHead := ep.ProtocolID
			if len(pb.Events) > 0 {
				pHead = pb.Events[len(pb.Events)-1].ReceiptHash
			}
			epIdx := len(out.EvidenceProtocolBundles)
			out.EvidenceProtocolBundles = append(out.EvidenceProtocolBundles, ExportedEvidenceProtocolBundle{
				GateID:     gid,
				EvidenceID: ep.ID,
				ProtocolID: ep.ProtocolID,
				Head:       pHead,
				Bundle:     pb,
			})
			protoJobs = append(protoJobs, protoVerifyJob{
				itemIdx:    epIdx,
				protocolID: ep.ProtocolID,
				head:       pHead,
				bundle:     pb,
			})
		}
	}

	if len(accordJobs) > 0 || len(protoJobs) > 0 {
		proofCache := DefaultProofCache()
		type accordRes struct {
			verified bool
			guards   []nex.OptionGuardStatus
			errStr   string
		}
		type protoRes struct {
			verified bool
			phase    string
			errStr   string
		}
		accordResults := make([]accordRes, len(accordJobs))
		protoResults := make([]protoRes, len(protoJobs))

		totalJobs := len(accordJobs) + len(protoJobs)
		runParallelRange(totalJobs, runtime.GOMAXPROCS(0), func(i int) {
			if i < len(accordJobs) {
				job := accordJobs[i]
				view, verErr := VerifyAccordBundleCached(proofCache, job.bundle, job.accordID, job.head)
				if verErr != nil {
					accordResults[i] = accordRes{errStr: verErr.Error()}
					return
				}
				accordResults[i] = accordRes{
					verified: true,
					guards:   evaluateOptionGuardsFromView(view),
				}
				return
			}
			job := protoJobs[i-len(accordJobs)]
			pView, pvErr := VerifyProtocolBundleCached(proofCache, job.bundle, job.protocolID, job.head)
			if pvErr != nil {
				protoResults[i-len(accordJobs)] = protoRes{errStr: pvErr.Error()}
				return
			}
			protoResults[i-len(accordJobs)] = protoRes{verified: true, phase: pView.Phase}
		})

		for i, job := range accordJobs {
			res := accordResults[i]
			item := &out.AccordBundles[job.itemIdx]
			if !res.verified {
				item.Error = res.errStr
				out.AllVerified = false
			} else {
				item.Verified = true
				item.GuardStatuses = res.guards
			}
		}
		for i, job := range protoJobs {
			res := protoResults[i]
			item := &out.EvidenceProtocolBundles[job.itemIdx]
			if !res.verified {
				item.Error = res.errStr
				out.AllVerified = false
			} else {
				item.Phase = res.phase
				item.Verified = true
			}
		}
	}

	// 2b. Export & offline-verify TaskLifecycleReceipts for skipped/cancelled/superseded/bypassed tasks.
	trustedAuthorities, authErr := resolveSwarmTrustedLifecycleAuthorities(stores, snap, vaultTrusted)
	var lifecycleTaskOrder []*TaskRecord
	if len(req.TaskNames) > 0 {
		for _, tn := range taskNames {
			if t := snap.Tasks[tn]; t != nil {
				lifecycleTaskOrder = append(lifecycleTaskOrder, t)
			}
		}
	} else {
		lifecycleTaskOrder = orderedTasksFromSnapshot(snap)
	}
	for _, t := range lifecycleTaskOrder {
		if t == nil {
			continue
		}
		if t.LifecycleReceipt != nil {
			r := *cloneTaskLifecycleReceiptPtr(t.LifecycleReceipt)
			out.LifecycleReceipts = append(out.LifecycleReceipts, r)
			if authErr != nil || verifySwarmTaskLifecycleReceipt(t, snap.SwarmID, &r, trustedAuthorities) != nil {
				out.AllVerified = false
			}
		} else if IsTaskOmittedFromActiveTotal(t.Status) {
			out.AllVerified = false
		}
	}
	if len(out.LifecycleReceipts) > 0 && len(trustedAuthorities) > 0 {
		out.ClaimedLifecycleAuthorities = trustedAuthorities
	}

	// 3. Optionally export & parallel-verify ChildSwarmProofRollups (and nested child proofs).
	if req.IncludeChildren {
		type childRef struct {
			childID    string
			parentTask string
			task       *TaskRecord
		}
		var childRefs []childRef
		seenChild := make(map[string]bool)
		addChild := func(cid, parentTask string, t *TaskRecord) {
			cid = strings.TrimSpace(cid)
			if cid == "" || seenChild[cid] {
				return
			}
			seenChild[cid] = true
			childRefs = append(childRefs, childRef{childID: cid, parentTask: parentTask, task: t})
		}
		for _, tn := range taskNames {
			t := snap.Tasks[tn]
			if t == nil {
				continue
			}
			if t.DelegatedChildSwarmID != "" {
				addChild(t.DelegatedChildSwarmID, tn, t)
			}
			for _, cid := range t.ChildSwarmIDs {
				addChild(cid, tn, t)
			}
		}
		if len(req.TaskNames) == 0 {
			m.mu.RLock()
			for cid, cls := range m.swarms {
				if cls == nil || cid == swarmID {
					continue
				}
				cls.mu.RLock()
				isDirectChild := cls.state != nil && cls.state.Lineage != nil && cls.state.Lineage.ParentSwarmID == swarmID
				pTask := ""
				if isDirectChild {
					pTask = cls.state.Lineage.ParentTaskName
				}
				cls.mu.RUnlock()
				if isDirectChild {
					addChild(cid, pTask, snap.Tasks[pTask])
				}
			}
			m.mu.RUnlock()
		}

		if len(childRefs) > 0 {
			out.ChildRollups = make([]ExportedChildRollup, len(childRefs))
			childFailed := make([]bool, len(childRefs))
			var wg sync.WaitGroup
			for i, cr := range childRefs {
				i, cr := i, cr
				wg.Add(1)
				go func() {
					defer wg.Done()
					item := ExportedChildRollup{
						ChildSwarmID:   cr.childID,
						ParentTaskName: cr.parentTask,
					}
					var rollup *ChildSwarmProofRollup
					var rollupRaw []byte
					var childArts *ArtifactStore
					var childCoordPub nex.Public
					var hasCoordPub bool
					hasLocal := false

					if childLS, localErr := m.getLiveShallow(cr.childID); localErr == nil && childLS != nil {
						hasLocal = true
						if m.ensureVaultAndArtifacts(childLS) == nil {
							childLS.mu.RLock()
							childArts = childLS.artifacts
							if childLS.vault != nil {
								if pub, ok, pErr := childLS.vault.PublicKey(RoleCoordinator); pErr == nil && ok {
									childCoordPub = pub
									hasCoordPub = true
								}
							}
							childLS.mu.RUnlock()
						}
					}

					if cr.task != nil {
						if ref, ok := cr.task.Artifacts["child_rollup:"+cr.childID]; ok && ref.Digest != "" {
							item.RollupSHA256 = ref.Digest
							if raw, gErr := arts.GetByDigest(ref.Digest); gErr == nil {
								var parsed ChildSwarmProofRollup
								if uErr := json.Unmarshal(raw, &parsed); uErr == nil {
									rollup = &parsed
									rollupRaw = raw
								}
							}
						}
						if !hasCoordPub && cr.task.Assignee != "" {
							if pub, ok, pErr := vault.PublicKey(cr.task.Assignee); pErr == nil && ok {
								childCoordPub = pub
								hasCoordPub = true
							}
						}
					}

					if rollup == nil {
						if built, raw, bErr := m.buildChildSwarmProofRollup(swarmID, cr.parentTask, "", 0, cr.childID); bErr == nil {
							rollup = built
							rollupRaw = raw
							sum := sha256.Sum256(raw)
							item.RollupSHA256 = hex.EncodeToString(sum[:])
						} else {
							item.Error = fmt.Sprintf("build child rollup for %s: %v", cr.childID, bErr)
							childFailed[i] = true
						}
					}

					if rollup != nil {
						item.Rollup = rollup
						if item.RollupSHA256 == "" && len(rollupRaw) > 0 {
							sum := sha256.Sum256(rollupRaw)
							item.RollupSHA256 = hex.EncodeToString(sum[:])
						}
						if hasCoordPub {
							var verifyStores []*ArtifactStore
							if arts != nil {
								verifyStores = append(verifyStores, arts)
							}
							if childArts != nil {
								verifyStores = append(verifyStores, childArts)
							}
							if _, vErr := verifyChildSwarmProofRollupWithArtifacts(rollup, childCoordPub, verifyStores...); vErr != nil {
								item.Error = fmt.Sprintf("verify child rollup signature: %v", vErr)
								childFailed[i] = true
							} else {
								item.Verified = true
							}
						} else {
							item.Error = "missing child coordinator public key for rollup verification"
							childFailed[i] = true
						}
					}

					if hasLocal {
						if subProofs, subErr := m.exportSwarmProofsRecursive(ExportProofsRequest{
							SwarmID:         cr.childID,
							IncludeChildren: true,
						}, visited); subErr == nil && subProofs != nil {
							item.ChildProofs = subProofs
							if !subProofs.AllVerified {
								childFailed[i] = true
							}
						}
					}
					out.ChildRollups[i] = item
				}()
			}
			wg.Wait()
			for _, failed := range childFailed {
				if failed {
					out.AllVerified = false
					break
				}
			}
		}
	}

	return out, nil
}

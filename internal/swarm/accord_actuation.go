package swarm

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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
	ChildRollups            []ExportedChildRollup            `json:"child_rollups,omitempty"`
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

// replayAccordBundleToAccord replays bundle offline into a verified *nex.Accord
// instance so callers can invoke nex.Accord.EvaluateGuards() directly.
func replayAccordBundleToAccord(bundle nex.AccordBundle, expectedAccordID, expectedHead string) (*nex.Accord, error) {
	if expectedAccordID != "" && !isHex64(expectedAccordID) {
		return nil, nex.ErrAccordStale
	}
	if expectedHead != "" && !isHex64(expectedHead) {
		return nil, nex.ErrAccordStale
	}
	a, err := nex.NewAccord(bundle.Spec)
	if err != nil {
		return nil, err
	}
	if expectedAccordID != "" && a.View().ID != expectedAccordID {
		return nil, nex.ErrAccordStale
	}
	for _, ev := range bundle.Events {
		head, err := a.Apply(ev.Command, ev.Signature, ev.Command.Height)
		if err != nil {
			return nil, err
		}
		if head != ev.ReceiptHash {
			return nil, nex.ErrAccordStale
		}
	}
	if expectedHead != "" && a.View().Head != expectedHead {
		return nil, nex.ErrAccordStale
	}
	return a, nil
}

// EvaluateAccordBundleGuards replays an exported AccordBundle offline and invokes
// (*nex.Accord).EvaluateGuards() to return deterministic OptionGuardStatus results.
func EvaluateAccordBundleGuards(bundle nex.AccordBundle, expectedAccordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	a, err := replayAccordBundleToAccord(bundle, expectedAccordID, expectedHead)
	if err != nil {
		return nil, err
	}
	return a.EvaluateGuards(), nil
}

func evaluateAccordGuardsFromStore(stores *NexumStores, accordID, expectedHead string) ([]nex.OptionGuardStatus, error) {
	if stores == nil || stores.Accords == nil || accordID == "" {
		return nil, errors.New("accord store unavailable")
	}
	bundle, err := stores.Accords.Export(accordID)
	if err != nil {
		return nil, err
	}
	return EvaluateAccordBundleGuards(bundle, accordID, expectedHead)
}

// EvaluateAccordGuards exports the live AccordBundle for gateID, replays it offline
// into a *nex.Accord, and calls (*nex.Accord).EvaluateGuards().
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

// attestProtocolBundleEvidenceLocked attests a finalized ProtocolBundle onto an open
// Accord whose EvidenceProtocolBundle slot was declared upfront. Caller must hold ls.mu.
func (ls *liveSwarm) attestProtocolBundleEvidenceLocked(rec *AccordRecord, slotKey string) (bool, error) {
	if rec == nil {
		return false, errors.New("accord record is nil")
	}
	if rec.Phase != nex.AccordPhaseOpen {
		return false, fmt.Errorf("accord %q is already %s", rec.GateID, rec.Phase)
	}
	ep, found := ls.findEvidenceProtocolSlotLocked(rec, slotKey)
	if !found {
		return false, fmt.Errorf("protocol evidence slot %q is not declared on accord %q", slotKey, rec.GateID)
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
	pView, err := nex.VerifyProtocolBundle(pBundle, ep.ProtocolID, pHead)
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
	h := rec.Height
	if h < 1 {
		h = 1
	}
	if h >= rec.VoteByHeight {
		return false, fmt.Errorf("accord %q voting window closed; cannot attest protocol slot %q", rec.GateID, ep.ID)
	}

	accordScope := "swarm/accord/" + rec.GateID
	didApply := false
	txView, err := stores.Accords.Transact(rec.AccordID, h, func(view nex.AccordView) (nex.AccordCommand, []byte, bool, error) {
		for _, ev := range view.Evidence {
			if ev.EvidenceID == ep.ID {
				return nex.AccordCommand{}, nil, false, nil
			}
		}
		cmd := newAccordCommand(rec.AccordID, view.Head, coordPub.ID(), "coordinator", accordScope, "attest", sanitizeName("attest-proto-"+ep.ID), h)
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
		return false, fmt.Errorf("nexum Accord attest protocol %q on %q: %w", ep.ID, rec.GateID, err)
	}
	if !didApply {
		return false, nil
	}

	now := time.Now().UTC()
	rec.Head = txView.Head
	rec.Height = h + 1
	rec.UpdatedAt = now
	if guards, gErr := evaluateAccordGuardsFromStore(stores, rec.AccordID, rec.Head); gErr == nil {
		rec.GuardStatuses = guards
	}
	ls.state.UpdatedAt = now

	totalSlots := len(rec.EvidenceTasks) + len(rec.EvidenceProtocols)
	_, _ = ls.appendBoardLocked(BoardEntry{
		Kind:         BoardKindCommitment,
		Action:       "accord_evidence_attested",
		Author:       RoleCoordinator,
		TaskName:     ep.TaskName,
		AccordGateID: rec.GateID,
		Text:         fmt.Sprintf("Attested verified EvidenceProtocolBundle %q (protocol=%.12s, phase=%s) onto Accord %q", ep.ID, ep.ProtocolID, pView.Phase, rec.GateID),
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

	if rec.AutoResolve {
		spec, specErr := loadAccordSpecLocked(ls, rec.AccordID)
		allEvidenceReady := len(txView.Evidence) >= totalSlots
		if specErr == nil {
			allEvidenceReady = !hasPendingDeferredEvidence(spec, txView)
		}
		if allEvidenceReady {
			votedActors := make(map[string]bool, len(rec.Ballots))
			for _, b := range rec.Ballots {
				votedActors[b.Voter] = true
			}
			if len(votedActors) >= len(rec.Voters) {
				if err := ls.resolveAccordLocked(rec, "automatic resolution once all ballots and deferred evidence were attested"); err != nil {
					return true, err
				}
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

// VerifyAndAuthorizeAccordBinding runs full offline verification via nex.VerifyAccordBundle
// and the binding-specific Authorize*FromAccord helper, failing closed on any tamper,
// commitment mismatch, non-decided phase, or unproposed successor specification.
func VerifyAndAuthorizeAccordBinding(
	bundle nex.AccordBundle,
	expectedAccordID, expectedHead string,
	opts AccordActuationOptions,
) (*AccordActuationResult, nex.AccordView, error) {
	now := time.Now().UTC()
	res := &AccordActuationResult{
		AccordID:   expectedAccordID,
		Head:       expectedHead,
		ActuatedAt: now,
	}

	view, err := nex.VerifyAccordBundle(bundle, expectedAccordID, expectedHead)
	if err != nil {
		res.Error = fmt.Sprintf("offline VerifyAccordBundle failed: %v", err)
		return res, nex.AccordView{}, fmt.Errorf("offline VerifyAccordBundle failed: %w", err)
	}
	if view.Phase != nex.AccordPhaseDecided || view.Outcome == nil || view.Outcome.WinningBinding == nil {
		res.Error = fmt.Sprintf("accord is not decided with a winning binding (phase=%s)", view.Phase)
		return res, view, fmt.Errorf("%w: accord phase=%s", nex.ErrAccordBinding, view.Phase)
	}

	wb := view.Outcome.WinningBinding
	res.WinningOptionID = view.Outcome.WinningOptionID
	res.WinningCommitment = view.Outcome.WinningCommitment
	res.BindingKind = wb.Kind

	// Fail closed if WinningBinding.Commitment() diverges from Outcome.WinningCommitment.
	if wb.Commitment() == "" || wb.Commitment() != view.Outcome.WinningCommitment {
		res.Error = "winning binding commitment mismatch"
		return res, view, fmt.Errorf("%w: winning binding commitment mismatch", nex.ErrAccordBinding)
	}

	switch wb.Kind {
	case nex.BindingTaskSpec:
		if wb.TaskSpec == nil {
			res.Error = "binding task_spec is nil"
			return res, view, nex.ErrAccordBinding
		}
		if _, err := nex.AuthorizeTaskFromAccord(bundle, expectedAccordID, expectedHead, *wb.TaskSpec); err != nil {
			res.Error = fmt.Sprintf("AuthorizeTaskFromAccord failed: %v", err)
			return res, view, err
		}
		res.Verified = true
		res.CreatedTaskID = wb.TaskSpec.ID()
		return res, view, nil

	case nex.BindingProtocolSpec:
		if wb.ProtocolSpec == nil {
			res.Error = "binding protocol_spec is nil"
			return res, view, nex.ErrAccordBinding
		}
		spec := cloneNexProtocolSpec(*wb.ProtocolSpec)
		if opts.AllowSuccessors && hasAttestedSuccessorHashes(view, opts.EvidenceID) {
			if _, _, err := nex.AuthorizeSuccessorsFromAccord(bundle, expectedAccordID, expectedHead, opts.EvidenceID, []nex.ProtocolSpec{spec}); err != nil {
				res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", err)
				return res, view, err
			}
		} else {
			if _, _, err := nex.AuthorizeProtocolFromAccord(bundle, expectedAccordID, expectedHead, spec); err != nil {
				res.Error = fmt.Sprintf("AuthorizeProtocolFromAccord failed: %v", err)
				return res, view, err
			}
		}
		res.Verified = true
		res.ProtocolIDs = []string{nex.Hash(spec)}
		return res, view, nil

	case nex.BindingDisposition:
		res.Disposition = wb.Disposition
		res.ActionHash = wb.ActionHash
		res.ParametersHash = wb.ParametersHash
		if _, err := nex.AuthorizeDispositionFromAccord(bundle, expectedAccordID, expectedHead, wb.Disposition, wb.ActionHash, wb.ParametersHash); err != nil {
			res.Error = fmt.Sprintf("AuthorizeDispositionFromAccord failed: %v", err)
			return res, view, err
		}
		if opts.AllowSuccessors && len(opts.SuccessorSpecs) > 0 && (wb.Disposition == "continue" || wb.Disposition == "retry") {
			if _, _, err := nex.AuthorizeSuccessorsFromAccord(bundle, expectedAccordID, expectedHead, opts.EvidenceID, opts.SuccessorSpecs); err != nil {
				res.Error = fmt.Sprintf("AuthorizeSuccessorsFromAccord failed: %v", err)
				return res, view, err
			}
			ids := make([]string, len(opts.SuccessorSpecs))
			for i, s := range opts.SuccessorSpecs {
				ids[i] = nex.Hash(s)
			}
			res.ProtocolIDs = ids
		}
		res.Verified = true
		return res, view, nil

	default:
		res.Error = fmt.Sprintf("unsupported binding kind %q", wb.Kind)
		return res, view, fmt.Errorf("%w: unsupported binding kind %q", nex.ErrAccordBinding, wb.Kind)
	}
}

// actuateDecidedAccordLocked verifies bundle offline and actuates the decided WinningBinding
// (registering the authorized TaskSpec on GoalPlan + TaskRecord, creating the authorized
// v2 Protocol(s) in ProtocolStore, or applying the authorized Disposition).
// Caller MUST hold ls.mu; this helper temporarily releases ls.mu during pure offline
// cryptographic verification and ProtocolStore creation while stores remains pinned.
func (ls *liveSwarm) actuateDecidedAccordLocked(
	rec *AccordRecord,
	stores *NexumStores,
	bundle nex.AccordBundle,
	head string,
	now time.Time,
) (*AccordActuationResult, error) {
	gateID := rec.GateID
	accordID := rec.AccordID
	opts := AccordActuationOptions{
		AllowSuccessors: rec.AllowSuccessors,
		SuccessorSpecs:  cloneProtocolSpecs(rec.SuccessorSpecs),
	}

	// Run offline VerifyAccordBundle + Authorize*FromAccord + ProtocolStore creation lock-free.
	ls.mu.Unlock()
	res, view, err := VerifyAndAuthorizeAccordBinding(bundle, accordID, head, opts)
	res.GateID = gateID
	res.ActuatedAt = now
	if err == nil {
		switch res.BindingKind {
		case nex.BindingProtocolSpec:
			if opts.AllowSuccessors && hasAttestedSuccessorHashes(view, opts.EvidenceID) {
				spec := cloneNexProtocolSpec(*view.Outcome.WinningBinding.ProtocolSpec)
				ids, _, cErr := nex.CreateSuccessorsFromAccord(stores.Protocols, bundle, accordID, head, opts.EvidenceID, []nex.ProtocolSpec{spec})
				if cErr != nil && !errors.Is(cErr, nex.ErrExists) {
					err = fmt.Errorf("CreateSuccessorsFromAccord: %w", cErr)
					res.Error = err.Error()
				} else {
					if len(ids) > 0 {
						res.ProtocolIDs = ids
					}
					res.Actuated = true
					res.Summary = fmt.Sprintf("Authorized and created successor protocol %.12s from decided Accord %q", shortStr(res.ProtocolIDs[0], 12), gateID)
				}
			} else {
				id, _, cErr := nex.CreateProtocolFromAccord(stores.Protocols, bundle, accordID, head)
				if cErr != nil && !errors.Is(cErr, nex.ErrExists) {
					err = fmt.Errorf("CreateProtocolFromAccord: %w", cErr)
					res.Error = err.Error()
				} else {
					if id != "" {
						res.ProtocolIDs = []string{id}
					}
					res.Actuated = true
					res.Summary = fmt.Sprintf("Authorized and created v2 protocol %.12s from decided Accord %q", shortStr(res.ProtocolIDs[0], 12), gateID)
				}
			}
		case nex.BindingDisposition:
			if opts.AllowSuccessors && len(opts.SuccessorSpecs) > 0 && (res.Disposition == "continue" || res.Disposition == "retry") {
				ids, _, cErr := nex.CreateSuccessorsFromAccord(stores.Protocols, bundle, accordID, head, opts.EvidenceID, opts.SuccessorSpecs)
				if cErr != nil && !errors.Is(cErr, nex.ErrExists) {
					err = fmt.Errorf("CreateSuccessorsFromAccord: %w", cErr)
					res.Error = err.Error()
				} else if len(ids) > 0 {
					res.ProtocolIDs = ids
				}
			}
		}
	}
	ls.mu.Lock()

	if cur, exists := ls.state.Accords[gateID]; exists && cur != nil {
		rec = cur
	}
	if err != nil {
		res.Actuated = false
		if res.Error == "" {
			res.Error = err.Error()
		}
		rec.ActuatedResults = append(rec.ActuatedResults, *res)
		return res, err
	}

	switch res.BindingKind {
	case nex.BindingTaskSpec:
		if actErr := ls.actuateTaskSpecLocked(rec, stores, cloneNexTaskSpec(*view.Outcome.WinningBinding.TaskSpec), res, now); actErr != nil {
			res.Actuated = false
			res.Error = actErr.Error()
			rec.ActuatedResults = append(rec.ActuatedResults, *res)
			return res, actErr
		}
	case nex.BindingDisposition:
		ls.actuateDispositionLocked(rec, res, now)
	}

	rec.ActuatedResults = append(rec.ActuatedResults, *res)
	rec.UpdatedAt = now
	ls.state.UpdatedAt = now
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
// WinningBinding. Fails closed on any signature, head, commitment, or successor mismatch.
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
	res, actErr := ls.actuateDecidedAccordLocked(rec, stores, bundle, head, time.Now().UTC())
	if actErr != nil && len(successors) > 0 {
		rec.SuccessorSpecs = prevSucc
	}
	_ = ls.persistStateLocked()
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

// ExportSwarmProofs performs a strictly read-only export and offline cryptographic
// verification of TaskHandoffs, AccordBundles, EvidenceProtocolBundles, and optional
// descendant ChildSwarmProofRollups for req.SwarmID.
func (m *Manager) ExportSwarmProofs(req ExportProofsRequest) (*ProofExportBundle, error) {
	return m.exportSwarmProofsRecursive(req, make(map[string]bool))
}

func (m *Manager) exportSwarmProofsRecursive(req ExportProofsRequest, visited map[string]bool) (*ProofExportBundle, error) {
	swarmID := strings.TrimSpace(req.SwarmID)
	if swarmID == "" {
		return nil, errors.New("swarm_id is required")
	}
	if visited[swarmID] {
		return nil, nil
	}
	visited[swarmID] = true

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

	// 1. Export & offline-verify finalized TaskHandoffs.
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
		verifiedRes, verErr := nex.VerifyTaskHandoff(ho, t.TaskID, item.ResultHash)
		if verErr != nil {
			item.Error = verErr.Error()
			out.AllVerified = false
		} else {
			artOK := true
			for _, art := range verifiedRes.Artifacts {
				if _, gErr := arts.GetByDigest(art.Digest); gErr != nil {
					artOK = false
					item.Error = fmt.Sprintf("artifact %s (%s) verification failed: %v", art.Slot, art.Digest, gErr)
					out.AllVerified = false
					break
				}
			}
			item.Verified = artOK
		}
		out.TaskHandoffs = append(out.TaskHandoffs, item)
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

	// 2. Export & offline-verify AccordBundles + attested/associated EvidenceProtocolBundles.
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
		if _, verErr := nex.VerifyAccordBundle(bundle, ac.AccordID, ac.Head); verErr != nil {
			item.Error = verErr.Error()
			out.AllVerified = false
		} else {
			item.Verified = true
			if guards, gErr := EvaluateAccordBundleGuards(bundle, ac.AccordID, ac.Head); gErr == nil {
				item.GuardStatuses = guards
			}
		}
		out.AccordBundles = append(out.AccordBundles, item)

		// Extract and verify every attested EvidenceProtocolBundle from bundle events.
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
			epItem := ExportedEvidenceProtocolBundle{
				GateID:     gid,
				EvidenceID: evID,
				ProtocolID: protoID,
				Head:       pHead,
				Bundle:     pb,
			}
			if pView, pvErr := nex.VerifyProtocolBundle(pb, protoID, pHead); pvErr != nil {
				epItem.Error = pvErr.Error()
				out.AllVerified = false
			} else {
				epItem.Phase = pView.Phase
				epItem.Verified = true
			}
			out.EvidenceProtocolBundles = append(out.EvidenceProtocolBundles, epItem)
		}

		// Also export any declared EvidenceProtocolBundle slots not yet embedded in attest events
		// if they exist in ProtocolStore.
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
			epItem := ExportedEvidenceProtocolBundle{
				GateID:     gid,
				EvidenceID: ep.ID,
				ProtocolID: ep.ProtocolID,
				Head:       pHead,
				Bundle:     pb,
			}
			if pView, pvErr := nex.VerifyProtocolBundle(pb, ep.ProtocolID, pHead); pvErr != nil {
				epItem.Error = pvErr.Error()
				out.AllVerified = false
			} else {
				epItem.Phase = pView.Phase
				epItem.Verified = true
			}
			out.EvidenceProtocolBundles = append(out.EvidenceProtocolBundles, epItem)
		}
	}

	// 3. Optionally export & verify ChildSwarmProofRollups (and nested child proofs).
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
		// Include any registered direct child swarms if no task_names filter was specified.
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

		for _, cr := range childRefs {
			item := ExportedChildRollup{
				ChildSwarmID:   cr.childID,
				ParentTaskName: cr.parentTask,
			}

			var rollup *ChildSwarmProofRollup
			var rollupRaw []byte
			var childArts *ArtifactStore
			var childCoordPub nex.Public
			var hasCoordPub bool

			if childLS, localErr := m.getLiveShallow(cr.childID); localErr == nil && childLS != nil {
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

			// Prefer already-committed rollup artifact stored on parent task.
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

			// Fallback: build rollup directly if child is local.
			if rollup == nil {
				if built, raw, bErr := m.buildChildSwarmProofRollup(swarmID, cr.parentTask, "", 0, cr.childID); bErr == nil {
					rollup = built
					rollupRaw = raw
					sum := sha256.Sum256(raw)
					item.RollupSHA256 = hex.EncodeToString(sum[:])
				} else {
					item.Error = fmt.Sprintf("build child rollup for %s: %v", cr.childID, bErr)
					out.AllVerified = false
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
						out.AllVerified = false
					} else {
						item.Verified = true
					}
				} else {
					item.Error = "missing child coordinator public key for rollup verification"
					out.AllVerified = false
				}
			}

			// Recursively attach local child swarm's verified proofs.
			if _, localErr := m.getLiveShallow(cr.childID); localErr == nil {
				if subProofs, subErr := m.exportSwarmProofsRecursive(ExportProofsRequest{
					SwarmID:         cr.childID,
					IncludeChildren: true,
				}, visited); subErr == nil && subProofs != nil {
					item.ChildProofs = subProofs
					if !subProofs.AllVerified {
						out.AllVerified = false
					}
				}
			}

			out.ChildRollups = append(out.ChildRollups, item)
		}
	}

	return out, nil
}

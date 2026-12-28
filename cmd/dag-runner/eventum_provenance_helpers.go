package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"encoding/json"

	evapply "github.com/WillBeebe/eventum/adapter/vestigium/apply"
	evobserve "github.com/WillBeebe/eventum/adapter/vestigium/observe"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/provenance"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/vestigium"
)

type provenanceApplyInput struct {
	repairKey     contract.Key
	evidenceSHA   string
	taskID        string
	protocolID    string
	head          string
	generation    uint64
	artifacts     []nex.TaskArtifact
	completedAt   time.Time
	handlePrefix  string
	handleSubject string
	stepID        string
	runDomain     string
	effectDomain  string
	receiptRef    string
}

func (r *eventumProvenanceReconciler) buildCandidateApplyRequest(
	ref contract.GraphRef,
	pc contract.PlannedClaim,
	cv contract.ClaimView,
	prePin contract.ClaimPinEntry,
	ancPins []contract.ClaimPinEntry,
	binding contract.MaintenanceSpec,
	bindingDigest contract.Digest,
	cand swarm.ProvenanceRecheckCandidate,
	now time.Time,
) (evapply.ApplyRequest, error) {
	repairKey := pc.RepairKey
	if cand.RecheckRepairKey != "" {
		if err := contract.ValidateKey(contract.Key(cand.RecheckRepairKey)); err == nil {
			repairKey = contract.Key(cand.RecheckRepairKey)
		}
	}
	return r.buildProvenanceApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, provenanceApplyInput{
		repairKey:     repairKey,
		evidenceSHA:   cand.ResultHash,
		taskID:        cand.TaskID,
		protocolID:    cand.ProtocolID,
		head:          cand.Head,
		generation:    cand.Generation,
		artifacts:     cand.Artifacts,
		completedAt:   cand.CompletedAt,
		handlePrefix:  "recheck:",
		handleSubject: cand.TaskName,
		stepID:        "recheck",
		runDomain:     "provenance_recheck_run",
		effectDomain:  "provenance_recheck_effect",
		receiptRef:    "nectere-recheck:" + cand.TaskName + ":" + cand.ResultHash[:16],
	}, now)
}

func (r *eventumProvenanceReconciler) buildAutoVerifyApplyRequest(
	ref contract.GraphRef,
	pc contract.PlannedClaim,
	cv contract.ClaimView,
	prePin contract.ClaimPinEntry,
	ancPins []contract.ClaimPinEntry,
	binding contract.MaintenanceSpec,
	bindingDigest contract.Digest,
	refTask swarm.ProvenanceTaskRef,
	autoRes provenanceAutoVerifyResult,
	now time.Time,
) (evapply.ApplyRequest, error) {
	receiptRef := strings.TrimSpace(autoRes.ReceiptRef)
	if receiptRef == "" {
		receiptRef = "buildbroker:" + autoRes.EvidenceSHA256[:16]
	}
	return r.buildProvenanceApplyRequest(ref, pc, cv, prePin, ancPins, binding, bindingDigest, provenanceApplyInput{
		repairKey:     pc.RepairKey,
		evidenceSHA:   autoRes.EvidenceSHA256,
		taskID:        refTask.TaskID,
		completedAt:   autoRes.CompletedAt,
		handlePrefix:  "buildbroker:",
		handleSubject: refTask.TaskName,
		stepID:        "auto-verify",
		runDomain:     "provenance_auto_run",
		effectDomain:  "provenance_auto_effect",
		receiptRef:    receiptRef,
	}, now)
}

func (r *eventumProvenanceReconciler) buildProvenanceApplyRequest(
	ref contract.GraphRef,
	pc contract.PlannedClaim,
	cv contract.ClaimView,
	prePin contract.ClaimPinEntry,
	ancPins []contract.ClaimPinEntry,
	binding contract.MaintenanceSpec,
	bindingDigest contract.Digest,
	in provenanceApplyInput,
	now time.Time,
) (evapply.ApplyRequest, error) {
	if err := contract.ValidateKey(in.repairKey); err != nil {
		return evapply.ApplyRequest{}, fmt.Errorf("invalid repair key for %s: %w", pc.ClaimID, err)
	}
	completedAt := in.completedAt.UTC()
	if completedAt.IsZero() {
		completedAt = now
	}
	proposedStmt, err := buildInPlaceRevisedStatement(cv.Statement, in.evidenceSHA, in.protocolID, in.head, in.generation, in.artifacts)
	if err != nil {
		return evapply.ApplyRequest{}, err
	}
	handle := contract.Handle(sanitizeProvenanceToken(in.handlePrefix+in.handleSubject, true, "recheck:handle"))
	runKey, err := contract.CanonicalDigest([]any{in.runDomain, ref.Namespace, ref.GraphID, pc.ClaimID, string(in.repairKey)})
	if err != nil {
		return evapply.ApplyRequest{}, err
	}
	effectKey, err := contract.CanonicalDigest([]any{in.effectDomain, string(in.repairKey), in.taskID, in.evidenceSHA})
	if err != nil {
		return evapply.ApplyRequest{}, err
	}
	exec := &nectereProvenanceExecutor{
		clock:          r.clock,
		expectedHandle: handle,
		expectedOutput: contract.Digest(in.evidenceSHA),
		expectedTaskID: in.taskID,
		expectedFP:     pc.InputFingerprint,
		policyDigest:   r.policyDigest,
		completedAt:    completedAt,
		receiptRef:     in.receiptRef,
	}
	return evapply.ApplyRequest{
		Executor:       exec,
		RecordedHandle: handle,
		Pins: contract.Pins{
			Namespace:        ref.Namespace,
			RunKey:           contract.Key(runKey),
			EffectKey:        contract.Key(effectKey),
			StepID:           in.stepID,
			Attempt:          1,
			Handle:           handle,
			TargetID:         binding.Target,
			Pipeline:         "vestigium-recheck",
			EvidenceNode:     binding.Node,
			RequiredLevel:    contract.VerifyAccepted,
			InputFingerprint: pc.InputFingerprint,
			PolicyDigest:     r.policyDigest,
		},
		Observation: contract.Observation{
			Handle:       handle,
			EffectKey:    contract.Key(effectKey),
			Status:       contract.EffectCompleted,
			ObservedAt:   now,
			CompletedAt:  &completedAt,
			NodeID:       binding.Node,
			TaskID:       in.taskID,
			ProtocolID:   in.protocolID,
			ResultHash:   contract.Digest(in.evidenceSHA),
			OutputDigest: contract.Digest(in.evidenceSHA),
		},
		RepairKey:                  in.repairKey,
		Attempt:                    1,
		Graph:                      ref,
		ClaimID:                    pc.ClaimID,
		ExpectedPreimage:           prePin,
		ExpectedAncestors:          ancPins,
		ExpectedFingerprint:        pc.InputFingerprint,
		TargetWasExpiredAtDispatch: cv.Expired,
		Binding:                    binding,
		BindingDigest:              bindingDigest,
		PolicyDigest:               r.policyDigest,
		ProposedStatement:          proposedStmt,
		ProposedAuthor:             nonEmptyStr(cv.Author, "nectere/nexum"),
		WriteTime:                  now,
	}, nil
}

// buildInPlaceRevisedStatement updates a recorded provenance.HandoffEvidence
// JSON statement in place while preserving original TaskID, bounded TaskName,
// and uncompacted ArtifactPins within Vestigium's 4096-byte limit. Non-JSON
// statements are preserved verbatim (returning nil).
func buildInPlaceRevisedStatement(
	existingStatement, newEvidenceSHA, newProtocolID, newHead string,
	newGeneration uint64,
	newArtifacts []nex.TaskArtifact,
) (*string, error) {
	prev, err := provenance.ParseHandoffEvidence(existingStatement)
	if err != nil || prev.TaskID == "" {
		return nil, nil
	}
	prev.ResultHash = newEvidenceSHA
	if newProtocolID != "" {
		prev.ProtocolID = newProtocolID
	}
	if newHead != "" {
		prev.Head = newHead
	}
	if newGeneration > prev.Generation {
		prev.Generation = newGeneration
	} else {
		prev.Generation++
	}
	if len(newArtifacts) > 0 {
		pins := make([]string, 0, len(newArtifacts))
		for _, a := range newArtifacts {
			pins = append(pins, nex.Hash(a))
		}
		prev.ArtifactPins = pins
	}
	raw, err := json.Marshal(prev)
	if err != nil {
		return nil, fmt.Errorf("encode revised handoff evidence: %w", err)
	}
	if len(raw) > provenance.MaxStatementBytes {
		return nil, fmt.Errorf("revised handoff evidence (%d bytes) exceeds Vestigium %d-byte limit", len(raw), provenance.MaxStatementBytes)
	}
	s := string(raw)
	return &s, nil
}

// nectereProvenanceExecutor implements Eventum's contract.Executor.Verify gate
// for verified Nectere BuildBroker receipts and settled Nexum recheck tasks.
type nectereProvenanceExecutor struct {
	clock          contract.Clock
	expectedHandle contract.Handle
	expectedOutput contract.Digest
	expectedTaskID string
	expectedFP     contract.Digest
	policyDigest   contract.Digest
	completedAt    time.Time
	receiptRef     string
}

func (e *nectereProvenanceExecutor) Capabilities(_ context.Context) (contract.ExecutorCapabilities, error) {
	return contract.ExecutorCapabilities{
		Adapter:      "nectere-provenance-recheck",
		Version:      defaultProvenancePolicyVersion,
		VerifyLevels: []contract.VerifyLevel{contract.VerifyAccepted},
	}, nil
}

func (e *nectereProvenanceExecutor) Start(_ context.Context, _ contract.Command) (contract.Handle, error) {
	return "", contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not start jobs")
}

func (e *nectereProvenanceExecutor) Lookup(_ context.Context, _ contract.Key) (contract.Observation, error) {
	return contract.Observation{}, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not support lookup")
}

func (e *nectereProvenanceExecutor) Inspect(_ context.Context, _ contract.Handle) (contract.Observation, error) {
	return contract.Observation{}, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not support inspect")
}

func (e *nectereProvenanceExecutor) Cancel(_ context.Context, _ contract.Handle) (contract.Observation, error) {
	return contract.Observation{}, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing, "verify-only provenance executor does not support cancel")
}

func (e *nectereProvenanceExecutor) Verify(_ context.Context, expected contract.Pins, obs contract.Observation) (contract.Evidence, error) {
	if obs.Status != contract.EffectCompleted {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonProofInvalid,
			fmt.Sprintf("provenance verify requires completed observation, got %q", obs.Status))
	}
	if obs.Handle != e.expectedHandle || expected.Handle != e.expectedHandle {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "observation handle mismatch")
	}
	if obs.OutputDigest != e.expectedOutput {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "observation output digest mismatch")
	}
	if e.expectedTaskID != "" && obs.TaskID != e.expectedTaskID {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "observation task_id mismatch")
	}
	if expected.PolicyDigest != e.policyDigest {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "policy digest mismatch")
	}
	if e.expectedFP != "" && expected.InputFingerprint != e.expectedFP {
		return contract.Evidence{}, contract.NewError(contract.ErrKindPermanent, contract.ReasonReceiptMismatch, "input fingerprint mismatch")
	}
	now := time.Now().UTC()
	if e.clock != nil {
		now = e.clock.Now().UTC()
	}
	return contract.Evidence{
		Verified:         true,
		Level:            contract.VerifyAccepted,
		ReceiptRef:       e.receiptRef,
		Handle:           e.expectedHandle,
		EffectKey:        expected.EffectKey,
		RunKey:           expected.RunKey,
		NodeID:           expected.EvidenceNode,
		TaskID:           obs.TaskID,
		ResultHash:       obs.ResultHash,
		OutputDigest:     e.expectedOutput,
		CompletedAt:      e.completedAt.UTC(),
		VerifiedAt:       now,
		PolicyVersion:    defaultProvenancePolicyVersion,
		PolicyDigest:     expected.PolicyDigest,
		InputFingerprint: expected.InputFingerprint,
	}, nil
}

func buildBrokerProvenanceVerifier(broker *buildbroker.Broker) provenanceAutoVerifyFunc {
	return func(ctx context.Context, swarmID string, ref swarm.ProvenanceTaskRef, _ contract.ClaimView) (provenanceAutoVerifyResult, error) {
		if broker == nil || strings.TrimSpace(ref.WorkspaceRoot) == "" || len(ref.VerifyPackages) == 0 {
			return provenanceAutoVerifyResult{}, nil
		}
		argv := append([]string{"go", "test", "-count=1", "-short"}, ref.VerifyPackages...)
		res, err := broker.Run(ctx, buildbroker.RunRequest{
			WorkspaceDir: ref.WorkspaceRoot,
			Argv:         argv,
			Scope:        "provenance-recheck:" + swarmID + ":" + ref.TaskName,
			Principal:    defaultEventumReviewPrincipal,
		})
		if err != nil {
			return provenanceAutoVerifyResult{}, err
		}
		if res.Receipt.ExitCode != 0 {
			return provenanceAutoVerifyResult{
				Verified: false,
				Summary:  fmt.Sprintf("buildbroker exit_code=%d", res.Receipt.ExitCode),
			}, nil
		}
		if err := buildbroker.VerifyExecutionReceipt(res.Receipt, broker.PublicKey()); err != nil {
			return provenanceAutoVerifyResult{}, err
		}
		receiptDigest := nex.Hash(res.Receipt)
		completedAt := res.Receipt.TimestampUTC.UTC()
		if completedAt.IsZero() {
			completedAt = time.Now().UTC()
		}
		return provenanceAutoVerifyResult{
			Verified:           true,
			EvidenceSHA256:     receiptDigest,
			VerificationMethod: "provenance",
			CompletedAt:        completedAt,
			ReceiptRef:         "buildbroker:" + receiptDigest[:16],
			Summary:            fmt.Sprintf("buildbroker passed %d package(s)", len(ref.VerifyPackages)),
		}, nil
	}
}

func indexLatestRecheckCandidates(cands []swarm.ProvenanceRecheckCandidate) map[string]swarm.ProvenanceRecheckCandidate {
	out := make(map[string]swarm.ProvenanceRecheckCandidate, len(cands))
	sorted := slices.Clone(cands)
	slices.SortFunc(sorted, func(a, b swarm.ProvenanceRecheckCandidate) int {
		if a.RecheckTargetClaimID != b.RecheckTargetClaimID {
			return strings.Compare(a.RecheckTargetClaimID, b.RecheckTargetClaimID)
		}
		if !a.CompletedAt.Equal(b.CompletedAt) {
			if a.CompletedAt.Before(b.CompletedAt) {
				return -1
			}
			return 1
		}
		if a.Generation != b.Generation {
			if a.Generation < b.Generation {
				return -1
			}
			return 1
		}
		return strings.Compare(a.TaskName, b.TaskName)
	})
	for _, c := range sorted {
		out[c.RecheckTargetClaimID] = c
	}
	return out
}

func provenancePolicyDigest(namespace string, ttls int64) (contract.Digest, error) {
	return contract.CanonicalDigest(map[string]any{
		"policy_version": defaultProvenancePolicyVersion,
		"namespace":      namespace,
		"default_ttls":   ttls,
	})
}

func sanitizeProvenanceGraphID(swarmID string) string {
	return sanitizeProvenanceToken(swarmID, false, "swarm-graph")
}

func sanitizeProvenanceToken(raw string, allowColon bool, fallback string) string {
	var b strings.Builder
	for _, r := range raw {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' || (allowColon && r == ':') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
		if b.Len() >= 120 {
			break
		}
	}
	s := strings.Trim(b.String(), "-:")
	if s == "" {
		return fallback
	}
	return s
}

func provenanceTaskNameForClaim(target swarm.SwarmProvenanceTarget, claimID string) string {
	if ref, ok := target.AcceptedTasksByClaimID[claimID]; ok && ref.TaskName != "" {
		return ref.TaskName
	}
	return ""
}

func staleReasonCodeForClaim(cv contract.ClaimView) string {
	if cv.Revoked {
		return string(contract.ReasonClaimRevoked)
	}
	if cv.Expired {
		return string(contract.ReasonClaimExpired)
	}
	if len(cv.StaleReasons) > 0 && cv.StaleReasons[0].Kind != "" {
		return "claim_" + cv.StaleReasons[0].Kind
	}
	return "claim_stale"
}

func nonEmptyStr(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func isHex64Str(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func readRegularFileSHA256NoFollow(path string) (string, bool, error) {
	linfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return "", false, fmt.Errorf("refusing symlink provenance graph %q", path)
	}
	if !linfo.Mode().IsRegular() {
		return "", false, fmt.Errorf("refusing non-regular provenance graph %q", path)
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	defer func() { _ = f.Close() }()
	finfo, err := f.Stat()
	if err != nil {
		return "", false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return "", false, fmt.Errorf("provenance graph %q changed or was replaced during open", path)
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", false, err
	}
	return hex.EncodeToString(h.Sum(nil)), true, nil
}

func readRegularFileBytesNoFollow(path string) ([]byte, string, bool, error) {
	linfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", false, nil
		}
		return nil, "", false, err
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return nil, "", false, fmt.Errorf("refusing symlink provenance graph %q", path)
	}
	if !linfo.Mode().IsRegular() {
		return nil, "", false, fmt.Errorf("refusing non-regular provenance graph %q", path)
	}
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "", false, nil
		}
		return nil, "", false, err
	}
	defer func() { _ = f.Close() }()
	finfo, err := f.Stat()
	if err != nil {
		return nil, "", false, err
	}
	if !finfo.Mode().IsRegular() || !os.SameFile(linfo, finfo) {
		return nil, "", false, fmt.Errorf("provenance graph %q changed or was replaced during open", path)
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, "", false, err
	}
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), true, nil
}

type canonicalAcceptedTaskInput struct {
	ClaimID        string   `json:"claim_id"`
	TaskID         string   `json:"task_id"`
	TaskName       string   `json:"task_name,omitempty"`
	ResultHash     string   `json:"result_hash"`
	Generation     uint64   `json:"generation"`
	ReadOnly       bool     `json:"read_only,omitempty"`
	WorkspaceRoot  string   `json:"workspace_root,omitempty"`
	VerifyPackages []string `json:"verify_packages,omitempty"`
}

type canonicalRecheckCandidateInput struct {
	TaskName             string   `json:"task_name"`
	TaskID               string   `json:"task_id"`
	RecheckTargetClaimID string   `json:"recheck_target_claim_id"`
	RecheckRepairKey     string   `json:"recheck_repair_key"`
	ResultHash           string   `json:"result_hash"`
	ProtocolID           string   `json:"protocol_id,omitempty"`
	Head                 string   `json:"head,omitempty"`
	Generation           uint64   `json:"generation"`
	CompletedAt          string   `json:"completed_at,omitempty"`
	ArtifactPins         []string `json:"artifact_pins,omitempty"`
}

// computeProvenanceStateDigest computes a deterministic digest of the swarm's
// actionable provenance inputs without calling Applier.Observe or BuildReproPlan.
func computeProvenanceStateDigest(target swarm.SwarmProvenanceTarget) (stateDigest, graphDigest contract.Digest, hasState bool, err error) {
	graphSHA := ""
	graphPresent := false
	if strings.TrimSpace(target.GraphPath) != "" {
		graphSHA, graphPresent, err = readRegularFileSHA256NoFollow(target.GraphPath)
		if err != nil {
			return "", "", false, err
		}
	}
	return computeProvenanceStateDigestFromGraph(graphPresent, graphSHA, target)
}

func computeProvenanceStateDigestFromGraph(graphPresent bool, graphSHA string, target swarm.SwarmProvenanceTarget) (stateDigest, graphDigest contract.Digest, hasState bool, err error) {
	if !graphPresent && len(target.AcceptedTasksByClaimID) == 0 && len(target.RecheckCandidates) == 0 {
		return "", "", false, nil
	}

	accepted := make([]canonicalAcceptedTaskInput, 0, len(target.AcceptedTasksByClaimID))
	for claimID, ref := range target.AcceptedTasksByClaimID {
		cid := claimID
		if cid == "" {
			cid = ref.ClaimID
		}
		var pkgs []string
		if len(ref.VerifyPackages) > 0 {
			pkgs = slices.Clone(ref.VerifyPackages)
			slices.Sort(pkgs)
		}
		accepted = append(accepted, canonicalAcceptedTaskInput{
			ClaimID:        cid,
			TaskID:         ref.TaskID,
			TaskName:       ref.TaskName,
			ResultHash:     ref.ResultHash,
			Generation:     ref.Generation,
			ReadOnly:       ref.ReadOnly,
			WorkspaceRoot:  ref.WorkspaceRoot,
			VerifyPackages: pkgs,
		})
	}
	slices.SortFunc(accepted, func(a, b canonicalAcceptedTaskInput) int {
		if a.ClaimID != b.ClaimID {
			return strings.Compare(a.ClaimID, b.ClaimID)
		}
		if a.TaskID != b.TaskID {
			return strings.Compare(a.TaskID, b.TaskID)
		}
		if a.Generation != b.Generation {
			if a.Generation < b.Generation {
				return -1
			}
			return 1
		}
		if a.TaskName != b.TaskName {
			return strings.Compare(a.TaskName, b.TaskName)
		}
		return strings.Compare(a.ResultHash, b.ResultHash)
	})

	cands := make([]canonicalRecheckCandidateInput, 0, len(target.RecheckCandidates))
	for _, c := range target.RecheckCandidates {
		completedAt := ""
		if !c.CompletedAt.IsZero() {
			completedAt = c.CompletedAt.UTC().Format(time.RFC3339Nano)
		}
		var pins []string
		if len(c.Artifacts) > 0 {
			pins = make([]string, 0, len(c.Artifacts))
			for _, a := range c.Artifacts {
				pins = append(pins, nex.Hash(a))
			}
			slices.Sort(pins)
		}
		cands = append(cands, canonicalRecheckCandidateInput{
			TaskName:             c.TaskName,
			TaskID:               c.TaskID,
			RecheckTargetClaimID: c.RecheckTargetClaimID,
			RecheckRepairKey:     c.RecheckRepairKey,
			ResultHash:           c.ResultHash,
			ProtocolID:           c.ProtocolID,
			Head:                 c.Head,
			Generation:           c.Generation,
			CompletedAt:          completedAt,
			ArtifactPins:         pins,
		})
	}
	slices.SortFunc(cands, func(a, b canonicalRecheckCandidateInput) int {
		if a.RecheckTargetClaimID != b.RecheckTargetClaimID {
			return strings.Compare(a.RecheckTargetClaimID, b.RecheckTargetClaimID)
		}
		if a.TaskName != b.TaskName {
			return strings.Compare(a.TaskName, b.TaskName)
		}
		if a.TaskID != b.TaskID {
			return strings.Compare(a.TaskID, b.TaskID)
		}
		if a.RecheckRepairKey != b.RecheckRepairKey {
			return strings.Compare(a.RecheckRepairKey, b.RecheckRepairKey)
		}
		if a.Generation != b.Generation {
			if a.Generation < b.Generation {
				return -1
			}
			return 1
		}
		if a.CompletedAt != b.CompletedAt {
			return strings.Compare(a.CompletedAt, b.CompletedAt)
		}
		return strings.Compare(a.ResultHash, b.ResultHash)
	})

	stateDigest, err = contract.CanonicalDigest(map[string]any{
		"schema":             "nectere.provenance.state.v2",
		"graph_present":      graphPresent,
		"graph_sha256":       graphSHA,
		"accepted_tasks":     accepted,
		"recheck_candidates": cands,
	})
	if err != nil {
		return "", "", false, fmt.Errorf("canonical provenance state digest: %w", err)
	}
	if graphPresent {
		graphDigest = contract.Digest(graphSHA)
	}
	return stateDigest, graphDigest, true, nil
}

func defaultProvenanceClaimCapabilities() contract.ClaimCapabilities {
	return contract.ClaimCapabilities{
		Adapter:             evobserve.AdapterName,
		Version:             evobserve.PinnedVestigiumVersion,
		ReadOnlyPlan:        true,
		WriterLock:          true,
		SchedulerLockCompat: true,
		ConditionalApply:    true,
		Revocation:          true,
	}
}

func earliestFutureExpiry(g *vestigium.Graph, at time.Time) string {
	if g == nil || at.IsZero() {
		return ""
	}
	atUTC := at.UTC()
	var earliest time.Time
	for _, c := range g.List() {
		if c.Revoked || c.Verdict == "revoked" || c.Expiry.IsZero() {
			continue
		}
		expUTC := c.Expiry.UTC()
		if expUTC.After(atUTC) && (earliest.IsZero() || expUTC.Before(earliest)) {
			earliest = expUTC
		}
	}
	if earliest.IsZero() {
		return ""
	}
	return earliest.Format(time.RFC3339Nano)
}

func hasDueOrUnknownExpiry(g *vestigium.Graph, at time.Time) (hasDue bool, nextExpiryAt string) {
	if g == nil || at.IsZero() {
		return false, ""
	}
	atUTC := at.UTC()
	var earliest time.Time
	for _, c := range g.List() {
		if c.Revoked || c.Verdict == "revoked" || c.Expiry.IsZero() {
			continue
		}
		expUTC := c.Expiry.UTC()
		if !atUTC.Before(expUTC) {
			hasDue = true
			continue
		}
		if earliest.IsZero() || expUTC.Before(earliest) {
			earliest = expUTC
		}
	}
	if !earliest.IsZero() {
		nextExpiryAt = earliest.Format(time.RFC3339Nano)
	}
	return hasDue, nextExpiryAt
}

func reproPlansMatch(a, b vestigium.ReproPlan) bool {
	if a.AffectedCount != b.AffectedCount || len(a.Queue) != len(b.Queue) {
		return false
	}
	for i := range a.Queue {
		if a.Queue[i].ClaimID != b.Queue[i].ClaimID ||
			a.Queue[i].Revision != b.Queue[i].Revision ||
			a.Queue[i].Expired != b.Queue[i].Expired ||
			a.Queue[i].Revoked != b.Queue[i].Revoked {
			return false
		}
	}
	return true
}

func applyIntentToExpectedGraph(g *vestigium.Graph, intent *contract.ApplyIntent) bool {
	if g == nil || intent == nil {
		return false
	}
	evStr := string(intent.ProposedEvidenceSHA256)
	expUTC := intent.ProposedExpiry.UTC()
	rev := vestigium.ClaimRevision{
		ID:             intent.ClaimID,
		EvidenceSHA256: &evStr,
		Expiry:         &expUTC,
	}
	if intent.ProposedStatement != nil {
		s := *intent.ProposedStatement
		rev.Statement = &s
	}
	if intent.ProposedAuthor != "" {
		a := intent.ProposedAuthor
		rev.Author = &a
	}
	if intent.ProposedConfidence != nil {
		c := *intent.ProposedConfidence
		rev.Confidence = &c
	}
	res, err := g.Revise(rev, intent.WriteTime.UTC())
	if err != nil {
		return false
	}
	if intent.PredictedPostimageDigest != "" {
		dig, dErr := contract.CanonicalDigest(evobserve.ClaimPinEntryFromVestigium(res.Claim))
		if dErr != nil || dig != intent.PredictedPostimageDigest {
			return false
		}
	}
	return true
}

func applyOrVerifyPostimageOnExpectedGraph(g *vestigium.Graph, intent *contract.ApplyIntent) (ok bool, mutated bool) {
	if g == nil || intent == nil {
		return false, false
	}
	cur, exists := g.Get(intent.ClaimID)
	if !exists {
		return false, false
	}
	if intent.PredictedPostimageDigest != "" {
		if dig, dErr := contract.CanonicalDigest(evobserve.ClaimPinEntryFromVestigium(cur)); dErr == nil && dig == intent.PredictedPostimageDigest {
			return true, false
		}
	}
	if applyIntentToExpectedGraph(g, intent) {
		return true, true
	}
	return false, false
}

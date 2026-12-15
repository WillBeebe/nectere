package compute

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/session"
	"github.com/WillBeebe/pactum"
)

const (
	contractJobDigestDomain        = "nectere/compute/job/v1\x00"
	contractAcceptanceDigestDomain = "nectere/compute/acceptance/v1\x00"
	contractJobCapabilityPrefix    = "fabrica.reserve/sha256/"
	contractDataRegion             = "paired-hosts"
	contractCurrency               = "USD"
	contractReviewMode             = "repro_check"
	contractDissentPolicy          = "record"
	contractFailureArtifact        = "failure"
	contractReturnHeightGrace      = uint64(300)
	contractMaxGeneration          = uint64(1) << 53 // 9007199254740992: exact IEEE-754 float64 integer ceiling for MCP JSON round-trip
	contractPaidResetMinYear       = 1970            // aligned with quota.go quotaMinYear
	contractPaidResetMaxYear       = 2200            // aligned with quota.go quotaMaxYear
	contractProtocolMaxEvents      = uint32(32)
	contractMaxIdentifierBytes     = 128
	contractMaxOutputs             = 32
)

var (
	contractFailurePolicyHash  = nex.Hash("retain failure")
	contractAllowedDisposition = []string{"retry", "continue", "refuse"}
)

// ValidateJob validates every field of a compute Job for deterministic
// negotiation, reservation safety, and Nexum v2 protocol binding.
func ValidateJob(j Job) error {
	if j.Request.TTL != 0 {
		return errors.New("compute: request ttl must be zero; use duration_seconds")
	}
	if err := fabrica.ValidateReserveRequest(j.Request); err != nil {
		return fmt.Errorf("compute: invalid reserve request: %w", err)
	}
	if err := contractValidateReserveStrings(j.Request); err != nil {
		return err
	}
	if err := contractValidIdentifier("request_id", j.Request.RequestID); err != nil {
		return err
	}
	if err := contractValidIdentifier("owner", j.Request.Owner); err != nil {
		return err
	}
	if err := contractValidIdentifier("provider", j.Provider); err != nil {
		return err
	}
	if j.Request.Owner == j.Provider {
		return errors.New("compute: owner and provider must be distinct")
	}
	if len(j.Request.AllowedMachines) != 1 || j.Request.AllowedMachines[0] != j.Provider {
		return fmt.Errorf("compute: request allowed_machines must target only provider %q", j.Provider)
	}
	if slices.Contains(j.Request.ExcludedMachines, j.Provider) {
		return fmt.Errorf("compute: request excluded_machines must not contain provider %q", j.Provider)
	}
	if !contractValidHexSHA256(j.TaskID) {
		return errors.New("compute: task_id must be a 64-char lowercase hex sha256")
	}
	if j.Generation == 0 || j.Generation > contractMaxGeneration {
		return fmt.Errorf("compute: generation must be in [1, %d]", contractMaxGeneration)
	}
	if err := contractValidIdentifier("profile", j.Profile); err != nil {
		return err
	}
	if j.Isolation != Cooperative && j.Isolation != Isolated {
		return fmt.Errorf("compute: unsupported isolation %q", j.Isolation)
	}
	if !contractValidHexSHA256(j.ProfileDigest) {
		return errors.New("compute: profile_digest must be a 64-char lowercase hex sha256")
	}
	if err := contractValidateOutputs(j.Outputs); err != nil {
		return err
	}
	if j.MaxCharge < 0 {
		return errors.New("compute: max_charge must be non-negative")
	}
	if j.Request.MaxBudget > j.MaxCharge {
		return fmt.Errorf("compute: request max_budget (%d) exceeds max_charge (%d)", j.Request.MaxBudget, j.MaxCharge)
	}
	if err := contractValidateDeadline(j.Deadline, j.Request.DurationSeconds); err != nil {
		return err
	}
	if j.Paid != nil {
		if err := contractValidateAllowance(*j.Paid); err != nil {
			return err
		}
	}
	// Field validation alone cannot guarantee that a custom JSON encoder
	// accepts every value. Never authorize a capability without its digest.
	if JobDigest(j) == "" {
		return errors.New("compute: job cannot be encoded for approval")
	}
	return nil
}

// JobDigest returns the deterministic 64-char lowercase hex SHA-256 digest of
// a compute Job. Request.ProtocolID is not part of Job and is never included.
// If the UTC-normalized Job cannot be JSON-marshaled (for example, when a
// wire-decoded timestamp normalizes to a UTC year outside [0, 9999]), JobDigest
// returns "" instead of panicking.
func JobDigest(j Job) string {
	norm := contractNormalizeJob(j)
	raw, err := json.Marshal(norm)
	if err != nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(contractJobDigestDomain))
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

// Approve deterministically negotiates the exact Pactum proposal for j and
// signs it with key without wall-clock input so approvals are replayable.
func Approve(j Job, key pactum.Keypair) (pactum.Approval, error) {
	proposal, err := contractProposal(j)
	if err != nil {
		return pactum.Approval{}, err
	}
	if key.PartyID != j.Request.Owner && key.PartyID != j.Provider {
		return pactum.Approval{}, fmt.Errorf("compute: key party_id %q is neither owner %q nor provider %q", key.PartyID, j.Request.Owner, j.Provider)
	}
	if _, err := contractDecodeCanonicalEd25519Pin("key public_key", key.PublicKey); err != nil {
		return pactum.Approval{}, err
	}
	if _, err := contractDecodeCanonicalEd25519Priv(key.PrivateKey); err != nil {
		return pactum.Approval{}, err
	}
	approval, err := pactum.ApproveProposal(proposal, key, "")
	if err != nil {
		return pactum.Approval{}, fmt.Errorf("compute: approve proposal: %w", err)
	}
	if err := contractValidateApproval(approval); err != nil {
		return pactum.Approval{}, err
	}
	return approval, nil
}

// Bind verifies both parties' deterministic approvals against pinned Ed25519
// public keys and binds them to the exact Pactum proposal for j.
func Bind(j Job, approvals []pactum.Approval, pins map[string]string) (pactum.Agreement, error) {
	proposal, err := contractProposal(j)
	if err != nil {
		return pactum.Agreement{}, err
	}
	trusted, err := contractValidatePins(j.Request.Owner, j.Provider, pins)
	if err != nil {
		return pactum.Agreement{}, err
	}
	for i, app := range approvals {
		if err := contractValidateApproval(app); err != nil {
			return pactum.Agreement{}, fmt.Errorf("compute: approval[%d]: %w", i, err)
		}
	}
	agreement, err := pactum.BindApprovals(proposal, approvals, trusted, nil)
	if err != nil {
		return pactum.Agreement{}, fmt.Errorf("compute: bind approvals: %w", err)
	}
	return agreement, nil
}

// VerifyRequest validates r.Job and independently verifies r.Agreement against
// pinned Ed25519 keys and the exact Pactum proposal derived from r.Job.
// ProtocolID is set only after agreement_open and is ignored here.
func VerifyRequest(r Request, pins map[string]string) error {
	proposal, err := contractProposal(r.Job)
	if err != nil {
		return err
	}
	trusted, err := contractValidatePins(r.Job.Request.Owner, r.Job.Provider, pins)
	if err != nil {
		return err
	}
	if err := contractCheckAgreementMatchesProposal(r.Agreement, proposal, r.Job); err != nil {
		return err
	}
	for i, app := range r.Agreement.Approvals {
		if err := contractValidateApproval(app); err != nil {
			return fmt.Errorf("compute: agreement approval[%d]: %w", i, err)
		}
	}
	if err := pactum.VerifyAgreement(r.Agreement, trusted, pactum.VerifyOptions{}); err != nil {
		return fmt.Errorf("compute: verify agreement: %w", err)
	}
	return nil
}

// ProtocolOpenTerms holds the typed metadata and Nexum session.Terms needed to
// open a compute protocol directly via github.com/WillBeebe/nexum/v3/session
// without encoding an MCP argument map.
type ProtocolOpenTerms struct {
	Purpose string
	Outcome string
	Scope   string
	Nonce   string
	Terms   session.Terms
}

// ProtocolTerms builds the typed Nexum v2 session.Terms and protocol metadata
// for r, aligned with AgreementArgs. ProtocolID is set only after opening and
// is ignored here.
func ProtocolTerms(r Request) ProtocolOpenTerms {
	exp := contractBuildExpectedProtocol(r)
	return ProtocolOpenTerms{
		Purpose: exp.purpose,
		Outcome: exp.outcome,
		Scope:   exp.scope,
		Nonce:   exp.nonce,
		Terms: session.Terms{
			Version:           nex.ProtocolVersionV2,
			TaskID:            exp.taskID,
			Generation:        exp.generation,
			SpecificationHash: exp.specificationHash,
			AcceptanceHash:    exp.acceptanceHash,
			FailurePolicyHash: exp.failurePolicyHash,
			LimitsHash:        exp.limitsHash,
			WorkByHeight:      exp.workByHeight,
			ReturnByHeight:    exp.returnByHeight,
			DissentPolicy:     exp.dissentPolicy,
			SuccessArtifacts:  slices.Clone(exp.successArtifacts),
			FailureArtifacts:  slices.Clone(exp.failureArtifacts),
		},
	}
}

// AgreementArgs builds the exact Comlink agreement_open MCP argument map for r.
// ProtocolID is set only after agreement_open and is ignored here.
func AgreementArgs(call string, r Request) map[string]any {
	pt := ProtocolTerms(r)
	return map[string]any{
		"call":    call,
		"purpose": pt.Purpose,
		"outcome": pt.Outcome,
		"scope":   pt.Scope,
		"nonce":   pt.Nonce,
		"terms": map[string]any{
			"version":             pt.Terms.Version,
			"task_id":             pt.Terms.TaskID,
			"generation":          pt.Terms.Generation,
			"specification_hash":  pt.Terms.SpecificationHash,
			"acceptance_hash":     pt.Terms.AcceptanceHash,
			"failure_policy_hash": pt.Terms.FailurePolicyHash,
			"limits_hash":         pt.Terms.LimitsHash,
			"work_by_height":      pt.Terms.WorkByHeight,
			"return_by_height":    pt.Terms.ReturnByHeight,
			"dissent_policy":      pt.Terms.DissentPolicy,
			"success_artifacts":   slices.Clone(pt.Terms.SuccessArtifacts),
			"failure_artifacts":   slices.Clone(pt.Terms.FailureArtifacts),
		},
	}
}

// CheckProtocol verifies that spec is a valid Nexum ProtocolVersionV2 spec
// whose actual protocol ID matches r.ProtocolID and whose task, generation,
// digests, heights, artifacts, limits, and initiator/worker roles match the
// AgreementArgs derived from r.
func CheckProtocol(r Request, spec nex.ProtocolSpec, initiatorID, workerID string) error {
	proposal, err := contractProposal(r.Job)
	if err != nil {
		return err
	}
	if err := contractCheckAgreementMatchesProposal(r.Agreement, proposal, r.Job); err != nil {
		return err
	}
	if !pactum.IsValidDigest(r.Agreement.AgreementDigest) {
		return errors.New("compute: agreement_digest must be a valid sha256 digest")
	}
	if err := contractVerifyAgreementIntegrity(r.Agreement, r.Job.Request.Owner, r.Job.Provider); err != nil {
		return err
	}
	if !contractValidHexSHA256(r.ProtocolID) {
		return errors.New("compute: protocol_id must be a 64-char lowercase hex sha256")
	}
	if initiatorID == "" || workerID == "" {
		return errors.New("compute: initiatorID and workerID are required")
	}
	if initiatorID == workerID {
		return errors.New("compute: initiatorID and workerID must be distinct")
	}

	proto, err := nex.NewProtocol(spec)
	if err != nil {
		return fmt.Errorf("compute: invalid protocol spec: %w", err)
	}
	if actualID := proto.View().ID; r.ProtocolID != actualID {
		return fmt.Errorf("compute: protocol_id mismatch: request %q != spec %q", r.ProtocolID, actualID)
	}

	exp := contractBuildExpectedProtocol(r)
	if spec.Version != nex.ProtocolVersionV2 {
		return fmt.Errorf("compute: protocol version %d != %d", spec.Version, nex.ProtocolVersionV2)
	}
	if spec.TaskID != exp.taskID {
		return fmt.Errorf("compute: protocol task_id %q != %q", spec.TaskID, exp.taskID)
	}
	if spec.Generation != exp.generation {
		return fmt.Errorf("compute: protocol generation %d != %d", spec.Generation, exp.generation)
	}
	if spec.Nonce != exp.nonce {
		return fmt.Errorf("compute: protocol nonce %q != %q", spec.Nonce, exp.nonce)
	}
	if spec.Purpose != exp.purpose {
		return fmt.Errorf("compute: protocol purpose %q != %q", spec.Purpose, exp.purpose)
	}
	if spec.IntendedOutcome != exp.outcome {
		return fmt.Errorf("compute: protocol intended_outcome %q != %q", spec.IntendedOutcome, exp.outcome)
	}
	if spec.Scope != exp.scope {
		return fmt.Errorf("compute: protocol scope %q != %q", spec.Scope, exp.scope)
	}
	if spec.SpecificationHash != exp.specificationHash {
		return fmt.Errorf("compute: protocol specification_hash %q != %q", spec.SpecificationHash, exp.specificationHash)
	}
	if spec.AcceptanceHash != exp.acceptanceHash {
		return fmt.Errorf("compute: protocol acceptance_hash %q != %q", spec.AcceptanceHash, exp.acceptanceHash)
	}
	if spec.FailurePolicyHash != exp.failurePolicyHash {
		return fmt.Errorf("compute: protocol failure_policy_hash %q != %q", spec.FailurePolicyHash, exp.failurePolicyHash)
	}
	if spec.WorkByHeight != exp.workByHeight {
		return fmt.Errorf("compute: protocol work_by_height %d != %d", spec.WorkByHeight, exp.workByHeight)
	}
	if spec.ReturnByHeight != exp.returnByHeight {
		return fmt.Errorf("compute: protocol return_by_height %d != %d", spec.ReturnByHeight, exp.returnByHeight)
	}
	if spec.DissentPolicy != exp.dissentPolicy {
		return fmt.Errorf("compute: protocol dissent_policy %q != %q", spec.DissentPolicy, exp.dissentPolicy)
	}
	if len(spec.Resources) != 0 {
		return fmt.Errorf("compute: protocol resources must be empty, got %d", len(spec.Resources))
	}
	if len(spec.RequiredWitnesses) != 0 {
		return fmt.Errorf("compute: protocol required_witnesses must be empty, got %d", len(spec.RequiredWitnesses))
	}
	if spec.Return.AllowSuccessors != true {
		return errors.New("compute: protocol return.allow_successors must be true")
	}
	if !slices.Equal(spec.Return.AllowedDisposition, contractAllowedDisposition) {
		return fmt.Errorf("compute: protocol allowed_disposition %v != %v", spec.Return.AllowedDisposition, contractAllowedDisposition)
	}
	if spec.MaxEvents != contractProtocolMaxEvents {
		return fmt.Errorf("compute: protocol max_events %d != %d", spec.MaxEvents, contractProtocolMaxEvents)
	}
	if !slices.Equal(spec.Return.SuccessArtifacts, exp.successArtifacts) {
		return fmt.Errorf("compute: protocol success_artifacts %v != %v", spec.Return.SuccessArtifacts, exp.successArtifacts)
	}
	if !slices.Equal(spec.Return.FailureArtifacts, exp.failureArtifacts) {
		return fmt.Errorf("compute: protocol failure_artifacts %v != %v", spec.Return.FailureArtifacts, exp.failureArtifacts)
	}

	if spec.Initiator != initiatorID {
		return fmt.Errorf("compute: protocol initiator %q != %q", spec.Initiator, initiatorID)
	}
	if len(spec.Participants) != 2 {
		return fmt.Errorf("compute: two-party protocol must have 2 participants, got %d", len(spec.Participants))
	}
	if spec.Participants[0].ID() != initiatorID || spec.Participants[1].ID() != workerID {
		return fmt.Errorf("compute: protocol participants [%q, %q] != [%q, %q]",
			spec.Participants[0].ID(), spec.Participants[1].ID(), initiatorID, workerID)
	}

	expectedSpec := contractBuildExpectedSpec(exp, spec.Participants[0], spec.Participants[1])
	if len(spec.Roles) != len(expectedSpec.Roles) {
		return fmt.Errorf("compute: protocol roles count %d != %d", len(spec.Roles), len(expectedSpec.Roles))
	}
	for i, wantRole := range expectedSpec.Roles {
		gotRole := spec.Roles[i]
		if gotRole.ID != wantRole.ID ||
			gotRole.Actor != wantRole.Actor ||
			gotRole.Label != wantRole.Label ||
			gotRole.Scope != wantRole.Scope ||
			gotRole.ExpiresAtHeight != wantRole.ExpiresAtHeight ||
			gotRole.LimitsHash != wantRole.LimitsHash ||
			gotRole.EvidenceObligation != wantRole.EvidenceObligation ||
			!slices.Equal(gotRole.Permissions, wantRole.Permissions) {
			return fmt.Errorf("compute: protocol role[%d] (%q) does not match expected two-party grant", i, gotRole.ID)
		}
	}

	expectedProto, err := nex.NewProtocol(expectedSpec)
	if err != nil {
		return fmt.Errorf("compute: expected protocol spec invalid: %w", err)
	}
	if expectedProto.View().ID != proto.View().ID {
		return fmt.Errorf("compute: protocol spec diverges from canonical two-party spec: got %q, want %q",
			proto.View().ID, expectedProto.View().ID)
	}
	return nil
}

func contractBuildExpectedSpec(exp contractExpectedProtocol, initiator, worker nex.Public) nex.ProtocolSpec {
	grant := func(id string, actor nex.Public, perms ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{
			ID:                 id,
			Actor:              actor.ID(),
			Label:              id,
			Scope:              exp.scope,
			Permissions:        perms,
			ExpiresAtHeight:    exp.returnByHeight,
			LimitsHash:         exp.limitsHash,
			EvidenceObligation: exp.acceptanceHash,
		}
	}
	return nex.ProtocolSpec{
		Version:           nex.ProtocolVersionV2,
		TaskID:            exp.taskID,
		Generation:        exp.generation,
		Nonce:             exp.nonce,
		Purpose:           exp.purpose,
		IntendedOutcome:   exp.outcome,
		Scope:             exp.scope,
		SpecificationHash: exp.specificationHash,
		AcceptanceHash:    exp.acceptanceHash,
		FailurePolicyHash: exp.failurePolicyHash,
		Initiator:         initiator.ID(),
		Participants:      []nex.Public{initiator, worker},
		Roles: []nex.RoleGrant{
			grant("initiator", initiator, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn),
			grant("worker", worker, nex.PermitWork, nex.PermitReturn),
		},
		WorkByHeight:      exp.workByHeight,
		ReturnByHeight:    exp.returnByHeight,
		RequiredWitnesses: nil,
		DissentPolicy:     exp.dissentPolicy,
		Return: nex.ReturnRequirements{
			SuccessArtifacts:   slices.Clone(exp.successArtifacts),
			FailureArtifacts:   slices.Clone(exp.failureArtifacts),
			AllowedDisposition: slices.Clone(contractAllowedDisposition),
			AllowSuccessors:    true,
		},
		MaxEvents: contractProtocolMaxEvents,
	}
}

type contractExpectedProtocol struct {
	purpose           string
	outcome           string
	scope             string
	nonce             string
	taskID            string
	generation        uint64
	specificationHash string
	acceptanceHash    string
	failurePolicyHash string
	limitsHash        string
	workByHeight      uint64
	returnByHeight    uint64
	dissentPolicy     string
	successArtifacts  []string
	failureArtifacts  []string
}

func contractBuildExpectedProtocol(r Request) contractExpectedProtocol {
	outputs := slices.Clone(r.Job.Outputs)
	if outputs == nil {
		outputs = []string{}
	}
	accHash := contractAcceptanceHash(outputs)
	var workBy, returnBy uint64
	if !r.Job.Deadline.IsZero() {
		sec := r.Job.Deadline.UTC().Unix()
		if sec > 0 {
			w := uint64(sec)
			if w <= math.MaxUint64-contractReturnHeightGrace {
				workBy = w
				returnBy = w + contractReturnHeightGrace
			}
		}
	}
	return contractExpectedProtocol{
		purpose:           fmt.Sprintf("compute:%s:%s", r.Job.Provider, r.Job.Profile),
		outcome:           fmt.Sprintf("compute-outputs:%s", accHash),
		scope:             fmt.Sprintf("compute/%s/%s/%s/g%d", r.Job.Provider, r.Job.Profile, r.Job.Isolation, r.Job.Generation),
		nonce:             r.Job.Request.RequestID,
		taskID:            r.Job.TaskID,
		generation:        r.Job.Generation,
		specificationHash: JobDigest(r.Job),
		acceptanceHash:    accHash,
		failurePolicyHash: contractFailurePolicyHash,
		limitsHash:        strings.TrimPrefix(r.Agreement.AgreementDigest, "sha256:"),
		workByHeight:      workBy,
		returnByHeight:    returnBy,
		dissentPolicy:     contractDissentPolicy,
		successArtifacts:  outputs,
		failureArtifacts:  []string{contractFailureArtifact},
	}
}

func contractProposal(j Job) (pactum.Proposal, error) {
	if err := ValidateJob(j); err != nil {
		return pactum.Proposal{}, err
	}
	reqPol := contractPolicy(j, j.Request.Owner)
	provPol := contractPolicy(j, j.Provider)
	res, err := pactum.Negotiate(reqPol, provPol)
	if err != nil {
		return pactum.Proposal{}, fmt.Errorf("compute: negotiate pactum policy: %w", err)
	}
	if !res.Feasible || res.Proposal == nil {
		return pactum.Proposal{}, fmt.Errorf("compute: infeasible pactum negotiation: %v", res.Conflicts)
	}
	if res.Proposal.Terms.CompletionWindow.MaxDurationSeconds != j.Request.DurationSeconds ||
		res.Proposal.Terms.Budget.MaxCents != j.MaxCharge {
		return pactum.Proposal{}, errors.New("compute: negotiated terms diverge from job limits")
	}
	return *res.Proposal, nil
}

func contractPolicy(j Job, partyID string) pactum.Policy {
	capTool := contractJobCapability(j)
	currency := contractCurrency
	minCents := int64(0)
	maxCents := j.MaxCharge
	deadline := j.Deadline.UTC()
	dur := j.Request.DurationSeconds
	// Admission can occur before deadline-duration, and the deadline
	// may shorten a lease. Authorize the actual range of billed seconds
	// without a clock-dependent signature on retry.
	earliest := time.Unix(0, 0).UTC().Format(time.RFC3339Nano)
	latest := deadline.Format(time.RFC3339Nano)
	minDur := int64(1)
	maxDur := dur
	zeroRev := 0
	no := false
	return pactum.Policy{
		Schema:  pactum.PolicySchema,
		PartyID: partyID,
		Tools: &pactum.ToolPolicy{
			Allowed:  []string{capTool},
			Required: []string{capTool},
		},
		DataRegions: []string{contractDataRegion},
		Budget: &pactum.BudgetPolicy{
			Currency: &currency,
			MinCents: &minCents,
			MaxCents: &maxCents,
		},
		CompletionWindow: &pactum.CompletionWindowPolicy{
			Earliest:           &earliest,
			Latest:             &latest,
			MinDurationSeconds: &minDur,
			MaxDurationSeconds: &maxDur,
		},
		Review: &pactum.ReviewPolicy{
			MinReviewers:              &zeroRev,
			MaxReviewers:              &zeroRev,
			RequireIndependentWitness: &no,
			RequireHumanApproval:      &no,
			AllowedModes:              []string{contractReviewMode},
			RequiredModes:             []string{},
		},
	}
}

func contractCheckAgreementMatchesProposal(a pactum.Agreement, proposal pactum.Proposal, j Job) error {
	if a.Schema != pactum.AgreementSchema {
		return fmt.Errorf("compute: unexpected agreement schema %q", a.Schema)
	}
	if a.Revision != 1 || a.PredecessorDigest != "" {
		return errors.New("compute: agreement must be a fresh revision-1 agreement")
	}
	if a.TermsDigest != proposal.TermsDigest {
		return errors.New("compute: agreement terms_digest does not match job")
	}
	if a.ProposalDigest != proposal.ProposalDigest {
		return errors.New("compute: agreement proposal_digest does not match job")
	}
	capTool := contractJobCapability(j)
	if !slices.Equal(a.Terms.Tools.Allowed, []string{capTool}) || !slices.Equal(a.Terms.Tools.Required, []string{capTool}) {
		return errors.New("compute: agreement capability does not bind exact job digest")
	}
	return nil
}

func contractJobCapability(j Job) string {
	return contractJobCapabilityPrefix + JobDigest(j)
}

func contractAcceptanceHash(outputs []string) string {
	if outputs == nil {
		outputs = []string{}
	}
	raw, err := json.Marshal(outputs)
	if err != nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(contractAcceptanceDigestDomain))
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

func contractNormalizeJob(j Job) Job {
	norm := j
	if !norm.Deadline.IsZero() {
		norm.Deadline = norm.Deadline.UTC()
	}
	if j.Paid != nil {
		paidCopy := *j.Paid
		if !paidCopy.Reset.IsZero() {
			paidCopy.Reset = paidCopy.Reset.UTC()
		}
		norm.Paid = &paidCopy
	}
	if len(j.Outputs) == 0 {
		norm.Outputs = []string{}
	} else {
		norm.Outputs = slices.Clone(j.Outputs)
	}
	return norm
}

func contractVerifyAgreementIntegrity(a pactum.Agreement, owner, provider string) error {
	if len(a.Approvals) != 2 {
		return fmt.Errorf("compute: agreement must carry 2 approvals, got %d", len(a.Approvals))
	}
	selfPins := make(map[string]string, 2)
	for i, app := range a.Approvals {
		if err := contractValidateApproval(app); err != nil {
			return fmt.Errorf("compute: agreement approval[%d]: %w", i, err)
		}
		selfPins[app.PartyID] = app.PublicKey
	}
	trusted, err := contractValidatePins(owner, provider, selfPins)
	if err != nil {
		return err
	}
	if err := pactum.VerifyAgreement(a, trusted, pactum.VerifyOptions{}); err != nil {
		return fmt.Errorf("compute: agreement integrity check failed: %w", err)
	}
	return nil
}

func contractValidateApproval(app pactum.Approval) error {
	if app.ApprovedAt != "" {
		return errors.New("approval must not carry wall-clock approved_at")
	}
	if _, err := contractDecodeCanonicalEd25519Pin("approval public_key", app.PublicKey); err != nil {
		return err
	}
	if _, err := contractDecodeCanonicalEd25519Sig(app.Signature); err != nil {
		return err
	}
	return nil
}

func contractValidatePins(owner, provider string, pins map[string]string) (map[string]string, error) {
	if len(pins) == 0 {
		return nil, errors.New("compute: pins map is required")
	}
	ownerKey, ok := pins[owner]
	if !ok {
		return nil, fmt.Errorf("compute: missing pinned public key for owner %q", owner)
	}
	providerKey, ok := pins[provider]
	if !ok {
		return nil, fmt.Errorf("compute: missing pinned public key for provider %q", provider)
	}
	ownerRaw, err := contractDecodeCanonicalEd25519Pin("owner", ownerKey)
	if err != nil {
		return nil, err
	}
	providerRaw, err := contractDecodeCanonicalEd25519Pin("provider", providerKey)
	if err != nil {
		return nil, err
	}
	if bytes.Equal(ownerRaw, providerRaw) {
		return nil, errors.New("compute: owner and provider must not share the same signing key")
	}
	return map[string]string{
		owner:    ownerKey,
		provider: providerKey,
	}, nil
}

func contractDecodeCanonicalEd25519Pin(role, b64 string) ([]byte, error) {
	if b64 == "" || strings.TrimSpace(b64) != b64 || strings.ContainsAny(b64, "\r\n") {
		return nil, fmt.Errorf("compute: %s pin must be canonical base64", role)
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(b64)
	if err != nil || len(raw) != ed25519.PublicKeySize || base64.StdEncoding.EncodeToString(raw) != b64 {
		return nil, fmt.Errorf("compute: %s pin is not a canonical ed25519 public key", role)
	}
	return raw, nil
}

func contractDecodeCanonicalEd25519Priv(b64 string) ([]byte, error) {
	if b64 == "" || strings.TrimSpace(b64) != b64 || strings.ContainsAny(b64, "\r\n") {
		return nil, errors.New("compute: keypair private_key must be canonical base64")
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(b64)
	if err != nil || len(raw) != ed25519.PrivateKeySize || base64.StdEncoding.EncodeToString(raw) != b64 {
		return nil, errors.New("compute: keypair private_key is not a canonical ed25519 private key")
	}
	return raw, nil
}

func contractDecodeCanonicalEd25519Sig(b64 string) ([]byte, error) {
	if b64 == "" || strings.TrimSpace(b64) != b64 || strings.ContainsAny(b64, "\r\n") {
		return nil, errors.New("compute: approval signature must be canonical base64")
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(b64)
	if err != nil || len(raw) != ed25519.SignatureSize || base64.StdEncoding.EncodeToString(raw) != b64 {
		return nil, errors.New("compute: approval signature is not a canonical ed25519 signature")
	}
	return raw, nil
}

func contractValidateReserveStrings(req fabrica.ReserveRequest) error {
	for i, a := range req.Accelerators {
		if !utf8.ValidString(a.Model) {
			return fmt.Errorf("compute: request accelerators[%d].model contains invalid UTF-8", i)
		}
		if a.Model != "" {
			if err := contractValidIdentifier(fmt.Sprintf("request.accelerators[%d].model", i), a.Model); err != nil {
				return err
			}
		}
	}
	for k, v := range req.RequiredLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("compute: request required_labels contains invalid UTF-8")
		}
	}
	for k, v := range req.ForbiddenLabels {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("compute: request forbidden_labels contains invalid UTF-8")
		}
	}
	for i, id := range req.ExcludedMachines {
		if !utf8.ValidString(id) {
			return fmt.Errorf("compute: request excluded_machines[%d] contains invalid UTF-8", i)
		}
		if err := contractValidIdentifier(fmt.Sprintf("request.excluded_machines[%d]", i), id); err != nil {
			return err
		}
	}
	return nil
}

func contractValidIdentifier(field, s string) error {
	if s == "" {
		return fmt.Errorf("compute: %s is required", field)
	}
	if len(s) > contractMaxIdentifierBytes {
		return fmt.Errorf("compute: %s exceeds %d bytes", field, contractMaxIdentifierBytes)
	}
	if !utf8.ValidString(s) {
		return fmt.Errorf("compute: %s contains invalid UTF-8", field)
	}
	if strings.TrimSpace(s) != s {
		return fmt.Errorf("compute: %s must not have leading or trailing whitespace", field)
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("compute: %s contains control characters", field)
		}
	}
	return nil
}

func contractValidHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func contractValidateOutputs(outputs []string) error {
	if len(outputs) == 0 {
		return errors.New("compute: outputs must contain at least one output path")
	}
	if len(outputs) > contractMaxOutputs {
		return fmt.Errorf("compute: outputs count (%d) exceeds maximum %d", len(outputs), contractMaxOutputs)
	}
	seen := make(map[string]struct{}, len(outputs))
	for _, out := range outputs {
		if err := contractValidIdentifier("output", out); err != nil {
			return err
		}
		if strings.ContainsRune(out, '\\') {
			return fmt.Errorf("compute: output %q must use forward slashes", out)
		}
		if filepath.IsAbs(out) || filepath.VolumeName(out) != "" || strings.HasPrefix(out, "/") || out == "." || !fs.ValidPath(out) || path.Clean(out) != out {
			return fmt.Errorf("compute: output %q must be a clean relative path", out)
		}
		base := path.Base(out)
		if base == "" || base == "." || base == ".." || strings.TrimSpace(base) != base {
			return fmt.Errorf("compute: output %q has invalid filename", out)
		}
		for _, seg := range strings.Split(out, "/") {
			if seg == "" || seg == "." || seg == ".." || strings.TrimSpace(seg) != seg {
				return fmt.Errorf("compute: output %q has invalid path segment %q", out, seg)
			}
		}
		if _, dup := seen[out]; dup {
			return fmt.Errorf("compute: duplicate output %q", out)
		}
		seen[out] = struct{}{}
	}
	for i := 0; i < len(outputs); i++ {
		for j := i + 1; j < len(outputs); j++ {
			a, b := outputs[i], outputs[j]
			if strings.HasPrefix(b, a+"/") || strings.HasPrefix(a, b+"/") {
				return fmt.Errorf("compute: conflicting ancestor/descendant outputs %q and %q", a, b)
			}
		}
	}
	return nil
}

func contractValidateDeadline(deadline time.Time, durationSeconds int64) error {
	if deadline.IsZero() {
		return errors.New("compute: deadline is required")
	}
	utc := deadline.UTC()
	if utc.Year() < 1970 || utc.Year() > 9999 {
		return errors.New("compute: deadline year out of supported RFC3339 range")
	}
	sec := utc.Unix()
	if sec < 2 {
		return errors.New("compute: deadline must be >= 2 unix seconds")
	}
	if uint64(sec) > contractMaxGeneration-contractReturnHeightGrace {
		return errors.New("compute: deadline overflows exact JSON return_by_height")
	}
	if durationSeconds <= 0 || durationSeconds > math.MaxInt64/int64(time.Second) {
		return errors.New("compute: invalid duration_seconds for deadline window")
	}
	earliest := utc.Add(-time.Duration(durationSeconds) * time.Second)
	if earliest.Year() < 1970 || !earliest.Before(utc) || int64(utc.Sub(earliest)/time.Second) != durationSeconds {
		return errors.New("compute: deadline window underflows supported timestamp range")
	}
	return nil
}

func contractValidateAllowance(a Allowance) error {
	if !validQuotaKey(a.Account) || !validQuotaKey(a.Bucket) {
		return errors.New("compute: paid account and bucket must be valid quota keys")
	}
	if err := contractValidIdentifier("paid.account", a.Account); err != nil {
		return err
	}
	if err := contractValidIdentifier("paid.bucket", a.Bucket); err != nil {
		return err
	}
	if a.Reset.IsZero() {
		return errors.New("compute: paid.reset is required")
	}
	utc := a.Reset.UTC()
	if utc.Year() < contractPaidResetMinYear || utc.Year() > contractPaidResetMaxYear {
		return fmt.Errorf("compute: paid.reset year %d outside supported range [%d, %d]", utc.Year(), contractPaidResetMinYear, contractPaidResetMaxYear)
	}
	if a.Units <= 0 {
		return errors.New("compute: paid.units must be > 0")
	}
	return nil
}

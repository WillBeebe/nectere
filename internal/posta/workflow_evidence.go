package posta

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/speculum"
)

// Required-method wire constants shared with Nectere's swarm and Nexum contracts.
const (
	SpeculumMethodDomain     = "nectere/testis-speculum/v1"
	SpeculumProofSlot        = "reproduction"
	ConcordiaMethodDomain    = "nectere/concordia/v1"
	ConcordiaAggregationSlot = "aggregation"
	ConcordiaBinEnv          = "NECTERE_CONCORDIA_BIN"
	concordiaVerifyTimeout   = 30 * time.Second

	WorkflowKindSpeculumReproduce  = "speculum_reproduce"
	WorkflowKindSpeculumRegression = "speculum_regression"
	WorkflowKindConcordiaStudy     = "concordia_study"

	ConcordiaStudySchema   = "concordia.study/v1"
	ConcordiaKeyringSchema = "concordia.keyring/v1"
	ConcordiaSummarySchema = "concordia.summary/v1"
	ConcordiaInputSchema   = "nectere.concordia-input/v1"
	ConcordiaReportSchema  = "agent-report/v1"
)

// Sentinel errors returned by deferred Speculum and Concordia workflow adapters.
var (
	ErrCommandInMail                = errors.New("posta evidence: commands, paths, or URLs in mail are disallowed")
	ErrMissingEvidenceInputs        = errors.New("posta evidence: required local inputs are missing or mismatched")
	ErrPinMismatch                  = errors.New("posta evidence: invitation disagrees with local operator pins")
	ErrDisclosureConsentRequired    = errors.New("posta evidence: explicit operator disclosure consent required")
	ErrRawRowsDisallowed            = errors.New("posta evidence: raw participant rows or non-summary payloads are disallowed")
	ErrConcordiaVerifierUnavailable = errors.New("posta evidence: NECTERE_CONCORDIA_BIN is unset or not an executable regular file")
	ErrConcordiaQuorumNotMet        = errors.New("posta evidence: verified lab summaries below required quorum")
	ErrReplyVerificationFailed      = errors.New("posta evidence: signed reply verification failed")
)

// RequiredMethodEvidence binds a finalized Nexum V3 task handoff to a required
// verification method domain, policy digest, output slot, and proof bytes.
type RequiredMethodEvidence struct {
	Handoff      nex.TaskHandoffV3
	Pins         nex.TaskHandoffV3Pins
	CriteriaHash string
	MethodDomain string
	PolicySHA256 string
	Slot         string
	ProofBytes   []byte
}

// RequiredMethodHash returns the canonical Nexum method binding hash.
func RequiredMethodHash(domain, policySHA256 string) (string, error) {
	if strings.TrimSpace(domain) == "" {
		return "", fmt.Errorf("%w: empty required method domain", ErrInvalidConfig)
	}
	if !isLowerHex64(policySHA256) {
		return "", fmt.Errorf("%w: policy digest must be lowercase 64-hex", ErrInvalidConfig)
	}
	return nex.Hash([2]string{domain, policySHA256}), nil
}

// RequiredMethodAcceptanceHash computes the Nexum V3 required-method acceptance hash.
func RequiredMethodAcceptanceHash(criteriaHash, methodHash, slot string) string {
	return nex.Hash([4]string{"nex/required-method/v1", criteriaHash, methodHash, slot})
}

// VerifyNexumRequiredMethod verifies a finalized Nexum V3 handoff against
// independently pinned criteria, method domain, policy digest, slot, and proof bytes.
func VerifyNexumRequiredMethod(ev RequiredMethodEvidence) error {
	if strings.TrimSpace(ev.CriteriaHash) == "" || strings.TrimSpace(ev.Slot) == "" || len(ev.ProofBytes) == 0 {
		return fmt.Errorf("%w: missing required-method criteria, slot, or proof bytes", ErrReplyVerificationFailed)
	}
	methodHash, err := RequiredMethodHash(ev.MethodDomain, ev.PolicySHA256)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrReplyVerificationFailed, err)
	}
	if err := nex.VerifyRequiredMethod(ev.Handoff, ev.Pins, ev.CriteriaHash, methodHash, ev.Slot, bytes.NewReader(ev.ProofBytes)); err != nil {
		return fmt.Errorf("%w: nexum required method verification failed: %w", ErrReplyVerificationFailed, err)
	}
	return nil
}

func verifyOptionalRequiredMethod(opt *RequiredMethodEvidence, defaultDomain, expectedPolicySHA, defaultSlot string, expectedProof []byte) error {
	if opt == nil {
		return nil
	}
	ev := *opt
	if ev.MethodDomain == "" {
		ev.MethodDomain = defaultDomain
	}
	if ev.PolicySHA256 == "" {
		ev.PolicySHA256 = expectedPolicySHA
	}
	if ev.Slot == "" {
		ev.Slot = defaultSlot
	}
	if len(ev.ProofBytes) == 0 {
		ev.ProofBytes = expectedProof
	}
	if subtle.ConstantTimeCompare([]byte(ev.PolicySHA256), []byte(expectedPolicySHA)) != 1 {
		return fmt.Errorf("%w: required-method policy digest mismatch", ErrPinMismatch)
	}
	if !bytes.Equal(ev.ProofBytes, expectedProof) {
		return fmt.Errorf("%w: required-method proof bytes differ from verified evidence", ErrReplyVerificationFailed)
	}
	return VerifyNexumRequiredMethod(ev)
}

// ---------------------------------------------------------------------------
// Speculum deferred reproduction & regression workflow adapter (reproduce.v1)
// ---------------------------------------------------------------------------

// ReproducePin holds the operator's independently retained Speculum policy and
// local challenge/regression pins. None of these fields are sourced from mail.
type ReproducePin struct {
	PolicyRef         string
	PolicyRevision    string
	ChallengeID       string
	TaskGeneration    int
	Method            string
	IsRegression      bool
	RegressionSuiteID string
	Policy            reproduction.Policy
	PolicyDeadline    time.Time
}

// LocalReproduceInputs names operator-selected local filesystem paths for
// checking input availability without auto-fetching or auto-building.
type LocalReproduceInputs struct {
	SourcePath          string
	RecipePath          string
	OwnerArtifactPath   string
	WitnessArtifactPath string
	RegressionSuiteID   string
}

// MissingInput reports a missing or mismatched local reproduction input.
type MissingInput struct {
	Kind           string `json:"kind"`
	ExpectedSHA256 string `json:"expected_sha256"`
	ActualSHA256   string `json:"actual_sha256,omitempty"`
	Reason         string `json:"reason"`
}

// ReproduceInspection summarizes local review of a reproduce.v1 invitation
// against operator pins without triggering any fetch, build, or execution.
type ReproduceInspection struct {
	EnvelopeID       string                     `json:"envelope_id"`
	EnvelopeDigest   string                     `json:"envelope_digest"`
	InvitationID     string                     `json:"invitation_id"`
	WorkRef          string                     `json:"work_ref"`
	PolicyRef        string                     `json:"policy_ref"`
	PolicySHA256     string                     `json:"policy_sha256"`
	SourceSHA256     string                     `json:"source_sha256"`
	RecipeSHA256     string                     `json:"recipe_sha256"`
	Method           string                     `json:"method"`
	IsRegression     bool                       `json:"is_regression"`
	InputDigestsHash string                     `json:"input_digests_hash"`
	EffectiveExpiry  time.Time                  `json:"effective_expiry"`
	ReadyToVerify    bool                       `json:"ready_to_verify"`
	MissingInputs    []MissingInput             `json:"missing_inputs,omitempty"`
	Profile          *libposta.ReproduceProfile `json:"profile"`
}

// EnqueueReproduceRequest seals and queues a reproduce.v1 invitation against
// an operator-pinned Speculum policy.
type EnqueueReproduceRequest struct {
	ContactID, RouteID, WorkRef, Summary, ReplyMailbox string
	Scope                                              []string
	Pin                                                ReproducePin
	ExpectedOutputDigest                               string
	TTL                                                time.Duration
	ExpiresAt                                          time.Time
	RequestID                                          string
}

// ApproveReproduceRequest records human approval of an opened reproduce.v1
// invitation into a durable ContinuationOperation without starting a build.
type ApproveReproduceRequest struct {
	OpenResult                OpenResult
	Pin                       ReproducePin
	LocalInputs               LocalReproduceInputs
	ExpectedRevision          int64
	RequestID                 string
	ActorIsHuman              bool
	RequireLocalInputsPresent bool
	ContinuationTarget        string
}

// ReproduceReplyOptions controls optional response.v1 outbox queueing after
// local Speculum verification succeeds.
type ReproduceReplyOptions struct {
	EnqueueReply, ReplyPolicyEnabled, OperatorApproved, ActorIsHuman bool
	RouteID, Summary, WorkRef                                        string
	ReplyExpiresAt                                                   time.Time
}

// SubmitReproduceRequest verifies separately produced local build artifacts and
// signed Speculum replies under an approved ContinuationOperation.
type SubmitReproduceRequest struct {
	OperationID         string
	OpenResult          OpenResult
	Pin                 ReproducePin
	StageDir            string
	Evidence            reproduction.Evidence
	OwnerArtifactPath   string
	WitnessArtifactPath string
	RegressionSuiteID   string
	PortusOptions       portus.Options
	Reply               ReproduceReplyOptions
	CrashHook           func(point string) error // test-only fault seam
}

// ReproduceSubmissionResult records verified Speculum staging, proof receipt,
// updated continuation state, and any queued response.v1 outbox item.
type ReproduceSubmissionResult struct {
	StageResult    reproduction.StageResult `json:"stage_result"`
	ProofBytes     []byte                   `json:"proof_bytes"`
	ProofSHA256    string                   `json:"proof_sha256"`
	ArtifactDigest speculum.FileDigest      `json:"artifact_digest"`
	Operation      ContinuationOperation    `json:"operation"`
	ReplyOutbox    *OutboxItem              `json:"reply_outbox,omitempty"`
}

// AcceptReproduceReplyRequest verifies a peer's response.v1 reply together with
// actual signed Speculum replies and actual local artifact bytes against the
// sender's own independently pinned Speculum policy.
type AcceptReproduceReplyRequest struct {
	OriginalEnvelope    *libposta.Envelope
	OriginalInvitation  libposta.Invitation
	ReplyEnvelope       *libposta.Envelope
	ReplyInvitation     libposta.Invitation
	Pin                 ReproducePin
	StageDir            string
	Evidence            reproduction.Evidence
	OwnerArtifactPath   string
	WitnessArtifactPath string
	PortusOptions       portus.Options
	NexumRequiredMethod *RequiredMethodEvidence
	Now                 time.Time
}

// ReproduceAcceptanceResult reports the sender-side independent verification
// outcome of a deferred Speculum reproduction reply.
type ReproduceAcceptanceResult struct {
	Accepted       bool                     `json:"accepted"`
	Decision       string                   `json:"decision"`
	ProofSHA256    string                   `json:"proof_sha256,omitempty"`
	ProofBytes     []byte                   `json:"proof_bytes,omitempty"`
	ArtifactDigest speculum.FileDigest      `json:"artifact_digest"`
	StageResult    reproduction.StageResult `json:"stage_result"`
}

// EnqueueReproduceInvitation validates the pinned Speculum policy, builds a
// reproduce.v1 invitation carrying only digests and opaque references (never
// commands or paths), and seals/queues it once in the managed outbox.
func (s *Service) EnqueueReproduceInvitation(ctx context.Context, req EnqueueReproduceRequest) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	if !s.enabled {
		return OutboxItem{}, ErrServiceDisabled
	}
	policySHA, method, err := validateReproducePin(req.Pin, s.now())
	if err != nil {
		return OutboxItem{}, err
	}
	if req.ExpectedOutputDigest != "" {
		if err := validateCanonicalSHA256(req.ExpectedOutputDigest); err != nil {
			return OutboxItem{}, fmt.Errorf("%w: expected_output digest: %v", ErrInvalidConfig, err)
		}
	}
	deadline := earliestNonZeroUTC(req.Pin.PolicyDeadline, req.ExpiresAt)
	prof := libposta.ReproduceProfile{
		PolicyRef:            req.Pin.PolicyRef,
		SourceDigest:         "sha256:" + req.Pin.Policy.Inputs.Source,
		RecipeDigest:         "sha256:" + req.Pin.Policy.Inputs.Recipe,
		PolicyDigest:         "sha256:" + policySHA,
		ExpectedOutputDigest: req.ExpectedOutputDigest,
		TaskGeneration:       req.Pin.TaskGeneration,
		ChallengeID:          req.Pin.ChallengeID,
		Method:               method,
		Deadline:             deadline,
	}
	inv, err := prof.ToInvitation(libposta.InvitationMeta{
		WorkRef: req.WorkRef, Scope: req.Scope, Summary: req.Summary, ReplyMailbox: req.ReplyMailbox,
	})
	if err != nil {
		return OutboxItem{}, err
	}
	if err := rejectMailCommands(inv); err != nil {
		return OutboxItem{}, err
	}
	return s.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID: req.ContactID, RouteID: req.RouteID, Invitation: inv,
		TTL: req.TTL, ExpiresAt: req.ExpiresAt, AdditionalDeadlines: nonZeroTimeSlice(req.Pin.PolicyDeadline),
		RequestID: req.RequestID,
	})
}

// InspectReproduceInvitation checks an opened reproduce.v1 invitation against
// independently retained Speculum pins and operator-configured local input
// files without fetching missing inputs, building, or accepting commands from mail.
func InspectReproduceInvitation(openRes OpenResult, pin ReproducePin, local LocalReproduceInputs, now time.Time) (ReproduceInspection, error) {
	if openRes.Opened == nil {
		return ReproduceInspection{}, fmt.Errorf("%w: invitation must be opened before inspection", ErrReplyNeedsOpen)
	}
	now = normalizeUTCNow(now)
	inv := openRes.Opened.Invitation
	if err := rejectMailCommands(inv); err != nil {
		return ReproduceInspection{}, err
	}
	decoded, err := libposta.DecodeProfile(inv)
	if err != nil {
		return ReproduceInspection{}, err
	}
	if decoded.Profile != libposta.ProfileReproduce || decoded.Reproduce == nil {
		return ReproduceInspection{}, fmt.Errorf("%w: expected %q profile, got %q", ErrPinMismatch, libposta.ProfileReproduce, decoded.Profile)
	}
	policySHA, expectedMethod, err := validateReproducePin(pin, now)
	if err != nil {
		return ReproduceInspection{}, err
	}
	rp := decoded.Reproduce
	if rp.PolicyRef != pin.PolicyRef ||
		!digestEqual(rp.SourceDigest, "sha256:"+pin.Policy.Inputs.Source) ||
		!digestEqual(rp.RecipeDigest, "sha256:"+pin.Policy.Inputs.Recipe) ||
		(rp.PolicyDigest != "" && !digestEqual(rp.PolicyDigest, "sha256:"+policySHA)) ||
		(pin.ChallengeID != "" && rp.ChallengeID != "" && rp.ChallengeID != pin.ChallengeID) ||
		(pin.TaskGeneration > 0 && rp.TaskGeneration > 0 && rp.TaskGeneration != pin.TaskGeneration) ||
		(rp.Method != "" && rp.Method != expectedMethod) {
		return ReproduceInspection{}, fmt.Errorf("%w: reproduce.v1 payload disagrees with local operator pins", ErrPinMismatch)
	}
	effExp, err := libposta.EffectiveExpiry(openRes.Opened.ExpiresAt, inv, nonZeroTimeSlice(pin.PolicyDeadline)...)
	if err != nil {
		return ReproduceInspection{}, err
	}
	if !now.Before(effExp) {
		return ReproduceInspection{}, libposta.ErrExpired
	}

	var missing []MissingInput
	checkLocalFile := func(kind, path, expectedHex string) {
		if strings.TrimSpace(path) == "" {
			missing = append(missing, MissingInput{Kind: kind, ExpectedSHA256: expectedHex, Reason: "not_configured_locally"})
			return
		}
		actual, hErr := speculum.HashFile(path)
		if hErr != nil {
			reason := "unreadable_local_file"
			if errors.Is(hErr, os.ErrNotExist) {
				reason = "missing_local_file"
			}
			missing = append(missing, MissingInput{Kind: kind, ExpectedSHA256: expectedHex, Reason: reason})
			return
		}
		if !digestEqual(actual.SHA256, expectedHex) {
			missing = append(missing, MissingInput{Kind: kind, ExpectedSHA256: expectedHex, ActualSHA256: actual.SHA256, Reason: "digest_mismatch"})
		}
	}
	checkLocalFile("source", local.SourcePath, pin.Policy.Inputs.Source)
	checkLocalFile("recipe", local.RecipePath, pin.Policy.Inputs.Recipe)
	if local.OwnerArtifactPath != "" {
		if _, statErr := os.Stat(local.OwnerArtifactPath); statErr != nil {
			missing = append(missing, MissingInput{
				Kind: "owner_artifact", ExpectedSHA256: strings.TrimPrefix(rp.ExpectedOutputDigest, "sha256:"), Reason: "missing_local_file",
			})
		}
	}

	suiteID := firstNonEmptyString(local.RegressionSuiteID, pin.RegressionSuiteID)
	inputHash := reproduceInputDigestsHash(policySHA, pin.Policy.Inputs.Source, pin.Policy.Inputs.Recipe, pin.Policy.OwnerID, pin.Policy.WitnessID, expectedMethod, pin.IsRegression, suiteID)
	return ReproduceInspection{
		EnvelopeID: openRes.Item.EnvelopeID, EnvelopeDigest: openRes.Item.EnvelopeDigest,
		InvitationID: inv.InvitationID, WorkRef: inv.WorkRef, PolicyRef: rp.PolicyRef,
		PolicySHA256: policySHA, SourceSHA256: pin.Policy.Inputs.Source, RecipeSHA256: pin.Policy.Inputs.Recipe,
		Method: expectedMethod, IsRegression: pin.IsRegression, InputDigestsHash: inputHash,
		EffectiveExpiry: effExp, ReadyToVerify: len(missing) == 0, MissingInputs: missing, Profile: rp,
	}, nil
}

// ApproveReproduceContinuation records human approval of an opened reproduce.v1
// invitation into a durable ContinuationOperation without fetching or building.
func (s *Service) ApproveReproduceContinuation(ctx context.Context, req ApproveReproduceRequest) (DecisionResult, ReproduceInspection, error) {
	if err := s.ensureOpen(); err != nil {
		return DecisionResult{}, ReproduceInspection{}, err
	}
	if !s.enabled {
		return DecisionResult{}, ReproduceInspection{}, ErrServiceDisabled
	}
	if !req.ActorIsHuman {
		return DecisionResult{}, ReproduceInspection{}, ErrHumanActorRequired
	}
	if strings.TrimSpace(req.Pin.PolicyRevision) == "" {
		return DecisionResult{}, ReproduceInspection{}, fmt.Errorf("%w: policy_revision is required", ErrInvalidConfig)
	}
	insp, err := InspectReproduceInvitation(req.OpenResult, req.Pin, req.LocalInputs, s.now())
	if err != nil {
		return DecisionResult{}, ReproduceInspection{}, err
	}
	if req.RequireLocalInputsPresent && !insp.ReadyToVerify {
		return DecisionResult{}, insp, fmt.Errorf("%w: %d missing or mismatched input(s)", ErrMissingEvidenceInputs, len(insp.MissingInputs))
	}
	wfKind := WorkflowKindSpeculumReproduce
	if req.Pin.IsRegression {
		wfKind = WorkflowKindSpeculumRegression
	}
	target := firstNonEmptyString(strings.TrimSpace(req.ContinuationTarget), "speculum:"+insp.PolicyRef)
	decRes, err := s.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID: req.OpenResult.Item.EnvelopeID, TargetState: policy.DecisionAcceptedOffline,
		ExpectedRevision: req.ExpectedRevision, RequestID: req.RequestID, ActorIsHuman: req.ActorIsHuman,
		OperationBinding: &OperationBinding{
			WorkflowKind: wfKind, InputDigestsHash: insp.InputDigestsHash,
			PolicyRevision: req.Pin.PolicyRevision, ContinuationTarget: target,
		},
	})
	return decRes, insp, err
}

// SubmitReproduceEvidence verifies signed Speculum replies and actual local
// build artifacts after a separate operator-approved build, stages the proof
// idempotently via internal/reproduction, records the verified proof ref on the
// ContinuationOperation, and optionally queues a response.v1 reply.
func (s *Service) SubmitReproduceEvidence(ctx context.Context, req SubmitReproduceRequest) (ReproduceSubmissionResult, error) {
	if err := s.ensureOpen(); err != nil {
		return ReproduceSubmissionResult{}, err
	}
	if !s.enabled {
		return ReproduceSubmissionResult{}, ErrServiceDisabled
	}
	if strings.TrimSpace(req.OperationID) == "" || strings.TrimSpace(req.StageDir) == "" {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: operation_id and stage_dir are required", ErrInvalidConfig)
	}
	if req.OpenResult.Opened == nil {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: opened invitation context required", ErrReplyNeedsOpen)
	}
	now := s.now()
	policySHA, expectedMethod, err := validateReproducePin(req.Pin, now)
	if err != nil {
		return ReproduceSubmissionResult{}, err
	}
	if err := rejectMailCommands(req.OpenResult.Opened.Invitation); err != nil {
		return ReproduceSubmissionResult{}, err
	}
	suiteID := firstNonEmptyString(req.RegressionSuiteID, req.Pin.RegressionSuiteID)
	expectedInputHash := reproduceInputDigestsHash(policySHA, req.Pin.Policy.Inputs.Source, req.Pin.Policy.Inputs.Recipe, req.Pin.Policy.OwnerID, req.Pin.Policy.WitnessID, expectedMethod, req.Pin.IsRegression, suiteID)
	op, err := s.RevalidateContinuation(ctx, req.OperationID, req.Pin.PolicyRevision, expectedInputHash)
	if err != nil {
		return ReproduceSubmissionResult{}, err
	}
	if op.WorkflowKind != WorkflowKindSpeculumReproduce && op.WorkflowKind != WorkflowKindSpeculumRegression {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: continuation %q has unexpected workflow %q", ErrConflict, op.OperationID, op.WorkflowKind)
	}
	if op.InboxEnvelopeID != req.OpenResult.Item.EnvelopeID {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: continuation does not match inbox envelope", ErrConflict)
	}
	if req.Evidence.Owner == nil || req.Evidence.Witness == nil {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: both owner and witness signed replies are required", ErrReplyVerificationFailed)
	}
	if req.CrashHook != nil {
		if err := req.CrashHook("repro_before_stage"); err != nil {
			return ReproduceSubmissionResult{}, err
		}
	}

	stageRes, proofBytes, artDigest, err := stageAndProveSpeculum(ctx, req.StageDir, req.Pin.Policy, req.Evidence, req.OwnerArtifactPath, req.WitnessArtifactPath, now, req.PortusOptions)
	if err != nil {
		return ReproduceSubmissionResult{}, fmt.Errorf("posta reproduce stage: %w", err)
	}
	if !digestEqual(stageRes.ReproductionSHA256, policySHA) {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: staged policy digest mismatch", ErrPinMismatch)
	}
	proofSHA := sha256Hex(proofBytes)
	ledgerRef := "reproduction:" + stageRes.ReproductionSHA256 + ":" + proofSHA

	if req.CrashHook != nil {
		if err := req.CrashHook("repro_after_stage_before_op_update"); err != nil {
			return ReproduceSubmissionResult{}, err
		}
	}
	if op.State != "completed" {
		op, err = s.UpdateContinuationState(ctx, op.OperationID, op.State, "completed", ledgerRef)
		if err != nil {
			return ReproduceSubmissionResult{}, err
		}
	} else if op.ExternalLedgerRef != "" && op.ExternalLedgerRef != ledgerRef {
		return ReproduceSubmissionResult{}, fmt.Errorf("%w: continuation already completed with different proof ref", ErrConflict)
	}
	if req.CrashHook != nil {
		if err := req.CrashHook("repro_after_op_update_before_reply"); err != nil {
			return ReproduceSubmissionResult{}, err
		}
	}

	var replyOutbox *OutboxItem
	if req.Reply.EnqueueReply {
		if !req.Reply.ActorIsHuman || !req.Reply.OperatorApproved {
			return ReproduceSubmissionResult{}, ErrHumanActorRequired
		}
		replyExp := req.Reply.ReplyExpiresAt.UTC()
		if replyExp.IsZero() {
			replyExp = req.OpenResult.Item.EffectiveExpiresAt
		}
		if replyExp.After(req.OpenResult.Item.EffectiveExpiresAt) {
			return ReproduceSubmissionResult{}, fmt.Errorf("%w: reply cannot extend invitation expiry", ErrPolicyDenied)
		}
		routeID := req.Reply.RouteID
		if routeID == "" {
			resolved, rErr := s.ResolveReplyRoute(ctx, req.OpenResult.Item.SenderID, req.OpenResult.Opened.Invitation.ReplyMailbox)
			if rErr != nil {
				return ReproduceSubmissionResult{}, rErr
			}
			routeID = resolved.RouteID
		}
		rev := max(int(req.OpenResult.Item.Revision), 1)
		respInv, err := (libposta.ResponseProfile{
			OriginalEnvelopeDigest: req.OpenResult.Item.EnvelopeDigest,
			OriginalInvitationID:   req.OpenResult.Opened.Invitation.InvitationID,
			Revision:               rev,
			Decision:               "verified",
			OriginalProfile:        libposta.ProfileReproduce,
			EvidenceDigest:         "sha256:" + proofSHA,
			Expiry:                 replyExp,
		}).ToInvitation(libposta.InvitationMeta{
			WorkRef: firstNonEmptyString(req.Reply.WorkRef, "repro-reply-"+req.OpenResult.Item.EnvelopeID),
			Summary: firstNonEmptyString(req.Reply.Summary, "Speculum reproduction verified against pinned policy"),
		})
		if err != nil {
			return ReproduceSubmissionResult{}, err
		}
		ob, err := s.EnqueueOutbox(ctx, EnqueueRequest{
			ContactID: req.OpenResult.Item.SenderID, RouteID: routeID, Invitation: respInv,
			ExpiresAt: replyExp, ParentEnvelopeID: req.OpenResult.Item.EnvelopeID,
			ParentExpiresAt: req.OpenResult.Item.EffectiveExpiresAt, OriginalProfile: libposta.ProfileReproduce,
			ReplyPolicyEnabled: req.Reply.ReplyPolicyEnabled, OperatorApproved: req.Reply.OperatorApproved,
			IsAutoTriggered: false, RequestID: "repro-reply:" + op.OperationID, OperationID: op.OperationID,
		})
		if err != nil {
			return ReproduceSubmissionResult{}, err
		}
		replyOutbox = &ob
	}

	return ReproduceSubmissionResult{
		StageResult: stageRes, ProofBytes: proofBytes, ProofSHA256: proofSHA,
		ArtifactDigest: artDigest, Operation: op, ReplyOutbox: replyOutbox,
	}, nil
}

// AcceptReproduceReply independently checks a peer's signed response.v1 reply,
// re-verifies the actual signed Speculum witness/owner replies and local bytes
// against the sender's own pinned policy, and optionally verifies the Nexum V3
// required-method handoff.
func AcceptReproduceReply(ctx context.Context, req AcceptReproduceReplyRequest) (ReproduceAcceptanceResult, error) {
	now := normalizeUTCNow(req.Now)
	if err := libposta.ValidateReplyForEnvelope(req.OriginalEnvelope, req.OriginalInvitation, req.ReplyEnvelope, req.ReplyInvitation); err != nil {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: %w", ErrReplyVerificationFailed, err)
	}
	if err := rejectMailCommands(req.OriginalInvitation); err != nil {
		return ReproduceAcceptanceResult{}, err
	}
	if err := rejectMailCommands(req.ReplyInvitation); err != nil {
		return ReproduceAcceptanceResult{}, err
	}
	origDecoded, err := libposta.DecodeProfile(req.OriginalInvitation)
	if err != nil || origDecoded.Profile != libposta.ProfileReproduce || origDecoded.Reproduce == nil {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: original invitation is not reproduce.v1", ErrPinMismatch)
	}
	replyDecoded, err := libposta.DecodeProfile(req.ReplyInvitation)
	if err != nil || replyDecoded.Profile != libposta.ProfileResponse || replyDecoded.Response == nil {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: reply is not response.v1", ErrReplyVerificationFailed)
	}
	origExp, err := time.Parse(time.RFC3339Nano, req.OriginalEnvelope.ExpiresAt)
	if err != nil {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: invalid original expires_at: %v", ErrReplyVerificationFailed, err)
	}
	effExp, err := libposta.EffectiveExpiry(origExp, req.OriginalInvitation, nonZeroTimeSlice(req.Pin.PolicyDeadline)...)
	if err != nil {
		return ReproduceAcceptanceResult{}, err
	}
	if !now.Before(effExp) {
		return ReproduceAcceptanceResult{}, libposta.ErrExpired
	}

	resp := replyDecoded.Response
	switch resp.Decision {
	case "decline", "failed", "blocked", "defer":
		return ReproduceAcceptanceResult{Accepted: false, Decision: resp.Decision}, nil
	case "verified", "accept":
	default:
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: unsupported reproduction reply decision %q", ErrReplyVerificationFailed, resp.Decision)
	}
	if resp.EvidenceDigest == "" {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: verified reply must reference evidence digest", ErrReplyVerificationFailed)
	}
	policySHA, _, err := validateReproducePin(req.Pin, now)
	if err != nil {
		return ReproduceAcceptanceResult{}, err
	}
	if !digestEqual(origDecoded.Reproduce.SourceDigest, "sha256:"+req.Pin.Policy.Inputs.Source) ||
		!digestEqual(origDecoded.Reproduce.RecipeDigest, "sha256:"+req.Pin.Policy.Inputs.Recipe) ||
		(origDecoded.Reproduce.PolicyDigest != "" && !digestEqual(origDecoded.Reproduce.PolicyDigest, "sha256:"+policySHA)) {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: original invitation does not match sender pins", ErrPinMismatch)
	}
	if strings.TrimSpace(req.StageDir) == "" {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: stage_dir is required for acceptance", ErrInvalidConfig)
	}
	if req.Evidence.Owner == nil || req.Evidence.Witness == nil {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: actual signed owner and witness replies are required at acceptance", ErrReplyVerificationFailed)
	}

	stageRes, proofBytes, artDigest, err := stageAndProveSpeculum(ctx, req.StageDir, req.Pin.Policy, req.Evidence, req.OwnerArtifactPath, req.WitnessArtifactPath, now, req.PortusOptions)
	if err != nil {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: %w", ErrReplyVerificationFailed, err)
	}
	proofSHA := sha256Hex(proofBytes)
	if !digestEqual(resp.EvidenceDigest, "sha256:"+proofSHA) {
		return ReproduceAcceptanceResult{}, fmt.Errorf("%w: reply evidence digest does not match verified proof receipt", ErrReplyVerificationFailed)
	}
	if err := verifyOptionalRequiredMethod(req.NexumRequiredMethod, SpeculumMethodDomain, stageRes.ReproductionSHA256, SpeculumProofSlot, proofBytes); err != nil {
		return ReproduceAcceptanceResult{}, err
	}
	return ReproduceAcceptanceResult{
		Accepted: true, Decision: resp.Decision, ProofSHA256: proofSHA,
		ProofBytes: proofBytes, ArtifactDigest: artDigest, StageResult: stageRes,
	}, nil
}

// ---------------------------------------------------------------------------
// Concordia deferred community-study adapter (study.v1)
// ---------------------------------------------------------------------------

// ConcordiaStudyDefinition mirrors concordia.study/v1.
type ConcordiaStudyDefinition struct {
	Schema           string `json:"schema"`
	StudyID          string `json:"study_id"`
	Title            string `json:"title,omitempty"`
	MetricName       string `json:"metric_name"`
	ValueColumn      string `json:"value_column"`
	DecimalPlaces    int    `json:"decimal_places"`
	Unit             string `json:"unit,omitempty"`
	MinSamplesPerLab int64  `json:"min_samples_per_lab"`
	MinLabs          int    `json:"min_labs"`
}

// ConcordiaKeyringLab identifies one pinned lab Ed25519 public key.
type ConcordiaKeyringLab struct {
	LabID           string `json:"lab_id"`
	KeyID           string `json:"key_id"`
	PublicKeyBase64 string `json:"public_key_base64"`
}

// ConcordiaKeyring mirrors concordia.keyring/v1.
type ConcordiaKeyring struct {
	Schema string                `json:"schema"`
	Labs   []ConcordiaKeyringLab `json:"labs"`
}

// ConcordiaLabSummary mirrors concordia.summary/v1 (signed count + sum_scaled
// only; raw participant rows never leave local analysis).
type ConcordiaLabSummary struct {
	Schema           string `json:"schema"`
	StudyID          string `json:"study_id"`
	DefinitionDigest string `json:"definition_digest"`
	LabID            string `json:"lab_id"`
	Count            int64  `json:"count"`
	SumScaled        int64  `json:"sum_scaled"`
	DecimalPlaces    int    `json:"decimal_places"`
	CreatedAt        string `json:"created_at"`
	KeyID            string `json:"key_id"`
	Signature        string `json:"signature"`
}

// ConcordiaAggregationInput mirrors nectere.concordia-input/v1.
type ConcordiaAggregationInput struct {
	Keyring   ConcordiaKeyring         `json:"keyring"`
	Schema    string                   `json:"schema"`
	Study     ConcordiaStudyDefinition `json:"study"`
	Summaries []ConcordiaLabSummary    `json:"summaries"`
}

// ConcordiaAggregateReport models the verified agent-report/v1 returned by the
// external Concordia verifier extension.
type ConcordiaAggregateReport struct {
	Schema  string `json:"schema"`
	Project string `json:"project,omitempty"`
	Status  string `json:"status,omitempty"`
	Summary string `json:"summary,omitempty"`
	Result  struct {
		AggregationSHA256 string   `json:"aggregation_sha256"`
		StudyID           string   `json:"study_id"`
		MetricName        string   `json:"metric_name"`
		Unit              string   `json:"unit,omitempty"`
		DefinitionDigest  string   `json:"definition_digest"`
		ExpectedLabs      []string `json:"expected_labs"`
		ReceivedLabs      []string `json:"received_labs"`
		MissingLabs       []string `json:"missing_labs"`
		MinLabsRequired   int      `json:"min_labs_required"`
		MinSamplesPerLab  int64    `json:"min_samples_per_lab"`
		Aggregate         struct {
			Schema                   string  `json:"schema"`
			StudyID                  string  `json:"study_id"`
			DefinitionDigest         string  `json:"definition_digest"`
			DecimalPlaces            int     `json:"decimal_places"`
			LabCount                 int     `json:"lab_count"`
			MinLabsRequired          int     `json:"min_labs_required"`
			MinSamplesPerLab         int64   `json:"min_samples_per_lab"`
			TotalCount               int64   `json:"total_count"`
			TotalSumScaled           int64   `json:"total_sum_scaled"`
			TotalSumDecimal          string  `json:"total_sum_decimal"`
			WeightedMean             float64 `json:"weighted_mean"`
			WeightedMeanDecimal      string  `json:"weighted_mean_decimal"`
			WeightedMeanExactRatio   string  `json:"weighted_mean_exact_ratio"`
			UnweightedMeanOfMeans    float64 `json:"unweighted_mean_of_means"`
			UnweightedMeanDecimal    string  `json:"unweighted_mean_decimal"`
			UnweightedMeanExactRatio string  `json:"unweighted_mean_exact_ratio"`
			Labs                     []struct {
				LabID       string  `json:"lab_id"`
				KeyID       string  `json:"key_id"`
				Count       int64   `json:"count"`
				SumScaled   int64   `json:"sum_scaled"`
				MeanDecimal string  `json:"mean_decimal"`
				WeightShare float64 `json:"weight_share"`
			} `json:"labs"`
		} `json:"aggregate"`
	} `json:"result"`
}

// ExternalConcordiaProvider invokes the optional external nectere-concordia
// verifier binary configured via NECTERE_CONCORDIA_BIN using the --oneshot
// NDJSON wire contract shared with internal/swarm/aggregation_provider.go.
// It fails closed when NECTERE_CONCORDIA_BIN is unset, invalid, or rejects proof.
type ExternalConcordiaProvider struct{}

// MethodDomain returns the canonical Concordia Nexum method domain.
func (ExternalConcordiaProvider) MethodDomain() string { return ConcordiaMethodDomain }

// Verify executes the external Concordia verifier binary against proof and
// policySHA256, failing closed on missing binary, protocol tampering, or dissent.
func (ExternalConcordiaProvider) Verify(proof []byte, policySHA256 string) (_ []byte, err error) {
	defer func() {
		if err != nil {
			telemetry.RecordUsage("concordia_error", 1)
			return
		}
		telemetry.RecordUsage("concordia_ok", 1)
	}()
	if !isLowerHex64(policySHA256) {
		return nil, fmt.Errorf("%w: aggregation policy digest must be lowercase 64-hex", ErrInvalidConfig)
	}
	if len(proof) == 0 {
		return nil, fmt.Errorf("%w: missing Concordia proof payload", ErrReplyVerificationFailed)
	}
	bin, err := checkExternalConcordiaBin(os.Getenv(ConcordiaBinEnv))
	if err != nil {
		return nil, err
	}
	return runExternalConcordiaVerify(bin, proof, policySHA256)
}

// DisclosureConsent captures explicit human operator consent to disclose a
// signed Concordia summary reference for a specific study, round, and policy.
type DisclosureConsent struct {
	Approved                bool
	ActorIsHuman            bool
	OperatorID              string
	SummaryOnlyAcknowledged bool
	ExpectedStudyID         string
	ExpectedRound           int
	ExpectedPolicyDigest    string
}

// StudyPin holds the operator's independently retained Concordia study
// definition, keyring, aggregation policy digest, and round expectations.
type StudyPin struct {
	Study                   ConcordiaStudyDefinition
	Keyring                 ConcordiaKeyring
	StudyDefinitionDigest   string // canonical "sha256:<64-hex>"
	AggregationPolicyRef    string // opaque ref matching Constraints["aggregation_policy"]
	AggregationPolicySHA256 string // lowercase 64-hex policy digest
	PolicyRevision          string
	Round                   int
	MinQuorum               int
	Deadline                time.Time
}

// EnqueueStudyRequest seals and queues a study.v1 invitation.
type EnqueueStudyRequest struct {
	ContactID, RouteID, WorkRef, Summary, ReplyMailbox string
	Scope                                              []string
	Pin                                                StudyPin
	RoundSpecDigest, DisclosureMode                    string
	TTL                                                time.Duration
	ExpiresAt                                          time.Time
	RequestID                                          string
}

// StudyInspection summarizes validated study.v1 invitation parameters against
// local pins without releasing any data.
type StudyInspection struct {
	EnvelopeID       string                 `json:"envelope_id"`
	EnvelopeDigest   string                 `json:"envelope_digest"`
	InvitationID     string                 `json:"invitation_id"`
	StudyID          string                 `json:"study_id"`
	Round            int                    `json:"round"`
	EffectiveMinLabs int                    `json:"effective_min_labs"`
	InputDigestsHash string                 `json:"input_digests_hash"`
	EffectiveExpiry  time.Time              `json:"effective_expiry"`
	Profile          *libposta.StudyProfile `json:"profile"`
}

// SubmitStudySummaryRequest enforces disclosure consent, validates the locally
// generated signed summary (rejecting raw rows), commits the CAS decision +
// ContinuationOperation, and seals/queues a response.v1 summary-reference reply.
type SubmitStudySummaryRequest struct {
	OpenResult         OpenResult
	Pin                StudyPin
	LocalLabID         string
	SignedSummaryBytes []byte
	Consent            DisclosureConsent
	ExpectedRevision   int64
	RequestID          string
	RouteID            string
	ReplyPolicyEnabled bool
	ReplyExpiresAt     time.Time
	ReplyWorkRef       string
	ReplySummary       string
}

// StudySubmissionResult records the committed lab disclosure decision and the
// queued response.v1 outbox item carrying only the signed summary reference.
type StudySubmissionResult struct {
	Summary       ConcordiaLabSummary `json:"summary"`
	SummarySHA256 string              `json:"summary_sha256"`
	Decision      DecisionResult      `json:"decision"`
}

// ReceivedStudySummary binds a peer's verified response.v1 reply to the
// separately transferred signed Concordia summary bytes.
type ReceivedStudySummary struct {
	OriginalEnvelope   *libposta.Envelope
	OriginalInvitation libposta.Invitation
	ReplyEnvelope      *libposta.Envelope
	ReplyInvitation    libposta.Invitation
	SummaryBytes       []byte
}

// VerifyStudyAggregationRequest verifies received signed lab summary references
// against the pinned study, keyring, quorum thresholds, external Concordia
// verifier binary, and optional Nexum required-method handoff.
type VerifyStudyAggregationRequest struct {
	Pin                 StudyPin
	Received            []ReceivedStudySummary
	ProofBytesOverride  []byte
	ExpectedOutputBytes []byte
	NexumRequiredMethod *RequiredMethodEvidence
	Now                 time.Time
}

// StudyAggregationResult holds the independently verified Concordia aggregate
// report bytes and parsed summary fields.
type StudyAggregationResult struct {
	ProofBytes   []byte                   `json:"proof_bytes"`
	ProofSHA256  string                   `json:"proof_sha256"`
	ReportBytes  []byte                   `json:"report_bytes"`
	ReportSHA256 string                   `json:"report_sha256"`
	Report       ConcordiaAggregateReport `json:"report"`
	LabIDs       []string                 `json:"lab_ids"`
}

// EnqueueStudyInvitation validates the study pin and seals/queues a study.v1
// invitation carrying only digests and opaque identifiers (never raw rows).
func (s *Service) EnqueueStudyInvitation(ctx context.Context, req EnqueueStudyRequest) (OutboxItem, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, err
	}
	if !s.enabled {
		return OutboxItem{}, ErrServiceDisabled
	}
	if err := validateStudyPin(req.Pin); err != nil {
		return OutboxItem{}, err
	}
	inv, err := (libposta.StudyProfile{
		StudyID:                 req.Pin.Study.StudyID,
		AggregationPolicy:       req.Pin.AggregationPolicyRef,
		Round:                   req.Pin.Round,
		StudyDefinitionDigest:   req.Pin.StudyDefinitionDigest,
		AggregationPolicyDigest: "sha256:" + req.Pin.AggregationPolicySHA256,
		RoundSpecDigest:         req.RoundSpecDigest,
		DisclosureMode:          firstNonEmptyString(req.DisclosureMode, "signed_summary"),
		MinQuorum:               max(req.Pin.Study.MinLabs, req.Pin.MinQuorum),
		Deadline:                earliestNonZeroUTC(req.Pin.Deadline, req.ExpiresAt),
	}).ToInvitation(libposta.InvitationMeta{
		WorkRef: req.WorkRef, Scope: req.Scope, Summary: req.Summary, ReplyMailbox: req.ReplyMailbox,
	})
	if err != nil {
		return OutboxItem{}, err
	}
	if err := rejectMailCommands(inv); err != nil {
		return OutboxItem{}, err
	}
	return s.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID: req.ContactID, RouteID: req.RouteID, Invitation: inv,
		TTL: req.TTL, ExpiresAt: req.ExpiresAt, AdditionalDeadlines: nonZeroTimeSlice(req.Pin.Deadline),
		RequestID: req.RequestID,
	})
}

// InspectStudyInvitation verifies an opened study.v1 invitation against local
// operator study, keyring, policy, and round pins.
func InspectStudyInvitation(openRes OpenResult, pin StudyPin, now time.Time) (StudyInspection, error) {
	if openRes.Opened == nil {
		return StudyInspection{}, fmt.Errorf("%w: invitation must be opened before inspection", ErrReplyNeedsOpen)
	}
	now = normalizeUTCNow(now)
	if err := validateStudyPin(pin); err != nil {
		return StudyInspection{}, err
	}
	inv := openRes.Opened.Invitation
	if err := rejectMailCommands(inv); err != nil {
		return StudyInspection{}, err
	}
	decoded, err := libposta.DecodeProfile(inv)
	if err != nil {
		return StudyInspection{}, err
	}
	if decoded.Profile != libposta.ProfileStudy || decoded.Study == nil {
		return StudyInspection{}, fmt.Errorf("%w: expected %q profile, got %q", ErrPinMismatch, libposta.ProfileStudy, decoded.Profile)
	}
	sp := decoded.Study
	if sp.StudyID != pin.Study.StudyID || sp.Round != pin.Round || sp.AggregationPolicy != pin.AggregationPolicyRef ||
		!digestEqual(sp.StudyDefinitionDigest, pin.StudyDefinitionDigest) ||
		!digestEqual(sp.AggregationPolicyDigest, "sha256:"+pin.AggregationPolicySHA256) {
		return StudyInspection{}, fmt.Errorf("%w: study.v1 payload disagrees with local operator pins", ErrPinMismatch)
	}
	if sp.MinQuorum > 0 && sp.MinQuorum < pin.Study.MinLabs {
		return StudyInspection{}, fmt.Errorf("%w: invitation min_quorum %d below pinned study min_labs %d", ErrPinMismatch, sp.MinQuorum, pin.Study.MinLabs)
	}
	effMinLabs := max(pin.Study.MinLabs, max(pin.MinQuorum, sp.MinQuorum))
	effExp, err := libposta.EffectiveExpiry(openRes.Opened.ExpiresAt, inv, nonZeroTimeSlice(pin.Deadline)...)
	if err != nil {
		return StudyInspection{}, err
	}
	if !now.Before(effExp) {
		return StudyInspection{}, libposta.ErrExpired
	}
	return StudyInspection{
		EnvelopeID: openRes.Item.EnvelopeID, EnvelopeDigest: openRes.Item.EnvelopeDigest,
		InvitationID: inv.InvitationID, StudyID: sp.StudyID, Round: sp.Round,
		EffectiveMinLabs: effMinLabs,
		InputDigestsHash: sha256Domain("nectere/posta/concordia-inputs/v1", pin.Study.StudyID, strconv.Itoa(pin.Round), pin.StudyDefinitionDigest, pin.AggregationPolicySHA256, strconv.Itoa(effMinLabs)),
		EffectiveExpiry:  effExp, Profile: sp,
	}, nil
}

// ValidateSignedSummaryBytes strictly parses a concordia.summary/v1 JSON
// document, rejecting unknown fields, raw participant rows, CSV/TSV payloads,
// malformed keys, or invalid Ed25519 signature lengths.
func ValidateSignedSummaryBytes(raw []byte) (ConcordiaLabSummary, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: non-JSON or tabular summary payload rejected", ErrRawRowsDisallowed)
	}
	var rawFields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &rawFields); err != nil {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: invalid summary JSON: %v", ErrRawRowsDisallowed, err)
	}
	for k := range rawFields {
		if isForbiddenRawRowKey(k) {
			return ConcordiaLabSummary{}, fmt.Errorf("%w: forbidden field %q in summary", ErrRawRowsDisallowed, k)
		}
	}
	var summary ConcordiaLabSummary
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&summary); err != nil {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: strict summary decode failed: %v", ErrRawRowsDisallowed, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: trailing data after summary JSON", ErrRawRowsDisallowed)
	}
	if summary.Schema != ConcordiaSummarySchema {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: unexpected summary schema %q", ErrRawRowsDisallowed, summary.Schema)
	}
	if strings.TrimSpace(summary.StudyID) == "" || strings.TrimSpace(summary.LabID) == "" || strings.TrimSpace(summary.KeyID) == "" {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: missing study_id, lab_id, or key_id", ErrInvalidConfig)
	}
	if err := validateCanonicalSHA256(summary.DefinitionDigest); err != nil {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: invalid definition_digest: %v", ErrInvalidConfig, err)
	}
	if summary.Count <= 0 {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: summary count must be positive", ErrConcordiaQuorumNotMet)
	}
	sigBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(summary.Signature))
	if err != nil || len(sigBytes) != ed25519.SignatureSize {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: summary missing valid 64-byte Ed25519 signature", ErrReplyVerificationFailed)
	}
	return summary, nil
}

// ApproveAndSubmitStudySummary enforces explicit human disclosure consent,
// checks that only a signed Concordia summary reference crosses the Posta
// boundary (never raw rows), verifies lab keyring membership and minimum sample
// threshold, and atomically commits the CAS decision + queued response.v1 reply.
func (s *Service) ApproveAndSubmitStudySummary(ctx context.Context, req SubmitStudySummaryRequest) (StudySubmissionResult, error) {
	if err := s.ensureOpen(); err != nil {
		return StudySubmissionResult{}, err
	}
	if !s.enabled {
		return StudySubmissionResult{}, ErrServiceDisabled
	}
	insp, err := InspectStudyInvitation(req.OpenResult, req.Pin, s.now())
	if err != nil {
		return StudySubmissionResult{}, err
	}
	if !req.Consent.Approved || !req.Consent.ActorIsHuman || strings.TrimSpace(req.Consent.OperatorID) == "" || !req.Consent.SummaryOnlyAcknowledged {
		return StudySubmissionResult{}, ErrDisclosureConsentRequired
	}
	if (req.Consent.ExpectedStudyID != "" && req.Consent.ExpectedStudyID != insp.StudyID) ||
		(req.Consent.ExpectedRound != 0 && req.Consent.ExpectedRound != insp.Round) ||
		(req.Consent.ExpectedPolicyDigest != "" && !digestEqual(req.Consent.ExpectedPolicyDigest, "sha256:"+req.Pin.AggregationPolicySHA256)) {
		return StudySubmissionResult{}, fmt.Errorf("%w: disclosure consent binding mismatch", ErrDisclosureConsentRequired)
	}
	if strings.TrimSpace(req.Pin.PolicyRevision) == "" {
		return StudySubmissionResult{}, fmt.Errorf("%w: policy_revision is required", ErrInvalidConfig)
	}
	summary, err := validatePinnedSummary(req.SignedSummaryBytes, req.Pin, req.LocalLabID)
	if err != nil {
		return StudySubmissionResult{}, err
	}
	summarySHA := sha256Hex(req.SignedSummaryBytes)
	replyExp := req.ReplyExpiresAt.UTC()
	if replyExp.IsZero() {
		replyExp = req.OpenResult.Item.EffectiveExpiresAt
	}
	decRes, err := s.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID: req.OpenResult.Item.EnvelopeID, TargetState: policy.DecisionAcceptedOffline,
		ExpectedRevision: req.ExpectedRevision, RequestID: req.RequestID, ActorIsHuman: req.Consent.ActorIsHuman,
		OperationBinding: &OperationBinding{
			WorkflowKind: WorkflowKindConcordiaStudy, InputDigestsHash: insp.InputDigestsHash,
			PolicyRevision: req.Pin.PolicyRevision, ContinuationTarget: "concordia:" + insp.StudyID,
		},
		ReplyIntent: &ReplyIntentInput{
			RouteID: req.RouteID, Decision: "attested", EvidenceDigest: "sha256:" + summarySHA,
			Summary:            firstNonEmptyString(req.ReplySummary, "Signed Concordia summary reference for study "+insp.StudyID),
			WorkRef:            firstNonEmptyString(req.ReplyWorkRef, "study-summary-"+insp.StudyID+"-r"+strconv.Itoa(insp.Round)),
			ReplyExpiresAt:     replyExp,
			ReplyPolicyEnabled: req.ReplyPolicyEnabled,
			EnqueueImmediately: true,
		},
	})
	if err != nil {
		return StudySubmissionResult{}, err
	}
	return StudySubmissionResult{Summary: summary, SummarySHA256: summarySHA, Decision: decRes}, nil
}

// VerifyStudyAggregation validates all received response.v1 summary replies
// against original invitations and separately obtained signed summary bytes,
// enforces participant uniqueness, keyring pins, and quorum thresholds, invokes
// ExternalConcordiaProvider (failing closed if NECTERE_CONCORDIA_BIN is unset
// or rejects), and optionally verifies Nexum V3 required-method binding.
func VerifyStudyAggregation(req VerifyStudyAggregationRequest) (StudyAggregationResult, error) {
	now := normalizeUTCNow(req.Now)
	if err := validateStudyPin(req.Pin); err != nil {
		return StudyAggregationResult{}, err
	}
	if !req.Pin.Deadline.IsZero() && !now.Before(req.Pin.Deadline.UTC()) {
		return StudyAggregationResult{}, libposta.ErrExpired
	}

	effectiveMinLabs := max(req.Pin.Study.MinLabs, req.Pin.MinQuorum)
	seenLabs := make(map[string]struct{}, len(req.Received))
	summaries := make([]ConcordiaLabSummary, 0, len(req.Received))
	labIDs := make([]string, 0, len(req.Received))

	for i, item := range req.Received {
		if err := libposta.ValidateReplyForEnvelope(item.OriginalEnvelope, item.OriginalInvitation, item.ReplyEnvelope, item.ReplyInvitation); err != nil {
			return StudyAggregationResult{}, fmt.Errorf("%w: reply[%d]: %w", ErrReplyVerificationFailed, i, err)
		}
		if err := rejectMailCommands(item.OriginalInvitation); err != nil {
			return StudyAggregationResult{}, err
		}
		if err := rejectMailCommands(item.ReplyInvitation); err != nil {
			return StudyAggregationResult{}, err
		}
		origDecoded, err := libposta.DecodeProfile(item.OriginalInvitation)
		if err != nil || origDecoded.Profile != libposta.ProfileStudy || origDecoded.Study == nil {
			return StudyAggregationResult{}, fmt.Errorf("%w: reply[%d] original is not study.v1", ErrPinMismatch, i)
		}
		if origDecoded.Study.StudyID != req.Pin.Study.StudyID || origDecoded.Study.Round != req.Pin.Round ||
			!digestEqual(origDecoded.Study.StudyDefinitionDigest, req.Pin.StudyDefinitionDigest) ||
			!digestEqual(origDecoded.Study.AggregationPolicyDigest, "sha256:"+req.Pin.AggregationPolicySHA256) {
			return StudyAggregationResult{}, fmt.Errorf("%w: reply[%d] original invitation disagrees with study pin", ErrPinMismatch, i)
		}
		replyDecoded, err := libposta.DecodeProfile(item.ReplyInvitation)
		if err != nil || replyDecoded.Profile != libposta.ProfileResponse || replyDecoded.Response == nil {
			return StudyAggregationResult{}, fmt.Errorf("%w: reply[%d] is not response.v1", ErrReplyVerificationFailed, i)
		}
		resp := replyDecoded.Response
		if resp.Decision != "attested" && resp.Decision != "verified" && resp.Decision != "accept" {
			continue
		}
		if resp.EvidenceDigest == "" || !digestEqual(resp.EvidenceDigest, "sha256:"+sha256Hex(item.SummaryBytes)) {
			return StudyAggregationResult{}, fmt.Errorf("%w: reply[%d] summary bytes do not match signed reply evidence digest", ErrReplyVerificationFailed, i)
		}
		summary, err := validatePinnedSummary(item.SummaryBytes, req.Pin, "")
		if err != nil {
			return StudyAggregationResult{}, fmt.Errorf("reply[%d]: %w", i, err)
		}
		if _, dup := seenLabs[summary.LabID]; dup {
			return StudyAggregationResult{}, fmt.Errorf("%w: duplicate lab summary for %q", ErrConflict, summary.LabID)
		}
		seenLabs[summary.LabID] = struct{}{}
		summaries = append(summaries, summary)
		labIDs = append(labIDs, summary.LabID)
	}

	if len(summaries) < effectiveMinLabs {
		return StudyAggregationResult{}, fmt.Errorf("%w: got %d verified lab summary(s), need at least %d", ErrConcordiaQuorumNotMet, len(summaries), effectiveMinLabs)
	}

	slices.Sort(labIDs)
	slices.SortFunc(summaries, func(a, b ConcordiaLabSummary) int { return strings.Compare(a.LabID, b.LabID) })

	proofBytes := bytes.Clone(req.ProofBytesOverride)
	if len(proofBytes) == 0 {
		var err error
		proofBytes, err = json.Marshal(ConcordiaAggregationInput{
			Keyring: req.Pin.Keyring, Schema: ConcordiaInputSchema, Study: req.Pin.Study, Summaries: summaries,
		})
		if err != nil {
			return StudyAggregationResult{}, fmt.Errorf("posta study: marshal aggregation input: %w", err)
		}
	}

	reportBytes, err := (ExternalConcordiaProvider{}).Verify(proofBytes, req.Pin.AggregationPolicySHA256)
	if err != nil {
		return StudyAggregationResult{}, err
	}
	if len(req.ExpectedOutputBytes) > 0 && !bytes.Equal(req.ExpectedOutputBytes, reportBytes) {
		return StudyAggregationResult{}, fmt.Errorf("%w: stored task output does not match verified Concordia aggregate", ErrReplyVerificationFailed)
	}
	var report ConcordiaAggregateReport
	if err := json.Unmarshal(reportBytes, &report); err != nil {
		return StudyAggregationResult{}, fmt.Errorf("%w: decode verified Concordia report: %v", ErrReplyVerificationFailed, err)
	}
	if report.Schema != ConcordiaReportSchema ||
		!digestEqual(report.Result.AggregationSHA256, req.Pin.AggregationPolicySHA256) ||
		report.Result.StudyID != req.Pin.Study.StudyID ||
		report.Result.Aggregate.LabCount < effectiveMinLabs {
		return StudyAggregationResult{}, fmt.Errorf("%w: verified Concordia report fails study or quorum assertions", ErrConcordiaQuorumNotMet)
	}
	if err := verifyOptionalRequiredMethod(req.NexumRequiredMethod, ConcordiaMethodDomain, req.Pin.AggregationPolicySHA256, ConcordiaAggregationSlot, proofBytes); err != nil {
		return StudyAggregationResult{}, err
	}
	return StudyAggregationResult{
		ProofBytes: proofBytes, ProofSHA256: sha256Hex(proofBytes),
		ReportBytes: reportBytes, ReportSHA256: sha256Hex(reportBytes),
		Report: report, LabIDs: labIDs,
	}, nil
}

// VerifySpeculumPolicyDigest validates p at now and returns its canonical
// lowercase SHA-256 hex digest matching internal/reproduction.Stage.
func VerifySpeculumPolicyDigest(p reproduction.Policy, now time.Time) (string, error) {
	if err := reproduction.ValidatePolicy(p, now); err != nil {
		return "", err
	}
	b, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return sha256Hex(b), nil
}

// ---------------------------------------------------------------------------
// Internal validation & External Concordia subprocess protocol helpers
// ---------------------------------------------------------------------------

func stageAndProveSpeculum(ctx context.Context, stageDir string, p reproduction.Policy, e reproduction.Evidence, ownerPath, witnessPath string, now time.Time, opts portus.Options) (reproduction.StageResult, []byte, speculum.FileDigest, error) {
	stageRes, err := reproduction.Stage(ctx, stageDir, p, &e, ownerPath, witnessPath, now, opts)
	if err != nil {
		return reproduction.StageResult{}, nil, speculum.FileDigest{}, err
	}
	proofBytes, err := reproduction.Proof(stageDir, stageRes.ReproductionSHA256, now)
	if err != nil {
		return reproduction.StageResult{}, nil, speculum.FileDigest{}, err
	}
	artDigest, err := reproduction.VerifiedOutput(proofBytes)
	if err != nil {
		return reproduction.StageResult{}, nil, speculum.FileDigest{}, err
	}
	return stageRes, proofBytes, artDigest, nil
}

func validateReproducePin(pin ReproducePin, now time.Time) (string, string, error) {
	if strings.TrimSpace(pin.PolicyRef) == "" {
		return "", "", fmt.Errorf("%w: policy_ref is required", ErrInvalidConfig)
	}
	if containsDisallowedMailToken(pin.PolicyRef) {
		return "", "", fmt.Errorf("%w: policy_ref contains disallowed syntax", ErrCommandInMail)
	}
	method := firstNonEmptyString(strings.TrimSpace(pin.Method), strings.TrimSpace(pin.Policy.Method), reproduction.MethodByte)
	if err := reproduction.ValidateMethod(method); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if err := reproduction.ValidatePolicy(pin.Policy, now); err != nil {
		return "", "", fmt.Errorf("%w: %v", ErrPinMismatch, err)
	}
	if !pin.PolicyDeadline.IsZero() && !now.Before(pin.PolicyDeadline.UTC()) {
		return "", "", libposta.ErrExpired
	}
	b, err := json.Marshal(pin.Policy)
	if err != nil {
		return "", "", fmt.Errorf("posta reproduce: marshal policy: %w", err)
	}
	return sha256Hex(b), method, nil
}

func validateStudyPin(pin StudyPin) error {
	if pin.Study.Schema != ConcordiaStudySchema {
		return fmt.Errorf("%w: study schema must be %q", ErrInvalidConfig, ConcordiaStudySchema)
	}
	if err := validateSafeID(pin.Study.StudyID); err != nil {
		return fmt.Errorf("%w: study_id: %v", ErrInvalidConfig, err)
	}
	if strings.TrimSpace(pin.Study.MetricName) == "" || strings.TrimSpace(pin.Study.ValueColumn) == "" || pin.Study.MinLabs < 1 || pin.Study.MinSamplesPerLab < 1 {
		return fmt.Errorf("%w: incomplete study definition or thresholds", ErrInvalidConfig)
	}
	if pin.Keyring.Schema != ConcordiaKeyringSchema || len(pin.Keyring.Labs) == 0 {
		return fmt.Errorf("%w: valid concordia.keyring/v1 with pinned labs is required", ErrInvalidConfig)
	}
	seen := make(map[string]struct{}, len(pin.Keyring.Labs))
	for _, lab := range pin.Keyring.Labs {
		if strings.TrimSpace(lab.LabID) == "" || strings.TrimSpace(lab.KeyID) == "" {
			return fmt.Errorf("%w: keyring lab missing lab_id or key_id", ErrInvalidConfig)
		}
		if _, dup := seen[lab.LabID]; dup {
			return fmt.Errorf("%w: duplicate keyring lab %q", ErrInvalidConfig, lab.LabID)
		}
		seen[lab.LabID] = struct{}{}
		pubBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(lab.PublicKeyBase64))
		if err != nil || len(pubBytes) != ed25519.PublicKeySize {
			return fmt.Errorf("%w: keyring lab %q has invalid Ed25519 public key", ErrInvalidConfig, lab.LabID)
		}
	}
	if err := validateCanonicalSHA256(pin.StudyDefinitionDigest); err != nil {
		return fmt.Errorf("%w: study_definition_digest: %v", ErrInvalidConfig, err)
	}
	if strings.TrimSpace(pin.AggregationPolicyRef) == "" || containsDisallowedMailToken(pin.AggregationPolicyRef) || !isLowerHex64(pin.AggregationPolicySHA256) || pin.Round < 1 {
		return fmt.Errorf("%w: invalid aggregation policy pin or round", ErrInvalidConfig)
	}
	return nil
}

func validatePinnedSummary(raw []byte, pin StudyPin, expectedLabID string) (ConcordiaLabSummary, error) {
	summary, err := ValidateSignedSummaryBytes(raw)
	if err != nil {
		return ConcordiaLabSummary{}, err
	}
	if summary.StudyID != pin.Study.StudyID ||
		!digestEqual(summary.DefinitionDigest, pin.StudyDefinitionDigest) ||
		summary.DecimalPlaces != pin.Study.DecimalPlaces ||
		(expectedLabID != "" && summary.LabID != expectedLabID) {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: summary disagrees with study pin", ErrPinMismatch)
	}
	if summary.Count < pin.Study.MinSamplesPerLab {
		return ConcordiaLabSummary{}, fmt.Errorf("%w: lab %q sample count %d below minimum %d", ErrConcordiaQuorumNotMet, summary.LabID, summary.Count, pin.Study.MinSamplesPerLab)
	}
	for _, lab := range pin.Keyring.Labs {
		if lab.LabID == summary.LabID {
			if lab.KeyID != summary.KeyID {
				return ConcordiaLabSummary{}, fmt.Errorf("%w: lab %q key_id mismatch", ErrPinMismatch, summary.LabID)
			}
			return summary, nil
		}
	}
	return ConcordiaLabSummary{}, fmt.Errorf("%w: lab %q is not in pinned Concordia keyring", ErrPinMismatch, summary.LabID)
}

func reproduceInputDigestsHash(policySHA, sourceHex, recipeHex, ownerID, witnessID, method string, isRegression bool, suiteID string) string {
	kind := "reproduce"
	if isRegression {
		kind = "regression"
	}
	return sha256Domain("nectere/posta/speculum-inputs/v1", kind, policySHA, sourceHex, recipeHex, ownerID, witnessID, method, suiteID)
}

func rejectMailCommands(inv libposta.Invitation) error {
	if containsDisallowedMailToken(inv.WorkRef) {
		return fmt.Errorf("%w: work_ref %q", ErrCommandInMail, inv.WorkRef)
	}
	for _, s := range inv.Scope {
		if containsDisallowedMailToken(s) {
			return fmt.Errorf("%w: scope entry %q", ErrCommandInMail, s)
		}
	}
	for k, v := range inv.Constraints {
		if isForbiddenCommandKey(k) {
			return fmt.Errorf("%w: forbidden constraint key %q", ErrCommandInMail, k)
		}
		switch k {
		case "policy_ref", "method", "challenge_id", "aggregation_policy", "expected_method":
			if containsDisallowedMailToken(v) {
				return fmt.Errorf("%w: constraint %q value disallowed", ErrCommandInMail, k)
			}
		}
	}
	for k := range inv.ArtifactDigests {
		if isForbiddenCommandKey(k) || isForbiddenRawRowKey(k) {
			return fmt.Errorf("%w: forbidden artifact_digest key %q", ErrCommandInMail, k)
		}
	}
	return nil
}

func containsDisallowedMailToken(val string) bool {
	if val == "" {
		return false
	}
	if strings.Contains(val, "://") || strings.HasPrefix(val, "/") || strings.HasPrefix(val, "\\") ||
		strings.HasPrefix(val, "~") || strings.HasPrefix(val, "./") || strings.HasPrefix(val, "../") ||
		strings.HasPrefix(val, "-") || strings.Contains(val, "..") ||
		strings.ContainsAny(val, " \t\r\n\x00;|&$`<>(){}[]'\"\\*?!") {
		return true
	}
	lower := strings.ToLower(val)
	for _, prefix := range []string{"http:", "https:", "ssh:", "scp:", "sftp:", "file:", "ftp:", "data:", "javascript:", "sh:", "bash:"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return false
}

func isForbiddenCommandKey(k string) bool {
	lower := strings.ToLower(strings.TrimSpace(k))
	switch lower {
	case "command", "cmd", "exec", "execute", "executable", "script", "shell", "args", "argv",
		"fetch_url", "remote_path", "raw_inputs_url", "auto_execute", "auto_build", "auto_fetch", "binary":
		return true
	}
	return strings.Contains(lower, "command") || strings.Contains(lower, "script") || strings.Contains(lower, "shell")
}

func isForbiddenRawRowKey(k string) bool {
	lower := strings.ToLower(strings.TrimSpace(k))
	switch lower {
	case "rows", "raw_rows", "participant_rows", "csv", "tsv", "parquet",
		"dataset_bytes", "private_data", "samples", "records", "values", "raw_csv":
		return true
	}
	return strings.Contains(lower, "raw_row") || strings.Contains(lower, "participant_row") || strings.Contains(lower, "csv")
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func digestEqual(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }

func normalizeUTCNow(now time.Time) time.Time {
	if now.IsZero() {
		return time.Now().UTC()
	}
	return now.UTC()
}

func earliestNonZeroUTC(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b.UTC()
	case b.IsZero():
		return a.UTC()
	case a.UTC().Before(b.UTC()):
		return a.UTC()
	default:
		return b.UTC()
	}
}

func nonZeroTimeSlice(t time.Time) []time.Time {
	if t.IsZero() {
		return nil
	}
	return []time.Time{t.UTC()}
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func isLowerHex64(s string) bool {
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

func checkExternalConcordiaBin(raw string) (string, error) {
	bin := strings.TrimSpace(raw)
	if bin == "" {
		return "", ErrConcordiaVerifierUnavailable
	}
	if !filepath.IsAbs(bin) {
		return "", fmt.Errorf("%w: must be an absolute path", ErrConcordiaVerifierUnavailable)
	}
	resolved, err := filepath.EvalSymlinks(bin)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrConcordiaVerifierUnavailable, err)
	}
	st, err := os.Stat(resolved)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0o111 == 0 {
		return "", fmt.Errorf("%w: path is not an executable regular file", ErrConcordiaVerifierUnavailable)
	}
	return resolved, nil
}

type concordiaBoundedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *concordiaBoundedBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		return len(p), nil
	}
	rem := b.limit - b.buf.Len()
	if len(p) > rem {
		if rem > 0 {
			_, _ = b.buf.Write(p[:rem])
		}
		b.exceeded = true
		return len(p), nil
	}
	return b.buf.Write(p)
}

func runExternalConcordiaVerify(bin string, proof []byte, policySHA256 string) ([]byte, error) {
	payload, err := json.Marshal(struct {
		Action       string `json:"action"`
		PolicySHA256 string `json:"policy_sha256"`
		InputBase64  string `json:"input_base64"`
		SubmitReview bool   `json:"submit_review"`
	}{
		Action: "evaluate", PolicySHA256: policySHA256,
		InputBase64: base64.StdEncoding.EncodeToString(proof), SubmitReview: false,
	})
	if err != nil {
		return nil, fmt.Errorf("posta concordia: encode request: %w", err)
	}
	frame, err := json.Marshal(exthelper.IncomingMessage{ID: "verify", Type: "turn", Payload: payload})
	if err != nil {
		return nil, fmt.Errorf("posta concordia: encode frame: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), concordiaVerifyTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, bin, "--oneshot")
	cmd.Env = exthelper.SubprocessEnv(os.Environ())
	cmd.Stdin = bytes.NewReader(frame)
	stdout := &concordiaBoundedBuffer{limit: exthelper.MaxProtocolLineBytes}
	stderr := &concordiaBoundedBuffer{limit: 4096}
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	runErr := cmd.Run()
	if stdout.exceeded {
		return nil, fmt.Errorf("%w: external Concordia verifier response exceeded size limit", ErrReplyVerificationFailed)
	}
	var reply struct {
		OK    bool   `json:"ok"`
		Error string `json:"error,omitempty"`
		Data  struct {
			MethodDomain string `json:"method_domain"`
			Passed       bool   `json:"passed"`
			Dissent      bool   `json:"dissent"`
			PolicySHA256 string `json:"policy_sha256"`
			ProofSHA256  string `json:"proof_sha256"`
			ReportSHA256 string `json:"report_sha256"`
			ReportBase64 string `json:"report_base64"`
			Error        string `json:"error,omitempty"`
		} `json:"data"`
	}
	decErr := json.Unmarshal(bytes.TrimSpace(stdout.buf.Bytes()), &reply)
	if runErr != nil {
		if decErr == nil {
			if msg := firstNonEmptyString(strings.TrimSpace(reply.Data.Error), strings.TrimSpace(reply.Error)); msg != "" {
				return nil, classifyConcordiaVerifierError(msg)
			}
		}
		if errText := strings.TrimSpace(stderr.buf.String()); errText != "" {
			return nil, fmt.Errorf("%w: external Concordia verifier failed: %v (%s)", ErrReplyVerificationFailed, runErr, errText)
		}
		return nil, fmt.Errorf("%w: external Concordia verifier failed: %v", ErrReplyVerificationFailed, runErr)
	}
	if decErr != nil {
		return nil, fmt.Errorf("%w: invalid external Concordia verifier response: %v", ErrReplyVerificationFailed, decErr)
	}
	if !reply.OK || !reply.Data.Passed || reply.Data.Dissent {
		if msg := firstNonEmptyString(strings.TrimSpace(reply.Data.Error), strings.TrimSpace(reply.Error)); msg != "" {
			return nil, classifyConcordiaVerifierError(msg)
		}
		return nil, fmt.Errorf("%w: external Concordia verifier rejected proof", ErrReplyVerificationFailed)
	}
	if reply.Data.MethodDomain != ConcordiaMethodDomain {
		return nil, fmt.Errorf("%w: external verifier method_domain mismatch %q", ErrReplyVerificationFailed, reply.Data.MethodDomain)
	}
	if !digestEqual(reply.Data.PolicySHA256, policySHA256) {
		return nil, fmt.Errorf("%w: external verifier policy digest mismatch", ErrPinMismatch)
	}
	if !digestEqual(reply.Data.ProofSHA256, sha256Hex(proof)) {
		return nil, fmt.Errorf("%w: external verifier proof digest mismatch", ErrReplyVerificationFailed)
	}
	reportBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(reply.Data.ReportBase64))
	if err != nil || len(reportBytes) == 0 {
		return nil, fmt.Errorf("%w: external verifier returned invalid or empty report bytes", ErrReplyVerificationFailed)
	}
	if !isLowerHex64(reply.Data.ReportSHA256) || !digestEqual(sha256Hex(reportBytes), reply.Data.ReportSHA256) {
		return nil, fmt.Errorf("%w: external verifier report digest mismatch", ErrReplyVerificationFailed)
	}
	var hdr struct {
		Schema string `json:"schema"`
		Result struct {
			AggregationSHA256 string `json:"aggregation_sha256"`
		} `json:"result"`
	}
	dec := json.NewDecoder(bytes.NewReader(reportBytes))
	if err := dec.Decode(&hdr); err != nil {
		return nil, fmt.Errorf("%w: external verifier returned non-JSON report: %v", ErrReplyVerificationFailed, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, fmt.Errorf("%w: external verifier returned trailing JSON in report", ErrReplyVerificationFailed)
	}
	if hdr.Schema != ConcordiaReportSchema || !digestEqual(hdr.Result.AggregationSHA256, policySHA256) {
		return nil, fmt.Errorf("%w: external verifier report envelope mismatch", ErrReplyVerificationFailed)
	}
	return reportBytes, nil
}

func classifyConcordiaVerifierError(msg string) error {
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "threshold") || strings.Contains(lower, "quorum") || strings.Contains(lower, "too few") || strings.Contains(lower, "too small") {
		return fmt.Errorf("%w: %s", ErrConcordiaQuorumNotMet, msg)
	}
	if strings.Contains(lower, "policy") {
		return fmt.Errorf("%w: %s", ErrPinMismatch, msg)
	}
	return fmt.Errorf("%w: %s", ErrReplyVerificationFailed, msg)
}

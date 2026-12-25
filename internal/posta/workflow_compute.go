package posta

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	libposta "github.com/WillBeebe/posta"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/posta/policy"
)

const (
	// WorkflowKindPeerCardPairing identifies an explicit local pairing approval
	// continuation bound to a verified peer-card.v1 invitation.
	WorkflowKindPeerCardPairing = "peer_card_pairing"

	// WorkflowKindComputeLiveOffer identifies a live compute offer continuation
	// bound to a mutually reviewed compute.v1 proposal.
	WorkflowKindComputeLiveOffer = "compute_live_offer"

	// WorkflowKindComputeCounter identifies a counterproposal continuation bound
	// to a chained revision N+1 compute.v1 proposal.
	WorkflowKindComputeCounter = "compute_counter"
)

var (
	// ErrComputeWorkflowMismatch indicates an invitation profile does not match
	// the requested Stage 7 compute onboarding workflow.
	ErrComputeWorkflowMismatch = errors.New("posta compute: invitation profile does not match workflow")

	// ErrComputeProposalMismatch indicates a compute.v1 invitation does not
	// match the supplied ComputeProposal document or signature.
	ErrComputeProposalMismatch = errors.New("posta compute: compute.v1 metadata does not match proposal")

	// ErrComputeContactConflict indicates a PeerCard conflicts with an already
	// pinned compute identity or fingerprint on the Posta contact record.
	ErrComputeContactConflict = errors.New("posta compute: peer card conflicts with existing contact compute pin")

	// ErrComputeContinuationBound indicates a continuation is already bound to a
	// different external compute ledger request ID.
	ErrComputeContinuationBound = errors.New("posta compute: continuation already bound to external compute request")

	// ErrComputeOriginalIDMismatch indicates the supplied original_invitation_id
	// does not match the digest committed during consuming open.
	ErrComputeOriginalIDMismatch = errors.New("posta compute: original invitation_id does not match committed inbox digest")
)

// BuildPeerCardInvitation validates public PeerCard JSON bytes through
// exchange.ParsePeerCard and builds a peer-card.v1 Invitation carrying only
// the public digest, byte size, expected peer/operator, and intent-only flag.
func BuildPeerCardInvitation(meta libposta.InvitationMeta, cardBytes []byte, expectedOperator string, deadline time.Time) (libposta.Invitation, exchange.PeerCard, string, error) {
	card, err := exchange.ParsePeerCard(cardBytes)
	if err != nil {
		return libposta.Invitation{}, exchange.PeerCard{}, "", err
	}
	digest := exchange.PeerCardBytesDigest(cardBytes)
	fp, err := exchange.PeerCardFingerprint(card)
	if err != nil {
		return libposta.Invitation{}, exchange.PeerCard{}, "", err
	}
	inv, err := libposta.PeerCardProfile{
		ExpectedPeer:     card.Peer,
		ExpectedOperator: strings.TrimSpace(expectedOperator),
		CardDigest:       digest,
		CardSize:         int64(len(cardBytes)),
		IntentOnly:       true,
		Deadline:         deadline.UTC(),
	}.ToInvitation(meta)
	if err != nil {
		return libposta.Invitation{}, exchange.PeerCard{}, "", err
	}
	return inv, card, fp, nil
}

// EnqueuePeerCardRequest queues a peer-card.v1 invitation to an approved Posta contact.
type EnqueuePeerCardRequest struct {
	ContactID        string
	RouteID          string
	Meta             libposta.InvitationMeta
	CardBytes        []byte
	ExpectedOperator string
	TTL              time.Duration
	ExpiresAt        time.Time
	RequestID        string
}

// EnqueuePeerCardInvitation validates public card bytes and durably enqueues a
// sealed peer-card.v1 invitation to an already-approved Posta contact.
func (s *Service) EnqueuePeerCardInvitation(ctx context.Context, req EnqueuePeerCardRequest) (OutboxItem, string, error) {
	inv, _, fp, err := BuildPeerCardInvitation(req.Meta, req.CardBytes, req.ExpectedOperator, req.ExpiresAt)
	if err != nil {
		return OutboxItem{}, "", err
	}
	ob, err := s.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:  req.ContactID,
		RouteID:    req.RouteID,
		Invitation: inv,
		TTL:        req.TTL,
		ExpiresAt:  req.ExpiresAt,
		RequestID:  req.RequestID,
	})
	if err != nil {
		return OutboxItem{}, "", err
	}
	return ob, fp, nil
}

// PeerCardReviewInput configures read-only review of an admitted peer-card.v1 invitation.
type PeerCardReviewInput struct {
	EnvelopeID            string
	ActorIsHuman          bool
	ExpectedRevision      *int64
	RequestID             string
	CardBytes             []byte
	ExchangeConfigPath    string
	ExistingConfig        *exchange.Config
	ExistingComlinkPolicy *exchange.ComlinkPolicy
	ProposedReciprocity   *compute.ReciprocityPolicy
}

// PeerCardReviewResult returns the verified PeerCard, independent fingerprint,
// and structured diff preview without mutating config, policy, or contacts.
type PeerCardReviewResult struct {
	Open                    OpenResult                   `json:"open"`
	Profile                 *libposta.PeerCardProfile    `json:"profile"`
	Card                    exchange.PeerCard            `json:"card"`
	CardDigest              string                       `json:"card_digest"`
	CardFingerprint         string                       `json:"card_fingerprint"`
	Preview                 exchange.PeerCardDiffPreview `json:"preview"`
	Contact                 ContactRecord                `json:"contact"`
	ContactIdentityConflict bool                         `json:"contact_identity_conflict"`
}

// ReviewPeerCardInvitation opens a peer-card.v1 invitation (human-only), verifies
// the separately obtained approved card bytes against digest/size/peer via
// exchange.ParsePeerCard, and builds a read-only diff preview of identities,
// profiles, reciprocity, and permissions.
func (s *Service) ReviewPeerCardInvitation(ctx context.Context, in PeerCardReviewInput) (PeerCardReviewResult, error) {
	openRes, err := s.OpenInvitation(ctx, OpenRequest{
		EnvelopeID:       in.EnvelopeID,
		ActorIsHuman:     in.ActorIsHuman,
		ExpectedRevision: in.ExpectedRevision,
		RequestID:        in.RequestID,
	})
	if err != nil {
		return PeerCardReviewResult{}, err
	}
	if openRes.DecodedProfile == nil || openRes.DecodedProfile.Profile != libposta.ProfilePeerCard || openRes.DecodedProfile.PeerCard == nil {
		return PeerCardReviewResult{}, fmt.Errorf("%w: expected %s", ErrComputeWorkflowMismatch, libposta.ProfilePeerCard)
	}
	prof := openRes.DecodedProfile.PeerCard
	card, fp, err := exchange.VerifyPeerCardBytes(in.CardBytes, prof.CardDigest, prof.CardSize, prof.ExpectedPeer, prof.ExpectedOperator)
	if err != nil {
		return PeerCardReviewResult{}, err
	}

	var cfg exchange.Config
	if in.ExistingConfig != nil {
		cfg = *in.ExistingConfig
	} else if strings.TrimSpace(in.ExchangeConfigPath) != "" {
		loaded, lErr := exchange.Load(in.ExchangeConfigPath)
		if lErr != nil {
			return PeerCardReviewResult{}, lErr
		}
		cfg = loaded
	}

	preview, err := exchange.PreviewPeerCardPairing(cfg, in.ExistingComlinkPolicy, card, in.ProposedReciprocity, prof.ExpectedOperator)
	if err != nil {
		return PeerCardReviewResult{}, err
	}

	contact, err := s.GetContact(ctx, openRes.Item.SenderID)
	if err != nil {
		return PeerCardReviewResult{}, err
	}
	contactConflict := contactHasConflictingComputePin(contact, card, fp)
	if contactConflict {
		preview.CanApprove = false
		preview.Warnings = append(preview.Warnings, "contact already has a different pinned compute identity or peer card fingerprint")
	}

	return PeerCardReviewResult{
		Open:                    openRes,
		Profile:                 prof,
		Card:                    card,
		CardDigest:              prof.CardDigest,
		CardFingerprint:         fp,
		Preview:                 preview,
		Contact:                 contact,
		ContactIdentityConflict: contactConflict,
	}, nil
}

// PeerCardPairingCommitInput carries human pairing approval and independent
// fingerprint confirmation for a reviewed peer-card.v1 invitation.
type PeerCardPairingCommitInput struct {
	EnvelopeID         string
	ExpectedRevision   int64
	RequestID          string
	CardBytes          []byte
	Approval           exchange.PeerCardPairingApproval
	PolicyRevision     string
	SendReply          bool
	ReplyRouteID       string
	ReplyPolicyEnabled bool
}

// PeerCardPairingCommitResult reports the committed CAS decision, updated
// exchange pairing config, and updated local Posta contact binding.
type PeerCardPairingCommitResult struct {
	Decision DecisionResult                 `json:"decision"`
	Pairing  exchange.PeerCardPairingResult `json:"pairing"`
	Contact  ContactRecord                  `json:"contact"`
}

// ApprovePeerCardInvitation requires human approval and independent fingerprint
// verification before committing local pairing into provider.json and updating
// the Posta contact record. It never auto-enables a provider or loosens
// Comlink allow_unknown/incoming policy.
func (s *Service) ApprovePeerCardInvitation(ctx context.Context, in PeerCardPairingCommitInput) (PeerCardPairingCommitResult, error) {
	if !in.Approval.ActorIsHuman || !in.Approval.Approved {
		return PeerCardPairingCommitResult{}, ErrHumanActorRequired
	}
	if strings.TrimSpace(in.Approval.VerifiedMethod) == "" {
		return PeerCardPairingCommitResult{}, fmt.Errorf("%w: independent verification method is required", exchange.ErrHumanApprovalRequired)
	}
	if strings.TrimSpace(in.PolicyRevision) == "" {
		return PeerCardPairingCommitResult{}, fmt.Errorf("%w: policy_revision is required", ErrInvalidConfig)
	}

	// Re-open from sealed review copy so key trust, revocation, and freshness are re-verified.
	openRes, err := s.OpenInvitation(ctx, OpenRequest{
		EnvelopeID:   in.EnvelopeID,
		ActorIsHuman: true,
		RequestID:    in.RequestID + ":reopen",
	})
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}
	if openRes.DecodedProfile == nil || openRes.DecodedProfile.Profile != libposta.ProfilePeerCard || openRes.DecodedProfile.PeerCard == nil {
		return PeerCardPairingCommitResult{}, fmt.Errorf("%w: expected %s", ErrComputeWorkflowMismatch, libposta.ProfilePeerCard)
	}
	prof := openRes.DecodedProfile.PeerCard
	card, fp, err := exchange.VerifyPeerCardBytes(in.CardBytes, prof.CardDigest, prof.CardSize, prof.ExpectedPeer, prof.ExpectedOperator)
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}
	if subtle.ConstantTimeCompare([]byte(in.Approval.VerifiedFingerprint), []byte(fp)) != 1 {
		return PeerCardPairingCommitResult{}, exchange.ErrFingerprintMismatch
	}

	// Check local Posta contact pin conflict before mutating anything.
	contact, err := s.GetContact(ctx, openRes.Item.SenderID)
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}
	if contactHasConflictingComputePin(contact, card, fp) {
		return PeerCardPairingCommitResult{}, ErrComputeContactConflict
	}

	// Pre-flight exchange config/policy preview so conflicts fail closed before CAS decision.
	existingCfg, err := exchange.Load(in.Approval.ExpectedConfigPath)
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}
	var existingPol *exchange.ComlinkPolicy
	if strings.TrimSpace(in.Approval.ComlinkPolicyInPath) != "" {
		pol, pErr := exchange.LoadComlinkPolicyReadOnly(in.Approval.ComlinkPolicyInPath)
		if pErr != nil {
			return PeerCardPairingCommitResult{}, pErr
		}
		existingPol = &pol
	}
	preview, err := exchange.PreviewPeerCardPairing(existingCfg, existingPol, card, in.Approval.Reciprocity, prof.ExpectedOperator)
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}
	if preview.Permissions.PeerBlocked {
		return PeerCardPairingCommitResult{}, exchange.ErrPeerBlockedByPolicy
	}
	if !preview.CanApprove {
		return PeerCardPairingCommitResult{}, fmt.Errorf("%w: %s", exchange.ErrPairingConflict, strings.Join(preview.Identity.ConflictingFields, ", "))
	}

	inputHash := sha256Domain("nectere/posta/peer-card/v1", prof.CardDigest, fp, card.PartyID, card.Peer)
	var replyIntent *ReplyIntentInput
	if in.SendReply {
		replyIntent = &ReplyIntentInput{
			RouteID:            in.ReplyRouteID,
			Decision:           "accept",
			Summary:            "Peer card pairing intent accepted after independent fingerprint verification",
			ReplyExpiresAt:     openRes.Item.EffectiveExpiresAt,
			ReplyPolicyEnabled: in.ReplyPolicyEnabled,
			EnqueueImmediately: true,
		}
	}

	decRes, err := s.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       in.EnvelopeID,
		TargetState:      policy.DecisionAcceptedOffline,
		ExpectedRevision: in.ExpectedRevision,
		RequestID:        in.RequestID,
		ActorIsHuman:     true,
		OperationBinding: &OperationBinding{
			WorkflowKind:       WorkflowKindPeerCardPairing,
			InputDigestsHash:   inputHash,
			PolicyRevision:     in.PolicyRevision,
			ContinuationTarget: card.PartyID,
		},
		ReplyIntent: replyIntent,
	})
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}

	approval := in.Approval
	if approval.ExpectedOperator == "" {
		approval.ExpectedOperator = prof.ExpectedOperator
	}
	pairingRes, err := exchange.ApprovePeerCardPairing(card, approval)
	if err != nil {
		if decRes.Operation != nil {
			_, _ = s.UpdateContinuationState(ctx, decRes.Operation.OperationID, "", "failed", "")
		}
		return PeerCardPairingCommitResult{}, err
	}

	// Preserve existing Forum watermarks per bb-7: GetContact -> edit -> UpsertContact.
	freshContact, err := s.GetContact(ctx, openRes.Item.SenderID)
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}
	freshContact.PeerCardDigest = prof.CardDigest
	freshContact.PeerCardFingerprint = fp
	freshContact.ComputeIdentity = card.PartyID
	freshContact.ComlinkPeerID = card.Peer
	updatedContact, err := s.UpsertContact(ctx, freshContact)
	if err != nil {
		return PeerCardPairingCommitResult{}, err
	}

	if decRes.Operation != nil {
		op, uErr := s.UpdateContinuationState(ctx, decRes.Operation.OperationID, "", "completed", fp)
		if uErr == nil {
			decRes.Operation = &op
		}
	}

	return PeerCardPairingCommitResult{
		Decision: decRes,
		Pairing:  pairingRes,
		Contact:  updatedContact,
	}, nil
}

// DeclinePeerCardInvitation explicitly declines a peer-card.v1 invitation
// without mutating local compute config, Comlink policy, or contact pins.
func (s *Service) DeclinePeerCardInvitation(ctx context.Context, envelopeID string, expectedRevision int64, requestID string, actorIsHuman, sendReply bool, routeID string, replyPolicyEnabled bool) (DecisionResult, error) {
	var replyIntent *ReplyIntentInput
	if sendReply {
		replyIntent = &ReplyIntentInput{
			RouteID:            routeID,
			Decision:           "decline",
			Summary:            "Peer card pairing declined",
			ReplyPolicyEnabled: replyPolicyEnabled,
			EnqueueImmediately: true,
		}
	}
	return s.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       envelopeID,
		TargetState:      policy.DecisionDeclined,
		ExpectedRevision: expectedRevision,
		RequestID:        requestID,
		ActorIsHuman:     actorIsHuman,
		ReplyIntent:      replyIntent,
	})
}

// BuildComputeProposalInvitation encodes a signed ComputeProposalEnvelope into
// a validated Posta compute.v1 Invitation. ProposalDigest remains strictly
// separate from AttachmentFileDigest.
func BuildComputeProposalInvitation(meta libposta.InvitationMeta, env exchange.ComputeProposalEnvelope) (libposta.Invitation, error) {
	digest, err := exchange.ComputeProposalDigest(env.Proposal)
	if err != nil {
		return libposta.Invitation{}, err
	}
	if env.ProposalDigest != "" && subtle.ConstantTimeCompare([]byte(env.ProposalDigest), []byte(digest)) != 1 {
		return libposta.Invitation{}, fmt.Errorf("%w: proposal_digest mismatch", ErrComputeProposalMismatch)
	}
	p := env.Proposal
	currency := p.Currency
	if currency == "" {
		currency = "USD"
	}
	return libposta.ComputeProfile{
		ProposalDigest:         digest,
		Revision:               p.Revision,
		PreviousProposalDigest: p.PreviousProposalDigest,
		ComputeProfile:         p.Profile,
		ResourceCeiling:        formatProposalResources(p),
		CostCeiling:            fmt.Sprintf("%d %s", p.MaxCharge, currency),
		ValidFrom:              p.ValidFrom.UTC(),
		ValidUntil:             p.ValidUntil.UTC(),
		MaxDuration:            time.Duration(p.MaxDurationSeconds) * time.Second,
		WorkspaceScope:         p.WorkspaceScope,
		PermittedOutputs:       strings.Join(p.PermittedOutputs, ","),
		ProposalSigDigest:      env.SignatureDigest(),
		JobSpecDigest:          p.JobSpecDigest,
		AttachmentFileDigest:   p.AttachmentFileDigest,
	}.ToInvitation(meta)
}

// EnqueueComputeProposalRequest queues a bounded compute.v1 proposal or counterproposal.
type EnqueueComputeProposalRequest struct {
	ContactID           string
	RouteID             string
	Meta                libposta.InvitationMeta
	ProposalEnv         exchange.ComputeProposalEnvelope
	ExpectedSignerKey   *pactum.PublicKeyDoc
	TTL                 time.Duration
	ExpiresAt           time.Time
	AdditionalDeadlines []time.Time
	RequestID           string
}

// EnqueueComputeProposalInvitation validates and durably queues a compute.v1
// invitation without allocating or holding any Fabrica capacity.
func (s *Service) EnqueueComputeProposalInvitation(ctx context.Context, req EnqueueComputeProposalRequest) (OutboxItem, error) {
	if req.ExpectedSignerKey != nil {
		if err := exchange.VerifyComputeProposal(req.ProposalEnv, *req.ExpectedSignerKey); err != nil {
			return OutboxItem{}, err
		}
	}
	inv, err := BuildComputeProposalInvitation(req.Meta, req.ProposalEnv)
	if err != nil {
		return OutboxItem{}, err
	}
	deadlines := append([]time.Time(nil), req.AdditionalDeadlines...)
	deadlines = append(deadlines, req.ProposalEnv.Proposal.Deadline.UTC(), req.ProposalEnv.Proposal.ValidUntil.UTC())
	return s.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:           req.ContactID,
		RouteID:             req.RouteID,
		Invitation:          inv,
		TTL:                 req.TTL,
		ExpiresAt:           req.ExpiresAt,
		AdditionalDeadlines: deadlines,
		RequestID:           req.RequestID,
	})
}

// ComputeProposalReviewInput configures human review, Pactum policy checking,
// competing-revision detection, and zero-hold Fabrica simulation for compute.v1.
type ComputeProposalReviewInput struct {
	EnvelopeID        string
	ActorIsHuman      bool
	ExpectedRevision  *int64
	RequestID         string
	ProposalEnv       exchange.ComputeProposalEnvelope
	ExpectedSignerKey pactum.PublicKeyDoc
	PriorHistory      []exchange.ComputeProposal
	LocalPolicyLimits exchange.ComputePolicyLimits
	SimulateProvider  *exchange.LiveComputeProvider
	SimulateConfig    *exchange.Config
	SimulateStore     compute.Store
}

// ComputeProposalReviewResult reports verified proposal terms, tightest expiry,
// competing-revision conflicts, Pactum feasibility, and zero-hold Fabrica FitsNow.
type ComputeProposalReviewResult struct {
	Open                 OpenResult                        `json:"open"`
	Profile              *libposta.ComputeProfile          `json:"profile"`
	Proposal             exchange.ComputeProposal          `json:"proposal"`
	ProposalDigest       string                            `json:"proposal_digest"`
	EffectiveExpiry      time.Time                         `json:"effective_expiry"`
	CompetingRevision    bool                              `json:"competing_revision"`
	CompetingDigests     []string                          `json:"competing_digests,omitempty"`
	Pactum               exchange.PactumCheckResult        `json:"pactum"`
	Simulation           *exchange.FabricaSimulationResult `json:"simulation,omitempty"`
	RequiresManualReview bool                              `json:"requires_manual_review"`
}

// ReviewComputeProposalInvitation opens a compute.v1 invitation, verifies the
// signed ComputeProposalEnvelope against the pinned peer key and compute.v1
// bindings, detects competing revisions, runs Pactum policy checks, and runs a
// zero-hold local Fabrica simulation (FitsNow, HoldsCapacity=false).
func (s *Service) ReviewComputeProposalInvitation(ctx context.Context, in ComputeProposalReviewInput) (ComputeProposalReviewResult, error) {
	openRes, err := s.OpenInvitation(ctx, OpenRequest{
		EnvelopeID:       in.EnvelopeID,
		ActorIsHuman:     in.ActorIsHuman,
		ExpectedRevision: in.ExpectedRevision,
		RequestID:        in.RequestID,
	})
	if err != nil {
		return ComputeProposalReviewResult{}, err
	}
	if openRes.DecodedProfile == nil || openRes.DecodedProfile.Profile != libposta.ProfileCompute || openRes.DecodedProfile.Compute == nil {
		return ComputeProposalReviewResult{}, fmt.Errorf("%w: expected %s", ErrComputeWorkflowMismatch, libposta.ProfileCompute)
	}
	if err := exchange.VerifyComputeProposal(in.ProposalEnv, in.ExpectedSignerKey); err != nil {
		return ComputeProposalReviewResult{}, err
	}
	cp := openRes.DecodedProfile.Compute
	if err := verifyProposalMatchesComputeProfile(in.ProposalEnv, cp); err != nil {
		return ComputeProposalReviewResult{}, err
	}

	effExp, err := libposta.EffectiveExpiry(openRes.Opened.ExpiresAt, openRes.Opened.Invitation, in.ProposalEnv.Proposal.Deadline, in.ProposalEnv.Proposal.ValidUntil)
	if err != nil {
		return ComputeProposalReviewResult{}, err
	}

	competing, compDigests, compErr := exchange.DetectCompetingProposalRevision(in.PriorHistory, in.ProposalEnv.Proposal)
	if compErr != nil && !errors.Is(compErr, exchange.ErrCompetingProposalRevision) {
		return ComputeProposalReviewResult{}, compErr
	}

	pactumRes, err := exchange.EvaluateComputeProposalPactum(in.ProposalEnv.Proposal, in.LocalPolicyLimits)
	if err != nil {
		return ComputeProposalReviewResult{}, err
	}

	var simPtr *exchange.FabricaSimulationResult
	if in.SimulateProvider != nil {
		sim, sErr := in.SimulateProvider.SimulateProposal(ctx, in.ProposalEnv.Proposal)
		if sErr != nil {
			return ComputeProposalReviewResult{}, sErr
		}
		simPtr = &sim
	} else if in.SimulateConfig != nil {
		sim, sErr := exchange.SimulateComputeProposalOnStore(ctx, *in.SimulateConfig, in.SimulateStore, s.now(), in.ProposalEnv.Proposal)
		if sErr != nil {
			return ComputeProposalReviewResult{}, sErr
		}
		simPtr = &sim
	}

	requiresReview := competing || !pactumRes.Feasible || (simPtr != nil && !simPtr.FitsNow)
	return ComputeProposalReviewResult{
		Open:                 openRes,
		Profile:              cp,
		Proposal:             in.ProposalEnv.Proposal,
		ProposalDigest:       in.ProposalEnv.ProposalDigest,
		EffectiveExpiry:      effExp,
		CompetingRevision:    competing,
		CompetingDigests:     compDigests,
		Pactum:               pactumRes,
		Simulation:           simPtr,
		RequiresManualReview: requiresReview,
	}, nil
}

// ComputeCounterInput commits a CAS counter decision and queues a chained
// revision N+1 compute.v1 counterproposal without holding any Fabrica capacity.
type ComputeCounterInput struct {
	EnvelopeID         string
	ExpectedRevision   int64
	RequestID          string
	ActorIsHuman       bool
	PreviousProposal   exchange.ComputeProposal
	CounterProposal    exchange.ComputeProposal
	SignerKey          pactum.Keypair
	RouteID            string
	WorkRef            string
	Summary            string
	PolicyRevision     string
	ReplyPolicyEnabled bool
}

// ComputeCounterResult returns the CAS decision, signed counterproposal
// envelope, and queued outbound compute.v1 outbox item.
type ComputeCounterResult struct {
	Decision        DecisionResult                   `json:"decision"`
	CounterEnvelope exchange.ComputeProposalEnvelope `json:"counter_envelope"`
	CounterOutbox   OutboxItem                       `json:"counter_outbox"`
}

// CounterComputeProposal validates predecessor chaining and deadline bounds,
// signs the revision N+1 counterproposal, records CAS DecisionCountered, and
// queues the sealed compute.v1 counterproposal with zero held capacity.
func (s *Service) CounterComputeProposal(ctx context.Context, in ComputeCounterInput) (ComputeCounterResult, error) {
	if !in.ActorIsHuman {
		return ComputeCounterResult{}, ErrHumanActorRequired
	}
	item, err := s.GetInboxItem(ctx, in.EnvelopeID)
	if err != nil {
		return ComputeCounterResult{}, err
	}
	prevDigest, err := exchange.ComputeProposalDigest(in.PreviousProposal)
	if err != nil {
		return ComputeCounterResult{}, err
	}
	lockedDeadline := item.EffectiveExpiresAt
	if pd := in.PreviousProposal.EffectiveDeadline(); !pd.IsZero() && pd.Before(lockedDeadline) {
		lockedDeadline = pd
	}
	if err := exchange.ValidateProposalTransition(&in.PreviousProposal, in.CounterProposal, lockedDeadline); err != nil {
		return ComputeCounterResult{}, err
	}
	counterEnv, err := exchange.SignComputeProposal(in.CounterProposal, in.SignerKey)
	if err != nil {
		return ComputeCounterResult{}, err
	}

	policyRev := strings.TrimSpace(in.PolicyRevision)
	if policyRev == "" {
		policyRev = "compute-counter-v1"
	}
	decRes, err := s.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       in.EnvelopeID,
		TargetState:      policy.DecisionCountered,
		ExpectedRevision: in.ExpectedRevision,
		RequestID:        in.RequestID,
		ActorIsHuman:     true,
		OperationBinding: &OperationBinding{
			WorkflowKind:       WorkflowKindComputeCounter,
			InputDigestsHash:   sha256Domain("nectere/posta/compute-counter/v1", prevDigest, counterEnv.ProposalDigest),
			PolicyRevision:     policyRev,
			ContinuationTarget: in.CounterProposal.Provider,
		},
		ReplyIntent: &ReplyIntentInput{
			RouteID:                in.RouteID,
			Decision:               "counter",
			ProposalDigest:         counterEnv.ProposalDigest,
			PreviousProposalDigest: prevDigest,
			Summary:                "Compute counterproposal submitted",
			ReplyExpiresAt:         lockedDeadline,
			ReplyPolicyEnabled:     in.ReplyPolicyEnabled,
			EnqueueImmediately:     true,
		},
	})
	if err != nil {
		return ComputeCounterResult{}, err
	}

	workRef := strings.TrimSpace(in.WorkRef)
	if workRef == "" {
		workRef = "compute-counter-" + in.CounterProposal.NegotiationID
	}
	summary := strings.TrimSpace(in.Summary)
	if summary == "" {
		summary = fmt.Sprintf("Compute counterproposal rev %d for profile %s", in.CounterProposal.Revision, in.CounterProposal.Profile)
	}
	counterOutbox, err := s.EnqueueComputeProposalInvitation(ctx, EnqueueComputeProposalRequest{
		ContactID: item.SenderID,
		RouteID:   in.RouteID,
		Meta: libposta.InvitationMeta{
			WorkRef: workRef,
			Summary: summary,
		},
		ProposalEnv: counterEnv,
		ExpiresAt:   lockedDeadline,
		RequestID:   in.RequestID + ":counter-outbox",
	})
	if err != nil {
		if decRes.Operation != nil {
			_, _ = s.UpdateContinuationState(ctx, decRes.Operation.OperationID, "", "failed", "")
		}
		return ComputeCounterResult{}, err
	}
	if decRes.Operation != nil {
		if op, uErr := s.UpdateContinuationState(ctx, decRes.Operation.OperationID, "", "completed", counterOutbox.OutboxID); uErr == nil {
			decRes.Operation = &op
		}
	}
	return ComputeCounterResult{
		Decision:        decRes,
		CounterEnvelope: counterEnv,
		CounterOutbox:   counterOutbox,
	}, nil
}

// ComputeProvisionalAgreeInput records provisional agreement to proceed to a
// fresh live offer without reserving any Fabrica capacity or creating a grant.
type ComputeProvisionalAgreeInput struct {
	EnvelopeID         string
	ExpectedRevision   int64
	RequestID          string
	ActorIsHuman       bool
	Proposal           exchange.ComputeProposal
	PriorHistory       []exchange.ComputeProposal
	LocalPolicyLimits  *exchange.ComputePolicyLimits
	PolicyRevision     string
	SendReply          bool
	ReplyRouteID       string
	ReplyPolicyEnabled bool
}

// ProvisionallyAgreeComputeProposal commits CAS DecisionAcceptedLive with a
// continuation operation bound to the reviewed proposal digest and optional
// response.v1 ("provisional_agree"). It allocates ZERO Fabrica capacity and
// creates ZERO live grant.
func (s *Service) ProvisionallyAgreeComputeProposal(ctx context.Context, in ComputeProvisionalAgreeInput) (DecisionResult, error) {
	if !in.ActorIsHuman {
		return DecisionResult{}, ErrHumanActorRequired
	}
	if strings.TrimSpace(in.PolicyRevision) == "" {
		return DecisionResult{}, fmt.Errorf("%w: policy_revision is required", ErrInvalidConfig)
	}
	propDigest, err := exchange.ComputeProposalDigest(in.Proposal)
	if err != nil {
		return DecisionResult{}, err
	}
	if conflicting, _, cErr := exchange.DetectCompetingProposalRevision(in.PriorHistory, in.Proposal); conflicting || cErr != nil {
		return DecisionResult{}, cErr
	}
	if in.LocalPolicyLimits != nil {
		pactumRes, pErr := exchange.EvaluateComputeProposalPactum(in.Proposal, *in.LocalPolicyLimits)
		if pErr != nil {
			return DecisionResult{}, pErr
		}
		if !pactumRes.Feasible {
			return DecisionResult{}, exchange.ErrPactumInfeasible
		}
	}

	var replyIntent *ReplyIntentInput
	if in.SendReply {
		item, iErr := s.GetInboxItem(ctx, in.EnvelopeID)
		if iErr != nil {
			return DecisionResult{}, iErr
		}
		replyExp := in.Proposal.EffectiveDeadline()
		if replyExp.IsZero() || item.EffectiveExpiresAt.Before(replyExp) {
			replyExp = item.EffectiveExpiresAt
		}
		replyIntent = &ReplyIntentInput{
			RouteID:                in.ReplyRouteID,
			Decision:               "provisional_agree",
			ProposalDigest:         propDigest,
			PreviousProposalDigest: in.Proposal.PreviousProposalDigest,
			Summary:                "Provisional agreement on compute terms; fresh live offer required",
			ReplyExpiresAt:         replyExp,
			ReplyPolicyEnabled:     in.ReplyPolicyEnabled,
			EnqueueImmediately:     true,
		}
	}

	return s.DecideInvitation(ctx, DecisionRequest{
		EnvelopeID:       in.EnvelopeID,
		TargetState:      policy.DecisionAcceptedLive,
		ExpectedRevision: in.ExpectedRevision,
		RequestID:        in.RequestID,
		ActorIsHuman:     true,
		OperationBinding: &OperationBinding{
			WorkflowKind:       WorkflowKindComputeLiveOffer,
			InputDigestsHash:   propDigest,
			PolicyRevision:     in.PolicyRevision,
			ContinuationTarget: in.Proposal.Provider,
		},
		ReplyIntent: replyIntent,
	})
}

// ComputeLiveContinuationInput executes Stage 7 live continuation after both
// endpoints return online: revalidates Posta trust/continuation, verifies a
// fresh call+nonce-bound live offer against the last mutually reviewed
// proposal, and reserves via Fabrica only after bilateral consent and lease.
type ComputeLiveContinuationInput struct {
	OperationID           string
	PolicyRevision        string
	ReviewedProposal      exchange.ComputeProposal
	OfferedWorkspaceScope string
	CallID                string
	Nonce                 string
	Offer                 *exchange.LiveOffer
	OfferFetcher          func(ctx context.Context, callID, nonce string) (exchange.LiveOffer, error)
	OwnerPartyKey         pactum.Keypair
	OwnerDaemonPub        nex.Public
	ProviderDaemonPub     nex.Public
	ProviderPins          exchange.Pins
	Provider              *exchange.LiveComputeProvider
	RequesterConsent      bool
	ProviderConsent       bool
	AutoStart             bool
	// testFaultHook is an internal test-only fault injection seam for testing
	// interruption on each side of the Fabrica reservation visibility point.
	testFaultHook func(stage string) error
}

// ComputeLiveContinuationResult reports the bound continuation, verified live
// offer, term comparison proof, and authoritative provider Decision.
type ComputeLiveContinuationResult struct {
	Operation           ContinuationOperation     `json:"operation"`
	OfferJob            compute.Job               `json:"offer_job"`
	Comparison          exchange.OfferComparison  `json:"comparison"`
	Decision            compute.Decision          `json:"decision"`
	Receipt             *compute.BilateralReceipt `json:"receipt,omitempty"`
	ReusedExistingGrant bool                      `json:"reused_existing_grant"`
}

// ContinueComputeLiveOffer revalidates the approved Posta continuation, checks
// a fresh call+nonce-bound live offer against ReviewedProposal (forcing
// re-review on any change), records write-ahead intent in Posta before Fabrica
// reservation, and reserves through Fabrica only after bilateral approval.
func (s *Service) ContinueComputeLiveOffer(ctx context.Context, in ComputeLiveContinuationInput) (ComputeLiveContinuationResult, error) {
	if !in.RequesterConsent || !in.ProviderConsent {
		return ComputeLiveContinuationResult{}, exchange.ErrReservationConsentRequired
	}
	if in.Provider == nil {
		return ComputeLiveContinuationResult{}, fmt.Errorf("%w: live compute provider is required", ErrInvalidConfig)
	}
	propDigest, err := exchange.ComputeProposalDigest(in.ReviewedProposal)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}

	op, err := s.RevalidateContinuation(ctx, in.OperationID, in.PolicyRevision, propDigest)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}
	if op.WorkflowKind != WorkflowKindComputeLiveOffer {
		return ComputeLiveContinuationResult{}, fmt.Errorf("%w: unexpected workflow %q", ErrComputeWorkflowMismatch, op.WorkflowKind)
	}

	// If this continuation already recorded an external compute request ID, check
	// the owner compute ledger first so an interrupted attempt never creates a second grant.
	if op.ExternalLedgerRef != "" {
		existing, sErr := in.Provider.Status(ctx, op.ExternalLedgerRef)
		if sErr == nil {
			if existing.State == compute.Granted || existing.State == compute.Running || existing.State == compute.Released {
				nextState := "running"
				if existing.State == compute.Released {
					if existing.Reason == "" {
						nextState = "completed"
					} else {
						nextState = "failed"
					}
				}
				if updated, uErr := s.UpdateContinuationState(ctx, op.OperationID, "", nextState, op.ExternalLedgerRef); uErr == nil {
					op = updated
				}
				return ComputeLiveContinuationResult{
					Operation:           op,
					OfferJob:            existing.Request.Job,
					Decision:            existing,
					ReusedExistingGrant: true,
				}, nil
			}
			if existing.State == compute.Denied {
				if updated, uErr := s.UpdateContinuationState(ctx, op.OperationID, "", "failed", op.ExternalLedgerRef); uErr == nil {
					op = updated
				}
				return ComputeLiveContinuationResult{Operation: op, Decision: existing}, exchange.ErrSlotUnavailable
			}
		} else if !errors.Is(sErr, compute.ErrNotFound) {
			return ComputeLiveContinuationResult{}, sErr
		}
		if op.State != "pending" {
			return ComputeLiveContinuationResult{}, fmt.Errorf("%w: reconcile %q before retrying", ErrComputeContinuationBound, op.ExternalLedgerRef)
		}
	}

	nonce := strings.TrimSpace(in.Nonce)
	if nonce == "" {
		nonce, err = exchange.NewOfferNonce()
		if err != nil {
			return ComputeLiveContinuationResult{}, err
		}
	}
	var offer exchange.LiveOffer
	switch {
	case in.OfferFetcher != nil:
		offer, err = in.OfferFetcher(ctx, in.CallID, nonce)
		if err != nil {
			return ComputeLiveContinuationResult{}, err
		}
	case in.Offer != nil:
		offer = *in.Offer
	default:
		return ComputeLiveContinuationResult{}, fmt.Errorf("%w: live offer or OfferFetcher is required", ErrInvalidConfig)
	}

	now := s.now()
	offerJob, err := exchange.VerifyLiveOffer(offer, in.CallID, nonce, in.ReviewedProposal.Owner, in.ReviewedProposal.Provider, in.ProviderPins.Grant, now)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}
	offeredScope := in.OfferedWorkspaceScope
	if offeredScope == "" {
		offeredScope = in.ReviewedProposal.WorkspaceScope
	}
	comp, err := exchange.CompareOfferToProposalWithScope(in.ReviewedProposal, offerJob, offeredScope, now)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}
	if !comp.Matches {
		return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp}, fmt.Errorf("%w", exchange.ErrOfferTermsChanged)
	}

	provApproval, existingDec, err := in.Provider.ApproveOffer(ctx, offerJob)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}
	if existingDec != nil {
		return ComputeLiveContinuationResult{
			Operation:           op,
			OfferJob:            offerJob,
			Comparison:          comp,
			Decision:            *existingDec,
			ReusedExistingGrant: true,
		}, nil
	}

	pins := map[string]string{
		in.OwnerPartyKey.PartyID:      in.OwnerPartyKey.PublicKey,
		in.ProviderPins.Party.PartyID: in.ProviderPins.Party.PublicKey,
	}
	req, spec, err := exchange.BuildLiveComputeRequest(offerJob, in.OwnerPartyKey, provApproval, pins, in.OwnerDaemonPub, in.ProviderDaemonPub)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}

	// Visibility invariant: persist write-ahead uncertain state with the stable
	// external request ID BEFORE invoking Fabrica reservation, so crashes on
	// either side reconcile deterministically against the provider ledger.
	op, err = s.UpdateContinuationState(ctx, op.OperationID, "pending", "uncertain", offerJob.Request.RequestID)
	if err != nil {
		return ComputeLiveContinuationResult{}, err
	}
	if in.testFaultHook != nil {
		if fErr := in.testFaultHook("after_write_ahead_before_reserve"); fErr != nil {
			return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp}, fErr
		}
	}

	reserveRes, err := in.Provider.ReserveWithLease(ctx, exchange.LiveReserveInput{
		CallID:                in.CallID,
		Nonce:                 nonce,
		Offer:                 offer,
		ReviewedProposal:      in.ReviewedProposal,
		OfferedWorkspaceScope: offeredScope,
		Request:               req,
		ProtocolSpec:          spec,
		OwnerDaemonID:         in.OwnerDaemonPub.ID(),
		ProviderDaemonID:      in.ProviderDaemonPub.ID(),
		RequesterConsent:      in.RequesterConsent,
		ProviderConsent:       in.ProviderConsent,
	})
	if err != nil {
		return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp}, err
	}
	if in.testFaultHook != nil {
		if fErr := in.testFaultHook("after_reserve_before_posta_commit"); fErr != nil {
			return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp, Decision: reserveRes.Decision}, fErr
		}
	}

	dec := reserveRes.Decision
	if dec.State == compute.Denied {
		if updated, uErr := s.UpdateContinuationState(ctx, op.OperationID, "", "failed", offerJob.Request.RequestID); uErr == nil {
			op = updated
		}
		return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp, Decision: dec}, exchange.ErrSlotUnavailable
	}

	if in.AutoStart && dec.State == compute.Granted {
		startedDec, startErr := in.Provider.StartGranted(ctx, offerJob.Request.RequestID, dec.Fence)
		if startErr != nil {
			return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp, Decision: dec}, startErr
		}
		dec = startedDec
	}

	nextState := "running"
	if dec.State == compute.Released {
		if dec.Reason == "" {
			nextState = "completed"
		} else {
			nextState = "failed"
		}
	}
	op, err = s.UpdateContinuationState(ctx, op.OperationID, "", nextState, offerJob.Request.RequestID)
	if err != nil {
		return ComputeLiveContinuationResult{Operation: op, OfferJob: offerJob, Comparison: comp, Decision: dec}, err
	}

	return ComputeLiveContinuationResult{
		Operation:           op,
		OfferJob:            offerJob,
		Comparison:          comp,
		Decision:            dec,
		Receipt:             reserveRes.Receipt,
		ReusedExistingGrant: reserveRes.IdempotentReplay,
	}, nil
}

// ComputeReconcileResult reports the reconciled state between a Posta
// continuation operation and the authoritative provider compute ledger.
type ComputeReconcileResult struct {
	Operation ContinuationOperation                 `json:"operation"`
	Outcome   string                                `json:"outcome"`
	Decision  *compute.Decision                     `json:"decision,omitempty"`
	Receipt   *compute.BilateralReceipt             `json:"receipt,omitempty"`
	Evidence  *exchange.ComputeEvidenceVerification `json:"evidence,omitempty"`
}

// ReconcileComputeContinuation reconciles an interrupted, uncertain, or active
// compute continuation against the provider's compute ledger and Fabrica slots,
// never blindly retrying an uncertain side effect.
func (s *Service) ReconcileComputeContinuation(ctx context.Context, operationID string, provider *exchange.LiveComputeProvider, builderPin nex.Public) (ComputeReconcileResult, error) {
	if provider == nil {
		return ComputeReconcileResult{}, fmt.Errorf("%w: provider is required", ErrInvalidConfig)
	}
	op, err := s.GetContinuation(ctx, operationID)
	if err != nil {
		return ComputeReconcileResult{}, err
	}
	if err := provider.ReconcileInterrupted(ctx); err != nil {
		return ComputeReconcileResult{}, err
	}
	if op.ExternalLedgerRef == "" {
		return ComputeReconcileResult{Operation: op, Outcome: "unstarted_pending"}, nil
	}

	dec, err := provider.Status(ctx, op.ExternalLedgerRef)
	if errors.Is(err, compute.ErrNotFound) {
		nextState := "pending"
		if !s.now().Before(op.ExpiresAt) {
			nextState = "failed"
		}
		if op.State == "uncertain" || op.State == "running" {
			updated, uErr := s.UpdateContinuationState(ctx, op.OperationID, "", nextState, op.ExternalLedgerRef)
			if uErr != nil {
				return ComputeReconcileResult{}, uErr
			}
			op = updated
		}
		return ComputeReconcileResult{Operation: op, Outcome: "not_found_no_grant"}, nil
	}
	if err != nil {
		return ComputeReconcileResult{}, err
	}

	switch dec.State {
	case compute.Denied:
		op, err = s.UpdateContinuationState(ctx, op.OperationID, "", "failed", op.ExternalLedgerRef)
		if err != nil {
			return ComputeReconcileResult{}, err
		}
		return ComputeReconcileResult{Operation: op, Outcome: "denied", Decision: &dec}, nil
	case compute.Granted:
		if op.State == "uncertain" || op.State == "pending" {
			op, err = s.UpdateContinuationState(ctx, op.OperationID, "", "running", op.ExternalLedgerRef)
			if err != nil {
				return ComputeReconcileResult{}, err
			}
		}
		return ComputeReconcileResult{Operation: op, Outcome: "granted_active", Decision: &dec}, nil
	case compute.Running:
		if op.State != "running" {
			op, err = s.UpdateContinuationState(ctx, op.OperationID, "", "running", op.ExternalLedgerRef)
			if err != nil {
				return ComputeReconcileResult{}, err
			}
		}
		return ComputeReconcileResult{Operation: op, Outcome: "running_active", Decision: &dec}, nil
	case compute.Released:
		relDec, receipt, relErr := provider.ReleaseSlotOnce(ctx, op.ExternalLedgerRef)
		if relErr == nil {
			dec = relDec
		}
		if dec.Reason == "" {
			ev, evErr := exchange.VerifyComputeResultEvidence(dec.Request.Job, dec, builderPin)
			if evErr != nil {
				op, _ = s.UpdateContinuationState(ctx, op.OperationID, "", "failed", op.ExternalLedgerRef)
				return ComputeReconcileResult{Operation: op, Outcome: "invalid_evidence", Decision: &dec, Receipt: receipt}, evErr
			}
			op, err = s.UpdateContinuationState(ctx, op.OperationID, "", "completed", op.ExternalLedgerRef)
			if err != nil {
				return ComputeReconcileResult{}, err
			}
			return ComputeReconcileResult{
				Operation: op,
				Outcome:   "completed_verified",
				Decision:  &dec,
				Receipt:   receipt,
				Evidence:  &ev,
			}, nil
		}
		op, err = s.UpdateContinuationState(ctx, op.OperationID, "", "failed", op.ExternalLedgerRef)
		if err != nil {
			return ComputeReconcileResult{}, err
		}
		return ComputeReconcileResult{
			Operation: op,
			Outcome:   "released_" + dec.Reason,
			Decision:  &dec,
			Receipt:   receipt,
		}, nil
	default:
		return ComputeReconcileResult{Operation: op, Outcome: "unknown", Decision: &dec}, nil
	}
}

// ReleaseComputeContinuation releases the provider's Fabrica slot and
// reciprocity escrow exactly once and updates the Posta continuation state.
func (s *Service) ReleaseComputeContinuation(ctx context.Context, operationID string, provider *exchange.LiveComputeProvider) (compute.Decision, *compute.BilateralReceipt, ContinuationOperation, error) {
	if provider == nil {
		return compute.Decision{}, nil, ContinuationOperation{}, fmt.Errorf("%w: provider is required", ErrInvalidConfig)
	}
	op, err := s.GetContinuation(ctx, operationID)
	if err != nil {
		return compute.Decision{}, nil, ContinuationOperation{}, err
	}
	if op.ExternalLedgerRef == "" {
		updated, uErr := s.UpdateContinuationState(ctx, op.OperationID, "", "cancelled", "")
		return compute.Decision{}, nil, updated, uErr
	}
	dec, receipt, err := provider.ReleaseSlotOnce(ctx, op.ExternalLedgerRef)
	if err != nil {
		return compute.Decision{}, nil, op, err
	}
	nextState := "cancelled"
	if dec.State == compute.Released && dec.Reason == "" {
		nextState = "completed"
	} else if op.State == "completed" || op.State == "failed" {
		nextState = op.State
	}
	updated, err := s.UpdateContinuationState(ctx, op.OperationID, "", nextState, op.ExternalLedgerRef)
	if err != nil {
		return dec, receipt, op, err
	}
	return dec, receipt, updated, nil
}

// ComputeEvidenceReplyInput queues a signed response.v1 reply referencing
// verified compute evidence without ever extending the original expiry.
type ComputeEvidenceReplyInput struct {
	InboxEnvelopeID      string
	OriginalInvitationID string
	RouteID              string
	Decision             compute.Decision
	BuilderPin           nex.Public
	ReplyPolicyEnabled   bool
	ActorIsHuman         bool
	RequestID            string
	OperationID          string
}

// EnqueueComputeEvidenceReply verifies Decision.Result via normal compute
// evidence checks, confirms OriginalInvitationID against the inbox digest, and
// queues a signed response.v1 reply bound to the verified evidence digest.
func (s *Service) EnqueueComputeEvidenceReply(ctx context.Context, in ComputeEvidenceReplyInput) (OutboxItem, exchange.ComputeEvidenceVerification, error) {
	if err := s.ensureOpen(); err != nil {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, err
	}
	if !in.ActorIsHuman {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, ErrHumanActorRequired
	}
	item, err := s.GetInboxItem(ctx, in.InboxEnvelopeID)
	if err != nil {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, err
	}
	var storedInvDigest string
	if err := s.db.QueryRowContext(ctx, `SELECT invitation_id_digest FROM inbox_items WHERE envelope_id = ?`, in.InboxEnvelopeID).Scan(&storedInvDigest); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return OutboxItem{}, exchange.ComputeEvidenceVerification{}, ErrNotFound
		}
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, err
	}
	wantDigest := sha256Domain("nectere/posta/inv-id/v1", in.OriginalInvitationID)
	if storedInvDigest == "" || subtle.ConstantTimeCompare([]byte(wantDigest), []byte(storedInvDigest)) != 1 {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, ErrComputeOriginalIDMismatch
	}

	ev, err := exchange.VerifyComputeResultEvidence(in.Decision.Request.Job, in.Decision, in.BuilderPin)
	if err != nil {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, err
	}

	respInv, err := libposta.ResponseProfile{
		OriginalEnvelopeDigest: item.EnvelopeDigest,
		OriginalInvitationID:   in.OriginalInvitationID,
		Revision:               int(item.Revision) + 1,
		Decision:               "verified",
		OriginalProfile:        libposta.ProfileCompute,
		EvidenceDigest:         ev.EvidenceDigest,
		Expiry:                 item.EffectiveExpiresAt,
	}.ToInvitation(libposta.InvitationMeta{
		WorkRef: "compute-result-" + item.EnvelopeID,
		Summary: "Compute job completed and verified against local pins",
	})
	if err != nil {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, err
	}

	ob, err := s.EnqueueOutbox(ctx, EnqueueRequest{
		ContactID:          item.SenderID,
		RouteID:            in.RouteID,
		Invitation:         respInv,
		ExpiresAt:          item.EffectiveExpiresAt,
		ParentEnvelopeID:   item.EnvelopeID,
		ParentExpiresAt:    item.EffectiveExpiresAt,
		OriginalProfile:    libposta.ProfileCompute,
		ReplyPolicyEnabled: in.ReplyPolicyEnabled,
		OperatorApproved:   true,
		IsAutoTriggered:    false,
		RequestID:          in.RequestID,
		OperationID:        in.OperationID,
	})
	if err != nil {
		return OutboxItem{}, exchange.ComputeEvidenceVerification{}, err
	}
	return ob, ev, nil
}

func contactHasConflictingComputePin(c ContactRecord, card exchange.PeerCard, fp string) bool {
	if c.PeerCardFingerprint != "" && subtle.ConstantTimeCompare([]byte(c.PeerCardFingerprint), []byte(fp)) != 1 {
		return true
	}
	if c.ComputeIdentity != "" && c.ComputeIdentity != card.PartyID {
		return true
	}
	if c.ComlinkPeerID != "" && c.ComlinkPeerID != card.Peer {
		return true
	}
	return false
}

func formatProposalResources(p exchange.ComputeProposal) string {
	base := fmt.Sprintf("cpu=%dm,mem=%dMiB", p.CPUMilli, p.MemoryMiB)
	if len(p.Accelerators) == 0 {
		return base
	}
	parts := make([]string, len(p.Accelerators))
	for i, a := range p.Accelerators {
		parts[i] = fmt.Sprintf("%s*%d", a.Model, a.Count)
	}
	return base + ",accel=" + strings.Join(parts, "+")
}

func verifyProposalMatchesComputeProfile(env exchange.ComputeProposalEnvelope, cp *libposta.ComputeProfile) error {
	p := env.Proposal
	if subtle.ConstantTimeCompare([]byte(env.ProposalDigest), []byte(cp.ProposalDigest)) != 1 {
		return fmt.Errorf("%w: proposal_digest mismatch", ErrComputeProposalMismatch)
	}
	if p.Revision != cp.Revision || p.PreviousProposalDigest != cp.PreviousProposalDigest || p.Profile != cp.ComputeProfile {
		return fmt.Errorf("%w: revision, predecessor, or compute_profile mismatch", ErrComputeProposalMismatch)
	}
	if !p.ValidFrom.UTC().Equal(cp.ValidFrom.UTC()) || !p.ValidUntil.UTC().Equal(cp.ValidUntil.UTC()) {
		return fmt.Errorf("%w: validity window mismatch", ErrComputeProposalMismatch)
	}
	if cp.MaxDuration > 0 && time.Duration(p.MaxDurationSeconds)*time.Second != cp.MaxDuration {
		return fmt.Errorf("%w: max_duration mismatch", ErrComputeProposalMismatch)
	}
	if cp.WorkspaceScope != "" && p.WorkspaceScope != cp.WorkspaceScope {
		return fmt.Errorf("%w: workspace_scope mismatch", ErrComputeProposalMismatch)
	}
	if cp.PermittedOutputs != "" && strings.Join(p.PermittedOutputs, ",") != cp.PermittedOutputs {
		return fmt.Errorf("%w: permitted_outputs mismatch", ErrComputeProposalMismatch)
	}
	if cp.ProposalSigDigest != "" && subtle.ConstantTimeCompare([]byte(env.SignatureDigest()), []byte(cp.ProposalSigDigest)) != 1 {
		return fmt.Errorf("%w: proposal_sig digest mismatch", ErrComputeProposalMismatch)
	}
	if cp.JobSpecDigest != "" && subtle.ConstantTimeCompare([]byte(p.JobSpecDigest), []byte(cp.JobSpecDigest)) != 1 {
		return fmt.Errorf("%w: job_spec digest mismatch", ErrComputeProposalMismatch)
	}
	if cp.AttachmentFileDigest != "" && subtle.ConstantTimeCompare([]byte(p.AttachmentFileDigest), []byte(cp.AttachmentFileDigest)) != 1 {
		return fmt.Errorf("%w: attachment_file digest mismatch", ErrComputeProposalMismatch)
	}
	return nil
}

package exchange

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
	"github.com/WillBeebe/nexum/v3/session"
)

const (
	// ComputeProposalSchema identifies bounded asynchronous compute proposals
	// exchanged over Posta before a fresh live offer.
	ComputeProposalSchema = "nectere-compute/proposal/v1"

	peerCardFingerprintDomain    = "nectere-compute/peer-card-fingerprint/v1\x00"
	computeProposalDigestDomain  = "nectere-compute/proposal-digest/v1\x00"
	computeProposalSignDomain    = "nectere-compute/proposal-sig/v1\x00"
	computeProposalCapPrefix     = "nectere.compute.profile/"
	defaultComputeProposalRegion = "paired-hosts"
	defaultComputeProposalMode   = "repro_check"
	defaultComputeCurrency       = "USD"

	maxProposalIdentifierLen = 128
	maxProposalOutputs       = 32
	maxProposalAccelerators  = 16
	maxProposalCPUMilli      = int64(1) << 40
	maxProposalMemoryMiB     = int64(1) << 40
	maxProposalDurationSec   = int64(7 * 24 * 3600)
	maxProposalCharge        = int64(1) << 53
)

var (
	ErrPeerCardDigestMismatch     = errors.New("exchange: peer card byte digest mismatch")
	ErrPeerCardSizeMismatch       = errors.New("exchange: peer card byte size mismatch")
	ErrPeerCardPeerMismatch       = errors.New("exchange: peer card identity does not match expected peer")
	ErrPeerCardOperatorMismatch   = errors.New("exchange: peer bundle operator does not match expected operator")
	ErrFingerprintMismatch        = errors.New("exchange: independent peer card fingerprint mismatch")
	ErrHumanApprovalRequired      = errors.New("exchange: explicit human operator approval required")
	ErrPairingConflict            = errors.New("exchange: peer card conflicts with existing local identity or peer")
	ErrPeerBlockedByPolicy        = errors.New("exchange: peer is blocked by local Comlink policy")
	ErrInvalidComputeProposal     = errors.New("exchange: invalid compute proposal")
	ErrProposalChainBroken        = errors.New("exchange: compute proposal revision chain broken")
	ErrCompetingProposalRevision  = errors.New("exchange: competing compute proposal revisions require review")
	ErrPactumInfeasible           = errors.New("exchange: compute proposal infeasible under Pactum policy")
	ErrProviderDisabled           = errors.New("exchange: compute provider is disabled")
	ErrOfferVerificationFailed    = errors.New("exchange: live compute offer verification failed")
	ErrOfferExpired               = errors.New("exchange: live compute offer expired")
	ErrOfferTermsChanged          = errors.New("exchange: live compute offer terms differ from reviewed proposal; re-review required")
	ErrReservationConsentRequired = errors.New("exchange: explicit live consent required before Fabrica reservation")
	ErrSlotUnavailable            = errors.New("exchange: compute slot unavailable")
)

// PeerCardBytesDigest computes canonical sha256:<hex> over raw card JSON bytes.
func PeerCardBytesDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// PeerCardFingerprint computes a domain-separated sha256:<hex> fingerprint over
// a PeerCard's public identity and cryptographic pins for out-of-band verification.
func PeerCardFingerprint(card PeerCard) (string, error) {
	if err := card.Validate(); err != nil {
		return "", err
	}
	payload, err := json.Marshal(struct {
		Schema   string `json:"schema"`
		PartyID  string `json:"party_id"`
		Peer     string `json:"peer"`
		DaemonID string `json:"daemon_id"`
		PartyKey string `json:"party_public_key"`
		GrantHex string `json:"grant_public_hex"`
		Builder  string `json:"builder_id"`
	}{
		Schema: card.Schema, PartyID: card.PartyID, Peer: card.Peer, DaemonID: card.DaemonID,
		PartyKey: card.Pins.Party.PublicKey, GrantHex: hex.EncodeToString(card.Pins.Grant), Builder: card.Pins.Builder.ID(),
	})
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(peerCardFingerprintDomain))
	h.Write(payload)
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

// VerifyPeerCardBytes enforces size bounds and constant-time SHA-256 digest
// verification on separately obtained card bytes, parses them via ParsePeerCard,
// checks expectedPeer, and returns the validated PeerCard plus its fingerprint.
func VerifyPeerCardBytes(raw []byte, expectedDigest string, expectedSize int64, expectedPeer, expectedOperator string) (PeerCard, string, error) {
	_ = expectedOperator
	if len(raw) == 0 || len(raw) > maxPeerDocumentBytes {
		return PeerCard{}, "", fmt.Errorf("%w: size %d outside 1..%d", ErrPeerCardSizeMismatch, len(raw), maxPeerDocumentBytes)
	}
	if expectedSize > 0 && int64(len(raw)) != expectedSize {
		return PeerCard{}, "", fmt.Errorf("%w: got %d bytes, expected %d", ErrPeerCardSizeMismatch, len(raw), expectedSize)
	}
	if err := validateCanonicalDigest(expectedDigest); err != nil {
		return PeerCard{}, "", fmt.Errorf("%w: %v", ErrPeerCardDigestMismatch, err)
	}
	actualDigest := PeerCardBytesDigest(raw)
	if subtle.ConstantTimeCompare([]byte(actualDigest), []byte(expectedDigest)) != 1 {
		return PeerCard{}, "", fmt.Errorf("%w: got %s, expected %s", ErrPeerCardDigestMismatch, actualDigest, expectedDigest)
	}
	card, err := ParsePeerCard(raw)
	if err != nil {
		return PeerCard{}, "", err
	}
	if expPeer := strings.TrimSpace(expectedPeer); expPeer != "" {
		if ValidComlinkPeerNumber(expPeer) {
			if card.Peer != expPeer {
				return PeerCard{}, "", fmt.Errorf("%w: card peer %q != expected %q", ErrPeerCardPeerMismatch, card.Peer, expPeer)
			}
		} else if card.Peer != expPeer && card.PartyID != expPeer {
			return PeerCard{}, "", fmt.Errorf("%w: card (%q / %q) != expected %q", ErrPeerCardPeerMismatch, card.PartyID, card.Peer, expPeer)
		}
	}
	fp, err := PeerCardFingerprint(card)
	if err != nil {
		return PeerCard{}, "", err
	}
	return card, fp, nil
}

// VerifyPeerBundleBytes checks size and SHA-256 digest on separately obtained
// PeerBundle bytes, parses via ParsePeerBundle, and validates expectedOperator.
func VerifyPeerBundleBytes(raw []byte, expectedDigest, expectedOperator string) (PeerBundle, error) {
	if len(raw) == 0 || len(raw) > maxPeerDocumentBytes {
		return PeerBundle{}, fmt.Errorf("%w: bundle size %d outside 1..%d", ErrPeerCardSizeMismatch, len(raw), maxPeerDocumentBytes)
	}
	if err := validateCanonicalDigest(expectedDigest); err != nil {
		return PeerBundle{}, fmt.Errorf("%w: %v", ErrPeerCardDigestMismatch, err)
	}
	actual := PeerCardBytesDigest(raw)
	if subtle.ConstantTimeCompare([]byte(actual), []byte(expectedDigest)) != 1 {
		return PeerBundle{}, fmt.Errorf("%w: got %s, expected %s", ErrPeerCardDigestMismatch, actual, expectedDigest)
	}
	bundle, err := ParsePeerBundle(raw)
	if err != nil {
		return PeerBundle{}, err
	}
	if expOp := strings.TrimSpace(expectedOperator); expOp != "" && bundle.Operator != "" && bundle.Operator != expOp {
		return PeerBundle{}, fmt.Errorf("%w: bundle operator %q != expected %q", ErrPeerCardOperatorMismatch, bundle.Operator, expOp)
	}
	return bundle, nil
}

// PeerCardIdentityDiff summarizes identity and key pin changes for a PeerCard.
type PeerCardIdentityDiff struct {
	Action              string   `json:"action"` // "add", "unchanged", "conflict"
	SelfConflict        bool     `json:"self_conflict"`
	ExistingPartyID     string   `json:"existing_party_id,omitempty"`
	ProposedPartyID     string   `json:"proposed_party_id"`
	ExistingPeer        string   `json:"existing_peer,omitempty"`
	ProposedPeer        string   `json:"proposed_peer"`
	ExistingDaemonID    string   `json:"existing_daemon_id,omitempty"`
	ProposedDaemonID    string   `json:"proposed_daemon_id"`
	ExistingPartyKey    string   `json:"existing_party_key,omitempty"`
	ProposedPartyKey    string   `json:"proposed_party_key"`
	ExistingGrantKeyHex string   `json:"existing_grant_key_hex,omitempty"`
	ProposedGrantKeyHex string   `json:"proposed_grant_key_hex"`
	ExistingBuilderID   string   `json:"existing_builder_id,omitempty"`
	ProposedBuilderID   string   `json:"proposed_builder_id"`
	ConflictingFields   []string `json:"conflicting_fields,omitempty"`
}

// PeerCardProfilesDiff compares local profiles against peer-advertised profiles.
type PeerCardProfilesDiff struct {
	LocalProfiles        []compute.ProfileQuote `json:"local_profiles,omitempty"`
	ProposedPeerProfiles []compute.ProfileQuote `json:"proposed_peer_profiles,omitempty"`
	PeerProfileNames     []string               `json:"peer_profile_names,omitempty"`
}

// PeerCardReciprocityDiff shows existing vs proposed reciprocity policy.
type PeerCardReciprocityDiff struct {
	Existing *compute.ReciprocityPolicy `json:"existing,omitempty"`
	Proposed *compute.ReciprocityPolicy `json:"proposed,omitempty"`
	Changed  bool                       `json:"changed"`
}

// PeerCardPermissionsDiff previews provider enablement and Comlink allowlist posture.
type PeerCardPermissionsDiff struct {
	ProviderEnabledBefore bool `json:"provider_enabled_before"`
	ProviderEnabledAfter  bool `json:"provider_enabled_after"`
	ComlinkPolicyPresent  bool `json:"comlink_policy_present"`
	IncomingBefore        bool `json:"incoming_before"`
	IncomingAfter         bool `json:"incoming_after"`
	AllowUnknownBefore    bool `json:"allow_unknown_before"`
	AllowUnknownAfter     bool `json:"allow_unknown_after"`
	PeerAlreadyAllowed    bool `json:"peer_already_allowed"`
	PeerBlocked           bool `json:"peer_blocked"`
	WouldAddToAllowlist   bool `json:"would_add_to_allowlist"`
}

// PeerCardDiffPreview is a read-only structured preview of local pairing changes.
type PeerCardDiffPreview struct {
	CardDigest       string                  `json:"card_digest,omitempty"`
	CardFingerprint  string                  `json:"card_fingerprint"`
	ExpectedOperator string                  `json:"expected_operator,omitempty"`
	Identity         PeerCardIdentityDiff    `json:"identity"`
	Profiles         PeerCardProfilesDiff    `json:"profiles"`
	Reciprocity      PeerCardReciprocityDiff `json:"reciprocity"`
	Permissions      PeerCardPermissionsDiff `json:"permissions"`
	Warnings         []string                `json:"warnings,omitempty"`
	CanApprove       bool                    `json:"can_approve"`
}

// PreviewPeerCardPairing produces a read-only diff of identities, profiles,
// reciprocity, and permissions without mutating config or policy.
func PreviewPeerCardPairing(cfg Config, existingPolicy *ComlinkPolicy, card PeerCard, proposedReciprocity *compute.ReciprocityPolicy, expectedOperator string) (PeerCardDiffPreview, error) {
	if err := card.Validate(); err != nil {
		return PeerCardDiffPreview{}, err
	}
	if proposedReciprocity != nil {
		if err := validateReciprocityPolicy(*proposedReciprocity); err != nil {
			return PeerCardDiffPreview{}, fmt.Errorf("invalid reciprocity policy: %w", err)
		}
	}
	fp, err := PeerCardFingerprint(card)
	if err != nil {
		return PeerCardDiffPreview{}, err
	}
	rawCard, err := json.Marshal(card)
	if err != nil {
		return PeerCardDiffPreview{}, err
	}

	idDiff := PeerCardIdentityDiff{
		Action:              "add",
		ProposedPartyID:     card.PartyID,
		ProposedPeer:        card.Peer,
		ProposedDaemonID:    card.DaemonID,
		ProposedPartyKey:    card.Pins.Party.PublicKey,
		ProposedGrantKeyHex: hex.EncodeToString(card.Pins.Grant),
		ProposedBuilderID:   card.Pins.Builder.ID(),
	}
	warnings := []string{"independent out-of-band fingerprint verification required before pairing approval"}

	if card.PartyID == cfg.Machine.ID {
		idDiff.Action = "conflict"
		idDiff.SelfConflict = true
		idDiff.ConflictingFields = append(idDiff.ConflictingFields, "self_machine_id")
	}
	if cfg.Credential != "" {
		if sp, err := PublicPins(cfg.Credential); err == nil {
			if bytes.Equal(sp.Grant, card.Pins.Grant) || sp.Party.PublicKey == card.Pins.Party.PublicKey || sp.Builder.ID() == card.Pins.Builder.ID() {
				idDiff.Action = "conflict"
				idDiff.SelfConflict = true
				idDiff.ConflictingFields = append(idDiff.ConflictingFields, "self_keys")
			}
		}
	}

	var matchedPeer *PeerConfig
	for _, existing := range cfg.AllPeers() {
		checks := []struct {
			name  string
			match bool
		}{
			{"party_id", existing.Pins.Party.PartyID == card.PartyID},
			{"peer", existing.Peer == card.Peer},
			{"daemon_id", existing.DaemonID == card.DaemonID},
			{"pins.party", existing.Pins.Party.PublicKey == card.Pins.Party.PublicKey},
			{"pins.grant", bytes.Equal(existing.Pins.Grant, card.Pins.Grant)},
			{"pins.builder", existing.Pins.Builder.ID() == card.Pins.Builder.ID()},
		}
		anyMatch, allMatch := false, true
		for _, c := range checks {
			anyMatch = anyMatch || c.match
			allMatch = allMatch && c.match
		}
		if !anyMatch {
			continue
		}
		ex := existing
		matchedPeer = &ex
		idDiff.ExistingPartyID = existing.Pins.Party.PartyID
		idDiff.ExistingPeer = existing.Peer
		idDiff.ExistingDaemonID = existing.DaemonID
		idDiff.ExistingPartyKey = existing.Pins.Party.PublicKey
		idDiff.ExistingGrantKeyHex = hex.EncodeToString(existing.Pins.Grant)
		idDiff.ExistingBuilderID = existing.Pins.Builder.ID()
		if allMatch {
			if idDiff.Action != "conflict" {
				idDiff.Action = "unchanged"
			}
		} else {
			idDiff.Action = "conflict"
			for _, c := range checks {
				if !c.match {
					idDiff.ConflictingFields = append(idDiff.ConflictingFields, c.name)
				}
			}
			warnings = append(warnings, "peer card collides with an already-paired compute identity; manual conflict resolution required")
		}
		break
	}
	slices.Sort(idDiff.ConflictingFields)
	idDiff.ConflictingFields = slices.Compact(idDiff.ConflictingFields)

	peerQuotes := make([]compute.ProfileQuote, len(card.Profiles))
	peerNames := make([]string, 0, len(card.Profiles))
	for i, pq := range card.Profiles {
		pq.Outputs = slices.Clone(pq.Outputs)
		peerQuotes[i] = pq
		peerNames = append(peerNames, pq.Name)
	}
	slices.Sort(peerNames)

	existingRecip := cloneReciprocityPolicy(cfg.DefaultReciprocity)
	if matchedPeer != nil {
		existingRecip = cfg.reciprocityFor(*matchedPeer)
	}
	proposedRecip := cloneReciprocityPolicy(proposedReciprocity)

	perms := PeerCardPermissionsDiff{
		ProviderEnabledBefore: cfg.Enabled,
		ProviderEnabledAfter:  cfg.Enabled,
	}
	if !cfg.Enabled {
		warnings = append(warnings, "provider remains disabled; pairing never auto-enables compute serving")
	}
	if existingPolicy != nil {
		perms.ComlinkPolicyPresent = true
		perms.IncomingBefore = existingPolicy.Incoming
		perms.IncomingAfter = existingPolicy.Incoming
		perms.AllowUnknownBefore = existingPolicy.AllowUnknown
		perms.AllowUnknownAfter = existingPolicy.AllowUnknown
		perms.PeerAlreadyAllowed = slices.Contains(existingPolicy.Allowed, card.Peer)
		perms.PeerBlocked = slices.Contains(existingPolicy.Blocked, card.Peer)
		perms.WouldAddToAllowlist = !perms.PeerAlreadyAllowed && !perms.PeerBlocked
		if perms.PeerBlocked {
			warnings = append(warnings, "peer is explicitly blocked in Comlink call policy")
		}
	}

	return PeerCardDiffPreview{
		CardDigest:       PeerCardBytesDigest(rawCard),
		CardFingerprint:  fp,
		ExpectedOperator: strings.TrimSpace(expectedOperator),
		Identity:         idDiff,
		Profiles: PeerCardProfilesDiff{
			LocalProfiles:        profileQuotesFrom(cfg.AllProfiles()),
			ProposedPeerProfiles: peerQuotes,
			PeerProfileNames:     peerNames,
		},
		Reciprocity: PeerCardReciprocityDiff{
			Existing: existingRecip,
			Proposed: proposedRecip,
			Changed:  !reciprocityEqual(existingRecip, proposedRecip),
		},
		Permissions: perms,
		Warnings:    warnings,
		CanApprove:  idDiff.Action != "conflict" && !idDiff.SelfConflict && !perms.PeerBlocked,
	}, nil
}

// PeerCardPairingApproval carries the independent fingerprint verification and
// explicit human approval required to commit local pairing.
type PeerCardPairingApproval struct {
	ActorIsHuman           bool
	Approved               bool
	VerifiedFingerprint    string
	VerifiedMethod         string
	ExpectedConfigPath     string
	Reciprocity            *compute.ReciprocityPolicy
	ExpectedOperator       string
	UpdateComlinkAllowlist bool
	ComlinkPolicyInPath    string
	ComlinkPolicyOutPath   string
}

// PeerCardPairingResult reports committed local pairing state.
type PeerCardPairingResult struct {
	Config          Config              `json:"config"`
	ComlinkPolicy   *ComlinkPolicy      `json:"comlink_policy,omitempty"`
	Preview         PeerCardDiffPreview `json:"preview"`
	CardFingerprint string              `json:"card_fingerprint"`
	AlreadyPaired   bool                `json:"already_paired"`
}

// ApprovePeerCardPairing commits a verified PeerCard into provider.json only
// after human approval and independent fingerprint verification. It never
// enables a disabled provider and never loosens Comlink allow_unknown/incoming.
func ApprovePeerCardPairing(card PeerCard, approval PeerCardPairingApproval) (PeerCardPairingResult, error) {
	if !approval.ActorIsHuman || !approval.Approved {
		return PeerCardPairingResult{}, ErrHumanApprovalRequired
	}
	if strings.TrimSpace(approval.VerifiedMethod) == "" {
		return PeerCardPairingResult{}, fmt.Errorf("%w: independent verification method is required", ErrHumanApprovalRequired)
	}
	fp, err := PeerCardFingerprint(card)
	if err != nil {
		return PeerCardPairingResult{}, err
	}
	if err := validateCanonicalDigest(approval.VerifiedFingerprint); err != nil {
		return PeerCardPairingResult{}, fmt.Errorf("%w: %v", ErrFingerprintMismatch, err)
	}
	if subtle.ConstantTimeCompare([]byte(approval.VerifiedFingerprint), []byte(fp)) != 1 {
		return PeerCardPairingResult{}, fmt.Errorf("%w: confirmed %s != card %s", ErrFingerprintMismatch, approval.VerifiedFingerprint, fp)
	}

	cfg, err := Load(approval.ExpectedConfigPath)
	if err != nil {
		return PeerCardPairingResult{}, err
	}
	wasEnabled := cfg.Enabled

	var existingPol *ComlinkPolicy
	if strings.TrimSpace(approval.ComlinkPolicyInPath) != "" {
		pol, pErr := LoadComlinkPolicyReadOnly(approval.ComlinkPolicyInPath)
		if pErr != nil {
			return PeerCardPairingResult{}, pErr
		}
		existingPol = &pol
	}

	preview, err := PreviewPeerCardPairing(cfg, existingPol, card, approval.Reciprocity, approval.ExpectedOperator)
	if err != nil {
		return PeerCardPairingResult{}, err
	}
	if preview.Permissions.PeerBlocked {
		return PeerCardPairingResult{}, ErrPeerBlockedByPolicy
	}
	if !preview.CanApprove {
		return PeerCardPairingResult{}, fmt.Errorf("%w: %s", ErrPairingConflict, strings.Join(preview.Identity.ConflictingFields, ", "))
	}

	updatedCfg := cfg
	alreadyPaired := preview.Identity.Action == "unchanged"
	if !alreadyPaired {
		updatedCfg, err = AddPeerToConfig(approval.ExpectedConfigPath, card, approval.Reciprocity)
		if err != nil {
			return PeerCardPairingResult{}, err
		}
	}
	if updatedCfg.Enabled != wasEnabled {
		return PeerCardPairingResult{}, errors.New("exchange: pairing unexpectedly changed provider enabled state")
	}

	var mergedPol *ComlinkPolicy
	if approval.UpdateComlinkAllowlist {
		if strings.TrimSpace(approval.ComlinkPolicyInPath) == "" || strings.TrimSpace(approval.ComlinkPolicyOutPath) == "" {
			return PeerCardPairingResult{}, errors.New("exchange: comlink policy input and output paths are required")
		}
		if existingPol != nil && slices.Contains(existingPol.Blocked, card.Peer) {
			return PeerCardPairingResult{}, ErrPeerBlockedByPolicy
		}
		pol, mErr := PolicyMerge(approval.ComlinkPolicyInPath, approval.ComlinkPolicyOutPath, []string{card.Peer}, false)
		if mErr != nil {
			return PeerCardPairingResult{}, mErr
		}
		if existingPol != nil && (pol.AllowUnknown != existingPol.AllowUnknown || pol.Incoming != existingPol.Incoming) {
			return PeerCardPairingResult{}, errors.New("exchange: comlink policy merge unexpectedly loosened permissions")
		}
		mergedPol = &pol
	}

	return PeerCardPairingResult{
		Config:          updatedCfg,
		ComlinkPolicy:   mergedPol,
		Preview:         preview,
		CardFingerprint: fp,
		AlreadyPaired:   alreadyPaired,
	}, nil
}

// ComputeProposal models bounded asynchronous compute terms exchanged via Posta
// compute.v1. Neither proposing nor provisionally agreeing holds Fabrica capacity.
type ComputeProposal struct {
	Schema                 string                           `json:"schema"`
	NegotiationID          string                           `json:"negotiation_id"`
	Revision               int                              `json:"revision"`
	PreviousProposalDigest string                           `json:"previous_proposal_digest,omitempty"`
	Proposer               string                           `json:"proposer"`
	Owner                  string                           `json:"owner"`
	Provider               string                           `json:"provider"`
	Profile                string                           `json:"profile"`
	ProfileDigest          string                           `json:"profile_digest,omitempty"`
	JobSpecDigest          string                           `json:"job_spec_digest,omitempty"`
	AttachmentFileDigest   string                           `json:"attachment_file_digest,omitempty"`
	CPUMilli               int64                            `json:"cpu_milli"`
	MemoryMiB              int64                            `json:"memory_mib"`
	Accelerators           []fabrica.AcceleratorRequirement `json:"accelerators,omitempty"`
	MaxDurationSeconds     int64                            `json:"max_duration_seconds"`
	MaxCharge              int64                            `json:"max_charge"`
	Currency               string                           `json:"currency,omitempty"`
	WorkspaceScope         string                           `json:"workspace_scope,omitempty"`
	PermittedOutputs       []string                         `json:"permitted_outputs"`
	ValidFrom              time.Time                        `json:"valid_from"`
	ValidUntil             time.Time                        `json:"valid_until"`
	Deadline               time.Time                        `json:"deadline"`
	DataRegions            []string                         `json:"data_regions,omitempty"`
	ReviewMode             string                           `json:"review_mode,omitempty"`
}

// EffectiveDeadline returns the earliest deadline across ValidUntil and Deadline.
func (p ComputeProposal) EffectiveDeadline() time.Time {
	u, d := p.ValidUntil.UTC(), p.Deadline.UTC()
	if u.IsZero() {
		return d
	}
	if d.IsZero() || u.Before(d) {
		return u
	}
	return d
}

// ValidateComputeProposal enforces bounds, revision predecessor rules, and safe paths.
func ValidateComputeProposal(p ComputeProposal) error {
	if p.Schema != ComputeProposalSchema {
		return fmt.Errorf("%w: unexpected schema %q", ErrInvalidComputeProposal, p.Schema)
	}
	for _, f := range [][2]string{
		{"negotiation_id", p.NegotiationID}, {"proposer", p.Proposer},
		{"owner", p.Owner}, {"provider", p.Provider}, {"profile", p.Profile},
	} {
		if err := validateProposalIdentifier(f[0], f[1]); err != nil {
			return err
		}
	}
	if p.Owner == p.Provider {
		return fmt.Errorf("%w: owner and provider must be distinct", ErrInvalidComputeProposal)
	}
	if p.Proposer != p.Owner && p.Proposer != p.Provider {
		return fmt.Errorf("%w: proposer %q must be owner or provider", ErrInvalidComputeProposal, p.Proposer)
	}
	if p.Revision < 1 {
		return fmt.Errorf("%w: revision must be >= 1", ErrInvalidComputeProposal)
	}
	if p.Revision == 1 && p.PreviousProposalDigest != "" {
		return fmt.Errorf("%w: revision 1 must not set previous_proposal_digest", ErrInvalidComputeProposal)
	}
	if p.Revision > 1 {
		if err := validateCanonicalDigest(p.PreviousProposalDigest); err != nil {
			return fmt.Errorf("%w: previous_proposal_digest: %v", ErrInvalidComputeProposal, err)
		}
	}
	if p.ProfileDigest != "" && !isHexSHA256(p.ProfileDigest) {
		return fmt.Errorf("%w: profile_digest must be 64-char lowercase hex", ErrInvalidComputeProposal)
	}
	for _, d := range [][2]string{{"job_spec_digest", p.JobSpecDigest}, {"attachment_file_digest", p.AttachmentFileDigest}} {
		if d[1] != "" {
			if err := validateCanonicalDigest(d[1]); err != nil {
				return fmt.Errorf("%w: %s: %v", ErrInvalidComputeProposal, d[0], err)
			}
		}
	}
	if p.CPUMilli <= 0 || p.CPUMilli > maxProposalCPUMilli || p.CPUMilli%10 != 0 {
		return fmt.Errorf("%w: cpu_milli %d out of range", ErrInvalidComputeProposal, p.CPUMilli)
	}
	if p.MemoryMiB <= 0 || p.MemoryMiB > maxProposalMemoryMiB {
		return fmt.Errorf("%w: memory_mib %d out of range", ErrInvalidComputeProposal, p.MemoryMiB)
	}
	if len(p.Accelerators) > maxProposalAccelerators {
		return fmt.Errorf("%w: accelerators count exceeds %d", ErrInvalidComputeProposal, maxProposalAccelerators)
	}
	for i, a := range p.Accelerators {
		if a.Count <= 0 || a.MinVRAMMiB < 0 || strings.TrimSpace(a.Model) != a.Model || strings.ContainsAny(a.Model, "\x00\r\n") {
			return fmt.Errorf("%w: invalid accelerator[%d]", ErrInvalidComputeProposal, i)
		}
	}
	if p.MaxDurationSeconds <= 0 || p.MaxDurationSeconds > maxProposalDurationSec {
		return fmt.Errorf("%w: max_duration_seconds %d out of range", ErrInvalidComputeProposal, p.MaxDurationSeconds)
	}
	if p.MaxCharge < 0 || p.MaxCharge > maxProposalCharge {
		return fmt.Errorf("%w: max_charge %d out of range", ErrInvalidComputeProposal, p.MaxCharge)
	}
	if p.Currency != "" {
		if err := validateProposalIdentifier("currency", p.Currency); err != nil {
			return err
		}
	}
	if p.WorkspaceScope != "" {
		if err := validateWorkspaceScope(p.WorkspaceScope); err != nil {
			return err
		}
	}
	if err := validateProposalOutputs(p.PermittedOutputs); err != nil {
		return err
	}
	if p.ValidFrom.IsZero() || p.ValidUntil.IsZero() || p.Deadline.IsZero() {
		return fmt.Errorf("%w: valid_from, valid_until, and deadline are required", ErrInvalidComputeProposal)
	}
	if !p.ValidUntil.UTC().After(p.ValidFrom.UTC()) || !p.Deadline.UTC().After(p.ValidFrom.UTC()) {
		return fmt.Errorf("%w: valid_until and deadline must be strictly after valid_from", ErrInvalidComputeProposal)
	}
	if p.ReviewMode != "" {
		if err := validateProposalIdentifier("review_mode", p.ReviewMode); err != nil {
			return err
		}
	}
	for i, reg := range p.DataRegions {
		if err := validateProposalIdentifier(fmt.Sprintf("data_regions[%d]", i), reg); err != nil {
			return err
		}
	}
	return nil
}

func normalizeComputeProposal(p ComputeProposal) ComputeProposal {
	norm := p
	norm.ValidFrom = p.ValidFrom.UTC()
	norm.ValidUntil = p.ValidUntil.UTC()
	norm.Deadline = p.Deadline.UTC()
	if norm.Currency == "" {
		norm.Currency = defaultComputeCurrency
	}
	if norm.ReviewMode == "" {
		norm.ReviewMode = defaultComputeProposalMode
	}
	if len(p.DataRegions) == 0 {
		norm.DataRegions = []string{defaultComputeProposalRegion}
	} else {
		norm.DataRegions = slices.Clone(p.DataRegions)
		slices.Sort(norm.DataRegions)
		norm.DataRegions = slices.Compact(norm.DataRegions)
	}
	norm.PermittedOutputs = slices.Clone(p.PermittedOutputs)
	norm.Accelerators = slices.Clone(p.Accelerators)
	return norm
}

// ComputeProposalDigest computes canonical domain-separated sha256:<hex> over
// the typed proposal, distinct from any attached file byte digest.
func ComputeProposalDigest(p ComputeProposal) (string, error) {
	if err := ValidateComputeProposal(p); err != nil {
		return "", err
	}
	raw, err := json.Marshal(normalizeComputeProposal(p))
	if err != nil {
		return "", fmt.Errorf("%w: marshal proposal: %v", ErrInvalidComputeProposal, err)
	}
	h := sha256.New()
	h.Write([]byte(computeProposalDigestDomain))
	h.Write(raw)
	digest := "sha256:" + hex.EncodeToString(h.Sum(nil))
	if p.Revision > 1 && subtle.ConstantTimeCompare([]byte(digest), []byte(p.PreviousProposalDigest)) == 1 {
		return "", fmt.Errorf("%w: proposal digest cannot equal previous_proposal_digest", ErrProposalChainBroken)
	}
	return digest, nil
}

// ComputeProposalEnvelope pairs a ComputeProposal with its canonical digest and
// the proposer's Ed25519 signature over that digest.
type ComputeProposalEnvelope struct {
	Proposal       ComputeProposal `json:"proposal"`
	ProposalDigest string          `json:"proposal_digest"`
	SignerPartyID  string          `json:"signer_party_id"`
	PublicKey      string          `json:"public_key"`
	Signature      []byte          `json:"signature"`
}

// SignatureDigest returns canonical sha256:<hex> over the Ed25519 signature bytes.
func (e ComputeProposalEnvelope) SignatureDigest() string {
	if len(e.Signature) == 0 {
		return ""
	}
	sum := sha256.Sum256(e.Signature)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func proposalSigningPayload(partyID, proposalDigest string) []byte {
	return []byte(computeProposalSignDomain + partyID + "\x00" + proposalDigest)
}

// SignComputeProposal signs a validated ComputeProposal with the proposer's keypair.
func SignComputeProposal(p ComputeProposal, key pactum.Keypair) (ComputeProposalEnvelope, error) {
	digest, err := ComputeProposalDigest(p)
	if err != nil {
		return ComputeProposalEnvelope{}, err
	}
	if key.PartyID != p.Proposer {
		return ComputeProposalEnvelope{}, fmt.Errorf("%w: signer %q != proposer %q", ErrInvalidComputeProposal, key.PartyID, p.Proposer)
	}
	privBytes, err := base64.StdEncoding.Strict().DecodeString(key.PrivateKey)
	if err != nil || len(privBytes) != ed25519.PrivateKeySize {
		return ComputeProposalEnvelope{}, fmt.Errorf("%w: invalid Ed25519 private key", ErrInvalidComputeProposal)
	}
	pubBytes, err := base64.StdEncoding.Strict().DecodeString(key.PublicKey)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		return ComputeProposalEnvelope{}, fmt.Errorf("%w: invalid Ed25519 public key", ErrInvalidComputeProposal)
	}
	priv := ed25519.PrivateKey(privBytes)
	if !bytes.Equal(priv.Public().(ed25519.PublicKey), pubBytes) {
		return ComputeProposalEnvelope{}, fmt.Errorf("%w: keypair mismatch", ErrInvalidComputeProposal)
	}
	return ComputeProposalEnvelope{
		Proposal:       normalizeComputeProposal(p),
		ProposalDigest: digest,
		SignerPartyID:  key.PartyID,
		PublicKey:      key.PublicKey,
		Signature:      ed25519.Sign(priv, proposalSigningPayload(key.PartyID, digest)),
	}, nil
}

// VerifyComputeProposal verifies a signed ComputeProposalEnvelope against trustedKey.
func VerifyComputeProposal(env ComputeProposalEnvelope, trustedKey pactum.PublicKeyDoc) error {
	digest, err := ComputeProposalDigest(env.Proposal)
	if err != nil {
		return err
	}
	if subtle.ConstantTimeCompare([]byte(env.ProposalDigest), []byte(digest)) != 1 {
		return fmt.Errorf("%w: proposal_digest mismatch", ErrInvalidComputeProposal)
	}
	if env.SignerPartyID != env.Proposal.Proposer || trustedKey.Schema != pactum.PublicKeySchema || trustedKey.PartyID != env.SignerPartyID {
		return fmt.Errorf("%w: signer or trusted key party mismatch", ErrInvalidComputeProposal)
	}
	if subtle.ConstantTimeCompare([]byte(env.PublicKey), []byte(trustedKey.PublicKey)) != 1 {
		return fmt.Errorf("%w: envelope public key does not match pinned party key", ErrInvalidComputeProposal)
	}
	pubBytes, err := base64.StdEncoding.Strict().DecodeString(trustedKey.PublicKey)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize || len(env.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid public key or signature length", ErrInvalidComputeProposal)
	}
	if !ed25519.Verify(ed25519.PublicKey(pubBytes), proposalSigningPayload(env.SignerPartyID, digest), env.Signature) {
		return fmt.Errorf("%w: invalid proposal signature", ErrInvalidComputeProposal)
	}
	return nil
}

// ValidateProposalTransition checks monotonic predecessor chaining and deadline cap.
func ValidateProposalTransition(prev *ComputeProposal, next ComputeProposal, lockedOuterDeadline time.Time) error {
	nextDigest, err := ComputeProposalDigest(next)
	if err != nil {
		return err
	}
	if !lockedOuterDeadline.IsZero() && next.EffectiveDeadline().After(lockedOuterDeadline.UTC()) {
		return fmt.Errorf("%w: revision %d extends deadline beyond %s", ErrProposalChainBroken, next.Revision, lockedOuterDeadline.UTC().Format(time.RFC3339Nano))
	}
	if prev == nil {
		if next.Revision != 1 || next.PreviousProposalDigest != "" {
			return fmt.Errorf("%w: initial proposal must be revision 1 with empty previous_proposal_digest", ErrProposalChainBroken)
		}
		return nil
	}
	prevDigest, err := ComputeProposalDigest(*prev)
	if err != nil {
		return err
	}
	if prev.NegotiationID != next.NegotiationID || prev.Owner != next.Owner || prev.Provider != next.Provider {
		return fmt.Errorf("%w: negotiation or party mismatch", ErrProposalChainBroken)
	}
	if next.Revision != prev.Revision+1 || subtle.ConstantTimeCompare([]byte(next.PreviousProposalDigest), []byte(prevDigest)) != 1 {
		return fmt.Errorf("%w: revision %d does not chain from revision %d", ErrProposalChainBroken, next.Revision, prev.Revision)
	}
	if subtle.ConstantTimeCompare([]byte(nextDigest), []byte(prevDigest)) == 1 {
		return fmt.Errorf("%w: revision %d digest matches predecessor", ErrProposalChainBroken, next.Revision)
	}
	return nil
}

// DetectCompetingProposalRevision detects conflicting revisions or sibling forks.
func DetectCompetingProposalRevision(history []ComputeProposal, candidate ComputeProposal) (bool, []string, error) {
	candDigest, err := ComputeProposalDigest(candidate)
	if err != nil {
		return false, nil, err
	}
	var competing []string
	for _, prior := range history {
		if prior.NegotiationID != candidate.NegotiationID {
			continue
		}
		priorDigest, pErr := ComputeProposalDigest(prior)
		if pErr != nil {
			return false, nil, pErr
		}
		if priorDigest == candDigest {
			continue
		}
		sameRev := prior.Revision == candidate.Revision
		sameParent := candidate.Revision > 1 && prior.PreviousProposalDigest != "" && prior.PreviousProposalDigest == candidate.PreviousProposalDigest
		if sameRev || sameParent {
			competing = append(competing, priorDigest)
		}
	}
	if len(competing) == 0 {
		return false, nil, nil
	}
	slices.Sort(competing)
	competing = slices.Compact(competing)
	return true, competing, fmt.Errorf("%w: revision %d conflicts with %v", ErrCompetingProposalRevision, candidate.Revision, competing)
}

// ComputePolicyLimits defines local operator ceilings checked via Pactum.
type ComputePolicyLimits struct {
	PartyID                   string
	AllowedProfiles           []string
	MaxCPUMilli               int64
	MaxMemoryMiB              int64
	MaxDurationSeconds        int64
	MaxCharge                 int64
	EnforceZeroCharge         bool
	Currency                  string
	DataRegions               []string
	AllowedReviewModes        []string
	Earliest                  time.Time
	Latest                    time.Time
	RequireHumanApproval      bool
	RequireIndependentWitness bool
}

// PactumCheckResult captures Pactum policy negotiation feasibility and conflicts.
type PactumCheckResult struct {
	Feasible  bool              `json:"feasible"`
	Proposal  *pactum.Proposal  `json:"proposal,omitempty"`
	Conflicts []pactum.Conflict `json:"conflicts,omitempty"`
}

func proposalCapabilityName(profile string) string { return computeProposalCapPrefix + profile }

// ProposalToPactumPolicy converts a ComputeProposal into a pactum.Policy.
func ProposalToPactumPolicy(p ComputeProposal, partyID string) (pactum.Policy, error) {
	if err := ValidateComputeProposal(p); err != nil {
		return pactum.Policy{}, err
	}
	norm := normalizeComputeProposal(p)
	capName := proposalCapabilityName(norm.Profile)
	currency := norm.Currency
	minCents, maxCents := int64(0), norm.MaxCharge
	earliest, latest := norm.ValidFrom.Format(time.RFC3339Nano), norm.EffectiveDeadline().Format(time.RFC3339Nano)
	minDur, maxDur := int64(1), norm.MaxDurationSeconds
	minRev, maxRev := 0, 2
	no := false
	pol := pactum.Policy{
		Schema:      pactum.PolicySchema,
		PartyID:     partyID,
		Tools:       &pactum.ToolPolicy{Allowed: []string{capName}, Required: []string{capName}},
		DataRegions: slices.Clone(norm.DataRegions),
		Budget:      &pactum.BudgetPolicy{Currency: &currency, MinCents: &minCents, MaxCents: &maxCents},
		CompletionWindow: &pactum.CompletionWindowPolicy{
			Earliest: &earliest, Latest: &latest, MinDurationSeconds: &minDur, MaxDurationSeconds: &maxDur,
		},
		Review: &pactum.ReviewPolicy{
			MinReviewers: &minRev, MaxReviewers: &maxRev,
			RequireIndependentWitness: &no, RequireHumanApproval: &no,
			AllowedModes: []string{norm.ReviewMode}, RequiredModes: []string{},
		},
	}
	if err := pol.Validate(); err != nil {
		return pactum.Policy{}, err
	}
	return pol, nil
}

// EvaluateComputeProposalPactum checks a ComputeProposal against local operator
// limits via pactum.Negotiate plus resource/budget ceiling verification.
func EvaluateComputeProposalPactum(p ComputeProposal, limits ComputePolicyLimits) (PactumCheckResult, error) {
	if err := ValidateComputeProposal(p); err != nil {
		return PactumCheckResult{}, err
	}
	norm := normalizeComputeProposal(p)
	localParty := strings.TrimSpace(limits.PartyID)
	if localParty == "" || localParty == norm.Proposer {
		if norm.Proposer == norm.Provider {
			localParty = norm.Owner
		} else {
			localParty = norm.Provider
		}
	}
	propPol, err := ProposalToPactumPolicy(norm, norm.Proposer)
	if err != nil {
		return PactumCheckResult{}, err
	}

	var conflicts []pactum.Conflict
	addConflict := func(field, code, msg string) {
		conflicts = append(conflicts, pactum.Conflict{Field: field, Code: code, Message: msg})
	}
	if limits.MaxCPUMilli > 0 && norm.CPUMilli > limits.MaxCPUMilli {
		addConflict("resources.cpu_milli", "exceeds_limit", fmt.Sprintf("proposed cpu_milli %d exceeds local limit %d", norm.CPUMilli, limits.MaxCPUMilli))
	}
	if limits.MaxMemoryMiB > 0 && norm.MemoryMiB > limits.MaxMemoryMiB {
		addConflict("resources.memory_mib", "exceeds_limit", fmt.Sprintf("proposed memory_mib %d exceeds local limit %d", norm.MemoryMiB, limits.MaxMemoryMiB))
	}

	allowedTools := make([]string, 0, max(1, len(limits.AllowedProfiles)))
	if len(limits.AllowedProfiles) == 0 {
		allowedTools = append(allowedTools, proposalCapabilityName(norm.Profile))
	} else {
		for _, prof := range limits.AllowedProfiles {
			allowedTools = append(allowedTools, proposalCapabilityName(prof))
		}
		slices.Sort(allowedTools)
		allowedTools = slices.Compact(allowedTools)
	}
	currency := limits.Currency
	if currency == "" {
		currency = norm.Currency
	}
	minCents, maxCents := int64(0), norm.MaxCharge
	if limits.EnforceZeroCharge {
		maxCents = 0
		if norm.MaxCharge > 0 {
			addConflict("budget.max_charge", "exceeds_limit", fmt.Sprintf("proposed max_charge %d exceeds zero-charge policy", norm.MaxCharge))
		}
	} else if limits.MaxCharge > 0 {
		maxCents = limits.MaxCharge
		if norm.MaxCharge > limits.MaxCharge {
			addConflict("budget.max_charge", "exceeds_limit", fmt.Sprintf("proposed max_charge %d exceeds local limit %d", norm.MaxCharge, limits.MaxCharge))
		}
	}
	maxDur := norm.MaxDurationSeconds
	if limits.MaxDurationSeconds > 0 {
		maxDur = limits.MaxDurationSeconds
		if norm.MaxDurationSeconds > limits.MaxDurationSeconds {
			addConflict("completion_window.max_duration_seconds", "exceeds_limit", fmt.Sprintf("proposed max_duration_seconds %d exceeds local limit %d", norm.MaxDurationSeconds, limits.MaxDurationSeconds))
		}
	}
	earliestTime := limits.Earliest.UTC()
	if earliestTime.IsZero() {
		earliestTime = time.Unix(0, 0).UTC()
	}
	latestTime := limits.Latest.UTC()
	if latestTime.IsZero() {
		latestTime = norm.EffectiveDeadline()
	}
	earliest, latest := earliestTime.Format(time.RFC3339Nano), latestTime.Format(time.RFC3339Nano)
	minDur := int64(1)
	regions := slices.Clone(limits.DataRegions)
	if len(regions) == 0 {
		regions = slices.Clone(norm.DataRegions)
	}
	reviewModes := slices.Clone(limits.AllowedReviewModes)
	if len(reviewModes) == 0 {
		reviewModes = []string{norm.ReviewMode}
	}
	minRev, maxRev := 0, 2
	reqWitness, reqHuman := limits.RequireIndependentWitness, limits.RequireHumanApproval

	localPol := pactum.Policy{
		Schema:      pactum.PolicySchema,
		PartyID:     localParty,
		Tools:       &pactum.ToolPolicy{Allowed: allowedTools, Required: []string{}},
		DataRegions: regions,
		Budget:      &pactum.BudgetPolicy{Currency: &currency, MinCents: &minCents, MaxCents: &maxCents},
		CompletionWindow: &pactum.CompletionWindowPolicy{
			Earliest: &earliest, Latest: &latest, MinDurationSeconds: &minDur, MaxDurationSeconds: &maxDur,
		},
		Review: &pactum.ReviewPolicy{
			MinReviewers: &minRev, MaxReviewers: &maxRev,
			RequireIndependentWitness: &reqWitness, RequireHumanApproval: &reqHuman,
			AllowedModes: reviewModes, RequiredModes: []string{},
		},
	}

	neg, err := pactum.Negotiate(propPol, localPol)
	if err != nil {
		return PactumCheckResult{}, fmt.Errorf("pactum negotiate: %w", err)
	}
	conflicts = append(conflicts, neg.Conflicts...)
	if !neg.Feasible || len(conflicts) > 0 {
		return PactumCheckResult{Feasible: false, Conflicts: conflicts}, nil
	}
	return PactumCheckResult{Feasible: true, Proposal: neg.Proposal}, nil
}

// FabricaSimulationResult reports whether a compute proposal fits local Fabrica
// capacity right now. HoldsCapacity is ALWAYS false.
type FabricaSimulationResult struct {
	FitsNow             bool   `json:"fits_now"`
	HoldsCapacity       bool   `json:"holds_capacity"`
	ProviderEnabled     bool   `json:"provider_enabled"`
	ProfileMatches      bool   `json:"profile_matches"`
	EstimatedCost       int64  `json:"estimated_cost"`
	FreeCPUMilli        int64  `json:"free_cpu_milli"`
	FreeMemoryMiB       int64  `json:"free_memory_mib"`
	ActiveHoldsObserved int    `json:"active_holds_observed"`
	Reason              string `json:"reason,omitempty"`
}

// SimulateComputeProposalOnScheduler runs a read-only Fabrica Plan check and
// asserts zero mutation of reservations, capacity, or spent budget.
func SimulateComputeProposalOnScheduler(sched *fabrica.Scheduler, p ComputeProposal) (FabricaSimulationResult, error) {
	if sched == nil {
		return FabricaSimulationResult{}, errors.New("exchange: nil fabrica scheduler")
	}
	if err := ValidateComputeProposal(p); err != nil {
		return FabricaSimulationResult{}, err
	}
	before := sched.Snapshot()
	req := fabrica.ReserveRequest{
		RequestID:       "sim-" + p.NegotiationID + "-r" + strconv.Itoa(p.Revision),
		Owner:           p.Owner,
		AllowedMachines: []string{p.Provider},
		CPUMilli:        p.CPUMilli,
		MemoryMiB:       p.MemoryMiB,
		Accelerators:    slices.Clone(p.Accelerators),
		DurationSeconds: p.MaxDurationSeconds,
		MaxBudget:       p.MaxCharge,
	}
	planRes, planErr := sched.Plan(req)
	after := sched.Snapshot()
	if after.ActiveReservations != before.ActiveReservations || after.UsedCPUMilli != before.UsedCPUMilli ||
		after.UsedMemoryMiB != before.UsedMemoryMiB || after.UsedAccelerators != before.UsedAccelerators || after.TotalSpent != before.TotalSpent {
		return FabricaSimulationResult{}, errors.New("exchange: fabrica simulation unexpectedly mutated scheduler state")
	}
	out := FabricaSimulationResult{
		FitsNow:             planErr == nil,
		HoldsCapacity:       false,
		ProviderEnabled:     true,
		ProfileMatches:      true,
		FreeCPUMilli:        after.FreeCPUMilli,
		FreeMemoryMiB:       after.FreeMemoryMiB,
		ActiveHoldsObserved: after.ActiveReservations,
	}
	if planErr != nil {
		out.Reason = planErr.Error()
		return out, nil
	}
	out.EstimatedCost = planRes.Cost
	if planRes.Cost > p.MaxCharge {
		out.FitsNow = false
		out.Reason = fmt.Sprintf("estimated cost %d exceeds max_charge %d", planRes.Cost, p.MaxCharge)
	}
	return out, nil
}

// SimulateComputeProposalOnStore evaluates FitsNow on an ephemeral Fabrica
// scheduler built from cfg.Machine and store.Active(ctx) with zero held capacity.
func SimulateComputeProposalOnStore(ctx context.Context, cfg Config, store compute.Store, now time.Time, p ComputeProposal) (FabricaSimulationResult, error) {
	if err := ValidateComputeProposal(p); err != nil {
		return FabricaSimulationResult{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	simSched, err := fabrica.NewScheduler(
		fabrica.Inventory{Machines: []fabrica.Machine{cfg.Machine.Clone()}},
		fabrica.WithClock(fabrica.NewManualClock(now)),
	)
	if err != nil {
		return FabricaSimulationResult{}, fmt.Errorf("init simulation scheduler: %w", err)
	}
	activeCount := 0
	if store != nil {
		active, err := store.Active(ctx)
		if err != nil {
			return FabricaSimulationResult{}, fmt.Errorf("read active compute holds: %w", err)
		}
		activeCount = len(active)
		for _, d := range active {
			holdReq := d.Request.Job.Request.Clone()
			holdReq.TTL = 0
			remSec := max(int64(1), int64(math.Ceil(d.Expires.Sub(now).Seconds())))
			holdReq.DurationSeconds = remSec
			holdReq.MaxBudget = 0
			if _, rErr := simSched.Reserve(holdReq); rErr != nil {
				return FabricaSimulationResult{}, fmt.Errorf("replay active hold %q: %w", holdReq.RequestID, rErr)
			}
		}
	}

	snap := simSched.Snapshot()
	out := FabricaSimulationResult{
		FitsNow:             false,
		HoldsCapacity:       false,
		ProviderEnabled:     cfg.Enabled,
		FreeCPUMilli:        snap.FreeCPUMilli,
		FreeMemoryMiB:       snap.FreeMemoryMiB,
		ActiveHoldsObserved: activeCount,
	}
	if p.Provider != cfg.Machine.ID {
		out.Reason = fmt.Sprintf("proposal provider %q does not match local machine %q", p.Provider, cfg.Machine.ID)
		return out, nil
	}
	prof, err := cfg.ResolveProfile(p.Profile)
	if err != nil {
		out.Reason = err.Error()
		return out, nil
	}
	if err := checkProposalAgainstProfile(p, prof); err != nil {
		out.Reason = err.Error()
		return out, nil
	}
	simRes, err := SimulateComputeProposalOnScheduler(simSched, p)
	if err != nil {
		return FabricaSimulationResult{}, err
	}
	simRes.ProviderEnabled = cfg.Enabled
	simRes.ProfileMatches = true
	simRes.ActiveHoldsObserved = activeCount
	return simRes, nil
}

func checkProposalAgainstProfile(p ComputeProposal, prof compute.Profile) error {
	s := prof.Spec
	if p.ProfileDigest != "" && p.ProfileDigest != s.Digest(s.Workspace) {
		return errors.New("proposal profile_digest does not match local profile")
	}
	if p.CPUMilli != int64(s.CPUPercent)*10 || p.MemoryMiB != s.MemoryBytes>>20 {
		return fmt.Errorf("proposal resources (%dm/%dMiB) differ from profile %q", p.CPUMilli, p.MemoryMiB, prof.Name)
	}
	if p.MaxDurationSeconds > int64(s.TimeoutSeconds) {
		return fmt.Errorf("proposal max_duration_seconds %d exceeds profile timeout %d", p.MaxDurationSeconds, s.TimeoutSeconds)
	}
	if p.MaxCharge > prof.MaxCharge {
		return fmt.Errorf("proposal max_charge %d exceeds profile max_charge %d", p.MaxCharge, prof.MaxCharge)
	}
	if !acceleratorsReqMatchSpec(p.Accelerators, s.Accelerators) {
		return errors.New("proposal accelerators differ from local profile")
	}
	if !slices.Equal(p.PermittedOutputs, prof.Outputs) {
		return errors.New("proposal permitted_outputs differ from local profile outputs")
	}
	return nil
}

// LiveOffer represents a fresh call+nonce-bound compute offer signed by the
// provider's Ed25519 grant key over internal/exchange's offerProofPayload.
type LiveOffer struct {
	CallID string      `json:"call_id"`
	Nonce  string      `json:"nonce"`
	Job    compute.Job `json:"job"`
	Proof  []byte      `json:"proof"`
}

// NewOfferNonce generates a fresh 32-char lowercase hex nonce for live offers.
func NewOfferNonce() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	nonce := hex.EncodeToString(raw[:])
	if !validOfferNonce(nonce) {
		return "", errors.New("exchange: generated invalid offer nonce")
	}
	return nonce, nil
}

// SignLiveOffer signs job bound to callID and nonce with grantKey.
func SignLiveOffer(callID, nonce string, job compute.Job, grantKey ed25519.PrivateKey, now time.Time) (LiveOffer, error) {
	if strings.TrimSpace(callID) == "" || !validOfferNonce(nonce) || len(grantKey) != ed25519.PrivateKeySize {
		return LiveOffer{}, fmt.Errorf("%w: invalid call_id, nonce, or grant key", ErrOfferVerificationFailed)
	}
	if err := compute.ValidateJob(job); err != nil {
		return LiveOffer{}, fmt.Errorf("%w: %v", ErrOfferVerificationFailed, err)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if !job.Deadline.UTC().After(now) {
		return LiveOffer{}, ErrOfferExpired
	}
	payload, err := offerProofPayload(callID, nonce, job)
	if err != nil {
		return LiveOffer{}, fmt.Errorf("%w: %v", ErrOfferVerificationFailed, err)
	}
	return LiveOffer{CallID: callID, Nonce: nonce, Job: cloneJobForOffer(job), Proof: ed25519.Sign(grantKey, payload)}, nil
}

// VerifyLiveOffer verifies call+nonce binding, parties, deadline, and signature.
func VerifyLiveOffer(offer LiveOffer, expectedCallID, expectedNonce, expectedOwner, expectedProvider string, providerGrantPub ed25519.PublicKey, now time.Time) (compute.Job, error) {
	if strings.TrimSpace(expectedCallID) == "" || !validOfferNonce(expectedNonce) {
		return compute.Job{}, fmt.Errorf("%w: expected call_id and 32-hex nonce required", ErrOfferVerificationFailed)
	}
	if offer.CallID != expectedCallID || subtle.ConstantTimeCompare([]byte(offer.Nonce), []byte(expectedNonce)) != 1 {
		return compute.Job{}, fmt.Errorf("%w: call_id or nonce mismatch", ErrOfferVerificationFailed)
	}
	if len(providerGrantPub) != ed25519.PublicKeySize || len(offer.Proof) != ed25519.SignatureSize {
		return compute.Job{}, fmt.Errorf("%w: invalid grant key or signature length", ErrOfferVerificationFailed)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	j := cloneJobForOffer(offer.Job)
	if err := compute.ValidateJob(j); err != nil {
		return compute.Job{}, fmt.Errorf("%w: %v", ErrOfferVerificationFailed, err)
	}
	if j.Provider != expectedProvider || j.Request.Owner != expectedOwner {
		return compute.Job{}, fmt.Errorf("%w: offer parties mismatch", ErrOfferVerificationFailed)
	}
	if !j.Deadline.UTC().After(now) {
		return compute.Job{}, ErrOfferExpired
	}
	payload, err := offerProofPayload(expectedCallID, expectedNonce, j)
	if err != nil {
		return compute.Job{}, fmt.Errorf("%w: %v", ErrOfferVerificationFailed, err)
	}
	if !ed25519.Verify(providerGrantPub, payload, offer.Proof) {
		return compute.Job{}, fmt.Errorf("%w: invalid offer Ed25519 signature", ErrOfferVerificationFailed)
	}
	return j, nil
}

// OfferTermMismatch identifies one material term that changed between the
// reviewed ComputeProposal and the live compute offer.
type OfferTermMismatch struct {
	Field    string `json:"field"`
	Proposed string `json:"proposed"`
	Offered  string `json:"offered"`
}

// OfferComparison reports whether a live compute offer matches the last
// mutually reviewed proposal. Any mismatch forces re-review.
type OfferComparison struct {
	Matches          bool                `json:"matches"`
	RequiresReReview bool                `json:"requires_re_review"`
	ProposalDigest   string              `json:"proposal_digest"`
	JobDigest        string              `json:"job_digest"`
	Mismatches       []OfferTermMismatch `json:"mismatches,omitempty"`
}

// CompareOfferToProposal compares offerJob against proposal; any change sets
// RequiresReReview=true.
func CompareOfferToProposal(proposal ComputeProposal, offerJob compute.Job, now time.Time) (OfferComparison, error) {
	return CompareOfferToProposalWithScope(proposal, offerJob, proposal.WorkspaceScope, now)
}

// CompareOfferToProposalWithScope additionally validates offeredWorkspaceScope
// when proposal specifies a non-empty WorkspaceScope.
func CompareOfferToProposalWithScope(proposal ComputeProposal, offerJob compute.Job, offeredWorkspaceScope string, now time.Time) (OfferComparison, error) {
	propDigest, err := ComputeProposalDigest(proposal)
	if err != nil {
		return OfferComparison{}, err
	}
	if err := compute.ValidateJob(offerJob); err != nil {
		return OfferComparison{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	var mismatches []OfferTermMismatch
	add := func(field, proposed, offered string) {
		mismatches = append(mismatches, OfferTermMismatch{Field: field, Proposed: proposed, Offered: offered})
	}
	if offerJob.Provider != proposal.Provider {
		add("provider", proposal.Provider, offerJob.Provider)
	}
	if offerJob.Request.Owner != proposal.Owner {
		add("owner", proposal.Owner, offerJob.Request.Owner)
	}
	if offerJob.Profile != proposal.Profile {
		add("profile", proposal.Profile, offerJob.Profile)
	}
	if proposal.ProfileDigest != "" && offerJob.ProfileDigest != proposal.ProfileDigest {
		add("profile_digest", proposal.ProfileDigest, offerJob.ProfileDigest)
	}
	if offerJob.Request.CPUMilli != proposal.CPUMilli {
		add("cpu_milli", strconv.FormatInt(proposal.CPUMilli, 10), strconv.FormatInt(offerJob.Request.CPUMilli, 10))
	}
	if offerJob.Request.MemoryMiB != proposal.MemoryMiB {
		add("memory_mib", strconv.FormatInt(proposal.MemoryMiB, 10), strconv.FormatInt(offerJob.Request.MemoryMiB, 10))
	}
	if !acceleratorsReqEqual(proposal.Accelerators, offerJob.Request.Accelerators) {
		add("accelerators", formatAccelerators(proposal.Accelerators), formatAccelerators(offerJob.Request.Accelerators))
	}
	if offerJob.Request.DurationSeconds != proposal.MaxDurationSeconds {
		add("duration_seconds", strconv.FormatInt(proposal.MaxDurationSeconds, 10), strconv.FormatInt(offerJob.Request.DurationSeconds, 10))
	}
	if offerJob.MaxCharge != proposal.MaxCharge {
		add("max_charge", strconv.FormatInt(proposal.MaxCharge, 10), strconv.FormatInt(offerJob.MaxCharge, 10))
	}
	if offerJob.Request.MaxBudget > proposal.MaxCharge {
		add("max_budget", strconv.FormatInt(proposal.MaxCharge, 10), strconv.FormatInt(offerJob.Request.MaxBudget, 10))
	}
	if proposal.WorkspaceScope != "" && offeredWorkspaceScope != proposal.WorkspaceScope {
		add("workspace_scope", proposal.WorkspaceScope, offeredWorkspaceScope)
	}
	if !slices.Equal(proposal.PermittedOutputs, offerJob.Outputs) {
		add("outputs", strings.Join(proposal.PermittedOutputs, ","), strings.Join(offerJob.Outputs, ","))
	}
	if now.Before(proposal.ValidFrom.UTC()) || !now.Before(proposal.ValidUntil.UTC()) {
		add("validity_window", proposal.ValidFrom.UTC().Format(time.RFC3339)+".."+proposal.ValidUntil.UTC().Format(time.RFC3339), now.Format(time.RFC3339))
	}
	if eff := proposal.EffectiveDeadline(); offerJob.Deadline.UTC().After(eff) {
		add("deadline", eff.Format(time.RFC3339Nano), offerJob.Deadline.UTC().Format(time.RFC3339Nano))
	}

	matches := len(mismatches) == 0
	return OfferComparison{
		Matches:          matches,
		RequiresReReview: !matches,
		ProposalDigest:   propDigest,
		JobDigest:        compute.JobDigest(offerJob),
		Mismatches:       mismatches,
	}, nil
}

// BuildLiveComputeRequest constructs the bilateral Pactum Agreement and Nexum
// v3 two-party ProtocolSpecV3 binding job to both parties' pins and daemons.
func BuildLiveComputeRequest(job compute.Job, ownerPartyKey pactum.Keypair, providerApproval pactum.Approval, pins map[string]string, ownerDaemon, providerDaemon nex.Public) (compute.Request, nex.ProtocolSpecV3, error) {
	ownerApproval, err := compute.Approve(job, ownerPartyKey)
	if err != nil {
		return compute.Request{}, nex.ProtocolSpecV3{}, err
	}
	agreement, err := compute.Bind(job, []pactum.Approval{ownerApproval, providerApproval}, pins)
	if err != nil {
		return compute.Request{}, nex.ProtocolSpecV3{}, err
	}
	req := compute.Request{Job: job, Agreement: agreement}
	pt := compute.ProtocolTerms(req)
	terms := pt.Terms
	spec, err := session.TwoPartyWithTerms(ownerDaemon, providerDaemon, pt.Purpose, pt.Nonce, &terms)
	if err != nil {
		return compute.Request{}, nex.ProtocolSpecV3{}, fmt.Errorf("build Nexum v3 protocol spec: %w", err)
	}
	req.ProtocolID = spec.ProtocolID
	if err := compute.CheckProtocol(req, spec, ownerDaemon.ID(), providerDaemon.ID()); err != nil {
		return compute.Request{}, nex.ProtocolSpecV3{}, err
	}
	return req, spec, nil
}

// ComputeEvidenceVerification reports the verified result of normal
// internal/compute evidence checks (inline VerifyEvidence or detached manifest).
type ComputeEvidenceVerification struct {
	EvidenceDigest string                    `json:"evidence_digest"`
	DetachedFiles  []compute.DetachedFileRef `json:"detached_files,omitempty"`
	LegatusReport  []byte                    `json:"legatus_report,omitempty"`
}

// VerifyComputeResultEvidence validates completed compute result bytes through
// internal/compute's standard evidence verifier and returns verified evidence
// details plus the canonical sha256:<hex> digest of decision.Result.
func VerifyComputeResultEvidence(job compute.Job, decision compute.Decision, builderPin nex.Public) (ComputeEvidenceVerification, error) {
	if decision.State != compute.Released || decision.Reason != "" {
		return ComputeEvidenceVerification{}, fmt.Errorf("exchange: decision %q not completed (state=%q reason=%q)", decision.Request.Job.Request.RequestID, decision.State, decision.Reason)
	}
	if len(decision.Result) == 0 {
		return ComputeEvidenceVerification{}, compute.ErrInvalidEvidence
	}
	detached, err := compute.ParseDetachedFiles(job, decision.Result, builderPin)
	if err != nil {
		return ComputeEvidenceVerification{}, err
	}
	var report []byte
	if len(detached) == 0 {
		report, err = compute.VerifyEvidence(job, decision.Result, builderPin)
		if err != nil {
			return ComputeEvidenceVerification{}, err
		}
	}
	sum := sha256.Sum256(decision.Result)
	return ComputeEvidenceVerification{
		EvidenceDigest: "sha256:" + hex.EncodeToString(sum[:]),
		DetachedFiles:  detached,
		LegatusReport:  report,
	}, nil
}

// LiveReserveInput carries the fresh offer, reviewed proposal, bilateral
// Pactum/Nexum request, and explicit consent flags for provider reservation.
type LiveReserveInput struct {
	CallID                string
	Nonce                 string
	Offer                 LiveOffer
	ReviewedProposal      ComputeProposal
	OfferedWorkspaceScope string
	Request               compute.Request
	ProtocolSpec          nex.ProtocolSpecV3
	OwnerDaemonID         string
	ProviderDaemonID      string
	RequesterConsent      bool
	ProviderConsent       bool
}

// LiveReserveResult reports the signed compute Decision, term comparison proof,
// and optional bilateral reciprocity receipt.
type LiveReserveResult struct {
	Decision         compute.Decision          `json:"decision"`
	Comparison       OfferComparison           `json:"comparison"`
	Receipt          *compute.BilateralReceipt `json:"receipt,omitempty"`
	IdempotentReplay bool                      `json:"idempotent_replay"`
}

// LiveComputeProvider coordinates read-only Fabrica simulation, fresh
// call+nonce-bound live offers, term verification, consented Fabrica
// reservations, interruption reconciliation, and exact-once release.
type LiveComputeProvider struct {
	cfg         Config
	partyKey    pactum.Keypair
	grantKey    ed25519.PrivateKey
	grantPub    ed25519.PublicKey
	store       compute.Store
	authority   *compute.Authority
	reciprocity *compute.ReciprocityLedger
	nowFn       func() time.Time
	reserveMu   sync.Mutex
	settleMu    sync.Mutex
}

// NewLiveComputeProvider builds a LiveComputeProvider over an authoritative
// compute.Store, *compute.Authority, and optional *compute.ReciprocityLedger.
func NewLiveComputeProvider(
	cfg Config,
	partyKey pactum.Keypair,
	grantKey ed25519.PrivateKey,
	store compute.Store,
	authority *compute.Authority,
	reciprocity *compute.ReciprocityLedger,
	nowFn func() time.Time,
) (*LiveComputeProvider, error) {
	if store == nil || authority == nil {
		return nil, errors.New("exchange: compute store and authority are required")
	}
	if len(grantKey) != ed25519.PrivateKeySize || partyKey.PartyID != cfg.Machine.ID {
		return nil, errors.New("exchange: invalid provider grant or party key")
	}
	pub, ok := grantKey.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return nil, errors.New("exchange: derive grant public key failed")
	}
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &LiveComputeProvider{
		cfg: cfg, partyKey: partyKey, grantKey: slices.Clone(grantKey), grantPub: slices.Clone(pub),
		store: store, authority: authority, reciprocity: reciprocity, nowFn: nowFn,
	}, nil
}

func (p *LiveComputeProvider) now() time.Time                 { return p.nowFn().UTC() }
func (p *LiveComputeProvider) GrantPublic() ed25519.PublicKey { return slices.Clone(p.grantPub) }
func (p *LiveComputeProvider) Config() Config                 { return p.cfg }

// SimulateProposal checks FitsNow with zero held capacity.
func (p *LiveComputeProvider) SimulateProposal(ctx context.Context, prop ComputeProposal) (FabricaSimulationResult, error) {
	return SimulateComputeProposalOnStore(ctx, p.cfg, p.store, p.now(), prop)
}

// IssueFreshOffer builds and signs a fresh call+nonce-bound LiveOffer without
// holding any Fabrica capacity.
func (p *LiveComputeProvider) IssueFreshOffer(callID, nonce, peerTarget, profileName string) (LiveOffer, error) {
	if !p.cfg.Enabled {
		return LiveOffer{}, ErrProviderDisabled
	}
	pc, err := p.cfg.ResolvePeer(peerTarget)
	if err != nil {
		return LiveOffer{}, err
	}
	prof, err := p.cfg.ResolveProfile(profileName)
	if err != nil {
		return LiveOffer{}, err
	}
	now := p.now()
	job, err := newJobForPeerProfileAt(p.cfg, pc, prof, now)
	if err != nil {
		return LiveOffer{}, err
	}
	return SignLiveOffer(callID, nonce, job, p.grantKey, now)
}

// ApproveOffer signs the provider's deterministic Pactum approval for job (or
// returns an existing Decision on idempotent recovery). Holds zero capacity.
func (p *LiveComputeProvider) ApproveOffer(ctx context.Context, job compute.Job) (pactum.Approval, *compute.Decision, error) {
	if !p.cfg.Enabled {
		return pactum.Approval{}, nil, ErrProviderDisabled
	}
	if err := compute.ValidateJob(job); err != nil {
		return pactum.Approval{}, nil, err
	}
	if job.Provider != p.cfg.Machine.ID {
		return pactum.Approval{}, nil, errors.New("exchange: job provider mismatch")
	}
	if _, ok := p.cfg.peerByParty(job.Request.Owner); !ok {
		return pactum.Approval{}, nil, fmt.Errorf("exchange: unpaired compute owner %q", job.Request.Owner)
	}
	prof, err := p.cfg.ResolveProfile(job.Profile)
	if err != nil {
		return pactum.Approval{}, nil, err
	}
	if err := prof.Permits(job); err != nil {
		return pactum.Approval{}, nil, err
	}
	prior, err := p.store.Status(ctx, job.Request.RequestID)
	if err == nil {
		if compute.JobDigest(prior.Request.Job) != compute.JobDigest(job) {
			return pactum.Approval{}, nil, compute.ErrRequestConflict
		}
		return pactum.Approval{}, &prior, nil
	}
	if !errors.Is(err, compute.ErrNotFound) {
		return pactum.Approval{}, nil, err
	}
	approval, err := compute.Approve(job, p.partyKey)
	if err != nil {
		return pactum.Approval{}, nil, err
	}
	return approval, nil, nil
}

// ReserveWithLease checks consent, call+nonce offer proof, strict term match
// against ReviewedProposal, profile policy, bilateral Pactum agreement, and
// Nexum v3 protocol spec before reserving via Fabrica and reciprocity escrow.
func (p *LiveComputeProvider) ReserveWithLease(ctx context.Context, in LiveReserveInput) (LiveReserveResult, error) {
	if !in.RequesterConsent || !in.ProviderConsent {
		return LiveReserveResult{}, ErrReservationConsentRequired
	}
	if !p.cfg.Enabled {
		return LiveReserveResult{}, ErrProviderDisabled
	}

	now := p.now()
	job, err := VerifyLiveOffer(in.Offer, in.CallID, in.Nonce, in.Request.Job.Request.Owner, p.cfg.Machine.ID, p.grantPub, now)
	if err != nil {
		return LiveReserveResult{}, err
	}
	if compute.JobDigest(job) != compute.JobDigest(in.Request.Job) {
		return LiveReserveResult{}, fmt.Errorf("%w: request job does not match signed live offer", ErrOfferVerificationFailed)
	}

	offeredScope := in.OfferedWorkspaceScope
	if offeredScope == "" {
		offeredScope = in.ReviewedProposal.WorkspaceScope
	}
	comp, err := CompareOfferToProposalWithScope(in.ReviewedProposal, job, offeredScope, now)
	if err != nil {
		return LiveReserveResult{}, err
	}
	if !comp.Matches {
		return LiveReserveResult{Comparison: comp}, fmt.Errorf("%w: %s", ErrOfferTermsChanged, formatOfferMismatches(comp.Mismatches))
	}

	pc, ok := p.cfg.peerByParty(job.Request.Owner)
	if !ok {
		return LiveReserveResult{Comparison: comp}, fmt.Errorf("exchange: unpaired compute owner %q", job.Request.Owner)
	}
	prof, err := p.cfg.ResolveProfile(job.Profile)
	if err != nil {
		return LiveReserveResult{Comparison: comp}, err
	}
	if err := prof.Permits(job); err != nil {
		return LiveReserveResult{Comparison: comp}, err
	}
	pins := map[string]string{pc.Pins.Party.PartyID: pc.Pins.Party.PublicKey, p.partyKey.PartyID: p.partyKey.PublicKey}
	if err := compute.VerifyRequest(in.Request, pins); err != nil {
		return LiveReserveResult{Comparison: comp}, err
	}
	if err := compute.CheckProtocol(in.Request, in.ProtocolSpec, in.OwnerDaemonID, in.ProviderDaemonID); err != nil {
		return LiveReserveResult{Comparison: comp}, err
	}

	p.reserveMu.Lock()
	defer p.reserveMu.Unlock()

	hasRecip := p.reciprocity != nil && p.cfg.reciprocityFor(pc) != nil && job.MaxCharge > 0
	isNew := false
	prior, stErr := p.store.Status(ctx, job.Request.RequestID)
	if errors.Is(stErr, compute.ErrNotFound) {
		isNew = true
	} else if stErr != nil {
		return LiveReserveResult{Comparison: comp}, stErr
	} else if compute.JobDigest(prior.Request.Job) != compute.JobDigest(job) {
		return LiveReserveResult{Comparison: comp}, compute.ErrRequestConflict
	}

	var reservedCredit bool
	var reserveReceipt *compute.BilateralReceipt
	if hasRecip && isNew {
		br, rErr := p.reciprocity.Reserve(ctx, pc.Pins.Party.PartyID, job.Request.RequestID, uint64(job.MaxCharge), p.grantKey)
		if rErr != nil {
			return LiveReserveResult{Comparison: comp}, rErr
		}
		reservedCredit = true
		reserveReceipt = &br
	}

	dec, err := p.store.Reserve(ctx, in.Request)
	if reservedCredit && (err != nil || dec.State == compute.Denied) {
		rbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		shouldRelease := err == nil && dec.State == compute.Denied
		if err != nil {
			cur, curErr := p.store.Status(rbCtx, job.Request.RequestID)
			if errors.Is(curErr, compute.ErrNotFound) || (curErr == nil && cur.State == compute.Denied) {
				shouldRelease = true
			}
		}
		if shouldRelease {
			_, _ = p.reciprocity.Release(rbCtx, pc.Pins.Party.PartyID, job.Request.RequestID, p.grantKey)
		}
		cancel()
		reserveReceipt = nil
	}
	if err != nil {
		return LiveReserveResult{Comparison: comp}, err
	}
	if dec.State == compute.Released && hasRecip {
		if br, ok := p.settleReciprocityOnce(ctx, dec); ok {
			reserveReceipt = &br
		}
	}
	return LiveReserveResult{Decision: dec, Comparison: comp, Receipt: reserveReceipt, IdempotentReplay: !isNew}, nil
}

// StartGranted dispatches a Granted reservation via compute.Authority.
func (p *LiveComputeProvider) StartGranted(ctx context.Context, requestID string, fence int64) (compute.Decision, error) {
	if !p.cfg.Enabled {
		return compute.Decision{}, ErrProviderDisabled
	}
	return p.authority.Start(ctx, requestID, fence)
}

func (p *LiveComputeProvider) Status(ctx context.Context, requestID string) (compute.Decision, error) {
	return p.store.Status(ctx, requestID)
}

func (p *LiveComputeProvider) Active(ctx context.Context) ([]compute.Decision, error) {
	return p.store.Active(ctx)
}

func (p *LiveComputeProvider) Quote(ctx context.Context) (compute.Quote, error) {
	return p.authority.Quote(ctx)
}

// ReleaseSlotOnce stops any worker and releases the Fabrica slot and reciprocity
// escrow/settlement exactly once. Repeated calls are idempotent.
func (p *LiveComputeProvider) ReleaseSlotOnce(ctx context.Context, requestID string) (compute.Decision, *compute.BilateralReceipt, error) {
	dec, err := p.authority.Release(ctx, requestID)
	if err != nil {
		return compute.Decision{}, nil, err
	}
	var receipt *compute.BilateralReceipt
	if dec.State == compute.Released {
		if br, ok := p.settleReciprocityOnce(ctx, dec); ok {
			receipt = &br
		}
	}
	return dec, receipt, nil
}

// ReconcileInterrupted stops orphaned or expired holds, releases Fabrica slots
// once, and reconciles any stranded reciprocity escrows against authoritative
// compute decisions so capacity and credit balances are cleanly restored.
func (p *LiveComputeProvider) ReconcileInterrupted(ctx context.Context) error {
	beforeActive, err := p.store.Active(ctx)
	if err != nil {
		return err
	}
	if err := p.authority.Reconcile(ctx); err != nil {
		return err
	}
	for _, prior := range beforeActive {
		if cur, sErr := p.store.Status(ctx, prior.Request.Job.Request.RequestID); sErr == nil && cur.State == compute.Released {
			_, _ = p.settleReciprocityOnce(ctx, cur)
		}
	}
	if err := p.reconcileStrandedReciprocity(ctx); err != nil {
		return err
	}
	return nil
}

// reconcileStrandedReciprocity scans open reciprocity escrows in the shared
// ledger DB and settles/releases any whose authoritative compute decision is
// Released, Denied, or absent (closing crash gaps between ledger and escrow).
func (p *LiveComputeProvider) reconcileStrandedReciprocity(ctx context.Context) error {
	if p.reciprocity == nil {
		return nil
	}
	dp, ok := p.store.(interface{ DB() *sql.DB })
	if !ok || dp.DB() == nil {
		return nil
	}
	rows, err := dp.DB().QueryContext(ctx, `SELECT peer_party, request_id FROM reciprocity_reservations WHERE state = 'reserved'`)
	if err != nil {
		return err
	}
	type pendingEscrow struct {
		peerParty string
		requestID string
	}
	var pending []pendingEscrow
	for rows.Next() {
		var pe pendingEscrow
		if err := rows.Scan(&pe.peerParty, &pe.requestID); err != nil {
			_ = rows.Close()
			return err
		}
		pending = append(pending, pe)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, pe := range pending {
		cur, sErr := p.store.Status(ctx, pe.requestID)
		if errors.Is(sErr, compute.ErrNotFound) {
			p.settleMu.Lock()
			_, _ = p.reciprocity.Release(ctx, pe.peerParty, pe.requestID, p.grantKey)
			p.settleMu.Unlock()
			continue
		}
		if sErr != nil {
			return sErr
		}
		switch cur.State {
		case compute.Released:
			_, _ = p.settleReciprocityOnce(ctx, cur)
		case compute.Denied:
			p.settleMu.Lock()
			_, _ = p.reciprocity.Release(ctx, pe.peerParty, pe.requestID, p.grantKey)
			p.settleMu.Unlock()
		}
	}
	return nil
}

// ReciprocityBalance returns the current bilateral credit balance for peerParty.
func (p *LiveComputeProvider) ReciprocityBalance(ctx context.Context, peerParty string) (compute.ReciprocityBalance, error) {
	if p.reciprocity == nil {
		return compute.ReciprocityBalance{}, compute.ErrNotFound
	}
	return p.reciprocity.Balance(ctx, peerParty)
}

func (p *LiveComputeProvider) settleReciprocityOnce(ctx context.Context, d compute.Decision) (compute.BilateralReceipt, bool) {
	if p.reciprocity == nil || d.State != compute.Released || d.Request.Job.MaxCharge <= 0 {
		return compute.BilateralReceipt{}, false
	}
	pc, ok := p.cfg.peerByParty(d.Request.Job.Request.Owner)
	if !ok || p.cfg.reciprocityFor(pc) == nil {
		return compute.BilateralReceipt{}, false
	}
	p.settleMu.Lock()
	defer p.settleMu.Unlock()

	var (
		br  compute.BilateralReceipt
		err error
	)
	if d.Reason == "" {
		var consumed uint64
		if d.Cost > 0 {
			consumed = min(uint64(d.Cost), uint64(d.Request.Job.MaxCharge))
		}
		br, err = p.reciprocity.Commit(ctx, pc.Pins.Party.PartyID, d.Request.Job.Request.RequestID, consumed, p.grantKey)
	} else {
		br, err = p.reciprocity.Release(ctx, pc.Pins.Party.PartyID, d.Request.Job.Request.RequestID, p.grantKey)
	}
	if err != nil {
		return compute.BilateralReceipt{}, false
	}
	return br, true
}

// LoadComlinkPolicyReadOnly parses an existing Comlink CallPolicy without mutating it.
func LoadComlinkPolicyReadOnly(inPath string) (ComlinkPolicy, error) {
	if strings.TrimSpace(inPath) == "" {
		return ComlinkPolicy{}, os.ErrNotExist
	}
	return PolicyMerge(inPath, "", nil, false)
}

func validateCanonicalDigest(v string) error {
	if !strings.HasPrefix(v, "sha256:") || !isHexSHA256(strings.TrimPrefix(v, "sha256:")) {
		return errors.New("must be sha256:<64 lowercase hex>")
	}
	return nil
}

func isHexSHA256(s string) bool {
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

func validateProposalIdentifier(field, v string) error {
	if v == "" || len(v) > maxProposalIdentifierLen || v != strings.TrimSpace(v) || !utf8.ValidString(v) {
		return fmt.Errorf("%w: %s must be a non-empty bounded identifier", ErrInvalidComputeProposal, field)
	}
	for _, r := range v {
		if r == 0 || unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: %s contains disallowed whitespace/control chars", ErrInvalidComputeProposal, field)
		}
	}
	if strings.Contains(v, "..") || strings.ContainsAny(v, "|&;$`<>(){}[]'\"\\") {
		return fmt.Errorf("%w: %s contains disallowed metacharacters", ErrInvalidComputeProposal, field)
	}
	return nil
}

func validateWorkspaceScope(scope string) error {
	if len(scope) > maxProposalIdentifierLen || scope != strings.TrimSpace(scope) || !utf8.ValidString(scope) ||
		strings.HasPrefix(scope, "/") || strings.HasPrefix(scope, "\\") || strings.Contains(scope, "..") ||
		strings.ContainsAny(scope, "\x00\r\n;|&$`<>(){}[]'\"\\") {
		return fmt.Errorf("%w: unsafe workspace_scope %q", ErrInvalidComputeProposal, scope)
	}
	return nil
}

func validateProposalOutputs(outputs []string) error {
	if len(outputs) == 0 || len(outputs) > maxProposalOutputs {
		return fmt.Errorf("%w: permitted_outputs count must be 1..%d", ErrInvalidComputeProposal, maxProposalOutputs)
	}
	seen := make(map[string]bool, len(outputs))
	for _, out := range outputs {
		if out == "" || len(out) > 256 || !utf8.ValidString(out) || strings.HasPrefix(out, "/") ||
			strings.Contains(out, "\\") || strings.ContainsAny(out, "\x00\r\n") {
			return fmt.Errorf("%w: invalid output path %q", ErrInvalidComputeProposal, out)
		}
		cleaned := path.Clean(out)
		if cleaned != out || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || seen[out] {
			return fmt.Errorf("%w: non-canonical, escaping, or duplicate output path %q", ErrInvalidComputeProposal, out)
		}
		seen[out] = true
	}
	return nil
}

func reciprocityEqual(a, b *compute.ReciprocityPolicy) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func acceleratorsReqMatchSpec(reqs []fabrica.AcceleratorRequirement, specs []leaseworker.AcceleratorSpec) bool {
	if len(reqs) != len(specs) {
		return false
	}
	for i := range reqs {
		if reqs[i].Model != specs[i].Model || reqs[i].Count != specs[i].Count || reqs[i].MinVRAMMiB != specs[i].MinVRAMMiB {
			return false
		}
	}
	return true
}

func acceleratorsReqEqual(a, b []fabrica.AcceleratorRequirement) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func formatAccelerators(accels []fabrica.AcceleratorRequirement) string {
	if len(accels) == 0 {
		return "none"
	}
	parts := make([]string, len(accels))
	for i, a := range accels {
		parts[i] = fmt.Sprintf("%s*%d(vram>=%d)", a.Model, a.Count, a.MinVRAMMiB)
	}
	return strings.Join(parts, ",")
}

func formatOfferMismatches(mismatches []OfferTermMismatch) string {
	parts := make([]string, len(mismatches))
	for i, m := range mismatches {
		parts[i] = fmt.Sprintf("%s(proposed=%s,offered=%s)", m.Field, m.Proposed, m.Offered)
	}
	return strings.Join(parts, "; ")
}

func cloneJobForOffer(j compute.Job) compute.Job {
	out := j
	out.Outputs = slices.Clone(j.Outputs)
	out.Request = j.Request.Clone()
	if j.Paid != nil {
		cp := *j.Paid
		cp.Reset = cp.Reset.UTC()
		out.Paid = &cp
	}
	if !out.Deadline.IsZero() {
		out.Deadline = out.Deadline.UTC()
	}
	return out
}

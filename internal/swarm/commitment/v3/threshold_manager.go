package v3

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/proof"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

// V3AccordOpenRequest configures a Nexum v3 TwoPhaseSealedAccord (optionally with
// (t,n)-Threshold Paillier DKG enabled).
type V3AccordOpenRequest struct {
	SwarmID              string                `json:"swarm_id,omitempty"`
	GateID               string                `json:"gate_id"`
	Nonce                string                `json:"nonce,omitempty"`
	Purpose              string                `json:"purpose"`
	Scope                string                `json:"scope,omitempty"`
	PolicyHash           string                `json:"policy_hash,omitempty"`
	Privacy              nex.BallotPrivacy     `json:"privacy,omitempty"` // two_phase_sealed | threshold_paillier
	ThresholdEnabled     bool                  `json:"threshold_enabled,omitempty"`
	Threshold            int                   `json:"threshold,omitempty"`
	ThresholdBits        int                   `json:"threshold_bits,omitempty"`
	PaillierBits         int                   `json:"paillier_bits,omitempty"`
	Participants         []nex.Public          `json:"participants"`
	AuthorizedProposers  []string              `json:"authorized_proposers"`
	AuthorizedAttesters  []string              `json:"authorized_attesters,omitempty"`
	FreezeAuthority      string                `json:"freeze_authority"`
	TallyAuthority       string                `json:"tally_authority"`
	ThresholdAuthorities []nex.Public          `json:"threshold_authorities,omitempty"`
	Voters               []nex.TwoPhaseVoter   `json:"voters"`
	Evidence             []nex.EvidenceSlot    `json:"evidence,omitempty"`
	GenesisOptions       []nex.AccordOption    `json:"genesis_options,omitempty"`
	MinProposals         int                   `json:"min_proposals"`
	MaxOptions           int                   `json:"max_options,omitempty"`
	ProposalCloseAt      int64                 `json:"proposal_close_at,omitempty"`
	BallotMode           nex.BallotMode        `json:"ballot_mode,omitempty"`
	TieBreak             nex.TieBreakPolicy    `json:"tie_break,omitempty"`
	MinApprovalCount     uint64                `json:"min_approval_count,omitempty"`
	MinApprovalWeight    uint64                `json:"min_approval_weight,omitempty"`
	MandatoryRoles       []nex.RoleRequirement `json:"mandatory_roles,omitempty"`
	// Pre-distributed pure-public threshold bundle (zero private shares in V3AccordManager).
	ThresholdPublicBundle *ThresholdPublicBundle  `json:"threshold_public_bundle,omitempty"`
	LocalSwarmSplitMode   bool                    `json:"-"`
	ProviderID            string                  `json:"provider_id,omitempty"`
	EnforceCustody        bool                    `json:"enforce_custody,omitempty"`
	SoDContext            nex.TrustedSoDContextV3 `json:"-"`
	// Optional single-authority Paillier key override for non-threshold callers:
	ExternalKey *nex.SealedTallyKey `json:"-"`
}

// V3AccordRecord is a detached, zero-secret snapshot of a v3 TwoPhaseSealedAccord
// (and optional (t,n)-Threshold Paillier DKG state).
type V3AccordRecord struct {
	SwarmID                 string                            `json:"swarm_id,omitempty"`
	GateID                  string                            `json:"gate_id"`
	AccordID                string                            `json:"accord_id"`
	SpecDigest              string                            `json:"spec_digest"`
	Privacy                 nex.BallotPrivacy                 `json:"privacy"`
	ThresholdEnabled        bool                              `json:"threshold_enabled"`
	Threshold               int                               `json:"threshold,omitempty"`
	TotalAuthorities        int                               `json:"total_authorities,omitempty"`
	ThresholdAuthorities    []nex.ThresholdAuthority          `json:"threshold_authorities,omitempty"`
	HasSingleHostTallyKey   bool                              `json:"has_single_host_tally_key"`
	ZeroSingleHostCustody   bool                              `json:"zero_single_host_custody"`
	CustodyMode             string                            `json:"custody_mode,omitempty"`
	ProviderIdentity        nex.HEProviderIdentity            `json:"provider_identity,omitempty"`
	EnforceCustody          bool                              `json:"enforce_custody,omitempty"`
	Phase                   nex.TwoPhaseAccordPhase           `json:"phase"`
	Options                 []nex.AccordOption                `json:"options,omitempty"`
	ProposalCount           int                               `json:"proposal_count"`
	AttestedEvidence        []nex.VerifiedEvidenceFact        `json:"attested_evidence,omitempty"`
	Freeze                  *nex.FreezeOptionsCommitment      `json:"freeze,omitempty"`
	BallotCount             int                               `json:"ballot_count"`
	VotedActors             []string                          `json:"voted_actors,omitempty"`
	Snapshot                *nex.TwoPhaseThresholdSnapshot    `json:"snapshot,omitempty"`
	PartialCount            int                               `json:"partial_count,omitempty"`
	PartialAuthorityIndices []int                             `json:"partial_authority_indices,omitempty"`
	SingleTally             *nex.TwoPhaseTallyResult          `json:"single_tally,omitempty"`
	ThresholdTally          *nex.TwoPhaseThresholdTallyResult `json:"threshold_tally,omitempty"`
	WinningOptionID         string                            `json:"winning_option_id,omitempty"`
	DeadlockReason          nex.DeadlockReason                `json:"deadlock_reason,omitempty"`
	OptionTallies           []nex.OptionTally                 `json:"option_tallies,omitempty"`
	OfflineVerified         bool                              `json:"offline_verified"`
	CreatedAt               time.Time                         `json:"created_at"`
	UpdatedAt               time.Time                         `json:"updated_at"`
}

type v3AccordEntry struct {
	mu                    sync.Mutex
	tallyMu               sync.Mutex
	swarmID               string
	gateID                string
	accordID              string
	specDigest            string
	privacy               nex.BallotPrivacy
	thresholdEnabled      bool
	threshold             int
	zeroSingleHostCustody bool
	custodyMode           string
	providerID            string
	providerIdentity      nex.HEProviderIdentity
	enforceCustody        bool
	sodCtx                nex.TrustedSoDContextV3
	accord                *nex.TwoPhaseSealedAccord
	tallyKey              *nex.SealedTallyKey
	tallyKeyFromPool      bool
	attestedFacts         []nex.VerifiedEvidenceFact
	votedActors           []string
	ballotEpoch           uint64
	castingBallots        int
	snapshotEpoch         uint64
	snapshot              *nex.TwoPhaseThresholdSnapshot
	partials              map[int]nex.TwoPhaseThresholdPartialDecryption
	singleBundle          *nex.TwoPhaseSealedAccordBundle
	thresholdBundle       *nex.TwoPhaseThresholdAccordBundle
	offlineVerified       bool
	lastTS                int64
	createdAt             time.Time
	updatedAt             time.Time
}

// V3AccordManager manages Nexum v3 TwoPhaseSealedAccords and (t,n)-Threshold
// Paillier DKG Accords with per-Accord fine-grained locking and zero private-key leaks.
type V3AccordManager struct {
	mu      sync.RWMutex
	accords map[string]*v3AccordEntry
}

// NewV3AccordManager constructs an empty V3AccordManager.
func NewV3AccordManager() *V3AccordManager {
	return &V3AccordManager{
		accords: make(map[string]*v3AccordEntry),
	}
}

func v3AccordKey(swarmID, gateID string) string {
	return strings.TrimSpace(swarmID) + ":" + sanitizeName(gateID)
}

func (m *V3AccordManager) getEntry(swarmID, gateID string) (*v3AccordEntry, error) {
	if m == nil {
		return nil, errors.New("nil V3AccordManager")
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return nil, errors.New("gate_id is required")
	}
	key := v3AccordKey(swarmID, gID)
	m.mu.RLock()
	e, ok := m.accords[key]
	m.mu.RUnlock()
	if !ok || e == nil {
		return nil, fmt.Errorf("%w: %s", ErrV3AccordNotFound, gID)
	}
	return e, nil
}

func (e *v3AccordEntry) nextTimestampLocked(explicit int64) int64 {
	if explicit > 0 {
		if explicit > e.lastTS {
			e.lastTS = explicit
		}
		return explicit
	}
	nowSec := time.Now().UTC().Unix()
	if nowSec < 1 {
		nowSec = 1
	}
	if e.lastTS > nowSec {
		nowSec = e.lastTS
	}
	e.lastTS = nowSec
	return nowSec
}

func normalizeV3AccordOptions(gateID string, in []nex.AccordOption) []nex.AccordOption {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.AccordOption, len(in))
	for i, o := range in {
		co := o
		if co.ID == "" {
			co.ID = sanitizeName(co.Title)
		}
		if co.Title == "" {
			co.Title = "Option: " + co.ID
		}
		if co.Priority == 0 {
			co.Priority = uint32(i + 1)
		}
		if co.Binding.Kind == "" {
			disp := mapDisposition(co.ID)
			co.Binding = nex.OptionBinding{
				Kind:           nex.BindingDisposition,
				Disposition:    disp,
				ActionHash:     nex.Hash(gateID + ":" + co.ID),
				ParametersHash: nex.Hash(fmt.Sprintf(`{"gate":%q,"option":%q}`, gateID, co.ID)),
			}
		} else if co.Binding.Kind == nex.BindingDisposition && co.Binding.ActionHash == "" {
			co.Binding.ActionHash = nex.Hash(gateID + ":" + co.ID)
			if co.Binding.Disposition == "" {
				co.Binding.Disposition = mapDisposition(co.ID)
			}
		}
		out[i] = co
	}
	return out
}

// OpenAccord initializes a v3 TwoPhaseSealedAccord (either single-key Paillier or
// (t,n)-Threshold Paillier DKG with zero single-host private-key custody).
func (m *V3AccordManager) OpenAccord(req V3AccordOpenRequest) (*V3AccordRecord, error) {
	if m == nil {
		return nil, errors.New("nil V3AccordManager")
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, errors.New("gate_id is required")
	}
	privacy := req.Privacy
	if privacy == "" {
		if req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil {
			privacy = BallotPrivacyThresholdPaillier
		} else {
			privacy = BallotPrivacyTwoPhaseSealed
		}
	}
	if !IsV3AccordPrivacy(privacy) {
		return nil, fmt.Errorf("invalid v3 accord privacy %q (want %q or %q)", privacy, BallotPrivacyTwoPhaseSealed, BallotPrivacyThresholdPaillier)
	}
	thresholdEnabled := privacy == BallotPrivacyThresholdPaillier || req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil
	if thresholdEnabled && req.ExternalKey != nil {
		return nil, errors.New("cannot supply single-host ExternalKey when threshold Paillier DKG is enabled")
	}
	if len(req.Participants) < 2 {
		return nil, errors.New("v3 accord requires at least 2 participants")
	}
	if len(req.Voters) == 0 {
		return nil, errors.New("v3 accord requires at least 1 voter")
	}

	key := v3AccordKey(req.SwarmID, gateID)
	m.mu.RLock()
	_, exists := m.accords[key]
	m.mu.RUnlock()
	if exists {
		return nil, fmt.Errorf("%w: %s", ErrV3AccordExists, gateID)
	}

	scope := strings.TrimSpace(req.Scope)
	if scope == "" {
		scope = "swarm/accord/" + gateID
	}
	nonce := sanitizeName(req.Nonce)
	if nonce == "" {
		nonce = sanitizeName("v3-" + gateID)
	}
	ballotMode := req.BallotMode
	if ballotMode == "" {
		ballotMode = nex.BallotSingleChoice
	}
	tieBreak := req.TieBreak
	if tieBreak == "" {
		tieBreak = nex.TieBreakLexicographicID
	}
	genesisOpts := normalizeV3AccordOptions(gateID, req.GenesisOptions)
	minProps := req.MinProposals
	if minProps < 0 {
		return nil, fmt.Errorf("min_proposals must be >= 0 (got %d)", minProps)
	}
	if minProps+len(genesisOpts) < 1 {
		minProps = 1
	}
	maxOpts := req.MaxOptions
	if maxOpts <= 0 {
		maxOpts = minProps + len(genesisOpts)
		if maxOpts < 8 {
			maxOpts = 8
		}
	}
	if maxOpts > maxAccordOptions {
		maxOpts = maxAccordOptions
	}
	if minProps+len(genesisOpts) > maxOpts {
		maxOpts = minProps + len(genesisOpts)
		if maxOpts > maxAccordOptions {
			return nil, fmt.Errorf("min_proposals (%d) + genesis_options (%d) exceeds maxAccordOptions (%d)", minProps, len(genesisOpts), maxAccordOptions)
		}
	}

	accordID := nex.Hash(struct {
		Domain  string `json:"domain"`
		SwarmID string `json:"swarm_id"`
		GateID  string `json:"gate_id"`
		Nonce   string `json:"nonce"`
		Purpose string `json:"purpose"`
	}{
		Domain:  "nectere/v3-accord-id/v1",
		SwarmID: strings.TrimSpace(req.SwarmID),
		GateID:  gateID,
		Nonce:   nonce,
		Purpose: req.Purpose,
	})

	spec := nex.TwoPhaseSealedAccordSpec{
		AccordID:            accordID,
		Nonce:               nonce,
		Purpose:             truncateText(nonEmpty(req.Purpose, "V3 collective decision "+gateID), 240),
		Scope:               scope,
		PolicyHash:          req.PolicyHash,
		Participants:        slices.Clone(req.Participants),
		AuthorizedProposers: slices.Clone(req.AuthorizedProposers),
		AuthorizedAttesters: slices.Clone(req.AuthorizedAttesters),
		FreezeAuthority:     req.FreezeAuthority,
		TallyAuthority:      req.TallyAuthority,
		Voters:              slices.Clone(req.Voters),
		Evidence:            slices.Clone(req.Evidence),
		GenesisOptions:      genesisOpts,
		MinProposals:        minProps,
		MaxOptions:          maxOpts,
		ProposalCloseAt:     req.ProposalCloseAt,
		BallotMode:          ballotMode,
		TieBreak:            tieBreak,
		MinApprovalCount:    req.MinApprovalCount,
		MinApprovalWeight:   req.MinApprovalWeight,
		MandatoryRoles:      slices.Clone(req.MandatoryRoles),
	}

	var (
		tallyKey         *nex.SealedTallyKey
		tallyKeyFromPool bool
		tallyKeyUsed     bool
		zeroSingleHost   bool
		custodyMode      string
		providerID       = strings.TrimSpace(req.ProviderID)
		providerIdentity nex.HEProviderIdentity
		thresholdT       int
		modBits          int
		totalAuth        int
		pkHandle         *nex.ThresholdPublicKeyHandle
	)
	if providerID == "" && !req.EnforceCustody {
		providerID = nex.HEProviderIDReferenceMathBig
	}
	if thresholdEnabled {
		if req.ThresholdBits > 0 && req.ThresholdBits < 3072 {
			return nil, fmt.Errorf("threshold_bits (%d) must be >= 3072 for TwoPhaseSealedAccord", req.ThresholdBits)
		}
		if req.ThresholdPublicBundle == nil {
			return nil, ErrV3ThresholdBundleRequired
		}
		var bErr error
		pkHandle, bErr = ApplyThresholdPublicBundleWithHandle(&spec, req.ThresholdPublicBundle)
		if bErr != nil {
			return nil, bErr
		}
		thresholdT = pkHandle.Threshold()
		totalAuth = pkHandle.Total()
		modBits = pkHandle.Bits()
		if req.Threshold > 0 && req.Threshold != thresholdT {
			return nil, fmt.Errorf("%w: requested threshold=%d mismatches bundle threshold=%d", ErrV3ThresholdBundleRequired, req.Threshold, thresholdT)
		}
		if len(req.ThresholdAuthorities) > 0 {
			if len(req.ThresholdAuthorities) != len(spec.ThresholdAuthorities) {
				return nil, fmt.Errorf("%w: requested %d authorities mismatches bundle authorities (%d)", ErrV3ThresholdBundleRequired, len(req.ThresholdAuthorities), len(spec.ThresholdAuthorities))
			}
			bundleActors := make(map[string]bool, len(spec.ThresholdAuthorities))
			for _, ta := range spec.ThresholdAuthorities {
				bundleActors[ta.Actor] = true
			}
			for _, rp := range req.ThresholdAuthorities {
				if !bundleActors[rp.ID()] {
					return nil, fmt.Errorf("%w: authority %s missing from ThresholdPublicBundle", ErrV3ThresholdBundleRequired, rp.ID())
				}
			}
		}
		readiness, rErr := nex.ValidateHEProviderReadiness(providerID, nex.HECustodyRequirement{
			Mode:         privacy,
			LocalCustody: req.LocalSwarmSplitMode,
			ModulusBits:  modBits,
			Threshold:    thresholdT,
			Total:        totalAuth,
			Enforce:      req.EnforceCustody,
		})
		if rErr != nil {
			return nil, rErr
		}
		providerIdentity = readiness.Identity
		if req.LocalSwarmSplitMode {
			zeroSingleHost = false
			custodyMode = "local_dkg_split_authorities"
		} else {
			zeroSingleHost = true
			custodyMode = "external_zero_single_host"
		}
	} else {
		zeroSingleHost = false
		custodyMode = "single_host_paillier"
		modBits = req.PaillierBits
		if modBits == 0 {
			modBits = 3072
		}
		if req.ExternalKey != nil {
			if req.ExternalKey.IsWiped() {
				return nil, nex.ErrHEKeyWiped
			}
			extID := req.ExternalKey.ProviderIdentity()
			checkProv := providerID
			if checkProv == "" && extID.ID != "" {
				checkProv = extID.ID
			}
			readiness, rErr := nex.ValidateHEProviderReadiness(checkProv, nex.HECustodyRequirement{
				Mode:         privacy,
				LocalCustody: true,
				ModulusBits:  req.ExternalKey.Bits(),
				Enforce:      req.EnforceCustody,
			})
			if rErr != nil {
				return nil, rErr
			}
			if !extID.IsZero() && !readiness.Identity.IsZero() && !extID.Equal(readiness.Identity) {
				return nil, nex.ErrHEProviderMismatch
			}
			providerID = readiness.Identity.ID
			providerIdentity = extID
			if providerIdentity.IsZero() {
				providerIdentity = readiness.Identity
			}
			tallyKey = req.ExternalKey
		} else {
			readiness, rErr := nex.ValidateHEProviderReadiness(providerID, nex.HECustodyRequirement{
				Mode:         privacy,
				LocalCustody: true,
				ModulusBits:  modBits,
				Enforce:      req.EnforceCustody,
			})
			if rErr != nil {
				return nil, rErr
			}
			providerIdentity = readiness.Identity
			pool := DefaultPaillierPool()
			tk, err := pool.AcquireWithProvider(providerID, modBits, req.EnforceCustody)
			if err != nil {
				return nil, err
			}
			tallyKey = tk
			if !req.EnforceCustody && modBits == 3072 && providerID == nex.HEProviderIDReferenceMathBig {
				tallyKeyFromPool = true
				defer func() {
					if !tallyKeyUsed && tallyKeyFromPool {
						pool.Release(tallyKey)
					}
				}()
			} else {
				defer func() {
					if !tallyKeyUsed && tallyKey != nil {
						tallyKey.Wipe()
					}
				}()
			}
		}
		spec.PaillierPublicKey = tallyKey.PublicKeyExposed()
	}

	specDigestArr, err := spec.SpecDigest()
	if err != nil {
		return nil, fmt.Errorf("v3 accord spec invalid: %w", err)
	}
	accord, err := nex.NewTwoPhaseSealedAccord(spec)
	if err != nil {
		return nil, fmt.Errorf("NewTwoPhaseSealedAccord: %w", err)
	}
	accord.SetTrustedSoDContext(req.SoDContext)

	now := time.Now().UTC()
	entry := &v3AccordEntry{
		swarmID:               strings.TrimSpace(req.SwarmID),
		gateID:                gateID,
		accordID:              accordID,
		specDigest:            fmt.Sprintf("%x", specDigestArr[:]),
		privacy:               privacy,
		thresholdEnabled:      thresholdEnabled,
		threshold:             thresholdT,
		zeroSingleHostCustody: zeroSingleHost,
		custodyMode:           custodyMode,
		providerID:            providerID,
		providerIdentity:      providerIdentity,
		enforceCustody:        req.EnforceCustody,
		sodCtx:                req.SoDContext,
		accord:                accord,
		tallyKey:              tallyKey,
		tallyKeyFromPool:      tallyKeyFromPool,
		partials:              make(map[int]nex.TwoPhaseThresholdPartialDecryption),
		createdAt:             now,
		updatedAt:             now,
	}

	m.mu.Lock()
	if _, dup := m.accords[key]; dup {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrV3AccordExists, gateID)
	}
	m.accords[key] = entry
	m.mu.Unlock()
	tallyKeyUsed = true

	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.recordLocked(), nil
}

// ProposeOption signs and appends a Phase-1 dynamic option proposal to the Accord.
func (m *V3AccordManager) ProposeOption(
	swarmID, gateID string,
	proposer nex.Identity,
	opt nex.AccordOption,
	proposedAt int64,
) (*V3AccordRecord, nex.SignedOptionProposal, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.SignedOptionProposal{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	ts := entry.nextTimestampLocked(proposedAt)
	norm := normalizeV3AccordOptions(entry.gateID, []nex.AccordOption{opt})[0]
	prop, err := entry.accord.ProposeOption(proposer, norm, ts)
	if err != nil {
		return nil, nex.SignedOptionProposal{}, err
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), prop, nil
}

// RecordSignedProposal verifies and records a pre-signed Phase-1 option proposal.
func (m *V3AccordManager) RecordSignedProposal(swarmID, gateID string, prop nex.SignedOptionProposal) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	if err := entry.accord.RecordSignedProposal(prop); err != nil {
		return nil, err
	}
	if prop.ProposedAt > entry.lastTS {
		entry.lastTS = prop.ProposedAt
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), nil
}

// AttestEvidenceV3 cryptographically replays and records an upstream native V3
// evidence attestation using explicit TrustedSoDContextV3.
func (m *V3AccordManager) AttestEvidenceV3(
	swarmID, gateID string,
	attester nex.Identity,
	payload nex.AttestPayload,
	height uint64,
	sodCtx nex.TrustedSoDContextV3,
) (*V3AccordRecord, nex.VerifiedEvidenceFact, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.VerifiedEvidenceFact{}, err
	}
	entry.mu.Lock()
	accord := entry.accord
	entry.mu.Unlock()

	fact, err := accord.AttestEvidenceV3(attester, payload, height, sodCtx)
	if err != nil {
		return nil, nex.VerifiedEvidenceFact{}, err
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.attestedFacts = append(entry.attestedFacts, fact)
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), fact, nil
}

// AttestEvidence cryptographically replays and records an upstream evidence attestation
// (TaskHandoffV3 or ProtocolV3EvidenceBundle) using the entry's TrustedSoDContextV3.
func (m *V3AccordManager) AttestEvidence(
	swarmID, gateID string,
	attester nex.Identity,
	payload nex.AttestPayload,
	height uint64,
) (*V3AccordRecord, nex.VerifiedEvidenceFact, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.VerifiedEvidenceFact{}, err
	}
	entry.mu.Lock()
	accord := entry.accord
	sodCtx := entry.sodCtx
	entry.mu.Unlock()

	fact, err := accord.AttestEvidenceV3(attester, payload, height, sodCtx)
	if err != nil {
		return nil, nex.VerifiedEvidenceFact{}, err
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.attestedFacts = append(entry.attestedFacts, fact)
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), fact, nil
}

// FreezeProposals canonically sorts Phase-1 options, computes FreezeOptionsCommitment,
// and atomically transitions the Accord from TwoPhaseOpenProposals to TwoPhaseSealedVoting.
func (m *V3AccordManager) FreezeProposals(
	swarmID, gateID string,
	authority nex.Identity,
	freezeTimestamp int64,
) (*V3AccordRecord, nex.FreezeOptionsCommitment, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.FreezeOptionsCommitment{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	ts := entry.nextTimestampLocked(freezeTimestamp)
	freeze, err := entry.accord.FreezeProposals(authority, ts)
	if err != nil {
		return nil, nex.FreezeOptionsCommitment{}, err
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), freeze, nil
}

// CastSealedBallot encrypts a voter's Phase-2 ballot using binary NXOR01 CDS94 proofs
// bound to FreezeOptionsCommitment (lock-free during Paillier encryption) and records it.
func (m *V3AccordManager) CastSealedBallot(
	swarmID, gateID string,
	voter nex.Identity,
	choices map[string]nex.BallotPosition,
	rationaleHash string,
	castAt int64,
) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(rationaleHash) == "" {
		rationaleHash = nex.Hash("v3-sealed-ballot")
	}

	entry.mu.Lock()
	if entry.accord.Phase() != nex.TwoPhaseSealedVoting {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhasePhase
	}
	freezePtr := entry.accord.FreezeCommitment()
	if freezePtr == nil {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhasePhase
	}
	bundle := entry.accord.Bundle()
	ts := entry.nextTimestampLocked(castAt)
	providerID := entry.providerID
	enforce := entry.enforceCustody
	entry.mu.Unlock()

	encStart := time.Now()
	ballot, err := nex.EncryptTwoPhaseSealedBallotWithProvider(providerID, enforce, bundle.Spec, *freezePtr, voter, choices, rationaleHash, ts)
	if err != nil {
		return nil, err
	}
	telemetry.Default().Nexum.ObservePaillierEncrypt(time.Since(encStart))

	return entry.castAndRecordBallot(ballot, false)
}

func (e *v3AccordEntry) castAndRecordBallot(ballot nex.TwoPhaseSealedBallot, updateLastTS bool) (*V3AccordRecord, error) {
	e.mu.Lock()
	accord := e.accord
	e.castingBallots++
	e.mu.Unlock()

	castErr := accord.CastSealedBallot(ballot)

	e.mu.Lock()
	defer e.mu.Unlock()
	e.castingBallots--
	if castErr != nil {
		return nil, castErr
	}
	e.ballotEpoch++
	if e.thresholdEnabled {
		e.snapshot = nil
		e.snapshotEpoch = 0
		clear(e.partials)
	}
	if updateLastTS && ballot.CastAt > e.lastTS {
		e.lastTS = ballot.CastAt
	}
	if !slices.Contains(e.votedActors, ballot.VoterID) {
		e.votedActors = append(e.votedActors, ballot.VoterID)
	}
	e.updatedAt = time.Now().UTC()
	return e.recordLocked(), nil
}

// SubmitSignedBallot verifies and records a pre-encrypted Phase-2 TwoPhaseSealedBallot,
// releasing entry.mu during CDS94 proof verification inside accord.CastSealedBallot.
func (m *V3AccordManager) SubmitSignedBallot(swarmID, gateID string, ballot nex.TwoPhaseSealedBallot) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	return entry.castAndRecordBallot(ballot, true)
}

// TallySingleAuthority runs homomorphic Paillier tallying with GMR equality proofs
// for non-threshold TwoPhaseSealedAccords without re-holding entry.mu or redundantly
// replaying the full bundle after Tally already proved correctness.
func (m *V3AccordManager) TallySingleAuthority(
	swarmID, gateID string,
	authority nex.Identity,
	talliedAt int64,
) (*V3AccordRecord, nex.TwoPhaseSealedAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.TwoPhaseSealedAccordBundle{}, err
	}
	entry.tallyMu.Lock()
	defer entry.tallyMu.Unlock()

	entry.mu.Lock()
	if entry.thresholdEnabled {
		entry.mu.Unlock()
		return nil, nex.TwoPhaseSealedAccordBundle{}, ErrV3ThresholdEnabled
	}
	if entry.singleBundle != nil && entry.accord.Phase() == nex.TwoPhaseTallied {
		rec := entry.recordLocked()
		bundle := *entry.singleBundle
		entry.mu.Unlock()
		return rec, bundle, nil
	}
	if entry.tallyKey == nil {
		entry.mu.Unlock()
		return nil, nex.TwoPhaseSealedAccordBundle{}, errors.New("missing single-host Paillier tally key")
	}
	ts := entry.nextTimestampLocked(talliedAt)
	accord := entry.accord
	tallyKey := entry.tallyKey
	providerID := entry.providerID
	enforce := entry.enforceCustody
	entry.mu.Unlock()

	tallyStart := time.Now()
	if _, err := nex.TallyTwoPhaseSealedAccordWithProvider(accord, providerID, enforce, authority, tallyKey, ts); err != nil {
		return nil, nex.TwoPhaseSealedAccordBundle{}, err
	}
	telemetry.Default().Nexum.ObservePaillierTally(time.Since(tallyStart))

	bundle := accord.Bundle()
	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.singleBundle = &bundle
	entry.offlineVerified = true
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), bundle, nil
}

// PrepareThresholdSnapshot freezes the homomorphic Phase-2 aggregate snapshot using
// only the public ThresholdPublicKey (zero private-key custody), releasing entry.mu during crypto.
func (m *V3AccordManager) PrepareThresholdSnapshot(swarmID, gateID string) (nex.TwoPhaseThresholdSnapshot, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nex.TwoPhaseThresholdSnapshot{}, err
	}
	return entry.getOrComputeThresholdSnapshot()
}

func (e *v3AccordEntry) getOrComputeThresholdSnapshot() (nex.TwoPhaseThresholdSnapshot, error) {
	for {
		e.mu.Lock()
		if !e.thresholdEnabled {
			e.mu.Unlock()
			return nex.TwoPhaseThresholdSnapshot{}, ErrV3ThresholdDisabled
		}
		if e.castingBallots == 0 && e.snapshot != nil && e.snapshotEpoch == e.ballotEpoch {
			snap := CloneThresholdSnapshot(*e.snapshot)
			e.mu.Unlock()
			return snap, nil
		}
		epoch := e.ballotEpoch
		accord := e.accord
		e.mu.Unlock()

		snap, err := nex.PrepareTwoPhaseThresholdSnapshotFromAccord(accord)
		if err != nil {
			return nex.TwoPhaseThresholdSnapshot{}, err
		}
		snapCopy := CloneThresholdSnapshot(snap)

		e.mu.Lock()
		if e.ballotEpoch == epoch && e.castingBallots == 0 {
			e.snapshot = &snapCopy
			e.snapshotEpoch = epoch
			e.updatedAt = time.Now().UTC()
			e.mu.Unlock()
			return snap, nil
		}
		if e.castingBallots == 0 && e.snapshot != nil && e.snapshotEpoch == e.ballotEpoch {
			cached := CloneThresholdSnapshot(*e.snapshot)
			e.mu.Unlock()
			return cached, nil
		}
		e.mu.Unlock()
		return snap, nil
	}
}

// NextPartialTimestamp allocates a monotonic nanosecond timestamp guaranteed to
// satisfy Nexum v3's strict partial ordering (>= FreezeTimestamp, >= max ballot CastAt)
// without holding any private share material.
func (m *V3AccordManager) NextPartialTimestamp(swarmID, gateID string) (int64, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return 0, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	ts := entry.nextTimestampLocked(0)
	bundle := entry.accord.Bundle()
	if bundle.Freeze != nil && ts < bundle.Freeze.FreezeTimestamp {
		ts = bundle.Freeze.FreezeTimestamp
	}
	for _, b := range bundle.Ballots {
		if ts < b.CastAt {
			ts = b.CastAt
		}
	}
	if ts > entry.lastTS {
		entry.lastTS = ts
	}
	return ts, nil
}

// SubmitThresholdPartial offline-verifies one authority's Ed25519-signed
// Chaum-Pedersen partial decryption against the frozen threshold snapshot and records it.
func (m *V3AccordManager) SubmitThresholdPartial(
	swarmID, gateID string,
	partial nex.TwoPhaseThresholdPartialDecryption,
) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}

	entry.mu.Lock()
	if !entry.thresholdEnabled {
		entry.mu.Unlock()
		return nil, ErrV3ThresholdDisabled
	}
	if entry.accord.Phase() != nex.TwoPhaseSealedVoting {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhasePhase
	}
	if _, dup := entry.partials[partial.AuthorityIndex]; dup {
		entry.mu.Unlock()
		return nil, nex.ErrThresholdDuplicateShare
	}
	bundle := entry.accord.Bundle()
	if partial.CreatedAt <= 0 || bundle.Freeze == nil || partial.CreatedAt < bundle.Freeze.FreezeTimestamp {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhaseTally
	}
	for _, b := range bundle.Ballots {
		if partial.CreatedAt < b.CastAt {
			entry.mu.Unlock()
			return nil, nex.ErrTwoPhaseTally
		}
	}
	accord := entry.accord
	entry.mu.Unlock()

	snap, err := entry.getOrComputeThresholdSnapshot()
	if err != nil {
		return nil, err
	}

	if err := nex.VerifyTwoPhaseThresholdPartialFromAccord(accord, snap, partial); err != nil {
		return nil, err
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.accord.Phase() != nex.TwoPhaseSealedVoting {
		return nil, nex.ErrTwoPhasePhase
	}
	if _, dup := entry.partials[partial.AuthorityIndex]; dup {
		return nil, nex.ErrThresholdDuplicateShare
	}
	if entry.snapshot == nil || entry.snapshot.AggregateDigest != snap.AggregateDigest {
		return nil, nex.ErrTwoPhaseTally
	}
	entry.partials[partial.AuthorityIndex] = partial
	if partial.CreatedAt > entry.lastTS {
		entry.lastTS = partial.CreatedAt
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), nil
}

// FinalizeThresholdTally combines >= t verified Chaum-Pedersen partial decryptions
// via Lagrange interpolation in the exponent (with zero single-host private-key
// custody) and transitions the Accord to TwoPhaseTallied without re-holding entry.mu
// or redundantly replaying full verification afterward.
func (m *V3AccordManager) FinalizeThresholdTally(
	swarmID, gateID string,
	talliedAt int64,
) (*V3AccordRecord, nex.TwoPhaseThresholdAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.TwoPhaseThresholdAccordBundle{}, err
	}
	entry.tallyMu.Lock()
	defer entry.tallyMu.Unlock()

	entry.mu.Lock()
	if !entry.thresholdEnabled {
		entry.mu.Unlock()
		return nil, nex.TwoPhaseThresholdAccordBundle{}, ErrV3ThresholdDisabled
	}
	if entry.thresholdBundle != nil && entry.accord.Phase() == nex.TwoPhaseTallied {
		rec := entry.recordLocked()
		thBundle := *entry.thresholdBundle
		entry.mu.Unlock()
		return rec, thBundle, nil
	}

	accord := entry.accord
	partials := make([]nex.TwoPhaseThresholdPartialDecryption, 0, len(entry.partials))
	for _, p := range entry.partials {
		partials = append(partials, p)
	}
	entry.mu.Unlock()

	slices.SortFunc(partials, func(a, b nex.TwoPhaseThresholdPartialDecryption) int {
		if a.AuthorityIndex < b.AuthorityIndex {
			return -1
		}
		if a.AuthorityIndex > b.AuthorityIndex {
			return 1
		}
		return 0
	})

	tallyStart := time.Now()
	thBundle, err := nex.FinalizeTwoPhaseThresholdTallyFromAccord(
		accord,
		partials,
		talliedAt,
	)
	if err != nil {
		return nil, nex.TwoPhaseThresholdAccordBundle{}, err
	}
	telemetry.Default().Nexum.ObservePaillierTally(time.Since(tallyStart))

	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.thresholdBundle = &thBundle
	entry.offlineVerified = true
	if thBundle.ThresholdTally != nil && thBundle.ThresholdTally.TalliedAt > entry.lastTS {
		entry.lastTS = thBundle.ThresholdTally.TalliedAt
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), thBundle, nil
}

// VerifyAccord performs complete pure public-key offline verification of the
// terminal v3 Accord bundle via VerifiedProofCache (proof.VerifyTwoPhaseThresholdAccordCached
// when threshold-enabled, proof.VerifyTwoPhaseSealedAccordCached otherwise).
func (m *V3AccordManager) VerifyAccord(swarmID, gateID string) error {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return err
	}
	entry.mu.Lock()
	thresholdEnabled := entry.thresholdEnabled
	thBundle := entry.thresholdBundle
	singleBundle := entry.singleBundle
	if !thresholdEnabled && singleBundle == nil {
		b := entry.accord.Bundle()
		singleBundle = &b
	}
	entry.mu.Unlock()

	if thresholdEnabled {
		if thBundle == nil {
			return nex.ErrTwoPhaseTally
		}
		return proof.VerifyTwoPhaseThresholdAccordCached(proof.DefaultProofCache(), *thBundle)
	}
	if singleBundle == nil {
		return nex.ErrTwoPhaseTally
	}
	return proof.VerifyTwoPhaseSealedAccordCached(proof.DefaultProofCache(), *singleBundle)
}

// ExportBundle returns a detached portable TwoPhaseSealedAccordBundle for gateID.
func (m *V3AccordManager) ExportBundle(swarmID, gateID string) (nex.TwoPhaseSealedAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nex.TwoPhaseSealedAccordBundle{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.singleBundle != nil {
		return *entry.singleBundle, nil
	}
	return entry.accord.Bundle(), nil
}

// ExportThresholdBundle returns a detached portable TwoPhaseThresholdAccordBundle for gateID.
func (m *V3AccordManager) ExportThresholdBundle(swarmID, gateID string) (nex.TwoPhaseThresholdAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nex.TwoPhaseThresholdAccordBundle{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if !entry.thresholdEnabled {
		return nex.TwoPhaseThresholdAccordBundle{}, ErrV3ThresholdDisabled
	}
	if entry.thresholdBundle == nil {
		return nex.TwoPhaseThresholdAccordBundle{}, nex.ErrTwoPhaseTally
	}
	return *entry.thresholdBundle, nil
}

// Record returns a detached V3AccordRecord snapshot for gateID.
func (m *V3AccordManager) Record(swarmID, gateID string) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.recordLocked(), nil
}

// HasSingleHostTallyKey reports whether a single-host SealedTallyKey is held for gateID
// (always false for threshold-enabled Accords).
func (m *V3AccordManager) HasSingleHostTallyKey(swarmID, gateID string) bool {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return false
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.tallyKey != nil
}

// DeleteAccord removes an Accord registration and clears any tally key reference.
func (m *V3AccordManager) DeleteAccord(swarmID, gateID string) {
	if m == nil {
		return
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return
	}
	key := v3AccordKey(swarmID, gID)
	m.mu.Lock()
	entry := m.accords[key]
	delete(m.accords, key)
	m.mu.Unlock()
	if entry != nil {
		entry.mu.Lock()
		if entry.tallyKey != nil {
			entry.tallyKey.Wipe()
			entry.tallyKey = nil
		}
		entry.mu.Unlock()
	}
}

// WipeSingleTallyKey zeroes and clears the single-host tally key once terminal
// tally results are durably persisted.
func (m *V3AccordManager) WipeSingleTallyKey(swarmID, gateID string) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return
	}
	entry.mu.Lock()
	if entry.tallyKey != nil {
		entry.tallyKey.Wipe()
		entry.tallyKey = nil
	}
	entry.mu.Unlock()
}

func (e *v3AccordEntry) recordLocked() *V3AccordRecord {
	bundle := e.accord.Bundle()
	var opts []nex.AccordOption
	if bundle.Freeze != nil {
		opts = slices.Clone(bundle.Freeze.Options)
	} else {
		opts = make([]nex.AccordOption, 0, len(bundle.Spec.GenesisOptions)+len(bundle.Proposals))
		opts = append(opts, bundle.Spec.GenesisOptions...)
		for _, p := range bundle.Proposals {
			opts = append(opts, p.Option)
		}
	}

	partialIndices := make([]int, 0, len(e.partials))
	for idx := range e.partials {
		partialIndices = append(partialIndices, idx)
	}
	slices.Sort(partialIndices)

	rec := &V3AccordRecord{
		SwarmID:                 e.swarmID,
		GateID:                  e.gateID,
		AccordID:                e.accordID,
		SpecDigest:              e.specDigest,
		Privacy:                 e.privacy,
		ThresholdEnabled:        e.thresholdEnabled,
		Threshold:               e.threshold,
		TotalAuthorities:        len(bundle.Spec.ThresholdAuthorities),
		ThresholdAuthorities:    CloneThresholdAuthorities(bundle.Spec.ThresholdAuthorities),
		HasSingleHostTallyKey:   e.tallyKey != nil,
		ZeroSingleHostCustody:   e.zeroSingleHostCustody,
		CustodyMode:             e.custodyMode,
		ProviderIdentity:        e.providerIdentity,
		EnforceCustody:          e.enforceCustody,
		Phase:                   e.accord.Phase(),
		Options:                 opts,
		ProposalCount:           len(bundle.Proposals),
		AttestedEvidence:        slices.Clone(e.attestedFacts),
		Freeze:                  bundle.Freeze,
		BallotCount:             len(bundle.Ballots),
		VotedActors:             slices.Clone(e.votedActors),
		PartialCount:            len(e.partials),
		PartialAuthorityIndices: partialIndices,
		OfflineVerified:         e.offlineVerified,
		CreatedAt:               e.createdAt,
		UpdatedAt:               e.updatedAt,
	}
	if e.snapshot != nil {
		s := CloneThresholdSnapshot(*e.snapshot)
		rec.Snapshot = &s
	}
	if e.singleBundle != nil && e.singleBundle.Tally != nil {
		tr := *e.singleBundle.Tally
		rec.SingleTally = &tr
		rec.WinningOptionID = tr.WinningOptionID
		rec.DeadlockReason = tr.DeadlockReason
		rec.OptionTallies = slices.Clone(tr.OptionTallies)
	} else if bundle.Tally != nil {
		tr := *bundle.Tally
		rec.SingleTally = &tr
		rec.WinningOptionID = tr.WinningOptionID
		rec.DeadlockReason = tr.DeadlockReason
		rec.OptionTallies = slices.Clone(tr.OptionTallies)
	}
	if e.thresholdBundle != nil && e.thresholdBundle.ThresholdTally != nil {
		tr := *e.thresholdBundle.ThresholdTally
		rec.ThresholdTally = &tr
		rec.WinningOptionID = tr.WinningOptionID
		rec.DeadlockReason = tr.DeadlockReason
		rec.OptionTallies = slices.Clone(tr.OptionTallies)
	}
	return rec
}

func CloneThresholdSnapshot(in nex.TwoPhaseThresholdSnapshot) nex.TwoPhaseThresholdSnapshot {
	out := in
	if len(in.Aggregates) > 0 {
		out.Aggregates = make([]nex.TwoPhaseThresholdOptionAggregate, len(in.Aggregates))
		for i, a := range in.Aggregates {
			ca := nex.TwoPhaseThresholdOptionAggregate{
				OptionID:        a.OptionID,
				ApproveCountCT:  slices.Clone(a.ApproveCountCT),
				ApproveWeightCT: slices.Clone(a.ApproveWeightCT),
				DissentCountCT:  slices.Clone(a.DissentCountCT),
				DissentWeightCT: slices.Clone(a.DissentWeightCT),
			}
			if len(a.RoleAggregates) > 0 {
				ca.RoleAggregates = make([]nex.TwoPhaseThresholdRoleAggregate, len(a.RoleAggregates))
				for j, ra := range a.RoleAggregates {
					ca.RoleAggregates[j] = nex.TwoPhaseThresholdRoleAggregate{
						Role:            ra.Role,
						ApproveCountCT:  slices.Clone(ra.ApproveCountCT),
						ApproveWeightCT: slices.Clone(ra.ApproveWeightCT),
					}
				}
			}
			out.Aggregates[i] = ca
		}
	}
	return out
}

package custody

import (
	"errors"
	"os"
	"runtime"
	"strings"
)

// EnvFariCustody controls the Fari 4 custody execution posture (`off|shadow|enforce`).
// All three modes stay on native V3; the setting controls Fari custody enforcement,
// not protocol generation selection.
const EnvFariCustody = "NECTERE_FARI_CUSTODY"

// RuntimeMode selects how Fari 4 custody checks are applied for an Accord.
type RuntimeMode string

const (
	ModeOff     RuntimeMode = "off"
	ModeShadow  RuntimeMode = "shadow"
	ModeEnforce RuntimeMode = "enforce"
)

// ParseRuntimeMode strictly parses NECTERE_FARI_CUSTODY. Empty defaults to
// ModeOff; any unknown value fails closed.
func ParseRuntimeMode(raw string) (RuntimeMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(ModeOff):
		return ModeOff, nil
	case string(ModeShadow):
		return ModeShadow, nil
	case string(ModeEnforce):
		return ModeEnforce, nil
	default:
		return "", ErrInvalidCustodyMode
	}
}

// RuntimeModeFromEnv reads and strictly validates NECTERE_FARI_CUSTODY.
func RuntimeModeFromEnv() (RuntimeMode, error) {
	return ParseRuntimeMode(os.Getenv(EnvFariCustody))
}

// modeRank orders runtime enforcement strictness: off(0) < shadow(1) < enforce(2).
func modeRank(m RuntimeMode) int {
	switch m {
	case ModeOff:
		return 0
	case ModeShadow:
		return 1
	case ModeEnforce:
		return 2
	default:
		return -1
	}
}

// PrivacyMode identifies the native V3 Accord privacy mode.
type PrivacyMode string

const (
	PrivacyPublic            PrivacyMode = "public"
	PrivacyTwoPhaseSealed    PrivacyMode = "two_phase_sealed"
	PrivacyThresholdPaillier PrivacyMode = "threshold_paillier"
)

// ScopePhase tracks the lifecycle phase of a custody scope.
type ScopePhase string

const (
	PhaseProvisional    ScopePhase = "provisional"
	PhaseSetup          ScopePhase = "setup"
	PhaseVoting         ScopePhase = "voting"
	PhaseSnapshotFrozen ScopePhase = "snapshot_frozen"
	PhaseTallied        ScopePhase = "tallied"
	PhasePublished      ScopePhase = "published"
	PhaseClosed         ScopePhase = "closed"
)

// CloseReason classifies why a custody scope was revoked and cleaned up.
type CloseReason string

const (
	CloseReasonCompleted       CloseReason = "completed"
	CloseReasonCancelled       CloseReason = "cancelled"
	CloseReasonTerminalFailure CloseReason = "terminal_failure"
	CloseReasonExpired         CloseReason = "expired"
	CloseReasonDeleted         CloseReason = "deleted"
	CloseReasonShutdown        CloseReason = "shutdown"
	CloseReasonSetupAborted    CloseReason = "setup_aborted"
)

// ResultCategory is a stable, non-sensitive classification safe for telemetry
// and shadow comparisons (never carries gate, member, or ballot payloads).
type ResultCategory string

const (
	CategoryOK                 ResultCategory = "ok"
	CategoryUnsupportedProfile ResultCategory = "unsupported_profile"
	CategoryInvalidParams      ResultCategory = "invalid_params"
	CategoryProviderBlocked    ResultCategory = "provider_blocked"
	CategoryPhaseMismatch      ResultCategory = "phase_mismatch"
	CategoryStaleHandle        ResultCategory = "stale_handle"
	CategoryConflictingReceipt ResultCategory = "conflicting_receipt"
	CategoryUnauthorizedRetry  ResultCategory = "unauthorized_retry"
	CategoryMissingCustody     ResultCategory = "missing_custody"
	CategoryScopeRevoked       ResultCategory = "scope_revoked"
	CategoryVerificationFailed ResultCategory = "verification_failed"
	CategoryBackendError       ResultCategory = "backend_error"
)

// ProviderProfile identifies the security review posture of an HE backend.
type ProviderProfile string

const (
	ProviderProfileReferenceUnreviewed ProviderProfile = "reference_unreviewed"
	ProviderProfileHardenedCTReviewed  ProviderProfile = "hardened_ct_reviewed"
	ProviderIDReferenceMathBig                         = "nexum/he/mathbig-ref"
	defaultReferenceProviderRevision                   = "mathbig-ref-v1"
)

// SecretOp identifies individual secret-bearing homomorphic operations
// (matching nex.HESecretOp / he.SecretOp).
type SecretOp uint32

const (
	OpPaillierKeyGen SecretOp = 1 << iota
	OpPaillierEncrypt
	OpPaillierProveBit
	OpPaillierDecrypt
	OpPaillierDecryptAndProve
	OpPaillierProveEqual
	OpThresholdKeyGen
	OpThresholdShareVerify
	OpThresholdPartialDecrypt
	OpAllSecret = OpPaillierKeyGen | OpPaillierEncrypt | OpPaillierProveBit |
		OpPaillierDecrypt | OpPaillierDecryptAndProve | OpPaillierProveEqual |
		OpThresholdKeyGen | OpThresholdShareVerify | OpThresholdPartialDecrypt
)

// Stable provider blocker codes matching nex.HEBlocker*.
const (
	BlockerUnsupportedPrivacyMode   = "unsupported_privacy_mode"
	BlockerProviderNotRegistered    = "provider_not_registered"
	BlockerProviderUnreviewed       = "provider_unreviewed"
	BlockerProviderRevisionMismatch = "provider_revision_mismatch"
	BlockerProviderPlatformUnsupp   = "provider_platform_unsupported"
	BlockerProviderWidthUnsupported = "provider_width_unsupported"
	BlockerProviderOpUncovered      = "provider_op_uncovered"
	BlockerProviderMismatch         = "provider_mismatch"
)

// Coarse, non-sensitive error sentinels (never embed raw key bytes or handle internals).
var (
	ErrInvalidCustodyMode          = errors.New("custody: invalid NECTERE_FARI_CUSTODY mode")
	ErrUnsupportedPrivacyMode      = errors.New("custody: unsupported or retired privacy mode")
	ErrInvalidParams               = errors.New("custody: invalid modulus or threshold parameters")
	ErrPinMismatch                 = errors.New("custody: gate pin mismatch or missing pin")
	ErrProviderNotRegistered       = errors.New("custody: provider not registered")
	ErrProviderNotReviewed         = errors.New("custody: provider lacks independent constant-time review for enforce mode")
	ErrProviderRevisionMismatch    = errors.New("custody: provider revision mismatch")
	ErrProviderPlatformUnsupported = errors.New("custody: provider platform unsupported")
	ErrProviderWidthUnsupported    = errors.New("custody: provider modulus or threshold width unsupported")
	ErrProviderOpUncovered         = errors.New("custody: provider does not cover required secret operations")
	ErrProviderMismatch            = errors.New("custody: provider identity mismatch")
	ErrScopeNotFound               = errors.New("custody: scope not found")
	ErrScopeAlreadyBound           = errors.New("custody: scope already bound to an accord")
	ErrScopeNotBound               = errors.New("custody: scope not bound to an accord")
	ErrScopeRevoked                = errors.New("custody: scope revoked or closed")
	ErrGateAlreadyExists           = errors.New("custody: gate already exists")
	ErrHostShuttingDown            = errors.New("custody: host shutting down")
	ErrStaleHandle                 = errors.New("custody: stale or consumed custody handle")
	ErrHandleInUse                 = errors.New("custody: custody handle already reserved by in-flight operation")
	ErrHandleScopeMismatch         = errors.New("custody: handle scope mismatch")
	ErrHandleKindMismatch          = errors.New("custody: handle kind mismatch")
	ErrHandleNotSerializable       = errors.New("custody: handle cannot be serialized")
	ErrPhaseMismatch               = errors.New("custody: scope phase does not allow operation")
	ErrStaleEpoch                  = errors.New("custody: stale ballot epoch")
	ErrAggregateMismatch           = errors.New("custody: snapshot aggregate digest mismatch")
	ErrAuthorityMismatch           = errors.New("custody: caller does not match handle authority")
	ErrPermitMismatch              = errors.New("custody: operation permit mismatch")
	ErrInvalidOperationContext     = errors.New("custody: operation receipt requires caller and request digest")
	ErrUnauthorizedRetry           = errors.New("custody: retry caller does not match committed receipt")
	ErrConflictingReceipt          = errors.New("custody: operation id reused with conflicting request")
	ErrSetupGuardClosed            = errors.New("custody: setup guard already committed or aborted")
	ErrSetupIncomplete             = errors.New("custody: dealer setup has undetached shares remaining")
	ErrMissingBackend              = errors.New("custody: required backend callback not configured")
	ErrVerificationFailed          = errors.New("custody: cryptographic verification failed")
	ErrBackendErrorFallback        = errors.New("custody: clean failure without diagnostic")
)

// CategorizeError maps a custody error to its stable non-sensitive ResultCategory.
func CategorizeError(err error) ResultCategory {
	if err == nil {
		return CategoryOK
	}
	switch {
	case errors.Is(err, ErrInvalidCustodyMode), errors.Is(err, ErrUnsupportedPrivacyMode), errors.Is(err, ErrPinMismatch):
		return CategoryUnsupportedProfile
	case errors.Is(err, ErrInvalidParams):
		return CategoryInvalidParams
	case errors.Is(err, ErrProviderNotRegistered), errors.Is(err, ErrProviderNotReviewed),
		errors.Is(err, ErrProviderRevisionMismatch), errors.Is(err, ErrProviderPlatformUnsupported),
		errors.Is(err, ErrProviderWidthUnsupported), errors.Is(err, ErrProviderOpUncovered),
		errors.Is(err, ErrProviderMismatch):
		return CategoryProviderBlocked
	case errors.Is(err, ErrPhaseMismatch):
		return CategoryPhaseMismatch
	case errors.Is(err, ErrStaleHandle), errors.Is(err, ErrHandleInUse),
		errors.Is(err, ErrHandleScopeMismatch), errors.Is(err, ErrHandleKindMismatch),
		errors.Is(err, ErrStaleEpoch), errors.Is(err, ErrAggregateMismatch),
		errors.Is(err, ErrPermitMismatch):
		return CategoryStaleHandle
	case errors.Is(err, ErrConflictingReceipt):
		return CategoryConflictingReceipt
	case errors.Is(err, ErrUnauthorizedRetry), errors.Is(err, ErrAuthorityMismatch):
		return CategoryUnauthorizedRetry
	case errors.Is(err, ErrScopeNotFound), errors.Is(err, ErrMissingBackend), errors.Is(err, ErrSetupIncomplete):
		return CategoryMissingCustody
	case errors.Is(err, ErrScopeRevoked), errors.Is(err, ErrHostShuttingDown), errors.Is(err, ErrSetupGuardClosed):
		return CategoryScopeRevoked
	case errors.Is(err, ErrVerificationFailed):
		return CategoryVerificationFailed
	default:
		return CategoryBackendError
	}
}

// ProviderIdentity immutably identifies an HE backend implementation.
type ProviderIdentity struct {
	ID       string          `json:"id"`
	Revision string          `json:"revision"`
	Profile  ProviderProfile `json:"profile"`
}

func (id ProviderIdentity) IsZero() bool {
	return id.ID == "" && id.Revision == "" && id.Profile == ""
}

func (id ProviderIdentity) Valid() bool {
	return id.ID != "" && id.Revision != "" &&
		(id.Profile == ProviderProfileReferenceUnreviewed || id.Profile == ProviderProfileHardenedCTReviewed)
}

func (id ProviderIdentity) Equal(other ProviderIdentity) bool { return id == other }

// ProviderReadiness reports provider capabilities and enforcement eligibility.
type ProviderReadiness struct {
	Identity            ProviderIdentity `json:"identity"`
	EnforceEligible     bool             `json:"enforce_eligible"`
	BlockerCode         string           `json:"blocker_code,omitempty"`
	MinModulusBits      int              `json:"min_modulus_bits"`
	MaxModulusBits      int              `json:"max_modulus_bits"`
	MaxThresholdParties int              `json:"max_threshold_parties"`
	Platform            string           `json:"platform"`
}

// ProviderRequirement describes the privacy mode, secret operations, widths,
// and enforcement posture required for a custody scope.
type ProviderRequirement struct {
	Privacy           PrivacyMode
	LocalCustody      bool
	LocalVoterEncrypt bool
	RequiredOps       SecretOp
	ModulusBits       int
	Threshold         int
	Total             int
	RuntimeMode       RuntimeMode
}

// RequiredSecretOps derives the required secret-bearing HE operations.
// Pure public and external zero-secret threshold modes require zero secret ops;
// retired V2 (`sealed_paillier`) and unknown modes fail closed.
func (req ProviderRequirement) RequiredSecretOps() (SecretOp, error) {
	switch req.Privacy {
	case PrivacyPublic:
		if req.RequiredOps != 0 {
			return 0, ErrUnsupportedPrivacyMode
		}
		return 0, nil
	case PrivacyTwoPhaseSealed:
		if req.RequiredOps != 0 {
			return req.RequiredOps, nil
		}
		var ops SecretOp
		if req.LocalCustody {
			ops |= OpPaillierKeyGen | OpPaillierDecryptAndProve
		}
		if req.LocalVoterEncrypt {
			ops |= OpPaillierEncrypt | OpPaillierProveBit
		}
		return ops, nil
	case PrivacyThresholdPaillier:
		if req.RequiredOps != 0 {
			return req.RequiredOps, nil
		}
		var ops SecretOp
		if req.LocalCustody {
			ops |= OpThresholdKeyGen | OpThresholdShareVerify | OpThresholdPartialDecrypt
		}
		if req.LocalVoterEncrypt {
			ops |= OpPaillierEncrypt | OpPaillierProveBit
		}
		return ops, nil
	default:
		return 0, ErrUnsupportedPrivacyMode
	}
}

// ProviderGate validates HE backend capabilities and independent constant-time
// review attestations before admission or key allocation.
type ProviderGate interface {
	ValidateReadiness(providerID string, req ProviderRequirement) (ProviderReadiness, error)
}

// ProviderGateFunc adapts a function to ProviderGate.
type ProviderGateFunc func(providerID string, req ProviderRequirement) (ProviderReadiness, error)

func (fn ProviderGateFunc) ValidateReadiness(providerID string, req ProviderRequirement) (ProviderReadiness, error) {
	return fn(providerID, req)
}

// ReferenceProviderIdentity returns the immutable identity of the built-in
// unreviewed Go math/big reference backend.
func ReferenceProviderIdentity() ProviderIdentity {
	return ProviderIdentity{
		ID:       ProviderIDReferenceMathBig,
		Revision: defaultReferenceProviderRevision,
		Profile:  ProviderProfileReferenceUnreviewed,
	}
}

// ReferenceProviderGate implements the default fail-closed provider review gate:
// public and external zero-secret modes succeed without a private provider,
// off/shadow allow the unreviewed reference backend for isolated testing, and
// enforce fails closed with ErrProviderNotReviewed for any secret-bearing op.
func ReferenceProviderGate() ProviderGate {
	return ProviderGateFunc(func(providerID string, req ProviderRequirement) (ProviderReadiness, error) {
		plat := runtime.GOOS + "/" + runtime.GOARCH
		ops, err := req.RequiredSecretOps()
		if err != nil {
			return ProviderReadiness{BlockerCode: BlockerUnsupportedPrivacyMode, Platform: plat}, err
		}
		if ops == 0 {
			return ProviderReadiness{EnforceEligible: true, Platform: plat}, nil
		}
		id := strings.TrimSpace(providerID)
		if id != "" && id != ProviderIDReferenceMathBig {
			return ProviderReadiness{BlockerCode: BlockerProviderNotRegistered, Platform: plat}, ErrProviderNotRegistered
		}
		readiness := ProviderReadiness{
			Identity:            ReferenceProviderIdentity(),
			EnforceEligible:     false,
			BlockerCode:         BlockerProviderUnreviewed,
			MinModulusBits:      int(custodyMinModulusBits),
			MaxModulusBits:      int(custodyMaxModulusBits),
			MaxThresholdParties: int(custodyMaxAuthorities),
			Platform:            plat,
		}
		bits := req.ModulusBits
		if bits == 0 {
			bits = int(custodyMinModulusBits)
		}
		if bits < int(custodyMinModulusBits) || bits > int(custodyMaxModulusBits) || bits%2 != 0 {
			readiness.BlockerCode = BlockerProviderWidthUnsupported
			return readiness, ErrProviderWidthUnsupported
		}
		if req.Privacy == PrivacyThresholdPaillier && req.LocalCustody {
			if req.Threshold < int(custodyMinAuthorities) || req.Threshold > req.Total || req.Total > int(custodyMaxAuthorities) {
				readiness.BlockerCode = BlockerProviderWidthUnsupported
				return readiness, ErrProviderWidthUnsupported
			}
		}
		if req.RuntimeMode == ModeEnforce {
			return readiness, ErrProviderNotReviewed
		}
		return readiness, nil
	})
}

// GatePin captures the immutable per-gate custody posture persisted at admission.
type GatePin struct {
	RuntimeMode    RuntimeMode      `json:"runtime_mode"`
	CustodyABI     string           `json:"custody_abi"`
	CustodyProfile string           `json:"custody_profile"`
	SourceSHA256   string           `json:"source_sha256"`
	Privacy        PrivacyMode      `json:"privacy"`
	LocalCustody   bool             `json:"local_custody"`
	Provider       ProviderIdentity `json:"provider,omitempty"`
}

// Validate checks that pin is structurally complete and matches the compiled driver ABI.
func (p GatePin) Validate() error {
	if _, err := ParseRuntimeMode(string(p.RuntimeMode)); err != nil || p.RuntimeMode == "" {
		return ErrPinMismatch
	}
	if p.CustodyABI != CustodyABI || p.CustodyProfile != CustodyProfile || p.SourceSHA256 != SourceSHA256 {
		return ErrPinMismatch
	}
	switch p.Privacy {
	case PrivacyPublic, PrivacyTwoPhaseSealed, PrivacyThresholdPaillier:
	default:
		return ErrPinMismatch
	}
	if p.LocalCustody && !p.Provider.Valid() {
		return ErrPinMismatch
	}
	return nil
}

// DealerResource abstracts the linear threshold dealer obligation owned by Host / SetupGuard.
type DealerResource interface {
	ProviderIdentity() ProviderIdentity
	Remaining() int
	PublicBundle() (any, error)
	DetachShare(actor string) (ShareCustodian, error)
	Abort()
}

// ShareCustodian abstracts one authority's isolated threshold share custodian.
type ShareCustodian interface {
	ProviderIdentity() ProviderIdentity
	Actor() string
	Index() int
	ComputePartial(snap any) (any, error)
	Wipe()
}

// TallyKeyResource abstracts a single-authority Paillier tally key resource.
type TallyKeyResource interface {
	ProviderIdentity() ProviderIdentity
	Bits() int
	PublicBundle() (any, error)
	DecryptTally(snap any) (any, error)
	Wipe()
}

// SetupBackendRequest carries validated parameters for threshold dealer setup.
type SetupBackendRequest struct {
	SwarmID     string
	GateID      string
	AccordID    string
	ProviderID  string
	Bits        int
	Threshold   int
	Total       int
	Authorities []string
	Enforce     bool
}

// SingleKeyBackendRequest carries validated parameters for single-authority key setup.
type SingleKeyBackendRequest struct {
	SwarmID    string
	GateID     string
	AccordID   string
	ProviderID string
	Bits       int
	Enforce    bool
}

// Backend supplies the cryptographic operations executed outside the host table mutex.
type Backend struct {
	BeginSetup       func(req SetupBackendRequest) (DealerResource, error)
	FinishSetup      func(dealer DealerResource, actors []string) (publicBundle any, custodians map[string]ShareCustodian, err error)
	Contribute       func(cust ShareCustodian, snap any) (partial any, reusable bool, err error)
	VerifyCiphertext func(ct any, bundle any) (any, error)
	VerifyShareProof func(proof any, snap any, bundle any) (any, error)
	CombineTally     func(snap any, bundle any) (any, error)
	BeginTallyKey    func(req SingleKeyBackendRequest) (TallyKeyResource, error)
	DecryptTally     func(key TallyKeyResource, snap any) (any, error)
	VerifyTally      func(plaintextTally any, bundle any) (any, error)
	ReleaseTally     func(verifiedTally any, audience string) (any, error)
}

// ShadowEvalRequest carries public-only inputs for shadow policy comparison.
type ShadowEvalRequest struct {
	Privacy           PrivacyMode
	LocalCustody      bool
	LocalVoterEncrypt bool
	ModulusBits       int
	Threshold         int
	Total             int
	ProviderID        string
	ObservedCategory  ResultCategory
}

// ShadowEvalResult reports the shadow comparison outcome without invoking any
// secret-bearing operation.
type ShadowEvalResult struct {
	ExpectedCategory ResultCategory
	ObservedCategory ResultCategory
	Matched          bool
	UsesLocalSecrets bool
	IsThreshold      bool
	NeedsDealer      bool
	NeedsSingleKey   bool
	BlockerCode      string
}

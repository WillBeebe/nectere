package modelguide

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/internal/eligpolicy"
)

// EligibilitySchema identifies the versioned model eligibility facts contract.
const EligibilitySchema = "fari/model-eligibility/v1"

// Canonical domain identifiers for model eligibility evaluation.
const (
	DomainGeneral  = "general"
	DomainCode     = "code"
	DomainDocs     = "docs"
	DomainML       = "ml"
	DomainSecurity = "security"
	DomainSystems  = "systems"
)

// Canonical operation identifiers for model eligibility evaluation.
const (
	OpRead   = "read"
	OpPlan   = "plan"
	OpDesign = "design"
	OpReview = "review"
	OpWrite  = "write"
	OpDecide = "decide"
)

// Canonical risk levels for monotonic scope propagation.
const (
	RiskLow      = "low"
	RiskMedium   = "medium"
	RiskHigh     = "high"
	RiskCritical = "critical"
)

// Stable 8-row fail-closed eligibility outcome tokens.
const (
	OutcomeHoldUnresolvedFacts = "hold:unresolved_facts"
	OutcomeDenyDomainExclusion = "deny:domain_exclusion"
	OutcomeDenyAuthority       = "deny:authority"
	OutcomeHoldMissingParent   = "hold:missing_parent"
	OutcomeDenyExistingPolicy  = "deny:existing_policy"
	OutcomeHoldUnattested      = "hold:unattested"
	OutcomeHoldUnavailable     = "hold:unavailable"
	OutcomeAllow               = "allow"
)

// AuthorityFacts describes the role and write/authorizing authority of the assignment.
type AuthorityFacts struct {
	Role               string `json:"role"`
	ReadOnly           bool   `json:"read_only"`
	ExplorerOnly       bool   `json:"explorer_only,omitempty"`
	AuthorizingOrWrite bool   `json:"authorizing_or_write,omitempty"`
	EligibleRole       bool   `json:"eligible_role"`
}

// ProtectedScope captures protected domain and sensitivity attributes.
// Scope propagation is monotonic: ML involvement and read-only restrictions
// can never be subtracted.
type ProtectedScope struct {
	Domains    []string `json:"domains,omitempty"`
	TouchesML  bool     `json:"touches_ml,omitempty"`
	Classified bool     `json:"classified"`
	ReadOnly   bool     `json:"read_only"`
	Risk       string   `json:"risk,omitempty"`
	MLUnknown  bool     `json:"ml_unknown,omitempty"`
}

// Union returns the monotonic union of s and child.
// ML flags and domains only grow; ReadOnly only tightens to true;
// Classified remains true only when both scopes are classified.
func (s ProtectedScope) Union(child ProtectedScope) ProtectedScope {
	domainSet := make(map[string]struct{}, len(s.Domains)+len(child.Domains))
	for _, d := range s.Domains {
		if d != "" {
			domainSet[d] = struct{}{}
		}
	}
	for _, d := range child.Domains {
		if d != "" {
			domainSet[d] = struct{}{}
		}
	}
	merged := make([]string, 0, len(domainSet))
	for d := range domainSet {
		merged = append(merged, d)
	}
	slices.Sort(merged)

	return ProtectedScope{
		Domains:    merged,
		TouchesML:  s.TouchesML || child.TouchesML || slices.Contains(merged, DomainML),
		Classified: s.Classified && child.Classified,
		ReadOnly:   s.ReadOnly || child.ReadOnly,
		Risk:       maxRisk(s.Risk, child.Risk),
		MLUnknown:  s.MLUnknown || child.MLUnknown,
	}
}

func maxRisk(a, b string) string {
	rank := func(r string) int {
		switch r {
		case RiskLow:
			return 1
		case RiskMedium:
			return 2
		case RiskHigh:
			return 3
		case RiskCritical:
			return 4
		default:
			return 0
		}
	}
	ra, rb := rank(a), rank(b)
	if ra == 0 {
		return b
	}
	if rb == 0 || ra >= rb {
		return a
	}
	return b
}

// ProvenanceFacts records verified model identity, source/origin, and attestation state.
type ProvenanceFacts struct {
	Source            string `json:"source"`
	Origin            string `json:"origin"`
	Classified        bool   `json:"classified"`
	IdentityVerified  bool   `json:"identity_verified"`
	CanonicalModelID  string `json:"canonical_model_id"`
	RequestedName     string `json:"requested_name,omitempty"`
	AliasOnly         bool   `json:"alias_only,omitempty"`
	AliasMismatch     bool   `json:"alias_mismatch,omitempty"`
	EffortMismatch    bool   `json:"effort_mismatch,omitempty"`
	Remote            bool   `json:"remote,omitempty"`
	PeerVerified      bool   `json:"peer_verified,omitempty"`
	BoundaryAvailable bool   `json:"boundary_available,omitempty"`
	MixedChain        bool   `json:"mixed_chain,omitempty"`
	EvidenceChanged   bool   `json:"evidence_changed,omitempty"`
}

// ParentLinkage records upstream lineage and validation requirements for explorer roles.
type ParentLinkage struct {
	Revision                    string         `json:"revision,omitempty"`
	Accepted                    bool           `json:"accepted"`
	Trusted                     bool           `json:"trusted"`
	Current                     bool           `json:"current"`
	Scopes                      ProtectedScope `json:"scopes"`
	BoundedContract             bool           `json:"bounded_contract"`
	IndependentTrustedValidator bool           `json:"independent_trusted_validator"`
}

// PolicyFacts carries policy digest, staleness, and existing-policy constraints.
type PolicyFacts struct {
	PolicySHA          string `json:"policy_sha256"`
	ExpectedPolicySHA  string `json:"expected_policy_sha256,omitempty"`
	PolicyStale        bool   `json:"policy_stale,omitempty"`
	CatalogConflict    bool   `json:"catalog_conflict,omitempty"`
	ConstraintsOK      bool   `json:"constraints_ok"`
	DataRestricted     bool   `json:"data_restricted,omitempty"`
	ScopeViolation     bool   `json:"scope_violation,omitempty"`
	QuorumConflict     bool   `json:"quorum_conflict,omitempty"`
	SeparationConflict bool   `json:"separation_conflict,omitempty"`
	StrictPin          bool   `json:"strict_pin,omitempty"`
	IsFallback         bool   `json:"is_fallback,omitempty"`
	FallbackAllowed    bool   `json:"fallback_allowed,omitempty"`
}

// CapacityFacts carries runtime availability, budget, and reservation state.
type CapacityFacts struct {
	Healthy             bool `json:"healthy"`
	BudgetOK            bool `json:"budget_ok"`
	Congested           bool `json:"congested,omitempty"`
	OutsideQuotaCeiling bool `json:"outside_quota_ceiling,omitempty"`
	Reserved            bool `json:"reserved"`
}

// EligibilityFacts is the versioned input contract (fari/model-eligibility/v1).
// A zero-valued EligibilityFacts always holds fail-closed as hold:unresolved_facts.
type EligibilityFacts struct {
	Schema         string          `json:"schema"`
	Domain         string          `json:"domain"`
	Operation      string          `json:"operation"`
	Tier           string          `json:"tier,omitempty"`
	MLAllowed      bool            `json:"ml_allowed"`
	ClassKnown     bool            `json:"class_known"`
	Authority      AuthorityFacts  `json:"authority"`
	ProtectedScope ProtectedScope  `json:"protected_scope"`
	Provenance     ProvenanceFacts `json:"provenance"`
	ParentLinkage  ParentLinkage   `json:"parent_linkage"`
	Policy         PolicyFacts     `json:"policy"`
	Capacity       CapacityFacts   `json:"capacity"`
}

// EligibilityDecision is the fail-closed evaluation result for EligibilityFacts.
type EligibilityDecision struct {
	Schema         string         `json:"schema"`
	Verdict        string         `json:"verdict"`
	Reason         string         `json:"reason"`
	Code           string         `json:"code"`
	Allowed        bool           `json:"allowed"`
	PolicySHA      string         `json:"policy_sha256"`
	Advice         Advice         `json:"advice"`
	EffectiveScope ProtectedScope `json:"effective_scope"`
	Error          string         `json:"error,omitempty"`
}

// EligibilityPolicySHA returns the pinned SHA-256 hex digest of eligibility.fari.
func EligibilityPolicySHA() string {
	return eligpolicy.FariSourceDigest
}

// LegacyEligibilityFacts constructs baseline EligibilityFacts for a legacy v1
// Work item and canonical model guide ID, preserving 100% parity with Catalog.Evaluate.
func LegacyEligibilityFacts(c *Catalog, canonicalID string, w Work) EligibilityFacts {
	op := OpWrite
	if w.ReadOnly {
		switch w.Role {
		case "review":
			op = OpReview
		case "plan":
			op = OpPlan
		case "design":
			op = OpDesign
		default:
			op = OpRead
		}
	} else if w.Role == "design" {
		op = OpDesign
	}

	classKnown := c != nil && canonicalID != ""
	if classKnown {
		_, classKnown = c.bundle.Guides[canonicalID]
	}

	scope := ProtectedScope{
		Domains:    []string{DomainGeneral},
		Classified: true,
		ReadOnly:   w.ReadOnly,
		Risk:       RiskLow,
	}

	return EligibilityFacts{
		Schema:     EligibilitySchema,
		Domain:     DomainGeneral,
		Operation:  op,
		Tier:       w.Tier,
		MLAllowed:  true,
		ClassKnown: classKnown,
		Authority: AuthorityFacts{
			Role:               w.Role,
			ReadOnly:           w.ReadOnly,
			AuthorizingOrWrite: !w.ReadOnly || op == OpReview || op == OpDecide,
			EligibleRole:       w.Valid(),
		},
		ProtectedScope: scope,
		Provenance: ProvenanceFacts{
			Source:            "legacy-v1",
			Origin:            "modelguide",
			Classified:        true,
			IdentityVerified:  true,
			CanonicalModelID:  canonicalID,
			BoundaryAvailable: true,
			PeerVerified:      true,
		},
		ParentLinkage: ParentLinkage{
			Revision:                    "legacy-v1",
			Accepted:                    true,
			Trusted:                     true,
			Current:                     true,
			Scopes:                      scope,
			BoundedContract:             true,
			IndependentTrustedValidator: true,
		},
		Policy: PolicyFacts{
			PolicySHA:       EligibilityPolicySHA(),
			ConstraintsOK:   true,
			FallbackAllowed: true,
		},
		Capacity: CapacityFacts{
			Healthy:  true,
			BudgetOK: true,
			Reserved: true,
		},
	}
}

// EvaluateEligibility evaluates EligibilityFacts against the Fari 5 8-row
// fail-closed precedence and the legacy v1 model guide catalog.
func (c *Catalog) EvaluateEligibility(facts EligibilityFacts) EligibilityDecision {
	expectedSHA := EligibilityPolicySHA()
	effectiveScope := facts.ParentLinkage.Scopes.Union(facts.ProtectedScope)
	if isValidDomain(facts.Domain) {
		effectiveScope = effectiveScope.Union(ProtectedScope{
			Domains:    []string{facts.Domain},
			TouchesML:  facts.Domain == DomainML,
			Classified: true,
		})
	}

	failClosed := EligibilityDecision{
		Schema:         EligibilitySchema,
		Verdict:        "hold",
		Reason:         "unresolved_facts",
		Code:           OutcomeHoldUnresolvedFacts,
		Allowed:        false,
		PolicySHA:      expectedSHA,
		EffectiveScope: effectiveScope,
	}

	if c == nil {
		failClosed.Error = "modelguide catalog unavailable"
		return failClosed
	}

	_, canonicalExists := c.bundle.Guides[facts.Provenance.CanonicalModelID]
	classKnown := facts.ClassKnown && facts.Provenance.CanonicalModelID != "" && canonicalExists

	validOp := isValidOperation(facts.Operation)
	isExplorerRole := facts.Authority.Role == "explorer"
	legacyRole := facts.Authority.Role
	if isExplorerRole {
		legacyRole = "research"
	}
	legacyReadOnly := facts.Authority.ReadOnly && facts.Operation != OpWrite
	w := Work{
		Role:     legacyRole,
		Tier:     facts.Tier,
		ReadOnly: legacyReadOnly,
	}
	validWork := w.Valid()

	domainClean := isValidDomain(facts.Domain) &&
		allValidDomains(facts.ProtectedScope.Domains) &&
		allValidDomains(facts.ParentLinkage.Scopes.Domains)
	requiredPresent := facts.Schema == EligibilitySchema &&
		domainClean &&
		validOp &&
		validWork &&
		strings.TrimSpace(facts.Provenance.Source) != "" &&
		strings.TrimSpace(facts.Provenance.Origin) != ""

	policyMissing := expectedSHA == "" || facts.Policy.PolicySHA == ""
	expectedMismatch := facts.Policy.ExpectedPolicySHA != "" && facts.Policy.ExpectedPolicySHA != expectedSHA
	policyDigestMismatch := !policyMissing && (expectedMismatch || facts.Policy.PolicySHA != expectedSHA)

	classified := facts.Provenance.Classified && facts.ProtectedScope.Classified && effectiveScope.Classified

	touchesML := effectiveScope.TouchesML
	inheritedML := facts.ParentLinkage.Scopes.TouchesML || slices.Contains(facts.ParentLinkage.Scopes.Domains, DomainML)
	hasMLDomain := facts.Domain == DomainML || slices.Contains(effectiveScope.Domains, DomainML)

	authorizingOrWrite := facts.Authority.AuthorizingOrWrite ||
		!facts.Authority.ReadOnly ||
		facts.Operation == OpWrite ||
		facts.Operation == OpDecide ||
		facts.Operation == OpReview

	var advice Advice
	guideDenies := false
	if classKnown && validWork {
		advice = c.Evaluate(facts.Provenance.CanonicalModelID, w)
		guideDenies = !advice.Allowed
	}

	// Exact canonical identity verification: reject alias-only authorization.
	strictMatch := !facts.Provenance.AliasOnly && canonicalExists
	aliasMismatch := facts.Provenance.AliasMismatch
	if facts.Provenance.RequestedName != "" && canonicalExists {
		if c.Match(facts.Provenance.RequestedName) != facts.Provenance.CanonicalModelID {
			aliasMismatch = true
		}
	}

	upstreamAccepted := facts.ParentLinkage.Accepted && facts.ParentLinkage.Revision != ""
	scopeViolation := facts.Policy.ScopeViolation ||
		(effectiveScope.ReadOnly && (!facts.Authority.ReadOnly || facts.Operation == OpWrite)) ||
		(facts.Authority.ReadOnly && facts.Operation == OpWrite)

	outcome, err := eligpolicy.TryEvaluateEligibility(
		policyMissing,
		facts.Policy.PolicyStale,
		facts.Policy.CatalogConflict,
		facts.Provenance.IdentityVerified,
		classKnown,
		classified,
		requiredPresent,
		effectiveScope.MLUnknown,
		touchesML,
		inheritedML,
		hasMLDomain,
		facts.MLAllowed,
		facts.Authority.ExplorerOnly,
		isExplorerRole,
		facts.Authority.ReadOnly,
		authorizingOrWrite,
		upstreamAccepted,
		facts.ParentLinkage.Trusted,
		facts.ParentLinkage.Current,
		facts.ParentLinkage.BoundedContract,
		facts.ParentLinkage.IndependentTrustedValidator,
		facts.Authority.EligibleRole,
		facts.Policy.ConstraintsOK,
		guideDenies,
		facts.Policy.DataRestricted,
		scopeViolation,
		facts.Policy.QuorumConflict,
		facts.Policy.SeparationConflict,
		facts.Policy.StrictPin,
		facts.Policy.IsFallback,
		facts.Policy.FallbackAllowed,
		strictMatch,
		aliasMismatch,
		facts.Provenance.EffortMismatch,
		policyDigestMismatch,
		facts.Provenance.Remote,
		facts.Provenance.PeerVerified,
		facts.Provenance.BoundaryAvailable,
		facts.Provenance.MixedChain,
		facts.Provenance.EvidenceChanged,
		facts.Capacity.Healthy,
		facts.Capacity.BudgetOK,
		facts.Capacity.Congested,
		facts.Capacity.OutsideQuotaCeiling,
		facts.Capacity.Reserved,
	)
	if err != nil {
		failClosed.Error = fmt.Sprintf("fari5 trap: %v", err)
		return failClosed
	}

	dec := mapEligibilityOutcome(outcome, expectedSHA, advice, effectiveScope)
	return dec
}

func isValidOperation(op string) bool {
	switch op {
	case OpRead, OpPlan, OpDesign, OpReview, OpWrite, OpDecide:
		return true
	default:
		return false
	}
}

func isValidDomain(d string) bool {
	switch d {
	case DomainGeneral, DomainCode, DomainDocs, DomainML, DomainSecurity, DomainSystems:
		return true
	default:
		return false
	}
}

func allValidDomains(domains []string) bool {
	for _, d := range domains {
		if !isValidDomain(d) {
			return false
		}
	}
	return true
}

func mapEligibilityOutcome(out eligpolicy.EligibilityOutcome, policySHA string, advice Advice, scope ProtectedScope) EligibilityDecision {
	dec := EligibilityDecision{
		Schema:         EligibilitySchema,
		PolicySHA:      policySHA,
		Advice:         advice,
		EffectiveScope: scope,
	}
	switch out {
	case eligpolicy.EligibilityOutcome_HoldUnresolvedFacts():
		dec.Verdict, dec.Reason, dec.Code = "hold", "unresolved_facts", OutcomeHoldUnresolvedFacts
	case eligpolicy.EligibilityOutcome_DenyDomainExclusion():
		dec.Verdict, dec.Reason, dec.Code = "deny", "domain_exclusion", OutcomeDenyDomainExclusion
	case eligpolicy.EligibilityOutcome_DenyAuthority():
		dec.Verdict, dec.Reason, dec.Code = "deny", "authority", OutcomeDenyAuthority
	case eligpolicy.EligibilityOutcome_HoldMissingParent():
		dec.Verdict, dec.Reason, dec.Code = "hold", "missing_parent", OutcomeHoldMissingParent
	case eligpolicy.EligibilityOutcome_DenyExistingPolicy():
		dec.Verdict, dec.Reason, dec.Code = "deny", "existing_policy", OutcomeDenyExistingPolicy
	case eligpolicy.EligibilityOutcome_HoldUnattested():
		dec.Verdict, dec.Reason, dec.Code = "hold", "unattested", OutcomeHoldUnattested
	case eligpolicy.EligibilityOutcome_HoldUnavailable():
		dec.Verdict, dec.Reason, dec.Code = "hold", "unavailable", OutcomeHoldUnavailable
	case eligpolicy.EligibilityOutcome_Allow():
		dec.Verdict, dec.Reason, dec.Code = "allow", "allow", OutcomeAllow
		dec.Allowed = true
	default:
		dec.Verdict, dec.Reason, dec.Code = "hold", "unresolved_facts", OutcomeHoldUnresolvedFacts
		dec.Error = "unexpected Fari 5 outcome"
	}
	return dec
}

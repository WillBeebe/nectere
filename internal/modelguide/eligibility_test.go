package modelguide

import (
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
)

func TestEligibility50InputLegacyParity(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	cases := policy.Cases()
	if len(cases) != 50 {
		t.Fatalf("expected 50 policy.Cases(), got %d", len(cases))
	}
	for _, id := range c.IDs() {
		for _, w := range cases {
			want := c.Evaluate(id, w)
			facts := LegacyEligibilityFacts(c, id, w)
			got := c.EvaluateEligibility(facts)
			if got.Allowed != want.Allowed {
				t.Fatalf("guide=%s work=%+v: EvaluateEligibility.Allowed=%v != Evaluate.Allowed=%v (code=%s)",
					id, w, got.Allowed, want.Allowed, got.Code)
			}
			if got.Advice != want {
				t.Fatalf("guide=%s work=%+v: Advice mismatch: got %+v, want %+v", id, w, got.Advice, want)
			}
			if want.Allowed && got.Code != OutcomeAllow {
				t.Fatalf("guide=%s work=%+v: expected %s, got %s", id, w, OutcomeAllow, got.Code)
			}
			if !want.Allowed && got.Code != OutcomeDenyExistingPolicy {
				t.Fatalf("guide=%s work=%+v: expected %s, got %s", id, w, OutcomeDenyExistingPolicy, got.Code)
			}
		}
	}
}

func TestEligibilityZeroAndUnknownFailClosed(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}

	if dec := (*Catalog)(nil).EvaluateEligibility(EligibilityFacts{}); dec.Allowed || dec.Code != OutcomeHoldUnresolvedFacts {
		t.Fatalf("nil catalog must hold unresolved_facts, got %+v", dec)
	}
	if dec := c.EvaluateEligibility(EligibilityFacts{}); dec.Allowed || dec.Code != OutcomeHoldUnresolvedFacts {
		t.Fatalf("zero facts must hold unresolved_facts, got %+v", dec)
	}

	base := LegacyEligibilityFacts(c, "default", Work{Role: "research", ReadOnly: true})
	cases := []struct {
		name   string
		mutate func(*EligibilityFacts)
	}{
		{"wrong_schema", func(f *EligibilityFacts) { f.Schema = "fari/model-eligibility/v0" }},
		{"unknown_domain", func(f *EligibilityFacts) { f.Domain = "unknown" }},
		{"malformed_domain_whitespace", func(f *EligibilityFacts) { f.Domain = "ml " }},
		{"noncanonical_domain", func(f *EligibilityFacts) { f.Domain = "custom" }},
		{"malformed_scope_domain", func(f *EligibilityFacts) { f.ProtectedScope.Domains = []string{"ml "} }},
		{"malformed_parent_scope_domain", func(f *EligibilityFacts) { f.ParentLinkage.Scopes.Domains = []string{"bad"} }},
		{"empty_domain", func(f *EligibilityFacts) { f.Domain = "" }},
		{"unknown_operation", func(f *EligibilityFacts) { f.Operation = "mutate" }},
		{"unknown_role", func(f *EligibilityFacts) { f.Authority.Role = "superuser" }},
		{"unknown_model_id", func(f *EligibilityFacts) { f.Provenance.CanonicalModelID = "nonexistent-model" }},
		{"unclassified_protected", func(f *EligibilityFacts) {
			f.ProtectedScope.Classified = false
			f.ProtectedScope.Risk = RiskHigh
		}},
		{"ml_unknown", func(f *EligibilityFacts) { f.ProtectedScope.MLUnknown = true }},
		{"policy_stale", func(f *EligibilityFacts) { f.Policy.PolicyStale = true }},
		{"policy_missing", func(f *EligibilityFacts) { f.Policy.PolicySHA = "" }},
		{"identity_unverified", func(f *EligibilityFacts) { f.Provenance.IdentityVerified = false }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := base
			tc.mutate(&f)
			dec := c.EvaluateEligibility(f)
			if dec.Allowed || dec.Code != OutcomeHoldUnresolvedFacts {
				t.Fatalf("expected %s, got %+v", OutcomeHoldUnresolvedFacts, dec)
			}
		})
	}
}

func TestEligibilityPrecedenceAndGuards(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	valid := func() EligibilityFacts {
		return LegacyEligibilityFacts(c, "default", Work{Role: "research", ReadOnly: true})
	}

	// Row 2: deny:domain_exclusion (ML involved and !MLAllowed) overrides Row 3..7.
	f2 := valid()
	f2.Domain = DomainML
	f2.MLAllowed = false
	f2.Authority.ExplorerOnly = true
	f2.Authority.AuthorizingOrWrite = true
	f2.Capacity.Healthy = false
	if dec := c.EvaluateEligibility(f2); dec.Allowed || dec.Code != OutcomeDenyDomainExclusion {
		t.Fatalf("row 2 precedence failed: got %+v", dec)
	}

	// Row 3: deny:authority (explorer-only assigned non-explorer/write/authorizing op) overrides Row 4..7.
	f3 := valid()
	f3.Authority.ExplorerOnly = true
	f3.Authority.Role = "implement"
	f3.Capacity.Healthy = false
	if dec := c.EvaluateEligibility(f3); dec.Allowed || dec.Code != OutcomeDenyAuthority {
		t.Fatalf("row 3 precedence failed: got %+v", dec)
	}

	// Row 3: explorer with Authority.ReadOnly=false must deny:authority even when ProtectedScope.ReadOnly=true.
	f3WriteAuth := valid()
	f3WriteAuth.Authority.Role = "explorer"
	f3WriteAuth.Authority.ExplorerOnly = true
	f3WriteAuth.Authority.ReadOnly = false
	f3WriteAuth.Authority.AuthorizingOrWrite = false
	f3WriteAuth.Operation = OpRead
	if dec := c.EvaluateEligibility(f3WriteAuth); dec.Allowed || dec.Code != OutcomeDenyAuthority {
		t.Fatalf("row 3 authority.read_only=false with scope.read_only=true must deny authority, got %+v", dec)
	}

	// Row 4: hold:missing_parent (explorer missing trusted/current/independent validator) overrides Row 5..7.
	f4 := valid()
	f4.Authority.Role = "explorer"
	f4.Authority.ExplorerOnly = true
	f4.Authority.AuthorizingOrWrite = false
	f4.ParentLinkage.IndependentTrustedValidator = false
	f4.Capacity.Healthy = false
	if dec := c.EvaluateEligibility(f4); dec.Allowed || dec.Code != OutcomeHoldMissingParent {
		t.Fatalf("row 4 precedence failed: got %+v", dec)
	}

	// Row 5: deny:existing_policy (strict pin spillover) overrides Row 6..7.
	f5 := valid()
	f5.Policy.StrictPin = true
	f5.Policy.IsFallback = true
	f5.Capacity.Healthy = false
	if dec := c.EvaluateEligibility(f5); dec.Allowed || dec.Code != OutcomeDenyExistingPolicy {
		t.Fatalf("row 5 precedence failed: got %+v", dec)
	}

	// Row 5: read-only scope or review-specialist cannot be laundered for OpWrite (Authority.ReadOnly=false or true).
	for _, authRO := range []bool{false, true} {
		f5Write := LegacyEligibilityFacts(c, "review-specialist", Work{Role: "review", ReadOnly: true})
		f5Write.Authority.ReadOnly = authRO
		f5Write.Operation = OpWrite
		if dec := c.EvaluateEligibility(f5Write); dec.Allowed || dec.Code != OutcomeDenyExistingPolicy {
			t.Fatalf("review-specialist with read-only scope + authRO=%v + OpWrite must deny existing_policy, got %+v", authRO, dec)
		}
	}

	// Row 6: hold:unattested (alias-only authorization rejected, alias mismatch, policy digest mismatch).
	f6AliasOnly := valid()
	f6AliasOnly.Provenance.AliasOnly = true
	if dec := c.EvaluateEligibility(f6AliasOnly); dec.Allowed || dec.Code != OutcomeHoldUnattested {
		t.Fatalf("alias-only must hold unattested, got %+v", dec)
	}

	f6AliasMismatch := valid()
	f6AliasMismatch.Provenance.RequestedName = "review-specialist"
	if dec := c.EvaluateEligibility(f6AliasMismatch); dec.Allowed || dec.Code != OutcomeHoldUnattested {
		t.Fatalf("alias mismatch must hold unattested, got %+v", dec)
	}

	f6Digest := valid()
	f6Digest.Policy.PolicySHA = "0000000000000000000000000000000000000000000000000000000000000000"
	if dec := c.EvaluateEligibility(f6Digest); dec.Allowed || dec.Code != OutcomeHoldUnattested {
		t.Fatalf("digest mismatch must hold unattested, got %+v", dec)
	}

	// Row 7: hold:unavailable.
	f7 := valid()
	f7.Capacity.Reserved = false
	if dec := c.EvaluateEligibility(f7); dec.Allowed || dec.Code != OutcomeHoldUnavailable {
		t.Fatalf("row 7 must hold unavailable, got %+v", dec)
	}

	// Row 8: allow.
	if dec := c.EvaluateEligibility(valid()); !dec.Allowed || dec.Code != OutcomeAllow {
		t.Fatalf("row 8 must allow, got %+v", dec)
	}
}

func TestProtectedScopeMonotonicUnion(t *testing.T) {
	c, err := BuiltinCatalog()
	if err != nil {
		t.Fatal(err)
	}
	parent := ProtectedScope{
		Domains:    []string{DomainML, DomainCode},
		TouchesML:  true,
		Classified: true,
		ReadOnly:   true,
		Risk:       RiskHigh,
	}
	child := ProtectedScope{
		Domains:    []string{DomainDocs},
		TouchesML:  false,
		Classified: true,
		ReadOnly:   false,
		Risk:       RiskLow,
	}
	merged := parent.Union(child)
	if !merged.TouchesML || !merged.ReadOnly || merged.Risk != RiskHigh {
		t.Fatalf("monotonic union lost parent restrictions: %+v", merged)
	}
	if !slices.Equal(merged.Domains, []string{DomainCode, DomainDocs, DomainML}) {
		t.Fatalf("unexpected merged domains: %v", merged.Domains)
	}

	// Inherited ML in ParentLinkage.Scopes cannot be subtracted by child ProtectedScope.
	f := LegacyEligibilityFacts(c, "default", Work{Role: "research", ReadOnly: true})
	f.MLAllowed = false
	f.Domain = DomainDocs
	f.ProtectedScope = child
	f.ParentLinkage.Scopes = parent
	dec := c.EvaluateEligibility(f)
	if dec.Allowed || dec.Code != OutcomeDenyDomainExclusion {
		t.Fatalf("inherited ML must deny domain_exclusion even when child omits ml, got %+v", dec)
	}
	if !dec.EffectiveScope.TouchesML || !dec.EffectiveScope.ReadOnly {
		t.Fatalf("effective scope must retain inherited ml and read_only: %+v", dec.EffectiveScope)
	}

	// Two-generation ML propagation: top-level Domain=ml on parent must fold into
	// EffectiveScope so child inheriting parent.EffectiveScope cannot drop ML.
	gen1 := LegacyEligibilityFacts(c, "default", Work{Role: "research", ReadOnly: true})
	gen1.Domain = DomainML
	gen1.MLAllowed = true
	gen1.ProtectedScope.Domains = []string{DomainCode}
	gen1.ProtectedScope.TouchesML = false
	gen1Dec := c.EvaluateEligibility(gen1)
	if !gen1Dec.Allowed || !gen1Dec.EffectiveScope.TouchesML || !slices.Contains(gen1Dec.EffectiveScope.Domains, DomainML) {
		t.Fatalf("gen1 must allow and fold top-level ml into EffectiveScope: %+v", gen1Dec)
	}

	gen2 := LegacyEligibilityFacts(c, "default", Work{Role: "research", ReadOnly: true})
	gen2.Domain = DomainDocs
	gen2.MLAllowed = false
	gen2.ProtectedScope = ProtectedScope{Domains: []string{DomainDocs}, Classified: true}
	gen2.ParentLinkage.Scopes = gen1Dec.EffectiveScope
	gen2Dec := c.EvaluateEligibility(gen2)
	if gen2Dec.Allowed || gen2Dec.Code != OutcomeDenyDomainExclusion {
		t.Fatalf("gen2 must inherit top-level ml from gen1 EffectiveScope and deny domain_exclusion, got %+v", gen2Dec)
	}
}

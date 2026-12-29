package comlinkbridge

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// ErrModelEligibilityRejected indicates a cross-host task, review, or taper
// transition failed fari/model-eligibility/v1 revalidation or identity checks.
var ErrModelEligibilityRejected = errors.New("comlinkbridge: model eligibility rejected")

type remoteEligibilityResult struct {
	advice   modelguide.Advice
	decision modelguide.EligibilityDecision
	facts    modelguide.EligibilityFacts
}

func (r remoteEligibilityResult) allowed() bool {
	return r.decision.Allowed && r.advice.Allowed
}

func (r remoteEligibilityResult) failureReason() string {
	if msg := strings.TrimSpace(r.decision.Error); msg != "" {
		return msg
	}
	if msg := strings.TrimSpace(r.advice.Reason); msg != "" {
		return msg
	}
	if r.decision.Code != "" {
		return "model eligibility rejected: " + r.decision.Code
	}
	return "model eligibility rejected"
}

func (r remoteEligibilityResult) taperReason() string {
	if r.decision.Code != "" && r.decision.Code != modelguide.OutcomeDenyExistingPolicy {
		return r.decision.Code
	}
	if strings.TrimSpace(r.advice.Reason) != "" {
		return "model_guide_denied"
	}
	if r.decision.Code != "" {
		return r.decision.Code
	}
	return "model_guide_denied"
}

func cloneProtectedScope(s modelguide.ProtectedScope) modelguide.ProtectedScope {
	out := s
	if len(s.Domains) > 0 {
		out.Domains = append([]string(nil), s.Domains...)
	}
	return out
}

func isZeroProtectedScope(s modelguide.ProtectedScope) bool {
	return !s.Classified && len(s.Domains) == 0 && !s.TouchesML && !s.ReadOnly && s.Risk == "" && !s.MLUnknown
}

func cloneEligibilityFacts(f *modelguide.EligibilityFacts) *modelguide.EligibilityFacts {
	if f == nil {
		return nil
	}
	cp := *f
	cp.ProtectedScope = cloneProtectedScope(f.ProtectedScope)
	cp.ParentLinkage.Scopes = cloneProtectedScope(f.ParentLinkage.Scopes)
	return &cp
}

func isValidEligibilityDomain(d string) bool {
	switch d {
	case modelguide.DomainGeneral, modelguide.DomainCode, modelguide.DomainDocs,
		modelguide.DomainML, modelguide.DomainSecurity, modelguide.DomainSystems:
		return true
	default:
		return false
	}
}

func isMLToken(tok string) bool {
	switch tok {
	case "ml", "pytorch", "torch", "tensorflow", "jax", "keras", "sklearn", "lora", "qlora", "finetune", "mlops":
		return true
	default:
		return false
	}
}

func splitHintTokens(s string) []string {
	return strings.FieldsFunc(strings.ToLower(strings.TrimSpace(s)), func(r rune) bool {
		return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
	})
}

func hasMLScopeHint(texts []string, paths []string, tags []string) bool {
	for _, raw := range tags {
		t := strings.ToLower(strings.TrimSpace(raw))
		if t == "ml" || t == "domain:ml" {
			return true
		}
		if isMLToken(t) {
			return true
		}
	}
	for _, p := range paths {
		low := strings.ToLower(strings.TrimSpace(p))
		if strings.Contains(low, "latent-coordination") {
			return true
		}
		for _, tok := range splitHintTokens(low) {
			if isMLToken(tok) {
				return true
			}
		}
	}
	for _, txt := range texts {
		toks := splitHintTokens(txt)
		for i, tok := range toks {
			if isMLToken(tok) {
				return true
			}
			if tok == "fine" && i+1 < len(toks) && toks[i+1] == "tune" {
				return true
			}
		}
	}
	return false
}

func inferDomainFromTags(tags []string) string {
	for _, raw := range tags {
		t := strings.ToLower(strings.TrimSpace(raw))
		if d, ok := strings.CutPrefix(t, "domain:"); ok && isValidEligibilityDomain(d) {
			if d == modelguide.DomainML {
				return modelguide.DomainML
			}
			return d
		}
	}
	return ""
}

func inferRemoteEligibilityScope(op remoteOpMessage, work modelguide.Work, review bool, tags []string) (domain, operation string, scope modelguide.ProtectedScope) {
	readOnly := op.ReadOnly || review || work.ReadOnly
	switch {
	case review || work.Role == "review":
		operation = modelguide.OpReview
		readOnly = true
	case readOnly:
		switch work.Role {
		case "plan":
			operation = modelguide.OpPlan
		case "design":
			operation = modelguide.OpDesign
		default:
			operation = modelguide.OpRead
		}
	case work.Role == "design":
		operation = modelguide.OpDesign
	default:
		operation = modelguide.OpWrite
	}

	domain = inferDomainFromTags(tags)
	if domain == "" {
		domain = modelguide.DomainGeneral
	}
	paths := make([]string, 0, len(op.OwnedPaths)+len(op.ReadPaths))
	paths = append(paths, op.OwnedPaths...)
	paths = append(paths, op.ReadPaths...)
	texts := []string{op.TaskName, op.Purpose}
	touchesML := domain == modelguide.DomainML || hasMLScopeHint(texts, paths, tags)
	if touchesML {
		domain = modelguide.DomainML
	}

	domains := []string{domain}
	if touchesML && !slices.Contains(domains, modelguide.DomainML) {
		domains = append(domains, modelguide.DomainML)
	}
	slices.Sort(domains)
	scope = modelguide.ProtectedScope{
		Domains:    domains,
		TouchesML:  touchesML,
		Classified: true,
		ReadOnly:   readOnly,
		Risk:       modelguide.RiskLow,
	}
	return domain, operation, scope
}

func isProtectedOrPinned(facts modelguide.EligibilityFacts) bool {
	if facts.Policy.StrictPin || !facts.MLAllowed || facts.Provenance.MixedChain ||
		facts.Authority.ExplorerOnly || facts.Authority.Role == "explorer" {
		return true
	}
	scope := facts.ParentLinkage.Scopes.Union(facts.ProtectedScope)
	if facts.Domain == modelguide.DomainML || scope.TouchesML || scope.MLUnknown || scope.ReadOnly {
		return true
	}
	if slices.Contains(scope.Domains, modelguide.DomainML) {
		return true
	}
	return scope.Risk == modelguide.RiskHigh || scope.Risk == modelguide.RiskCritical
}

func canonicalModelKnown(id string, work modelguide.Work) bool {
	id = strings.TrimSpace(id)
	if id == "" || modelguide.Active() == nil {
		return false
	}
	return modelguide.Evaluate(id, work).Model == id
}

func trustedParentRevision(swarmID, taskName string, generation uint64, specRevision int, allowLegacy bool) string {
	swarmID = strings.TrimSpace(swarmID)
	taskName = strings.TrimSpace(taskName)
	if allowLegacy {
		if swarmID != "" || taskName != "" || generation > 0 || specRevision > 0 {
			return fmt.Sprintf("%s:%s:g%d:r%d", swarmID, taskName, generation, specRevision)
		}
		return "legacy-v1"
	}
	if swarmID == "" || taskName == "" {
		return ""
	}
	return fmt.Sprintf("%s:%s:g%d:r%d", swarmID, taskName, generation, specRevision)
}

func outboundExpectedParentRevision(op remoteOpMessage, task *swarm.TaskRecord, allowLegacy bool) (string, bool) {
	taskName := strings.TrimSpace(op.TaskName)
	gen := op.Generation
	specRev := op.SpecRevision
	mismatch := false
	if task != nil {
		if tn := strings.TrimSpace(task.Name); tn != "" {
			if taskName != "" && taskName != tn {
				mismatch = true
			}
			taskName = tn
		}
		if op.Generation != task.Generation {
			mismatch = true
		}
		gen = task.Generation
		if op.SpecRevision != 0 && op.SpecRevision != task.SpecRevision {
			mismatch = true
		}
		specRev = task.SpecRevision
	}
	return trustedParentRevision(op.SwarmID, taskName, gen, specRev, allowLegacy), mismatch
}

func isParentLinkageValidFor(p modelguide.ParentLinkage, expectedRev string) bool {
	rev := strings.TrimSpace(p.Revision)
	exp := strings.TrimSpace(expectedRev)
	if rev == "" || exp == "" || rev != exp {
		return false
	}
	return p.Accepted && p.Trusted && p.Current
}

func applyNonExplorerParentHold(dec modelguide.EligibilityDecision, facts modelguide.EligibilityFacts, expectedRev string) modelguide.EligibilityDecision {
	if isParentLinkageValidFor(facts.ParentLinkage, expectedRev) {
		return dec
	}
	// Preserve higher-precedence unresolved facts and hard denials.
	switch dec.Code {
	case modelguide.OutcomeHoldUnresolvedFacts,
		modelguide.OutcomeDenyDomainExclusion,
		modelguide.OutcomeDenyAuthority,
		modelguide.OutcomeDenyExistingPolicy,
		modelguide.OutcomeHoldMissingParent:
		return dec
	default:
		dec.Allowed = false
		dec.Verdict = "hold"
		dec.Reason = "missing_parent"
		dec.Code = modelguide.OutcomeHoldMissingParent
		dec.Advice.Allowed = false
		dec.Advice.Reason = "parent revision is missing or stale"
		return dec
	}
}

func rejectEligibilityResult(code, verdict, reason string, advice modelguide.Advice, facts modelguide.EligibilityFacts, scope modelguide.ProtectedScope) remoteEligibilityResult {
	advice.Allowed = false
	if strings.TrimSpace(advice.Reason) == "" {
		advice.Reason = reason
	}
	dec := modelguide.EligibilityDecision{
		Schema:         modelguide.EligibilitySchema,
		Verdict:        verdict,
		Reason:         reason,
		Code:           code,
		Allowed:        false,
		PolicySHA:      modelguide.EligibilityPolicySHA(),
		Advice:         advice,
		EffectiveScope: scope,
		Error:          reason,
	}
	return remoteEligibilityResult{advice: advice, decision: dec, facts: facts}
}

func mergeMonotonicScope(base, extra modelguide.ProtectedScope) modelguide.ProtectedScope {
	if isZeroProtectedScope(base) {
		return cloneProtectedScope(extra)
	}
	if isZeroProtectedScope(extra) {
		return cloneProtectedScope(base)
	}
	return base.Union(extra)
}

func scopeInvolvesML(s modelguide.ProtectedScope) bool {
	return s.TouchesML || slices.Contains(s.Domains, modelguide.DomainML)
}

func enforceMLExclusion(facts *modelguide.EligibilityFacts) {
	if facts == nil {
		return
	}
	if facts.Domain == modelguide.DomainML ||
		scopeInvolvesML(facts.ProtectedScope) ||
		scopeInvolvesML(facts.ParentLinkage.Scopes) {
		facts.Domain = modelguide.DomainML
		facts.MLAllowed = false
	}
}

func mergeMonotonicFacts(base, incoming modelguide.EligibilityFacts) modelguide.EligibilityFacts {
	out := base
	out.ProtectedScope = mergeMonotonicScope(base.ProtectedScope, incoming.ProtectedScope)
	out.ParentLinkage.Scopes = mergeMonotonicScope(base.ParentLinkage.Scopes, incoming.ParentLinkage.Scopes)
	if incoming.Domain == modelguide.DomainML {
		out.Domain = modelguide.DomainML
	}
	out.MLAllowed = base.MLAllowed && incoming.MLAllowed
	enforceMLExclusion(&out)
	out.ClassKnown = base.ClassKnown && incoming.ClassKnown
	out.Authority.ReadOnly = base.Authority.ReadOnly || incoming.Authority.ReadOnly
	out.Authority.ExplorerOnly = base.Authority.ExplorerOnly || incoming.Authority.ExplorerOnly
	out.Authority.AuthorizingOrWrite = base.Authority.AuthorizingOrWrite || incoming.Authority.AuthorizingOrWrite
	out.Authority.EligibleRole = base.Authority.EligibleRole && incoming.Authority.EligibleRole
	out.Provenance.Classified = base.Provenance.Classified && incoming.Provenance.Classified
	out.Provenance.IdentityVerified = base.Provenance.IdentityVerified && incoming.Provenance.IdentityVerified
	out.Provenance.AliasOnly = base.Provenance.AliasOnly || incoming.Provenance.AliasOnly
	out.Provenance.AliasMismatch = base.Provenance.AliasMismatch || incoming.Provenance.AliasMismatch
	out.Provenance.EffortMismatch = base.Provenance.EffortMismatch || incoming.Provenance.EffortMismatch
	out.Provenance.Remote = base.Provenance.Remote || incoming.Provenance.Remote
	out.Provenance.PeerVerified = base.Provenance.PeerVerified && incoming.Provenance.PeerVerified
	out.Provenance.BoundaryAvailable = base.Provenance.BoundaryAvailable && incoming.Provenance.BoundaryAvailable
	out.Provenance.MixedChain = base.Provenance.MixedChain || incoming.Provenance.MixedChain
	out.Provenance.EvidenceChanged = base.Provenance.EvidenceChanged || incoming.Provenance.EvidenceChanged
	out.ParentLinkage.Accepted = base.ParentLinkage.Accepted && incoming.ParentLinkage.Accepted
	out.ParentLinkage.Trusted = base.ParentLinkage.Trusted && incoming.ParentLinkage.Trusted
	out.ParentLinkage.Current = base.ParentLinkage.Current && incoming.ParentLinkage.Current
	out.ParentLinkage.BoundedContract = base.ParentLinkage.BoundedContract && incoming.ParentLinkage.BoundedContract
	out.ParentLinkage.IndependentTrustedValidator = base.ParentLinkage.IndependentTrustedValidator && incoming.ParentLinkage.IndependentTrustedValidator
	baseRev := strings.TrimSpace(base.ParentLinkage.Revision)
	inRev := strings.TrimSpace(incoming.ParentLinkage.Revision)
	if baseRev == "" {
		out.ParentLinkage.Revision = ""
		out.ParentLinkage.Current = false
	} else if inRev == "" || inRev != baseRev {
		out.ParentLinkage.Current = false
		if inRev == "" {
			out.ParentLinkage.Revision = ""
		} else {
			out.ParentLinkage.Revision = baseRev
		}
	} else {
		out.ParentLinkage.Revision = baseRev
	}
	out.Policy.PolicyStale = base.Policy.PolicyStale || incoming.Policy.PolicyStale
	out.Policy.CatalogConflict = base.Policy.CatalogConflict || incoming.Policy.CatalogConflict
	out.Policy.ConstraintsOK = base.Policy.ConstraintsOK && incoming.Policy.ConstraintsOK
	out.Policy.DataRestricted = base.Policy.DataRestricted || incoming.Policy.DataRestricted
	out.Policy.ScopeViolation = base.Policy.ScopeViolation || incoming.Policy.ScopeViolation
	out.Policy.QuorumConflict = base.Policy.QuorumConflict || incoming.Policy.QuorumConflict
	out.Policy.SeparationConflict = base.Policy.SeparationConflict || incoming.Policy.SeparationConflict
	out.Policy.StrictPin = base.Policy.StrictPin || incoming.Policy.StrictPin
	out.Policy.IsFallback = base.Policy.IsFallback || incoming.Policy.IsFallback
	out.Policy.FallbackAllowed = base.Policy.FallbackAllowed && incoming.Policy.FallbackAllowed
	out.Capacity.Healthy = base.Capacity.Healthy && incoming.Capacity.Healthy
	out.Capacity.BudgetOK = base.Capacity.BudgetOK && incoming.Capacity.BudgetOK
	out.Capacity.Congested = base.Capacity.Congested || incoming.Capacity.Congested
	out.Capacity.OutsideQuotaCeiling = base.Capacity.OutsideQuotaCeiling || incoming.Capacity.OutsideQuotaCeiling
	out.Capacity.Reserved = base.Capacity.Reserved && incoming.Capacity.Reserved
	return out
}

func buildOutboundEligibilityFacts(
	op remoteOpMessage,
	a modelguide.Advice,
	mem *swarm.MemberRecord,
	task *swarm.TaskRecord,
	route operationRoute,
	hasRoute bool,
	review bool,
) modelguide.EligibilityFacts {
	var tags []string
	if task != nil {
		tags = task.CapabilityTags
	}
	expectedRev, taskMismatch := outboundExpectedParentRevision(op, task, !hasRoute)
	work := a.Work
	if review {
		work.Role = "review"
		work.ReadOnly = true
	}
	canonicalID := strings.TrimSpace(a.Model)
	if canonicalID == "" {
		canonicalID = modelguide.Match(op.ModelEnum, op.ModelLabel, op.ModelRequested)
	}

	domain, operation, inferredScope := inferRemoteEligibilityScope(op, work, review, tags)
	facts := modelguide.LegacyEligibilityFacts(modelguide.Active(), canonicalID, work)
	facts.Domain = domain
	facts.Operation = operation
	facts.ProtectedScope = inferredScope
	facts.ParentLinkage.Scopes = cloneProtectedScope(inferredScope)
	facts.ParentLinkage.Revision = expectedRev
	if expectedRev == "" || taskMismatch {
		facts.ParentLinkage.Current = false
	}
	enforceMLExclusion(&facts)
	facts.Provenance.Source = "comlink-dispatch"
	facts.Provenance.Origin = "comlinkbridge"
	facts.Provenance.CanonicalModelID = canonicalID
	facts.Provenance.Remote = true
	facts.Policy.PolicySHA = modelguide.EligibilityPolicySHA()
	facts.Policy.ExpectedPolicySHA = modelguide.EligibilityPolicySHA()

	if mem != nil {
		strictPin := mem.PinDecision.Facts.StrictFlag ||
			mem.PinDecision.Rule == "classify.force_strict" ||
			mem.PinDecision.Rule == "classify.implicit_strict" ||
			(mem.ExplicitModelPin && !mem.AllowSpillover && !mem.PinDecision.Facts.AllowSpill && mem.PinDecision.Rule == "")
		facts.Policy.StrictPin = strictPin
		facts.Policy.IsFallback = mem.FallbackFrom3P
		facts.Policy.FallbackAllowed = !strictPin && (mem.AllowSpillover || mem.PinDecision.Facts.AllowSpill || !mem.FallbackFrom3P)
		if strictPin && strings.TrimSpace(mem.ModelRequested) != "" {
			facts.Provenance.RequestedName = strings.TrimSpace(mem.ModelRequested)
		} else if req := strings.TrimSpace(mem.ModelRequested); req != "" && modelguide.Match(req) == canonicalID {
			facts.Provenance.RequestedName = req
		}
		hasResolvedMemberModel := strings.TrimSpace(mem.ModelEnum) != "" || strings.TrimSpace(mem.ModelLabel) != ""
		if !hasResolvedMemberModel && (strictPin || isProtectedOrPinned(facts)) && strings.TrimSpace(mem.ModelRequested) != "" {
			facts.Provenance.AliasOnly = true
			facts.Provenance.IdentityVerified = false
		}
	} else if req := strings.TrimSpace(op.ModelRequested); req != "" {
		facts.Provenance.RequestedName = req
	}

	if hasRoute {
		peerOK := strings.TrimSpace(route.peerNumber) != "" && route.protoVersion >= ComlinkProtoV2
		facts.Provenance.PeerVerified = peerOK
		facts.Provenance.BoundaryAvailable = peerOK
	} else {
		peerOK := op.ProtoVersion != ComlinkProtoV1
		facts.Provenance.PeerVerified = peerOK
		facts.Provenance.BoundaryAvailable = peerOK
	}

	if op.Eligibility != nil {
		existing := *cloneEligibilityFacts(op.Eligibility)
		if existing.Schema != "" {
			facts.Schema = existing.Schema
		}
		if existing.Policy.PolicySHA != "" {
			facts.Policy.PolicySHA = existing.Policy.PolicySHA
		}
		if existing.Policy.ExpectedPolicySHA != "" {
			facts.Policy.ExpectedPolicySHA = existing.Policy.ExpectedPolicySHA
		}
		if existing.Domain != "" && existing.Domain != modelguide.DomainGeneral {
			facts.Domain = existing.Domain
		}
		if existing.Operation != "" && existing.Operation != modelguide.OpWrite && existing.Operation != modelguide.OpRead {
			facts.Operation = existing.Operation
		}
		if existing.Provenance.CanonicalModelID != "" && existing.Provenance.CanonicalModelID != canonicalID {
			facts.Provenance.AliasMismatch = true
		}
		if !canonicalModelKnown(existing.Provenance.CanonicalModelID, work) {
			facts.ClassKnown = false
		}
		if existing.Provenance.RequestedName != "" {
			facts.Provenance.RequestedName = existing.Provenance.RequestedName
		}
		// Never overwrite expectedRev with existing.ParentLinkage.Revision before merge.
		facts = mergeMonotonicFacts(facts, existing)
	}
	return facts
}

// Send the source digest, versioned fari/model-eligibility/v1 facts metadata,
// and task classification, never a second executable program or untrusted brief.
// Each host independently evaluates its own installed guide and policy.
func dispatchGuide(op *remoteOpMessage, a modelguide.Advice) {
	if op == nil || a.Model == "" || a.Model == "default" || !a.Allowed {
		return
	}
	op.GuideDigest = a.Digest
	op.GuideID = a.Model
	op.GuideRole = a.Work.Role
	op.GuideTier = a.Work.Tier
	facts := buildOutboundEligibilityFacts(*op, a, nil, nil, operationRoute{}, false, a.Work.Role == "review")
	op.Eligibility = &facts
}

func applyOutboundEligibility(op *remoteOpMessage, res remoteEligibilityResult) {
	if op == nil {
		return
	}
	facts := *cloneEligibilityFacts(&res.facts)
	op.Eligibility = &facts
	if res.advice.Model != "" && res.advice.Model != "default" && res.advice.Allowed {
		op.GuideDigest = res.advice.Digest
		op.GuideID = res.advice.Model
		op.GuideRole = res.advice.Work.Role
		op.GuideTier = res.advice.Work.Tier
	}
}

func prepareAndValidateOutboundEligibility(
	op *remoteOpMessage,
	route operationRoute,
	mem *swarm.MemberRecord,
	task *swarm.TaskRecord,
	costTier string,
	review bool,
) (remoteEligibilityResult, error) {
	var work modelguide.Work
	var advice modelguide.Advice
	if review {
		work = modelguide.Classify("review", costTier, true)
		advice = modelguide.Evaluate(modelguide.Match(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested), work)
	} else if task != nil && task.ModelGuide.Model != "" {
		advice = task.ModelGuide
		work = advice.Work
		if work.Role == "" {
			work = modelguide.Classify("worker", costTier, task.ReadOnly, task.Name, task.Purpose)
			advice.Work = work
		}
		if task.ReadOnly {
			work.ReadOnly = true
			advice.Work.ReadOnly = true
		}
	} else {
		var name, purpose string
		var readOnly bool
		if task != nil {
			name, purpose, readOnly = task.Name, task.Purpose, task.ReadOnly
		}
		work = modelguide.Classify("worker", costTier, readOnly, name, purpose)
		advice = modelguide.Evaluate(modelguide.Match(mem.ModelEnum, mem.ModelLabel, mem.ModelRequested), work)
	}

	facts := buildOutboundEligibilityFacts(*op, advice, mem, task, route, true, review)
	if !review && task != nil && task.ModelGuide.Model != "" && task.ModelGuide.Digest != "" {
		local := modelguide.Evaluate(task.ModelGuide.Model, work)
		if local.Model != task.ModelGuide.Model || local.Digest != task.ModelGuide.Digest {
			facts.Policy.CatalogConflict = true
		}
	}

	expectedRev, _ := outboundExpectedParentRevision(*op, task, false)
	dec := modelguide.Active().EvaluateEligibility(facts)
	dec = applyNonExplorerParentHold(dec, facts, expectedRev)
	if !advice.Allowed && dec.Allowed {
		dec.Allowed = false
		dec.Verdict = "deny"
		dec.Reason = "existing_policy"
		dec.Code = modelguide.OutcomeDenyExistingPolicy
	}
	if dec.Allowed {
		advice = dec.Advice
	} else {
		advice.Allowed = false
		if advice.Reason == "" {
			advice.Reason = dec.Reason
		}
	}
	res := remoteEligibilityResult{advice: advice, decision: dec, facts: facts}
	applyOutboundEligibility(op, res)
	if !res.allowed() {
		kind := "task"
		if review {
			kind = "review"
		}
		return res, fmt.Errorf("%w: outbound %s transfer blocked (swarm=%s member=%s task=%s code=%s reason=%s)",
			ErrModelEligibilityRejected, kind, op.SwarmID, op.MemberName, op.TaskName, res.decision.Code, res.failureReason())
	}
	return res, nil
}

func inboundGuide(op remoteOpMessage, resolved lsclient.ResolvedModel, review bool) modelguide.Advice {
	return revalidateInboundEligibility(InboundMessageContext{}, op, resolved, review, false).advice
}

func revalidateInboundEligibility(
	meta InboundMessageContext,
	op remoteOpMessage,
	resolved lsclient.ResolvedModel,
	review bool,
	requirePeerMeta bool,
) remoteEligibilityResult {
	work := modelguide.Classify("worker", op.CostTier, op.ReadOnly, op.TaskName, op.Purpose)
	if op.GuideDigest != "" {
		work.Role = op.GuideRole
		work.Tier = op.GuideTier
	}
	if review {
		work.Role = "review"
		work.ReadOnly = true
	}

	// A remote catalog can resolve a host alias to a different checkpoint.
	// Validate the requested policy independently, then check the actual
	// execution model and use its brief. Never import an untrusted brief.
	if op.GuideDigest != "" {
		requested := modelguide.Evaluate(op.GuideID, work)
		if requested.Model != op.GuideID || requested.Digest != op.GuideDigest {
			adv := modelguide.Advice{Work: work, Reason: "Model guide revision differs between hosts. Check the installed collection."}
			var facts modelguide.EligibilityFacts
			if op.Eligibility != nil {
				facts = *cloneEligibilityFacts(op.Eligibility)
			}
			return rejectEligibilityResult(modelguide.OutcomeHoldUnattested, "hold", adv.Reason, adv, facts, facts.ProtectedScope)
		}
		if !requested.Allowed {
			var facts modelguide.EligibilityFacts
			if op.Eligibility != nil {
				facts = *cloneEligibilityFacts(op.Eligibility)
			}
			return rejectEligibilityResult(modelguide.OutcomeDenyExistingPolicy, "deny", requested.Reason, requested, facts, facts.ProtectedScope)
		}
	}

	_, _, inferredScope := inferRemoteEligibilityScope(op, work, review, nil)
	hasResolvedIdentity := strings.TrimSpace(resolved.Enum) != "" || strings.TrimSpace(resolved.Label) != ""

	peerOK := op.ProtoVersion != ComlinkProtoV1
	if requirePeerMeta {
		peerOK = peerOK && strings.TrimSpace(meta.PeerNumber) != "" && meta.ProtoVersion >= ComlinkProtoV2
	}

	if op.Eligibility == nil {
		// Never synthesize a parent or authorize via legacy advice alone when
		// remote eligibility facts are missing (inherited scope/pins are unknown).
		facts := modelguide.LegacyEligibilityFacts(modelguide.Active(), "", work)
		facts.ProtectedScope = inferredScope
		facts.ParentLinkage = modelguide.ParentLinkage{
			Scopes: cloneProtectedScope(inferredScope),
		}
		facts.ClassKnown = false
		facts.Provenance.Classified = false
		facts.Provenance.IdentityVerified = false
		facts.Provenance.Remote = true
		facts.Provenance.PeerVerified = peerOK
		facts.Provenance.BoundaryAvailable = peerOK
		if inferredScope.TouchesML {
			facts.Domain = modelguide.DomainML
			facts.MLAllowed = false
		}
		if !hasResolvedIdentity {
			facts.Provenance.AliasOnly = true
		}
		if !peerOK {
			adv := modelguide.Advice{Work: work, Reason: "peer protocol version does not support eligibility revalidation"}
			return rejectEligibilityResult(modelguide.OutcomeHoldUnattested, "hold", adv.Reason, adv, facts, inferredScope)
		}
		adv := modelguide.Advice{Work: work, Reason: "missing remote eligibility facts envelope"}
		return rejectEligibilityResult(modelguide.OutcomeHoldUnresolvedFacts, "hold", adv.Reason, adv, facts, inferredScope)
	}

	expectedRev := trustedParentRevision(op.SwarmID, op.TaskName, op.Generation, op.SpecRevision, !requirePeerMeta)
	facts := *cloneEligibilityFacts(op.Eligibility)
	inRev := strings.TrimSpace(facts.ParentLinkage.Revision)
	if expectedRev == "" || inRev == "" || inRev != expectedRev {
		facts.ParentLinkage.Current = false
		if inRev == "" {
			facts.ParentLinkage.Revision = ""
		} else {
			facts.ParentLinkage.Revision = expectedRev
		}
	} else {
		facts.ParentLinkage.Revision = expectedRev
	}
	facts.ProtectedScope = mergeMonotonicScope(facts.ProtectedScope, inferredScope)
	enforceMLExclusion(&facts)
	facts.Provenance.Remote = true
	facts.Provenance.PeerVerified = facts.Provenance.PeerVerified && peerOK
	facts.Provenance.BoundaryAvailable = facts.Provenance.BoundaryAvailable && peerOK

	if review {
		facts.Operation = modelguide.OpReview
		facts.Authority.Role = "review"
		facts.Authority.ReadOnly = true
		facts.ProtectedScope.ReadOnly = true
	} else {
		// Never trust a wire read_only claim to widen or downgrade a writable run.
		if op.GuideDigest != "" {
			facts.Authority.Role = work.Role
		} else if facts.Authority.Role == "" {
			facts.Authority.Role = work.Role
		}
		facts.Authority.ReadOnly = work.ReadOnly
	}
	if facts.Tier == "" {
		facts.Tier = work.Tier
	}

	protected := isProtectedOrPinned(facts)
	wireCanonical := strings.TrimSpace(facts.Provenance.CanonicalModelID)
	wireRequested := strings.TrimSpace(facts.Provenance.RequestedName)
	if wireCanonical != "" && wireRequested != "" && modelguide.Match(wireRequested) != wireCanonical {
		facts.Provenance.AliasMismatch = true
	}
	// Validate the dispatched canonical model ID before evaluating any non-strict alias remap.
	if !canonicalModelKnown(wireCanonical, work) {
		facts.ClassKnown = false
	}

	if !hasResolvedIdentity {
		facts.Provenance.AliasOnly = true
		facts.Provenance.IdentityVerified = false
		dec := modelguide.Active().EvaluateEligibility(facts)
		dec = applyNonExplorerParentHold(dec, facts, expectedRev)
		adv := dec.Advice
		adv.Allowed = false
		adv.Work = work
		adv.Reason = "assignment lacks actual resolved model identity"
		return remoteEligibilityResult{advice: adv, decision: dec, facts: facts}
	}

	actualID := modelguide.Match(resolved.Enum, resolved.Label)
	if facts.Policy.StrictPin {
		if wireCanonical != "" && actualID != wireCanonical {
			facts.Provenance.AliasMismatch = true
		}
		if wireRequested != "" && modelguide.Match(wireRequested) != actualID {
			facts.Provenance.AliasMismatch = true
		}
	} else if protected && wireCanonical != "" && wireCanonical != "default" && actualID == "default" {
		facts.Provenance.AliasMismatch = true
	}

	facts.Provenance.CanonicalModelID = actualID
	// For non-strict, non-mismatched alias remaps (e.g. "pro-next" -> "pro"),
	// clear RequestedName only after verifying wireRequested matched wireCanonical above.
	if !facts.Policy.StrictPin && !facts.Provenance.AliasMismatch {
		facts.Provenance.RequestedName = ""
	}
	facts.ClassKnown = facts.ClassKnown && canonicalModelKnown(actualID, work)

	dec := modelguide.Active().EvaluateEligibility(facts)
	dec = applyNonExplorerParentHold(dec, facts, expectedRev)
	adv := dec.Advice
	if !dec.Allowed {
		adv.Allowed = false
		if strings.TrimSpace(adv.Reason) == "" {
			adv.Reason = fmt.Sprintf("model eligibility rejected (%s)", dec.Code)
		}
	}
	return remoteEligibilityResult{advice: adv, decision: dec, facts: facts}
}

func revalidateTaperEligibility(
	meta InboundMessageContext,
	op remoteOpMessage,
	run *inboundRunHandle,
	targetEnum, targetLabel string,
	isFallback bool,
) remoteEligibilityResult {
	var (
		work           modelguide.Work
		storedFacts    *modelguide.EligibilityFacts
		storedScope    modelguide.ProtectedScope
		priorParentRev string
		runSpecRev     int
		runKey         inboundExecKey
		hasRunKey      bool
		priorDenied    bool
		priorDenyCode  string
		priorDenyMsg   string
	)
	if run != nil {
		run.switchMu.Lock()
		work = run.guideWork
		storedFacts = cloneEligibilityFacts(run.eligibilityFacts)
		storedScope = cloneProtectedScope(run.eligibilityScope)
		priorParentRev = run.parentRevision
		runSpecRev = run.specRevision
		runKey = run.key
		hasRunKey = strings.TrimSpace(runKey.swarmID) != "" || strings.TrimSpace(runKey.taskName) != "" || runKey.generation > 0
		priorDenied = run.eligibilityDenied
		priorDenyCode = run.eligibilityDenyCode
		priorDenyMsg = run.eligibilityDenyMsg
		run.switchMu.Unlock()
	}
	if work.Role == "" {
		work = modelguide.Classify("worker", "", false, op.TaskName)
	}
	if priorDenied {
		var facts modelguide.EligibilityFacts
		if storedFacts != nil {
			facts = *storedFacts
		}
		if priorDenyCode == "" {
			priorDenyCode = modelguide.OutcomeDenyExistingPolicy
		}
		if priorDenyMsg == "" {
			priorDenyMsg = "prior eligibility hard denial preserved"
		}
		verdict := "deny"
		if strings.HasPrefix(priorDenyCode, "hold:") {
			verdict = "hold"
		}
		return rejectEligibilityResult(priorDenyCode, verdict, priorDenyMsg, modelguide.Advice{Work: work}, facts, storedScope)
	}

	peerOK := strings.TrimSpace(meta.PeerNumber) != "" && meta.ProtoVersion >= ComlinkProtoV2
	targetEnum = strings.TrimSpace(targetEnum)
	targetLabel = strings.TrimSpace(targetLabel)
	hasTargetIdentity := targetEnum != "" || targetLabel != ""

	var expectedRev string
	metaMismatch := false
	if hasRunKey {
		expectedRev = trustedParentRevision(runKey.swarmID, runKey.taskName, runKey.generation, runSpecRev, false)
		if sw := strings.TrimSpace(op.SwarmID); sw != "" && sw != strings.TrimSpace(runKey.swarmID) {
			metaMismatch = true
		}
		if tn := strings.TrimSpace(op.TaskName); tn != "" && tn != strings.TrimSpace(runKey.taskName) {
			metaMismatch = true
		}
		if op.Generation != 0 && op.Generation != runKey.generation {
			metaMismatch = true
		}
		if op.SpecRevision != 0 && op.SpecRevision != runSpecRev {
			metaMismatch = true
		}
	} else {
		expectedRev = trustedParentRevision(op.SwarmID, op.TaskName, op.Generation, op.SpecRevision, false)
	}
	if priorParentRev != "" && expectedRev != "" && priorParentRev != expectedRev {
		metaMismatch = true
	}

	var facts modelguide.EligibilityFacts
	switch {
	case storedFacts != nil && op.Eligibility != nil:
		facts = *storedFacts
		incoming := *cloneEligibilityFacts(op.Eligibility)
		// Preserve schema/digest mismatches from the incoming taper envelope.
		if incoming.Schema != modelguide.EligibilitySchema {
			facts.Schema = incoming.Schema
		}
		if incoming.Policy.PolicySHA != modelguide.EligibilityPolicySHA() {
			facts.Policy.PolicySHA = incoming.Policy.PolicySHA
		}
		if incoming.Policy.ExpectedPolicySHA != "" && incoming.Policy.ExpectedPolicySHA != modelguide.EligibilityPolicySHA() {
			facts.Policy.ExpectedPolicySHA = incoming.Policy.ExpectedPolicySHA
		}
		if !canonicalModelKnown(incoming.Provenance.CanonicalModelID, work) {
			facts.ClassKnown = false
		}
		facts = mergeMonotonicFacts(facts, incoming)
	case storedFacts != nil:
		facts = *storedFacts
	case op.Eligibility != nil:
		facts = *cloneEligibilityFacts(op.Eligibility)
		if !canonicalModelKnown(facts.Provenance.CanonicalModelID, work) {
			facts.ClassKnown = false
		}
		inRev := strings.TrimSpace(facts.ParentLinkage.Revision)
		if expectedRev == "" || inRev == "" || inRev != expectedRev {
			facts.ParentLinkage.Current = false
			if inRev == "" {
				facts.ParentLinkage.Revision = ""
			} else {
				facts.ParentLinkage.Revision = expectedRev
			}
		} else {
			facts.ParentLinkage.Revision = expectedRev
		}
	default:
		// Never synthesize a parent when both stored run facts and incoming facts are missing.
		facts = modelguide.LegacyEligibilityFacts(modelguide.Active(), "", work)
		facts.ParentLinkage = modelguide.ParentLinkage{
			Scopes: cloneProtectedScope(storedScope),
		}
		facts.ClassKnown = false
		facts.Provenance.Classified = false
		facts.Provenance.IdentityVerified = false
		facts.Provenance.Remote = true
		facts.Provenance.PeerVerified = peerOK
		facts.Provenance.BoundaryAvailable = peerOK
		return rejectEligibilityResult(modelguide.OutcomeHoldUnresolvedFacts, "hold", "missing remote eligibility facts envelope", modelguide.Advice{Work: work}, facts, storedScope)
	}

	facts.ProtectedScope = mergeMonotonicScope(facts.ProtectedScope, storedScope)
	if !isZeroProtectedScope(storedScope) {
		facts.ParentLinkage.Scopes = mergeMonotonicScope(facts.ParentLinkage.Scopes, storedScope)
	}
	if metaMismatch || !isParentLinkageValidFor(facts.ParentLinkage, expectedRev) {
		facts.ParentLinkage.Current = false
	}
	_, _, inferredScope := inferRemoteEligibilityScope(op, work, false, nil)
	facts.ProtectedScope = mergeMonotonicScope(facts.ProtectedScope, inferredScope)
	enforceMLExclusion(&facts)
	facts.Provenance.Remote = true
	facts.Provenance.PeerVerified = facts.Provenance.PeerVerified && peerOK
	facts.Provenance.BoundaryAvailable = facts.Provenance.BoundaryAvailable && peerOK
	if isFallback {
		facts.Policy.IsFallback = true
	}

	pinnedCanonical := strings.TrimSpace(facts.Provenance.CanonicalModelID)
	if !canonicalModelKnown(pinnedCanonical, work) {
		facts.ClassKnown = false
	}

	if !hasTargetIdentity {
		facts.Provenance.AliasOnly = true
		facts.Provenance.IdentityVerified = false
		dec := modelguide.Active().EvaluateEligibility(facts)
		dec = applyNonExplorerParentHold(dec, facts, expectedRev)
		adv := dec.Advice
		adv.Allowed = false
		adv.Work = work
		adv.Reason = "taper target lacks resolved model identity"
		return remoteEligibilityResult{advice: adv, decision: dec, facts: facts}
	}

	targetID := modelguide.Match(targetEnum, targetLabel)
	if facts.Policy.StrictPin && pinnedCanonical != "" && targetID != pinnedCanonical {
		facts.Provenance.AliasMismatch = true
	} else if isProtectedOrPinned(facts) && pinnedCanonical != "" && pinnedCanonical != "default" && targetID == "default" {
		facts.Provenance.AliasMismatch = true
	}

	facts.Provenance.CanonicalModelID = targetID
	if !facts.Policy.StrictPin && !facts.Provenance.AliasMismatch {
		facts.Provenance.RequestedName = ""
	}
	facts.ClassKnown = facts.ClassKnown && canonicalModelKnown(targetID, work)
	facts.Authority.Role = work.Role
	facts.Authority.ReadOnly = work.ReadOnly
	facts.Tier = work.Tier

	dec := modelguide.Active().EvaluateEligibility(facts)
	dec = applyNonExplorerParentHold(dec, facts, expectedRev)
	adv := dec.Advice
	if !dec.Allowed {
		adv.Allowed = false
		if strings.TrimSpace(adv.Reason) == "" {
			adv.Reason = fmt.Sprintf("model eligibility rejected (%s)", dec.Code)
		}
	}
	return remoteEligibilityResult{advice: adv, decision: dec, facts: facts}
}

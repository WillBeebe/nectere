package swarm

import (
	"errors"
	"fmt"
	"log"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

var errEligibilityDenied = errors.New("model guide eligibility denied")

type eligibilityError struct {
	Decision modelguide.EligibilityDecision
	Role     string
}

func (e *eligibilityError) Error() string {
	role := nonEmpty(strings.TrimSpace(e.Role), nonEmpty(strings.TrimSpace(e.Decision.Advice.Work.Role), "assignment"))
	reason := strings.TrimSpace(e.Decision.Error)
	if reason == "" {
		if e.Decision.Code == modelguide.OutcomeDenyExistingPolicy && strings.TrimSpace(e.Decision.Advice.Reason) != "" {
			reason = e.Decision.Advice.Reason
		} else {
			reason = nonEmpty(strings.TrimSpace(e.Decision.Reason), "ineligible")
		}
	}
	return fmt.Sprintf("model guide declined %s work (%s): %s", role, e.Decision.Code, reason)
}

func (e *eligibilityError) Unwrap() error { return errEligibilityDenied }

type eligibilityValidatorSnapshot struct {
	Name                 string
	PublicID             string
	ConversationID       string
	ForkRootConvID       string
	ForkSourceConvID     string
	ModelEnum            string
	ModelLabel           string
	ModelRequested       string
	ModelFamily          string
	ProviderFamily       string
	Transport            string
	AssigneeChecked      string
	DisjointFromAssignee bool
	FromSpawnRequest     bool
}

type eligibilityParentHop struct {
	ChildSwarmID     string
	ParentSwarmID    string
	ParentGoalID     string
	ParentTaskID     string
	ParentTaskName   string
	ParentGeneration uint64
	GrantHash        string
	ParentCoordPubID string
	ParentLive       weak.Pointer[liveSwarm]
}

type eligibilityParentSnapshot struct {
	Seq              uint64
	SwarmID          string
	ChildGoalID      string
	ChildCoordPubID  string
	ParentSwarmID    string
	RootSwarmID      string
	ParentTaskID     string
	ParentTaskName   string
	GrantHash        string
	Revision         string
	ParentGeneration uint64
	Scope            modelguide.ProtectedScope
	ExpiresAt        *time.Time
	VerifiedAt       time.Time
	CapturedWall     time.Time
	Manager          weak.Pointer[Manager]
	Hops             []eligibilityParentHop
	Accepted         bool
	Trusted          bool
	Current          bool
	ScopeResolved    bool
	ScopeUnavailable bool
	MalformedExpiry  bool
	UsesCustomClock  bool
}

func cloneProtectedScope(s modelguide.ProtectedScope) modelguide.ProtectedScope {
	s.Domains = slices.Clone(s.Domains)
	return s
}

func cloneParentSnapshot(ps *eligibilityParentSnapshot) *eligibilityParentSnapshot {
	if ps == nil {
		return nil
	}
	cp := *ps
	cp.Scope = cloneProtectedScope(ps.Scope)
	cp.Hops = slices.Clone(ps.Hops)
	if ps.ExpiresAt != nil {
		t := *ps.ExpiresAt
		cp.ExpiresAt = &t
	}
	return &cp
}

type eligibilityOptions struct {
	Lineage                       *SwarmLineage
	ParentScope                   modelguide.ProtectedScope
	ParentLinkage                 *modelguide.ParentLinkage
	Policy                        *modelguide.PolicyFacts
	Capacity                      *modelguide.CapacityFacts
	Provenance                    *modelguide.ProvenanceFacts
	ParentSnapshot                *eligibilityParentSnapshot
	Now                           time.Time
	SwarmID                       string
	SwarmGoalID                   string
	SwarmDepth                    int
	RoleOverride                  string
	OperationOverride             string
	UpstreamRevision              string
	PinnedDepRevision             string
	PinnedDepFingerprint          string
	Hints                         []string
	LiveValidators                []eligibilityValidatorSnapshot
	LiveValidatorsChecked         bool
	IsFallback                    bool
	StrictPin                     bool
	FallbackAllowed               *bool
	RequireConcreteName           bool
	UpstreamDeclared              bool
	UpstreamAccepted              bool
	UpstreamTrusted               bool
	UpstreamCurrent               bool
	IndependentVal                bool
	ParentScopeResolved           bool
	PinnedDepsVerified            bool
	PinnedDepsAccepted            bool
	PinnedDepsTrusted             bool
	PinnedDepsCurrent             bool
	PinnedDepsScopeUnresolved     bool
	PinnedDepsAcceptedStale       bool
	PinnedDepsFreshnessUnverified bool
}

func modelGuideWork(role, tier string, readOnly bool, hints ...string) modelguide.Work {
	work := modelguide.Classify(role, tier, readOnly, hints...)
	if work.Role == "implement" && work.Tier == "" {
		work.Tier = CostTierStandard
	}
	return work
}

func modelGuideAdvice(work modelguide.Work, names ...string) modelguide.Advice {
	dec := evaluateEligibilityDecision(work, nil, nil, eligibilityOptions{}, names...)
	return eligibilityDecisionToAdvice(dec, work, dec.Advice.Model)
}

func guideForTask(mem *MemberRecord, task *TaskRecord) modelguide.Advice {
	if mem == nil {
		return modelguide.Advice{Reason: "missing member"}
	}
	dec := eligibilityForTask(mem, task)
	var work modelguide.Work
	if task == nil {
		work = modelGuideWork(mem.Role, mem.CostTier, false, mem.Agent, mem.Brief)
	} else {
		work = modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
	}
	return eligibilityDecisionToAdvice(dec, work, dec.Advice.Model)
}

func eligibilityDecisionToAdvice(dec modelguide.EligibilityDecision, fallbackWork modelguide.Work, fallbackModel string) modelguide.Advice {
	adv := dec.Advice
	if adv.Work.Role == "" {
		adv.Work = fallbackWork
	}
	if adv.Model == "" {
		adv.Model = fallbackModel
	}
	adv.Allowed = dec.Allowed
	if !dec.Allowed {
		adv.Score = 0
		adv.Brief = ""
		if dec.Code == modelguide.OutcomeDenyExistingPolicy && strings.TrimSpace(dec.Advice.Reason) != "" {
			adv.Reason = dec.Advice.Reason
		} else {
			detail := nonEmpty(strings.TrimSpace(dec.Error), nonEmpty(strings.TrimSpace(dec.Reason), "unresolved_facts"))
			if dec.Code != "" {
				adv.Reason = dec.Code + ": " + detail
			} else {
				adv.Reason = detail
			}
		}
	}
	return adv
}

type swarmEligibilityFingerprint struct {
	grantHash        string
	revision         string
	parentSwarmID    string
	parentTaskID     string
	scopeRisk        string
	scopeDomains     []string
	parentGeneration uint64
	hasSwarm         bool
	hasEvictedChild  bool
	hasParent        bool
	accepted         bool
	trusted          bool
	current          bool
	scopeResolved    bool
	scopeUnavailable bool
	malformedExpiry  bool
	touchesML        bool
	mlUnknown        bool
	classified       bool
	readOnly         bool
}

func (a swarmEligibilityFingerprint) equal(b swarmEligibilityFingerprint) bool {
	return a.hasSwarm == b.hasSwarm &&
		a.hasEvictedChild == b.hasEvictedChild &&
		a.hasParent == b.hasParent &&
		a.accepted == b.accepted &&
		a.trusted == b.trusted &&
		a.current == b.current &&
		a.scopeResolved == b.scopeResolved &&
		a.scopeUnavailable == b.scopeUnavailable &&
		a.malformedExpiry == b.malformedExpiry &&
		a.touchesML == b.touchesML &&
		a.mlUnknown == b.mlUnknown &&
		a.classified == b.classified &&
		a.readOnly == b.readOnly &&
		a.parentGeneration == b.parentGeneration &&
		a.grantHash == b.grantHash &&
		a.revision == b.revision &&
		a.parentSwarmID == b.parentSwarmID &&
		a.parentTaskID == b.parentTaskID &&
		a.scopeRisk == b.scopeRisk &&
		slices.Equal(a.scopeDomains, b.scopeDomains)
}

func currentSwarmEligibilityFingerprint(swarmID string) swarmEligibilityFingerprint {
	eligibilityCtxMu.RLock()
	defer eligibilityCtxMu.RUnlock()
	ss := eligSwarmByID[swarmID]
	if ss == nil {
		return swarmEligibilityFingerprint{}
	}
	fp := swarmEligibilityFingerprint{
		hasSwarm:        true,
		hasEvictedChild: ss.HasEvictedChild,
	}
	if ps := ss.ParentSnapshot; ps != nil {
		fp.hasParent = true
		fp.grantHash = ps.GrantHash
		fp.revision = ps.Revision
		fp.parentSwarmID = ps.ParentSwarmID
		fp.parentTaskID = ps.ParentTaskID
		fp.parentGeneration = ps.ParentGeneration
		fp.accepted = ps.Accepted
		fp.trusted = ps.Trusted
		fp.current = ps.Current
		fp.scopeResolved = ps.ScopeResolved
		fp.scopeUnavailable = ps.ScopeUnavailable
		fp.malformedExpiry = ps.MalformedExpiry
		fp.touchesML = ps.Scope.TouchesML
		fp.mlUnknown = ps.Scope.MLUnknown
		fp.classified = ps.Scope.Classified
		fp.readOnly = ps.Scope.ReadOnly
		fp.scopeRisk = ps.Scope.Risk
		fp.scopeDomains = slices.Clone(ps.Scope.Domains)
	}
	return fp
}

func inheritedScopeIsReadOnly(opt eligibilityOptions) bool {
	if inheritedProtectedScope(opt.Lineage, opt.ParentScope).ReadOnly {
		return true
	}
	return opt.ParentSnapshot != nil &&
		parentSnapshotMatchesLineage(opt.ParentSnapshot, opt.Lineage, opt.SwarmID) &&
		opt.ParentSnapshot.Scope.ReadOnly
}

// eligibilityForUnboundMember evaluates eligibility for a member with no bound
// task. Callers should pass readOnly=false unless the enclosing swarm or
// operation is strictly read-only (for example, cursor transitions in a child
// swarm whose inherited lineage scope is read-only).
func eligibilityForUnboundMember(mem *MemberRecord, readOnly bool, opts ...eligibilityOptions) modelguide.EligibilityDecision {
	var opt eligibilityOptions
	if len(opts) > 0 {
		opt = opts[0]
	} else {
		opt = lookupCompatEligibilityOptions(mem, nil)
	}
	if mem == nil {
		return unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "missing member")
	}
	work := modelGuideWork(mem.Role, mem.CostTier, readOnly, mem.Agent, mem.Brief)
	return evaluateEligibilityDecision(work, mem, nil, opt, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
}

func eligibilityForTask(mem *MemberRecord, task *TaskRecord, opts ...eligibilityOptions) modelguide.EligibilityDecision {
	var opt eligibilityOptions
	if len(opts) > 0 {
		opt = opts[0]
	} else {
		opt = lookupCompatEligibilityOptions(mem, task)
	}
	if mem == nil {
		return unresolvedEligibilityDecision(modelguide.ProtectedScope{}, "missing member")
	}
	if task == nil {
		// Fail closed: an unbound member has no task-level read-only boundary, so
		// default to readOnly=false (callers inside a verified read-only lineage
		// boundary use eligibilityForUnboundMember; reviewers use reviewEligibility).
		return eligibilityForUnboundMember(mem, false, opt)
	}
	// This is a worker lease, even for a member who also reviews other work.
	work := modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
	return evaluateEligibilityDecision(work, mem, task, opt, mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
}

func reviewEligibility(mem *MemberRecord, task *TaskRecord, opts ...eligibilityOptions) modelguide.EligibilityDecision {
	var opt eligibilityOptions
	if len(opts) > 0 {
		opt = opts[0]
	} else {
		opt = lookupCompatEligibilityOptions(mem, task)
	}
	tier := ""
	var hints []string
	if task != nil {
		tier = task.CostTier
		hints = append(hints, task.Name, task.Purpose)
		hints = append(hints, task.OwnedPaths...)
	}
	work := modelGuideWork(RoleVerifier, tier, true, hints...)
	// TransportExec reviewers run deterministic zero-token executables rather than
	// an LLM, so omit LLM model names (matching the default guide) while keeping
	// member tags/agent/brief, provider/domain, scope, and parent-linkage checks.
	var names []string
	if mem != nil && mem.Transport != TransportExec {
		names = []string{mem.ModelEnum, mem.ModelLabel, mem.ModelRequested}
	}
	return evaluateEligibilityDecision(work, mem, task, opt, names...)
}

func checkEligibility(dec modelguide.EligibilityDecision, role string) error {
	if dec.Allowed {
		return nil
	}
	return &eligibilityError{Decision: dec, Role: role}
}

func applyCatalogIdentity(facts *modelguide.EligibilityFacts, cat *modelguide.Catalog, names ...string) string {
	if facts == nil {
		return ""
	}
	if cat == nil {
		facts.ClassKnown = false
		return ""
	}
	canonicalID := cat.Match(names...)
	known := canonicalID != ""
	if known {
		known = cat.Evaluate(canonicalID, modelguide.Work{Role: "research", ReadOnly: true}).Model == canonicalID
	}
	facts.Provenance.CanonicalModelID = canonicalID
	// Always AND with caller ClassKnown; never overwrite false to true.
	facts.ClassKnown = facts.ClassKnown && known
	return canonicalID
}

func evaluateEligibilityFacts(facts modelguide.EligibilityFacts) modelguide.EligibilityDecision {
	requireDesignParent := facts.Authority.Role == "design" &&
		(isProtectedScope(facts.ProtectedScope) || isProtectedScope(facts.ParentLinkage.Scopes) ||
			hasAnyParentLinkageField(facts.ParentLinkage))
	return evaluateEligibilityFactsWithGuard(facts, requireDesignParent)
}

func evaluateEligibilityFactsWithGuard(facts modelguide.EligibilityFacts, requireDesignParent bool) modelguide.EligibilityDecision {
	cat := modelguide.Active()
	if modelguide.Err() != nil || cat == nil {
		msg := "modelguide catalog unavailable"
		if modelguide.Err() != nil {
			msg = "invalid model guide collection: " + modelguide.Err().Error()
		}
		return unresolvedEligibilityDecision(facts.ParentLinkage.Scopes.Union(facts.ProtectedScope), msg)
	}
	dec := cat.EvaluateEligibility(facts)
	if requireDesignParent && facts.Authority.Role == "design" && !hasValidParentLinkage(facts.ParentLinkage) {
		// Preserve Fari 5 Row 1..3 precedence (unresolved, domain_exclusion, authority);
		// fail closed as Row 4 hold:missing_parent ahead of Row 5..8.
		switch dec.Code {
		case modelguide.OutcomeHoldUnresolvedFacts, modelguide.OutcomeDenyDomainExclusion, modelguide.OutcomeDenyAuthority:
		default:
			dec.Verdict = "hold"
			dec.Reason = "missing_parent"
			dec.Code = modelguide.OutcomeHoldMissingParent
			dec.Allowed = false
			dec.Advice.Allowed = false
			dec.Advice.Score = 0
			dec.Advice.Brief = ""
			dec.Advice.Reason = "hold:missing_parent: design requires verified accepted trusted current parent and live independent validator"
		}
	}
	return dec
}

func evaluateEligibilityDecision(work modelguide.Work, mem *MemberRecord, task *TaskRecord, opt eligibilityOptions, names ...string) modelguide.EligibilityDecision {
	facts, requireDesignParent := buildEligibilityFactsWithMeta(work, mem, task, opt, names...)
	return evaluateEligibilityFactsWithGuard(facts, requireDesignParent)
}

func unresolvedEligibilityDecision(scope modelguide.ProtectedScope, detail string) modelguide.EligibilityDecision {
	return modelguide.EligibilityDecision{
		Schema:         modelguide.EligibilitySchema,
		Verdict:        "hold",
		Reason:         "unresolved_facts",
		Code:           modelguide.OutcomeHoldUnresolvedFacts,
		Allowed:        false,
		PolicySHA:      modelguide.EligibilityPolicySHA(),
		EffectiveScope: scope,
		Error:          detail,
	}
}

func hasAnyParentLinkageField(p modelguide.ParentLinkage) bool {
	return strings.TrimSpace(p.Revision) != "" ||
		p.Accepted || p.Trusted || p.Current || p.BoundedContract || p.IndependentTrustedValidator
}

func hasValidParentLinkage(p modelguide.ParentLinkage) bool {
	rev := strings.TrimSpace(p.Revision)
	return rev != "" && rev != "legacy-v1" && p.Accepted && p.Trusted && p.Current && p.BoundedContract && p.IndependentTrustedValidator
}

func isProtectedScope(s modelguide.ProtectedScope) bool {
	return s.TouchesML ||
		s.MLUnknown ||
		!s.Classified ||
		slices.Contains(s.Domains, modelguide.DomainML) ||
		slices.Contains(s.Domains, modelguide.DomainSecurity) ||
		s.Risk == modelguide.RiskHigh ||
		s.Risk == modelguide.RiskCritical
}

func hasNonZeroProtectedScope(s modelguide.ProtectedScope) bool {
	return len(s.Domains) > 0 || s.TouchesML || s.Classified || s.ReadOnly || s.Risk != "" || s.MLUnknown
}

func isMLInvolvedScope(s modelguide.ProtectedScope) bool {
	return s.TouchesML || s.MLUnknown || slices.Contains(s.Domains, modelguide.DomainML)
}

func isAnthropicCandidate(guideID string, names ...string) bool {
	gid := strings.ToLower(strings.TrimSpace(guideID))
	if gid == "opus" || gid == "sonnet" || gid == "haiku" ||
		strings.HasPrefix(gid, "claude-") || strings.HasPrefix(gid, "opus-") ||
		strings.HasPrefix(gid, "sonnet-") || strings.HasPrefix(gid, "haiku-") {
		return true
	}
	for _, raw := range names {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		if inferModelFamily(raw, "", "") == "anthropic" || inferModelFamily("", raw, "") == "anthropic" {
			return true
		}
	}
	return false
}

func isAnthropicMember(mem *MemberRecord) bool {
	if mem == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(mem.ModelFamily), "anthropic") ||
		strings.EqualFold(strings.TrimSpace(mem.ProviderFamily), "anthropic") {
		return true
	}
	return isAnthropicCandidate("", mem.ModelEnum, mem.ModelLabel, mem.ModelRequested)
}

func hasExplorerToken(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return false
	}
	if low == "explorer" || low == "explorer-only" || low == "explorer_only" {
		return true
	}
	for _, tok := range strings.FieldsFunc(low, func(r rune) bool {
		return (r < 'a' || r > 'z') && (r < '0' || r > '9')
	}) {
		if tok == "explorer" {
			return true
		}
	}
	return false
}

func isExplorerOnlyCandidate(guideID string, names ...string) bool {
	if hasExplorerToken(guideID) {
		return true
	}
	for _, raw := range names {
		if hasExplorerToken(raw) {
			return true
		}
	}
	return false
}

func isExplorerContext(mem *MemberRecord, task *TaskRecord, opt eligibilityOptions) bool {
	if strings.EqualFold(strings.TrimSpace(opt.RoleOverride), "explorer") {
		return true
	}
	if mem != nil {
		if strings.EqualFold(strings.TrimSpace(mem.Role), "explorer") || hasExplorerToken(mem.Agent) {
			return true
		}
		for _, tag := range mem.CapabilityTags {
			if hasExplorerToken(tag) {
				return true
			}
		}
	}
	if task != nil {
		if hasExplorerToken(task.RequiredAgent) {
			return true
		}
		for _, tag := range task.CapabilityTags {
			if hasExplorerToken(tag) {
				return true
			}
		}
	}
	for _, h := range opt.Hints {
		low := strings.ToLower(strings.TrimSpace(h))
		if low == "explorer" || low == "explorer-only" || low == "explorer_only" || low == "role:explorer" {
			return true
		}
	}
	return false
}

func maxEligibilityRisk(a, b string) string {
	rank := func(r string) int {
		switch r {
		case modelguide.RiskLow:
			return 1
		case modelguide.RiskMedium:
			return 2
		case modelguide.RiskHigh:
			return 3
		case modelguide.RiskCritical:
			return 4
		default:
			return 0
		}
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

func classifyEligibilityScope(readOnly bool, hints ...string) (primaryDomain string, scope modelguide.ProtectedScope, mixedChain bool, explorerTagged bool) {
	domainSet := make(map[string]struct{}, 4)
	classified := true
	touchesML := false
	mlUnknown := false
	risk := modelguide.RiskLow
	addDomain := func(d string) {
		domainSet[d] = struct{}{}
		if d == modelguide.DomainML {
			touchesML = true
			risk = maxEligibilityRisk(risk, modelguide.RiskHigh)
		} else if d == modelguide.DomainSecurity {
			risk = maxEligibilityRisk(risk, modelguide.RiskHigh)
		}
	}

	for _, raw := range hints {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		low := strings.ToLower(trimmed)
		if strings.Contains(low, "mixed-chain") || strings.Contains(low, "mixed_chain") {
			mixedChain = true
		}
		if strings.Contains(low, "ml-unknown") || strings.Contains(low, "ml_unknown") || strings.Contains(low, "unknown-ml") {
			mlUnknown = true
			risk = maxEligibilityRisk(risk, modelguide.RiskHigh)
		}
		if strings.Contains(low, "unclassified") || strings.Contains(low, "domain:unknown") {
			classified = false
			risk = maxEligibilityRisk(risk, modelguide.RiskHigh)
		}
		if strings.Contains(low, "protected:ml") || strings.Contains(low, "domain:ml") {
			addDomain(modelguide.DomainML)
		}
		if strings.Contains(low, "protected:mixed") || strings.Contains(low, "domain:ml+code") {
			addDomain(modelguide.DomainML)
			addDomain(modelguide.DomainCode)
		}
		if strings.Contains(low, "domain:security") {
			addDomain(modelguide.DomainSecurity)
		}
		if strings.Contains(low, "domain:systems") {
			addDomain(modelguide.DomainSystems)
		}
		if strings.Contains(low, "domain:docs") {
			addDomain(modelguide.DomainDocs)
		}
		if strings.Contains(low, "domain:code") {
			addDomain(modelguide.DomainCode)
		}
		if strings.Contains(low, "explorer-only") || strings.Contains(low, "explorer_only") || strings.Contains(low, "role:explorer") {
			explorerTagged = true
		}
		for _, ext := range []string{".pt", ".pth", ".ckpt", ".safetensors", ".gguf", ".onnx", ".ipynb", ".npz", ".npy"} {
			if strings.HasSuffix(low, ext) || strings.Contains(low, ext+" ") || strings.Contains(low, ext+"/") {
				addDomain(modelguide.DomainML)
			}
		}
		if strings.HasSuffix(low, ".md") || strings.Contains(low, "docs/") {
			addDomain(modelguide.DomainDocs)
		}
		for _, ext := range []string{".go", ".fari", ".rs", ".ts", ".js", ".sh", ".sql"} {
			if strings.HasSuffix(low, ext) || strings.Contains(low, ext+" ") {
				addDomain(modelguide.DomainCode)
			}
		}
		for _, phrase := range []string{
			"machine learning", "deep learning", "fine tune", "fine tuning",
			"model weights", "model training", "neural network", "neural net",
			"latent coordination", "reinforcement learning", "training data", "training run",
		} {
			if strings.Contains(low, phrase) {
				addDomain(modelguide.DomainML)
			}
		}

		words := strings.FieldsFunc(low, func(r rune) bool {
			return (r < 'a' || r > 'z') && (r < '0' || r > '9')
		})
		for _, w := range words {
			switch w {
			case "ml", "mlops", "pytorch", "torch", "tensorflow", "tfrecord", "jax", "flax",
				"keras", "onnx", "safetensors", "cuda", "triton", "lora", "qlora",
				"finetune", "finetuning", "pretrain", "pretraining", "distill", "distillation",
				"backprop", "autograd", "gradient", "gradients", "optimizer",
				"embedding", "embeddings", "dataset", "datasets", "rlhf", "dpo", "sft":
				addDomain(modelguide.DomainML)
			case "security", "crypto", "kms", "secret", "secrets", "credential", "credentials",
				"vulnerability", "cve", "rbac", "oauth":
				addDomain(modelguide.DomainSecurity)
			case "systems", "kernel", "syscall", "cgroup", "ebpf", "bootloader":
				addDomain(modelguide.DomainSystems)
			case "docs", "readme", "documentation":
				addDomain(modelguide.DomainDocs)
			case "protected", "confidential", "restricted", "sensitive":
				risk = maxEligibilityRisk(risk, modelguide.RiskHigh)
			case "explorer":
				explorerTagged = true
			}
		}
	}

	if len(domainSet) == 0 {
		domainSet[modelguide.DomainGeneral] = struct{}{}
	}
	domains := make([]string, 0, len(domainSet))
	for d := range domainSet {
		domains = append(domains, d)
	}
	slices.Sort(domains)

	switch {
	case slices.Contains(domains, modelguide.DomainML):
		primaryDomain = modelguide.DomainML
	case slices.Contains(domains, modelguide.DomainSecurity):
		primaryDomain = modelguide.DomainSecurity
	case slices.Contains(domains, modelguide.DomainSystems):
		primaryDomain = modelguide.DomainSystems
	case slices.Contains(domains, modelguide.DomainCode):
		primaryDomain = modelguide.DomainCode
	case slices.Contains(domains, modelguide.DomainDocs):
		primaryDomain = modelguide.DomainDocs
	default:
		primaryDomain = modelguide.DomainGeneral
	}

	scope = modelguide.ProtectedScope{
		Domains:    domains,
		TouchesML:  touchesML,
		Classified: classified,
		ReadOnly:   readOnly,
		Risk:       risk,
		MLUnknown:  mlUnknown,
	}
	return primaryDomain, scope, mixedChain, explorerTagged
}

func defaultClassifiedScope() modelguide.ProtectedScope {
	return modelguide.ProtectedScope{
		Domains:    []string{modelguide.DomainGeneral},
		Classified: true,
		Risk:       modelguide.RiskLow,
	}
}

func unionScopeWithoutReadOnly(base, add modelguide.ProtectedScope) modelguide.ProtectedScope {
	add.ReadOnly = false
	return base.Union(add)
}

func classifyTaskRecordScope(task *TaskRecord, includeReadOnly bool) modelguide.ProtectedScope {
	if task == nil {
		return defaultClassifiedScope()
	}
	hints := make([]string, 0, 4+len(task.OwnedPaths)+len(task.ReadPaths)+len(task.CapabilityTags))
	hints = append(hints, task.Name, task.Purpose, task.Scope, task.RequiredAgent)
	hints = append(hints, task.OwnedPaths...)
	hints = append(hints, task.ReadPaths...)
	hints = append(hints, task.CapabilityTags...)
	if task.Lease != nil && task.Lease.Envelope != nil {
		hints = append(hints, task.Lease.Envelope.PathPrefixes...)
		hints = append(hints, task.Lease.Envelope.ParentPathPrefixes...)
	}
	_, scope, _, _ := classifyEligibilityScope(includeReadOnly && task.ReadOnly, hints...)
	return scope
}

func classifySwarmGoalScope(title, goal string) (modelguide.ProtectedScope, bool) {
	if strings.TrimSpace(title) == "" && strings.TrimSpace(goal) == "" {
		return defaultClassifiedScope(), false
	}
	_, raw, _, _ := classifyEligibilityScope(false, title, goal)
	if !raw.TouchesML && !raw.MLUnknown && raw.Classified {
		return defaultClassifiedScope(), false
	}
	out := defaultClassifiedScope()
	if raw.TouchesML {
		out.Domains = []string{modelguide.DomainML}
		out.TouchesML = true
		out.Risk = modelguide.RiskHigh
	}
	if raw.MLUnknown {
		out.MLUnknown = true
		out.Risk = modelguide.RiskHigh
	}
	if !raw.Classified {
		out.Classified = false
		out.Risk = modelguide.RiskHigh
	}
	return out, true
}

func hasDeclaredLineage(lineage *SwarmLineage) bool {
	if lineage == nil {
		return false
	}
	return lineage.Depth > 0 ||
		strings.TrimSpace(lineage.ParentSwarmID) != "" ||
		strings.TrimSpace(lineage.ParentTaskID) != "" ||
		strings.TrimSpace(lineage.ParentTaskName) != "" ||
		strings.TrimSpace(lineage.DelegationGrantHash) != "" ||
		lineage.DelegationGrant != nil ||
		lineage.ParentLease != nil ||
		len(lineage.GrantChain) > 0
}

func inheritedProtectedScope(lineage *SwarmLineage, parentScope modelguide.ProtectedScope) modelguide.ProtectedScope {
	base := defaultClassifiedScope()
	if hasNonZeroProtectedScope(parentScope) {
		base = cloneProtectedScope(parentScope)
	}
	if lineage == nil {
		return base
	}
	hints := make([]string, 0, len(lineage.PathEnvelope)+len(lineage.AncestorTasks)+len(lineage.GrantChain)*2+4)
	if lineage.ParentTaskName != "" {
		hints = append(hints, lineage.ParentTaskName)
	}
	hints = append(hints, lineage.PathEnvelope...)
	for _, ref := range lineage.AncestorTasks {
		if ref.TaskName != "" {
			hints = append(hints, ref.TaskName)
		}
	}
	if lineage.DelegationGrant != nil {
		hints = append(hints, lineage.DelegationGrant.PathEnvelope...)
	}
	for i := range lineage.GrantChain {
		hints = append(hints, lineage.GrantChain[i].PathEnvelope...)
	}
	if lineage.SubLeaseEnvelope != nil {
		hints = append(hints, lineage.SubLeaseEnvelope.PathPrefixes...)
		hints = append(hints, lineage.SubLeaseEnvelope.ParentPathPrefixes...)
	}
	if len(hints) == 0 {
		return base
	}
	_, linScope, _, _ := classifyEligibilityScope(false, hints...)
	return base.Union(linScope)
}

func parseStrictTimestampUTC(raw string) (time.Time, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, false, nil
	}
	t, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return time.Time{}, false, err
	}
	return t.UTC(), true, nil
}

func checkGrantExpiry(g *DelegationGrant, now time.Time) (malformed bool, expired bool, earliest *time.Time) {
	if g == nil {
		return false, false, nil
	}
	var issuedAt time.Time
	var hasIssued bool
	if t, ok, err := parseStrictTimestampUTC(g.IssuedAtUTC); err != nil {
		malformed = true
	} else if ok {
		issuedAt, hasIssued = t, true
	}
	consider := func(raw string, checkAfterIssued bool) {
		t, ok, err := parseStrictTimestampUTC(raw)
		if err != nil {
			malformed = true
			return
		}
		if !ok {
			return
		}
		if checkAfterIssued && hasIssued && t.Before(issuedAt) {
			malformed = true
			return
		}
		if earliest == nil || t.Before(*earliest) {
			cp := t
			earliest = &cp
		}
		if !now.IsZero() && now.After(t) {
			expired = true
		}
	}
	consider(g.ExpiresAtUTC, true)
	consider(g.Budget.DeadlineAtUTC, false)
	return malformed, expired, earliest
}

func checkLineageExpiry(lineage *SwarmLineage, now time.Time) (malformed bool, expired bool, earliest *time.Time) {
	if lineage == nil {
		return false, false, nil
	}
	merge := func(g *DelegationGrant) {
		m, e, t := checkGrantExpiry(g, now)
		malformed = malformed || m
		expired = expired || e
		if t != nil && (earliest == nil || t.Before(*earliest)) {
			cp := *t
			earliest = &cp
		}
	}
	merge(lineage.DelegationGrant)
	for i := range lineage.GrantChain {
		merge(&lineage.GrantChain[i])
	}
	return malformed, expired, earliest
}

func hasMalformedLineageExpiry(lineage *SwarmLineage, now time.Time) bool {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	malformed, _, _ := checkLineageExpiry(lineage, now)
	return malformed
}

func pinnedDepsFingerprint(deps []nex.TaskDependency) string {
	if len(deps) == 0 {
		return ""
	}
	parts := make([]string, len(deps))
	for i, d := range deps {
		parts[i] = strings.TrimSpace(d.Input) + "|" + strings.TrimSpace(d.TaskID) + "|" +
			strings.TrimSpace(d.ProtocolID) + "|" + strings.TrimSpace(d.Head) + "|" +
			strings.TrimSpace(d.Slot) + "|" + strings.TrimSpace(d.Digest) + "|" + string(d.Outcome)
	}
	slices.Sort(parts)
	return strings.Join(parts, ";")
}

func hasMatchingLiveIndependentValidator(validators []eligibilityValidatorSnapshot, task *TaskRecord, mem *MemberRecord, effectiveScope modelguide.ProtectedScope) bool {
	if len(validators) == 0 || task == nil {
		return false
	}
	mlInvolved := isMLInvolvedScope(effectiveScope)
	assignee := normalizeMemberName(task.Assignee)
	memName := ""
	memPub := ""
	memConv := ""
	memForkRoot := ""
	memForkSrc := ""
	if mem != nil {
		memName = normalizeMemberName(mem.Name)
		memPub = strings.TrimSpace(mem.PublicID)
		memConv = strings.TrimSpace(mem.ConversationID)
		memForkRoot = strings.TrimSpace(mem.ForkRootConvID)
		memForkSrc = strings.TrimSpace(mem.ForkSourceConvID)
	}
	reqWitnesses := make([]string, 0, len(task.RequiredWitnesses))
	for _, w := range task.RequiredWitnesses {
		if wn := normalizeMemberName(w); wn != "" {
			reqWitnesses = append(reqWitnesses, wn)
		}
	}
	for _, v := range validators {
		vn := normalizeMemberName(v.Name)
		if vn == "" || strings.TrimSpace(v.PublicID) == "" {
			continue
		}
		if len(reqWitnesses) > 0 {
			if !slices.Contains(reqWitnesses, vn) {
				continue
			}
		} else if !v.FromSpawnRequest {
			continue
		}
		if v.ForkRootConvID != "" || v.ForkSourceConvID != "" {
			continue
		}
		if assignee != "" {
			if vn == assignee {
				continue
			}
			if v.AssigneeChecked != "" && v.AssigneeChecked == assignee && !v.DisjointFromAssignee {
				continue
			}
		}
		if memName != "" && vn == memName {
			continue
		}
		if memPub != "" && v.PublicID == memPub {
			continue
		}
		if v.ConversationID != "" && (v.ConversationID == memConv || v.ConversationID == memForkRoot || v.ConversationID == memForkSrc) {
			continue
		}
		if isExplorerOnlyCandidate("", v.ModelEnum, v.ModelLabel, v.ModelRequested) {
			continue
		}
		if mlInvolved && (strings.EqualFold(strings.TrimSpace(v.ModelFamily), "anthropic") ||
			strings.EqualFold(strings.TrimSpace(v.ProviderFamily), "anthropic") ||
			isAnthropicCandidate("", v.ModelEnum, v.ModelLabel, v.ModelRequested)) {
			continue
		}
		return true
	}
	return false
}

func resolveEligibilityNow(opt eligibilityOptions) time.Time {
	if !opt.Now.IsZero() {
		return opt.Now.UTC()
	}
	if opt.ParentSnapshot != nil && opt.ParentSnapshot.UsesCustomClock && !opt.ParentSnapshot.VerifiedAt.IsZero() {
		return opt.ParentSnapshot.VerifiedAt.UTC()
	}
	return time.Now().UTC()
}

func parentSnapshotMatchesLineage(ps *eligibilityParentSnapshot, lineage *SwarmLineage, swarmID string) bool {
	if ps == nil || lineage == nil {
		return false
	}
	if swarmID != "" && ps.SwarmID != "" && ps.SwarmID != swarmID {
		return false
	}
	if strings.TrimSpace(lineage.ParentSwarmID) != "" && ps.ParentSwarmID != strings.TrimSpace(lineage.ParentSwarmID) {
		return false
	}
	if strings.TrimSpace(lineage.DelegationGrantHash) != "" && ps.GrantHash != strings.TrimSpace(lineage.DelegationGrantHash) {
		return false
	}
	if strings.TrimSpace(lineage.ParentTaskID) != "" && ps.ParentTaskID != "" && ps.ParentTaskID != strings.TrimSpace(lineage.ParentTaskID) {
		return false
	}
	if lineage.ParentGeneration > 0 && ps.ParentGeneration > 0 && ps.ParentGeneration != lineage.ParentGeneration {
		return false
	}
	return true
}

func buildParentLinkage(lineage *SwarmLineage, task *TaskRecord, mem *MemberRecord, parentScope, combinedScope modelguide.ProtectedScope, opt eligibilityOptions) (modelguide.ParentLinkage, bool) {
	now := resolveEligibilityNow(opt)
	scopes := inheritedProtectedScope(lineage, parentScope)
	malformedExpiry, expired, _ := checkLineageExpiry(lineage, now)
	if opt.ParentSnapshot != nil {
		if opt.ParentSnapshot.MalformedExpiry {
			malformedExpiry = true
		}
		if opt.ParentSnapshot.ExpiresAt != nil && now.After(*opt.ParentSnapshot.ExpiresAt) {
			expired = true
		}
	}

	if opt.ParentLinkage != nil {
		p := *opt.ParentLinkage
		if hasNonZeroProtectedScope(p.Scopes) {
			p.Scopes = scopes.Union(p.Scopes)
		} else {
			p.Scopes = scopes
		}
		rev := strings.TrimSpace(p.Revision)
		if rev == "" || rev == "legacy-v1" || malformedExpiry || expired {
			p.Accepted = false
			p.Trusted = false
			p.Current = false
			if rev == "legacy-v1" {
				p.Revision = ""
			}
		}
		return p, malformedExpiry
	}

	// Never synthesize a legacy-v1 parent. Parent linkage starts unverified and
	// is populated only from cryptographically verified lineage or current pinned deps.
	var rev string
	var accepted, trusted, current bool
	pinnedOK := false
	pinnedRev := ""
	if task != nil && len(task.PinnedDeps) > 0 {
		fp := pinnedDepsFingerprint(task.PinnedDeps)
		if opt.PinnedDepsVerified && fp != "" && fp == opt.PinnedDepFingerprint {
			pinnedRev = strings.TrimSpace(opt.PinnedDepRevision)
			pinnedOK = pinnedRev != "" && pinnedRev != "legacy-v1"
		}
	}

	if lineage != nil && strings.TrimSpace(lineage.ParentSwarmID) != "" {
		if opt.ParentSnapshot != nil && parentSnapshotMatchesLineage(opt.ParentSnapshot, lineage, opt.SwarmID) &&
			!malformedExpiry && !expired && lineage.DelegationGrant != nil {
			grantHash := strings.TrimSpace(lineage.DelegationGrantHash)
			if grantHash != "" && DelegationGrantHash(*lineage.DelegationGrant) == grantHash &&
				VerifyDelegationGrant(lineage.DelegationGrant, nil, now) == nil &&
				((len(lineage.GrantChain) == 0 && lineage.DelegationGrant.Depth <= 1) ||
					VerifyGrantChain(lineage.GrantChain, lineage.DelegationGrant, nil, now) == nil) {
				snapRev := strings.TrimSpace(opt.ParentSnapshot.Revision)
				if snapRev != "" && snapRev != "legacy-v1" {
					rev = snapRev
					accepted = opt.ParentSnapshot.Accepted
					trusted = opt.ParentSnapshot.Trusted
					current = opt.ParentSnapshot.Current
				}
			}
		} else if opt.ParentSnapshot == nil && !malformedExpiry && !expired &&
			opt.UpstreamAccepted && opt.UpstreamTrusted && opt.UpstreamCurrent {
			candRev := strings.TrimSpace(opt.UpstreamRevision)
			if candRev != "" && candRev != "legacy-v1" &&
				(lineage.DelegationGrant == nil ||
					(strings.TrimSpace(lineage.DelegationGrantHash) != "" &&
						DelegationGrantHash(*lineage.DelegationGrant) == strings.TrimSpace(lineage.DelegationGrantHash) &&
						VerifyDelegationGrant(lineage.DelegationGrant, nil, now) == nil)) {
				rev = candRev
				accepted = true
				trusted = true
				current = true
			}
		}
		if task != nil && len(task.PinnedDeps) > 0 {
			if !pinnedOK {
				accepted = false
				trusted = false
				current = false
			} else {
				accepted = accepted && opt.PinnedDepsAccepted
				trusted = trusted && opt.PinnedDepsTrusted
				current = current && opt.PinnedDepsCurrent
			}
		}
	} else if task != nil && len(task.PinnedDeps) > 0 && pinnedOK {
		rev = pinnedRev
		accepted = opt.PinnedDepsAccepted
		trusted = opt.PinnedDepsTrusted
		current = opt.PinnedDepsCurrent
	}

	bounded := task != nil && task.ReadOnly && len(task.OwnedPaths) == 0 &&
		(len(task.ReadPaths) > 0 || (lineage != nil && len(lineage.PathEnvelope) > 0) || strings.TrimSpace(task.AcceptanceCriteria) != "")
	indep := opt.LiveValidatorsChecked && hasMatchingLiveIndependentValidator(opt.LiveValidators, task, mem, combinedScope)
	return modelguide.ParentLinkage{
		Revision:                    rev,
		Accepted:                    accepted,
		Trusted:                     trusted,
		Current:                     current,
		Scopes:                      scopes,
		BoundedContract:             bounded,
		IndependentTrustedValidator: indep,
	}, malformedExpiry
}

func isAutoQueryString(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	return low == "auto" || strings.HasPrefix(low, "auto:")
}

func requiresRealParentForDesign(role string, scope modelguide.ProtectedScope, task *TaskRecord, opt eligibilityOptions) bool {
	if role != "design" {
		return false
	}
	if isProtectedScope(scope) {
		return true
	}
	if opt.UpstreamDeclared || opt.ParentLinkage != nil || opt.ParentSnapshot != nil || opt.SwarmDepth > 0 || hasDeclaredLineage(opt.Lineage) {
		return true
	}
	if task != nil && (len(task.PinnedDeps) > 0 || (task.Lease != nil && task.Lease.ParentLease != nil)) {
		return true
	}
	return false
}

func buildEligibilityFacts(work modelguide.Work, mem *MemberRecord, task *TaskRecord, opt eligibilityOptions, names ...string) modelguide.EligibilityFacts {
	facts, _ := buildEligibilityFactsWithMeta(work, mem, task, opt, names...)
	return facts
}

func buildEligibilityFactsWithMeta(work modelguide.Work, mem *MemberRecord, task *TaskRecord, opt eligibilityOptions, names ...string) (modelguide.EligibilityFacts, bool) {
	cat := modelguide.Active()
	var hints []string
	hints = append(hints, opt.Hints...)
	if task != nil {
		hints = append(hints, task.Name, task.Purpose, task.Scope, task.RequiredAgent)
		hints = append(hints, task.OwnedPaths...)
		hints = append(hints, task.ReadPaths...)
		hints = append(hints, task.CapabilityTags...)
		if task.Lease != nil && task.Lease.Envelope != nil {
			hints = append(hints, task.Lease.Envelope.PathPrefixes...)
			hints = append(hints, task.Lease.Envelope.ParentPathPrefixes...)
		}
	}
	if mem != nil {
		hints = append(hints, mem.Agent, mem.Brief)
		hints = append(hints, mem.CapabilityTags...)
	}

	readOnlyScope := work.ReadOnly || (task != nil && task.ReadOnly)
	_, taskScope, mixedChainTag, _ := classifyEligibilityScope(readOnlyScope, hints...)
	parentScope := inheritedProtectedScope(opt.Lineage, opt.ParentScope)
	if opt.ParentSnapshot != nil && parentSnapshotMatchesLineage(opt.ParentSnapshot, opt.Lineage, opt.SwarmID) {
		if hasNonZeroProtectedScope(opt.ParentSnapshot.Scope) {
			parentScope = parentScope.Union(opt.ParentSnapshot.Scope)
		}
		if opt.ParentSnapshot.ScopeUnavailable && !isMLInvolvedScope(parentScope) {
			parentScope.MLUnknown = true
			parentScope.Classified = false
			parentScope.Risk = maxEligibilityRisk(parentScope.Risk, modelguide.RiskHigh)
		}
	}
	if opt.PinnedDepsScopeUnresolved && !isMLInvolvedScope(parentScope) {
		parentScope.MLUnknown = true
		parentScope.Classified = false
		parentScope.Risk = maxEligibilityRisk(parentScope.Risk, modelguide.RiskHigh)
	}
	combinedScope := parentScope.Union(taskScope)
	primaryDomain := modelguide.DomainGeneral
	switch {
	case slices.Contains(combinedScope.Domains, modelguide.DomainML):
		primaryDomain = modelguide.DomainML
	case slices.Contains(combinedScope.Domains, modelguide.DomainSecurity):
		primaryDomain = modelguide.DomainSecurity
	case slices.Contains(combinedScope.Domains, modelguide.DomainSystems):
		primaryDomain = modelguide.DomainSystems
	case slices.Contains(combinedScope.Domains, modelguide.DomainCode):
		primaryDomain = modelguide.DomainCode
	case slices.Contains(combinedScope.Domains, modelguide.DomainDocs):
		primaryDomain = modelguide.DomainDocs
	}

	canonicalID := "default"
	classKnown := cat != nil && modelguide.Err() == nil
	if cat != nil {
		canonicalID = cat.Match(names...)
	}
	explorerCtx := isExplorerContext(mem, task, opt)
	explorerOnlyModel := isExplorerOnlyCandidate(canonicalID, names...)
	protected := isProtectedScope(combinedScope) || explorerCtx || explorerOnlyModel || opt.RequireConcreteName

	role := work.Role
	if opt.RoleOverride != "" {
		role = strings.ToLower(strings.TrimSpace(opt.RoleOverride))
	} else if explorerCtx && role != "review" {
		role = "explorer"
		combinedScope.ReadOnly = true
		readOnlyScope = true
	}

	authReadOnly := work.ReadOnly
	if role == "explorer" {
		authReadOnly = work.ReadOnly && (task == nil || task.ReadOnly)
	}
	op := opt.OperationOverride
	if op == "" {
		if task != nil && task.ReadOnly && len(task.OwnedPaths) > 0 {
			// Guard against read-only scope laundering via writable owned paths.
			op = modelguide.OpWrite
		} else if authReadOnly {
			switch role {
			case "review":
				op = modelguide.OpReview
			case "plan":
				op = modelguide.OpPlan
			case "design":
				op = modelguide.OpDesign
			default:
				op = modelguide.OpRead
			}
		} else if role == "design" {
			op = modelguide.OpDesign
		} else {
			op = modelguide.OpWrite
		}
	}

	legacyRole := role
	if legacyRole == "explorer" {
		legacyRole = "research"
	}
	eligibleRole := (modelguide.Work{Role: legacyRole, Tier: work.Tier, ReadOnly: authReadOnly && op != modelguide.OpWrite}).Valid()

	requireDesignParent := requiresRealParentForDesign(role, combinedScope, task, opt) || (role == "design" && explorerCtx)
	parentLinkage, malformedExpiry := buildParentLinkage(opt.Lineage, task, mem, parentScope, combinedScope, opt)

	var concreteNames []string
	var aliasOnly bool
	var requestedName string
	for _, n := range names {
		if strings.TrimSpace(n) != "" && !isAutoQueryString(n) {
			concreteNames = append(concreteNames, strings.TrimSpace(n))
		}
	}
	if opt.RequireConcreteName && len(concreteNames) == 0 {
		aliasOnly = true
	} else if mem != nil {
		hasEnum := strings.TrimSpace(mem.ModelEnum) != "" && !isAutoQueryString(mem.ModelEnum)
		hasLabel := strings.TrimSpace(mem.ModelLabel) != "" && !isAutoQueryString(mem.ModelLabel)
		if !hasEnum && !hasLabel {
			if protected && ((strings.TrimSpace(mem.ModelRequested) != "" && !isAutoQueryString(mem.ModelRequested)) || opt.RequireConcreteName) {
				aliasOnly = true
			}
		} else if protected && strings.TrimSpace(mem.ModelRequested) != "" && !isAutoQueryString(mem.ModelRequested) {
			requestedName = strings.TrimSpace(mem.ModelRequested)
		}
	} else if opt.RequireConcreteName {
		// Without a MemberRecord, callers demanding a resolved concrete identity
		// cannot bypass missing enum/label checks via a lone alias or ("", "", requestedModel).
		hasEnum := len(names) > 0 && strings.TrimSpace(names[0]) != "" && !isAutoQueryString(names[0])
		hasLabel := len(names) > 1 && strings.TrimSpace(names[1]) != "" && !isAutoQueryString(names[1])
		if (!hasEnum && !hasLabel) || (len(names) == 1 && protected) {
			aliasOnly = true
		} else if protected && (hasEnum || hasLabel) && len(names) > 2 && strings.TrimSpace(names[2]) != "" && !isAutoQueryString(names[2]) {
			requestedName = strings.TrimSpace(names[2])
		}
	}

	prov := modelguide.ProvenanceFacts{
		Source:            "swarm",
		Origin:            "modelguide",
		Classified:        combinedScope.Classified,
		IdentityVerified:  true,
		CanonicalModelID:  canonicalID,
		RequestedName:     requestedName,
		AliasOnly:         aliasOnly,
		BoundaryAvailable: !malformedExpiry,
		PeerVerified:      true,
		MixedChain:        mixedChainTag || (protected && task != nil && task.Status == TaskStatusReported && !task.ReportModelStable),
		EvidenceChanged:   opt.PinnedDepsAcceptedStale || (opt.PinnedDepsFreshnessUnverified && task != nil && len(task.PinnedDeps) > 0),
	}
	if mem != nil && mem.Transport == TransportComlink && protected {
		prov.Remote = true
		prov.PeerVerified = strings.TrimSpace(mem.ComlinkPeer) != ""
	}
	if opt.Provenance != nil {
		p := *opt.Provenance
		if p.CanonicalModelID == "" {
			p.CanonicalModelID = canonicalID
		}
		if p.Source == "" {
			p.Source = prov.Source
		}
		if p.Origin == "" {
			p.Origin = prov.Origin
		}
		prov = p
	}

	policyFacts := modelguide.PolicyFacts{
		PolicySHA:       modelguide.EligibilityPolicySHA(),
		ConstraintsOK:   true,
		StrictPin:       opt.StrictPin,
		IsFallback:      opt.IsFallback || (mem != nil && mem.FallbackFrom3P),
		FallbackAllowed: !protected,
	}
	if opt.FallbackAllowed != nil {
		policyFacts.FallbackAllowed = *opt.FallbackAllowed
	}
	if opt.Policy != nil {
		policyFacts = *opt.Policy
	}

	capFacts := modelguide.CapacityFacts{
		Healthy:  true,
		BudgetOK: true,
		Reserved: true,
	}
	if opt.Capacity != nil {
		capFacts = *opt.Capacity
	}

	mlAllowed := !isAnthropicCandidate(canonicalID, names...) && !isAnthropicMember(mem)
	// Do not let nil-member legacy review checks fail solely due to missing names,
	// while still failing closed on protected/ML/mixed/explorer paths when unattested.
	if protected && mem == nil && len(concreteNames) == 0 && opt.Provenance == nil {
		prov.AliasOnly = true
	}

	facts := modelguide.EligibilityFacts{
		Schema:     modelguide.EligibilitySchema,
		Domain:     primaryDomain,
		Operation:  op,
		Tier:       work.Tier,
		MLAllowed:  mlAllowed,
		ClassKnown: classKnown,
		Authority: modelguide.AuthorityFacts{
			Role:               role,
			ReadOnly:           authReadOnly,
			ExplorerOnly:       explorerOnlyModel,
			AuthorizingOrWrite: !authReadOnly || op == modelguide.OpWrite || op == modelguide.OpReview || op == modelguide.OpDecide,
			EligibleRole:       eligibleRole,
		},
		ProtectedScope: combinedScope,
		Provenance:     prov,
		ParentLinkage:  parentLinkage,
		Policy:         policyFacts,
		Capacity:       capFacts,
	}
	applyCatalogIdentity(&facts, cat, names...)
	return facts, requireDesignParent
}

const (
	maxEligibilityCtxEntries = 8192
	evictEligibilityCtxBatch = 1024
)

type eligibilitySwarmSnapshot struct {
	Seq             uint64
	SwarmID         string
	GoalID          string
	ParentSwarmID   string
	Depth           int
	SwarmGoalScope  modelguide.ProtectedScope
	HasGoalScope    bool
	Lineage         *SwarmLineage
	ParentSnapshot  *eligibilityParentSnapshot
	Live            weak.Pointer[liveSwarm]
	HasEvictedChild bool
}

type eligibilityTaskSnapshot struct {
	Seq                       uint64
	SwarmID                   string
	GoalID                    string
	TaskID                    string
	ProtocolID                string
	SwarmDepth                int
	TaskScope                 modelguide.ProtectedScope
	ParentScope               modelguide.ProtectedScope
	Lineage                   *SwarmLineage
	ParentSnapshot            *eligibilityParentSnapshot
	PinnedDepFingerprint      string
	UpstreamDeclared          bool
	PinnedDepsVerified        bool
	PinnedDepsAccepted        bool
	PinnedDepsScopeUnresolved bool
	PinnedDepsAcceptedStale   bool
}

type eligibilityMemberRef struct {
	Seq     uint64
	SwarmID string
}

var (
	eligibilityCtxMu sync.RWMutex
	eligibilitySeq   atomic.Uint64

	eligParentBySwarm       = make(map[string]*eligibilityParentSnapshot)
	eligParentByGoal        = make(map[string]*eligibilityParentSnapshot)
	eligChildrenByPar       = make(map[string]map[string]struct{})
	eligSwarmByID           = make(map[string]*eligibilitySwarmSnapshot)
	eligSwarmByGoal         = make(map[string]*eligibilitySwarmSnapshot)
	eligTaskByID            = make(map[string]*eligibilityTaskSnapshot)
	eligTaskByProtocol      = make(map[string]*eligibilityTaskSnapshot)
	eligMemberByPub         = make(map[string]eligibilityMemberRef)
	eligEvictedChildParents = make(map[string]struct{})
	eligChildEvictedAny     bool
)

func markParentHasEvictedChildLocked(parentID string) {
	pid := strings.TrimSpace(parentID)
	if pid == "" {
		return
	}
	if _, exists := eligEvictedChildParents[pid]; !exists {
		if len(eligEvictedChildParents) >= maxEligibilityCtxEntries {
			eligChildEvictedAny = true
		} else {
			eligEvictedChildParents[pid] = struct{}{}
		}
	}
	if pss := eligSwarmByID[pid]; pss != nil && !pss.HasEvictedChild {
		pCopy := *pss
		pCopy.HasEvictedChild = true
		eligSwarmByID[pid] = &pCopy
		if pCopy.GoalID != "" {
			eligSwarmByGoal[pCopy.GoalID] = &pCopy
		}
	}
}

func hasEvictedChildLocked(parentID string) bool {
	pid := strings.TrimSpace(parentID)
	if pid == "" {
		return false
	}
	if eligChildEvictedAny {
		return true
	}
	if _, ok := eligEvictedChildParents[pid]; ok {
		return true
	}
	if ss := eligSwarmByID[pid]; ss != nil && ss.HasEvictedChild {
		return true
	}
	return false
}

func nextEligibilitySeq() uint64 { return eligibilitySeq.Add(1) }

func markScopeUnknownIfNotML(s *modelguide.ProtectedScope) {
	if s == nil || isMLInvolvedScope(*s) {
		return
	}
	s.MLUnknown = true
	s.Classified = false
	s.Risk = maxEligibilityRisk(s.Risk, modelguide.RiskHigh)
}

func evictOldestMapKeys[V any](m map[string]V, seqOf func(V) uint64, onDelete func(string, V)) {
	if len(m) < maxEligibilityCtxEntries {
		return
	}
	type item struct {
		key string
		seq uint64
	}
	items := make([]item, 0, len(m))
	for k, v := range m {
		items = append(items, item{key: k, seq: seqOf(v)})
	}
	slices.SortFunc(items, func(a, b item) int {
		if a.seq < b.seq {
			return -1
		}
		if a.seq > b.seq {
			return 1
		}
		return 0
	})
	for _, it := range items[:min(evictEligibilityCtxBatch, len(items))] {
		if v, ok := m[it.key]; ok {
			delete(m, it.key)
			if onDelete != nil {
				onDelete(it.key, v)
			}
		}
	}
}

func addChildLinkLocked(parentID, childID string) {
	if parentID == "" || childID == "" {
		return
	}
	kids := eligChildrenByPar[parentID]
	if kids == nil {
		kids = make(map[string]struct{}, 2)
		eligChildrenByPar[parentID] = kids
	}
	kids[childID] = struct{}{}
}

func evictOldestTasksLocked() {
	evictOldestMapKeys(eligTaskByID, func(ts *eligibilityTaskSnapshot) uint64 { return ts.Seq }, func(_ string, ts *eligibilityTaskSnapshot) {
		if ts != nil && ts.ProtocolID != "" {
			delete(eligTaskByProtocol, ts.ProtocolID)
		}
	})
}

func evictOldestSwarmsLocked() {
	evictOldestMapKeys(eligSwarmByID, func(ss *eligibilitySwarmSnapshot) uint64 { return ss.Seq }, func(_ string, ss *eligibilitySwarmSnapshot) {
		if ss == nil {
			return
		}
		if ss.GoalID != "" {
			delete(eligSwarmByGoal, ss.GoalID)
			delete(eligParentByGoal, ss.GoalID)
		}
		delete(eligParentBySwarm, ss.SwarmID)
		if ss.HasEvictedChild && ss.SwarmID != "" {
			markParentHasEvictedChildLocked(ss.SwarmID)
		}
		if ss.ParentSwarmID != "" {
			markParentHasEvictedChildLocked(ss.ParentSwarmID)
		}
		if kids := eligChildrenByPar[ss.ParentSwarmID]; kids != nil {
			delete(kids, ss.SwarmID)
			if len(kids) == 0 {
				delete(eligChildrenByPar, ss.ParentSwarmID)
			}
		}
	})
}

func evictOldestMembersLocked() {
	evictOldestMapKeys(eligMemberByPub, func(ref eligibilityMemberRef) uint64 { return ref.Seq }, nil)
}

func storeParentEligibilitySnapshot(goalID string, ps *eligibilityParentSnapshot) uint64 {
	if ps == nil || strings.TrimSpace(ps.SwarmID) == "" {
		return 0
	}
	cp := cloneParentSnapshot(ps)
	seq := nextEligibilitySeq()
	cp.Seq = seq
	eligibilityCtxMu.Lock()
	defer eligibilityCtxMu.Unlock()
	eligParentBySwarm[cp.SwarmID] = cp
	if gid := strings.TrimSpace(goalID); gid != "" {
		eligParentByGoal[gid] = cp
	}
	addChildLinkLocked(cp.ParentSwarmID, cp.SwarmID)
	if ss := eligSwarmByID[cp.SwarmID]; ss != nil {
		ssCopy := *ss
		ssCopy.Seq = seq
		ssCopy.ParentSnapshot = cp
		if cp.ParentSwarmID != "" {
			ssCopy.ParentSwarmID = cp.ParentSwarmID
		}
		eligSwarmByID[cp.SwarmID] = &ssCopy
		if ssCopy.GoalID != "" {
			eligSwarmByGoal[ssCopy.GoalID] = &ssCopy
		}
	}
	return seq
}

func stripCachedParentPositiveTrust(swarmID, goalID, grantHash string, seq uint64) {
	sid := strings.TrimSpace(swarmID)
	gid := strings.TrimSpace(goalID)
	if sid == "" && gid == "" {
		return
	}
	matches := func(cur *eligibilityParentSnapshot) bool {
		if cur == nil || (!cur.Accepted && !cur.Trusted && !cur.Current && cur.Revision == "") {
			return false
		}
		if cur.GrantHash != grantHash {
			return false
		}
		return seq == 0 || cur.Seq == seq
	}
	eligibilityCtxMu.Lock()
	defer eligibilityCtxMu.Unlock()
	if sid != "" {
		if cur := eligParentBySwarm[sid]; matches(cur) {
			eligParentBySwarm[sid] = cloneParentSnapshotWithoutPositiveTrust(cur)
		}
		if ss := eligSwarmByID[sid]; ss != nil && matches(ss.ParentSnapshot) {
			ssCopy := *ss
			ssCopy.ParentSnapshot = cloneParentSnapshotWithoutPositiveTrust(ss.ParentSnapshot)
			eligSwarmByID[sid] = &ssCopy
			if ssCopy.GoalID != "" && eligSwarmByGoal[ssCopy.GoalID] == ss {
				eligSwarmByGoal[ssCopy.GoalID] = &ssCopy
			}
		}
	}
	if gid != "" {
		if cur := eligParentByGoal[gid]; matches(cur) {
			eligParentByGoal[gid] = cloneParentSnapshotWithoutPositiveTrust(cur)
		}
	}
}

// lookupParentEligibilitySnapshot returns a clone of the cached parent snapshot
// matching lineage. Callers MUST NOT consume positive Accepted/Trusted/Current
// flags without revalidating live ancestor hops via lookupVerifiedParentSnapshotLocked
// (or stripping them via cloneParentSnapshotWithoutPositiveTrust).
func lookupParentEligibilitySnapshot(swarmID, goalID string, lineage *SwarmLineage) *eligibilityParentSnapshot {
	eligibilityCtxMu.RLock()
	var ps *eligibilityParentSnapshot
	if sid := strings.TrimSpace(swarmID); sid != "" {
		ps = eligParentBySwarm[sid]
	}
	if ps == nil {
		if gid := strings.TrimSpace(goalID); gid != "" {
			ps = eligParentByGoal[gid]
		}
	}
	if ps != nil {
		ps = cloneParentSnapshot(ps)
	}
	eligibilityCtxMu.RUnlock()
	if ps == nil || !parentSnapshotMatchesLineage(ps, lineage, swarmID) {
		return nil
	}
	return ps
}

type parentRevalidateStatus uint8

const (
	parentRevalidateUnneeded parentRevalidateStatus = iota
	parentRevalidateOK
	parentRevalidateContended
	parentRevalidateInvalid
)

func parentHopTaskAttached(pActive bool, pStatus, pGoalID, curChildID, parentTaskID, parentGoalID string, parentGen uint64, pTask *TaskRecord) bool {
	if !pActive || pStatus != SwarmStatusActive || pTask == nil {
		return false
	}
	if pTask.Status != TaskStatusActive || len(pTask.SupersededBy) > 0 || pTask.LifecycleReceipt != nil {
		return false
	}
	if !slices.Contains(pTask.ChildSwarmIDs, curChildID) {
		return false
	}
	if pTask.TaskID != parentTaskID || pTask.Generation != parentGen {
		return false
	}
	if pTask.Lease == nil || pTask.Lease.TaskID != parentTaskID || pTask.Lease.Generation != parentGen {
		return false
	}
	if pGoalID != "" && parentGoalID != "" && pGoalID != parentGoalID {
		return false
	}
	if pGoalID != "" && pTask.Lease.GoalID != pGoalID {
		return false
	}
	return true
}

// tryRLockWithBriefRetry acquires mu for reading without blocking indefinitely.
// It absorbs transient write locks from concurrent flush or housekeeping work
// while still failing closed promptly when the caller already holds mu on the
// same goroutine or an AB-BA lock inversion is in progress.
func tryRLockWithBriefRetry(mu *sync.RWMutex) bool {
	if mu.TryRLock() {
		return true
	}
	for range 16 {
		runtime.Gosched()
		if mu.TryRLock() {
			return true
		}
	}
	for _, d := range [...]time.Duration{
		50 * time.Microsecond,
		100 * time.Microsecond,
		250 * time.Microsecond,
		500 * time.Microsecond,
		time.Millisecond,
		2 * time.Millisecond,
		4 * time.Millisecond,
	} {
		time.Sleep(d)
		if mu.TryRLock() {
			return true
		}
	}
	return false
}

// revalidateParentHopUnderRLock verifies one ancestor hop without blocking.
// Returns (nextLineage, status) where parentRevalidateContended means parentLS.mu
// remained write-locked past the brief retry budget and callers must fail closed
// without assuming staleness.
func revalidateParentHopUnderRLock(parentLS *liveSwarm, hop eligibilityParentHop, curChildID, hopParentGoalID string) (*SwarmLineage, parentRevalidateStatus) {
	if parentLS == nil || !parentLS.active.Load() {
		return nil, parentRevalidateInvalid
	}
	if !tryRLockWithBriefRetry(&parentLS.mu) {
		return nil, parentRevalidateContended
	}
	defer parentLS.mu.RUnlock()
	if !parentLS.active.Load() || !parentLS.aggregate.Hydrated() {
		return nil, parentRevalidateInvalid
	}
	if strings.TrimSpace(parentLS.aggregate.SwarmID()) != hop.ParentSwarmID {
		return nil, parentRevalidateInvalid
	}
	pGoalID := strings.TrimSpace(parentLS.aggregate.NexumGoalID())
	if hop.ParentGoalID != "" && pGoalID != hop.ParentGoalID {
		return nil, parentRevalidateInvalid
	}
	var pTask *TaskRecord
	if tn := sanitizeName(hop.ParentTaskName); tn != "" {
		if cand := parentLS.aggregate.Task(tn); cand != nil && cand.TaskID == hop.ParentTaskID {
			pTask = cand
		}
	}
	if pTask == nil {
		pTask = findParentTaskInMap(parentLS.aggregate.Tasks(), hop.ParentTaskID, hop.ParentTaskName)
	}
	if !parentHopTaskAttached(true, parentLS.aggregate.Status(), pGoalID, curChildID, hop.ParentTaskID, hopParentGoalID, hop.ParentGeneration, pTask) {
		return nil, parentRevalidateInvalid
	}
	if parentLS.vault == nil {
		return nil, parentRevalidateInvalid
	}
	pub, ok, err := parentLS.vault.PublicKey(RoleCoordinator)
	if err != nil || !ok || pub.ID() != hop.ParentCoordPubID {
		return nil, parentRevalidateInvalid
	}
	return parentLS.aggregate.Lineage(), parentRevalidateOK
}

// revalidateParentEligibilitySnapshotLocked re-checks every recorded local ancestor
// hop using strictly non-blocking TryRLock acquisitions (never blocking across locks
// when the caller already holds ls.mu, and never holding eligibilityCtxMu).
func revalidateParentEligibilitySnapshotLocked(ls *liveSwarm, ps *eligibilityParentSnapshot, lineage *SwarmLineage) parentRevalidateStatus {
	if ps == nil || (!ps.Accepted && !ps.Trusted && !ps.Current) {
		return parentRevalidateUnneeded
	}
	if ls == nil || lineage == nil || !ls.active.Load() || !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return parentRevalidateInvalid
	}
	childID := strings.TrimSpace(ls.aggregate.SwarmID())
	childGoalID := strings.TrimSpace(ls.aggregate.NexumGoalID())
	if childID == "" || ps.SwarmID != childID || !parentSnapshotMatchesLineage(ps, lineage, childID) {
		return parentRevalidateInvalid
	}
	if ps.ChildGoalID != "" && childGoalID != ps.ChildGoalID {
		return parentRevalidateInvalid
	}
	if len(ps.Hops) == 0 || len(ps.Hops) > HardMaxRecursionDepth+3 {
		return parentRevalidateInvalid
	}
	if ps.GrantHash == "" || strings.TrimSpace(lineage.DelegationGrantHash) != ps.GrantHash || lineage.DelegationGrant == nil {
		return parentRevalidateInvalid
	}
	if DelegationGrantHash(*lineage.DelegationGrant) != ps.GrantHash {
		return parentRevalidateInvalid
	}
	if ps.ChildCoordPubID == "" || ls.vault == nil {
		return parentRevalidateInvalid
	}
	if cp, ok, err := ls.vault.PublicKey(RoleCoordinator); err != nil || !ok || cp.ID() != ps.ChildCoordPubID {
		return parentRevalidateInvalid
	}
	mgr := ps.Manager.Value()
	if mgr == nil {
		return parentRevalidateInvalid
	}
	now := time.Now().UTC()
	if mgr.lineageClockAtomic.Load() != nil || mgr.lineageClockNow != nil {
		now = mgr.nowForLineage().UTC()
		ps.UsesCustomClock = true
		ps.VerifiedAt = now
	} else if ps.UsesCustomClock {
		ps.UsesCustomClock = false
		ps.VerifiedAt = now
	}
	if ps.MalformedExpiry || (ps.ExpiresAt != nil && now.After(*ps.ExpiresAt)) {
		return parentRevalidateInvalid
	}
	if m, e, _ := checkLineageExpiry(lineage, now); m || e {
		return parentRevalidateInvalid
	}

	visited := make(map[string]bool, len(ps.Hops)+1)
	visited[childID] = true
	curChildID := childID
	curLineage := lineage
	for i, hop := range ps.Hops {
		if hop.ParentSwarmID == "" || visited[hop.ParentSwarmID] || hop.ChildSwarmID != curChildID ||
			hop.GrantHash == "" || hop.ParentTaskID == "" || hop.ParentGeneration == 0 || hop.ParentCoordPubID == "" {
			return parentRevalidateInvalid
		}
		if i == 0 && hop.GrantHash != ps.GrantHash {
			return parentRevalidateInvalid
		}
		if curLineage == nil || strings.TrimSpace(curLineage.ParentSwarmID) != hop.ParentSwarmID ||
			strings.TrimSpace(curLineage.DelegationGrantHash) != hop.GrantHash || curLineage.DelegationGrant == nil {
			return parentRevalidateInvalid
		}
		if ptid := strings.TrimSpace(curLineage.ParentTaskID); ptid != "" && ptid != hop.ParentTaskID {
			return parentRevalidateInvalid
		}
		if curLineage.ParentGeneration > 0 && curLineage.ParentGeneration != hop.ParentGeneration {
			return parentRevalidateInvalid
		}
		hopGrant := curLineage.DelegationGrant
		if DelegationGrantHash(*hopGrant) != hop.GrantHash ||
			hopGrant.ParentSwarmID != hop.ParentSwarmID || hopGrant.ChildSwarmID != curChildID ||
			hopGrant.ParentTaskID != hop.ParentTaskID || hopGrant.ParentGeneration != hop.ParentGeneration ||
			(hop.ParentGoalID != "" && hopGrant.ParentGoalID != "" && hopGrant.ParentGoalID != hop.ParentGoalID) {
			return parentRevalidateInvalid
		}
		if curLineage.ParentLease != nil &&
			(curLineage.ParentLease.ParentTaskID != hop.ParentTaskID ||
				curLineage.ParentLease.ParentGeneration != hop.ParentGeneration ||
				(hopGrant.ParentGoalID != "" && curLineage.ParentLease.ParentGoalID != hopGrant.ParentGoalID)) {
			return parentRevalidateInvalid
		}
		if m, e, _ := checkGrantExpiry(hopGrant, now); m || e {
			return parentRevalidateInvalid
		}
		visited[hop.ParentSwarmID] = true
		parentLS := hop.ParentLive.Value()
		if parentLS == nil || parentLS == ls {
			return parentRevalidateInvalid
		}
		if !tryRLockWithBriefRetry(&mgr.mu) {
			return parentRevalidateContended
		}
		regParent := mgr.swarms[hop.ParentSwarmID]
		childOK := i != 0 || mgr.swarms[childID] == ls
		mgr.mu.RUnlock()
		if !childOK || regParent != parentLS {
			return parentRevalidateInvalid
		}
		pLineage, status := revalidateParentHopUnderRLock(parentLS, hop, curChildID, hopGrant.ParentGoalID)
		if status != parentRevalidateOK {
			return status
		}
		if pLineage != nil {
			if m, e, _ := checkLineageExpiry(pLineage, now); m || e {
				return parentRevalidateInvalid
			}
		}
		if i == len(ps.Hops)-1 {
			if (pLineage != nil && strings.TrimSpace(pLineage.ParentSwarmID) != "") ||
				(ps.RootSwarmID != "" && hop.ParentSwarmID != ps.RootSwarmID) {
				return parentRevalidateInvalid
			}
		}
		curChildID = hop.ParentSwarmID
		curLineage = pLineage
	}
	return parentRevalidateOK
}

// lookupVerifiedParentSnapshotLocked fetches the cached parent snapshot for ls
// and preserves positive Accepted/Trusted/Current flags only when every ancestor
// hop passes fresh non-blocking live revalidation. Monotonic Scope is retained
// even when positive trust is stripped. Caller MUST hold ls.mu (R or W).
func (ls *liveSwarm) lookupVerifiedParentSnapshotLocked(swarmID, goalID string, lineage *SwarmLineage) *eligibilityParentSnapshot {
	ps := lookupParentEligibilitySnapshot(swarmID, goalID, lineage)
	if ps == nil {
		return nil
	}
	switch revalidateParentEligibilitySnapshotLocked(ls, ps, lineage) {
	case parentRevalidateOK, parentRevalidateUnneeded:
		return ps
	case parentRevalidateInvalid:
		stripCachedParentPositiveTrust(swarmID, goalID, ps.GrantHash, ps.Seq)
		return cloneParentSnapshotWithoutPositiveTrust(ps)
	default:
		return cloneParentSnapshotWithoutPositiveTrust(ps)
	}
}

func storeSwarmEligibilitySnapshot(ls *liveSwarm, swarmID, goalID, title, goalPurpose string, depth int, lineage *SwarmLineage, ps *eligibilityParentSnapshot) {
	sid := strings.TrimSpace(swarmID)
	gid := strings.TrimSpace(goalID)
	if sid == "" && gid == "" {
		return
	}
	goalScope, hasGoalScope := classifySwarmGoalScope(title, goalPurpose)
	var parentID string
	if lineage != nil {
		parentID = strings.TrimSpace(lineage.ParentSwarmID)
	}
	if parentID == "" && ps != nil {
		parentID = strings.TrimSpace(ps.ParentSwarmID)
	}
	seq := nextEligibilitySeq()
	eligibilityCtxMu.Lock()
	defer eligibilityCtxMu.Unlock()
	evictOldestSwarmsLocked()
	if ps == nil && sid != "" {
		ps = eligParentBySwarm[sid]
	}
	var live weak.Pointer[liveSwarm]
	var hasEvictedChild bool
	if sid != "" {
		if prev := eligSwarmByID[sid]; prev != nil {
			hasEvictedChild = prev.HasEvictedChild
			if ls == nil {
				live = prev.Live
			}
		}
		if !hasEvictedChild {
			_, hasEvictedChild = eligEvictedChildParents[sid]
		}
	}
	if ls != nil {
		live = weak.Make(ls)
	}
	ss := &eligibilitySwarmSnapshot{
		Seq:             seq,
		SwarmID:         sid,
		GoalID:          gid,
		ParentSwarmID:   parentID,
		Depth:           depth,
		SwarmGoalScope:  cloneProtectedScope(goalScope),
		HasGoalScope:    hasGoalScope,
		Lineage:         model.CloneSwarmLineage(lineage),
		ParentSnapshot:  cloneParentSnapshot(ps),
		Live:            live,
		HasEvictedChild: hasEvictedChild,
	}
	if sid != "" {
		eligSwarmByID[sid] = ss
	}
	if gid != "" {
		eligSwarmByGoal[gid] = ss
	}
	addChildLinkLocked(parentID, sid)
}

func storeMemberEligibilityHome(pubID, swarmID string) {
	pid := strings.TrimSpace(pubID)
	sid := strings.TrimSpace(swarmID)
	if pid == "" || sid == "" {
		return
	}
	seq := nextEligibilitySeq()
	eligibilityCtxMu.Lock()
	defer eligibilityCtxMu.Unlock()
	evictOldestMembersLocked()
	eligMemberByPub[pid] = eligibilityMemberRef{Seq: seq, SwarmID: sid}
}

func mergeTaskScopeSnapshot(task *TaskRecord, taskScope, parentScope modelguide.ProtectedScope, swarmID, goalID string, depth int) {
	if task == nil {
		return
	}
	tid := strings.TrimSpace(task.TaskID)
	protoID := strings.TrimSpace(task.ProtocolID)
	if tid == "" && protoID == "" {
		return
	}
	eligibilityCtxMu.Lock()
	defer eligibilityCtxMu.Unlock()
	if existing := eligTaskByID[tid]; existing != nil {
		cp := *existing
		cp.Seq = nextEligibilitySeq()
		cp.TaskScope = cp.TaskScope.Union(taskScope)
		if hasNonZeroProtectedScope(parentScope) {
			cp.ParentScope = inheritedProtectedScope(nil, cp.ParentScope).Union(parentScope)
		}
		eligTaskByID[tid] = &cp
		if protoID != "" {
			eligTaskByProtocol[protoID] = &cp
		}
		return
	}
	evictOldestTasksLocked()
	ts := &eligibilityTaskSnapshot{
		Seq:         nextEligibilitySeq(),
		SwarmID:     swarmID,
		GoalID:      goalID,
		TaskID:      tid,
		ProtocolID:  protoID,
		SwarmDepth:  depth,
		TaskScope:   cloneProtectedScope(taskScope),
		ParentScope: cloneProtectedScope(parentScope),
	}
	if tid != "" {
		eligTaskByID[tid] = ts
	}
	if protoID != "" {
		eligTaskByProtocol[protoID] = ts
	}
}

func storeTaskEligibilitySnapshot(task *TaskRecord, taskScope modelguide.ProtectedScope, opt eligibilityOptions) {
	if task == nil {
		return
	}
	tid := strings.TrimSpace(task.TaskID)
	protoID := strings.TrimSpace(task.ProtocolID)
	if tid == "" && protoID == "" {
		return
	}
	ts := &eligibilityTaskSnapshot{
		Seq:                       nextEligibilitySeq(),
		SwarmID:                   opt.SwarmID,
		GoalID:                    opt.SwarmGoalID,
		TaskID:                    tid,
		ProtocolID:                protoID,
		SwarmDepth:                opt.SwarmDepth,
		TaskScope:                 cloneProtectedScope(taskScope),
		ParentScope:               cloneProtectedScope(opt.ParentScope),
		Lineage:                   model.CloneSwarmLineage(opt.Lineage),
		ParentSnapshot:            cloneParentSnapshot(opt.ParentSnapshot),
		PinnedDepFingerprint:      opt.PinnedDepFingerprint,
		UpstreamDeclared:          opt.UpstreamDeclared,
		PinnedDepsVerified:        opt.PinnedDepsVerified,
		PinnedDepsAccepted:        opt.PinnedDepsAccepted,
		PinnedDepsScopeUnresolved: opt.PinnedDepsScopeUnresolved,
		PinnedDepsAcceptedStale:   opt.PinnedDepsAcceptedStale,
	}
	eligibilityCtxMu.Lock()
	defer eligibilityCtxMu.Unlock()
	evictOldestTasksLocked()
	if tid != "" {
		eligTaskByID[tid] = ts
	}
	if protoID != "" {
		eligTaskByProtocol[protoID] = ts
	}
}

func cloneParentSnapshotWithoutPositiveTrust(ps *eligibilityParentSnapshot) *eligibilityParentSnapshot {
	cp := cloneParentSnapshot(ps)
	if cp == nil {
		return nil
	}
	// Never restore positive parent acceptance/trust/currency from a cached
	// snapshot when fresh live parent evidence cannot be verified.
	cp.Revision = ""
	cp.Accepted = false
	cp.Trusted = false
	cp.Current = false
	cp.Hops = nil
	return cp
}

func optionsFromTaskSnapshotLocked(ts *eligibilityTaskSnapshot, task *TaskRecord) (eligibilityOptions, bool) {
	ps := cloneParentSnapshotWithoutPositiveTrust(ts.ParentSnapshot)
	if ts.SwarmID != "" {
		if latest := eligParentBySwarm[ts.SwarmID]; latest != nil && parentSnapshotMatchesLineage(latest, ts.Lineage, ts.SwarmID) {
			ps = cloneParentSnapshotWithoutPositiveTrust(latest)
		}
	}
	opt := eligibilityOptions{
		Lineage:                   model.CloneSwarmLineage(ts.Lineage),
		ParentScope:               cloneProtectedScope(ts.ParentScope),
		ParentSnapshot:            ps,
		SwarmID:                   ts.SwarmID,
		SwarmGoalID:               ts.GoalID,
		SwarmDepth:                ts.SwarmDepth,
		UpstreamDeclared:          ts.UpstreamDeclared,
		PinnedDepsScopeUnresolved: ts.PinnedDepsScopeUnresolved,
	}
	if ps != nil {
		if hasNonZeroProtectedScope(ps.Scope) {
			opt.ParentScope = inheritedProtectedScope(nil, opt.ParentScope).Union(ps.Scope)
		}
		if ps.ScopeUnavailable && !isMLInvolvedScope(opt.ParentScope) {
			opt.ParentScope.MLUnknown = true
			opt.ParentScope.Classified = false
			opt.ParentScope.Risk = maxEligibilityRisk(opt.ParentScope.Risk, modelguide.RiskHigh)
		}
	}
	// Never restore positive pin acceptance/trust/currency or live validator liveness
	// solely from cached pin/witness fingerprints: upstream tasks may be superseded
	// and verifiers may be killed without changing fingerprints.
	pinsScopeVerified := false
	if task != nil && len(task.PinnedDeps) > 0 {
		opt.UpstreamDeclared = true
		opt.PinnedDepsFreshnessUnverified = true
		fp := pinnedDepsFingerprint(task.PinnedDeps)
		if fp != "" && fp == ts.PinnedDepFingerprint && ts.PinnedDepsVerified {
			opt.PinnedDepsAcceptedStale = ts.PinnedDepsAcceptedStale
			if ts.PinnedDepsScopeUnresolved || !ts.PinnedDepsAccepted {
				opt.PinnedDepsScopeUnresolved = true
			} else {
				pinsScopeVerified = true
			}
		} else {
			opt.PinnedDepsScopeUnresolved = true
		}
	}
	return opt, pinsScopeVerified
}

func applySwarmSnapshotLocked(opt *eligibilityOptions, ss *eligibilitySwarmSnapshot) {
	if ss == nil {
		return
	}
	base := defaultClassifiedScope()
	if hasNonZeroProtectedScope(opt.ParentScope) {
		base = opt.ParentScope
	}
	if ss.HasGoalScope {
		base = unionScopeWithoutReadOnly(base, ss.SwarmGoalScope)
	}
	opt.SwarmID = ss.SwarmID
	opt.SwarmGoalID = ss.GoalID
	opt.SwarmDepth = ss.Depth
	if ss.Depth > 0 || ss.ParentSwarmID != "" || hasDeclaredLineage(ss.Lineage) {
		opt.UpstreamDeclared = true
		opt.Lineage = model.CloneSwarmLineage(ss.Lineage)
		ps := ss.ParentSnapshot
		if ss.SwarmID != "" {
			if latest := eligParentBySwarm[ss.SwarmID]; latest != nil && parentSnapshotMatchesLineage(latest, ss.Lineage, ss.SwarmID) {
				ps = latest
			}
		}
		if ps != nil {
			opt.ParentSnapshot = cloneParentSnapshotWithoutPositiveTrust(ps)
			if hasNonZeroProtectedScope(ps.Scope) {
				base = base.Union(ps.Scope)
			}
			if ps.ScopeUnavailable && !isMLInvolvedScope(base) && !isMLInvolvedScope(inheritedProtectedScope(ss.Lineage, base)) {
				base.MLUnknown = true
				base.Classified = false
				base.Risk = maxEligibilityRisk(base.Risk, modelguide.RiskHigh)
			}
		} else if !isMLInvolvedScope(base) && !isMLInvolvedScope(inheritedProtectedScope(ss.Lineage, base)) {
			base.MLUnknown = true
			base.Classified = false
			base.Risk = maxEligibilityRisk(base.Risk, modelguide.RiskHigh)
		}
	}
	opt.ParentScope = base
}

func unionPinnedDepScopesLocked(opt *eligibilityOptions, task *TaskRecord, requireVerified bool) {
	if task == nil || len(task.PinnedDeps) == 0 {
		return
	}
	opt.UpstreamDeclared = true
	if requireVerified {
		opt.PinnedDepsScopeUnresolved = true
		opt.PinnedDepsFreshnessUnverified = true
	}
	base := defaultClassifiedScope()
	if hasNonZeroProtectedScope(opt.ParentScope) {
		base = opt.ParentScope
	}
	changed := false
	for _, dep := range task.PinnedDeps {
		depID := strings.TrimSpace(dep.TaskID)
		if depID == "" {
			opt.PinnedDepsScopeUnresolved = true
			opt.PinnedDepsFreshnessUnverified = true
			continue
		}
		up := eligTaskByID[depID]
		if up == nil {
			if requireVerified {
				opt.PinnedDepsScopeUnresolved = true
			}
			continue
		}
		base = unionScopeWithoutReadOnly(base, up.TaskScope)
		if hasNonZeroProtectedScope(up.ParentScope) {
			base = unionScopeWithoutReadOnly(base, up.ParentScope)
		}
		if up.PinnedDepsScopeUnresolved {
			opt.PinnedDepsScopeUnresolved = true
		}
		changed = true
	}
	if changed {
		opt.ParentScope = base
	}
}

func resolveCompatLiveSwarmLocked(mem *MemberRecord, task *TaskRecord) *liveSwarm {
	liveByID := func(sid string) *liveSwarm {
		if sid == "" {
			return nil
		}
		if ss := eligSwarmByID[sid]; ss != nil {
			return ss.Live.Value()
		}
		return nil
	}
	if task != nil {
		if tid := strings.TrimSpace(task.TaskID); tid != "" {
			if ts := eligTaskByID[tid]; ts != nil {
				if ls := liveByID(ts.SwarmID); ls != nil {
					return ls
				}
				if ts.SwarmID != "" {
					return nil
				}
			}
		}
		if pid := strings.TrimSpace(task.ProtocolID); pid != "" {
			if ts := eligTaskByProtocol[pid]; ts != nil {
				if ls := liveByID(ts.SwarmID); ls != nil {
					return ls
				}
				if ts.SwarmID != "" {
					return nil
				}
			}
		}
		if task.Lease != nil {
			if gid := strings.TrimSpace(task.Lease.GoalID); gid != "" {
				if ss := eligSwarmByGoal[gid]; ss != nil {
					if ls := ss.Live.Value(); ls != nil {
						return ls
					}
				}
				if ps := eligParentByGoal[gid]; ps != nil {
					if ls := liveByID(ps.SwarmID); ls != nil {
						return ls
					}
				}
				return nil
			}
			if task.Lease.ParentLease != nil {
				return nil
			}
		}
	}
	if mem != nil && !mem.Inherited {
		if pid := strings.TrimSpace(mem.PublicID); pid != "" {
			if ref, ok := eligMemberByPub[pid]; ok {
				return liveByID(ref.SwarmID)
			}
		}
	}
	return nil
}

func lookupCompatEligibilityOptions(mem *MemberRecord, task *TaskRecord) eligibilityOptions {
	eligibilityCtxMu.RLock()
	ls := resolveCompatLiveSwarmLocked(mem, task)
	if ls == nil {
		opt := lookupCachedEligibilityOptionsLocked(mem, task)
		eligibilityCtxMu.RUnlock()
		return opt
	}
	eligibilityCtxMu.RUnlock()

	// Prefer a fresh, non-blocking locked snapshot of the owning swarm so live
	// pinned deps, supersession, and validator liveness are verified directly.
	// Respects ls.mu -> eligibilityCtxMu lock order and never deadlocks when the
	// caller already holds ls.mu.Lock() (falling through to fail-closed cache).
	if ls.mu.TryRLock() {
		defer ls.mu.RUnlock()
		if !ls.aggregate.Hydrated() ||
			task == nil || task.Lease == nil || strings.TrimSpace(task.Lease.GoalID) == "" ||
			strings.TrimSpace(ls.aggregate.NexumGoalID()) == strings.TrimSpace(task.Lease.GoalID) {
			return ls.computeEligibilityOptionsLocked(mem, task, false)
		}
	}

	eligibilityCtxMu.RLock()
	defer eligibilityCtxMu.RUnlock()
	return lookupCachedEligibilityOptionsLocked(mem, task)
}

func lookupCachedEligibilityOptionsLocked(mem *MemberRecord, task *TaskRecord) eligibilityOptions {
	if task != nil {
		if tid := strings.TrimSpace(task.TaskID); tid != "" {
			if ts := eligTaskByID[tid]; ts != nil {
				opt, pinsScopeVerified := optionsFromTaskSnapshotLocked(ts, task)
				unionPinnedDepScopesLocked(&opt, task, !pinsScopeVerified)
				return opt
			}
		}
		if pid := strings.TrimSpace(task.ProtocolID); pid != "" {
			if ts := eligTaskByProtocol[pid]; ts != nil {
				opt, pinsScopeVerified := optionsFromTaskSnapshotLocked(ts, task)
				unionPinnedDepScopesLocked(&opt, task, !pinsScopeVerified)
				return opt
			}
		}
		if task.Lease != nil {
			if gid := strings.TrimSpace(task.Lease.GoalID); gid != "" {
				if ss := eligSwarmByGoal[gid]; ss != nil {
					var opt eligibilityOptions
					applySwarmSnapshotLocked(&opt, ss)
					unionPinnedDepScopesLocked(&opt, task, true)
					return opt
				}
				if ps := eligParentByGoal[gid]; ps != nil {
					scope := defaultClassifiedScope()
					if hasNonZeroProtectedScope(ps.Scope) {
						scope = cloneProtectedScope(ps.Scope)
					}
					if ps.ScopeUnavailable {
						markScopeUnknownIfNotML(&scope)
					}
					opt := eligibilityOptions{
						SwarmID:          ps.SwarmID,
						SwarmGoalID:      gid,
						ParentSnapshot:   cloneParentSnapshotWithoutPositiveTrust(ps),
						ParentScope:      scope,
						UpstreamDeclared: true,
					}
					unionPinnedDepScopesLocked(&opt, task, true)
					return opt
				}
			}
			if task.Lease.ParentLease != nil {
				// Child-swarm lease without a recorded snapshot: union any known parent scope,
				// otherwise fail closed so parent-only ML scope can never be dropped.
				scope := defaultClassifiedScope()
				if up := eligTaskByID[strings.TrimSpace(task.Lease.ParentLease.ParentTaskID)]; up != nil {
					scope = scope.Union(up.TaskScope)
					if hasNonZeroProtectedScope(up.ParentScope) {
						scope = scope.Union(up.ParentScope)
					}
				}
				if pss := eligSwarmByGoal[strings.TrimSpace(task.Lease.ParentLease.ParentGoalID)]; pss != nil && pss.HasGoalScope {
					scope = unionScopeWithoutReadOnly(scope, pss.SwarmGoalScope)
				}
				if !isMLInvolvedScope(scope) {
					scope.MLUnknown = true
					scope.Classified = false
					scope.Risk = maxEligibilityRisk(scope.Risk, modelguide.RiskHigh)
				}
				opt := eligibilityOptions{ParentScope: scope, UpstreamDeclared: true}
				unionPinnedDepScopesLocked(&opt, task, true)
				return opt
			}
		}
	}

	var opt eligibilityOptions
	if mem != nil {
		pid := strings.TrimSpace(mem.PublicID)
		homeID := ""
		if pid != "" {
			if ref, ok := eligMemberByPub[pid]; ok {
				homeID = ref.SwarmID
			}
		}
		if mem.Inherited {
			opt.UpstreamDeclared = true
			scope := defaultClassifiedScope()
			if homeID == "" || len(eligChildrenByPar[homeID]) == 0 {
				// Inherited pool verifier operating in a child swarm whose context was never captured.
				scope.MLUnknown = true
				scope.Classified = false
				scope.Risk = maxEligibilityRisk(scope.Risk, modelguide.RiskHigh)
				opt.ParentScope = scope
				unionPinnedDepScopesLocked(&opt, task, true)
				return opt
			}
			// Walk all registered descendants conservatively so an unclaimed child task
			// never loses an ancestor's ML scope through the 2-arg compatibility wrapper.
			visited := map[string]bool{homeID: true}
			queue := []string{homeID}
			anyChild := false
			anyUnresolved := false
			for len(queue) > 0 {
				cur := queue[0]
				queue = queue[1:]
				if hasEvictedChildLocked(cur) {
					anyUnresolved = true
				}
				for kidID := range eligChildrenByPar[cur] {
					if visited[kidID] {
						continue
					}
					visited[kidID] = true
					queue = append(queue, kidID)
					anyChild = true
					if ps := eligParentBySwarm[kidID]; ps != nil {
						if hasNonZeroProtectedScope(ps.Scope) {
							scope = unionScopeWithoutReadOnly(scope, ps.Scope)
						}
						if ps.ScopeUnavailable || !ps.ScopeResolved {
							anyUnresolved = true
						}
					} else if ss := eligSwarmByID[kidID]; ss != nil {
						if ss.Lineage != nil {
							scope = unionScopeWithoutReadOnly(scope, inheritedProtectedScope(ss.Lineage, defaultClassifiedScope()))
						}
						anyUnresolved = true
					} else {
						anyUnresolved = true
					}
					if ss := eligSwarmByID[kidID]; ss != nil && ss.HasGoalScope {
						scope = unionScopeWithoutReadOnly(scope, ss.SwarmGoalScope)
					}
				}
			}
			if (!anyChild || anyUnresolved) && !isMLInvolvedScope(scope) {
				scope.MLUnknown = true
				scope.Classified = false
				scope.Risk = maxEligibilityRisk(scope.Risk, modelguide.RiskHigh)
			}
			opt.ParentScope = scope
		} else if homeID != "" {
			if ss := eligSwarmByID[homeID]; ss != nil {
				applySwarmSnapshotLocked(&opt, ss)
			} else if ps := eligParentBySwarm[homeID]; ps != nil {
				scope := defaultClassifiedScope()
				if hasNonZeroProtectedScope(ps.Scope) {
					scope = cloneProtectedScope(ps.Scope)
				}
				// eligSwarmByID[homeID] is absent, so homeID's own goal scope is unavailable;
				// preserve any ML scope from ps.Scope and otherwise fail closed.
				markScopeUnknownIfNotML(&scope)
				opt.SwarmID = homeID
				opt.SwarmGoalID = ps.ChildGoalID
				opt.ParentSnapshot = cloneParentSnapshotWithoutPositiveTrust(ps)
				opt.ParentScope = scope
				opt.UpstreamDeclared = true
			} else {
				// Home swarm snapshot was evicted independently of eligMemberByPub:
				// fail closed rather than returning an empty opt that drops swarm ML scope.
				scope := defaultClassifiedScope()
				markScopeUnknownIfNotML(&scope)
				opt.SwarmID = homeID
				opt.ParentScope = scope
			}
		}
	}
	unionPinnedDepScopesLocked(&opt, task, true)
	return opt
}

type pinnedDepsResult struct {
	scope           modelguide.ProtectedScope
	hasScope        bool
	scopeUnresolved bool
	hasPinned       bool
	allAccepted     bool
	allTrusted      bool
	allCurrent      bool
	acceptedStale   bool
	revision        string
	fingerprint     string
}

func hasVerifiedIndependentApproval(up *TaskRecord, consensus string) bool {
	if up == nil || up.Result == nil || strings.TrimSpace(up.ReportHash) == "" {
		return false
	}
	if up.ReviewSlotState != nil && up.ReviewSlotState.SafetyHold {
		return false
	}
	workerID := strings.TrimSpace(up.Result.Lease.WorkerID)
	assignee := normalizeMemberName(up.Assignee)
	seenWitness := make(map[string]bool, len(up.Reviews))
	approvals := 0
	dissents := 0
	for _, rv := range up.Reviews {
		if strings.TrimSpace(rv.ReceiptHash) == "" || strings.TrimSpace(rv.WitnessID) == "" {
			continue
		}
		if workerID != "" && rv.WitnessID == workerID {
			continue
		}
		if assignee != "" && normalizeMemberName(rv.Witness) == assignee {
			continue
		}
		if rv.Dissent {
			dissents++
			continue
		}
		if !seenWitness[rv.WitnessID] {
			seenWitness[rv.WitnessID] = true
			approvals++
		}
	}
	if approvals == 0 {
		return false
	}
	if (consensus == "" || consensus == ConsensusModeSingle) && dissents > 0 {
		return false
	}
	return true
}

func (ls *liveSwarm) verifyPinnedDepsLocked(task *TaskRecord, allTasks map[string]*TaskRecord) pinnedDepsResult {
	res := pinnedDepsResult{scope: defaultClassifiedScope()}
	if ls == nil || task == nil {
		return res
	}
	byID := make(map[string]*TaskRecord, len(allTasks))
	byName := make(map[string]*TaskRecord, len(allTasks))
	superseded := make(map[string]bool)
	for _, t := range allTasks {
		if t == nil {
			continue
		}
		if tid := strings.TrimSpace(t.TaskID); tid != "" {
			byID[tid] = t
		}
		if t.Name != "" {
			byName[t.Name] = t
		}
		if !lifecycle.IsTaskOmittedFromActiveTotal(t.Status) {
			if sf := strings.TrimSpace(t.SupersededFrom); sf != "" {
				superseded[sf] = true
			}
			for _, prior := range t.PriorTaskIDs {
				if p := strings.TrimSpace(prior); p != "" {
					superseded[p] = true
				}
			}
		}
	}

	// Transitively union non-ReadOnly protected scope across all pinned/pending deps
	// and advisory context refs without breaking on unaccepted/stale pins.
	visited := make(map[string]bool, 8)
	if task.Name != "" {
		visited[task.Name] = true
	}
	var walk func(cur *TaskRecord)
	walk = func(cur *TaskRecord) {
		if cur == nil {
			return
		}
		for _, dep := range cur.PinnedDeps {
			up := byID[strings.TrimSpace(dep.TaskID)]
			if up == nil {
				res.scopeUnresolved = true
				continue
			}
			res.scope = unionScopeWithoutReadOnly(res.scope, classifyTaskRecordScope(up, false))
			res.hasScope = true
			key := nonEmpty(up.Name, up.TaskID)
			if key != "" && !visited[key] {
				visited[key] = true
				walk(up)
			}
		}
		for _, pd := range cur.PendingDeps {
			up := byName[sanitizeName(pd.TaskName)]
			if up == nil {
				continue
			}
			if strings.EqualFold(strings.TrimSpace(pd.OnSkip), "continue") && lifecycle.IsTaskOmittedFromActiveTotal(up.Status) {
				continue
			}
			res.scope = unionScopeWithoutReadOnly(res.scope, classifyTaskRecordScope(up, false))
			res.hasScope = true
			key := nonEmpty(up.Name, up.TaskID)
			if key != "" && !visited[key] {
				visited[key] = true
				walk(up)
			}
		}
		for _, cr := range cur.ContextRefs {
			if strings.TrimSpace(cr.TaskName) == "" {
				continue
			}
			up := byName[sanitizeName(cr.TaskName)]
			if up == nil {
				continue
			}
			res.scope = unionScopeWithoutReadOnly(res.scope, classifyTaskRecordScope(up, false))
			res.hasScope = true
			key := nonEmpty(up.Name, up.TaskID)
			if key != "" && !visited[key] {
				visited[key] = true
				walk(up)
			}
		}
	}
	walk(task)

	if len(task.PinnedDeps) == 0 {
		return res
	}
	res.hasPinned = true
	res.fingerprint = pinnedDepsFingerprint(task.PinnedDeps)
	res.allAccepted = true
	res.allTrusted = true
	res.allCurrent = true

	var resolvedByTaskID map[string]nex.TaskDependency
	resolvedReady := true
	var resolvedErr error
	strictPendingByName := make(map[string]PendingTaskDep, len(task.PendingDeps))
	if len(task.PendingDeps) > 0 {
		var resolvedPins []nex.TaskDependency
		resolvedPins, resolvedReady, _, _, resolvedErr = ls.aggregate.ResolveSurgeryDependencies(task)
		resolvedByTaskID = make(map[string]nex.TaskDependency, len(resolvedPins))
		for _, rp := range resolvedPins {
			resolvedByTaskID[strings.TrimSpace(rp.TaskID)] = rp
		}
		for _, pd := range task.PendingDeps {
			if !strings.EqualFold(strings.TrimSpace(pd.OnSkip), "continue") {
				strictPendingByName[sanitizeName(pd.TaskName)] = pd
			}
		}
	}

	goalID := strings.TrimSpace(ls.aggregate.NexumGoalID())
	consensus := strings.ToLower(strings.TrimSpace(ls.aggregate.ConsensusMode()))
	revParts := make([]string, 0, len(task.PinnedDeps))
	for _, dep := range task.PinnedDeps {
		depTaskID := strings.TrimSpace(dep.TaskID)
		depProto := strings.TrimSpace(dep.ProtocolID)
		depHead := strings.TrimSpace(dep.Head)
		depSlot := strings.TrimSpace(dep.Slot)
		depDigest := strings.TrimSpace(dep.Digest)
		up := byID[depTaskID]
		if up == nil {
			res.allAccepted = false
			res.allTrusted = false
			res.allCurrent = false
			continue
		}
		statusAccepted := up.Status == TaskStatusAccepted && up.Outcome == nex.TaskAccepted
		resultValid := up.Result != nil && up.Result.Validate() == nil && up.Result.Outcome == nex.TaskAccepted &&
			strings.TrimSpace(up.ResultHash) != "" && up.ResultHash == nex.Hash(*up.Result)
		goalOK := goalID == "" || (up.Result != nil && up.Result.Lease.GoalID == goalID)
		leaseMatch := up.Result != nil && up.TaskID != "" && up.ProtocolID != "" && up.Generation > 0 &&
			up.Result.Lease.TaskID == up.TaskID && up.Result.Lease.ProtocolID == up.ProtocolID &&
			up.Result.Lease.Generation == up.Generation
		headOK := up.Result != nil && strings.TrimSpace(up.ProtocolHead) != "" &&
			strings.TrimSpace(up.Result.Head) != "" && up.Result.Head == up.ProtocolHead
		if !(statusAccepted && resultValid && goalOK && leaseMatch && headOK && dep.Outcome == nex.TaskAccepted) {
			res.allAccepted = false
		}
		if !hasVerifiedIndependentApproval(up, consensus) {
			res.allTrusted = false
		}
		notSuperseded := len(up.SupersededBy) == 0 && up.LifecycleReceipt == nil &&
			!superseded[up.Name] && !superseded[up.TaskID]
		protoHeadMatch := depProto != "" && depProto == up.ProtocolID &&
			depHead != "" && depHead == up.ProtocolHead && up.Result != nil && depHead == up.Result.Head
		artMatch := false
		if up.Result != nil && depSlot != "" && depDigest != "" {
			for _, art := range up.Result.Artifacts {
				if art.Slot == depSlot && art.Digest == depDigest {
					artMatch = true
					break
				}
			}
			if artMatch && up.Artifacts != nil {
				if ref, ok := up.Artifacts[depSlot]; ok && ref.Digest != depDigest {
					artMatch = false
				}
			}
		}
		pendingMatch := true
		if pd, ok := strictPendingByName[up.Name]; ok {
			if up.Status == TaskStatusAccepted && pd.Outcome == nex.TaskAccepted {
				if resolvedErr != nil || !resolvedReady {
					pendingMatch = false
				} else if rp, hasRP := resolvedByTaskID[depTaskID]; !hasRP ||
					strings.TrimSpace(rp.ProtocolID) != depProto ||
					strings.TrimSpace(rp.Head) != depHead ||
					strings.TrimSpace(rp.Slot) != depSlot ||
					strings.TrimSpace(rp.Digest) != depDigest ||
					rp.Outcome != dep.Outcome {
					pendingMatch = false
				}
			}
		}
		isCurrent := notSuperseded && protoHeadMatch && artMatch && pendingMatch
		if !isCurrent {
			res.allCurrent = false
			if (statusAccepted || !notSuperseded) && dep.Outcome == nex.TaskAccepted {
				res.acceptedStale = true
			}
		}
		if depTaskID != "" && depHead != "" && depSlot != "" && depDigest != "" {
			revParts = append(revParts, depTaskID+"@"+depHead+"/"+depSlot+":"+depDigest)
		}
	}
	if len(revParts) == len(task.PinnedDeps) {
		slices.Sort(revParts)
		res.revision = strings.Join(revParts, ",")
	}
	return res
}

func (ls *liveSwarm) validatorVaultLocked(wm *MemberRecord) *KeyVault {
	if ls == nil || wm == nil {
		return nil
	}
	if wm.Inherited {
		if ls.verifierPoolVault != nil {
			return ls.verifierPoolVault
		}
		if lin := ls.aggregate.Lineage(); lin != nil && lin.VerifierPoolSwarmID != "" && ls.treeTracker != nil {
			return ls.treeTracker.PoolVault(lin.VerifierPoolSwarmID)
		}
	}
	return ls.vault
}

func (ls *liveSwarm) collectLiveValidatorsLocked(mem *MemberRecord, task *TaskRecord, extraWitnesses ...string) []eligibilityValidatorSnapshot {
	if ls == nil || !ls.aggregate.Hydrated() || task == nil {
		return nil
	}
	assigneeName := normalizeMemberName(task.Assignee)
	var assigneeMem *MemberRecord
	if assigneeName != "" {
		assigneeMem = ls.aggregate.Member(assigneeName)
		if assigneeMem == nil {
			assigneeMem = &MemberRecord{Name: assigneeName}
		}
	}
	type cand struct {
		name      string
		fromSpawn bool
	}
	cands := make([]cand, 0, len(task.RequiredWitnesses)+len(extraWitnesses))
	seen := make(map[string]bool, len(task.RequiredWitnesses)+len(extraWitnesses))
	for _, w := range task.RequiredWitnesses {
		if wn := normalizeMemberName(w); wn != "" && !seen[wn] {
			seen[wn] = true
			cands = append(cands, cand{name: wn})
		}
	}
	if len(cands) == 0 {
		for _, w := range extraWitnesses {
			if wn := normalizeMemberName(w); wn != "" && !seen[wn] {
				seen[wn] = true
				cands = append(cands, cand{name: wn, fromSpawn: true})
			}
		}
	}
	var out []eligibilityValidatorSnapshot
	for _, c := range cands {
		wm := ls.aggregate.Member(c.name)
		if wm == nil || wm.State == MemberStateKilled || wm.Role != RoleVerifier || ls.aggregate.EnrollmentReserved(c.name) {
			continue
		}
		if strings.TrimSpace(wm.PublicID) == "" {
			continue
		}
		vault := ls.validatorVaultLocked(wm)
		if vault == nil {
			continue
		}
		pub, ok, err := vault.PublicKey(wm.Name)
		if err != nil || !ok || pub.ID() != wm.PublicID {
			continue
		}
		if !ls.isEligibleDisjointWitnessLocked(wm.Name, assigneeName, assigneeMem) {
			continue
		}
		if mem != nil && !ls.isCrossTreeWitnessDisjointLocked(wm.Name, wm.PublicID, wm.ConversationID, mem) {
			continue
		}
		out = append(out, eligibilityValidatorSnapshot{
			Name:                 wm.Name,
			PublicID:             wm.PublicID,
			ConversationID:       wm.ConversationID,
			ForkRootConvID:       wm.ForkRootConvID,
			ForkSourceConvID:     wm.ForkSourceConvID,
			ModelEnum:            wm.ModelEnum,
			ModelLabel:           wm.ModelLabel,
			ModelRequested:       wm.ModelRequested,
			ModelFamily:          wm.ModelFamily,
			ProviderFamily:       wm.ProviderFamily,
			Transport:            wm.Transport,
			AssigneeChecked:      assigneeName,
			DisjointFromAssignee: true,
			FromSpawnRequest:     c.fromSpawn,
		})
	}
	return out
}

func (ls *liveSwarm) recordMemberEligibilityLocked(mem *MemberRecord) {
	if ls == nil || !ls.aggregate.Hydrated() || mem == nil {
		return
	}
	if mem.Inherited || mem.Role == RoleCoordinator || strings.TrimSpace(mem.PublicID) == "" {
		return
	}
	sid := ls.aggregate.SwarmID()
	gid := ls.aggregate.NexumGoalID()
	lin := ls.aggregate.Lineage()
	ps := ls.lookupVerifiedParentSnapshotLocked(sid, gid, lin)
	storeSwarmEligibilitySnapshot(ls, sid, gid, ls.aggregate.Title(), ls.aggregate.GoalPurpose(), ls.depth, lin, ps)
	storeMemberEligibilityHome(mem.PublicID, sid)
}

func (ls *liveSwarm) recordEligibilityContextLocked(task *TaskRecord) eligibilityOptions {
	return ls.eligibilityOptionsForTaskLocked(nil, task)
}

func (ls *liveSwarm) eligibilityOptionsLocked(task *TaskRecord) eligibilityOptions {
	return ls.eligibilityOptionsForTaskLocked(nil, task)
}

func (ls *liveSwarm) eligibilityOptionsForTaskLocked(mem *MemberRecord, task *TaskRecord, extraWitnesses ...string) eligibilityOptions {
	return ls.computeEligibilityOptionsLocked(mem, task, true, extraWitnesses...)
}

func (ls *liveSwarm) computeEligibilityOptionsLocked(mem *MemberRecord, task *TaskRecord, persistCache bool, extraWitnesses ...string) eligibilityOptions {
	if ls == nil {
		return eligibilityOptions{}
	}
	if !ls.aggregate.Hydrated() {
		return eligibilityOptions{
			ParentScope: modelguide.ProtectedScope{
				Domains:    []string{modelguide.DomainGeneral},
				Classified: false,
				MLUnknown:  true,
				Risk:       modelguide.RiskHigh,
			},
			LiveValidatorsChecked: true,
		}
	}
	swarmID := ls.aggregate.SwarmID()
	goalID := ls.aggregate.NexumGoalID()
	title := ls.aggregate.Title()
	goalPurpose := ls.aggregate.GoalPurpose()
	lineage := ls.aggregate.Lineage()
	depth := ls.depth

	parentScope := defaultClassifiedScope()
	if goalScope, ok := classifySwarmGoalScope(title, goalPurpose); ok {
		parentScope = unionScopeWithoutReadOnly(parentScope, goalScope)
	}
	opt := eligibilityOptions{
		Lineage:               lineage,
		SwarmID:               swarmID,
		SwarmGoalID:           goalID,
		SwarmDepth:            depth,
		LiveValidatorsChecked: true,
	}

	var ps *eligibilityParentSnapshot
	isChild := depth > 0 || hasDeclaredLineage(lineage)
	if isChild {
		opt.UpstreamDeclared = true
		ps = ls.lookupVerifiedParentSnapshotLocked(swarmID, goalID, lineage)
		if ps != nil {
			opt.ParentSnapshot = ps
			if hasNonZeroProtectedScope(ps.Scope) {
				parentScope = parentScope.Union(ps.Scope)
			}
			if ps.ScopeUnavailable && !isMLInvolvedScope(parentScope) && !isMLInvolvedScope(inheritedProtectedScope(lineage, parentScope)) {
				parentScope.MLUnknown = true
				parentScope.Classified = false
				parentScope.Risk = maxEligibilityRisk(parentScope.Risk, modelguide.RiskHigh)
			}
			opt.ParentScopeResolved = ps.ScopeResolved && !ps.ScopeUnavailable
		} else if !isMLInvolvedScope(parentScope) && !isMLInvolvedScope(inheritedProtectedScope(lineage, parentScope)) {
			// Child swarm without a verified parent scope snapshot fails closed so
			// parent-only ML scope can never be dropped.
			parentScope.MLUnknown = true
			parentScope.Classified = false
			parentScope.Risk = maxEligibilityRisk(parentScope.Risk, modelguide.RiskHigh)
		}
	}

	allTasks := ls.aggregate.Tasks()
	if task != nil {
		depRes := ls.verifyPinnedDepsLocked(task, allTasks)
		if depRes.hasScope {
			parentScope = unionScopeWithoutReadOnly(parentScope, depRes.scope)
		}
		if depRes.scopeUnresolved {
			opt.PinnedDepsScopeUnresolved = true
		}
		if depRes.hasPinned {
			opt.UpstreamDeclared = true
			opt.PinnedDepsVerified = true
			opt.PinnedDepsAccepted = depRes.allAccepted
			opt.PinnedDepsTrusted = depRes.allTrusted
			opt.PinnedDepsCurrent = depRes.allCurrent
			opt.PinnedDepsAcceptedStale = depRes.acceptedStale
			opt.PinnedDepRevision = depRes.revision
			opt.PinnedDepFingerprint = depRes.fingerprint
		}
		opt.LiveValidators = ls.collectLiveValidatorsLocked(mem, task, extraWitnesses...)
	}
	opt.ParentScope = parentScope

	if persistCache {
		storeSwarmEligibilitySnapshot(ls, swarmID, goalID, title, goalPurpose, depth, lineage, ps)
		for _, mRec := range ls.aggregate.Members() {
			if mRec != nil && !mRec.Inherited && mRec.Role != RoleCoordinator && strings.TrimSpace(mRec.PublicID) != "" {
				storeMemberEligibilityHome(mRec.PublicID, swarmID)
			}
		}
		if task != nil {
			storeTaskEligibilitySnapshot(task, classifyTaskRecordScope(task, true), opt)
		}
	}
	return opt
}

func (ls *liveSwarm) eligibilityForTaskLocked(mem *MemberRecord, task *TaskRecord) modelguide.EligibilityDecision {
	return eligibilityForTask(mem, task, ls.eligibilityOptionsForTaskLocked(mem, task))
}

func (ls *liveSwarm) eligibilityForUnboundMemberLocked(mem *MemberRecord, readOnly bool) modelguide.EligibilityDecision {
	return eligibilityForUnboundMember(mem, readOnly, ls.eligibilityOptionsForTaskLocked(mem, nil))
}

func (ls *liveSwarm) reviewEligibilityLocked(mem *MemberRecord, task *TaskRecord) modelguide.EligibilityDecision {
	return reviewEligibility(mem, task, ls.eligibilityOptionsForTaskLocked(mem, task))
}

func (ls *liveSwarm) guideForTaskLocked(mem *MemberRecord, task *TaskRecord) modelguide.Advice {
	if mem == nil {
		return modelguide.Advice{Reason: "missing member"}
	}
	dec := ls.eligibilityForTaskLocked(mem, task)
	var work modelguide.Work
	if task == nil {
		work = modelGuideWork(mem.Role, mem.CostTier, false, mem.Agent, mem.Brief)
	} else {
		work = modelGuideWork(RoleWorker, task.CostTier, task.ReadOnly, task.RequiredAgent, task.Name, task.Purpose)
	}
	return eligibilityDecisionToAdvice(dec, work, dec.Advice.Model)
}

func (ls *liveSwarm) reviewGuideLocked(mem *MemberRecord, task *TaskRecord) modelguide.Advice {
	tier := ""
	var hints []string
	if task != nil {
		tier = task.CostTier
		hints = append(hints, task.Name, task.Purpose)
		hints = append(hints, task.OwnedPaths...)
	}
	work := modelGuideWork(RoleVerifier, tier, true, hints...)
	dec := ls.reviewEligibilityLocked(mem, task)
	return eligibilityDecisionToAdvice(dec, work, dec.Advice.Model)
}

func findParentTaskInMap(allTasks map[string]*TaskRecord, taskID, taskName string) *TaskRecord {
	if tid := strings.TrimSpace(taskID); tid != "" {
		for _, t := range allTasks {
			if t != nil && t.TaskID == tid {
				return t
			}
		}
	}
	if tn := sanitizeName(taskName); tn != "" {
		if t := allTasks[tn]; t != nil {
			return t
		}
	}
	return nil
}

// refreshChildEligibilitySnapshot verifies a child swarm's delegation grant chain,
// live parent task attachment, and ancestor ProtectedScope without holding any ls.mu
// across swarm boundaries (respecting Manager.mu -> ls.mu -> leaf locks).
// Callers MUST NOT hold ls.mu or m.mu when invoking this method.
func (m *Manager) refreshChildEligibilitySnapshot(ls *liveSwarm) *eligibilityParentSnapshot {
	if m == nil || ls == nil {
		return nil
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() {
		ls.mu.RUnlock()
		return nil
	}
	childActive := ls.active.Load()
	childStatus := ls.aggregate.Status()
	childID := ls.aggregate.SwarmID()
	childGoalID := ls.aggregate.NexumGoalID()
	childTitle := ls.aggregate.Title()
	childGoal := ls.aggregate.GoalPurpose()
	childDepth := ls.depth
	childLineage := ls.aggregate.Lineage()
	childResidency := ls.residency
	childVault := ls.vault
	ls.mu.RUnlock()

	if childDepth == 0 && !hasDeclaredLineage(childLineage) {
		storeSwarmEligibilitySnapshot(ls, childID, childGoalID, childTitle, childGoal, 0, nil, nil)
		return nil
	}

	now := m.nowForLineage().UTC()
	usesCustomClock := m.lineageClockAtomic.Load() != nil || m.lineageClockNow != nil
	malformedExpiry, expired, earliestExp := checkLineageExpiry(childLineage, now)

	ps := &eligibilityParentSnapshot{
		SwarmID:         childID,
		ChildGoalID:     strings.TrimSpace(childGoalID),
		Scope:           inheritedProtectedScope(childLineage, defaultClassifiedScope()),
		ExpiresAt:       earliestExp,
		VerifiedAt:      now,
		CapturedWall:    time.Now(),
		Manager:         weak.Make(m),
		MalformedExpiry: malformedExpiry,
		UsesCustomClock: usesCustomClock,
	}
	if childLineage != nil {
		ps.ParentSwarmID = strings.TrimSpace(childLineage.ParentSwarmID)
		ps.RootSwarmID = strings.TrimSpace(childLineage.RootSwarmID)
		ps.ParentTaskID = strings.TrimSpace(childLineage.ParentTaskID)
		ps.ParentTaskName = strings.TrimSpace(childLineage.ParentTaskName)
		ps.ParentGeneration = childLineage.ParentGeneration
		ps.GrantHash = strings.TrimSpace(childLineage.DelegationGrantHash)
	}

	var childCoordPubID string
	if childVault != nil {
		if cp, ok, err := childVault.PublicKey(RoleCoordinator); err == nil && ok {
			childCoordPubID = cp.ID()
		}
	}
	ps.ChildCoordPubID = childCoordPubID

	grant := (*DelegationGrant)(nil)
	if childLineage != nil {
		grant = childLineage.DelegationGrant
	}
	grantHashMatches := false
	computedGrantHash := ""
	if grant != nil {
		computedGrantHash = DelegationGrantHash(*grant)
		grantHashMatches = computedGrantHash != "" && computedGrantHash == ps.GrantHash
	}

	childGoalBound := true
	if grantHashMatches && childGoalID != "" {
		if childResidency == nil {
			childGoalBound = false
		} else if stores, _, releaseStores, aErr := childResidency.Acquire(); aErr != nil {
			childGoalBound = false
		} else {
			plan, pErr := stores.Goals.View(childGoalID)
			releaseStores()
			if pErr != nil || plan.Spec.ConstraintsHash != computedGrantHash {
				childGoalBound = false
			}
		}
	}

	lookupSwarm := func(id string) *liveSwarm {
		if id == "" {
			return nil
		}
		m.mu.RLock()
		target := m.swarms[id]
		m.mu.RUnlock()
		return target
	}

	visited := map[string]bool{childID: true}
	curChildID := childID
	curChildGoalID := childGoalID
	curLineage := childLineage
	allLocalHopsCurrent := true
	allLocalHopsAccepted := true
	allLocalHopsTrusted := true
	var parentPubForHop0 *nex.Public
	var rootPubForChain *nex.Public
	anyLocalParent := false
	scopeUnavailable := false
	scopeResolved := false
	var verifiedHops []eligibilityParentHop
	brokeEarly := false

	for hop := 0; hop <= HardMaxRecursionDepth+2 && curLineage != nil; hop++ {
		parentID := strings.TrimSpace(curLineage.ParentSwarmID)
		if parentID == "" || visited[parentID] {
			if parentID != "" {
				allLocalHopsCurrent = false
				allLocalHopsTrusted = false
				allLocalHopsAccepted = false
				scopeUnavailable = true
			}
			brokeEarly = true
			break
		}
		visited[parentID] = true
		parentLS := lookupSwarm(parentID)
		if parentLS == nil {
			allLocalHopsAccepted = false
			allLocalHopsTrusted = false
			allLocalHopsCurrent = false
			if hop == 0 {
				// Remote/detached parent swarm (e.g. InitRemoteChildSwarm): never claim
				// verified live parent acceptance/trust/current; retain declared scope
				// only when the delegation grant chain verifies cleanly.
				if grant != nil && grantHashMatches && !malformedExpiry && !expired &&
					VerifyGrantChain(childLineage.GrantChain, grant, nil, now) == nil {
					scopeResolved = true
				} else {
					scopeUnavailable = true
				}
			} else {
				// Missing/unloaded ancestor beyond hop 0 (e.g. unloaded grandparent of a
				// narrowed local parent): mark scopeUnavailable so hop 0's scopeResolved
				// cannot silently drop uninspected ancestor ML scope.
				scopeUnavailable = true
			}
			brokeEarly = true
			break
		}
		anyLocalParent = true
		parentLS.mu.RLock()
		if !parentLS.aggregate.Hydrated() {
			parentLS.mu.RUnlock()
			allLocalHopsAccepted = false
			allLocalHopsTrusted = false
			allLocalHopsCurrent = false
			scopeUnavailable = true
			brokeEarly = true
			break
		}
		pStatus := parentLS.aggregate.Status()
		pGoalID := parentLS.aggregate.NexumGoalID()
		pTitle := parentLS.aggregate.Title()
		pGoal := parentLS.aggregate.GoalPurpose()
		pDepth := parentLS.depth
		pLineage := parentLS.aggregate.Lineage()
		pTasks := parentLS.aggregate.Tasks()
		pTask := findParentTaskInMap(pTasks, curLineage.ParentTaskID, curLineage.ParentTaskName)
		if pTask != nil {
			pTaskScope := classifyTaskRecordScope(pTask, true)
			ps.Scope = ps.Scope.Union(pTaskScope)
			depRes := parentLS.verifyPinnedDepsLocked(pTask, pTasks)
			if depRes.hasScope {
				ps.Scope = unionScopeWithoutReadOnly(ps.Scope, depRes.scope)
			}
			if depRes.scopeUnresolved {
				scopeUnavailable = true
			}
			pParentScope := defaultClassifiedScope()
			if depRes.hasScope {
				pParentScope = unionScopeWithoutReadOnly(pParentScope, depRes.scope)
			}
			if gScope, ok := classifySwarmGoalScope(pTitle, pGoal); ok {
				pParentScope = unionScopeWithoutReadOnly(pParentScope, gScope)
			}
			if pLineage != nil {
				pParentScope = pParentScope.Union(inheritedProtectedScope(pLineage, defaultClassifiedScope()))
			}
			mergeTaskScopeSnapshot(pTask, pTaskScope, pParentScope, parentID, pGoalID, pDepth)
			scopeResolved = true
		} else {
			scopeUnavailable = true
		}
		if gScope, ok := classifySwarmGoalScope(pTitle, pGoal); ok {
			ps.Scope = unionScopeWithoutReadOnly(ps.Scope, gScope)
		}
		if pLineage != nil {
			ps.Scope = ps.Scope.Union(inheritedProtectedScope(pLineage, defaultClassifiedScope()))
			pm, pe, pt := checkLineageExpiry(pLineage, now)
			if pm {
				ps.MalformedExpiry = true
				malformedExpiry = true
			}
			if pe {
				expired = true
			}
			if pt != nil && (ps.ExpiresAt == nil || pt.Before(*ps.ExpiresAt)) {
				cp := *pt
				ps.ExpiresAt = &cp
			}
		}

		var pCoordPub *nex.Public
		if parentLS.vault != nil {
			if pub, ok, err := parentLS.vault.PublicKey(RoleCoordinator); err == nil && ok {
				cp := pub
				pCoordPub = &cp
			}
		}

		hopGrant := curLineage.DelegationGrant
		hopGrantHash := strings.TrimSpace(curLineage.DelegationGrantHash)
		hopAttached := hopGrant != nil && hopGrantHash != "" && DelegationGrantHash(*hopGrant) == hopGrantHash &&
			parentHopTaskAttached(parentLS.active.Load(), pStatus, strings.TrimSpace(pGoalID), curChildID, hopGrant.ParentTaskID, hopGrant.ParentGoalID, hopGrant.ParentGeneration, pTask)
		var pTaskName string
		if pTask != nil {
			pTaskName = pTask.Name
		}
		parentStore := parentLS.stateStore
		needsParentStore := hopAttached && pTaskName != "" && parentStore == nil && (parentLS.sqlState != nil || parentLS.dir != "")
		parentLS.mu.RUnlock()

		if needsParentStore {
			parentLS.mu.Lock()
			if parentLS.aggregate.Hydrated() {
				parentStore = parentLS.ensureStateStoreLocked()
			}
			parentLS.mu.Unlock()
		}

		sproutedVerified := false
		if hopAttached && pTaskName != "" && parentStore != nil {
			board, bErr := parentStore.QueryBoard(BoardPageQuery{
				TaskName: pTaskName,
				Action:   "child_swarm_sprouted",
				Limit:    500,
			})
			if bErr == nil {
				wantPrefix := shortStr(hopGrantHash, 16)
				for _, be := range board {
					if be.Kind == BoardKindCommitment &&
						be.Action == "child_swarm_sprouted" &&
						be.Meta["child_swarm_id"] == curChildID &&
						be.Meta["delegation_grant_hash"] == wantPrefix &&
						(curChildGoalID == "" || be.Head == "" || be.Head == curChildGoalID) {
						sproutedVerified = true
						break
					}
				}
			}
		}

		storeSwarmEligibilitySnapshot(parentLS, parentID, pGoalID, pTitle, pGoal, pDepth, pLineage, nil)

		if hop == 0 {
			parentPubForHop0 = pCoordPub
		}
		if grant != nil && grant.RootSwarmID == parentID {
			rootPubForChain = pCoordPub
		}
		if !hopAttached || !sproutedVerified || pCoordPub == nil {
			allLocalHopsAccepted = false
			allLocalHopsTrusted = false
			allLocalHopsCurrent = false
		} else if VerifyDelegationGrant(hopGrant, pCoordPub, now) != nil {
			allLocalHopsAccepted = false
			allLocalHopsTrusted = false
			allLocalHopsCurrent = false
		} else {
			verifiedHops = append(verifiedHops, eligibilityParentHop{
				ChildSwarmID:     curChildID,
				ParentSwarmID:    parentID,
				ParentGoalID:     strings.TrimSpace(pGoalID),
				ParentTaskID:     pTask.TaskID,
				ParentTaskName:   pTask.Name,
				ParentGeneration: pTask.Generation,
				GrantHash:        hopGrantHash,
				ParentCoordPubID: pCoordPub.ID(),
				ParentLive:       weak.Make(parentLS),
			})
		}
		curChildID = parentID
		curChildGoalID = pGoalID
		curLineage = pLineage
	}

	if !brokeEarly && curLineage != nil && strings.TrimSpace(curLineage.ParentSwarmID) != "" {
		allLocalHopsAccepted = false
		allLocalHopsTrusted = false
		allLocalHopsCurrent = false
		scopeUnavailable = true
	}
	if !anyLocalParent && !scopeResolved {
		scopeUnavailable = true
	}
	ps.ScopeResolved = scopeResolved && !scopeUnavailable
	ps.ScopeUnavailable = scopeUnavailable
	if childActive && childStatus == SwarmStatusActive && anyLocalParent && len(verifiedHops) > 0 &&
		allLocalHopsAccepted && allLocalHopsTrusted && allLocalHopsCurrent &&
		!malformedExpiry && !expired && grant != nil && grantHashMatches && childGoalBound &&
		parentPubForHop0 != nil && rootPubForChain != nil && childCoordPubID != "" &&
		grant.ParentSwarmID == ps.ParentSwarmID &&
		grant.ChildSwarmID == childID &&
		grant.DelegatePubID == childCoordPubID &&
		(ps.RootSwarmID == "" || grant.RootSwarmID == ps.RootSwarmID) &&
		(childDepth == 0 || grant.Depth == childDepth) &&
		(childLineage.ParentCoordinatorID == "" || grant.DelegatePubID == childLineage.ParentCoordinatorID) &&
		(childLineage.ParentLease == nil ||
			(childLineage.ParentLease.ParentTaskID == grant.ParentTaskID &&
				childLineage.ParentLease.ParentGeneration == grant.ParentGeneration &&
				childLineage.ParentLease.ParentGoalID == grant.ParentGoalID)) &&
		VerifyDelegationGrant(grant, parentPubForHop0, now) == nil &&
		VerifyGrantChain(childLineage.GrantChain, grant, rootPubForChain, now) == nil {
		ps.Revision = computedGrantHash
		ps.Accepted = true
		ps.Trusted = true
		ps.Current = true
		ps.Hops = verifiedHops
	}

	ps.Seq = storeParentEligibilitySnapshot(childGoalID, ps)
	storeSwarmEligibilitySnapshot(ls, childID, childGoalID, childTitle, childGoal, childDepth, childLineage, ps)
	return cloneParentSnapshot(ps)
}

// eligibilityOptionsForSwarm refreshes any child-swarm parent snapshot off-lock
// and returns a fresh, lock-derived eligibilityOptions snapshot for (mem, task).
// Callers MUST NOT hold ls.mu or m.mu.
func (m *Manager) eligibilityOptionsForSwarm(ls *liveSwarm, mem *MemberRecord, task *TaskRecord) eligibilityOptions {
	if ls == nil {
		return eligibilityOptions{}
	}
	var refreshed *eligibilityParentSnapshot
	if m != nil {
		refreshed = m.refreshChildEligibilitySnapshot(ls)
	}
	ls.mu.RLock()
	opt := ls.eligibilityOptionsForTaskLocked(mem, task)
	ls.mu.RUnlock()
	// Because callers hold neither ls.mu nor m.mu, absorb a transient cross-lock
	// TryRLock miss immediately after a positive refresh without weakening
	// fail-closed revalidation (invalidation clears positive trust on refresh).
	if m != nil && refreshed != nil && (refreshed.Accepted || refreshed.Trusted || refreshed.Current) &&
		opt.ParentSnapshot != nil && !opt.ParentSnapshot.Accepted && !opt.ParentSnapshot.Trusted && !opt.ParentSnapshot.Current {
		for _, d := range [...]time.Duration{2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond} {
			time.Sleep(d)
			refreshed = m.refreshChildEligibilitySnapshot(ls)
			ls.mu.RLock()
			opt = ls.eligibilityOptionsForTaskLocked(mem, task)
			ls.mu.RUnlock()
			if refreshed == nil || (!refreshed.Accepted && !refreshed.Trusted && !refreshed.Current) ||
				(opt.ParentSnapshot != nil && opt.ParentSnapshot.Accepted && opt.ParentSnapshot.Trusted && opt.ParentSnapshot.Current) {
				break
			}
		}
	}
	return opt
}

// Capture assignment facts before releasing the swarm lock. An attested
// substitution or a switch after the claim disqualifies the sample for tuning.
func guideObservation(task *TaskRecord, outcome string) modelguide.Observation {
	a := task.ModelGuide
	// The worker may already be on another task or model. Only claim and
	// report receipts belong to this generation, including on recovery.
	if !a.Allowed || task.ClaimModelSHA256 == "" {
		return modelguide.Observation{}
	}
	return modelguide.Observation{
		Generation: task.Generation, Guide: a.Model, Revision: a.Digest, Work: a.Work, Score: a.Score,
		BriefDigest: policy.Digest(a.Brief), Outcome: outcome, Completed: task.ReportOutcome == nex.WorkCompleted, Mixed: !task.ReportModelStable,
	}
}

func (ls *liveSwarm) recordGuideOutcome(r modelguide.Observation, head string) {
	if r.Guide == "" || head == "" || ls.dir == "" {
		return
	}
	r.Head = head
	pub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if err == nil && ok {
		err = modelguide.Record(ls.dir, r, pub, memberSigner{ls.vault, RoleCoordinator})
		if err == nil {
			telemetry.Default().Emit(telemetry.Event{
				Component: "guide",
				Action:    "guide_outcome",
				Outcome:   r.Outcome,
				Extra:     map[string]string{"guide": r.Guide, "role": r.Work.Role, "tier": r.Work.Tier},
			})
		}
	}
	if err != nil || !ok {
		// Telemetry failure cannot change an already committed Nexum result.
		log.Printf("[swarm] could not record model guide evidence for %.12s: %v", head, err)
	}
}

func reviewGuide(mem *MemberRecord, task *TaskRecord) modelguide.Advice {
	tier := ""
	var hints []string
	if task != nil {
		tier = task.CostTier
		hints = append(hints, task.Name, task.Purpose)
		hints = append(hints, task.OwnedPaths...)
	}
	work := modelGuideWork(RoleVerifier, tier, true, hints...)
	dec := reviewEligibility(mem, task)
	return eligibilityDecisionToAdvice(dec, work, dec.Advice.Model)
}

func reviewObservation(a modelguide.Advice, generation uint64, dissent bool) modelguide.Observation {
	if !a.Allowed {
		return modelguide.Observation{}
	}
	outcome := "approve"
	if dissent {
		outcome = "dissent"
	}
	return modelguide.Observation{Generation: generation, Guide: a.Model, Revision: a.Digest, Work: a.Work, Score: a.Score, BriefDigest: policy.Digest(a.Brief), Outcome: outcome}
}

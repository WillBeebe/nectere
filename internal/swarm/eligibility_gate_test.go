package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/modelguide/policy"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestEligibilityLegacy50InputParity(t *testing.T) {
	cat, err := modelguide.BuiltinCatalog()
	noErr(t, err, "BuiltinCatalog")
	cases := policy.Cases()
	if len(cases) != 50 {
		t.Fatalf("expected 50 policy cases, got %d", len(cases))
	}
	for _, id := range cat.IDs() {
		for _, w := range cases {
			want := cat.Evaluate(id, w)
			got := modelGuideAdvice(w, id)
			if got != want {
				t.Fatalf("guide=%s work=%+v: got %+v, want %+v", id, w, got, want)
			}
			facts := buildEligibilityFacts(w, nil, nil, eligibilityOptions{}, id)
			if facts.ParentLinkage.Revision == "legacy-v1" || hasAnyParentLinkageField(facts.ParentLinkage) {
				t.Fatalf("guide=%s work=%+v: must never synthesize legacy-v1 parent, got %+v", id, w, facts.ParentLinkage)
			}
		}
	}
}

func TestEligibilityClassKnownANDNeverOverwrites(t *testing.T) {
	cat, err := modelguide.BuiltinCatalog()
	noErr(t, err, "BuiltinCatalog")

	facts := modelguide.LegacyEligibilityFacts(cat, "default", modelguide.Work{Role: "research", ReadOnly: true})
	facts.ClassKnown = false
	applyCatalogIdentity(&facts, cat, "default")
	if facts.ClassKnown {
		t.Fatal("applyCatalogIdentity overwrote ClassKnown=false to true")
	}
	dec := evaluateEligibilityFacts(facts)
	if dec.Allowed || dec.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("expected %s, got %+v", modelguide.OutcomeHoldUnresolvedFacts, dec)
	}

	factsTrue := modelguide.LegacyEligibilityFacts(cat, "default", modelguide.Work{Role: "research", ReadOnly: true})
	factsTrue.Provenance.CanonicalModelID = "nonexistent-model"
	decMissing := evaluateEligibilityFacts(factsTrue)
	if decMissing.Allowed || decMissing.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("unknown canonical model must hold unresolved_facts, got %+v", decMissing)
	}
}

func TestEligibilityMLAndMixedDenyIncludingReviewAndFallback(t *testing.T) {
	anth := &MemberRecord{
		Name:           "rev-anth",
		Role:           RoleVerifier,
		ModelEnum:      "claude-opus-4-6",
		ModelLabel:     "Claude Opus 4.6",
		ModelFamily:    "anthropic",
		ProviderFamily: "anthropic",
	}
	openai := &MemberRecord{
		Name:           "rev-oai",
		Role:           RoleVerifier,
		ModelEnum:      "gpt-6-3-astra",
		ModelLabel:     "GPT-6.3 Astra",
		ModelFamily:    "openai",
		ProviderFamily: "openai",
	}

	mlTask := &TaskRecord{
		Name:       "train_job",
		Purpose:    "Update handler",
		OwnedPaths: []string{"experiments/ml/train.py"},
		CostTier:   CostTierComplex,
	}
	mixedTask := &TaskRecord{
		Name:       "bridge_patch",
		Purpose:    "Connect service",
		OwnedPaths: []string{"pkg/server.go", "weights/model.safetensors"},
		CostTier:   CostTierStandard,
	}

	// ML and mixed tasks must deny Anthropic for both worker and review paths.
	for _, tc := range []struct {
		name string
		task *TaskRecord
		opts eligibilityOptions
	}{
		{"ml_owned_path", mlTask, eligibilityOptions{}},
		{"mixed_ml_and_code", mixedTask, eligibilityOptions{}},
		{"inherited_ml_scope", &TaskRecord{Name: "docs_followup", Purpose: "Update README", OwnedPaths: []string{"README.md"}}, eligibilityOptions{
			ParentScope: modelguide.ProtectedScope{Domains: []string{modelguide.DomainML}, TouchesML: true, Classified: true, Risk: modelguide.RiskHigh},
		}},
		{"inherited_ml_lineage", &TaskRecord{Name: "docs_only", Purpose: "Write notes", OwnedPaths: []string{"docs/notes.md"}}, eligibilityOptions{
			Lineage: &SwarmLineage{ParentSwarmID: "sw-parent", PathEnvelope: []string{"models/lora.pt"}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if dec := reviewEligibility(anth, tc.task, tc.opts); dec.Allowed || dec.Code != modelguide.OutcomeDenyDomainExclusion {
				t.Fatalf("Anthropic review must deny domain_exclusion, got %+v", dec)
			}
			if dec := eligibilityForTask(anth, tc.task, tc.opts); dec.Allowed || dec.Code != modelguide.OutcomeDenyDomainExclusion {
				t.Fatalf("Anthropic worker must deny domain_exclusion, got %+v", dec)
			}
			if !tc.opts.ParentScope.TouchesML && tc.opts.Lineage == nil {
				if adv := reviewGuide(anth, tc.task); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
					t.Fatalf("reviewGuide must deny Anthropic on %s, got %+v", tc.name, adv)
				}
			}
			if dec := reviewEligibility(openai, tc.task, tc.opts); !dec.Allowed || dec.Code != modelguide.OutcomeAllow {
				t.Fatalf("non-Anthropic review should allow on %s, got %+v", tc.name, dec)
			}
		})
	}

	// Fallback onto ML/mixed must deny Anthropic (domain_exclusion) and non-Anthropic disallowed fallback (existing_policy).
	fbAnth := *anth
	fbAnth.FallbackFrom3P = true
	if dec := eligibilityForTask(&fbAnth, mlTask); dec.Allowed || dec.Code != modelguide.OutcomeDenyDomainExclusion {
		t.Fatalf("Anthropic fallback on ML must deny domain_exclusion, got %+v", dec)
	}
	fbOAI := *openai
	fbOAI.FallbackFrom3P = true
	if dec := reviewEligibility(&fbOAI, mlTask, eligibilityOptions{IsFallback: true}); dec.Allowed || dec.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("disallowed fallback on ML must deny existing_policy, got %+v", dec)
	}

	// Auto 3P verifier alias selection must never pick Anthropic for ML review.
	mlOpt := eligibilityOptions{Hints: []string{"pytorch", "training data"}}
	gotAlias := selectAuto3PVerifierAliasForEligibility(nil, CostTierStandard, "opus-low", "gpt-6-3-astra", mlOpt)
	if gotAlias != "gpt-6-3-astra" {
		t.Fatalf("expected non-Anthropic verifier alias on ML review, got %q", gotAlias)
	}
	if empty := selectAuto3PVerifierAliasForEligibility(nil, CostTierStandard, "opus-low", "", mlOpt); empty != "" {
		t.Fatalf("expected empty fail-closed alias when only Anthropic exists on ML review, got %q", empty)
	}
}

func newEligibilityTestHarness(t *testing.T) *testHarness {
	t.Helper()
	h := newCascadeHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{
		mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
		mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
		mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100),
	})
	return h
}

func TestEligibilityExplorerAndDesignParentLinkage(t *testing.T) {
	now := time.Now().UTC()
	h := newEligibilityTestHarness(t)
	clk := func() time.Time { return now }
	h.mgr.lineageClockAtomic.Store(&clk)
	parent := h.initSwarm("conv-p-link", "Parent", "Coordinate implementation", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	pw := parent.spawn("pw", RoleWorker, "gpt-6-1-terra", parked)
	pv := parent.spawn("pv", RoleVerifier, "gpt-6-3-astra", parked)
	parent.task("parent_work", "Coordinate code module", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/swarm/"}
		r.Witnesses = []string{pv.Name}
	})
	parent.claim("parent_work", pw.Name, func(r *ClaimTaskRequest) { r.Witness = pv.Name })

	child := parent.sprout(pw.Name, "parent_work", "Child", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Explore swarm module"
		r.AutoDispatch = boolPtr(false)
		r.PathEnvelope = []string{"internal/swarm/"}
		r.TTLSeconds = 3600
	})
	childLS := child.live()
	vLive := child.spawn("v-live", RoleVerifier, "gpt-6-3-astra", parked)
	vKilled := child.spawn("v-killed", RoleVerifier, "gpt-6-3-astra", parked)
	_, err := h.mgr.KillMember(h.ctx, child.id, child.coordConv, vKilled.Name, false)
	noErr(t, err, "kill v-killed")
	planner := child.spawn("planner1", RolePlanner, "gpt-6-1-terra", parked)
	otherWorker := child.spawn("other-w", RoleWorker, "gpt-6-1-terra", parked)
	expMem := child.spawn("exp1", RoleWorker, "gpt-6-1-terra", parked)
	expMem.Agent = "explorer"

	// Use a neutral read-only purpose (not "architecture", which classifies as role="design")
	// because ClaimTask still calls the 2-arg guideForTask wrapper under childLS.mu.Lock()
	// until Wave 1b switches locked callers to ls.guideForTaskLocked.
	boundedROTask := child.task("survey", "Read package notes", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Summarize invariants"
		r.ReadOnly = true
		r.ReadPaths = []string{"internal/swarm/"}
		r.Witnesses = []string{vLive.Name}
	})
	h.mgr.eligibilityOptionsForSwarm(childLS, expMem, boundedROTask)
	child.claim(boundedROTask.Name, expMem.Name, func(r *ClaimTaskRequest) { r.Witness = vLive.Name })
	boundedROTask = child.state().Tasks[boundedROTask.Name]
	validOpts := h.mgr.eligibilityOptionsForSwarm(childLS, expMem, boundedROTask)

	// Explorer-only model assigned to design, write, or review must deny:authority (Row 3).
	expOnlyMem := &MemberRecord{
		Name:        "w1",
		Role:        RoleWorker,
		ModelEnum:   "explorer-only",
		ModelLabel:  "explorer-only",
		ModelFamily: "google",
	}
	for _, tc := range []struct {
		name string
		task *TaskRecord
	}{
		{"design_task", &TaskRecord{Name: "arch", Purpose: "Design the storage architecture", ReadOnly: false}},
		{"write_task", &TaskRecord{Name: "impl", Purpose: "Implement handler", OwnedPaths: []string{"pkg/a.go"}, ReadOnly: false}},
		{"review_task", &TaskRecord{Name: "rev", Purpose: "Review patch", ReadOnly: true}},
	} {
		t.Run("explorer_only_"+tc.name, func(t *testing.T) {
			if dec := eligibilityForTask(expOnlyMem, tc.task, validOpts); dec.Allowed || dec.Code != modelguide.OutcomeDenyAuthority {
				t.Fatalf("explorer-only on %s must deny authority, got %+v", tc.name, dec)
			}
		})
	}

	// Explorer without parent linkage must hold:missing_parent.
	plainRO := &TaskRecord{
		Name: "plain_ro", Purpose: "Read code", AcceptanceCriteria: "Summarize",
		ReadOnly: true, ReadPaths: []string{"internal/swarm/"}, RequiredWitnesses: []string{"witness1"}, Assignee: "exp1",
	}
	if dec := eligibilityForTask(&MemberRecord{Name: "exp1", Role: RoleWorker, Agent: "explorer", ModelEnum: "gpt-6-1-terra"}, plainRO); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("explorer without parent must hold missing_parent, got %+v", dec)
	}

	// Nonexistent, killed, self, planner, and non-verifier-worker witnesses must all fail closed.
	for _, badWit := range []string{"nonexistent-ghost", vKilled.Name, expMem.Name, planner.Name, otherWorker.Name} {
		t.Run("bad_validator_"+badWit, func(t *testing.T) {
			badTask := cloneTask(boundedROTask)
			badTask.RequiredWitnesses = []string{badWit}
			childLS.mu.RLock()
			opt := childLS.eligibilityOptionsForTaskLocked(expMem, badTask)
			childLS.mu.RUnlock()
			if dec := eligibilityForTask(expMem, badTask, opt); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
				t.Fatalf("validator %q must hold missing_parent, got %+v", badWit, dec)
			}
		})
	}
	// Detached call without LiveValidatorsChecked must not trust witness strings.
	detachedOpt := validOpts
	detachedOpt.LiveValidatorsChecked = false
	detachedOpt.LiveValidators = nil
	if dec := eligibilityForTask(expMem, boundedROTask, detachedOpt); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("detached call without LiveValidatorsChecked must hold missing_parent, got %+v", dec)
	}

	// Explorer with OwnedPaths lacks bounded read-only contract -> hold:missing_parent.
	ownedTask := cloneTask(boundedROTask)
	ownedTask.OwnedPaths = []string{"internal/swarm/a.go"}
	if dec := eligibilityForTask(expMem, ownedTask, validOpts); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("explorer with read_only+owned_paths must hold missing_parent, got %+v", dec)
	}

	// Bounded read-only explorer with verified real parent + live independent validator -> allow.
	if dec := eligibilityForTask(expMem, boundedROTask, validOpts); !dec.Allowed || dec.Code != modelguide.OutcomeAllow {
		t.Fatalf("bounded explorer with verified parent linkage must allow, got %+v", dec)
	}

	// Forged nonempty signature and ParentLease-only lineage must fail closed.
	forgedSigLineage := &SwarmLineage{
		ParentSwarmID: parent.id, ParentTaskID: "pt-1", ParentTaskName: "parent_work",
		ParentGeneration: 1, ParentCoordinatorID: "coord-1", DelegationGrantHash: "grant-hash-1",
		DelegationGrant: &DelegationGrant{SignatureHex: "deadbeef", ExpiresAtUTC: now.Add(time.Hour).Format(time.RFC3339)},
	}
	if dec := eligibilityForTask(expMem, boundedROTask, eligibilityOptions{Lineage: forgedSigLineage, LiveValidatorsChecked: true, LiveValidators: validOpts.LiveValidators}); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("forged nonempty signature must hold missing_parent, got %+v", dec)
	}
	leaseOnlyLineage := &SwarmLineage{
		ParentSwarmID: parent.id, ParentGeneration: 1,
		ParentLease: &nex.ParentLeaseRef{ParentGoalID: "g", ParentTaskID: "pt-1", ParentGeneration: 1},
	}
	if dec := eligibilityForTask(expMem, boundedROTask, eligibilityOptions{Lineage: leaseOnlyLineage, LiveValidatorsChecked: true, LiveValidators: validOpts.LiveValidators}); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("lease-only lineage must hold missing_parent, got %+v", dec)
	}

	// Malformed expiry must fail closed even when caller supplies a valid-looking ParentLinkage or non-explorer worker.
	badExpOpt := validOpts
	badExpOpt.Lineage = cloneSwarmLineage(validOpts.Lineage)
	badExpOpt.Lineage.DelegationGrant.ExpiresAtUTC = "not-a-timestamp"
	if dec := eligibilityForTask(expMem, boundedROTask, badExpOpt); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("malformed expiry on explorer must hold missing_parent, got %+v", dec)
	}
	spoofValidLink := badExpOpt
	spoofValidLink.ParentLinkage = &modelguide.ParentLinkage{
		Revision: "rev-1", Accepted: true, Trusted: true, Current: true, BoundedContract: true, IndependentTrustedValidator: true,
	}
	if dec := eligibilityForTask(expMem, boundedROTask, spoofValidLink); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("malformed expiry must override caller ParentLinkage.Current, got %+v", dec)
	}
	if dec := eligibilityForTask(otherWorker, &TaskRecord{Name: "t", Purpose: "Implement helper"}, badExpOpt); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("malformed expiry on non-explorer must hold unattested, got %+v", dec)
	}

	// Self-signed grant from an attacker keypair (not parentLS.vault coordinator) must fail closed.
	attVault, vErr := OpenKeyVault(t.TempDir()+"/att.enc", "att", h.mgr.vaultKey)
	if vErr == nil {
		if _, attPub, idErr := attVault.EnsureIdentity(RoleCoordinator); idErr == nil {
			attGrant, attHash, _, sErr := signDelegationGrantNoEmit(attVault, RoleCoordinator, DelegationGrant{
				Version: 1, RootSwarmID: parent.id, ParentSwarmID: parent.id, ParentGoalID: parent.snap.NexumGoalID,
				ParentTaskID: boundedROTask.TaskID, ParentGeneration: 1, DelegatePubID: attPub.ID(),
				ChildSwarmID: "swm-fake-child", Depth: 1, PathEnvelope: []string{"internal/swarm/"},
				Policy: defaultRecursionPolicy(), ExpiresAtUTC: now.Add(time.Hour).Format(time.RFC3339Nano),
			})
			noErr(t, sErr, "sign attacker grant")
			attLin := &SwarmLineage{
				RootSwarmID: parent.id, ParentSwarmID: parent.id, ParentTaskID: boundedROTask.TaskID,
				ParentGeneration: 1, ParentCoordinatorID: attPub.ID(),
				DelegationGrant: &attGrant, DelegationGrantHash: attHash, GrantChain: []DelegationGrant{attGrant},
			}
			if dec := eligibilityForTask(expMem, boundedROTask, eligibilityOptions{Lineage: attLin, LiveValidatorsChecked: true, LiveValidators: validOpts.LiveValidators}); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
				t.Fatalf("self-signed attacker grant must hold missing_parent, got %+v", dec)
			}
		}
	}

	// Malformed budget deadline also fails closed.
	badDeadlineOpt := validOpts
	badDeadlineOpt.Lineage = cloneSwarmLineage(validOpts.Lineage)
	badDeadlineOpt.Lineage.DelegationGrant.Budget.DeadlineAtUTC = "bogus-deadline"
	if dec := eligibilityForTask(expMem, boundedROTask, badDeadlineOpt); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("malformed budget deadline must hold missing_parent, got %+v", dec)
	}

	// Anthropic live verifier cannot serve as trusted validator on an ML explorer task.
	vAnth := child.spawn("v-anth", RoleVerifier, "claude-opus-4-6", parked)
	mlExpTask := child.task("ml_survey", "Inspect pytorch trainer", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Summarize"
		r.ReadOnly = true
		r.ReadPaths = []string{"internal/swarm/train.pt"}
		r.Witnesses = []string{vAnth.Name}
	})
	childLS.mu.RLock()
	mlAnthDec := childLS.eligibilityForTaskLocked(expMem, mlExpTask)
	childLS.mu.RUnlock()
	if mlAnthDec.Allowed || mlAnthDec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("Anthropic live verifier must not count as trusted validator on ML explorer task, got %+v", mlAnthDec)
	}

	// Expired grant must fail closed.
	expiredOpt := validOpts
	expiredOpt.Now = now.Add(2 * time.Hour)
	if dec := eligibilityForTask(expMem, boundedROTask, expiredOpt); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("expired delegation grant must hold missing_parent, got %+v", dec)
	}

	// Spoofed legacy-v1 ParentLinkage must be rejected.
	legacySpoof := validOpts
	legacySpoof.ParentLinkage = &modelguide.ParentLinkage{
		Revision: "legacy-v1", Accepted: true, Trusted: true, Current: true, BoundedContract: true, IndependentTrustedValidator: true,
	}
	if dec := eligibilityForTask(expMem, boundedROTask, legacySpoof); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("spoofed legacy-v1 parent must hold missing_parent, got %+v", dec)
	}

	// Plain root-swarm design with a non-explorer trusted model and no declared upstream linkage
	// is allowed per eligibility.fari Row 4 (explorer-only) WITHOUT synthesizing a legacy-v1 parent.
	designer := &MemberRecord{Name: "designer", Role: RoleWorker, ModelEnum: "gpt-6-3-astra", ModelFamily: "openai"}
	plainDesign := &TaskRecord{Name: "plain_design", Purpose: "Design the storage architecture"}
	plainDesignFacts := buildEligibilityFacts(modelGuideWork(RoleWorker, "", false, plainDesign.Name, plainDesign.Purpose), designer, plainDesign, eligibilityOptions{}, designer.ModelEnum)
	if plainDesignFacts.ParentLinkage.Revision != "" || hasAnyParentLinkageField(plainDesignFacts.ParentLinkage) {
		t.Fatalf("plain root design must not synthesize ParentLinkage, got %+v", plainDesignFacts.ParentLinkage)
	}
	if dec := eligibilityForTask(designer, plainDesign); !dec.Allowed || dec.Code != modelguide.OutcomeAllow {
		t.Fatalf("plain root design with trusted non-explorer model must allow without fabricated parent, got %+v", dec)
	}

	// Plain design in a child swarm (declared upstream linkage) without verified parent or validator must hold:missing_parent.
	childDesign := &TaskRecord{
		Name: "child_design", Purpose: "Design the storage architecture", AcceptanceCriteria: "Spec",
		ReadOnly: true, ReadPaths: []string{"internal/swarm/"}, RequiredWitnesses: []string{"nonexistent"},
	}
	childLS.mu.RLock()
	cdBadOpt := childLS.eligibilityOptionsForTaskLocked(designer, childDesign)
	childLS.mu.RUnlock()
	if dec := eligibilityForTask(designer, childDesign, cdBadOpt); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("child design without live validator must hold missing_parent, got %+v", dec)
	}
	childDesign.RequiredWitnesses = []string{vLive.Name}
	childLS.mu.RLock()
	cdGoodOpt := childLS.eligibilityOptionsForTaskLocked(designer, childDesign)
	childLS.mu.RUnlock()
	if dec := eligibilityForTask(designer, childDesign, cdGoodOpt); !dec.Allowed || dec.Code != modelguide.OutcomeAllow {
		t.Fatalf("child design with verified parent and live validator must allow, got %+v", dec)
	}

	// Protected design without parent holds missing_parent; with verified child parent + live validator allows.
	protDesign := &TaskRecord{
		Name: "sec_design", Purpose: "Design the security vault architecture", AcceptanceCriteria: "Specify threat model",
		ReadOnly: true, ReadPaths: []string{"internal/security/"}, RequiredWitnesses: []string{vLive.Name}, Assignee: "designer",
	}
	if dec := eligibilityForTask(designer, protDesign); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("protected design without parent must hold missing_parent, got %+v", dec)
	}
	if dec := eligibilityForTask(designer, protDesign, validOpts); !dec.Allowed || dec.Code != modelguide.OutcomeAllow {
		t.Fatalf("protected design with verified parent and live validator must allow, got %+v", dec)
	}

	// Spawning an explorer directly on a task with a nonexistent witness fails closed.
	badWitTask := child.task("survey_ghost", "Read notes", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Summarize"
		r.ReadOnly = true
		r.ReadPaths = []string{"internal/swarm/"}
		r.Witnesses = []string{"nonexistent-ghost"}
	})
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: child.id, CallerConvID: child.coordConv, Name: "exp-ghost", Role: RoleWorker,
		Agent: "explorer", TaskName: badWitTask.Name, Model: "gpt-6-1-terra", Brief: "Survey", StartParked: true,
	}); err == nil || !strings.Contains(err.Error(), modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("explorer spawn with nonexistent validator must hold missing_parent, got %v", err)
	}

	// Stale parent task (generation bumped or parent rejected) invalidates child parent snapshot on refresh.
	parentLS := parent.live()
	parentLS.mu.Lock()
	origGen := parentLS.aggregate.Task("parent_work").Generation
	mutateTaskForTest(parentLS, "parent_work", func(tr *TaskRecord) { tr.Generation = origGen + 1 })
	parentLS.mu.Unlock()
	if dec := eligibilityForTask(expMem, boundedROTask, h.mgr.eligibilityOptionsForSwarm(childLS, expMem, boundedROTask)); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("child explorer after parent generation bump must hold missing_parent, got %+v", dec)
	}
	parentLS.mu.Lock()
	mutateTaskForTest(parentLS, "parent_work", func(tr *TaskRecord) {
		tr.Generation = origGen
		tr.Status = TaskStatusRejected
	})
	parentLS.mu.Unlock()
	if dec := eligibilityForTask(expMem, boundedROTask, h.mgr.eligibilityOptionsForSwarm(childLS, expMem, boundedROTask)); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("child explorer after rejected parent must hold missing_parent, got %+v", dec)
	}
}

func TestEligibilityReviewGuideInheritedOnlyML(t *testing.T) {
	h := newEligibilityTestHarness(t)
	parent := h.initSwarm("conv-p-ml", "Parent", "Coordinate work", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	pw := parent.spawn("pw", RoleWorker, "gpt-6-1-terra", parked)
	pv := parent.spawn("pv", RoleVerifier, "gpt-6-3-astra", parked)
	pAnth := parent.spawn("p-anth", RoleVerifier, "claude-opus-4-6", parked)
	parent.task("parent_work", "Train pytorch model", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"models/train.py", "docs/"}
		r.Witnesses = []string{pv.Name}
	})
	parent.claim("parent_work", pw.Name, func(r *ClaimTaskRequest) { r.Witness = pv.Name })

	child := parent.sprout(pw.Name, "parent_work", "Docs Child", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Update documentation"
		r.AutoDispatch = boolPtr(false)
		r.PathEnvelope = []string{"docs/"}
	})
	childLS := child.live()
	cw := child.spawn("cw", RoleWorker, "gpt-6-1-terra", parked)
	cv := child.spawn("cv", RoleVerifier, "gpt-6-3-astra", parked)
	doc := child.task("doc_edit", "Fix typo", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/README.md"}
		r.Witnesses = []string{cv.Name}
	})
	h.mgr.eligibilityOptionsForSwarm(childLS, nil, doc)

	anthRaw := &MemberRecord{Name: "va", Role: RoleVerifier, ModelEnum: "claude-opus-4-6", ModelFamily: "anthropic"}
	if adv := reviewGuide(anthRaw, doc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("reviewGuide must deny Anthropic on docs-only child with parent-only ML scope, got %+v", adv)
	}
	if adv := guideForTask(anthRaw, doc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("guideForTask must deny Anthropic on docs-only child with parent-only ML scope, got %+v", adv)
	}
	if adv := reviewGuide(cv, doc); !adv.Allowed {
		t.Fatalf("reviewGuide must allow non-Anthropic reviewer on ML child docs task, got %+v", adv)
	}

	// Spawning an Anthropic verifier directly into the docs-only ML child fails pre-disclosure.
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: child.id, CallerConvID: child.coordConv, Name: "bad-cv", Role: RoleVerifier,
		Model: "claude-opus-4-6", Brief: "Review README", StartParked: true,
	}); err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("expected Anthropic verifier spawn in ML child denied, got %v", err)
	}

	// Inherited pool verifier and claimed child task preserve parent-only ML scope even for a newly created doc task.
	doc2 := child.task("doc_edit_2", "Clarify note", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/NOTE.md"}
	})
	inhAnth := cloneMember(pAnth)
	inhAnth.Inherited = true
	if adv := reviewGuide(inhAnth, doc2); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("reviewGuide must deny inherited Anthropic verifier on unseen ML child doc task, got %+v", adv)
	}
	child.claim(doc2.Name, cw.Name, func(r *ClaimTaskRequest) { r.Witness = cv.Name })
	claimedDoc2 := child.state().Tasks[doc2.Name]
	if adv := reviewGuide(anthRaw, claimedDoc2); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("reviewGuide must deny raw Anthropic member on claimed ML child doc task via lease goal, got %+v", adv)
	}

	// Child-lease or inherited verifier with missing/unrecorded context fails closed.
	unrecordedLeaseDoc := &TaskRecord{
		Name: "unrecorded", OwnedPaths: []string{"docs/a.md"},
		Lease: &nex.TaskLease{GoalID: "missing-goal", ParentLease: &nex.ParentLeaseRef{ParentGoalID: "missing-pg", ParentTaskID: "missing-pt"}},
	}
	if adv := reviewGuide(anthRaw, unrecordedLeaseDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("reviewGuide must hold unresolved_facts when child parent context is missing, got %+v", adv)
	}
	if adv := reviewGuide(&MemberRecord{Name: "ghost-inh", Role: RoleVerifier, ModelEnum: "claude-opus-4-6", Inherited: true, PublicID: "missing-pub"}, &TaskRecord{Name: "d", OwnedPaths: []string{"docs/a.md"}}); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("reviewGuide must hold unresolved_facts for inherited verifier without child snapshot, got %+v", adv)
	}

	// Two-hop grandchild also inherits root ML scope.
	gc := child.sprout(cw.Name, doc2.Name, "Grandchild", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Polish typo"
		r.AutoDispatch = boolPtr(false)
		r.PathEnvelope = []string{"docs/NOTE.md"}
	})
	gcDoc := gc.task("gc_doc", "Fix comma", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"docs/NOTE.md"} })
	gcLS := gc.live()
	// Before refresh, locked reviewGuide fails closed without parent snapshot.
	gcLS.mu.RLock()
	unrefreshed := gcLS.reviewGuideLocked(anthRaw, gcDoc)
	gcLS.mu.RUnlock()
	if unrefreshed.Allowed || !strings.Contains(unrefreshed.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("unrefreshed child reviewGuideLocked must hold unresolved_facts, got %+v", unrefreshed)
	}
	h.mgr.eligibilityOptionsForSwarm(gcLS, nil, gcDoc)
	if adv := reviewGuide(anthRaw, gcDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("reviewGuide must deny Anthropic on grandchild of ML task, got %+v", adv)
	}
}

func TestEligibilityStaleAndUnverifiedPinnedDeps(t *testing.T) {
	h := newEligibilityTestHarness(t)
	f := h.initSwarm("conv-pins", "Pins", "Verify pinned dep scope and freshness", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	w := f.spawn("w", RoleWorker, "gpt-6-1-terra", parked)
	v := f.spawn("v", RoleVerifier, "gpt-6-3-astra", parked)
	anth := &MemberRecord{Name: "va", Role: RoleVerifier, ModelEnum: "claude-opus-4-6", ModelFamily: "anthropic"}
	expMem := cloneMember(w)
	expMem.Agent = "explorer"

	up := f.task("up_code", "Implement helper", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/helper.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(up.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(up.Name, w.Name, v.Name, "helper done")

	down := f.task("down_exp", "Inspect helper", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Check invariants"
		r.ReadOnly = true
		r.ReadPaths = []string{"pkg/helper.go"}
		r.Witnesses = []string{v.Name}
		r.DependsOn = []PendingTaskDep{{TaskName: up.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	down = f.state().Tasks[down.Name]
	if len(down.PinnedDeps) != 1 {
		t.Fatalf("expected 1 pinned dep, got %+v", down.PinnedDeps)
	}
	ls := f.live()
	ls.mu.RLock()
	freshDec := ls.eligibilityForTaskLocked(expMem, down)
	ls.mu.RUnlock()
	if !freshDec.Allowed || freshDec.Code != modelguide.OutcomeAllow {
		t.Fatalf("explorer with fresh verified accepted pin and live validator must allow, got %+v", freshDec)
	}

	// Stale accepted pin (head, digest, protocol mismatch) must hold missing_parent for explorer
	// and hold unattested for reviewGuide (evidence_changed).
	for _, tc := range []struct {
		name   string
		mutate func(*nex.TaskDependency)
	}{
		{"stale_head", func(d *nex.TaskDependency) { d.Head = "stale-head" }},
		{"stale_digest", func(d *nex.TaskDependency) { d.Digest = strings.Repeat("a", 64) }},
		{"stale_protocol", func(d *nex.TaskDependency) { d.ProtocolID = "stale-proto" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stale := cloneTask(down)
			stale.TaskID = "stale-tid-" + tc.name
			tc.mutate(&stale.PinnedDeps[0])
			ls.mu.RLock()
			dec := ls.eligibilityForTaskLocked(expMem, stale)
			ls.mu.RUnlock()
			if dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
				t.Fatalf("%s on explorer must hold missing_parent, got %+v", tc.name, dec)
			}
			if adv := reviewGuide(v, stale); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnattested) {
				t.Fatalf("%s on reviewGuide must hold unattested, got %+v", tc.name, adv)
			}
			staleDesign := cloneTask(stale)
			staleDesign.TaskID = "stale-design-" + tc.name
			staleDesign.Purpose = "Design helper interface"
			ls.mu.RLock()
			sdDec := ls.eligibilityForTaskLocked(w, staleDesign)
			ls.mu.RUnlock()
			if sdDec.Allowed || sdDec.Code != modelguide.OutcomeHoldMissingParent {
				t.Fatalf("%s on plain design with declared pinned dep must hold missing_parent, got %+v", tc.name, sdDec)
			}
		})
	}

	// Superseded accepted upstream makes pin stale.
	supUp := f.task("sup_up", "Implement v1", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/v1.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(supUp.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(supUp.Name, w.Name, v.Name, "v1")
	supDown := f.task("sup_down", "Inspect v1", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Check"
		r.ReadOnly = true
		r.ReadPaths = []string{"pkg/v1.go"}
		r.Witnesses = []string{v.Name}
		r.DependsOn = []PendingTaskDep{{TaskName: supUp.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	supDown = f.state().Tasks[supDown.Name]
	ls.mu.Lock()
	mutateTaskForTest(ls, supUp.Name, func(tr *TaskRecord) { tr.SupersededBy = []string{"sup_up_v2"} })
	supDec := ls.eligibilityForTaskLocked(expMem, supDown)
	ls.mu.Unlock()
	if supDec.Allowed || supDec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("superseded accepted pin must hold missing_parent, got %+v", supDec)
	}

	// Accepted-status-only upstream without verified Result/Reviews must not satisfy trust/acceptance.
	fakeUp := f.task("fake_up", "Placeholder", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"pkg/fake.go"} })
	ls.mu.Lock()
	mutateTaskForTest(ls, fakeUp.Name, func(tr *TaskRecord) {
		tr.Status = TaskStatusAccepted
		tr.Outcome = nex.TaskAccepted
		tr.ProtocolID = "p-fake"
		tr.ProtocolHead = "h-fake"
	})
	fakeUpCur := ls.aggregate.Task(fakeUp.Name)
	fakeDown := &TaskRecord{
		Name: "fake_down", TaskID: "tid-fake-down", Purpose: "Inspect", AcceptanceCriteria: "Check",
		ReadOnly: true, ReadPaths: []string{"pkg/fake.go"}, RequiredWitnesses: []string{v.Name},
		PinnedDeps: []nex.TaskDependency{{Input: "in", TaskID: fakeUpCur.TaskID, ProtocolID: "p-fake", Head: "h-fake", Slot: "output", Digest: "d", Outcome: nex.TaskAccepted}},
	}
	fakeDec := ls.eligibilityForTaskLocked(expMem, fakeDown)
	ls.mu.Unlock()
	if fakeDec.Allowed || fakeDec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("status-only accepted pin without Result/Reviews must hold missing_parent, got %+v", fakeDec)
	}

	// Self-reviewed accepted pin (witness == worker) fails trust check -> hold:missing_parent.
	selfUp := f.task("self_up", "Implement self", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/self.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(selfUp.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(selfUp.Name, w.Name, v.Name, "self done")
	selfDown := f.task("self_down", "Inspect self", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Check"
		r.ReadOnly = true
		r.ReadPaths = []string{"pkg/self.go"}
		r.Witnesses = []string{v.Name}
		r.DependsOn = []PendingTaskDep{{TaskName: selfUp.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	selfDown = f.state().Tasks[selfDown.Name]
	ls.mu.Lock()
	mutateTaskForTest(ls, selfUp.Name, func(tr *TaskRecord) {
		for i := range tr.Reviews {
			tr.Reviews[i].WitnessID = tr.Result.Lease.WorkerID
		}
	})
	selfDec := ls.eligibilityForTaskLocked(expMem, selfDown)
	ls.mu.Unlock()
	if selfDec.Allowed || selfDec.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("self-reviewed accepted pin must hold missing_parent, got %+v", selfDec)
	}

	// Missing pinned dep TaskID fails closed as unresolved_facts (unknown ML scope).
	missingPinDown := &TaskRecord{
		Name: "missing_pin", TaskID: "tid-missing-pin", Purpose: "Update README",
		OwnedPaths: []string{"docs/README.md"},
		PinnedDeps: []nex.TaskDependency{{Input: "in", TaskID: "does-not-exist", Outcome: nex.TaskAccepted}},
	}
	ls.mu.RLock()
	missingDec := ls.reviewEligibilityLocked(anth, missingPinDown)
	ls.mu.RUnlock()
	if missingDec.Allowed || missingDec.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("missing pinned dep must hold unresolved_facts, got %+v", missingDec)
	}

	// Read-only upstream dependency must NOT turn a writable downstream DAG task into read-only.
	roUp := f.task("ro_up", "Survey file", func(r *CreateTaskRequest) {
		r.ReadOnly = true
		r.ReadPaths = []string{"pkg/helper.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(roUp.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(roUp.Name, w.Name, v.Name, "notes")
	writeDown := f.task("write_down", "Apply edit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/out.go"}
		r.DependsOn = []PendingTaskDep{{TaskName: roUp.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	writeDown = f.state().Tasks[writeDown.Name]
	ls.mu.RLock()
	writeDec := ls.eligibilityForTaskLocked(w, writeDown)
	ls.mu.RUnlock()
	if !writeDec.Allowed || writeDec.Code != modelguide.OutcomeAllow {
		t.Fatalf("writable downstream consuming read-only upstream pin should allow, got %+v", writeDec)
	}

	// Pinned ML upstream propagates ML scope into docs-only downstream (even when pin is stale).
	mlUp := f.task("ml_up", "Update weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/model.safetensors"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(mlUp.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(mlUp.Name, w.Name, v.Name, "weights ok")
	docDown := f.task("doc_down", "Update README", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/README.md"}
		r.DependsOn = []PendingTaskDep{{TaskName: mlUp.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	docDown = f.state().Tasks[docDown.Name]
	ls.mu.RLock()
	ls.eligibilityOptionsLocked(docDown)
	ls.mu.RUnlock()
	if adv := reviewGuide(anth, docDown); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("reviewGuide must deny Anthropic on docs task pinning ML upstream, got %+v", adv)
	}
	staleMLDoc := cloneTask(docDown)
	staleMLDoc.TaskID = "tid-stale-ml-doc"
	staleMLDoc.PinnedDeps[0].Head = "stale-ml-head"
	ls.mu.RLock()
	staleMLDec := ls.reviewEligibilityLocked(anth, staleMLDoc)
	ls.mu.RUnlock()
	if staleMLDec.Allowed || staleMLDec.Code != modelguide.OutcomeDenyDomainExclusion {
		t.Fatalf("stale ML pin must still deny Anthropic domain_exclusion, got %+v", staleMLDec)
	}
}

func TestEligibilityReadOnlyLaunderingDeny(t *testing.T) {
	worker := &MemberRecord{Name: "w1", Role: RoleWorker, ModelEnum: "gpt-6-1-terra", ModelFamily: "openai"}
	roWithOwned := &TaskRecord{
		Name:       "ro_launder",
		Purpose:    "Inspect code",
		ReadOnly:   true,
		OwnedPaths: []string{"internal/swarm/handler.go"},
	}
	if dec := eligibilityForTask(worker, roWithOwned); dec.Allowed || dec.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("read_only task with owned_paths must deny existing_policy, got %+v", dec)
	}

	writeWork := modelguide.Work{Role: "implement", Tier: CostTierStandard, ReadOnly: false}
	facts := buildEligibilityFacts(writeWork, worker, &TaskRecord{Name: "t_ro", ReadOnly: true}, eligibilityOptions{})
	if dec := evaluateEligibilityFacts(facts); dec.Allowed || dec.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("write work on read_only task must deny existing_policy, got %+v", dec)
	}

	inheritedRO := eligibilityOptions{
		ParentScope: modelguide.ProtectedScope{Domains: []string{modelguide.DomainCode}, Classified: true, ReadOnly: true, Risk: modelguide.RiskLow},
	}
	if dec := eligibilityForTask(worker, &TaskRecord{Name: "child_write", Purpose: "Edit file", ReadOnly: false}, inheritedRO); dec.Allowed || dec.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("child write under inherited read_only scope must deny existing_policy, got %+v", dec)
	}
}

func TestEligibilityAliasOnlyMismatchAndStalePolicyHold(t *testing.T) {
	protTask := &TaskRecord{Name: "ml_task", Purpose: "Update pytorch loop", CostTier: CostTierStandard}

	// Alias-only (requested alias with empty concrete ModelEnum/ModelLabel) on protected task -> hold:unattested.
	aliasOnlyMem := &MemberRecord{Name: "w1", Role: RoleWorker, ModelRequested: "flash-next"}
	if dec := eligibilityForTask(aliasOnlyMem, protTask); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("alias-only member on protected task must hold unattested, got %+v", dec)
	}

	// Alias mismatch on protected task (and explicit provenance) -> hold:unattested.
	mismatchMem := &MemberRecord{Name: "w1", Role: RoleWorker, ModelEnum: "gpt-6-3-astra", ModelRequested: "review-specialist"}
	if dec := eligibilityForTask(mismatchMem, protTask); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("alias mismatch on protected task must hold unattested, got %+v", dec)
	}
	if dec := eligibilityForTask(mismatchMem, &TaskRecord{Name: "std", Purpose: "Implement handler"}, eligibilityOptions{Provenance: &modelguide.ProvenanceFacts{Classified: true, IdentityVerified: true, BoundaryAvailable: true, PeerVerified: true, RequestedName: "review-specialist"}}); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("explicit provenance alias mismatch must hold unattested, got %+v", dec)
	}

	// Stale policy / missing SHA / digest mismatch -> fail closed.
	goodMem := &MemberRecord{Name: "w1", Role: RoleWorker, ModelEnum: "gpt-6-1-terra", ModelFamily: "openai"}
	if dec := eligibilityForTask(goodMem, protTask, eligibilityOptions{Policy: &modelguide.PolicyFacts{PolicySHA: modelguide.EligibilityPolicySHA(), PolicyStale: true, ConstraintsOK: true}}); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("stale policy must hold unresolved_facts, got %+v", dec)
	}
	if dec := eligibilityForTask(goodMem, protTask, eligibilityOptions{Policy: &modelguide.PolicyFacts{ConstraintsOK: true}}); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("missing policy SHA must hold unresolved_facts, got %+v", dec)
	}
	if dec := eligibilityForTask(goodMem, protTask, eligibilityOptions{Policy: &modelguide.PolicyFacts{PolicySHA: strings.Repeat("0", 64), ConstraintsOK: true}}); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("policy digest mismatch must hold unattested, got %+v", dec)
	}

	// Mixed model chain on reported protected task -> hold:unattested.
	reportedMixed := &TaskRecord{Name: "ml_rep", Purpose: "Run pytorch eval", Status: TaskStatusReported, ReportModelStable: false}
	if dec := eligibilityForTask(goodMem, reportedMixed); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("unstable reported protected chain must hold unattested, got %+v", dec)
	}
}

func TestEligibilityEmptyPoolAndUnavailableHold(t *testing.T) {
	work := modelguide.Work{Role: "implement", Tier: CostTierStandard, ReadOnly: false}
	if _, _, err := guidedCatalog(nil, work); !errors.Is(err, errNoGuideModel) || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnavailable) {
		t.Fatalf("empty catalog must fail closed with unavailable, got %v", err)
	}
	allDisabled := []lsclient.ModelInfo{{ModelEnum: "gpt-6-1-terra", Label: "ordinary", Disabled: true}}
	if _, _, err := guidedCatalog(allDisabled, work); !errors.Is(err, errNoGuideModel) || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnavailable) {
		t.Fatalf("all-disabled catalog must fail closed with unavailable, got %v", err)
	}

	goodMem := &MemberRecord{Name: "w1", Role: RoleWorker, ModelEnum: "gpt-6-1-terra", ModelFamily: "openai"}
	for _, tc := range []struct {
		name string
		cap  modelguide.CapacityFacts
	}{
		{"unhealthy", modelguide.CapacityFacts{Healthy: false, BudgetOK: true, Reserved: true}},
		{"budget_failed", modelguide.CapacityFacts{Healthy: true, BudgetOK: false, Reserved: true}},
		{"congested", modelguide.CapacityFacts{Healthy: true, BudgetOK: true, Congested: true, Reserved: true}},
		{"quota_ceiling", modelguide.CapacityFacts{Healthy: true, BudgetOK: true, OutsideQuotaCeiling: true, Reserved: true}},
		{"unreserved", modelguide.CapacityFacts{Healthy: true, BudgetOK: true, Reserved: false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cap := tc.cap
			if dec := eligibilityForTask(goodMem, &TaskRecord{Name: "t1", Purpose: "Implement handler"}, eligibilityOptions{Capacity: &cap}); dec.Allowed || dec.Code != modelguide.OutcomeHoldUnavailable {
				t.Fatalf("%s must hold unavailable, got %+v", tc.name, dec)
			}
		})
	}
}

func TestEligibilitySpawnEnrollmentKickoffAndRouteTraceGuards(t *testing.T) {
	h := newCascadeHarness(t)
	h.ls.setModels([]lsclient.ModelInfo{
		mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100),
		mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
	})
	f := h.initSwarm("conv-elig", "Eligibility", "Guard spawn enrollment kickoff route trace", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	mlTask := f.task("ml_patch", "Update pytorch training data", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"train/model.pt"}
		r.CostTier = CostTierStandard
	})

	// Pre-disclosure spawn guard: Anthropic pin on ML task rejected before resolution or enrollment.
	_, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "bad-anth", Role: RoleWorker,
		TaskName: mlTask.Name, Model: "opus-low", Brief: "Edit training job", StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("expected ML Anthropic spawn denial, got %v", err)
	}
	if f.state().Members["bad-anth"] != nil {
		t.Fatal("denied Anthropic member must not be enrolled")
	}
	h.ls.mu.Lock()
	resolvedOpus := strings.Contains(strings.Join(h.ls.resolveModelCalls, ","), "opus-low")
	h.ls.mu.Unlock()
	if resolvedOpus {
		t.Fatal("pre-disclosure ML Anthropic pin reached host model resolution")
	}

	// Explorer spawn without parent linkage rejected pre-disclosure even with model="auto".
	_, err = h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "bad-exp", Role: RoleWorker,
		Agent: "explorer", Model: "auto", Brief: "Survey codebase", StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("expected explorer missing_parent denial, got %v", err)
	}

	// Auto verifier on ML task must never choose Anthropic.
	mlVer := spawnParked(f, "ml-ver", RoleVerifier, "auto", func(r *SpawnMemberRequest) {
		r.Brief = "Review pytorch training data"
	})
	if mlVer.ModelFamily == "anthropic" {
		t.Fatalf("auto verifier on ML task picked Anthropic: %+v", mlVer)
	}

	// Parked kickoff prefix fails closed (zero disclosure) for an ineligible Anthropic member on ML work.
	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, mlVer.Name, func(m *MemberRecord) {
		m.ModelEnum = "claude-opus-4-6"
		m.ModelLabel = "Claude Opus 4.6"
		m.ModelFamily = "anthropic"
		m.ProviderFamily = "anthropic"
		m.Brief = "Review pytorch training data"
		m.StartParked = true
		m.KickoffDelivered = false
	})
	ls.mu.Unlock()
	if prefix := h.mgr.buildStartParkedKickoffPrefix(f.id, mlVer.Name); prefix != "" {
		t.Fatalf("expected empty kickoff prefix for ineligible Anthropic member, got %q", prefix)
	}
	// Even with a neutral brief, a parked Anthropic verifier assigned as witness on an active/reported ML task gets no kickoff disclosure.
	ls.mu.Lock()
	editMemberFixtureLocked(ls, mlVer.Name, func(m *MemberRecord) {
		m.Brief = "Review assigned task"
		m.StartParked = true
		m.KickoffDelivered = false
	})
	mutateTaskForTest(ls, mlTask.Name, func(tr *TaskRecord) {
		tr.Status = TaskStatusReported
		tr.RequiredWitnesses = []string{mlVer.Name}
	})
	ls.mu.Unlock()
	if prefix := h.mgr.buildStartParkedKickoffPrefix(f.id, mlVer.Name); prefix != "" {
		t.Fatalf("expected empty kickoff prefix for parked Anthropic witness assigned to ML task, got %q", prefix)
	}

	// Route trace blocks Anthropic on ML tasks and alias-only candidates on protected tasks.
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	reset := now.Add(6 * time.Hour).Format(time.RFC3339)
	catalog := []lsclient.ModelInfo{
		{Label: "Claude Opus 4.6", ModelEnum: "claude-opus-4-6", BucketID: "3p", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
		{Label: "GPT-6.3 Astra", ModelEnum: "gpt-6-3-astra", BucketID: "3p", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
	}
	w := modelGuideWork(RoleVerifier, CostTierStandard, true, mlTask.Name, mlTask.Purpose)
	elig, rej, _ := BuildRouteCandidatesAndBucketsWithEligibility(catalog, h.mgr.bucketCtrl, CongestionSnapshot{}, CascadeRequest{
		Role: RoleVerifier, QuotaClass: QuotaClassVerifier, CostTier: CostTierStandard, Now: now,
	}, &w, nil, mlTask, 0, false, 0, now)
	if len(elig) != 1 || elig[0].ModelEnum != "gpt-6-3-astra" {
		t.Fatalf("expected only gpt-6-3-astra eligible on ML review route trace, got elig=%+v rej=%+v", elig, rej)
	}
	if len(rej) != 1 || rej[0].ModelEnum != "claude-opus-4-6" || !strings.Contains(rej[0].RejectReason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("expected claude-opus-4-6 rejected with domain_exclusion, got %+v", rej)
	}
	aliasCatalog := []lsclient.ModelInfo{
		{Label: "", ModelEnum: "", BucketID: "3p", QuotaKnown: true, QuotaPct: 90, ResetTime: reset},
	}
	if aElig, aRej, _ := BuildRouteCandidatesAndBucketsWithEligibility(aliasCatalog, h.mgr.bucketCtrl, CongestionSnapshot{}, CascadeRequest{
		Role: RoleWorker, CostTier: CostTierStandard, Now: now,
	}, &w, &eligibilityOptions{RequireConcreteName: true}, mlTask, 0, false, 0, now); len(aElig) != 0 || len(aRej) != 1 || !strings.Contains(aRej[0].RejectReason, modelguide.OutcomeHoldUnattested) {
		t.Fatalf("expected empty-enum protected route candidate held unattested, got elig=%+v rej=%+v", aElig, aRej)
	}
	// Anthropic-only catalog with auto ML worker spawn must fail closed without enrollment.
	h.ls.setModels([]lsclient.ModelInfo{mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100)})
	if _, err := h.mgr.SpawnMember(h.ctx, SpawnMemberRequest{
		SwarmID: f.id, CallerConvID: f.coordConv, Name: "bad-auto", Role: RoleWorker,
		TaskName: mlTask.Name, Model: "auto", Brief: "Edit training job", StartParked: true,
	}); err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("expected Anthropic-only ML auto spawn denial, got %v", err)
	}
	if f.state().Members["bad-auto"] != nil {
		t.Fatal("denied auto ML member must not be enrolled")
	}
}

func TestEligibilityCompatWrappersColdChangedPinsSupersessionAndKilledValidator(t *testing.T) {
	h := newEligibilityTestHarness(t)
	f := h.initSwarm("conv-compat-fresh", "Compat Freshness", "Verify 2-arg compat wrappers never reuse stale cache", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	ls := f.live()
	w := f.spawn("w", RoleWorker, "gpt-6-1-terra", parked)
	v := f.spawn("v", RoleVerifier, "gpt-6-3-astra", parked)
	vAnthLive := f.spawn("v-anth-live", RoleVerifier, "claude-opus-4-6", parked)
	anthRaw := &MemberRecord{Name: "va-raw", Role: RoleVerifier, ModelEnum: "claude-opus-4-6", ModelFamily: "anthropic"}
	oaiRaw := &MemberRecord{Name: "vo-raw", Role: RoleVerifier, ModelEnum: "gpt-6-3-astra", ModelFamily: "openai"}
	expMem := cloneMember(w)
	expMem.Agent = "explorer"

	// 1. Cold two-arg reviewGuide on a plain docs task with an uncached ML dependency must fail closed.
	coldDoc := &TaskRecord{
		Name: "cold_doc", TaskID: "tid-cold-doc-1", Purpose: "Update README",
		OwnedPaths: []string{"docs/README.md"},
		PinnedDeps: []nex.TaskDependency{{Input: "in", TaskID: "tid-uncached-ml-cold", Outcome: nex.TaskAccepted}},
	}
	if adv := reviewGuide(anthRaw, coldDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("cold 2-arg reviewGuide(anthRaw) must hold unresolved_facts, got %+v", adv)
	}
	if adv := reviewGuide(oaiRaw, coldDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("cold 2-arg reviewGuide(oaiRaw) must hold unresolved_facts, got %+v", adv)
	}
	if adv := reviewGuide(vAnthLive, coldDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("cold 2-arg reviewGuide(vAnthLive) with unknown pin must hold unresolved_facts, got %+v", adv)
	}

	// Real ML upstream in swarm that was never cached in eligTaskByID.
	mlUp := f.task("ml_up_compat", "Train pytorch weights", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"weights/model.safetensors"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(mlUp.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(mlUp.Name, w.Name, v.Name, "weights ok")
	coldRealMLDoc := f.task("cold_real_ml_doc", "Polish docs", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/GUIDE.md"}
		r.DependsOn = []PendingTaskDep{{TaskName: mlUp.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	coldRealMLDoc = f.state().Tasks[coldRealMLDoc.Name]
	// Even if mlUp was cached during parked-verifier wakeup, coldRealMLDoc itself was never
	// locked-verified: Anthropic is denied domain_exclusion and non-Anthropic holds unattested.
	if adv := reviewGuide(anthRaw, coldRealMLDoc); adv.Allowed || (!strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) && !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts)) {
		t.Fatalf("cold 2-arg reviewGuide(anthRaw) on real ML pin must fail closed, got %+v", adv)
	}
	if adv := reviewGuide(oaiRaw, coldRealMLDoc); adv.Allowed {
		t.Fatalf("cold 2-arg reviewGuide(oaiRaw) on unverified real ML pin must not allow, got %+v", adv)
	}
	// Evict any cached snapshots for mlUp and coldRealMLDoc to simulate a truly cold/evicted pin.
	eligibilityCtxMu.Lock()
	delete(eligTaskByID, mlUp.TaskID)
	delete(eligTaskByProtocol, mlUp.ProtocolID)
	delete(eligTaskByID, coldRealMLDoc.TaskID)
	delete(eligTaskByProtocol, coldRealMLDoc.ProtocolID)
	eligibilityCtxMu.Unlock()
	// Detached reviewer without swarm linkage cannot resolve the cold/evicted pin -> hold:unresolved_facts.
	if adv := reviewGuide(anthRaw, coldRealMLDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("cold/evicted 2-arg reviewGuide(anthRaw) on real ML pin must hold unresolved_facts, got %+v", adv)
	}
	// Live enrolled Anthropic reviewer acquires a fresh locked snapshot via TryRLock -> deny:domain_exclusion.
	if adv := reviewGuide(vAnthLive, coldRealMLDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("cold 2-arg reviewGuide(vAnthLive) unlocked must deny domain_exclusion via fresh snapshot, got %+v", adv)
	}
	// When ls.mu is held (fresh locked snapshot unavailable), even vAnthLive falls back fail-closed to hold:unresolved_facts.
	ls.mu.Lock()
	lockedColdAdv := reviewGuide(vAnthLive, coldRealMLDoc)
	ls.mu.Unlock()
	if lockedColdAdv.Allowed || !strings.Contains(lockedColdAdv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("cold 2-arg reviewGuide(vAnthLive) while locked must hold unresolved_facts, got %+v", lockedColdAdv)
	}

	// 2. Changed pin on a previously cached plain docs task (without recapturing) must fail closed.
	upCode := f.task("up_code_compat", "Implement helper", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/helper.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(upCode.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(upCode.Name, w.Name, v.Name, "helper ok")
	upCode2 := f.task("up_code_compat_2", "Implement util", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/util.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(upCode2.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(upCode2.Name, w.Name, v.Name, "util ok")

	plainDoc := f.task("plain_doc_compat", "Update README", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/README.md"}
		r.DependsOn = []PendingTaskDep{{TaskName: upCode.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	plainDoc = f.state().Tasks[plainDoc.Name]
	// Cache plainDoc with its initial clean non-ML pin and confirm upCode2's cached non-ML scope exists.
	ls.mu.RLock()
	ls.eligibilityOptionsLocked(plainDoc)
	ls.eligibilityOptionsLocked(upCode2)
	ls.mu.RUnlock()

	changedUncached := cloneTask(plainDoc)
	changedUncached.PinnedDeps = []nex.TaskDependency{{Input: "in", TaskID: "tid-new-uncached-ml", Outcome: nex.TaskAccepted}}
	if adv := reviewGuide(anthRaw, changedUncached); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("changed uncached pin on 2-arg reviewGuide must hold unresolved_facts, got %+v", adv)
	}
	ls.mu.Lock()
	lockedChangedUncached := reviewGuide(anthRaw, changedUncached)
	ls.mu.Unlock()
	if lockedChangedUncached.Allowed || !strings.Contains(lockedChangedUncached.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("changed uncached pin on locked 2-arg reviewGuide must hold unresolved_facts, got %+v", lockedChangedUncached)
	}

	changedToRealML := cloneTask(plainDoc)
	changedToRealML.PinnedDeps = []nex.TaskDependency{{Input: "in", TaskID: mlUp.TaskID, Outcome: nex.TaskAccepted}}
	// Ensure mlUp is absent from eligTaskByID before testing locked fallback vs fresh snapshot.
	eligibilityCtxMu.Lock()
	delete(eligTaskByID, mlUp.TaskID)
	eligibilityCtxMu.Unlock()
	ls.mu.Lock()
	lockedChangedML := reviewGuide(anthRaw, changedToRealML)
	ls.mu.Unlock()
	if lockedChangedML.Allowed || !strings.Contains(lockedChangedML.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("changed pin to uncached ML dep while locked must hold unresolved_facts, got %+v", lockedChangedML)
	}
	if adv := reviewGuide(anthRaw, changedToRealML); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("changed pin to real ML dep unlocked must deny domain_exclusion, got %+v", adv)
	}

	// Even switching to another cached non-ML pin must hold unresolved_facts when only the cached fallback is available.
	changedToOtherCode := cloneTask(plainDoc)
	changedToOtherCode.PinnedDeps = []nex.TaskDependency{{Input: "in", TaskID: upCode2.TaskID, Outcome: nex.TaskAccepted}}
	ls.mu.Lock()
	lockedChangedCode := reviewGuide(oaiRaw, changedToOtherCode)
	ls.mu.Unlock()
	if lockedChangedCode.Allowed || !strings.Contains(lockedChangedCode.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("changed pin fingerprint to cached non-ML dep while locked must hold unresolved_facts, got %+v", lockedChangedCode)
	}

	// Also verify zero-pin -> new uncached ML pin transition fails closed.
	zeroPinDoc := f.task("zero_pin_doc", "Fix typo", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"docs/TYPO.md"}
	})
	ls.mu.RLock()
	ls.eligibilityOptionsLocked(zeroPinDoc)
	ls.mu.RUnlock()
	addedPinDoc := cloneTask(zeroPinDoc)
	addedPinDoc.PinnedDeps = []nex.TaskDependency{{Input: "in", TaskID: "tid-added-uncached-ml", Outcome: nex.TaskAccepted}}
	ls.mu.Lock()
	lockedAddedPin := reviewGuide(anthRaw, addedPinDoc)
	ls.mu.Unlock()
	if lockedAddedPin.Allowed || !strings.Contains(lockedAddedPin.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("adding uncached pin to previously zero-pin cached doc while locked must hold unresolved_facts, got %+v", lockedAddedPin)
	}
	if adv := reviewGuide(anthRaw, addedPinDoc); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("adding uncached pin to previously zero-pin cached doc unlocked must hold unresolved_facts, got %+v", adv)
	}

	// 3. Upstream supersession without a pin change and without recapturing must never reuse cached current=true.
	supUp := f.task("sup_up_compat", "Implement v1", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"pkg/v1.go"}
		r.Witnesses = []string{v.Name}
	})
	f.claim(supUp.Name, w.Name, func(r *ClaimTaskRequest) { r.Witness = v.Name })
	f.complete(supUp.Name, w.Name, v.Name, "v1")
	supDown := f.task("sup_down_compat", "Inspect v1", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Check"
		r.ReadOnly = true
		r.ReadPaths = []string{"pkg/v1.go"}
		r.Witnesses = []string{v.Name}
		r.DependsOn = []PendingTaskDep{{TaskName: supUp.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	supDown = f.state().Tasks[supDown.Name]
	ls.mu.RLock()
	beforeSup := ls.eligibilityForTaskLocked(expMem, supDown)
	ls.mu.RUnlock()
	if !beforeSup.Allowed {
		t.Fatalf("expected supDown allowed before supersession, got %+v", beforeSup)
	}
	ls.mu.Lock()
	mutateTaskForTest(ls, supUp.Name, func(tr *TaskRecord) { tr.SupersededBy = []string{"sup_up_compat_v2"} })
	lockedSupGuide := guideForTask(expMem, supDown)
	lockedSupRev := reviewGuide(v, supDown)
	ls.mu.Unlock()
	if lockedSupGuide.Allowed || !strings.Contains(lockedSupGuide.Reason, modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("2-arg guideForTask after supersession while locked must hold missing_parent, got %+v", lockedSupGuide)
	}
	if lockedSupRev.Allowed || !strings.Contains(lockedSupRev.Reason, modelguide.OutcomeHoldUnattested) {
		t.Fatalf("2-arg reviewGuide after supersession while locked must hold unattested, got %+v", lockedSupRev)
	}
	if adv := guideForTask(expMem, supDown); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("2-arg guideForTask after supersession without recapturing must hold missing_parent, got %+v", adv)
	}
	if adv := reviewGuide(v, supDown); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldUnattested) {
		t.Fatalf("2-arg reviewGuide after supersession without recapturing must hold unattested, got %+v", adv)
	}

	// 4. Killing a previously cached validator without recapturing must fail closed in 2-arg guideForTask.
	expDown := f.task("exp_down_compat", "Inspect helper", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Check invariants"
		r.ReadOnly = true
		r.ReadPaths = []string{"pkg/helper.go"}
		r.Witnesses = []string{v.Name}
		r.DependsOn = []PendingTaskDep{{TaskName: upCode.Name, Outcome: nex.TaskAccepted, Slot: "output"}}
	})
	expDown = f.state().Tasks[expDown.Name]
	ls.mu.RLock()
	beforeKillLocked := ls.eligibilityForTaskLocked(expMem, expDown)
	ls.mu.RUnlock()
	if !beforeKillLocked.Allowed {
		t.Fatalf("expected expDown allowed while validator is live, got %+v", beforeKillLocked)
	}
	if adv := guideForTask(expMem, expDown); !adv.Allowed {
		t.Fatalf("expected unlocked 2-arg guideForTask allowed while validator is live, got %+v", adv)
	}
	// Even before killing, cached fallback (ls.mu held) must never restore positive validator liveness or pin currency.
	ls.mu.Lock()
	lockedCachedOnly := guideForTask(expMem, expDown)
	ls.mu.Unlock()
	if lockedCachedOnly.Allowed || !strings.Contains(lockedCachedOnly.Reason, modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("2-arg guideForTask while locked must not restore cached live validator, got %+v", lockedCachedOnly)
	}
	if _, err := h.mgr.KillMember(h.ctx, f.id, f.coordConv, v.Name, false); err != nil {
		t.Fatalf("KillMember(v): %v", err)
	}
	if adv := guideForTask(expMem, expDown); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("2-arg guideForTask after killing cached validator without recapturing must hold missing_parent, got %+v", adv)
	}
	ls.mu.Lock()
	lockedAfterKill := guideForTask(expMem, expDown)
	ls.mu.Unlock()
	if lockedAfterKill.Allowed || !strings.Contains(lockedAfterKill.Reason, modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("2-arg guideForTask after killing cached validator while locked must hold missing_parent, got %+v", lockedAfterKill)
	}

	// 5. Same killed-validator check on a child-swarm explorer task without recapturing.
	parent := h.initSwarm("conv-compat-parent", "Parent", "Coordinate code", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	pw := parent.spawn("pw", RoleWorker, "gpt-6-1-terra", parked)
	pv := parent.spawn("pv", RoleVerifier, "gpt-6-3-astra", parked)
	parent.task("p_work", "Coordinate", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"internal/swarm/"}
		r.Witnesses = []string{pv.Name}
	})
	parent.claim("p_work", pw.Name, func(r *ClaimTaskRequest) { r.Witness = pv.Name })
	child := parent.sprout(pw.Name, "p_work", "Child", func(r *InitSwarmRequest) {
		r.GoalPurpose = "Explore swarm"
		r.AutoDispatch = boolPtr(false)
		r.PathEnvelope = []string{"internal/swarm/"}
		r.TTLSeconds = 3600
	})
	childLS := child.live()
	cv := child.spawn("cv-live", RoleVerifier, "gpt-6-3-astra", parked)
	cExp := child.spawn("c-exp", RoleWorker, "gpt-6-1-terra", parked)
	cExp.Agent = "explorer"
	cTask := child.task("c_survey", "Read architecture", func(r *CreateTaskRequest) {
		r.AcceptanceCriteria = "Summarize"
		r.ReadOnly = true
		r.ReadPaths = []string{"internal/swarm/"}
		r.Witnesses = []string{cv.Name}
	})
	h.mgr.eligibilityOptionsForSwarm(childLS, cExp, cTask)
	if adv := guideForTask(cExp, cTask); !adv.Allowed {
		t.Fatalf("expected child explorer 2-arg guideForTask allowed before killing validator, got %+v", adv)
	}
	if _, err := h.mgr.KillMember(h.ctx, child.id, child.coordConv, cv.Name, false); err != nil {
		t.Fatalf("KillMember(cv-live): %v", err)
	}
	if adv := guideForTask(cExp, cTask); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldMissingParent) {
		t.Fatalf("child explorer 2-arg guideForTask after killing validator without recapturing must hold missing_parent, got %+v", adv)
	}
}

func TestEligibilityChildParentStaleNoRecapture(t *testing.T) {
	assertHeldNoRecapture := func(t *testing.T, label string, ls *liveSwarm, mem *MemberRecord, task *TaskRecord, checkSnapshot bool) {
		t.Helper()
		if adv := guideForTask(mem, task); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeHoldMissingParent) {
			t.Fatalf("%s: direct guideForTask must hold missing_parent, got %+v", label, adv)
		}
		if dec := eligibilityForTask(mem, task); dec.Allowed || dec.Code != modelguide.OutcomeHoldMissingParent {
			t.Fatalf("%s: direct eligibilityForTask must hold missing_parent, got %+v", label, dec)
		}
		ls.mu.RLock()
		rGuide := ls.guideForTaskLocked(mem, task)
		rDec := ls.eligibilityForTaskLocked(mem, task)
		rOpt := ls.eligibilityOptionsForTaskLocked(mem, task)
		rOptTask := ls.eligibilityOptionsLocked(task)
		ls.mu.RUnlock()
		if rGuide.Allowed || !strings.Contains(rGuide.Reason, modelguide.OutcomeHoldMissingParent) {
			t.Fatalf("%s: RLock guideForTaskLocked must hold missing_parent, got %+v", label, rGuide)
		}
		if rDec.Allowed || rDec.Code != modelguide.OutcomeHoldMissingParent {
			t.Fatalf("%s: RLock eligibilityForTaskLocked must hold missing_parent, got %+v", label, rDec)
		}
		if checkSnapshot {
			for name, opt := range map[string]eligibilityOptions{"eligibilityOptionsForTaskLocked": rOpt, "eligibilityOptionsLocked": rOptTask} {
				if opt.ParentSnapshot == nil {
					t.Fatalf("%s: %s unexpectedly dropped ParentSnapshot", label, name)
				}
				if opt.ParentSnapshot.Accepted || opt.ParentSnapshot.Trusted || opt.ParentSnapshot.Current {
					t.Fatalf("%s: %s must strip positive parent flags, got accepted=%v trusted=%v current=%v",
						label, name, opt.ParentSnapshot.Accepted, opt.ParentSnapshot.Trusted, opt.ParentSnapshot.Current)
				}
			}
		}
		ls.mu.Lock()
		wGuide := ls.guideForTaskLocked(mem, task)
		wDec := ls.eligibilityForTaskLocked(mem, task)
		wCompat := guideForTask(mem, task)
		ls.mu.Unlock()
		if wGuide.Allowed || !strings.Contains(wGuide.Reason, modelguide.OutcomeHoldMissingParent) {
			t.Fatalf("%s: Lock guideForTaskLocked must hold missing_parent, got %+v", label, wGuide)
		}
		if wDec.Allowed || wDec.Code != modelguide.OutcomeHoldMissingParent {
			t.Fatalf("%s: Lock eligibilityForTaskLocked must hold missing_parent, got %+v", label, wDec)
		}
		if wCompat.Allowed || !strings.Contains(wCompat.Reason, modelguide.OutcomeHoldMissingParent) {
			t.Fatalf("%s: direct guideForTask while child Lock held must hold missing_parent, got %+v", label, wCompat)
		}
	}

	assertAllowed := func(t *testing.T, label string, ls *liveSwarm, mem *MemberRecord, task *TaskRecord) {
		t.Helper()
		if adv := guideForTask(mem, task); !adv.Allowed {
			t.Fatalf("%s: expected direct guideForTask allowed, got %+v", label, adv)
		}
		ls.mu.RLock()
		rGuide := ls.guideForTaskLocked(mem, task)
		rOpt := ls.eligibilityOptionsForTaskLocked(mem, task)
		ls.mu.RUnlock()
		if !rGuide.Allowed {
			t.Fatalf("%s: expected guideForTaskLocked allowed, got %+v", label, rGuide)
		}
		if rOpt.ParentSnapshot == nil || !rOpt.ParentSnapshot.Accepted || !rOpt.ParentSnapshot.Trusted || !rOpt.ParentSnapshot.Current {
			t.Fatalf("%s: expected live verified ParentSnapshot positive flags, got %+v", label, rOpt.ParentSnapshot)
		}
	}

	newPair := func(t *testing.T, suffix, parentPurpose string) (*testHarness, *liveSwarm, *liveSwarm, string, *MemberRecord, *MemberRecord, *TaskRecord) {
		t.Helper()
		h := newEligibilityTestHarness(t)
		parent := h.initSwarm("conv-stale-p-"+suffix, "Parent", "Coordinate code", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		pw := parent.spawn("pw", RoleWorker, "gpt-6-1-terra", parked)
		pv := parent.spawn("pv", RoleVerifier, "gpt-6-3-astra", parked)
		parent.task("p_work", parentPurpose, func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{pv.Name}
		})
		parent.claim("p_work", pw.Name, func(r *ClaimTaskRequest) { r.Witness = pv.Name })
		child := parent.sprout(pw.Name, "p_work", "Child", func(r *InitSwarmRequest) {
			r.GoalPurpose = "Explore swarm"
			r.AutoDispatch = boolPtr(false)
			r.PathEnvelope = []string{"internal/swarm/"}
			r.TTLSeconds = 3600
		})
		cv := child.spawn("cv-live", RoleVerifier, "gpt-6-3-astra", parked)
		cExp := child.spawn("c-exp", RoleWorker, "gpt-6-1-terra", parked)
		cExp.Agent = "explorer"
		cTask := child.task("c_survey", "Read architecture", func(r *CreateTaskRequest) {
			r.AcceptanceCriteria = "Summarize"
			r.ReadOnly = true
			r.ReadPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{cv.Name}
		})
		parentLS := parent.live()
		childLS := child.live()
		h.mgr.eligibilityOptionsForSwarm(childLS, cExp, cTask)
		assertAllowed(t, suffix+"/before", childLS, cExp, cTask)
		return h, parentLS, childLS, parent.id, cv, cExp, cTask
	}

	t.Run("parent_generation_bump_and_contended_locks", func(t *testing.T) {
		h, parentLS, childLS, _, _, cExp, cTask := newPair(t, "gen", "Coordinate")

		// While parentLS.mu is write-locked (no mutation yet), both direct and locked child
		// helpers must fail closed without blocking or poisoning the cached snapshot.
		parentLS.mu.Lock()
		assertHeldNoRecapture(t, "parent_mu_locked", childLS, cExp, cTask, true)
		parentLS.mu.Unlock()
		assertAllowed(t, "parent_mu_unlocked_unchanged", childLS, cExp, cTask)

		// Same non-blocking fail-closed behavior while Manager.mu is write-locked.
		h.mgr.mu.Lock()
		assertHeldNoRecapture(t, "mgr_mu_locked", childLS, cExp, cTask, true)
		h.mgr.mu.Unlock()
		assertAllowed(t, "mgr_mu_unlocked_unchanged", childLS, cExp, cTask)

		// Counterexample: keep cv-live alive, leave child grant unexpired, bump parent task
		// generation under its own lock, then call direct and locked helpers without recapture.
		parentLS.mu.Lock()
		origGen := parentLS.aggregate.Task("p_work").Generation
		mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.Generation = origGen + 1 })
		parentLS.mu.Unlock()
		assertHeldNoRecapture(t, "parent_gen_bumped", childLS, cExp, cTask, true)

		// Reverting generation without explicit refresh does not restore stripped positive trust.
		parentLS.mu.Lock()
		mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.Generation = origGen })
		parentLS.mu.Unlock()
		assertHeldNoRecapture(t, "parent_gen_reverted_no_refresh", childLS, cExp, cTask, true)

		// Explicit refresh restores trust once parent is valid again.
		h.mgr.eligibilityOptionsForSwarm(childLS, cExp, cTask)
		assertAllowed(t, "parent_gen_refreshed", childLS, cExp, cTask)
	})

	mutations := []struct {
		name   string
		mutate func(h *testHarness, parentLS *liveSwarm, parentID string)
	}{
		{
			name: "parent_lease_generation_mismatch",
			mutate: func(_ *testHarness, parentLS *liveSwarm, _ string) {
				parentLS.mu.Lock()
				mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.Lease.Generation++ })
				parentLS.mu.Unlock()
			},
		},
		{
			name: "parent_lease_cleared",
			mutate: func(_ *testHarness, parentLS *liveSwarm, _ string) {
				parentLS.mu.Lock()
				mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.Lease = nil })
				parentLS.mu.Unlock()
			},
		},
		{
			name: "parent_task_rejected",
			mutate: func(_ *testHarness, parentLS *liveSwarm, _ string) {
				parentLS.mu.Lock()
				mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.Status = TaskStatusRejected })
				parentLS.mu.Unlock()
			},
		},
		{
			name: "parent_child_detached",
			mutate: func(_ *testHarness, parentLS *liveSwarm, _ string) {
				parentLS.mu.Lock()
				mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.ChildSwarmIDs = nil })
				parentLS.mu.Unlock()
			},
		},
		{
			name: "parent_task_superseded",
			mutate: func(_ *testHarness, parentLS *liveSwarm, _ string) {
				parentLS.mu.Lock()
				mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.SupersededBy = []string{"p_work_v2"} })
				parentLS.mu.Unlock()
			},
		},
		{
			name: "parent_swarm_inactive",
			mutate: func(_ *testHarness, parentLS *liveSwarm, _ string) {
				parentLS.active.Store(false)
			},
		},
		{
			name: "parent_swarm_unregistered",
			mutate: func(h *testHarness, _ *liveSwarm, parentID string) {
				h.mgr.mu.Lock()
				delete(h.mgr.swarms, parentID)
				h.mgr.mu.Unlock()
			},
		},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			h, parentLS, childLS, parentID, _, cExp, cTask := newPair(t, tc.name, "Coordinate")
			tc.mutate(h, parentLS, parentID)
			assertHeldNoRecapture(t, tc.name, childLS, cExp, cTask, true)
		})
	}

	t.Run("custom_clock_expiry_no_recapture", func(t *testing.T) {
		now := time.Now().UTC()
		h, _, childLS, _, _, cExp, cTask := newPair(t, "clock", "Coordinate")
		clk := func() time.Time { return now }
		h.mgr.lineageClockAtomic.Store(&clk)
		h.mgr.eligibilityOptionsForSwarm(childLS, cExp, cTask)
		assertAllowed(t, "clock_before_expiry", childLS, cExp, cTask)
		later := func() time.Time { return now.Add(2 * time.Hour) }
		h.mgr.lineageClockAtomic.Store(&later)
		assertHeldNoRecapture(t, "clock_after_expiry", childLS, cExp, cTask, true)
	})

	t.Run("grandchild_root_generation_bump_and_contended_root", func(t *testing.T) {
		h := newEligibilityTestHarness(t)
		root := h.initSwarm("conv-stale-root", "Root", "Coordinate code", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		rw := root.spawn("rw", RoleWorker, "gpt-6-1-terra", parked)
		rv := root.spawn("rv", RoleVerifier, "gpt-6-3-astra", parked)
		root.task("r_work", "Coordinate", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{rv.Name}
		})
		root.claim("r_work", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rv.Name })

		mid := root.sprout(rw.Name, "r_work", "Mid", func(r *InitSwarmRequest) {
			r.GoalPurpose = "Sub-coordinate"
			r.AutoDispatch = boolPtr(false)
			r.PathEnvelope = []string{"internal/swarm/"}
			r.TTLSeconds = 3600
		})
		mw := mid.spawn("mw", RoleWorker, "gpt-6-1-terra", parked)
		mv := mid.spawn("mv", RoleVerifier, "gpt-6-3-astra", parked)
		mid.task("m_work", "Sub-coordinate", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{mv.Name}
		})
		mid.claim("m_work", mw.Name, func(r *ClaimTaskRequest) { r.Witness = mv.Name })

		gc := mid.sprout(mw.Name, "m_work", "Grandchild", func(r *InitSwarmRequest) {
			r.GoalPurpose = "Explore"
			r.AutoDispatch = boolPtr(false)
			r.PathEnvelope = []string{"internal/swarm/"}
			r.TTLSeconds = 3600
		})
		gv := gc.spawn("gv-live", RoleVerifier, "gpt-6-3-astra", parked)
		gExp := gc.spawn("g-exp", RoleWorker, "gpt-6-1-terra", parked)
		gExp.Agent = "explorer"
		gTask := gc.task("g_survey", "Read notes", func(r *CreateTaskRequest) {
			r.AcceptanceCriteria = "Summarize"
			r.ReadOnly = true
			r.ReadPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{gv.Name}
		})
		rootLS := root.live()
		gcLS := gc.live()
		h.mgr.eligibilityOptionsForSwarm(gcLS, gExp, gTask)
		assertAllowed(t, "gc_before", gcLS, gExp, gTask)

		rootLS.mu.Lock()
		assertHeldNoRecapture(t, "gc_root_locked", gcLS, gExp, gTask, true)
		rootLS.mu.Unlock()
		assertAllowed(t, "gc_root_unlocked", gcLS, gExp, gTask)

		// Bump root task generation while leaving mid completely untouched.
		rootLS.mu.Lock()
		mutateTaskForTest(rootLS, "r_work", func(tr *TaskRecord) { tr.Generation++ })
		rootLS.mu.Unlock()
		assertHeldNoRecapture(t, "gc_root_gen_bumped", gcLS, gExp, gTask, true)
	})

	t.Run("ml_scope_preserved_when_parent_trust_stripped", func(t *testing.T) {
		h, parentLS, childLS, _, _, cExp, cTask := newPair(t, "ml", "Train pytorch model")
		_ = h
		parentLS.mu.Lock()
		mutateTaskForTest(parentLS, "p_work", func(tr *TaskRecord) { tr.Generation++ })
		parentLS.mu.Unlock()
		assertHeldNoRecapture(t, "ml_child_explorer_bumped", childLS, cExp, cTask, true)

		anthRaw := &MemberRecord{Name: "va", Role: RoleVerifier, ModelEnum: "claude-opus-4-6", ModelFamily: "anthropic"}
		if adv := reviewGuide(anthRaw, cTask); adv.Allowed || !strings.Contains(adv.Reason, modelguide.OutcomeDenyDomainExclusion) {
			t.Fatalf("direct reviewGuide must retain inherited ML domain_exclusion after parent trust strip, got %+v", adv)
		}
		childLS.mu.RLock()
		rRev := childLS.reviewGuideLocked(anthRaw, cTask)
		childLS.mu.RUnlock()
		if rRev.Allowed || !strings.Contains(rRev.Reason, modelguide.OutcomeDenyDomainExclusion) {
			t.Fatalf("locked reviewGuideLocked must retain inherited ML domain_exclusion after parent trust strip, got %+v", rRev)
		}
	})
}

type eligBoardHookStore struct {
	SwarmStateStore
	onAppend func(BoardEntry)
}

func (s *eligBoardHookStore) AppendBoard(entry BoardEntry) error {
	if err := s.SwarmStateStore.AppendBoard(entry); err != nil {
		return err
	}
	if s.onAppend != nil {
		s.onAppend(entry)
	}
	return nil
}

type eligHookLS struct {
	*testFakeLS
	onResolve    func(string) (lsclient.ResolvedModel, bool, error)
	onTokenUsage func(string)
}

func (f *eligHookLS) ResolveModel(ctx context.Context, q string) (lsclient.ResolvedModel, error) {
	if f.onResolve != nil {
		if rm, ok, err := f.onResolve(q); ok || err != nil {
			return rm, err
		}
	}
	return f.testFakeLS.ResolveModel(ctx, q)
}

func (f *eligHookLS) GetCascadeTokenUsage(ctx context.Context, cid string) (*lsclient.TokenUsage, error) {
	if f.onTokenUsage != nil {
		f.onTokenUsage(cid)
	}
	return f.testFakeLS.GetCascadeTokenUsage(ctx, cid)
}

func TestEligibilityPreDisclosureDeferredComlinkAndResolvedWorker(t *testing.T) {
	ctx := context.Background()
	codexModels := []lsclient.ModelInfo{
		mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
		mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
	}
	peers := []FederationPeerInfo{{
		PeerNumber:     "peer-agy-1",
		Online:         true,
		HostKinds:      []string{harness.HostAntigravity},
		Models:         []string{"flash-next", "gpt-6-3-astra"},
		FamilyQuotaPct: map[string]int{"google": 90, "openai": 90},
	}}
	mgr, _, fed, swID := newCrossHostEnv(t, harness.HostCodex, codexModels, peers)
	coord := "conv-coord-" + harness.HostCodex
	fed.selectFn = func(RemoteHostProfileRequest) RemoteHostProfileSelection {
		return RemoteHostProfileSelection{Local: false, Peer: "peer-agy-1", Reason: "matched_agy"}
	}
	mlTask, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: swID, CallerConvID: coord, Name: "ml_deferred",
		Purpose: "Train pytorch model checkpoint", OwnedPaths: []string{"train/model.pt"},
		CostTier: CostTierStandard,
	})
	noErr(t, err, "CreateTask")

	// 1. Alias-only deferred Comlink request on protected ML task with peer present
	// must be rejected BEFORE RegisterRemoteMember (zero fake registrations).
	_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: swID, CallerConvID: coord, Name: "w-alias-deferred",
		Role: RoleWorker, TaskName: mlTask.Name, Model: "flash-next",
		Transport: TransportComlink, Brief: "Edit training loop", StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnattested) {
		t.Fatalf("expected hold:unattested for alias-only deferred Comlink protected spawn, got %v", err)
	}
	fed.mu.Lock()
	regCount := len(fed.registeredMembers)
	fed.mu.Unlock()
	if regCount != 0 {
		t.Fatalf("expected 0 RegisterRemoteMember calls for alias-only deferred protected spawn, got %d", regCount)
	}

	// 2. Direct preCheckDisclosure + same-host resolved Comlink spawn with mismatched
	// requested vs resolved identity, plus ordinary resolved protected worker rejection
	// (neither may call RegisterRemoteMember).
	baseLS := newTestFakeLS()
	// Use an empty non-nil slice so testFakeLS.GetModels returns no default models
	// and SpawnMember resolves via m.ls.ResolveModel (hitting preCheckDisclosure).
	baseLS.setModels([]lsclient.ModelInfo{})
	hls := &eligHookLS{
		testFakeLS: baseLS,
		onResolve: func(q string) (lsclient.ResolvedModel, bool, error) {
			if q == "gpt-6-1-terra" {
				return lsclient.ResolvedModel{Enum: "gpt-6-3-astra", Label: "GPT-6.3 Astra"}, true, nil
			}
			if q == "review-specialist" {
				return lsclient.ResolvedModel{Enum: "review-specialist", Label: "Review Specialist"}, true, nil
			}
			return lsclient.ResolvedModel{}, false, nil
		},
	}
	dir := t.TempDir()
	mgr2, err := NewManager(hls, dir, dir, nil)
	noErr(t, err, "NewManager")
	t.Cleanup(mgr2.Close)
	fed2 := &crossHostFakeFed{
		peers: []FederationPeerInfo{{PeerNumber: "peer-local-1", Online: true}},
		selectFn: func(RemoteHostProfileRequest) RemoteHostProfileSelection {
			return RemoteHostProfileSelection{Local: false, Peer: "peer-local-1", Reason: "forced"}
		},
	}
	mgr2.SetFederationDispatcher(fed2)
	snap2, err := mgr2.InitSwarm(ctx, InitSwarmRequest{
		Title: "Protected PreCheck", GoalPurpose: "Train pytorch model",
		CoordinatorConvID: "conv-coord-2", AutoDispatch: boolPtr(false),
	})
	noErr(t, err, "InitSwarm")
	t2, err := mgr2.CreateTask(CreateTaskRequest{
		SwarmID: snap2.SwarmID, CallerConvID: "conv-coord-2", Name: "ml_ord",
		Purpose: "Update pytorch optimizer", OwnedPaths: []string{"train/opt.go"},
		CostTier: CostTierStandard,
	})
	noErr(t, err, "CreateTask")

	// Mismatched requested ("gpt-6-1-terra") vs resolved ("gpt-6-3-astra").
	_, err = mgr2.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap2.SwarmID, CallerConvID: "conv-coord-2", Name: "w-mismatch",
		Role: RoleWorker, TaskName: t2.Name, Model: "gpt-6-1-terra",
		Transport: TransportComlink, ComlinkPeer: "peer-local-1",
		Brief: "Edit optimizer", StartParked: true,
	})
	if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnattested) {
		t.Fatalf("expected hold:unattested for mismatched protected Comlink spawn, got %v", err)
	}
	// Ordinary resolved protected worker (non-explorer, non-design, non-Anthropic)
	// must NOT be skipped in preCheckDisclosure: both policy-denied ("review-specialist"
	// on write work) and mismatched/alias-only resolved candidates must fail before
	// RegisterRemoteMember or StartCascade.
	ls2, gErr := mgr2.getLive(snap2.SwarmID)
	noErr(t, gErr, "getLive")
	ls2.mu.RLock()
	sg := ls2.spawnModelGuideLocked(SpawnMemberRequest{
		SwarmID: snap2.SwarmID, Role: RoleWorker, TaskName: t2.Name,
		Model: "review-specialist", Brief: "Edit optimizer",
	}, RoleWorker, QuotaClassWorker, "", CostTierComplex, false, 0)
	ls2.mu.RUnlock()
	deniedCand := &MemberRecord{
		Name: "w-ord-prot", Role: RoleWorker, Transport: TransportComlink,
		ComlinkPeer: "peer-local-1", ProviderFamily: "openai",
		ModelRequested: "review-specialist", ModelEnum: "review-specialist", ModelLabel: "Review Specialist",
	}
	if pErr := sg.preCheckDisclosure(deniedCand, QuotaClassWorker, TransportComlink, "openai", "review-specialist", "review-specialist", "Review Specialist", "peer-local-1", false, false); pErr == nil {
		t.Fatal("expected ordinary resolved protected worker with denied guide rejected by preCheckDisclosure")
	}
	mismatchCand := &MemberRecord{
		Name: "w-ord-mis", Role: RoleWorker, Transport: TransportComlink,
		ComlinkPeer: "peer-local-1", ProviderFamily: "openai",
		ModelRequested: "gpt-6-1-terra", ModelEnum: "gpt-6-3-astra", ModelLabel: "GPT-6.3 Astra",
	}
	if pErr := sg.preCheckDisclosure(mismatchCand, QuotaClassWorker, TransportComlink, "openai", "gpt-6-1-terra", "gpt-6-3-astra", "GPT-6.3 Astra", "peer-local-1", false, false); pErr == nil || !strings.Contains(pErr.Error(), modelguide.OutcomeHoldUnattested) {
		t.Fatalf("expected hold:unattested for mismatched ordinary resolved protected worker, got %v", pErr)
	}
	_, err = mgr2.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: snap2.SwarmID, CallerConvID: "conv-coord-2", Name: "w-ord-rev",
		Role: RoleWorker, TaskName: t2.Name, Model: "review-specialist",
		Transport: TransportComlink, ComlinkPeer: "peer-local-1",
		Brief: "Edit optimizer", StartParked: true,
	})
	if err == nil {
		t.Fatal("expected ordinary resolved protected Comlink worker with denied guide rejected")
	}
	fed2.mu.Lock()
	reg2 := len(fed2.registeredMembers)
	fed2.mu.Unlock()
	if reg2 != 0 {
		t.Fatalf("expected 0 RegisterRemoteMember calls for mismatched/ordinary-ineligible protected spawns, got %d", reg2)
	}
	// Local ordinary resolved protected worker must also fail before StartCascade.
	baseLS.mu.Lock()
	startedBefore := len(baseLS.started)
	baseLS.mu.Unlock()
	for _, tc := range []struct {
		name  string
		model string
		want  string
	}{
		{"w-local-mis", "gpt-6-1-terra", modelguide.OutcomeHoldUnattested},
		{"w-local-rev", "review-specialist", modelguide.OutcomeDenyExistingPolicy},
	} {
		_, err = mgr2.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap2.SwarmID, CallerConvID: "conv-coord-2", Name: tc.name,
			Role: RoleWorker, TaskName: t2.Name, Model: tc.model,
			Transport: TransportLocal, Brief: "Edit optimizer", StartParked: true,
		})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("local protected worker %s (%s): expected %s, got %v", tc.name, tc.model, tc.want, err)
		}
	}
	baseLS.mu.Lock()
	startedAfter := len(baseLS.started)
	baseLS.mu.Unlock()
	if startedAfter != startedBefore {
		t.Fatalf("expected 0 new StartCascade calls on rejected local protected workers, got %d", startedAfter-startedBefore)
	}

	// 3. nil member with RequireConcreteName and non-auto requestedModel must not
	// bypass missing enum/label check or mismatch check on protected work, while
	// matching concrete (enum, label, requested) still allows.
	work := modelGuideWork(RoleWorker, CostTierStandard, false, mlTask.Name, mlTask.Purpose)
	for _, names := range [][]string{
		{"flash-next"},
		{"", "", "flash-next"},
		{"gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-1-terra"},
	} {
		dec := evaluateEligibilityDecision(work, nil, mlTask, eligibilityOptions{RequireConcreteName: true}, names...)
		if dec.Allowed || dec.Code != modelguide.OutcomeHoldUnattested {
			t.Fatalf("nil mem RequireConcreteName names=%v must hold unattested, got %+v", names, dec)
		}
	}
	if dec := evaluateEligibilityDecision(work, nil, mlTask, eligibilityOptions{RequireConcreteName: true}, "gpt-6-3-astra", "GPT-6.3 Astra", "gpt-6-3-astra"); !dec.Allowed {
		t.Fatalf("nil mem RequireConcreteName with matching concrete identity must allow, got %+v", dec)
	}
}

func TestEligibilityPostClaimOffLockRecheckAndKickoffCleanup(t *testing.T) {
	ctx := context.Background()

	t.Run("offlock_prepare_claim_recheck_and_cleanup", func(t *testing.T) {
		t.Setenv("NECTERE_COGITAMUS_TAPER", "1")
		baseLS := newTestFakeLS()
		baseLS.setModels([]lsclient.ModelInfo{
			mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
			mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
			mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100),
		})
		var hookFired atomic.Bool
		var targetLS atomic.Pointer[liveSwarm]
		hls := &eligHookLS{
			testFakeLS: baseLS,
			onTokenUsage: func(string) {
				if ls := targetLS.Load(); ls != nil && hookFired.CompareAndSwap(false, true) {
					ls.mu.Lock()
					editMemberFixtureLocked(ls, "w-race", func(m *MemberRecord) {
						m.ModelEnum = "claude-opus-4-6"
						m.ModelLabel = "Claude Opus 4.6"
						m.ModelFamily = "anthropic"
						m.ProviderFamily = "anthropic"
					})
					ls.mu.Unlock()
				}
			},
		}
		dir := t.TempDir()
		mgr, err := NewManager(hls, dir, dir, nil)
		noErr(t, err, "NewManager")
		t.Cleanup(mgr.Close)
		mgr.SetJevRunner(newTestDecisionRunner(t, nil, nil))
		mgr.SetDynamicModelPolicy(testTaperPolicy(func(p *DynamicModelPolicy) {
			p.Mode = TaperModeActive
			p.StartRoutingEnabled = false
		}))
		snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
			Title: "Offlock Recheck", GoalPurpose: "Train pytorch model",
			CoordinatorConvID: "conv-coord-offlock", AutoDispatch: boolPtr(false),
		})
		noErr(t, err, "InitSwarm")
		ls, err := mgr.getLive(snap.SwarmID)
		noErr(t, err, "getLive")
		targetLS.Store(ls)
		if mgr.usageTracker == nil {
			t.Fatal("expected usageTracker initialized on Manager")
		}
		_, err = mgr.CreateTask(CreateTaskRequest{
			SwarmID: snap.SwarmID, CallerConvID: "conv-coord-offlock", Name: "t_ml",
			Purpose: "Update pytorch loss", OwnedPaths: []string{"train/loss.go"},
			CostTier: CostTierStandard,
		})
		noErr(t, err, "CreateTask")

		_, err = mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: snap.SwarmID, CallerConvID: "conv-coord-offlock", Name: "w-race",
			Role: RoleWorker, TaskName: "t_ml", Model: "auto",
			Brief: "Work on loss", StartParked: false,
		})
		if !hookFired.Load() {
			t.Fatal("expected prepareClaimTask off-lock GetCascadeTokenUsage hook to fire")
		}
		if err == nil || !strings.Contains(err.Error(), modelguide.OutcomeDenyDomainExclusion) {
			t.Fatalf("expected deny:domain_exclusion on off-lock mutation before claim, got %v", err)
		}
		ls.mu.RLock()
		mem := ls.aggregate.Member("w-race")
		tr := ls.aggregate.Task("t_ml")
		ls.mu.RUnlock()
		if mem != nil && mem.State != MemberStateKilled {
			t.Fatalf("expected zombie member killed after off-lock denial, got state=%s", mem.State)
		}
		if tr == nil || tr.Status != TaskStatusUnclaimed || tr.Assignee != "" {
			t.Fatalf("expected task unclaimed after off-lock denial, got %+v", tr)
		}
		if mem != nil {
			baseLS.mu.Lock()
			cancelled := slices.Contains(baseLS.cancelled, mem.ConversationID)
			baseLS.mu.Unlock()
			sent := len(baseLS.sentFor(mem.ConversationID))
			if !cancelled {
				t.Fatalf("expected cascade %q cancelled on off-lock denial", mem.ConversationID)
			}
			if sent != 0 {
				t.Fatalf("expected 0 Continue messages sent after off-lock denial, got %d", sent)
			}
		}
	})

	t.Run("kickoff_post_taper_names_and_kill_cleanup", func(t *testing.T) {
		// Verify post-claim kickoff uses kickMem's post-taper fields (and cleared
		// ModelRequested when cascaded) and calls generation-safe killMemberEnrollment
		// when !kickDec.Allowed so no zombie member, lease, slot, conv membership, or
		// cascade leaks.
		h := newCascadeHarness(t, withStoppedPromptSupervisor(), withStoppedWaker())
		h.ls.setModels([]lsclient.ModelInfo{
			mkInfo("GPT-6.1 Terra", "gpt-6-1-terra", 100),
			mkInfo("GPT-6.3 Astra", "gpt-6-3-astra", 100),
			mkInfo("Claude Opus 4.6", "claude-opus-4-6", 100),
		})
		sw := h.initSwarm("conv-kick-root", "Kickoff Cleanup", "Train pytorch model", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		sw.task("t_kick", "Update pytorch loss", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"train/loss.go"}
			r.CostTier = CostTierStandard
		})
		ls := sw.live()
		ls.mu.Lock()
		beforeGen := ls.aggregate.Task("t_kick").Generation
		origStore := ls.ensureStateStoreLocked()
		var hookFired atomic.Bool
		ls.stateStore = &eligBoardHookStore{
			SwarmStateStore: origStore,
			onAppend: func(entry BoardEntry) {
				// Runs synchronously under ls.mu right after CommitClaim inside claimTaskLocked,
				// simulating a post-claim taper/switch onto a disallowed model before kickoff.
				if entry.Action == "task_claimed" && entry.TaskName == "t_kick" && hookFired.CompareAndSwap(false, true) {
					editMemberFixtureLocked(ls, "w-kick-deny", func(m *MemberRecord) {
						m.ModelEnum = "claude-opus-4-6"
						m.ModelLabel = "Claude Opus 4.6"
						m.ModelRequested = "claude-opus-4-6"
						m.ModelFamily = "anthropic"
						m.ProviderFamily = "anthropic"
					})
					ls.stateStore = origStore
				}
			},
		}
		ls.mu.Unlock()
		var beforeMembers int
		if ls.treeTracker != nil {
			beforeMembers = ls.treeTracker.UniqueMemberCount()
		}

		_, sErr := h.mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID: sw.id, CallerConvID: sw.coordConv, Name: "w-kick-deny",
			Role: RoleWorker, TaskName: "t_kick", Model: "gpt-6-1-terra",
			Brief: "Work on loss", StartParked: false,
		})
		if !hookFired.Load() {
			t.Fatal("expected post-claim task_claimed hook to fire")
		}
		if sErr == nil || !strings.Contains(sErr.Error(), modelguide.OutcomeDenyDomainExclusion) {
			t.Fatalf("expected deny:domain_exclusion on kickoff after post-claim model change, got %v", sErr)
		}
		ls.mu.RLock()
		km := ls.aggregate.Member("w-kick-deny")
		kt := ls.aggregate.Task("t_kick")
		ls.mu.RUnlock()
		if kt == nil || kt.Generation <= beforeGen {
			t.Fatalf("expected t_kick claimed before kickoff denial (beforeGen=%d, got=%+v)", beforeGen, kt)
		}
		if km == nil || km.State != MemberStateKilled {
			t.Fatalf("expected member killed on !kickDec.Allowed, got %+v", km)
		}
		// killMemberEnrollment mirrors the exec-init failure path in member_enrollment.go:
		// it marks the member killed (releasing the enrollment lease), cancels the cascade,
		// removes active conv membership, and detaches the treeTracker member slot; a
		// committed Nexum v3 TaskLease stays active (attributed to the killed assignee,
		// which can neither receive kickoff nor report) until coordinator settlement.
		if kt.Status != TaskStatusActive || kt.Assignee != "w-kick-deny" {
			t.Fatalf("expected committed TaskLease preserved for settlement after killMemberEnrollment, got status=%s assignee=%q", kt.Status, kt.Assignee)
		}
		h.ls.mu.Lock()
		cancelled := slices.Contains(h.ls.cancelled, km.ConversationID)
		h.ls.mu.Unlock()
		sent := len(h.ls.sentFor(km.ConversationID))
		if !cancelled {
			t.Fatalf("expected cascade %q cancelled on !kickDec.Allowed", km.ConversationID)
		}
		if sent != 0 {
			t.Fatalf("expected 0 Continue messages on !kickDec.Allowed, got %d", sent)
		}
		if cnt := h.mgr.activeMembershipCount(km.ConversationID); cnt != 0 {
			t.Fatalf("expected 0 active conv memberships for %q after kickoff denial, got %d", km.ConversationID, cnt)
		}
		if ls.treeTracker != nil {
			if afterMembers := ls.treeTracker.UniqueMemberCount(); afterMembers != beforeMembers {
				t.Fatalf("expected treeTracker member slot count restored to %d after kickoff denial, got %d", beforeMembers, afterMembers)
			}
			if pending := ls.treeTracker.PendingSlotCount(); pending != 0 {
				t.Fatalf("expected 0 pending member slots after kickoff denial, got %d", pending)
			}
		}

		// Also verify evaluateEligibilityDecision with cleared post-cascade kickMem.ModelRequested
		// allows a valid post-taper model when stale label/requestedModel are NOT passed, whereas
		// passing a stale pre-taper label or requestedModel is rejected.
		mlTask := &TaskRecord{Name: "ml_k", Purpose: "Train pytorch model", CostTier: CostTierStandard}
		work := modelGuideWork(RoleWorker, CostTierStandard, false, mlTask.Name, mlTask.Purpose)
		postTaper := &MemberRecord{
			Name: "w-taper", Role: RoleWorker,
			ModelEnum: "gpt-6-3-astra", ModelLabel: "GPT-6.3 Astra", ModelRequested: "",
		}
		if dec := evaluateEligibilityDecision(work, postTaper, mlTask, eligibilityOptions{}, postTaper.ModelEnum, postTaper.ModelLabel, postTaper.ModelRequested); !dec.Allowed {
			t.Fatalf("expected post-taper kickMem with cleared ModelRequested allowed, got %+v", dec)
		}
		if dec := evaluateEligibilityDecision(work, postTaper, mlTask, eligibilityOptions{RequireConcreteName: true}, postTaper.ModelEnum, "Claude Opus 4.6", postTaper.ModelRequested); dec.Allowed {
			t.Fatalf("expected stale pre-taper modelLabel rejected when passed, got %+v", dec)
		}
		if dec := evaluateEligibilityDecision(work, postTaper, mlTask, eligibilityOptions{RequireConcreteName: true}, postTaper.ModelEnum, postTaper.ModelLabel, "claude-opus-4-6"); dec.Allowed {
			t.Fatalf("expected stale pre-taper requestedModel rejected when passed, got %+v", dec)
		}
	})
}

func TestEligibilityCacheEvictionFailClosed(t *testing.T) {
	// Snapshot and restore global eligibility cache maps around synthetic eviction tests.
	eligibilityCtxMu.Lock()
	origSwarmByID := make(map[string]*eligibilitySwarmSnapshot, len(eligSwarmByID))
	for k, v := range eligSwarmByID {
		origSwarmByID[k] = v
	}
	origSwarmByGoal := make(map[string]*eligibilitySwarmSnapshot, len(eligSwarmByGoal))
	for k, v := range eligSwarmByGoal {
		origSwarmByGoal[k] = v
	}
	origParentBySwarm := make(map[string]*eligibilityParentSnapshot, len(eligParentBySwarm))
	for k, v := range eligParentBySwarm {
		origParentBySwarm[k] = v
	}
	origParentByGoal := make(map[string]*eligibilityParentSnapshot, len(eligParentByGoal))
	for k, v := range eligParentByGoal {
		origParentByGoal[k] = v
	}
	origChildren := make(map[string]map[string]struct{}, len(eligChildrenByPar))
	for k, v := range eligChildrenByPar {
		cp := make(map[string]struct{}, len(v))
		for ck := range v {
			cp[ck] = struct{}{}
		}
		origChildren[k] = cp
	}
	origMembers := make(map[string]eligibilityMemberRef, len(eligMemberByPub))
	for k, v := range eligMemberByPub {
		origMembers[k] = v
	}
	origEvictedParents := make(map[string]struct{}, len(eligEvictedChildParents))
	for k := range eligEvictedChildParents {
		origEvictedParents[k] = struct{}{}
	}
	origEvictedAny := eligChildEvictedAny
	eligibilityCtxMu.Unlock()
	t.Cleanup(func() {
		eligibilityCtxMu.Lock()
		eligSwarmByID = origSwarmByID
		eligSwarmByGoal = origSwarmByGoal
		eligParentBySwarm = origParentBySwarm
		eligParentByGoal = origParentByGoal
		eligChildrenByPar = origChildren
		eligMemberByPub = origMembers
		eligEvictedChildParents = origEvictedParents
		eligChildEvictedAny = origEvictedAny
		eligibilityCtxMu.Unlock()
	})

	neutralTask := &TaskRecord{Name: "neutral", Purpose: "Format docs", CostTier: CostTierStandard}
	anthMem := func(pub string, inherited bool) *MemberRecord {
		return &MemberRecord{
			Name: "va", Role: RoleVerifier, PublicID: pub, Inherited: inherited,
			ModelEnum: "claude-opus-4-6", ModelLabel: "Claude Opus 4.6", ModelFamily: "anthropic",
		}
	}

	// 1. Missing eligSwarmByID[homeID] and missing eligParentBySwarm[homeID] -> MLUnknown fail-closed.
	eligibilityCtxMu.Lock()
	delete(eligSwarmByID, "swm-evict-home-1")
	delete(eligParentBySwarm, "swm-evict-home-1")
	eligMemberByPub["pub-evict-1"] = eligibilityMemberRef{Seq: nextEligibilitySeq(), SwarmID: "swm-evict-home-1"}
	eligibilityCtxMu.Unlock()
	opt := lookupCompatEligibilityOptions(anthMem("pub-evict-1", false), neutralTask)
	if !opt.ParentScope.MLUnknown || opt.ParentScope.Classified {
		t.Fatalf("missing eligSwarmByID[homeID] must fail closed with MLUnknown=true, Classified=false; got %+v", opt.ParentScope)
	}
	if adv := reviewGuide(anthMem("pub-evict-1", false), neutralTask); adv.Allowed {
		t.Fatalf("expected reviewGuide denied/held when home swarm snapshot evicted, got %+v", adv)
	}

	// 2. Missing eligSwarmByID[homeID] with eligParentBySwarm[homeID]:
	// ML parent scope preserved; clean parent scope still marked MLUnknown (missing own goal scope).
	mlScope := modelguide.ProtectedScope{Classified: true, Domains: []string{modelguide.DomainML}, Risk: modelguide.RiskHigh}
	eligibilityCtxMu.Lock()
	eligParentBySwarm["swm-evict-home-ml"] = &eligibilityParentSnapshot{SwarmID: "swm-evict-home-ml", Scope: mlScope, ScopeResolved: true}
	eligMemberByPub["pub-evict-ml"] = eligibilityMemberRef{Seq: nextEligibilitySeq(), SwarmID: "swm-evict-home-ml"}
	eligParentBySwarm["swm-evict-home-clean"] = &eligibilityParentSnapshot{SwarmID: "swm-evict-home-clean", Scope: defaultClassifiedScope(), ScopeResolved: true}
	eligMemberByPub["pub-evict-clean"] = eligibilityMemberRef{Seq: nextEligibilitySeq(), SwarmID: "swm-evict-home-clean"}
	eligibilityCtxMu.Unlock()
	optML := lookupCompatEligibilityOptions(anthMem("pub-evict-ml", false), neutralTask)
	if !isMLInvolvedScope(optML.ParentScope) {
		t.Fatalf("expected ML parent scope preserved when eligSwarmByID[homeID] evicted, got %+v", optML.ParentScope)
	}
	optClean := lookupCompatEligibilityOptions(anthMem("pub-evict-clean", false), neutralTask)
	if !optClean.ParentScope.MLUnknown {
		t.Fatalf("expected MLUnknown when eligSwarmByID[homeID] evicted despite clean parent snapshot, got %+v", optClean.ParentScope)
	}

	// 3. Evicted ML child with clean sibling remaining -> inherited verifier must fail closed.
	parentID := "swm-evict-par"
	mlChildID := "swm-evict-child-ml"
	cleanChildID := "swm-evict-child-clean"
	eligibilityCtxMu.Lock()
	eligSwarmByID = make(map[string]*eligibilitySwarmSnapshot, maxEligibilityCtxEntries+4)
	eligSwarmByGoal = make(map[string]*eligibilitySwarmSnapshot)
	eligParentBySwarm = make(map[string]*eligibilityParentSnapshot)
	eligParentByGoal = make(map[string]*eligibilityParentSnapshot)
	eligChildrenByPar = make(map[string]map[string]struct{})
	eligEvictedChildParents = make(map[string]struct{})
	eligChildEvictedAny = false

	highSeq := uint64(maxEligibilityCtxEntries + 1000)
	eligSwarmByID[parentID] = &eligibilitySwarmSnapshot{Seq: highSeq + 10, SwarmID: parentID}
	eligSwarmByID[mlChildID] = &eligibilitySwarmSnapshot{
		Seq: 1, SwarmID: mlChildID, ParentSwarmID: parentID, Depth: 1,
		SwarmGoalScope: mlScope, HasGoalScope: true,
	}
	eligSwarmByID[cleanChildID] = &eligibilitySwarmSnapshot{
		Seq: highSeq + 11, SwarmID: cleanChildID, ParentSwarmID: parentID, Depth: 1,
	}
	eligParentBySwarm[cleanChildID] = &eligibilityParentSnapshot{
		SwarmID: cleanChildID, ParentSwarmID: parentID, Scope: defaultClassifiedScope(), ScopeResolved: true,
	}
	addChildLinkLocked(parentID, mlChildID)
	addChildLinkLocked(parentID, cleanChildID)
	eligMemberByPub["pub-evict-inh"] = eligibilityMemberRef{Seq: highSeq + 12, SwarmID: parentID}
	for i := len(eligSwarmByID); i < maxEligibilityCtxEntries; i++ {
		id := fmt.Sprintf("swm-pad-%d", i)
		eligSwarmByID[id] = &eligibilitySwarmSnapshot{Seq: uint64(100 + i), SwarmID: id}
	}
	evictOldestSwarmsLocked()
	_, mlStillThere := eligSwarmByID[mlChildID]
	_, mlLinkThere := eligChildrenByPar[parentID][mlChildID]
	_, cleanLinkThere := eligChildrenByPar[parentID][cleanChildID]
	parHasEvicted := eligSwarmByID[parentID] != nil && eligSwarmByID[parentID].HasEvictedChild
	eligibilityCtxMu.Unlock()

	if mlStillThere || mlLinkThere {
		t.Fatalf("expected mlChildID evicted, stillThere=%v linkThere=%v", mlStillThere, mlLinkThere)
	}
	if !cleanLinkThere || !parHasEvicted {
		t.Fatalf("expected clean sibling retained (%v) and parent HasEvictedChild=true (%v)", cleanLinkThere, parHasEvicted)
	}
	optInh := lookupCompatEligibilityOptions(anthMem("pub-evict-inh", true), neutralTask)
	if !optInh.ParentScope.MLUnknown && !isMLInvolvedScope(optInh.ParentScope) {
		t.Fatalf("expected inherited verifier to fail closed after ML child eviction, got %+v", optInh.ParentScope)
	}
	if adv := reviewGuide(anthMem("pub-evict-inh", true), neutralTask); adv.Allowed {
		t.Fatalf("expected inherited Anthropic reviewGuide denied/held after ML child eviction, got %+v", adv)
	}
}

func TestEligibilityMultiHopMissingGrandparentAndLoopExhaustion(t *testing.T) {
	t.Run("missing_unloaded_grandparent", func(t *testing.T) {
		h := newEligibilityTestHarness(t)
		root := h.initSwarm("conv-gp-root", "Root ML", "Train pytorch model", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		rw := root.spawn("rw", RoleWorker, "gpt-6-1-terra", parked)
		rv := root.spawn("rv", RoleVerifier, "gpt-6-3-astra", parked)
		root.task("r_work", "Coordinate", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{rv.Name}
		})
		root.claim("r_work", rw.Name, func(r *ClaimTaskRequest) { r.Witness = rv.Name })

		mid := root.sprout(rw.Name, "r_work", "Mid", func(r *InitSwarmRequest) {
			r.GoalPurpose = "Format docs"
			r.AutoDispatch = boolPtr(false)
			r.PathEnvelope = []string{"internal/swarm/"}
			r.TTLSeconds = 3600
		})
		mw := mid.spawn("mw", RoleWorker, "gpt-6-1-terra", parked)
		mv := mid.spawn("mv", RoleVerifier, "gpt-6-3-astra", parked)
		mid.task("m_work", "Format docs", func(r *CreateTaskRequest) {
			r.OwnedPaths = []string{"internal/swarm/"}
			r.Witnesses = []string{mv.Name}
		})
		mid.claim("m_work", mw.Name, func(r *ClaimTaskRequest) { r.Witness = mv.Name })

		gc := mid.sprout(mw.Name, "m_work", "Grandchild", func(r *InitSwarmRequest) {
			r.GoalPurpose = "Explore docs"
			r.AutoDispatch = boolPtr(false)
			r.PathEnvelope = []string{"internal/swarm/"}
			r.TTLSeconds = 3600
		})

		// Unload grandparent while leaving narrowed local parent (mid) registered.
		h.mgr.mu.Lock()
		savedRoot := h.mgr.swarms[root.id]
		delete(h.mgr.swarms, root.id)
		h.mgr.mu.Unlock()
		t.Cleanup(func() {
			h.mgr.mu.Lock()
			h.mgr.swarms[root.id] = savedRoot
			h.mgr.mu.Unlock()
		})

		ps := h.mgr.refreshChildEligibilitySnapshot(gc.live())
		if ps == nil {
			t.Fatal("expected non-nil parent eligibility snapshot")
		}
		if !ps.ScopeUnavailable || ps.ScopeResolved || ps.Accepted || ps.Trusted || ps.Current {
			t.Fatalf("expected missing grandparent to mark ScopeUnavailable=true and strip trust/resolved, got %+v", ps)
		}
	})

	t.Run("loop_bound_exhaustion_with_unverified_earlier_hop", func(t *testing.T) {
		h := newEligibilityTestHarness(t)
		chainLen := HardMaxRecursionDepth + 5
		fixtures := make([]*swarmFixture, chainLen)
		for i := 0; i < chainLen; i++ {
			fixtures[i] = h.initSwarm(fmt.Sprintf("conv-chain-%d", i), fmt.Sprintf("Node %d", i), "Format docs", func(r *InitSwarmRequest) {
				r.AutoDispatch = boolPtr(false)
			})
			if i > 0 {
				fixtures[i-1].task(fmt.Sprintf("t_%d", i-1), "Format docs")
				ls := fixtures[i].live()
				ls.mu.Lock()
				ls.depth = i
				ls.aggregate.InstallChildLineage(&SwarmLineage{
					ParentSwarmID:  fixtures[i-1].id,
					RootSwarmID:    fixtures[0].id,
					ParentTaskName: fmt.Sprintf("t_%d", i-1),
				})
				ls.mu.Unlock()
			}
		}
		// Leaf has no DelegationGrant so allLocalHopsCurrent turns false on hop 0;
		// exhausting the loop with a remaining ParentSwarmID must still set ScopeUnavailable=true.
		ps := h.mgr.refreshChildEligibilitySnapshot(fixtures[chainLen-1].live())
		if ps == nil {
			t.Fatal("expected non-nil snapshot on loop exhaustion")
		}
		if !ps.ScopeUnavailable || ps.ScopeResolved || ps.Accepted || ps.Trusted || ps.Current {
			t.Fatalf("expected loop-bound exhaustion to set ScopeUnavailable=true and clear allLocalHops*, got %+v", ps)
		}
	})
}

func TestTryRLockWithBriefRetry_TransientAndHeld(t *testing.T) {
	var mu sync.RWMutex
	mu.Lock()
	done := make(chan struct{})
	go func() {
		time.Sleep(500 * time.Microsecond)
		mu.Unlock()
		close(done)
	}()
	if !tryRLockWithBriefRetry(&mu) {
		t.Fatal("expected tryRLockWithBriefRetry to acquire after brief concurrent write lock")
	}
	mu.RUnlock()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if tryRLockWithBriefRetry(&mu) {
		mu.RUnlock()
		t.Fatal("expected tryRLockWithBriefRetry to fail closed without deadlock when write lock stays held")
	}
}

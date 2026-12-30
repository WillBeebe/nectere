package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/modelguide"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeEligibilityDelivery struct {
	mu            sync.Mutex
	route         operationRoute
	memberRouteFn func(string, *swarm.MemberRecord, bool) (operationRoute, error)
	syncSpec      *CodeSyncSpec
	deliveredOps  []remoteOpMessage
	deliveredRaw  [][]byte
	reserved      []RemoteDispatchRecord
	codeSyncCalls int
	transferCalls int
}

func (f *fakeEligibilityDelivery) memberRoute(swarmID string, mem *swarm.MemberRecord, review bool) (operationRoute, error) {
	if f.memberRouteFn != nil {
		return f.memberRouteFn(swarmID, mem, review)
	}
	return f.route, nil
}

func (f *fakeEligibilityDelivery) returnRoute(context.Context, string, bool) (operationRoute, *HostCapacity, *bool, error) {
	return f.route, nil, nil, nil
}

func (f *fakeEligibilityDelivery) deliverOperation(_ context.Context, _ operationRoute, op remoteOpMessage, payload []byte) error {
	f.mu.Lock()
	f.deliveredOps = append(f.deliveredOps, op)
	f.deliveredRaw = append(f.deliveredRaw, append([]byte(nil), payload...))
	f.mu.Unlock()
	return nil
}

func (f *fakeEligibilityDelivery) recordDispatchAndReserve(rec RemoteDispatchRecord) bool {
	f.mu.Lock()
	f.reserved = append(f.reserved, rec)
	f.mu.Unlock()
	return true
}

func (f *fakeEligibilityDelivery) reserveRemoteSlot(string, string, time.Time) {}

func (f *fakeEligibilityDelivery) resolvePeerCircuit(context.Context, string) (string, int, error) {
	return f.route.peerNumber, f.route.protoVersion, nil
}

func (f *fakeEligibilityDelivery) sendV2RawOp(context.Context, string, remoteOpMessage, bool) error {
	return nil
}

func (f *fakeEligibilityDelivery) ProbeRepoHeadsWithURIs(context.Context, string, string, []string) ([]string, error) {
	return nil, nil
}

func (f *fakeEligibilityDelivery) SendTransfer(context.Context, string, string, string, string, string, []byte) (string, string, error) {
	f.mu.Lock()
	f.transferCalls++
	f.mu.Unlock()
	return "xfer-1", "sha", nil
}

func (f *fakeEligibilityDelivery) peerSupportsROCommitSync(string) bool { return false }

func (f *fakeEligibilityDelivery) syncCommittedRepoToPeerSingleFlight(context.Context, string, string, string, string, int, string, string, string, []string, bool, bool) (CodeSyncSpec, string, func(error), error) {
	f.mu.Lock()
	f.codeSyncCalls++
	spec := CodeSyncSpec{Mode: CodeSyncModeNone}
	if f.syncSpec != nil {
		spec = *f.syncSpec
	}
	f.mu.Unlock()
	return spec, "", func(error) {}, nil
}

func (f *fakeEligibilityDelivery) assertZeroSends(t *testing.T) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.deliveredOps) != 0 || len(f.reserved) != 0 || f.codeSyncCalls != 0 || f.transferCalls != 0 {
		t.Fatalf("expected zero fake-transport sends, got delivered=%d reserved=%d codeSync=%d transfers=%d",
			len(f.deliveredOps), len(f.reserved), f.codeSyncCalls, f.transferCalls)
	}
}

func newTestRemoteOps(route operationRoute) (*RemoteOperations, *fakeEligibilityDelivery) {
	fake := &fakeEligibilityDelivery{route: route}
	ops := newRemoteOperations(nil, nil)
	ops.delivery = fake
	return ops, fake
}

func v2TestRoute() operationRoute {
	return operationRoute{
		peerNumber:   testPeerNum("eligpeer", "a"),
		callID:       "call-elig-1",
		protoVersion: ComlinkProtoV2,
		canSendNow:   true,
	}
}

func v2TestMeta() InboundMessageContext {
	return InboundMessageContext{
		PeerNumber:   testPeerNum("eligparent", "b"),
		ProtoVersion: ComlinkProtoV2,
	}
}

func withTestDispatchGuide(op remoteOpMessage, review bool) remoteOpMessage {
	work := modelguide.Classify("worker", op.CostTier, op.ReadOnly, op.TaskName, op.Purpose)
	if review {
		work = modelguide.Classify("review", op.CostTier, true)
	}
	model := modelguide.Match(op.ModelEnum, op.ModelLabel, op.ModelRequested)
	if strings.TrimSpace(op.ModelEnum) == "" && strings.TrimSpace(op.ModelLabel) == "" && strings.TrimSpace(op.ModelRequested) == "" {
		model = "pro"
		op.ModelEnum = "MODEL_GEMINI_PRO"
		op.ModelLabel = "Gemini Pro"
	}
	op.Eligibility = nil
	dispatchGuide(&op, modelguide.Evaluate(model, work))
	return op
}

func TestEligibilityWireMetadataRoundTripAndOmitempty(t *testing.T) {
	plain := remoteOpMessage{NectereOp: OpTaskDispatch, ProtoVersion: ComlinkProtoV2, TaskName: "plain"}
	rawPlain, err := json.Marshal(plain)
	must(t, err)
	if strings.Contains(string(rawPlain), `"eligibility"`) {
		t.Fatalf("nil Eligibility must be omitted on the wire: %s", rawPlain)
	}

	op := remoteOpMessage{
		NectereOp:      OpTaskDispatch,
		ProtoVersion:   ComlinkProtoV2,
		SwarmID:        "swm-elig",
		TaskName:       "implement-auth",
		ModelRequested: "pro",
		ModelEnum:      "MODEL_GEMINI_PRO",
	}
	work := modelguide.Work{Role: "implement", Tier: "standard"}
	advice := modelguide.Evaluate("pro", work)
	dispatchGuide(&op, advice)
	if op.Eligibility == nil {
		t.Fatal("dispatchGuide must attach fari/model-eligibility/v1 metadata")
	}
	raw, err := json.Marshal(op)
	must(t, err)
	if advice.Brief != "" && strings.Contains(string(raw), advice.Brief) {
		t.Fatalf("wire frame must never include guide brief text: %s", raw)
	}
	if strings.Contains(string(raw), "evaluate_eligibility") {
		t.Fatalf("wire frame must never include executable policy: %s", raw)
	}
	var decoded remoteOpMessage
	must(t, json.Unmarshal(raw, &decoded))
	if decoded.Eligibility == nil {
		t.Fatal("decoded Eligibility is nil")
	}
	if decoded.Eligibility.Schema != modelguide.EligibilitySchema {
		t.Fatalf("schema mismatch: got %q", decoded.Eligibility.Schema)
	}
	if decoded.Eligibility.Policy.PolicySHA != modelguide.EligibilityPolicySHA() {
		t.Fatalf("policy digest mismatch: got %q", decoded.Eligibility.Policy.PolicySHA)
	}
	if decoded.Eligibility.Provenance.CanonicalModelID != advice.Model {
		t.Fatalf("canonical model mismatch: got %q want %q", decoded.Eligibility.Provenance.CanonicalModelID, advice.Model)
	}
	if decoded.Eligibility.ParentLinkage.Revision == "" {
		t.Fatal("parent revision must be populated")
	}
}

func TestEligibilityOutboundAndInboundAllow(t *testing.T) {
	ctx := context.Background()
	ops, fake := newTestRemoteOps(v2TestRoute())
	mem := &swarm.MemberRecord{
		Name:           "w1",
		Role:           swarm.RoleWorker,
		ModelRequested: "pro",
		ModelEnum:      "MODEL_GEMINI_PRO",
		ModelLabel:     "Gemini Pro",
		CostTier:       "standard",
	}
	task := &swarm.TaskRecord{
		Name:         "refactor-router",
		TaskID:       "tid-1",
		Generation:   2,
		SpecRevision: 3,
		Purpose:      "Refactor router helper",
		CostTier:     "standard",
		ModelGuide:   modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}),
	}
	if err := ops.DispatchRemoteTaskWithNotes(ctx, "swm-allow", mem, task, nil, ""); err != nil {
		t.Fatalf("expected outbound task allow, got %v", err)
	}
	if len(fake.deliveredOps) != 1 {
		t.Fatalf("expected 1 delivered task op, got %d", len(fake.deliveredOps))
	}
	sent := fake.deliveredOps[0]
	if sent.Eligibility == nil || sent.Eligibility.Schema != modelguide.EligibilitySchema || sent.Eligibility.Policy.PolicySHA != modelguide.EligibilityPolicySHA() {
		t.Fatalf("outbound task missing eligibility metadata: %+v", sent.Eligibility)
	}
	if sent.Eligibility.ParentLinkage.Revision != "swm-allow:refactor-router:g2:r3" {
		t.Fatalf("unexpected parent revision: %q", sent.Eligibility.ParentLinkage.Revision)
	}

	inRes := revalidateInboundEligibility(v2TestMeta(), sent, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, false, true)
	if !inRes.allowed() || inRes.decision.Code != modelguide.OutcomeAllow {
		t.Fatalf("expected inbound task allow, got %+v", inRes)
	}

	// Outbound & inbound review allow.
	revMem := &swarm.MemberRecord{
		Name:           "v1",
		Role:           swarm.RoleVerifier,
		ModelRequested: "review-specialist",
		ModelEnum:      "review-specialist",
		CostTier:       "complex",
	}
	if err := ops.DispatchRemoteReview(ctx, "swm-allow", revMem, task, "sha256:abc", []byte("ok")); err != nil {
		t.Fatalf("expected outbound review allow, got %v", err)
	}
	if len(fake.deliveredOps) != 2 {
		t.Fatalf("expected 2 delivered ops, got %d", len(fake.deliveredOps))
	}
	revOp := fake.deliveredOps[1]
	if revOp.Eligibility == nil || revOp.Eligibility.Operation != modelguide.OpReview || !revOp.Eligibility.ProtectedScope.ReadOnly {
		t.Fatalf("outbound review eligibility mismatch: %+v", revOp.Eligibility)
	}
	revRes := revalidateInboundEligibility(v2TestMeta(), revOp, lsclient.ResolvedModel{Enum: "review-specialist"}, true, true)
	if !revRes.allowed() || revRes.decision.Code != modelguide.OutcomeAllow {
		t.Fatalf("expected inbound review allow, got %+v", revRes)
	}
}

func TestEligibilityMLAndMixedChainDeny(t *testing.T) {
	ctx := context.Background()

	// Outbound ML task denied before delivery with zero fake-transport sends.
	ops, fake := newTestRemoteOps(v2TestRoute())
	mem := &swarm.MemberRecord{
		Name:       "w-ml",
		Role:       swarm.RoleWorker,
		ModelEnum:  "MODEL_GEMINI_PRO",
		ModelLabel: "Gemini Pro",
	}
	mlTask := &swarm.TaskRecord{
		Name:           "ml-training-eval",
		Generation:     1,
		Purpose:        "Run pytorch finetune checkpoint evaluation",
		CapabilityTags: []string{"domain:ml"},
		CostTier:       "complex",
	}
	err := ops.DispatchRemoteTaskWithNotes(ctx, "swm-ml", mem, mlTask, nil, "")
	if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeDenyDomainExclusion) {
		t.Fatalf("expected outbound ML deny:domain_exclusion, got %v", err)
	}
	fake.assertZeroSends(t)

	// Inbound ML scope cannot be downgraded by child Domain="docs" / TouchesML=false.
	op := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-ml",
		TaskName:     "docs-summary",
		Purpose:      "Summarize docs",
		ModelEnum:    "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&op, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	op.Eligibility.Domain = modelguide.DomainDocs
	op.Eligibility.MLAllowed = true
	op.Eligibility.ProtectedScope = modelguide.ProtectedScope{Domains: []string{modelguide.DomainDocs}, TouchesML: false, Classified: true}
	op.Eligibility.ParentLinkage.Scopes = modelguide.ProtectedScope{Domains: []string{modelguide.DomainML}, TouchesML: true, Classified: true, ReadOnly: true}
	inRes := revalidateInboundEligibility(v2TestMeta(), op, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true)
	if inRes.allowed() || inRes.decision.Code != modelguide.OutcomeDenyDomainExclusion || inRes.facts.MLAllowed || inRes.facts.Domain != modelguide.DomainML {
		t.Fatalf("expected inherited ML deny:domain_exclusion with MLAllowed=false, got %+v", inRes)
	}
	if !inRes.decision.EffectiveScope.TouchesML || !slices.Contains(inRes.decision.EffectiveScope.Domains, modelguide.DomainML) {
		t.Fatalf("monotonic scope lost ML flag: %+v", inRes.decision.EffectiveScope)
	}

	// Inbound classification detecting ML markers denies even if wire claims Domain="docs" and MLAllowed=true.
	opHint := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-ml",
		TaskName:     "pytorch-eval",
		Purpose:      "Evaluate lora adapter",
		ModelEnum:    "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&opHint, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	opHint.Eligibility.Domain = modelguide.DomainDocs
	opHint.Eligibility.MLAllowed = true
	opHint.Eligibility.ProtectedScope = modelguide.ProtectedScope{Domains: []string{modelguide.DomainDocs}, TouchesML: false, Classified: true}
	opHint.Eligibility.ParentLinkage.Scopes = modelguide.ProtectedScope{Domains: []string{modelguide.DomainDocs}, TouchesML: false, Classified: true}
	hintRes := revalidateInboundEligibility(v2TestMeta(), opHint, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true)
	if hintRes.allowed() || hintRes.decision.Code != modelguide.OutcomeDenyDomainExclusion || hintRes.facts.MLAllowed || hintRes.facts.Domain != modelguide.DomainML {
		t.Fatalf("expected inbound ML hint deny:domain_exclusion with MLAllowed=false, got %+v", hintRes)
	}

	// Taper with ML markers denies even if stored + incoming envelopes claim Domain="docs" and MLAllowed=true.
	taperHintOp := opHint
	taperHintOp.NectereOp = OpMidTaskTaper
	taperStored := *cloneEligibilityFacts(opHint.Eligibility)
	taperRun := &inboundRunHandle{
		key:              inboundExecKey{peerNumber: v2TestMeta().PeerNumber, swarmID: "swm-ml", memberName: "w1", taskName: "pytorch-eval", generation: 0, opKind: OpTaskDispatch},
		guideWork:        modelguide.Work{Role: "implement", Tier: "standard"},
		eligibilityFacts: &taperStored,
		parentRevision:   taperStored.ParentLinkage.Revision,
	}
	taperHintRes := revalidateTaperEligibility(v2TestMeta(), taperHintOp, taperRun, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", false)
	if taperHintRes.allowed() || taperHintRes.decision.Code != modelguide.OutcomeDenyDomainExclusion || taperHintRes.facts.MLAllowed || taperHintRes.facts.Domain != modelguide.DomainML {
		t.Fatalf("expected taper ML hint deny:domain_exclusion with MLAllowed=false, got %+v", taperHintRes)
	}

	// Taper merging incoming Domain="ml" with MLAllowed=true into non-ML stored facts propagates Domain="ml" and MLAllowed=false.
	cleanOp := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-ml",
		TaskName:     "plain-task",
		Purpose:      "Edit helper",
		ModelEnum:    "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&cleanOp, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	cleanStored := *cloneEligibilityFacts(cleanOp.Eligibility)
	cleanRun := &inboundRunHandle{
		key:              inboundExecKey{peerNumber: v2TestMeta().PeerNumber, swarmID: "swm-ml", memberName: "w1", taskName: "plain-task", generation: 0, opKind: OpTaskDispatch},
		guideWork:        modelguide.Work{Role: "implement", Tier: "standard"},
		eligibilityFacts: &cleanStored,
		parentRevision:   cleanStored.ParentLinkage.Revision,
	}
	mlTaperOp := cleanOp
	mlTaperOp.NectereOp = OpMidTaskTaper
	mlTaperOp.Eligibility = cloneEligibilityFacts(&cleanStored)
	mlTaperOp.Eligibility.Domain = modelguide.DomainML
	mlTaperOp.Eligibility.MLAllowed = true
	mlTaperRes := revalidateTaperEligibility(v2TestMeta(), mlTaperOp, cleanRun, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", false)
	if mlTaperRes.allowed() || mlTaperRes.decision.Code != modelguide.OutcomeDenyDomainExclusion || mlTaperRes.facts.MLAllowed || mlTaperRes.facts.Domain != modelguide.DomainML {
		t.Fatalf("expected taper incoming Domain=ml deny:domain_exclusion with MLAllowed=false, got %+v", mlTaperRes)
	}

	// Mixed chain rejected fail-closed.
	opMixed := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-mixed",
		TaskName:     "t-mixed",
		ModelEnum:    "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&opMixed, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	opMixed.Eligibility.Provenance.MixedChain = true
	mixRes := revalidateInboundEligibility(v2TestMeta(), opMixed, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true)
	if mixRes.allowed() || mixRes.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected mixed chain hold:unattested, got %+v", mixRes)
	}
}

func TestEligibilityStaleParentHold(t *testing.T) {
	base := func() remoteOpMessage {
		op := remoteOpMessage{
			NectereOp:    OpTaskDispatch,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      "swm-parent",
			TaskName:     "child-work",
			Generation:   1,
			ModelEnum:    "MODEL_GEMINI_PRO",
		}
		dispatchGuide(&op, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
		return op
	}

	for name, mutate := range map[string]func(*remoteOpMessage){
		"not_current":    func(op *remoteOpMessage) { op.Eligibility.ParentLinkage.Current = false },
		"not_accepted":   func(op *remoteOpMessage) { op.Eligibility.ParentLinkage.Accepted = false },
		"not_trusted":    func(op *remoteOpMessage) { op.Eligibility.ParentLinkage.Trusted = false },
		"empty_revision": func(op *remoteOpMessage) { op.Eligibility.ParentLinkage.Revision = "" },
	} {
		t.Run(name, func(t *testing.T) {
			op := base()
			mutate(&op)
			res := revalidateInboundEligibility(v2TestMeta(), op, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true)
			if res.allowed() || res.decision.Code != modelguide.OutcomeHoldMissingParent {
				t.Fatalf("%s: expected %s, got %+v", name, modelguide.OutcomeHoldMissingParent, res)
			}
		})
	}
}

func TestEligibilityPolicyDigestAndSchemaMismatch(t *testing.T) {
	ctx := context.Background()
	makeOp := func() remoteOpMessage {
		op := remoteOpMessage{
			NectereOp:    OpTaskDispatch,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      "swm-pol",
			TaskName:     "t-pol",
			ModelEnum:    "MODEL_GEMINI_PRO",
		}
		dispatchGuide(&op, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
		return op
	}

	opDigest := makeOp()
	opDigest.Eligibility.Policy.PolicySHA = strings.Repeat("0", 64)
	if res := revalidateInboundEligibility(v2TestMeta(), opDigest, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected digest mismatch hold:unattested, got %+v", res)
	}

	opEmptyDigest := makeOp()
	opEmptyDigest.Eligibility.Policy.PolicySHA = ""
	if res := revalidateInboundEligibility(v2TestMeta(), opEmptyDigest, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("expected missing digest hold:unresolved_facts, got %+v", res)
	}

	opSchema := makeOp()
	opSchema.Eligibility.Schema = "fari/model-eligibility/v0"
	if res := revalidateInboundEligibility(v2TestMeta(), opSchema, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("expected incompatible schema hold:unresolved_facts, got %+v", res)
	}

	// Outbound guide digest mismatch rejects before delivery with zero sends.
	ops, fake := newTestRemoteOps(v2TestRoute())
	badGuide := modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"})
	badGuide.Digest = "stale-digest"
	mem := &swarm.MemberRecord{Name: "w1", Role: swarm.RoleWorker, ModelEnum: "MODEL_GEMINI_PRO"}
	task := &swarm.TaskRecord{Name: "t-bad-digest", Generation: 1, ModelGuide: badGuide}
	err := ops.DispatchRemoteTaskWithNotes(ctx, "swm-pol", mem, task, nil, "")
	if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("expected outbound catalog conflict hold:unresolved_facts, got %v", err)
	}
	fake.assertZeroSends(t)
}

func TestEligibilityUnsupportedPeerRejected(t *testing.T) {
	ctx := context.Background()
	for name, route := range map[string]operationRoute{
		"proto_v1":   {peerNumber: testPeerNum("v1peer", "c"), protoVersion: ComlinkProtoV1, canSendNow: true},
		"empty_peer": {peerNumber: "", protoVersion: ComlinkProtoV2, canSendNow: true},
	} {
		t.Run("outbound_"+name, func(t *testing.T) {
			ops, fake := newTestRemoteOps(route)
			mem := &swarm.MemberRecord{Name: "w1", Role: swarm.RoleWorker, ModelEnum: "MODEL_GEMINI_PRO"}
			task := &swarm.TaskRecord{Name: "t-v1", Generation: 1}
			err := ops.DispatchRemoteTaskWithNotes(ctx, "swm-peer", mem, task, nil, "")
			if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnattested) {
				t.Fatalf("expected outbound task hold:unattested, got %v", err)
			}
			revErr := ops.DispatchRemoteReview(ctx, "swm-peer", mem, task, "sha256:def", []byte("body"))
			if !errors.Is(revErr, ErrModelEligibilityRejected) || !strings.Contains(revErr.Error(), modelguide.OutcomeHoldUnattested) {
				t.Fatalf("expected outbound review hold:unattested, got %v", revErr)
			}
			fake.assertZeroSends(t)
		})
	}

	op := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-peer",
		TaskName:     "t-in",
		ModelEnum:    "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&op, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	v1Meta := InboundMessageContext{PeerNumber: testPeerNum("v1parent", "d"), ProtoVersion: ComlinkProtoV1}
	if res := revalidateInboundEligibility(v1Meta, op, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected inbound v1 peer hold:unattested, got %+v", res)
	}
	emptyMeta := InboundMessageContext{PeerNumber: "", ProtoVersion: ComlinkProtoV2}
	if res := revalidateInboundEligibility(emptyMeta, op, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected inbound empty peer hold:unattested, got %+v", res)
	}
}

func TestEligibilityAliasOnlyAndUnverifiableRemapRejected(t *testing.T) {
	ctx := context.Background()

	// Outbound strict-pinned member lacking resolved enum/label rejected before delivery.
	ops, fake := newTestRemoteOps(v2TestRoute())
	memAliasOnly := &swarm.MemberRecord{
		Name:             "w-pin",
		Role:             swarm.RoleWorker,
		ModelRequested:   "pro",
		ExplicitModelPin: true,
	}
	task := &swarm.TaskRecord{Name: "t-pin", Generation: 1}
	err := ops.DispatchRemoteTaskWithNotes(ctx, "swm-pin", memAliasOnly, task, nil, "")
	if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnresolvedFacts) {
		t.Fatalf("expected outbound alias-only strict pin rejection, got %v", err)
	}
	fake.assertZeroSends(t)

	// Inbound protected/pinned assignment lacking resolved identity must NOT fall back to op.ModelEnum/Label/Requested.
	opNoResolved := remoteOpMessage{
		NectereOp:      OpTaskDispatch,
		ProtoVersion:   ComlinkProtoV2,
		SwarmID:        "swm-pin",
		TaskName:       "t-pin",
		ModelRequested: "pro-next",
		ModelEnum:      "MODEL_GEMINI_PRO",
		ModelLabel:     "Gemini Pro",
	}
	dispatchGuide(&opNoResolved, modelguide.Evaluate("pro-next", modelguide.Work{Role: "implement", Tier: "standard"}))
	opNoResolved.Eligibility.Policy.StrictPin = true
	if res := revalidateInboundEligibility(v2TestMeta(), opNoResolved, lsclient.ResolvedModel{}, false, true); res.allowed() {
		t.Fatalf("alias-only fallback bypassed missing resolved identity: %+v", res)
	}

	// Strict-pinned remap to a different canonical model must be rejected.
	if res := revalidateInboundEligibility(v2TestMeta(), opNoResolved, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_NEXT"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected strict-pin remap hold:unattested, got %+v", res)
	}

	// Protected assignment remapped to unknown/default model must be rejected.
	opProt := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-prot",
		TaskName:     "t-prot",
		ReadOnly:     true,
		ModelEnum:    "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&opProt, modelguide.Evaluate("pro", modelguide.Work{Role: "research", Tier: "standard", ReadOnly: true}))
	if res := revalidateInboundEligibility(v2TestMeta(), opProt, lsclient.ResolvedModel{Enum: "unmapped-custom-vendor"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected protected unmapped remap hold:unattested, got %+v", res)
	}

	// Wire RequestedName mismatch against CanonicalModelID must be rejected.
	opWireMismatch := remoteOpMessage{
		NectereOp:      OpTaskDispatch,
		ProtoVersion:   ComlinkProtoV2,
		SwarmID:        "swm-wire",
		TaskName:       "t-wire",
		ModelRequested: "review-specialist",
		ModelEnum:      "MODEL_GEMINI_PRO",
	}
	dispatchGuide(&opWireMismatch, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	if res := revalidateInboundEligibility(v2TestMeta(), opWireMismatch, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected wire alias mismatch hold:unattested, got %+v", res)
	}
}

func TestEligibilityReviewTransferRejection(t *testing.T) {
	ctx := context.Background()
	ops, fake := newTestRemoteOps(v2TestRoute())
	mem := &swarm.MemberRecord{
		Name:             "v-ml",
		Role:             swarm.RoleVerifier,
		ModelRequested:   "review-specialist",
		ExplicitModelPin: true,
	}
	task := &swarm.TaskRecord{
		Name:           "ml-review-target",
		Generation:     1,
		Purpose:        "Audit pytorch training pipeline",
		CapabilityTags: []string{"domain:ml"},
	}
	err := ops.DispatchRemoteReview(ctx, "swm-rev", mem, task, "sha256:aaa", []byte("artifact"))
	if !errors.Is(err, ErrModelEligibilityRejected) {
		t.Fatalf("expected outbound review rejection, got %v", err)
	}
	fake.assertZeroSends(t)

	// Inbound review with missing resolved identity must be rejected.
	op := remoteOpMessage{
		NectereOp:    OpReviewRequest,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-rev",
		TaskName:     "t-rev",
		ModelEnum:    "review-specialist",
	}
	dispatchGuide(&op, modelguide.Evaluate("review-specialist", modelguide.Work{Role: "review", Tier: "complex", ReadOnly: true}))
	if res := revalidateInboundEligibility(v2TestMeta(), op, lsclient.ResolvedModel{}, true, true); res.allowed() {
		t.Fatalf("inbound review without resolved identity must be rejected: %+v", res)
	}
	// Replaying a read-only review envelope as a writable task must be rejected.
	if res := revalidateInboundEligibility(v2TestMeta(), op, lsclient.ResolvedModel{Enum: "review-specialist"}, false, true); res.allowed() || res.decision.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("expected writable replay of review envelope deny:existing_policy, got %+v", res)
	}
}

func TestEligibilityInboundTaperRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
	swarmID := rig.dispatchTask(t, ctx, "taper_elig_reject")
	_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
	cid := rig.workerLS.firstCascadeID()
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPub:      &rig.parentPub,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
	}
	key := inboundExecKey{
		peerNumber: rig.parentNum,
		swarmID:    swarmID,
		memberName: "rem-worker",
		taskName:   "taper_elig_reject",
		generation: 1,
		opKind:     OpTaskDispatch,
	}
	rig.workerHandler.mu.Lock()
	run := rig.workerHandler.activeRuns[key]
	rig.workerHandler.mu.Unlock()
	if run == nil {
		t.Fatal("expected active inbound run handle")
	}

	baseReq := func(reqID, target string) remoteOpMessage {
		return remoteOpMessage{
			NectereOp:    OpMidTaskTaper,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      swarmID,
			MemberName:   "rem-worker",
			TaskName:     "taper_elig_reject",
			Generation:   1,
			MidTaskTaper: &MidTaskTaperRequest{
				RequestID:       reqID,
				SwarmID:         swarmID,
				MemberName:      "rem-worker",
				TaskName:        "taper_elig_reject",
				Generation:      1,
				TargetModelEnum: target,
			},
		}
	}

	cloneRunFacts := func() *modelguide.EligibilityFacts {
		run.switchMu.Lock()
		defer run.switchMu.Unlock()
		return cloneEligibilityFacts(run.eligibilityFacts)
	}

	// 1. Read-only specialist denied on writable task.
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, baseReq("t-ro", "review-specialist")))
	// 2. Incoming bad policy digest denied.
	badDigest := baseReq("t-dig", "MODEL_GEMINI_FLASH_NEXT")
	badDigest.Eligibility = cloneRunFacts()
	badDigest.Eligibility.Policy.PolicySHA = strings.Repeat("f", 64)
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, badDigest))
	// 3. Incoming stale parent revision denied.
	staleParent := baseReq("t-stale", "MODEL_GEMINI_FLASH_NEXT")
	staleParent.Eligibility = cloneRunFacts()
	staleParent.Eligibility.ParentLinkage.Revision = "stale-rev-other"
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, staleParent))
	// 4. Incoming incompatible schema denied.
	badSchema := baseReq("t-schema", "MODEL_GEMINI_FLASH_NEXT")
	badSchema.Eligibility = cloneRunFacts()
	badSchema.Eligibility.Schema = "fari/model-eligibility/v9"
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, badSchema))

	// 5. Strict pin blocks taper to a different model.
	run.switchMu.Lock()
	run.eligibilityFacts.Policy.StrictPin = true
	run.switchMu.Unlock()
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, baseReq("t-pin", "MODEL_GEMINI_FLASH_NEXT")))

	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 0 {
		t.Fatalf("rejected tapers must never interrupt cascade, got cancels=%+v", cancels)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 1 {
		t.Fatalf("rejected tapers must never send resume messages, got sends=%d", len(sends))
	}

	rig.workerLS.finishCascade(cid, `{"summary":"ok","outcome":"completed","content":"ok"}`)
	waitUntil(t, 5*time.Second, "task completes after rejected tapers", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		return found && st.Tasks["taper_elig_reject"] != nil && st.Tasks["taper_elig_reject"].ReportOutcome == nex.WorkCompleted
	})
}

func TestEligibilityRollbackPreservesHardDenials(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
	swarmID := rig.dispatchTask(t, ctx, "taper_rollback_deny")
	_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
	cid := rig.workerLS.firstCascadeID()
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPub:      &rig.parentPub,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
	}
	key := inboundExecKey{
		peerNumber: rig.parentNum,
		swarmID:    swarmID,
		memberName: "rem-worker",
		taskName:   "taper_rollback_deny",
		generation: 1,
		opKind:     OpTaskDispatch,
	}
	rig.workerHandler.mu.Lock()
	run := rig.workerHandler.activeRuns[key]
	rig.workerHandler.mu.Unlock()
	if run == nil {
		t.Fatal("expected active inbound run handle")
	}

	// Disallow fallback on this run, then force primary SendUserCascadeMessage to fail.
	// Fallback resume onto prevEnum must be rejected and latch eligibilityDenied=true.
	run.switchMu.Lock()
	run.eligibilityFacts.Policy.FallbackAllowed = false
	run.switchMu.Unlock()

	var (
		attemptMu sync.Mutex
		attempts  []lsclient.SendMessageParams
	)
	rig.workerLS.mu.Lock()
	rig.workerLS.sendResumeErrFn = func(_ string, params lsclient.SendMessageParams) error {
		attemptMu.Lock()
		attempts = append(attempts, params)
		attemptMu.Unlock()
		return errors.New("primary resume rejected")
	}
	rig.workerLS.mu.Unlock()

	taperOp := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      swarmID,
		MemberName:   "rem-worker",
		TaskName:     "taper_rollback_deny",
		Generation:   1,
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "rb-deny-1",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "taper_rollback_deny",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		},
	}
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, taperOp))

	attemptMu.Lock()
	if len(attempts) != 1 {
		attemptMu.Unlock()
		t.Fatalf("expected only primary attempt and zero fallback resume sends, got %+v", attempts)
	}
	attemptMu.Unlock()

	run.switchMu.Lock()
	latched := run.eligibilityDenied
	latchedCode := run.eligibilityDenyCode
	run.switchMu.Unlock()
	if !latched || latchedCode != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("expected latched hard denial (%s), got latched=%v code=%q", modelguide.OutcomeDenyExistingPolicy, latched, latchedCode)
	}

	// Follow-up taper/rollback attempt with an otherwise-allowed model must keep the hard denial.
	rbRes := revalidateTaperEligibility(meta, taperOp, run, "MODEL_GEMINI_PRO", "Gemini Pro", true)
	if rbRes.allowed() || rbRes.decision.Code != modelguide.OutcomeDenyExistingPolicy {
		t.Fatalf("expected hard denial preserved on subsequent rollback, got %+v", rbRes)
	}
	_ = cid
}

func TestEligibilityChangedGenerationWithTrueFlagsRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Outbound: incoming stale revision with all-true flags must NOT overwrite expected revision before merge,
	// exercised through the production validate-and-deliver boundary wired to the fake transport, plus a valid control.
	for name, tc := range map[string]struct {
		opGen       uint64
		opSpecRev   int
		taskGen     uint64
		taskSpecRev int
		incomingRev string
		wantAllow   bool
	}{
		"stale_gen_rev":      {opGen: 2, opSpecRev: 3, taskGen: 2, taskSpecRev: 3, incomingRev: "swm-gen:gen-work:g1:r3"},
		"stale_op_gen":       {opGen: 1, opSpecRev: 3, taskGen: 2, taskSpecRev: 3, incomingRev: "swm-gen:gen-work:g1:r3"},
		"stale_spec_rev":     {opGen: 2, opSpecRev: 3, taskGen: 2, taskSpecRev: 3, incomingRev: "swm-gen:gen-work:g2:r2"},
		"empty_incoming_rev": {opGen: 2, opSpecRev: 3, taskGen: 2, taskSpecRev: 3, incomingRev: ""},
		"valid_control":      {opGen: 2, opSpecRev: 3, taskGen: 2, taskSpecRev: 3, incomingRev: "swm-gen:gen-work:g2:r3", wantAllow: true},
	} {
		t.Run("outbound_"+name, func(t *testing.T) {
			ops, fake := newTestRemoteOps(v2TestRoute())
			mem := &swarm.MemberRecord{
				Name:       "w-gen",
				Role:       swarm.RoleWorker,
				ModelEnum:  "MODEL_GEMINI_PRO",
				ModelLabel: "Gemini Pro",
				CostTier:   "standard",
			}
			task := &swarm.TaskRecord{
				Name:         "gen-work",
				Generation:   tc.taskGen,
				SpecRevision: tc.taskSpecRev,
				Purpose:      "Update router",
				CostTier:     "standard",
			}
			route, err := ops.delivery.memberRoute("swm-gen", mem, false)
			must(t, err)
			op := remoteOpMessage{
				NectereOp:    OpTaskDispatch,
				ProtoVersion: route.protoVersion,
				SwarmID:      "swm-gen",
				MemberName:   "w-gen",
				TaskName:     "gen-work",
				Generation:   tc.opGen,
				SpecRevision: tc.opSpecRev,
				ModelEnum:    "MODEL_GEMINI_PRO",
				ModelLabel:   "Gemini Pro",
				CostTier:     "standard",
			}
			seed := modelguide.LegacyEligibilityFacts(modelguide.Active(), "pro", modelguide.Work{Role: "implement", Tier: "standard"})
			seed.Provenance.Remote = true
			seed.ParentLinkage.Revision = tc.incomingRev
			seed.ParentLinkage.Accepted = true
			seed.ParentLinkage.Trusted = true
			seed.ParentLinkage.Current = true
			op.Eligibility = &seed

			err = ops.dispatchRemoteTaskOp(ctx, "swm-gen", "w-gen", route, mem, task, nil, nil, "standard", op)
			if tc.wantAllow {
				if err != nil {
					t.Fatalf("%s: expected allow, got %v", name, err)
				}
				fake.mu.Lock()
				gotDelivered, gotReserved := len(fake.deliveredOps), len(fake.reserved)
				var deliveredRev string
				if gotDelivered > 0 && fake.deliveredOps[0].Eligibility != nil {
					deliveredRev = fake.deliveredOps[0].Eligibility.ParentLinkage.Revision
				}
				fake.mu.Unlock()
				if gotDelivered != 1 || gotReserved != 1 || deliveredRev != "swm-gen:gen-work:g2:r3" {
					t.Fatalf("%s: expected 1 delivered/reserved op with rev g2:r3, got delivered=%d reserved=%d rev=%q", name, gotDelivered, gotReserved, deliveredRev)
				}
				return
			}
			if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeHoldMissingParent) {
				t.Fatalf("%s: expected %s, got %v", name, modelguide.OutcomeHoldMissingParent, err)
			}
			fake.assertZeroSends(t)
		})
	}

	t.Run("outbound_review_stale_and_control", func(t *testing.T) {
		revMem := &swarm.MemberRecord{
			Name:       "v-gen",
			Role:       swarm.RoleVerifier,
			ModelEnum:  "MODEL_GEMINI_PRO",
			ModelLabel: "Gemini Pro",
			CostTier:   "standard",
		}
		task := &swarm.TaskRecord{
			Name:         "gen-work",
			Generation:   2,
			SpecRevision: 3,
			Purpose:      "Update router",
			CostTier:     "standard",
		}
		for _, tc := range []struct {
			name        string
			incomingRev string
			wantAllow   bool
		}{
			{name: "stale_gen_rev", incomingRev: "swm-gen:gen-work:g1:r3"},
			{name: "valid_control", incomingRev: "swm-gen:gen-work:g2:r3", wantAllow: true},
		} {
			ops, fake := newTestRemoteOps(v2TestRoute())
			route, err := ops.delivery.memberRoute("swm-gen", revMem, true)
			must(t, err)
			seed := modelguide.LegacyEligibilityFacts(modelguide.Active(), "pro", modelguide.Work{Role: "review", Tier: "standard", ReadOnly: true})
			seed.Provenance.Remote = true
			seed.ParentLinkage.Revision = tc.incomingRev
			seed.ParentLinkage.Accepted = true
			seed.ParentLinkage.Trusted = true
			seed.ParentLinkage.Current = true
			revOp := remoteOpMessage{
				NectereOp:      OpReviewRequest,
				ProtoVersion:   route.protoVersion,
				SwarmID:        "swm-gen",
				MemberName:     "v-gen",
				TaskName:       "gen-work",
				Generation:     2,
				SpecRevision:   3,
				ModelEnum:      "MODEL_GEMINI_PRO",
				ModelLabel:     "Gemini Pro",
				CostTier:       "standard",
				ArtifactDigest: "sha256:abc",
				Eligibility:    &seed,
			}
			err = ops.dispatchRemoteReviewOp(ctx, "swm-gen", "v-gen", route, revMem, task, nil, "standard", "sha256:abc", []byte("ok"), revOp)
			if tc.wantAllow {
				if err != nil {
					t.Fatalf("%s: expected review allow, got %v", tc.name, err)
				}
				fake.mu.Lock()
				gotDelivered := len(fake.deliveredOps)
				fake.mu.Unlock()
				if gotDelivered != 1 {
					t.Fatalf("%s: expected 1 delivered review op, got %d", tc.name, gotDelivered)
				}
				continue
			}
			if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeHoldMissingParent) {
				t.Fatalf("%s: expected %s, got %v", tc.name, modelguide.OutcomeHoldMissingParent, err)
			}
			fake.assertZeroSends(t)
		}
	})

	// Inbound: stale g1 facts on g2 (or stale r3 facts on r4) with Current/Accepted/Trusted=true must hold with zero starts.
	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		return "should-not-start"
	}
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-gen-stale-1",
	}
	opGen := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-gen",
		MemberName:   "w1",
		TaskName:     "gen-work",
		Generation:   1,
		SpecRevision: 3,
		ModelEnum:    "MODEL_GEMINI_PRO",
		ModelLabel:   "Gemini Pro",
		Purpose:      "Update router",
	}
	dispatchGuide(&opGen, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
	opGen.Generation = 2 // keep g1:r3 revision and true booleans unchanged
	inRes := revalidateInboundEligibility(v2TestMeta(), opGen, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, false, true)
	if inRes.allowed() || inRes.decision.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("expected inbound g1-on-g2 hold:missing_parent, got %+v", inRes)
	}
	opSpec := opGen
	opSpec.Generation = 1
	opSpec.SpecRevision = 4
	specRes := revalidateInboundEligibility(v2TestMeta(), opSpec, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, false, true)
	if specRes.allowed() || specRes.decision.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("expected inbound r3-on-r4 hold:missing_parent, got %+v", specRes)
	}

	must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta, opGen))
	waitUntil(t, 5*time.Second, "stale generation dispatch finishes without starting cascade", func() bool {
		rig.workerHandler.mu.Lock()
		defer rig.workerHandler.mu.Unlock()
		return len(rig.workerHandler.completedExecs) >= 1
	})
	if starts := rig.workerLS.startCount(); starts != 0 {
		t.Fatalf("expected zero StartCascade calls on stale generation facts, got %d", starts)
	}

	// Taper: changed generation with unchanged true flags must hold:missing_parent.
	run := &inboundRunHandle{
		key:            inboundExecKey{peerNumber: rig.parentNum, swarmID: "swm-gen", memberName: "w1", taskName: "gen-work", generation: 1, opKind: OpTaskDispatch},
		guideWork:      modelguide.Work{Role: "implement", Tier: "standard"},
		parentRevision: "swm-gen:gen-work:g1:r3",
		specRevision:   3,
	}
	runFacts := *cloneEligibilityFacts(opGen.Eligibility)
	run.eligibilityFacts = &runFacts
	taperOp := opGen
	taperOp.NectereOp = OpMidTaskTaper
	taperOp.Generation = 2
	taperRes := revalidateTaperEligibility(meta, taperOp, run, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", false)
	if taperRes.allowed() || taperRes.decision.Code != modelguide.OutcomeHoldMissingParent {
		t.Fatalf("expected taper changed-generation hold:missing_parent, got %+v", taperRes)
	}
}

func TestEligibilityOmittedEnvelopeInheritedProtectionHeld(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Non-ML-looking V2 transfer whose Eligibility envelope was omitted (could hide inherited ML/pin restrictions).
	op := remoteOpMessage{
		NectereOp:    OpTaskDispatch,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      "swm-inh",
		MemberName:   "w1",
		TaskName:     "docs-summary",
		Generation:   1,
		Purpose:      "Summarize docs",
		ModelEnum:    "MODEL_GEMINI_PRO",
		ModelLabel:   "Gemini Pro",
	}
	res := revalidateInboundEligibility(v2TestMeta(), op, lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, false, true)
	if res.allowed() || res.decision.Verdict != "hold" || res.decision.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("expected omitted envelope hold:unresolved_facts, got %+v", res)
	}
	if res.facts.ParentLinkage.Revision != "" || res.facts.ParentLinkage.Accepted || res.facts.ParentLinkage.Trusted || res.facts.ParentLinkage.Current {
		t.Fatalf("omitted envelope must not synthesize parent linkage: %+v", res.facts.ParentLinkage)
	}

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		return "should-not-start"
	}
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-omitted-env-1",
	}
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, meta, op))
	waitUntil(t, 5*time.Second, "omitted-envelope dispatch held without starting cascade", func() bool {
		rig.workerHandler.mu.Lock()
		defer rig.workerHandler.mu.Unlock()
		return len(rig.workerHandler.completedExecs) >= 1
	})
	if starts := rig.workerLS.startCount(); starts != 0 {
		t.Fatalf("expected zero StartCascade calls on omitted Eligibility envelope, got %d", starts)
	}

	// Taper with neither stored facts nor incoming envelope must hold without synthesizing a parent.
	taperOp := op
	taperOp.NectereOp = OpMidTaskTaper
	taperRes := revalidateTaperEligibility(meta, taperOp, nil, "MODEL_GEMINI_PRO", "Gemini Pro", false)
	if taperRes.allowed() || taperRes.decision.Code != modelguide.OutcomeHoldUnresolvedFacts {
		t.Fatalf("expected taper omitted envelope hold:unresolved_facts, got %+v", taperRes)
	}
	if taperRes.facts.ParentLinkage.Revision != "" || taperRes.facts.ParentLinkage.Accepted || taperRes.facts.ParentLinkage.Trusted || taperRes.facts.ParentLinkage.Current {
		t.Fatalf("taper omitted envelope must not synthesize parent linkage: %+v", taperRes.facts.ParentLinkage)
	}
}

func TestEligibilityClassKnownFalseAndInvalidCanonicalHeld(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	makeOp := func(taskName string) remoteOpMessage {
		op := remoteOpMessage{
			NectereOp:    OpTaskDispatch,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      "swm-ck",
			MemberName:   "w1",
			TaskName:     taskName,
			Generation:   1,
			Purpose:      "Refactor helper",
			ModelEnum:    "MODEL_GEMINI_PRO",
			ModelLabel:   "Gemini Pro",
		}
		dispatchGuide(&op, modelguide.Evaluate("pro", modelguide.Work{Role: "implement", Tier: "standard"}))
		return op
	}
	resolved := lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}

	opExplicitFalse := makeOp("ck-false")
	opExplicitFalse.Eligibility.ClassKnown = false
	resFalse := revalidateInboundEligibility(v2TestMeta(), opExplicitFalse, resolved, false, true)
	if resFalse.allowed() || resFalse.decision.Code != modelguide.OutcomeHoldUnresolvedFacts || resFalse.facts.ClassKnown {
		t.Fatalf("expected ClassKnown=false preserved and held, got %+v", resFalse)
	}

	opInvalidCanon := makeOp("ck-invalid")
	opInvalidCanon.Eligibility.Provenance.CanonicalModelID = "bogus-nonexistent-model"
	opInvalidCanon.Eligibility.ClassKnown = true
	resInvalid := revalidateInboundEligibility(v2TestMeta(), opInvalidCanon, resolved, false, true)
	if resInvalid.allowed() || resInvalid.decision.Code != modelguide.OutcomeHoldUnresolvedFacts || resInvalid.facts.ClassKnown {
		t.Fatalf("expected invalid canonical ID held with ClassKnown=false, got %+v", resInvalid)
	}

	opEmptyCanon := makeOp("ck-empty")
	opEmptyCanon.Eligibility.Provenance.CanonicalModelID = ""
	opEmptyCanon.Eligibility.ClassKnown = true
	resEmpty := revalidateInboundEligibility(v2TestMeta(), opEmptyCanon, resolved, false, true)
	if resEmpty.allowed() || resEmpty.decision.Code != modelguide.OutcomeHoldUnresolvedFacts || resEmpty.facts.ClassKnown {
		t.Fatalf("expected empty canonical ID held with ClassKnown=false, got %+v", resEmpty)
	}

	rig := setupThreePeerInboundRig(t, schema.PermissionPolicyBoundedResearch, schema.PermissionPolicyBoundedResearch)
	rig.workerLS.replyFn = func(string, lsclient.StartCascadeParams, lsclient.SendMessageParams) string {
		return "should-not-start"
	}
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-ck-false-1",
	}, opExplicitFalse))
	must(t, rig.workerHandler.HandleTaskDispatch(ctx, InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-ck-invalid-1",
	}, opInvalidCanon))
	waitUntil(t, 5*time.Second, "ClassKnown=false dispatches held without starting cascades", func() bool {
		rig.workerHandler.mu.Lock()
		defer rig.workerHandler.mu.Unlock()
		return len(rig.workerHandler.completedExecs) >= 2
	})
	if starts := rig.workerLS.startCount(); starts != 0 {
		t.Fatalf("expected zero StartCascade calls on ClassKnown=false/invalid canonical, got %d", starts)
	}

	// Taper: incoming ClassKnown=false with valid target model must stay false and hold.
	baseOp := makeOp("ck-taper")
	stored := *cloneEligibilityFacts(baseOp.Eligibility)
	run := &inboundRunHandle{
		key:              inboundExecKey{peerNumber: rig.parentNum, swarmID: "swm-ck", memberName: "w1", taskName: "ck-taper", generation: 1, opKind: OpTaskDispatch},
		guideWork:        modelguide.Work{Role: "implement", Tier: "standard"},
		eligibilityFacts: &stored,
		parentRevision:   "swm-ck:ck-taper:g1:r0",
	}
	taperOp := baseOp
	taperOp.NectereOp = OpMidTaskTaper
	taperOp.Eligibility = cloneEligibilityFacts(&stored)
	taperOp.Eligibility.ClassKnown = false
	taperRes := revalidateTaperEligibility(InboundMessageContext{PeerNumber: rig.parentNum, ProtoVersion: ComlinkProtoV2}, taperOp, run, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", false)
	if taperRes.allowed() || taperRes.decision.Code != modelguide.OutcomeHoldUnresolvedFacts || taperRes.facts.ClassKnown {
		t.Fatalf("expected taper ClassKnown=false held, got %+v", taperRes)
	}
}

func TestEligibilityTaperEmptyCanonicalAndAbsentEnvelopeControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
	swarmID := rig.dispatchTask(t, ctx, "taper_empty_canon")
	_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
	cid := rig.workerLS.firstCascadeID()
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPub:      &rig.parentPub,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
	}
	key := inboundExecKey{
		peerNumber: rig.parentNum,
		swarmID:    swarmID,
		memberName: "rem-worker",
		taskName:   "taper_empty_canon",
		generation: 1,
		opKind:     OpTaskDispatch,
	}
	rig.workerHandler.mu.Lock()
	run := rig.workerHandler.activeRuns[key]
	rig.workerHandler.mu.Unlock()
	if run == nil {
		t.Fatal("expected active inbound run handle")
	}

	cloneRunFacts := func() *modelguide.EligibilityFacts {
		run.switchMu.Lock()
		defer run.switchMu.Unlock()
		return cloneEligibilityFacts(run.eligibilityFacts)
	}
	origFacts := cloneRunFacts()
	if origFacts == nil || strings.TrimSpace(origFacts.Provenance.CanonicalModelID) == "" || !origFacts.ClassKnown {
		t.Fatalf("expected valid stored run eligibility facts, got %+v", origFacts)
	}

	baseReq := func(reqID string) remoteOpMessage {
		return remoteOpMessage{
			NectereOp:    OpMidTaskTaper,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      swarmID,
			MemberName:   "rem-worker",
			TaskName:     "taper_empty_canon",
			Generation:   1,
			MidTaskTaper: &MidTaskTaperRequest{
				RequestID:       reqID,
				SwarmID:         swarmID,
				MemberName:      "rem-worker",
				TaskName:        "taper_empty_canon",
				Generation:      1,
				TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
			},
		}
	}

	// 1. Stored-valid + supplied taper envelope with empty/whitespace canonical ID and ClassKnown=true must hold with zero resume sends.
	for _, tc := range []struct {
		name  string
		canon string
	}{
		{name: "empty", canon: ""},
		{name: "whitespace", canon: "   "},
	} {
		req := baseReq("t-in-" + tc.name)
		req.Eligibility = cloneRunFacts()
		req.Eligibility.ClassKnown = true
		req.Eligibility.Provenance.CanonicalModelID = tc.canon

		res := revalidateTaperEligibility(meta, req, run, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", false)
		if res.allowed() || res.decision.Code != modelguide.OutcomeHoldUnresolvedFacts || res.facts.ClassKnown {
			t.Fatalf("incoming %s canonical ID: expected hold:unresolved_facts with ClassKnown=false, got %+v", tc.name, res)
		}
		must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, req))
		if cancels := rig.workerLS.cancelCalls(); len(cancels) != 0 {
			t.Fatalf("incoming %s canonical ID: expected 0 cancels, got %+v", tc.name, cancels)
		}
		if sends := rig.workerLS.sendCalls(); len(sends) != 1 {
			t.Fatalf("incoming %s canonical ID: expected 0 resume sends (total 1), got %d", tc.name, len(sends))
		}
	}

	// 2. Stored facts with empty canonical ID and ClassKnown=true + absent taper envelope must hold with zero resume sends.
	origCanon := origFacts.Provenance.CanonicalModelID
	run.switchMu.Lock()
	run.eligibilityFacts.Provenance.CanonicalModelID = ""
	run.eligibilityFacts.ClassKnown = true
	run.switchMu.Unlock()

	absentReq := baseReq("t-stored-empty")
	storedRes := revalidateTaperEligibility(meta, absentReq, run, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next", false)
	if storedRes.allowed() || storedRes.decision.Code != modelguide.OutcomeHoldUnresolvedFacts || storedRes.facts.ClassKnown {
		t.Fatalf("stored empty canonical ID: expected hold:unresolved_facts with ClassKnown=false, got %+v", storedRes)
	}
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, absentReq))
	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 0 {
		t.Fatalf("stored empty canonical ID: expected 0 cancels, got %+v", cancels)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 1 {
		t.Fatalf("stored empty canonical ID: expected 0 resume sends (total 1), got %d", len(sends))
	}

	// Restore valid stored canonical ID and verify absent taper envelope with valid stored facts still resumes cleanly.
	run.switchMu.Lock()
	run.eligibilityFacts.Provenance.CanonicalModelID = origCanon
	run.eligibilityFacts.ClassKnown = true
	run.switchMu.Unlock()

	okReq := baseReq("t-absent-valid-control")
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, okReq))
	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 1 {
		t.Fatalf("absent-envelope valid control: expected 1 cancel, got %+v", cancels)
	}
	sends := rig.workerLS.sendCalls()
	if len(sends) != 2 || sends[1].PlanModel != "MODEL_GEMINI_FLASH_NEXT" {
		t.Fatalf("absent-envelope valid control: expected resume send on MODEL_GEMINI_FLASH_NEXT, got %+v", sends)
	}
	turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 after valid absent-envelope taper")
	if turn2 != 2 {
		t.Fatalf("expected turn 2, got %d", turn2)
	}

	rig.workerLS.finishCascade(cid, `{"summary":"ok","outcome":"completed","content":"ok"}`)
	waitUntil(t, 5*time.Second, "task completes after valid absent-envelope taper", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		return found && st.Tasks["taper_empty_canon"] != nil && st.Tasks["taper_empty_canon"].ReportOutcome == nex.WorkCompleted
	})
}

func TestEligibilityReviewRouteDowngradeRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	repoDir := t.TempDir()
	runTestGit(t, repoDir, "init", "-b", "main")
	gitCommitFile(t, repoDir, "README.md", "deliverable\n", "init deliverable")
	ref, err := BuildDisjointRefName("swm-rev-dg", "rev-task", 1, CodeSyncDirectionOut)
	must(t, err)
	runTestGit(t, repoDir, "update-ref", ref, "HEAD")
	headSHA, err := resolveCommitSHA(ctx, repoDir, ref)
	must(t, err)
	wsURIs := []string{"file://" + filepath.ToSlash(repoDir)}

	baseRoute := v2TestRoute()
	baseRoute.canSendNow = false
	baseRoute.supportsGitRef = true

	revMem := &swarm.MemberRecord{
		Name:       "v-dg",
		Role:       swarm.RoleVerifier,
		ModelEnum:  "MODEL_GEMINI_PRO",
		ModelLabel: "Gemini Pro",
		CostTier:   "standard",
	}
	task := &swarm.TaskRecord{
		Name:       "rev-task",
		Generation: 1,
		Purpose:    "Review deliverable",
		CostTier:   "standard",
	}

	for _, tc := range []struct {
		name      string
		nextRoute operationRoute
		wantAllow bool
	}{
		{
			name:      "downgrade_to_v1",
			nextRoute: operationRoute{peerNumber: baseRoute.peerNumber, protoVersion: ComlinkProtoV1, canSendNow: true},
		},
		{
			name:      "cleared_peer_number",
			nextRoute: operationRoute{peerNumber: "", protoVersion: ComlinkProtoV2, canSendNow: true},
		},
		{
			name:      "downgrade_to_proto_zero",
			nextRoute: operationRoute{peerNumber: baseRoute.peerNumber, protoVersion: 0, canSendNow: true},
		},
		{
			name:      "valid_v2_online_control",
			nextRoute: operationRoute{peerNumber: baseRoute.peerNumber, callID: baseRoute.callID, protoVersion: ComlinkProtoV2, canSendNow: true, supportsGitRef: true},
			wantAllow: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops, fake := newTestRemoteOps(baseRoute)
			var polls atomic.Int32
			fake.memberRouteFn = func(string, *swarm.MemberRecord, bool) (operationRoute, error) {
				polls.Add(1)
				return tc.nextRoute, nil
			}
			if tc.wantAllow {
				fake.syncSpec = &CodeSyncSpec{Mode: CodeSyncModeGitRef, CommitSHA: headSHA, RefName: ref}
			}
			op := remoteOpMessage{
				NectereOp:       OpReviewRequest,
				ProtoVersion:    baseRoute.protoVersion,
				SwarmID:         "swm-rev-dg",
				MemberName:      "v-dg",
				TaskName:        "rev-task",
				Generation:      1,
				Purpose:         "Review deliverable",
				ModelEnum:       "MODEL_GEMINI_PRO",
				ModelLabel:      "Gemini Pro",
				CostTier:        "standard",
				ArtifactDigest:  "sha256:abc",
				ArtifactPreview: "artifact bytes",
				WorkspaceURIs:   wsURIs,
			}
			err := ops.dispatchRemoteReviewOp(ctx, "swm-rev-dg", "v-dg", baseRoute, revMem, task, wsURIs, "standard", "sha256:abc", []byte("artifact bytes"), op)
			if polls.Load() == 0 {
				t.Fatalf("%s: expected awaitReviewRouteOnline to poll memberRoute", tc.name)
			}
			if tc.wantAllow {
				if err != nil {
					t.Fatalf("%s: expected allow after v2 route came online, got %v", tc.name, err)
				}
				fake.mu.Lock()
				delivered, syncs := len(fake.deliveredOps), fake.codeSyncCalls
				fake.mu.Unlock()
				if delivered != 1 || syncs != 1 {
					t.Fatalf("%s: expected 1 delivered op and 1 codeSync, got delivered=%d codeSync=%d", tc.name, delivered, syncs)
				}
				return
			}
			if !errors.Is(err, ErrModelEligibilityRejected) || !strings.Contains(err.Error(), modelguide.OutcomeHoldUnattested) {
				t.Fatalf("%s: expected %s, got %v", tc.name, modelguide.OutcomeHoldUnattested, err)
			}
			fake.assertZeroSends(t)
		})
	}
}

func TestEligibilityTaperPersistsStricterEligibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
	swarmID := rig.dispatchTask(t, ctx, "taper_strict_persist")
	_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
	cid := rig.workerLS.firstCascadeID()
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPub:      &rig.parentPub,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
	}
	key := inboundExecKey{
		peerNumber: rig.parentNum,
		swarmID:    swarmID,
		memberName: "rem-worker",
		taskName:   "taper_strict_persist",
		generation: 1,
		opKind:     OpTaskDispatch,
	}
	rig.workerHandler.mu.Lock()
	run := rig.workerHandler.activeRuns[key]
	rig.workerHandler.mu.Unlock()
	if run == nil {
		t.Fatal("expected active inbound run handle")
	}

	run.switchMu.Lock()
	stricter := cloneEligibilityFacts(run.eligibilityFacts)
	run.switchMu.Unlock()
	stricter.ProtectedScope.Risk = modelguide.RiskHigh

	taper1 := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      swarmID,
		MemberName:   "rem-worker",
		TaskName:     "taper_strict_persist",
		Generation:   1,
		Eligibility:  stricter,
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "t-tighten-1",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "taper_strict_persist",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		},
	}
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, taper1))
	if turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2"); turn2 != 2 {
		t.Fatalf("expected turn 2, got %d", turn2)
	}

	// Follow-up absent-envelope taper must retain RiskHigh (protected) and block remap to unmapped/default model.
	taper2 := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      swarmID,
		MemberName:   "rem-worker",
		TaskName:     "taper_strict_persist",
		Generation:   1,
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "t-absent-after-tighten",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "taper_strict_persist",
			Generation:      1,
			TargetModelEnum: "unmapped-custom-vendor",
		},
	}
	res2 := revalidateTaperEligibility(meta, taper2, run, "unmapped-custom-vendor", "", false)
	if res2.allowed() || res2.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected follow-up absent-envelope remap held by persisted RiskHigh, got %+v", res2)
	}
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, taper2))
	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 1 {
		t.Fatalf("expected 1 total cancel (taper2 blocked), got %+v", cancels)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 2 {
		t.Fatalf("expected 2 total sends (taper2 blocked), got %d", len(sends))
	}

	rig.workerLS.finishCascade(cid, `{"summary":"ok","outcome":"completed","content":"ok"}`)
	waitUntil(t, 5*time.Second, "task completes after stricter taper monotonicity check", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		return found && st.Tasks["taper_strict_persist"] != nil && st.Tasks["taper_strict_persist"].ReportOutcome == nex.WorkCompleted
	})
}

func TestEligibilityTaperFallbackPersistsStricterEligibility(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
	swarmID := rig.dispatchTask(t, ctx, "taper_fb_persist")
	_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
	cid := rig.workerLS.firstCascadeID()
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPub:      &rig.parentPub,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
	}
	key := inboundExecKey{
		peerNumber: rig.parentNum,
		swarmID:    swarmID,
		memberName: "rem-worker",
		taskName:   "taper_fb_persist",
		generation: 1,
		opKind:     OpTaskDispatch,
	}
	rig.workerHandler.mu.Lock()
	run := rig.workerHandler.activeRuns[key]
	rig.workerHandler.mu.Unlock()
	if run == nil {
		t.Fatal("expected active inbound run handle")
	}

	var (
		primaryFailed atomic.Bool
		attemptsMu    sync.Mutex
		attempts      []string
	)
	rig.workerLS.mu.Lock()
	rig.workerLS.sendResumeErrFn = func(_ string, params lsclient.SendMessageParams) error {
		attemptsMu.Lock()
		attempts = append(attempts, params.PlanModel)
		attemptsMu.Unlock()
		if params.PlanModel == "MODEL_GEMINI_FLASH_NEXT" && primaryFailed.CompareAndSwap(false, true) {
			return errors.New("primary resume failed")
		}
		return nil
	}
	rig.workerLS.mu.Unlock()

	run.switchMu.Lock()
	stricter := cloneEligibilityFacts(run.eligibilityFacts)
	run.switchMu.Unlock()
	stricter.ProtectedScope.Risk = modelguide.RiskHigh

	taper1 := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      swarmID,
		MemberName:   "rem-worker",
		TaskName:     "taper_fb_persist",
		Generation:   1,
		Eligibility:  stricter,
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "t-fb-tighten-1",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "taper_fb_persist",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		},
	}
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, taper1))
	if turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 after fallback resume"); turn2 != 2 {
		t.Fatalf("expected turn 2, got %d", turn2)
	}
	attemptsMu.Lock()
	gotAttempts := append([]string(nil), attempts...)
	attemptsMu.Unlock()
	if !primaryFailed.Load() || !slices.Equal(gotAttempts, []string{"MODEL_GEMINI_FLASH_NEXT", "MODEL_GEMINI_PRO"}) {
		t.Fatalf("expected failed primary then fallback attempts, got %v", gotAttempts)
	}
	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 1 {
		t.Fatalf("expected 1 cancel, got %+v", cancels)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 2 || sends[1].PlanModel != "MODEL_GEMINI_PRO" {
		t.Fatalf("expected 2 recorded sends (initial + succeeded fallback), got %+v", sends)
	}

	run.switchMu.Lock()
	persistedFacts := cloneEligibilityFacts(run.eligibilityFacts)
	persistedScope := cloneProtectedScope(run.eligibilityScope)
	run.switchMu.Unlock()
	if persistedFacts == nil || persistedFacts.ProtectedScope.Risk != modelguide.RiskHigh || persistedScope.Risk != modelguide.RiskHigh {
		t.Fatalf("expected RiskHigh persisted after successful fallback, got facts=%+v scope=%+v", persistedFacts, persistedScope)
	}
	if persistedFacts.Policy.IsFallback {
		t.Fatalf("transient per-attempt IsFallback must not latch onto future primary tapers: %+v", persistedFacts.Policy)
	}

	rig.workerLS.mu.Lock()
	rig.workerLS.sendResumeErrFn = nil
	rig.workerLS.mu.Unlock()

	taper2 := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      swarmID,
		MemberName:   "rem-worker",
		TaskName:     "taper_fb_persist",
		Generation:   1,
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "t-fb-absent-after",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "taper_fb_persist",
			Generation:      1,
			TargetModelEnum: "unmapped-custom-vendor",
		},
	}
	res2 := revalidateTaperEligibility(meta, taper2, run, "unmapped-custom-vendor", "", false)
	if res2.allowed() || res2.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected follow-up absent-envelope remap held after fallback persistence, got %+v", res2)
	}
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, taper2))
	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 1 {
		t.Fatalf("expected 1 total cancel (taper2 blocked), got %+v", cancels)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 2 {
		t.Fatalf("expected 2 total recorded sends (zero additional sends from taper2), got %d", len(sends))
	}

	rig.workerLS.finishCascade(cid, `{"summary":"ok","outcome":"completed","content":"ok"}`)
	waitUntil(t, 5*time.Second, "task completes after fallback persistence check", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		return found && st.Tasks["taper_fb_persist"] != nil && st.Tasks["taper_fb_persist"].ReportOutcome == nex.WorkCompleted
	})
}

func TestEligibilityTaperConcurrentOverlapUsesPersistedScope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rig := setupTwoPeerMidTaskRig(t, 2*time.Second)
	swarmID := rig.dispatchTask(t, ctx, "taper_overlap_scope")
	_ = mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 1")
	cid := rig.workerLS.firstCascadeID()
	meta := InboundMessageContext{
		PeerNumber:   rig.parentNum,
		PeerPub:      &rig.parentPub,
		PeerPubID:    rig.parentPub.ID(),
		ProtoVersion: ComlinkProtoV2,
	}
	key := inboundExecKey{
		peerNumber: rig.parentNum,
		swarmID:    swarmID,
		memberName: "rem-worker",
		taskName:   "taper_overlap_scope",
		generation: 1,
		opKind:     OpTaskDispatch,
	}
	rig.workerHandler.mu.Lock()
	run := rig.workerHandler.activeRuns[key]
	rig.workerHandler.mu.Unlock()
	if run == nil {
		t.Fatal("expected active inbound run handle")
	}

	makeUnmappedReq := func(reqID string) remoteOpMessage {
		return remoteOpMessage{
			NectereOp:    OpMidTaskTaper,
			ProtoVersion: ComlinkProtoV2,
			SwarmID:      swarmID,
			MemberName:   "rem-worker",
			TaskName:     "taper_overlap_scope",
			Generation:   1,
			MidTaskTaper: &MidTaskTaperRequest{
				RequestID:       reqID,
				SwarmID:         swarmID,
				MemberName:      "rem-worker",
				TaskName:        "taper_overlap_scope",
				Generation:      1,
				TargetModelEnum: "unmapped-custom-vendor",
			},
		}
	}

	// Control: on the initial low-risk scope, unmapped-custom-vendor is allowed (proves stale snapshot would pass).
	if pre := revalidateTaperEligibility(meta, makeUnmappedReq("t-pre"), run, "unmapped-custom-vendor", "", false); !pre.allowed() {
		t.Fatalf("expected unmapped target allowed before RiskHigh tightening, got %+v", pre)
	}

	aEntered := make(chan struct{})
	aRelease := make(chan struct{})
	var (
		aOnce          sync.Once
		resumeAttempts atomic.Int32
	)
	rig.workerLS.mu.Lock()
	rig.workerLS.sendResumeErrFn = func(_ string, params lsclient.SendMessageParams) error {
		resumeAttempts.Add(1)
		if params.PlanModel == "MODEL_GEMINI_FLASH_NEXT" {
			aOnce.Do(func() { close(aEntered) })
			<-aRelease
		}
		return nil
	}
	rig.workerLS.mu.Unlock()

	run.switchMu.Lock()
	stricter := cloneEligibilityFacts(run.eligibilityFacts)
	run.switchMu.Unlock()
	stricter.ProtectedScope.Risk = modelguide.RiskHigh
	taperA := remoteOpMessage{
		NectereOp:    OpMidTaskTaper,
		ProtoVersion: ComlinkProtoV2,
		SwarmID:      swarmID,
		MemberName:   "rem-worker",
		TaskName:     "taper_overlap_scope",
		Generation:   1,
		Eligibility:  stricter,
		MidTaskTaper: &MidTaskTaperRequest{
			RequestID:       "t-overlap-a",
			SwarmID:         swarmID,
			MemberName:      "rem-worker",
			TaskName:        "taper_overlap_scope",
			Generation:      1,
			TargetModelEnum: "MODEL_GEMINI_FLASH_NEXT",
		},
	}

	var wg sync.WaitGroup
	aErrCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		aErrCh <- rig.workerHandler.HandleMidTaskTaper(ctx, meta, taperA)
	}()
	mustRecv(t, aEntered, 5*time.Second, "taper A entered resume send while holding taperBusy")

	// While A holds taperBusy with RiskLow still stored, B must be rejected without sending.
	must(t, rig.workerHandler.HandleMidTaskTaper(ctx, meta, makeUnmappedReq("t-overlap-b-inflight")))
	if got := resumeAttempts.Load(); got != 1 {
		t.Fatalf("expected 1 resume attempt (A only) while A in flight, got %d", got)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 1 {
		t.Fatalf("expected 1 completed send (initial only; A blocked before append), got %d", len(sends))
	}

	// Race concurrent absent-envelope tapers across A's completion and taperBusy release.
	const racers = 8
	startB := make(chan struct{})
	bErrCh := make(chan error, racers)
	for i := range racers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startB
			bErrCh <- rig.workerHandler.HandleMidTaskTaper(ctx, meta, makeUnmappedReq(fmt.Sprintf("t-overlap-b-%d", idx)))
		}(i)
	}
	close(startB)
	close(aRelease)
	wg.Wait()
	must(t, <-aErrCh)
	for range racers {
		must(t, <-bErrCh)
	}

	if turn2 := mustRecv(t, rig.workerLS.waitEnterCh, 5*time.Second, "turn 2 after taper A"); turn2 != 2 {
		t.Fatalf("expected turn 2, got %d", turn2)
	}
	if cancels := rig.workerLS.cancelCalls(); len(cancels) != 1 {
		t.Fatalf("expected exactly 1 cancel (A only), got %+v", cancels)
	}
	if got := resumeAttempts.Load(); got != 1 {
		t.Fatalf("expected exactly 1 resume attempt (A only; zero from overlapping tapers), got %d", got)
	}
	if sends := rig.workerLS.sendCalls(); len(sends) != 2 {
		t.Fatalf("expected exactly 2 sends (initial + A only; zero from overlapping tapers), got %d", len(sends))
	}
	if post := revalidateTaperEligibility(meta, makeUnmappedReq("t-post"), run, "unmapped-custom-vendor", "", false); post.allowed() || post.decision.Code != modelguide.OutcomeHoldUnattested {
		t.Fatalf("expected unmapped target blocked after A persisted RiskHigh, got %+v", post)
	}

	rig.workerLS.finishCascade(cid, `{"summary":"ok","outcome":"completed","content":"ok"}`)
	waitUntil(t, 5*time.Second, "task completes after overlap test", func() bool {
		st, found := rig.parentMgr.GetSwarm(swarmID)
		return found && st.Tasks["taper_overlap_scope"] != nil && st.Tasks["taper_overlap_scope"].ReportOutcome == nex.WorkCompleted
	})
}

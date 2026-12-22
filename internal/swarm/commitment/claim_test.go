package commitment

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
)

type claimTestSigner struct {
	identity nex.Identity
	trace    *[]string
	name     string
}

func (s claimTestSigner) SignDomain(domain string, payload any) ([]byte, error) {
	*s.trace = append(*s.trace, s.name+":"+domain)
	return nex.Sign(s.identity, domain, payload), nil
}

func (s claimTestSigner) SignTaskClaimV3(claim nex.TaskClaimV3) (nex.TaskClaimV3, error) {
	*s.trace = append(*s.trace, s.name+":task_claim_v3")
	return nex.SignTaskClaimV3(s.identity, claim)
}

func (s claimTestSigner) SignStageReport(report nex.StageReport) (nex.StageReport, error) {
	*s.trace = append(*s.trace, s.name+":stage_report")
	return nex.SignStageReport(s.identity, report)
}

func (s claimTestSigner) SignGradedReview(rev nex.GradedReview) (nex.GradedReview, error) {
	*s.trace = append(*s.trace, s.name+":graded_review")
	return nex.SignGradedReview(s.identity, rev)
}

func (s claimTestSigner) SignTaskTerminalBindingV3(b nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error) {
	*s.trace = append(*s.trace, s.name+":terminal_v3")
	return nex.SignTaskTerminalBindingV3(s.identity, b)
}

type claimTestRecorder struct {
	request   nex.ClaimRequest
	signature []byte
	claimsV3  map[string]nex.TaskClaimV3
	calls     int
	fail      error
	trace     *[]string
}

func (r *claimTestRecorder) PutClaim(_ string, request nex.ClaimRequest, signature []byte) error {
	r.calls++
	r.request = request
	r.signature = append([]byte(nil), signature...)
	*r.trace = append(*r.trace, "record-claim")
	return r.fail
}

func (r *claimTestRecorder) Claim(protocolID string) (nex.ClaimRequest, []byte, bool) {
	return r.request, append([]byte(nil), r.signature...), r.calls > 0 && r.request.ProtocolID == protocolID
}

func (r *claimTestRecorder) PutClaimV3(protocolID string, claim nex.TaskClaimV3) error {
	if r.claimsV3 == nil {
		r.claimsV3 = make(map[string]nex.TaskClaimV3)
	}
	r.claimsV3[protocolID] = claim
	return nil
}

func (r *claimTestRecorder) ClaimV3(protocolID string) (nex.TaskClaimV3, bool) {
	if r.claimsV3 == nil {
		return nex.TaskClaimV3{}, false
	}
	c, ok := r.claimsV3[protocolID]
	return c, ok
}

func TestClaimRecoveryReceiptRequiresBoundSignedProtocol(t *testing.T) {
	adapter, command, recorder, _ := claimFixture(t)
	receipt, err := adapter.CommitClaim(command)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyClaimReceipt(adapter.Stores, recorder, command, receipt); err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []struct {
		name   string
		change func(*lifecycle.ClaimCommit, *lifecycle.ClaimReceipt)
	}{
		{"generation", func(c *lifecycle.ClaimCommit, _ *lifecycle.ClaimReceipt) { c.Expected.Generation++ }},
		{"head", func(_ *lifecycle.ClaimCommit, r *lifecycle.ClaimReceipt) { r.ProtocolHead = nex.Hash("unrelated") }},
		{"worker", func(_ *lifecycle.ClaimCommit, r *lifecycle.ClaimReceipt) { r.Lease.WorkerID = command.Coordinator.ID() }},
		{"witnesses", func(c *lifecycle.ClaimCommit, _ *lifecycle.ClaimReceipt) {
			c.RequiredWitnessIDs = []string{command.Worker.ID()}
		}},
		{"task_id", func(c *lifecycle.ClaimCommit, _ *lifecycle.ClaimReceipt) { c.TaskID = "wrong" }},
		{"coordinator", func(c *lifecycle.ClaimCommit, _ *lifecycle.ClaimReceipt) { c.Coordinator = c.Worker }},
	} {
		t.Run(mutation.name, func(t *testing.T) {
			cp, r := command, receipt
			mutation.change(&cp, &r)
			if err := VerifyClaimReceipt(adapter.Stores, recorder, cp, r); err == nil {
				t.Fatal("unbound receipt accepted")
			}
		})
	}
	recorder.signature[0] ^= 1
	if err := VerifyClaimReceipt(adapter.Stores, recorder, command, receipt); err == nil {
		t.Fatal("invalid signed proof accepted")
	}
}
func claimFixture(t *testing.T) (ClaimAdapter, lifecycle.ClaimCommit, *claimTestRecorder, *[]string) {
	t.Helper()
	trace := []string{}
	coord, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	worker, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	witness, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	cp, _ := coord.Public()
	wp, _ := worker.Public()
	vp, _ := witness.Public()
	stores, err := backend.NewLocalEncryptedBackend(filepath.Join(t.TempDir(), "stores"), []byte(strings.Repeat("k", 32))).OpenSwarmStores("swarm")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stores.Close() })
	goalID, err := stores.Goals.Create(nex.GoalSpec{Nonce: "goal", Purpose: "claim fixture", ConstraintsHash: nex.Hash("constraints"), CompletionPolicyHash: nex.Hash("complete"), Planners: []nex.Public{cp}})
	if err != nil {
		t.Fatal(err)
	}
	task := nex.TaskSpec{GoalID: goalID, Nonce: "task", Purpose: "perform work", Scope: "scope", SpecificationHash: nex.Hash("spec"), AcceptanceHash: nex.Hash("accept"), FailurePolicyHash: nex.Hash("fail"), Authority: cp, Outputs: []string{"report"}, FailureOutputs: []string{"partial"}}
	rev := nex.PlanRevision{GoalID: goalID, Head: goalID, Planner: cp.ID(), RequestID: "register", Tasks: []nex.TaskSpec{task}}
	if _, err = stores.Goals.Apply(rev, nex.Sign(coord, nex.PlanSignatureDomain, rev)); err != nil {
		t.Fatal(err)
	}
	recorder := &claimTestRecorder{trace: &trace}
	adapter := ClaimAdapter{Stores: stores, Claims: recorder, Signers: map[string]Signer{
		model.RoleCoordinator: claimTestSigner{coord, &trace, model.RoleCoordinator}, "worker": claimTestSigner{worker, &trace, "worker"}, "witness": claimTestSigner{witness, &trace, "witness"},
	}}
	req := lifecycle.ClaimCommit{TaskName: "task", GoalID: goalID, TaskID: task.ID(), Height: 2, WorkBy: 10002, ReturnBy: 20002, LeaseUntil: 25002, TokenLimit: uint64(1) << 50, Coordinator: cp, Worker: wp, Participants: []nex.Public{cp, wp, vp}, AdmitActors: []lifecycle.ClaimActor{{Name: model.RoleCoordinator, Public: cp}, {Name: "worker", Public: wp}, {Name: "witness", Public: vp}}, Witnesses: []lifecycle.ClaimWitness{{Name: "witness", PublicID: vp.ID()}}, RequiredWitnessIDs: []string{vp.ID()}, DissentPolicy: "block"}
	return adapter, req, recorder, &trace
}

func TestClaimCommitPreservesSignedTranscriptAndOrdering(t *testing.T) {
	adapter, req, recorder, trace := claimFixture(t)
	receipt, err := adapter.CommitClaim(req)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Lease.Generation != 1 || receipt.Lease.TaskID != req.TaskID || recorder.calls != 1 || recorder.request.RequestID != "claim-task-g1" {
		t.Fatalf("claim identity changed: %+v", receipt)
	}
	if err := nex.Verify(req.Coordinator, nex.ClaimSignatureDomain, recorder.request, recorder.signature); err != nil {
		t.Fatal(err)
	}
	rawSpec, _, _, _, err := adapter.Stores.Protocols.ExportSignedBytes(receipt.Lease.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		t.Fatal(err)
	}
	if err := spec.Validate(); err != nil {
		t.Fatal(err)
	}
	if spec.Nonce != "task-g1" || spec.Version != nex.ProtocolVersionV3 || len(spec.Stages) != 1 || spec.Stages[0].ID != "work" {
		t.Fatalf("protocol contract changed: %+v", spec)
	}
	wantTrace := []string{"coordinator:" + nex.ClaimSignatureDomain, "record-claim", "coordinator:task_claim_v3"}
	if !reflect.DeepEqual(*trace, wantTrace) {
		t.Fatalf("signed operation order changed: %v", *trace)
	}
	// Retrying the same committed claim must not create a successor generation.
	if _, err := adapter.CommitClaim(req); err == nil {
		current, e := adapter.Stores.Coordination.Current(req.GoalID, req.TaskID)
		if e != nil || current.Generation != 1 {
			t.Fatalf("duplicate claim advanced generation: %+v %v", current, e)
		}
	}
}

func TestClaimRecorderFailureRemainsAnObservablePartialCommit(t *testing.T) {
	adapter, req, recorder, trace := claimFixture(t)
	sentinel := errors.New("claim checkpoint unavailable")
	recorder.fail = sentinel
	if _, err := adapter.CommitClaim(req); !errors.Is(err, sentinel) {
		t.Fatalf("checkpoint failure lost: %v", err)
	}
	lease, err := adapter.Stores.Coordination.Current(req.GoalID, req.TaskID)
	if err != nil || lease.Generation != 1 {
		t.Fatalf("committed lease should remain discoverable: %+v %v", lease, err)
	}
	rawSpec, rawTranscript, _, _, err := adapter.Stores.Protocols.ExportSignedBytes(lease.ProtocolID)
	if err != nil || len(rawSpec) == 0 {
		t.Fatalf("expected created ProtocolSpecV3 for lease %q: %v", lease.ProtocolID, err)
	}
	if len(rawTranscript) != 0 || len(*trace) != 2 {
		t.Fatalf("execution recorded after recorder failed: transcript=%d trace=%v", len(rawTranscript), *trace)
	}
}

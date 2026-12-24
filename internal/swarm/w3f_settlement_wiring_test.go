package swarm

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/reproduction"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"github.com/WillBeebe/speculum"
	specwitness "github.com/WillBeebe/speculum/witness"
)

func TestW3F_RequiredMethodFoldsSpeculumQuorumDigestSymmetrically(t *testing.T) {
	now := time.Now().UTC().Add(-time.Minute)
	dir := t.TempDir()
	t.Setenv("NECTERE_REPRODUCTION_DIR", dir)

	owner, err := nex.NewIdentity()
	noErr(t, err, "owner")
	witness, err := nex.NewIdentity()
	noErr(t, err, "witness")
	a, err := owner.Public()
	noErr(t, err, "owner public")
	b, err := witness.Public()
	noErr(t, err, "witness public")
	pair := specwitness.Pair{Schema: "tessera/pair/v1", Owner: a, Witness: b}
	inputs := specwitness.Inputs{Source: nex.Hash("source"), Recipe: nex.Hash("recipe")}
	packet, err := specwitness.Issue(pair, inputs, owner, now)
	noErr(t, err, "issue")
	p := reproduction.Policy{Pair: pair, Inputs: inputs, OwnerID: a.ID(), WitnessID: b.ID(), Request: packet}
	staged, err := reproduction.Stage(t.Context(), dir, p, nil, "", "", now, portus.Options{})
	noErr(t, err, "stage")
	pin := staged.ReproductionSHA256

	h := newFastHarness(t, withStoppedPromptSupervisor())
	f := h.initSwarm("conv-w3f-repro", "W3F Repro", "Verify SpeculumQuorumSlotName folding")
	worker := f.spawn("builder", RoleWorker, "", parked)
	f.task("build", "Reproduce release", func(r *CreateTaskRequest) {
		r.ReproductionSHA256 = pin
	})
	f.claim("build", "builder")

	job, err := specwitness.Open(pair, inputs, packet, now)
	noErr(t, err, "open")
	left, right := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	for _, path := range []string{left, right} {
		noErr(t, os.WriteFile(path, []byte("release"), 0o600), "build")
	}
	ra, err := job.Respond(specwitness.Owner, owner, left, now)
	noErr(t, err, "owner reply")
	rb, err := job.Respond(specwitness.Witness, witness, right, now)
	noErr(t, err, "witness reply")
	_, err = reproduction.Stage(t.Context(), dir, p, &reproduction.Evidence{Owner: &ra, Witness: &rb}, left, right, now, portus.Options{})
	noErr(t, err, "publish")

	reported, err := h.mgr.ReportWork(ReportWorkRequest{
		SwarmID:      f.id,
		CallerConvID: worker.ConversationID,
		TaskName:     "build",
		Content:      "sha256:" + ra.Payload.ArtifactSHA256,
		Summary:      "done build",
	})
	noErr(t, err, "ReportWork")

	ls := f.live()
	noErr(t, checkMethodAcceptance(ls, reported, now), "baseline checkMethodAcceptance")

	// Adding a valid SpeculumQuorumSlotName artifact after StageReport signing
	// causes checkMethodAcceptance to include SpeculumQuorumSlotName in its
	// digest verification, failing closed against the signed StageReport.
	qRec := SpeculumQuorumReceipt{
		SchemaVersion:  SpeculumQuorumReceiptSchema,
		TaskName:       "build",
		Generation:     reported.Generation,
		Method:         speculum.MethodByte,
		K:              2,
		N:              2,
		QualifiedHosts: 2,
		Verdict:        speculum.VerdictReproduced,
		AgreedSHA256:   nex.Hash("agreed-artifact"),
		Summary:        "agreed",
		EvaluatedAtUTC: now.Format(time.RFC3339Nano),
	}
	qRaw, err := json.Marshal(qRec)
	noErr(t, err, "marshal SpeculumQuorumReceipt")
	qRef, err := ls.artifacts.Put(qRaw, SpeculumQuorumMediaType)
	noErr(t, err, "Put speculum_quorum")

	withQuorum := cloneTask(reported)
	withQuorum.Artifacts = maps.Clone(reported.Artifacts)
	withQuorum.Artifacts[SpeculumQuorumSlotName] = qRef
	wantErr(t, checkMethodAcceptance(ls, withQuorum, now), "missing signed")
}

func TestW3F_TerminalSettlementProvenanceAndStandingIdempotency(t *testing.T) {
	t.Setenv(AutoVerifyOnReportEnv, "0")
	wsDir := t.TempDir()
	noErr(t, os.MkdirAll(filepath.Join(wsDir, "internal", "alpha"), 0o755), "mkdir alpha")
	writeTestFile(t, filepath.Join(wsDir, "go.mod"), "module example.com/w3ftest\n\ngo 1.24\n")
	writeTestFile(t, filepath.Join(wsDir, "internal", "alpha", "alpha.go"), "package alpha\nfunc X() int { return 1 }\n")

	h := newFastHarness(t, withStoppedPromptSupervisor())
	wakes := make(chan string, 16)
	h.mgr.SetOnProvenanceEvent(func(swarmID string) {
		wakes <- swarmID
	})
	t.Cleanup(func() { h.mgr.SetOnProvenanceEvent(nil) })

	f := h.initSwarm("conv-w3f-settle", "W3F Settlement", "Verify settlement provenance + standing across outcomes", func(r *InitSwarmRequest) {
		r.WorkspaceURIs = []string{"file://" + wsDir}
		auto := false
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)

	hosts := []QualifiedSpeculumHost{
		newIndependentBrokerHost(t, wsDir, "op-1", "host-1", []string{"./internal/alpha"}),
		newIndependentBrokerHost(t, wsDir, "op-2", "host-2", []string{"./internal/alpha"}),
	}
	h.mgr.SetSpeculumQuorumHostResolver(func(_ context.Context, _, _ string, _ []string) []QualifiedSpeculumHost {
		return hosts
	})
	t.Cleanup(func() { h.mgr.SetSpeculumQuorumHostResolver(nil) })

	workerRec := f.live().aggregate.Member("w1")
	wantTrue(t, workerRec != nil && workerRec.PublicID != "", "Member(w1) PublicID")
	workerPubID := workerRec.PublicID

	expectWake := func(label string) {
		t.Helper()
		select {
		case got := <-wakes:
			wantEq(t, got, f.id, label+" wake swarm_id")
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for provenance wake after %s", label)
		}
	}

	// 1. Critical buildable task -> Speculum Tier-2 quorum generated -> ResolveTask(accept)
	// folds SpeculumQuorumSlotName into claims, fires wake, and records Accepted standing.
	f.task("t_accept", "Critical buildable task", func(r *CreateTaskRequest) {
		r.CostTier = "critical"
		r.OwnedPaths = []string{"internal/alpha/alpha.go"}
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_accept", "w1")
	repRec := f.report("w1", "t_accept", "alpha build ok")
	qRef, hasQ := repRec.Artifacts[SpeculumQuorumSlotName]
	wantTrue(t, hasQ && isHex64(qRef.Digest), "expected speculum_quorum slot on critical buildable task")
	f.review("v1", "t_accept", false, "verified accept")
	accRec := f.resolve("t_accept", "accept", "verified")
	wantEq(t, accRec.Outcome, nex.TaskAccepted, "t_accept outcome")
	expectWake("accept")

	sum1, ok := h.mgr.StandingStore().LookupSubject(workerPubID)
	wantTrue(t, ok, "LookupSubject after accept")
	wantEq(t, sum1.Accepted, uint64(1), "Accepted after accept")
	wantEq(t, sum1.RecentAcceptStreak, 1, "RecentAcceptStreak after accept")
	wantTrue(t, h.mgr.StandingStore().PlacementDelta(workerPubID) > 0, "positive PlacementDelta after accept")

	// 2. Reject with witness dissent.
	f.task("t_reject", "Rejected task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_reject", "w1")
	f.report("w1", "t_reject", "flawed output")
	f.review("v1", "t_reject", true, "reproducible defect")
	rejRec := f.resolve("t_reject", "reject", "defective")
	wantEq(t, rejRec.Outcome, nex.TaskRejected, "t_reject outcome")
	expectWake("reject")

	sum2, ok := h.mgr.StandingStore().LookupSubject(workerPubID)
	wantTrue(t, ok, "LookupSubject after reject")
	wantEq(t, sum2.Rejected, uint64(1), "Rejected after reject")
	wantEq(t, sum2.WithDissent, uint64(1), "WithDissent after reject")
	wantEq(t, sum2.RecentRejectStreak, 1, "RecentRejectStreak after reject")

	// 3. Breach terminal settlement.
	f.task("t_breach", "Breached task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_breach", "w1")
	f.report("w1", "t_breach", "violated policy")
	f.review("v1", "t_breach", true, "policy violation")
	brRec := f.resolve("t_breach", "breach", "policy breach")
	wantEq(t, brRec.Outcome, nex.TaskRejected, "t_breach outcome")
	expectWake("breach")

	sum3, ok := h.mgr.StandingStore().LookupSubject(workerPubID)
	wantTrue(t, ok, "LookupSubject after breach")
	wantEq(t, sum3.Breached, uint64(1), "Breached after breach")

	// 4. Incomplete terminal settlement.
	f.task("t_incomplete", "Incomplete task")
	f.claim("t_incomplete", "w1")
	f.report("w1", "t_incomplete", "partial output", func(r *ReportWorkRequest) {
		r.Outcome = nex.WorkFailedSafely
	})
	incRec := f.resolve("t_incomplete", "incomplete", "worker stopped safely")
	wantEq(t, incRec.Outcome, nex.TaskIncomplete, "t_incomplete outcome")
	expectWake("incomplete")

	sum4, ok := h.mgr.StandingStore().LookupSubject(workerPubID)
	wantTrue(t, ok, "LookupSubject after incomplete")
	wantEq(t, sum4.Incomplete, uint64(1), "Incomplete after incomplete")

	// 5. Batch accept via ResolveTasksBatch also triggers provenance wake & standing delta.
	f.task("t_batch", "Batch accepted task", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_batch", "w1")
	f.report("w1", "t_batch", "batch ok")
	f.review("v1", "t_batch", false, "batch lgtm")
	batchRes, err := h.mgr.ResolveTasksBatch(ResolveTasksBatchRequest{
		SwarmID:           f.id,
		CallerConvID:      f.coordConv,
		AcceptAllReviewed: true,
	})
	noErr(t, err, "ResolveTasksBatch")
	wantEq(t, len(batchRes.Resolved), 1, "ResolveTasksBatch resolved count")
	expectWake("batch_accept")

	sum5, ok := h.mgr.StandingStore().LookupSubject(workerPubID)
	wantTrue(t, ok, "LookupSubject after batch accept")
	wantEq(t, sum5.Accepted, uint64(2), "Accepted after batch accept")
	wantTrue(t, sum5.LastResultHash != "", "non-empty LastResultHash")

	// 6. Idempotency under replay with same ResultHash: never double-counts.
	replayed := h.mgr.StandingStore().RecordDelta(StandingDelta{
		ResultHash:  sum5.LastResultHash,
		TaskID:      "t_batch",
		SwarmID:     f.id,
		WorkerPubID: workerPubID,
		Outcome:     nex.TaskAccepted,
		ObservedAt:  time.Now().UTC(),
	})
	wantTrue(t, !replayed, "replaying same ResultHash must return false")
	sumAfterReplay, _ := h.mgr.StandingStore().LookupSubject(workerPubID)
	wantEq(t, sumAfterReplay.Accepted, sum5.Accepted, "Accepted unchanged on replay")
	wantEq(t, sumAfterReplay.Rejected, sum5.Rejected, "Rejected unchanged on replay")
	wantEq(t, sumAfterReplay.Breached, sum5.Breached, "Breached unchanged on replay")
	wantEq(t, sumAfterReplay.Incomplete, sum5.Incomplete, "Incomplete unchanged on replay")
}

package lifecycle

import (
	"reflect"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nexum/v3/nex"
)

func reviewFixture() (*model.TaskRecord, ReviewTransition) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	phase := now.Add(-time.Second)
	current := &model.TaskRecord{Name: "task", Generation: 2, ProtocolID: "protocol", ProtocolHead: "before", ReportHash: "report", Status: model.TaskStatusReported, PhaseEnteredAt: &phase, DissentPolicy: "block", RequiredWitnesses: []string{"first", "second"}, Reviews: []model.ReviewRecord{{Witness: "first", Attestation: &nex.ExecutionAttestation{ModelID: "prior"}}}}
	commit := ReviewCommit{TaskName: "task", Caller: "second", ActorID: "second-id", Scope: "scope", ProtocolID: "protocol", ReportHash: "report", AssessmentHash: nex.Hash("fix"), Generation: 2, Height: 4, Dissent: true, Attestation: &nex.ExecutionAttestation{ModelID: "model"}}
	return current, ReviewTransition{Expected: VersionOf(current), Commit: commit, Receipt: ReviewReceipt{ProtocolID: commit.ProtocolID, ReportHash: commit.ReportHash, Head: "after", CommitHash: nex.Hash(commit), Generation: commit.Generation, Height: commit.Height, Dissent: commit.Dissent}, Record: model.ReviewRecord{Assessment: "fix", ProtocolVersion: 3, ChallengeAssessment: "responding", ReviewSeverity: nex.SeverityBlocking}, Now: now, Automatic: true}
}

func TestApplyReviewDetachedProjectionAndReplay(t *testing.T) {
	current, in := reviewFixture()
	before := model.CloneTask(current)
	result, err := ApplyReview(current, in)
	if err != nil {
		t.Fatal(err)
	}
	got := result.Task
	if got.Status != model.TaskStatusReviewed || got.AttemptHeight != 5 || got.ProtocolHead != "after" || got.ProtocolVersion != 3 || got.ChallengeCount != 1 || got.PhaseDurationsMs[model.TaskStatusReported] != 1000 || result.Settlement != reviewpolicy.Rework {
		t.Fatalf("bad projection: %+v", result)
	}
	review := got.Reviews[1]
	if review.Witness != "second" || review.WitnessID != "second-id" || review.AssessmentHash != in.Commit.AssessmentHash || review.ReceiptHash != "after" || !review.Timestamp.Equal(in.Now) || got.PriorSplitCalibration != "@second: fix" || got.PriorSplitGeneration != 2 {
		t.Fatalf("review/calibration changed: %+v", got)
	}
	if _, err := ApplyReview(got, in); err == nil {
		t.Fatal("replayed receipt accepted")
	}
	replay := in
	replay.Expected = VersionOf(got)
	if _, err := ApplyReview(got, replay); err == nil {
		t.Fatal("duplicate witness accepted with refreshed version")
	}
	got.Reviews[0].Attestation.ModelID = "changed"
	got.Reviews[1].Attestation.ModelID = "changed"
	got.RequiredWitnesses[0] = "changed"
	got.PriorSplitApprovers[0] = "changed"
	if !reflect.DeepEqual(current, before) || in.Commit.Attestation.ModelID != "model" {
		t.Fatal("projection aliases mutable input")
	}
}

func TestApplyReviewRejectsStaleAndMismatchedReceipts(t *testing.T) {
	for name, mutate := range map[string]func(*model.TaskRecord, *ReviewTransition){
		"generation":         func(c *model.TaskRecord, _ *ReviewTransition) { c.Generation++ },
		"head":               func(c *model.TaskRecord, _ *ReviewTransition) { c.ProtocolHead = "new" },
		"status":             func(c *model.TaskRecord, _ *ReviewTransition) { c.Status = model.TaskStatusCancelled },
		"task":               func(c *model.TaskRecord, _ *ReviewTransition) { c.Name = "other" },
		"protocol":           func(c *model.TaskRecord, _ *ReviewTransition) { c.ProtocolID = "other" },
		"report":             func(c *model.TaskRecord, _ *ReviewTransition) { c.ReportHash = "other" },
		"receipt height":     func(_ *model.TaskRecord, in *ReviewTransition) { in.Receipt.Height++ },
		"receipt generation": func(_ *model.TaskRecord, in *ReviewTransition) { in.Receipt.Generation++ },
		"receipt dissent":    func(_ *model.TaskRecord, in *ReviewTransition) { in.Receipt.Dissent = false },
		"receipt head":       func(_ *model.TaskRecord, in *ReviewTransition) { in.Receipt.Head = "" },
		"caller":             func(_ *model.TaskRecord, in *ReviewTransition) { in.Commit.Caller = "other" },
		"actor":              func(_ *model.TaskRecord, in *ReviewTransition) { in.Commit.ActorID = "other" },
		"assessment":         func(_ *model.TaskRecord, in *ReviewTransition) { in.Commit.AssessmentHash = "other" },
		"attestation":        func(_ *model.TaskRecord, in *ReviewTransition) { in.Commit.Attestation.ModelID = "other" },
		"clock":              func(_ *model.TaskRecord, in *ReviewTransition) { in.Now = time.Time{} },
	} {
		t.Run(name, func(t *testing.T) {
			current, in := reviewFixture()
			mutate(current, &in)
			before := model.CloneTask(current)
			if _, err := ApplyReview(current, in); err == nil {
				t.Fatal("invalid receipt accepted")
			}
			if !reflect.DeepEqual(current, before) {
				t.Fatal("rejected transition changed current state")
			}
		})
	}
}

func TestChallengeSplitAndCap(t *testing.T) {
	current, in := reviewFixture()
	current.Reviews = append(current.Reviews, model.ReviewRecord{Witness: "second", Dissent: true})
	before := model.CloneTask(current)
	got, err := ApplyChallenge(current, "first", "response", 1, in.Now)
	if err != nil || got.ChallengeCount != 1 || got.Reviews[0].ChallengeAssessment != "response" || got.ProtocolHead != current.ProtocolHead || got.AttemptHeight != current.AttemptHeight {
		t.Fatalf("challenge: %+v %v", got, err)
	}
	if !reflect.DeepEqual(current, before) {
		t.Fatal("challenge mutated current state")
	}
	if _, err = ApplyChallenge(got, "second", "again", 1, in.Now); err == nil {
		t.Fatal("challenge cap bypassed")
	}
	if _, err = ApplyChallenge(current, "missing", "response", 1, in.Now); err == nil {
		t.Fatal("unrecorded witness challenged")
	}
	if _, err = ApplyChallenge(current, "first", "", 1, in.Now); err == nil {
		t.Fatal("empty duplicate accepted")
	}
	current.Reviews[1].Dissent = false
	if _, err = ApplyChallenge(current, "first", "response", 1, in.Now); err == nil {
		t.Fatal("non-split challenge accepted")
	}
}

func TestApplyReview_InfraRetryVsCodeReworkCounters(t *testing.T) {
	cur, in := reviewFixture()
	cur.Generation = 1
	in.Expected = VersionOf(cur)
	in.Commit.Generation = 1
	in.Receipt.Generation = 1
	in.Receipt.CommitHash = nex.Hash(in.Commit)
	in.Record.Assessment = "fail-closed dissent: remote verifier execution failed (SSO credential expired)"
	in.Commit.AssessmentHash = nex.Hash(in.Record.Assessment)
	in.Receipt.CommitHash = nex.Hash(in.Commit)

	res, err := ApplyReview(cur, in)
	if err != nil {
		t.Fatalf("ApplyReview(infra) error = %v", err)
	}
	if res.Settlement != reviewpolicy.InfraRetry {
		t.Fatalf("settlement = %s, want %s", res.Settlement, reviewpolicy.InfraRetry)
	}
	if res.Task.InfraRetryCount != 1 || res.Task.CodeReworkCount != 0 {
		t.Fatalf("counters = (%d infra, %d code), want (1, 0)", res.Task.InfraRetryCount, res.Task.CodeReworkCount)
	}

	// Exhaust default infra retry budget (3) without mutating CodeReworkCount.
	cur2, in2 := reviewFixture()
	cur2.Generation = 4
	cur2.InfraRetryCount = 3
	in2.Expected = VersionOf(cur2)
	in2.Commit.Generation = 4
	in2.Receipt.Generation = 4
	in2.Record.Assessment = "fail-closed dissent: remote verifier execution failed"
	in2.Commit.AssessmentHash = nex.Hash(in2.Record.Assessment)
	in2.Receipt.CommitHash = nex.Hash(in2.Commit)
	res2, err := ApplyReview(cur2, in2)
	if err != nil {
		t.Fatalf("ApplyReview(infra exhausted) error = %v", err)
	}
	if res2.Settlement != reviewpolicy.Exhausted {
		t.Fatalf("infra exhausted settlement = %s, want %s", res2.Settlement, reviewpolicy.Exhausted)
	}
	if res2.Task.InfraRetryCount != 3 || res2.Task.CodeReworkCount != 0 {
		t.Fatalf("exhausted infra counters = (%d, %d), want (3, 0)", res2.Task.InfraRetryCount, res2.Task.CodeReworkCount)
	}

	// Genuine code dissent at Gen=4 with InfraRetryCount=3 uses CodeReworkCount=0->1 and returns Rework.
	cur3, in3 := reviewFixture()
	cur3.Generation = 4
	cur3.InfraRetryCount = 3
	cur3.CodeReworkCount = 0
	in3.Expected = VersionOf(cur3)
	in3.Commit.Generation = 4
	in3.Receipt.Generation = 4
	in3.Record.Assessment = "assertion failure in unit tests"
	in3.Commit.AssessmentHash = nex.Hash(in3.Record.Assessment)
	in3.Receipt.CommitHash = nex.Hash(in3.Commit)
	res3, err := ApplyReview(cur3, in3)
	if err != nil {
		t.Fatalf("ApplyReview(code after infra) error = %v", err)
	}
	if res3.Settlement != reviewpolicy.Rework {
		t.Fatalf("code after infra settlement = %s, want %s", res3.Settlement, reviewpolicy.Rework)
	}
	if res3.Task.InfraRetryCount != 3 || res3.Task.CodeReworkCount != 1 {
		t.Fatalf("code after infra counters = (%d, %d), want (3, 1)", res3.Task.InfraRetryCount, res3.Task.CodeReworkCount)
	}

	// Explicit InfraRetryBudget and MaxRework overrides are respected, and spec defects remain Renegotiate.
	cur4, in4 := reviewFixture()
	cur4.InfraRetryCount = 1
	in4.Expected = VersionOf(cur4)
	in4.InfraRetryBudget = 1
	in4.Record.Assessment = "code_sync unpack failed: missing Deliverable Git Worktree"
	in4.Commit.AssessmentHash = nex.Hash(in4.Record.Assessment)
	in4.Receipt.CommitHash = nex.Hash(in4.Commit)
	res4, err := ApplyReview(cur4, in4)
	if err != nil {
		t.Fatalf("ApplyReview(custom infra budget) error = %v", err)
	}
	if res4.Settlement != reviewpolicy.Exhausted {
		t.Fatalf("custom infra budget settlement = %s, want %s", res4.Settlement, reviewpolicy.Exhausted)
	}

	cur5, in5 := reviewFixture()
	cur5.ReportOutcome = nex.WorkSpecDefect
	cur5.InfraRetryCount = 3
	in5.Expected = VersionOf(cur5)
	in5.Record.Assessment = "fail-closed dissent: remote verifier execution failed"
	in5.Commit.AssessmentHash = nex.Hash(in5.Record.Assessment)
	in5.Receipt.CommitHash = nex.Hash(in5.Commit)
	res5, err := ApplyReview(cur5, in5)
	if err != nil {
		t.Fatalf("ApplyReview(spec defect) error = %v", err)
	}
	if res5.Settlement != reviewpolicy.Renegotiate {
		t.Fatalf("spec defect settlement = %s, want %s", res5.Settlement, reviewpolicy.Renegotiate)
	}
}

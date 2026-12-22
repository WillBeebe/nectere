package reviewpolicy

import (
	"errors"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestIsInfraFailure(t *testing.T) {
	tests := []struct {
		name    string
		task    *model.TaskRecord
		reviews []model.ReviewRecord
		want    bool
	}{
		{
			name: "nil task",
			want: false,
		},
		{
			name: "failed_safely rpc context deadline exceeded",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "rpc error: code = DeadlineExceeded desc = context deadline exceeded",
			},
			want: true,
		},
		{
			name: "failed_safely WaitForConversationFullyIdle timeout",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "worker stalled in WaitForConversationFullyIdle after 900s",
			},
			want: true,
		},
		{
			name: "failed_safely SSO credential expired error",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "SSO credential expired; authentication handshake failed",
			},
			want: true,
		},
		{
			name: "failed_safely code_sync commit not materialized",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "code_sync abort: commit-not-materialized on remote host",
			},
			want: true,
		},
		{
			name: "dissent review code_sync missing Deliverable Git Worktree",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "code_sync unpack failed: missing Deliverable Git Worktree on host"},
			},
			want: true,
		},
		{
			name: "dissent review remote verifier fail-closed execution failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "fail-closed dissent: remote verifier execution failed (exit status 1)"},
			},
			want: true,
		},
		{
			name: "genuine code dissent stays code rework",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "unit test TestFoo failed: expected 3 got 2"},
			},
			want: false,
		},
		{
			name: "failed_safely non-infra test failure stays code rework",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "go test ./internal/swarm failed on assertion mismatch",
			},
			want: false,
		},
		{
			name: "spec defect overrides infra patterns",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkSpecDefect,
				ReportSummary: "context deadline exceeded because spec requires impossible 0ms SLA",
			},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "fail-closed dissent: remote verifier execution failed"},
			},
			want: false,
		},
		{
			name: "approving review with infra words is not infra dissent",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: false, Assessment: "LGTM even after previous context deadline exceeded"},
			},
			want: false,
		},
		{
			name: "mixed infra dissent and genuine code dissent stays code rework",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "fail-closed dissent: remote verifier execution failed"},
				{Witness: "v2", Dissent: true, Assessment: "nil pointer dereference in HandleSettlement"},
			},
			want: false,
		},
		{
			name: "code review mentioning WaitForConversationFullyIdle symbol is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "WaitForConversationFullyIdle caller ignores returned error"},
			},
			want: false,
		},
		{
			name: "code review mentioning code_sync unpacker bug is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "missing unit test in code_sync unpacker"},
			},
			want: false,
		},
		{
			name: "failed_safely git index.lock contention is infra failure",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "git add failed due to existing index.lock in worktree upper24",
			},
			want: true,
		},
		{
			name: "dissent quoting git index.lock File exists is infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "fatal: Unable to create '/repo/.git/worktrees/upper20/index.lock': File exists."},
			},
			want: true,
		},
		{
			name: "code review mentioning index.lock symbol on completed task is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "cleanup helper should guard against stale index.lock files"},
			},
			want: false,
		},
		{
			name: "failed_safely mentioning worktree index lock (with space) is infra failure",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "git commit could not acquire the worktree index lock",
			},
			want: true,
		},
		{
			name: "code review mentioning index lock on completed task is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "document index lock contention in README"},
			},
			want: false,
		},
		{
			name: "LLM review prose citing context deadline exceeded is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "Bug in retry.go: context deadline exceeded is swallowed without returning an error"},
			},
			want: false,
		},
		{
			name: "LLM review prose citing SSO credential expired is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "Missing auth refresh when SSO credential expired is returned by backend"},
			},
			want: false,
		},
		{
			name: "LLM review prose citing WaitForConversationFullyIdle error is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "Test coverage missing for WaitForConversationFullyIdle timeout and rpc failure paths"},
			},
			want: false,
		},
		{
			name: "LLM review prose citing code_sync failed branch is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "The code_sync failed error branch in daemon_handler.go drops commit-not-materialized context"},
			},
			want: false,
		},
		{
			name: "LLM review prose starting with remote verifier discussion is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "Remote verifier timeout handling in dispatcher has an off-by-one bug"},
			},
			want: false,
		},
		{
			name: "LLM review prose citing transport is closing is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "Client does not retry on transport is closing or connection reset by peer"},
			},
			want: false,
		},
		{
			name: "LLM review prose citing missing Deliverable Git Worktree is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "Missing Deliverable Git Worktree assertion in unit test"},
			},
			want: false,
		},
		{
			name: "unparseable verifier JSON quoting deadline exceeded is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "fail-closed dissent: unparseable verifier response (raw: context deadline exceeded)"},
			},
			want: false,
		},
		{
			name: "LLM failed_safely prose citing infra keywords is not infra failure",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "Blocked implementing SSO credential rotation test: mock context deadline exceeded fixture missing",
			},
			want: false,
		},
		{
			name: "LLM failed_safely prose citing index.lock fixture is not infra failure",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "Stopped safely: cannot reproduce stale index.lock test fixture in unit test",
			},
			want: false,
		},
		{
			name: "harness packet_mesh review dissent is infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "fail-closed dissent: packet_mesh artifact verification failed: sha256 mismatch"},
			},
			want: true,
		},
		{
			name: "harness packet_mesh remote worker failure is infra failure",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "remote worker packet_mesh artifact verification failed: stream truncated",
			},
			want: true,
		},
		{
			name: "structured gRPC Unavailable error on review is infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "rpc error: code = Unavailable desc = upstream reset"},
			},
			want: true,
		},
		{
			name: "non-infra gRPC InvalidArgument error on review is not infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "rpc error: code = InvalidArgument desc = bad request field"},
			},
			want: false,
		},
		{
			name: "structured infra_failure prefix is infra failure",
			task: &model.TaskRecord{ReportOutcome: nex.WorkCompleted},
			reviews: []model.ReviewRecord{
				{Witness: "v1", Dissent: true, Assessment: "infra_failure: host disk full during checkout"},
			},
			want: true,
		},
		{
			name: "harness apply reverse work_report code_sync failed_safely is infra failure",
			task: &model.TaskRecord{
				ReportOutcome: nex.WorkFailedSafely,
				ReportSummary: "apply reverse work_report code_sync failed: missing completed transfer",
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsInfraFailure(tc.task, tc.reviews); got != tc.want {
				t.Fatalf("IsInfraFailure() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDecideSettlementInfraBudgetAndOverrides(t *testing.T) {
	infraTask := func(infraCount, codeCount int, gen uint64) *model.TaskRecord {
		return &model.TaskRecord{
			Name:              "task",
			DissentPolicy:     "block",
			Generation:        gen,
			InfraRetryCount:   infraCount,
			CodeReworkCount:   codeCount,
			RequiredWitnesses: []string{"w1"},
			ReportOutcome:     nex.WorkFailedSafely,
			ReportSummary:     "context deadline exceeded during remote run",
			Reviews: []model.ReviewRecord{
				{Witness: "w1", Dissent: true, Assessment: "worker failed_safely: context deadline exceeded"},
			},
		}
	}
	codeTask := func(infraCount, codeCount int, gen uint64) *model.TaskRecord {
		return &model.TaskRecord{
			Name:              "task",
			DissentPolicy:     "block",
			Generation:        gen,
			InfraRetryCount:   infraCount,
			CodeReworkCount:   codeCount,
			RequiredWitnesses: []string{"w1"},
			ReportOutcome:     nex.WorkCompleted,
			Reviews: []model.ReviewRecord{
				{Witness: "w1", Dissent: true, Assessment: "missing edge-case check"},
			},
		}
	}

	// Default InfraRetryBudget (3) settles InfraRetry for counts 0,1,2 and Exhausted at 3.
	for count := 0; count < DefaultInfraRetryBudget; count++ {
		task := infraTask(count, 0, uint64(count+1))
		d := Evaluate(task, true, true, false)
		if got := DecideSettlement(task, d, true, 0); got != InfraRetry {
			t.Fatalf("infraCount=%d default settlement = %s, want %s", count, got, InfraRetry)
		}
	}
	exhaustedInfra := infraTask(DefaultInfraRetryBudget, 0, uint64(DefaultInfraRetryBudget+1))
	d := Evaluate(exhaustedInfra, true, true, false)
	if got := DecideSettlement(exhaustedInfra, d, true, 0); got != Exhausted {
		t.Fatalf("infraCount=%d default settlement = %s, want %s", DefaultInfraRetryBudget, got, Exhausted)
	}

	// After 3 infra retries, genuine code dissent still gets full DefaultMaxAutoRework (3) attempts.
	for codeCount := 0; codeCount < DefaultMaxAutoRework; codeCount++ {
		task := codeTask(DefaultInfraRetryBudget, codeCount, uint64(DefaultInfraRetryBudget+codeCount+1))
		d := Evaluate(task, true, true, false)
		if got := DecideSettlement(task, d, true, 0); got != Rework {
			t.Fatalf("after infra retries codeCount=%d settlement = %s, want %s", codeCount, got, Rework)
		}
	}
	exhaustedCode := codeTask(DefaultInfraRetryBudget, DefaultMaxAutoRework, uint64(DefaultInfraRetryBudget+DefaultMaxAutoRework+1))
	d = Evaluate(exhaustedCode, true, true, false)
	if got := DecideSettlement(exhaustedCode, d, true, 0); got != Exhausted {
		t.Fatalf("codeCount=%d settlement = %s, want %s", DefaultMaxAutoRework, got, Exhausted)
	}

	// Explicit overrides for maxRework and infraBudget are respected independently.
	if got := DecideSettlement(infraTask(1, 0, 2), Evaluate(infraTask(1, 0, 2), true, true, false), true, 3, 1); got != Exhausted {
		t.Fatalf("explicit infraBudget=1 at count=1 = %s, want %s", got, Exhausted)
	}
	if got := DecideSettlement(infraTask(3, 0, 4), Evaluate(infraTask(3, 0, 4), true, true, false), true, 1, 5); got != InfraRetry {
		t.Fatalf("explicit infraBudget=5 at count=3 = %s, want %s", got, InfraRetry)
	}
	if got := DecideSettlement(codeTask(0, 1, 2), Evaluate(codeTask(0, 1, 2), true, true, false), true, 1, 3); got != Exhausted {
		t.Fatalf("explicit maxRework=1 at count=1 = %s, want %s", got, Exhausted)
	}
	if got := DecideSettlement(codeTask(0, 3, 4), Evaluate(codeTask(0, 3, 4), true, true, false), true, 5, 1); got != Rework {
		t.Fatalf("explicit maxRework=5 at count=3 = %s, want %s", got, Rework)
	}
}

func TestDecisionAndSettlementMatrix(t *testing.T) {
	for _, tc := range []struct {
		name, policy                            string
		dissent, complete, v3, prior, automatic bool
		generation                              uint64
		outcome                                 nex.WorkOutcome
		want                                    Settlement
		ready, fast, first, blocking            bool
	}{
		{"pending approval", "block", false, false, false, false, true, 1, nex.WorkCompleted, Wait, false, false, false, false},
		{"default dissent waits", "", true, false, false, false, true, 1, nex.WorkCompleted, Wait, true, false, false, true},
		{"block dissent waits", "block", true, false, false, false, true, 1, nex.WorkCompleted, Wait, true, false, false, true},
		{"fast dissent", "block_fast", true, false, false, false, true, 1, nex.WorkCompleted, Rework, true, true, true, true},
		{"fast dissent only once", "block_fast", true, false, false, true, true, 1, nex.WorkCompleted, Rework, true, true, false, true},
		{"record dissent", "record", true, true, false, false, true, 1, nex.WorkCompleted, Accept, true, false, false, false},
		{"v3 blocking overrides record", "record", true, true, true, false, true, 1, nex.WorkCompleted, Rework, true, false, false, true},
		{"complete approval", "block", false, true, false, false, true, 1, nex.WorkCompleted, Accept, true, false, false, false},
		{"default rework boundary", "block", true, true, false, false, true, 2, nex.WorkCompleted, Rework, true, false, false, true},
		{"default rework boundary gen 3", "block", true, true, false, false, true, 3, nex.WorkCompleted, Rework, true, false, false, true},
		{"exhausted", "block", true, true, false, false, true, 4, nex.WorkCompleted, Exhausted, true, false, false, true},
		{"spec defect approved", "block", false, true, false, false, true, 9, nex.WorkSpecDefect, Renegotiate, true, false, false, false},
		{"spec defect partial approval wakes immediately", "block", false, false, false, false, true, 9, nex.WorkSpecDefect, Renegotiate, true, false, false, false},
		{"spec defect partial block dissent wakes immediately", "block", true, false, false, false, true, 9, nex.WorkSpecDefect, Renegotiate, true, false, false, true},
		{"spec defect partial record approval wakes immediately", "record", false, false, false, false, true, 9, nex.WorkSpecDefect, Renegotiate, true, false, false, false},
		{"spec defect partial manual ready for coordinator", "block", false, false, false, false, false, 9, nex.WorkSpecDefect, Manual, true, false, false, false},
		{"spec defect dissented", "block_fast", true, false, false, false, true, 9, nex.WorkSpecDefect, Renegotiate, true, true, true, true},
		{"manual", "block_fast", true, false, false, false, false, 1, nex.WorkCompleted, Manual, true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &model.TaskRecord{Generation: tc.generation, DissentPolicy: tc.policy, ReportOutcome: tc.outcome, RequiredWitnesses: []string{"first", "second"}, Reviews: []model.ReviewRecord{{Witness: "first", Dissent: tc.dissent, Assessment: "needs changes"}}}
			if tc.v3 {
				task.Reviews[0].ReviewSeverity = nex.SeverityBlocking
			}
			if tc.complete {
				task.Reviews = append(task.Reviews, model.ReviewRecord{Witness: "second"})
			}
			before := model.CloneTask(task)
			d := Evaluate(task, tc.dissent, tc.v3, tc.prior)
			if d.AllReviewed != tc.complete || d.ReadyForCoordinator != tc.ready || d.FastRejectReady != tc.fast || d.FirstBlockFastDissent != tc.first || d.AnyBlockingDissent != tc.blocking || DecideSettlement(task, d, tc.automatic, 0) != tc.want {
				t.Fatalf("decision=%+v settlement=%s, want %s", d, DecideSettlement(task, d, tc.automatic, 0), tc.want)
			}
			if !reflect.DeepEqual(task, before) {
				t.Fatal("policy mutated task")
			}
			if tc.complete && tc.dissent && (!d.Split || !reflect.DeepEqual(d.SplitApprovers, []string{"second"}) || !reflect.DeepEqual(d.SplitDissents, []string{"@first: needs changes"})) {
				t.Fatalf("split calibration changed: %+v", d)
			}
		})
	}
	partial := &model.TaskRecord{DissentPolicy: "block_fast", RequiredWitnesses: []string{"z", "a"}, Reviews: []model.ReviewRecord{{Witness: "outsider", Dissent: true}}}
	if FastRejectReady(partial) || !reflect.DeepEqual(MissingWitnesses(partial), []string{"@z", "@a"}) {
		t.Fatal("required witness membership/order changed")
	}
	if AllReviewed(nil) || FastRejectReady(nil) || MissingWitnesses(nil) != nil {
		t.Fatal("nil task readiness changed")
	}
}

func TestV3StagePolicyAndQuorumParity(t *testing.T) {
	defaultPolicy := nex.GradedReviewPolicy{MaxAllowedMajor: 3, BlockOnCritical: true}
	override := nex.GradedReviewPolicy{MaxAllowedMajor: 3}
	spec := nex.ProtocolSpecV3{ReviewPolicy: defaultPolicy, Stages: []nex.StageSpec{{ID: "default"}, {ID: "override", ReviewPolicy: &override}}}
	for _, tc := range []struct {
		stage         string
		severity      nex.ReviewSeverity
		approve, want bool
	}{
		{"default", nex.SeverityCritical, true, true}, {"override", nex.SeverityCritical, true, false}, {"override", nex.SeverityBlocking, false, true}, {"default", nex.SeverityAdvisory, false, true}, {"default", nex.SeverityMajor, true, false},
	} {
		got, err := StageReviewIsBlocking(spec, tc.stage, nex.GradedReview{Severity: tc.severity, Approve: tc.approve})
		if err != nil || got != tc.want {
			t.Fatalf("stage=%s severity=%s: %v %v", tc.stage, tc.severity, got, err)
		}
	}
	if _, err := StageReviewIsBlocking(spec, "missing", nex.GradedReview{}); !errors.Is(err, nex.ErrProtocolV3Stage) {
		t.Fatal(err)
	}
	if _, err := StageReviewIsBlocking(spec, "default", nex.GradedReview{Severity: "invalid"}); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatal(err)
	}
	makeReview := func(id, family string, approve bool, severity nex.ReviewSeverity) nex.GradedReview {
		return nex.GradedReview{ReviewerID: nex.Hash(id), ModelFamily: family, Approve: approve, Severity: severity, Score: .9}
	}
	a, b, c := makeReview("a", "anthropic", true, nex.SeverityMinor), makeReview("b", "google", true, nex.SeverityMinor), makeReview("c", "openai", false, nex.SeverityBlocking)
	blocked := makeReview("d", "google", false, nex.SeverityBlocking)
	sameFamily := makeReview("e", "anthropic", true, nex.SeverityMinor)
	q := nex.WitnessQuorum{RequiredM: 2, TotalN: 3, RequiredFamilies: 2, RequireStrictCrossFamily: true}
	for _, tc := range []struct {
		name    string
		reviews []nex.GradedReview
		want    nex.QuorumStatus
	}{
		{"pending", []nex.GradedReview{a}, nex.QuorumPending}, {"early accept", []nex.GradedReview{a, b}, nex.QuorumAccepted}, {"one failure", []nex.GradedReview{a, c}, nex.QuorumPending}, {"complete accept", []nex.GradedReview{a, b, c}, nex.QuorumAccepted},
		{"early reject", []nex.GradedReview{c, blocked}, nex.QuorumRejected}, {"diversity unreachable", []nex.GradedReview{a, sameFamily, c}, nex.QuorumRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := append([]nex.GradedReview(nil), tc.reviews...)
			got, err := EvaluateQuorum(&q, defaultPolicy, tc.reviews, " OPENAI ")
			want, nativeErr := q.EvaluateQuorumWithContext(tc.reviews, defaultPolicy, "openai")
			if err != nil || nativeErr != nil || !reflect.DeepEqual(got, want) || got.Status != tc.want {
				t.Fatalf("got=%+v err=%v native=%+v err=%v", got, err, want, nativeErr)
			}
			if !reflect.DeepEqual(before, tc.reviews) {
				t.Fatal("quorum mutated reviews")
			}
		})
	}
	if _, err := EvaluateQuorum(&q, defaultPolicy, []nex.GradedReview{a, a}, ""); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("duplicate reviewer accepted: %v", err)
	}
	if got, err := EvaluateQuorum(nil, defaultPolicy, nil, ""); err != nil || got.Status != nex.QuorumPending || got.Reason != "awaiting_reviews" {
		t.Fatalf("nil quorum: %+v %v", got, err)
	}
	if got, err := EvaluateQuorum(nil, defaultPolicy, []nex.GradedReview{a, b}, ""); err != nil || got.Status != nex.QuorumAccepted {
		t.Fatalf("all-review default quorum: %+v %v", got, err)
	}
}

func TestIsQuotaExhaustedReview(t *testing.T) {
	for _, tc := range []struct {
		name string
		text string
		want bool
	}{
		{
			name: "wrapped_500_wait_idle_resource_exhausted_429",
			text: `fail-closed dissent: remote verifier execution failed: rpc /exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle status 500: {"code":"internal","message":"internal: execution error: generating and executing: transport error (ResourceExhausted, HTTP 429): Individual quota reached. Resets in 1h3m17s.: RESOURCE_EXHAUSTED"}`,
			want: true,
		},
		{
			name: "remote_verifier_send_status_429",
			text: "fail-closed dissent: remote verifier SendUserCascadeMessage failed: status 429 Too Many Requests",
			want: true,
		},
		{
			name: "ordinary_code_review_mentioning_429_ignored",
			text: "Bug in retry handler: HTTP 429 and ResourceExhausted responses should increment backoff.",
			want: false,
		},
		{
			name: "non_quota_timeout_ignored",
			text: "fail-closed dissent: remote verifier execution failed: context deadline exceeded",
			want: false,
		},
		{
			name: "llm_review_quoting_worker_resource_exhausted_ignored",
			text: `VERIFY-RECEIPT name=s247 observed_bytes=0 receipt_ok=no Blocking dissent: worker never executed and reported "remote worker execution failed: rpc /exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle status 500: transport error (ResourceExhausted, HTTP 429): Individual quota reached."`,
			want: false,
		},
		{
			name: "code_sync_fail_closed_mentioning_429_ignored",
			text: "fail-closed dissent: remote verifier code_sync worktree unpack failed: HTTP 429 from mirror",
			want: false,
		},
		{
			name: "malformed_json_fail_closed_quoting_429_ignored",
			text: "fail-closed dissent: unparseable verifier response (raw: WaitForConversationFullyIdle RPC ResourceExhausted HTTP 429)",
			want: false,
		},
		{
			name: "empty_ignored",
			text: "   ",
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsQuotaExhaustedReview(tc.text); got != tc.want {
				t.Fatalf("IsQuotaExhaustedReview(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

func TestIsQuotaExhaustedWorkReport(t *testing.T) {
	const wrapped429 = `remote worker execution failed: rpc /exa.language_server_pb.LanguageServerService/WaitForConversationFullyIdle status 500: {"code":"internal","message":"transport error (ResourceExhausted, HTTP 429): Individual quota reached."}`
	for _, tc := range []struct {
		name    string
		summary string
		content string
		want    bool
	}{
		{name: "summary_wrapped_429", summary: wrapped429, want: true},
		{name: "content_wrapped_429", summary: "short summary", content: wrapped429, want: true},
		{name: "startcascade_429", summary: "remote worker StartCascade failed: status 429 Too Many Requests", want: true},
		{name: "prose_mentioning_429", summary: "Failed safely while auditing HTTP 429 handler: ResourceExhausted", want: false},
		{name: "index_lock_ignored", summary: "Failed safely due to existing index.lock", want: false},
		{name: "code_sync_429_ignored", summary: "remote worker reverse code_sync failed: HTTP 429", want: false},
		{name: "worktree_429_ignored", summary: "remote worker isolated git worktree setup failed: quota exceeded", want: false},
		{name: "non_quota_timeout_ignored", summary: "remote worker execution failed: context deadline exceeded", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsQuotaExhaustedWorkReport(tc.summary, tc.content); got != tc.want {
				t.Fatalf("IsQuotaExhaustedWorkReport(%q, %q) = %v, want %v", tc.summary, tc.content, got, tc.want)
			}
		})
	}
}

func TestClaudeQuotaRejectionOverComlink(t *testing.T) {
	const rejection = "rate limit rejected (five_hour)"
	const worker = "remote worker executor error: " + rejection
	const verifier = "fail-closed dissent: remote verifier execution failed: " + rejection
	if !IsQuotaExhaustedWorkReport(worker, "") || !IsQuotaExhaustedWorkReport("", worker) {
		t.Fatal("Claude's worker limit was not attributed to the provider")
	}
	if !IsQuotaExhaustedReview(verifier) {
		t.Fatal("Claude's verifier limit was not attributed to the provider")
	}
	if IsQuotaExhaustedWorkReport("review mentions "+worker, "") ||
		IsQuotaExhaustedWorkReport(worker+" packet_mesh", "") ||
		IsQuotaExhaustedReview("review mentions "+verifier) ||
		IsQuotaExhaustedReview(verifier+" code_sync") {
		t.Fatal("unrelated text must not charge the provider quota")
	}
}

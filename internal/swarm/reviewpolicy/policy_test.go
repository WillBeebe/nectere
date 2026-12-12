package reviewpolicy

import (
	"errors"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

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
		{"exhausted", "block", true, true, false, false, true, 3, nex.WorkCompleted, Exhausted, true, false, false, true},
		{"spec defect approved", "block", false, true, false, false, true, 9, nex.WorkSpecDefect, Renegotiate, true, false, false, false},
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

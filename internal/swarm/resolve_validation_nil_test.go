package swarm

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/fari5wave4/reviewsettle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestResolveValidationErrNilReviewSlotStateNoPanic(t *testing.T) {
	// Previously, resolveValidationErr eagerly evaluated rec.ReviewSlotState.SafetyHoldReason
	// inside a map literal, panicking on any validation error when ReviewSlotState was nil.
	cases := []struct {
		name    string
		rec     *TaskRecord
		req     ResolveTaskRequest
		valOut  reviewsettle.F5ResolveValidationOut
		wantSub string
	}{
		{
			name:    "err8_nil_review_slot_state",
			rec:     &TaskRecord{Name: "t1", HoldReason: "paused"},
			req:     ResolveTaskRequest{Outcome: "incomplete", Disposition: "retry"},
			valOut:  reviewsettle.F5ResolveValidationOut{ErrCode: 8},
			wantSub: "disposition and successor_specs require outcome accept, reject, or breach",
		},
		{
			name:    "err11_nil_review_slot_state_uses_hold_reason",
			rec:     &TaskRecord{Name: "t1", HoldReason: "manual_hold"},
			req:     ResolveTaskRequest{Outcome: "accept"},
			valOut:  reviewsettle.F5ResolveValidationOut{ErrCode: 11},
			wantSub: "manual_hold",
		},
		{
			name:    "err11_nil_record",
			rec:     nil,
			req:     ResolveTaskRequest{Outcome: "accept"},
			valOut:  reviewsettle.F5ResolveValidationOut{ErrCode: 11},
			wantSub: "blocked by safety hold",
		},
		{
			name: "err11_populated_safety_hold_reason",
			rec: &TaskRecord{
				Name:            "t1",
				HoldReason:      "fallback_hold",
				ReviewSlotState: &model.ReviewSlotTaskState{SafetyHoldReason: "slot_safety_gate"},
			},
			req:     ResolveTaskRequest{Outcome: "accept"},
			valOut:  reviewsettle.F5ResolveValidationOut{ErrCode: 11},
			wantSub: "slot_safety_gate",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := resolveValidationErr("t1", tc.req.Outcome, tc.req, tc.rec, nil, tc.valOut)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}

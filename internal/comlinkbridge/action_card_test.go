package comlinkbridge

import (
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestActionCardRejectsCoordinatorOnlyKindsAndSupportsHumanKinds(t *testing.T) {
	exp := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	coordinatorOnly := []struct{ name, kind string }{
		{"rework_exhausted", swarm.EscalationKindReworkExhausted},
		{"accord_deadlocked", swarm.EscalationKindAccordDeadlocked},
		{"spec_defect", swarm.EscalationKindSpecDefect},
		{"spec_defect_reported", swarm.EscalationKindSpecDefectReported},
		{"spec_defect_renegotiate", swarm.EscalationKindSpecDefectRenegotiate},
		{"spec_defect_renegotiate_case_trimmed", "  SPEC_DEFECT_RENEGOTIATE  "},
		{"accord_refused", swarm.EscalationKindAccordRefused},
		{"accord_hold", swarm.EscalationKindAccordHold},
		{"accord_renegotiate", swarm.EscalationKindAccordRenegotiate},
	}
	for _, tc := range coordinatorOnly {
		t.Run("reject_"+tc.name, func(t *testing.T) {
			check(t, len(defaultActionOptionsForKind(tc.kind)) == 0, "expected nil options for coordinator-only kind %q", tc.kind)
			check(t, commandHintForEvent(tc.kind, "ev-1") == "", "expected empty command hint for coordinator-only kind %q", tc.kind)
			_, err := BuildEscalationActionCard(swarm.EscalationEvent{
				SwarmID:  "swm-coord-only",
				EventID:  "ev-" + tc.name,
				Kind:     tc.kind,
				TaskName: "t_coord",
				Summary:  "Coordinator-only notice must not emit user card",
			}, "nonce-"+tc.name, exp)
			check(t, err != nil, "expected BuildEscalationActionCard(%q) to fail", tc.kind)
		})
	}

	humanKinds := []struct {
		kind      string
		wantFirst string
	}{
		{swarm.EscalationKindPendingPermission, "Approve"},
		{swarm.EscalationKindPendingQuestion, "Answer"},
		{swarm.EscalationKindEffectQuarantined, "Approve & Retry"},
		{swarm.EscalationKindBudgetThreshold, "Approve Extension"},
		{swarm.EscalationKindCustom, "Approve"},
	}
	for _, tc := range humanKinds {
		t.Run("human_"+tc.kind, func(t *testing.T) {
			opts := defaultActionOptionsForKind(tc.kind)
			check(t, len(opts) > 0 && opts[0].Label == tc.wantFirst, "defaultActionOptionsForKind(%q) = %+v, want first=%q", tc.kind, opts, tc.wantFirst)
			card, err := BuildEscalationActionCard(swarm.EscalationEvent{
				SwarmID:  "swm-human",
				EventID:  "ev-" + tc.kind,
				Kind:     tc.kind,
				TaskName: "t_human",
				Summary:  "Genuine human decision required",
			}, "nonce-"+tc.kind, exp)
			must(t, err)
			check(t, card.Kind == tc.kind && slices.Equal(card.Actions, opts), "card mismatch: kind=%q actions=%+v", card.Kind, card.Actions)
			wire, err := card.MarshalWire()
			must(t, err)
			parsed, isCard, err := ParseActionCardWire(wire)
			check(t, err == nil && isCard && len(parsed.Actions) > 0 && parsed.Actions[0].Label == tc.wantFirst, "ParseActionCardWire(%q): isCard=%v err=%v parsed=%+v", tc.kind, isCard, err, parsed)
		})
	}
}

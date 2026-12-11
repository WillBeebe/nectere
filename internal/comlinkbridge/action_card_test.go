package comlinkbridge

import (
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestActionCardSpecDefectLabels(t *testing.T) {
	wantOptions := []ActionOption{
		{ID: "approve", Label: "Approve Amendment", Style: "primary"},
		{ID: "deny", Label: "Reject / Halt", Style: "destructive"},
		{ID: "reply", Label: "Send guidance", Style: "default", RequiresText: true},
		{ID: "dismiss", Label: "Dismiss", Style: "default"},
	}
	cases := []struct{ name, kind, wantKind string }{
		{"spec_defect_const", swarm.EscalationKindSpecDefect, swarm.EscalationKindSpecDefect},
		{"spec_defect_reported", "spec_defect_reported", "spec_defect_reported"},
		{"spec_defect_renegotiate", "spec_defect_renegotiate", "spec_defect_renegotiate"},
		{"spec_defect_renegotiate_case_trimmed", "  SPEC_DEFECT_RENEGOTIATE  ", "spec_defect_renegotiate"},
	}
	exp := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			check(t, slices.Equal(defaultActionOptionsForKind(tc.kind), wantOptions), "defaultActionOptionsForKind(%q) mismatch", tc.kind)
			card, err := BuildEscalationActionCard(swarm.EscalationEvent{SwarmID: "swm-spec-defect", EventID: "ev-" + tc.name, Kind: tc.kind, TaskName: "t_spec", Summary: "Worker reported specification defect requiring amendment"}, "nonce-"+tc.name, exp)
			must(t, err)
			check(t, card.Kind == tc.wantKind && slices.Equal(card.Actions, wantOptions), "card mismatch: kind=%q actions=%+v", card.Kind, card.Actions)
			wire, err := card.MarshalWire()
			must(t, err)
			parsed, isCard, err := ParseActionCardWire(wire)
			check(t, err == nil && isCard && len(parsed.Actions) > 0 && parsed.Actions[0].Label == "Approve Amendment", "ParseActionCardWire(%q): isCard=%v err=%v parsed=%+v", tc.kind, isCard, err, parsed)
		})
	}
}

package comlinkbridge

import (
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

	cases := []struct {
		name     string
		kind     string
		wantKind string
	}{
		{
			name:     "spec_defect_const",
			kind:     swarm.EscalationKindSpecDefect,
			wantKind: swarm.EscalationKindSpecDefect,
		},
		{
			name:     "spec_defect_reported",
			kind:     "spec_defect_reported",
			wantKind: "spec_defect_reported",
		},
		{
			name:     "spec_defect_renegotiate",
			kind:     "spec_defect_renegotiate",
			wantKind: "spec_defect_renegotiate",
		},
		{
			name:     "spec_defect_renegotiate_case_trimmed",
			kind:     "  SPEC_DEFECT_RENEGOTIATE  ",
			wantKind: "spec_defect_renegotiate",
		},
	}

	exp := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := defaultActionOptionsForKind(tc.kind)
			if len(opts) != len(wantOptions) {
				t.Fatalf("defaultActionOptionsForKind(%q) returned %d options, want %d: %+v", tc.kind, len(opts), len(wantOptions), opts)
			}
			for i := range wantOptions {
				if opts[i] != wantOptions[i] {
					t.Fatalf("defaultActionOptionsForKind(%q)[%d] = %+v, want %+v", tc.kind, i, opts[i], wantOptions[i])
				}
			}

			card, err := BuildEscalationActionCard(swarm.EscalationEvent{
				SwarmID:  "swm-spec-defect",
				EventID:  "ev-" + tc.name,
				Kind:     tc.kind,
				TaskName: "t_spec",
				Summary:  "Worker reported specification defect requiring amendment",
			}, "nonce-"+tc.name, exp)
			if err != nil {
				t.Fatalf("BuildEscalationActionCard(%q): %v", tc.kind, err)
			}
			if card.Kind != tc.wantKind {
				t.Fatalf("card.Kind = %q, want %q", card.Kind, tc.wantKind)
			}
			if len(card.Actions) != len(wantOptions) || card.Actions[0] != wantOptions[0] {
				t.Fatalf("card.Actions = %+v, want %+v", card.Actions, wantOptions)
			}

			wire, err := card.MarshalWire()
			if err != nil {
				t.Fatalf("MarshalWire(%q): %v", tc.kind, err)
			}
			parsed, isCard, err := ParseActionCardWire(wire)
			if err != nil || !isCard {
				t.Fatalf("ParseActionCardWire(%q) failed: isCard=%v err=%v", tc.kind, isCard, err)
			}
			if len(parsed.Actions) == 0 || parsed.Actions[0].Label != "Approve Amendment" {
				t.Fatalf("parsed.Actions = %+v, expected Approve Amendment primary option", parsed.Actions)
			}
		})
	}
}

package scriptum

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestFariCitationReplay(t *testing.T) {
	const base = "delay = 5"
	keys := []nex.Identity{draftKey(t), draftKey(t), draftKey(t)}
	r := newTestDraft(t, base, keys...)
	pins := slices.Clone(r.d.plan.Writers[:2])
	if pins[0].ID() > pins[1].ID() {
		slices.Reverse(pins)
	}
	scope := FariScope{Draft: r.d.ledger, Writers: [2]string{pins[0].ID(), pins[1].ID()}}
	ref := Citation{Swarm: "s", Call: "call", Scope: scope}
	end, err := fari.New(ref.Call, scope.Bundle(ref.Swarm), pins[0], pins[1])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := end.Sign(keys[1], "say", []uint16{12345, 65432}, ""); err != nil {
		t.Fatal(err)
	}
	turn, _ := end.Last()
	ref.Node, _ = end.Decision(turn.ID)
	e := Edit{Revision: r.Read().Revision, Offset: 8, Before: "5", After: "250", Reason: "Use the agreed delay"}
	for name, mutate := range map[string]func(*Citation){
		"signature":          func(c *Citation) { c.Node.Signature = slices.Clone(c.Node.Signature); c.Node.Signature[0] ^= 1 },
		"unrelated decision": func(c *Citation) { c.Scope.Decision = digest("different") },
		"another session":    func(c *Citation) { c.Call = "another call" },
		"wrong scope":        func(c *Citation) { c.Scope.Draft = digest("another draft") },
		"swapped signers":    func(c *Citation) { slices.Reverse(c.Scope.Writers[:]) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := ref
			mutate(&bad)
			if _, err := r.Propose(keys[0], e, &bad, false); !errors.Is(err, ErrMismatch) {
				t.Fatalf("bad citation: %v", err)
			}
			if r.Read().Revision != e.Revision {
				t.Fatal("bad citation advanced revision")
			}
		})
	}
	if _, err := r.Propose(keys[2], e, &ref, false); !errors.Is(err, ErrMismatch) {
		t.Fatal("non-participant cited private message", err)
	}
	head, err := r.Propose(keys[0], e, &ref, false)
	if err != nil {
		t.Fatal(err)
	}
	sub := replaySeal(t, r, keys)
	got, err := Replay(base, head, sub.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	if got.Decisions[got.Spans[len(got.Spans)-1].Decision].FariID != turn.ID {
		t.Fatal("verified frame detached from edit")
	}
	var ev evidence
	if err := json.Unmarshal([]byte(sub.Evidence), &ev); err != nil {
		t.Fatal(err)
	}
	raw := string(ev.Streams[r.d.plan.Writers[0].ID()].Checkpoints[0].ChunkBytes)
	if strings.Contains(raw, "\"tokens\"") || strings.Contains(raw, "\"salt\"") || !strings.Contains(raw, "\"fari\"") {
		t.Fatal("evidence should disclose only the commitment")
	}
	if strings.Contains(raw, "\"protocol\"") {
		t.Fatal("legacy v0 citation should omit empty protocol field")
	}
}

func TestFariCitationReplayV1(t *testing.T) {
	const base = "delay = 5"
	keys := []nex.Identity{draftKey(t), draftKey(t), draftKey(t)}
	r := newTestDraft(t, base, keys...)
	pins := slices.Clone(r.d.plan.Writers[:2])
	if pins[0].ID() > pins[1].ID() {
		slices.Reverse(pins)
	}
	scope := FariScope{Draft: r.d.ledger, Writers: [2]string{pins[0].ID(), pins[1].ID()}}
	ref := Citation{Protocol: fari.ProtocolV1, Swarm: "s", Call: "call-v1", Scope: scope}
	endV1, err := fari.NewV1(ref.Call, scope.Bundle(ref.Swarm), pins[0], pins[1])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := endV1.Sign(keys[1], "say", slices.Repeat([]uint16{65535}, fari.MaxTokensV1), ""); err != nil {
		t.Fatal(err)
	}
	turn, _ := endV1.Last()
	ref.Node, _ = endV1.Decision(turn.ID)
	e := Edit{Revision: r.Read().Revision, Offset: 8, Before: "5", After: "250", Reason: "Use the agreed v1 delay"}

	for name, mutate := range map[string]func(*Citation){
		"empty protocol on v1": func(c *Citation) { c.Protocol = "" },
		"v0 protocol on v1":    func(c *Citation) { c.Protocol = fari.ProtocolV0 },
		"unknown protocol":     func(c *Citation) { c.Protocol = "fari/stream/v2" },
		"signature":            func(c *Citation) { c.Node.Signature = slices.Clone(c.Node.Signature); c.Node.Signature[0] ^= 1 },
		"swapped signers":      func(c *Citation) { slices.Reverse(c.Scope.Writers[:]) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := ref
			mutate(&bad)
			if _, err := r.Propose(keys[0], e, &bad, false); !errors.Is(err, ErrMismatch) {
				t.Fatalf("bad v1 citation: %v", err)
			}
		})
	}
	// A v0 node tagged as v1 must also fail.
	endV0, err := fari.New(ref.Call, scope.Bundle(ref.Swarm), pins[0], pins[1])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := endV0.Sign(keys[1], "say", []uint16{1}, ""); err != nil {
		t.Fatal(err)
	}
	turnV0, _ := endV0.Last()
	v0AsV1 := ref
	v0AsV1.Node, _ = endV0.Decision(turnV0.ID)
	if _, err := r.Propose(keys[0], e, &v0AsV1, false); !errors.Is(err, ErrMismatch) {
		t.Fatalf("v0 node accepted with v1 protocol tag: %v", err)
	}

	head, err := r.Propose(keys[0], e, &ref, false)
	if err != nil {
		t.Fatal(err)
	}
	sub := replaySeal(t, r, keys)
	got, err := Replay(base, head, sub.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	if got.Decisions[got.Spans[len(got.Spans)-1].Decision].FariID != turn.ID {
		t.Fatal("verified v1 frame detached from edit")
	}
}

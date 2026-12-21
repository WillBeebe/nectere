package scriptum

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/WillBeebe/nectere/v2/codex"
	"github.com/WillBeebe/nexum/v3/nex"
)

type cutFixture struct {
	plan    RingPlan
	draft   *RingDraft
	writers []nex.Identity
	records []codex.Record
	nodes   map[string]*codex.Node
}

func newCutFixture(t *testing.T, base string, edits ...Edit) *cutFixture {
	t.Helper()
	f := &cutFixture{nodes: make(map[string]*codex.Node)}
	f.plan = RingPlan{
		Nonce: "round", Path: "policy.go", Base: digest(base), TaskID: nex.Hash("task"), Generation: 1,
		Witness: draftPublic(t, draftKey(t)),
	}
	for range edits {
		key := draftKey(t)
		f.writers = append(f.writers, key)
		f.plan.Writers = append(f.plan.Writers, draftPublic(t, key))
	}
	var hosts [5]nex.Identity
	for i := range hosts {
		hosts[i] = draftKey(t)
		f.plan.Hosts = append(f.plan.Hosts, codex.Host{Key: draftPublic(t, hosts[i]), Domain: fmt.Sprintf("host%d", i)})
	}
	d, err := NewRingDraft(f.plan, base)
	if err != nil {
		t.Fatal(err)
	}
	f.draft = d
	for _, key := range hosts {
		node, err := NewRingNode(d, key)
		if err != nil {
			t.Fatal(err)
		}
		f.nodes[node.ID()] = node
	}
	for i, e := range edits {
		e.Revision, e.Reason = d.Session(), fmt.Sprintf("change %d", i)
		r, err := d.Sign(f.writers[i], e)
		if err != nil {
			t.Fatal(err)
		}
		f.records = append(f.records, r)
	}
	return f
}

// Exercise the actual storage and fetch handlers with a fixed transport identity.
func (f *cutFixture) from(n *codex.Node) codex.Call {
	return func(_ context.Context, peer string, raw []byte) ([]byte, error) {
		return f.nodes[peer].Handle(n.ID(), raw)
	}
}

func (f *cutFixture) replicate(t *testing.T) []codex.Entry {
	t.Helper()
	n := f.nodes[f.plan.Hosts[0].Key.ID()]
	entries, err := n.Replicate(t.Context(), f.records, f.from(n))
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func (f *cutFixture) seals(t *testing.T, revision string) map[string][]byte {
	t.Helper()
	seals := make(map[string][]byte)
	for i, key := range f.writers {
		sig, err := f.draft.Confirm(key, revision)
		if err != nil {
			t.Fatal(err)
		}
		seals[f.records[i].Writer] = sig
	}
	return seals
}

func TestRingDraftAdjacentEditsAndEndpointInserts(t *testing.T) {
	const base = "abcdef\n"
	f := newCutFixture(t, base,
		Edit{Offset: 1, Before: "bc", After: "β"},
		Edit{Offset: 1, After: "<"},
		Edit{Offset: 3, After: ">"},
		Edit{Offset: 3, Before: "d", After: "D"},
		Edit{Offset: 5, Before: "f"},
	)
	entries := f.replicate(t)
	view, err := f.draft.Review(entries)
	if err != nil || view.Text != "a<β>De\n" || len(view.Conflicts) != 0 || len(view.Decisions) != 5 {
		t.Fatalf("review: %+v, %v", view, err)
	}
	// An untouched byte has no author. The deleted byte leaves a decision only.
	want := []string{"", f.records[1].Writer, f.records[0].Writer, f.records[0].Writer, f.records[2].Writer, f.records[3].Writer, "", ""}
	cursor := 0
	for _, span := range view.Spans {
		if span.Start != cursor || span.End <= cursor || span.End > len(want) || view.Decisions[span.Decision].Author != span.Author {
			t.Fatalf("bad attribution: %+v", span)
		}
		for ; cursor < span.End; cursor++ {
			if want[cursor] != span.Author {
				t.Fatalf("byte %d: got author %q, want %q", cursor, span.Author, want[cursor])
			}
		}
	}
	if cursor != len(want) {
		t.Fatalf("missing attribution after byte %d", cursor)
	}
	seals := f.seals(t, view.Revision)
	sub, err := f.draft.Seal(entries, seals)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, n := range f.nodes {
		total += n.Stored()
		got, err := n.Gather(t.Context(), f.from(n))
		if err != nil {
			t.Fatal(err)
		}
		other, err := f.draft.Seal(got, seals)
		if err != nil || other != sub {
			t.Fatalf("host %s did not converge: %v", n.ID(), err)
		}
	}
	if total != 3*len(entries) {
		t.Fatalf("got %d stored copies", total)
	}
	replay, err := ReplayRing(f.plan, base, view.Revision, sub)
	view.Sealed = true
	if err != nil || !reflect.DeepEqual(view, replay) {
		t.Fatalf("replay disagrees: %+v, %v", replay, err)
	}
}

func TestRingDraftWithholdsConnectedOverlapsAndSameGap(t *testing.T) {
	f := newCutFixture(t, "abcdefgh\n",
		Edit{Before: "ab", After: "A"},
		Edit{Offset: 1, Before: "bcd", After: "B"},
		Edit{Offset: 3, Before: "de", After: "C"},
		Edit{Offset: 2, After: "inside"},
		Edit{Offset: 6, After: "X"},
		Edit{Offset: 6, After: "Y"},
		Edit{Offset: 5, After: "!"},
		Edit{Offset: 7, Before: "h", After: "H"},
	)
	entries := f.replicate(t)
	view, err := f.draft.Review(entries)
	if err != nil || view.Text != "abcde!fgH\n" || len(view.Conflicts) != 6 || len(view.Pending) != 6 {
		t.Fatalf("review: %+v, %v", view, err)
	}
	for _, r := range f.records[:6] {
		var event ringEvent
		if err := json.Unmarshal(r.Body, &event); err != nil {
			t.Fatal(err)
		}
		if id := event.Node.ID(); !slices.Contains(view.Conflicts, id) || view.Pending[id] != event.Edit {
			t.Fatalf("missing conflict for %s", r.Writer)
		}
	}
	slices.Reverse(entries)
	if reversed, err := f.draft.Review(entries); err != nil || !reflect.DeepEqual(view, reversed) {
		t.Fatalf("arrival order changed review: %v", err)
	}
	if _, err := f.draft.Seal(entries, f.seals(t, view.Revision)); !errors.Is(err, ErrConflict) {
		t.Fatalf("unresolved cut: %v", err)
	}
}

func TestRingDraftRejectsTampering(t *testing.T) {
	const base = "ab"
	f := newCutFixture(t, base, Edit{Before: "a", After: "A"}, Edit{Offset: 1, Before: "b", After: "B"})
	entries := f.replicate(t)
	view, err := f.draft.Review(entries)
	if err != nil {
		t.Fatal(err)
	}
	forged := f.records[0]
	forged.Body = bytes.Replace(forged.Body, []byte("change 0"), []byte("change 9"), 1)
	if f.draft.Verify(forged) == nil {
		t.Fatal("accepted forged reason")
	}
	if _, err := f.draft.Review([]codex.Entry{entries[0], entries[0]}); err == nil {
		t.Fatal("counted the same writer twice")
	}
	seals := f.seals(t, view.Revision)
	sub, err := f.draft.Seal(entries, seals)
	if err != nil {
		t.Fatal(err)
	}
	first, second := f.records[0].Writer, f.records[1].Writer
	seals[first] = seals[second]
	if _, err := f.draft.Seal(entries, seals); err == nil {
		t.Fatal("accepted seal from wrong writer")
	}
	for name, mutate := range map[string]func(*ringEvidence){
		"missing seal":      func(e *ringEvidence) { delete(e.Seals, first) },
		"reused seal":       func(e *ringEvidence) { e.Seals[first] = e.Seals[second] },
		"duplicate owner":   func(e *ringEvidence) { e.Entries[0].Certificate.Receipts[1] = e.Entries[0].Certificate.Receipts[0] },
		"bad receipt":       func(e *ringEvidence) { e.Entries[0].Certificate.Receipts[0].Signature[0] ^= 1 },
		"modified edit":     func(e *ringEvidence) { e.Entries[0].Record.Body[0] ^= 1 },
		"reordered entries": func(e *ringEvidence) { slices.Reverse(e.Entries) },
	} {
		t.Run(name, func(t *testing.T) {
			var ev ringEvidence
			if err := json.Unmarshal([]byte(sub.Evidence), &ev); err != nil {
				t.Fatal(err)
			}
			mutate(&ev)
			raw, err := json.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			bad := sub
			bad.Evidence = string(raw)
			if _, err := ReplayRing(f.plan, base, view.Revision, bad); err == nil {
				t.Fatal("accepted tampered evidence")
			}
		})
	}
	bad := sub
	bad.Patch += "\n"
	if _, err := ReplayRing(f.plan, base, view.Revision, bad); err == nil {
		t.Fatal("accepted patch substitution")
	}
	if _, err := ReplayRing(f.plan, base, digest("unreviewed"), sub); err == nil {
		t.Fatal("accepted different review root")
	}
	f.plan.Generation++
	if _, err := ReplayRing(f.plan, base, view.Revision, sub); err == nil {
		t.Fatal("accepted another lease generation")
	}
}

func TestRingGatherFallsBackAndRetries(t *testing.T) {
	f := newCutFixture(t, "abc", Edit{Before: "a", After: "A"})
	owners := f.draft.Placement().Owners(f.draft.Session(), f.records[0].Writer)
	// Keep every owner remote so we can interrupt each step independently.
	var reader *codex.Node
	for _, h := range f.plan.Hosts {
		if !slices.Contains(owners[:], h.Key.ID()) {
			reader = f.nodes[h.Key.ID()]
			break
		}
	}
	call := f.from(reader)
	offline := errors.New("peer offline")
	drop := func(peers ...string) codex.Call {
		return func(ctx context.Context, peer string, raw []byte) ([]byte, error) {
			if slices.Contains(peers, peer) {
				return nil, offline
			}
			return call(ctx, peer, raw)
		}
	}
	ctx := t.Context()
	if _, err := reader.Replicate(ctx, f.records, drop(owners[0], owners[1])); err == nil {
		t.Fatal("replicated without quorum")
	}
	if entries, err := reader.Gather(ctx, call); !errors.Is(err, codex.ErrMissing) || len(entries) != 0 {
		t.Fatalf("retrieved an uncertified proposal: %v, %v", entries, err)
	}
	// Retrying the identical proposal should reuse the third owner's pending copy.
	committed, err := reader.Replicate(ctx, f.records, drop(owners[0]))
	if err != nil {
		t.Fatal(err)
	}
	if f.nodes[owners[0]].Stored() != 0 || f.nodes[owners[1]].Stored() != 1 || f.nodes[owners[2]].Stored() != 1 {
		t.Fatal("expected certified copies on the two reachable owners")
	}
	if entries, err := reader.Gather(ctx, drop(owners[1], owners[2])); !errors.Is(err, offline) || len(entries) != 0 {
		t.Fatalf("missing proposal with both copies offline: %v, %v", entries, err)
	}
	// A single writer gives exactly one fetch per rank, in placement order.
	var tried []string
	got, err := reader.Gather(ctx, func(ctx context.Context, peer string, req []byte) ([]byte, error) {
		tried = append(tried, peer)
		if _, err := f.nodes[peer].Handle(f.records[0].Writer, req); err == nil {
			t.Error("writer outside the host roster could fetch")
		}
		if peer == owners[0] {
			return nil, offline
		}
		raw, err := call(ctx, peer, req)
		if err != nil || peer != owners[1] {
			return raw, err
		}
		var entries []codex.Entry
		if err := json.Unmarshal(raw, &entries); err != nil || len(entries) != 1 {
			t.Errorf("unexpected fetch reply: %s, %v", raw, err)
			return nil, ErrMismatch
		}
		entries[0].Certificate.Receipts[0].Signature[0] ^= 1
		return json.Marshal(entries)
	})
	if err != nil || !reflect.DeepEqual(got, committed) || !slices.Equal(tried, owners[:]) {
		t.Fatalf("fetch order %v, want %v and a verified copy: %v", tried, owners, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := reader.Gather(cancelled, call); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled fetch: %v", err)
	}
}

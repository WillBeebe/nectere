package scriptum

import (
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

// Compare the piece table against a flat reference for sequential edits
// crossing previous fragment boundaries, including empty and multibyte text.
func TestRegistryAgainstFlatText(t *testing.T) {
	const base = "αβγ\nhello\n"
	keys := []nex.Identity{draftKey(t), draftKey(t), draftKey(t)}
	r := newTestDraft(t, base, keys...)
	random := rand.New(rand.NewPCG(23, 45))
	choices := []string{"", "A", "β", "\n", "💡", "green", " \t"}
	want := base
	head := r.Read().Revision
	for i := range 120 {
		runes := []rune(want)
		start := random.IntN(len(runes) + 1)
		end := start + random.IntN(len(runes)-start+1)
		before := string(runes[start:end])
		after := choices[random.IntN(len(choices))]
		if before == after {
			after += "!"
		}
		left := string(runes[:start])
		head = appendDraft(t, r, keys[i%len(keys)], Edit{head, len(left), before, after, "revise"})
		want = left + after + string(runes[end:])
		view := r.Read()
		if view.Text != want {
			t.Fatalf("edit %d: got %q, want %q", i, view.Text, want)
		}
		cursor := 0
		for _, span := range view.Spans {
			if span.Start != cursor || span.End <= cursor {
				t.Fatalf("edit %d: invalid spans %+v", i, view.Spans)
			}
			cursor = span.End
		}
		if cursor != len(want) {
			t.Fatalf("edit %d: missing attribution at byte %d", i, cursor)
		}
	}
	sub := replaySeal(t, r, keys)
	if got, err := Replay(base, head, sub.Evidence); err != nil || got.Text != want {
		t.Fatalf("replay got %q, want %q: %v", got.Text, want, err)
	}
}

func draftKey(t *testing.T) nex.Identity {
	t.Helper()
	key, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func draftPublic(t *testing.T, key nex.Identity) nex.Public {
	t.Helper()
	pub, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	return pub
}

func newTestDraft(t *testing.T, base string, keys ...nex.Identity) *Registry {
	t.Helper()
	var writers []nex.Public
	for _, key := range keys {
		writers = append(writers, draftPublic(t, key))
	}
	r, err := New("policy.go", base, nex.Hash("task"), 1, writers)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func appendDraft(t *testing.T, r *Registry, key nex.Identity, e Edit) string {
	t.Helper()
	head, err := r.Append(key, e)
	if err != nil {
		t.Fatalf("append %+v: %v", e, err)
	}
	return head
}

func TestRegistryConcurrentSplices(t *testing.T) {
	keys := []nex.Identity{draftKey(t), draftKey(t), draftKey(t)}
	r := newTestDraft(t, "a/long/keep/end", keys...)
	base := r.Read().Revision
	edits := []Edit{
		{base, 0, "a", "alpha", "expand"},
		{base, 2, "long", "x", "shorten"},
		{base, 12, "end", "終", "translate"},
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	heads := make([]string, len(edits))
	for i, e := range edits {
		wg.Go(func() {
			<-start
			head, err := r.Append(keys[i], e)
			if err != nil {
				t.Errorf("writer %d: %v", i, err)
			}
			heads[i] = head
		})
	}
	close(start)
	wg.Wait()
	v := r.Read()
	if v.Text != "alpha/x/keep/終" || len(v.Spans) != 5 || !slices.Contains(heads, v.Revision) {
		t.Fatalf("unexpected joint draft: %+v", v)
	}
	for i, e := range edits {
		s := v.Spans[2*i]
		if s.Author != draftPublic(t, keys[i]).ID() || s.Checkpoint != heads[i] ||
			v.Text[s.Start:s.End] != e.After || v.Decisions[s.Decision].Reason != e.Reason {
			t.Fatalf("wrong attribution for writer %d: %+v", i, s)
		}
	}
	if v.Spans[1] != (Span{Start: 5, End: 6}) || v.Spans[3] != (Span{Start: 7, End: 13}) {
		t.Fatal("imported ranges moved or acquired a signer", v.Spans)
	}
	// This offset predates both a growth and a shrink, regardless of writer order.
	appendDraft(t, r, keys[0], Edit{base, 7, "keep", "kept", "revise"})
	if got := r.Read().Text; got != "alpha/x/kept/終" {
		t.Fatal(got)
	}
}

func TestRegistryRejectsStaleOverlap(t *testing.T) {
	a, b := draftKey(t), draftKey(t)
	r := newTestDraft(t, "abcde", a, b)
	base := r.Read().Revision
	head := appendDraft(t, r, a, Edit{base, 1, "bcd", "bXXd", "expand"})
	appendDraft(t, r, a, Edit{head, 1, "bXXd", "bcd", "restore"})
	// Matching bytes do not rescue a stale proposal if another edit touched them.
	before := r.Read()
	for _, e := range []Edit{
		{base, 2, "c", "C", "inside"},
		{base, 0, "ab", "", "left overlap"},
		{base, 3, "de", "", "right overlap"},
		{base, 2, "", "!", "insert inside"},
		{before.Revision, 1, "x", "y", "wrong preimage"},
		{nex.Hash("other"), 1, "b", "y", "unknown revision"},
	} {
		if _, err := r.Append(b, e); !errors.Is(err, ErrConflict) {
			t.Fatalf("%s: got %v, want conflict", e.Reason, err)
		}
	}
	if !reflect.DeepEqual(before, r.Read()) {
		t.Fatal("rejection changed draft")
	}
	appendDraft(t, r, b, Edit{before.Revision, 2, "c", "C", "retry with fresh read"})
}

func TestRegistryConcurrentCollision(t *testing.T) {
	a, b := draftKey(t), draftKey(t)
	r := newTestDraft(t, "abc", a, b)
	base := r.Read().Revision
	start := make(chan struct{})
	done := make(chan error, 2)
	attempt := func(key nex.Identity, edit Edit) {
		<-start
		_, err := r.Append(key, edit)
		done <- err
	}
	go attempt(a, Edit{base, 0, "ab", "X", "prefix"})
	go attempt(b, Edit{base, 1, "bc", "Y", "suffix"})
	close(start)
	first, second := <-done, <-done
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, ErrConflict) {
		t.Fatalf("expected one winner and one conflict, got %v and %v", first, second)
	}
	v := r.Read()
	if (v.Text != "Xc" && v.Text != "aY") || len(v.Decisions) != 1 || len(r.streams) != 1 {
		t.Fatalf("overlap produced an invalid draft: %+v", v)
	}
}

func TestRegistryInsertionsAndDeletions(t *testing.T) {
	a, b := draftKey(t), draftKey(t)
	r := newTestDraft(t, "ab", a, b)
	base := r.Read().Revision
	head := appendDraft(t, r, a, Edit{base, 1, "", "π", "insert"})
	if _, err := r.Append(b, Edit{base, 1, "", "β", "same gap"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("same-position insertion: %v", err)
	}
	if _, err := r.Append(b, Edit{head, 2, "", "x", "inside rune"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("insertion splits a rune: %v", err)
	}
	appendDraft(t, r, b, Edit{head, 1, "", "β", "insert after reading"})
	appendDraft(t, r, b, Edit{base, 1, "b", "", "remove suffix"})
	head = appendDraft(t, r, a, Edit{base, 0, "a", "", "remove prefix"})
	if v := r.Read(); v.Text != "βπ" || len(v.Spans) != 2 {
		t.Fatalf("unexpected shifted ranges: %+v", v)
	}
	appendDraft(t, r, a, Edit{head, 0, "βπ", "", "clear"})
	if v := r.Read(); v.Text != "" || len(v.Spans) != 0 || len(v.Decisions) != 5 {
		t.Fatalf("deletion lost history or left dangling spans: %+v", v)
	}
}

func TestRegistrySplitProvenance(t *testing.T) {
	a, b := draftKey(t), draftKey(t)
	r := newTestDraft(t, "", a, b)
	head := appendDraft(t, r, a, Edit{r.Read().Revision, 0, "", "αβγ", "alphabet"})
	original := r.Read().Spans[0]
	appendDraft(t, r, b, Edit{head, 2, "β", "💡", "illustrate"})
	v := r.Read()
	if v.Text != "α💡γ" || len(v.Spans) != 3 {
		t.Fatalf("unexpected split: %+v", v)
	}
	left, right := original, original
	left.End, right.Start, right.End = 2, 6, 8
	middle := v.Spans[1]
	if v.Spans[0] != left || v.Spans[2] != right || middle.Start != 2 || middle.End != 6 ||
		middle.Author != draftPublic(t, b).ID() || middle.Checkpoint != v.Revision {
		t.Fatalf("split lost provenance: %+v", v.Spans)
	}
	node, ok := v.Decisions[middle.Decision]
	if !ok || !slices.Equal(node.Parents, []string{original.Decision}) {
		t.Fatal("missing causal link to the replaced span")
	}
	v.Spans[0].Author = "changed"
	delete(v.Decisions, original.Decision)
	if fresh := r.Read(); fresh.Spans[0] != left || fresh.Decisions[original.Decision].Reason != "alphabet" {
		t.Fatal("read exposed mutable registry state")
	}
}

func TestRegistryRejectsUninvitedSigner(t *testing.T) {
	a, outsider := draftKey(t), draftKey(t)
	r := newTestDraft(t, "old", a)
	before := r.Read()
	e := Edit{before.Revision, 0, "old", "new", "replace"}
	if _, err := r.Append(outsider, e); err == nil {
		t.Fatal("uninvited signer accepted")
	}
	if !reflect.DeepEqual(before, r.Read()) || len(r.streams) != 0 || len(r.d.graph.Heads()) != 0 {
		t.Fatal("rejected edit changed draft or signed history")
	}
	appendDraft(t, r, a, e)
}

//go:build !google3

package scriptum

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func testCluster(t *testing.T, base string) (*Cluster, []nex.Identity) {
	t.Helper()
	keys := []nex.Identity{draftKey(t), draftKey(t), draftKey(t)}
	var pubs []nex.Public
	for _, key := range keys {
		pubs = append(pubs, draftPublic(t, key))
	}
	c, err := NewCluster("src", base, nex.Hash("task"), 7, pubs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, keys
}

func syncCluster(t *testing.T, c *Cluster, text string) Snapshot {
	t.Helper()
	got, err := c.Sync(t.Context())
	if err != nil || got.Text != text {
		t.Fatalf("sync returned %q, want %q: %v", got.Text, text, err)
	}
	for _, id := range c.ids {
		if !reflect.DeepEqual(got, c.ReadFor(id)) {
			t.Fatalf("replica %s did not converge", id)
		}
	}
	return got
}

func TestClusterIndependentBranches(t *testing.T) {
	const base = "a/b/c/d"
	c, keys := testCluster(t, base)
	head := c.ReadFor(c.ids[0]).Revision
	// Each second splice is in the coordinates of its author's own first
	// edit. The two length-changing branches interleave in the final file.
	branches := [][]Edit{
		{{Before: "a", After: "aaa"}, {Offset: 6, Before: "c", After: "cc"}},
		{{Offset: 2, Before: "b", After: "Beta"}, {Offset: 9, Before: "d", After: "delta"}},
		{{Offset: 3, Before: "/", After: "|"}, {Offset: 1, Before: "/", After: "-"}},
	}
	var wg sync.WaitGroup
	for i, edits := range branches {
		wg.Go(func() {
			rev := head
			for _, edit := range edits {
				edit.Revision, edit.Reason = rev, "update field"
				next, err := c.Append(keys[i], edit)
				if err != nil {
					t.Errorf("author %d: %v", i, err)
					return
				}
				rev = next
			}
		})
	}
	wg.Wait()
	for i, want := range []string{"aaa/b/cc/d", "a/Beta/c/delta", "a-b|c/d"} {
		if got := c.ReadFor(c.ids[i]).Text; got != want {
			t.Fatalf("replica %d read %q, want %q", i, got, want)
		}
	}
	shared := syncCluster(t, c, "aaa-Beta|cc/delta")
	e := Edit{Revision: shared.Revision, Offset: 9, Before: "cc", After: "C", Reason: "normalize C"}
	if _, err := c.Append(draftKey(t), e); err == nil {
		t.Fatal("uninvited author joined a branch")
	}
	if _, err := c.Append(keys[1], e); err != nil {
		t.Fatal(err)
	}
	final := syncCluster(t, c, "aaa-Beta|C/delta")
	sub, err := c.Seal(final.Revision, replaySigner(t, keys))
	if err != nil {
		t.Fatal(err)
	}
	final.Sealed = true
	if got, err := Replay(base, final.Revision, sub.Evidence); err != nil || !reflect.DeepEqual(got, final) {
		t.Fatalf("sealed replay changed the merged draft: %v", err)
	}

	for name, mutate := range map[string]func(*evidence){
		"shift boundary": func(ev *evidence) { ev.Rounds[0][1]-- },
		"omit suffix":    func(ev *evidence) { ev.Rounds = ev.Rounds[:1] },
		"rewind":         func(ev *evidence) { ev.Rounds[1][0] = -1 },
		"extra round":    func(ev *evidence) { ev.Rounds = append(ev.Rounds, ev.Rounds[1]) },
		"generation":     func(ev *evidence) { ev.Plan.Generation++ },
		"signature":      func(ev *evidence) { ev.Streams[c.ids[0]].Checkpoints[1].Signature[0] ^= 1 },
	} {
		t.Run(name, func(t *testing.T) {
			var ev evidence
			if err := json.Unmarshal([]byte(sub.Evidence), &ev); err != nil {
				t.Fatal(err)
			}
			mutate(&ev)
			raw, err := json.Marshal(ev)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Replay(base, final.Revision, string(raw)); err == nil {
				t.Fatal("accepted modified history")
			}
		})
	}
}

func TestClusterSameGapWithholdsWholeRound(t *testing.T) {
	c, keys := testCluster(t, "ab")
	for i, edit := range []Edit{{Before: "a", After: "A"}, {Offset: 1, After: "x"}, {Offset: 1, After: "y"}} {
		edit.Revision, edit.Reason = c.ReadFor(c.ids[i]).Revision, "propose"
		if _, err := c.Append(keys[i], edit); err != nil {
			t.Fatal(err)
		}
	}
	view := syncCluster(t, c, "ab")
	if len(view.Pending) != 3 || len(view.Conflicts) != 3 {
		t.Fatal("same-gap ambiguity must also withhold the disjoint edit")
	}
	e := Edit{Revision: view.Revision, Before: "a", After: "Axy", Reason: "keep both in order"}
	if _, err := c.Resolve(keys[2], e); err == nil {
		t.Fatal("contributor resolved a conflict")
	}
	if _, err := c.Append(keys[0], e); !errors.Is(err, ErrConflict) {
		t.Fatal("ordinary append bypassed conflict", err)
	}
	if _, err := c.Resolve(keys[0], e); err != nil {
		t.Fatal(err)
	}
	if got := syncCluster(t, c, "Axyb"); len(got.Pending) != 0 || len(got.Decisions) != 4 {
		t.Fatal("resolution lost history or left pending edits")
	}
}

func TestClusterInterruptedSyncRetry(t *testing.T) {
	c, keys := testCluster(t, "a")
	if _, err := c.Append(keys[1], Edit{Revision: c.ReadFor(c.ids[1]).Revision, Before: "a", After: "A", Reason: "capitalize"}); err != nil {
		t.Fatal(err)
	}
	var before []Snapshot
	for _, id := range c.ids {
		before = append(before, c.ReadFor(id))
	}
	send := c.send
	for _, fault := range []string{"interrupt", "cancel", "tamper"} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		c.send = func(ctx context.Context, from, to int, body []byte) ([]byte, error) {
			wire, err := send(ctx, from, to, body)
			calls++
			if calls == 2 && err == nil { // first receiver already staged its update
				switch fault {
				case "interrupt":
					return nil, errors.New("dropped transfer")
				case "cancel":
					cancel()
				case "tamper":
					var cps []nex.WorkCheckpoint
					if err := json.Unmarshal(wire, &cps); err != nil {
						t.Fatal(err)
					}
					cps[0].Signature[0] ^= 1
					return json.Marshal(cps)
				}
			}
			return wire, err
		}
		_, err := c.Sync(ctx)
		cancel()
		if calls != 2 || err == nil || (fault == "cancel" && !errors.Is(err, context.Canceled)) {
			t.Fatalf("%s after %d transfers: %v", fault, calls, err)
		}
		for i, id := range c.ids {
			if !reflect.DeepEqual(before[i], c.ReadFor(id)) {
				t.Fatalf("%s changed replica %d", fault, i)
			}
		}
	}
	c.send = send
	got := syncCluster(t, c, "A")
	if !reflect.DeepEqual(got, syncCluster(t, c, "A")) || len(got.Decisions) != 1 {
		t.Fatal("retry duplicated or changed the edit")
	}
}

func TestClusterDeclineDisputedRound(t *testing.T) {
	c, keys := testCluster(t, "v1")
	r0 := c.ReadFor(c.ids[0]).Revision
	if _, err := c.Append(keys[0], Edit{Revision: r0, Offset: 1, Before: "1", After: "2", Reason: "bump"}); err != nil {
		t.Fatal(err)
	}
	base := syncCluster(t, c, "v2")
	for i, choice := range []string{"3", "4"} {
		if _, err := c.Append(keys[i], Edit{Revision: base.Revision, Offset: 1, Before: "2", After: choice, Reason: "bump again"}); err != nil {
			t.Fatal(err)
		}
	}
	pending := syncCluster(t, c, "v2")
	if _, err := c.Resolve(keys[0], Edit{Revision: pending.Revision, Reason: "Keep the verified version"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Append(keys[0], Edit{Revision: c.ReadFor(c.ids[0]).Revision, After: "!", Reason: "unsynced"}); !errors.Is(err, ErrConflict) {
		t.Fatal("unconfirmed resolution did not block later edits", err)
	}
	final := syncCluster(t, c, "v2")
	if len(final.Pending) != 0 || !reflect.DeepEqual(final.Spans, base.Spans) || base.Revision == final.Revision {
		t.Fatal("decision failed to preserve the preimage and attribution")
	}
	sub, err := c.Seal(final.Revision, replaySigner(t, keys))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := Replay("v1", final.Revision, sub.Evidence); err != nil || len(got.Decisions) != 4 || got.Patch != base.Patch {
		t.Fatal("decision replay failed", err)
	}
}

func TestClusterTwoWritersAndStateRestore(t *testing.T) {
	const base = "alpha/beta/gamma"
	keys := []nex.Identity{draftKey(t), draftKey(t)}
	pubs := []nex.Public{draftPublic(t, keys[0]), draftPublic(t, keys[1])}
	if _, err := NewCluster("src", base, nex.Hash("task"), 1, pubs[:1]); err == nil {
		t.Fatal("accepted 1-writer cluster")
	}
	c, err := NewCluster("src", base, nex.Hash("task"), 3, pubs)
	if err != nil {
		t.Fatalf("2-writer cluster failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	h0 := c.ReadFor(c.ids[0]).Revision
	if _, err := c.Append(keys[0], Edit{Revision: h0, Before: "alpha", After: "ALPHA", Reason: "upper alpha"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Append(keys[1], Edit{Revision: h0, Offset: 11, Before: "gamma", After: "GAMMA", Reason: "upper gamma"}); err != nil {
		t.Fatal(err)
	}
	// Export & restore BEFORE sync: both unsynced local branches must survive!
	stBeforeSync, err := c.ExportState()
	if err != nil {
		t.Fatal(err)
	}
	restored, err := RestoreCluster(stBeforeSync, base)
	if err != nil {
		t.Fatalf("RestoreCluster before sync: %v", err)
	}
	defer func() { _ = restored.Close() }()
	if got := restored.ReadFor(c.ids[0]).Text; got != "ALPHA/beta/gamma" {
		t.Fatalf("restored owner branch = %q", got)
	}
	if got := restored.ReadFor(c.ids[1]).Text; got != "alpha/beta/GAMMA" {
		t.Fatalf("restored contributor branch = %q", got)
	}
	merged := syncCluster(t, restored, "ALPHA/beta/GAMMA")

	// Add a second round edit after restore, export & restore synced state, then seal & replay.
	if _, err := restored.Append(keys[1], Edit{Revision: merged.Revision, Offset: 6, Before: "beta", After: "BETA", Reason: "upper beta"}); err != nil {
		t.Fatal(err)
	}
	final := syncCluster(t, restored, "ALPHA/BETA/GAMMA")
	stAfterSync, err := restored.ExportState()
	if err != nil {
		t.Fatal(err)
	}
	restored2, err := RestoreCluster(stAfterSync, base)
	if err != nil {
		t.Fatalf("RestoreCluster after sync: %v", err)
	}
	defer func() { _ = restored2.Close() }()
	if got := restored2.ReadFor(c.ids[0]); got.Revision != final.Revision || got.Text != "ALPHA/BETA/GAMMA" {
		t.Fatalf("restored2 mismatch: %+v", got)
	}
	sub, err := restored2.Seal(final.Revision, replaySigner(t, keys))
	if err != nil {
		t.Fatal(err)
	}
	if replayed, err := Replay(base, final.Revision, sub.Evidence); err != nil || replayed.Text != "ALPHA/BETA/GAMMA" {
		t.Fatalf("2-writer sealed replay failed: %v", err)
	}
}

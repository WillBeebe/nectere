package scriptum

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

const replayBase = "red blue\n"

func replayDraft(t *testing.T) (*Registry, []nex.Identity, string) {
	t.Helper()
	a, b, idle := draftKey(t), draftKey(t), draftKey(t)
	r := newTestDraft(t, replayBase, a, b, idle)
	base := r.Read().Revision
	appendDraft(t, r, a, Edit{Revision: base, Before: "red", After: "dark", Reason: "use a shade"})
	// The second author is still looking at the original file.
	prev := appendDraft(t, r, b, Edit{Revision: base, Offset: 4, Before: "blue", After: "green", Reason: "switch hue"})
	appendDraft(t, r, a, Edit{Revision: prev, Offset: 5, Before: "g", After: "G", Reason: "capitalize hue"})
	return r, []nex.Identity{a, b, idle}, prev
}

func replaySigner(t *testing.T, keys []nex.Identity) func(string) (nex.Identity, error) {
	t.Helper()
	byID := make(map[string]nex.Identity)
	for _, key := range keys {
		byID[draftPublic(t, key).ID()] = key
	}
	return func(id string) (nex.Identity, error) {
		key, ok := byID[id]
		if !ok {
			return nex.Identity{}, errors.New("unexpected signer")
		}
		return key, nil
	}
}

func replaySeal(t *testing.T, r *Registry, keys []nex.Identity) Submission {
	t.Helper()
	sub, err := r.Seal(r.Read().Revision, replaySigner(t, keys))
	if err != nil {
		t.Fatal(err)
	}
	return sub
}

func TestReplayInterleavedDecisions(t *testing.T) {
	r, keys, _ := replayDraft(t)
	want := r.Read()
	want.Sealed = true
	sub := replaySeal(t, r, keys[:2])
	if want.Text != "dark Green\n" || sub.Patch != want.Patch || !reflect.DeepEqual(r.Read(), want) {
		t.Fatalf("seal changed the preview: %+v", r.Read())
	}
	for range 2 {
		got, err := Replay(replayBase, want.Revision, sub.Evidence)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("replayed %+v, want %+v: %v", got, want, err)
		}
	}

	var ev evidence
	if err := json.Unmarshal([]byte(sub.Evidence), &ev); err != nil {
		t.Fatal(err)
	}
	a, b := draftPublic(t, keys[0]).ID(), draftPublic(t, keys[1]).ID()
	if !slices.Equal(ev.Order, []string{a, b, a}) || len(ev.Streams) != 2 {
		t.Fatalf("unexpected contributors: %v", ev.Order)
	}
	var last event
	if err := json.Unmarshal(ev.Streams[a].Checkpoints[1].ChunkBytes, &last); err != nil {
		t.Fatal(err)
	}
	// The last change continues A's own chain and cites B's replaced byte.
	if last.Node.Record.Previous != want.Spans[0].Decision || !slices.Equal(last.Node.Record.Parents, []string{want.Spans[3].Decision}) {
		t.Fatalf("wrong causal history: %+v", last.Node.Record)
	}
}

func TestSealRetry(t *testing.T) {
	r, keys, prev := replayDraft(t)
	view := r.Read()
	if _, err := r.Seal(prev, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("old revision: %v", err)
	}
	if _, err := r.Seal(view.Revision, nil); err == nil {
		t.Fatal("sealed without a signer")
	}
	signer := replaySigner(t, keys)
	calls := 0
	unavailable := errors.New("signer unavailable")
	_, err := r.Seal(view.Revision, func(id string) (nex.Identity, error) {
		calls++
		if calls == 2 {
			return nex.Identity{}, unavailable
		}
		return signer(id)
	})
	if !errors.Is(err, unavailable) || !reflect.DeepEqual(r.Read(), view) {
		t.Fatalf("partial seal changed draft: %v", err)
	}
	sub := replaySeal(t, r, keys)
	if again, err := r.Seal(view.Revision, nil); err != nil || again != sub {
		t.Fatalf("retry did not return the identical submission: %v", err)
	}
	if _, err := r.Append(keys[0], Edit{Revision: view.Revision, After: "!", Reason: "too late"}); !errors.Is(err, ErrSealed) {
		t.Fatalf("append after seal: %v", err)
	}
}

func TestReplayRejectsSubstituteHistory(t *testing.T) {
	r, keys, _ := replayDraft(t)
	want := r.Read()
	first := replaySeal(t, r, keys)
	// Start the alternative history from the identical plan, including nonce.
	d, err := newDraft(r.d.plan, replayBase)
	if err != nil {
		t.Fatal(err)
	}
	other := &Registry{d: d, streams: make(map[string]*nex.StreamingWorkReport)}
	appendDraft(t, other, keys[0], Edit{Revision: d.head, Before: replayBase, After: want.Text, Reason: "rewrite alone"})
	second := replaySeal(t, other, keys)
	if first.Patch != second.Patch || want.Revision == other.Read().Revision {
		t.Fatal("expected identical patches with distinct histories")
	}
	if _, err := Replay(replayBase, want.Revision, second.Evidence); err == nil {
		t.Fatal("accepted another valid history for the same postimage")
	}
}

func TestReplayRejectsTampering(t *testing.T) {
	r, keys, prev := replayDraft(t)
	sub := replaySeal(t, r, keys)
	rev := r.Read().Revision
	if _, err := Replay(replayBase, prev, sub.Evidence); err == nil {
		t.Fatal("accepted wrong revision")
	}
	if _, err := Replay("red pink\n", rev, sub.Evidence); err == nil {
		t.Fatal("accepted wrong base")
	}
	if _, err := Replay(replayBase, rev, sub.Evidence+"\n"); err == nil {
		t.Fatal("accepted noncanonical evidence")
	}
	a, idle := draftPublic(t, keys[0]).ID(), draftPublic(t, keys[2]).ID()
	extra, err := nex.NewStreamingWorkReport(r.d.plan.TaskID, r.d.plan.Generation, idle)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := extra.AppendCheckpoint(keys[2], []byte("unused"), "extra", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := extra.SealSigned(keys[2], rev); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*evidence){
		"order":                func(e *evidence) { e.Order[0], e.Order[1] = e.Order[1], e.Order[0] },
		"missing stream":       func(e *evidence) { delete(e.Streams, a) },
		"extra signed stream":  func(e *evidence) { e.Streams[idle] = extra },
		"nil stream":           func(e *evidence) { e.Streams[a] = nil },
		"plan":                 func(e *evidence) { e.Plan.Path = "elsewhere.txt" },
		"graph root":           func(e *evidence) { e.GraphRoot = digest("wrong") },
		"stream root":          func(e *evidence) { e.Streams[a].SealedRootDigest = digest("wrong") },
		"seal signature":       func(e *evidence) { e.Streams[a].SealSignature[0] ^= 1 },
		"checkpoint signature": func(e *evidence) { e.Streams[a].Checkpoints[0].Signature[0] ^= 1 },
		"spans":                func(e *evidence) { e.Spans = digest("wrong") },
		"result":               func(e *evidence) { e.Result = digest("wrong") },
		"patch":                func(e *evidence) { e.Patch = digest("wrong") },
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
			if _, err := Replay(replayBase, rev, string(raw)); err == nil {
				t.Fatal("accepted altered evidence")
			}
		})
	}
}

func TestMaterializeRequiresMatchingHandoff(t *testing.T) {
	r, keys, _ := replayDraft(t)
	sub := replaySeal(t, r, keys)
	view := r.Read()
	root := t.TempDir()
	path := filepath.Join(root, view.Path)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(replayBase), 0600); err != nil {
		t.Fatal(err)
	}
	// This signed example is valid for another task.
	raw, err := os.ReadFile("../../fides/testdata/handoff.json")
	if err != nil {
		t.Fatal(err)
	}
	var other nex.TaskHandoffV3
	if err := json.Unmarshal(raw, &other); err != nil {
		t.Fatal(err)
	}
	if _, _, err := nex.VerifyTaskHandoffV3(other, nex.TaskHandoffV3Pins{ExpectedTaskID: other.Task.ID(), ExpectedResultHash: nex.Hash(other.Result)}); err != nil {
		t.Fatal(err)
	}
	for _, h := range []nex.TaskHandoffV3{{}, other} {
		if _, err := r.Prepare(view.Revision, sub, h, nex.Hash(h.Result)); !errors.Is(err, nex.ErrTaskHandoffV3) {
			t.Fatalf("expected handoff rejection, got %v", err)
		}
		if got, err := ReadBase(root, view.Path); err != nil || got != replayBase || r.landed {
			t.Fatalf("failed handoff changed workspace: %q (%v)", got, err)
		}
	}
}

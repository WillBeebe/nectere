package main

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

func testMedia() media {
	return media{Still: make([]byte, 2304), Video: [][]byte{make([]byte, 2304), make([]byte, 2304)}, PCM: make([]byte, 96000), Sample: []int{320, 40000}}
}

func TestBoundedCapture(t *testing.T) {
	m := testMedia()
	if !m.valid() {
		t.Fatal("rejected complete turn")
	}
	for _, slots := range [][]int{nil, {1}, {-1, 900}, {1, math.MinInt}, {0, math.MaxInt}, {12, 12}, {32, 351}, {0, 47681}} {
		m.Sample = slots
		if m.valid() {
			t.Errorf("accepted invalid or overlapping PCM positions %v", slots)
		}
	}
	m = testMedia()
	m.Video[0] = m.Video[0][:2303]
	if m.valid() {
		t.Fatal("incomplete frame")
	}
	m = testMedia()
	m.PCM = m.PCM[:len(m.PCM)-1]
	if m.valid() {
		t.Fatal("odd PCM length")
	}
}

func TestCues(t *testing.T) {
	for in, want := range map[string]string{"": "", "TOGETHER.": "together", "apart!": "apart", "A part.": "apart", "department": "", "together apart": "", "other text": "", "Together together.": "together"} {
		if got := cue(in); got != want {
			t.Errorf("%q returned %q", in, got)
		}
	}
}

func TestTimedBlocks(t *testing.T) {
	m := testMedia()
	m.PCM[2*m.Sample[0]] = 1
	m.PCM[2*m.Sample[1]] = 2
	for _, draft := range []string{"", "apart"} {
		steps := observations(m, draft, "together")
		want := 7
		if draft != "" {
			want++
		}
		if len(steps) != want {
			t.Fatal("unexpected step count")
		}
		for i, step := range steps {
			b, err := json.Marshal(step)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = timingapi.Parse(b, true); err != nil {
				t.Fatalf("step %d: %v", i, err)
			}
		}
		if steps[3].Data[0] != 1 || steps[4].Data[0] != 2 || *steps[3].Slot != 0 || *steps[4].Slot != 1 {
			t.Fatal("incorrect PCM selection")
		}
		if steps[5].Partial != (draft != "") || steps[len(steps)-2].Text != "together" || steps[len(steps)-1].Kind != "finish" {
			t.Fatal("incorrect caption or watermark")
		}
	}
}

func TestReadbackBoundToTurn(t *testing.T) {
	tasks := obj{"input": obj{"status": "waiting_hold"}, "spec": obj{"status": "waiting_deps"}}
	status := obj{"swarm": obj{"swarm_id": "test", "title": label + "unique", "tasks": tasks}}
	if !confirms(status, "test", "unique", "waiting_deps") {
		t.Fatal("missed target task")
	}
	if confirms(status, "test", "unique", "waiting_hold") || confirms(status, "different", "unique", "waiting_deps") || confirms(status, "test", "old", "waiting_deps") {
		t.Fatal("unrelated task or stale turn confirmed")
	}
}

func TestFinalReceipt(t *testing.T) {
	for _, n := range []int{7, 8} {
		for _, verdict := range []string{"yes", "no", "abstain"} {
			replies := make([]timingapi.Reply, n)
			final := &replies[n-1]
			*final = timingapi.Reply{Status: "final", Verdict: verdict, Receipt: uint64(n + 3), Applied: verdict == "yes", Checkpoint: verdict == "yes"}
			if verdict == "abstain" {
				final.Status = "abstain"
			}
			check := func(want bool) {
				t.Helper()
				var b bytes.Buffer
				for _, r := range replies {
					if err := json.NewEncoder(&b).Encode(r); err != nil {
						t.Fatal(err)
					}
				}
				if _, ok := receipt(b.Bytes(), n); ok != want {
					t.Fatalf("n=%d verdict=%s accepted=%t want=%t", n, verdict, ok, want)
				}
			}
			check(true)
			replies[1].Applied = true
			check(false)
			replies[1].Applied = false
			final.Gaps = 1
			check(false)
			final.Gaps = 0
			final.Dropped = 1
			check(false)
			final.Dropped = 0
			final.Checkpoint = !final.Checkpoint
			check(false)
			final.Checkpoint = !final.Checkpoint
			final.Receipt++
			check(false)
			final.Receipt--
			replies = append(replies, timingapi.Reply{})
			check(false)
		}
	}
}

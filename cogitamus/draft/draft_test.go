package draft

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/WillBeebe/nectere/v2/cogitamus/draft/internal/policy"
)

const dir = "../../experiments/latent-coordination/cogito/live/when/experts/adaptive/horizon/endurance/"

func read(t *testing.T, file string) []byte {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestObservedRoutes(t *testing.T) {
	if fmt.Sprintf("%x", sha256.Sum256(read(t, "policy.fari"))) != policy.SourceSHA256 {
		t.Fatal("regenerate Fari policy")
	}
	weights := read(t, dir+"weights.json")
	if fmt.Sprintf("%x", sha256.Sum256(weights)) != "4031feec102bb14d12f138689b7238bdc8d27b46f6ddddb46d6abad17c8f994d" {
		t.Fatal("different fit")
	}
	var test struct {
		Rows []struct {
			I      int
			Checks []Checkpoint
		}
	}
	var want []struct {
		I      int
		Stream map[string][][]any
	}
	if err := json.Unmarshal(read(t, dir+"8b_test.json"), &test); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(read(t, dir+"routes.json"), &want); err != nil {
		t.Fatal(err)
	}
	if len(want) != 120 || len(test.Rows) != 120 {
		t.Fatal("missing pairs")
	}
	for name, expected := range map[string]int{"history": 9, "snapshot": 13} {
		r, err := Load(weights, name)
		if err != nil {
			t.Fatal(err)
		}
		calls, steps := 0, 0
		for i, row := range test.Rows {
			if i != row.I || i != want[i].I {
				t.Fatal("misaligned evidence")
			}
			trace := want[i].Stream[name]
			for j := 2; ; j++ {
				if j >= len(row.Checks) || j-2 >= len(trace) {
					t.Fatalf("case %d missing milestone", i)
				}
				d, err := r.Step(row.Checks[: j+1 : j+1])
				pair := trace[j-2]
				if err != nil || len(pair) != 2 || pair[0] != float64(caps[j]) || pair[1] != d.Action {
					t.Fatalf("%s case %d step %d: %v %v want %v", name, i, j, d, err, pair)
				}
				steps++
				if d.Action == "call" {
					calls++
				}
				if d.Action != "wait" {
					if len(trace) != j-1 || d.WaitUntil != 0 {
						t.Fatal("unexpected extra step")
					}
					break
				}
				if d.WaitUntil != caps[j+1] {
					t.Fatal("must advance exactly one checkpoint")
				}
			}
		}
		if calls != expected {
			t.Fatalf("%s calls %d", name, calls)
		}
		t.Log(name, steps, "decisions", calls, "calls")
	}
}
func TestBoundsAndTies(t *testing.T) {
	r, err := Load(read(t, dir+"weights.json"), "history")
	if err != nil {
		t.Fatal(err)
	}
	var prefix []Checkpoint
	for _, n := range caps {
		prefix = append(prefix, Checkpoint{Tokens: n, Active: true, P: []float64{1, 0, 0, 0, 0, 0, 0, 0}})
	}
	if _, err := r.Step(prefix[:2]); err == nil {
		t.Fatal("early active probe")
	}
	if d, err := r.Step(prefix); err != nil || d.Action == "wait" {
		t.Fatal("wait at cap", err)
	}
	prefix[2].Active = false
	if d, err := r.Step(prefix[:3]); err != nil || d.Action == "wait" {
		t.Fatal("wait after stop", err)
	}
	if _, err := r.Step(prefix); err == nil {
		t.Fatal("accepted data after stop")
	}
	prefix[2].P[0] = math.NaN()
	if _, err := r.Step(prefix[:3]); err == nil {
		t.Fatal("NaN accepted")
	}
	if a, err := policy.Next(true, true, true, true, false); err != nil || a != policy.ActionWait {
		t.Fatal("paid peer on tie")
	}
	if _, err := Load([]byte("{}"), "history"); err == nil {
		t.Fatal("accepted missing weights")
	}
}

func TestEarlyTerminal(t *testing.T) {
	r, err := Load(read(t, dir+"weights.json"), "history")
	if err != nil {
		t.Fatal(err)
	}
	p := []float64{1, 0, 0, 0, 0, 0, 0, 0}
	var prefix []Checkpoint
	n := 0
	for _, cap := range caps {
		stop := Checkpoint{Tokens: n, Open: true, P: p}
		if d, err := r.Step(append(prefix, stop)); err != nil || d.Action == "wait" {
			t.Fatal(n, d, err)
		}
		prefix = append(prefix, Checkpoint{Tokens: cap, Active: true, Open: true, P: p})
		n = cap
	}
	mark := 1
	for _, v := range [][]Checkpoint{
		{{P: p}}, {{P: p, Open: true, Mark: &mark}}, {{P: p, Tokens: 12, Repetition: 1}},
		{{P: p, Tokens: 3, Repetition: .5}}, {{P: p, Active: true, Tokens: 1024}, {P: p, Tokens: 1024, Open: true}},
		{{P: p, Active: true, Tokens: 1024}, {P: p, Tokens: 1023}},
	} {
		if _, err := r.Step(v); err == nil {
			t.Fatalf("accepted invalid markers or token counts %+v", v)
		}
	}
}

package timing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

func checkGraph(t *testing.T, g *graph, b Binding, want int) {
	t.Helper()
	held, progress, err := g.verify(t.Context(), b)
	if err != nil || held != want || progress != want {
		t.Fatalf("board holds %d, progress %d, want %d, error %v", held, progress, want, err)
	}
	snap, ok := g.manager.GetSwarmReadOnly(g.id)
	if !ok || snap.Tasks[target] == nil || (snap.Tasks[target].Status == swarm.TaskStatusWaitingHold) != (want == 1) {
		t.Fatal("unexpected graph state")
	}
}

func TestLiveHold(t *testing.T) {
	for _, tc := range []string{"commit", "missing", "cancel", "wrongCall", "producerRestart", "closed", "expired", "staleTask", "changedProgram", "changedInterface", "changedStream", "managerRestart", "no", "gap", "cancelledContext"} {
		t.Run(tc, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			g, err := openGraph(ctx, dir, "")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { g.manager.Close() }()
			restart := func() {
				g.manager.Close()
				next, err := openGraph(ctx, dir, g.id)
				if err != nil {
					t.Fatal(err)
				}
				g = next
			}
			p := newMediaPair(t)
			b := p.Binding()
			var a *Authorization
			if tc != "missing" {
				a, err = g.prepare(p, time.Now().Add(time.Minute))
				if err != nil {
					t.Fatal(err)
				}
			}
			if tc == "gap" {
				final, err := p.Finish()
				mustObserve(t, final, err, "abstain", "abstain")
				if g.apply(ctx, p, a, final) == nil {
					t.Fatal("accepted abstention")
				}
				checkGraph(t, g, b, 0)
				return
			}
			preview, err := p.Preview()
			mustObserve(t, preview, err, "preview", "no")
			if _, err := g.prepare(p, time.Now().Add(time.Minute)); err == nil {
				t.Fatal("grant after first input")
			}
			if !errors.Is(g.apply(ctx, p, a, preview), errDenied) {
				t.Fatal("accepted preview")
			}
			if tc == "cancel" {
				revoked, err := p.Cancel()
				mustObserve(t, revoked, err, "cancelled", "")
				if g.apply(ctx, p, a, revoked) == nil {
					t.Fatal("accepted cancellation")
				}
				if _, err := p.Finish(); err == nil {
					t.Fatal("settled cancelled window")
				}
				checkGraph(t, g, b, 0)
				return
			}
			if tc == "no" {
				_, err = p.Caption(b, 2, "apart", false)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				draft, err := p.Correct()
				mustObserve(t, draft, err, "preview", "yes")
				if !errors.Is(g.apply(ctx, p, a, draft), errDenied) {
					t.Fatal("accepted corrected preview")
				}
			}
			checkGraph(t, g, b, 0)
			final, err := p.Finish()
			if tc == "no" {
				mustObserve(t, final, err, "final", "no")
			} else {
				mustObserve(t, final, err, "final", "yes")
			}
			if final.Reply().Receipt != 11 || final.Reply().Revision != 8 {
				t.Fatal(final.Reply())
			}
			switch tc {
			case "wrongCall":
				other := newMediaPair(t)
				if _, err := other.Preview(); err != nil {
					t.Fatal(err)
				}
				if _, err := other.Correct(); err != nil {
					t.Fatal(err)
				}
				otherFinal, err := other.Finish()
				mustObserve(t, otherFinal, err, "final", "yes")
				if g.apply(ctx, other, a, otherFinal) == nil {
					t.Fatal("changed answer channel")
				}
				checkGraph(t, g, other.Binding(), 0)
				final = otherFinal
			case "producerRestart":
				if err := p.Restart(); err != nil {
					t.Fatal(err)
				}
			case "closed":
				p.Close()
			case "expired":
				a.expires = time.Now().Add(-time.Second)
			case "staleTask":
				change := "New task purpose"
				if _, err := g.manager.UpdateTask(swarm.UpdateTaskRequest{SwarmID: g.id, CallerConvID: operator, TaskName: target, Purpose: &change}); err != nil {
					t.Fatal(err)
				}
			case "changedProgram":
				a.source = "changed"
			case "changedInterface":
				a.iface = "changed"
			case "changedStream":
				if _, err := g.voice.Submit("part", voicegraph.GraphEdit{Op: "hold", Task: target}); err != nil {
					t.Fatal(err)
				}
			case "managerRestart":
				restart()
			case "cancelledContext":
				child, stop := context.WithCancel(ctx)
				stop()
				if g.apply(child, p, a, final) == nil {
					t.Fatal("accepted cancelled command")
				}
				checkGraph(t, g, b, 0)
				return
			case "commit":
				var winners atomic.Int32
				var wg sync.WaitGroup
				for range 12 {
					copyA := *a
					wg.Go(func() {
						if err := g.apply(ctx, p, &copyA, final); err == nil {
							winners.Add(1)
						} else if !errors.Is(err, errDenied) {
							t.Error(err)
						}
					})
				}
				wg.Wait()
				if winners.Load() != 1 {
					t.Fatalf("successful deliveries %d", winners.Load())
				}
				checkGraph(t, g, b, 1)
				ev, ok, err := g.lookup(ctx, b)
				if err != nil || !ok {
					t.Fatal(err)
				}
				raw, err := json.Marshal(ev)
				if err != nil {
					t.Fatal(err)
				}
				for _, s := range []string{"apart", "together", b.Channel, b.ProducerID, b.CallerID, b.CalleeID, b.CallID} {
					if s == "" || bytes.Contains(raw, []byte(s)) {
						t.Fatal("unredacted observation")
					}
				}
				restart()
				checkGraph(t, g, b, 1)
				cycle, err := g.manager.TurnLoop().ObserveLogicalTurn(ctx, ev)
				if err != nil || !cycle.Duplicate {
					t.Fatalf("replayed checkpoint: duplicate=%t err=%v", cycle.Duplicate, err)
				}
				if g.apply(ctx, p, a, final) == nil {
					t.Fatal("replayed command")
				}
				checkGraph(t, g, b, 1)
				return
			}
			if err := g.apply(ctx, p, a, final); err == nil {
				t.Fatal("unexpected authority")
			}
			if tc == "staleTask" && a.position.Check("say", voicegraph.Continuation{}) != nil {
				t.Fatal("signed a proposal after the task changed")
			}
			checkGraph(t, g, b, 0)
		})
	}
}

func TestPrepareBindsOneTaskAndStreamBeforeAnyInput(t *testing.T) {
	g, err := openGraph(t.Context(), t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer g.manager.Close()
	p := newMediaPair(t)
	expires := time.Now().Add(time.Minute)
	other, err := voicegraph.NewVoiceSession("another-swarm")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(g.manager, other, p, g.request(), expires); !errors.Is(err, errDenied) {
		t.Fatal("accepted a stream from another swarm", err)
	}
	a, err := g.prepare(p, expires)
	if err != nil {
		t.Fatal(err)
	}
	if a.expires.After(p.deadline) {
		t.Fatal("grant outlives compiled window")
	}
	if _, err := g.prepare(p, expires); !errors.Is(err, errDenied) {
		t.Fatal("accepted a second grant in the same window", err)
	}
	if err := p.Restart(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.prepare(p, expires); err != nil {
		t.Fatal("new producer could not acquire its own grant", err)
	}
	if err := g.manager.DisableTurnLoop(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.prepare(newMediaPair(t), expires); !errors.Is(err, swarm.ErrTurnLoopDisabled) {
		t.Fatal("accepted a grant without a checkpoint service", err)
	}
}

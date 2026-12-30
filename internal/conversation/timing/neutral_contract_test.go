package timing

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fari/wire/fari4/media"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

func feedNeutralScene(t *testing.T, p *Pair, b Binding, includeStill, includeV0, includeV1, includeA0, includeA1 bool) {
	t.Helper()
	bright := bytes.Repeat([]byte{255}, Width*Height)
	dark := make([]byte, Width*Height)
	quiet := make([]byte, 2*answered.Samples)
	loud := bytes.Repeat([]byte{0, 1, 0, 255}, answered.Samples/2)
	if includeStill {
		if _, err := p.Still(b, bright); err != nil {
			t.Fatalf("Still: %v", err)
		}
	}
	if includeV0 {
		if _, err := p.Video(b, block(0, answered.DurationMS), dark); err != nil {
			t.Fatalf("Video(0): %v", err)
		}
	}
	if includeV1 {
		if _, err := p.Video(b, block(1, answered.DurationMS), bright); err != nil {
			t.Fatalf("Video(1): %v", err)
		}
	}
	if includeA0 {
		if _, err := p.Audio(b, 0, quiet); err != nil {
			t.Fatalf("Audio(0): %v", err)
		}
	}
	if includeA1 {
		if _, err := p.Audio(b, 1, loud); err != nil {
			t.Fatalf("Audio(1): %v", err)
		}
	}
}

func TestTimingAuthorizationNoPublicGrantGetter(t *testing.T) {
	valType := reflect.TypeFor[Authorization]()
	for i := range valType.NumField() {
		f := valType.Field(i)
		if f.IsExported() {
			t.Fatalf("Authorization exposes exported field %q", f.Name)
		}
	}
	ptrType := reflect.TypeFor[*Authorization]()
	grantType := reflect.TypeFor[*swarm.HoldGrant]()
	if ptrType.NumMethod() != 1 || ptrType.Method(0).Name != "Apply" {
		var names []string
		for i := range ptrType.NumMethod() {
			names = append(names, ptrType.Method(i).Name)
		}
		t.Fatalf("*Authorization exported methods=%v, want [Apply]", names)
	}
	for i := range ptrType.NumMethod() {
		m := ptrType.Method(i)
		if strings.Contains(strings.ToLower(m.Name), "grant") {
			t.Fatalf("unexpected grant-related exported method %q", m.Name)
		}
		for outIdx := range m.Type.NumOut() {
			if m.Type.Out(outIdx) == grantType {
				t.Fatalf("method %q returns *swarm.HoldGrant", m.Name)
			}
		}
	}
}

func TestTimingPrepareRejectsInvalidAndPostMedia(t *testing.T) {
	ctx := t.Context()
	g, err := openGraph(ctx, t.TempDir(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { g.manager.Close() }()

	exp := time.Now().Add(time.Minute)
	p := newMediaPair(t)
	if _, err := Prepare(nil, g.voice, p, g.request(), exp); !errors.Is(err, errDenied) {
		t.Fatalf("nil manager err=%v, want errDenied", err)
	}
	if _, err := Prepare(g.manager, nil, p, g.request(), exp); !errors.Is(err, errDenied) {
		t.Fatalf("nil voice err=%v, want errDenied", err)
	}
	if _, err := Prepare(g.manager, g.voice, nil, g.request(), exp); !errors.Is(err, errDenied) {
		t.Fatalf("nil pair err=%v, want errDenied", err)
	}
	if _, err := Prepare(g.manager, g.voice, &Pair{}, g.request(), exp); !errors.Is(err, errDenied) {
		t.Fatalf("zero pair err=%v, want errDenied", err)
	}
	badCaller := g.request()
	badCaller.CallerConvID = ""
	if _, err := Prepare(g.manager, g.voice, p, badCaller, exp); !errors.Is(err, errDenied) {
		t.Fatalf("empty caller err=%v, want errDenied", err)
	}
	wrongSwarm := g.request()
	wrongSwarm.SwarmID = "swm-other"
	if _, err := Prepare(g.manager, g.voice, p, wrongSwarm, exp); !errors.Is(err, errDenied) {
		t.Fatalf("wrong swarm err=%v, want errDenied", err)
	}

	// Prepare must run strictly before any media observation, cancel, or close.
	for _, tc := range []struct {
		name string
		feed func(t *testing.T, pair *Pair)
	}{
		{"after_still", func(t *testing.T, pair *Pair) {
			if _, err := pair.Still(pair.Binding(), make([]byte, Width*Height)); err != nil {
				t.Fatal(err)
			}
		}},
		{"after_video", func(t *testing.T, pair *Pair) {
			if _, err := pair.Video(pair.Binding(), block(0, answered.DurationMS), make([]byte, Width*Height)); err != nil {
				t.Fatal(err)
			}
		}},
		{"after_audio", func(t *testing.T, pair *Pair) {
			if _, err := pair.Audio(pair.Binding(), 0, make([]byte, 2*answered.Samples)); err != nil {
				t.Fatal(err)
			}
		}},
		{"after_caption", func(t *testing.T, pair *Pair) {
			if _, err := pair.Caption(pair.Binding(), 1, "apart", true); err != nil {
				t.Fatal(err)
			}
		}},
		{"after_cancel", func(t *testing.T, pair *Pair) {
			if _, err := pair.Cancel(); err != nil {
				t.Fatal(err)
			}
		}},
		{"after_close", func(_ *testing.T, pair *Pair) {
			pair.Close()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newMediaPair(t)
			tc.feed(t, q)
			if _, err := g.prepare(q, exp); !errors.Is(err, errDenied) {
				t.Fatalf("%s: Prepare err=%v, want errDenied", tc.name, err)
			}
		})
	}
}

func TestTimingNeutralContractAndInvariants(t *testing.T) {
	ctx := t.Context()

	t.Run("mismatched_auth_vs_pair", func(t *testing.T) {
		g, err := openGraph(ctx, t.TempDir(), "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { g.manager.Close() }()
		pA, pB := newMediaPair(t), newMediaPair(t)
		authA, err := g.prepare(pA, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		authB, err := g.prepare(pB, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pB.Preview(); err != nil {
			t.Fatal(err)
		}
		if _, err := pB.Correct(); err != nil {
			t.Fatal(err)
		}
		evB, err := pB.Finish()
		mustObserve(t, evB, err, "final", "yes")

		if committed, err := authA.Apply(ctx, evB); committed || !errors.Is(err, errDenied) {
			t.Fatalf("authA.Apply(evB) = (%v, %v), want (false, errDenied)", committed, err)
		}
		checkGraph(t, g, pA.Binding(), 0)
		checkGraph(t, g, pB.Binding(), 0)

		if committed, err := authB.Apply(ctx, evB); !committed || err != nil {
			t.Fatalf("authB.Apply(evB) = (%v, %v), want (true, nil)", committed, err)
		}
		checkGraph(t, g, pB.Binding(), 1)
		if committed, err := authB.Apply(ctx, evB); committed || !errors.Is(err, errDenied) {
			t.Fatalf("replay authB.Apply(evB) = (%v, %v), want (false, errDenied)", committed, err)
		}
		checkGraph(t, g, pB.Binding(), 1)
	})

	t.Run("changed_task_and_nonexistent_task", func(t *testing.T) {
		g, err := openGraph(ctx, t.TempDir(), "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { g.manager.Close() }()
		missingReq := g.request()
		missingReq.TaskName = "does_not_exist"
		if _, err := Prepare(g.manager, g.voice, newMediaPair(t), missingReq, time.Now().Add(time.Minute)); err == nil {
			t.Fatalf("Prepare accepted nonexistent task")
		}

		p := newMediaPair(t)
		auth, err := g.prepare(p, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.Preview(); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Correct(); err != nil {
			t.Fatal(err)
		}
		ev, err := p.Finish()
		mustObserve(t, ev, err, "final", "yes")

		// Mutate target task after Prepare (bumps generation).
		newPurpose := "updated-after-prepare"
		if _, err := g.manager.UpdateTask(swarm.UpdateTaskRequest{
			SwarmID: g.id, CallerConvID: operator, TaskName: target, Purpose: &newPurpose,
		}); err != nil {
			t.Fatal(err)
		}
		if committed, err := auth.Apply(ctx, ev); committed || err == nil {
			t.Fatalf("changed task Apply = (%v, %v), want (false, err)", committed, err)
		}
		if err := g.voice.Position().Check("say", voicegraph.Continuation{}); err != nil {
			t.Fatalf("refused changed-task Apply corrupted voice position: %v", err)
		}
		checkGraph(t, g, p.Binding(), 0)
	})

	t.Run("wrong_epoch_and_stale_binding", func(t *testing.T) {
		g, err := openGraph(ctx, t.TempDir(), "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { g.manager.Close() }()
		p := newMediaPair(t)
		b := p.Binding()
		auth, err := g.prepare(p, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		wrong := b
		wrong.Epoch = b.Epoch + 1
		if _, err := p.Still(wrong, make([]byte, Width*Height)); !errors.Is(err, media.ErrEpoch) {
			t.Fatalf("Still wrong epoch=%v, want ErrEpoch", err)
		}
		if _, err := p.Video(wrong, block(0, answered.DurationMS), make([]byte, Width*Height)); !errors.Is(err, media.ErrEpoch) {
			t.Fatalf("Video wrong epoch=%v, want ErrEpoch", err)
		}
		if _, err := p.Audio(wrong, 0, make([]byte, 2*answered.Samples)); !errors.Is(err, media.ErrEpoch) {
			t.Fatalf("Audio wrong epoch=%v, want ErrEpoch", err)
		}
		if _, err := p.Caption(wrong, 1, "together", false); !errors.Is(err, media.ErrEpoch) {
			t.Fatalf("Caption wrong epoch=%v, want ErrEpoch", err)
		}
		if _, err := p.Preview(); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Correct(); err != nil {
			t.Fatal(err)
		}
		ev, err := p.Finish()
		mustObserve(t, ev, err, "final", "yes")
		if err := p.Restart(); err != nil {
			t.Fatal(err)
		}
		if committed, err := auth.Apply(ctx, ev); committed || !errors.Is(err, errDenied) {
			t.Fatalf("post-restart Apply = (%v, %v), want (false, errDenied)", committed, err)
		}
		checkGraph(t, g, b, 0)
	})

	t.Run("partial_media_and_final_caption_required", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			s, v0   bool
			v1, a0  bool
			a1      bool
			caption func(t *testing.T, p *Pair, b Binding)
		}{
			{
				name: "partial_only_together_abstains",
				s:    true, v0: true, v1: true, a0: true, a1: true,
				caption: func(t *testing.T, p *Pair, b Binding) {
					if _, err := p.Caption(b, 1, "together", true); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "missing_still",
				s:    false, v0: true, v1: true, a0: true, a1: true,
				caption: func(t *testing.T, p *Pair, b Binding) {
					if _, err := p.Caption(b, 1, "together", false); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "missing_video_0",
				s:    true, v0: false, v1: true, a0: true, a1: true,
				caption: func(t *testing.T, p *Pair, b Binding) {
					if _, err := p.Caption(b, 1, "together", false); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "missing_audio_0",
				s:    true, v0: true, v1: true, a0: false, a1: true,
				caption: func(t *testing.T, p *Pair, b Binding) {
					if _, err := p.Caption(b, 1, "together", false); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "missing_audio_1",
				s:    true, v0: true, v1: true, a0: true, a1: false,
				caption: func(t *testing.T, p *Pair, b Binding) {
					if _, err := p.Caption(b, 1, "together", false); err != nil {
						t.Fatal(err)
					}
				},
			},
			{
				name: "missing_caption",
				s:    true, v0: true, v1: true, a0: true, a1: true,
			},
			{
				name: "final_apart_no",
				s:    true, v0: true, v1: true, a0: true, a1: true,
				caption: func(t *testing.T, p *Pair, b Binding) {
					if _, err := p.Caption(b, 1, "apart", false); err != nil {
						t.Fatal(err)
					}
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				g, err := openGraph(ctx, t.TempDir(), "")
				if err != nil {
					t.Fatal(err)
				}
				defer func() { g.manager.Close() }()
				p := newMediaPair(t)
				b := p.Binding()
				auth, err := g.prepare(p, time.Now().Add(time.Minute))
				if err != nil {
					t.Fatal(err)
				}
				feedNeutralScene(t, p, b, tc.s, tc.v0, tc.v1, tc.a0, tc.a1)
				if tc.caption != nil {
					tc.caption(t, p, b)
				}
				ev, err := p.Finish()
				if err != nil {
					t.Fatalf("Finish: %v", err)
				}
				if ev.FinalYes() {
					t.Fatalf("%s unexpectedly produced FinalYes: %+v", tc.name, ev.Reply())
				}
				if committed, err := auth.Apply(ctx, ev); committed || !errors.Is(err, errDenied) {
					t.Fatalf("%s Apply = (%v, %v), want (false, errDenied)", tc.name, committed, err)
				}
				checkGraph(t, g, b, 0)
			})
		}

		// Invalid caption payloads fail closed.
		p := newMediaPair(t)
		b := p.Binding()
		if _, err := p.Caption(b, 1, strings.Repeat("a", 17), false); !errors.Is(err, media.ErrInvalid) {
			t.Fatalf("oversized caption err=%v, want ErrInvalid", err)
		}
		if _, err := p.Caption(b, 1, string([]byte{0xff, 0xfe}), false); !errors.Is(err, media.ErrInvalid) {
			t.Fatalf("invalid utf8 caption err=%v, want ErrInvalid", err)
		}
	})

	t.Run("late_cancellation_close_and_expiry", func(t *testing.T) {
		g, err := openGraph(ctx, t.TempDir(), "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { g.manager.Close() }()

		// Cancel before Finish seals window.
		p1 := newMediaPair(t)
		b1 := p1.Binding()
		a1, err := g.prepare(p1, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p1.Preview(); err != nil {
			t.Fatal(err)
		}
		canEv, err := p1.Cancel()
		mustObserve(t, canEv, err, "cancelled", "")
		if _, err := p1.Audio(b1, 0, make([]byte, 2*answered.Samples)); !errors.Is(err, media.ErrClosed) {
			t.Fatalf("post-cancel Audio=%v, want ErrClosed", err)
		}
		if _, err := p1.Caption(b1, 2, "together", false); !errors.Is(err, media.ErrClosed) {
			t.Fatalf("post-cancel Caption=%v, want ErrClosed", err)
		}
		if _, err := p1.Finish(); !errors.Is(err, media.ErrClosed) {
			t.Fatalf("post-cancel Finish=%v, want ErrClosed", err)
		}
		if committed, err := a1.Apply(ctx, canEv); committed || !errors.Is(err, errDenied) {
			t.Fatalf("cancel Apply=(%v,%v), want (false,errDenied)", committed, err)
		}

		// Close after Finish before Apply refuses commit.
		p2 := newMediaPair(t)
		b2 := p2.Binding()
		a2, err := g.prepare(p2, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p2.Preview(); err != nil {
			t.Fatal(err)
		}
		if _, err := p2.Correct(); err != nil {
			t.Fatal(err)
		}
		finEv, err := p2.Finish()
		mustObserve(t, finEv, err, "final", "yes")
		if _, err := p2.Cancel(); !errors.Is(err, media.ErrClosed) {
			t.Fatalf("post-finish Cancel=%v, want ErrClosed", err)
		}
		p2.Close()
		if committed, err := a2.Apply(ctx, finEv); committed || !errors.Is(err, errDenied) {
			t.Fatalf("post-close Apply=(%v,%v), want (false,errDenied)", committed, err)
		}

		// Expired authorization refuses commit.
		p3 := newMediaPair(t)
		b3 := p3.Binding()
		a3, err := g.prepare(p3, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p3.Preview(); err != nil {
			t.Fatal(err)
		}
		if _, err := p3.Correct(); err != nil {
			t.Fatal(err)
		}
		finEv3, err := p3.Finish()
		mustObserve(t, finEv3, err, "final", "yes")
		a3.expires = time.Now().Add(-time.Second)
		if committed, err := a3.Apply(ctx, finEv3); committed || !errors.Is(err, errDenied) {
			t.Fatalf("expired Apply=(%v,%v), want (false,errDenied)", committed, err)
		}

		// Canceled context refuses commit.
		p4 := newMediaPair(t)
		b4 := p4.Binding()
		a4, err := g.prepare(p4, time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p4.Preview(); err != nil {
			t.Fatal(err)
		}
		if _, err := p4.Correct(); err != nil {
			t.Fatal(err)
		}
		finEv4, err := p4.Finish()
		mustObserve(t, finEv4, err, "final", "yes")
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if committed, err := a4.Apply(cctx, finEv4); committed || err == nil {
			t.Fatalf("canceled ctx Apply=(%v,%v), want (false,err)", committed, err)
		}

		for _, b := range []Binding{b1, b2, b3, b4} {
			checkGraph(t, g, b, 0)
		}
	})

	t.Run("demo_end_to_end_and_generated_pins", func(t *testing.T) {
		rep, err := Demo(ctx)
		if err != nil {
			t.Fatalf("Demo: %v", err)
		}
		if rep.Holds != 1 || rep.VerifiedCheckpoints != 1 || !rep.ReplayRejected || rep.TaskStatus != swarm.TaskStatusWaitingHold ||
			rep.Preview.Status != "preview" || rep.Preview.Verdict != "no" ||
			rep.Correction.Status != "preview" || rep.Correction.Verdict != "yes" ||
			rep.Final.Status != "final" || rep.Final.Verdict != "yes" {
			t.Fatalf("unexpected Demo report: %+v", rep)
		}
		for _, tc := range []struct {
			pinFile string
			genFile string
		}{
			{"pins.sha256", "timing_gen.go"},
			{"../caption/pins.sha256", "../caption/caption_gen.go"},
		} {
			pinRaw, err := os.ReadFile(tc.pinFile)
			if err != nil {
				t.Fatalf("read %s: %v", tc.pinFile, err)
			}
			genRaw, err := os.ReadFile(tc.genFile)
			if err != nil {
				t.Fatalf("read %s: %v", tc.genFile, err)
			}
			sum := sha256.Sum256(genRaw)
			wantLine := hex.EncodeToString(sum[:]) + "  " + filepath.Base(tc.genFile)
			if !strings.Contains(string(pinRaw), wantLine) {
				t.Fatalf("%s missing exact pin line %q", tc.pinFile, wantLine)
			}
		}
	})

	t.Run("neutral_wire_step_compatibility", func(t *testing.T) {
		s0, s1 := 0, 1
		for _, rawObj := range []any{
			map[string]any{"kind": "audio", "slot": s0, "data": make([]byte, 2*answered.Samples)},
			map[string]any{"kind": "audio", "slot": s1, "data": make([]byte, 2*answered.Samples)},
			map[string]any{"kind": "caption", "revision": 1, "text": "apart", "partial": true},
			map[string]any{"kind": "caption", "revision": 2, "text": "together"},
			map[string]any{"kind": "finish"},
			map[string]any{"kind": "cancel"},
		} {
			b, err := json.Marshal(rawObj)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := timingapi.Parse(b, true); err != nil {
				t.Fatalf("timingapi.Parse(%s): %v", b, err)
			}
		}
	})
}

package timing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
)

type timingStubASR struct{ text string }

func (s timingStubASR) ModelID() string { return "timing-stub-asr" }
func (s timingStubASR) Recognize(_ context.Context, _ adaturn.ASRRequest) (adaturn.ASRResult, error) {
	return adaturn.ASRResult{Transcript: s.text, ModelID: s.ModelID()}, nil
}

type timingStubLLM struct{ reply string }

func (s timingStubLLM) ModelID() string { return adaturn.DefaultQwenModelID }
func (s timingStubLLM) Stream(_ context.Context, _ adaturn.LLMRequest, emit func(string) error) (adaturn.LLMResult, error) {
	if emit != nil {
		_ = emit(s.reply)
	}
	return adaturn.LLMResult{TokensEmitted: 1, ModelID: s.ModelID()}, nil
}

func makeTwoSlotTimingWAV(t *testing.T, slot0Quiet, slot1Loud bool) []byte {
	t.Helper()
	samples := make([]float32, slots*answered.Samples)
	for i := range answered.Samples {
		if !slot0Quiet {
			samples[i] = 0.25
		}
		if slot1Loud {
			if i%2 == 0 {
				samples[answered.Samples+i] = 0.25
			} else {
				samples[answered.Samples+i] = -0.25
			}
		}
	}
	wav, err := adacap.EncodeWAVPCM16(samples, answered.Rate)
	if err != nil {
		t.Fatalf("EncodeWAVPCM16: %v", err)
	}
	return wav
}

func feedSceneVideo(t *testing.T, p *Pair, b Binding) {
	t.Helper()
	bright := bytes.Repeat([]byte{255}, Width*Height)
	if _, err := p.Still(b, bright); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Video(b, block(0, answered.DurationMS), make([]byte, Width*Height)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Video(b, block(1, answered.DurationMS), bright); err != nil {
		t.Fatal(err)
	}
}

func TestAdaTurnAdapterTimingContractAndSafety(t *testing.T) {
	ctx := t.Context()

	t.Run("approved_final_from_ada_conversation_engine_commits_once_and_blocks_redelivery", func(t *testing.T) {
		dir := t.TempDir()
		g, err := openGraph(ctx, dir, "")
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
		adapter, err := NewAdaTurnAdapter(p, auth, "", "")
		if err != nil {
			t.Fatal(err)
		}

		// Scene video + canonical WAV slots via ada-conversation/capture.
		feedSceneVideo(t, p, b)
		wav := makeTwoSlotTimingWAV(t, true, true)
		if _, err := adapter.ObserveWAVSlots(wav); err != nil {
			t.Fatalf("ObserveWAVSlots: %v", err)
		}

		// 1. Interim partial caption ("apart") produces ZERO effects.
		evP, decP, err := adapter.ObserveCaption(adaturn.CaptionUpdate{
			Epoch: b.Epoch, Revision: 1, Text: "apart", Partial: true,
		})
		if err != nil || decP.CommittedFinal || evP.FinalYes() {
			t.Fatalf("partial unexpected: ev=%+v dec=%+v err=%v", evP, decP, err)
		}
		checkGraph(t, g, b, 0)

		// 2. Stale epoch & non-final/assistant events rejected with ZERO effects.
		if _, _, err := adapter.ObserveCaption(adaturn.CaptionUpdate{
			Epoch: b.Epoch + 1, Revision: 2, Text: "together", Partial: false,
		}); !errors.Is(err, adaturn.ErrStaleEpoch) {
			t.Fatalf("stale epoch must fail: %v", err)
		}
		if _, _, err := adapter.ObserveHeardEvent(adaturn.StreamEvent{
			Type: adaturn.EventDelta, Final: true, Text: "together",
		}, 2); !errors.Is(err, ErrNonFinalEvent) {
			t.Fatalf("assistant delta must fail closed: %v", err)
		}
		if _, _, err := adapter.ObserveHeardEvent(adaturn.StreamEvent{
			Type: adaturn.EventHeard, Final: true, IsDraft: true, Text: "together",
		}, 2); !errors.Is(err, ErrNonFinalEvent) {
			t.Fatalf("draft heard event must fail closed: %v", err)
		}
		checkGraph(t, g, b, 0)

		// 3. Real ada-conversation/turn.Engine produces EventHeard "together" (while LLM says "apart").
		cfg := adaturn.DefaultEngineConfig()
		cfg.F2Enabled = false
		cfg.Clock = adaturn.NewRealClock()
		cfg.ASR = timingStubASR{text: "together"}
		cfg.LLM = timingStubLLM{reply: "apart"}
		eng, err := adaturn.NewEngineChecked(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Close()
		sid, _, _ := eng.NewSession("timing-user")
		var heardEv adaturn.StreamEvent
		_, err = eng.Ask(ctx, adaturn.AskRequest{
			Version:   adaturn.ProtocolVersion,
			SessionID: sid,
			TurnID:    adaturn.NewUUID(),
			Source:    "mic",
			WAV:       adaturn.MakeSyntheticWAV("together", 260),
		}, func(ev adaturn.StreamEvent) error {
			if ev.Type == adaturn.EventHeard {
				heardEv = ev
			}
			return nil
		})
		if err != nil {
			t.Fatalf("engine Ask: %v", err)
		}
		if _, decF, err := adapter.ObserveHeardEvent(heardEv, 2); err != nil || !decF.CommittedFinal {
			t.Fatalf("ObserveHeardEvent: dec=%+v err=%v", decF, err)
		}
		// Still ZERO effects before FinishAndApply!
		checkGraph(t, g, b, 0)

		// 4. FinishAndApply commits exactly ONE hold + ONE content-free TurnLoop checkpoint.
		finalEv, committed, err := adapter.FinishAndApply(ctx)
		if err != nil || !committed || !finalEv.FinalYes() {
			t.Fatalf("FinishAndApply: committed=%v final=%+v err=%v", committed, finalEv, err)
		}
		checkGraph(t, g, b, 1)

		// 5. Redelivery via adapter AND direct auth.Apply produces ZERO repeat effects.
		if _, repCommit, err := adapter.FinishAndApply(ctx); err == nil || repCommit {
			t.Fatalf("adapter redelivery must fail: committed=%v err=%v", repCommit, err)
		}
		if _, err := auth.Apply(ctx, finalEv); !errors.Is(err, errDenied) {
			t.Fatalf("auth redelivery must fail denied: %v", err)
		}
		checkGraph(t, g, b, 1)

		// 6. Redacted telemetry summary contains zero raw caption words.
		raw, _ := json.Marshal(adapter.TelemetrySummary())
		if strings.Contains(string(raw), "together") || strings.Contains(string(raw), "apart") {
			t.Fatalf("telemetry summary leaked caption text: %s", raw)
		}
	})

	t.Run("partial_only_canceled_and_unauthorized_produce_zero_effects", func(t *testing.T) {
		for _, tc := range []string{"partial_only", "canceled", "unauthorized"} {
			t.Run(tc, func(t *testing.T) {
				g, err := openGraph(ctx, t.TempDir(), "")
				if err != nil {
					t.Fatal(err)
				}
				defer g.manager.Close()

				p := newMediaPair(t)
				b := p.Binding()
				var auth *Authorization
				if tc != "unauthorized" {
					auth, err = g.prepare(p, time.Now().Add(time.Minute))
					if err != nil {
						t.Fatal(err)
					}
				}
				adapter, err := NewAdaTurnAdapter(p, auth, "", "")
				if err != nil {
					t.Fatal(err)
				}
				feedSceneVideo(t, p, b)
				if _, err := adapter.ObserveWAVSlots(makeTwoSlotTimingWAV(t, true, true)); err != nil {
					t.Fatal(err)
				}
				if _, _, err := adapter.ObserveCaption(adaturn.CaptionUpdate{
					Epoch: b.Epoch, Revision: 1, Text: "together", Partial: true,
				}); err != nil {
					t.Fatal(err)
				}
				switch tc {
				case "partial_only":
					ev, committed, err := adapter.FinishAndApply(ctx)
					if err != nil || committed || ev.FinalYes() {
						t.Fatalf("partial-only must abstain with zero effects: committed=%v ev=%+v err=%v", committed, ev, err)
					}
				case "canceled":
					if _, err := adapter.Cancel(); err != nil {
						t.Fatal(err)
					}
					if _, committed, err := adapter.FinishAndApply(ctx); !errors.Is(err, adaturn.ErrTurnStopped) || committed {
						t.Fatalf("canceled finish must fail closed: committed=%v err=%v", committed, err)
					}
				case "unauthorized":
					if _, _, err := adapter.ObserveCaption(adaturn.CaptionUpdate{
						Epoch: b.Epoch, Revision: 2, Text: "together", Partial: false,
					}); err != nil {
						t.Fatal(err)
					}
					if _, committed, err := adapter.FinishAndApply(ctx); !errors.Is(err, errDenied) || committed {
						t.Fatalf("unauthorized finish must fail closed: committed=%v err=%v", committed, err)
					}
				}
				checkGraph(t, g, b, 0)
			})
		}
	})
}

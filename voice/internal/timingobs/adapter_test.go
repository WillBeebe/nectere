package timingobs

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
)

type stubASR struct{ text string }

func (s stubASR) ModelID() string { return "stub-asr" }
func (s stubASR) Recognize(_ context.Context, _ adaturn.ASRRequest) (adaturn.ASRResult, error) {
	return adaturn.ASRResult{Transcript: s.text, ModelID: s.ModelID()}, nil
}

type stubLLM struct{ reply string }

func (s stubLLM) ModelID() string { return adaturn.DefaultQwenModelID }
func (s stubLLM) Stream(_ context.Context, _ adaturn.LLMRequest, emit func(string) error) (adaturn.LLMResult, error) {
	if emit != nil {
		_ = emit(s.reply)
	}
	return adaturn.LLMResult{TokensEmitted: 1, ModelID: s.ModelID()}, nil
}

func makeWAV(t *testing.T, rate, totalSamples int) []byte {
	t.Helper()
	samples := make([]float32, totalSamples)
	for i := totalSamples / 2; i < totalSamples; i++ {
		if i%2 == 0 {
			samples[i] = 0.25
		} else {
			samples[i] = -0.25
		}
	}
	if rate == SampleRate {
		wav, err := adacap.EncodeWAVPCM16(samples, rate)
		if err != nil {
			t.Fatalf("EncodeWAVPCM16(%d): %v", rate, err)
		}
		return wav
	}
	var b bytes.Buffer
	dataLen := uint32(totalSamples * 2)
	b.WriteString("RIFF")
	_ = binary.Write(&b, binary.LittleEndian, uint32(36+dataLen))
	b.WriteString("WAVEfmt ")
	_ = binary.Write(&b, binary.LittleEndian, uint32(16))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1))
	_ = binary.Write(&b, binary.LittleEndian, uint32(rate))
	_ = binary.Write(&b, binary.LittleEndian, uint32(rate*2))
	_ = binary.Write(&b, binary.LittleEndian, uint16(2))
	_ = binary.Write(&b, binary.LittleEndian, uint16(16))
	b.WriteString("data")
	_ = binary.Write(&b, binary.LittleEndian, dataLen)
	for _, v := range samples {
		_ = binary.Write(&b, binary.LittleEndian, int16(v*32767))
	}
	return b.Bytes()
}

func TestDecodeWAVSlotsAndResampling(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wav     []byte
		wantErr bool
	}{
		{"canonical_16k", makeWAV(t, 16000, 640), false},
		{"non_canonical_8k_rejected", makeWAV(t, 8000, 400), true},
		{"non_canonical_48k_rejected", makeWAV(t, 48000, 2400), true},
		{"invalid_bytes", []byte("not-a-wav"), true},
		{"too_short", makeWAV(t, 16000, 100), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := DecodeWAVSlots(tc.wav)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidTimingAudio) {
					t.Fatalf("err=%v, want ErrInvalidTimingAudio", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if len(got[0]) != SlotBytes || len(got[1]) != SlotBytes {
				t.Fatalf("slot byte lengths=(%d,%d), want (%d,%d)", len(got[0]), len(got[1]), SlotBytes, SlotBytes)
			}
		})
	}
}

func TestObserverContractEngineAndRedaction(t *testing.T) {
	if _, err := NewObserver(0, "", ""); !errors.Is(err, ErrInvalidEpoch) {
		t.Fatalf("zero epoch err=%v, want ErrInvalidEpoch", err)
	}
	obs, err := NewObserver(1, "sess-v04", "turn-v04")
	if err != nil {
		t.Fatal(err)
	}
	steps, err := obs.WAVSteps(makeWAV(t, 16000, 640))
	if err != nil || len(steps) != 2 || steps[0].Kind != "audio" || *steps[0].Slot != 0 || *steps[1].Slot != 1 {
		t.Fatalf("WAVSteps=(%+v, %v)", steps, err)
	}

	// Partial caption accepted without finalizing.
	stP, okP, decP, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "apart", Partial: true})
	if err != nil || !okP || decP.CommittedFinal || obs.HasFinalCaption() || stP.Kind != "caption" || !stP.Partial || stP.Text != "apart" {
		t.Fatalf("partial unexpected: st=%+v ok=%v dec=%+v err=%v", stP, okP, decP, err)
	}
	// Invalid revision & stale epoch fail closed.
	if _, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 0, Text: "together"}); !errors.Is(err, adaturn.ErrInvalidRequest) {
		t.Fatalf("rev 0 err=%v", err)
	}
	if _, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 2, Revision: 2, Text: "together"}); !errors.Is(err, adaturn.ErrStaleEpoch) {
		t.Fatalf("stale epoch err=%v", err)
	}
	// Non-final, draft, delta, and phrase events fail closed.
	for _, bad := range []adaturn.StreamEvent{
		{Type: adaturn.EventHeard, Final: false, Text: "together"},
		{Type: adaturn.EventHeard, Final: true, IsDraft: true, Text: "together"},
		{Type: adaturn.EventDelta, Final: true, Text: "together"},
		{Type: adaturn.EventPhrase, Final: true, Text: "together"},
	} {
		if _, _, _, err := obs.ObserveHeardEvent(bad, 2); !errors.Is(err, ErrNonFinalEvent) {
			t.Fatalf("bad event %+v err=%v, want ErrNonFinalEvent", bad, err)
		}
	}

	// Real ada-conversation/turn.Engine produces EventHeard "together" while LLM emits "apart".
	cfg := adaturn.DefaultEngineConfig()
	cfg.F2Enabled = false
	cfg.Clock = adaturn.NewRealClock()
	cfg.ASR = stubASR{text: "together"}
	cfg.LLM = stubLLM{reply: "apart"}
	eng, err := adaturn.NewEngineChecked(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	sid, _, _ := eng.NewSession("timing-user")
	var heard adaturn.StreamEvent
	if _, err := eng.Ask(t.Context(), adaturn.AskRequest{
		Version: adaturn.ProtocolVersion, SessionID: sid, TurnID: adaturn.NewUUID(),
		Source: "mic", WAV: adaturn.MakeSyntheticWAV("together", 260),
	}, func(ev adaturn.StreamEvent) error {
		if ev.Type == adaturn.EventHeard {
			heard = ev
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	stF, okF, decF, err := obs.ObserveHeardEvent(heard, 2)
	if err != nil || !okF || !decF.CommittedFinal || !obs.HasFinalCaption() || stF.Partial || stF.Text != "together" {
		t.Fatalf("final unexpected: st=%+v ok=%v dec=%+v err=%v", stF, okF, decF, err)
	}
	// Finish step seals observer once (no duplicate finish).
	fin, err := obs.FinishStep()
	if err != nil || fin.Kind != "finish" {
		t.Fatalf("FinishStep=(%+v, %v)", fin, err)
	}
	if _, err := obs.FinishStep(); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("second FinishStep err=%v, want ErrTurnStopped", err)
	}
	// Redacted telemetry contains zero raw caption words.
	rawTel, _ := json.Marshal(obs.TelemetrySummary())
	if strings.Contains(string(rawTel), "together") || strings.Contains(string(rawTel), "apart") {
		t.Fatalf("telemetry leaked caption text: %s", rawTel)
	}
}

func TestObserverCancelSealsWindow(t *testing.T) {
	obs, err := NewObserver(1, "sess-c", "turn-c")
	if err != nil {
		t.Fatal(err)
	}
	if st := obs.Cancel(); st.Kind != "cancel" {
		t.Fatalf("Cancel=%+v", st)
	}
	if _, err := obs.WAVSteps(makeWAV(t, 16000, 640)); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("post-cancel WAV err=%v", err)
	}
	if _, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "together"}); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("post-cancel caption err=%v", err)
	}
	if _, err := obs.FinishStep(); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("post-cancel finish err=%v", err)
	}
}

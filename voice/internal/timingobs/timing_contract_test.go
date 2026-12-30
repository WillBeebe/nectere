package timingobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	adaturn "github.com/WillBeebe/ada-conversation/turn"
)

type timingReplyWire struct {
	Continuation string `json:"continuation,omitempty"`
	Status       string `json:"status"`
	Verdict      string `json:"verdict,omitempty"`
	Receipt      uint64 `json:"receipt,omitempty"`
	Revision     uint64 `json:"revision,omitempty"`
	Applied      bool   `json:"applied"`
	Checkpoint   bool   `json:"checkpoint"`
	Error        string `json:"error,omitempty"`
}

// mockTimingHost enforces bearer auth, single-use continuation rotation,
// single-hold application, and server-side final-yes evaluation over HTTP.
type mockTimingHost struct {
	token         string
	checkpointOK  bool
	mu            sync.Mutex
	seq           int
	expectedCont  string
	open          bool
	closed        bool
	hasStill      bool
	audioSlots    int
	videoSlots    int
	finalCaption  string
	hasFinal      bool
	holdApplied   atomic.Int32
	checkpoints   atomic.Int32
	recordedKinds []string
	heldTask      string
}

func (h *mockTimingHost) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+h.token {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var step struct {
		Kind         string `json:"kind"`
		Continuation string `json:"continuation"`
		HoldIfYes    string `json:"hold_if_yes"`
		Slot         *int   `json:"slot"`
		Data         []byte `json:"data"`
		Text         string `json:"text"`
		Revision     uint64 `json:"revision"`
		Partial      bool   `json:"partial"`
	}
	if err := json.NewDecoder(r.Body).Decode(&step); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recordedKinds = append(h.recordedKinds, step.Kind)

	nextCont := func() string {
		h.seq++
		h.expectedCont = fmt.Sprintf("cont-%d", h.seq)
		return h.expectedCont
	}

	if step.Kind == "open" {
		if h.open || h.closed || strings.TrimSpace(step.HoldIfYes) == "" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		h.open = true
		h.heldTask = step.HoldIfYes
		_ = json.NewEncoder(w).Encode(timingReplyWire{Status: "open", Continuation: nextCont()})
		return
	}
	if !h.open || step.Continuation == "" || step.Continuation != h.expectedCont {
		w.WriteHeader(http.StatusConflict)
		return
	}
	switch step.Kind {
	case "still":
		if len(step.Data) != 64*36 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		h.hasStill = true
		_ = json.NewEncoder(w).Encode(timingReplyWire{Status: "accepted", Continuation: nextCont()})
	case "video":
		if step.Slot == nil || len(step.Data) != 64*36 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		h.videoSlots++
		_ = json.NewEncoder(w).Encode(timingReplyWire{Status: "accepted", Continuation: nextCont()})
	case "audio":
		if step.Slot == nil || len(step.Data) != SlotBytes {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		h.audioSlots++
		_ = json.NewEncoder(w).Encode(timingReplyWire{Status: "accepted", Continuation: nextCont()})
	case "caption":
		verdict := "no"
		receipt := uint64(6)
		if step.Text == "together" {
			verdict = "yes"
			receipt = 7
		}
		if !step.Partial {
			h.hasFinal = true
			h.finalCaption = step.Text
		}
		_ = json.NewEncoder(w).Encode(timingReplyWire{
			Status:       "preview",
			Verdict:      verdict,
			Receipt:      receipt,
			Revision:     step.Revision,
			Continuation: nextCont(),
		})
	case "cancel":
		h.open = false
		h.closed = true
		h.expectedCont = ""
		_ = json.NewEncoder(w).Encode(timingReplyWire{Status: "canceled"})
	case "finish":
		h.open = false
		h.closed = true
		h.expectedCont = ""
		if h.hasFinal && h.finalCaption == "together" && h.hasStill && h.videoSlots == 2 && h.audioSlots == 2 && h.holdApplied.Load() == 0 {
			h.holdApplied.Add(1)
			if h.checkpointOK {
				h.checkpoints.Add(1)
			}
			_ = json.NewEncoder(w).Encode(timingReplyWire{
				Status:     "final",
				Verdict:    "yes",
				Receipt:    11,
				Applied:    true,
				Checkpoint: h.checkpointOK,
			})
			return
		}
		_ = json.NewEncoder(w).Encode(timingReplyWire{Status: "final", Verdict: "no", Receipt: 11})
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func sceneVideoSteps() []Step {
	z, o := 0, 1
	white := bytes.Repeat([]byte{255}, 64*36)
	return []Step{
		{Kind: "still", Data: white},
		{Kind: "video", Slot: &z, Data: make([]byte, 64*36)},
		{Kind: "video", Slot: &o, Data: white},
	}
}

func TestAdaTurnAdapterTimingContractAndSafety(t *testing.T) {
	ctx := t.Context()
	const tok = "timing-operator-token"

	t.Run("approved_final_from_ada_conversation_engine_commits_once_and_blocks_redelivery", func(t *testing.T) {
		host := &mockTimingHost{token: tok, checkpointOK: true}
		srv := httptest.NewServer(host)
		defer srv.Close()

		obs, err := NewObserver(1, "sess-tc-1", "turn-tc-1")
		if err != nil {
			t.Fatal(err)
		}
		steps := append([]Step(nil), sceneVideoSteps()...)
		audioSteps, err := obs.WAVSteps(makeWAV(t, SampleRate, Slots*SlotSamples))
		if err != nil {
			t.Fatalf("WAVSteps: %v", err)
		}
		steps = append(steps, audioSteps...)

		// 1. Interim partial caption ("apart") produces preview only, zero effects.
		stP, okP, decP, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "apart", Partial: true})
		if err != nil || !okP || decP.CommittedFinal {
			t.Fatalf("partial unexpected: st=%+v ok=%v dec=%+v err=%v", stP, okP, decP, err)
		}
		steps = append(steps, stP)

		// 2. Stale epoch & non-final/assistant events rejected fail-closed.
		if _, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 2, Revision: 2, Text: "together"}); !errors.Is(err, adaturn.ErrStaleEpoch) {
			t.Fatalf("stale epoch err=%v", err)
		}
		if _, _, _, err := obs.ObserveHeardEvent(adaturn.StreamEvent{Type: adaturn.EventDelta, Final: true, Text: "together"}, 2); !errors.Is(err, ErrNonFinalEvent) {
			t.Fatalf("delta err=%v", err)
		}
		if _, _, _, err := obs.ObserveHeardEvent(adaturn.StreamEvent{Type: adaturn.EventHeard, Final: true, IsDraft: true, Text: "together"}, 2); !errors.Is(err, ErrNonFinalEvent) {
			t.Fatalf("draft err=%v", err)
		}

		// 3. Real ada-conversation/turn.Engine emits EventHeard "together" while LLM emits "apart".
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
		var heardEv adaturn.StreamEvent
		if _, err := eng.Ask(ctx, adaturn.AskRequest{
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
		}); err != nil {
			t.Fatalf("engine Ask: %v", err)
		}
		stF, okF, decF, err := obs.ObserveHeardEvent(heardEv, 2)
		if err != nil || !okF || !decF.CommittedFinal || stF.Text != "together" {
			t.Fatalf("ObserveHeardEvent: st=%+v ok=%v dec=%+v err=%v", stF, okF, decF, err)
		}
		finStep, err := obs.FinishStep()
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, stF, finStep)

		// 4. Forward via public voicecli.RunTimingEndpoint -> single hold + checkpoint, zero continuation/token leak.
		var out bytes.Buffer
		if err := ForwardEndpoint(ctx, srv.Client(), srv.URL+"/api/swarms/swm-1/voice-timing", tok, "spec", steps, &out); err != nil {
			t.Fatalf("ForwardEndpoint: %v", err)
		}
		if host.holdApplied.Load() != 1 || host.checkpoints.Load() != 1 || host.heldTask != "spec" {
			t.Fatalf("unexpected host state: holds=%d checkpoints=%d task=%q", host.holdApplied.Load(), host.checkpoints.Load(), host.heldTask)
		}
		if strings.Contains(out.String(), "cont-") || strings.Contains(out.String(), tok) {
			t.Fatalf("output leaked continuation or token: %s", out.String())
		}
		lines := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n"))
		var last timingReplyWire
		if err := json.Unmarshal(lines[len(lines)-1], &last); err != nil {
			t.Fatal(err)
		}
		if last.Status != "final" || last.Verdict != "yes" || !last.Applied || !last.Checkpoint || last.Receipt != 11 {
			t.Fatalf("unexpected final reply: %+v", last)
		}

		// 5. Redelivery via observer AND re-forwarding against closed host fail with zero repeat effects.
		if _, err := obs.FinishStep(); !errors.Is(err, adaturn.ErrTurnStopped) {
			t.Fatalf("observer redelivery err=%v, want ErrTurnStopped", err)
		}
		if err := ForwardEndpoint(ctx, srv.Client(), srv.URL+"/api/swarms/swm-1/voice-timing", tok, "spec", steps, nil); err == nil {
			t.Fatal("expected duplicate forward against closed host to fail")
		}
		if host.holdApplied.Load() != 1 || host.checkpoints.Load() != 1 {
			t.Fatalf("redelivery mutated host: holds=%d checkpoints=%d", host.holdApplied.Load(), host.checkpoints.Load())
		}

		// 6. Redacted telemetry contains zero raw caption words.
		raw, _ := json.Marshal(obs.TelemetrySummary())
		if strings.Contains(string(raw), "together") || strings.Contains(string(raw), "apart") {
			t.Fatalf("telemetry leaked caption text: %s", raw)
		}
	})

	t.Run("partial_only_canceled_and_unauthorized_produce_zero_effects", func(t *testing.T) {
		for _, tc := range []string{"partial_only", "canceled", "unauthorized"} {
			t.Run(tc, func(t *testing.T) {
				host := &mockTimingHost{token: tok, checkpointOK: true}
				srv := httptest.NewServer(host)
				defer srv.Close()

				obs, err := NewObserver(1, "", "")
				if err != nil {
					t.Fatal(err)
				}
				steps := append([]Step(nil), sceneVideoSteps()...)
				audioSteps, err := obs.WAVSteps(makeWAV(t, SampleRate, Slots*SlotSamples))
				if err != nil {
					t.Fatal(err)
				}
				steps = append(steps, audioSteps...)
				stP, okP, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "together", Partial: true})
				if err != nil || !okP {
					t.Fatalf("partial: ok=%v err=%v", okP, err)
				}
				steps = append(steps, stP)

				switch tc {
				case "partial_only":
					fin, err := obs.FinishStep()
					if err != nil {
						t.Fatal(err)
					}
					steps = append(steps, fin)
					if err := ForwardEndpoint(ctx, srv.Client(), srv.URL, tok, "spec", steps, nil); err != nil {
						t.Fatalf("partial_only forward: %v", err)
					}
				case "canceled":
					cancelStep := obs.Cancel()
					if _, err := obs.FinishStep(); !errors.Is(err, adaturn.ErrTurnStopped) {
						t.Fatalf("canceled FinishStep err=%v", err)
					}
					steps = append(steps, cancelStep)
					if err := ForwardEndpoint(ctx, srv.Client(), srv.URL, tok, "spec", steps, nil); err != nil {
						t.Fatalf("canceled forward: %v", err)
					}
				case "unauthorized":
					stF, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 2, Text: "together"})
					if err != nil {
						t.Fatal(err)
					}
					fin, err := obs.FinishStep()
					if err != nil {
						t.Fatal(err)
					}
					steps = append(steps, stF, fin)
					if err := ForwardEndpoint(ctx, srv.Client(), srv.URL, "wrong-token", "spec", steps, nil); err == nil {
						t.Fatal("expected unauthorized forward to fail")
					}
				}
				if host.holdApplied.Load() != 0 || host.checkpoints.Load() != 0 {
					t.Fatalf("%s produced effects: holds=%d checkpoints=%d", tc, host.holdApplied.Load(), host.checkpoints.Load())
				}
			})
		}
	})

	t.Run("applied_true_checkpoint_false_surfaces_error_and_redirect_refused", func(t *testing.T) {
		host := &mockTimingHost{token: tok, checkpointOK: false}
		srv := httptest.NewServer(host)
		defer srv.Close()

		obs, err := NewObserver(1, "", "")
		if err != nil {
			t.Fatal(err)
		}
		steps := append([]Step(nil), sceneVideoSteps()...)
		audioSteps, err := obs.WAVSteps(makeWAV(t, SampleRate, Slots*SlotSamples))
		if err != nil {
			t.Fatal(err)
		}
		stF, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "together"})
		if err != nil {
			t.Fatal(err)
		}
		fin, err := obs.FinishStep()
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, audioSteps...)
		steps = append(steps, stF, fin)

		if err := ForwardEndpoint(ctx, srv.Client(), srv.URL, tok, "spec", steps, nil); err == nil || !strings.Contains(err.Error(), "hold committed, checkpoint failed") {
			t.Fatalf("checkpoint failure err=%v, want hold committed, checkpoint failed", err)
		}

		var targetHits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHits.Add(1)
		}))
		defer target.Close()
		redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
		}))
		defer redir.Close()
		if err := ForwardEndpoint(ctx, redir.Client(), redir.URL, tok, "spec", steps, nil); err == nil || targetHits.Load() != 0 {
			t.Fatalf("redirect = (hits=%d, err=%v)", targetHits.Load(), err)
		}
	})
}

func TestB01_AdaTurnAdapterCharacterization(t *testing.T) {
	ctx := t.Context()

	t.Run("rejects_zero_epoch_and_invalid_ids", func(t *testing.T) {
		if _, err := NewObserver(0, "", ""); !errors.Is(err, ErrInvalidEpoch) {
			t.Fatalf("zero epoch err=%v, want ErrInvalidEpoch", err)
		}
		if _, err := NewObserver(1, "bad/sess", "turn-1"); err == nil {
			t.Fatal("expected invalid session id to fail")
		}
	})

	t.Run("invalid_wav_and_nonfinal_events_have_zero_effects", func(t *testing.T) {
		obs, err := NewObserver(1, "sess-b01", "turn-b01")
		if err != nil {
			t.Fatal(err)
		}
		if obs.Epoch() != 1 {
			t.Fatalf("Epoch=%d, want 1", obs.Epoch())
		}
		if _, err := obs.WAVSteps([]byte("not-a-wav")); !errors.Is(err, ErrInvalidTimingAudio) {
			t.Fatalf("invalid WAV err=%v, want ErrInvalidTimingAudio", err)
		}
		if _, err := obs.WAVSteps(makeWAV(t, SampleRate, 100)); !errors.Is(err, ErrInvalidTimingAudio) {
			t.Fatalf("short WAV err=%v, want ErrInvalidTimingAudio", err)
		}
		if _, err := obs.WAVSteps(makeWAV(t, SampleRate, Slots*SlotSamples)); err != nil {
			t.Fatalf("valid WAVSteps: %v", err)
		}
		for _, badEv := range []adaturn.StreamEvent{
			{Type: adaturn.EventHeard, Final: false, Text: "together"},
			{Type: adaturn.EventHeard, Final: true, IsDraft: true, Text: "together"},
			{Type: adaturn.EventDelta, Final: true, Text: "together"},
		} {
			if _, _, _, err := obs.ObserveHeardEvent(badEv, 1); !errors.Is(err, ErrNonFinalEvent) {
				t.Fatalf("bad event %+v err=%v, want ErrNonFinalEvent", badEv, err)
			}
		}
		if _, okP, decP, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "together", Partial: true}); err != nil || !okP || decP.CommittedFinal {
			t.Fatalf("partial unexpected: ok=%v dec=%+v err=%v", okP, decP, err)
		}
		if _, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 0, Text: "together"}); !errors.Is(err, adaturn.ErrInvalidRequest) {
			t.Fatalf("zero revision err=%v, want ErrInvalidRequest", err)
		}
		if st := obs.Cancel(); st.Kind != "cancel" {
			t.Fatalf("Cancel=%+v", st)
		}
		if _, err := obs.WAVSteps(makeWAV(t, SampleRate, Slots*SlotSamples)); !errors.Is(err, adaturn.ErrTurnStopped) {
			t.Fatalf("post-cancel WAV err=%v", err)
		}
		if _, _, _, err := obs.ObserveCaption(adaturn.CaptionUpdate{Epoch: 1, Revision: 2, Text: "together"}); !errors.Is(err, adaturn.ErrTurnStopped) {
			t.Fatalf("post-cancel caption err=%v", err)
		}
		if _, err := obs.FinishStep(); !errors.Is(err, adaturn.ErrTurnStopped) {
			t.Fatalf("post-cancel finish err=%v", err)
		}
	})

	t.Run("apart_final_abstains_and_telemetry_is_redacted", func(t *testing.T) {
		const tok = "b01-tok"
		host := &mockTimingHost{token: tok, checkpointOK: true}
		srv := httptest.NewServer(host)
		defer srv.Close()

		obs, err := NewObserver(1, "sess-b01-2", "turn-b01-2")
		if err != nil {
			t.Fatal(err)
		}
		steps := append([]Step(nil), sceneVideoSteps()...)
		audioSteps, err := obs.WAVSteps(makeWAV(t, SampleRate, Slots*SlotSamples))
		if err != nil {
			t.Fatal(err)
		}
		stF, okF, dec, err := obs.ObserveHeardEvent(adaturn.StreamEvent{Type: adaturn.EventHeard, Final: true, Text: "apart"}, 1)
		if err != nil || !okF || !dec.CommittedFinal {
			t.Fatalf("final apart unexpected: ok=%v dec=%+v err=%v", okF, dec, err)
		}
		fin, err := obs.FinishStep()
		if err != nil {
			t.Fatal(err)
		}
		steps = append(steps, audioSteps...)
		steps = append(steps, stF, fin)
		if err := Forward(ctx, srv.Client(), srv.URL, "swm-b01", tok, "spec", steps, nil); err != nil {
			t.Fatalf("Forward(apart): %v", err)
		}
		if host.holdApplied.Load() != 0 || host.checkpoints.Load() != 0 {
			t.Fatalf("apart final applied hold: holds=%d checkpoints=%d", host.holdApplied.Load(), host.checkpoints.Load())
		}
		raw, err := json.Marshal(obs.TelemetrySummary())
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "apart") || strings.Contains(string(raw), "together") {
			t.Fatalf("telemetry leaked raw caption text: %s", raw)
		}
	})
}

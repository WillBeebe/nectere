package voicegraph

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adarelay "github.com/WillBeebe/ada-conversation/relay"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
)

type stubASR struct {
	text  string
	calls atomic.Int64
}

func (s *stubASR) ModelID() string { return "stub-whisper" }
func (s *stubASR) Recognize(_ context.Context, _ adaturn.ASRRequest) (adaturn.ASRResult, error) {
	s.calls.Add(1)
	return adaturn.ASRResult{Transcript: s.text, ModelID: s.ModelID()}, nil
}

type stubLLM struct {
	reply string
	calls atomic.Int64
}

func (s *stubLLM) ModelID() string { return adaturn.DefaultQwenModelID }
func (s *stubLLM) Stream(_ context.Context, _ adaturn.LLMRequest, emit func(string) error) (adaturn.LLMResult, error) {
	s.calls.Add(1)
	if emit != nil {
		_ = emit(s.reply)
	}
	return adaturn.LLMResult{TokensEmitted: 2, ModelID: s.ModelID()}, nil
}

func newStubConversationEngine(t *testing.T, transcript, assistantReply string) (*adaturn.Engine, *stubASR, *stubLLM) {
	t.Helper()
	asr := &stubASR{text: transcript}
	llm := &stubLLM{reply: assistantReply}
	cfg := adaturn.DefaultEngineConfig()
	cfg.F2Enabled = false
	cfg.Clock = adaturn.NewRealClock()
	cfg.ASR = asr
	cfg.LLM = llm
	eng, err := adaturn.NewEngineChecked(cfg)
	if err != nil {
		t.Fatalf("NewEngineChecked: %v", err)
	}
	t.Cleanup(func() { eng.Close() })
	return eng, asr, llm
}

func TestAdaClientConversationEngineLoopbackAndLegacyRollback(t *testing.T) {
	wav := adaturn.MakeSyntheticWAV("hold auth tests", 320)

	// 1. Direct in-process ada-conversation/turn.Engine: extracts ONLY verified EventHeard,
	// never delegates command authority to LLM reply ("cancel release").
	eng, _, _ := newStubConversationEngine(t, "hold auth tests", "cancel release")
	direct := NewAdaClient(AdaConfig{
		ConversationEngine: eng,
	})
	if !direct.UsingAdaConversation() || direct.AdapterMode() != AdapterModeAdaConversation {
		t.Fatalf("expected ada-conversation mode, got %q", direct.AdapterMode())
	}
	tr, err := direct.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "Tasks: auth_tests")
	if err != nil {
		t.Fatalf("direct TranscribeAudio: %v", err)
	}
	if tr.Text != "hold auth tests" {
		t.Fatalf("got %q, want heard transcript %q (must ignore LLM reply)", tr.Text, "hold auth tests")
	}

	// 2. Checked loopback HTTP ada07/v1 transport with Bearer auth.
	const convTok = "nectere-v03-conv-bearer-secret"
	httpEng, _, _ := newStubConversationEngine(t, "skip ui build", "pause the swarm")
	srv := httptest.NewServer(adarelay.BearerAuthMiddleware(convTok, adaturn.NewServer(httpEng)))
	defer srv.Close()

	httpClient := NewAdaClient(AdaConfig{
		ConversationURL:   srv.URL,
		ConversationToken: convTok,
	})
	tr2, err := httpClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "Tasks: ui_build")
	if err != nil {
		t.Fatalf("loopback HTTP TranscribeAudio: %v", err)
	}
	if tr2.Text != "skip ui build" {
		t.Fatalf("got %q, want %q", tr2.Text, "skip ui build")
	}

	// 3. Fail-closed checks: non-loopback host, embedded creds, missing token, wrong token.
	for _, bad := range []AdaConfig{
		{AdapterMode: AdapterModeAdaConversation, ConversationURL: "http://example.com:8090", ConversationToken: convTok},
		{AdapterMode: AdapterModeAdaConversation, ConversationURL: "http://user:pass@127.0.0.1:8090", ConversationToken: convTok},
		{AdapterMode: AdapterModeAdaConversation, ConversationURL: srv.URL, ConversationToken: ""},
	} {
		c := NewAdaClient(bad)
		if _, err := c.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); !errors.Is(err, ErrInvalidConversationTransport) {
			t.Fatalf("bad config %+v: err=%v, want ErrInvalidConversationTransport", bad, err)
		}
	}
	unauth := NewAdaClient(AdaConfig{
		ConversationURL:   srv.URL,
		ConversationToken: "wrong-token-canary",
		FallbackToLegacy:  true,
		AudioBaseURL:      "http://127.0.0.1:1/inference",
	})
	if _, err := unauth.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); !errors.Is(err, ErrUnauthorizedTurn) {
		t.Fatalf("unauthorized transport must fail closed without fallback: %v", err)
	} else if strings.Contains(err.Error(), "wrong-token-canary") {
		t.Fatalf("error leaked bearer token: %v", err)
	}

	// 4. Fallback on unavailable local ada-conversation + explicit rollback to legacy adapter.
	var legacyHits atomic.Int32
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		legacyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"resume auth tests"}`))
	}))
	defer legacySrv.Close()

	downSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downSrv.Close()

	fbClient := NewAdaClient(AdaConfig{
		AudioBaseURL:      legacySrv.URL + "/inference",
		ConversationURL:   downSrv.URL,
		ConversationToken: convTok,
		FallbackToLegacy:  true,
	})
	fbRes, err := fbClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "")
	if err != nil || fbRes.Text != "resume auth tests" || legacyHits.Load() != 1 {
		t.Fatalf("fallback to legacy failed: res=%+v err=%v hits=%d", fbRes, err, legacyHits.Load())
	}

	// Explicit runtime rollback pins legacy adapter even when ada-conversation is healthy.
	rbClient := NewAdaClient(AdaConfig{
		AudioBaseURL:       legacySrv.URL + "/inference",
		ConversationEngine: eng,
	})
	rbClient.UseLegacyAdapter()
	if rbClient.UsingAdaConversation() || rbClient.AdapterMode() != AdapterModeLegacy {
		t.Fatalf("UseLegacyAdapter did not roll back: mode=%q", rbClient.AdapterMode())
	}
	rbRes, err := rbClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "")
	if err != nil || rbRes.Text != "resume auth tests" || legacyHits.Load() != 2 {
		t.Fatalf("rolled-back legacy call failed: res=%+v err=%v hits=%d", rbRes, err, legacyHits.Load())
	}
}

func TestConversationTurnBridgeSafetyExactOnceAndRedelivery(t *testing.T) {
	tasks := []string{"spec", "api_build", "ui_build", "auth_tests", "release"}

	newBridge := func(t *testing.T, auth TurnAuthorizer, dedup TurnDedupStore) (*ConversationTurnBridge, *VoiceSession) {
		t.Helper()
		vs, err := NewVoiceSession("swm-v03-test")
		if err != nil {
			t.Fatal(err)
		}
		b, err := NewConversationTurnBridge(ConversationTurnBridgeConfig{
			SwarmID:    "swm-v03-test",
			Session:    vs,
			Authorizer: auth,
			DedupStore: dedup,
		})
		if err != nil {
			t.Fatal(err)
		}
		return b, vs
	}

	allowAll := func(_ context.Context, req TurnAuthRequest) error {
		if req.CallerID != "operator-1" || req.SwarmID != "swm-v03-test" {
			return errors.New("forbidden caller")
		}
		return nil
	}

	vsWrong, _ := NewVoiceSession("other-swarm")
	if _, err := NewConversationTurnBridge(ConversationTurnBridgeConfig{
		SwarmID:    "swm-v03-test",
		Session:    vsWrong,
		Authorizer: allowAll,
	}); !errors.Is(err, ErrUnauthorizedTurn) {
		t.Fatalf("mismatched swarm must fail closed: %v", err)
	}
	if _, err := NewConversationTurnBridge(ConversationTurnBridgeConfig{
		SwarmID: "other-swarm",
		Session: vsWrong,
	}); !errors.Is(err, ErrUnauthorizedTurn) {
		t.Fatalf("missing authorizer must fail closed: %v", err)
	}

	t.Run("partial_produces_zero_effects_then_one_approved_final_applies_once_and_blocks_redelivery", func(t *testing.T) {
		b, _ := newBridge(t, allowAll, nil)
		var effects atomic.Int32
		var appliedFrame FrameResult
		apply := func(f FrameResult) {
			effects.Add(1)
			appliedFrame = f
		}

		// 1. Partial caption opens Nectere preview, ZERO effects.
		p1, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 1, Text: "hold ui build", Partial: true,
		}, Continuation{}, tasks, apply)
		if err != nil || p1.Committed || p1.Kind != "part" || p1.Continuation.DraftID == "" {
			t.Fatalf("partial 1 unexpected: %+v err=%v", p1, err)
		}
		if effects.Load() != 0 {
			t.Fatalf("partial produced %d effects, want 0", effects.Load())
		}

		// 2. Stale lower partial revision ignored, ZERO effects.
		staleP, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 0, Text: "cancel release", Partial: true,
		}, p1.Continuation, tasks, apply)
		if err != nil || staleP.Committed || !staleP.Stale || effects.Load() != 0 {
			t.Fatalf("stale partial unexpected: %+v err=%v effects=%d", staleP, err, effects.Load())
		}

		// 3. Stale/missing continuation rejected before signing, ZERO effects.
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 2, Text: "hold auth tests", Partial: false,
		}, Continuation{}, tasks, apply); !errors.Is(err, ErrVoiceStale) || effects.Load() != 0 {
			t.Fatalf("missing continuation must fail stale: err=%v effects=%d", err, effects.Load())
		}

		// 4. Unauthorized caller rejected before signing, ZERO effects.
		if _, err := b.ObserveCaption(t.Context(), "intruder", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 2, Text: "hold auth tests", Partial: false,
		}, p1.Continuation, tasks, apply); !errors.Is(err, ErrUnauthorizedTurn) || effects.Load() != 0 {
			t.Fatalf("unauthorized final must fail closed: err=%v effects=%d", err, effects.Load())
		}

		// 5. Stale epoch rejected, ZERO effects.
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 99, Revision: 2, Text: "hold auth tests", Partial: false,
		}, p1.Continuation, tasks, apply); !errors.Is(err, adaturn.ErrStaleEpoch) || effects.Load() != 0 {
			t.Fatalf("wrong epoch must fail closed: err=%v effects=%d", err, effects.Load())
		}

		// 6. Non-final/draft/delta StreamEvents rejected fail-closed, ZERO effects.
		for _, badEv := range []adaturn.StreamEvent{
			{Type: adaturn.EventDelta, Final: true, Text: "cancel release"},
			{Type: adaturn.EventPhrase, Final: true, Text: "cancel release"},
			{Type: adaturn.EventHeard, Final: false, Text: "hold auth tests"},
			{Type: adaturn.EventHeard, Final: true, IsDraft: true, Text: "hold auth tests"},
		} {
			if _, err := b.ObserveStreamEvent(t.Context(), "operator-1", badEv, p1.Continuation, tasks, apply); !errors.Is(err, ErrNonFinalConversationEvent) {
				t.Fatalf("bad stream event %+v must fail closed: %v", badEv, err)
			}
		}
		if effects.Load() != 0 {
			t.Fatalf("rejected events produced %d effects", effects.Load())
		}

		// 7. Concurrent redelivery race on the approved final: EXACTLY ONE effect!
		var winners atomic.Int32
		var dupes atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				out, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
					Epoch: 1, Revision: 2, Text: "hold auth tests", Partial: false,
				}, p1.Continuation, tasks, apply)
				if err == nil && out.Committed {
					winners.Add(1)
				} else if errors.Is(err, ErrDuplicateTurnEffect) || errors.Is(err, ErrVoiceStale) {
					dupes.Add(1)
				} else {
					t.Errorf("unexpected race result: out=%+v err=%v", out, err)
				}
			}()
		}
		wg.Wait()
		if winners.Load() != 1 || effects.Load() != 1 || dupes.Load() != 7 {
			t.Fatalf("concurrent final winners=%d effects=%d dupes=%d, want 1/1/7", winners.Load(), effects.Load(), dupes.Load())
		}
		if appliedFrame.Kind != "end" || !appliedFrame.Commit || appliedFrame.Edit.Op != "hold" || appliedFrame.Edit.Task != "auth_tests" {
			t.Fatalf("unexpected committed frame: %+v", appliedFrame)
		}

		// 8. Sequential redelivery produces ZERO repeat effects.
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 2, Text: "hold auth tests", Partial: false,
		}, Continuation{}, tasks, apply); !errors.Is(err, ErrDuplicateTurnEffect) || effects.Load() != 1 {
			t.Fatalf("redelivery must be rejected: err=%v effects=%d", err, effects.Load())
		}

		// 9. Redacted telemetry summary contains zero raw transcript text.
		rawSummary, _ := json.Marshal(b.TelemetrySummary())
		if strings.Contains(string(rawSummary), "auth") || strings.Contains(string(rawSummary), "hold") {
			t.Fatalf("telemetry summary leaked raw caption text: %s", rawSummary)
		}
	})

	t.Run("canceled_turn_blocks_late_final_with_zero_effects", func(t *testing.T) {
		b, vs := newBridge(t, allowAll, nil)
		var effects atomic.Int32
		apply := func(FrameResult) { effects.Add(1) }

		p1, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 1, Text: "skip ui build", Partial: true,
		}, Continuation{}, tasks, apply)
		if err != nil || p1.Continuation.DraftID == "" {
			t.Fatalf("partial failed: %+v %v", p1, err)
		}
		cancelOut, err := b.CancelTurn(t.Context(), "operator cancel")
		if err != nil || !cancelOut.Canceled || vs.Draft() != nil {
			t.Fatalf("CancelTurn failed: %+v err=%v draft=%+v", cancelOut, err, vs.Draft())
		}
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 2, Text: "skip ui build", Partial: false,
		}, Continuation{}, tasks, apply); !errors.Is(err, adaturn.ErrTurnStopped) || effects.Load() != 0 {
			t.Fatalf("late final after cancel must fail closed: err=%v effects=%d", err, effects.Load())
		}
	})

	t.Run("external_stream_mutation_invalidates_stale_continuation", func(t *testing.T) {
		b, vs := newBridge(t, allowAll, nil)
		var effects atomic.Int32
		apply := func(FrameResult) { effects.Add(1) }

		p1, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 1, Text: "hold spec", Partial: true,
		}, Continuation{}, tasks, apply)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := vs.Submit("cancel", GraphEdit{Op: "cancel_draft"}); err != nil {
			t.Fatal(err)
		}
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 2, Text: "hold spec", Partial: false,
		}, p1.Continuation, tasks, apply); !errors.Is(err, ErrVoiceStale) || effects.Load() != 0 {
			t.Fatalf("stale stream continuation must fail closed: err=%v effects=%d", err, effects.Load())
		}
	})

	t.Run("unauthorized_and_stale_cancel_draft_produce_zero_effects_and_preserve_draft", func(t *testing.T) {
		b, vs := newBridge(t, allowAll, nil)
		var effects atomic.Int32
		apply := func(FrameResult) { effects.Add(1) }

		// Open preview as authorized operator at revision 1.
		p1, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 1, Text: "hold ui build", Partial: true,
		}, Continuation{}, tasks, apply)
		if err != nil || p1.Continuation.DraftID == "" {
			t.Fatalf("partial failed: %+v err=%v", p1, err)
		}

		// 1. Unauthorized "cancel that" / "scratch that" with open continuation or empty continuation
		// must fail closed with ZERO effects and MUST NOT wipe preview or wedge the turn.
		for _, tc := range []struct {
			text string
			cont Continuation
			want error
		}{
			{"cancel that", p1.Continuation, ErrUnauthorizedTurn},
			{"scratch that", Continuation{}, ErrVoiceStale},
		} {
			if _, err := b.ObserveCaption(t.Context(), "intruder", adaturn.CaptionUpdate{
				Epoch: 1, Revision: 2, Text: tc.text, Partial: false,
			}, tc.cont, tasks, apply); !errors.Is(err, tc.want) {
				t.Fatalf("unauthorized %q err=%v, want %v", tc.text, err, tc.want)
			}
			if b.Continuation() != p1.Continuation || vs.Draft() == nil || b.TelemetrySummary().Canceled || b.TelemetrySummary().Finalized {
				t.Fatalf("unauthorized cancel mutated state: cont=%+v draft=%+v summary=%+v", b.Continuation(), vs.Draft(), b.TelemetrySummary())
			}
		}

		// 2. Stale (Revision 0 < 1) and negative (Revision -1) "cancel that" by authorized operator
		// must fail closed BEFORE cancelLocked and preserve preview + un-canceled window.
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 0, Text: "cancel that", Partial: false,
		}, p1.Continuation, tasks, apply); !errors.Is(err, adaturn.ErrStaleRevision) {
			t.Fatalf("stale cancel err=%v, want ErrStaleRevision", err)
		}
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: -1, Text: "cancel that", Partial: false,
		}, p1.Continuation, tasks, apply); !errors.Is(err, adaturn.ErrInvalidRequest) {
			t.Fatalf("negative rev cancel err=%v, want ErrInvalidRequest", err)
		}
		if b.Continuation() != p1.Continuation || vs.Draft() == nil || b.TelemetrySummary().Canceled || b.TelemetrySummary().Finalized {
			t.Fatalf("invalid cancel mutated state: cont=%+v draft=%+v summary=%+v", b.Continuation(), vs.Draft(), b.TelemetrySummary())
		}

		// 3. Operator's real approved final at revision 2 still commits cleanly once!
		fin, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 1, Revision: 2, Text: "hold auth tests", Partial: false,
		}, p1.Continuation, tasks, apply)
		if err != nil || !fin.Committed || effects.Load() != 1 {
			t.Fatalf("operator final after rejected cancels failed: fin=%+v err=%v effects=%d", fin, err, effects.Load())
		}

		// 4. In a fresh turn, an authorized valid "cancel that" at revision 2 succeeds and blocks later finals.
		if err := b.ResetTurn(2, ""); err != nil {
			t.Fatalf("ResetTurn: %v", err)
		}
		p2, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 2, Revision: 1, Text: "skip ui build", Partial: true,
		}, Continuation{}, tasks, apply)
		if err != nil || p2.Continuation.DraftID == "" {
			t.Fatalf("turn 2 partial failed: %+v err=%v", p2, err)
		}
		cancelOut, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 2, Revision: 2, Text: "cancel that", Partial: false,
		}, p2.Continuation, tasks, apply)
		if err != nil || !cancelOut.Canceled || cancelOut.Committed || vs.Draft() != nil || effects.Load() != 1 {
			t.Fatalf("valid cancel failed: out=%+v err=%v draft=%+v effects=%d", cancelOut, err, vs.Draft(), effects.Load())
		}
		if _, err := b.ObserveCaption(t.Context(), "operator-1", adaturn.CaptionUpdate{
			Epoch: 2, Revision: 3, Text: "skip ui build", Partial: false,
		}, Continuation{}, tasks, apply); !errors.Is(err, adaturn.ErrTurnStopped) || effects.Load() != 1 {
			t.Fatalf("post-cancel final must fail closed: err=%v effects=%d", err, effects.Load())
		}
	})

	t.Run("capture_detector_preview_revoke_final_end_to_end", func(t *testing.T) {
		eng, _, _ := newStubConversationEngine(t, "hold auth tests", "ignored reply")
		vs, err := NewVoiceSession("swm-v03-cap")
		if err != nil {
			t.Fatal(err)
		}
		detCfg := adacap.Config{
			SampleRate:        adacap.CanonicalSampleRate,
			Arm:               adacap.ArmP300,
			Mode:              adacap.CaptureModeWorklet,
			Enabled:           true,
			Consented:         true,
			SourceMic:         true,
			PrivateRoute:      true,
			BackendCompatible: true,
		}
		b, err := NewConversationTurnBridge(ConversationTurnBridgeConfig{
			SwarmID:        "swm-v03-cap",
			Session:        vs,
			Authorizer:     func(_ context.Context, req TurnAuthRequest) error { return nil },
			AudioAdapter:   NewAdaClient(AdaConfig{ConversationEngine: eng}),
			DetectorConfig: &detCfg,
		})
		if err != nil {
			t.Fatal(err)
		}

		pcm := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}, {280, 550}}, []int{360, 700}, 0.25)
		pcm = append(pcm, make([]float32, adacap.CanonicalSampleRate*700/1000)...)

		var effects atomic.Int32
		var committedOp, committedTask string
		outcomes, err := b.ProcessCaptureChunk(t.Context(), "operator-1", pcm, tasks, func(f FrameResult) {
			effects.Add(1)
			committedOp = f.Edit.Op
			committedTask = f.Edit.Task
		})
		if err != nil {
			t.Fatalf("ProcessCaptureChunk: %v", err)
		}
		var sawPreview, sawCancel, sawCommit bool
		for _, out := range outcomes {
			if out.Kind == "part" && !out.Committed {
				sawPreview = true
			}
			if out.Kind == "cancel" && !out.Committed {
				sawCancel = true
			}
			if out.Committed {
				sawCommit = true
			}
		}
		if !sawPreview || !sawCancel || !sawCommit || effects.Load() != 1 || committedOp != "hold" || committedTask != "auth_tests" {
			t.Fatalf("capture lifecycle unexpected: preview=%v cancel=%v commit=%v effects=%d op=%s task=%s",
				sawPreview, sawCancel, sawCommit, effects.Load(), committedOp, committedTask)
		}
	})
}

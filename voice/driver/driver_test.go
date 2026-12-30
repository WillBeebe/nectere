package driver_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adarelay "github.com/WillBeebe/ada-conversation/relay"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/voicecli"
	"github.com/WillBeebe/nectere/voice/driver"
)

type stubASR struct {
	text    string
	onCall  func(context.Context)
	calls   atomic.Int64
	failErr error
}

func (s *stubASR) ModelID() string { return "stub-whisper" }
func (s *stubASR) Recognize(ctx context.Context, _ adaturn.ASRRequest) (adaturn.ASRResult, error) {
	s.calls.Add(1)
	if s.onCall != nil {
		s.onCall(ctx)
	}
	if s.failErr != nil {
		return adaturn.ASRResult{}, s.failErr
	}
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

func newConversationServer(t *testing.T, tok, heardText, llmReply string) *httptest.Server {
	t.Helper()
	eng, _, _ := newStubConversationEngine(t, heardText, llmReply)
	srv := httptest.NewServer(adarelay.BearerAuthMiddleware(tok, adaturn.NewServer(eng)))
	t.Cleanup(srv.Close)
	return srv
}

// draftCallbacks adapts voicecli.Draft against a Nectere HTTP server, matching
// voicecli's documented Callbacks contract (including no-op Cancel when no
// draft is open, and clearing the local draft even if Cancel HTTP fails).
func draftCallbacks(hc *http.Client, baseURL, swarmID, token string) voicecli.Callbacks {
	var mu sync.Mutex
	var cur voicecli.Draft
	return voicecli.Callbacks{
		Preview: func(ctx context.Context, transcript string) error {
			mu.Lock()
			defer mu.Unlock()
			return cur.SendTextFrame(ctx, hc, baseURL, swarmID, token, "", "part", transcript, io.Discard)
		},
		Final: func(ctx context.Context, transcript string) error {
			mu.Lock()
			defer mu.Unlock()
			err := cur.SendTextFrame(ctx, hc, baseURL, swarmID, token, "", cur.FinalKind(), transcript, io.Discard)
			if err == nil {
				cur = voicecli.Draft{}
			}
			return err
		},
		Cancel: func(ctx context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			if cur.DraftID == "" {
				return nil
			}
			err := cur.SendTextFrame(ctx, hc, baseURL, swarmID, token, "", "cancel", "", io.Discard)
			cur = voicecli.Draft{}
			return err
		},
		FallbackWAV: func(ctx context.Context, wav []byte) error {
			mu.Lock()
			defer mu.Unlock()
			err := cur.SendAudio(ctx, hc, baseURL, swarmID, token, "", "", cur.FinalKind(), wav, io.Discard)
			if err == nil {
				cur = voicecli.Draft{}
			}
			return err
		},
	}
}

func encodePCM16LEBytes(samples []float32) []byte {
	out := make([]byte, len(samples)*2)
	for i, v := range samples {
		if v > 1 {
			v = 1
		} else if v < -1 {
			v = -1
		}
		var s int16
		if v < 0 {
			s = int16(v * 32768.0)
		} else {
			s = int16(v * 32767.0)
		}
		out[i*2] = byte(s)
		out[i*2+1] = byte(s >> 8)
	}
	return out
}

func TestAdaClientConversationEngineLoopbackAndLegacyRollback(t *testing.T) {
	wav := adaturn.MakeSyntheticWAV("hold auth tests", 320)

	// 1. Direct in-process ada-conversation/turn.Engine extracts ONLY EventHeard,
	// ignoring the LLM reply ("cancel release").
	eng, asr, llm := newStubConversationEngine(t, "hold auth tests", "cancel release")
	direct := driver.NewTranscriber(driver.TranscriberConfig{Engine: eng})
	if !direct.UsingAdaConversation() || direct.Mode() != voicecli.AdapterModeAdaConversation {
		t.Fatalf("expected ada-conversation mode, got %q", direct.Mode())
	}
	res, fb, err := direct.Transcribe(t.Context(), wav, "", "Tasks: auth_tests")
	if err != nil || fb || res.Text != "hold auth tests" {
		t.Fatalf("direct Transcribe = (%+v, fb=%v, err=%v)", res, fb, err)
	}
	if asr.calls.Load() != 1 || llm.calls.Load() != 1 {
		t.Fatalf("expected 1 ASR/LLM call, got asr=%d llm=%d", asr.calls.Load(), llm.calls.Load())
	}

	// 2. Checked loopback HTTP /ask via shared voicecli.AskLoopback with Bearer auth.
	const convTok = "nectere-v06-conv-bearer-secret"
	srv := newConversationServer(t, convTok, "skip ui build", "pause the swarm")
	httpTr := driver.NewTranscriber(driver.TranscriberConfig{
		ConversationURL:   srv.URL,
		ConversationToken: convTok,
		HTTPClient:        srv.Client(),
	})
	res2, fb2, err := httpTr.Transcribe(t.Context(), wav, "", "Tasks: ui_build")
	if err != nil || fb2 || res2.Text != "skip ui build" {
		t.Fatalf("loopback Transcribe = (%+v, fb=%v, err=%v)", res2, fb2, err)
	}

	// 3. Fail-closed checks: non-loopback host, embedded creds, missing token, wrong token.
	for _, bad := range []driver.TranscriberConfig{
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: "http://example.invalid:8090", ConversationToken: convTok, FallbackToLegacy: true},
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: "http://user:pass@127.0.0.1:8090", ConversationToken: convTok, FallbackToLegacy: true},
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: srv.URL, ConversationToken: "", FallbackToLegacy: true},
	} {
		tr := driver.NewTranscriber(bad)
		if _, fb, err := tr.Transcribe(t.Context(), wav, "", ""); !errors.Is(err, voicecli.ErrInvalidTransport) || fb {
			t.Fatalf("bad config %+v: fb=%v err=%v, want ErrInvalidTransport without fallback", bad, fb, err)
		}
	}
	unauth := driver.NewTranscriber(driver.TranscriberConfig{
		ConversationURL:   srv.URL,
		ConversationToken: "wrong-token-canary",
		FallbackToLegacy:  true,
		HTTPClient:        srv.Client(),
	})
	if _, fb, err := unauth.Transcribe(t.Context(), wav, "", ""); !errors.Is(err, voicecli.ErrUnauthorized) || fb {
		t.Fatalf("unauthorized transport must fail closed without fallback: fb=%v err=%v", fb, err)
	} else if strings.Contains(err.Error(), "wrong-token-canary") {
		t.Fatalf("error leaked bearer token: %v", err)
	}

	// 4. Availability-only fallback on HTTP 503 and closed in-process engine.
	downSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downSrv.Close()
	fbTr := driver.NewTranscriber(driver.TranscriberConfig{
		ConversationURL:   downSrv.URL,
		ConversationToken: convTok,
		FallbackToLegacy:  true,
		HTTPClient:        downSrv.Client(),
	})
	if _, fb, err := fbTr.Transcribe(t.Context(), wav, "", ""); err == nil || !fb {
		t.Fatalf("503 with FallbackToLegacy=true = (fb=%v, err=%v), want fb=true", fb, err)
	}
	closedEng, _, _ := newStubConversationEngine(t, "ignored", "ignored")
	closedEng.Close()
	if _, fb, err := driver.TranscribeWithEngine(t.Context(), closedEng, wav, "", "", true); !errors.Is(err, driver.ErrEngineUnavailable) || !fb {
		t.Fatalf("closed engine with fallback = (fb=%v, err=%v)", fb, err)
	}
	if _, fb, err := driver.TranscribeWithEngine(t.Context(), closedEng, wav, "", "", false); !errors.Is(err, driver.ErrEngineUnavailable) || fb {
		t.Fatalf("closed engine without fallback = (fb=%v, err=%v)", fb, err)
	}

	// 5. Explicit runtime rollback pins legacy mode and skips engine calls.
	rbTr := driver.NewTranscriber(driver.TranscriberConfig{Engine: eng})
	rbTr.UseLegacy()
	if rbTr.UsingAdaConversation() || rbTr.Mode() != voicecli.AdapterModeLegacy {
		t.Fatalf("UseLegacy did not roll back: mode=%q", rbTr.Mode())
	}
	beforeASR := asr.calls.Load()
	if _, fb, err := rbTr.Transcribe(t.Context(), wav, "", ""); !errors.Is(err, driver.ErrEngineUnavailable) || !fb || asr.calls.Load() != beforeASR {
		t.Fatalf("rolled-back transcribe = (fb=%v, err=%v, asrDelta=%d)", fb, err, asr.calls.Load()-beforeASR)
	}
}

func TestConversationTurnBridgeSafetyExactOnceAndRedelivery(t *testing.T) {
	if _, err := driver.NewTurnBridge(driver.TurnBridgeConfig{SessionID: "bad/id"}); !errors.Is(err, adaturn.ErrInvalidRequest) {
		t.Fatalf("invalid session id err=%v, want ErrInvalidRequest", err)
	}

	t.Run("partial_zero_effects_then_concurrent_final_once_and_redelivery_blocked", func(t *testing.T) {
		b, err := driver.NewTurnBridge(driver.TurnBridgeConfig{SessionID: "sess-b1", TurnID: "turn-b1", Epoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		var previews, finals, cancels atomic.Int32
		cb := voicecli.Callbacks{
			Preview: func(context.Context, string) error { previews.Add(1); return nil },
			Final:   func(context.Context, string) error { finals.Add(1); return nil },
			Cancel:  func(context.Context) error { cancels.Add(1); return nil },
		}

		// 1. Partial opens preview with zero final effects.
		p1, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "hold ui build", Partial: true}, cb)
		if err != nil || p1.Committed || p1.Kind != "part" || previews.Load() != 1 || finals.Load() != 0 {
			t.Fatalf("partial 1 = (%+v, err=%v, previews=%d, finals=%d)", p1, err, previews.Load(), finals.Load())
		}

		// 2. Stale lower partial revision ignored cleanly, zero extra callbacks.
		staleP, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 0, Text: "cancel release", Partial: true}, cb)
		if err != nil || staleP.Committed || !staleP.Stale || previews.Load() != 1 || finals.Load() != 0 {
			t.Fatalf("stale partial = (%+v, err=%v, previews=%d)", staleP, err, previews.Load())
		}

		// 3. Stale final revision and negative revision rejected, zero effects.
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 0, Text: "hold auth tests"}, cb); !errors.Is(err, adaturn.ErrStaleRevision) {
			t.Fatalf("stale final err=%v, want ErrStaleRevision", err)
		}
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: -1, Text: "hold auth tests"}, cb); !errors.Is(err, adaturn.ErrInvalidRequest) {
			t.Fatalf("negative rev err=%v, want ErrInvalidRequest", err)
		}

		// 4. Stale epoch rejected, zero effects.
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 99, Revision: 2, Text: "hold auth tests"}, cb); !errors.Is(err, adaturn.ErrStaleEpoch) {
			t.Fatalf("wrong epoch err=%v, want ErrStaleEpoch", err)
		}

		// 5. Non-final/draft/delta/phrase StreamEvents rejected fail-closed, zero effects.
		for _, badEv := range []adaturn.StreamEvent{
			{Type: adaturn.EventDelta, Final: true, Text: "cancel release"},
			{Type: adaturn.EventPhrase, Final: true, Text: "cancel release"},
			{Type: adaturn.EventHeard, Final: false, Text: "hold auth tests"},
			{Type: adaturn.EventHeard, Final: true, IsDraft: true, Text: "hold auth tests"},
		} {
			if _, err := b.ObserveStreamEvent(t.Context(), badEv, cb); !errors.Is(err, voicecli.ErrNonFinalEvent) {
				t.Fatalf("bad stream event %+v err=%v, want ErrNonFinalEvent", badEv, err)
			}
		}
		if finals.Load() != 0 {
			t.Fatalf("rejected events triggered %d finals", finals.Load())
		}

		// 6. Concurrent redelivery race on approved final: EXACTLY ONE effect.
		var winners, dupes atomic.Int32
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				out, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 2, Text: "hold auth tests"}, cb)
				if err == nil && out.Committed {
					winners.Add(1)
				} else if errors.Is(err, driver.ErrDuplicateTurnEffect) {
					dupes.Add(1)
				} else {
					t.Errorf("unexpected race result: out=%+v err=%v", out, err)
				}
			}()
		}
		wg.Wait()
		if winners.Load() != 1 || finals.Load() != 1 || dupes.Load() != 7 {
			t.Fatalf("concurrent final winners=%d finals=%d dupes=%d, want 1/1/7", winners.Load(), finals.Load(), dupes.Load())
		}

		// 7. Sequential redelivery and post-commit CancelTurn/DiscardPreview preserve committed state.
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 2, Text: "hold auth tests"}, cb); !errors.Is(err, driver.ErrDuplicateTurnEffect) {
			t.Fatalf("redelivery err=%v, want ErrDuplicateTurnEffect", err)
		}
		if out, err := b.CancelTurn(t.Context(), cb); !errors.Is(err, driver.ErrDuplicateTurnEffect) || out.Canceled || cancels.Load() != 0 {
			t.Fatalf("post-commit CancelTurn = (%+v, err=%v, cancels=%d)", out, err, cancels.Load())
		}
		if out, err := b.DiscardPreview(t.Context(), cb); !errors.Is(err, driver.ErrDuplicateTurnEffect) || cancels.Load() != 0 {
			t.Fatalf("post-commit DiscardPreview = (%+v, err=%v, cancels=%d)", out, err, cancels.Load())
		}
		if finals.Load() != 1 {
			t.Fatalf("finals=%d, want 1", finals.Load())
		}

		// 8. Redacted telemetry summary contains zero raw caption words.
		rawSummary, _ := json.Marshal(b.TelemetrySummary())
		if strings.Contains(string(rawSummary), "auth") || strings.Contains(string(rawSummary), "hold") {
			t.Fatalf("telemetry summary leaked raw caption: %s", rawSummary)
		}
	})

	t.Run("canceled_turn_blocks_late_final_and_failed_cancel_preserves_cleanup", func(t *testing.T) {
		b, err := driver.NewTurnBridge(driver.TurnBridgeConfig{SessionID: "sess-c", TurnID: "turn-c", Epoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		var failCancel atomic.Bool
		failCancel.Store(true)
		var finals, cancels atomic.Int32
		cb := voicecli.Callbacks{
			Preview: func(context.Context, string) error { return nil },
			Final:   func(context.Context, string) error { finals.Add(1); return nil },
			Cancel: func(context.Context) error {
				cancels.Add(1)
				if failCancel.Load() {
					return context.DeadlineExceeded
				}
				return nil
			},
		}
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "skip ui build", Partial: true}, cb); err != nil {
			t.Fatal(err)
		}
		// First cancel fails transport, still sealing against finals and keeping cleanup retryable.
		if _, err := b.CancelTurn(t.Context(), cb); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first CancelTurn err=%v, want DeadlineExceeded", err)
		}
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 2, Text: "skip ui build"}, cb); !errors.Is(err, adaturn.ErrTurnStopped) || finals.Load() != 0 {
			t.Fatalf("late final after failed cancel err=%v finals=%d", err, finals.Load())
		}
		// Retry cancel succeeds; ResetTurn with invalid ID fails before advancing epoch.
		failCancel.Store(false)
		if out, err := b.CancelTurn(t.Context(), cb); err != nil || !out.Canceled || cancels.Load() != 2 {
			t.Fatalf("retry CancelTurn = (%+v, err=%v, cancels=%d)", out, err, cancels.Load())
		}
		if err := b.ResetTurn(t.Context(), 2, "bad/turn", cb); !errors.Is(err, adaturn.ErrInvalidRequest) || b.Epoch() != 1 {
			t.Fatalf("invalid ResetTurn err=%v epoch=%d", err, b.Epoch())
		}
		if err := b.ResetTurn(t.Context(), 2, "turn-c2", cb); err != nil || b.Epoch() != 2 || b.TurnID() != "turn-c2" {
			t.Fatalf("valid ResetTurn err=%v epoch=%d tid=%s", err, b.Epoch(), b.TurnID())
		}
	})

	t.Run("failed_final_preserves_ambiguous_state_against_cancel_and_retry", func(t *testing.T) {
		b, err := driver.NewTurnBridge(driver.TurnBridgeConfig{SessionID: "sess-a", TurnID: "turn-a", Epoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		var finals, cancels atomic.Int32
		cb := voicecli.Callbacks{
			Final:  func(context.Context, string) error { finals.Add(1); return errors.New("lost response") },
			Cancel: func(context.Context) error { cancels.Add(1); return nil },
		}
		out, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "hold spec"}, cb)
		if err == nil || !out.Ambiguous || finals.Load() != 1 {
			t.Fatalf("ambiguous final = (%+v, err=%v, finals=%d)", out, err, finals.Load())
		}
		if _, err := b.CancelTurn(t.Context(), cb); !errors.Is(err, voicecli.ErrAmbiguousFinal) || cancels.Load() != 0 {
			t.Fatalf("CancelTurn after ambiguous final err=%v cancels=%d", err, cancels.Load())
		}
		if _, err := b.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "hold spec"}, cb); !errors.Is(err, voicecli.ErrAmbiguousFinal) || finals.Load() != 1 {
			t.Fatalf("retry after ambiguous final err=%v finals=%d", err, finals.Load())
		}
		// ResetTurn invokes Cancel to clear multi-utterance sink guard and advances epoch.
		if err := b.ResetTurn(t.Context(), 2, "turn-a2", cb); err != nil || cancels.Load() != 1 || b.Epoch() != 2 {
			t.Fatalf("ResetTurn after ambiguous err=%v cancels=%d epoch=%d", err, cancels.Load(), b.Epoch())
		}
	})

	t.Run("capture_detector_preview_revoke_final_end_to_end", func(t *testing.T) {
		eng, _, _ := newStubConversationEngine(t, "hold auth tests", "ignored reply")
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
		b, err := driver.NewTurnBridge(driver.TurnBridgeConfig{
			Transcriber:    driver.NewTranscriber(driver.TranscriberConfig{Engine: eng}),
			DetectorConfig: &detCfg,
		})
		if err != nil {
			t.Fatal(err)
		}
		pcm := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}, {280, 550}}, []int{360, 700}, 0.25)
		pcm = append(pcm, make([]float32, adacap.CanonicalSampleRate*700/1000)...)

		var finals atomic.Int32
		var committedText string
		cb := voicecli.Callbacks{
			Preview: func(_ context.Context, text string) error {
				if strings.Contains(text, "ignored reply") {
					t.Errorf("LLM reply leaked into preview: %q", text)
				}
				return nil
			},
			Cancel: func(context.Context) error { return nil },
			Final: func(_ context.Context, text string) error {
				finals.Add(1)
				committedText = text
				return nil
			},
		}
		outcomes, err := b.ProcessCaptureChunk(t.Context(), pcm, "Tasks: auth_tests", cb)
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
		if !sawPreview || !sawCancel || !sawCommit || finals.Load() != 1 || committedText != "hold auth tests" {
			t.Fatalf("capture lifecycle unexpected: preview=%v cancel=%v commit=%v finals=%d text=%q",
				sawPreview, sawCancel, sawCommit, finals.Load(), committedText)
		}
	})
}

func TestAdaConversationCLIAdapterPreviewRevokeFinalRedeliveryAndRollback(t *testing.T) {
	const convTok = "cli-conv-secret-canary"
	const nectereTok = "nectere-op-token"

	convSrv := newConversationServer(t, convTok, "hold auth tests", "cancel release")

	var mu sync.Mutex
	var recordedKinds []string
	var recordedTranscripts []string
	var draftSeq int
	var openDraft string
	var commitCount atomic.Int32
	var legacyAudioHits atomic.Int32

	nectereSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+nectereTok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/api/swarms/swm-1/voice-audio" {
			legacyAudioHits.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"legacy wav","frame":{"kind":"say","seq":1}}`))
			return
		}
		if r.URL.Path != "/api/swarms/swm-1/voice-frame" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var body struct {
			voicecli.Draft
			Kind       string `json:"kind"`
			Transcript string `json:"transcript"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		recordedKinds = append(recordedKinds, body.Kind)
		recordedTranscripts = append(recordedTranscripts, body.Transcript)
		switch body.Kind {
		case "part":
			if openDraft != "" && (body.DraftID != openDraft || body.StreamGeneration != "mic1") {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			draftSeq++
			openDraft = fmt.Sprintf("d%d", draftSeq)
			id := openDraft
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"swarm_id":"swm-1","applied":false,"transcript":"hold auth tests","frame":{"kind":"part","stream_generation":"mic1","draft_id":%q}}`, id)
		case "cancel":
			if openDraft == "" || body.DraftID != openDraft || body.StreamGeneration != "mic1" {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			openDraft = ""
			mu.Unlock()
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":false,"frame":{"kind":"cancel"}}`))
		case "end":
			if openDraft == "" || body.DraftID != openDraft || body.StreamGeneration != "mic1" {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			openDraft = ""
			mu.Unlock()
			commitCount.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold auth tests","frame":{"kind":"end"}}`))
		case "say":
			if openDraft != "" || body.DraftID != "" {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			mu.Unlock()
			commitCount.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold auth tests","frame":{"kind":"say"}}`))
		default:
			mu.Unlock()
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer nectereSrv.Close()

	cfg := voicecli.AdapterConfig{
		Mode:              voicecli.AdapterModeAdaConversation,
		ConversationURL:   convSrv.URL,
		ConversationToken: convTok,
		Arm:               string(adacap.ArmP300),
		Speculation:       true,
	}
	sess, err := driver.NewSession(cfg, nil, convSrv.Client())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	cb := draftCallbacks(nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok)

	// 1. Preview -> revoke -> second preview -> final with exact continuation binding.
	pcm := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}, {280, 550}}, []int{360, 700}, 0.25)
	committed, err := sess.ProcessCaptureChunk(t.Context(), pcm, cb)
	if err != nil || !committed || commitCount.Load() != 1 {
		t.Fatalf("ProcessCaptureChunk: committed=%v err=%v commits=%d", committed, err, commitCount.Load())
	}
	mu.Lock()
	gotKinds := strings.Join(recordedKinds, ",")
	gotText := append([]string(nil), recordedTranscripts...)
	mu.Unlock()
	if gotKinds != "part,cancel,part,end" {
		t.Fatalf("unexpected frame sequence: %s", gotKinds)
	}
	for _, txt := range gotText {
		if strings.Contains(txt, "cancel release") {
			t.Fatalf("LLM reply leaked into Nectere voice-frame: %v", gotText)
		}
	}

	// 2. Redelivery of an already-committed turn ID produces ZERO repeat POSTs.
	wav := adaturn.MakeSyntheticWAV("hold auth tests", 320)
	if err := sess.SendWAV(t.Context(), "turn-id-once", 1, wav, cb); err != nil {
		t.Fatalf("first SendWAV: %v", err)
	}
	if commitCount.Load() != 2 {
		t.Fatalf("commitCount=%d, want 2", commitCount.Load())
	}
	if err := sess.SendWAV(t.Context(), "turn-id-once", 1, wav, cb); !errors.Is(err, driver.ErrDuplicateTurnEffect) {
		t.Fatalf("duplicate SendWAV err=%v, want ErrDuplicateTurnEffect", err)
	}
	if commitCount.Load() != 2 {
		t.Fatalf("redelivery repeated commit: %d", commitCount.Load())
	}

	// 3. Canceled turn blocks subsequent SendWAV for that turn ID.
	if err := sess.CancelTurn(t.Context(), cb); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}
	if err := sess.SendWAV(t.Context(), "", 2, wav, cb); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("post-cancel SendWAV err=%v, want ErrTurnStopped", err)
	}
	if commitCount.Load() != 2 {
		t.Fatalf("post-cancel turn committed: %d", commitCount.Load())
	}

	// 4. Pre-commit fallback to legacy /voice-audio when local ada-conversation returns 503.
	downConv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downConv.Close()
	fbSess, err := driver.NewSession(voicecli.AdapterConfig{
		Mode:              voicecli.AdapterModeAdaConversation,
		ConversationURL:   downConv.URL,
		ConversationToken: convTok,
		FallbackToLegacy:  true,
	}, nil, downConv.Client())
	if err != nil {
		t.Fatalf("NewSession(fallback): %v", err)
	}
	if err := fbSess.SendWAV(t.Context(), "turn-fallback", 1, wav, draftCallbacks(nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok)); err != nil {
		t.Fatalf("fallback SendWAV: %v", err)
	}
	if legacyAudioHits.Load() != 1 {
		t.Fatalf("expected 1 legacy /voice-audio fallback hit, got %d", legacyAudioHits.Load())
	}

	// 5. Explicit rollback forces legacy mode even when ada-conversation is configured.
	mode, err := voicecli.ResolveAdapterMode(voicecli.AdapterConfig{
		Mode:            voicecli.AdapterModeAdaConversation,
		Rollback:        true,
		ConversationURL: "http://example.invalid:9999",
		Arm:             "INVALID_ARM",
	}, driver.New())
	if err != nil || mode != voicecli.AdapterModeLegacy {
		t.Fatalf("rollback mode=(%q, %v), want legacy", mode, err)
	}
	sess.RollbackToLegacy()
	if !sess.UsingLegacy() {
		t.Fatal("RollbackToLegacy did not switch session to legacy mode")
	}
	if err := sess.SendWAV(t.Context(), "turn-after-rollback", 1, wav, draftCallbacks(nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok)); err != nil {
		t.Fatalf("post-rollback SendWAV: %v", err)
	}
	if legacyAudioHits.Load() != 2 {
		t.Fatalf("expected 2 legacy /voice-audio hits after rollback, got %d", legacyAudioHits.Load())
	}

	// 6. Unauthorized local ada-conversation (401) fails closed without fallback.
	unauthSess, err := driver.NewSession(voicecli.AdapterConfig{
		Mode:              voicecli.AdapterModeAdaConversation,
		ConversationURL:   convSrv.URL,
		ConversationToken: "wrong-token-canary",
		FallbackToLegacy:  true,
	}, nil, convSrv.Client())
	if err != nil {
		t.Fatalf("NewSession(unauth): %v", err)
	}
	if err := unauthSess.SendWAV(t.Context(), "turn-unauth", 1, wav, draftCallbacks(nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok)); !errors.Is(err, voicecli.ErrUnauthorized) {
		t.Fatalf("unauthorized err=%v, want ErrUnauthorized", err)
	}
	if legacyAudioHits.Load() != 2 {
		t.Fatalf("unauthorized error triggered fallback: hits=%d", legacyAudioHits.Load())
	}

	// 7. Non-loopback URL, missing token, and non-S0 arm without speculation fail closed.
	for _, bad := range []voicecli.AdapterConfig{
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: "http://example.invalid:8090", ConversationToken: convTok},
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: convSrv.URL, ConversationToken: ""},
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: convSrv.URL, ConversationToken: convTok, Arm: "P300", Speculation: false},
		{Mode: voicecli.AdapterModeAdaConversation, ConversationURL: convSrv.URL, ConversationToken: convTok, Arm: "BAD_ARM"},
	} {
		if _, err := driver.NewSession(bad, nil, convSrv.Client()); err == nil {
			t.Fatalf("expected bad config %+v to fail closed", bad)
		}
	}
}

func TestAdaConversationMicLoopRecoversAfterCanceledErrorTurnAndCancelFailure(t *testing.T) {
	const convTok = "cli-mic-recover-token"
	const nectereTok = "nectere-op-token"

	var convFail atomic.Bool
	var convCalls atomic.Int32
	eng, _, _ := newStubConversationEngine(t, "hold auth tests", "cancel release")
	convAuthHandler := adarelay.BearerAuthMiddleware(convTok, adaturn.NewServer(eng))
	convSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := convCalls.Add(1)
		if convFail.Load() && n == 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		convAuthHandler.ServeHTTP(w, r)
	}))
	defer convSrv.Close()

	for _, failCancelPOST := range []bool{false, true} {
		name := "cancel_ok"
		if failCancelPOST {
			name = "cancel_post_fails"
		}
		t.Run(name, func(t *testing.T) {
			convCalls.Store(0)
			convFail.Store(true)

			var mu sync.Mutex
			var kinds []string
			var openDraft string
			var commitCount atomic.Int32

			nectereSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+nectereTok {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				var body struct {
					voicecli.Draft
					Kind string `json:"kind"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				mu.Lock()
				kinds = append(kinds, body.Kind)
				switch body.Kind {
				case "part":
					if openDraft != "" && body.DraftID != openDraft {
						mu.Unlock()
						w.WriteHeader(http.StatusConflict)
						return
					}
					openDraft = "d-preview"
					mu.Unlock()
					_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":false,"transcript":"hold auth tests","frame":{"kind":"part","stream_generation":"mic1","draft_id":"d-preview"}}`))
				case "cancel":
					openDraft = ""
					mu.Unlock()
					if failCancelPOST {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":false,"frame":{"kind":"cancel"}}`))
				case "end":
					if openDraft == "" || body.DraftID != openDraft {
						mu.Unlock()
						w.WriteHeader(http.StatusConflict)
						return
					}
					openDraft = ""
					mu.Unlock()
					commitCount.Add(1)
					_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold auth tests","frame":{"kind":"end"}}`))
				case "say":
					if openDraft != "" || body.DraftID != "" {
						mu.Unlock()
						w.WriteHeader(http.StatusConflict)
						return
					}
					mu.Unlock()
					commitCount.Add(1)
					_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold auth tests","frame":{"kind":"say"}}`))
				default:
					mu.Unlock()
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer nectereSrv.Close()

			sess, err := driver.NewSession(voicecli.AdapterConfig{
				Mode:              voicecli.AdapterModeAdaConversation,
				ConversationURL:   convSrv.URL,
				ConversationToken: convTok,
				Arm:               string(adacap.ArmP300),
				Speculation:       true,
			}, nil, convSrv.Client())
			if err != nil {
				t.Fatal(err)
			}
			firstTurnID := sess.TurnID()

			utt1 := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}}, []int{700}, 0.25)
			utt2 := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 550}}, []int{700}, 0.25)
			pcm := append(encodePCM16LEBytes(utt1), encodePCM16LEBytes(utt2)...)

			var errBuf bytes.Buffer
			cb := draftCallbacks(nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok)
			if err := sess.StreamPCM(t.Context(), bytes.NewReader(pcm), &errBuf, cb); err != nil {
				t.Fatalf("StreamPCM: %v", err)
			}
			if strings.Contains(errBuf.String(), convTok) {
				t.Fatalf("StreamPCM leaked conversation token: %s", errBuf.String())
			}
			if err := sess.SendWAV(t.Context(), firstTurnID, 1, adaturn.MakeSyntheticWAV("hold auth tests", 320), cb); !errors.Is(err, adaturn.ErrTurnStopped) {
				t.Fatalf("replayed firstTurnID err=%v, want ErrTurnStopped", err)
			}
			if sess.TurnID() == firstTurnID || sess.Epoch() < 3 {
				t.Fatalf("turn did not rotate: first=%s cur=%s epoch=%d", firstTurnID, sess.TurnID(), sess.Epoch())
			}
			if commitCount.Load() != 1 {
				t.Fatalf("expected 1 commit, got %d", commitCount.Load())
			}
			mu.Lock()
			gotKinds := strings.Join(kinds, ",")
			mu.Unlock()
			if gotKinds != "part,cancel,part,end" {
				t.Fatalf("unexpected frame sequence: %s", gotKinds)
			}
		})
	}

	t.Run("s0_final_error_rotates_detector_for_next_utterance", func(t *testing.T) {
		convCalls.Store(0)
		convFail.Store(true)
		var commitCount atomic.Int32
		nectereSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			commitCount.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold auth tests","frame":{"kind":"say"}}`))
		}))
		defer nectereSrv.Close()

		sess, err := driver.NewSession(voicecli.AdapterConfig{
			Mode:              voicecli.AdapterModeAdaConversation,
			ConversationURL:   convSrv.URL,
			ConversationToken: convTok,
			Arm:               string(adacap.ArmS0),
			Speculation:       false,
		}, nil, convSrv.Client())
		if err != nil {
			t.Fatal(err)
		}
		utt := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}}, []int{700}, 0.25)
		pcm := append(encodePCM16LEBytes(utt), encodePCM16LEBytes(utt)...)
		pcm = append(pcm, encodePCM16LEBytes(utt)...)

		if err := sess.StreamPCM(t.Context(), bytes.NewReader(pcm), io.Discard, draftCallbacks(nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok)); err != nil {
			t.Fatalf("StreamPCM(S0): %v", err)
		}
		if commitCount.Load() != 2 {
			t.Fatalf("expected 2 S0 commits, got %d", commitCount.Load())
		}
	})
}

func TestTurnwireProviderConsumerParity(t *testing.T) {
	// Loopback host parity with ada-conversation/relay.IsLoopbackHost via public voicecli.ValidateConversationURL.
	for _, host := range []string{
		"127.0.0.1", "127.0.0.2", "localhost", "LOCALHOST", "::1", "[::1]",
		"0.0.0.0", "192.168.1.1", "example.invalid", "",
	} {
		want := adarelay.IsLoopbackHost(host)
		rawURL := ""
		if host != "" {
			rawURL = "http://" + net.JoinHostPort(strings.Trim(host, "[]"), "8090")
		}
		_, err := voicecli.ValidateConversationURL(rawURL)
		got := err == nil
		if got != want {
			t.Fatalf("ValidateConversationURL(%q) ok=%v, want %v (err=%v)", rawURL, got, want, err)
		}
	}

	// End-to-end request + response wire parity against real ada-conversation Server + BearerAuthMiddleware.
	const tok = "parity-bearer-token"
	wav := adaturn.MakeSyntheticWAV("resume api build", 320)
	eng, _, _ := newStubConversationEngine(t, "resume api build", "cancel everything")
	upstream := adarelay.BearerAuthMiddleware(tok, adaturn.NewServer(eng))

	var captured struct {
		Version string `json:"version"`
		Session string `json:"session"`
		ID      string `json:"id"`
		Arm     string `json:"arm"`
		Model   string `json:"model"`
		Source  string `json:"source"`
		WAV     string `json:"wav"`
		Hint    string `json:"hint"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := json.Unmarshal(body, &captured); err != nil {
			t.Errorf("unmarshal request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		upstream.ServeHTTP(w, r)
	}))
	defer srv.Close()

	text, model, fb, err := voicecli.AskLoopback(t.Context(), srv.Client(), srv.URL, tok, "", "Tasks: api_build", wav, true)
	if err != nil || fb || text != "resume api build" || model != "ada-conversation/"+adaturn.DefaultQwenModelID {
		t.Fatalf("AskLoopback = (%q, %q, fb=%v, err=%v)", text, model, fb, err)
	}
	if captured.Version != adaturn.ProtocolVersion ||
		captured.Arm != string(adacap.ArmS0) ||
		captured.Model != adaturn.DefaultQwenModelID ||
		captured.Source != "mic" ||
		!adaturn.ValidateID(captured.Session) ||
		!adaturn.ValidateID(captured.ID) ||
		captured.Hint != "Tasks: api_build" ||
		captured.WAV != base64.StdEncoding.EncodeToString(wav) {
		t.Fatalf("captured wire request mismatch: %+v", captured)
	}

	// Provider-marshaled NDJSON parity (Final/IsDraft are json:"-" on adaturn.StreamEvent).
	providerEvents := []adaturn.StreamEvent{
		{Seq: 1, Type: adaturn.EventHeard, SessionID: "s1", TurnID: "t1", Text: "hold auth tests"},
		{Seq: 2, Type: adaturn.EventDelta, SessionID: "s1", TurnID: "t1", Text: "cancel release"},
		{Seq: 3, Type: adaturn.EventPhrase, SessionID: "s1", TurnID: "t1", Text: "pause swarm"},
		{Seq: 4, Type: adaturn.EventEnd, SessionID: "s1", TurnID: "t1"},
	}
	var rawBuf bytes.Buffer
	for _, ev := range providerEvents {
		if err := json.NewEncoder(&rawBuf).Encode(ev); err != nil {
			t.Fatal(err)
		}
	}
	raw := rawBuf.Bytes()
	if pParsed, err := adaturn.ParseNDJSON(raw); err != nil || len(pParsed) != 4 {
		t.Fatalf("adaturn.ParseNDJSON = (%d, %v)", len(pParsed), err)
	}
	ndjsonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(raw)
	}))
	defer ndjsonSrv.Close()
	if got, _, fb, err := voicecli.AskLoopback(t.Context(), ndjsonSrv.Client(), ndjsonSrv.URL, tok, "", "", wav, false); err != nil || fb || got != "hold auth tests" {
		t.Fatalf("provider-marshaled NDJSON = (%q, fb=%v, err=%v)", got, fb, err)
	}

	// Malformed/null/invalid UTF-8/duplicate/oversized/bearer-echo error rejections without fallback.
	for _, tc := range []struct {
		name  string
		body  []byte
		token string
		want  error
	}{
		{"final_null", []byte(`{"type":"heard","text":"hold","final":null}` + "\n"), tok, voicecli.ErrMalformedStream},
		{"null_line", []byte("null\n"), tok, voicecli.ErrMalformedStream},
		{"invalid_utf8", append([]byte(`{"type":"heard","text":"`), append([]byte{0xff, 0xfe}, []byte(`"}`+"\n")...)...), tok, voicecli.ErrMalformedStream},
		{"duplicate_final", []byte(`{"type":"heard","text":"a"}` + "\n" + `{"type":"heard","text":"b"}` + "\n"), tok, voicecli.ErrDuplicateFinal},
		{"oversized", []byte(`{"type":"heard","text":"` + strings.Repeat("x", (256<<10)+1) + `"}` + "\n"), tok, voicecli.ErrResponseTooLarge},
		{"short_bearer_echo", []byte(`{"type":"error","code":"ab12"}` + "\n"), "ab12", voicecli.ErrStreamError},
		{"long_bearer_echo", []byte(`{"type":"error","code":"parity-secret-bearer-token-0123456789"}` + "\n"), "parity-secret-bearer-token-0123456789", voicecli.ErrStreamError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(tc.body)
			}))
			defer badSrv.Close()
			got, _, fb, err := voicecli.AskLoopback(t.Context(), badSrv.Client(), badSrv.URL, tc.token, "", "", wav, true)
			if !errors.Is(err, tc.want) || got != "" || fb {
				t.Fatalf("got (%q, fb=%v, err=%v), want %v without fallback", got, fb, err, tc.want)
			}
			if strings.Contains(err.Error(), tc.token) {
				t.Fatalf("error leaked bearer token: %v", err)
			}
		})
	}
}

func TestDriverValidationEngineGuardsAndSessionState(t *testing.T) {
	// ExtractVerifiedHeardTranscript never echoes raw error code and rejects invalid UTF-8/NUL/oversized.
	if _, err := driver.ExtractVerifiedHeardTranscript([]adaturn.StreamEvent{{Type: adaturn.EventError, Code: "secret-code-123"}}); !errors.Is(err, voicecli.ErrStreamError) || strings.Contains(err.Error(), "secret-code") {
		t.Fatalf("error event leaked or wrong err: %v", err)
	}
	if _, err := driver.ExtractVerifiedHeardTranscript([]adaturn.StreamEvent{{Type: adaturn.EventHeard, Final: true, Text: string([]byte{0xff})}}); !errors.Is(err, voicecli.ErrMalformedStream) {
		t.Fatalf("invalid utf8 err=%v", err)
	}
	if _, err := driver.ExtractVerifiedHeardTranscript([]adaturn.StreamEvent{{Type: adaturn.EventHeard, Final: true, Text: "hold\x00spec"}}); !errors.Is(err, voicecli.ErrMalformedStream) {
		t.Fatalf("nul err=%v", err)
	}
	if _, err := driver.ExtractVerifiedHeardTranscript([]adaturn.StreamEvent{{Type: adaturn.EventHeard, Final: true, Text: strings.Repeat("a", adaturn.MaxCaptionBytes+1)}}); !errors.Is(err, voicecli.ErrMalformedStream) {
		t.Fatalf("oversized caption err=%v", err)
	}

	// Post-callback context cancellation discards transcript and forbids fallback.
	ctx, cancel := context.WithCancel(t.Context())
	eng, asr, _ := newStubConversationEngine(t, "hold auth tests", "ignored")
	asr.onCall = func(context.Context) { cancel() }
	if res, fb, err := driver.TranscribeWithEngine(ctx, eng, adaturn.MakeSyntheticWAV("hold", 200), "", "", true); !errors.Is(err, context.Canceled) || res.Text != "" || fb {
		t.Fatalf("post-cancel transcribe = (%+v, fb=%v, err=%v)", res, fb, err)
	}

	// Driver.RunWAV with in-process engine preserves committed/ambiguous states on Session.CancelTurn.
	eng2, _, _ := newStubConversationEngine(t, "hold spec", "ignored")
	d := &driver.Driver{Engine: eng2}
	if err := d.Validate(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}); err != nil {
		t.Fatalf("Validate with Engine: %v", err)
	}
	var gotFinal string
	if err := d.RunWAV(t.Context(), voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, adaturn.MakeSyntheticWAV("hold spec", 200), voicecli.Callbacks{
		Final: func(_ context.Context, text string) error { gotFinal = text; return nil },
	}); err != nil || gotFinal != "hold spec" {
		t.Fatalf("RunWAV = (%q, %v)", gotFinal, err)
	}

	sess, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	var cancels atomic.Int32
	if err := sess.SendWAV(t.Context(), "", 1, adaturn.MakeSyntheticWAV("hold spec", 200), voicecli.Callbacks{
		Final: func(context.Context, string) error { return nil },
	}); err != nil {
		t.Fatal(err)
	}
	if err := sess.CancelTurn(t.Context(), voicecli.Callbacks{Cancel: func(context.Context) error { cancels.Add(1); return nil }}); !errors.Is(err, driver.ErrDuplicateTurnEffect) || cancels.Load() != 0 {
		t.Fatalf("CancelTurn on committed turn err=%v cancels=%d", err, cancels.Load())
	}

	// Ambiguous final on Session blocks blind replay with ErrAmbiguousFinal even after CancelTurn.
	sessAmb, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	ambTID := sessAmb.TurnID()
	var ambFinals, ambCancels atomic.Int32
	ambCB := voicecli.Callbacks{
		Final:  func(context.Context, string) error { ambFinals.Add(1); return errors.New("boom") },
		Cancel: func(context.Context) error { ambCancels.Add(1); return nil },
	}
	if err := sessAmb.SendWAV(t.Context(), ambTID, 1, adaturn.MakeSyntheticWAV("hold spec", 200), ambCB); err == nil {
		t.Fatal("expected ambiguous final error")
	}
	if err := sessAmb.CancelTurn(t.Context(), ambCB); !errors.Is(err, voicecli.ErrAmbiguousFinal) || ambCancels.Load() != 1 {
		t.Fatalf("CancelTurn on ambiguous turn err=%v cancels=%d", err, ambCancels.Load())
	}
	if err := sessAmb.SendWAV(t.Context(), ambTID, 1, adaturn.MakeSyntheticWAV("hold spec", 200), ambCB); !errors.Is(err, voicecli.ErrAmbiguousFinal) || ambFinals.Load() != 1 {
		t.Fatalf("replay of ambiguous turn err=%v finals=%d", err, ambFinals.Load())
	}

	// StreamPCM scrubs ConversationToken from callback and recovery error output.
	const leakTok = "stream-pcm-secret-canary-42"
	sessScrub, err := driver.NewSession(voicecli.AdapterConfig{
		Mode:              voicecli.AdapterModeAdaConversation,
		ConversationToken: leakTok,
		Arm:               string(adacap.ArmS0),
	}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	utt := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}}, []int{700}, 0.25)
	var scrubBuf bytes.Buffer
	if err := sessScrub.StreamPCM(t.Context(), bytes.NewReader(encodePCM16LEBytes(utt)), &scrubBuf, voicecli.Callbacks{
		Final:  func(context.Context, string) error { return fmt.Errorf("upstream failed with %s", leakTok) },
		Cancel: func(context.Context) error { return fmt.Errorf("cancel failed with %s", leakTok) },
	}); err != nil {
		t.Fatalf("StreamPCM scrub: %v", err)
	}
	if !strings.Contains(scrubBuf.String(), "[REDACTED]") || strings.Contains(scrubBuf.String(), leakTok) {
		t.Fatalf("StreamPCM failed to redact token: %s", scrubBuf.String())
	}

	// TurnBridge recovers safely (no stuck submitting lock) if Final callback panics.
	pb, err := driver.NewTurnBridge(driver.TurnBridgeConfig{SessionID: "sess-p", TurnID: "turn-p", Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = pb.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "hold spec"}, voicecli.Callbacks{
			Final: func(context.Context, string) error { panic("simulated final panic") },
		})
	}()
	if _, err := pb.ObserveCaption(t.Context(), adaturn.CaptionUpdate{Epoch: 1, Revision: 1, Text: "hold spec"}, voicecli.Callbacks{}); !errors.Is(err, voicecli.ErrAmbiguousFinal) {
		t.Fatalf("post-panic replay err=%v, want ErrAmbiguousFinal", err)
	}

	// Driver.Validate directly enforces loopback URL, non-empty token, and speculation opt-in.
	loopbackDriver := driver.New()
	for _, bad := range []voicecli.AdapterConfig{
		{ConversationURL: "http://example.invalid:8090", ConversationToken: "tok"},
		{ConversationURL: "http://127.0.0.1:8090", ConversationToken: ""},
		{ConversationURL: "http://127.0.0.1:8090", ConversationToken: "tok", Arm: string(adacap.ArmP300)},
	} {
		if err := loopbackDriver.Validate(bad); err == nil {
			t.Fatalf("Driver.Validate(%+v) succeeded, want error", bad)
		}
	}

	// Session.SendWAV panic in legacy FallbackWAV marks turn ambiguous before cleanup,
	// preventing any second submission on retry and preserving ambiguity across CancelTurn.
	wav := adaturn.MakeSyntheticWAV("hold spec", 200)
	legacySess, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeLegacy}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	legacyTID := legacySess.TurnID()
	var legacySubmits atomic.Int32
	func() {
		defer func() { _ = recover() }()
		_ = legacySess.SendWAV(t.Context(), legacyTID, 1, wav, voicecli.Callbacks{
			FallbackWAV: func(context.Context, []byte) error {
				legacySubmits.Add(1)
				panic("simulated legacy fallback panic")
			},
		})
	}()
	if legacySubmits.Load() != 1 {
		t.Fatalf("legacy submits=%d, want 1", legacySubmits.Load())
	}
	if err := legacySess.SendWAV(t.Context(), legacyTID, 1, wav, voicecli.Callbacks{
		FallbackWAV: func(context.Context, []byte) error {
			legacySubmits.Add(1)
			return nil
		},
	}); !errors.Is(err, voicecli.ErrAmbiguousFinal) || legacySubmits.Load() != 1 {
		t.Fatalf("legacy retry after panic = (err=%v, submits=%d), want ErrAmbiguousFinal and 1 submit", err, legacySubmits.Load())
	}
	if err := legacySess.CancelTurn(t.Context(), voicecli.Callbacks{}); !errors.Is(err, voicecli.ErrAmbiguousFinal) {
		t.Fatalf("legacy CancelTurn after panic err=%v, want ErrAmbiguousFinal", err)
	}
	if err := legacySess.SendWAV(t.Context(), legacyTID, 1, wav, voicecli.Callbacks{
		FallbackWAV: func(context.Context, []byte) error {
			legacySubmits.Add(1)
			return nil
		},
	}); !errors.Is(err, voicecli.ErrAmbiguousFinal) || legacySubmits.Load() != 1 {
		t.Fatalf("legacy retry after CancelTurn = (err=%v, submits=%d), want ErrAmbiguousFinal and 1 submit", err, legacySubmits.Load())
	}

	// Session.SendWAV panic in 503-triggered FallbackWAV and in Final both mark turn ambiguous.
	down503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer down503.Close()
	fbPanicSess, err := driver.NewSession(voicecli.AdapterConfig{
		Mode:              voicecli.AdapterModeAdaConversation,
		ConversationURL:   down503.URL,
		ConversationToken: "tok-fb-panic",
		FallbackToLegacy:  true,
	}, nil, down503.Client())
	if err != nil {
		t.Fatal(err)
	}
	fbTID := fbPanicSess.TurnID()
	var fbSubmits atomic.Int32
	func() {
		defer func() { _ = recover() }()
		_ = fbPanicSess.SendWAV(t.Context(), fbTID, 1, wav, voicecli.Callbacks{
			FallbackWAV: func(context.Context, []byte) error {
				fbSubmits.Add(1)
				panic("simulated 503 fallback panic")
			},
		})
	}()
	if err := fbPanicSess.SendWAV(t.Context(), fbTID, 1, wav, voicecli.Callbacks{
		FallbackWAV: func(context.Context, []byte) error {
			fbSubmits.Add(1)
			return nil
		},
	}); !errors.Is(err, voicecli.ErrAmbiguousFinal) || fbSubmits.Load() != 1 {
		t.Fatalf("503 fallback retry after panic = (err=%v, submits=%d), want ErrAmbiguousFinal and 1 submit", err, fbSubmits.Load())
	}

	finalPanicSess, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	fpTID := finalPanicSess.TurnID()
	var fpSubmits atomic.Int32
	func() {
		defer func() { _ = recover() }()
		_ = finalPanicSess.SendWAV(t.Context(), fpTID, 1, wav, voicecli.Callbacks{
			Final: func(context.Context, string) error {
				fpSubmits.Add(1)
				panic("simulated session final panic")
			},
		})
	}()
	if err := finalPanicSess.SendWAV(t.Context(), fpTID, 1, wav, voicecli.Callbacks{
		Final: func(context.Context, string) error {
			fpSubmits.Add(1)
			return nil
		},
	}); !errors.Is(err, voicecli.ErrAmbiguousFinal) || fpSubmits.Load() != 1 {
		t.Fatalf("final retry after panic = (err=%v, submits=%d), want ErrAmbiguousFinal and 1 submit", err, fpSubmits.Load())
	}

	// Stale epoch after concurrent RecoverTurn prevents FallbackWAV submission.
	started := make(chan struct{})
	release := make(chan struct{})
	slow503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer slow503.Close()
	staleSess, err := driver.NewSession(voicecli.AdapterConfig{
		Mode:              voicecli.AdapterModeAdaConversation,
		ConversationURL:   slow503.URL,
		ConversationToken: "tok-stale-fb",
		FallbackToLegacy:  true,
	}, nil, slow503.Client())
	if err != nil {
		t.Fatal(err)
	}
	var staleSubmits atomic.Int32
	errCh := make(chan error, 1)
	go func() {
		errCh <- staleSess.SendWAV(t.Context(), "custom-stale-fb", 1, wav, voicecli.Callbacks{
			FallbackWAV: func(context.Context, []byte) error {
				staleSubmits.Add(1)
				return nil
			},
		})
	}()
	<-started
	if err := staleSess.RecoverTurn(t.Context(), voicecli.Callbacks{}); err != nil {
		t.Fatalf("RecoverTurn: %v", err)
	}
	close(release)
	if err := <-errCh; !errors.Is(err, adaturn.ErrStaleEpoch) || staleSubmits.Load() != 0 {
		t.Fatalf("stale fallback = (err=%v, submits=%d), want ErrStaleEpoch and 0 submits", err, staleSubmits.Load())
	}

	// Concurrent RecoverTurn A blocked in cb.Cancel must not reset B's fresh (TurnID, Epoch).
	recSess, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	initTID, initEpoch := recSess.TurnID(), recSess.Epoch()
	cancelEntered := make(chan struct{})
	releaseCancel := make(chan struct{})
	recAErrCh := make(chan error, 1)
	go func() {
		recAErrCh <- recSess.RecoverTurn(t.Context(), voicecli.Callbacks{
			Cancel: func(context.Context) error {
				close(cancelEntered)
				<-releaseCancel
				return nil
			},
		})
	}()
	<-cancelEntered
	if err := recSess.RecoverTurn(t.Context(), voicecli.Callbacks{}); err != nil {
		close(releaseCancel)
		t.Fatalf("RecoverTurn B: %v", err)
	}
	bTID, bEpoch := recSess.TurnID(), recSess.Epoch()
	if bTID == initTID || bEpoch != initEpoch+1 {
		close(releaseCancel)
		t.Fatalf("RecoverTurn B state = (%s, %d), want new ID and epoch %d", bTID, bEpoch, initEpoch+1)
	}
	close(releaseCancel)
	if err := <-recAErrCh; !errors.Is(err, adaturn.ErrStaleEpoch) {
		t.Fatalf("stale RecoverTurn A err=%v, want ErrStaleEpoch", err)
	}
	if recSess.TurnID() != bTID || recSess.Epoch() != bEpoch {
		t.Fatalf("stale RecoverTurn A clobbered B: got (%s, %d), want (%s, %d)", recSess.TurnID(), recSess.Epoch(), bTID, bEpoch)
	}
	// B's turn window remains intact and commits once; initTID remains stopped.
	if err := recSess.SendWAV(t.Context(), initTID, 1, wav, voicecli.Callbacks{
		Final: func(context.Context, string) error { return nil },
	}); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("canceled initTID err=%v, want ErrTurnStopped", err)
	}
	var bCommits atomic.Int32
	if err := recSess.SendWAV(t.Context(), bTID, 1, wav, voicecli.Callbacks{
		Final: func(context.Context, string) error { bCommits.Add(1); return nil },
	}); err != nil || bCommits.Load() != 1 {
		t.Fatalf("SendWAV on B's turn = (err=%v, commits=%d)", err, bCommits.Load())
	}

	// Same stale RecoverTurn A when cb.Cancel also fails preserves ErrStaleEpoch and callback error without mutating B.
	recSess2, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	entered2 := make(chan struct{})
	release2 := make(chan struct{})
	cancelBoom := errors.New("cancel transport boom")
	recA2ErrCh := make(chan error, 1)
	go func() {
		recA2ErrCh <- recSess2.RecoverTurn(t.Context(), voicecli.Callbacks{
			Cancel: func(context.Context) error {
				close(entered2)
				<-release2
				return cancelBoom
			},
		})
	}()
	<-entered2
	if err := recSess2.RecoverTurn(t.Context(), voicecli.Callbacks{}); err != nil {
		close(release2)
		t.Fatalf("RecoverTurn B2: %v", err)
	}
	b2TID, b2Epoch := recSess2.TurnID(), recSess2.Epoch()
	close(release2)
	if err := <-recA2ErrCh; !errors.Is(err, adaturn.ErrStaleEpoch) || !errors.Is(err, cancelBoom) {
		t.Fatalf("stale RecoverTurn A2 err=%v, want ErrStaleEpoch and cancelBoom", err)
	}
	if recSess2.TurnID() != b2TID || recSess2.Epoch() != b2Epoch {
		t.Fatalf("stale RecoverTurn A2 clobbered B2: got (%s, %d), want (%s, %d)", recSess2.TurnID(), recSess2.Epoch(), b2TID, b2Epoch)
	}

	// Concurrent ProcessCaptureChunk calls on Session and TurnBridge stay race-free.
	raceSess, err := driver.NewSession(voicecli.AdapterConfig{Mode: voicecli.AdapterModeAdaConversation}, eng2, nil)
	if err != nil {
		t.Fatal(err)
	}
	silence := make([]float32, adacap.CanonicalSampleRate*adacap.FrameMS/1000)
	var rwg sync.WaitGroup
	for range 4 {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for range 10 {
				_, _ = raceSess.ProcessCaptureChunk(t.Context(), silence, voicecli.Callbacks{})
			}
		}()
	}
	rwg.Wait()
}

func TestEnhancedVoiceModuleImportBoundary(t *testing.T) {
	modRoot := filepath.Clean("..")
	goModBytes, err := os.ReadFile(filepath.Join(modRoot, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	goMod := string(goModBytes)
	if !strings.Contains(goMod, "module github.com/WillBeebe/nectere/voice\n") {
		t.Fatalf("unexpected module path in go.mod:\n%s", goMod)
	}
	if strings.Contains(goMod, "github.com/WillBeebe/nectere/v2/voice") {
		t.Fatalf("go.mod must not use nectere/v2/voice:\n%s", goMod)
	}
	for _, line := range strings.Split(goMod, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "replace ") || trimmed == "replace(" || strings.HasPrefix(trimmed, "replace (") {
			t.Fatalf("go.mod must not contain replace directives: %q", trimmed)
		}
	}

	fset := token.NewFileSet()
	checked := 0
	err = filepath.WalkDir(modRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") {
			return nil
		}
		checked++
		f, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if parseErr != nil {
			return parseErr
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(p, "github.com/WillBeebe/nectere/v2/internal") {
				t.Errorf("%s imports forbidden internal package %q", path, p)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk module: %v", err)
	}
	if checked == 0 {
		t.Fatal("expected Go files under nectere/voice module")
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	adacap "github.com/WillBeebe/ada-conversation/capture"
	adarelay "github.com/WillBeebe/ada-conversation/relay"
	adaturn "github.com/WillBeebe/ada-conversation/turn"
	"github.com/WillBeebe/nectere/v2/internal/voicegraph"
)

type cliStubASR struct{ text string }

func (s cliStubASR) ModelID() string { return "cli-stub-asr" }
func (s cliStubASR) Recognize(_ context.Context, _ adaturn.ASRRequest) (adaturn.ASRResult, error) {
	return adaturn.ASRResult{Transcript: s.text, ModelID: s.ModelID()}, nil
}

type cliStubLLM struct{ reply string }

func (s cliStubLLM) ModelID() string { return adaturn.DefaultQwenModelID }
func (s cliStubLLM) Stream(_ context.Context, _ adaturn.LLMRequest, emit func(string) error) (adaturn.LLMResult, error) {
	if emit != nil {
		_ = emit(s.reply)
	}
	return adaturn.LLMResult{TokensEmitted: 1, ModelID: s.ModelID()}, nil
}

func newCLIConversationServer(t *testing.T, tok, heardText, llmReply string) *httptest.Server {
	t.Helper()
	cfg := adaturn.DefaultEngineConfig()
	cfg.F2Enabled = false
	cfg.Clock = adaturn.NewRealClock()
	cfg.ASR = cliStubASR{text: heardText}
	cfg.LLM = cliStubLLM{reply: llmReply}
	eng, err := adaturn.NewEngineChecked(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { eng.Close() })
	return httptest.NewServer(adarelay.BearerAuthMiddleware(tok, adaturn.NewServer(eng)))
}

func TestAdaConversationCLIAdapterPreviewRevokeFinalRedeliveryAndRollback(t *testing.T) {
	const convTok = "cli-conv-secret-canary"
	const nectereTok = "nectere-op-token"

	// 1. Capture preview -> revoke -> second preview -> final through checked loopback
	// ada-conversation sends Nectere part -> cancel -> part -> end with Nectere Bearer auth
	// and exact continuation binding, never delegating command text to LLM reply.
	convSrv := newCLIConversationServer(t, convTok, "hold auth tests", "cancel release")
	defer convSrv.Close()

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
			draft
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

	cfg := voiceAdapterConfig{
		Mode:              voicegraph.AdapterModeAdaConversation,
		ConversationURL:   convSrv.URL,
		ConversationToken: convTok,
		Arm:               string(adacap.ArmP300),
		Speculation:       true,
	}
	client, err := newAdaConversationClient(cfg, nectereSrv.Client())
	if err != nil {
		t.Fatalf("newAdaConversationClient: %v", err)
	}

	pcm := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}, {280, 550}}, []int{360, 700}, 0.25)
	var cur draft
	committed, err := client.processCaptureChunk(t.Context(), &cur, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", pcm)
	if err != nil || !committed {
		t.Fatalf("processCaptureChunk: committed=%v err=%v", committed, err)
	}
	if commitCount.Load() != 1 || cur != (draft{}) {
		t.Fatalf("expected exactly 1 commit and cleared draft, got commits=%d cur=%+v", commitCount.Load(), cur)
	}
	mu.Lock()
	gotKinds := append([]string(nil), recordedKinds...)
	gotText := append([]string(nil), recordedTranscripts...)
	mu.Unlock()
	if strings.Join(gotKinds, ",") != "part,cancel,part,end" {
		t.Fatalf("unexpected Nectere frame sequence: %v", gotKinds)
	}
	for _, txt := range gotText {
		if strings.Contains(txt, "cancel release") {
			t.Fatalf("LLM reply leaked into Nectere voice-frame: %v", gotText)
		}
	}

	// 2. Redelivery of an already-committed turn ID produces ZERO repeat POSTs.
	wav := adaturn.MakeSyntheticWAV("hold auth tests", 320)
	if err := client.sendWAV(t.Context(), &cur, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", "turn-id-once", 1, wav); err != nil {
		t.Fatalf("first sendWAV: %v", err)
	}
	if commitCount.Load() != 2 {
		t.Fatalf("commitCount=%d want 2", commitCount.Load())
	}
	if err := client.sendWAV(t.Context(), &cur, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", "turn-id-once", 1, wav); !errors.Is(err, voicegraph.ErrDuplicateTurnEffect) {
		t.Fatalf("duplicate sendWAV err=%v, want ErrDuplicateTurnEffect", err)
	}
	if commitCount.Load() != 2 {
		t.Fatalf("redelivery repeated commit: commitCount=%d", commitCount.Load())
	}

	// 3. Canceled turn blocks subsequent sendWAV for that turn ID.
	if err := client.cancelTurn(t.Context(), &cur, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, ""); err != nil {
		t.Fatalf("cancelTurn: %v", err)
	}
	if err := client.sendWAV(t.Context(), &cur, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", "", 2, wav); !errors.Is(err, adaturn.ErrTurnStopped) {
		t.Fatalf("post-cancel sendWAV err=%v, want ErrTurnStopped", err)
	}
	if commitCount.Load() != 2 {
		t.Fatalf("post-cancel turn committed: commitCount=%d", commitCount.Load())
	}

	// 4. Pre-commit fallback to legacy /voice-audio when local ada-conversation returns 503.
	downConv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downConv.Close()

	fbClient, err := newAdaConversationClient(voiceAdapterConfig{
		Mode:              voicegraph.AdapterModeAdaConversation,
		ConversationURL:   downConv.URL,
		ConversationToken: convTok,
		FallbackToLegacy:  true,
	}, nectereSrv.Client())
	if err != nil {
		t.Fatalf("newAdaConversationClient(fallback): %v", err)
	}
	if err := fbClient.sendWAV(t.Context(), new(draft), nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", "turn-fallback", 1, wav); err != nil {
		t.Fatalf("fallback sendWAV: %v", err)
	}
	if legacyAudioHits.Load() != 1 {
		t.Fatalf("expected 1 legacy /voice-audio fallback hit, got %d", legacyAudioHits.Load())
	}

	// 5. Explicit rollback forces legacy mode even when ada-conversation is configured.
	mode, err := resolveVoiceAdapterMode(voiceAdapterConfig{
		Mode:            voicegraph.AdapterModeAdaConversation,
		Rollback:        true,
		ConversationURL: "http://example.com:9999",
	})
	if err != nil || mode != voicegraph.AdapterModeLegacy {
		t.Fatalf("rollback mode=(%q,%v), want legacy", mode, err)
	}
	client.rollbackToLegacy()
	if !client.usingLegacy() {
		t.Fatal("rollbackToLegacy did not switch client to legacy mode")
	}
	if err := client.sendWAV(t.Context(), new(draft), nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", "turn-after-rollback", 1, wav); err != nil {
		t.Fatalf("post-rollback sendWAV: %v", err)
	}
	if legacyAudioHits.Load() != 2 {
		t.Fatalf("expected 2 legacy /voice-audio hits after rollback, got %d", legacyAudioHits.Load())
	}

	// 6. Unauthorized local ada-conversation (401) must fail closed without fallback.
	unauthClient, err := newAdaConversationClient(voiceAdapterConfig{
		Mode:              voicegraph.AdapterModeAdaConversation,
		ConversationURL:   convSrv.URL,
		ConversationToken: "wrong-token-canary",
		FallbackToLegacy:  true,
	}, nectereSrv.Client())
	if err != nil {
		t.Fatalf("newAdaConversationClient(unauth): %v", err)
	}
	if err := unauthClient.sendWAV(t.Context(), new(draft), nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", "turn-unauth", 1, wav); !errors.Is(err, voicegraph.ErrUnauthorizedTurn) {
		t.Fatalf("unauthorized ada-conversation must fail closed without fallback: %v", err)
	}
	if legacyAudioHits.Load() != 2 {
		t.Fatalf("unauthorized error triggered fallback! hits=%d", legacyAudioHits.Load())
	}

	// 7. Non-loopback URL, missing token, and non-S0 arm without speculation fail closed.
	for _, bad := range []voiceAdapterConfig{
		{Mode: voicegraph.AdapterModeAdaConversation, ConversationURL: "http://example.com:8090", ConversationToken: convTok},
		{Mode: voicegraph.AdapterModeAdaConversation, ConversationURL: convSrv.URL, ConversationToken: ""},
		{Mode: voicegraph.AdapterModeAdaConversation, ConversationURL: convSrv.URL, ConversationToken: convTok, Arm: "P300", Speculation: false},
	} {
		if _, err := newAdaConversationClient(bad, nectereSrv.Client()); err == nil {
			t.Fatalf("expected bad config %+v to fail closed", bad)
		}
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

func TestAdaConversationMicLoopRecoversAfterCanceledErrorTurnAndCancelFailure(t *testing.T) {
	const convTok = "cli-mic-recover-token"
	const nectereTok = "nectere-op-token"

	var convFail atomic.Bool
	var convCalls atomic.Int32
	convEngCfg := adaturn.DefaultEngineConfig()
	convEngCfg.F2Enabled = false
	convEngCfg.Clock = adaturn.NewRealClock()
	convEngCfg.ASR = cliStubASR{text: "hold auth tests"}
	convEngCfg.LLM = cliStubLLM{reply: "cancel release"}
	convEng, err := adaturn.NewEngineChecked(convEngCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer convEng.Close()
	convAuthHandler := adarelay.BearerAuthMiddleware(convTok, adaturn.NewServer(convEng))
	convSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := convCalls.Add(1)
		// Call 1 is the turn-1 preview (succeeds); call 2 is turn-1 final (injected 503 if convFail).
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
					draft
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
					if failCancelPOST {
						openDraft = ""
						mu.Unlock()
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					openDraft = ""
					mu.Unlock()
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

			tr, err := newAdaConversationClient(voiceAdapterConfig{
				Mode:              voicegraph.AdapterModeAdaConversation,
				ConversationURL:   convSrv.URL,
				ConversationToken: convTok,
				Arm:               string(adacap.ArmP300),
				Speculation:       true,
			}, nectereSrv.Client())
			if err != nil {
				t.Fatalf("newAdaConversationClient: %v", err)
			}
			tr.mu.Lock()
			firstTurnID := tr.turnID
			tr.mu.Unlock()

			// Utterance 1 triggers preview (succeeds) then final (fails on 503), triggering recoverTurn.
			utt1 := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}}, []int{700}, 0.25)
			// Utterance 2 arrives on the same continuous stream and must succeed cleanly.
			utt2 := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 550}}, []int{700}, 0.25)

			pcm := make([]byte, 0, (len(utt1)+len(utt2))*2)
			pcm = append(pcm, encodePCM16LEBytes(utt1)...)
			pcm = append(pcm, encodePCM16LEBytes(utt2)...)

			if err := streamAdaConversationPCM(t.Context(), bytes.NewReader(pcm), tr, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", ""); err != nil {
				t.Fatalf("streamAdaConversationPCM: %v", err)
			}

			// Turn 1's canceled ID must STILL fail closed on redelivery, while Turn 2 rotated and committed once.
			if err := tr.sendWAV(t.Context(), new(draft), nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", "", firstTurnID, 1, adaturn.MakeSyntheticWAV("hold auth tests", 320)); !errors.Is(err, adaturn.ErrTurnStopped) {
				t.Fatalf("replayed firstTurnID err=%v, want ErrTurnStopped", err)
			}
			tr.mu.Lock()
			rotatedTurnID := tr.turnID
			epoch := tr.epoch
			tr.mu.Unlock()
			if rotatedTurnID == firstTurnID || epoch < 3 {
				t.Fatalf("turn did not rotate across recovery and utterance 2: first=%s cur=%s epoch=%d", firstTurnID, rotatedTurnID, epoch)
			}
			if commitCount.Load() != 1 {
				t.Fatalf("expected 1 commit (utterance 2 after utterance 1 recovery), got %d", commitCount.Load())
			}
			mu.Lock()
			gotKinds := strings.Join(kinds, ",")
			mu.Unlock()
			if gotKinds != "part,cancel,part,end" {
				t.Fatalf("unexpected frame sequence across recovery: %s", gotKinds)
			}
		})
	}

	// S0 non-speculative final failure (current.DraftID == "") must also rotate detector + turn cleanly.
	t.Run("s0_final_error_rotates_detector_for_next_utterance", func(t *testing.T) {
		convCalls.Store(0)
		convFail.Store(true)
		var commitCount atomic.Int32
		nectereSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			commitCount.Add(1)
			_, _ = w.Write([]byte(`{"swarm_id":"swm-1","applied":true,"transcript":"hold auth tests","frame":{"kind":"say"}}`))
		}))
		defer nectereSrv.Close()

		// Override convSrv hook so call 1 fails (503) and call 2 succeeds.
		tr, err := newAdaConversationClient(voiceAdapterConfig{
			Mode:              voicegraph.AdapterModeAdaConversation,
			ConversationURL:   convSrv.URL,
			ConversationToken: convTok,
			Arm:               string(adacap.ArmS0),
			Speculation:       false,
		}, nectereSrv.Client())
		if err != nil {
			t.Fatal(err)
		}
		// Consume call 1 with a dummy call or trigger 503 on call 2 by priming call 1 on S0:
		// First call succeeds (call 1), second utterance hits 503 (call 2), third utterance succeeds (call 3)!
		utt := adacap.SynthesizeUtterance(adacap.CanonicalSampleRate, [][2]int{{260, 440}}, []int{700}, 0.25)
		pcm := append(encodePCM16LEBytes(utt), encodePCM16LEBytes(utt)...)
		pcm = append(pcm, encodePCM16LEBytes(utt)...)

		if err := streamAdaConversationPCM(t.Context(), bytes.NewReader(pcm), tr, nectereSrv.Client(), nectereSrv.URL, "swm-1", nectereTok, "", ""); err != nil {
			t.Fatalf("streamAdaConversationPCM(S0): %v", err)
		}
		if commitCount.Load() != 2 {
			t.Fatalf("expected 2 S0 commits (utt1 + utt3 after utt2 failure), got %d", commitCount.Load())
		}
	})
}

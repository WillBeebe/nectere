package voicegraph

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnwire"
)

func newMockAda07Server(t *testing.T, bearerToken, heardText, assistantReply string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/ask" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		const prefix = "Bearer "
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, prefix) || subtle.ConstantTimeCompare([]byte(auth[len(prefix):]), []byte(bearerToken)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		lines := []map[string]any{
			{"seq": 1, "type": turnwire.EventHeard, "text": heardText, "final": true},
			{"seq": 2, "type": turnwire.EventDelta, "text": assistantReply, "final": true},
			{"seq": 3, "type": turnwire.EventPhrase, "text": assistantReply, "final": true},
			{"seq": 4, "type": turnwire.EventEnd},
		}
		for _, ev := range lines {
			b, err := json.Marshal(ev)
			if err != nil {
				t.Errorf("marshal mock event: %v", err)
				return
			}
			_, _ = w.Write(append(b, '\n'))
		}
	}))
}

func TestAdaClientLocalTranscriberLoopbackAndLegacyRollback(t *testing.T) {
	wav := []byte("RIFFmockwav")

	// 1. Bounded LocalTranscriber func: selects ada-conversation mode, defaults model,
	// and returns only the caller-supplied heard text without engine types or globals.
	var localCalls atomic.Int64
	localFn := func(_ context.Context, audio []byte, model, hint string) (TranscribeResult, error) {
		localCalls.Add(1)
		if len(audio) == 0 || model != turnwire.DefaultModel || hint != "Tasks: auth_tests" {
			return TranscribeResult{}, errors.New("unexpected local transcriber args")
		}
		return TranscribeResult{Text: "hold auth tests"}, nil
	}
	direct := NewAdaClient(AdaConfig{
		LocalTranscriber: localFn,
	})
	if !direct.UsingAdaConversation() || direct.AdapterMode() != AdapterModeAdaConversation {
		t.Fatalf("expected ada-conversation mode, got %q", direct.AdapterMode())
	}
	tr, err := direct.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "Tasks: auth_tests")
	if err != nil {
		t.Fatalf("direct TranscribeAudio: %v", err)
	}
	if tr.Text != "hold auth tests" || tr.Model != "ada-conversation/"+turnwire.DefaultModel || localCalls.Load() != 1 {
		t.Fatalf("unexpected direct result=%+v calls=%d", tr, localCalls.Load())
	}

	// Boundedness & fail-closed checks on LocalTranscriber.
	var legacyHits atomic.Int32
	legacySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		legacyHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"resume auth tests"}`))
	}))
	defer legacySrv.Close()

	oversizedLocal := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		FallbackToLegacy: true,
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			return TranscribeResult{Text: strings.Repeat("a", maxAdaResponseBytes+1)}, nil
		},
	})
	if _, err := oversizedLocal.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); err == nil || legacyHits.Load() != 0 {
		t.Fatalf("oversized local output must fail closed without fallback: err=%v hits=%d", err, legacyHits.Load())
	}

	nulLocal := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		FallbackToLegacy: true,
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			return TranscribeResult{Text: "hold\x00auth"}, nil
		},
	})
	if _, err := nulLocal.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); err == nil || legacyHits.Load() != 0 {
		t.Fatalf("NUL local output must fail closed without fallback: err=%v hits=%d", err, legacyHits.Load())
	}

	errBoom := errors.New("unexpected local error")
	noFallbackLocal := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		FallbackToLegacy: true,
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			return TranscribeResult{}, errBoom
		},
	})
	if _, err := noFallbackLocal.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); !errors.Is(err, errBoom) || legacyHits.Load() != 0 {
		t.Fatalf("arbitrary local error must not fall back: err=%v hits=%d", err, legacyHits.Load())
	}

	// Pre-canceled context fails closed before calling LocalTranscriber.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	var canceledCalls atomic.Int64
	cancelClient := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		FallbackToLegacy: true,
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			canceledCalls.Add(1)
			return TranscribeResult{}, ErrLocalTranscriberUnavailable
		},
	})
	if _, err := cancelClient.TranscribeAudio(canceledCtx, wav, "utterance.wav", "", ""); !errors.Is(err, context.Canceled) || canceledCalls.Load() != 0 || legacyHits.Load() != 0 {
		t.Fatalf("canceled ctx must not call localFn or fall back: err=%v calls=%d hits=%d", err, canceledCalls.Load(), legacyHits.Load())
	}

	// Cancellation during LocalTranscriber callback discards result (even {Text:"yes"}, nil)
	// and never falls back to legacy.
	for _, tc := range []struct {
		name string
		res  TranscribeResult
		err  error
	}{
		{"stale_text_nil_err", TranscribeResult{Text: "yes"}, nil},
		{"unavailable_err", TranscribeResult{}, ErrLocalTranscriberUnavailable},
	} {
		cbCtx, cbCancel := context.WithCancel(t.Context())
		cbClient := NewAdaClient(AdaConfig{
			AudioBaseURL:     legacySrv.URL + "/inference",
			FallbackToLegacy: true,
			LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
				cbCancel()
				return tc.res, tc.err
			},
		})
		res, err := cbClient.TranscribeAudio(cbCtx, wav, "utterance.wav", "", "")
		if !errors.Is(err, context.Canceled) || res.Text != "" || legacyHits.Load() != 0 {
			t.Fatalf("%s: in-callback cancel must discard result without fallback: res=%+v err=%v hits=%d", tc.name, res, err, legacyHits.Load())
		}
	}

	// Zero or whitespace-only LocalTranscriber success must fail closed with
	// turnwire.ErrEmptyTranscript and zero legacy calls.
	for _, tc := range []struct {
		name string
		text string
	}{
		{"zero_result", ""},
		{"whitespace_only", " \t\n "},
	} {
		emptyClient := NewAdaClient(AdaConfig{
			AudioBaseURL:     legacySrv.URL + "/inference",
			FallbackToLegacy: true,
			LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
				return TranscribeResult{Text: tc.text}, nil
			},
		})
		res, err := emptyClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "")
		if !errors.Is(err, turnwire.ErrEmptyTranscript) || res.Text != "" || legacyHits.Load() != 0 {
			t.Fatalf("%s: empty local success must fail with ErrEmptyTranscript and zero fallback: res=%+v err=%v hits=%d", tc.name, res, err, legacyHits.Load())
		}
	}

	// Oversized whitespace-only output must be rejected before trimming, with zero fallback.
	bigSpaceClient := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		FallbackToLegacy: true,
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			return TranscribeResult{Text: strings.Repeat(" ", maxAdaResponseBytes+1)}, nil
		},
	})
	if res, err := bigSpaceClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); err == nil || errors.Is(err, turnwire.ErrEmptyTranscript) || res.Text != "" || legacyHits.Load() != 0 {
		t.Fatalf("oversized whitespace local output must fail size check without fallback: res=%+v err=%v hits=%d", res, err, legacyHits.Load())
	}

	// ErrLocalTranscriberUnavailable falls back ONLY when FallbackToLegacy is true.
	unavailNoFB := NewAdaClient(AdaConfig{
		AudioBaseURL: legacySrv.URL + "/inference",
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			return TranscribeResult{}, ErrLocalTranscriberUnavailable
		},
	})
	if _, err := unavailNoFB.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); !errors.Is(err, ErrLocalTranscriberUnavailable) || legacyHits.Load() != 0 {
		t.Fatalf("unavailable without FallbackToLegacy must fail: err=%v hits=%d", err, legacyHits.Load())
	}
	unavailFB := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		FallbackToLegacy: true,
		LocalTranscriber: func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
			return TranscribeResult{}, ErrLocalTranscriberUnavailable
		},
	})
	fbLocalRes, err := unavailFB.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "")
	if err != nil || fbLocalRes.Text != "resume auth tests" || legacyHits.Load() != 1 {
		t.Fatalf("unavailable with FallbackToLegacy failed: res=%+v err=%v hits=%d", fbLocalRes, err, legacyHits.Load())
	}

	// 2. Checked loopback HTTP ada07/v1 transport with Bearer auth; ignores assistant delta/phrase.
	const convTok = "nectere-v03-conv-bearer-secret"
	srv := newMockAda07Server(t, convTok, "skip ui build", "pause the swarm")
	defer srv.Close()

	httpClient := NewAdaClient(AdaConfig{
		ConversationURL:   srv.URL,
		ConversationToken: convTok,
		HTTPClient:        srv.Client(),
	})
	tr2, err := httpClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "Tasks: ui_build")
	if err != nil {
		t.Fatalf("loopback HTTP TranscribeAudio: %v", err)
	}
	if tr2.Text != "skip ui build" {
		t.Fatalf("got %q, want %q (must ignore assistant reply)", tr2.Text, "skip ui build")
	}

	// 3. Fail-closed checks: non-loopback host, embedded creds, missing token, wrong token, oversized body.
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
		AudioBaseURL:      legacySrv.URL + "/inference",
		HTTPClient:        srv.Client(),
	})
	if _, err := unauth.TranscribeAudio(t.Context(), wav, "utterance.wav", "", ""); !errors.Is(err, ErrUnauthorizedTurn) || legacyHits.Load() != 1 {
		t.Fatalf("unauthorized transport must fail closed without fallback: err=%v hits=%d", err, legacyHits.Load())
	} else if strings.Contains(err.Error(), "wrong-token-canary") {
		t.Fatalf("error leaked bearer token: %v", err)
	}

	bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"type":"heard","final":true,"text":"` + strings.Repeat("x", maxAdaResponseBytes) + `"}`))
	}))
	defer bigSrv.Close()
	bigClient := NewAdaClient(AdaConfig{
		ConversationURL:   bigSrv.URL,
		ConversationToken: convTok,
		HTTPClient:        bigSrv.Client(),
		FallbackToLegacy:  true,
		AudioBaseURL:      legacySrv.URL + "/inference",
	})
	if _, err := bigClient.TranscribeAudio(t.Context(), wav, "u.wav", "", ""); err == nil || legacyHits.Load() != 1 {
		t.Fatalf("expected oversized response error without fallback: err=%v hits=%d", err, legacyHits.Load())
	}

	// 4. Fallback on HTTP 503 unavailable local ada-conversation + explicit rollback to legacy adapter.
	downSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer downSrv.Close()

	fbClient := NewAdaClient(AdaConfig{
		AudioBaseURL:      legacySrv.URL + "/inference",
		ConversationURL:   downSrv.URL,
		ConversationToken: convTok,
		FallbackToLegacy:  true,
		HTTPClient:        downSrv.Client(),
	})
	fbRes, err := fbClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "")
	if err != nil || fbRes.Text != "resume auth tests" || legacyHits.Load() != 2 {
		t.Fatalf("fallback to legacy failed: res=%+v err=%v hits=%d", fbRes, err, legacyHits.Load())
	}

	// Explicit runtime rollback pins legacy adapter even when LocalTranscriber is healthy.
	rbClient := NewAdaClient(AdaConfig{
		AudioBaseURL:     legacySrv.URL + "/inference",
		LocalTranscriber: localFn,
	})
	rbClient.UseLegacyAdapter()
	if rbClient.UsingAdaConversation() || rbClient.AdapterMode() != AdapterModeLegacy {
		t.Fatalf("UseLegacyAdapter did not roll back: mode=%q", rbClient.AdapterMode())
	}
	rbRes, err := rbClient.TranscribeAudio(t.Context(), wav, "utterance.wav", "", "")
	if err != nil || rbRes.Text != "resume auth tests" || legacyHits.Load() != 3 || localCalls.Load() != 1 {
		t.Fatalf("rolled-back legacy call failed: res=%+v err=%v hits=%d localCalls=%d", rbRes, err, legacyHits.Load(), localCalls.Load())
	}
}

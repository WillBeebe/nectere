package voicegraph

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnwire"
)

func TestB01_DaemonAdapterModeAutoMatrixAndRollback(t *testing.T) {
	localFn := func(_ context.Context, _ []byte, _, _ string) (TranscribeResult, error) {
		return TranscribeResult{Text: "hold auth tests"}, nil
	}

	cases := []struct {
		name     string
		envURL   string
		cfg      AdaConfig
		wantMode string
		wantConv bool
	}{
		{
			name:     "empty_config_and_env_is_legacy",
			cfg:      AdaConfig{},
			wantMode: AdapterModeLegacy,
			wantConv: false,
		},
		{
			name:     "env_url_alone_selects_ada_conversation_auto",
			envURL:   "http://127.0.0.1:18090",
			cfg:      AdaConfig{},
			wantMode: AdapterModeAdaConversation,
			wantConv: true,
		},
		{
			name: "explicit_auto_with_url_selects_ada_conversation",
			cfg: AdaConfig{
				AdapterMode:     AdapterModeAuto,
				ConversationURL: "http://127.0.0.1:18090",
			},
			wantMode: AdapterModeAdaConversation,
			wantConv: true,
		},
		{
			name: "explicit_auto_without_url_or_local_is_legacy",
			cfg: AdaConfig{
				AdapterMode: AdapterModeAuto,
			},
			wantMode: AdapterModeLegacy,
			wantConv: false,
		},
		{
			name: "explicit_legacy_overrides_url_and_local",
			cfg: AdaConfig{
				AdapterMode:      AdapterModeLegacy,
				ConversationURL:  "http://127.0.0.1:18090",
				LocalTranscriber: localFn,
			},
			wantMode: AdapterModeLegacy,
			wantConv: false,
		},
		{
			name: "local_transcriber_alone_selects_ada_conversation",
			cfg: AdaConfig{
				LocalTranscriber: localFn,
			},
			wantMode: AdapterModeAdaConversation,
			wantConv: true,
		},
		{
			name: "unknown_mode_falls_back_to_legacy",
			cfg: AdaConfig{
				AdapterMode:     "bogus-mode",
				ConversationURL: "http://127.0.0.1:18090",
			},
			wantMode: AdapterModeLegacy,
			wantConv: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NECTERE_VOICE_CONVERSATION_URL", tc.envURL)
			c := NewAdaClient(tc.cfg)
			if got := c.AdapterMode(); got != tc.wantMode {
				t.Fatalf("AdapterMode()=%q, want %q", got, tc.wantMode)
			}
			if got := c.UsingAdaConversation(); got != tc.wantConv {
				t.Fatalf("UsingAdaConversation()=%v, want %v", got, tc.wantConv)
			}
		})
	}

	// Runtime rollback switches cleanly to legacy.
	c := NewAdaClient(AdaConfig{LocalTranscriber: localFn})
	c.UseLegacyAdapter()
	if c.AdapterMode() != AdapterModeLegacy || c.UsingAdaConversation() {
		t.Fatalf("UseLegacyAdapter did not pin legacy mode")
	}
}

func TestB01_LoopbackValidationAndHeardExtraction(t *testing.T) {
	for _, okURL := range []string{
		"http://127.0.0.1:8090",
		"http://localhost:8090/",
		"https://[::1]:8443",
	} {
		if got, err := ValidateConversationBaseURL(okURL); err != nil || strings.HasSuffix(got, "/") {
			t.Fatalf("ValidateConversationBaseURL(%q) = (%q, %v), want clean ok", okURL, got, err)
		}
	}
	for _, badURL := range []string{
		"",
		"ftp://127.0.0.1:8090",
		"http://user:pass@127.0.0.1:8090",
		"http://example.invalid:8090",
	} {
		if _, err := ValidateConversationBaseURL(badURL); !errors.Is(err, ErrInvalidConversationTransport) {
			t.Fatalf("ValidateConversationBaseURL(%q) err=%v, want ErrInvalidConversationTransport", badURL, err)
		}
	}

	// Only a single final non-draft EventHeard yields command text.
	heard, err := turnwire.ExtractHeard([]turnwire.Event{
		{Type: turnwire.EventDelta, Final: true, Text: "cancel release"},
		{Type: turnwire.EventPhrase, Final: true, Text: "pause the swarm"},
		{Type: turnwire.EventHeard, Final: true, Text: "  hold auth tests  "},
	})
	if err != nil || heard != "hold auth tests" {
		t.Fatalf("turnwire.ExtractHeard = (%q, %v), want 'hold auth tests'", heard, err)
	}
	for _, tc := range []struct {
		name   string
		events []turnwire.Event
		want   error
	}{
		{"draft_heard", []turnwire.Event{{Type: turnwire.EventHeard, Final: true, IsDraft: true, Text: "hold"}}, turnwire.ErrNonFinalEvent},
		{"non_final_heard", []turnwire.Event{{Type: turnwire.EventHeard, Final: false, Text: "hold"}}, turnwire.ErrNonFinalEvent},
		{"duplicate_final", []turnwire.Event{
			{Type: turnwire.EventHeard, Final: true, Text: "hold"},
			{Type: turnwire.EventHeard, Final: true, Text: "resume"},
		}, turnwire.ErrDuplicateFinal},
		{"empty_stream", []turnwire.Event{{Type: turnwire.EventDelta, Final: true, Text: "cancel release"}}, turnwire.ErrEmptyTranscript},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := turnwire.ExtractHeard(tc.events); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}
	// EventError fails closed with constant protocol error without propagating arbitrary text.
	if _, err := turnwire.ExtractHeard([]turnwire.Event{
		{Type: turnwire.EventError, Code: "provider_secret_text"},
	}); !errors.Is(err, turnwire.ErrStreamError) || strings.Contains(err.Error(), "provider_secret_text") {
		t.Fatalf("expected constant ErrStreamError without arbitrary code leak, got %v", err)
	}
}

func TestB01_ConversationBridgeTraceAndRedirectRefusal(t *testing.T) {
	// Verify loopback HTTP transport refuses redirects so audio and bearer token never leave loopback.
	targetHits := atomic.Int32{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/ask", http.StatusFound)
	}))
	defer redir.Close()
	cli := NewAdaClient(AdaConfig{
		ConversationURL:   redir.URL,
		ConversationToken: "tok-loopback-synthetic",
		HTTPClient:        redir.Client(),
	})
	if _, err := cli.TranscribeAudio(t.Context(), []byte("RIFFmockwav"), "utterance.wav", "", ""); err == nil {
		t.Fatalf("expected redirect to fail closed")
	}
	if targetHits.Load() != 0 {
		t.Fatalf("redirect target received %d hits, want 0", targetHits.Load())
	}

	// Deterministic host-coordinator trace (original ConversationTurnBridge copy exported to stage/v03/for-v06/):
	// part(rev1) -> part(rev2) -> stale rejected -> end(rev3) -> replay rejected -> reset monotonic -> cancel seals turn.
	tasks := []string{"spec", "api_build", "auth_tests", "release"}
	vs, err := NewVoiceSession("swm-b01")
	if err != nil {
		t.Fatal(err)
	}
	var authCount atomic.Int32
	var applyCount atomic.Int32
	coord, err := NewHostTurnCoordinator(HostTurnCoordinatorConfig{
		SwarmID: "swm-b01",
		Session: vs,
		Authorizer: func(_ context.Context, req TurnAuthRequest) error {
			authCount.Add(1)
			if req.CallerID != "op-1" || req.SwarmID != "swm-b01" {
				return errors.New("denied")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	var appliedOps []string
	apply := func(f FrameResult) {
		applyCount.Add(1)
		for _, e := range f.Edits {
			appliedOps = append(appliedOps, e.Op+":"+e.Task)
		}
	}

	p1, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 1, Kind: ObservationPartial, Caption: "hold api build",
	}, Continuation{}, tasks, apply)
	if err != nil || p1.Committed || p1.Kind != "part" || p1.Continuation.StreamGeneration == "" || p1.Continuation.DraftID == "" {
		t.Fatalf("p1=%+v err=%v", p1, err)
	}
	p2, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 2, Kind: ObservationPartial, Caption: "hold auth tests",
	}, p1.Continuation, tasks, apply)
	if err != nil || p2.Committed || p2.Kind != "part" {
		t.Fatalf("p2=%+v err=%v", p2, err)
	}
	if p2.Continuation.StreamGeneration != p1.Continuation.StreamGeneration || p2.Continuation.DraftID == p1.Continuation.DraftID {
		t.Fatalf("continuation relationship mismatch: p1=%+v p2=%+v", p1.Continuation, p2.Continuation)
	}
	// Stale continuation from p1 fails before authorization and has zero effects.
	authBeforeStale := authCount.Load()
	if outStale, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 3, Kind: ObservationFinal, Caption: "hold auth tests",
	}, p1.Continuation, tasks, apply); !errors.Is(err, ErrVoiceStale) || !outStale.Stale || authCount.Load() != authBeforeStale || applyCount.Load() != 0 {
		t.Fatalf("stale end unexpected: out=%+v err=%v auth=%d apply=%d", outStale, err, authCount.Load(), applyCount.Load())
	}
	// Final with latest continuation commits exactly once.
	fin, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 3, Kind: ObservationFinal, Caption: "hold auth tests",
	}, p2.Continuation, tasks, apply)
	if err != nil || !fin.Committed || fin.Kind != "end" || applyCount.Load() != 1 {
		t.Fatalf("fin=%+v err=%v apply=%d", fin, err, applyCount.Load())
	}
	if coord.Continuation() != (Continuation{}) {
		t.Fatalf("expected continuation cleared after final, got %+v", coord.Continuation())
	}
	if len(appliedOps) != 1 || appliedOps[0] != "hold:auth_tests" {
		t.Fatalf("appliedOps=%v, want [hold:auth_tests]", appliedOps)
	}
	// Redelivery rejected without extra effect.
	dup, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 1, Revision: 3, Kind: ObservationFinal, Caption: "hold auth tests",
	}, Continuation{}, tasks, apply)
	if !errors.Is(err, ErrDuplicateTurnEffect) || !dup.Duplicate || applyCount.Load() != 1 {
		t.Fatalf("dup=%+v err=%v apply=%d", dup, err, applyCount.Load())
	}

	// Telemetry must redact raw transcripts.
	rawTel, err := json.Marshal(coord.Summary())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawTel), "auth tests") || strings.Contains(string(rawTel), "api build") {
		t.Fatalf("telemetry leaked transcript text: %s", rawTel)
	}

	// ResetTurn requires strictly higher epoch.
	if err := coord.ResetTurn(1, "turn-same-epoch"); !errors.Is(err, ErrStaleTurnEpoch) {
		t.Fatalf("ResetTurn(1) err=%v, want ErrStaleTurnEpoch", err)
	}
	if err := coord.ResetTurn(2, "turn-epoch-2"); err != nil {
		t.Fatalf("ResetTurn(2) err=%v", err)
	}
	if outCan, err := coord.CancelTurn(t.Context(), "abort"); err != nil || !outCan.Canceled {
		t.Fatalf("CancelTurn out=%+v err=%v", outCan, err)
	}
	if _, err := coord.Observe(t.Context(), "op-1", HostTurnObservation{
		Epoch: 2, Revision: 1, Kind: ObservationFinal, Caption: "hold release",
	}, Continuation{}, tasks, apply); !errors.Is(err, ErrTurnCanceled) || applyCount.Load() != 1 {
		t.Fatalf("post-cancel err=%v apply=%d", err, applyCount.Load())
	}
}

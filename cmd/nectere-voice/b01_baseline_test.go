package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
	"github.com/WillBeebe/nectere/v2/voicecli"
)

func TestB01_CLIAdapterDefaultsAndRollback(t *testing.T) {
	// Unlike daemon AdaClient (which defaults to "auto" when NECTERE_VOICE_CONVERSATION_URL
	// is set), stock CLI ResolveAdapterMode defaults to "legacy" even when ConversationURL
	// is set, and returns ErrDriverUnavailable when -adapter=ada-conversation has no driver.
	// Enhanced driver-specific arm/speculation/engine coverage lives in voice/driver/driver_test.go.
	cases := []struct {
		name     string
		cfg      voicecli.AdapterConfig
		wantMode string
		wantErr  error
		anyErr   bool
	}{
		{
			name:     "empty_defaults_legacy",
			cfg:      voicecli.AdapterConfig{},
			wantMode: voicecli.AdapterModeLegacy,
		},
		{
			name: "url_and_token_without_mode_stays_legacy",
			cfg: voicecli.AdapterConfig{
				ConversationURL:   "http://127.0.0.1:8090",
				ConversationToken: "tok-synthetic",
			},
			wantMode: voicecli.AdapterModeLegacy,
		},
		{
			name: "auto_string_is_rejected_by_cli",
			cfg: voicecli.AdapterConfig{
				Mode:            "auto",
				ConversationURL: "http://127.0.0.1:8090",
			},
			anyErr: true,
		},
		{
			name: "explicit_ada_conversation_unavailable_without_driver",
			cfg: voicecli.AdapterConfig{
				Mode:              voicecli.AdapterModeAdaConversation,
				ConversationURL:   "http://127.0.0.1:8090",
				ConversationToken: "tok-synthetic",
			},
			wantErr: voicecli.ErrDriverUnavailable,
		},
		{
			name: "rollback_overrides_mode_url_and_invalid_arm",
			cfg: voicecli.AdapterConfig{
				Mode:              voicecli.AdapterModeAdaConversation,
				Rollback:          true,
				ConversationURL:   "http://example.invalid:9999",
				ConversationToken: "",
				Arm:               "INVALID_ARM",
			},
			wantMode: voicecli.AdapterModeLegacy,
		},
		{
			name: "unknown_mode_rejected",
			cfg: voicecli.AdapterConfig{
				Mode: "unknown-adapter",
			},
			anyErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := voicecli.ResolveAdapterMode(tc.cfg, nil)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("ResolveAdapterMode() err=%v, want %v", err, tc.wantErr)
				}
				return
			}
			if (err != nil) != tc.anyErr {
				t.Fatalf("ResolveAdapterMode() err=%v, wantErr=%v", err, tc.anyErr)
			}
			if !tc.anyErr && got != tc.wantMode {
				t.Fatalf("ResolveAdapterMode()=%q, want %q", got, tc.wantMode)
			}
		})
	}
}

func TestB01_StdinDeterministicTrace(t *testing.T) {
	type frameRec struct {
		path       string
		kind       string
		transcript string
		gen        string
		draftID    string
		source     string
		useAdaLLM  bool
		auth       string
	}
	var mu sync.Mutex
	var got []frameRec
	var seq int
	draftSeq := 0
	const streamGen = "gen-stdin-1"
	openDraft := ""

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			voicecli.Draft
			Kind       string `json:"kind"`
			Transcript string `json:"transcript"`
			Source     string `json:"source"`
			UseAdaLLM  bool   `json:"use_ada_llm"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		seq++
		got = append(got, frameRec{
			path:       r.URL.Path,
			kind:       body.Kind,
			transcript: body.Transcript,
			gen:        body.StreamGeneration,
			draftID:    body.DraftID,
			source:     body.Source,
			useAdaLLM:  body.UseAdaLLM,
			auth:       r.Header.Get("Authorization"),
		})
		out := voicecli.VoiceResponse{SwarmID: "swm-b01", Transcript: body.Transcript}
		out.Frame.Kind = body.Kind
		out.Frame.Seq = seq
		switch body.Kind {
		case "part":
			draftSeq++
			openDraft = "d-" + string(rune('0'+draftSeq))
			out.Frame.StreamGeneration = streamGen
			out.Frame.DraftID = openDraft
		case "end", "cancel", "say":
			out.Applied = body.Kind != "cancel"
			openDraft = ""
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()

	input := strings.Join([]string{
		"",
		"part: hold build",
		"part: hold auth tests",
		"hold auth tests",
		"part: skip docs",
		"cancel",
		"resume build",
		"",
	}, "\n") + "\n"

	var stdout, stderr bytes.Buffer
	voicecli.RunStdin(t.Context(), srv.Client(), srv.URL, "swm-b01", "tok-op-synthetic", "key-ada-synthetic", strings.NewReader(input), &stdout, &stderr)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 6 {
		t.Fatalf("got %d requests, want 6: %+v", len(got), got)
	}
	wantOrder := []struct {
		kind       string
		transcript string
		source     string
	}{
		{"part", "hold build", "path_a_daemon"},
		{"part", "hold auth tests", "path_a_daemon"},
		{"end", "hold auth tests", "path_a_daemon"},
		{"part", "skip docs", "path_a_daemon"},
		{"cancel", "cancel", "path_a_daemon"},
		{"say", "resume build", "path_a_daemon"},
	}
	for i, w := range wantOrder {
		if got[i].path != "/api/swarms/swm-b01/voice-frame" || got[i].kind != w.kind || got[i].transcript != w.transcript ||
			got[i].source != w.source || !got[i].useAdaLLM || got[i].auth != "Bearer tok-op-synthetic" {
			t.Fatalf("step %d mismatch: got=%+v want=%+v", i, got[i], w)
		}
	}
	// Relationship assertions (never hardcode random IDs).
	if got[0].gen != "" || got[0].draftID != "" {
		t.Fatalf("opening part must omit continuation, got %+v", got[0])
	}
	if got[1].gen == "" || got[1].draftID == "" {
		t.Fatalf("revised part must echo first continuation, got %+v", got[1])
	}
	if got[2].gen != got[1].gen || got[2].draftID == "" || got[2].draftID == got[1].draftID {
		t.Fatalf("end must preserve generation and advance draft_id: rev1=%+v rev2=%+v", got[1], got[2])
	}
	if got[3].gen != "" || got[3].draftID != "" {
		t.Fatalf("new part after end must omit prior continuation, got %+v", got[3])
	}
	if got[4].gen == "" || got[4].draftID == "" {
		t.Fatalf("cancel must echo open draft continuation, got %+v", got[4])
	}
	if got[4].gen != got[1].gen || got[4].draftID == got[1].draftID || got[4].draftID == got[2].draftID {
		t.Fatalf("cancel must carry same generation and fresh draft_id: rev1=%+v rev2=%+v cancel=%+v", got[1], got[2], got[4])
	}
	if got[5].gen != "" || got[5].draftID != "" {
		t.Fatalf("standalone say after cancel must omit continuation, got %+v", got[5])
	}
}

func TestB01_WAVLegacyPathNoACContact(t *testing.T) {
	// Preserves the neutral legacy WAV baseline after V07 removes ada-conversation
	// from the root module. AC 503 fallback, 401 fail-closed, duplicate-turn, and
	// enhanced engine branches live in voice/driver/driver_test.go.
	wavPath := filepath.Join(t.TempDir(), "utt.wav")
	if err := os.WriteFile(wavPath, minimalTestWAV(3840), 0o600); err != nil {
		t.Fatal(err)
	}

	var audioHits, frameHits, convHits atomic.Int32
	nectereSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/swarms/swm-wav/voice-audio":
			audioHits.Add(1)
			if r.FormValue("kind") != "say" || r.FormValue("source") != "path_a_daemon" {
				t.Errorf("unexpected voice-audio form fields: kind=%q source=%q", r.FormValue("kind"), r.FormValue("source"))
			}
			_, _ = w.Write([]byte(`{"swarm_id":"swm-wav","applied":true,"transcript":"hold auth tests","frame":{"kind":"say","seq":1}}`))
		case "/api/swarms/swm-wav/voice-frame":
			frameHits.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer nectereSrv.Close()

	convSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		convHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer convSrv.Close()

	// Even when NECTERE_VOICE_CONVERSATION_URL is set, stock CLI defaults to legacy WAV
	// and must never contact the conversation endpoint.
	t.Setenv("NECTERE_VOICE_CONVERSATION_URL", convSrv.URL)
	t.Setenv("NECTERE_VOICE_CONVERSATION_TOKEN", "conv-tok-synthetic")

	var out, errOut bytes.Buffer
	code := voicecli.Run(t.Context(), []string{
		"-nectere", nectereSrv.URL, "-swarm", "swm-wav", "-token", "op-tok",
		"-wav", wavPath,
	}, nil, &out, &errOut, nil)
	if code != voicecli.ExitOK {
		t.Fatalf("legacy WAV Run code=%d stderr=%q", code, errOut.String())
	}
	if audioHits.Load() != 1 || convHits.Load() != 0 || frameHits.Load() != 0 {
		t.Fatalf("legacy WAV counts: audio=%d conv=%d frame=%d, want 1/0/0", audioHits.Load(), convHits.Load(), frameHits.Load())
	}

	// Explicit rollback also takes legacy WAV with zero conversation-endpoint hits.
	code = voicecli.Run(t.Context(), []string{
		"-nectere", nectereSrv.URL, "-swarm", "swm-wav", "-token", "op-tok",
		"-wav", wavPath, "-adapter=ada-conversation", "-adapter-rollback",
	}, nil, &out, &errOut, nil)
	if code != voicecli.ExitOK || audioHits.Load() != 2 || convHits.Load() != 0 {
		t.Fatalf("rollback WAV: code=%d audio=%d conv=%d stderr=%q", code, audioHits.Load(), convHits.Load(), errOut.String())
	}
}

func TestB01_TimingRedirectRefusedAndAppliedVsCheckpoint(t *testing.T) {
	// Verify runTimingFile refuses redirects rather than forwarding token/media.
	redirectTargetHits := atomic.Int32{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectTargetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/api/swarms/s/voice-timing", http.StatusTemporaryRedirect)
	}))
	defer redir.Close()

	tmp, err := os.CreateTemp(t.TempDir(), "timing-*.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = tmp.WriteString("{\"kind\":\"caption\",\"revision\":1,\"text\":\"together\"}\n{\"kind\":\"finish\"}\n")
	_ = tmp.Close()

	if err := runTimingFile(t.Context(), redir.Client(), redir.URL, "swm-redir", "tok-op", "review", tmp.Name()); err == nil {
		t.Fatalf("expected redirect to fail closed")
	}
	if redirectTargetHits.Load() != 0 {
		t.Fatalf("redirect target received %d requests, want 0", redirectTargetHits.Load())
	}

	// Verify exact step order, redacted reply stream, and applied vs checkpoint separation.
	for _, tc := range []struct {
		name          string
		checkpointOK  bool
		wantErrSubstr string
	}{
		{name: "applied_and_checkpoint_ok", checkpointOK: true},
		{name: "applied_true_checkpoint_false", checkpointOK: false, wantErrSubstr: "hold committed, checkpoint failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var kinds []string
			mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var step timingapi.Step
				_ = json.NewDecoder(r.Body).Decode(&step)
				kinds = append(kinds, step.Kind)
				var out timingapi.Reply
				switch step.Kind {
				case "open":
					out.Status, out.Continuation = "open", "c1"
				case "caption":
					out.Status, out.Verdict, out.Receipt, out.Continuation = "preview", "yes", 7, "c2"
				case "finish":
					out.Status, out.Verdict, out.Receipt, out.Applied, out.Checkpoint = "final", "yes", 11, true, tc.checkpointOK
				}
				_ = json.NewEncoder(w).Encode(out)
			}))
			defer mock.Close()

			var buf bytes.Buffer
			tcClient := timingClient{http: mock.Client(), path: mock.URL + "/api/swarms/swm-t/voice-timing", token: "tok-op"}
			err := tcClient.run(t.Context(), "review", strings.NewReader("{\"kind\":\"caption\",\"revision\":1,\"text\":\"together\"}\n{\"kind\":\"finish\"}\n"), &buf)
			if tc.wantErrSubstr == "" {
				if err != nil {
					t.Fatalf("timingClient.run: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("timingClient.run err=%v, want substring %q", err, tc.wantErrSubstr)
			}
			if !reflect.DeepEqual(kinds, []string{"open", "caption", "finish"}) {
				t.Fatalf("step order=%v, want [open caption finish]", kinds)
			}
			if strings.Contains(buf.String(), `"c1"`) || strings.Contains(buf.String(), `"c2"`) || strings.Contains(buf.String(), "tok-op") {
				t.Fatalf("reply stream leaked continuation or token: %s", buf.String())
			}
			var preview, final timingapi.Reply
			dec := json.NewDecoder(&buf)
			if err := dec.Decode(&preview); err != nil {
				t.Fatalf("decode preview reply: %v", err)
			}
			if err := dec.Decode(&final); err != nil {
				t.Fatalf("decode final reply: %v", err)
			}
			var extra timingapi.Reply
			if err := dec.Decode(&extra); err != io.EOF {
				t.Fatalf("expected exactly 2 reply lines, extra decode err=%v", err)
			}
			if preview.Status != "preview" || preview.Verdict != "yes" || preview.Receipt != 7 || preview.Applied || preview.Checkpoint || preview.Continuation != "" {
				t.Fatalf("unexpected preview reply: %+v", preview)
			}
			if final.Status != "final" || final.Verdict != "yes" || final.Receipt != 11 || !final.Applied || final.Checkpoint != tc.checkpointOK || final.Continuation != "" {
				t.Fatalf("unexpected final reply: %+v (want applied=true checkpoint=%v)", final, tc.checkpointOK)
			}
		})
	}
}

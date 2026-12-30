package turnwire

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type errRoundTripper struct{ err error }

func (e errRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

func TestValidateBaseURL(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"http://127.0.0.1:8090", "http://127.0.0.1:8090"},
		{"http://127.0.0.2:8090/", "http://127.0.0.2:8090"},
		{"http://localhost:8090/", "http://localhost:8090"},
		{"https://[::1]:8443", "https://[::1]:8443"},
	} {
		got, err := ValidateBaseURL(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("ValidateBaseURL(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
	const urlSecret = "super-secret-url-cred"
	for _, bad := range []string{
		"",
		"   ",
		"://" + urlSecret + ":bad",
		"ftp://127.0.0.1:8090",
		"http://user:" + urlSecret + "@127.0.0.1:8090",
		"http://user@localhost:8090",
		"http://" + urlSecret + ".invalid:8090",
		"http://192.168.1.1:8090",
	} {
		_, err := ValidateBaseURL(bad)
		if !errors.Is(err, ErrInvalidTransport) {
			t.Fatalf("ValidateBaseURL(%q) err=%v, want ErrInvalidTransport", bad, err)
		}
		if strings.Contains(err.Error(), urlSecret) {
			t.Fatalf("ValidateBaseURL leaked raw secret in error: %v", err)
		}
	}
}

func TestParseNDJSONAndExtractHeard(t *testing.T) {
	raw := []byte(`{"seq":1,"type":"delta","text":"cancel release"}` + "\n\n" +
		`{"seq":2,"type":"phrase","text":"pause swarm"}` + "\n" +
		`{"seq":3,"type":"heard","text":"  hold auth tests  "}` + "\n" +
		`{"seq":4,"type":"end"}` + "\n")
	events, err := ParseNDJSON(raw)
	if err != nil {
		t.Fatalf("ParseNDJSON: %v", err)
	}
	if len(events) != 4 || !events[2].Final || events[2].IsDraft {
		t.Fatalf("unexpected events: %+v", events)
	}
	got, err := ExtractHeard(events)
	if err != nil || got != "hold auth tests" {
		t.Fatalf("ExtractHeard = (%q, %v), want ('hold auth tests', nil)", got, err)
	}

	// Malformed lines must fail closed with ErrMalformedStream.
	for _, tc := range []struct {
		name string
		body string
	}{
		{"invalid_json", "{not-json}\n"},
		{"null_line_alone", "null\n"},
		{"null_line_beside_heard", "null\n{\"type\":\"heard\",\"text\":\"hold\"}\n"},
		{"array_line", "[]\n"},
		{"primitive_line", "\"heard\"\n"},
		{"missing_type", "{\"text\":\"hold\"}\n"},
		{"null_type", "{\"type\":null,\"text\":\"hold\"}\n"},
		{"null_final", "{\"type\":\"heard\",\"text\":\"hold\",\"final\":null}\n"},
		{"null_is_draft", "{\"type\":\"heard\",\"text\":\"hold\",\"is_draft\":null}\n"},
		{"null_text", "{\"type\":\"heard\",\"text\":null}\n"},
		{"null_code", "{\"type\":\"error\",\"code\":null}\n"},
		{"duplicate_final_field", "{\"type\":\"heard\",\"text\":\"hold\",\"final\":false,\"final\":true}\n"},
		{"case_colliding_final", "{\"type\":\"heard\",\"text\":\"hold\",\"FINAL\":false,\"final\":true}\n"},
		{"duplicate_type_field", "{\"type\":\"error\",\"type\":\"heard\",\"text\":\"hold\"}\n"},
		{"wrong_type_final", "{\"type\":\"heard\",\"text\":\"hold\",\"final\":\"true\"}\n"},
		{"wrong_type_is_draft", "{\"type\":\"heard\",\"text\":\"hold\",\"is_draft\":1}\n"},
		{"trailing_tokens", "{\"type\":\"heard\",\"text\":\"hold\"} {\"type\":\"end\"}\n"},
		{"invalid_utf8_in_heard", "{\"type\":\"heard\",\"text\":\"\xff\xfe\"}\n"},
		{"invalid_utf8_in_extra_field", "{\"type\":\"heard\",\"text\":\"hold\",\"x\":\"\x80\"}\n"},
	} {
		t.Run("malformed_"+tc.name, func(t *testing.T) {
			if _, err := ParseNDJSON([]byte(tc.body)); !errors.Is(err, ErrMalformedStream) {
				t.Fatalf("ParseNDJSON(%s) err=%v, want ErrMalformedStream", tc.name, err)
			}
		})
	}

	for _, tc := range []struct {
		name string
		body string
		want error
		sub  string
	}{
		{"explicit_nonfinal", `{"type":"heard","text":"hold","final":false}`, ErrNonFinalEvent, ""},
		{"explicit_draft", `{"type":"heard","text":"hold","is_draft":true}`, ErrNonFinalEvent, ""},
		{"duplicate_final", "{\"type\":\"heard\",\"text\":\"hold\"}\n{\"type\":\"heard\",\"text\":\"resume\"}", ErrDuplicateFinal, ""},
		{"empty_text", `{"type":"heard","text":"   "}`, ErrEmptyTranscript, ""},
		{"assistant_only", `{"type":"delta","text":"cancel release"}`, ErrEmptyTranscript, ""},
		{"empty_body", "", ErrEmptyTranscript, ""},
		{"error_known_code", `{"type":"error","code":"asr_error"}`, ErrStreamError, "asr_error"},
		{"error_unknown_code", `{"type":"error","code":"arbitrary_secret_xyz"}`, ErrStreamError, "turn_error"},
		{"error_default", `{"type":"error"}`, ErrStreamError, "turn_error"},
		{"error_code_symbols", `{"type":"error","code":"!!!\r\n   "}`, ErrStreamError, "turn_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evs, err := ParseNDJSON([]byte(tc.body))
			if err != nil {
				t.Fatalf("ParseNDJSON: %v", err)
			}
			_, err = ExtractHeard(evs)
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
			if tc.sub != "" && (err == nil || !strings.Contains(err.Error(), tc.sub)) {
				t.Fatalf("err=%v, want substring %q", err, tc.sub)
			}
		})
	}

	// Invalid UTF-8 or NUL rune in direct Event.Text fails closed with ErrMalformedStream.
	for _, badText := range []string{"\xff\xfe", "hold\x00auth"} {
		if got, err := ExtractHeard([]Event{{Type: EventHeard, Final: true, Text: badText}}); !errors.Is(err, ErrMalformedStream) || got != "" {
			t.Fatalf("ExtractHeard(%q) = (%q, %v), want ('', ErrMalformedStream)", badText, got, err)
		}
	}

	// Unknown/long remote error code never reflects arbitrary provider text or prefix.
	longCode := "tokpfx_" + strings.Repeat("a", 120) + "\r\nSECRET:123"
	_, err = ExtractHeard([]Event{{Type: EventError, Code: longCode}})
	if !errors.Is(err, ErrStreamError) || strings.Contains(err.Error(), "tokpfx_") || strings.Contains(err.Error(), "aaaa") || strings.Contains(err.Error(), "\n") || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("error code leaked arbitrary provider text: %q", err)
	}
}

func TestAskRequestWireFormatAndSuccess(t *testing.T) {
	const tok = "secret-bearer-token-123"
	wav := []byte("RIFFfakewav")
	var gotAuth, gotCT, gotPath string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotCT = r.Header.Get("Content-Type")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte(`{"seq":1,"type":"heard","text":"skip ui build"}` + "\n" +
			`{"seq":2,"type":"delta","text":"cancel release"}` + "\n" +
			`{"seq":3,"type":"end"}` + "\n"))
	}))
	defer srv.Close()

	res, fb, err := Ask(t.Context(), AskRequest{
		HTTPClient:  srv.Client(),
		BaseURL:     srv.URL + "/",
		BearerToken: tok,
		WAV:         wav,
		Hint:        "Tasks: ui_build",
	})
	if err != nil || fb {
		t.Fatalf("Ask = (%+v, fb=%v, err=%v)", res, fb, err)
	}
	if res.Text != "skip ui build" || res.Model != "ada-conversation/"+DefaultModel {
		t.Fatalf("unexpected result: %+v", res)
	}
	if gotPath != "/ask" || gotAuth != "Bearer "+tok || gotCT != "application/json" {
		t.Fatalf("headers mismatch: path=%q auth=%q ct=%q", gotPath, gotAuth, gotCT)
	}
	if gotBody["version"] != ProtocolVersion || gotBody["arm"] != DefaultArm || gotBody["source"] != DefaultSource || gotBody["model"] != DefaultModel || gotBody["hint"] != "Tasks: ui_build" {
		t.Fatalf("wire body mismatch: %+v", gotBody)
	}
	if gotBody["wav"] != base64.StdEncoding.EncodeToString(wav) {
		t.Fatalf("wav encoding mismatch")
	}
	if s, _ := gotBody["session"].(string); len(s) != 36 {
		t.Fatalf("expected UUID session, got %q", s)
	}
	if id, _ := gotBody["id"].(string); len(id) != 36 {
		t.Fatalf("expected UUID id, got %q", id)
	}
}

func TestAskSecurityFallbackAndLimits(t *testing.T) {
	const tok = "canary-tok-xyz"
	wav := []byte("RIFF")

	// Missing token / invalid URL.
	if _, fb, err := Ask(t.Context(), AskRequest{BaseURL: "http://example.com:8090", BearerToken: tok, WAV: wav, FallbackOK: true}); !errors.Is(err, ErrInvalidTransport) || fb {
		t.Fatalf("non-loopback: fb=%v err=%v", fb, err)
	}
	if _, fb, err := Ask(t.Context(), AskRequest{BaseURL: "http://127.0.0.1:8090", BearerToken: "  ", WAV: wav, FallbackOK: true}); !errors.Is(err, ErrInvalidTransport) || fb {
		t.Fatalf("empty token: fb=%v err=%v", fb, err)
	}

	// Redirect refused.
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
	}))
	defer target.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/ask", http.StatusFound)
	}))
	defer redir.Close()
	if _, fb, err := Ask(t.Context(), AskRequest{HTTPClient: redir.Client(), BaseURL: redir.URL, BearerToken: tok, WAV: wav, FallbackOK: true}); err == nil || fb || targetHits.Load() != 0 {
		t.Fatalf("redirect: fb=%v hits=%d err=%v", fb, targetHits.Load(), err)
	}

	// Status codes & fallback matrix.
	for _, tc := range []struct {
		code       int
		fallbackOK bool
		wantFB     bool
		wantErr    error
	}{
		{http.StatusUnauthorized, true, false, ErrUnauthorized},
		{http.StatusForbidden, true, false, ErrUnauthorized},
		{http.StatusServiceUnavailable, true, true, nil},
		{http.StatusServiceUnavailable, false, false, nil},
		{http.StatusBadGateway, true, true, nil},
		{http.StatusConflict, true, false, nil},
		{http.StatusInternalServerError, true, false, nil},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.code)
		}))
		_, fb, err := Ask(t.Context(), AskRequest{HTTPClient: srv.Client(), BaseURL: srv.URL, BearerToken: tok, WAV: wav, FallbackOK: tc.fallbackOK})
		srv.Close()
		if err == nil || fb != tc.wantFB || (tc.wantErr != nil && !errors.Is(err, tc.wantErr)) {
			t.Fatalf("status %d (fbOK=%v): fb=%v err=%v", tc.code, tc.fallbackOK, fb, err)
		}
	}

	// Oversized response body rejected fail-closed with no fallback.
	bigSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"type":"heard","text":"` + strings.Repeat("a", 200) + `"}`))
	}))
	defer bigSrv.Close()
	if _, fb, err := Ask(t.Context(), AskRequest{HTTPClient: bigSrv.Client(), BaseURL: bigSrv.URL, BearerToken: tok, WAV: wav, FallbackOK: true, MaxResponseBytes: 64}); !errors.Is(err, ErrResponseTooLarge) || fb {
		t.Fatalf("oversized: fb=%v err=%v", fb, err)
	}

	// Raw invalid UTF-8 response body fails closed with ErrMalformedStream, no transcript, no fallback.
	badUTF8Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write([]byte("{\"type\":\"heard\",\"text\":\"\xff\xfe\"}\n"))
	}))
	defer badUTF8Srv.Close()
	if res, fb, err := Ask(t.Context(), AskRequest{HTTPClient: badUTF8Srv.Client(), BaseURL: badUTF8Srv.URL, BearerToken: tok, WAV: wav, FallbackOK: true}); !errors.Is(err, ErrMalformedStream) || fb || res.Text != "" {
		t.Fatalf("invalid utf8: res=%+v fb=%v err=%v, want ErrMalformedStream/empty text/no fallback", res, fb, err)
	}

	// Malformed NDJSON response does not echo raw payload snippet.
	const payloadCanary = "secret-raw-payload-snippet"
	badJSONSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"type":"heard","text":"` + payloadCanary))
	}))
	defer badJSONSrv.Close()
	if _, fb, err := Ask(t.Context(), AskRequest{HTTPClient: badJSONSrv.Client(), BaseURL: badJSONSrv.URL, BearerToken: tok, WAV: wav, FallbackOK: true}); !errors.Is(err, ErrMalformedStream) || fb || strings.Contains(err.Error(), payloadCanary) {
		t.Fatalf("malformed json: fb=%v err=%v", fb, err)
	}

	// Stream error code echoing a short or long synthetic bearer (even alongside a heard line)
	// must never leak the token or its prefix, must return no transcript, and must not fall back.
	for _, tc := range []struct {
		name   string
		bearer string
		prefix string
		code   string
	}{
		{"short_ascii_bearer", "tok9x7k", "tok9x7k", "tok9x7k"},
		{"long_ascii_bearer", "toklong_" + strings.Repeat("Q", 96), "toklong_QQQQ", "toklong_" + strings.Repeat("Q", 96)},
		{"long_bearer_prefix_only", "tokpref_" + strings.Repeat("R", 96), "tokpref_RRRR", "tokpref_RRRR_extra"},
		{"known_code_colliding_bearer", "asr_error", "asr_error", "asr_error"},
		{"default_code_colliding_bearer", "turn_error", "turn_error", "unknown_code"},
	} {
		t.Run("code_echo_"+tc.name, func(t *testing.T) {
			echoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write([]byte(`{"type":"heard","text":"hold auth tests"}` + "\n"))
				_ = json.NewEncoder(w).Encode(map[string]string{
					"type":  "error",
					"code":  tc.code,
					"error": "leaked " + tc.bearer,
				})
			}))
			defer echoSrv.Close()
			res, fb, err := Ask(t.Context(), AskRequest{
				HTTPClient:  echoSrv.Client(),
				BaseURL:     echoSrv.URL,
				BearerToken: tc.bearer,
				WAV:         wav,
				FallbackOK:  true,
			})
			if !errors.Is(err, ErrStreamError) || fb || res.Text != "" {
				t.Fatalf("code_echo_%s: res=%+v fb=%v err=%v, want ErrStreamError/empty text/no fallback", tc.name, res, fb, err)
			}
			if strings.Contains(err.Error(), tc.bearer) || strings.Contains(err.Error(), tc.prefix) {
				t.Fatalf("code_echo_%s leaked bearer/prefix %q in error %q", tc.name, tc.prefix, err.Error())
			}
			if strings.Contains(err.Error(), "hold auth tests") {
				t.Fatalf("code_echo_%s leaked transcript in error %q", tc.name, err.Error())
			}
		})
	}

	// Late client timeout after request delivery MUST NOT fall back even when parent ctx is live.
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		_, _ = w.Write([]byte(`{"type":"heard","text":"late"}` + "\n"))
	}))
	defer slowSrv.Close()
	timeoutClient := slowSrv.Client()
	timeoutClient.Timeout = 40 * time.Millisecond
	if _, fb, err := Ask(t.Context(), AskRequest{HTTPClient: timeoutClient, BaseURL: slowSrv.URL, BearerToken: tok, WAV: wav, FallbackOK: true}); err == nil || fb {
		t.Fatalf("late timeout must not fallback: fb=%v err=%v", fb, err)
	}

	// Generic non-dial RoundTripper error (e.g. malformed redirect / TLS) MUST NOT fall back.
	genericClient := &http.Client{Transport: errRoundTripper{err: errors.New("malformed redirect with " + tok)}}
	if _, fb, err := Ask(t.Context(), AskRequest{HTTPClient: genericClient, BaseURL: "http://127.0.0.1:8090", BearerToken: tok, WAV: wav, FallbackOK: true}); err == nil || fb || strings.Contains(err.Error(), tok) {
		t.Fatalf("non-dial transport err: fb=%v err=%v", fb, err)
	}

	// Proven pre-send dial unavailability allows fallback when ctx is live, and scrubs bearer token.
	dialClient := &http.Client{Transport: errRoundTripper{err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("refused " + tok)}}}
	if _, fb, err := Ask(t.Context(), AskRequest{HTTPClient: dialClient, BaseURL: "http://127.0.0.1:8090", BearerToken: tok, WAV: wav, FallbackOK: true}); err == nil || !fb || strings.Contains(err.Error(), tok) {
		t.Fatalf("dial err: fb=%v err=%v", fb, err)
	}
	cctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, fb, err := Ask(cctx, AskRequest{HTTPClient: dialClient, BaseURL: "http://127.0.0.1:8090", BearerToken: tok, WAV: wav, FallbackOK: true}); err == nil || fb || strings.Contains(err.Error(), tok) {
		t.Fatalf("canceled dial err: fb=%v err=%v", fb, err)
	}
}

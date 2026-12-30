package voicecli_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/voicecli"
)

func TestValidateConversationURLAndAskLoopback(t *testing.T) {
	if got, err := voicecli.ValidateConversationURL("  http://127.0.0.1:8090/  "); err != nil || got != "http://127.0.0.1:8090" {
		t.Fatalf("ValidateConversationURL valid = (%q, %v)", got, err)
	}
	for _, bad := range []string{
		"",
		"ftp://127.0.0.1:8090",
		"http://example.invalid:8090",
		"http://user:secret-pass@127.0.0.1:8090",
	} {
		_, err := voicecli.ValidateConversationURL(bad)
		if !errors.Is(err, voicecli.ErrInvalidTransport) {
			t.Fatalf("ValidateConversationURL(%q) err=%v, want ErrInvalidTransport", bad, err)
		}
		if strings.Contains(err.Error(), "secret-pass") || strings.Contains(err.Error(), "example.invalid") {
			t.Fatalf("ValidateConversationURL leaked input: %v", err)
		}
	}

	var nilCtx context.Context
	if _, _, fb, err := voicecli.AskLoopback(nilCtx, nil, "http://127.0.0.1:8090", "tok", "", "", []byte("RIFF"), true); !errors.Is(err, voicecli.ErrInvalidTransport) || fb {
		t.Fatalf("nil ctx = (fb=%v, err=%v), want ErrInvalidTransport", fb, err)
	}

	// Redirect refusal without leaking bearer token.
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
	}))
	defer target.Close()
	redir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/ask", http.StatusTemporaryRedirect)
	}))
	defer redir.Close()

	if _, _, fb, err := voicecli.AskLoopback(t.Context(), redir.Client(), redir.URL, "redir-secret-tok", "", "", []byte("RIFF"), true); err == nil || fb || targetHits.Load() != 0 {
		t.Fatalf("redirect = (fb=%v, hits=%d, err=%v)", fb, targetHits.Load(), err)
	}

	// Error sentinel mapping & short/long colliding bearer redaction.
	for _, tc := range []struct {
		name   string
		status int
		body   []byte
		token  string
		want   error
		wantFB bool
	}{
		{"unauthorized", http.StatusUnauthorized, nil, "bad-bearer-1", voicecli.ErrUnauthorized, false},
		{"unavailable_503", http.StatusServiceUnavailable, nil, "tok-503", nil, true},
		{"non_final", http.StatusOK, []byte(`{"type":"heard","text":"hold","final":false}` + "\n"), "tok", voicecli.ErrNonFinalEvent, false},
		{"duplicate_final", http.StatusOK, []byte(`{"type":"heard","text":"a"}` + "\n" + `{"type":"heard","text":"b"}` + "\n"), "tok", voicecli.ErrDuplicateFinal, false},
		{"empty_heard", http.StatusOK, []byte(`{"type":"heard","text":"   "}` + "\n"), "tok", voicecli.ErrEmptyTranscript, false},
		{"invalid_utf8", http.StatusOK, append([]byte(`{"type":"heard","text":"`), append([]byte{0xff, 0xfe}, []byte(`"}`+"\n")...)...), "tok", voicecli.ErrMalformedStream, false},
		{"oversized", http.StatusOK, []byte(`{"type":"heard","text":"` + strings.Repeat("x", (256<<10)+16) + `"}` + "\n"), "tok", voicecli.ErrResponseTooLarge, false},
		{"stream_error_short_tok", http.StatusOK, []byte(`{"type":"error","code":"tk99"}` + "\n"), "tk99", voicecli.ErrStreamError, false},
		{"stream_error_known_colliding_tok", http.StatusOK, []byte(`{"type":"error","code":"asr_error"}` + "\n"), "asr_error", voicecli.ErrStreamError, false},
		{"stream_error_long_tok", http.StatusOK, []byte(`{"type":"error","code":"secret-long-bearer-canary-987654321"}` + "\n"), "secret-long-bearer-canary-987654321", voicecli.ErrStreamError, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				if len(tc.body) > 0 {
					_, _ = w.Write(tc.body)
				}
			}))
			defer srv.Close()
			text, _, fb, err := voicecli.AskLoopback(t.Context(), srv.Client(), srv.URL, tc.token, "", "", []byte("RIFF"), true)
			if err == nil || text != "" || fb != tc.wantFB {
				t.Fatalf("got (text=%q, fb=%v, err=%v), want err and fb=%v", text, fb, err, tc.wantFB)
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
			if strings.Contains(err.Error(), tc.token) {
				t.Fatalf("error leaked bearer token %q: %v", tc.token, err)
			}
			if len(tc.token) >= 8 && strings.Contains(err.Error(), tc.token[:8]) {
				t.Fatalf("error leaked bearer token prefix: %v", err)
			}
		})
	}
}

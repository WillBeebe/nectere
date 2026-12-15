package comlinkbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

func TestHandsetError_ClassificationAndConstants(t *testing.T) {
	tests := []struct {
		name         string
		code         string
		wantValue    string
		wantPerm     bool
		wantTrans    bool
		wantConflict bool
	}{
		{name: "unreachable", code: HandsetErrUnreachable, wantValue: "unreachable", wantTrans: true},
		{name: "timeout", code: HandsetErrTimeout, wantValue: "timeout", wantTrans: true},
		{name: "rate_limited", code: HandsetErrRateLimited, wantValue: "rate_limited", wantTrans: true},
		{name: "unavailable", code: HandsetErrUnavailable, wantValue: "unavailable", wantTrans: true},
		{name: "unauthorized", code: HandsetErrUnauthorized, wantValue: "unauthorized", wantPerm: true},
		{name: "forbidden", code: HandsetErrForbidden, wantValue: "forbidden", wantPerm: true},
		{name: "revoked", code: HandsetErrRevoked, wantValue: "revoked", wantPerm: true},
		{name: "live_handset_conflict", code: HandsetErrLiveHandsetConflict, wantValue: "live_handset_conflict", wantConflict: true},
		{name: "invalid_config", code: HandsetErrInvalidConfig, wantValue: "invalid_config", wantPerm: true},
		{name: "invalid_request", code: HandsetErrInvalidRequest, wantValue: "invalid_request", wantPerm: true},
		{name: "unknown", code: "something_else", wantValue: "something_else"},
		{name: "empty", code: "", wantValue: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.code != tc.wantValue {
				t.Fatalf("constant value = %q, want %q", tc.code, tc.wantValue)
			}
			he := &HandsetError{Code: tc.code, Message: "msg"}
			if got := he.IsPermanent(); got != tc.wantPerm {
				t.Errorf("IsPermanent() = %v, want %v", got, tc.wantPerm)
			}
			if got := he.IsTransient(); got != tc.wantTrans {
				t.Errorf("IsTransient() = %v, want %v", got, tc.wantTrans)
			}
			if got := he.IsLiveHandsetConflict(); got != tc.wantConflict {
				t.Errorf("IsLiveHandsetConflict() = %v, want %v", got, tc.wantConflict)
			}
		})
	}

	var nilErr *HandsetError
	if nilErr.IsPermanent() || nilErr.IsTransient() || nilErr.IsLiveHandsetConflict() {
		t.Fatal("nil *HandsetError must return false for all classification predicates")
	}
	if nilErr.Error() != "" || nilErr.Unwrap() != nil {
		t.Fatalf("nil *HandsetError Error/Unwrap = (%q, %v), want empty/nil", nilErr.Error(), nilErr.Unwrap())
	}
}

func TestHandsetError_ParseAndUnwrap(t *testing.T) {
	baseErr := errors.New("sentinel underlying error")

	if got := ParseHandsetError(json.RawMessage(`{"code":"timeout","message":"bad"}`), nil); got != nil {
		t.Fatalf("ParseHandsetError with nil err = %v, want nil", got)
	}

	// Structured payload with mixed-case/padded code, all fields, and dirty message.
	raw := json.RawMessage(`{
		"code": "  Rate_Limited \n",
		"message": "quota\nexceeded\u0000\u001b[31m\ttry later",
		"retryable": true,
		"http_status": 429,
		"phase": "register"
	}`)
	parsed := ParseHandsetError(raw, baseErr)
	var he *HandsetError
	if !errors.As(parsed, &he) {
		t.Fatalf("errors.As(*HandsetError) = false for %T", parsed)
	}
	if !errors.Is(parsed, baseErr) {
		t.Fatal("errors.Is(parsed, baseErr) = false")
	}
	wrapped := fmt.Errorf("outer: %w", parsed)
	var heWrapped *HandsetError
	if !errors.As(wrapped, &heWrapped) || !errors.Is(wrapped, baseErr) {
		t.Fatal("wrapped HandsetError lost errors.As or errors.Is")
	}
	if he.Code != HandsetErrRateLimited {
		t.Errorf("Code = %q, want %q", he.Code, HandsetErrRateLimited)
	}
	if he.Message != "quota exceeded[31m try later" {
		t.Errorf("Message = %q, want sanitized single-line message", he.Message)
	}
	if !he.Retryable || he.HTTPStatus != 429 || he.Phase != "register" {
		t.Errorf("unexpected fields: retryable=%v status=%d phase=%q", he.Retryable, he.HTTPStatus, he.Phase)
	}
	if !he.IsTransient() || he.IsPermanent() || he.IsLiveHandsetConflict() {
		t.Errorf("unexpected classification for rate_limited")
	}
	if !strings.Contains(he.Error(), HandsetErrRateLimited) || !strings.Contains(he.Error(), he.Message) {
		t.Errorf("Error() = %q, missing code or message", he.Error())
	}

	// Empty / whitespace-only message falls back to sanitized err.Error().
	dirtyBase := errors.New("plain\nfallback\x07message")
	parsedFallback := ParseHandsetError(json.RawMessage(`{"code":"TIMEOUT","message":"  \n\u0000 "}`), dirtyBase)
	if !errors.As(parsedFallback, &he) {
		t.Fatalf("expected *HandsetError, got %T", parsedFallback)
	}
	if he.Code != HandsetErrTimeout || he.Message != "plain fallbackmessage" {
		t.Errorf("fallback parsed = (%q, %q), want (%q, %q)", he.Code, he.Message, HandsetErrTimeout, "plain fallbackmessage")
	}

	// Error() formatting branches when constructed directly.
	if got := (&HandsetError{Code: HandsetErrRevoked}).Error(); got != "comlink handset revoked" {
		t.Errorf("code-only Error() = %q", got)
	}
	if got := (&HandsetError{Message: "custom msg"}).Error(); got != "custom msg" {
		t.Errorf("message-only Error() = %q", got)
	}
	if got := (&HandsetError{}).Error(); got != "comlink handset error" {
		t.Errorf("empty Error() = %q", got)
	}

	// Legacy plain-error fallbacks must return err unchanged.
	legacyCases := []struct {
		name string
		raw  json.RawMessage
	}{
		{name: "nil_raw", raw: nil},
		{name: "empty_raw", raw: json.RawMessage("   ")},
		{name: "null_json", raw: json.RawMessage("null")},
		{name: "invalid_json", raw: json.RawMessage("{not json")},
		{name: "json_array", raw: json.RawMessage(`["timeout"]`)},
		{name: "missing_code", raw: json.RawMessage(`{"message":"something failed"}`)},
		{name: "whitespace_code", raw: json.RawMessage(`{"code":"  \t ","message":"ignored"}`)},
	}
	for _, tc := range legacyCases {
		t.Run("legacy_"+tc.name, func(t *testing.T) {
			got := ParseHandsetError(tc.raw, baseErr)
			if got != baseErr {
				t.Fatalf("ParseHandsetError(%s) returned %v (%T), want original err", tc.name, got, got)
			}
			var tmp *HandsetError
			if errors.As(got, &tmp) {
				t.Fatalf("legacy fallback unexpectedly wrapped in *HandsetError: %+v", tmp)
			}
		})
	}
}

func TestHandsetError_SanitizeStatusError(t *testing.T) {
	if got := SanitizeStatusError(nil); got != "" {
		t.Fatalf("SanitizeStatusError(nil) = %q, want empty", got)
	}

	dirty := errors.New("  line1\r\nline2\tcol\x00null\x07bell\x1besc\x7fdel\u0085c1\u2028sep\u202ebidi  ")
	got := SanitizeStatusError(dirty)
	if strings.ContainsAny(got, "\r\n\t") {
		t.Fatalf("SanitizeStatusError retained line break/tab: %q", got)
	}
	for _, r := range got {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			t.Fatalf("SanitizeStatusError retained control/format rune %U in %q", r, got)
		}
	}
	if want := "line1 line2 colnullbellescdelc1 sepbidi"; got != want {
		t.Fatalf("SanitizeStatusError = %q, want %q", got, want)
	}

	// Exact 240 runes should remain untouched.
	exact240 := strings.Repeat("a", 240)
	if got240 := SanitizeStatusError(errors.New(exact240)); got240 != exact240 {
		t.Fatalf("len(240-rune output) = %d, want 240", utf8.RuneCountInString(got240))
	}

	// Over 240 multi-byte runes must truncate cleanly at 240 runes with valid UTF-8.
	longUTF8 := strings.Repeat("é", 300)
	gotTrunc := SanitizeStatusError(errors.New(longUTF8))
	if !utf8.ValidString(gotTrunc) {
		t.Fatal("truncated output is not valid UTF-8")
	}
	if rc := utf8.RuneCountInString(gotTrunc); rc != 240 {
		t.Fatalf("truncated rune count = %d, want 240", rc)
	}
	if gotTrunc != strings.Repeat("é", 240) {
		t.Fatalf("unexpected truncated prefix")
	}

	// Invalid UTF-8 bytes are dropped without leaving replacement errors.
	badUTF8 := SanitizeStatusError(errors.New("ok\xff\xfeend"))
	if badUTF8 != "okend" || !utf8.ValidString(badUTF8) {
		t.Fatalf("invalid UTF-8 handling = %q", badUTF8)
	}
}

func TestRegisterWithProfile_StructuredAndLegacyErrors(t *testing.T) {
	tests := []struct {
		name           string
		serverResponse string
		wantTyped      bool
		wantCode       string
		wantMessage    string
		wantHTTPStatus int
		wantPhase      string
		wantRetryable  bool
		wantConflict   bool
		wantPermanent  bool
		wantTransient  bool
		wantErrText    string
	}{
		{
			name:           "structuredContent_on_isError_conflict",
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"isError":true,"structuredContent":{"code":"live_handset_conflict","message":"this identity already has a live handset","retryable":false,"http_status":409,"phase":"register"},"content":[{"type":"text","text":"this identity already has a live handset; use its managed MCP connection"}]}}`,
			wantTyped:      true,
			wantCode:       HandsetErrLiveHandsetConflict,
			wantMessage:    "this identity already has a live handset",
			wantHTTPStatus: 409,
			wantPhase:      "register",
			wantConflict:   true,
			wantErrText:    "this identity already has a live handset; use its managed MCP connection",
		},
		{
			name:           "structuredContent_on_isError_without_content_text",
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"isError":true,"structuredContent":{"code":"unauthorized","message":"token expired\non relay","retryable":false,"http_status":401,"phase":"enroll"}}}`,
			wantTyped:      true,
			wantCode:       HandsetErrUnauthorized,
			wantMessage:    "token expired on relay",
			wantHTTPStatus: 401,
			wantPhase:      "enroll",
			wantPermanent:  true,
		},
		{
			name:           "structured_json_in_text_content_on_isError",
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"isError":true,"content":[{"type":"text","text":"{\"code\":\"unavailable\",\"message\":\"switch temporarily unavailable\",\"retryable\":true,\"http_status\":503,\"phase\":\"dial\"}"}]}}`,
			wantTyped:      true,
			wantCode:       HandsetErrUnavailable,
			wantMessage:    "switch temporarily unavailable",
			wantHTTPStatus: 503,
			wantPhase:      "dial",
			wantRetryable:  true,
			wantTransient:  true,
		},
		{
			name:           "legacy_plain_text_on_isError",
			serverResponse: `{"jsonrpc":"2.0","id":2,"result":{"isError":true,"content":[{"type":"text","text":"this identity already has a live handset; use its managed MCP connection"}]}}`,
			wantTyped:      false,
			wantErrText:    "this identity already has a live handset; use its managed MCP connection",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			serverConn, clientConn := net.Pipe()
			defer serverConn.Close()
			defer clientConn.Close()

			ctx := context.Background()
			go func() {
				buf := make([]byte, 4096)
				_, _ = serverConn.Read(buf)
				_, _ = serverConn.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"capabilities":{"experimental":{"comlink.fyi/events":{"version":1}}}}}` + "\n"))
				_, _ = serverConn.Read(buf)
				_, _ = serverConn.Read(buf)
				_, _ = serverConn.Write([]byte(tc.serverResponse + "\n"))
			}()

			cli, err := ConnectPipes(ctx, clientConn, clientConn, ClientOptions{})
			if err != nil {
				t.Fatalf("ConnectPipes failed: %v", err)
			}
			defer cli.Close()

			_, _, err = cli.RegisterWithProfile(ctx, 16, &IntroductionProfile{Name: "worker-1", Bio: "role=worker"})
			if err == nil {
				t.Fatal("expected error from RegisterWithProfile, got nil")
			}

			var he *HandsetError
			gotTyped := errors.As(err, &he)
			if gotTyped != tc.wantTyped {
				t.Fatalf("errors.As(*HandsetError) = %v, want %v (err=%v)", gotTyped, tc.wantTyped, err)
			}
			if !tc.wantTyped {
				if err.Error() != tc.wantErrText {
					t.Fatalf("legacy err.Error() = %q, want %q", err.Error(), tc.wantErrText)
				}
				return
			}
			if he.Code != tc.wantCode || he.Message != tc.wantMessage || he.HTTPStatus != tc.wantHTTPStatus || he.Phase != tc.wantPhase || he.Retryable != tc.wantRetryable {
				t.Fatalf("unexpected HandsetError fields: %+v", *he)
			}
			if he.IsLiveHandsetConflict() != tc.wantConflict || he.IsPermanent() != tc.wantPermanent || he.IsTransient() != tc.wantTransient {
				t.Fatalf("unexpected predicates for %s: conflict=%v perm=%v trans=%v", he.Code, he.IsLiveHandsetConflict(), he.IsPermanent(), he.IsTransient())
			}
			if tc.wantErrText != "" {
				if he.Unwrap() == nil || he.Unwrap().Error() != tc.wantErrText {
					t.Fatalf("Unwrap() = %v, want %q", he.Unwrap(), tc.wantErrText)
				}
			}
		})
	}
}

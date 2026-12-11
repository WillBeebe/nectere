package server

import (
	"net/http"
	"testing"
)

func TestAuthFailsClosedWhenTokenUnset(t *testing.T) {
	h := newServerTestHarness(t, false, func(c *Config) { c.Token = ""; c.LS = nil })
	rec := h.doRec(http.MethodGet, "/api/health", nil, "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/health with empty configured token = %d, want 401 (fail closed)", rec.Code)
	}
	for hdr, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"Referrer-Policy":        "no-referrer",
		"Cache-Control":          "no-store",
	} {
		if got := rec.Header().Get(hdr); got != want {
			t.Errorf("%s = %q, want %q", hdr, got, want)
		}
	}
}

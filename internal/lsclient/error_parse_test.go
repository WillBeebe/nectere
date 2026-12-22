package lsclient

import (
	"testing"
	"time"
)

func TestParseQuotaExhaustedReset(t *testing.T) {
	errAt := time.Date(2026, 12, 22, 8, 9, 59, 0, time.UTC)
	now := time.Date(2026, 12, 22, 8, 10, 5, 0, time.UTC)

	t.Run("exact_rfc3339_timestamp_in_error_info", func(t *testing.T) {
		raw := `RESOURCE_EXHAUSTED (code 429): Individual quota reached. Resets in 1h2m57s.
{
  "error": {
    "code": 429,
    "details": [{
      "metadata": {
        "quotaResetDelay": "1h2m57.220997523s",
        "quotaResetTimeStamp": "2026-12-22T09:12:57Z"
      },
      "reason": "QUOTA_EXHAUSTED"
    }]
  }
}`
		ok, resetAt := ParseQuotaExhaustedReset(raw, "Individual quota reached. Resets in 1h2m57s.", errAt, now)
		if !ok {
			t.Fatal("expected quota exhausted = true")
		}
		want := time.Date(2026, 12, 22, 9, 12, 57, 0, time.UTC)
		if !resetAt.Equal(want) {
			t.Fatalf("resetAt=%v, want %v", resetAt, want)
		}
	})

	t.Run("fallback_to_human_resets_in_duration", func(t *testing.T) {
		ok, resetAt := ParseQuotaExhaustedReset("", "Individual quota reached. Please try again later. Resets in 1h4m21s.", errAt, now)
		if !ok {
			t.Fatal("expected quota exhausted = true")
		}
		want := errAt.Add(1*time.Hour + 4*time.Minute + 21*time.Second)
		if !resetAt.Equal(want) {
			t.Fatalf("resetAt=%v, want %v", resetAt, want)
		}
	})

	t.Run("non_quota_error_returns_false", func(t *testing.T) {
		ok, resetAt := ParseQuotaExhaustedReset("context deadline exceeded", "timeout", errAt, now)
		if ok || !resetAt.IsZero() {
			t.Fatalf("expected non-quota error false/zero, got ok=%v resetAt=%v", ok, resetAt)
		}
	})
}

func TestIsTransportOrMCPFailure(t *testing.T) {
	if !IsTransportOrMCPFailure(`connection closed: calling "tools/call"`, "") {
		t.Fatal("expected MCP connection closed to match")
	}
	if !IsTransportOrMCPFailure("", `dial tcp 127.0.0.1:35941: connect: connection refused`) {
		t.Fatal("expected connection refused to match")
	}
	if IsTransportOrMCPFailure("invalid argument", "bad input") {
		t.Fatal("ordinary error must not match transport failure")
	}
}

func TestExtractErrorStepDetails(t *testing.T) {
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	step := map[string]any{
		"type": "CORTEX_STEP_TYPE_ERROR_MESSAGE",
		"metadata": map[string]any{
			"createdAt": "2026-12-22T09:55:00Z",
		},
		"errorMessage": map[string]any{
			"error": map[string]any{
				"userErrorMessage": "Individual quota reached. Resets in 30m0s.",
				"shortError":       "RESOURCE_EXHAUSTED (code 429)",
				"details": []any{
					map[string]any{
						"reason": "QUOTA_EXHAUSTED",
						"metadata": map[string]any{
							"quotaResetTimeStamp": "2026-12-22T10:25:00Z",
						},
					},
				},
			},
		},
	}
	userMsg, raw, errAt, quotaEx, resetAt := extractErrorStepDetails(step, now)
	if !quotaEx {
		t.Fatalf("expected quotaExhausted=true, raw=%q", raw)
	}
	if userMsg == "" {
		t.Fatalf("expected non-empty userMsg")
	}
	if !errAt.Equal(time.Date(2026, 12, 22, 9, 55, 0, 0, time.UTC)) {
		t.Fatalf("errAt=%v, want 09:55:00Z", errAt)
	}
	if !resetAt.Equal(time.Date(2026, 12, 22, 10, 25, 0, 0, time.UTC)) {
		t.Fatalf("resetAt=%v, want 10:25:00Z", resetAt)
	}
}

func TestExtractToolStepError(t *testing.T) {
	failed := map[string]any{
		"type":   "CORTEX_STEP_TYPE_MCP_TOOL",
		"status": "CORTEX_STEP_STATUS_ERROR",
		"mcpTool": map[string]any{
			"error": `connection closed: calling "tools/call"`,
		},
	}
	if got := extractToolStepError(failed); !IsTransportOrMCPFailure(got, "") {
		t.Fatalf("expected transport error from failed MCP step, got %q", got)
	}
	okStep := map[string]any{
		"type":   "CORTEX_STEP_TYPE_MCP_TOOL",
		"status": "CORTEX_STEP_STATUS_DONE",
		"mcpTool": map[string]any{
			"result": map[string]any{"output": "discussed connection closed in docs"},
		},
	}
	if got := extractToolStepError(okStep); got != "" {
		t.Fatalf("successful MCP step must not yield tool error, got %q", got)
	}
	nestedErr := map[string]any{
		"type":   "CORTEX_STEP_TYPE_MCP_TOOL",
		"status": "CORTEX_STEP_STATUS_ERROR",
		"errorMessage": map[string]any{
			"error": map[string]any{
				"shortError": "dial tcp 127.0.0.1:35941: connect: connection refused",
			},
		},
	}
	if got := extractToolStepError(nestedErr); !IsTransportOrMCPFailure(got, "") {
		t.Fatalf("expected nested errorMessage.error extraction to match transport failure, got %q", got)
	}
}

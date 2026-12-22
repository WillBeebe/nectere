package lsclient

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

var (
	quotaResetTimestampRe = regexp.MustCompile(`"quotaResetTimeStamp"\s*:\s*"([^"]+)"`)
	quotaResetDelayJSONRe = regexp.MustCompile(`"quotaResetDelay"\s*:\s*"([^"]+)"`)
	resetsInTextRe        = regexp.MustCompile(`(?i)resets?\s+in\s+([0-9]+(?:\.[0-9]+)?(?:h|m|s)(?:[0-9]+(?:\.[0-9]+)?(?:m|s)){0,2})`)
)

// ParseQuotaExhaustedReset inspects error text from a failed model step and reports
// whether it represents an HTTP 429 / QUOTA_EXHAUSTED failure and, when present,
// the UTC timestamp at which the quota window resets.
func ParseQuotaExhaustedReset(raw, userMsg string, errorAt, now time.Time) (bool, time.Time) {
	combined := strings.TrimSpace(raw)
	if u := strings.TrimSpace(userMsg); u != "" {
		if combined == "" {
			combined = u
		} else if !strings.Contains(combined, u) {
			combined = u + "\n" + combined
		}
	}
	if combined == "" {
		return false, time.Time{}
	}
	low := strings.ToLower(combined)
	isQuota := strings.Contains(low, "quota_exhausted") ||
		strings.Contains(low, "resource_exhausted") ||
		strings.Contains(low, "individual quota reached") ||
		strings.Contains(low, "quota exceeded") ||
		strings.Contains(low, "http 429") ||
		strings.Contains(low, "too many requests") ||
		strings.Contains(low, "(code 429)")
	if !isQuota {
		return false, time.Time{}
	}

	// 1. Prefer explicit RFC3339 quotaResetTimeStamp when present.
	if m := quotaResetTimestampRe.FindStringSubmatch(combined); len(m) == 2 {
		if ts, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(m[1])); err == nil {
			return true, ts.UTC()
		}
		if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(m[1])); err == nil {
			return true, ts.UTC()
		}
	}

	anchor := errorAt.UTC()
	if anchor.IsZero() {
		anchor = now.UTC()
	}
	if anchor.IsZero() {
		anchor = time.Now().UTC()
	}

	// 2. Fallback to structured quotaResetDelay duration.
	if m := quotaResetDelayJSONRe.FindStringSubmatch(combined); len(m) == 2 {
		if d, err := time.ParseDuration(strings.TrimSpace(m[1])); err == nil && d > 0 {
			return true, anchor.Add(d).UTC()
		}
	}

	// 3. Fallback to human-readable "Resets in 1h4m21s" phrase.
	if m := resetsInTextRe.FindStringSubmatch(combined); len(m) == 2 {
		if d, err := time.ParseDuration(strings.TrimSpace(m[1])); err == nil && d > 0 {
			return true, anchor.Add(d).UTC()
		}
	}
	return true, time.Time{}
}

// IsTransportOrMCPFailure reports whether an error message reflects a broken
// local daemon or MCP transport pipe (e.g. sidecar reload or closed stdio pipe).
func IsTransportOrMCPFailure(raw, userMsg string) bool {
	low := strings.ToLower(strings.TrimSpace(raw) + "\n" + strings.TrimSpace(userMsg))
	if low == "" {
		return false
	}
	return strings.Contains(low, "connection closed") ||
		strings.Contains(low, "connection refused") ||
		strings.Contains(low, "broken pipe") ||
		strings.Contains(low, "transport closed") ||
		strings.Contains(low, "eof calling")
}

func extractErrorStepDetails(step map[string]any, now time.Time) (userMsg, raw string, errAt time.Time, quotaExhausted bool, resetAt time.Time) {
	if meta, ok := step["metadata"].(map[string]any); ok {
		for _, k := range []string{"createdAt", "completedAt", "timestamp"} {
			if tsStr := strings.TrimSpace(strVal(meta[k])); tsStr != "" {
				if ts, err := time.Parse(time.RFC3339Nano, tsStr); err == nil {
					errAt = ts.UTC()
					break
				}
				if ts, err := time.Parse(time.RFC3339, tsStr); err == nil {
					errAt = ts.UTC()
					break
				}
			}
		}
	}
	em, ok := step["errorMessage"].(map[string]any)
	if !ok {
		return "", "", errAt, false, time.Time{}
	}
	inner, _ := em["error"].(map[string]any)
	if inner == nil {
		b, _ := json.Marshal(em)
		raw = string(b)
		quotaExhausted, resetAt = ParseQuotaExhaustedReset(raw, "", errAt, now)
		return "", raw, errAt, quotaExhausted, resetAt
	}
	userMsg = strings.TrimSpace(strVal(inner["userErrorMessage"]))
	var parts []string
	for _, k := range []string{"userErrorMessage", "shortError", "fullError", "modelErrorMessage", "message"} {
		if v := strings.TrimSpace(strVal(inner[k])); v != "" {
			parts = append(parts, v)
		}
	}
	if det, ok := inner["details"]; ok && det != nil {
		if b, err := json.Marshal(det); err == nil && len(b) > 2 {
			parts = append(parts, string(b))
		}
	}
	if len(parts) == 0 {
		if b, err := json.Marshal(inner); err == nil {
			parts = append(parts, string(b))
		}
	}
	raw = strings.Join(parts, "\n")
	if userMsg == "" {
		userMsg = strings.TrimSpace(strVal(inner["shortError"]))
	}
	if userMsg == "" {
		userMsg = strings.TrimSpace(strVal(inner["message"]))
	}
	quotaExhausted, resetAt = ParseQuotaExhaustedReset(raw, userMsg, errAt, now)
	return userMsg, raw, errAt, quotaExhausted, resetAt
}

// extractToolStepError extracts structured error text from a failed MCP/tool step
// (never free-form assistant prose). Returns "" when the step has no structured error.
func extractToolStepError(step map[string]any) string {
	status := strings.ToUpper(strings.TrimSpace(strVal(step["status"])))
	var parts []string
	var collectErrObj func(obj any, depth int)
	collectErrObj = func(obj any, depth int) {
		if depth > 2 || obj == nil {
			return
		}
		switch v := obj.(type) {
		case string:
			if s := strings.TrimSpace(v); s != "" {
				parts = append(parts, s)
			}
		case map[string]any:
			for _, k := range []string{"userErrorMessage", "shortError", "fullError", "errorMessage", "message", "error"} {
				rawVal, exists := v[k]
				if !exists || rawVal == nil {
					continue
				}
				if nested, isMap := rawVal.(map[string]any); isMap {
					collectErrObj(nested, depth+1)
				} else if s := strings.TrimSpace(strVal(rawVal)); s != "" {
					parts = append(parts, s)
				}
			}
		}
	}
	if errObj, ok := step["error"]; ok && errObj != nil {
		collectErrObj(errObj, 0)
	}
	if em, ok := step["errorMessage"]; ok && em != nil {
		collectErrObj(em, 0)
	}
	if mcp, ok := step["mcpTool"].(map[string]any); ok {
		if errObj, ok := mcp["error"]; ok && errObj != nil {
			collectErrObj(errObj, 0)
		}
		if res, ok := mcp["result"].(map[string]any); ok {
			if isErr, _ := res["isError"].(bool); isErr {
				if b, err := json.Marshal(res); err == nil && len(b) > 2 {
					parts = append(parts, string(b))
				}
			}
		}
	}
	if len(parts) == 0 && status == "CORTEX_STEP_STATUS_ERROR" {
		if mcp, ok := step["mcpTool"]; ok && mcp != nil {
			if b, err := json.Marshal(mcp); err == nil && len(b) > 2 {
				parts = append(parts, string(b))
			}
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n"))
}

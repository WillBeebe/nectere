package htmlexport

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

type actionExpiryCandidate struct {
	path    string
	obj     map[string]any
	require bool
}

var actionExpiryKeys = map[string]bool{
	"expires_at":         true,
	"action_expires_at":  true,
	"expires_at_unix_ms": true,
	"ttl_ms":             true,
	"expires_at_height":  true,
	"current_height":     true,
	"inspected_digest":   true,
	"approved_digest":    true,
	"current_digest":     true,
}

func hasAnyActionExpiryKey(m map[string]any) bool {
	for k := range m {
		if actionExpiryKeys[k] {
			return true
		}
	}
	return false
}

func collectActionExpiryCandidates(
	source string,
	rawResult json.RawMessage,
	topRaw map[string]json.RawMessage,
	eventCandidates []actionExpiryCandidate,
) ([]actionExpiryCandidate, []ActionExpiryIssue) {
	var out []actionExpiryCandidate
	var issues []ActionExpiryIssue

	topMap, err := decodeNumberMap(rawResult)
	if err == nil && hasAnyActionExpiryKey(topMap) {
		out = append(out, actionExpiryCandidate{path: "result", obj: topMap, require: true})
	}

	if rawItem, ok := topRaw["action_expiry"]; ok && string(bytes.TrimSpace(rawItem)) != "null" {
		trimmed := bytes.TrimSpace(rawItem)
		switch {
		case len(trimmed) > 0 && trimmed[0] == '{':
			m, err := decodeNumberMap(trimmed)
			if err != nil {
				issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: "result.action_expiry", Status: ActionExpiryInvalid, Message: err.Error()})
			} else {
				out = append(out, actionExpiryCandidate{path: "result.action_expiry", obj: m, require: true})
			}
		case len(trimmed) > 0 && trimmed[0] == '[':
			elems, err := decodeRawArray(trimmed)
			if err != nil {
				issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: "result.action_expiry", Status: ActionExpiryInvalid, Message: err.Error()})
			} else {
				for i, elem := range elems {
					p := fmt.Sprintf("result.action_expiry[%d]", i)
					m, err := decodeNumberMap(elem)
					if err != nil {
						issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: p, Status: ActionExpiryInvalid, Message: "must be a JSON object"})
						continue
					}
					out = append(out, actionExpiryCandidate{path: p, obj: m, require: true})
				}
			}
		default:
			issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: "result.action_expiry", Status: ActionExpiryInvalid, Message: "must be a JSON object or array"})
		}
	}

	if rawList, ok := topRaw["action_expiries"]; ok && string(bytes.TrimSpace(rawList)) != "null" {
		elems, err := decodeRawArray(rawList)
		if err != nil {
			issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: "result.action_expiries", Status: ActionExpiryInvalid, Message: "must be a JSON array"})
		} else {
			for i, elem := range elems {
				p := fmt.Sprintf("result.action_expiries[%d]", i)
				m, err := decodeNumberMap(elem)
				if err != nil {
					issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: p, Status: ActionExpiryInvalid, Message: "must be a JSON object"})
					continue
				}
				out = append(out, actionExpiryCandidate{path: p, obj: m, require: true})
			}
		}
	}

	if rawActions, ok := topRaw["actions"]; ok && string(bytes.TrimSpace(rawActions)) != "null" {
		elems, err := decodeRawArray(rawActions)
		if err != nil {
			issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: "result.actions", Status: ActionExpiryInvalid, Message: "must be a JSON array"})
		} else {
			for i, elem := range elems {
				p := fmt.Sprintf("result.actions[%d]", i)
				m, err := decodeNumberMap(elem)
				if err != nil {
					issues = append(issues, ActionExpiryIssue{Source: source, ItemPath: p, Status: ActionExpiryInvalid, Message: "must be a JSON object"})
					continue
				}
				if hasAnyActionExpiryKey(m) {
					out = append(out, actionExpiryCandidate{path: p, obj: m, require: true})
				}
			}
		}
	}

	for _, c := range eventCandidates {
		if hasAnyActionExpiryKey(c.obj) {
			out = append(out, c)
		}
	}

	return out, issues
}

func mergeEventExpiryFields(attrs map[string]string, metrics map[string]int64, observedAtUnixMs int64, includeObserved bool) map[string]any {
	m := make(map[string]any, len(attrs)+len(metrics)+1)
	for k, v := range attrs {
		m[k] = v
	}
	for k, v := range metrics {
		m[k] = json.Number(strconv.FormatInt(v, 10))
	}
	if includeObserved {
		if _, ok := m["observed_at_unix_ms"]; !ok {
			m["observed_at_unix_ms"] = json.Number(strconv.FormatInt(observedAtUnixMs, 10))
		}
	}
	return m
}

func extractActionFieldsFromGenericEvent(obj map[string]any) map[string]any {
	merged := make(map[string]any)
	for _, k := range []string{"action_id", "action", "task_id", "id", "name", "observed_at_unix_ms", "created_at_unix_ms", "issued_at_unix_ms"} {
		if v, ok := obj[k]; ok {
			merged[k] = v
		}
	}
	for k, v := range obj {
		if actionExpiryKeys[k] {
			merged[k] = v
		}
	}
	if attrs, ok := obj["attrs"].(map[string]any); ok {
		for k, v := range attrs {
			if actionExpiryKeys[k] || k == "action_id" || k == "action" || k == "task_id" {
				merged[k] = v
			}
		}
	}
	if metrics, ok := obj["metrics"].(map[string]any); ok {
		for k, v := range metrics {
			if actionExpiryKeys[k] {
				merged[k] = v
			}
		}
	}
	return merged
}

func actionItemLabel(m map[string]any, fallback string) string {
	for _, k := range []string{"action_id", "action", "task_id", "id", "name"} {
		if s, ok := m[k].(string); ok && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return fallback
}

func evaluateActionExpiry(source, path string, m map[string]any, requireConstraint bool, evalAt time.Time) *ActionExpiryIssue {
	label := actionItemLabel(m, path)
	fail := func(status ActionExpiryOutcome, msg string) *ActionExpiryIssue {
		return &ActionExpiryIssue{
			Source:   source,
			ItemPath: path,
			Label:    label,
			Status:   status,
			Message:  msg,
		}
	}

	hasConstraint := false

	// 1. RFC3339 expires_at / action_expires_at
	var parsedRFC3339 *time.Time
	for _, k := range []string{"expires_at", "action_expires_at"} {
		raw, exists := m[k]
		if !exists {
			continue
		}
		hasConstraint = true
		s, ok := raw.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return fail(ActionExpiryInvalid, fmt.Sprintf("%s must be an RFC3339 string", k))
		}
		t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(s))
		if err != nil {
			return fail(ActionExpiryInvalid, fmt.Sprintf("invalid %s RFC3339 timestamp %q: %v", k, s, err))
		}
		if parsedRFC3339 != nil && !parsedRFC3339.Equal(t) {
			return fail(ActionExpiryInvalid, "conflicting expires_at and action_expires_at timestamps")
		}
		tUTC := t.UTC()
		parsedRFC3339 = &tUTC
	}
	if parsedRFC3339 != nil && !evalAt.Before(*parsedRFC3339) {
		return fail(ActionExpiryExpired, fmt.Sprintf("action expired at %s (evaluated at %s)", parsedRFC3339.Format(time.RFC3339Nano), evalAt.Format(time.RFC3339Nano)))
	}

	// 2. expires_at_unix_ms
	if raw, exists := m["expires_at_unix_ms"]; exists {
		hasConstraint = true
		ms, err := anyInt64Strict(raw)
		if err != nil || ms <= 0 {
			return fail(ActionExpiryInvalid, "expires_at_unix_ms must be a positive integer")
		}
		if evalAt.UnixMilli() >= ms {
			return fail(ActionExpiryExpired, fmt.Sprintf("action expired at unix_ms %d (evaluated at %d)", ms, evalAt.UnixMilli()))
		}
	}

	// 3. ttl_ms relative to observed_at_unix_ms / created_at_unix_ms / issued_at_unix_ms
	if rawTTL, exists := m["ttl_ms"]; exists {
		hasConstraint = true
		ttl, err := anyInt64Strict(rawTTL)
		if err != nil || ttl <= 0 {
			return fail(ActionExpiryInvalid, "ttl_ms must be a positive integer")
		}
		baseMs, hasBase, err := findBaseUnixMs(m)
		if err != nil || !hasBase || baseMs < 0 {
			return fail(ActionExpiryInvalid, "ttl_ms requires non-negative observed_at_unix_ms, created_at_unix_ms, or issued_at_unix_ms")
		}
		if baseMs > math.MaxInt64-ttl {
			return fail(ActionExpiryInvalid, "ttl_ms timestamp overflow")
		}
		expMs := baseMs + ttl
		if evalAt.UnixMilli() >= expMs {
			return fail(ActionExpiryExpired, fmt.Sprintf("ttl_ms window expired at unix_ms %d (evaluated at %d)", expMs, evalAt.UnixMilli()))
		}
	}

	// 4. Logical height expiry (expires_at_height + current_height)
	rawExpH, hasExpH := m["expires_at_height"]
	rawCurH, hasCurH := m["current_height"]
	if hasCurH {
		curH, err := anyInt64Strict(rawCurH)
		if err != nil || curH < 0 {
			return fail(ActionExpiryInvalid, "current_height must be a non-negative integer")
		}
		if hasExpH {
			hasConstraint = true
			expH, err := anyInt64Strict(rawExpH)
			if err != nil || expH <= 0 {
				return fail(ActionExpiryInvalid, "expires_at_height must be a positive integer")
			}
			if curH >= expH {
				return fail(ActionExpiryExpired, fmt.Sprintf("current_height %d reached or exceeded expires_at_height %d", curH, expH))
			}
		}
	} else if hasExpH {
		if expH, err := anyInt64Strict(rawExpH); err != nil || expH <= 0 {
			return fail(ActionExpiryInvalid, "expires_at_height must be a positive integer")
		}
		return fail(ActionExpiryInvalid, "expires_at_height missing paired current_height")
	}

	// 5. Approval digest pin (inspected_digest vs approved_digest / current_digest)
	inspected, hasInspected, err := readOptionalHex64Field(m, "inspected_digest")
	if err != nil {
		return fail(ActionExpiryInvalid, err.Error())
	}
	approved, hasApproved, err := readOptionalHex64Field(m, "approved_digest")
	if err != nil {
		return fail(ActionExpiryInvalid, err.Error())
	}
	currentDig, hasCurrentDig, err := readOptionalHex64Field(m, "current_digest")
	if err != nil {
		return fail(ActionExpiryInvalid, err.Error())
	}
	if hasApproved && hasCurrentDig && approved != currentDig {
		return fail(ActionExpiryInvalid, "conflicting approved_digest and current_digest pins")
	}
	pinTarget := approved
	hasPinTarget := hasApproved
	if !hasPinTarget && hasCurrentDig {
		pinTarget = currentDig
		hasPinTarget = true
	}
	if hasInspected || hasPinTarget {
		hasConstraint = true
		if !hasInspected || !hasPinTarget {
			return fail(ActionExpiryInvalid, "digest pin requires both inspected_digest and approved_digest (or current_digest)")
		}
		if inspected != pinTarget {
			return fail(ActionExpiryChanged, fmt.Sprintf("inspected_digest %s does not match approved digest %s", inspected, pinTarget))
		}
	}

	if requireConstraint && !hasConstraint {
		return fail(ActionExpiryInvalid, "action-expiry entry contains no expiry or digest-pin constraint")
	}
	return nil
}

func anyInt64Strict(v any) (int64, error) {
	switch typed := v.(type) {
	case json.Number:
		s := typed.String()
		if strings.ContainsAny(s, ".eE") {
			return 0, errors.New("must be an integer")
		}
		return strconv.ParseInt(s, 10, 64)
	case string:
		s := strings.TrimSpace(typed)
		if s == "" || strings.ContainsAny(s, ".eE") {
			return 0, errors.New("must be an integer string")
		}
		return strconv.ParseInt(s, 10, 64)
	case int64:
		return typed, nil
	case int:
		return int64(typed), nil
	default:
		return 0, errors.New("must be an integer")
	}
}

func findBaseUnixMs(m map[string]any) (int64, bool, error) {
	for _, k := range []string{"observed_at_unix_ms", "created_at_unix_ms", "issued_at_unix_ms"} {
		if raw, ok := m[k]; ok {
			v, err := anyInt64Strict(raw)
			return v, true, err
		}
	}
	return 0, false, nil
}

func readOptionalHex64Field(m map[string]any, key string) (string, bool, error) {
	raw, exists := m[key]
	if !exists {
		return "", false, nil
	}
	s, ok := raw.(string)
	if !ok || !isHex64(s) {
		return "", true, fmt.Errorf("%s must be a 64-character lowercase hex SHA-256 digest", key)
	}
	return s, true, nil
}

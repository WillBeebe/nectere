package evidence

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// MaxPublicTextBytes mirrors contract.ValidatePublicText's 512-byte cap.
	MaxPublicTextBytes = 512
	// MaxMetricLabelBytes mirrors nectere/internal/telemetry/sanitize.go's cap.
	MaxMetricLabelBytes = 64
	// RedactedPlaceholder replaces scrubbed sensitive spans in public prose.
	RedactedPlaceholder = "[redacted]"
	// OtherLabel replaces non-conforming metric label tokens.
	OtherLabel = "other"
)

// Sentinel errors returned by Package H privacy, state, and Memoria invariants.
var (
	ErrDecisionConflict      = errors.New("turnloop/evidence: decision_id reused with conflicting snapshot digest")
	ErrOutcomeConflict       = errors.New("turnloop/evidence: outcome_id reused with conflicting payload")
	ErrReceiptConflict       = errors.New("turnloop/evidence: receipt_id reused with conflicting payload")
	ErrOutOfOrderTimestamp   = errors.New("turnloop/evidence: pool state timestamp precedes previous event")
	ErrForecastAsObservation = errors.New("turnloop/evidence: predicted or forecast outcome cannot enter observed stream")
	ErrHeldOutExcluded       = errors.New("turnloop/evidence: held-out evaluation trace cannot enter Memoria training export")
	ErrRoomNotApproved       = errors.New("turnloop/evidence: target Memoria room is not approved for publication")
	ErrPermissionDenied      = errors.New("turnloop/evidence: Memoria publication or schema permission denied")
	ErrStaleBaseSnapshot     = errors.New("turnloop/evidence: stale Memoria base snapshot version")
	ErrTamperedSnapshot      = errors.New("turnloop/evidence: Memoria snapshot digest mismatch, noncanonical, or invalid")
)

var (
	reUnixPath     = regexp.MustCompile(`(?i)(?:^|[\s"'(=:,])(/(?:usr|home|var|tmp|etc|opt|root|google|users|private|Volumes)/[^\s"'<>|;,\)\]]*)`)
	reTildePath    = regexp.MustCompile(`(?i)(?:^|[\s"'(=:,])(~/[^\s"'<>|;,\)\]]*)`)
	reDotDotPath   = regexp.MustCompile(`(?:^|[\s"'(=:,])(\.\./[^\s"'<>|;,\)\]]*)`)
	reWindowsPath  = regexp.MustCompile(`(?i)[a-z]:\\[^\s"'<>|;,\)\]]*`)
	reSwarmID      = regexp.MustCompile(`(?i)\bswm-[a-z0-9-]+\b`)
	reConvID       = regexp.MustCompile(`(?i)\bconv:[a-z0-9-]+\b`)
	reUUID         = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	reEmail        = regexp.MustCompile(`\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b`)
	reForbiddenKV  = regexp.MustCompile(`(?i)\b(prompt|transcript|system_prompt|user_message|chain_of_thought|deliberation|secret|password|api_key)\s*[:=]\s*[^\n;]*`)
	reBearerToken  = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}`)
	reLongHexToken = regexp.MustCompile(`(?i)\b[0-9a-f]{32,}\b`)
	reSafeMetric   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,63}$`)
)

// SanitizePublicText scrubs host paths, raw swarm/conversation IDs, UUIDs,
// emails, prompt/transcript/secret fragments, and control characters from raw
// so the returned string always satisfies contract.ValidatePublicText.
// The boolean result reports whether any redaction or truncation occurred.
func SanitizePublicText(raw, fallback string) (string, bool) {
	if raw == "" {
		return fallback, false
	}
	redacted := false
	s := stripControlBytes(raw, &redacted)

	// Scrub explicit prompt/transcript/secret payloads first so their values do not linger.
	if loc := reForbiddenKV.FindStringIndex(s); loc != nil {
		s = reForbiddenKV.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	if reBearerToken.MatchString(s) {
		s = reBearerToken.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	if reWindowsPath.MatchString(s) {
		s = reWindowsPath.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	s = replaceSubmatch(reUnixPath, s, &redacted)
	s = replaceSubmatch(reTildePath, s, &redacted)
	s = replaceSubmatch(reDotDotPath, s, &redacted)
	if reSwarmID.MatchString(s) {
		s = reSwarmID.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	if reConvID.MatchString(s) {
		s = reConvID.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	if reUUID.MatchString(s) {
		s = reUUID.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	if reEmail.MatchString(s) {
		s = reEmail.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}
	if reLongHexToken.MatchString(s) {
		s = reLongHexToken.ReplaceAllString(s, RedactedPlaceholder)
		redacted = true
	}

	// Defense-in-depth pass against contract.ValidatePublicText's exact forbidden substrings.
	lower := strings.ToLower(s)
	for _, needle := range []string{"/usr/", "/home/", "/var/", "/tmp/", "/etc/", "c:\\", "swm-", "prompt:", "transcript:"} {
		if strings.Contains(lower, needle) {
			s = replaceCaseInsensitive(s, needle, RedactedPlaceholder)
			lower = strings.ToLower(s)
			redacted = true
		}
	}

	s = strings.TrimSpace(s)
	if len(s) > MaxPublicTextBytes {
		s = trimUTF8ToBytes(s, MaxPublicTextBytes)
		redacted = true
	}

	if s == "" {
		s = fallback
	}
	if err := contract.ValidatePublicText("public_text", s); err != nil {
		redacted = true
		if fallback != "" && contract.ValidatePublicText("public_text", fallback) == nil {
			return fallback, true
		}
		return RedactedPlaceholder, true
	}
	return s, redacted
}

// SanitizeMetricLabel enforces Revision 5 §8.5:402 ("Keep IDs in private
// traces, not metric labels"). Any path, email, swarm ID, UUID, long hex
// token, 7+ digit numeric ID, or overlong string maps to "other".
func SanitizeMetricLabel(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > MaxMetricLabelBytes {
		return OtherLabel
	}
	if strings.ContainsAny(s, " \t\r\n/\\@") || strings.Contains(s, "..") {
		return OtherLabel
	}
	lower := strings.ToLower(s)
	if strings.Contains(lower, "swm-") || strings.Contains(lower, "conv:") {
		return OtherLabel
	}
	if !reSafeMetric.MatchString(s) {
		return OtherLabel
	}
	if reUUID.MatchString(s) || reForbiddenKV.MatchString(s) || hasCharRun(s, 16, isHexByte) || hasCharRun(s, 7, isDigitByte) {
		return OtherLabel
	}
	return s
}

// OpaqueSwarmKey maps a raw swarm identifier to a deterministic, non-reversible
// cohort tag (e.g. "cohort-a1b2-c3d4") suitable for per-swarm missed-opportunity
// accounting without exposing raw swarm IDs in shared views. The hyphen keeps
// digit/hex runs <= 4 chars so the tag always passes SanitizeMetricLabel.
func OpaqueSwarmKey(swarmID string) string {
	s := strings.TrimSpace(swarmID)
	if s == "" {
		return "cohort-unknown"
	}
	sum := sha256.Sum256([]byte("nectere/turnloop-evidence/swarm-cohort/v1:" + s))
	h := hex.EncodeToString(sum[:4])
	return "cohort-" + h[:4] + "-" + h[4:8]
}

// OpaqueDecisionKey maps an unsafe raw decision identifier to a deterministic,
// non-reversible public-safe tag (e.g. "dec-a1b2-c3d4").
func OpaqueDecisionKey(decisionID string) string {
	s := strings.TrimSpace(decisionID)
	if s == "" {
		return "dec-unknown"
	}
	sum := sha256.Sum256([]byte("nectere/turnloop-evidence/decision-key/v1:" + s))
	h := hex.EncodeToString(sum[:4])
	return "dec-" + h[:4] + "-" + h[4:8]
}

// SanitizeEvidenceRefs filters out any EvidenceRef that violates
// contract.EvidenceRef.Validate (for example raw host file paths), returning
// only opaque verified references and the number of redacted entries.
func SanitizeEvidenceRefs(refs []contract.EvidenceRef) ([]contract.EvidenceRef, int) {
	if len(refs) == 0 {
		return nil, 0
	}
	out := make([]contract.EvidenceRef, 0, len(refs))
	redacted := 0
	for _, ref := range refs {
		if err := ref.Validate(); err != nil {
			redacted++
			continue
		}
		// Reject raw swm- or UUID tokens inside ref_id even if opaque syntax passed.
		if reSwarmID.MatchString(ref.RefID) || reUUID.MatchString(ref.RefID) {
			redacted++
			continue
		}
		out = append(out, ref)
	}
	if len(out) == 0 {
		return nil, redacted
	}
	return out, redacted
}

// AuditPublicPayload marshals v to JSON and recursively verifies every string
// key and value against public-safety leakage rules (host paths, swm- IDs,
// UUIDs, emails, prompt/transcript/secret markers, and control bytes).
// Hex-64 digest fields (keys ending in "_digest" or "_sha256" or named "digest")
// are exempted from long-hex rejection while still checked for paths/emails.
func AuditPublicPayload(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("marshal public payload: %w", err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return fmt.Errorf("unmarshal public payload: %w", err)
	}
	return auditJSONValue("$", "", decoded)
}

func auditJSONValue(path, key string, v any) error {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if err := auditPublicString(path+".<key:"+k+">", k, false); err != nil {
				return err
			}
			if err := auditJSONValue(path+"."+k, k, val); err != nil {
				return err
			}
		}
	case []any:
		for i, item := range x {
			if err := auditJSONValue(fmt.Sprintf("%s[%d]", path, i), key, item); err != nil {
				return err
			}
		}
	case string:
		isDigestField := (key == "digest" || strings.HasSuffix(key, "_digest") || strings.HasSuffix(key, "_sha256")) && isLowerHex64(x)
		return auditPublicString(path, x, isDigestField)
	}
	return nil
}

func auditPublicString(path, s string, allowHex64 bool) error {
	if s == "" {
		return nil
	}
	if len(s) <= MaxPublicTextBytes {
		if err := contract.ValidatePublicText(path, s); err != nil {
			return err
		}
	} else {
		// Allow rendered multi-line cards > 512 bytes if every line passes ValidatePublicText.
		for idx, line := range strings.Split(s, "\n") {
			if err := contract.ValidatePublicText(fmt.Sprintf("%s:line[%d]", path, idx), line); err != nil {
				return err
			}
		}
	}
	if reUnixPath.MatchString(s) || reTildePath.MatchString(s) || reDotDotPath.MatchString(s) || reWindowsPath.MatchString(s) {
		return fmt.Errorf("%w: %s contains host path", contract.ErrPublicSafetyViolation, path)
	}
	if reSwarmID.MatchString(s) || reConvID.MatchString(s) || reUUID.MatchString(s) {
		return fmt.Errorf("%w: %s contains raw session/swarm/uuid identifier", contract.ErrPublicSafetyViolation, path)
	}
	if reEmail.MatchString(s) || reForbiddenKV.MatchString(s) || reBearerToken.MatchString(s) {
		return fmt.Errorf("%w: %s contains email, transcript, prompt, or credential", contract.ErrPublicSafetyViolation, path)
	}
	if !allowHex64 && reLongHexToken.MatchString(s) {
		return fmt.Errorf("%w: %s contains unexempted long hex token", contract.ErrPublicSafetyViolation, path)
	}
	return nil
}

func stripControlBytes(s string, redacted *bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 0x20 && c != '\n' && c != '\t') || c == 0x7f {
			*redacted = true
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func replaceSubmatch(re *regexp.Regexp, s string, redacted *bool) string {
	locs := re.FindAllStringSubmatchIndex(s, -1)
	if len(locs) == 0 {
		return s
	}
	*redacted = true
	var b strings.Builder
	last := 0
	for _, m := range locs {
		if len(m) < 4 || m[2] < 0 || m[3] < 0 {
			continue
		}
		b.WriteString(s[last:m[2]])
		b.WriteString(RedactedPlaceholder)
		last = m[3]
	}
	b.WriteString(s[last:])
	return b.String()
}

func replaceCaseInsensitive(s, needle, replacement string) string {
	lower := strings.ToLower(s)
	nLower := strings.ToLower(needle)
	var b strings.Builder
	start := 0
	for {
		idx := strings.Index(lower[start:], nLower)
		if idx < 0 {
			b.WriteString(s[start:])
			return b.String()
		}
		b.WriteString(s[start : start+idx])
		b.WriteString(replacement)
		start += idx + len(needle)
	}
}

func trimUTF8ToBytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	// Step back off any UTF-8 continuation byte (10xxxxxx).
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return strings.TrimSpace(s[:cut])
}

func isDigitByte(c byte) bool { return c >= '0' && c <= '9' }
func isHexByte(c byte) bool {
	return isDigitByte(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

func hasCharRun(s string, minLen int, pred func(byte) bool) bool {
	for i, run := 0, 0; i < len(s); i++ {
		if !pred(s[i]) {
			run = 0
		} else if run++; run >= minLen {
			return true
		}
	}
	return false
}

package cogito

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Sentinel errors returned by Package C privacy, recursion, adapter, and
// visibility-boundary enforcement.
var (
	// ErrRecursiveEvent is returned when a synchronous downstream callback
	// re-enters Observer.ObserveTurn on an in-flight stream or when a forbidden
	// synthetic echo/telemetry event attempts to mint a managed turn.
	ErrRecursiveEvent = errors.New("turnloop/cogito: recursive or synthetic event cannot mint a turn")

	// ErrPrivacyViolation wraps contract.ErrPublicSafetyViolation when raw
	// prompts, transcripts, host paths, emails, swarm IDs in public/evidence
	// fields, or control characters are detected.
	ErrPrivacyViolation = fmt.Errorf("%w: cogito privacy boundary", contract.ErrPublicSafetyViolation)

	// ErrUnsupportedRawEvent is returned when an adapter receives a raw payload
	// of an unexpected Go type or unknown non-ignorable wire event kind.
	ErrUnsupportedRawEvent = errors.New("turnloop/cogito: unsupported raw runtime event")

	// ErrInterruptedPreCommit signals cancellation or fault injection strictly
	// before Observer state became visible.
	ErrInterruptedPreCommit = errors.New("turnloop/cogito: interrupted before visibility commit")

	// ErrInterruptedPostCommit signals interruption strictly after Observer
	// state became visible (e.g. ack/caller cancellation after commit).
	ErrInterruptedPostCommit = errors.New("turnloop/cogito: interrupted after visibility commit")
)

// IgnoreReason documents why a raw runtime event was intentionally suppressed
// without minting a TurnEvent or advancing monotonic sequence numbers.
type IgnoreReason string

const (
	IgnoreNone         IgnoreReason = ""
	IgnoreTokenDelta   IgnoreReason = "token_delta"
	IgnoreHeartbeat    IgnoreReason = "heartbeat"
	IgnorePing         IgnoreReason = "ping"
	IgnoreTelemetry    IgnoreReason = "telemetry"
	IgnoreReceipt      IgnoreReason = "receipt"
	IgnoreDecisionEcho IgnoreReason = "decision_echo"
	IgnoreStatusNoise  IgnoreReason = "status_noise"
)

// Forbidden public/evidence token substrings checked case-insensitively in
// addition to contract.ValidatePublicText and opaque token rules.
var forbiddenPrivacySubstrings = []string{
	"/usr/",
	"/home/",
	"/var/",
	"/tmp/",
	"/etc/",
	"/users/",
	"/google/",
	"c:\\",
	"d:\\",
	"prompt:",
	"transcript:",
	"system_prompt",
	"user_prompt",
	"assistant:",
	"bearer ",
	"authorization:",
}

// OpaqueDigest computes the lowercase 64-char SHA-256 hex digest of domain +
// NUL + rawValue so raw paths, prompts, or outputs never cross the turn-event
// privacy boundary.
func OpaqueDigest(domain, rawValue string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(rawValue))
	return hex.EncodeToString(h.Sum(nil))
}

// OpaqueRef constructs a privacy-safe contract.EvidenceRef by hashing rawValue
// with SHA-256 rather than embedding host paths, prompts, emails, or arbitrary
// runtime text in RefID.
func OpaqueRef(kind, rawValue string) contract.EvidenceRef {
	cleanKind := sanitizeKindToken(kind)
	digest := OpaqueDigest("cogito/evidence/"+cleanKind, rawValue)
	return contract.EvidenceRef{
		Kind:   cleanKind,
		RefID:  cleanKind + "_" + digest[:16],
		Digest: digest,
	}
}

// OpaqueToken deterministically converts a potentially unsafe raw runtime
// identifier into an opaque, privacy-safe token of <= 64 ASCII chars.
// Already-safe opaque tokens without sensitive substrings are preserved only
// when preserveClean is true; otherwise a deterministic keyed hash token is
// returned.
func OpaqueToken(prefix, raw string, preserveClean bool) string {
	cleanPrefix := sanitizeKindToken(prefix)
	trimmed := strings.TrimSpace(raw)
	if preserveClean && trimmed != "" && len(trimmed) <= 64 && ValidateOpaqueToken("token", trimmed, true) == nil {
		return trimmed
	}
	digest := OpaqueDigest("cogito/token/"+cleanPrefix, trimmed)
	return cleanPrefix + "_" + digest[:16]
}

// SignalRef constructs a typed opaque signal EvidenceRef using closed ASCII
// signal identifiers (for example "quota_exhausted" or "unknown_result").
func SignalRef(signalName string) contract.EvidenceRef {
	clean := sanitizeKindToken(signalName)
	return contract.EvidenceRef{
		Kind:   "signal",
		RefID:  clean,
		Digest: OpaqueDigest("cogito/signal", clean),
	}
}

// ValidateOpaqueToken enforces strict opaque token rules: 1..128 printable
// ASCII bytes, no whitespace/path/email/control characters, no raw paths, no
// prompt/transcript markers, and optional swarm-ID exclusion.
func ValidateOpaqueToken(field, val string, forbidSwarmID bool) error {
	if val == "" || strings.TrimSpace(val) != val || len(val) > 128 {
		return fmt.Errorf("%w: %s must be 1..128 trimmed bytes", ErrPrivacyViolation, field)
	}
	for i := 0; i < len(val); i++ {
		c := val[i]
		if c < 0x21 || c > 0x7e {
			return fmt.Errorf("%w: %s contains whitespace or non-printable ASCII byte", ErrPrivacyViolation, field)
		}
		if c == '/' || c == '\\' || c == '@' {
			return fmt.Errorf("%w: %s contains disallowed path or email character %q", ErrPrivacyViolation, field, c)
		}
	}
	if strings.Contains(val, "..") {
		return fmt.Errorf("%w: %s contains path traversal marker", ErrPrivacyViolation, field)
	}
	lower := strings.ToLower(val)
	for _, bad := range forbiddenPrivacySubstrings {
		if strings.Contains(lower, bad) {
			return fmt.Errorf("%w: %s contains forbidden token %q", ErrPrivacyViolation, field, bad)
		}
	}
	if forbidSwarmID && strings.Contains(lower, "swm-") {
		return fmt.Errorf("%w: %s leaks raw swarm identifier", ErrPrivacyViolation, field)
	}
	return nil
}

// ValidateTurnEventPrivacy verifies that a TurnEvent satisfies both
// contract.TurnEvent.Validate() and Package C's fail-closed privacy and
// non-recursion checks across all fields.
func ValidateTurnEventPrivacy(ev contract.TurnEvent) error {
	if err := ev.Validate(); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("event_id", ev.EventID, false); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("session_incarnation", ev.SessionIncarnation, false); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("swarm_id", ev.SwarmID, false); err != nil {
		return err
	}
	if err := ValidateOpaqueToken("root_swarm_id", ev.RootSwarmID, false); err != nil {
		return err
	}
	if ev.MemberName != "" {
		if err := ValidateOpaqueToken("member_name", ev.MemberName, true); err != nil {
			return err
		}
	}
	if ev.LogicalTurnID != "" {
		if err := ValidateOpaqueToken("logical_turn_id", ev.LogicalTurnID, true); err != nil {
			return err
		}
	}
	if ev.TaskName != "" {
		if err := ValidateOpaqueToken("task_name", ev.TaskName, true); err != nil {
			return err
		}
	}
	if ev.CorrectionOfEventID != "" {
		if err := ValidateOpaqueToken("correction_of_event_id", ev.CorrectionOfEventID, false); err != nil {
			return err
		}
	}
	for i, ref := range ev.EvidenceRefs {
		if err := ValidateEvidenceRefPrivacy(fmt.Sprintf("evidence_refs[%d]", i), ref); err != nil {
			return err
		}
	}
	if ev.Cogito != nil {
		if err := ValidateObservationPrivacy(*ev.Cogito); err != nil {
			return err
		}
	}
	return nil
}

// ValidateEvidenceRefPrivacy verifies an EvidenceRef cannot leak raw host
// paths, emails, swarm IDs, prompts, transcripts, or control bytes.
func ValidateEvidenceRefPrivacy(field string, ref contract.EvidenceRef) error {
	if err := ref.Validate(); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrPrivacyViolation, field, err)
	}
	if err := ValidateOpaqueToken(field+".kind", ref.Kind, true); err != nil {
		return err
	}
	if err := ValidateOpaqueToken(field+".ref_id", ref.RefID, true); err != nil {
		return err
	}
	return nil
}

// ValidateObservationPrivacy verifies every privacy-sensitive token inside a
// CogitoObservation, including MissingFactRef, SuggestedProfileID,
// SplitCandidates, and EvidenceRefs.
func ValidateObservationPrivacy(obs contract.CogitoObservation) error {
	if err := obs.Validate(); err != nil {
		return err
	}
	if obs.MissingFactRef != "" {
		if err := ValidateOpaqueToken("cogito.missing_fact_ref", obs.MissingFactRef, true); err != nil {
			return err
		}
	}
	if obs.SuggestedProfileID != "" {
		if err := ValidateOpaqueToken("cogito.suggested_profile_id", obs.SuggestedProfileID, true); err != nil {
			return err
		}
	}
	for i, cand := range obs.SplitCandidates {
		if err := ValidateOpaqueToken(fmt.Sprintf("cogito.split_candidates[%d].candidate_id", i), cand.CandidateID, true); err != nil {
			return err
		}
		if cand.ScopeDigest != "" {
			if err := ValidateOpaqueToken(fmt.Sprintf("cogito.split_candidates[%d].scope_digest", i), cand.ScopeDigest, true); err != nil {
				return err
			}
		}
	}
	for i, ref := range obs.EvidenceRefs {
		if err := ValidateEvidenceRefPrivacy(fmt.Sprintf("cogito.evidence_refs[%d]", i), ref); err != nil {
			return err
		}
	}
	return nil
}

// isSyntheticEchoEvent detects forged or echoed non-turn telemetry/receipt/
// decision-echo events that violate the non-recursion invariant if passed
// directly to Observer.ObserveTurn as a logical turn event.
func isSyntheticEchoEvent(ev contract.TurnEvent) (bool, IgnoreReason) {
	if ev.Phase.IsNonTurnTrigger() {
		return false, IgnoreNone
	}
	for _, ref := range ev.EvidenceRefs {
		switch strings.ToLower(ref.Kind) {
		case "decision_echo", "cogito_echo":
			return true, IgnoreDecisionEcho
		case "telemetry_echo", "token_delta":
			return true, IgnoreTelemetry
		case "heartbeat_echo":
			return true, IgnoreHeartbeat
		case "receipt_echo":
			return true, IgnoreReceipt
		}
	}
	lowerID := strings.ToLower(ev.EventID)
	for _, prefix := range []string{"echo:", "decision_echo:", "telemetry:", "token_delta:", "heartbeat_only:"} {
		if strings.HasPrefix(lowerID, prefix) {
			return true, IgnoreDecisionEcho
		}
	}
	return false, IgnoreNone
}

func sanitizeKindToken(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return "opaque"
	}
	var b strings.Builder
	b.Grow(len(lower))
	for i := 0; i < len(lower) && b.Len() < 32; i++ {
		c := lower[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.Trim(b.String(), "_-")
	if out == "" {
		return "opaque"
	}
	if strings.Contains(out, "swm-") {
		out = strings.ReplaceAll(out, "swm-", "ref-")
	}
	return out
}

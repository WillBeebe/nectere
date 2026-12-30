// Package decathloniso enforces offline, no-network execution for isolated
// Decathlon candidate runs by reusing internal/leaseworker (systemd-run --user,
// cgroup v2, bubblewrap --unshare-net/--clearenv, and seccomp socket BPF) and
// emitting strict, host-attested decathlon/isolation-receipt/v1 records.
//
// Invariant at the execution visibility boundary:
//   - Before RunWithGrant starts a transient systemd unit, every input,
//     root-directory, allowlist, environment, and Probe check must succeed.
//     Any failure or cancellation before that point starts zero units, never
//     calls StopUnit, and emits no receipt.
//   - Once a transient unit is allocated and RunWithGrant is invoked, it is
//     executed at most once (zero automatic retries). On deadline expiry or
//     context cancellation, StopUnit is called once with a fresh bounded
//     teardown context, TimedOut is recorded as true, post-run identity is
//     still captured, and the host-attested receipt is returned alongside the
//     non-nil error so recovery sees one consistent result.
//   - Self-asserted receipts and raw stdout files inside candidate workspaces
//     are never trusted; digests are computed strictly from host-side bytes.
package decathloniso

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	// ReceiptSchema is the canonical schema identifier for I05 offline
	// isolation receipts.
	ReceiptSchema = "decathlon/isolation-receipt/v1"

	// VerificationMethod is the required Linux confinement verification method.
	VerificationMethod = string(contract.EnforcementCgroupV2SystemdBwrap)
)

const emptySHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

var (
	// ErrInvalidReceipt indicates a receipt failed syntax, digest, or invariant checks.
	ErrInvalidReceipt = errors.New("decathloniso: invalid isolation receipt")

	// ErrInvalidAllowlist indicates an invalid or unsafe executable allowlist.
	ErrInvalidAllowlist = errors.New("decathloniso: invalid executable allowlist")

	// ErrInvalidCommand indicates an empty or malformed command argv.
	ErrInvalidCommand = errors.New("decathloniso: invalid command")
)

var forbiddenShellBinaries = map[string]struct{}{
	"/bin/sh":       {},
	"/bin/bash":     {},
	"/bin/dash":     {},
	"/bin/zsh":      {},
	"/bin/env":      {},
	"/usr/bin/sh":   {},
	"/usr/bin/bash": {},
	"/usr/bin/dash": {},
	"/usr/bin/zsh":  {},
	"/usr/bin/env":  {},
}

type jsonFieldKind uint8

const (
	kindString jsonFieldKind = iota + 1
	kindInt
	kindBool
)

var requiredReceiptFields = map[string]jsonFieldKind{
	"schema":                    kindString,
	"run_id":                    kindString,
	"verification_method":       kindString,
	"unshare_net":               kindBool,
	"seccomp_socket_filter":     kindBool,
	"clearenv":                  kindBool,
	"goproxy_off":               kindBool,
	"provider_calls":            kindInt,
	"live_traffic_enabled":      kindBool,
	"self_asserted":             kindBool,
	"candidate_root_sha256":     kindString,
	"reviewer_root_sha256":      kindString,
	"join_root_sha256":          kindString,
	"roots_mode_0700":           kindBool,
	"roots_distinct":            kindBool,
	"allowlist_digest":          kindString,
	"command_sha256":            kindString,
	"stdout_sha256":             kindString,
	"exit_code":                 kindInt,
	"timed_out":                 kindBool,
	"duration_ms":               kindInt,
	"identity_before_sha256":    kindString,
	"identity_after_sha256":     kindString,
	"identity_stable":           kindBool,
	"external_effects_observed": kindInt,
	"scope_unit":                kindString,
	"network_probe_blocked":     kindBool,
}

// Receipt is the canonical decathlon/isolation-receipt/v1 record emitted by
// the host runner. Fields are ordered pointer-bearing before scalar and use
// strings, integers, and booleans only (never floating-point numbers).
type Receipt struct {
	Schema               string `json:"schema"`
	RunID                string `json:"run_id"`
	VerificationMethod   string `json:"verification_method"`
	CandidateRootSHA256  string `json:"candidate_root_sha256"`
	ReviewerRootSHA256   string `json:"reviewer_root_sha256"`
	JoinRootSHA256       string `json:"join_root_sha256"`
	AllowlistDigest      string `json:"allowlist_digest"`
	CommandSHA256        string `json:"command_sha256"`
	StdoutSHA256         string `json:"stdout_sha256"`
	IdentityBeforeSHA256 string `json:"identity_before_sha256"`
	IdentityAfterSHA256  string `json:"identity_after_sha256"`
	ScopeUnit            string `json:"scope_unit"`

	ProviderCalls           int64 `json:"provider_calls"`
	ExitCode                int64 `json:"exit_code"`
	DurationMS              int64 `json:"duration_ms"`
	ExternalEffectsObserved int64 `json:"external_effects_observed"`

	UnshareNet          bool `json:"unshare_net"`
	SeccompSocketFilter bool `json:"seccomp_socket_filter"`
	Clearenv            bool `json:"clearenv"`
	GoProxyOff          bool `json:"goproxy_off"`
	LiveTrafficEnabled  bool `json:"live_traffic_enabled"`
	SelfAsserted        bool `json:"self_asserted"`
	RootsMode0700       bool `json:"roots_mode_0700"`
	RootsDistinct       bool `json:"roots_distinct"`
	TimedOut            bool `json:"timed_out"`
	IdentityStable      bool `json:"identity_stable"`
	NetworkProbeBlocked bool `json:"network_probe_blocked"`
}

// ComputeAllowlistDigest returns the canonical lowercase 64-hex SHA-256 of the
// sorted unique allowed executable paths joined by "\n" with a trailing "\n".
// It rejects empty allowlists, invalid/relative/non-clean/NUL-containing paths,
// and shell/env binaries.
func ComputeAllowlistDigest(paths []string) (string, error) {
	if len(paths) == 0 {
		return "", fmt.Errorf("%w: allowlist must not be empty", ErrInvalidAllowlist)
	}
	for i, p := range paths {
		if err := validateExecutablePath(p); err != nil {
			return "", fmt.Errorf("%w: entry[%d]: %v", ErrInvalidAllowlist, i, err)
		}
	}
	canonical := append([]string(nil), paths...)
	slices.Sort(canonical)
	canonical = slices.Compact(canonical)
	h := sha256.New()
	for _, p := range canonical {
		h.Write([]byte(p))
		h.Write([]byte{'\n'})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// ComputeCommandDigest returns the canonical lowercase 64-hex SHA-256 of the
// UTF-8 argv elements joined by "\x00" (no trailing NUL). It rejects empty
// argv, any empty element, invalid UTF-8, or any element containing NUL.
func ComputeCommandDigest(argv []string) (string, error) {
	if len(argv) == 0 {
		return "", fmt.Errorf("%w: command must not be empty", ErrInvalidCommand)
	}
	h := sha256.New()
	for i, arg := range argv {
		if arg == "" {
			return "", fmt.Errorf("%w: argv[%d] must not be empty", ErrInvalidCommand, i)
		}
		if !utf8.ValidString(arg) {
			return "", fmt.Errorf("%w: argv[%d] is not valid UTF-8", ErrInvalidCommand, i)
		}
		if strings.IndexByte(arg, 0) >= 0 {
			return "", fmt.Errorf("%w: argv[%d] contains NUL byte", ErrInvalidCommand, i)
		}
		if i > 0 {
			h.Write([]byte{0})
		}
		h.Write([]byte(arg))
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func validateExecutablePath(p string) error {
	if p == "" {
		return errors.New("path is empty")
	}
	if !utf8.ValidString(p) {
		return errors.New("path is not valid UTF-8")
	}
	if hasControlOrNUL(p) {
		return errors.New("path contains NUL or control character")
	}
	if !path.IsAbs(p) || path.Clean(p) != p || p == "/" {
		return fmt.Errorf("path %q must be a clean absolute path below /", p)
	}
	if _, forbidden := forbiddenShellBinaries[p]; forbidden {
		return fmt.Errorf("shell/wrapper executable %q is forbidden", p)
	}
	return nil
}

// MarshalReceipt encodes r into deterministic compact JSON containing only the
// 27 decathlon/isolation-receipt/v1 fields without HTML escaping or trailing
// newline.
func MarshalReceipt(r *Receipt) ([]byte, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil receipt", ErrInvalidReceipt)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return nil, fmt.Errorf("%w: marshal: %v", ErrInvalidReceipt, err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}), nil
}

// ReceiptDigest returns the lowercase 64-hex SHA-256 of raw receipt bytes.
func ReceiptDigest(raw []byte) string {
	return sha256Hex(raw)
}

// VerifyOptions controls optional strictness overrides on receipt verification.
// Zero-value VerifyOptions enforces all fail-closed defaults, including a
// non-empty scope_unit.
type VerifyOptions struct {
	// AllowEmptyScopeUnit permits scope_unit == "" strictly for non-systemd
	// fake unit tests. Whitespace-only strings and control characters remain
	// rejected even when true.
	AllowEmptyScopeUnit bool
}

// ParseAndVerifyReceipt strictly parses raw as a decathlon/isolation-receipt/v1
// JSON object and verifies all offline isolation invariants (including a
// non-empty scope_unit). If wantDigest is non-empty, raw's SHA-256 must match
// wantDigest exactly (64 lowercase hex).
func ParseAndVerifyReceipt(raw []byte, wantDigest string) (*Receipt, error) {
	return ParseAndVerifyReceiptWithOptions(raw, wantDigest, VerifyOptions{})
}

// ParseAndVerifyReceiptWithOptions parses and verifies raw using opts.
func ParseAndVerifyReceiptWithOptions(raw []byte, wantDigest string, opts VerifyOptions) (*Receipt, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: empty receipt payload", ErrInvalidReceipt)
	}
	if !utf8.Valid(raw) {
		return nil, fmt.Errorf("%w: receipt payload is not valid UTF-8", ErrInvalidReceipt)
	}
	if wantDigest != "" {
		if !isLowerHex64(wantDigest) {
			return nil, fmt.Errorf("%w: expected digest is not 64 lowercase hex", ErrInvalidReceipt)
		}
		if got := sha256Hex(raw); got != wantDigest {
			return nil, fmt.Errorf("%w: digest mismatch (got %s, want %s)", ErrInvalidReceipt, got, wantDigest)
		}
	}
	if err := scanStrictReceiptJSON(raw); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidReceipt, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	var r Receipt
	if err := dec.Decode(&r); err != nil {
		return nil, fmt.Errorf("%w: decode: %v", ErrInvalidReceipt, err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: trailing data after receipt object", ErrInvalidReceipt)
	}
	if err := r.VerifyWithOptions(opts); err != nil {
		return nil, err
	}
	return &r, nil
}

// Verify checks every semantic invariant of decathlon/isolation-receipt/v1 on r
// using strict fail-closed defaults (including a non-empty scope_unit).
func (r *Receipt) Verify() error {
	return r.VerifyWithOptions(VerifyOptions{})
}

// VerifyWithOptions checks every semantic invariant of
// decathlon/isolation-receipt/v1 on r using opts.
func (r *Receipt) VerifyWithOptions(opts VerifyOptions) error {
	if r == nil {
		return fmt.Errorf("%w: nil receipt", ErrInvalidReceipt)
	}
	if r.Schema != ReceiptSchema {
		return fmt.Errorf("%w: schema %q != %q", ErrInvalidReceipt, r.Schema, ReceiptSchema)
	}
	if strings.TrimSpace(r.RunID) == "" || hasControlOrNUL(r.RunID) || !utf8.ValidString(r.RunID) {
		return fmt.Errorf("%w: run_id must be a non-empty printable UTF-8 string", ErrInvalidReceipt)
	}
	if r.VerificationMethod != VerificationMethod {
		return fmt.Errorf("%w: verification_method %q != %q", ErrInvalidReceipt, r.VerificationMethod, VerificationMethod)
	}
	if !r.UnshareNet {
		return fmt.Errorf("%w: unshare_net must be true", ErrInvalidReceipt)
	}
	if !r.SeccompSocketFilter {
		return fmt.Errorf("%w: seccomp_socket_filter must be true", ErrInvalidReceipt)
	}
	if !r.Clearenv {
		return fmt.Errorf("%w: clearenv must be true", ErrInvalidReceipt)
	}
	if !r.GoProxyOff {
		return fmt.Errorf("%w: goproxy_off must be true", ErrInvalidReceipt)
	}
	if r.ProviderCalls != 0 {
		return fmt.Errorf("%w: provider_calls must be 0, got %d", ErrInvalidReceipt, r.ProviderCalls)
	}
	if r.LiveTrafficEnabled {
		return fmt.Errorf("%w: live_traffic_enabled must be false", ErrInvalidReceipt)
	}
	if r.SelfAsserted {
		return fmt.Errorf("%w: self_asserted must be false", ErrInvalidReceipt)
	}
	for _, field := range []struct {
		name string
		val  string
	}{
		{"candidate_root_sha256", r.CandidateRootSHA256},
		{"reviewer_root_sha256", r.ReviewerRootSHA256},
		{"join_root_sha256", r.JoinRootSHA256},
		{"allowlist_digest", r.AllowlistDigest},
		{"command_sha256", r.CommandSHA256},
		{"stdout_sha256", r.StdoutSHA256},
		{"identity_before_sha256", r.IdentityBeforeSHA256},
		{"identity_after_sha256", r.IdentityAfterSHA256},
	} {
		if !isLowerHex64(field.val) {
			return fmt.Errorf("%w: %s must be 64 lowercase hex characters", ErrInvalidReceipt, field.name)
		}
	}
	if !r.RootsMode0700 {
		return fmt.Errorf("%w: roots_mode_0700 must be true", ErrInvalidReceipt)
	}
	if !r.RootsDistinct {
		return fmt.Errorf("%w: roots_distinct must be true", ErrInvalidReceipt)
	}
	if r.CandidateRootSHA256 == r.ReviewerRootSHA256 ||
		r.CandidateRootSHA256 == r.JoinRootSHA256 ||
		r.ReviewerRootSHA256 == r.JoinRootSHA256 {
		return fmt.Errorf("%w: root SHA-256 digests must be pairwise distinct", ErrInvalidReceipt)
	}
	if r.AllowlistDigest == emptySHA256 {
		return fmt.Errorf("%w: allowlist_digest must not represent an empty allowlist", ErrInvalidReceipt)
	}
	if r.CommandSHA256 == emptySHA256 {
		return fmt.Errorf("%w: command_sha256 must not represent an empty command", ErrInvalidReceipt)
	}
	if r.DurationMS < 0 {
		return fmt.Errorf("%w: duration_ms must be non-negative, got %d", ErrInvalidReceipt, r.DurationMS)
	}
	if !r.IdentityStable || r.IdentityBeforeSHA256 != r.IdentityAfterSHA256 {
		return fmt.Errorf("%w: identity must remain stable across execution", ErrInvalidReceipt)
	}
	if r.ExternalEffectsObserved != 0 {
		return fmt.Errorf("%w: external_effects_observed must be 0, got %d", ErrInvalidReceipt, r.ExternalEffectsObserved)
	}
	if hasControlOrNUL(r.ScopeUnit) || !utf8.ValidString(r.ScopeUnit) {
		return fmt.Errorf("%w: scope_unit contains invalid characters", ErrInvalidReceipt)
	}
	if r.ScopeUnit == "" {
		if !opts.AllowEmptyScopeUnit {
			return fmt.Errorf("%w: scope_unit must not be empty", ErrInvalidReceipt)
		}
	} else if strings.TrimSpace(r.ScopeUnit) == "" {
		return fmt.Errorf("%w: scope_unit must not be whitespace-only", ErrInvalidReceipt)
	}
	if !r.NetworkProbeBlocked {
		return fmt.Errorf("%w: network_probe_blocked must be true", ErrInvalidReceipt)
	}
	return nil
}

func scanStrictReceiptJSON(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	first, err := dec.Token()
	if err != nil {
		return err
	}
	if first != json.Delim('{') {
		return errors.New("top-level JSON value must be an object")
	}
	seen := make(map[string]struct{}, len(requiredReceiptFields))
	seenLower := make(map[string]struct{}, len(requiredReceiptFields))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := keyTok.(string)
		if !ok {
			return errors.New("expected string object key")
		}
		if _, dup := seen[key]; dup {
			return fmt.Errorf("duplicate key %q", key)
		}
		lower := strings.ToLower(key)
		if _, dup := seenLower[lower]; dup {
			return fmt.Errorf("case-colliding duplicate key %q", key)
		}
		wantKind, known := requiredReceiptFields[key]
		if !known {
			return fmt.Errorf("unknown field %q", key)
		}
		seen[key] = struct{}{}
		seenLower[lower] = struct{}{}
		valKind, err := scanStrictValue(dec, 1)
		if err != nil {
			return fmt.Errorf("field %q: %w", key, err)
		}
		if valKind != wantKind {
			return fmt.Errorf("field %q has unexpected JSON value type", key)
		}
	}
	endTok, err := dec.Token()
	if err != nil {
		return err
	}
	if endTok != json.Delim('}') {
		return errors.New("expected closing object delimiter")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("trailing token after receipt object")
	}
	if len(seen) != len(requiredReceiptFields) {
		missing := make([]string, 0, len(requiredReceiptFields)-len(seen))
		for k := range requiredReceiptFields {
			if _, ok := seen[k]; !ok {
				missing = append(missing, k)
			}
		}
		slices.Sort(missing)
		return fmt.Errorf("missing required field(s): %s", strings.Join(missing, ", "))
	}
	return nil
}

func scanStrictValue(dec *json.Decoder, depth int) (jsonFieldKind, error) {
	if depth > 64 {
		return 0, errors.New("JSON nesting depth exceeded")
	}
	tok, err := dec.Token()
	if err != nil {
		return 0, err
	}
	switch v := tok.(type) {
	case string:
		return kindString, nil
	case bool:
		return kindBool, nil
	case json.Number:
		if err := validateStrictIntNumber(string(v)); err != nil {
			return 0, err
		}
		return kindInt, nil
	case nil:
		return 0, errors.New("null is not allowed")
	case json.Delim:
		switch v {
		case '{':
			seen := make(map[string]struct{})
			seenLower := make(map[string]struct{})
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return 0, err
				}
				k, ok := kt.(string)
				if !ok {
					return 0, errors.New("expected string object key")
				}
				if _, dup := seen[k]; dup {
					return 0, fmt.Errorf("duplicate nested key %q", k)
				}
				lk := strings.ToLower(k)
				if _, dup := seenLower[lk]; dup {
					return 0, fmt.Errorf("case-colliding duplicate nested key %q", k)
				}
				seen[k] = struct{}{}
				seenLower[lk] = struct{}{}
				if _, err := scanStrictValue(dec, depth+1); err != nil {
					return 0, err
				}
			}
			if _, err := dec.Token(); err != nil {
				return 0, err
			}
			return 0, errors.New("nested object is not allowed")
		case '[':
			for dec.More() {
				if _, err := scanStrictValue(dec, depth+1); err != nil {
					return 0, err
				}
			}
			if _, err := dec.Token(); err != nil {
				return 0, err
			}
			return 0, errors.New("array is not allowed")
		default:
			return 0, fmt.Errorf("unexpected delimiter %q", v)
		}
	default:
		return 0, fmt.Errorf("unexpected token %T", tok)
	}
}

func validateStrictIntNumber(s string) error {
	if s == "" {
		return errors.New("empty number")
	}
	if strings.ContainsAny(s, ".eE+") {
		return fmt.Errorf("floating-point or exponent number %q is not allowed", s)
	}
	if s == "-0" {
		return errors.New("negative zero is not allowed")
	}
	if _, err := strconv.ParseInt(s, 10, 64); err != nil {
		return fmt.Errorf("invalid 64-bit integer %q: %w", s, err)
	}
	return nil
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func isLowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func hasControlOrNUL(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

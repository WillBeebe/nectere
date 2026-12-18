// Package codevents implements sanitized, Ed25519-signed, hash-chained
// codifiable events shared across Nectere telemetry, embedded Nexum receipts,
// Comlink links, and Fari 2 policy exports. Its JSON wire schema and signing
// domain match github.com/WillBeebe/nexum/v3/event and
// github.com/WillBeebe/comlink/events byte-for-byte.
package codevents

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	Schema           = "nexum/event/v1"
	Domain           = "nexum/codifiable-event/v1"
	WirePrefix       = "comlink/fari-event/v1\n"
	StreamWirePrefix = "nectere/fari-event/v1\n"
	GenesisPrev      = "genesis"
	MaxAttrs         = 16
	MaxMetrics       = 16
	MaxTokenLen      = 96
	MaxValueLen      = 256
	MaxEnvelopeBytes = 16384
	FariTextBase     = uint16(0xfd00)
)

// CodifyTarget labels the downstream spoken-config surface an event informs.
const (
	TargetModelTaper     = "model_taper"
	TargetModelGuide     = "model_guide"
	TargetFariDecision   = "fari_decision"
	TargetExperiment     = "experiment"
	TargetProtocolPolicy = "protocol_policy"
	TargetOptimizer      = "optimizer"
)

var (
	tokenRe = regexp.MustCompile(`^[a-z0-9][a-z0-9_.:/-]{0,95}$`)
	hex64Re = regexp.MustCompile(`^[0-9a-f]{64}$`)

	// vocabularyDigest pins the fari/stream/v1 UTF-8 byte vocabulary for event streams.
	vocabularyDigest = func() string {
		sum := sha256.Sum256([]byte("nectere/fari-event-vocab/v1"))
		return hex.EncodeToString(sum[:])
	}()

	// ErrChainTampered indicates a broken or tampered event hash chain.
	ErrChainTampered = errors.New("codevents: event hash chain tampered")
)

// VocabularyDigest returns the 64-hex Fari stream bundle digest for live event frames.
func VocabularyDigest() string { return vocabularyDigest }

// Record is one sanitized, actionable, codifiable event. Prompts, answers,
// secrets, credentials, file paths, and speech text are never permitted.
// Field order and JSON tags MUST match nexum/v3/event.Record verbatim.
type Record struct {
	Attrs            map[string]string `json:"attrs,omitempty"`
	Metrics          map[string]int64  `json:"metrics,omitempty"`
	Component        string            `json:"component"`
	Kind             string            `json:"kind"`
	Action           string            `json:"action"`
	Outcome          string            `json:"outcome,omitempty"`
	CodifyTarget     string            `json:"codify_target,omitempty"`
	SubjectDigest    string            `json:"subject_digest,omitempty"`
	PolicyDigest     string            `json:"policy_digest,omitempty"`
	PrevDigest       string            `json:"prev_digest,omitempty"`
	Origin           string            `json:"origin,omitempty"`
	Seq              uint64            `json:"seq,omitempty"`
	ObservedAtUnixMs int64             `json:"observed_at_unix_ms"`
	Count            int64             `json:"count,omitempty"`
}

// Envelope binds a Record to its author's Nexum Ed25519 signature.
type Envelope struct {
	Schema    string     `json:"schema"`
	Author    nex.Public `json:"author"`
	Record    Record     `json:"record"`
	Signature []byte     `json:"signature"`
}

// Validate checks every structural and safety constraint on r.
func (r Record) Validate() error {
	if !tokenRe.MatchString(r.Component) {
		return fmt.Errorf("invalid component %q", r.Component)
	}
	if !tokenRe.MatchString(r.Kind) {
		return fmt.Errorf("invalid kind %q", r.Kind)
	}
	if !tokenRe.MatchString(r.Action) {
		return fmt.Errorf("invalid action %q", r.Action)
	}
	if r.Outcome != "" && !tokenRe.MatchString(r.Outcome) {
		return fmt.Errorf("invalid outcome %q", r.Outcome)
	}
	if r.CodifyTarget != "" && !tokenRe.MatchString(r.CodifyTarget) {
		return fmt.Errorf("invalid codify_target %q", r.CodifyTarget)
	}
	if r.Origin != "" && !tokenRe.MatchString(r.Origin) {
		return fmt.Errorf("invalid origin %q", r.Origin)
	}
	if r.SubjectDigest != "" && !hex64Re.MatchString(r.SubjectDigest) {
		return fmt.Errorf("invalid subject_digest %q", r.SubjectDigest)
	}
	if r.PolicyDigest != "" && !hex64Re.MatchString(r.PolicyDigest) {
		return fmt.Errorf("invalid policy_digest %q", r.PolicyDigest)
	}
	if r.PrevDigest != "" && r.PrevDigest != GenesisPrev && !hex64Re.MatchString(r.PrevDigest) {
		return fmt.Errorf("invalid prev_digest %q", r.PrevDigest)
	}
	if len(r.Attrs) > MaxAttrs {
		return fmt.Errorf("too many attrs (%d > %d)", len(r.Attrs), MaxAttrs)
	}
	for k, v := range r.Attrs {
		if !tokenRe.MatchString(k) {
			return fmt.Errorf("invalid attr key %q", k)
		}
		if len(v) > MaxValueLen || !utf8.ValidString(v) || strings.ContainsAny(v, "\x00\r\n") {
			return fmt.Errorf("invalid attr value for %q", k)
		}
	}
	if len(r.Metrics) > MaxMetrics {
		return fmt.Errorf("too many metrics (%d > %d)", len(r.Metrics), MaxMetrics)
	}
	for k := range r.Metrics {
		if !tokenRe.MatchString(k) {
			return fmt.Errorf("invalid metric key %q", k)
		}
	}
	if r.ObservedAtUnixMs < 0 {
		return fmt.Errorf("negative observed_at_unix_ms")
	}
	if r.Count < 0 {
		return fmt.Errorf("negative count")
	}
	return nil
}

// Sign validates r and signs it with id under Domain.
func Sign(id nex.Identity, r Record) (Envelope, error) {
	pub, err := id.Public()
	if err != nil {
		return Envelope{}, err
	}
	return SignWith(pub, func(domain string, v any) ([]byte, error) {
		return nex.Sign(id, domain, v), nil
	}, r)
}

// SignWith signs r using a custom domain-signing callback.
func SignWith(pub nex.Public, sign func(domain string, v any) ([]byte, error), r Record) (Envelope, error) {
	if sign == nil {
		return Envelope{}, errors.New("codevents: nil signer")
	}
	if err := r.Validate(); err != nil {
		return Envelope{}, err
	}
	sig, err := sign(Domain, r)
	if err != nil {
		return Envelope{}, err
	}
	env := Envelope{Schema: Schema, Author: pub, Record: r, Signature: sig}
	if err := env.Verify(); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

// Verify checks schema, record bounds, wire size, and Ed25519 signature.
func (e Envelope) Verify() error {
	if e.Schema != Schema {
		return fmt.Errorf("unexpected event schema %q", e.Schema)
	}
	if err := e.Record.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if len(raw) > MaxEnvelopeBytes {
		return fmt.Errorf("oversized event envelope (%d > %d)", len(raw), MaxEnvelopeBytes)
	}
	return nex.Verify(e.Author, Domain, e.Record, e.Signature)
}

// Digest returns the lowercase hex SHA-256 of the marshaled envelope.
func (e Envelope) Digest() (string, error) {
	return nex.TryHash(e)
}

// DigestText returns a lowercase 64-hex SHA-256 digest of s (empty if s == "").
func DigestText(s string) string {
	if s == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// VerifyChain validates a contiguous hash-chained sequence of envelopes.
func VerifyChain(envelopes []Envelope, pinAuthorID string) error {
	var (
		prevDigest string
		prevSeq    uint64
		seen       = make(map[string]struct{}, len(envelopes))
	)
	for i, env := range envelopes {
		if err := env.Verify(); err != nil {
			return fmt.Errorf("%w: entry %d: %v", ErrChainTampered, i, err)
		}
		if pinAuthorID != "" && env.Author.ID() != pinAuthorID {
			return fmt.Errorf("%w: entry %d unexpected author", ErrChainTampered, i)
		}
		if i == 0 {
			if env.Record.Seq == 1 && env.Record.PrevDigest != GenesisPrev {
				return fmt.Errorf("%w: seq 1 must reference genesis", ErrChainTampered)
			}
			prevSeq = env.Record.Seq
		} else {
			if env.Record.Seq != prevSeq+1 {
				return fmt.Errorf("%w: non-contiguous seq %d after %d", ErrChainTampered, env.Record.Seq, prevSeq)
			}
			if subtle.ConstantTimeCompare([]byte(env.Record.PrevDigest), []byte(prevDigest)) != 1 {
				return fmt.Errorf("%w: broken prev_digest at seq %d", ErrChainTampered, env.Record.Seq)
			}
			prevSeq = env.Record.Seq
		}
		d, err := env.Digest()
		if err != nil {
			return err
		}
		if _, dup := seen[d]; dup {
			return fmt.Errorf("%w: duplicate envelope at seq %d", ErrChainTampered, env.Record.Seq)
		}
		seen[d] = struct{}{}
		prevDigest = d
	}
	return nil
}

// SanitizeToken normalizes an arbitrary label to match tokenRe.
func SanitizeToken(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	b.Grow(min(len(s), MaxTokenLen))
	for i := 0; i < len(s) && b.Len() < MaxTokenLen; i++ {
		c := s[i]
		ok := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '.' || c == ':' || c == '/' || c == '-'
		if !ok {
			c = '_'
		}
		if b.Len() == 0 && !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			continue
		}
		b.WriteByte(c)
	}
	if b.Len() == 0 {
		return "other"
	}
	return b.String()
}

// SanitizeValue strips control characters and truncates raw to valid UTF-8 <= MaxValueLen.
func SanitizeValue(raw string) string {
	s := strings.NewReplacer("\x00", " ", "\r", " ", "\n", " ").Replace(strings.TrimSpace(raw))
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "")
	}
	if len(s) <= MaxValueLen {
		return s
	}
	cut := MaxValueLen
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// SanitizeRecord returns a safe copy of r with all tokens/values normalized and
// maps capped at MaxAttrs / MaxMetrics.
func SanitizeRecord(r Record) Record {
	out := Record{
		Component:        SanitizeToken(r.Component),
		Kind:             SanitizeToken(r.Kind),
		Action:           SanitizeToken(r.Action),
		SubjectDigest:    strings.ToLower(strings.TrimSpace(r.SubjectDigest)),
		PolicyDigest:     strings.ToLower(strings.TrimSpace(r.PolicyDigest)),
		PrevDigest:       strings.ToLower(strings.TrimSpace(r.PrevDigest)),
		Seq:              r.Seq,
		ObservedAtUnixMs: max(r.ObservedAtUnixMs, 0),
		Count:            max(r.Count, 0),
	}
	if r.Outcome != "" {
		out.Outcome = SanitizeToken(r.Outcome)
	}
	if r.CodifyTarget != "" {
		out.CodifyTarget = SanitizeToken(r.CodifyTarget)
	}
	if r.Origin != "" {
		out.Origin = SanitizeToken(r.Origin)
	}
	if out.SubjectDigest != "" && !hex64Re.MatchString(out.SubjectDigest) {
		out.SubjectDigest = DigestText(out.SubjectDigest)
	}
	if out.PolicyDigest != "" && !hex64Re.MatchString(out.PolicyDigest) {
		out.PolicyDigest = ""
	}
	if out.PrevDigest != "" && out.PrevDigest != GenesisPrev && !hex64Re.MatchString(out.PrevDigest) {
		out.PrevDigest = ""
	}
	if len(r.Attrs) > 0 {
		out.Attrs = make(map[string]string, min(len(r.Attrs), MaxAttrs))
		for k, v := range r.Attrs {
			if len(out.Attrs) >= MaxAttrs {
				break
			}
			out.Attrs[SanitizeToken(k)] = SanitizeValue(v)
		}
	}
	if len(r.Metrics) > 0 {
		out.Metrics = make(map[string]int64, min(len(r.Metrics), MaxMetrics))
		for k, v := range r.Metrics {
			if len(out.Metrics) >= MaxMetrics {
				break
			}
			out.Metrics[SanitizeToken(k)] = v
		}
	}
	return out
}

// EncodeFariTokens encodes a verified Envelope as Fari UTF-8 byte tokens
// (0xfd00..0xfdff), compatible with fari/stream/v1 and comlink/events.
func EncodeFariTokens(env Envelope) ([]uint16, error) {
	if err := env.Verify(); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxEnvelopeBytes {
		return nil, fmt.Errorf("oversized event envelope (%d)", len(raw))
	}
	tokens := make([]uint16, len(raw))
	for i, b := range raw {
		tokens[i] = FariTextBase + uint16(b)
	}
	return tokens, nil
}

// DecodeFariTokens decodes and strictly verifies a Fari UTF-8 byte token slice.
func DecodeFariTokens(tokens []uint16) (Envelope, error) {
	if len(tokens) == 0 || len(tokens) > MaxEnvelopeBytes {
		return Envelope{}, fmt.Errorf("invalid event token length %d", len(tokens))
	}
	raw := make([]byte, len(tokens))
	for i, t := range tokens {
		if t < FariTextBase || t > FariTextBase+0xff {
			return Envelope{}, fmt.Errorf("event token 0x%04x outside UTF-8 byte range", t)
		}
		raw[i] = byte(t - FariTextBase)
	}
	return UnmarshalStrict(raw)
}

// UnmarshalStrict parses a single verified Envelope rejecting unknown fields
// and trailing data.
func UnmarshalStrict(raw []byte) (Envelope, error) {
	if len(raw) == 0 || len(raw) > MaxEnvelopeBytes {
		return Envelope{}, fmt.Errorf("invalid event payload size %d", len(raw))
	}
	var env Envelope
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&env); err != nil {
		return Envelope{}, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Envelope{}, errors.New("trailing data after event envelope")
	}
	if err := env.Verify(); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

// InferCodifyTarget maps a component/action pair to a default CodifyTarget.
func InferCodifyTarget(component, action string) string {
	c := strings.ToLower(strings.TrimSpace(component))
	a := strings.ToLower(strings.TrimSpace(action))
	switch {
	case c == "taper" || strings.Contains(a, "taper") || strings.Contains(a, "kv_cache"):
		return TargetModelTaper
	case c == "guide" || strings.Contains(a, "guide"):
		return TargetModelGuide
	case c == "fari" || strings.Contains(a, "fari_candidate"):
		return TargetFariDecision
	case c == "quota" || c == "experiment" || strings.Contains(a, "quota") || strings.Contains(a, "bandit"):
		return TargetExperiment
	case c == "optimizer":
		return TargetOptimizer
	case c == "nexum" || c == "comlink" || c == "watchdog" || c == "wake" || c == "mcp":
		return TargetProtocolPolicy
	default:
		return TargetProtocolPolicy
	}
}

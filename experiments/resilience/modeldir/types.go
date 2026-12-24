package modeldir

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/comlink/forum"
)

const (
	inputDigestDomain   = "modeldir.input.v1\x00"
	outputDigestDomain  = "modeldir.output.v1\x00"
	receiptDigestDomain = "modeldir.receipt.v1\x00"
)

// Capability identifies an explicit model execution capability.
type Capability string

const (
	CapChat          Capability = "chat"
	CapJSON          Capability = "json"
	CapSchema        Capability = "schema"
	CapTools         Capability = "tools"
	CapVision        Capability = "vision"
	CapAudio         Capability = "audio"
	CapVideo         Capability = "video"
	CapReasoning     Capability = "reasoning"
	CapDeterministic Capability = "deterministic"
)

// Normalize returns the trimmed, lowercase canonical representation of c.
func (c Capability) Normalize() Capability {
	return Capability(strings.ToLower(strings.TrimSpace(string(c))))
}

// Valid checks that c is non-empty and contains no whitespace or control characters.
func (c Capability) Valid() bool {
	s := string(c)
	if s == "" || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if r <= 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

// FailureDomain captures correlated fault boundaries for fail-closed diverse selection.
// Provider, ServiceEndpoint, ModelFamily, and HostCluster are mandatory for diversity checks.
type FailureDomain struct {
	Provider        string `json:"provider"`
	ServiceEndpoint string `json:"service_endpoint"`
	ModelFamily     string `json:"model_family"`
	HostCluster     string `json:"host_cluster"`
	Region          string `json:"region,omitempty"`
	Wrapper         string `json:"wrapper,omitempty"`
}

// Normalize returns a canonicalized copy of d for comparison and hashing.
func (d FailureDomain) Normalize() FailureDomain {
	return FailureDomain{
		Provider:        normalizeDomainToken(d.Provider),
		ServiceEndpoint: normalizeEndpoint(d.ServiceEndpoint),
		ModelFamily:     normalizeDomainToken(d.ModelFamily),
		HostCluster:     normalizeDomainToken(d.HostCluster),
		Region:          normalizeDomainToken(d.Region),
		Wrapper:         normalizeDomainToken(d.Wrapper),
	}
}

// ValidateForDiversity enforces that all four core diversity axes
// (Provider, ServiceEndpoint, ModelFamily, HostCluster) are non-empty and valid.
func (d FailureDomain) ValidateForDiversity() error {
	rawFields := []struct {
		name string
		val  string
	}{
		{"provider", d.Provider},
		{"service_endpoint", d.ServiceEndpoint},
		{"model_family", d.ModelFamily},
		{"host_cluster", d.HostCluster},
		{"region", d.Region},
		{"wrapper", d.Wrapper},
	}
	for _, f := range rawFields {
		for _, r := range f.val {
			if r < 0x20 || r == 0x7f {
				return fmt.Errorf("%w: invalid control char in %s", ErrIncompleteFailureDomain, f.name)
			}
		}
	}

	n := d.Normalize()
	checks := []struct {
		name string
		val  string
	}{
		{"provider", n.Provider},
		{"service_endpoint", n.ServiceEndpoint},
		{"model_family", n.ModelFamily},
		{"host_cluster", n.HostCluster},
	}
	for _, c := range checks {
		if c.val == "" {
			return fmt.Errorf("%w: missing %s", ErrIncompleteFailureDomain, c.name)
		}
		if hasControlOrSpace(c.val) {
			return fmt.Errorf("%w: invalid %s %q", ErrIncompleteFailureDomain, c.name, c.val)
		}
	}
	if n.Region != "" && hasControlOrSpace(n.Region) {
		return fmt.Errorf("%w: invalid region %q", ErrIncompleteFailureDomain, n.Region)
	}
	if n.Wrapper != "" && hasControlOrSpace(n.Wrapper) {
		return fmt.Errorf("%w: invalid wrapper %q", ErrIncompleteFailureDomain, n.Wrapper)
	}
	return nil
}

// ConflictReasons returns the normalized reasons why d and other fail diversity
// independence. Incomplete failure domains fail closed with an explicit reason.
func (d FailureDomain) ConflictReasons(other FailureDomain) []string {
	if err := d.ValidateForDiversity(); err != nil {
		return []string{"left " + err.Error()}
	}
	if err := other.ValidateForDiversity(); err != nil {
		return []string{"right " + err.Error()}
	}
	a := d.Normalize()
	b := other.Normalize()
	var reasons []string
	if a.Provider == b.Provider {
		reasons = append(reasons, "shared provider: "+a.Provider)
	}
	if a.ServiceEndpoint == b.ServiceEndpoint {
		reasons = append(reasons, "shared service_endpoint: "+a.ServiceEndpoint)
	}
	if a.ModelFamily == b.ModelFamily {
		reasons = append(reasons, "shared model_family: "+a.ModelFamily)
	}
	if a.HostCluster == b.HostCluster {
		reasons = append(reasons, "shared host_cluster: "+a.HostCluster)
	}
	return reasons
}

// ConflictsWith reports whether d and other share any core failure axis
// (Provider, ServiceEndpoint, ModelFamily, HostCluster) or either is incomplete.
func (d FailureDomain) ConflictsWith(other FailureDomain) bool {
	return len(d.ConflictReasons(other)) > 0
}

// ModelRequirement constrains model selection from ModelDirectory.
type ModelRequirement struct {
	Capabilities           []Capability       `json:"capabilities,omitempty"`
	MinContextTokens       int                `json:"min_context_tokens,omitempty"`
	MinMaxOutputTokens     int                `json:"min_max_output_tokens,omitempty"`
	MaxInputPerMillionUSD  *float64           `json:"max_input_per_million_usd,omitempty"`
	MaxOutputPerMillionUSD *float64           `json:"max_output_per_million_usd,omitempty"`
	MaxCostUnits           *uint64            `json:"max_cost_units,omitempty"`
	CostUnit               string             `json:"cost_unit,omitempty"`
	MinAvailability        forum.Availability `json:"min_availability,omitempty"`
	MinSlots               uint32             `json:"min_slots,omitempty"`
	AllowedIssuers         []string           `json:"allowed_issuers,omitempty"`
	IncludeProviders       []string           `json:"include_providers,omitempty"`
	ExcludeProviders       []string           `json:"exclude_providers,omitempty"`
	ExcludeFamilies        []string           `json:"exclude_families,omitempty"`
	ExcludeModelIDs        []string           `json:"exclude_model_ids,omitempty"`
	RequireComlinkIdentity bool               `json:"require_comlink_identity,omitempty"`
}

// MediaInput represents non-text media attached to a Message.
type MediaInput struct {
	Kind     string            `json:"kind"`
	MIMEType string            `json:"mime_type"`
	URI      string            `json:"uri,omitempty"`
	Data     []byte            `json:"data,omitempty"`
	SHA256   string            `json:"sha256,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// Validate checks MediaInput structure and verifies declared SHA256 against inline Data.
func (m MediaInput) Validate() error {
	if strings.TrimSpace(m.Kind) == "" {
		return fmt.Errorf("%w: media kind is required", ErrInvalidInvocation)
	}
	if strings.TrimSpace(m.MIMEType) == "" {
		return fmt.Errorf("%w: media mime_type is required", ErrInvalidInvocation)
	}
	if strings.TrimSpace(m.URI) == "" && len(m.Data) == 0 {
		return fmt.Errorf("%w: media requires uri or inline data", ErrInvalidInvocation)
	}
	if m.SHA256 != "" {
		norm := strings.ToLower(strings.TrimSpace(m.SHA256))
		if !isHexSHA256(norm) {
			return fmt.Errorf("%w: invalid media sha256 %q", ErrInvalidInvocation, m.SHA256)
		}
		if len(m.Data) > 0 {
			sum := sha256.Sum256(m.Data)
			got := hex.EncodeToString(sum[:])
			if got != norm {
				return fmt.Errorf("%w: media sha256 %s != data sha256 %s", ErrDigestMismatch, norm, got)
			}
		}
	}
	return nil
}

// Clone returns a deep copy of MediaInput.
func (m MediaInput) Clone() MediaInput {
	cp := m
	if m.Data != nil {
		cp.Data = bytes.Clone(m.Data)
	}
	if m.Metadata != nil {
		cp.Metadata = make(map[string]string, len(m.Metadata))
		for k, v := range m.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}

// Message is one provider-agnostic conversation turn.
type Message struct {
	Role    string       `json:"role"`
	Name    string       `json:"name,omitempty"`
	Content string       `json:"content,omitempty"`
	Media   []MediaInput `json:"media,omitempty"`
}

// Clone returns a deep copy of Message.
func (m Message) Clone() Message {
	cp := m
	if m.Media != nil {
		cp.Media = make([]MediaInput, len(m.Media))
		for i, med := range m.Media {
			cp.Media[i] = med.Clone()
		}
	}
	return cp
}

// Invocation is the canonical Layer-1 model request submitted to ModelInvoker.
type Invocation struct {
	InvocationID         string            `json:"invocation_id,omitempty"`
	ModelID              string            `json:"model_id"`
	SystemPrompt         string            `json:"system_prompt,omitempty"`
	Messages             []Message         `json:"messages"`
	MaxOutputTokens      int               `json:"max_output_tokens,omitempty"`
	Temperature          *float64          `json:"temperature,omitempty"`
	Seed                 *int64            `json:"seed,omitempty"`
	StopSequences        []string          `json:"stop_sequences,omitempty"`
	ResponseMIMEType     string            `json:"response_mime_type,omitempty"`
	ResponseSchema       json.RawMessage   `json:"response_schema,omitempty"`
	RequiredCapabilities []Capability      `json:"required_capabilities,omitempty"`
	Metadata             map[string]string `json:"metadata,omitempty"`
}

// Validate checks structural and semantic invariants of an Invocation.
func (inv Invocation) Validate() error {
	if len(inv.Messages) == 0 && strings.TrimSpace(inv.SystemPrompt) == "" {
		return fmt.Errorf("%w: at least one message or system_prompt is required", ErrInvalidInvocation)
	}
	if inv.MaxOutputTokens < 0 {
		return fmt.Errorf("%w: max_output_tokens must be >= 0", ErrInvalidInvocation)
	}
	if inv.Temperature != nil {
		t := *inv.Temperature
		if math.IsNaN(t) || math.IsInf(t, 0) || t < 0 {
			return fmt.Errorf("%w: invalid temperature %v", ErrInvalidInvocation, t)
		}
	}
	for i, msg := range inv.Messages {
		role := strings.TrimSpace(msg.Role)
		if role == "" {
			return fmt.Errorf("%w: messages[%d].role is required", ErrInvalidInvocation, i)
		}
		if msg.Content == "" && len(msg.Media) == 0 {
			return fmt.Errorf("%w: messages[%d] requires content or media", ErrInvalidInvocation, i)
		}
		for j, med := range msg.Media {
			if err := med.Validate(); err != nil {
				return fmt.Errorf("messages[%d].media[%d]: %w", i, j, err)
			}
		}
	}
	if len(inv.ResponseSchema) > 0 {
		var parsed any
		if err := json.Unmarshal(inv.ResponseSchema, &parsed); err != nil {
			return fmt.Errorf("%w: invalid response_schema JSON: %v", ErrInvalidInvocation, err)
		}
		if _, isObj := parsed.(map[string]any); !isObj {
			return fmt.Errorf("%w: response_schema must be a JSON object", ErrInvalidInvocation)
		}
	}
	for i, c := range inv.RequiredCapabilities {
		norm := c.Normalize()
		if !norm.Valid() {
			return fmt.Errorf("%w: required_capabilities[%d] %q", ErrInvalidCapability, i, c)
		}
	}
	return nil
}

// Clone returns a deep copy of Invocation.
func (inv Invocation) Clone() Invocation {
	cp := inv
	if inv.Messages != nil {
		cp.Messages = make([]Message, len(inv.Messages))
		for i, m := range inv.Messages {
			cp.Messages[i] = m.Clone()
		}
	}
	if inv.Temperature != nil {
		v := *inv.Temperature
		cp.Temperature = &v
	}
	if inv.Seed != nil {
		v := *inv.Seed
		cp.Seed = &v
	}
	if inv.StopSequences != nil {
		cp.StopSequences = slices.Clone(inv.StopSequences)
	}
	if inv.ResponseSchema != nil {
		cp.ResponseSchema = bytes.Clone(inv.ResponseSchema)
	}
	if inv.RequiredCapabilities != nil {
		cp.RequiredCapabilities = slices.Clone(inv.RequiredCapabilities)
	}
	if inv.Metadata != nil {
		cp.Metadata = make(map[string]string, len(inv.Metadata))
		for k, v := range inv.Metadata {
			cp.Metadata[k] = v
		}
	}
	return cp
}

// TokenUsage tracks token counts and USD cost for a single invocation.
type TokenUsage struct {
	InputTokens       int64   `json:"input_tokens"`
	OutputTokens      int64   `json:"output_tokens"`
	CachedInputTokens int64   `json:"cached_input_tokens,omitempty"`
	ReasoningTokens   int64   `json:"reasoning_tokens,omitempty"`
	TotalTokens       int64   `json:"total_tokens,omitempty"`
	EstimatedCostUSD  float64 `json:"estimated_cost_usd,omitempty"`
}

// Total returns TotalTokens if explicitly set, otherwise InputTokens + OutputTokens.
func (u TokenUsage) Total() int64 {
	if u.TotalTokens > 0 {
		return u.TotalTokens
	}
	return u.InputTokens + u.OutputTokens
}

// Validate verifies token counts and estimated USD cost are non-negative and finite.
func (u TokenUsage) Validate() error {
	if u.InputTokens < 0 || u.OutputTokens < 0 || u.CachedInputTokens < 0 || u.ReasoningTokens < 0 || u.TotalTokens < 0 {
		return fmt.Errorf("%w: negative token count", ErrInvalidReply)
	}
	if u.TotalTokens > 0 && u.TotalTokens < u.InputTokens+u.OutputTokens {
		return fmt.Errorf("%w: total_tokens %d < input+output %d", ErrInvalidReply, u.TotalTokens, u.InputTokens+u.OutputTokens)
	}
	if math.IsNaN(u.EstimatedCostUSD) || math.IsInf(u.EstimatedCostUSD, 0) || u.EstimatedCostUSD < 0 {
		return fmt.Errorf("%w: invalid estimated_cost_usd %v", ErrInvalidReply, u.EstimatedCostUSD)
	}
	return nil
}

// AttestedReply carries a model invocation result bound with SHA-256 digests.
type AttestedReply struct {
	ModelID          string            `json:"model_id"`
	Provider         string            `json:"provider,omitempty"`
	Adapter          string            `json:"adapter"`
	CardDigest       string            `json:"card_digest,omitempty"`
	InputDigest      string            `json:"input_digest"`
	OutputDigest     string            `json:"output_digest"`
	ReceiptDigest    string            `json:"receipt_digest"`
	Text             string            `json:"text"`
	StructuredJSON   json.RawMessage   `json:"structured_json,omitempty"`
	FinishReason     string            `json:"finish_reason,omitempty"`
	Usage            TokenUsage        `json:"usage"`
	Latency          time.Duration     `json:"latency"`
	IssuedAt         time.Time         `json:"issued_at"`
	PeerNumber       string            `json:"peer_number,omitempty"`
	PeerSignature    []byte            `json:"peer_signature,omitempty"`
	RawProviderMeta  map[string]string `json:"raw_provider_meta,omitempty"`
}

// Clone returns a deep copy of AttestedReply.
func (r AttestedReply) Clone() AttestedReply {
	cp := r
	if r.StructuredJSON != nil {
		cp.StructuredJSON = bytes.Clone(r.StructuredJSON)
	}
	if r.PeerSignature != nil {
		cp.PeerSignature = bytes.Clone(r.PeerSignature)
	}
	if r.RawProviderMeta != nil {
		cp.RawProviderMeta = make(map[string]string, len(r.RawProviderMeta))
		for k, v := range r.RawProviderMeta {
			cp.RawProviderMeta[k] = v
		}
	}
	return cp
}

// ModelInvoker is the provider-agnostic invocation contract implemented by
// Layer 3 (AuditedInvoker) and all Layer 4 adapters.
type ModelInvoker interface {
	Invoke(ctx context.Context, inv Invocation) (AttestedReply, error)
}

// CanonicalInputBytes produces deterministic, domain-separated canonical bytes
// over the semantic fields of inv (excluding volatile trace/invocation metadata).
func CanonicalInputBytes(inv Invocation) ([]byte, error) {
	if err := inv.Validate(); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(inputDigestDomain)
	writeLenString(&buf, strings.TrimSpace(inv.ModelID))
	writeLenString(&buf, inv.SystemPrompt)

	writeUint32(&buf, uint32(len(inv.Messages)))
	for _, msg := range inv.Messages {
		writeLenString(&buf, strings.TrimSpace(msg.Role))
		writeLenString(&buf, msg.Name)
		writeLenString(&buf, msg.Content)
		writeUint32(&buf, uint32(len(msg.Media)))
		for _, med := range msg.Media {
			writeLenString(&buf, strings.TrimSpace(med.Kind))
			writeLenString(&buf, strings.TrimSpace(med.MIMEType))
			writeLenString(&buf, strings.TrimSpace(med.URI))
			writeLenBytes(&buf, med.Data)
			writeLenString(&buf, strings.ToLower(strings.TrimSpace(med.SHA256)))
			writeStringMap(&buf, med.Metadata)
		}
	}

	writeUint32(&buf, uint32(inv.MaxOutputTokens))
	if inv.Temperature != nil {
		buf.WriteByte(1)
		t := *inv.Temperature
		if t == 0 {
			t = 0 // normalize -0.0
		}
		writeUint64(&buf, math.Float64bits(t))
	} else {
		buf.WriteByte(0)
	}
	if inv.Seed != nil {
		buf.WriteByte(1)
		writeUint64(&buf, uint64(*inv.Seed))
	} else {
		buf.WriteByte(0)
	}

	writeUint32(&buf, uint32(len(inv.StopSequences)))
	for _, s := range inv.StopSequences {
		writeLenString(&buf, s)
	}
	writeLenString(&buf, strings.ToLower(strings.TrimSpace(inv.ResponseMIMEType)))

	if len(inv.ResponseSchema) > 0 {
		canonSchema, err := canonicalJSONBytes(inv.ResponseSchema)
		if err != nil {
			return nil, fmt.Errorf("%w: canonicalize response_schema: %v", ErrInvalidInvocation, err)
		}
		writeLenBytes(&buf, canonSchema)
	} else {
		writeUint32(&buf, 0)
	}

	caps := normalizeCapabilities(inv.RequiredCapabilities)
	slices.Sort(caps)
	writeUint32(&buf, uint32(len(caps)))
	for _, c := range caps {
		writeLenString(&buf, string(c))
	}

	return buf.Bytes(), nil
}

// InputDigest returns the lowercase hex SHA-256 digest of CanonicalInputBytes(inv).
func InputDigest(inv Invocation) (string, error) {
	b, err := CanonicalInputBytes(inv)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// CanonicalOutputBytes produces deterministic, domain-separated bytes covering
// the reply content (Text, canonicalized StructuredJSON if valid JSON, FinishReason).
func CanonicalOutputBytes(reply AttestedReply) []byte {
	var buf bytes.Buffer
	buf.WriteString(outputDigestDomain)
	writeLenString(&buf, reply.Text)
	if len(reply.StructuredJSON) > 0 {
		if canon, err := canonicalJSONBytes(reply.StructuredJSON); err == nil {
			writeLenBytes(&buf, canon)
		} else {
			writeLenBytes(&buf, reply.StructuredJSON)
		}
	} else {
		writeUint32(&buf, 0)
	}
	writeLenString(&buf, reply.FinishReason)
	return buf.Bytes()
}

// OutputDigest returns the lowercase hex SHA-256 digest of CanonicalOutputBytes(reply).
func OutputDigest(reply AttestedReply) string {
	sum := sha256.Sum256(CanonicalOutputBytes(reply))
	return hex.EncodeToString(sum[:])
}

// CanonicalReceiptBytes produces deterministic, domain-separated bytes binding
// model identity, adapter, card digest, input digest, output digest, usage, and timestamp.
func CanonicalReceiptBytes(reply AttestedReply) []byte {
	var buf bytes.Buffer
	buf.WriteString(receiptDigestDomain)
	writeLenString(&buf, reply.ModelID)
	writeLenString(&buf, reply.Provider)
	writeLenString(&buf, reply.Adapter)
	writeLenString(&buf, reply.CardDigest)
	writeLenString(&buf, reply.InputDigest)
	writeLenString(&buf, reply.OutputDigest)
	writeUint64(&buf, uint64(reply.Usage.InputTokens))
	writeUint64(&buf, uint64(reply.Usage.OutputTokens))
	writeUint64(&buf, uint64(reply.Usage.CachedInputTokens))
	writeUint64(&buf, uint64(reply.Usage.ReasoningTokens))
	writeUint64(&buf, uint64(reply.Usage.Total()))
	cost := reply.Usage.EstimatedCostUSD
	if cost == 0 {
		cost = 0
	}
	writeUint64(&buf, math.Float64bits(cost))
	if !reply.IssuedAt.IsZero() {
		writeLenString(&buf, reply.IssuedAt.UTC().Format(time.RFC3339Nano))
	} else {
		writeLenString(&buf, "")
	}
	writeLenString(&buf, reply.PeerNumber)
	return buf.Bytes()
}

// ReceiptDigest returns the lowercase hex SHA-256 digest of CanonicalReceiptBytes(reply).
func ReceiptDigest(reply AttestedReply) string {
	sum := sha256.Sum256(CanonicalReceiptBytes(reply))
	return hex.EncodeToString(sum[:])
}

// ComputeReplyDigests validates inv and reply.Usage and populates InputDigest,
// OutputDigest, and ReceiptDigest on reply.
func ComputeReplyDigests(inv Invocation, reply *AttestedReply) error {
	if reply == nil {
		return fmt.Errorf("%w: nil reply", ErrInvalidReply)
	}
	if err := reply.Usage.Validate(); err != nil {
		return err
	}
	inDig, err := InputDigest(inv)
	if err != nil {
		return err
	}
	reply.InputDigest = inDig
	reply.OutputDigest = OutputDigest(*reply)
	reply.ReceiptDigest = ReceiptDigest(*reply)
	return nil
}

// VerifyReplyDigests recomputes InputDigest, OutputDigest, and ReceiptDigest and
// fails closed if any digest is missing or mismatched.
func VerifyReplyDigests(inv Invocation, reply AttestedReply) error {
	if err := reply.Usage.Validate(); err != nil {
		return err
	}
	wantIn, err := InputDigest(inv)
	if err != nil {
		return err
	}
	if reply.InputDigest != wantIn {
		return fmt.Errorf("%w: input_digest %q != want %q", ErrDigestMismatch, reply.InputDigest, wantIn)
	}
	wantOut := OutputDigest(reply)
	if reply.OutputDigest != wantOut {
		return fmt.Errorf("%w: output_digest %q != want %q", ErrDigestMismatch, reply.OutputDigest, wantOut)
	}
	wantReceipt := ReceiptDigest(reply)
	if reply.ReceiptDigest != wantReceipt {
		return fmt.Errorf("%w: receipt_digest %q != want %q", ErrDigestMismatch, reply.ReceiptDigest, wantReceipt)
	}
	return nil
}

func normalizeDomainToken(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func normalizeEndpoint(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	u, err := url.Parse(s)
	if err == nil && u.Scheme != "" && u.Host != "" {
		u.Scheme = strings.ToLower(u.Scheme)
		u.Host = strings.ToLower(u.Host)
		if u.Path != "/" {
			u.Path = strings.TrimRight(u.Path, "/")
		}
		return u.String()
	}
	return strings.ToLower(strings.TrimRight(s, "/"))
}

func hasControlOrSpace(s string) bool {
	for _, r := range s {
		if r <= 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func normalizeCapabilities(in []Capability) []Capability {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[Capability]struct{}, len(in))
	out := make([]Capability, 0, len(in))
	for _, c := range in {
		norm := c.Normalize()
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out
}

func decodeStrictJSON(r io.Reader, dst any) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("unexpected trailing JSON content")
		}
		return err
	}
	return nil
}

func canonicalJSONBytes(raw json.RawMessage) ([]byte, error) {
	var v any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("unexpected trailing JSON content")
		}
		return nil, err
	}
	return json.Marshal(v)
}

func isHexSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

func writeUint32(buf *bytes.Buffer, v uint32) {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	buf.Write(b[:])
}

func writeUint64(buf *bytes.Buffer, v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	buf.Write(b[:])
}

func writeLenBytes(buf *bytes.Buffer, b []byte) {
	writeUint32(buf, uint32(len(b)))
	buf.Write(b)
}

func writeLenString(buf *bytes.Buffer, s string) {
	writeUint32(buf, uint32(len(s)))
	buf.WriteString(s)
}

func writeStringMap(buf *bytes.Buffer, m map[string]string) {
	writeUint32(buf, uint32(len(m)))
	if len(m) == 0 {
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		writeLenString(buf, k)
		writeLenString(buf, m[k])
	}
}

package fari

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// Protocol identifies the opt-in versioned Fari control conversation profile.
	Protocol = "nectere/resilience/ctrl/v1"

	grantSignDomain = "nectere/resilience/ctrl/v1/grant"

	maxIdentLen = 128
	maxScopeLen = 255
	maxScopes   = 256
)

// ProtocolDigest returns the domain-separated SHA-256 bundle digest pinned
// into fari/wire/stream.NewV1 for Protocol.
func ProtocolDigest() string {
	return nex.Hash(Protocol)
}

// ParentRef binds a control session to its supervising parent swarm, task, and session.
type ParentRef struct {
	ParentSwarmID   string `json:"parent_swarm_id"`
	ParentTaskName  string `json:"parent_task_name"`
	ParentSessionID string `json:"parent_session_id"`
}

// Validate enforces that all parent reference components are present and well-formed.
func (p ParentRef) Validate() error {
	if !validTokenIdent(p.ParentSwarmID, maxIdentLen) ||
		!validTokenIdent(p.ParentTaskName, maxIdentLen) ||
		!validTokenIdent(p.ParentSessionID, maxIdentLen) {
		return fmt.Errorf("%w: invalid parent reference", ErrParentMismatch)
	}
	return nil
}

// Limits defines strict per-session call, frame, byte, token, and scope budgets.
type Limits struct {
	MaxCalls      uint64   `json:"max_calls"`
	MaxFrames     uint64   `json:"max_frames"`
	MaxBytes      uint64   `json:"max_bytes"`
	MaxTokens     uint64   `json:"max_tokens"`
	AllowedScopes []string `json:"allowed_scopes"`
}

// Validate enforces positive numeric budgets and valid, non-empty, unique AllowedScopes.
func (l Limits) Validate() error {
	if l.MaxCalls == 0 || l.MaxFrames == 0 || l.MaxBytes == 0 || l.MaxTokens == 0 {
		return fmt.Errorf("%w: all numeric limits must be > 0", ErrInvalidLimits)
	}
	if len(l.AllowedScopes) == 0 || len(l.AllowedScopes) > maxScopes {
		return fmt.Errorf("%w: allowed_scopes must have 1..%d entries", ErrInvalidLimits, maxScopes)
	}
	seen := make(map[string]struct{}, len(l.AllowedScopes))
	for _, s := range l.AllowedScopes {
		if !validScope(s) {
			return fmt.Errorf("%w: invalid scope %q", ErrInvalidLimits, s)
		}
		if _, dup := seen[s]; dup {
			return fmt.Errorf("%w: duplicate scope %q", ErrInvalidLimits, s)
		}
		seen[s] = struct{}{}
	}
	return nil
}

// Clone returns an independent deep copy of l.
func (l Limits) Clone() Limits {
	cp := l
	cp.AllowedScopes = slices.Clone(l.AllowedScopes)
	return cp
}

// Equal reports whether a and b define identical numeric bounds and scope sets.
func (l Limits) Equal(other Limits) bool {
	if l.MaxCalls != other.MaxCalls || l.MaxFrames != other.MaxFrames ||
		l.MaxBytes != other.MaxBytes || l.MaxTokens != other.MaxTokens ||
		len(l.AllowedScopes) != len(other.AllowedScopes) {
		return false
	}
	a := slices.Clone(l.AllowedScopes)
	b := slices.Clone(other.AllowedScopes)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// AllowsScope reports whether scope is explicitly authorized by AllowedScopes.
func (l Limits) AllowsScope(scope string) bool {
	return scope != "" && slices.Contains(l.AllowedScopes, scope)
}

// ControlBinding captures the strict identity, causal, temporal, and budget
// parameters bound into every control session and turn.
type ControlBinding struct {
	Protocol      string    `json:"protocol"`
	Principal     string    `json:"principal"`
	PeerPrincipal string    `json:"peer_principal"`
	SessionID     string    `json:"session_id"`
	Generation    uint64    `json:"generation"`
	Seq           uint64    `json:"seq"`
	Parent        ParentRef `json:"parent"`
	Expiry        time.Time `json:"expiry"`
	Limits        Limits    `json:"limits"`
}

// Validate checks static structural invariants of the binding without checking
// wall-clock expiry.
func (b ControlBinding) Validate() error {
	if b.Protocol != Protocol {
		return fmt.Errorf("%w: got %q, want %q", ErrWrongProtocol, b.Protocol, Protocol)
	}
	if !validTokenIdent(b.Principal, maxIdentLen) || !validTokenIdent(b.PeerPrincipal, maxIdentLen) {
		return fmt.Errorf("%w: invalid principal or peer_principal", ErrPrincipalMismatch)
	}
	if b.Principal == b.PeerPrincipal {
		return fmt.Errorf("%w: principal cannot equal peer_principal", ErrPrincipalMismatch)
	}
	if !validTokenIdent(b.SessionID, maxIdentLen) {
		return fmt.Errorf("%w: invalid session_id", ErrInvalidBinding)
	}
	if b.Generation < 1 {
		return ErrInvalidGeneration
	}
	if err := b.Parent.Validate(); err != nil {
		return err
	}
	if b.Expiry.IsZero() {
		return fmt.Errorf("%w: expiry must be non-zero UTC time", ErrInvalidBinding)
	}
	if err := b.Limits.Validate(); err != nil {
		return err
	}
	return nil
}

// ValidateAt validates the binding and enforces that now < Expiry (UTC).
func (b ControlBinding) ValidateAt(now time.Time) error {
	if err := b.Validate(); err != nil {
		return err
	}
	if isExpired(now, b.Expiry) {
		return ErrBindingExpired
	}
	return nil
}

// Clone returns a deep-copied binding with Expiry normalized to UTC.
func (b ControlBinding) Clone() ControlBinding {
	cp := b
	cp.Expiry = b.Expiry.UTC()
	cp.Limits = b.Limits.Clone()
	return cp
}

// PeerBinding returns the symmetric ControlBinding from the peer's perspective
// (swapping Principal and PeerPrincipal while preserving all other fields).
func (b ControlBinding) PeerBinding() ControlBinding {
	cp := b.Clone()
	cp.Principal, cp.PeerPrincipal = cp.PeerPrincipal, cp.Principal
	return cp
}

// ControlGrant is an authority-signed capability binding a ControlBinding to a
// specific presenter's Nexum public signing key to block unauthorized forwarding.
type ControlGrant struct {
	Protocol   string         `json:"protocol"`
	Binding    ControlBinding `json:"binding"`
	SubjectKey nex.Public     `json:"subject_key"`
	Issuer     nex.Public     `json:"issuer"`
	Signature  []byte         `json:"signature"`
}

func (g ControlGrant) unsigned() ControlGrant {
	cp := g
	cp.Binding = g.Binding.Clone()
	cp.Signature = nil
	return cp
}

// MintGrant signs a ControlGrant using issuer for subjectPub and binding.
func MintGrant(issuer nex.Identity, binding ControlBinding, subjectPub nex.Public) (ControlGrant, error) {
	if err := binding.Validate(); err != nil {
		return ControlGrant{}, err
	}
	if subjectPub.Validate() != nil {
		return ControlGrant{}, fmt.Errorf("%w: invalid subject public key", ErrInvalidGrant)
	}
	issuerPub, err := issuer.Public()
	if err != nil {
		return ControlGrant{}, fmt.Errorf("%w: %v", ErrInvalidGrant, err)
	}
	g := ControlGrant{
		Protocol:   Protocol,
		Binding:    binding.Clone(),
		SubjectKey: subjectPub,
		Issuer:     issuerPub,
	}
	g.Signature = nex.Sign(issuer, grantSignDomain, g.unsigned())
	if g.Signature == nil {
		return ControlGrant{}, ErrInvalidGrant
	}
	return g, nil
}

// Verify checks the grant signature, issuer pin, subject key binding against the
// presenting peer's Fari author key, expiry at now, and exact binding match.
func (g ControlGrant) Verify(expectedIssuer, presenterAuthor nex.Public, expectedBinding ControlBinding, now time.Time) error {
	if g.Protocol != Protocol {
		return fmt.Errorf("%w: grant protocol %q", ErrWrongProtocol, g.Protocol)
	}
	if expectedIssuer.Validate() != nil || g.Issuer.Validate() != nil || g.Issuer.ID() != expectedIssuer.ID() {
		return fmt.Errorf("%w: unexpected grant issuer", ErrInvalidGrant)
	}
	if g.SubjectKey.Validate() != nil || presenterAuthor.Validate() != nil {
		return fmt.Errorf("%w: invalid presenter key", ErrInvalidGrant)
	}
	if g.SubjectKey.ID() != presenterAuthor.ID() {
		return fmt.Errorf("%w: grant subject %s does not match presenter %s", ErrUnauthorizedForward, g.SubjectKey.ID(), presenterAuthor.ID())
	}
	if err := g.Binding.ValidateAt(now); err != nil {
		return err
	}
	if err := expectedBinding.ValidateAt(now); err != nil {
		return err
	}
	if g.Binding.Principal != expectedBinding.Principal || g.Binding.PeerPrincipal != expectedBinding.PeerPrincipal {
		return fmt.Errorf("%w: grant principal (%s->%s) != expected (%s->%s)",
			ErrUnauthorizedForward, g.Binding.Principal, g.Binding.PeerPrincipal, expectedBinding.Principal, expectedBinding.PeerPrincipal)
	}
	if g.Binding.SessionID != expectedBinding.SessionID {
		return ErrSessionMismatch
	}
	if g.Binding.Generation < expectedBinding.Generation {
		return ErrStaleGeneration
	}
	if g.Binding.Generation > expectedBinding.Generation {
		return ErrFutureGeneration
	}
	if g.Binding.Parent != expectedBinding.Parent {
		return ErrParentMismatch
	}
	if !g.Binding.Expiry.UTC().Equal(expectedBinding.Expiry.UTC()) {
		return ErrExpiryMismatch
	}
	if !g.Binding.Limits.Equal(expectedBinding.Limits) {
		return ErrLimitsMismatch
	}
	if err := nex.Verify(g.Issuer, grantSignDomain, g.unsigned(), g.Signature); err != nil {
		return fmt.Errorf("%w: signature verification failed", ErrInvalidGrant)
	}
	return nil
}

// Clone returns an independent copy of g.
func (g *ControlGrant) Clone() *ControlGrant {
	if g == nil {
		return nil
	}
	cp := *g
	cp.Binding = g.Binding.Clone()
	cp.SubjectKey.Signing = slices.Clone(g.SubjectKey.Signing)
	cp.SubjectKey.Encryption = slices.Clone(g.SubjectKey.Encryption)
	cp.Issuer.Signing = slices.Clone(g.Issuer.Signing)
	cp.Issuer.Encryption = slices.Clone(g.Issuer.Encryption)
	cp.Signature = slices.Clone(g.Signature)
	return &cp
}

// GenerationFence tracks highest admitted generations across control sessions
// to reject stale or replayed generations for a (parent, principal, peer) tuple.
type GenerationFence struct {
	mu   sync.Mutex
	high map[string]uint64
}

// NewGenerationFence creates an empty generation fence.
func NewGenerationFence() *GenerationFence {
	return &GenerationFence{high: make(map[string]uint64)}
}

func fenceKey(b ControlBinding) string {
	return nex.Hash([]string{
		Protocol,
		b.Parent.ParentSwarmID,
		b.Parent.ParentTaskName,
		b.Parent.ParentSessionID,
		b.Principal,
		b.PeerPrincipal,
	})
}

// Admit verifies that b.Generation is strictly greater than any retired/admitted
// generation for the same parent/principal pair (when strictly monotonic) or
// equals the active generation if not yet retired. Call Retire when a generation ends.
func (f *GenerationFence) Admit(b ControlBinding) error {
	if f == nil {
		return nil
	}
	if b.Generation < 1 {
		return ErrInvalidGeneration
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	k := fenceKey(b)
	if minGen, ok := f.high[k]; ok && b.Generation <= minGen {
		return fmt.Errorf("%w: generation %d <= fenced %d", ErrGenerationFenced, b.Generation, minGen)
	}
	return nil
}

// Retire fences all generations <= b.Generation so future sessions must advance.
func (f *GenerationFence) Retire(b ControlBinding) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	k := fenceKey(b)
	if b.Generation > f.high[k] {
		f.high[k] = b.Generation
	}
}

func isExpired(now, expiry time.Time) bool {
	return expiry.IsZero() || !now.UTC().Before(expiry.UTC())
}

func validTokenIdent(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen || !utf8.ValidString(s) || strings.TrimSpace(s) != s {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x21 || c == 0x7f {
			return false
		}
	}
	return true
}

func validScope(s string) bool {
	return validTokenIdent(s, maxScopeLen)
}

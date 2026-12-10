// Package execauth provides cryptographic member-scoped ephemeral HMAC-SHA256
// bearer token minting, constant-time verification, key rotation, and
// revocation for NC-2 Style #3 executable agents.
//
// Tokens are bound to (swarm_id, member_name, role, public_id, exp) using
// domain-separated HMAC-SHA256 so Style #3 executable sidecars authenticate as
// a single least-privilege swarm member without ever receiving the host
// sidecar's master bearer token or global HMAC key.
package execauth

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
)

const (
	// TokenVersion is the current wire/claims schema version.
	TokenVersion = 1

	// TokenPrefix identifies NC-2 executable agent bearer tokens.
	TokenPrefix = "nexexec1"

	// macDomain separates NC-2 exec token MACs from other HMAC usages
	// (such as activeconv's nectere-caller/v1 PreToolUse stamps).
	macDomain = "nectere-exec-token/v1|"

	// MinKeyBytes is the minimum secret key length accepted by NewIssuer/RotateKey.
	MinKeyBytes = 16

	// DefaultTTL is used when MintRequest.TTL is zero.
	DefaultTTL = 15 * time.Minute

	// MaxTTL caps ephemeral exec token lifetime.
	MaxTTL = 24 * time.Hour

	// DefaultClockSkew bounds small local clock jitter during exp/iat checks.
	DefaultClockSkew = 5 * time.Second

	// HeaderExecToken is the dedicated HTTP header for Style #3 exec tokens.
	HeaderExecToken = "X-Nectere-Exec-Token"

	// EnvExecToken is the subprocess environment variable carrying a minted token.
	EnvExecToken = "NECTERE_EXEC_TOKEN"
)

var (
	// ErrMissingKey is returned when an issuer is initialized or rotated with an empty or too-short secret.
	ErrMissingKey = errors.New("execauth: signing key must be at least 16 bytes")
	// ErrInvalidClaims is returned when required member-binding claims or TTL bounds are invalid.
	ErrInvalidClaims = errors.New("execauth: invalid token claims")
	// ErrMalformedToken is returned when the bearer token wire format or base64 encoding is invalid.
	ErrMalformedToken = errors.New("execauth: malformed token")
	// ErrUnsupportedVersion is returned when the token version is unrecognized.
	ErrUnsupportedVersion = errors.New("execauth: unsupported token version")
	// ErrInvalidSignature is returned when HMAC-SHA256 verification fails.
	ErrInvalidSignature = errors.New("execauth: invalid token signature")
	// ErrTokenExpired is returned when the token's exp timestamp has passed.
	ErrTokenExpired = errors.New("execauth: token expired")
	// ErrTokenNotYetValid is returned when the token's iat timestamp is in the future beyond clock skew.
	ErrTokenNotYetValid = errors.New("execauth: token not yet valid")
	// ErrTokenRevoked is returned when the token ID, member, generation, or swarm has been revoked.
	ErrTokenRevoked = errors.New("execauth: token revoked")
	// ErrScopeMismatch is returned when verified claims do not match expected member scope.
	ErrScopeMismatch = errors.New("execauth: token scope mismatch")
)

// Claims defines the cryptographically authenticated member-scoped payload of
// an NC-2 executable agent bearer token.
type Claims struct {
	Version        int    `json:"v"`
	TokenID        string `json:"jti"`
	SwarmID        string `json:"swarm_id"`
	MemberName     string `json:"member_name"`
	Role           string `json:"role"`
	PublicID       string `json:"public_id"`
	ConversationID string `json:"conv_id,omitempty"`
	IssuedAt       int64  `json:"iat"`
	ExpiresAt      int64  `json:"exp"`
	Generation     uint64 `json:"gen,omitempty"`
}

// Validate checks that all mandatory member-binding and temporal invariants hold.
func (c Claims) Validate() error {
	if c.Version != TokenVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, c.Version)
	}
	if strings.TrimSpace(c.TokenID) == "" ||
		strings.TrimSpace(c.SwarmID) == "" ||
		strings.TrimSpace(c.MemberName) == "" ||
		strings.TrimSpace(c.Role) == "" ||
		strings.TrimSpace(c.PublicID) == "" {
		return fmt.Errorf("%w: token_id, swarm_id, member_name, role, and public_id are required", ErrInvalidClaims)
	}
	if hasControlChars(c.SwarmID) || hasControlChars(c.MemberName) || hasControlChars(c.Role) || hasControlChars(c.PublicID) {
		return fmt.Errorf("%w: control characters not permitted in claims", ErrInvalidClaims)
	}
	if c.IssuedAt <= 0 || c.ExpiresAt <= 0 || c.ExpiresAt < c.IssuedAt {
		return fmt.Errorf("%w: invalid iat/exp timestamps", ErrInvalidClaims)
	}
	if c.ExpiresAt-c.IssuedAt > int64(MaxTTL/time.Second) {
		return fmt.Errorf("%w: lifetime exceeds max TTL (%s)", ErrInvalidClaims, MaxTTL)
	}
	return nil
}

// MintRequest specifies the member identity and lifetime for a minted token.
type MintRequest struct {
	SwarmID        string
	MemberName     string
	Role           string
	PublicID       string
	ConversationID string
	TTL            time.Duration
	Generation     uint64
}

// Issuer mints and verifies member-scoped NC-2 HMAC-SHA256 bearer tokens with
// constant-time MAC checks, key rotation grace windows, and fine-grained
// token / member / generation / swarm revocation.
type Issuer struct {
	mu                sync.RWMutex
	primaryKey        []byte
	previousKey       []byte
	previousExpiresAt time.Time
	now               func() time.Time
	clockSkew         time.Duration

	revokedTokens      map[string]time.Time
	revokedMembers     map[string]bool
	revokedSwarms      map[string]bool
	memberMinGen       map[string]uint64
	memberMaxIssuedGen map[string]uint64
}

// NewIssuer constructs a fail-closed Issuer backed by primaryKey.
func NewIssuer(primaryKey string) (*Issuer, error) {
	return NewIssuerWithClock(primaryKey, nil)
}

// NewIssuerWithClock constructs an Issuer with an optional custom clock for deterministic testing.
func NewIssuerWithClock(primaryKey string, now func() time.Time) (*Issuer, error) {
	key := strings.TrimSpace(primaryKey)
	if len(key) < MinKeyBytes {
		return nil, ErrMissingKey
	}
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &Issuer{
		primaryKey:         []byte(key),
		now:                now,
		clockSkew:          DefaultClockSkew,
		revokedTokens:      make(map[string]time.Time),
		revokedMembers:     make(map[string]bool),
		revokedSwarms:      make(map[string]bool),
		memberMinGen:       make(map[string]uint64),
		memberMaxIssuedGen: make(map[string]uint64),
	}, nil
}

// SetClockSkew configures the allowed clock skew during exp/iat checks (negative values clamp to 0).
func (i *Issuer) SetClockSkew(d time.Duration) {
	if i == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	i.mu.Lock()
	i.clockSkew = d
	i.mu.Unlock()
}

// RotateKey promotes newPrimaryKey to primary and retains the prior primary key
// as a verification-only fallback for grace duration (or clears fallback if grace <= 0).
func (i *Issuer) RotateKey(newPrimaryKey string, grace time.Duration) error {
	if i == nil {
		return ErrMissingKey
	}
	key := strings.TrimSpace(newPrimaryKey)
	if len(key) < MinKeyBytes {
		return ErrMissingKey
	}
	i.mu.Lock()
	defer i.mu.Unlock()

	if grace > 0 && len(i.primaryKey) > 0 && !bytes.Equal(i.primaryKey, []byte(key)) {
		i.previousKey = append([]byte(nil), i.primaryKey...)
		i.previousExpiresAt = i.now().UTC().Add(grace)
	} else {
		i.previousKey = nil
		i.previousExpiresAt = time.Time{}
	}
	i.primaryKey = []byte(key)
	return nil
}

// SetPreviousKey explicitly configures a prior verification key with a hard
// expiration (mirroring RuntimeInfo.PreviousToken / PreviousTokenExpiresAt).
// Passing an empty key or zero expiration clears the fallback key (fail closed).
func (i *Issuer) SetPreviousKey(prevKey string, expiresAt time.Time) {
	if i == nil {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	trimmed := strings.TrimSpace(prevKey)
	if len(trimmed) < MinKeyBytes || expiresAt.IsZero() {
		i.previousKey = nil
		i.previousExpiresAt = time.Time{}
		return
	}
	i.previousKey = []byte(trimmed)
	i.previousExpiresAt = expiresAt.UTC()
}

// ExecConvID returns the canonical synthetic conversation ID for a Style #3
// executable member ("exec:<swarm_id>:<member_name>").
func ExecConvID(swarmID, memberName string) string {
	s := strings.TrimSpace(swarmID)
	m := strings.TrimSpace(memberName)
	if s == "" || m == "" {
		return ""
	}
	return "exec:" + s + ":" + m
}

func prepareMintRequest(req MintRequest) (swarmID, memberName, role, publicID, convID string, ttl time.Duration, err error) {
	if hasControlChars(req.SwarmID) || hasControlChars(req.MemberName) || hasControlChars(req.Role) || hasControlChars(req.PublicID) || hasControlChars(req.ConversationID) {
		return "", "", "", "", "", 0, fmt.Errorf("%w: control characters not permitted in claims", ErrInvalidClaims)
	}
	swarmID = strings.TrimSpace(req.SwarmID)
	memberName = strings.TrimSpace(req.MemberName)
	role = strings.TrimSpace(req.Role)
	publicID = strings.TrimSpace(req.PublicID)
	convID = strings.TrimSpace(req.ConversationID)
	if swarmID == "" || memberName == "" || role == "" || publicID == "" {
		return "", "", "", "", "", 0, fmt.Errorf("%w: swarm_id, member_name, role, and public_id are required", ErrInvalidClaims)
	}
	if convID == "" {
		convID = ExecConvID(swarmID, memberName)
	}
	if req.Generation >= math.MaxUint64-1 {
		return "", "", "", "", "", 0, fmt.Errorf("%w: generation out of range", ErrInvalidClaims)
	}
	ttl = req.TTL
	if ttl == 0 {
		ttl = DefaultTTL
	}
	if ttl < time.Second || ttl > MaxTTL {
		return "", "", "", "", "", 0, fmt.Errorf("%w: ttl %s must be between 1s and %s", ErrInvalidClaims, ttl, MaxTTL)
	}
	return swarmID, memberName, role, publicID, convID, ttl, nil
}

// Mint creates and signs a member-scoped ephemeral bearer token.
func (i *Issuer) Mint(req MintRequest) (string, Claims, error) {
	if i == nil {
		return "", Claims{}, ErrMissingKey
	}
	swarmID, memberName, role, publicID, convID, ttl, err := prepareMintRequest(req)
	if err != nil {
		return "", Claims{}, err
	}

	jti, err := newTokenID()
	if err != nil {
		return "", Claims{}, fmt.Errorf("execauth: generate token id: %w", err)
	}

	i.mu.Lock()
	if len(i.primaryKey) < MinKeyBytes {
		i.mu.Unlock()
		return "", Claims{}, ErrMissingKey
	}
	if i.revokedSwarms[swarmID] {
		i.mu.Unlock()
		return "", Claims{}, fmt.Errorf("%w: swarm %q is revoked", ErrTokenRevoked, swarmID)
	}
	mk := memberKey(swarmID, memberName)
	if i.revokedMembers[mk] {
		i.mu.Unlock()
		return "", Claims{}, fmt.Errorf("%w: member %q in swarm %q is revoked", ErrTokenRevoked, memberName, swarmID)
	}
	minGen := i.memberMinGen[mk]
	gen := req.Generation
	if gen == 0 {
		gen = minGen
	} else if gen < minGen {
		i.mu.Unlock()
		return "", Claims{}, fmt.Errorf("%w: requested generation %d < minimum generation %d", ErrTokenRevoked, gen, minGen)
	}
	if gen > i.memberMaxIssuedGen[mk] {
		i.memberMaxIssuedGen[mk] = gen
	}
	now := i.now().UTC()
	keyCopy := append([]byte(nil), i.primaryKey...)
	i.mu.Unlock()

	claims := Claims{
		Version:        TokenVersion,
		TokenID:        jti,
		SwarmID:        swarmID,
		MemberName:     memberName,
		Role:           role,
		PublicID:       publicID,
		ConversationID: convID,
		IssuedAt:       now.Unix(),
		ExpiresAt:      now.Add(ttl).Unix(),
		Generation:     gen,
	}
	if err := claims.Validate(); err != nil {
		return "", Claims{}, err
	}
	tok, err := encodeAndSign(keyCopy, claims)
	if err != nil {
		return "", Claims{}, err
	}
	return tok, claims, nil
}

// RotateMember atomically advances a member's minimum token generation strictly
// above every previously issued generation for that member (immediately
// revoking all previously minted tokens, even within the same second or when
// minted with an explicit high Generation), clears any prior member-level
// revocation flag, and mints a fresh bearer token at the new generation.
func (i *Issuer) RotateMember(req MintRequest) (string, Claims, error) {
	if i == nil {
		return "", Claims{}, ErrMissingKey
	}
	swarmID, memberName, role, publicID, convID, ttl, err := prepareMintRequest(req)
	if err != nil {
		return "", Claims{}, err
	}
	jti, err := newTokenID()
	if err != nil {
		return "", Claims{}, fmt.Errorf("execauth: generate token id: %w", err)
	}

	i.mu.Lock()
	if len(i.primaryKey) < MinKeyBytes {
		i.mu.Unlock()
		return "", Claims{}, ErrMissingKey
	}
	if i.revokedSwarms[swarmID] {
		i.mu.Unlock()
		return "", Claims{}, fmt.Errorf("%w: swarm %q is revoked", ErrTokenRevoked, swarmID)
	}
	mk := memberKey(swarmID, memberName)
	highest := i.memberMinGen[mk]
	if i.memberMaxIssuedGen[mk] > highest {
		highest = i.memberMaxIssuedGen[mk]
	}
	nextGen := highest + 1
	if req.Generation > nextGen {
		nextGen = req.Generation
	}
	now := i.now().UTC()
	claims := Claims{
		Version:        TokenVersion,
		TokenID:        jti,
		SwarmID:        swarmID,
		MemberName:     memberName,
		Role:           role,
		PublicID:       publicID,
		ConversationID: convID,
		IssuedAt:       now.Unix(),
		ExpiresAt:      now.Add(ttl).Unix(),
		Generation:     nextGen,
	}
	if err := claims.Validate(); err != nil {
		i.mu.Unlock()
		return "", Claims{}, err
	}
	i.memberMinGen[mk] = nextGen
	i.memberMaxIssuedGen[mk] = nextGen
	delete(i.revokedMembers, mk)
	keyCopy := append([]byte(nil), i.primaryKey...)
	i.mu.Unlock()

	tok, err := encodeAndSign(keyCopy, claims)
	if err != nil {
		return "", Claims{}, err
	}
	return tok, claims, nil
}

// RevokeToken revokes a single token by its jti until expiresAt (or now+MaxTTL if zero).
func (i *Issuer) RevokeToken(tokenID string, expiresAt time.Time) {
	if i == nil {
		return
	}
	id := strings.TrimSpace(tokenID)
	if id == "" {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if expiresAt.IsZero() {
		expiresAt = i.now().UTC().Add(MaxTTL)
	}
	i.revokedTokens[id] = expiresAt.UTC()
}

// RevokeMember immediately invalidates all currently issued tokens for
// (swarmID, memberName) and blocks new mints until RotateMember is called.
func (i *Issuer) RevokeMember(swarmID, memberName string) {
	if i == nil {
		return
	}
	mk := memberKey(strings.TrimSpace(swarmID), strings.TrimSpace(memberName))
	if mk == "" {
		return
	}
	i.mu.Lock()
	highest := i.memberMinGen[mk]
	if i.memberMaxIssuedGen[mk] > highest {
		highest = i.memberMaxIssuedGen[mk]
	}
	floor := highest + 1
	i.revokedMembers[mk] = true
	i.memberMinGen[mk] = floor
	i.memberMaxIssuedGen[mk] = floor
	i.mu.Unlock()
}

// RevokeSwarm immediately revokes all tokens bound to swarmID (e.g., on swarm
// completion or pruning) and blocks further mints for that swarm.
func (i *Issuer) RevokeSwarm(swarmID string) {
	if i == nil {
		return
	}
	s := strings.TrimSpace(swarmID)
	if s == "" {
		return
	}
	i.mu.Lock()
	i.revokedSwarms[s] = true
	i.mu.Unlock()
}

// PruneExpiredRevocations drops expired per-jti revocation entries to bound memory.
func (i *Issuer) PruneExpiredRevocations() int {
	if i == nil {
		return 0
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	cutoff := i.now().UTC().Add(-i.clockSkew)
	pruned := 0
	for jti, exp := range i.revokedTokens {
		if !exp.IsZero() && exp.Before(cutoff) {
			delete(i.revokedTokens, jti)
			pruned++
		}
	}
	return pruned
}

// Verify parses, authenticates (constant-time HMAC-SHA256), validates claims
// and temporal bounds, and enforces revocations. Fails closed on any defect.
func (i *Issuer) Verify(token string) (Claims, error) {
	if i == nil {
		return Claims{}, ErrMissingKey
	}
	encodedPayload, rawPayload, rawSig, err := splitAndDecodeToken(token)
	if err != nil {
		return Claims{}, err
	}

	i.mu.RLock()
	primaryKey := append([]byte(nil), i.primaryKey...)
	var prevKey []byte
	if len(i.previousKey) >= MinKeyBytes && !i.previousExpiresAt.IsZero() && i.now().UTC().Before(i.previousExpiresAt) {
		prevKey = append([]byte(nil), i.previousKey...)
	}
	now := i.now().UTC()
	skew := i.clockSkew
	i.mu.RUnlock()

	if len(primaryKey) < MinKeyBytes {
		return Claims{}, ErrMissingKey
	}
	if !verifyMACConstantTime(primaryKey, encodedPayload, rawSig) {
		if len(prevKey) == 0 || !verifyMACConstantTime(prevKey, encodedPayload, rawSig) {
			return Claims{}, ErrInvalidSignature
		}
	}

	claims, err := parseClaimsStrict(rawPayload)
	if err != nil {
		return Claims{}, err
	}
	if err := checkTemporalBounds(claims, now, skew); err != nil {
		return Claims{}, err
	}

	i.mu.RLock()
	defer i.mu.RUnlock()
	if i.revokedSwarms[claims.SwarmID] {
		return Claims{}, fmt.Errorf("%w: swarm revoked", ErrTokenRevoked)
	}
	if _, rev := i.revokedTokens[claims.TokenID]; rev {
		return Claims{}, fmt.Errorf("%w: token id revoked", ErrTokenRevoked)
	}
	mk := memberKey(claims.SwarmID, claims.MemberName)
	if i.revokedMembers[mk] {
		return Claims{}, fmt.Errorf("%w: member revoked", ErrTokenRevoked)
	}
	if minGen := i.memberMinGen[mk]; claims.Generation < minGen {
		return Claims{}, fmt.Errorf("%w: token generation %d superseded by %d", ErrTokenRevoked, claims.Generation, minGen)
	}

	return claims, nil
}

// VerifyForMember verifies token and asserts that any non-empty expected binding
// parameters match the authenticated claims in constant time.
func (i *Issuer) VerifyForMember(token, expectedSwarmID, expectedMemberName, expectedRole, expectedPublicID string) (Claims, error) {
	claims, err := i.Verify(token)
	if err != nil {
		return Claims{}, err
	}
	if err := VerifyScope(claims, expectedSwarmID, expectedMemberName, expectedRole, expectedPublicID); err != nil {
		return Claims{}, err
	}
	return claims, nil
}

// VerifyScope checks that verified claims match any non-empty expected scope
// fields using constant-time byte comparisons.
func VerifyScope(claims Claims, expectedSwarmID, expectedMemberName, expectedRole, expectedPublicID string) error {
	check := func(field, got, want string) error {
		w := strings.TrimSpace(want)
		if w == "" {
			return nil
		}
		if subtle.ConstantTimeCompare([]byte(got), []byte(w)) != 1 {
			return fmt.Errorf("%w: %s mismatch", ErrScopeMismatch, field)
		}
		return nil
	}
	if err := check("swarm_id", claims.SwarmID, expectedSwarmID); err != nil {
		return err
	}
	if err := check("member_name", claims.MemberName, expectedMemberName); err != nil {
		return err
	}
	if err := check("role", claims.Role, expectedRole); err != nil {
		return err
	}
	if err := check("public_id", claims.PublicID, expectedPublicID); err != nil {
		return err
	}
	return nil
}

// VerifyWithKey performs stateless constant-time verification of a token against
// a single secret key at time now (or time.Now().UTC() if zero).
func VerifyWithKey(key, token string, now time.Time) (Claims, error) {
	trimmed := strings.TrimSpace(key)
	if len(trimmed) < MinKeyBytes {
		return Claims{}, ErrMissingKey
	}
	encodedPayload, rawPayload, rawSig, err := splitAndDecodeToken(token)
	if err != nil {
		return Claims{}, err
	}
	if !verifyMACConstantTime([]byte(trimmed), encodedPayload, rawSig) {
		return Claims{}, ErrInvalidSignature
	}
	claims, err := parseClaimsStrict(rawPayload)
	if err != nil {
		return Claims{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if err := checkTemporalBounds(claims, now.UTC(), DefaultClockSkew); err != nil {
		return Claims{}, err
	}
	return claims, nil
}

// IsExecToken reports whether raw carries the NC-2 exec token prefix.
func IsExecToken(raw string) bool {
	return strings.HasPrefix(strings.TrimSpace(raw), TokenPrefix+".")
}

// ExtractBearerToken extracts an NC-2 exec token from dedicated header
// X-Nectere-Exec-Token or an Authorization: Bearer <nexexec1...> header.
// Non-exec bearer tokens (such as the host sidecar master token) are ignored.
func ExtractBearerToken(authHeader, execHeader string) string {
	if tok := strings.TrimSpace(execHeader); IsExecToken(tok) {
		return tok
	}
	auth := strings.TrimSpace(authHeader)
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if tok := strings.TrimSpace(auth[7:]); IsExecToken(tok) {
			return tok
		}
	}
	return ""
}

func encodeAndSign(key []byte, claims Claims) (string, error) {
	rawPayload, err := json.Marshal(claims)
	if err != nil {
		return "", fmt.Errorf("execauth: marshal claims: %w", err)
	}
	encodedPayload := base64.RawURLEncoding.EncodeToString(rawPayload)
	sig := computeMAC(key, encodedPayload)
	encodedSig := base64.RawURLEncoding.EncodeToString(sig)
	return TokenPrefix + "." + encodedPayload + "." + encodedSig, nil
}

func splitAndDecodeToken(token string) (encodedPayload string, rawPayload, rawSig []byte, err error) {
	if token == "" || strings.TrimSpace(token) != token {
		return "", nil, nil, ErrMalformedToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return "", nil, nil, ErrMalformedToken
	}
	if parts[0] != TokenPrefix || parts[1] == "" || parts[2] == "" {
		return "", nil, nil, ErrMalformedToken
	}
	// Reject padded or non-canonical base64url strings.
	if strings.ContainsAny(parts[1], "+/=") || strings.ContainsAny(parts[2], "+/=") {
		return "", nil, nil, ErrMalformedToken
	}
	rawPayload, err = base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil || len(rawPayload) == 0 {
		return "", nil, nil, ErrMalformedToken
	}
	if base64.RawURLEncoding.EncodeToString(rawPayload) != parts[1] {
		return "", nil, nil, ErrMalformedToken
	}
	rawSig, err = base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(rawSig) != sha256.Size {
		return "", nil, nil, ErrMalformedToken
	}
	if base64.RawURLEncoding.EncodeToString(rawSig) != parts[2] {
		return "", nil, nil, ErrMalformedToken
	}
	return parts[1], rawPayload, rawSig, nil
}

func computeMAC(key []byte, encodedPayload string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(macDomain))
	mac.Write([]byte(encodedPayload))
	return mac.Sum(nil)
}

func verifyMACConstantTime(key []byte, encodedPayload string, gotSig []byte) bool {
	expected := computeMAC(key, encodedPayload)
	return subtle.ConstantTimeCompare(gotSig, expected) == 1
}

func parseClaimsStrict(raw []byte) (Claims, error) {
	var claims Claims
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&claims); err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrMalformedToken, err)
	}
	// Ensure no trailing JSON tokens after the single claims object.
	if dec.More() {
		return Claims{}, ErrMalformedToken
	}
	var trailing any
	if err := dec.Decode(&trailing); err == nil {
		return Claims{}, ErrMalformedToken
	}
	if err := claims.Validate(); err != nil {
		return Claims{}, err
	}
	return claims, nil
}

func checkTemporalBounds(claims Claims, now time.Time, skew time.Duration) error {
	nowUnix := now.UTC().Unix()
	skewSec := int64(skew / time.Second)
	if nowUnix > claims.ExpiresAt+skewSec {
		return ErrTokenExpired
	}
	if nowUnix+skewSec < claims.IssuedAt {
		return ErrTokenNotYetValid
	}
	return nil
}

func newTokenID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func memberKey(swarmID, memberName string) string {
	if swarmID == "" || memberName == "" {
		return ""
	}
	return swarmID + "\x00" + memberName
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

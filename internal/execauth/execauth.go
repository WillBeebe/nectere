// Package execauth provides cryptographic member-scoped ephemeral HMAC-SHA256
// bearer token minting, constant-time verification, key rotation, and
// revocation for NC-2 Style #3 executable agents.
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

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
)

const (
	TokenVersion     = 1
	TokenPrefix      = "nexexec1"
	macDomain        = "nectere-exec-token/v1|"
	MinKeyBytes      = 16
	DefaultTTL       = 15 * time.Minute
	MaxTTL           = 24 * time.Hour
	DefaultClockSkew = 5 * time.Second
	HeaderExecToken  = sdkexthelper.HeaderExecToken
	EnvExecToken     = sdkexthelper.EnvExecToken
)

var (
	ErrMissingKey         = errors.New("execauth: signing key must be at least 16 bytes")
	ErrInvalidClaims      = errors.New("execauth: invalid token claims")
	ErrMalformedToken     = errors.New("execauth: malformed token")
	ErrUnsupportedVersion = errors.New("execauth: unsupported token version")
	ErrInvalidSignature   = errors.New("execauth: invalid token signature")
	ErrTokenExpired       = errors.New("execauth: token expired")
	ErrTokenNotYetValid   = errors.New("execauth: token not yet valid")
	ErrTokenRevoked       = errors.New("execauth: token revoked")
	ErrScopeMismatch      = errors.New("execauth: token scope mismatch")
)

// Claims defines the authenticated member-scoped payload of an NC-2 exec token.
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

// Validate checks mandatory member-binding and temporal invariants on Claims.
func (c Claims) Validate() error {
	if c.Version != TokenVersion {
		return fmt.Errorf("%w: %d", ErrUnsupportedVersion, c.Version)
	}
	if anyBlank(c.TokenID, c.SwarmID, c.MemberName, c.Role, c.PublicID) {
		return fmt.Errorf("%w: token_id, swarm_id, member_name, role, and public_id are required", ErrInvalidClaims)
	}
	if anyControlChar(c.SwarmID, c.MemberName, c.Role, c.PublicID) {
		return fmt.Errorf("%w: control characters not permitted in claims", ErrInvalidClaims)
	}
	if c.IssuedAt <= 0 || c.ExpiresAt <= 0 || c.ExpiresAt < c.IssuedAt || c.ExpiresAt-c.IssuedAt > int64(MaxTTL/time.Second) {
		return fmt.Errorf("%w: invalid iat/exp timestamps", ErrInvalidClaims)
	}
	return nil
}

// MintRequest specifies member identity and lifetime for Mint/RotateMember.
type MintRequest struct {
	SwarmID, MemberName, Role, PublicID, ConversationID string
	TTL                                                 time.Duration
	Generation                                          uint64
}

// Issuer mints and verifies member-scoped NC-2 HMAC-SHA256 bearer tokens.
type Issuer struct {
	mu                               sync.RWMutex
	primaryKey, previousKey          []byte
	previousExpiresAt                time.Time
	now                              func() time.Time
	clockSkew                        time.Duration
	revokedTokens                    map[string]time.Time
	revokedMembers, revokedSwarms    map[string]bool
	memberMinGen, memberMaxIssuedGen map[string]uint64
}

// NewIssuer constructs a fail-closed Issuer backed by primaryKey.
func NewIssuer(primaryKey string) (*Issuer, error) { return NewIssuerWithClock(primaryKey, nil) }

// NewIssuerWithClock constructs an Issuer with an optional clock for deterministic tests.
func NewIssuerWithClock(primaryKey string, now func() time.Time) (*Issuer, error) {
	key := strings.TrimSpace(primaryKey)
	if len(key) < MinKeyBytes {
		return nil, ErrMissingKey
	}
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	return &Issuer{
		primaryKey: []byte(key), now: now, clockSkew: DefaultClockSkew,
		revokedTokens: make(map[string]time.Time), revokedMembers: make(map[string]bool),
		revokedSwarms: make(map[string]bool), memberMinGen: make(map[string]uint64), memberMaxIssuedGen: make(map[string]uint64),
	}, nil
}

// SetClockSkew sets allowed exp/iat skew (negative values clamp to 0).
func (i *Issuer) SetClockSkew(d time.Duration) {
	if i != nil {
		i.mu.Lock()
		i.clockSkew = max(d, 0)
		i.mu.Unlock()
	}
}

// RotateKey promotes newPrimaryKey to primary and retains the prior key during grace.
func (i *Issuer) RotateKey(newPrimaryKey string, grace time.Duration) error {
	key := strings.TrimSpace(newPrimaryKey)
	if i == nil || len(key) < MinKeyBytes {
		return ErrMissingKey
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if grace > 0 && len(i.primaryKey) > 0 && !bytes.Equal(i.primaryKey, []byte(key)) {
		i.previousKey, i.previousExpiresAt = append([]byte(nil), i.primaryKey...), i.now().UTC().Add(grace)
	} else {
		i.previousKey, i.previousExpiresAt = nil, time.Time{}
	}
	i.primaryKey = []byte(key)
	return nil
}

// SetPreviousKey sets a prior verification key with expiration (or clears if empty/zero).
func (i *Issuer) SetPreviousKey(prevKey string, expiresAt time.Time) {
	if i == nil {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if trimmed := strings.TrimSpace(prevKey); len(trimmed) < MinKeyBytes || expiresAt.IsZero() {
		i.previousKey, i.previousExpiresAt = nil, time.Time{}
	} else {
		i.previousKey, i.previousExpiresAt = []byte(trimmed), expiresAt.UTC()
	}
}

// ExecConvID returns the canonical synthetic conversation ID ("exec:<swarm_id>:<member_name>").
func ExecConvID(swarmID, memberName string) string {
	if s, m := strings.TrimSpace(swarmID), strings.TrimSpace(memberName); s != "" && m != "" {
		return "exec:" + s + ":" + m
	}
	return ""
}

func prepareMintRequest(req MintRequest) (swarmID, memberName, role, publicID, convID string, ttl time.Duration, err error) {
	if anyControlChar(req.SwarmID, req.MemberName, req.Role, req.PublicID, req.ConversationID) {
		return "", "", "", "", "", 0, fmt.Errorf("%w: control characters not permitted in claims", ErrInvalidClaims)
	}
	swarmID, memberName = strings.TrimSpace(req.SwarmID), strings.TrimSpace(req.MemberName)
	role, publicID, convID = strings.TrimSpace(req.Role), strings.TrimSpace(req.PublicID), strings.TrimSpace(req.ConversationID)
	if anyBlank(swarmID, memberName, role, publicID) {
		return "", "", "", "", "", 0, fmt.Errorf("%w: swarm_id, member_name, role, and public_id are required", ErrInvalidClaims)
	}
	if convID == "" {
		convID = ExecConvID(swarmID, memberName)
	}
	if req.Generation >= math.MaxUint64-1 {
		return "", "", "", "", "", 0, fmt.Errorf("%w: generation out of range", ErrInvalidClaims)
	}
	if ttl = req.TTL; ttl == 0 {
		ttl = DefaultTTL
	}
	if ttl < time.Second || ttl > MaxTTL {
		return "", "", "", "", "", 0, fmt.Errorf("%w: ttl %s must be between 1s and %s", ErrInvalidClaims, ttl, MaxTTL)
	}
	return swarmID, memberName, role, publicID, convID, ttl, nil
}

// Mint creates and signs a member-scoped ephemeral bearer token.
func (i *Issuer) Mint(req MintRequest) (string, Claims, error) { return i.mintToken(req, false) }

// RotateMember advances memberMinGen above prior generations, clears revocation, and mints a fresh token.
func (i *Issuer) RotateMember(req MintRequest) (string, Claims, error) { return i.mintToken(req, true) }

func (i *Issuer) mintToken(req MintRequest, rotate bool) (string, Claims, error) {
	if i == nil {
		return "", Claims{}, ErrMissingKey
	}
	swarmID, memberName, role, publicID, convID, ttl, err := prepareMintRequest(req)
	if err != nil {
		return "", Claims{}, err
	}
	var jtiBuf [16]byte
	if _, err := rand.Read(jtiBuf[:]); err != nil {
		return "", Claims{}, fmt.Errorf("execauth: generate token id: %w", err)
	}

	i.mu.Lock()
	unlockErr := func(err error) (string, Claims, error) { i.mu.Unlock(); return "", Claims{}, err }
	if len(i.primaryKey) < MinKeyBytes {
		return unlockErr(ErrMissingKey)
	}
	if i.revokedSwarms[swarmID] {
		return unlockErr(fmt.Errorf("%w: swarm %q is revoked", ErrTokenRevoked, swarmID))
	}
	mk, gen := memberKey(swarmID, memberName), req.Generation
	if rotate {
		gen = max(gen, max(i.memberMinGen[mk], i.memberMaxIssuedGen[mk])+1)
	} else if i.revokedMembers[mk] {
		return unlockErr(fmt.Errorf("%w: member %q in swarm %q is revoked", ErrTokenRevoked, memberName, swarmID))
	} else if minGen := i.memberMinGen[mk]; gen == 0 {
		gen = minGen
	} else if gen < minGen {
		return unlockErr(fmt.Errorf("%w: requested generation %d < minimum generation %d", ErrTokenRevoked, gen, minGen))
	}
	now := i.now().UTC()
	claims := Claims{
		Version: TokenVersion, TokenID: hex.EncodeToString(jtiBuf[:]), SwarmID: swarmID,
		MemberName: memberName, Role: role, PublicID: publicID, ConversationID: convID,
		IssuedAt: now.Unix(), ExpiresAt: now.Add(ttl).Unix(), Generation: gen,
	}
	if err := claims.Validate(); err != nil {
		return unlockErr(err)
	}
	if rotate {
		i.memberMinGen[mk], i.memberMaxIssuedGen[mk] = gen, gen
		delete(i.revokedMembers, mk)
	} else if gen > i.memberMaxIssuedGen[mk] {
		i.memberMaxIssuedGen[mk] = gen
	}
	keyCopy := append([]byte(nil), i.primaryKey...)
	i.mu.Unlock()

	rawPayload, err := json.Marshal(claims)
	if err != nil {
		return "", Claims{}, fmt.Errorf("execauth: marshal claims: %w", err)
	}
	encPayload := base64.RawURLEncoding.EncodeToString(rawPayload)
	return TokenPrefix + "." + encPayload + "." + base64.RawURLEncoding.EncodeToString(computeMAC(keyCopy, encPayload)), claims, nil
}

// RevokeToken revokes a single token by jti until expiresAt (or now+MaxTTL if zero).
func (i *Issuer) RevokeToken(tokenID string, expiresAt time.Time) {
	if id := strings.TrimSpace(tokenID); i != nil && id != "" {
		i.mu.Lock()
		if expiresAt.IsZero() {
			expiresAt = i.now().UTC().Add(MaxTTL)
		}
		i.revokedTokens[id] = expiresAt.UTC()
		i.mu.Unlock()
	}
}

// RevokeMember invalidates all tokens for (swarmID, memberName) until RotateMember.
func (i *Issuer) RevokeMember(swarmID, memberName string) {
	if mk := memberKey(strings.TrimSpace(swarmID), strings.TrimSpace(memberName)); i != nil && mk != "" {
		i.mu.Lock()
		floor := max(i.memberMinGen[mk], i.memberMaxIssuedGen[mk]) + 1
		i.revokedMembers[mk], i.memberMinGen[mk], i.memberMaxIssuedGen[mk] = true, floor, floor
		i.mu.Unlock()
	}
}

// RevokeSwarm revokes all tokens bound to swarmID and blocks further mints for that swarm.
func (i *Issuer) RevokeSwarm(swarmID string) {
	if s := strings.TrimSpace(swarmID); i != nil && s != "" {
		i.mu.Lock()
		i.revokedSwarms[s] = true
		i.mu.Unlock()
	}
}

// PruneExpiredRevocations removes expired per-jti revocation entries.
func (i *Issuer) PruneExpiredRevocations() int {
	if i == nil {
		return 0
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	cutoff, pruned := i.now().UTC().Add(-i.clockSkew), 0
	for jti, exp := range i.revokedTokens {
		if !exp.IsZero() && exp.Before(cutoff) {
			delete(i.revokedTokens, jti)
			pruned++
		}
	}
	return pruned
}

// Verify authenticates, validates claims/temporal bounds, and enforces revocations (fail closed).
func (i *Issuer) Verify(token string) (Claims, error) {
	if i == nil {
		return Claims{}, ErrMissingKey
	}
	i.mu.RLock()
	primaryKey, now, skew := append([]byte(nil), i.primaryKey...), i.now().UTC(), i.clockSkew
	var prevKey []byte
	if len(i.previousKey) >= MinKeyBytes && !i.previousExpiresAt.IsZero() && now.Before(i.previousExpiresAt) {
		prevKey = append([]byte(nil), i.previousKey...)
	}
	i.mu.RUnlock()
	if len(primaryKey) < MinKeyBytes {
		return Claims{}, ErrMissingKey
	}
	claims, err := verifyTokenCore(token, now, skew, primaryKey, prevKey)
	if err != nil {
		return Claims{}, err
	}
	i.mu.RLock()
	defer i.mu.RUnlock()
	mk := memberKey(claims.SwarmID, claims.MemberName)
	switch {
	case i.revokedSwarms[claims.SwarmID]:
		return Claims{}, fmt.Errorf("%w: swarm revoked", ErrTokenRevoked)
	case !i.revokedTokens[claims.TokenID].IsZero():
		return Claims{}, fmt.Errorf("%w: token id revoked", ErrTokenRevoked)
	case i.revokedMembers[mk]:
		return Claims{}, fmt.Errorf("%w: member revoked", ErrTokenRevoked)
	case claims.Generation < i.memberMinGen[mk]:
		return Claims{}, fmt.Errorf("%w: token generation %d superseded by %d", ErrTokenRevoked, claims.Generation, i.memberMinGen[mk])
	}
	return claims, nil
}

// VerifyForMember verifies token and checks expected member-scope claims in constant time.
func (i *Issuer) VerifyForMember(token, expectedSwarmID, expectedMemberName, expectedRole, expectedPublicID string) (Claims, error) {
	claims, err := i.Verify(token)
	if err == nil {
		err = VerifyScope(claims, expectedSwarmID, expectedMemberName, expectedRole, expectedPublicID)
	}
	if err != nil {
		return Claims{}, err
	}
	return claims, nil
}

// VerifyScope compares non-empty expected scope fields against verified claims in constant time.
func VerifyScope(claims Claims, expectedSwarmID, expectedMemberName, expectedRole, expectedPublicID string) error {
	for _, p := range [4][3]string{
		{"swarm_id", claims.SwarmID, expectedSwarmID}, {"member_name", claims.MemberName, expectedMemberName},
		{"role", claims.Role, expectedRole}, {"public_id", claims.PublicID, expectedPublicID},
	} {
		if w := strings.TrimSpace(p[2]); w != "" && subtle.ConstantTimeCompare([]byte(p[1]), []byte(w)) != 1 {
			return fmt.Errorf("%w: %s mismatch", ErrScopeMismatch, p[0])
		}
	}
	return nil
}

// VerifyWithKey performs stateless constant-time verification using key.
func VerifyWithKey(key, token string, now time.Time) (Claims, error) {
	trimmed := strings.TrimSpace(key)
	if len(trimmed) < MinKeyBytes {
		return Claims{}, ErrMissingKey
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return verifyTokenCore(token, now.UTC(), DefaultClockSkew, []byte(trimmed))
}

func verifyTokenCore(token string, now time.Time, skew time.Duration, keys ...[]byte) (Claims, error) {
	parts := strings.Split(token, ".")
	if token == "" || strings.TrimSpace(token) != token || len(parts) != 3 || parts[0] != TokenPrefix {
		return Claims{}, ErrMalformedToken
	}
	rawPayload, okP := decodeCanonicalB64(parts[1])
	rawSig, okS := decodeCanonicalB64(parts[2])
	if !okP || len(rawPayload) == 0 || !okS || len(rawSig) != sha256.Size {
		return Claims{}, ErrMalformedToken
	}
	matched := false
	for _, k := range keys {
		if len(k) >= MinKeyBytes && subtle.ConstantTimeCompare(rawSig, computeMAC(k, parts[1])) == 1 {
			matched = true
			break
		}
	}
	if !matched {
		return Claims{}, ErrInvalidSignature
	}
	var claims Claims
	dec := json.NewDecoder(bytes.NewReader(rawPayload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&claims); err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrMalformedToken, err)
	}
	var trailing any
	if dec.More() || dec.Decode(&trailing) == nil {
		return Claims{}, ErrMalformedToken
	}
	if err := claims.Validate(); err != nil {
		return Claims{}, err
	}
	nowUnix, skewSec := now.UTC().Unix(), int64(skew/time.Second)
	if nowUnix > claims.ExpiresAt+skewSec {
		return Claims{}, ErrTokenExpired
	}
	if nowUnix+skewSec < claims.IssuedAt {
		return Claims{}, ErrTokenNotYetValid
	}
	return claims, nil
}

// IsExecToken reports whether raw carries the NC-2 exec token prefix.
func IsExecToken(raw string) bool { return strings.HasPrefix(strings.TrimSpace(raw), TokenPrefix+".") }

// ExtractBearerToken extracts an NC-2 exec token from X-Nectere-Exec-Token or Authorization: Bearer.
func ExtractBearerToken(authHeader, execHeader string) string {
	if tok := strings.TrimSpace(execHeader); IsExecToken(tok) {
		return tok
	}
	if auth := strings.TrimSpace(authHeader); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if tok := strings.TrimSpace(auth[7:]); IsExecToken(tok) {
			return tok
		}
	}
	return ""
}

func decodeCanonicalB64(part string) ([]byte, bool) {
	if part == "" || strings.ContainsAny(part, "+/=") {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(part)
	return raw, err == nil && base64.RawURLEncoding.EncodeToString(raw) == part
}

func computeMAC(key []byte, encodedPayload string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(macDomain + encodedPayload))
	return mac.Sum(nil)
}

func memberKey(swarmID, memberName string) string {
	if swarmID == "" || memberName == "" {
		return ""
	}
	return swarmID + "\x00" + memberName
}

func anyBlank(vals ...string) bool {
	for _, v := range vals {
		if strings.TrimSpace(v) == "" {
			return true
		}
	}
	return false
}

func anyControlChar(vals ...string) bool {
	for _, s := range vals {
		for _, r := range s {
			if r < 0x20 || r == 0x7f {
				return true
			}
		}
	}
	return false
}

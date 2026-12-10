package execauth

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	testKey1 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testKey2 = "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
)

func TestIssuer_MintAndVerifyRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	iss, err := NewIssuerWithClock(testKey1, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewIssuerWithClock: %v", err)
	}

	tok, minted, err := iss.Mint(MintRequest{
		SwarmID:    "swm-123",
		MemberName: "gate-witness-1",
		Role:       "verifier",
		PublicID:   "a1b2c3d4e5f60718293a4b5c6d7e8f90",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("Mint: %v", err)
	}
	if !IsExecToken(tok) {
		t.Fatalf("expected IsExecToken=true for %q", tok)
	}
	if minted.ConversationID != "exec:swm-123:gate-witness-1" {
		t.Fatalf("ConversationID = %q, want exec:swm-123:gate-witness-1", minted.ConversationID)
	}

	got, err := iss.Verify(tok)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got != minted {
		t.Fatalf("verified claims mismatch:\n got=%+v\nwant=%+v", got, minted)
	}

	// VerifyForMember succeeds on exact match and fails closed on any scope mismatch.
	if _, err := iss.VerifyForMember(tok, "swm-123", "gate-witness-1", "verifier", minted.PublicID); err != nil {
		t.Fatalf("VerifyForMember exact: %v", err)
	}
	for _, tc := range []struct {
		name                             string
		swarmID, member, role, publicID string
	}{
		{"wrong_swarm", "swm-other", "gate-witness-1", "verifier", minted.PublicID},
		{"wrong_member", "swm-123", "other-member", "verifier", minted.PublicID},
		{"wrong_role", "swm-123", "gate-witness-1", "coordinator", minted.PublicID},
		{"wrong_pub", "swm-123", "gate-witness-1", "verifier", "deadbeef"},
	} {
		if _, err := iss.VerifyForMember(tok, tc.swarmID, tc.member, tc.role, tc.publicID); !errors.Is(err, ErrScopeMismatch) {
			t.Errorf("%s: got err=%v, want ErrScopeMismatch", tc.name, err)
		}
	}

	// Stateless VerifyWithKey also verifies cleanly.
	stateless, err := VerifyWithKey(testKey1, tok, now)
	if err != nil || stateless != minted {
		t.Fatalf("VerifyWithKey: err=%v got=%+v", err, stateless)
	}
}

func TestIssuer_FailClosedInputsAndTampering(t *testing.T) {
	now := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)

	// Nil / short keys rejected.
	if _, err := NewIssuer(""); !errors.Is(err, ErrMissingKey) {
		t.Fatalf("expected ErrMissingKey for empty key, got %v", err)
	}
	if _, err := NewIssuer("too-short-15chr"); !errors.Is(err, ErrMissingKey) {
		t.Fatalf("expected ErrMissingKey for short key, got %v", err)
	}
	var nilIssuer *Issuer
	if _, err := nilIssuer.Verify("nexexec1.abc.def"); !errors.Is(err, ErrMissingKey) {
		t.Fatalf("expected ErrMissingKey for nil issuer, got %v", err)
	}

	iss, err := NewIssuerWithClock(testKey1, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	// Missing required claims or invalid TTL rejected on Mint.
	badReqs := []MintRequest{
		{MemberName: "m", Role: "worker", PublicID: "p"},
		{SwarmID: "s", Role: "worker", PublicID: "p"},
		{SwarmID: "s", MemberName: "m", PublicID: "p"},
		{SwarmID: "s", MemberName: "m", Role: "worker"},
		{SwarmID: "s\n", MemberName: "m", Role: "worker", PublicID: "p"},
		{SwarmID: "s", MemberName: "m", Role: "worker", PublicID: "p", TTL: -1 * time.Second},
		{SwarmID: "s", MemberName: "m", Role: "worker", PublicID: "p", TTL: MaxTTL + time.Second},
	}
	for idx, r := range badReqs {
		if _, _, err := iss.Mint(r); !errors.Is(err, ErrInvalidClaims) {
			t.Errorf("badReq[%d]: got err=%v, want ErrInvalidClaims", idx, err)
		}
	}

	tok, claims, err := iss.Mint(MintRequest{
		SwarmID:    "swm-1",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-1",
		TTL:        10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(tok, ".")

	// Tampered claims payload with original signature -> ErrInvalidSignature.
	tampered := claims
	tampered.Role = "coordinator"
	tamperedRaw, _ := json.Marshal(tampered)
	tamperedTok := parts[0] + "." + base64.RawURLEncoding.EncodeToString(tamperedRaw) + "." + parts[2]
	if _, err := iss.Verify(tamperedTok); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered payload: got %v, want ErrInvalidSignature", err)
	}

	// Wrong signing key -> ErrInvalidSignature.
	otherIss, _ := NewIssuerWithClock(testKey2, func() time.Time { return now })
	if _, err := otherIss.Verify(tok); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong key: got %v, want ErrInvalidSignature", err)
	}

	// Malformed formats fail closed.
	malformed := []string{
		"",
		" " + tok,
		tok + "\n",
		"wrongprefix." + parts[1] + "." + parts[2],
		parts[0] + "." + parts[1],
		parts[0] + "." + parts[1] + "." + parts[2] + ".extra",
		parts[0] + "." + parts[1] + "=." + parts[2],
		parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString([]byte("short")),
	}
	for _, bad := range malformed {
		if _, err := iss.Verify(bad); !errors.Is(err, ErrMalformedToken) {
			t.Errorf("malformed %q: got %v, want ErrMalformedToken", bad, err)
		}
	}

	// Unknown JSON fields inside a signed payload fail closed (strict schema).
	smuggledRaw := []byte(`{"v":1,"jti":"abc","swarm_id":"s","member_name":"m","role":"worker","public_id":"p","iat":` +
		jsonInt(now.Unix()) + `,"exp":` + jsonInt(now.Add(time.Minute).Unix()) + `,"admin":true}`)
	smuggledEnc := base64.RawURLEncoding.EncodeToString(smuggledRaw)
	smuggledSig := base64.RawURLEncoding.EncodeToString(computeMAC([]byte(testKey1), smuggledEnc))
	if _, err := iss.Verify(TokenPrefix + "." + smuggledEnc + "." + smuggledSig); !errors.Is(err, ErrMalformedToken) {
		t.Fatalf("smuggled unknown field: got %v, want ErrMalformedToken", err)
	}
}

func TestIssuer_ExpirationAndClockSkew(t *testing.T) {
	cur := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	iss, err := NewIssuerWithClock(testKey1, func() time.Time { return cur })
	if err != nil {
		t.Fatal(err)
	}
	iss.SetClockSkew(2 * time.Second)

	tok, _, err := iss.Mint(MintRequest{
		SwarmID:    "swm-exp",
		MemberName: "pacer",
		Role:       "worker",
		PublicID:   "pub-pacer",
		TTL:        30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Within skew before iat still valid; beyond skew fails ErrTokenNotYetValid.
	cur = cur.Add(-2 * time.Second)
	if _, err := iss.Verify(tok); err != nil {
		t.Fatalf("within negative skew: %v", err)
	}
	cur = cur.Add(-2 * time.Second)
	if _, err := iss.Verify(tok); !errors.Is(err, ErrTokenNotYetValid) {
		t.Fatalf("before iat beyond skew: got %v, want ErrTokenNotYetValid", err)
	}

	// Exactly at exp+skew still valid; 1s past fails ErrTokenExpired.
	cur = time.Date(2026, 12, 9, 4, 0, 32, 0, time.UTC)
	if _, err := iss.Verify(tok); err != nil {
		t.Fatalf("at exp+skew: %v", err)
	}
	cur = cur.Add(1 * time.Second)
	if _, err := iss.Verify(tok); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("after exp+skew: got %v, want ErrTokenExpired", err)
	}
}

func TestIssuer_KeyRotationAndRevocation(t *testing.T) {
	cur := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	iss, err := NewIssuerWithClock(testKey1, func() time.Time { return cur })
	if err != nil {
		t.Fatal(err)
	}

	tok1, claims1, err := iss.Mint(MintRequest{
		SwarmID:    "swm-rot",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		TTL:        10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Rotate key with 60s grace: old token still verifies during grace, new tokens sign with key2.
	if err := iss.RotateKey(testKey2, 60*time.Second); err != nil {
		t.Fatalf("RotateKey: %v", err)
	}
	if _, err := iss.Verify(tok1); err != nil {
		t.Fatalf("old token should verify during grace window: %v", err)
	}
	tok2, _, err := iss.Mint(MintRequest{
		SwarmID:    "swm-rot",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		TTL:        10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Advance past grace window: tok1 fails closed, tok2 stays valid.
	cur = cur.Add(61 * time.Second)
	if _, err := iss.Verify(tok1); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("old token after grace: got %v, want ErrInvalidSignature", err)
	}
	if _, err := iss.Verify(tok2); err != nil {
		t.Fatalf("new token after grace: %v", err)
	}

	// Token-level revocation.
	tok3, claims3, err := iss.Mint(MintRequest{
		SwarmID:    "swm-rot",
		MemberName: "w2",
		Role:       "verifier",
		PublicID:   "pub-w2",
		TTL:        2 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	iss.RevokeToken(claims3.TokenID, time.Unix(claims3.ExpiresAt, 0).UTC())
	if _, err := iss.Verify(tok3); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("revoked jti: got %v, want ErrTokenRevoked", err)
	}

	// Member revocation + RotateMember (same-second generation bump!).
	iss.RevokeMember("swm-rot", "w1")
	if _, err := iss.Verify(tok2); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("revoked member: got %v, want ErrTokenRevoked", err)
	}
	if _, _, err := iss.Mint(MintRequest{SwarmID: "swm-rot", MemberName: "w1", Role: "worker", PublicID: "pub-w1"}); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("mint for revoked member must fail: got %v", err)
	}
	tokRotated, claimsRotated, err := iss.RotateMember(MintRequest{
		SwarmID:    "swm-rot",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("RotateMember: %v", err)
	}
	if claimsRotated.Generation <= claims1.Generation {
		t.Fatalf("expected rotated generation > %d, got %d", claims1.Generation, claimsRotated.Generation)
	}
	if _, err := iss.Verify(tokRotated); err != nil {
		t.Fatalf("rotated member token should verify: %v", err)
	}
	if _, err := iss.Verify(tok2); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("superseded generation token must stay revoked: got %v", err)
	}

	// Swarm revocation revokes everything in that swarm and blocks new mints.
	iss.RevokeSwarm("swm-rot")
	if _, err := iss.Verify(tokRotated); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("revoked swarm token: got %v, want ErrTokenRevoked", err)
	}
	if _, _, err := iss.RotateMember(MintRequest{SwarmID: "swm-rot", MemberName: "w1", Role: "worker", PublicID: "pub-w1"}); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("RotateMember on revoked swarm must fail: got %v", err)
	}

	// PruneExpiredRevocations cleans expired jti entries.
	cur = cur.Add(3 * time.Minute)
	if pruned := iss.PruneExpiredRevocations(); pruned != 1 {
		t.Fatalf("PruneExpiredRevocations = %d, want 1", pruned)
	}

	// SetPreviousKey with zero expiry fails closed.
	iss.SetPreviousKey(testKey1, time.Time{})
	if _, err := iss.Verify(tok1); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("SetPreviousKey(zero expiry) must fail closed, got %v", err)
	}
}

func TestIssuer_HighGenerationCannotSurviveRotateOrRevoke(t *testing.T) {
	cur := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	iss, err := NewIssuerWithClock(testKey1, func() time.Time { return cur })
	if err != nil {
		t.Fatal(err)
	}

	// 1. Mint(gen=5) -> RotateMember -> old gen=5 token MUST be revoked.
	tokGen5, claimsGen5, err := iss.Mint(MintRequest{
		SwarmID:    "swm-gen",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		Generation: 5,
		TTL:        5 * time.Minute,
	})
	if err != nil || claimsGen5.Generation != 5 {
		t.Fatalf("Mint(gen=5): err=%v claims=%+v", err, claimsGen5)
	}
	tokRot1, claimsRot1, err := iss.RotateMember(MintRequest{
		SwarmID:    "swm-gen",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("RotateMember after gen=5: %v", err)
	}
	if claimsRot1.Generation <= 5 {
		t.Fatalf("expected rotated generation > 5, got %d", claimsRot1.Generation)
	}
	if _, err := iss.Verify(tokGen5); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("old gen=5 token survived RotateMember: got err=%v, want ErrTokenRevoked", err)
	}
	if _, err := iss.Verify(tokRot1); err != nil {
		t.Fatalf("new rotated token should verify: %v", err)
	}

	// 2. Mint(gen=10) -> RevokeMember -> RotateMember -> old gen=10 token MUST NOT resurrect.
	tokGen10, claimsGen10, err := iss.Mint(MintRequest{
		SwarmID:    "swm-gen",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		Generation: 10,
		TTL:        5 * time.Minute,
	})
	if err != nil || claimsGen10.Generation != 10 {
		t.Fatalf("Mint(gen=10): err=%v claims=%+v", err, claimsGen10)
	}
	iss.RevokeMember("swm-gen", "w1")
	if _, err := iss.Verify(tokGen10); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("gen=10 token after RevokeMember: got %v, want ErrTokenRevoked", err)
	}

	// 3. Invalid RotateMember (missing Role) MUST NOT clear member revocation state.
	if _, _, err := iss.RotateMember(MintRequest{SwarmID: "swm-gen", MemberName: "w1", PublicID: "pub-w1"}); !errors.Is(err, ErrInvalidClaims) {
		t.Fatalf("invalid RotateMember: got %v, want ErrInvalidClaims", err)
	}
	if _, _, err := iss.Mint(MintRequest{SwarmID: "swm-gen", MemberName: "w1", Role: "worker", PublicID: "pub-w1"}); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("member should remain revoked after failed RotateMember, got %v", err)
	}

	// Valid RotateMember after RevokeMember advances strictly past gen=10 and keeps gen=10 revoked.
	tokRot2, claimsRot2, err := iss.RotateMember(MintRequest{
		SwarmID:    "swm-gen",
		MemberName: "w1",
		Role:       "worker",
		PublicID:   "pub-w1",
		TTL:        5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("RotateMember after RevokeMember: %v", err)
	}
	if claimsRot2.Generation <= 10 {
		t.Fatalf("expected rotated generation > 10, got %d", claimsRot2.Generation)
	}
	if _, err := iss.Verify(tokGen10); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("old gen=10 token resurrected after RevokeMember+RotateMember: got %v, want ErrTokenRevoked", err)
	}
	if _, err := iss.Verify(tokRot2); err != nil {
		t.Fatalf("fresh rotated token should verify: %v", err)
	}

	// 4. MaxUint64 generation rejected fail closed to prevent wraparound.
	if _, _, err := iss.Mint(MintRequest{
		SwarmID: "swm-gen", MemberName: "w1", Role: "worker", PublicID: "pub-w1", Generation: math.MaxUint64,
	}); !errors.Is(err, ErrInvalidClaims) {
		t.Fatalf("MaxUint64 generation should fail ErrInvalidClaims, got %v", err)
	}
}

func TestExtractBearerToken(t *testing.T) {
	iss, _ := NewIssuer(testKey1)
	tok, _, err := iss.Mint(MintRequest{SwarmID: "s", MemberName: "m", Role: "r", PublicID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if got := ExtractBearerToken("", tok); got != tok {
		t.Fatalf("execHeader extraction = %q, want %q", got, tok)
	}
	if got := ExtractBearerToken("Bearer "+tok, ""); got != tok {
		t.Fatalf("Authorization Bearer extraction = %q, want %q", got, tok)
	}
	if got := ExtractBearerToken("Bearer master-sidecar-token-12345", ""); got != "" {
		t.Fatalf("non-exec master bearer token must not be extracted as exec token, got %q", got)
	}
	if got := ExtractBearerToken("Basic dXNlcjpwYXNz", "not-an-exec-token"); got != "" {
		t.Fatalf("invalid headers must return empty, got %q", got)
	}
}

func TestIssuer_ConcurrentRaceSafety(t *testing.T) {
	iss, err := NewIssuer(testKey1)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var verified atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				tok, claims, err := iss.Mint(MintRequest{
					SwarmID:    "swm-race",
					MemberName: "worker",
					Role:       "worker",
					PublicID:   "pub-race",
					TTL:        5 * time.Minute,
				})
				if err != nil {
					continue
				}
				if got, err := iss.Verify(tok); err == nil && got.TokenID == claims.TokenID {
					verified.Add(1)
				}
				if j%15 == 0 {
					iss.RevokeToken(claims.TokenID, time.Now().UTC().Add(time.Minute))
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for k := 0; k < 10; k++ {
			if k%2 == 0 {
				_ = iss.RotateKey(testKey2, time.Minute)
			} else {
				_ = iss.RotateKey(testKey1, time.Minute)
			}
			iss.PruneExpiredRevocations()
		}
	}()
	wg.Wait()
	if verified.Load() == 0 {
		t.Fatal("expected concurrent mint+verify calls to succeed")
	}
}

func jsonInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

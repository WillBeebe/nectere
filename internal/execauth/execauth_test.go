package execauth

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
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

func check(t *testing.T, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

func mustIssuer(t *testing.T, key string, now func() time.Time) *Issuer {
	t.Helper()
	iss, err := NewIssuerWithClock(key, now)
	check(t, err == nil, "NewIssuerWithClock: %v", err)
	return iss
}

func mustMint(t *testing.T, iss *Issuer, swarm, member, role, pub string, ttl time.Duration, gen uint64) (string, Claims) {
	t.Helper()
	tok, claims, err := iss.Mint(MintRequest{SwarmID: swarm, MemberName: member, Role: role, PublicID: pub, TTL: ttl, Generation: gen})
	check(t, err == nil, "Mint: %v", err)
	return tok, claims
}

func assertErrIs(t *testing.T, err, want error, label string) {
	t.Helper()
	check(t, errors.Is(err, want), "%s: got err=%v, want %v", label, err, want)
}

func assertVerify(t *testing.T, iss *Issuer, tok string, wantErr error, label string) {
	t.Helper()
	_, err := iss.Verify(tok)
	assertErrIs(t, err, wantErr, label)
}

func TestIssuer_MintVerifyAndScope(t *testing.T) {
	now := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	iss := mustIssuer(t, testKey1, func() time.Time { return now })
	tok, minted := mustMint(t, iss, "swm-123", "gate-witness-1", "verifier", "a1b2c3d4e5f60718293a4b5c6d7e8f90", 5*time.Minute, 0)
	check(t, IsExecToken(tok) && minted.ConversationID == "exec:swm-123:gate-witness-1", "minted=%+v", minted)
	got, err := iss.Verify(tok)
	check(t, err == nil && got == minted, "Verify: err=%v got=%+v", err, got)
	_, err = iss.VerifyForMember(tok, "swm-123", "gate-witness-1", "verifier", minted.PublicID)
	check(t, err == nil, "VerifyForMember: %v", err)
	for _, tc := range [][5]string{
		{"wrong_swarm", "swm-other", "gate-witness-1", "verifier", minted.PublicID},
		{"wrong_member", "swm-123", "other-member", "verifier", minted.PublicID},
		{"wrong_role", "swm-123", "gate-witness-1", "coordinator", minted.PublicID},
		{"wrong_pub", "swm-123", "gate-witness-1", "verifier", "deadbeef"},
	} {
		_, err := iss.VerifyForMember(tok, tc[1], tc[2], tc[3], tc[4])
		assertErrIs(t, err, ErrScopeMismatch, tc[0])
	}
	stateless, err := VerifyWithKey(testKey1, tok, now)
	check(t, err == nil && stateless == minted, "VerifyWithKey: err=%v got=%+v", err, stateless)
	_, err = VerifyWithKey("short", tok, now)
	assertErrIs(t, err, ErrMissingKey, "VerifyWithKey short")
}

func TestIssuer_FailClosedInputsAndTampering(t *testing.T) {
	now := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	for _, k := range []string{"", "too-short-15chr"} {
		_, err := NewIssuer(k)
		assertErrIs(t, err, ErrMissingKey, "NewIssuer:"+k)
	}
	var nilIssuer *Issuer
	assertVerify(t, nilIssuer, "nexexec1.abc.def", ErrMissingKey, "nilIssuer.Verify")

	iss := mustIssuer(t, testKey1, func() time.Time { return now })
	for idx, r := range []MintRequest{
		{MemberName: "m", Role: "worker", PublicID: "p"},
		{SwarmID: "s", Role: "worker", PublicID: "p"},
		{SwarmID: "s", MemberName: "m", PublicID: "p"},
		{SwarmID: "s", MemberName: "m", Role: "worker"},
		{SwarmID: "s\n", MemberName: "m", Role: "worker", PublicID: "p"},
		{SwarmID: "s", MemberName: "m", Role: "worker", PublicID: "p", TTL: -time.Second},
		{SwarmID: "s", MemberName: "m", Role: "worker", PublicID: "p", TTL: MaxTTL + time.Second},
	} {
		_, _, err := iss.Mint(r)
		assertErrIs(t, err, ErrInvalidClaims, fmt.Sprintf("badReq[%d]", idx))
	}

	tok, claims := mustMint(t, iss, "swm-1", "w1", "worker", "pub-1", 10*time.Minute, 0)
	parts := strings.Split(tok, ".")
	claims.Role = "coordinator"
	tamperedRaw, _ := json.Marshal(claims)
	assertVerify(t, iss, parts[0]+"."+base64.RawURLEncoding.EncodeToString(tamperedRaw)+"."+parts[2], ErrInvalidSignature, "tampered")
	assertVerify(t, mustIssuer(t, testKey2, func() time.Time { return now }), tok, ErrInvalidSignature, "wrongKey")

	signRaw := func(raw string) string {
		enc := base64.RawURLEncoding.EncodeToString([]byte(raw))
		return TokenPrefix + "." + enc + "." + base64.RawURLEncoding.EncodeToString(computeMAC([]byte(testKey1), enc))
	}
	smuggled := signRaw(fmt.Sprintf(`{"v":1,"jti":"a","swarm_id":"s","member_name":"m","role":"w","public_id":"p","iat":%d,"exp":%d,"admin":true}`, now.Unix(), now.Add(time.Minute).Unix()))
	badVer := signRaw(fmt.Sprintf(`{"v":99,"jti":"a","swarm_id":"s","member_name":"m","role":"w","public_id":"p","iat":%d,"exp":%d}`, now.Unix(), now.Add(time.Minute).Unix()))
	for _, tc := range [][2]string{
		{"empty", ""}, {"lead_ws", " " + tok}, {"trail_nl", tok + "\n"}, {"bad_prefix", "wrongprefix." + parts[1] + "." + parts[2]},
		{"two_parts", parts[0] + "." + parts[1]}, {"four_parts", tok + ".extra"}, {"padded_b64", parts[0] + "." + parts[1] + "=." + parts[2]},
		{"short_sig", parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString([]byte("short"))}, {"unknown_field", smuggled},
	} {
		assertVerify(t, iss, tc[1], ErrMalformedToken, tc[0])
	}
	assertVerify(t, iss, badVer, ErrUnsupportedVersion, "bad_version")
}

func TestIssuer_ExpirationClockSkewRotationAndRevocation(t *testing.T) {
	base := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	cur := base
	iss := mustIssuer(t, testKey1, func() time.Time { return cur })
	iss.SetClockSkew(2 * time.Second)
	tokExp, _ := mustMint(t, iss, "swm-exp", "pacer", "worker", "pub-pacer", 30*time.Second, 0)
	for _, tc := range []struct {
		name    string
		at      time.Time
		wantErr error
	}{
		{"within_neg_skew", base.Add(-2 * time.Second), nil},
		{"beyond_neg_skew", base.Add(-4 * time.Second), ErrTokenNotYetValid},
		{"at_exp_plus_skew", base.Add(32 * time.Second), nil},
		{"past_exp_plus_skew", base.Add(33 * time.Second), ErrTokenExpired},
	} {
		cur = tc.at
		assertVerify(t, iss, tokExp, tc.wantErr, tc.name)
	}

	cur = base
	tok1, claims1 := mustMint(t, iss, "swm-rot", "w1", "worker", "pub-w1", 10*time.Minute, 0)
	check(t, iss.RotateKey(testKey2, 60*time.Second) == nil, "RotateKey failed")
	assertVerify(t, iss, tok1, nil, "grace verify")
	tok2, _ := mustMint(t, iss, "swm-rot", "w1", "worker", "pub-w1", 10*time.Minute, 0)
	cur = cur.Add(61 * time.Second)
	assertVerify(t, iss, tok1, ErrInvalidSignature, "after grace")
	assertVerify(t, iss, tok2, nil, "new key verify")

	tok3, claims3 := mustMint(t, iss, "swm-rot", "w2", "verifier", "pub-w2", 2*time.Minute, 0)
	iss.RevokeToken(claims3.TokenID, time.Unix(claims3.ExpiresAt, 0).UTC())
	iss.RevokeToken("id-zero-exp", time.Time{})
	assertVerify(t, iss, tok3, ErrTokenRevoked, "revoked jti")

	iss.RevokeMember("swm-rot", "w1")
	assertVerify(t, iss, tok2, ErrTokenRevoked, "revoked member verify")
	_, _, err := iss.Mint(MintRequest{SwarmID: "swm-rot", MemberName: "w1", Role: "worker", PublicID: "pub-w1"})
	assertErrIs(t, err, ErrTokenRevoked, "revoked member mint")

	tokRot, claimsRot, err := iss.RotateMember(MintRequest{SwarmID: "swm-rot", MemberName: "w1", Role: "worker", PublicID: "pub-w1", TTL: 5 * time.Minute})
	check(t, err == nil && claimsRot.Generation > claims1.Generation, "RotateMember: err=%v gen=%d prev=%d", err, claimsRot.Generation, claims1.Generation)
	assertVerify(t, iss, tokRot, nil, "rotated verify")
	assertVerify(t, iss, tok2, ErrTokenRevoked, "superseded gen")

	iss.RevokeSwarm("swm-rot")
	assertVerify(t, iss, tokRot, ErrTokenRevoked, "revoked swarm")
	_, _, err = iss.RotateMember(MintRequest{SwarmID: "swm-rot", MemberName: "w1", Role: "worker", PublicID: "pub-w1"})
	assertErrIs(t, err, ErrTokenRevoked, "RotateMember revoked swarm")

	cur = cur.Add(3 * time.Minute)
	check(t, iss.PruneExpiredRevocations() == 1, "PruneExpiredRevocations mismatch")
	iss.SetPreviousKey(testKey1, time.Time{})
	assertVerify(t, iss, tok1, ErrInvalidSignature, "SetPreviousKey(zero)")
}

func TestIssuer_HighGenerationMonotonicityAndHeaders(t *testing.T) {
	cur := time.Date(2026, 12, 9, 4, 0, 0, 0, time.UTC)
	iss := mustIssuer(t, testKey1, func() time.Time { return cur })
	req := func(gen uint64) MintRequest {
		return MintRequest{SwarmID: "swm-gen", MemberName: "w1", Role: "worker", PublicID: "pub-w1", TTL: 5 * time.Minute, Generation: gen}
	}

	tokGen5, claimsGen5 := mustMint(t, iss, "swm-gen", "w1", "worker", "pub-w1", 5*time.Minute, 5)
	check(t, claimsGen5.Generation == 5, "gen=%d, want 5", claimsGen5.Generation)
	tokRot1, claimsRot1, err := iss.RotateMember(req(0))
	check(t, err == nil && claimsRot1.Generation > 5, "RotateMember after gen=5: err=%v gen=%d", err, claimsRot1.Generation)
	assertVerify(t, iss, tokGen5, ErrTokenRevoked, "gen=5 after RotateMember")
	assertVerify(t, iss, tokRot1, nil, "rot1 verify")

	tokGen10, _ := mustMint(t, iss, "swm-gen", "w1", "worker", "pub-w1", 5*time.Minute, 10)
	iss.RevokeMember("swm-gen", "w1")
	assertVerify(t, iss, tokGen10, ErrTokenRevoked, "gen=10 revoked")
	_, _, err = iss.RotateMember(MintRequest{SwarmID: "swm-gen", MemberName: "w1", PublicID: "pub-w1"})
	assertErrIs(t, err, ErrInvalidClaims, "invalid RotateMember")
	_, _, err = iss.Mint(req(0))
	assertErrIs(t, err, ErrTokenRevoked, "still revoked after failed RotateMember")

	tokRot2, claimsRot2, err := iss.RotateMember(req(0))
	check(t, err == nil && claimsRot2.Generation > 10, "RotateMember after RevokeMember: err=%v gen=%d", err, claimsRot2.Generation)
	assertVerify(t, iss, tokGen10, ErrTokenRevoked, "gen=10 resurrected")
	assertVerify(t, iss, tokRot2, nil, "rot2 verify")
	_, _, err = iss.Mint(req(math.MaxUint64))
	assertErrIs(t, err, ErrInvalidClaims, "MaxUint64 gen")

	tok, _ := mustMint(t, iss, "s", "m", "r", "p", 0, 0)
	for _, tc := range [][3]string{
		{"", tok, tok}, {"Bearer " + tok, "", tok},
		{"Bearer master-sidecar-token-12345", "", ""}, {"Basic dXNlcjpwYXNz", "not-an-exec-token", ""},
	} {
		check(t, ExtractBearerToken(tc[0], tc[1]) == tc[2], "ExtractBearerToken(%q, %q) != %q", tc[0], tc[1], tc[2])
	}
}

func TestIssuer_ConcurrentRaceSafety(t *testing.T) {
	iss := mustIssuer(t, testKey1, nil)
	var wg sync.WaitGroup
	var verified atomic.Int64
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 40 {
				tok, claims, err := iss.Mint(MintRequest{SwarmID: "swm-race", MemberName: "worker", Role: "worker", PublicID: "pub-race", TTL: 5 * time.Minute})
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
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for k := range 10 {
			key := testKey1
			if k%2 == 0 {
				key = testKey2
			}
			_ = iss.RotateKey(key, time.Minute)
			iss.PruneExpiredRevocations()
		}
	}()
	wg.Wait()
	check(t, verified.Load() > 0, "expected concurrent mint+verify calls to succeed")
}

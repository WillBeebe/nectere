package relay

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type testOIDCServer struct {
	srv        *httptest.Server
	issuer     string
	jwks       []map[string]any
	jwksHits   atomic.Int32
	tokenHits  atomic.Int32
	nextToken  string
	oversize   bool
	badHTTPURI bool
}

func newTestOIDCServer(t *testing.T) *testOIDCServer {
	t.Helper()
	m := &testOIDCServer{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		if m.oversize {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(make([]byte, MaxIdPResponseBytes+128))
			return
		}
		jwksURI := m.srv.URL + "/jwks"
		if m.badHTTPURI {
			jwksURI = "http://127.0.0.1:9999/jwks"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":                                m.issuer,
			"authorization_endpoint":                m.srv.URL + "/authorize",
			"token_endpoint":                        m.srv.URL + "/token",
			"jwks_uri":                              jwksURI,
			"id_token_signing_alg_values_supported": []string{"RS256", "ES256", "EdDSA"},
		})
	})
	mux.HandleFunc("GET /jwks", func(w http.ResponseWriter, r *http.Request) {
		m.jwksHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "max-age=300")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": m.jwks})
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		m.tokenHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "upstream-at",
			"id_token":     m.nextToken,
			"token_type":   "Bearer",
		})
	})
	m.srv = httptest.NewTLSServer(mux)
	m.issuer = m.srv.URL
	t.Cleanup(m.srv.Close)
	return m
}

func b64url(b []byte) string {
	return base64.RawURLEncoding.EncodeToString(b)
}

func makeRSAJWK(kid string, pub *rsa.PublicKey) map[string]any {
	return map[string]any{
		"kty": "RSA",
		"use": "sig",
		"alg": "RS256",
		"kid": kid,
		"n":   b64url(pub.N.Bytes()),
		"e":   b64url(big.NewInt(int64(pub.E)).Bytes()),
	}
}

func makeECP256JWK(kid string, pub *ecdsa.PublicKey) map[string]any {
	xBytes := pub.X.FillBytes(make([]byte, 32))
	yBytes := pub.Y.FillBytes(make([]byte, 32))
	return map[string]any{
		"kty": "EC",
		"use": "sig",
		"alg": "ES256",
		"crv": "P-256",
		"kid": kid,
		"x":   b64url(xBytes),
		"y":   b64url(yBytes),
	}
}

func makeEd25519JWK(kid string, pub ed25519.PublicKey) map[string]any {
	return map[string]any{
		"kty": "OKP",
		"use": "sig",
		"alg": "EdDSA",
		"crv": "Ed25519",
		"kid": kid,
		"x":   b64url(pub),
	}
}

func signJWT(t *testing.T, header map[string]any, claims map[string]any, signFn func(signingInput string) []byte) string {
	t.Helper()
	hb, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	input := b64url(hb) + "." + b64url(cb)
	sig := signFn(input)
	return input + "." + b64url(sig)
}

func TestOIDCProvider_RS256_ES256_EdDSA_AndExchange(t *testing.T) {
	srv := newTestOIDCServer(t)

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	srv.jwks = []map[string]any{
		makeRSAJWK("rsa-1", &rsaKey.PublicKey),
		makeECP256JWK("ec-1", &ecKey.PublicKey),
		makeEd25519JWK("ed-1", edPub),
	}

	fixedNow := time.Unix(1750000000, 0).UTC()
	prov, err := NewOIDCProvider(OIDCProviderCfg{
		ID:           "google",
		Issuer:       srv.issuer,
		ClientID:     "relay-client-1",
		ClientSecret: "secret-123",
	}, WithIdPHTTPClient(srv.srv.Client()), WithIdPClock(func() time.Time { return fixedNow }))
	if err != nil {
		t.Fatalf("NewOIDCProvider: %v", err)
	}

	authURL, err := prov.AuthCodeURL(context.Background(), "st-1", "nonce-1", "chal-1", "https://relay.example.com/oauth/callback/google")
	if err != nil {
		t.Fatalf("AuthCodeURL: %v", err)
	}
	parsedAuth, err := url.Parse(authURL)
	if err != nil {
		t.Fatal(err)
	}
	if parsedAuth.Query().Get("nonce") != "nonce-1" || parsedAuth.Query().Get("state") != "st-1" {
		t.Fatalf("unexpected AuthCodeURL query: %s", authURL)
	}

	baseClaims := func() map[string]any {
		return map[string]any{
			"iss":            srv.issuer,
			"sub":            "user-42",
			"aud":            "relay-client-1",
			"iat":            fixedNow.Unix(),
			"exp":            fixedNow.Add(5 * time.Minute).Unix(),
			"nonce":          "nonce-1",
			"email":          "alice@example.com",
			"email_verified": true,
			"name":           "Alice",
		}
	}

	// 1. RS256 end-to-end ExchangeAndVerify.
	srv.nextToken = signJWT(t, map[string]any{"alg": "RS256", "kid": "rsa-1"}, baseClaims(), func(in string) []byte {
		h := sha256.Sum256([]byte(in))
		sig, sErr := rsa.SignPKCS1v15(rand.Reader, rsaKey, crypto.SHA256, h[:])
		if sErr != nil {
			t.Fatal(sErr)
		}
		return sig
	})
	id, err := prov.ExchangeAndVerify(context.Background(), "code-1", "nonce-1", "ver-1", "https://relay.example.com/oauth/callback/google")
	if err != nil {
		t.Fatalf("RS256 ExchangeAndVerify failed: %v", err)
	}
	if id.Subject != "user-42" || !id.EmailVerified || id.Email != "alice@example.com" {
		t.Fatalf("unexpected RS256 VerifiedIdentity: %+v", id)
	}

	// 2. ES256 raw R||S 64-byte signature.
	esTok := signJWT(t, map[string]any{"alg": "ES256", "kid": "ec-1"}, baseClaims(), func(in string) []byte {
		h := sha256.Sum256([]byte(in))
		r, s, sErr := ecdsa.Sign(rand.Reader, ecKey, h[:])
		if sErr != nil {
			t.Fatal(sErr)
		}
		sig := make([]byte, 64)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:])
		return sig
	})
	if _, err := prov.VerifyIDToken(context.Background(), esTok, "nonce-1"); err != nil {
		t.Fatalf("ES256 VerifyIDToken failed: %v", err)
	}

	// Reject ASN.1 DER signature for ES256!
	derTok := signJWT(t, map[string]any{"alg": "ES256", "kid": "ec-1"}, baseClaims(), func(in string) []byte {
		h := sha256.Sum256([]byte(in))
		r, s, sErr := ecdsa.Sign(rand.Reader, ecKey, h[:])
		if sErr != nil {
			t.Fatal(sErr)
		}
		der, _ := asn1.Marshal(struct{ R, S *big.Int }{r, s})
		return der
	})
	if _, err := prov.VerifyIDToken(context.Background(), derTok, "nonce-1"); err == nil {
		t.Fatal("ES256 MUST reject ASN.1 DER signature")
	}

	// 3. EdDSA Ed25519 signature.
	edTok := signJWT(t, map[string]any{"alg": "EdDSA", "kid": "ed-1"}, baseClaims(), func(in string) []byte {
		return ed25519.Sign(edPriv, []byte(in))
	})
	if _, err := prov.VerifyIDToken(context.Background(), edTok, "nonce-1"); err != nil {
		t.Fatalf("EdDSA VerifyIDToken failed: %v", err)
	}
}

func TestOIDCProvider_SecurityRejectionsAndSkew(t *testing.T) {
	srv := newTestOIDCServer(t)

	rsa2048, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	rsa1024, err := rsa.GenerateKey(rand.Reader, 1024)
	if err != nil {
		t.Fatal(err)
	}

	srv.jwks = []map[string]any{
		makeRSAJWK("good-rsa", &rsa2048.PublicKey),
		makeRSAJWK("weak-1024", &rsa1024.PublicKey),
	}

	now := time.Unix(1750000000, 0).UTC()
	prov, err := NewOIDCProvider(OIDCProviderCfg{
		ID:           "idp",
		Issuer:       srv.issuer,
		ClientID:     "relay-client",
		ClientSecret: "super-secret-hmac-trap",
	},
		WithIdPHTTPClient(srv.srv.Client()),
		WithIdPClock(func() time.Time { return now }),
		WithJWKSRefreshCooldown(30*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}

	signRSA := func(kid string, key *rsa.PrivateKey, claims map[string]any) string {
		return signJWT(t, map[string]any{"alg": "RS256", "kid": kid}, claims, func(in string) []byte {
			h := sha256.Sum256([]byte(in))
			sig, _ := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, h[:])
			return sig
		})
	}
	validClaims := func() map[string]any {
		return map[string]any{
			"iss":            srv.issuer,
			"sub":            "sub-1",
			"aud":            "relay-client",
			"iat":            now.Unix(),
			"exp":            now.Add(5 * time.Minute).Unix(),
			"nonce":          "good-nonce",
			"email":          "u@example.com",
			"email_verified": true,
		}
	}

	// Reject alg=none.
	noneTok := signJWT(t, map[string]any{"alg": "none"}, validClaims(), func(string) []byte { return nil })
	if _, err := prov.VerifyIDToken(context.Background(), noneTok, "good-nonce"); err == nil {
		t.Fatal("must reject alg=none")
	}

	// Reject alg=HS256 even when signed with client_secret.
	hsTok := signJWT(t, map[string]any{"alg": "HS256"}, validClaims(), func(in string) []byte {
		mac := hmac.New(sha256.New, []byte("super-secret-hmac-trap"))
		mac.Write([]byte(in))
		return mac.Sum(nil)
	})
	if _, err := prov.VerifyIDToken(context.Background(), hsTok, "good-nonce"); err == nil {
		t.Fatal("must reject alg=HS256")
	}

	// Reject < 2048-bit RSA key.
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("weak-1024", rsa1024, validClaims()), "good-nonce"); err == nil {
		t.Fatal("must reject 1024-bit RSA key")
	}

	// Reject iss mismatch.
	c := validClaims()
	c["iss"] = "https://evil.example.com"
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("must reject iss mismatch")
	}

	// Reject aud mismatch, multi-aud missing azp, wrong azp.
	c = validClaims()
	c["aud"] = "wrong-client"
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("must reject aud mismatch")
	}
	c = validClaims()
	c["aud"] = []string{"relay-client", "other-aud"}
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("must reject multi-aud without azp")
	}
	c["azp"] = "other-aud"
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("must reject wrong azp")
	}
	c["azp"] = "relay-client"
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err != nil {
		t.Fatalf("multi-aud with valid azp should pass: %v", err)
	}

	// Constant-time nonce enforcement.
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, validClaims()), "wrong-nonce"); err == nil {
		t.Fatal("must reject mismatched nonce")
	}

	// 30s clock skew on exp, nbf, iat.
	c = validClaims()
	c["exp"] = now.Add(-29 * time.Second).Unix()
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err != nil {
		t.Fatalf("exp within 30s skew should pass: %v", err)
	}
	c["exp"] = now.Add(-31 * time.Second).Unix()
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("exp beyond 30s skew must fail")
	}
	c = validClaims()
	c["nbf"] = now.Add(29 * time.Second).Unix()
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err != nil {
		t.Fatalf("nbf within 30s skew should pass: %v", err)
	}
	c["nbf"] = now.Add(31 * time.Second).Unix()
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("nbf beyond 30s skew must fail")
	}
	c = validClaims()
	c["iat"] = now.Add(31 * time.Second).Unix()
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce"); err == nil {
		t.Fatal("iat beyond 30s skew must fail")
	}

	// email_verified string "true" must not set EmailVerified == true.
	c = validClaims()
	c["email_verified"] = "true"
	id, err := prov.VerifyIDToken(context.Background(), signRSA("good-rsa", rsa2048, c), "good-nonce")
	if err != nil {
		t.Fatalf("unexpected error with string email_verified: %v", err)
	}
	if id.EmailVerified {
		t.Fatal("email_verified='true' string must be treated as EmailVerified=false")
	}

	// Rate-limited unknown-kid JWKS refresh (advance past cooldown triggered by weak-1024).
	now = now.Add(31 * time.Second)
	rsaRotated, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	srv.jwks = append(srv.jwks, makeRSAJWK("rotated-1", &rsaRotated.PublicKey))
	hitsBefore := srv.jwksHits.Load()
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("rotated-1", rsaRotated, validClaims()), "good-nonce"); err != nil {
		t.Fatalf("expected unknown-kid refresh to succeed: %v", err)
	}
	if srv.jwksHits.Load() != hitsBefore+1 {
		t.Fatalf("expected exactly 1 JWKS refresh, got %d", srv.jwksHits.Load()-hitsBefore)
	}
	// Second unknown kid within 30s cooldown must NOT trigger another HTTP fetch!
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("unknown-2", rsaRotated, validClaims()), "good-nonce"); err == nil {
		t.Fatal("unknown-2 should fail")
	}
	if srv.jwksHits.Load() != hitsBefore+1 {
		t.Fatalf("expected unknown-kid refresh rate-limited within 30s cooldown, hits=%d", srv.jwksHits.Load()-hitsBefore)
	}

	// Advance clock past 30s cooldown: refresh happens again.
	now = now.Add(31 * time.Second)
	if _, err := prov.VerifyIDToken(context.Background(), signRSA("unknown-3", rsaRotated, validClaims()), "good-nonce"); err == nil {
		t.Fatal("unknown-3 should fail")
	}
	if srv.jwksHits.Load() != hitsBefore+2 {
		t.Fatalf("expected refresh after cooldown elapsed, got hits=%d", srv.jwksHits.Load()-hitsBefore)
	}
}

func TestOIDCProvider_OversizeAndDowngradeRejected(t *testing.T) {
	srv := newTestOIDCServer(t)
	srv.oversize = true
	prov, err := NewOIDCProvider(OIDCProviderCfg{
		ID:           "idp",
		Issuer:       srv.issuer,
		ClientID:     "c",
		ClientSecret: "s",
	}, WithIdPHTTPClient(srv.srv.Client()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prov.AuthCodeURL(context.Background(), "st", "nn", "cc", "https://r/cb"); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("expected >1 MiB discovery response error, got %v", err)
	}

	srv.oversize = false
	srv.badHTTPURI = true
	if _, err := prov.AuthCodeURL(context.Background(), "st", "nn", "cc", "https://r/cb"); err == nil {
		t.Fatal("expected http:// jwks_uri in discovery to fail")
	}
}

func TestGitHubProvider_UserAndEmails(t *testing.T) {
	var emailsResp []githubEmailEntry
	var tokenErr string
	var gotAccept string

	mux := http.NewServeMux()
	mux.HandleFunc("POST /login/oauth/access_token", func(w http.ResponseWriter, r *http.Request) {
		gotAccept = r.Header.Get("Accept")
		w.Header().Set("Content-Type", "application/json")
		if tokenErr != "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"error": tokenErr})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "gho_test_tok", "token_type": "bearer"})
	})
	mux.HandleFunc("GET /user", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer gho_test_tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    987654321,
			"login": "octocat",
			"name":  "The Octocat",
			"email": "unverified-profile@example.com",
		})
	})
	mux.HandleFunc("GET /user/emails", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(emailsResp)
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()

	gh, err := NewGitHubProvider(GitHubProviderCfg{
		ClientID:     "gh-cid",
		ClientSecret: "gh-sec",
		BaseURL:      srv.URL,
		APIBaseURL:   srv.URL,
	}, WithIdPHTTPClient(srv.Client()))
	if err != nil {
		t.Fatalf("NewGitHubProvider: %v", err)
	}

	// 1. Prefer primary+verified over secondary verified, ignore primary+unverified.
	emailsResp = []githubEmailEntry{
		{Email: "secondary@example.com", Primary: false, Verified: true},
		{Email: "primary-verified@example.com", Primary: true, Verified: true},
	}
	id, err := gh.ExchangeAndVerify(context.Background(), "gh-code", "", "ver", "https://relay.example.com/oauth/callback/github")
	if err != nil {
		t.Fatalf("ExchangeAndVerify: %v", err)
	}
	if gotAccept != "application/json" {
		t.Fatalf("expected Accept: application/json on /login/oauth/access_token, got %q", gotAccept)
	}
	if id.Subject != "987654321" || id.Email != "primary-verified@example.com" || !id.EmailVerified {
		t.Fatalf("unexpected GitHub VerifiedIdentity: %+v", id)
	}

	// 2. Ignore unverified primary and pick verified secondary.
	emailsResp = []githubEmailEntry{
		{Email: "spoofed@example.com", Primary: true, Verified: false},
		{Email: "real@example.com", Primary: false, Verified: true},
	}
	id, err = gh.ExchangeAndVerify(context.Background(), "gh-code", "", "ver", "https://relay.example.com/oauth/callback/github")
	if err != nil {
		t.Fatalf("ExchangeAndVerify: %v", err)
	}
	if id.Email != "real@example.com" || !id.EmailVerified {
		t.Fatalf("expected verified secondary email, got %+v", id)
	}

	// 3. No verified emails -> EmailVerified == false.
	emailsResp = []githubEmailEntry{
		{Email: "spoofed@example.com", Primary: true, Verified: false},
	}
	id, err = gh.ExchangeAndVerify(context.Background(), "gh-code", "", "ver", "https://relay.example.com/oauth/callback/github")
	if err != nil {
		t.Fatalf("ExchangeAndVerify: %v", err)
	}
	if id.EmailVerified || id.Email != "" {
		t.Fatalf("expected empty unverified email, got %+v", id)
	}

	// 4. Error JSON in 200 response from /login/oauth/access_token fails closed.
	tokenErr = "bad_verification_code"
	if _, err := gh.ExchangeAndVerify(context.Background(), "bad", "", "ver", "https://relay.example.com/oauth/callback/github"); err == nil {
		t.Fatal("expected bad_verification_code error")
	}
}

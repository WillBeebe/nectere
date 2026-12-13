package relay

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	oidcClockSkew        = 30 * time.Second
	oidcDiscoveryTTL     = 1 * time.Hour
	oidcDefaultJWKSTTL   = 15 * time.Minute
	oidcMinJWKSTTL       = 1 * time.Minute
	oidcMaxJWKSTTL       = 1 * time.Hour
	oidcMinRSABits       = 2048
	oidcMaxSubjectLength = 255
)

type oidcDiscoveryDoc struct {
	Issuer                           string   `json:"issuer"`
	AuthorizationEndpoint            string   `json:"authorization_endpoint"`
	TokenEndpoint                    string   `json:"token_endpoint"`
	JWKSURI                          string   `json:"jwks_uri"`
	IDTokenSigningAlgValuesSupported []string `json:"id_token_signing_alg_values_supported"`
}

type oidcJWK struct {
	Kid string
	Kty string
	Alg string
	RSA *rsa.PublicKey
	EC  *ecdsa.PublicKey
	Ed  ed25519.PublicKey
}

// OIDCProvider implements IdentityProvider using OIDC Discovery, bounded JWKS caching,
// and strict JWT signature & claims validation (RS256 >= 2048-bit, ES256 P-256, EdDSA Ed25519).
type OIDCProvider struct {
	cfg             OIDCProviderCfg
	client          *http.Client
	now             func() time.Time
	refreshCooldown time.Duration

	discMu       sync.Mutex
	discoveryDoc *oidcDiscoveryDoc
	discoveryExp time.Time

	jwksMu                sync.Mutex
	jwksKeys              []oidcJWK
	jwksExp               time.Time
	lastUnknownKidRefresh time.Time
}

// NewOIDCProvider validates cfg and constructs a new generic OIDC provider adapter.
func NewOIDCProvider(cfg OIDCProviderCfg, opts ...ProviderOption) (*OIDCProvider, error) {
	cfg.ID = strings.ToLower(strings.TrimSpace(cfg.ID))
	if cfg.ID == "" {
		cfg.ID = "oidc"
	}
	if !providerIDPattern.MatchString(cfg.ID) {
		return nil, fmt.Errorf("oidc provider id %q invalid", cfg.ID)
	}
	cfg.DisplayName = strings.TrimSpace(cfg.DisplayName)
	if cfg.DisplayName == "" {
		cfg.DisplayName = cfg.ID
	}
	cfg.Issuer = strings.TrimSpace(cfg.Issuer)
	if err := validateHTTPSIdPURL(cfg.Issuer); err != nil {
		return nil, fmt.Errorf("oidc[%q] issuer: %w", cfg.ID, err)
	}
	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	if cfg.ClientID == "" {
		return nil, fmt.Errorf("oidc[%q] client_id is required", cfg.ID)
	}
	cfg.ClientSecret = strings.TrimSpace(cfg.ClientSecret)
	if cfg.ClientSecret == "" {
		return nil, fmt.Errorf("oidc[%q] client_secret is required", cfg.ID)
	}
	algs, err := normalizeOIDCAllowedAlgs(cfg.AllowedAlgs)
	if err != nil {
		return nil, fmt.Errorf("oidc[%q] allowed_algs: %w", cfg.ID, err)
	}
	cfg.AllowedAlgs = algs
	cfg.Scopes = normalizeOIDCScopes(cfg.Scopes)
	cfg.HostedDomain = strings.TrimSpace(cfg.HostedDomain)

	po := resolveProviderOptions(opts)
	return &OIDCProvider{
		cfg:             cfg,
		client:          po.httpClient,
		now:             po.now,
		refreshCooldown: po.jwksRefreshCooldown,
	}, nil
}

func (p *OIDCProvider) ID() string          { return p.cfg.ID }
func (p *OIDCProvider) DisplayName() string { return p.cfg.DisplayName }
func (p *OIDCProvider) Type() string        { return "oidc" }

// AuthCodeURL discovers the authorization endpoint and constructs the upstream OIDC auth redirect URL.
func (p *OIDCProvider) AuthCodeURL(ctx context.Context, state, nonce, codeChallenge, redirectURI string) (string, error) {
	if strings.TrimSpace(state) == "" || strings.TrimSpace(nonce) == "" || strings.TrimSpace(redirectURI) == "" {
		return "", errors.New("oidc: state, nonce, and redirectURI are required")
	}
	doc, err := p.discover(ctx)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(doc.AuthorizationEndpoint)
	if err != nil {
		return "", fmt.Errorf("oidc: parse authorization_endpoint: %w", err)
	}
	q := u.Query()
	q.Set("response_type", "code")
	q.Set("client_id", p.cfg.ClientID)
	q.Set("redirect_uri", redirectURI)
	q.Set("scope", strings.Join(p.cfg.Scopes, " "))
	q.Set("state", state)
	q.Set("nonce", nonce)
	if codeChallenge != "" {
		q.Set("code_challenge", codeChallenge)
		q.Set("code_challenge_method", "S256")
	}
	if p.cfg.HostedDomain != "" {
		q.Set("hd", p.cfg.HostedDomain)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// ExchangeAndVerify exchanges the upstream authorization code for an ID token and verifies it.
func (p *OIDCProvider) ExchangeAndVerify(ctx context.Context, code, nonce, codeVerifier, redirectURI string) (VerifiedIdentity, error) {
	if strings.TrimSpace(code) == "" || strings.TrimSpace(nonce) == "" || strings.TrimSpace(redirectURI) == "" {
		return VerifiedIdentity{}, errors.New("oidc: code, nonce, and redirectURI are required")
	}
	doc, err := p.discover(ctx)
	if err != nil {
		return VerifiedIdentity{}, err
	}

	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"client_id":     {p.cfg.ClientID},
		"client_secret": {p.cfg.ClientSecret},
	}
	if codeVerifier != "" {
		form.Set("code_verifier", codeVerifier)
	}

	req, err := http.NewRequest(http.MethodPost, doc.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return VerifiedIdentity{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	status, _, body, err := doBoundedHTTPSRequest(ctx, p.client, req, MaxIdPResponseBytes)
	if err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc token exchange: %w", err)
	}
	var tokResp struct {
		IDToken          string `json:"id_token"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	if err := json.Unmarshal(body, &tokResp); err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc token response json (status %d): %w", status, err)
	}
	if status < 200 || status >= 300 || tokResp.Error != "" {
		return VerifiedIdentity{}, fmt.Errorf("oidc token exchange failed (status %d, error=%q): %s", status, tokResp.Error, tokResp.ErrorDescription)
	}
	if strings.TrimSpace(tokResp.IDToken) == "" {
		return VerifiedIdentity{}, errors.New("oidc token response missing id_token")
	}
	return p.VerifyIDToken(ctx, tokResp.IDToken, nonce)
}

// VerifyIDToken verifies an OIDC ID token's signature (against cached/refreshed JWKS)
// and validates iss, aud/azp, exp/nbf/iat (with 30s skew), and constant-time nonce.
func (p *OIDCProvider) VerifyIDToken(ctx context.Context, rawJWT, expectedNonce string) (VerifiedIdentity, error) {
	parts := strings.Split(rawJWT, ".")
	if len(parts) != 3 {
		return VerifiedIdentity{}, errors.New("oidc: invalid JWT segment count")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc: decode JWT header: %w", err)
	}
	var header struct {
		Alg  string   `json:"alg"`
		Kid  string   `json:"kid"`
		Typ  string   `json:"typ"`
		Crit []string `json:"crit"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc: parse JWT header: %w", err)
	}
	if len(header.Crit) > 0 {
		return VerifiedIdentity{}, fmt.Errorf("oidc: unsupported JWT crit header %v", header.Crit)
	}
	if !slices.Contains(p.cfg.AllowedAlgs, header.Alg) {
		return VerifiedIdentity{}, fmt.Errorf("oidc: disallowed JWT alg %q", header.Alg)
	}

	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc: decode JWT signature: %w", err)
	}

	signingInput := parts[0] + "." + parts[1]
	if err := p.verifyJWTSignature(ctx, header.Alg, header.Kid, signingInput, sigBytes); err != nil {
		return VerifiedIdentity{}, err
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc: decode JWT payload: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(payloadBytes))
	dec.UseNumber()
	var claims map[string]any
	if err := dec.Decode(&claims); err != nil {
		return VerifiedIdentity{}, fmt.Errorf("oidc: parse JWT claims: %w", err)
	}

	iss, _ := claims["iss"].(string)
	if iss != p.cfg.Issuer {
		return VerifiedIdentity{}, fmt.Errorf("oidc: issuer mismatch: got %q, want %q", iss, p.cfg.Issuer)
	}
	sub, _ := claims["sub"].(string)
	sub = strings.TrimSpace(sub)
	if sub == "" || len(sub) > oidcMaxSubjectLength {
		return VerifiedIdentity{}, errors.New("oidc: missing or invalid sub claim")
	}

	audList, err := parseAudienceClaim(claims["aud"])
	if err != nil || !slices.Contains(audList, p.cfg.ClientID) {
		return VerifiedIdentity{}, errors.New("oidc: aud claim does not include client_id")
	}
	azp, hasAzp := claims["azp"].(string)
	if len(audList) > 1 && strings.TrimSpace(azp) == "" {
		return VerifiedIdentity{}, errors.New("oidc: multi-audience token requires azp claim")
	}
	if hasAzp && azp != p.cfg.ClientID {
		return VerifiedIdentity{}, fmt.Errorf("oidc: azp mismatch: got %q, want %q", azp, p.cfg.ClientID)
	}

	now := p.now().UTC()
	expTime, ok, err := parseNumericTimeClaim(claims, "exp")
	if err != nil || !ok {
		return VerifiedIdentity{}, errors.New("oidc: missing or invalid exp claim")
	}
	if now.After(expTime.Add(oidcClockSkew)) {
		return VerifiedIdentity{}, errors.New("oidc: ID token expired")
	}
	if nbfTime, hasNbf, err := parseNumericTimeClaim(claims, "nbf"); err != nil {
		return VerifiedIdentity{}, errors.New("oidc: invalid nbf claim")
	} else if hasNbf && nbfTime.After(now.Add(oidcClockSkew)) {
		return VerifiedIdentity{}, errors.New("oidc: ID token not yet valid (nbf)")
	}
	iatTime, hasIAT, err := parseNumericTimeClaim(claims, "iat")
	if err != nil || !hasIAT {
		return VerifiedIdentity{}, errors.New("oidc: missing or invalid iat claim")
	}
	if iatTime.After(now.Add(oidcClockSkew)) {
		return VerifiedIdentity{}, errors.New("oidc: ID token issued in the future (iat)")
	}

	gotNonce, _ := claims["nonce"].(string)
	if expectedNonce != "" {
		if gotNonce == "" || subtle.ConstantTimeCompare([]byte(gotNonce), []byte(expectedNonce)) != 1 {
			return VerifiedIdentity{}, errors.New("oidc: nonce mismatch")
		}
	} else if gotNonce != "" {
		return VerifiedIdentity{}, errors.New("oidc: unexpected nonce claim")
	}

	hd, _ := claims["hd"].(string)
	if p.cfg.HostedDomain != "" && hd != p.cfg.HostedDomain {
		return VerifiedIdentity{}, fmt.Errorf("oidc: hosted domain %q mismatch", hd)
	}

	email, _ := claims["email"].(string)
	emailVerified, evIsBool := claims["email_verified"].(bool)
	if !evIsBool {
		emailVerified = false
	}
	name, _ := claims["name"].(string)
	prefUser, _ := claims["preferred_username"].(string)

	return VerifiedIdentity{
		Provider:          p.cfg.ID,
		Subject:           sub,
		Email:             strings.TrimSpace(email),
		EmailVerified:     emailVerified,
		Name:              strings.TrimSpace(name),
		PreferredUsername: strings.TrimSpace(prefUser),
		HostedDomain:      strings.TrimSpace(hd),
	}, nil
}

func (p *OIDCProvider) verifyJWTSignature(ctx context.Context, alg, kid, signingInput string, sig []byte) error {
	keys, err := p.getJWKS(ctx, false)
	if err != nil {
		return err
	}
	candidates := filterMatchingJWKs(keys, alg, kid)
	if len(candidates) == 0 && kid != "" {
		refreshed, rErr := p.refreshJWKSUnknownKid(ctx)
		if rErr == nil {
			candidates = filterMatchingJWKs(refreshed, alg, kid)
		}
	}
	if len(candidates) == 0 {
		return fmt.Errorf("oidc: no matching JWK for alg=%q kid=%q", alg, kid)
	}
	if kid == "" && len(candidates) > 1 {
		return fmt.Errorf("oidc: missing kid with %d compatible JWKS keys", len(candidates))
	}

	for _, key := range candidates {
		if verifyWithJWK(key, alg, signingInput, sig) {
			return nil
		}
	}
	return errors.New("oidc: JWT signature verification failed")
}

func filterMatchingJWKs(keys []oidcJWK, alg, kid string) []oidcJWK {
	var out []oidcJWK
	for _, k := range keys {
		if kid != "" && k.Kid != kid {
			continue
		}
		if k.Alg != "" && k.Alg != alg {
			continue
		}
		switch alg {
		case "RS256":
			if k.RSA != nil {
				out = append(out, k)
			}
		case "ES256":
			if k.EC != nil {
				out = append(out, k)
			}
		case "EdDSA":
			if len(k.Ed) == ed25519.PublicKeySize {
				out = append(out, k)
			}
		}
	}
	return out
}

func verifyWithJWK(k oidcJWK, alg, signingInput string, sig []byte) bool {
	switch alg {
	case "RS256":
		if k.RSA == nil || k.RSA.N.BitLen() < oidcMinRSABits {
			return false
		}
		digest := sha256.Sum256([]byte(signingInput))
		return rsa.VerifyPKCS1v15(k.RSA, crypto.SHA256, digest[:], sig) == nil
	case "ES256":
		// RFC 7518 §3.4: ES256 signatures MUST be raw 64-byte R || S (never ASN.1 DER).
		if k.EC == nil || len(sig) != 64 {
			return false
		}
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		order := k.EC.Curve.Params().N
		if r.Sign() <= 0 || s.Sign() <= 0 || r.Cmp(order) >= 0 || s.Cmp(order) >= 0 {
			return false
		}
		digest := sha256.Sum256([]byte(signingInput))
		return ecdsa.Verify(k.EC, digest[:], r, s)
	case "EdDSA":
		if len(k.Ed) != ed25519.PublicKeySize || len(sig) != ed25519.SignatureSize {
			return false
		}
		return ed25519.Verify(k.Ed, []byte(signingInput), sig)
	default:
		return false
	}
}

func (p *OIDCProvider) discover(ctx context.Context) (*oidcDiscoveryDoc, error) {
	p.discMu.Lock()
	defer p.discMu.Unlock()

	now := p.now().UTC()
	if p.discoveryDoc != nil && now.Before(p.discoveryExp) {
		return p.discoveryDoc, nil
	}

	discURL := strings.TrimRight(p.cfg.Issuer, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequest(http.MethodGet, discURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")

	status, _, body, err := doBoundedHTTPSRequest(ctx, p.client, req, MaxIdPResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("oidc discovery fetch: %w", err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("oidc discovery HTTP %d", status)
	}

	var doc oidcDiscoveryDoc
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("oidc discovery parse: %w", err)
	}
	if doc.Issuer != p.cfg.Issuer {
		return nil, fmt.Errorf("oidc discovery issuer %q mismatch (want %q)", doc.Issuer, p.cfg.Issuer)
	}
	for label, endpoint := range map[string]string{
		"authorization_endpoint": doc.AuthorizationEndpoint,
		"token_endpoint":         doc.TokenEndpoint,
		"jwks_uri":               doc.JWKSURI,
	} {
		if err := validateHTTPSIdPURL(endpoint); err != nil {
			return nil, fmt.Errorf("oidc discovery %s: %w", label, err)
		}
	}
	if len(doc.IDTokenSigningAlgValuesSupported) > 0 {
		hasAllowed := false
		for _, a := range p.cfg.AllowedAlgs {
			if slices.Contains(doc.IDTokenSigningAlgValuesSupported, a) {
				hasAllowed = true
				break
			}
		}
		if !hasAllowed {
			return nil, fmt.Errorf("oidc discovery supports none of allowed_algs %v", p.cfg.AllowedAlgs)
		}
	}

	p.discoveryDoc = &doc
	p.discoveryExp = now.Add(oidcDiscoveryTTL)
	return p.discoveryDoc, nil
}

func (p *OIDCProvider) getJWKS(ctx context.Context, force bool) ([]oidcJWK, error) {
	doc, err := p.discover(ctx)
	if err != nil {
		return nil, err
	}

	p.jwksMu.Lock()
	defer p.jwksMu.Unlock()

	now := p.now().UTC()
	if !force && p.jwksKeys != nil && now.Before(p.jwksExp) {
		return p.jwksKeys, nil
	}
	return p.fetchJWKSFromLocked(ctx, doc.JWKSURI, now)
}

func (p *OIDCProvider) refreshJWKSUnknownKid(ctx context.Context) ([]oidcJWK, error) {
	doc, err := p.discover(ctx)
	if err != nil {
		return nil, err
	}

	p.jwksMu.Lock()
	defer p.jwksMu.Unlock()

	now := p.now().UTC()
	if !p.lastUnknownKidRefresh.IsZero() && now.Sub(p.lastUnknownKidRefresh) < p.refreshCooldown {
		return p.jwksKeys, errors.New("oidc: jwks refresh rate-limited")
	}
	p.lastUnknownKidRefresh = now
	return p.fetchJWKSFromLocked(ctx, doc.JWKSURI, now)
}

func (p *OIDCProvider) fetchJWKSFromLocked(ctx context.Context, jwksURI string, now time.Time) ([]oidcJWK, error) {
	req, err := http.NewRequest(http.MethodGet, jwksURI, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")

	status, hdr, body, err := doBoundedHTTPSRequest(ctx, p.client, req, MaxIdPResponseBytes)
	if err != nil {
		return nil, fmt.Errorf("oidc jwks fetch: %w", err)
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("oidc jwks HTTP %d", status)
	}

	var jwksResp struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal(body, &jwksResp); err != nil {
		return nil, fmt.Errorf("oidc jwks parse: %w", err)
	}

	parsed := make([]oidcJWK, 0, len(jwksResp.Keys))
	for _, rawKey := range jwksResp.Keys {
		k, ok := parseOIDCJWK(rawKey)
		if ok {
			parsed = append(parsed, k)
		}
	}
	ttl := parseJWKSCacheTTL(hdr.Get("Cache-Control"))
	p.jwksKeys = parsed
	p.jwksExp = now.Add(ttl)
	return parsed, nil
}

func parseOIDCJWK(raw json.RawMessage) (oidcJWK, bool) {
	var j struct {
		Kty string `json:"kty"`
		Use string `json:"use"`
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Crv string `json:"crv"`
		N   string `json:"n"`
		E   string `json:"e"`
		X   string `json:"x"`
		Y   string `json:"y"`
	}
	if err := json.Unmarshal(raw, &j); err != nil {
		return oidcJWK{}, false
	}
	if j.Use != "" && j.Use != "sig" {
		return oidcJWK{}, false
	}

	out := oidcJWK{Kid: j.Kid, Kty: j.Kty, Alg: j.Alg}
	switch j.Kty {
	case "RSA":
		if j.Alg != "" && j.Alg != "RS256" {
			return oidcJWK{}, false
		}
		nBytes, err := base64.RawURLEncoding.DecodeString(j.N)
		if err != nil || len(nBytes) == 0 {
			return oidcJWK{}, false
		}
		n := new(big.Int).SetBytes(nBytes)
		if n.BitLen() < oidcMinRSABits {
			return oidcJWK{}, false
		}
		eBytes, err := base64.RawURLEncoding.DecodeString(j.E)
		if err != nil || len(eBytes) == 0 || len(eBytes) > 4 {
			return oidcJWK{}, false
		}
		eVal := new(big.Int).SetBytes(eBytes)
		if !eVal.IsInt64() {
			return oidcJWK{}, false
		}
		ei := eVal.Int64()
		if ei < 3 || ei%2 == 0 || ei > math.MaxInt32 {
			return oidcJWK{}, false
		}
		out.RSA = &rsa.PublicKey{N: n, E: int(ei)}
		return out, true

	case "EC":
		if j.Alg != "" && j.Alg != "ES256" {
			return oidcJWK{}, false
		}
		if j.Crv != "P-256" {
			return oidcJWK{}, false
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(j.X)
		if err != nil || len(xBytes) == 0 || len(xBytes) > 32 {
			return oidcJWK{}, false
		}
		yBytes, err := base64.RawURLEncoding.DecodeString(j.Y)
		if err != nil || len(yBytes) == 0 || len(yBytes) > 32 {
			return oidcJWK{}, false
		}
		uncompressed := make([]byte, 65)
		uncompressed[0] = 0x04
		copy(uncompressed[1+(32-len(xBytes)):33], xBytes)
		copy(uncompressed[33+(32-len(yBytes)):65], yBytes)
		if _, err := ecdh.P256().NewPublicKey(uncompressed); err != nil {
			return oidcJWK{}, false
		}
		out.EC = &ecdsa.PublicKey{
			Curve: elliptic.P256(),
			X:     new(big.Int).SetBytes(uncompressed[1:33]),
			Y:     new(big.Int).SetBytes(uncompressed[33:65]),
		}
		return out, true

	case "OKP":
		if j.Alg != "" && j.Alg != "EdDSA" {
			return oidcJWK{}, false
		}
		if j.Crv != "Ed25519" {
			return oidcJWK{}, false
		}
		xBytes, err := base64.RawURLEncoding.DecodeString(j.X)
		if err != nil || len(xBytes) != ed25519.PublicKeySize {
			return oidcJWK{}, false
		}
		out.Ed = ed25519.PublicKey(xBytes)
		return out, true

	default:
		return oidcJWK{}, false
	}
}

func parseJWKSCacheTTL(cacheControl string) time.Duration {
	for _, part := range strings.Split(cacheControl, ",") {
		part = strings.TrimSpace(strings.ToLower(part))
		if strings.HasPrefix(part, "max-age=") {
			secs, err := strconv.Atoi(strings.TrimPrefix(part, "max-age="))
			if err == nil && secs > 0 {
				d := time.Duration(secs) * time.Second
				if d < oidcMinJWKSTTL {
					return oidcMinJWKSTTL
				}
				if d > oidcMaxJWKSTTL {
					return oidcMaxJWKSTTL
				}
				return d
			}
		}
	}
	return oidcDefaultJWKSTTL
}

func parseAudienceClaim(raw any) ([]string, error) {
	switch v := raw.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return nil, errors.New("empty aud")
		}
		return []string{v}, nil
	case []any:
		if len(v) == 0 {
			return nil, errors.New("empty aud array")
		}
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok || strings.TrimSpace(s) == "" {
				return nil, errors.New("invalid aud element")
			}
			out = append(out, s)
		}
		return out, nil
	default:
		return nil, errors.New("missing or invalid aud")
	}
}

func parseNumericTimeClaim(claims map[string]any, key string) (time.Time, bool, error) {
	raw, exists := claims[key]
	if !exists || raw == nil {
		return time.Time{}, false, nil
	}
	num, ok := raw.(json.Number)
	if !ok {
		return time.Time{}, true, fmt.Errorf("claim %q is not numeric", key)
	}
	if i, err := num.Int64(); err == nil {
		return time.Unix(i, 0).UTC(), true, nil
	}
	f, err := num.Float64()
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return time.Time{}, true, fmt.Errorf("claim %q is invalid number", key)
	}
	sec, frac := math.Modf(f)
	return time.Unix(int64(sec), int64(frac*1e9)).UTC(), true, nil
}

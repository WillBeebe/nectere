package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// MaxIdPResponseBytes caps all discovery, JWKS, token, and userinfo reads to 1 MiB.
	MaxIdPResponseBytes int64 = 1 << 20
	// DefaultIdPHTTPTimeout bounds all upstream IdP HTTP requests to 10 seconds.
	DefaultIdPHTTPTimeout = 10 * time.Second
	// DefaultJWKSRefreshCooldown rate-limits unknown-kid JWKS refreshes.
	DefaultJWKSRefreshCooldown = 30 * time.Second
)

// VerifiedIdentity represents a cryptographically or upstream-verified identity
// returned by an IdentityProvider.
type VerifiedIdentity struct {
	Provider          string
	Subject           string
	Email             string
	EmailVerified     bool
	Name              string
	PreferredUsername string
	HostedDomain      string
}

// IdentityProvider abstracts upstream OIDC and OAuth 2.0 identity providers.
type IdentityProvider interface {
	ID() string
	DisplayName() string
	Type() string
	AuthCodeURL(ctx context.Context, state, nonce, codeChallenge, redirectURI string) (string, error)
	ExchangeAndVerify(ctx context.Context, code, nonce, codeVerifier, redirectURI string) (VerifiedIdentity, error)
}

type providerOptions struct {
	httpClient          *http.Client
	now                 func() time.Time
	jwksRefreshCooldown time.Duration
}

// ProviderOption configures OIDC and GitHub IdentityProvider construction.
type ProviderOption func(*providerOptions)

// WithIdPHTTPClient overrides the HTTP client used by upstream IdP requests.
func WithIdPHTTPClient(c *http.Client) ProviderOption {
	return func(o *providerOptions) {
		if c != nil {
			o.httpClient = c
		}
	}
}

// WithIdPClock overrides the time source used by IdP token/cache validation.
func WithIdPClock(now func() time.Time) ProviderOption {
	return func(o *providerOptions) {
		if now != nil {
			o.now = now
		}
	}
}

// WithJWKSRefreshCooldown sets the minimum interval between unknown-kid JWKS refreshes.
func WithJWKSRefreshCooldown(d time.Duration) ProviderOption {
	return func(o *providerOptions) {
		if d > 0 {
			o.jwksRefreshCooldown = d
		}
	}
}

func resolveProviderOptions(opts []ProviderOption) providerOptions {
	po := providerOptions{
		now:                 func() time.Time { return time.Now().UTC() },
		jwksRefreshCooldown: DefaultJWKSRefreshCooldown,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&po)
		}
	}
	if po.httpClient == nil {
		po.httpClient = &http.Client{
			Timeout: DefaultIdPHTTPTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	} else {
		cloned := *po.httpClient
		if cloned.Timeout <= 0 || cloned.Timeout > DefaultIdPHTTPTimeout {
			cloned.Timeout = DefaultIdPHTTPTimeout
		}
		if cloned.CheckRedirect == nil {
			cloned.CheckRedirect = func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}
		}
		po.httpClient = &cloned
	}
	return po
}

// BuildProviders constructs all IdentityProviders configured in cfg in deterministic order.
func BuildProviders(cfg *Config, opts ...ProviderOption) (map[string]IdentityProvider, []IdentityProvider, error) {
	if cfg == nil {
		return nil, nil, errors.New("relay: config is nil")
	}
	byID := make(map[string]IdentityProvider, len(cfg.Providers.OIDC)+1)
	ordered := make([]IdentityProvider, 0, len(cfg.Providers.OIDC)+1)

	for _, oc := range cfg.Providers.OIDC {
		p, err := NewOIDCProvider(oc, opts...)
		if err != nil {
			return nil, nil, err
		}
		if _, dup := byID[p.ID()]; dup {
			return nil, nil, fmt.Errorf("relay: duplicate provider id %q", p.ID())
		}
		byID[p.ID()] = p
		ordered = append(ordered, p)
	}
	if cfg.Providers.GitHub != nil {
		gp, err := NewGitHubProvider(*cfg.Providers.GitHub, opts...)
		if err != nil {
			return nil, nil, err
		}
		if _, dup := byID[gp.ID()]; dup {
			return nil, nil, fmt.Errorf("relay: duplicate provider id %q", gp.ID())
		}
		byID[gp.ID()] = gp
		ordered = append(ordered, gp)
	}
	if len(ordered) == 0 {
		return nil, nil, errors.New("relay: no identity providers configured")
	}
	return byID, ordered, nil
}

func doBoundedHTTPSRequest(ctx context.Context, client *http.Client, req *http.Request, maxBytes int64) (int, http.Header, []byte, error) {
	if req == nil || req.URL == nil {
		return 0, nil, nil, errors.New("idp request URL is nil")
	}
	if !strings.EqualFold(req.URL.Scheme, "https") {
		return 0, nil, nil, fmt.Errorf("idp request URL %q must use https", req.URL.String())
	}
	if maxBytes <= 0 {
		maxBytes = MaxIdPResponseBytes
	}
	reqCtx := ctx
	if reqCtx == nil {
		reqCtx = context.Background()
	}
	if _, hasDeadline := reqCtx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		reqCtx, cancel = context.WithTimeout(reqCtx, DefaultIdPHTTPTimeout)
		defer cancel()
	}
	resp, err := client.Do(req.WithContext(reqCtx))
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()

	body, err := readBoundedBody(resp.Body, maxBytes)
	if err != nil {
		return resp.StatusCode, resp.Header, nil, err
	}
	return resp.StatusCode, resp.Header, body, nil
}

func readBoundedBody(r io.Reader, maxBytes int64) ([]byte, error) {
	lr := io.LimitReader(r, maxBytes+1)
	data, err := io.ReadAll(lr)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("response exceeds %d byte limit", maxBytes)
	}
	return data, nil
}

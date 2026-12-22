package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"gopkg.in/yaml.v3"
)

const (
	defaultGitHubBaseURL    = "https://github.com"
	defaultGitHubAPIBaseURL = "https://api.github.com"
	maxConfigFileBytes      = 2 << 20
)

var (
	// DefaultAllowedRedirectURIs lists the strict default OAuth redirect allowlist
	// used by RFC 7591 dynamic client registration when AllowedRedirectURIs is empty.
	DefaultAllowedRedirectURIs = []string{
		"https://claude.ai/api/mcp/auth_callback",
		"https://claude.com/api/mcp/auth_callback",
	}

	providerIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	peerSlugPattern   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
)

// Config defines the relay server authentication, IdP, and single-tenant allowlist policy.
type Config struct {
	PublicURL              string       `yaml:"public_url" json:"public_url"`
	ListenAddr             string       `yaml:"listen_addr,omitempty" json:"listen_addr,omitempty"`
	DBPath                 string       `yaml:"db_path,omitempty" json:"db_path,omitempty"`
	SidecarURL             string       `yaml:"sidecar_url,omitempty" json:"sidecar_url,omitempty"`
	SidecarToken           string       `yaml:"sidecar_token,omitempty" json:"sidecar_token,omitempty"`
	InsecureDevLoopback    bool         `yaml:"insecure_dev_loopback,omitempty" json:"insecure_dev_loopback,omitempty"`
	AllowLoopbackRedirects bool         `yaml:"allow_loopback_redirects,omitempty" json:"allow_loopback_redirects,omitempty"`
	AllowedRedirectURIs    []string     `yaml:"allowed_redirect_uris,omitempty" json:"allowed_redirect_uris,omitempty"`
	TrustedProxies         []string     `yaml:"trusted_proxies,omitempty" json:"trusted_proxies,omitempty"`
	Providers              ProvidersCfg `yaml:"providers" json:"providers"`
	Users                  []UserRule   `yaml:"users" json:"users"`
}

// ProvidersCfg configures one or more upstream OIDC providers and/or GitHub OAuth 2.0.
type ProvidersCfg struct {
	OIDC   []OIDCProviderCfg  `yaml:"oidc,omitempty" json:"oidc,omitempty"`
	GitHub *GitHubProviderCfg `yaml:"github,omitempty" json:"github,omitempty"`
}

// OIDCProviderCfg configures a generic OIDC provider (Discovery + JWKS).
type OIDCProviderCfg struct {
	ID              string   `yaml:"id" json:"id"`
	DisplayName     string   `yaml:"display_name,omitempty" json:"display_name,omitempty"`
	Issuer          string   `yaml:"issuer" json:"issuer"`
	ClientID        string   `yaml:"client_id" json:"client_id"`
	ClientSecret    string   `yaml:"client_secret,omitempty" json:"client_secret,omitempty"`
	ClientSecretEnv string   `yaml:"client_secret_env,omitempty" json:"client_secret_env,omitempty"`
	Scopes          []string `yaml:"scopes,omitempty" json:"scopes,omitempty"`
	HostedDomain    string   `yaml:"hosted_domain,omitempty" json:"hosted_domain,omitempty"`
	AllowedAlgs     []string `yaml:"allowed_algs,omitempty" json:"allowed_algs,omitempty"`
}

// GitHubProviderCfg configures GitHub OAuth 2.0 authentication.
type GitHubProviderCfg struct {
	ID              string   `yaml:"id,omitempty" json:"id,omitempty"`
	DisplayName     string   `yaml:"display_name,omitempty" json:"display_name,omitempty"`
	ClientID        string   `yaml:"client_id" json:"client_id"`
	ClientSecret    string   `yaml:"client_secret,omitempty" json:"client_secret,omitempty"`
	ClientSecretEnv string   `yaml:"client_secret_env,omitempty" json:"client_secret_env,omitempty"`
	BaseURL         string   `yaml:"base_url,omitempty" json:"base_url,omitempty"`
	APIBaseURL      string   `yaml:"api_base_url,omitempty" json:"api_base_url,omitempty"`
	Scopes          []string `yaml:"scopes,omitempty" json:"scopes,omitempty"`
}

// UserRule authorizes a single allowlisted identity by immutable subject or verified email.
type UserRule struct {
	ID       string   `yaml:"id,omitempty" json:"id,omitempty"`
	Provider string   `yaml:"provider,omitempty" json:"provider,omitempty"`
	Sub      string   `yaml:"sub,omitempty" json:"sub,omitempty"`
	Email    string   `yaml:"email,omitempty" json:"email,omitempty"`
	Scopes   []string `yaml:"scopes" json:"scopes"`
	Peers    []string `yaml:"peers,omitempty" json:"peers,omitempty"`
}

// MatchedUser represents an allowlisted user resolved from a VerifiedIdentity.
type MatchedUser struct {
	UserID   string
	Provider string
	Sub      string
	Email    string
	Scopes   []string
	Peers    []string
	Rule     UserRule
}

// LoadConfig reads, strictly parses (DisallowUnknownFields / KnownFields), normalizes,
// and validates a relay config file, returning any non-fatal security warnings.
func LoadConfig(path string) (*Config, []string, error) {
	cleanPath := strings.TrimSpace(path)
	if cleanPath == "" {
		return nil, nil, errors.New("relay config path is required")
	}
	info, err := os.Stat(cleanPath)
	if err != nil {
		return nil, nil, fmt.Errorf("stat relay config %q: %w", cleanPath, err)
	}
	if info.IsDir() {
		return nil, nil, fmt.Errorf("relay config %q is a directory", cleanPath)
	}
	if info.Size() > maxConfigFileBytes {
		return nil, nil, fmt.Errorf("relay config %q exceeds %d bytes", cleanPath, maxConfigFileBytes)
	}

	var warnings []string
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		warnings = append(warnings, fmt.Sprintf("config file %q has loose permissions %04o; recommend 0600", cleanPath, perm))
	}

	raw, err := os.ReadFile(cleanPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read relay config %q: %w", cleanPath, err)
	}

	cfg, valWarnings, err := ParseConfig(raw)
	if err != nil {
		return nil, warnings, err
	}
	warnings = append(warnings, valWarnings...)
	return cfg, warnings, nil
}

// ParseConfig strictly decodes YAML/JSON bytes (rejecting unknown fields) and validates Config.
func ParseConfig(raw []byte) (*Config, []string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil, errors.New("relay config is empty")
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, nil, fmt.Errorf("parse relay config: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, nil, errors.New("relay config must contain a single YAML/JSON document")
		}
		return nil, nil, fmt.Errorf("parse trailing relay config document: %w", err)
	}

	warnings, err := cfg.Validate()
	if err != nil {
		return nil, warnings, err
	}
	return &cfg, warnings, nil
}

// ValidateConfig loads and validates a relay config file for CLI --check-config.
func ValidateConfig(path string) ([]string, error) {
	_, warnings, err := LoadConfig(path)
	return warnings, err
}

// Validate normalizes and validates cfg in place, returning non-fatal warnings.
func (c *Config) Validate() ([]string, error) {
	if c == nil {
		return nil, errors.New("relay config is nil")
	}
	var warnings []string

	pubURL, err := validatePublicURL(c.PublicURL, c.InsecureDevLoopback)
	if err != nil {
		return nil, err
	}
	c.PublicURL = pubURL

	if strings.TrimSpace(c.SidecarURL) != "" {
		if _, err := parseStrictHTTPURL(c.SidecarURL, true); err != nil {
			return nil, fmt.Errorf("invalid sidecar_url: %w", err)
		}
		c.SidecarURL = strings.TrimRight(strings.TrimSpace(c.SidecarURL), "/")
	}

	for i, rawProxy := range c.TrustedProxies {
		trimmed := strings.TrimSpace(rawProxy)
		if trimmed == "" {
			return nil, fmt.Errorf("trusted_proxies[%d] cannot be empty", i)
		}
		if _, _, err := net.ParseCIDR(trimmed); err != nil {
			if ip := net.ParseIP(trimmed); ip == nil {
				return nil, fmt.Errorf("trusted_proxies[%d] %q must be an IP or CIDR", i, rawProxy)
			}
		}
		c.TrustedProxies[i] = trimmed
	}

	if len(c.AllowedRedirectURIs) > 0 {
		seenRedir := make(map[string]struct{}, len(c.AllowedRedirectURIs))
		normalized := make([]string, 0, len(c.AllowedRedirectURIs))
		for i, rawURI := range c.AllowedRedirectURIs {
			cleanURI := strings.TrimSpace(rawURI)
			if err := validateStrictHTTPSRedirectURI(cleanURI); err != nil {
				return nil, fmt.Errorf("allowed_redirect_uris[%d]: %w", i, err)
			}
			if _, dup := seenRedir[cleanURI]; dup {
				continue
			}
			seenRedir[cleanURI] = struct{}{}
			normalized = append(normalized, cleanURI)
		}
		c.AllowedRedirectURIs = normalized
	}

	providerIDs := make(map[string]struct{})
	if len(c.Providers.OIDC) == 0 && c.Providers.GitHub == nil {
		return nil, errors.New("providers must configure at least one OIDC or GitHub provider")
	}

	for i := range c.Providers.OIDC {
		p := &c.Providers.OIDC[i]
		p.ID = strings.ToLower(strings.TrimSpace(p.ID))
		if p.ID == "" && len(c.Providers.OIDC) == 1 {
			p.ID = "oidc"
		}
		if !providerIDPattern.MatchString(p.ID) {
			return nil, fmt.Errorf("providers.oidc[%d].id %q must match %s", i, p.ID, providerIDPattern.String())
		}
		if _, dup := providerIDs[p.ID]; dup {
			return nil, fmt.Errorf("duplicate provider id %q", p.ID)
		}
		providerIDs[p.ID] = struct{}{}

		p.DisplayName = strings.TrimSpace(p.DisplayName)
		if p.DisplayName == "" {
			p.DisplayName = p.ID
		}
		p.Issuer = strings.TrimSpace(p.Issuer)
		if err := validateHTTPSIdPURL(p.Issuer); err != nil {
			return nil, fmt.Errorf("providers.oidc[%q].issuer: %w", p.ID, err)
		}
		p.ClientID = strings.TrimSpace(p.ClientID)
		if p.ClientID == "" {
			return nil, fmt.Errorf("providers.oidc[%q].client_id is required", p.ID)
		}
		if strings.TrimSpace(p.ClientSecret) == "" && strings.TrimSpace(p.ClientSecretEnv) != "" {
			p.ClientSecret = strings.TrimSpace(os.Getenv(strings.TrimSpace(p.ClientSecretEnv)))
		}
		p.ClientSecret = strings.TrimSpace(p.ClientSecret)
		if p.ClientSecret == "" {
			return nil, fmt.Errorf("providers.oidc[%q].client_secret is required", p.ID)
		}
		algs, err := normalizeOIDCAllowedAlgs(p.AllowedAlgs)
		if err != nil {
			return nil, fmt.Errorf("providers.oidc[%q].allowed_algs: %w", p.ID, err)
		}
		p.AllowedAlgs = algs
		p.Scopes = normalizeOIDCScopes(p.Scopes)
		p.HostedDomain = strings.TrimSpace(p.HostedDomain)
	}

	if gh := c.Providers.GitHub; gh != nil {
		gh.ID = strings.ToLower(strings.TrimSpace(gh.ID))
		if gh.ID == "" {
			gh.ID = "github"
		}
		if !providerIDPattern.MatchString(gh.ID) {
			return nil, fmt.Errorf("providers.github.id %q must match %s", gh.ID, providerIDPattern.String())
		}
		if _, dup := providerIDs[gh.ID]; dup {
			return nil, fmt.Errorf("duplicate provider id %q", gh.ID)
		}
		providerIDs[gh.ID] = struct{}{}

		gh.DisplayName = strings.TrimSpace(gh.DisplayName)
		if gh.DisplayName == "" {
			gh.DisplayName = "GitHub"
		}
		gh.ClientID = strings.TrimSpace(gh.ClientID)
		if gh.ClientID == "" {
			return nil, errors.New("providers.github.client_id is required")
		}
		if strings.TrimSpace(gh.ClientSecret) == "" && strings.TrimSpace(gh.ClientSecretEnv) != "" {
			gh.ClientSecret = strings.TrimSpace(os.Getenv(strings.TrimSpace(gh.ClientSecretEnv)))
		}
		gh.ClientSecret = strings.TrimSpace(gh.ClientSecret)
		if gh.ClientSecret == "" {
			return nil, errors.New("providers.github.client_secret is required")
		}
		gh.BaseURL = strings.TrimRight(strings.TrimSpace(gh.BaseURL), "/")
		if gh.BaseURL == "" {
			gh.BaseURL = defaultGitHubBaseURL
		}
		if err := validateHTTPSIdPURL(gh.BaseURL); err != nil {
			return nil, fmt.Errorf("providers.github.base_url: %w", err)
		}
		gh.APIBaseURL = strings.TrimRight(strings.TrimSpace(gh.APIBaseURL), "/")
		if gh.APIBaseURL == "" {
			gh.APIBaseURL = defaultGitHubAPIBaseURL
		}
		if err := validateHTTPSIdPURL(gh.APIBaseURL); err != nil {
			return nil, fmt.Errorf("providers.github.api_base_url: %w", err)
		}
		if len(gh.Scopes) == 0 {
			gh.Scopes = []string{"read:user", "user:email"}
		} else {
			cleaned := make([]string, 0, len(gh.Scopes))
			for _, sc := range gh.Scopes {
				if trimmed := strings.TrimSpace(sc); trimmed != "" && !slices.Contains(cleaned, trimmed) {
					cleaned = append(cleaned, trimmed)
				}
			}
			if len(cleaned) == 0 {
				cleaned = []string{"read:user", "user:email"}
			}
			gh.Scopes = cleaned
		}
	}

	if len(c.Users) == 0 {
		return nil, errors.New("users allowlist must contain at least one rule")
	}
	hasWildcardPeer := false
	hasConcreteBridgePeer := false
	for i := range c.Users {
		u := &c.Users[i]
		u.ID = strings.TrimSpace(u.ID)
		u.Provider = strings.ToLower(strings.TrimSpace(u.Provider))
		u.Sub = strings.TrimSpace(u.Sub)
		u.Email = strings.TrimSpace(u.Email)
		if u.Sub == "" && u.Email == "" {
			return nil, fmt.Errorf("users[%d]: requires non-empty sub or email", i)
		}
		if u.Email != "" && (strings.ContainsAny(u.Email, " \t\r\n") || !strings.Contains(u.Email, "@")) {
			return nil, fmt.Errorf("users[%d]: invalid email %q", i, u.Email)
		}
		if u.Provider != "" {
			if _, ok := providerIDs[u.Provider]; !ok {
				return nil, fmt.Errorf("users[%d]: unknown provider %q", i, u.Provider)
			}
		}
		if len(u.Scopes) == 0 {
			return nil, fmt.Errorf("users[%d]: scopes must be non-empty", i)
		}
		normScopes, err := NormalizeScopes(u.Scopes)
		if err != nil {
			return nil, fmt.Errorf("users[%d]: %w", i, err)
		}
		u.Scopes = normScopes

		if len(u.Peers) > 0 {
			normPeers := make([]string, 0, len(u.Peers))
			for _, rawPeer := range u.Peers {
				p := strings.TrimSpace(rawPeer)
				if p == "" {
					return nil, fmt.Errorf("users[%d]: peers entry cannot be empty", i)
				}
				if p == "*" {
					hasWildcardPeer = true
					warnings = append(warnings, fmt.Sprintf("users[%d] grants wildcard peers: [\"*\"]", i))
				} else if parsed, err := comlinkbridge.ParseAllowedWorkers(p); err == nil && len(parsed) > 0 {
					hasConcreteBridgePeer = true
				} else if !isValidPeerSlug(p) {
					return nil, fmt.Errorf("users[%d]: invalid peer %q", i, p)
				}
				if !slices.Contains(normPeers, p) {
					normPeers = append(normPeers, p)
				}
			}
			u.Peers = normPeers
		}
	}
	if hasWildcardPeer && !hasConcreteBridgePeer {
		return nil, errors.New(`wildcard peers: ["*"] requires at least one concrete comlink bridge peer`)
	}

	return warnings, nil
}

// EffectiveAllowedRedirectURIs returns the strict HTTPS redirect URI allowlist.
func (c *Config) EffectiveAllowedRedirectURIs() []string {
	if c != nil && len(c.AllowedRedirectURIs) > 0 {
		return slices.Clone(c.AllowedRedirectURIs)
	}
	return slices.Clone(DefaultAllowedRedirectURIs)
}

// IsInsecureLoopbackMode reports whether both InsecureDevLoopback is enabled
// and PublicURL targets a loopback host over HTTP.
func (c *Config) IsInsecureLoopbackMode() bool {
	if c == nil || !c.InsecureDevLoopback {
		return false
	}
	u, err := url.Parse(c.PublicURL)
	if err != nil {
		return false
	}
	return strings.EqualFold(u.Scheme, "http") && activeconv.IsLoopbackURL(c.PublicURL)
}

// MatchUser evaluates VerifiedIdentity against the single-tenant allowlist.
// Immutable Sub matches are strictly preferred over Email matches, and Email
// is matched case-insensitively ONLY when EmailVerified == true.
func (c *Config) MatchUser(id VerifiedIdentity) (MatchedUser, bool) {
	if c == nil {
		return MatchedUser{}, false
	}
	prov := strings.ToLower(strings.TrimSpace(id.Provider))
	sub := strings.TrimSpace(id.Subject)
	email := strings.TrimSpace(id.Email)

	// Pass 1: immutable subject match.
	if sub != "" {
		for _, rule := range c.Users {
			if rule.Sub == "" {
				continue
			}
			if rule.Provider != "" && rule.Provider != prov {
				continue
			}
			if rule.Sub == sub {
				return buildMatchedUser(rule, id), true
			}
		}
	}

	// Pass 2: verified email match (only for rules without an explicit pinned Sub).
	if id.EmailVerified && email != "" {
		for _, rule := range c.Users {
			if rule.Sub != "" || rule.Email == "" {
				continue
			}
			if rule.Provider != "" && rule.Provider != prov {
				continue
			}
			if strings.EqualFold(rule.Email, email) {
				return buildMatchedUser(rule, id), true
			}
		}
	}

	return MatchedUser{}, false
}

func buildMatchedUser(rule UserRule, id VerifiedIdentity) MatchedUser {
	userID := rule.ID
	if userID == "" {
		prov := strings.ToLower(strings.TrimSpace(id.Provider))
		sub := strings.TrimSpace(id.Subject)
		switch {
		case prov != "" && sub != "":
			userID = prov + ":" + sub
		case sub != "":
			userID = sub
		default:
			userID = strings.ToLower(strings.TrimSpace(id.Email))
		}
	}
	return MatchedUser{
		UserID:   userID,
		Provider: strings.ToLower(strings.TrimSpace(id.Provider)),
		Sub:      strings.TrimSpace(id.Subject),
		Email:    strings.TrimSpace(id.Email),
		Scopes:   slices.Clone(rule.Scopes),
		Peers:    slices.Clone(rule.Peers),
		Rule:     rule,
	}
}

// PolicyStore holds an atomically reloadable relay Config snapshot.
type PolicyStore struct {
	path string
	cur  atomic.Pointer[Config]
	mu   sync.Mutex
}

// NewPolicyStore loads, validates, and stores the initial Config from path.
func NewPolicyStore(path string) (*PolicyStore, []string, error) {
	cfg, warnings, err := LoadConfig(path)
	if err != nil {
		return nil, warnings, err
	}
	ps := &PolicyStore{path: strings.TrimSpace(path)}
	ps.cur.Store(cfg)
	return ps, warnings, nil
}

// NewStaticPolicyStore validates and wraps an in-memory Config without a file path.
func NewStaticPolicyStore(cfg *Config) (*PolicyStore, []string, error) {
	if cfg == nil {
		return nil, nil, errors.New("relay config is nil")
	}
	cloned := cloneConfig(cfg)
	warnings, err := cloned.Validate()
	if err != nil {
		return nil, warnings, err
	}
	ps := &PolicyStore{}
	ps.cur.Store(cloned)
	return ps, warnings, nil
}

// Config returns the active immutable Config snapshot.
func (p *PolicyStore) Config() *Config {
	if p == nil {
		return nil
	}
	return p.cur.Load()
}

// Reload re-reads and validates the backing config file atomically.
// If loading or validation fails, the prior active Config is preserved.
func (p *PolicyStore) Reload() ([]string, error) {
	if p == nil {
		return nil, errors.New("policy store is nil")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.path == "" {
		return nil, errors.New("policy store has no backing file path")
	}
	cfg, warnings, err := LoadConfig(p.path)
	if err != nil {
		return warnings, err
	}
	p.cur.Store(cfg)
	return warnings, nil
}

// MatchUser delegates to the active Config snapshot atomically.
func (p *PolicyStore) MatchUser(id VerifiedIdentity) (MatchedUser, bool) {
	cfg := p.Config()
	if cfg == nil {
		return MatchedUser{}, false
	}
	return cfg.MatchUser(id)
}

// WatchSIGHUP listens for SIGHUP until ctx is cancelled, calling Reload() on each
// signal and invoking onReload (when non-nil) with the result.
func (p *PolicyStore) WatchSIGHUP(ctx context.Context, onReload func([]string, error)) {
	if p == nil {
		return
	}
	ch := make(chan os.Signal, 4)
	signal.Notify(ch, syscall.SIGHUP)
	defer signal.Stop(ch)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ch:
			warnings, err := p.Reload()
			if onReload != nil {
				onReload(warnings, err)
			}
		}
	}
}

func cloneConfig(cfg *Config) *Config {
	out := *cfg
	out.AllowedRedirectURIs = slices.Clone(cfg.AllowedRedirectURIs)
	out.TrustedProxies = slices.Clone(cfg.TrustedProxies)
	out.Providers.OIDC = make([]OIDCProviderCfg, len(cfg.Providers.OIDC))
	for i, p := range cfg.Providers.OIDC {
		p.Scopes = slices.Clone(p.Scopes)
		p.AllowedAlgs = slices.Clone(p.AllowedAlgs)
		out.Providers.OIDC[i] = p
	}
	if cfg.Providers.GitHub != nil {
		gh := *cfg.Providers.GitHub
		gh.Scopes = slices.Clone(gh.Scopes)
		out.Providers.GitHub = &gh
	}
	out.Users = make([]UserRule, len(cfg.Users))
	for i, u := range cfg.Users {
		u.Scopes = slices.Clone(u.Scopes)
		u.Peers = slices.Clone(u.Peers)
		out.Users[i] = u
	}
	return &out
}

func validatePublicURL(raw string, insecureDevLoopback bool) (string, error) {
	u, err := parseStrictHTTPURL(raw, insecureDevLoopback)
	if err != nil {
		return "", fmt.Errorf("public_url: %w", err)
	}
	if strings.EqualFold(u.Scheme, "http") && !activeconv.IsLoopbackURL(raw) {
		return "", errors.New("public_url requires https unless insecure_dev_loopback=true with a loopback address")
	}
	if u.Path != "" && u.Path != "/" {
		return "", fmt.Errorf("public_url %q must not include a path", raw)
	}
	u.Path = ""
	return u.String(), nil
}

func validateHTTPSIdPURL(raw string) error {
	u, err := parseStrictHTTPURL(raw, false)
	if err != nil {
		return err
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return fmt.Errorf("URL %q must use https", raw)
	}
	return nil
}

func parseStrictHTTPURL(raw string, allowHTTP bool) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("URL is required")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("parse URL %q: %w", raw, err)
	}
	if u.User != nil {
		return nil, fmt.Errorf("URL %q must not contain userinfo", raw)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("URL %q must not contain query or fragment", raw)
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return nil, fmt.Errorf("URL %q must include a host", raw)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return u, nil
	case "http":
		if !allowHTTP {
			return nil, fmt.Errorf("URL %q must use https", raw)
		}
		return u, nil
	default:
		return nil, fmt.Errorf("URL %q has unsupported scheme %q", raw, u.Scheme)
	}
}

func validateStrictHTTPSRedirectURI(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return errors.New("redirect URI cannot be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid redirect URI %q: %w", raw, err)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return fmt.Errorf("redirect URI %q must use https", raw)
	}
	if u.User != nil || u.Fragment != "" || strings.Contains(trimmed, "#") {
		return fmt.Errorf("redirect URI %q must not contain userinfo or fragment", raw)
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return fmt.Errorf("redirect URI %q must include a host", raw)
	}
	return nil
}

func normalizeOIDCAllowedAlgs(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return []string{"RS256", "ES256", "EdDSA"}, nil
	}
	var out []string
	for _, a := range raw {
		alg := strings.TrimSpace(a)
		switch alg {
		case "RS256", "ES256", "EdDSA":
			if !slices.Contains(out, alg) {
				out = append(out, alg)
			}
		default:
			return nil, fmt.Errorf("unsupported or forbidden OIDC signing alg %q (allowed: RS256, ES256, EdDSA)", a)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("allowed_algs cannot be empty")
	}
	return out, nil
}

func normalizeOIDCScopes(raw []string) []string {
	if len(raw) == 0 {
		return []string{"openid", "email", "profile"}
	}
	out := []string{"openid"}
	for _, s := range raw {
		trimmed := strings.TrimSpace(s)
		if trimmed != "" && !slices.Contains(out, trimmed) {
			out = append(out, trimmed)
		}
	}
	return out
}

func isValidPeerSlug(peer string) bool {
	if peer == "" || peer == "." || peer == ".." {
		return false
	}
	return peerSlugPattern.MatchString(peer)
}

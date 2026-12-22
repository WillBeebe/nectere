// Package vertexmaas implements the Google Cloud Vertex AI Model-as-a-Service
// OpenAI-compatible host Driver, fail-closed ZDR policy validation, GCP
// ADC/gcloud authentication, and Streamable HTTP /mcp execauth tool loop.
package vertexmaas

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/harness"
)

const (
	// EnvOpenAIZDRAttested is the environment variable that attests commercial OpenAI
	// models (gpt-6.*, gpt-5*, gpt-4*, gpt-3*, o1/o3/o4, codex-*) are covered by an
	// active OpenAI Zero Data Retention agreement. Only the exact value "1" satisfies it.
	EnvOpenAIZDRAttested = "NECTERE_OPENAI_ZDR_ATTESTED"

	EnvVertexMaaSEndpoint     = "NECTERE_VERTEX_MAAS_ENDPOINT"
	EnvVertexMaaSProject      = "NECTERE_VERTEX_MAAS_PROJECT"
	EnvVertexMaaSLocation     = "NECTERE_VERTEX_MAAS_LOCATION"
	EnvVertexMaaSToken        = "NECTERE_VERTEX_MAAS_TOKEN"
	EnvVertexMaaSQuotaProject = "NECTERE_VERTEX_MAAS_QUOTA_PROJECT"
	EnvVertexMaaSModel        = "NECTERE_VERTEX_MAAS_MODEL"
	EnvGCloudBin              = "NECTERE_GCLOUD_BIN"

	DefaultLocation       = "global"
	defaultOAuthTokenURI  = "https://oauth2.googleapis.com/token"
	cloudPlatformScope    = "https://www.googleapis.com/auth/cloud-platform"
	maxADCFileBytes       = 1 << 20
	maxTokenResponseBytes = 1 << 20
	tokenRefreshSkew      = 60 * time.Second
	defaultGCloudTokenTTL = 5 * time.Minute
)

var (
	// ErrZDRPolicyDenied is returned when a model or configuration fails
	// fail-closed Vertex MaaS Zero Data Retention (ZDR) validation.
	ErrZDRPolicyDenied = errors.New("vertexmaas: zdr policy denied")
	// ErrAuthUnavailable is returned when GCP ADC/gcloud/token credentials
	// cannot be resolved for live Vertex MaaS requests.
	ErrAuthUnavailable = errors.New("vertexmaas: gcp authentication unavailable")
	// ErrOffline indicates a Vertex MaaS driver is operating in degraded offline mode.
	ErrOffline = fmt.Errorf("vertexmaas: %w", harness.ErrOffline)
	// ErrClosed indicates an operation was attempted after Driver.Close.
	ErrClosed = fmt.Errorf("vertexmaas: %w", harness.ErrClosed)
)

// ZDRPolicy specifies inputs evaluated by ValidateZDRPolicy.
type ZDRPolicy struct {
	Model             string
	Models            []string
	OpenAIZDRAttested bool
	LookupEnv         func(string) (string, bool)
}

// IsPolicyZDRAttested reports whether OpenAI ZDR attestation is active via
// policy.OpenAIZDRAttested or NECTERE_OPENAI_ZDR_ATTESTED=1.
func IsPolicyZDRAttested(policy ZDRPolicy) bool {
	if policy.OpenAIZDRAttested {
		return true
	}
	lookup := policy.LookupEnv
	if lookup == nil {
		lookup = os.LookupEnv
	}
	val, ok := lookup(EnvOpenAIZDRAttested)
	return ok && strings.TrimSpace(val) == "1"
}

// IsConfigZDRAttested reports whether OpenAI ZDR attestation is active for cfg,
// giving Config.ExtraEnv (exact key first, then fail-closed case-insensitive match)
// precedence over Config.Options (fail-closed across matching attestation keys)
// and os.LookupEnv.
func IsConfigZDRAttested(cfg harness.Config) bool {
	if cfg.ExtraEnv != nil {
		if v, ok := cfg.ExtraEnv[EnvOpenAIZDRAttested]; ok {
			return strings.TrimSpace(v) == "1"
		}
		matched := false
		for k, v := range cfg.ExtraEnv {
			if strings.EqualFold(strings.TrimSpace(k), EnvOpenAIZDRAttested) {
				matched = true
				if strings.TrimSpace(v) != "1" {
					return false
				}
			}
		}
		if matched {
			return true
		}
	}
	if cfg.Options != nil {
		matched := false
		for k, raw := range cfg.Options {
			if raw == nil {
				continue
			}
			trimmedKey := strings.TrimSpace(k)
			if !strings.EqualFold(trimmedKey, "openai_zdr_attested") && !strings.EqualFold(trimmedKey, EnvOpenAIZDRAttested) {
				continue
			}
			matched = true
			switch v := raw.(type) {
			case bool:
				if !v {
					return false
				}
			case string:
				if strings.TrimSpace(v) != "1" {
					return false
				}
			default:
				return false
			}
		}
		if matched {
			return true
		}
	}
	val, ok := os.LookupEnv(EnvOpenAIZDRAttested)
	return ok && strings.TrimSpace(val) == "1"
}

// ValidateZDRPolicy enforces fail-closed Zero Data Retention (ZDR) routing policy
// for Vertex MaaS model targets:
//   - Commercial OpenAI models (gpt-6.*, gpt-5*, gpt-4*, gpt-3*, o1/o3/o4, codex-*)
//     are blocked unless OpenAIZDRAttested is true or NECTERE_OPENAI_ZDR_ATTESTED=1.
//   - Open-weight gpt-oss-*, xai/grok-* / grok-*, Google Gemini, and Anthropic
//     Claude models are allowed without OpenAI ZDR attestation.
//   - Empty, malformed, provider-spoofed, or unrecognized models fail closed.
func ValidateZDRPolicy(policy ZDRPolicy) error {
	var models []string
	if len(policy.Models) > 0 {
		models = make([]string, 0, len(policy.Models)+1)
		if strings.TrimSpace(policy.Model) != "" {
			models = append(models, policy.Model)
		}
		models = append(models, policy.Models...)
	} else {
		models = []string{policy.Model}
	}

	attested := IsPolicyZDRAttested(policy)
	for _, raw := range models {
		if err := validateSingleZDRModel(raw, attested); err != nil {
			return err
		}
	}
	return nil
}

// ValidateModelForConfig validates model against fail-closed Vertex MaaS ZDR rules
// using cfg's attestation configuration. It treats IsConfigZDRAttested(cfg) as
// authoritative so explicit opt-outs via Config.Options or case-variant
// Config.ExtraEnv keys cannot fall back to ambient NECTERE_OPENAI_ZDR_ATTESTED=1.
func ValidateModelForConfig(model string, cfg harness.Config) error {
	return ValidateZDRPolicy(ZDRPolicy{
		Model:             model,
		OpenAIZDRAttested: IsConfigZDRAttested(cfg),
		LookupEnv:         func(string) (string, bool) { return "", false },
	})
}

func splitVertexModel(raw string) (providerPrefix, cleanSlug string, ok bool) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" || strings.Contains(trimmed, "..") || strings.ContainsAny(trimmed, " \t\r\n?#\\") {
		return "", "", false
	}
	for _, r := range trimmed {
		if r < 0x20 || r == 0x7f {
			return "", "", false
		}
	}
	slug := trimmed
	if idx := strings.LastIndexByte(trimmed, '/'); idx >= 0 {
		providerPrefix = strings.TrimSpace(trimmed[:idx])
		slug = strings.TrimSpace(trimmed[idx+1:])
		if providerPrefix == "" || slug == "" {
			return "", "", false
		}
	}
	if i := strings.IndexByte(slug, '@'); i >= 0 {
		slug = strings.TrimSpace(slug[:i])
	}
	if i := strings.IndexByte(slug, ':'); i >= 0 {
		slug = strings.TrimSpace(slug[:i])
	}
	slug = normalizeVertexModelSlug(slug)
	if slug == "" {
		return "", "", false
	}
	return providerPrefix, slug, true
}

func normalizeVertexModelSlug(slug string) string {
	id := strings.ToLower(strings.TrimSpace(slug))
	id = strings.TrimSuffix(id, "-maas")
	base, _ := codexmodel.SplitEffort(id)
	id = strings.ToLower(strings.TrimSpace(base))
	if strings.HasPrefix(id, "gpt-6") || strings.HasPrefix(id, "gpt-oss") {
		for _, eff := range []string{"-xhigh", "-high", "-medium", "-med", "-low", "-max", "-minimal"} {
			if strings.HasSuffix(id, eff) {
				id = strings.TrimSuffix(id, eff)
				break
			}
		}
		id = strings.TrimSuffix(id, "-maas")
	}
	return id
}

func isVertexProviderCompatible(prefix string, allowedVendors ...string) bool {
	if prefix == "" {
		return true
	}
	segs := strings.Split(prefix, "/")
	allowedSet := make(map[string]bool, len(allowedVendors)+3)
	allowedSet["vertexai"] = true
	allowedSet["publishers"] = true
	allowedSet["models"] = true
	for _, v := range allowedVendors {
		allowedSet[v] = true
	}
	sawVendor := false
	for _, seg := range segs {
		if seg == "" || !allowedSet[seg] {
			return false
		}
		for _, v := range allowedVendors {
			if seg == v {
				sawVendor = true
			}
		}
	}
	return sawVendor || prefix == "vertexai"
}

func isGPTOSSSlug(slug string) bool {
	return slug == "gpt-oss" || (strings.HasPrefix(slug, "gpt-oss-") && len(slug) > len("gpt-oss-"))
}

func tokenizeModelSlug(s string) map[string]bool {
	tokens := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	out := make(map[string]bool, len(tokens))
	for _, tok := range tokens {
		out[tok] = true
	}
	return out
}

func isCommercialOpenAISlug(slug string) bool {
	for _, pfx := range []string{"gpt-6", "gpt-5", "gpt-4", "gpt-3", "codex-"} {
		if strings.HasPrefix(slug, pfx) {
			return true
		}
	}
	for _, exact := range []string{"codex", "o1", "o3", "o4"} {
		if slug == exact || strings.HasPrefix(slug, exact+"-") {
			return true
		}
	}
	tok := tokenizeModelSlug(slug)
	return tok["gpt"] && !isGPTOSSSlug(slug)
}

func validateSingleZDRModel(raw string, openAIZDRAttested bool) error {
	prefix, slug, ok := splitVertexModel(raw)
	if !ok {
		return fmt.Errorf("%w: invalid or empty model identifier %q", ErrZDRPolicyDenied, raw)
	}
	if isCommercialOpenAISlug(slug) {
		if !isVertexProviderCompatible(prefix, "openai") {
			return fmt.Errorf("%w: mismatched provider prefix %q for OpenAI model %q", ErrZDRPolicyDenied, prefix, raw)
		}
		if !openAIZDRAttested {
			return fmt.Errorf("%w: model %q requires OpenAI ZDR attestation (%s=1)", ErrZDRPolicyDenied, raw, EnvOpenAIZDRAttested)
		}
		return nil
	}

	switch {
	case isGPTOSSSlug(slug):
		if !isVertexProviderCompatible(prefix, "openai") {
			return fmt.Errorf("%w: mismatched provider prefix %q for gpt-oss model %q", ErrZDRPolicyDenied, prefix, raw)
		}
		return nil
	case slug == "grok" || (strings.HasPrefix(slug, "grok-") && len(slug) > len("grok-")):
		if !isVertexProviderCompatible(prefix, "xai") {
			return fmt.Errorf("%w: mismatched provider prefix %q for xAI/Grok model %q", ErrZDRPolicyDenied, prefix, raw)
		}
		return nil
	case slug == "gemini" || (strings.HasPrefix(slug, "gemini-") && len(slug) > len("gemini-")):
		if !isVertexProviderCompatible(prefix, "google") {
			return fmt.Errorf("%w: mismatched provider prefix %q for Google model %q", ErrZDRPolicyDenied, prefix, raw)
		}
		return nil
	case slug == "claude" || (strings.HasPrefix(slug, "claude-") && len(slug) > len("claude-")):
		if !isVertexProviderCompatible(prefix, "anthropic") {
			return fmt.Errorf("%w: mismatched provider prefix %q for Anthropic model %q", ErrZDRPolicyDenied, prefix, raw)
		}
		return nil
	default:
		return fmt.Errorf("%w: unrecognized or unapproved model %q", ErrZDRPolicyDenied, raw)
	}
}

// TokenSource yields bearer access tokens for Vertex MaaS HTTP requests.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// TokenFunc adapts a function to TokenSource.
type TokenFunc func(ctx context.Context) (string, error)

// Token invokes f(ctx).
func (f TokenFunc) Token(ctx context.Context) (string, error) {
	return f(ctx)
}

// InvalidatableTokenSource is an optional TokenSource extension invoked on HTTP 401
// responses to drop cached credentials before retrying.
type InvalidatableTokenSource interface {
	TokenSource
	Invalidate()
}

type cachedTokenSource struct {
	mu        sync.Mutex
	token     string
	expiresAt time.Time
	fetch     func(ctx context.Context) (string, time.Time, error)
}

func (c *cachedTokenSource) Token(ctx context.Context) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.token != "" && (c.expiresAt.IsZero() || time.Until(c.expiresAt) > tokenRefreshSkew) {
		return c.token, nil
	}
	tok, exp, err := c.fetch(ctx)
	if err != nil {
		return "", err
	}
	tok = strings.TrimSpace(tok)
	if tok == "" {
		return "", fmt.Errorf("%w: credential provider returned empty access token", ErrAuthUnavailable)
	}
	c.token = tok
	c.expiresAt = exp
	return tok, nil
}

func (c *cachedTokenSource) Invalidate() {
	c.mu.Lock()
	c.token = ""
	c.expiresAt = time.Time{}
	c.mu.Unlock()
}

type staticTokenSource struct {
	token string
}

func (s staticTokenSource) Token(_ context.Context) (string, error) {
	if strings.TrimSpace(s.token) == "" {
		return "", ErrAuthUnavailable
	}
	return s.token, nil
}

type adcCredentials struct {
	Type           string `json:"type"`
	ClientID       string `json:"client_id"`
	ClientSecret   string `json:"client_secret"`
	RefreshToken   string `json:"refresh_token"`
	TokenURI       string `json:"token_uri"`
	ClientEmail    string `json:"client_email"`
	PrivateKey     string `json:"private_key"`
	PrivateKeyID   string `json:"private_key_id"`
	ProjectID      string `json:"project_id"`
	QuotaProjectID string `json:"quota_project_id"`
}

// ResolveEndpoint determines the Vertex MaaS OpenAI-compatible base URL and optional
// quota project header from cfg, ADC metadata, or gcloud configuration.
func ResolveEndpoint(ctx context.Context, cfg harness.Config, adcQuotaProject string) (endpoint string, quotaProject string, err error) {
	quotaProject = firstNonEmpty(
		optionStr(cfg.Options, "quota_project"),
		envVal(cfg, EnvVertexMaaSQuotaProject),
		envVal(cfg, "VERTEX_MAAS_QUOTA_PROJECT"),
		envVal(cfg, "GOOGLE_CLOUD_QUOTA_PROJECT"),
		adcQuotaProject,
	)

	rawEndpoint := firstNonEmpty(
		cfg.Endpoint,
		optionStr(cfg.Options, "endpoint"),
		optionStr(cfg.Options, "base_url"),
		envVal(cfg, EnvVertexMaaSEndpoint),
		envVal(cfg, "VERTEX_MAAS_ENDPOINT"),
		envVal(cfg, "OPENAI_BASE_URL"),
	)
	if rawEndpoint != "" {
		cleaned, vErr := validateEndpointURL(rawEndpoint)
		if vErr != nil {
			return "", "", vErr
		}
		return cleaned, quotaProject, nil
	}

	project := firstNonEmpty(
		optionStr(cfg.Options, "project"),
		envVal(cfg, EnvVertexMaaSProject),
		envVal(cfg, "VERTEX_MAAS_PROJECT"),
		envVal(cfg, "GOOGLE_CLOUD_PROJECT"),
		envVal(cfg, "GCLOUD_PROJECT"),
		quotaProject,
	)
	if project == "" && !boolOption(cfg.Options, "disable_gcloud_project_lookup") {
		project = resolveGCloudProject(ctx, cfg)
	}
	if project == "" {
		return "", "", errors.New("vertexmaas: endpoint or GCP project is required (set Config.Endpoint, NECTERE_VERTEX_MAAS_ENDPOINT, or GOOGLE_CLOUD_PROJECT)")
	}
	if !isSafePathSegment(project) {
		return "", "", fmt.Errorf("vertexmaas: invalid GCP project %q", project)
	}
	if quotaProject == "" {
		quotaProject = project
	}

	location := firstNonEmpty(
		optionStr(cfg.Options, "location"),
		envVal(cfg, EnvVertexMaaSLocation),
		envVal(cfg, "VERTEX_MAAS_LOCATION"),
		envVal(cfg, "GOOGLE_CLOUD_LOCATION"),
		envVal(cfg, "CLOUD_ML_REGION"),
		DefaultLocation,
	)
	if !isSafePathSegment(location) {
		return "", "", fmt.Errorf("vertexmaas: invalid GCP location %q", location)
	}

	apiVersion := firstNonEmpty(optionStr(cfg.Options, "api_version"), "v1beta1")
	if !isSafePathSegment(apiVersion) {
		return "", "", fmt.Errorf("vertexmaas: invalid Vertex API version %q", apiVersion)
	}

	host := location + "-aiplatform.googleapis.com"
	if strings.EqualFold(location, "global") {
		host = "aiplatform.googleapis.com"
		location = "global"
	}
	built := fmt.Sprintf("https://%s/%s/projects/%s/locations/%s/endpoints/openapi", host, apiVersion, project, location)
	return built, quotaProject, nil
}

func isSafePathSegment(s string) bool {
	if s == "" || s == "." || s == ".." || strings.ContainsAny(s, "/\\?# \t\r\n") {
		return false
	}
	return true
}

func validateEndpointURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("vertexmaas: invalid endpoint URL %q", raw)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && !(scheme == "http" && activeconv.IsLoopbackURL(raw)) {
		return "", fmt.Errorf("vertexmaas: refusing non-HTTPS non-loopback endpoint %q", sanitizeEndpointURL(raw))
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/"), nil
}

func sanitizeEndpointURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/")
}

// ResolveGCPAccessToken resolves a GCP bearer token once using cfg (explicit token,
// GCP ADC JSON, gcloud CLI, or optional GCE metadata).
func ResolveGCPAccessToken(ctx context.Context, cfg harness.Config) (string, error) {
	ts, _, err := ResolveTokenSource(ctx, cfg, nil)
	if err != nil {
		return "", err
	}
	return ts.Token(ctx)
}

// ResolveTokenSource resolves a GCP TokenSource and optional ADC quota_project_id
// from Config options/tokens, ADC JSON files, gcloud CLI, or opt-in GCE metadata.
func ResolveTokenSource(ctx context.Context, cfg harness.Config, httpClient *http.Client) (TokenSource, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Options != nil {
		switch raw := cfg.Options["token_source"].(type) {
		case TokenSource:
			if raw != nil {
				return raw, optionStr(cfg.Options, "quota_project"), nil
			}
		case func(context.Context) (string, error):
			if raw != nil {
				return TokenFunc(raw), optionStr(cfg.Options, "quota_project"), nil
			}
		}
	}

	if tok := firstNonEmpty(
		cfg.AuthToken,
		envVal(cfg, EnvVertexMaaSToken),
		envVal(cfg, "VERTEX_MAAS_ACCESS_TOKEN"),
		envVal(cfg, "GOOGLE_OAUTH_ACCESS_TOKEN"),
	); tok != "" {
		return staticTokenSource{token: tok}, "", nil
	}

	// Explicit ADC path (Options["adc_file"] or GOOGLE_APPLICATION_CREDENTIALS) fails closed if broken.
	explicitADC := firstNonEmpty(optionStr(cfg.Options, "adc_file"), envVal(cfg, "GOOGLE_APPLICATION_CREDENTIALS"))
	if explicitADC != "" {
		ts, qp, err := tokenSourceFromADCFile(explicitADC, httpClient)
		if err != nil {
			return nil, "", fmt.Errorf("%w: %v", ErrAuthUnavailable, err)
		}
		if ts != nil {
			return ts, qp, nil
		}
		// Unrecognized explicit ADC type (e.g. external_account) may be supported by gcloud.
		if gTS, gErr := gcloudTokenSource(ctx, cfg); gErr == nil {
			return gTS, qp, nil
		}
		return nil, "", fmt.Errorf("%w: unsupported ADC credential file %q and gcloud unavailable", ErrAuthUnavailable, explicitADC)
	}

	// Well-known ADC file (~/.config/gcloud/application_default_credentials.json).
	if !boolOption(cfg.Options, "disable_default_adc") {
		if adcPath := defaultADCFilePath(cfg); adcPath != "" {
			if _, statErr := os.Stat(adcPath); statErr == nil {
				ts, qp, err := tokenSourceFromADCFile(adcPath, httpClient)
				if err == nil && ts != nil {
					return ts, qp, nil
				}
				if err == nil && ts == nil {
					if gTS, gErr := gcloudTokenSource(ctx, cfg); gErr == nil {
						return gTS, qp, nil
					}
				}
			}
		}
	}

	// gcloud CLI fallback (application-default print-access-token, then auth print-access-token).
	if gTS, err := gcloudTokenSource(ctx, cfg); err == nil {
		return gTS, "", nil
	}

	// Opt-in GCE metadata endpoint so offline environments never stall on metadata DNS.
	if metaHost := firstNonEmpty(envVal(cfg, "GCE_METADATA_HOST"), envVal(cfg, "NECTERE_VERTEX_MAAS_USE_METADATA")); metaHost != "" && !strings.EqualFold(metaHost, "0") && !strings.EqualFold(metaHost, "false") {
		return gceMetadataTokenSource(metaHost, httpClient), "", nil
	}

	return nil, "", fmt.Errorf("%w: set GOOGLE_APPLICATION_CREDENTIALS, configure gcloud auth, or supply Config.AuthToken", ErrAuthUnavailable)
}

func defaultADCFilePath(cfg harness.Config) string {
	if sdkDir := envVal(cfg, "CLOUDSDK_CONFIG"); sdkDir != "" {
		return filepath.Join(filepath.Clean(sdkDir), "application_default_credentials.json")
	}
	if runtime.GOOS == "windows" {
		if appData := envVal(cfg, "APPDATA"); appData != "" {
			return filepath.Join(filepath.Clean(appData), "gcloud", "application_default_credentials.json")
		}
	}
	home := envVal(cfg, "HOME")
	if home == "" {
		home, _ = os.UserHomeDir()
	}
	if strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(filepath.Clean(home), ".config", "gcloud", "application_default_credentials.json")
}

func tokenSourceFromADCFile(path string, baseClient *http.Client) (TokenSource, string, error) {
	clean := filepath.Clean(strings.TrimSpace(path))
	f, err := os.Open(clean)
	if err != nil {
		return nil, "", fmt.Errorf("open ADC file %q: %w", clean, err)
	}
	defer func() { _ = f.Close() }()

	raw, err := io.ReadAll(io.LimitReader(f, maxADCFileBytes+1))
	if err != nil {
		return nil, "", fmt.Errorf("read ADC file %q: %w", clean, err)
	}
	if len(raw) > maxADCFileBytes {
		return nil, "", fmt.Errorf("ADC file %q exceeds %d bytes", clean, maxADCFileBytes)
	}

	var creds adcCredentials
	if err := json.Unmarshal(raw, &creds); err != nil {
		return nil, "", fmt.Errorf("parse ADC JSON %q: %w", clean, err)
	}
	quotaProj := strings.TrimSpace(creds.QuotaProjectID)
	if quotaProj == "" {
		quotaProj = strings.TrimSpace(creds.ProjectID)
	}

	tokenURI := firstNonEmpty(creds.TokenURI, defaultOAuthTokenURI)
	if err := validateTokenURI(tokenURI); err != nil {
		return nil, "", err
	}
	client := httpClientForURL(baseClient, tokenURI, 15*time.Second)

	switch strings.ToLower(strings.TrimSpace(creds.Type)) {
	case "authorized_user":
		if strings.TrimSpace(creds.ClientID) == "" || strings.TrimSpace(creds.ClientSecret) == "" || strings.TrimSpace(creds.RefreshToken) == "" {
			return nil, "", fmt.Errorf("authorized_user ADC %q missing client_id, client_secret, or refresh_token", clean)
		}
		return &cachedTokenSource{
			fetch: func(ctx context.Context) (string, time.Time, error) {
				return exchangeAuthorizedUserToken(ctx, client, tokenURI, creds)
			},
		}, quotaProj, nil

	case "service_account":
		if strings.TrimSpace(creds.ClientEmail) == "" || strings.TrimSpace(creds.PrivateKey) == "" {
			return nil, "", fmt.Errorf("service_account ADC %q missing client_email or private_key", clean)
		}
		rsaKey, err := parseRSAPrivateKey(creds.PrivateKey)
		if err != nil {
			return nil, "", fmt.Errorf("service_account ADC %q invalid private_key: %w", clean, err)
		}
		return &cachedTokenSource{
			fetch: func(ctx context.Context) (string, time.Time, error) {
				return exchangeServiceAccountToken(ctx, client, tokenURI, creds, rsaKey)
			},
		}, quotaProj, nil

	case "":
		return nil, "", fmt.Errorf("ADC file %q missing credential type", clean)

	default:
		// Allow caller to try gcloud CLI for external_account / impersonated_service_account.
		return nil, quotaProj, nil
	}
}

func validateTokenURI(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return fmt.Errorf("invalid OAuth token_uri %q", raw)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme == "https" || (scheme == "http" && activeconv.IsLoopbackURL(raw)) {
		return nil
	}
	return fmt.Errorf("refusing non-HTTPS non-loopback OAuth token_uri %q", sanitizeEndpointURL(raw))
}

func exchangeAuthorizedUserToken(ctx context.Context, client *http.Client, tokenURI string, creds adcCredentials) (string, time.Time, error) {
	form := url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {creds.ClientID},
		"client_secret": {creds.ClientSecret},
		"refresh_token": {creds.RefreshToken},
	}
	return postOAuthTokenForm(ctx, client, tokenURI, form)
}

func exchangeServiceAccountToken(ctx context.Context, client *http.Client, tokenURI string, creds adcCredentials, key *rsa.PrivateKey) (string, time.Time, error) {
	assertion, err := signServiceAccountJWT(creds.ClientEmail, creds.PrivateKeyID, tokenURI, key, time.Now().UTC())
	if err != nil {
		return "", time.Time{}, err
	}
	form := url.Values{
		"grant_type": {"urn:ietf:params:oauth:grant-type:jwt-bearer"},
		"assertion":  {assertion},
	}
	return postOAuthTokenForm(ctx, client, tokenURI, form)
}

func signServiceAccountJWT(email, keyID, audience string, key *rsa.PrivateKey, now time.Time) (string, error) {
	headerMap := map[string]string{
		"alg": "RS256",
		"typ": "JWT",
	}
	if strings.TrimSpace(keyID) != "" {
		headerMap["kid"] = strings.TrimSpace(keyID)
	}
	headerJSON, err := json.Marshal(headerMap)
	if err != nil {
		return "", err
	}
	claimsJSON, err := json.Marshal(map[string]any{
		"iss":   email,
		"scope": cloudPlatformScope,
		"aud":   audience,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign service account JWT: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseRSAPrivateKey(pemText string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(strings.ReplaceAll(pemText, `\n`, "\n")))
	if block == nil {
		return nil, errors.New("invalid PEM block")
	}
	if k, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		rsaKey, ok := k.(*rsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("expected RSA private key, got %T", k)
		}
		return rsaKey, nil
	}
	if k, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	return nil, errors.New("unsupported private key format")
}

func postOAuthTokenForm(ctx context.Context, client *http.Client, tokenURI string, form url.Values) (string, time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, tokenURI, strings.NewReader(form.Encode()))
	if err != nil {
		return "", time.Time{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := client.Do(req)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("oauth token exchange: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponseBytes))
	if err != nil {
		return "", time.Time{}, fmt.Errorf("read oauth token response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", time.Time{}, fmt.Errorf("oauth token endpoint HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var payload struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", time.Time{}, fmt.Errorf("decode oauth token response: %w", err)
	}
	tok := strings.TrimSpace(payload.AccessToken)
	if tok == "" {
		return "", time.Time{}, errors.New("oauth token response missing access_token")
	}
	var exp time.Time
	if payload.ExpiresIn > 0 {
		exp = time.Now().Add(time.Duration(payload.ExpiresIn) * time.Second)
	}
	return tok, exp, nil
}

func resolveGCloudBinary(cfg harness.Config) (string, error) {
	bin := firstNonEmpty(optionStr(cfg.Options, "gcloud_bin"), envVal(cfg, EnvGCloudBin), "gcloud")
	resolved, err := exec.LookPath(bin)
	if err != nil {
		return "", err
	}
	return resolved, nil
}

func gcloudSubprocessEnv(cfg harness.Config) []string {
	var extra []string
	for k, v := range cfg.ExtraEnv {
		if len(activeconv.SanitizedSubprocessEnv([]string{k + "=1"}, nil)) == 0 {
			continue
		}
		extra = append(extra, k+"="+v)
	}
	extra = append(extra, "CLOUDSDK_CORE_DISABLE_PROMPTS=1")
	return activeconv.SanitizedSubprocessEnv(os.Environ(), extra)
}

func runGCloudCommand(ctx context.Context, bin string, env []string, args ...string) (string, error) {
	cmdCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cmdCtx, bin, args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return "", fmt.Errorf("gcloud %s: %s", strings.Join(args, " "), msg)
	}
	return strings.TrimSpace(stdout.String()), nil
}

func gcloudTokenSource(ctx context.Context, cfg harness.Config) (TokenSource, error) {
	bin, err := resolveGCloudBinary(cfg)
	if err != nil {
		return nil, err
	}
	env := gcloudSubprocessEnv(cfg)
	mode := strings.ToLower(firstNonEmpty(optionStr(cfg.Options, "gcloud_auth_mode"), envVal(cfg, "NECTERE_VERTEX_MAAS_GCLOUD_MODE")))

	fetchFn := func(fctx context.Context) (string, time.Time, error) {
		var attempts [][]string
		switch mode {
		case "user", "auth":
			attempts = [][]string{{"auth", "print-access-token"}}
		case "adc", "application-default":
			attempts = [][]string{{"auth", "application-default", "print-access-token"}}
		default:
			attempts = [][]string{
				{"auth", "application-default", "print-access-token"},
				{"auth", "print-access-token"},
			}
		}
		var errs []string
		for _, args := range attempts {
			tok, runErr := runGCloudCommand(fctx, bin, env, args...)
			if runErr == nil && tok != "" {
				return tok, time.Now().Add(defaultGCloudTokenTTL), nil
			}
			if runErr != nil {
				errs = append(errs, runErr.Error())
			}
		}
		return "", time.Time{}, fmt.Errorf("%w: %s", ErrAuthUnavailable, strings.Join(errs, "; "))
	}

	ts := &cachedTokenSource{fetch: fetchFn}
	if !boolOption(cfg.Options, "lazy_auth") {
		if _, err := ts.Token(ctx); err != nil {
			return nil, err
		}
	}
	return ts, nil
}

func resolveGCloudProject(ctx context.Context, cfg harness.Config) string {
	bin, err := resolveGCloudBinary(cfg)
	if err != nil {
		return ""
	}
	out, err := runGCloudCommand(ctx, bin, gcloudSubprocessEnv(cfg), "config", "get-value", "project")
	if err != nil {
		return ""
	}
	if out == "(unset)" {
		return ""
	}
	return out
}

func gceMetadataTokenSource(hostOverride string, baseClient *http.Client) TokenSource {
	host := "metadata.google.internal"
	trimmed := strings.TrimSpace(hostOverride)
	if trimmed != "" && trimmed != "1" && !strings.EqualFold(trimmed, "true") {
		host = strings.TrimPrefix(strings.TrimPrefix(trimmed, "http://"), "https://")
		host = strings.TrimRight(host, "/")
	}
	metaURL := "http://" + host + "/computeMetadata/v1/instance/service-accounts/default/token"
	client := httpClientForURL(baseClient, metaURL, 2*time.Second)

	return &cachedTokenSource{
		fetch: func(ctx context.Context) (string, time.Time, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, metaURL, nil)
			if err != nil {
				return "", time.Time{}, err
			}
			req.Header.Set("Metadata-Flavor", "Google")
			resp, err := client.Do(req)
			if err != nil {
				return "", time.Time{}, fmt.Errorf("gce metadata token: %w", err)
			}
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(io.LimitReader(resp.Body, maxTokenResponseBytes))
			if err != nil {
				return "", time.Time{}, err
			}
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				return "", time.Time{}, fmt.Errorf("gce metadata token HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
			}
			var payload struct {
				AccessToken string `json:"access_token"`
				ExpiresIn   int64  `json:"expires_in"`
			}
			if err := json.Unmarshal(body, &payload); err != nil {
				return "", time.Time{}, err
			}
			tok := strings.TrimSpace(payload.AccessToken)
			if tok == "" {
				return "", time.Time{}, errors.New("gce metadata response missing access_token")
			}
			var exp time.Time
			if payload.ExpiresIn > 0 {
				exp = time.Now().Add(time.Duration(payload.ExpiresIn) * time.Second)
			}
			return tok, exp, nil
		},
	}
}

func httpClientForURL(base *http.Client, rawURL string, timeout time.Duration) *http.Client {
	if base != nil {
		return base
	}
	var tr *http.Transport
	if def, ok := http.DefaultTransport.(*http.Transport); ok && def != nil {
		tr = def.Clone()
	} else {
		tr = &http.Transport{}
	}
	if activeconv.IsLoopbackURL(rawURL) {
		tr.Proxy = nil
	}
	return &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}
}

func envVal(cfg harness.Config, key string) string {
	v, _ := cfg.LookupEnv(key)
	return strings.TrimSpace(v)
}

func optionStr(opts map[string]any, key string) string {
	if opts == nil {
		return ""
	}
	s, _ := opts[key].(string)
	return strings.TrimSpace(s)
}

func boolOption(opts map[string]any, key string) bool {
	if opts == nil {
		return false
	}
	switch v := opts[key].(type) {
	case bool:
		return v
	case string:
		low := strings.ToLower(strings.TrimSpace(v))
		return low == "1" || low == "true" || low == "yes"
	default:
		return false
	}
}

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

package relay

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

const (
	prodTxCookieName = "__Host-nectere_tx"
	devTxCookieName  = "nectere_tx"

	defaultRegisterRateLimit  = 10
	defaultRegisterRateWindow = 1 * time.Minute
	maxRegisterIPBuckets      = 4096
	maxDCRBodyBytes           = 64 << 10
	maxFormBodyBytes          = 64 << 10
)

// AuthContext represents an authenticated bearer token context extracted from an MCP request.
type AuthContext struct {
	UserID    string
	ClientID  string
	FamilyID  string
	Resource  string
	Peer      string
	Scopes    []string
	Peers     []string
	ExpiresAt time.Time
}

// HasScope reports whether AuthContext satisfies the requested scope (mcp:coord implies mcp:read).
func (a AuthContext) HasScope(scope string) bool {
	hasRead, hasCoord := parseScopeCapabilities(a.Scopes)
	switch scope {
	case ScopeRead:
		return hasRead
	case ScopeCoord:
		return hasCoord
	default:
		return false
	}
}

// AllowsPeer reports whether AuthContext permits access to the specified Comlink peer.
func (a AuthContext) AllowsPeer(peer string) bool {
	if strings.TrimSpace(peer) == "" {
		return false
	}
	return slices.Contains(a.Peers, "*") || slices.Contains(a.Peers, peer)
}

// BearerAuthError is returned by AuthenticateBearer with RFC 9728 WWW-Authenticate details.
type BearerAuthError struct {
	StatusCode      int
	ErrorCode       string
	Description     string
	WWWAuthenticate string
}

func (e *BearerAuthError) Error() string {
	if e == nil {
		return ""
	}
	if e.ErrorCode != "" && e.Description != "" {
		return fmt.Sprintf("%s: %s", e.ErrorCode, e.Description)
	}
	if e.Description != "" {
		return e.Description
	}
	if e.ErrorCode != "" {
		return e.ErrorCode
	}
	return http.StatusText(e.StatusCode)
}

// WriteHTTP writes the HTTP status, RFC 9728 WWW-Authenticate header, and JSON error body.
func (e *BearerAuthError) WriteHTTP(w http.ResponseWriter) {
	if e == nil {
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if e.WWWAuthenticate != "" {
		w.Header().Set("WWW-Authenticate", e.WWWAuthenticate)
	}
	code := e.ErrorCode
	if code == "" {
		code = "unauthorized"
	}
	writeJSONResponse(w, e.StatusCode, map[string]string{
		"error":             code,
		"error_description": e.Description,
	})
}

// WriteBearerError writes err as a BearerAuthError when applicable, or 401 fallback.
func WriteBearerError(w http.ResponseWriter, err error) {
	var bErr *BearerAuthError
	if errors.As(err, &bErr) {
		bErr.WriteHTTP(w)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSONResponse(w, http.StatusUnauthorized, map[string]string{
		"error":             "invalid_token",
		"error_description": "unauthorized",
	})
}

// FormatWWWAuthenticate builds an RFC 9728 Bearer WWW-Authenticate header value.
func FormatWWWAuthenticate(resourceMetadataURL, errCode, errDesc, requiredScope string) string {
	var parts []string
	if resourceMetadataURL != "" {
		parts = append(parts, fmt.Sprintf(`resource_metadata="%s"`, sanitizeHeaderQuoted(resourceMetadataURL)))
	}
	if errCode != "" {
		parts = append(parts, fmt.Sprintf(`error="%s"`, sanitizeHeaderQuoted(errCode)))
	}
	if errDesc != "" {
		parts = append(parts, fmt.Sprintf(`error_description="%s"`, sanitizeHeaderQuoted(errDesc)))
	}
	if requiredScope != "" {
		parts = append(parts, fmt.Sprintf(`scope="%s"`, sanitizeHeaderQuoted(requiredScope)))
	}
	return "Bearer " + strings.Join(parts, ", ")
}

func sanitizeHeaderQuoted(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `'`)
	s = strings.ReplaceAll(s, "\r", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

// OAuthHandlerConfig configures an OAuthHandler.
type OAuthHandlerConfig struct {
	Policy             *PolicyStore
	Store              *Store
	Providers          map[string]IdentityProvider
	ProviderOrder      []string
	ProviderOptions    []ProviderOption
	AccessTokenTTL     time.Duration
	RefreshTokenTTL    time.Duration
	RegisterRateLimit  int
	RegisterRateWindow time.Duration
	Now                func() time.Time
}

// OAuthHandler implements RFC 9728, RFC 8414, RFC 7591, RFC 8707, RFC 7009,
// and OAuth 2.1 + PKCE S256 endpoints plus Bearer token authentication.
type OAuthHandler struct {
	policy          *PolicyStore
	store           *Store
	explicitProvs   map[string]IdentityProvider
	explicitOrder   []IdentityProvider
	providerOpts    []ProviderOption
	accessTokenTTL  time.Duration
	refreshTokenTTL time.Duration
	now             func() time.Time
	limiter         *ipRateLimiter
	mux             *http.ServeMux

	provMu        sync.Mutex
	cachedCfg     *Config
	cachedProvs   map[string]IdentityProvider
	cachedOrdered []IdentityProvider
}

// NewOAuthHandler constructs a new OAuthHandler and binds its HTTP mux.
func NewOAuthHandler(cfg OAuthHandlerConfig) (*OAuthHandler, error) {
	if cfg.Policy == nil || cfg.Policy.Config() == nil {
		return nil, errors.New("relay: PolicyStore with loaded Config is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("relay: Store is required")
	}

	atTTL := cfg.AccessTokenTTL
	if atTTL <= 0 {
		atTTL = DefaultAccessTokenTTL
	}
	rtTTL := cfg.RefreshTokenTTL
	if rtTTL <= 0 {
		rtTTL = DefaultRefreshTokenTTL
	}
	rateLimit := cfg.RegisterRateLimit
	if rateLimit <= 0 {
		rateLimit = defaultRegisterRateLimit
	}
	rateWindow := cfg.RegisterRateWindow
	if rateWindow <= 0 {
		rateWindow = defaultRegisterRateWindow
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	h := &OAuthHandler{
		policy:          cfg.Policy,
		store:           cfg.Store,
		providerOpts:    slices.Clone(cfg.ProviderOptions),
		accessTokenTTL:  atTTL,
		refreshTokenTTL: rtTTL,
		now:             nowFn,
		limiter:         newIPRateLimiter(rateLimit, rateWindow, nowFn),
		mux:             http.NewServeMux(),
	}

	if len(cfg.Providers) > 0 {
		h.explicitProvs = make(map[string]IdentityProvider, len(cfg.Providers))
		for k, v := range cfg.Providers {
			if v != nil {
				h.explicitProvs[strings.ToLower(strings.TrimSpace(k))] = v
			}
		}
		if len(cfg.ProviderOrder) > 0 {
			for _, id := range cfg.ProviderOrder {
				if p, ok := h.explicitProvs[strings.ToLower(strings.TrimSpace(id))]; ok {
					h.explicitOrder = append(h.explicitOrder, p)
				}
			}
		} else {
			ids := make([]string, 0, len(h.explicitProvs))
			for id := range h.explicitProvs {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			for _, id := range ids {
				h.explicitOrder = append(h.explicitOrder, h.explicitProvs[id])
			}
		}
	} else {
		if _, _, err := h.providersForConfig(cfg.Policy.Config()); err != nil {
			return nil, err
		}
	}

	h.RegisterRoutes(h.mux)
	return h, nil
}

type authContextKey struct{}

// WithAuthContext stores an authenticated AuthContext on ctx.
func WithAuthContext(ctx context.Context, ac AuthContext) context.Context {
	return context.WithValue(ctx, authContextKey{}, ac)
}

// AuthContextFromContext retrieves an AuthContext attached via WithAuthContext.
func AuthContextFromContext(ctx context.Context) (AuthContext, bool) {
	if ctx == nil {
		return AuthContext{}, false
	}
	ac, ok := ctx.Value(authContextKey{}).(AuthContext)
	return ac, ok
}

// Policy returns the handler's PolicyStore.
func (h *OAuthHandler) Policy() *PolicyStore {
	if h == nil {
		return nil
	}
	return h.policy
}

// Store returns the handler's SQLite Store.
func (h *OAuthHandler) Store() *Store {
	if h == nil {
		return nil
	}
	return h.store
}

// ServeHTTP dispatches OAuth and metadata HTTP requests.
func (h *OAuthHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.mux.ServeHTTP(w, r)
}

// RegisterRoutes registers all RFC 9728 / RFC 8414 / OAuth 2.1 routes on mux.
func (h *OAuthHandler) RegisterRoutes(mux *http.ServeMux) {
	if h == nil || mux == nil {
		return
	}
	mux.HandleFunc("GET /.well-known/oauth-protected-resource", h.handleProtectedResourceRoot)
	mux.HandleFunc("GET /.well-known/oauth-protected-resource/mcp", h.handleProtectedResourceMCP)
	mux.HandleFunc("GET /.well-known/oauth-protected-resource/peers/{peer}/mcp", h.handleProtectedResourcePeer)
	mux.HandleFunc("GET /.well-known/oauth-authorization-server", h.handleAuthServerMetadata)
	mux.HandleFunc("POST /oauth/register", h.handleRegister)
	mux.HandleFunc("GET /oauth/authorize", h.handleAuthorize)
	mux.HandleFunc("GET /oauth/login/{provider}", h.handleLoginProvider)
	mux.HandleFunc("GET /oauth/callback/{provider}", h.handleCallbackProvider)
	mux.HandleFunc("POST /oauth/consent", h.handleConsent)
	mux.HandleFunc("POST /oauth/token", h.handleToken)
	mux.HandleFunc("POST /oauth/revoke", h.handleRevoke)
}

// AuthenticateBearer validates an HTTP Bearer token against the target MCP path
// (/mcp or /peers/{peer}/mcp) and returns an AuthContext or *BearerAuthError.
func (h *OAuthHandler) AuthenticateBearer(r *http.Request) (AuthContext, error) {
	if h == nil || r == nil || r.URL == nil {
		return AuthContext{}, &BearerAuthError{
			StatusCode:  http.StatusUnauthorized,
			ErrorCode:   "invalid_token",
			Description: "missing request",
		}
	}
	cfg := h.policy.Config()
	if cfg == nil {
		return AuthContext{}, &BearerAuthError{
			StatusCode:  http.StatusInternalServerError,
			ErrorCode:   "server_error",
			Description: "relay policy unavailable",
		}
	}

	path := r.URL.Path
	switch {
	case path == "/mcp":
		return h.AuthenticateBearerForResource(r, cfg.PublicURL+"/mcp", "")
	case strings.HasPrefix(path, "/peers/") && strings.HasSuffix(path, "/mcp"):
		peer := strings.TrimSuffix(strings.TrimPrefix(path, "/peers/"), "/mcp")
		if !isValidPeerSlug(peer) {
			return AuthContext{}, &BearerAuthError{
				StatusCode:      http.StatusUnauthorized,
				ErrorCode:       "invalid_request",
				Description:     "invalid peer path",
				WWWAuthenticate: FormatWWWAuthenticate(cfg.PublicURL+"/.well-known/oauth-protected-resource/mcp", "invalid_request", "invalid peer path", ""),
			}
		}
		return h.AuthenticateBearerForResource(r, cfg.PublicURL+"/peers/"+peer+"/mcp", peer)
	default:
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			ErrorCode:       "invalid_request",
			Description:     "unsupported resource path",
			WWWAuthenticate: FormatWWWAuthenticate(cfg.PublicURL+"/.well-known/oauth-protected-resource/mcp", "invalid_request", "unsupported resource path", ""),
		}
	}
}

// AuthenticateBearerForResource validates the Bearer token against an explicit RFC 8707
// resource identifier and optional Comlink peer name.
func (h *OAuthHandler) AuthenticateBearerForResource(r *http.Request, expectedResource, peer string) (AuthContext, error) {
	cfg := h.policy.Config()
	if cfg == nil {
		return AuthContext{}, &BearerAuthError{
			StatusCode:  http.StatusInternalServerError,
			ErrorCode:   "server_error",
			Description: "relay policy unavailable",
		}
	}

	metaURL := cfg.PublicURL + "/.well-known/oauth-protected-resource/mcp"
	if peer != "" {
		metaURL = cfg.PublicURL + "/.well-known/oauth-protected-resource/peers/" + peer + "/mcp"
	}

	authValues := r.Header.Values("Authorization")
	if len(authValues) == 0 {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			Description:     "missing bearer token",
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "", "", ""),
		}
	}
	if len(authValues) > 1 {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			ErrorCode:       "invalid_token",
			Description:     "multiple Authorization headers",
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "invalid_token", "multiple Authorization headers", ""),
		}
	}
	rawAuth := strings.TrimSpace(authValues[0])
	if len(rawAuth) <= len("Bearer ") || !strings.EqualFold(rawAuth[:7], "Bearer ") {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			ErrorCode:       "invalid_token",
			Description:     "Authorization header must use Bearer scheme",
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "invalid_token", "Authorization header must use Bearer scheme", ""),
		}
	}
	rawToken := strings.TrimSpace(rawAuth[7:])
	if rawToken == "" {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			ErrorCode:       "invalid_token",
			Description:     "empty bearer token",
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "invalid_token", "empty bearer token", ""),
		}
	}

	rec, err := h.store.LookupAccessToken(r.Context(), rawToken)
	if err != nil {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			ErrorCode:       "invalid_token",
			Description:     "access token invalid, expired, or revoked",
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "invalid_token", "access token invalid, expired, or revoked", ""),
		}
	}
	if rec.Resource != expectedResource {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusUnauthorized,
			ErrorCode:       "invalid_token",
			Description:     "access token resource mismatch",
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "invalid_token", "access token resource mismatch", ""),
		}
	}

	authCtx := AuthContext{
		UserID:    rec.UserID,
		ClientID:  rec.ClientID,
		FamilyID:  rec.FamilyID,
		Resource:  rec.Resource,
		Peer:      peer,
		Scopes:    slices.Clone(rec.Scopes),
		Peers:     slices.Clone(rec.Peers),
		ExpiresAt: rec.ExpiresAt,
	}
	if peer != "" && !authCtx.AllowsPeer(peer) {
		return AuthContext{}, &BearerAuthError{
			StatusCode:      http.StatusForbidden,
			ErrorCode:       "insufficient_scope",
			Description:     fmt.Sprintf("peer %q not authorized for token", peer),
			WWWAuthenticate: FormatWWWAuthenticate(metaURL, "insufficient_scope", "peer not authorized", ""),
		}
	}
	return authCtx, nil
}

func (h *OAuthHandler) providersForConfig(cfg *Config) (map[string]IdentityProvider, []IdentityProvider, error) {
	if h.explicitProvs != nil {
		return h.explicitProvs, h.explicitOrder, nil
	}
	h.provMu.Lock()
	defer h.provMu.Unlock()
	if h.cachedCfg == cfg && h.cachedProvs != nil {
		return h.cachedProvs, h.cachedOrdered, nil
	}
	byID, ordered, err := BuildProviders(cfg, h.providerOpts...)
	if err != nil {
		return nil, nil, err
	}
	h.cachedCfg = cfg
	h.cachedProvs = byID
	h.cachedOrdered = ordered
	return byID, ordered, nil
}

func (h *OAuthHandler) handleProtectedResourceRoot(w http.ResponseWriter, _ *http.Request) {
	cfg := h.policy.Config()
	h.writeProtectedResourceMetadata(w, cfg, cfg.PublicURL+"/mcp")
}

func (h *OAuthHandler) handleProtectedResourceMCP(w http.ResponseWriter, _ *http.Request) {
	cfg := h.policy.Config()
	h.writeProtectedResourceMetadata(w, cfg, cfg.PublicURL+"/mcp")
}

func (h *OAuthHandler) handleProtectedResourcePeer(w http.ResponseWriter, r *http.Request) {
	cfg := h.policy.Config()
	peer := strings.TrimSpace(r.PathValue("peer"))
	if !isValidPeerSlug(peer) {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_request", "invalid peer identifier")
		return
	}
	h.writeProtectedResourceMetadata(w, cfg, cfg.PublicURL+"/peers/"+peer+"/mcp")
}

func (h *OAuthHandler) writeProtectedResourceMetadata(w http.ResponseWriter, cfg *Config, resource string) {
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"resource":                 resource,
		"authorization_servers":    []string{cfg.PublicURL},
		"scopes_supported":         []string{ScopeRead, ScopeCoord},
		"bearer_methods_supported": []string{"header"},
	})
}

func (h *OAuthHandler) handleAuthServerMetadata(w http.ResponseWriter, _ *http.Request) {
	cfg := h.policy.Config()
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"issuer":                                     cfg.PublicURL,
		"authorization_endpoint":                     cfg.PublicURL + "/oauth/authorize",
		"token_endpoint":                             cfg.PublicURL + "/oauth/token",
		"registration_endpoint":                      cfg.PublicURL + "/oauth/register",
		"revocation_endpoint":                        cfg.PublicURL + "/oauth/revoke",
		"response_types_supported":                   []string{"code"},
		"response_modes_supported":                   []string{"query"},
		"grant_types_supported":                      []string{"authorization_code", "refresh_token"},
		"token_endpoint_auth_methods_supported":      []string{"none", "client_secret_post", "client_secret_basic"},
		"revocation_endpoint_auth_methods_supported": []string{"none", "client_secret_post", "client_secret_basic"},
		"code_challenge_methods_supported":           []string{"S256"},
		"scopes_supported":                           []string{ScopeRead, ScopeCoord},
		"client_id_metadata_document_supported":      false,
	})
}

func (h *OAuthHandler) handleRegister(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")

	cfg := h.policy.Config()
	clientIP := extractClientIP(r, cfg.TrustedProxies)
	if allowed, retryAfter := h.limiter.Allow(clientIP); !allowed {
		secs := max(1, int(retryAfter.Seconds()+0.999))
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		writeOAuthErrorJSON(w, http.StatusTooManyRequests, "too_many_requests", "client registration rate limit exceeded")
		return
	}

	body, err := readBoundedBody(http.MaxBytesReader(w, r.Body, maxDCRBodyBytes), maxDCRBodyBytes)
	if err != nil {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", "failed to read registration payload")
		return
	}

	var req struct {
		ClientName              string   `json:"client_name"`
		RedirectURIs            []string `json:"redirect_uris"`
		GrantTypes              []string `json:"grant_types"`
		ResponseTypes           []string `json:"response_types"`
		TokenEndpointAuthMethod string   `json:"token_endpoint_auth_method"`
		Scope                   string   `json:"scope"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", "malformed JSON registration payload")
		return
	}

	if len(req.RedirectURIs) == 0 || len(req.RedirectURIs) > 16 {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_redirect_uri", "redirect_uris must contain 1..16 entries")
		return
	}
	normRedirects := make([]string, 0, len(req.RedirectURIs))
	for _, rawURI := range req.RedirectURIs {
		if err := validateDCRRedirectURI(cfg, rawURI); err != nil {
			writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_redirect_uri", err.Error())
			return
		}
		if !slices.Contains(normRedirects, rawURI) {
			normRedirects = append(normRedirects, rawURI)
		}
	}

	authMethod := strings.TrimSpace(req.TokenEndpointAuthMethod)
	if authMethod == "" {
		authMethod = "client_secret_basic"
	}
	switch authMethod {
	case "none", "client_secret_post", "client_secret_basic":
	default:
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", "unsupported token_endpoint_auth_method")
		return
	}

	grantTypes := req.GrantTypes
	if len(grantTypes) == 0 {
		grantTypes = []string{"authorization_code", "refresh_token"}
	} else {
		hasAuthCode := false
		for _, gt := range grantTypes {
			switch gt {
			case "authorization_code":
				hasAuthCode = true
			case "refresh_token":
			default:
				writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", "unsupported grant_type in metadata")
				return
			}
		}
		if !hasAuthCode {
			writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", "grant_types must include authorization_code")
			return
		}
	}

	respTypes := req.ResponseTypes
	if len(respTypes) == 0 {
		respTypes = []string{"code"}
	} else {
		for _, rt := range respTypes {
			if rt != "code" {
				writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", "response_types only supports code")
				return
			}
		}
	}

	var normScope string
	if strings.TrimSpace(req.Scope) != "" {
		scopes, sErr := NormalizeScopes(strings.Fields(req.Scope))
		if sErr != nil {
			writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_client_metadata", sErr.Error())
			return
		}
		normScope = strings.Join(scopes, " ")
	}

	clientName := strings.TrimSpace(req.ClientName)
	if len(clientName) > 128 {
		clientName = clientName[:128]
	}

	clientID, err := generateOpaqueSecret(ClientIDPrefix, 16)
	if err != nil {
		writeOAuthErrorJSON(w, http.StatusInternalServerError, "server_error", "failed to generate client_id")
		return
	}
	var plainSecret, secretHash string
	if authMethod != "none" {
		plainSecret, err = generateOpaqueSecret(ClientSecretPrefix, 32)
		if err != nil {
			writeOAuthErrorJSON(w, http.StatusInternalServerError, "server_error", "failed to generate client_secret")
			return
		}
		secretHash = hashSecret(plainSecret)
	}

	saved, err := h.store.CreateClient(r.Context(), OAuthClient{
		ClientID:                clientID,
		ClientSecretHash:        secretHash,
		ClientName:              clientName,
		RedirectURIs:            normRedirects,
		GrantTypes:              grantTypes,
		ResponseTypes:           respTypes,
		TokenEndpointAuthMethod: authMethod,
		Scope:                   normScope,
	})
	if err != nil {
		writeOAuthErrorJSON(w, http.StatusInternalServerError, "server_error", "failed to store registered client")
		return
	}

	resp := map[string]any{
		"client_id":                  saved.ClientID,
		"client_id_issued_at":        saved.CreatedAt.Unix(),
		"client_name":                saved.ClientName,
		"redirect_uris":              saved.RedirectURIs,
		"grant_types":                saved.GrantTypes,
		"response_types":             saved.ResponseTypes,
		"token_endpoint_auth_method": saved.TokenEndpointAuthMethod,
	}
	if saved.Scope != "" {
		resp["scope"] = saved.Scope
	}
	if plainSecret != "" {
		resp["client_secret"] = plainSecret
		resp["client_secret_expires_at"] = 0
	}
	writeJSONResponse(w, http.StatusCreated, resp)
}

func validateDCRRedirectURI(cfg *Config, rawURI string) error {
	if rawURI == "" || strings.TrimSpace(rawURI) != rawURI {
		return errors.New("redirect_uri cannot be empty or have surrounding whitespace")
	}
	u, err := url.Parse(rawURI)
	if err != nil {
		return fmt.Errorf("invalid redirect_uri %q", rawURI)
	}
	if u.User != nil || u.Fragment != "" || strings.Contains(rawURI, "#") {
		return fmt.Errorf("redirect_uri %q must not contain userinfo or fragment", rawURI)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		allowed := cfg.EffectiveAllowedRedirectURIs()
		if !slices.Contains(allowed, rawURI) {
			return fmt.Errorf("redirect_uri %q is not in allowed_redirect_uris", rawURI)
		}
		return nil
	case "http":
		if !cfg.AllowLoopbackRedirects {
			return fmt.Errorf("http redirect_uri %q requires allow_loopback_redirects=true", rawURI)
		}
		if !activeconv.IsLoopbackURL(rawURI) {
			return fmt.Errorf("http redirect_uri %q must target localhost or a loopback IP", rawURI)
		}
		return nil
	default:
		return fmt.Errorf("redirect_uri %q has unsupported scheme", rawURI)
	}
}

func (h *OAuthHandler) handleAuthorize(w http.ResponseWriter, r *http.Request) {
	cfg := h.policy.Config()
	q := r.URL.Query()
	clientID := strings.TrimSpace(q.Get("client_id"))
	redirectURI := strings.TrimSpace(q.Get("redirect_uri"))

	client, ok, err := h.store.GetClient(r.Context(), clientID, true)
	if err != nil {
		renderHTMLError(w, http.StatusInternalServerError, "Server Error", "Failed to look up OAuth client.")
		return
	}
	if !ok || redirectURI == "" || !slices.Contains(client.RedirectURIs, redirectURI) {
		renderHTMLError(w, http.StatusBadRequest, "Invalid Client Request", "Unknown client_id or unregistered redirect_uri.")
		return
	}

	clientState := q.Get("state")
	redirectErr := func(errCode, desc string) {
		redirectOAuthError(w, r, redirectURI, errCode, desc, clientState)
	}

	if q.Get("response_type") != "code" {
		redirectErr("unsupported_response_type", "only response_type=code is supported")
		return
	}
	codeChallenge := strings.TrimSpace(q.Get("code_challenge"))
	codeChallengeMethod := strings.TrimSpace(q.Get("code_challenge_method"))
	if codeChallengeMethod != "S256" || !isValidPKCEChallenge(codeChallenge) {
		redirectErr("invalid_request", "PKCE with code_challenge_method=S256 is required")
		return
	}

	resource, resourceExplicit, err := validateRelayResource(cfg, q.Get("resource"))
	if err != nil {
		redirectErr("invalid_target", err.Error())
		return
	}

	rawScope := strings.TrimSpace(q.Get("scope"))
	var reqScopes []string
	if rawScope != "" {
		reqScopes, err = NormalizeScopes(strings.Fields(rawScope))
		if err != nil {
			redirectErr("invalid_scope", err.Error())
			return
		}
		if client.Scope != "" && !scopesContainAll(strings.Fields(client.Scope), reqScopes) {
			redirectErr("invalid_scope", "requested scope exceeds client registration")
			return
		}
	}

	_, orderedProvs, err := h.providersForConfig(cfg)
	if err != nil || len(orderedProvs) == 0 {
		redirectErr("server_error", "no identity providers available")
		return
	}

	secrets, err := h.store.CreateAuthTransaction(r.Context(), CreateAuthTxParams{
		ClientID:            client.ClientID,
		RedirectURI:         redirectURI,
		ClientState:         clientState,
		Scope:               strings.Join(reqScopes, " "),
		Resource:            resource,
		ResourceExplicit:    resourceExplicit,
		CodeChallenge:       codeChallenge,
		CodeChallengeMethod: "S256",
	})
	if err != nil {
		redirectErr("server_error", "failed to initialize authorization transaction")
		return
	}

	setTxCookie(w, cfg, secrets.CookieToken, secrets.ExpiresAt)

	items := make([]providerPickerItem, 0, len(orderedProvs))
	for _, p := range orderedProvs {
		items = append(items, providerPickerItem{
			ID:          p.ID(),
			DisplayName: p.DisplayName(),
			Type:        p.Type(),
		})
	}
	clientName := client.ClientName
	if clientName == "" {
		clientName = client.ClientID
	}
	displayScopes := reqScopes
	if len(displayScopes) == 0 {
		displayScopes = []string{ScopeRead, ScopeCoord}
	}

	renderHTMLTemplate(w, http.StatusOK, pickerTmpl, pickerPageData{
		ClientName: clientName,
		ClientID:   client.ClientID,
		Resource:   resource,
		Scopes:     displayScopes,
		TxID:       secrets.TxID,
		Providers:  items,
	})
}

func (h *OAuthHandler) handleLoginProvider(w http.ResponseWriter, r *http.Request) {
	cfg := h.policy.Config()
	providerID := strings.ToLower(strings.TrimSpace(r.PathValue("provider")))
	provs, _, err := h.providersForConfig(cfg)
	if err != nil {
		renderHTMLError(w, http.StatusInternalServerError, "Server Error", "Identity provider configuration error.")
		return
	}
	idp, ok := provs[providerID]
	if !ok {
		renderHTMLError(w, http.StatusNotFound, "Unknown Provider", "Requested identity provider is not configured.")
		return
	}

	rawTx := strings.TrimSpace(r.URL.Query().Get("tx"))
	rawCookie, hasCookie := readTxCookie(r, cfg)
	if rawTx == "" || !hasCookie || rawCookie == "" {
		renderHTMLError(w, http.StatusForbidden, "Forbidden", "Missing authorization transaction cookie.")
		return
	}

	upState, upNonce, upVerifier, err := h.store.StartAuthTxUpstreamLogin(r.Context(), rawTx, rawCookie, providerID)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrTxCSRFMismatch) {
			status = http.StatusForbidden
		}
		renderHTMLError(w, status, "Authorization Error", "Authorization session is invalid or expired.")
		return
	}

	challenge := computePKCES256(upVerifier)
	callbackURL := cfg.PublicURL + "/oauth/callback/" + providerID
	authURL, err := idp.AuthCodeURL(r.Context(), upState, upNonce, challenge, callbackURL)
	if err != nil {
		renderHTMLError(w, http.StatusBadGateway, "Upstream Provider Error", "Failed to construct provider authorization URL.")
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	http.Redirect(w, r, authURL, http.StatusFound)
}

func (h *OAuthHandler) handleCallbackProvider(w http.ResponseWriter, r *http.Request) {
	cfg := h.policy.Config()
	providerID := strings.ToLower(strings.TrimSpace(r.PathValue("provider")))
	provs, _, err := h.providersForConfig(cfg)
	if err != nil {
		renderHTMLError(w, http.StatusInternalServerError, "Server Error", "Identity provider configuration error.")
		return
	}
	idp, ok := provs[providerID]
	if !ok {
		renderHTMLError(w, http.StatusNotFound, "Unknown Provider", "Requested identity provider is not configured.")
		return
	}

	q := r.URL.Query()
	rawState := strings.TrimSpace(q.Get("state"))
	rawCode := strings.TrimSpace(q.Get("code"))
	upErr := strings.TrimSpace(q.Get("error"))
	rawCookie, hasCookie := readTxCookie(r, cfg)

	if rawState == "" || !hasCookie || rawCookie == "" {
		renderHTMLError(w, http.StatusForbidden, "Forbidden", "Login CSRF verification failed (missing state or cookie).")
		return
	}

	tx, err := h.store.ClaimAuthTxCallback(r.Context(), providerID, rawState, rawCookie)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrTxCSRFMismatch) {
			status = http.StatusForbidden
		}
		renderHTMLError(w, status, "Login Verification Failed", "Authorization transaction is invalid, expired, or mismatched.")
		return
	}

	if upErr != "" {
		_ = h.store.DeleteAuthTransaction(r.Context(), tx.TxHash)
		clearTxCookie(w, cfg)
		redirectOAuthError(w, r, tx.RedirectURI, "access_denied", "upstream authentication cancelled or denied", tx.ClientState)
		return
	}
	if rawCode == "" {
		_ = h.store.DeleteAuthTransaction(r.Context(), tx.TxHash)
		clearTxCookie(w, cfg)
		renderHTMLError(w, http.StatusBadRequest, "Missing Authorization Code", "Upstream provider callback omitted authorization code.")
		return
	}

	callbackURL := cfg.PublicURL + "/oauth/callback/" + providerID
	identity, err := idp.ExchangeAndVerify(r.Context(), rawCode, tx.UpstreamNonce, tx.UpstreamCodeVerifier, callbackURL)
	if err != nil {
		_ = h.store.DeleteAuthTransaction(r.Context(), tx.TxHash)
		clearTxCookie(w, cfg)
		renderHTMLError(w, http.StatusUnauthorized, "Authentication Failed", "Upstream identity verification failed.")
		return
	}

	matchedUser, allowed := h.policy.MatchUser(identity)
	if !allowed {
		_ = h.store.DeleteAuthTransaction(r.Context(), tx.TxHash)
		clearTxCookie(w, cfg)
		renderHTMLError(w, http.StatusForbidden, "Access Denied", "Your verified identity is not allowlisted on this Nectere relay.")
		return
	}

	reqScopes := strings.Fields(tx.Scope)
	if len(reqScopes) == 0 {
		reqScopes = []string{ScopeRead, ScopeCoord}
	}
	allowedScopes := intersectScopes(reqScopes, matchedUser.Scopes)
	if len(allowedScopes) == 0 {
		_ = h.store.DeleteAuthTransaction(r.Context(), tx.TxHash)
		clearTxCookie(w, cfg)
		renderHTMLError(w, http.StatusForbidden, "Access Denied", "No requested scopes are permitted by policy for this user.")
		return
	}

	consentTx, csrfTok, err := h.store.AdvanceAuthTxToConsent(r.Context(), tx.TxHash, identity, matchedUser, allowedScopes)
	if err != nil {
		_ = h.store.DeleteAuthTransaction(r.Context(), tx.TxHash)
		clearTxCookie(w, cfg)
		renderHTMLError(w, http.StatusInternalServerError, "Session Error", "Failed to advance authorization session to consent.")
		return
	}

	clientName := tx.ClientID
	if cl, found, _ := h.store.GetClient(r.Context(), tx.ClientID, false); found && cl.ClientName != "" {
		clientName = cl.ClientName
	}

	hasRead, hasCoord := parseScopeCapabilities(allowedScopes)
	identDisplay := identity.Subject
	if identity.Email != "" && identity.EmailVerified {
		identDisplay = identity.Email + " (" + identity.Subject + ")"
	} else if identity.PreferredUsername != "" {
		identDisplay = identity.PreferredUsername + " (" + identity.Subject + ")"
	}
	peersDisplay := "none"
	if len(matchedUser.Peers) > 0 {
		peersDisplay = strings.Join(matchedUser.Peers, ", ")
	}

	renderHTMLTemplate(w, http.StatusOK, consentTmpl, consentPageData{
		ClientName:      clientName,
		ClientID:        tx.ClientID,
		RedirectURI:     tx.RedirectURI,
		Resource:        tx.Resource,
		UserID:          matchedUser.UserID,
		ProviderDisplay: idp.DisplayName(),
		IdentityDisplay: identDisplay,
		PeersDisplay:    peersDisplay,
		CanRead:         hasRead,
		CanCoord:        hasCoord,
		TxID:            consentTx,
		CSRFToken:       csrfTok,
	})
}

func (h *OAuthHandler) handleConsent(w http.ResponseWriter, r *http.Request) {
	cfg := h.policy.Config()
	r.Body = http.MaxBytesReader(w, r.Body, maxFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		renderHTMLError(w, http.StatusBadRequest, "Invalid Form", "Malformed consent submission.")
		return
	}

	rawTx := strings.TrimSpace(r.PostFormValue("tx"))
	rawCSRF := strings.TrimSpace(r.PostFormValue("csrf_token"))
	rawCookie, hasCookie := readTxCookie(r, cfg)
	if rawTx == "" || rawCSRF == "" || !hasCookie || rawCookie == "" {
		renderHTMLError(w, http.StatusForbidden, "Forbidden", "Missing CSRF token or session cookie.")
		return
	}

	tx, err := h.store.ConsumeAuthTxConsent(r.Context(), rawTx, rawCookie, rawCSRF)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrTxCSRFMismatch) {
			status = http.StatusForbidden
		}
		renderHTMLError(w, status, "Consent Verification Failed", "Authorization transaction is invalid, expired, or CSRF check failed.")
		return
	}
	clearTxCookie(w, cfg)

	decision := strings.ToLower(strings.TrimSpace(r.PostFormValue("decision")))
	if decision == "deny" {
		redirectOAuthError(w, r, tx.RedirectURI, "access_denied", "user denied authorization", tx.ClientState)
		return
	}
	if decision != "approve" {
		renderHTMLError(w, http.StatusBadRequest, "Invalid Decision", "Consent decision must be approve or deny.")
		return
	}

	// Re-check live PolicyStore before minting authorization code.
	matchedUser, allowed := h.policy.MatchUser(tx.Identity)
	if !allowed {
		renderHTMLError(w, http.StatusForbidden, "Access Denied", "User is no longer allowlisted by relay policy.")
		return
	}

	var requestedRaw []string
	for _, val := range r.PostForm["scope"] {
		requestedRaw = append(requestedRaw, strings.Fields(val)...)
	}
	consentedScopes, err := NormalizeScopes(requestedRaw)
	if err != nil || len(consentedScopes) == 0 {
		renderHTMLError(w, http.StatusBadRequest, "Invalid Scope Selection", "Select at least one valid scope.")
		return
	}
	if !scopesContainAll(tx.AllowedScopes, consentedScopes) || !scopesContainAll(matchedUser.Scopes, consentedScopes) {
		renderHTMLError(w, http.StatusForbidden, "Scope Widening Denied", "Requested scope exceeds authorized grant.")
		return
	}

	code, _, err := h.store.IssueAuthCode(r.Context(), IssueAuthCodeParams{
		ClientID:            tx.ClientID,
		RedirectURI:         tx.RedirectURI,
		Resource:            tx.Resource,
		ResourceExplicit:    tx.ResourceExplicit,
		Scopes:              consentedScopes,
		Peers:               matchedUser.Peers,
		CodeChallenge:       tx.CodeChallenge,
		CodeChallengeMethod: tx.CodeChallengeMethod,
		UserID:              matchedUser.UserID,
		Identity:            tx.Identity,
	})
	if err != nil {
		redirectOAuthError(w, r, tx.RedirectURI, "server_error", "failed to issue authorization code", tx.ClientState)
		return
	}

	u, err := url.Parse(tx.RedirectURI)
	if err != nil {
		renderHTMLError(w, http.StatusInternalServerError, "Redirect Error", "Invalid client redirect URI.")
		return
	}
	q := u.Query()
	q.Set("code", code)
	if tx.ClientState != "" {
		q.Set("state", tx.ClientState)
	}
	u.RawQuery = q.Encode()

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func (h *OAuthHandler) handleToken(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")

	r.Body = http.MaxBytesReader(w, r.Body, maxFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_request", "malformed token request body")
		return
	}

	client, authErrCode, authErrDesc, authStatus := h.authenticateFormClient(r)
	if authStatus != 0 {
		if authStatus == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Basic realm="nectere-relay"`)
		}
		writeOAuthErrorJSON(w, authStatus, authErrCode, authErrDesc)
		return
	}

	grantType := strings.TrimSpace(r.PostFormValue("grant_type"))
	switch grantType {
	case "authorization_code":
		code := strings.TrimSpace(r.PostFormValue("code"))
		redirectURI := strings.TrimSpace(r.PostFormValue("redirect_uri"))
		codeVerifier := strings.TrimSpace(r.PostFormValue("code_verifier"))
		resource := strings.TrimSpace(r.PostFormValue("resource"))
		if code == "" || redirectURI == "" || codeVerifier == "" {
			writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_request", "code, redirect_uri, and code_verifier are required")
			return
		}

		pair, err := h.store.ExchangeAuthCode(r.Context(), ExchangeAuthCodeParams{
			Code:            code,
			ClientID:        client.ClientID,
			RedirectURI:     redirectURI,
			Resource:        resource,
			CodeVerifier:    codeVerifier,
			AccessTokenTTL:  h.accessTokenTTL,
			RefreshTokenTTL: h.refreshTokenTTL,
			CheckPolicy:     h.policy.MatchUser,
		})
		if err != nil {
			h.writeTokenGrantError(w, err)
			return
		}
		writeJSONResponse(w, http.StatusOK, map[string]any{
			"access_token":  pair.AccessToken,
			"token_type":    pair.TokenType,
			"expires_in":    pair.ExpiresIn,
			"refresh_token": pair.RefreshToken,
			"scope":         pair.Scope,
		})

	case "refresh_token":
		refreshToken := strings.TrimSpace(r.PostFormValue("refresh_token"))
		if refreshToken == "" {
			writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_request", "refresh_token is required")
			return
		}
		resource := strings.TrimSpace(r.PostFormValue("resource"))
		var reqScopes []string
		if rawScope := strings.TrimSpace(r.PostFormValue("scope")); rawScope != "" {
			var sErr error
			reqScopes, sErr = NormalizeScopes(strings.Fields(rawScope))
			if sErr != nil {
				writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_scope", sErr.Error())
				return
			}
		}

		pair, err := h.store.RotateRefreshToken(r.Context(), RotateRefreshParams{
			RefreshToken:    refreshToken,
			ClientID:        client.ClientID,
			RequestedScopes: reqScopes,
			Resource:        resource,
			AccessTokenTTL:  h.accessTokenTTL,
			RefreshTokenTTL: h.refreshTokenTTL,
			CheckPolicy:     h.policy.MatchUser,
		})
		if err != nil {
			h.writeTokenGrantError(w, err)
			return
		}
		writeJSONResponse(w, http.StatusOK, map[string]any{
			"access_token":  pair.AccessToken,
			"token_type":    pair.TokenType,
			"expires_in":    pair.ExpiresIn,
			"refresh_token": pair.RefreshToken,
			"scope":         pair.Scope,
		})

	default:
		writeOAuthErrorJSON(w, http.StatusBadRequest, "unsupported_grant_type", "grant_type must be authorization_code or refresh_token")
	}
}

func (h *OAuthHandler) writeTokenGrantError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrInvalidResourceGrant):
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_target", err.Error())
	case errors.Is(err, ErrInvalidScopeGrant):
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_scope", err.Error())
	default:
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_grant", err.Error())
	}
}

func (h *OAuthHandler) handleRevoke(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")

	r.Body = http.MaxBytesReader(w, r.Body, maxFormBodyBytes)
	if err := r.ParseForm(); err != nil {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_request", "malformed revocation request body")
		return
	}

	client, authErrCode, authErrDesc, authStatus := h.authenticateFormClient(r)
	if authStatus != 0 {
		if authStatus == http.StatusUnauthorized {
			w.Header().Set("WWW-Authenticate", `Basic realm="nectere-relay"`)
		}
		writeOAuthErrorJSON(w, authStatus, authErrCode, authErrDesc)
		return
	}

	rawToken := strings.TrimSpace(r.PostFormValue("token"))
	if rawToken == "" {
		writeOAuthErrorJSON(w, http.StatusBadRequest, "invalid_request", "token is required")
		return
	}
	hint := strings.TrimSpace(r.PostFormValue("token_type_hint"))
	if err := h.store.RevokeToken(r.Context(), rawToken, hint, client.ClientID); err != nil {
		writeOAuthErrorJSON(w, http.StatusInternalServerError, "server_error", "failed to revoke token")
		return
	}
	writeJSONResponse(w, http.StatusOK, map[string]any{"revoked": true})
}

func (h *OAuthHandler) authenticateFormClient(r *http.Request) (OAuthClient, string, string, int) {
	basicID, basicSecret, hasBasic := r.BasicAuth()
	formID := strings.TrimSpace(r.PostFormValue("client_id"))
	formSecret := r.PostFormValue("client_secret")
	hasFormSecret := r.PostForm.Has("client_secret") && formSecret != ""

	if hasBasic && hasFormSecret {
		return OAuthClient{}, "invalid_client", "multiple client authentication methods provided", http.StatusUnauthorized
	}

	var clientID, clientSecret, methodUsed string
	switch {
	case hasBasic:
		if unescaped, err := url.QueryUnescape(basicID); err == nil {
			basicID = unescaped
		}
		if unescaped, err := url.QueryUnescape(basicSecret); err == nil {
			basicSecret = unescaped
		}
		clientID = strings.TrimSpace(basicID)
		clientSecret = basicSecret
		if formID != "" && formID != clientID {
			return OAuthClient{}, "invalid_client", "client_id mismatch between Basic header and form", http.StatusUnauthorized
		}
		methodUsed = "client_secret_basic"
	case hasFormSecret:
		clientID = formID
		clientSecret = formSecret
		methodUsed = "client_secret_post"
	default:
		clientID = formID
		methodUsed = "none"
	}

	if clientID == "" {
		return OAuthClient{}, "invalid_client", "client_id is required", http.StatusUnauthorized
	}
	client, ok, err := h.store.GetClient(r.Context(), clientID, true)
	if err != nil {
		return OAuthClient{}, "server_error", "client lookup failed", http.StatusInternalServerError
	}
	if !ok {
		return OAuthClient{}, "invalid_client", "unknown client_id", http.StatusUnauthorized
	}
	if client.TokenEndpointAuthMethod != methodUsed {
		return OAuthClient{}, "invalid_client", "client authentication method mismatch", http.StatusUnauthorized
	}
	if methodUsed != "none" {
		gotHash := hashSecret(clientSecret)
		if client.ClientSecretHash == "" || subtle.ConstantTimeCompare([]byte(gotHash), []byte(client.ClientSecretHash)) != 1 {
			return OAuthClient{}, "invalid_client", "invalid client_secret", http.StatusUnauthorized
		}
	}
	return client, "", "", 0
}

func validateRelayResource(cfg *Config, raw string) (string, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return cfg.PublicURL + "/mcp", false, nil
	}
	if trimmed == cfg.PublicURL+"/mcp" {
		return trimmed, true, nil
	}
	prefix := cfg.PublicURL + "/peers/"
	suffix := "/mcp"
	if strings.HasPrefix(trimmed, prefix) && strings.HasSuffix(trimmed, suffix) {
		peer := strings.TrimSuffix(strings.TrimPrefix(trimmed, prefix), suffix)
		if isValidPeerSlug(peer) {
			return trimmed, true, nil
		}
	}
	return "", true, fmt.Errorf("resource %q is not hosted by this relay", raw)
}

func isValidPKCEChallenge(c string) bool {
	if len(c) < 43 || len(c) > 128 {
		return false
	}
	for i := 0; i < len(c); i++ {
		ch := c[i]
		if (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			continue
		}
		return false
	}
	return true
}

func computePKCES256(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func txCookieConfig(cfg *Config) (name string, secure bool) {
	if cfg != nil && cfg.IsInsecureLoopbackMode() {
		return devTxCookieName, false
	}
	return prodTxCookieName, true
}

func setTxCookie(w http.ResponseWriter, cfg *Config, value string, expires time.Time) {
	name, secure := txCookieConfig(cfg)
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    value,
		Path:     "/",
		Expires:  expires,
		MaxAge:   int(AuthTransactionTTL.Seconds()),
		Secure:   secure,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
}

func clearTxCookie(w http.ResponseWriter, cfg *Config) {
	name, secure := txCookieConfig(cfg)
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		Expires:  time.Unix(0, 0).UTC(),
		Secure:   secure,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
	})
}

func readTxCookie(r *http.Request, cfg *Config) (string, bool) {
	name, _ := txCookieConfig(cfg)
	c, err := r.Cookie(name)
	if err != nil || strings.TrimSpace(c.Value) == "" {
		return "", false
	}
	return c.Value, true
}

func redirectOAuthError(w http.ResponseWriter, r *http.Request, redirectURI, errCode, errDesc, state string) {
	u, err := url.Parse(redirectURI)
	if err != nil {
		renderHTMLError(w, http.StatusBadRequest, "OAuth Error", errDesc)
		return
	}
	q := u.Query()
	q.Set("error", errCode)
	if errDesc != "" {
		q.Set("error_description", errDesc)
	}
	if state != "" {
		q.Set("state", state)
	}
	u.RawQuery = q.Encode()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
	http.Redirect(w, r, u.String(), http.StatusFound)
}

func writeOAuthErrorJSON(w http.ResponseWriter, status int, errCode, desc string) {
	writeJSONResponse(w, status, map[string]string{
		"error":             errCode,
		"error_description": desc,
	})
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

type ipWindowBucket struct {
	count   int
	resetAt time.Time
}

type ipRateLimiter struct {
	mu      sync.Mutex
	limit   int
	window  time.Duration
	now     func() time.Time
	buckets map[string]*ipWindowBucket
}

func newIPRateLimiter(limit int, window time.Duration, now func() time.Time) *ipRateLimiter {
	return &ipRateLimiter{
		limit:   limit,
		window:  window,
		now:     now,
		buckets: make(map[string]*ipWindowBucket),
	}
}

func (l *ipRateLimiter) Allow(ip string) (bool, time.Duration) {
	if l == nil || l.limit <= 0 {
		return true, 0
	}
	now := l.now().UTC()
	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.buckets) >= maxRegisterIPBuckets {
		for k, b := range l.buckets {
			if !now.Before(b.resetAt) {
				delete(l.buckets, k)
			}
		}
		if len(l.buckets) >= maxRegisterIPBuckets {
			for k := range l.buckets {
				delete(l.buckets, k)
				break
			}
		}
	}

	b, ok := l.buckets[ip]
	if !ok || !now.Before(b.resetAt) {
		l.buckets[ip] = &ipWindowBucket{
			count:   1,
			resetAt: now.Add(l.window),
		}
		return true, 0
	}
	if b.count >= l.limit {
		return false, b.resetAt.Sub(now)
	}
	b.count++
	return true, 0
}

func extractClientIP(r *http.Request, trustedProxies []string) string {
	remoteIP := parseIPOrHost(r.RemoteAddr)
	if remoteIP == "" {
		return "unknown"
	}
	if len(trustedProxies) > 0 && isTrustedProxy(remoteIP, trustedProxies) {
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			parts := strings.Split(xff, ",")
			for i := len(parts) - 1; i >= 0; i-- {
				cand := parseIPOrHost(strings.TrimSpace(parts[i]))
				if cand != "" && !isTrustedProxy(cand, trustedProxies) {
					return cand
				}
			}
		}
		if xri := parseIPOrHost(strings.TrimSpace(r.Header.Get("X-Real-IP"))); xri != "" {
			return xri
		}
	}
	return remoteIP
}

func parseIPOrHost(addr string) string {
	if addr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		addr = host
	}
	addr = strings.Trim(addr, "[]")
	if ip := net.ParseIP(addr); ip != nil {
		return ip.String()
	}
	return addr
}

func isTrustedProxy(ipStr string, trusted []string) bool {
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return false
	}
	for _, entry := range trusted {
		if _, netCIDR, err := net.ParseCIDR(entry); err == nil {
			if netCIDR.Contains(ip) {
				return true
			}
			continue
		}
		if pIP := net.ParseIP(entry); pIP != nil && pIP.Equal(ip) {
			return true
		}
	}
	return false
}

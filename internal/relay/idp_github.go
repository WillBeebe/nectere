package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// GitHubProvider implements IdentityProvider against GitHub OAuth 2.0
// (/login/oauth/access_token, GET /user, GET /user/emails).
type GitHubProvider struct {
	cfg    GitHubProviderCfg
	client *http.Client
}

// NewGitHubProvider validates cfg and constructs a GitHub OAuth 2.0 adapter.
func NewGitHubProvider(cfg GitHubProviderCfg, opts ...ProviderOption) (*GitHubProvider, error) {
	cfg.ID = strings.ToLower(strings.TrimSpace(cfg.ID))
	if cfg.ID == "" {
		cfg.ID = "github"
	}
	if !providerIDPattern.MatchString(cfg.ID) {
		return nil, fmt.Errorf("github provider id %q invalid", cfg.ID)
	}
	cfg.DisplayName = strings.TrimSpace(cfg.DisplayName)
	if cfg.DisplayName == "" {
		cfg.DisplayName = "GitHub"
	}
	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	if cfg.ClientID == "" {
		return nil, errors.New("github client_id is required")
	}
	cfg.ClientSecret = strings.TrimSpace(cfg.ClientSecret)
	if cfg.ClientSecret == "" {
		return nil, errors.New("github client_secret is required")
	}
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultGitHubBaseURL
	}
	if err := validateHTTPSIdPURL(cfg.BaseURL); err != nil {
		return nil, fmt.Errorf("github base_url: %w", err)
	}
	cfg.APIBaseURL = strings.TrimRight(strings.TrimSpace(cfg.APIBaseURL), "/")
	if cfg.APIBaseURL == "" {
		cfg.APIBaseURL = defaultGitHubAPIBaseURL
	}
	if err := validateHTTPSIdPURL(cfg.APIBaseURL); err != nil {
		return nil, fmt.Errorf("github api_base_url: %w", err)
	}
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{"read:user", "user:email"}
	} else {
		cleaned := make([]string, 0, len(cfg.Scopes))
		for _, sc := range cfg.Scopes {
			if t := strings.TrimSpace(sc); t != "" && !slices.Contains(cleaned, t) {
				cleaned = append(cleaned, t)
			}
		}
		if len(cleaned) == 0 {
			cleaned = []string{"read:user", "user:email"}
		}
		cfg.Scopes = cleaned
	}

	po := resolveProviderOptions(opts)
	return &GitHubProvider{
		cfg:    cfg,
		client: po.httpClient,
	}, nil
}

func (g *GitHubProvider) ID() string          { return g.cfg.ID }
func (g *GitHubProvider) DisplayName() string { return g.cfg.DisplayName }
func (g *GitHubProvider) Type() string        { return "github" }

// AuthCodeURL constructs the GitHub OAuth 2.0 authorization redirect URL.
func (g *GitHubProvider) AuthCodeURL(_ context.Context, state, _nonce, codeChallenge, redirectURI string) (string, error) {
	if strings.TrimSpace(state) == "" || strings.TrimSpace(redirectURI) == "" {
		return "", errors.New("github: state and redirectURI are required")
	}
	u, err := url.Parse(g.cfg.BaseURL + "/login/oauth/authorize")
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("client_id", g.cfg.ClientID)
	q.Set("redirect_uri", redirectURI)
	q.Set("scope", strings.Join(g.cfg.Scopes, " "))
	q.Set("state", state)
	if codeChallenge != "" {
		q.Set("code_challenge", codeChallenge)
		q.Set("code_challenge_method", "S256")
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// ExchangeAndVerify exchanges the authorization code at /login/oauth/access_token
// and queries GET /user + GET /user/emails (strictly verified==true, preferring primary).
func (g *GitHubProvider) ExchangeAndVerify(ctx context.Context, code, _nonce, codeVerifier, redirectURI string) (VerifiedIdentity, error) {
	if strings.TrimSpace(code) == "" || strings.TrimSpace(redirectURI) == "" {
		return VerifiedIdentity{}, errors.New("github: code and redirectURI are required")
	}
	accessToken, err := g.exchangeCode(ctx, code, codeVerifier, redirectURI)
	if err != nil {
		return VerifiedIdentity{}, err
	}
	user, err := g.fetchUser(ctx, accessToken)
	if err != nil {
		return VerifiedIdentity{}, err
	}
	email, verified, err := g.fetchVerifiedEmail(ctx, accessToken)
	if err != nil {
		return VerifiedIdentity{}, err
	}

	return VerifiedIdentity{
		Provider:          g.cfg.ID,
		Subject:           strconv.FormatInt(user.ID, 10),
		Email:             email,
		EmailVerified:     verified,
		Name:              strings.TrimSpace(user.Name),
		PreferredUsername: strings.TrimSpace(user.Login),
	}, nil
}

func (g *GitHubProvider) exchangeCode(ctx context.Context, code, codeVerifier, redirectURI string) (string, error) {
	form := url.Values{
		"client_id":     {g.cfg.ClientID},
		"client_secret": {g.cfg.ClientSecret},
		"code":          {code},
		"redirect_uri":  {redirectURI},
	}
	if codeVerifier != "" {
		form.Set("code_verifier", codeVerifier)
	}
	req, err := http.NewRequest(http.MethodPost, g.cfg.BaseURL+"/login/oauth/access_token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	status, _, body, err := doBoundedHTTPSRequest(ctx, g.client, req, MaxIdPResponseBytes)
	if err != nil {
		return "", fmt.Errorf("github access_token request: %w", err)
	}
	var resp struct {
		AccessToken      string `json:"access_token"`
		TokenType        string `json:"token_type"`
		Error            string `json:"error"`
		ErrorDescription string `json:"error_description"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return "", fmt.Errorf("github access_token parse (status %d): %w", status, err)
	}
	if status < 200 || status >= 300 || resp.Error != "" {
		return "", fmt.Errorf("github access_token failed (status %d, error=%q): %s", status, resp.Error, resp.ErrorDescription)
	}
	if strings.TrimSpace(resp.AccessToken) == "" {
		return "", errors.New("github access_token missing in response")
	}
	return resp.AccessToken, nil
}

type githubUserResp struct {
	ID    int64  `json:"id"`
	Login string `json:"login"`
	Name  string `json:"name"`
}

func (g *GitHubProvider) fetchUser(ctx context.Context, accessToken string) (githubUserResp, error) {
	req, err := http.NewRequest(http.MethodGet, g.cfg.APIBaseURL+"/user", nil)
	if err != nil {
		return githubUserResp{}, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "nectere-relay/1.0")

	status, _, body, err := doBoundedHTTPSRequest(ctx, g.client, req, MaxIdPResponseBytes)
	if err != nil {
		return githubUserResp{}, fmt.Errorf("github GET /user: %w", err)
	}
	if status < 200 || status >= 300 {
		return githubUserResp{}, fmt.Errorf("github GET /user HTTP %d", status)
	}
	var user githubUserResp
	if err := json.Unmarshal(body, &user); err != nil {
		return githubUserResp{}, fmt.Errorf("github GET /user parse: %w", err)
	}
	if user.ID <= 0 {
		return githubUserResp{}, errors.New("github GET /user missing valid numeric id")
	}
	return user, nil
}

type githubEmailEntry struct {
	Email      string `json:"email"`
	Primary    bool   `json:"primary"`
	Verified   bool   `json:"verified"`
	Visibility string `json:"visibility"`
}

func (g *GitHubProvider) fetchVerifiedEmail(ctx context.Context, accessToken string) (string, bool, error) {
	req, err := http.NewRequest(http.MethodGet, g.cfg.APIBaseURL+"/user/emails", nil)
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Authorization", "Bearer "+accessToken)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "nectere-relay/1.0")

	status, _, body, err := doBoundedHTTPSRequest(ctx, g.client, req, MaxIdPResponseBytes)
	if err != nil {
		return "", false, fmt.Errorf("github GET /user/emails: %w", err)
	}
	if status < 200 || status >= 300 {
		return "", false, fmt.Errorf("github GET /user/emails HTTP %d", status)
	}
	var emails []githubEmailEntry
	if err := json.Unmarshal(body, &emails); err != nil {
		return "", false, fmt.Errorf("github GET /user/emails parse: %w", err)
	}

	var fallback string
	for _, entry := range emails {
		if !entry.Verified {
			continue
		}
		clean := strings.TrimSpace(entry.Email)
		if clean == "" {
			continue
		}
		if entry.Primary {
			return clean, true, nil
		}
		if fallback == "" {
			fallback = clean
		}
	}
	if fallback != "" {
		return fallback, true, nil
	}
	return "", false, nil
}

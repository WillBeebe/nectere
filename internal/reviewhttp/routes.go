// Package reviewhttp registers the five authenticated Watch & Repair Port HTTP
// routes (/api/review-port/*) without importing internal/server or voice
// packages. Callers are responsible for wrapping the mux with their defensive
// response headers and outer supervisor, single-writer, and repair-fence gate.
package reviewhttp

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
)

// Config configures the five /api/review-port/* routes mounted by Register.
type Config struct {
	// Port is the backing Watch & Repair Port. When nil, all five registered
	// routes fail closed with HTTP 503 before authentication checks.
	Port evnectere.ReviewPort
	// BearerToken is the primary bearer token passed to Eventum's
	// NewReviewPortHandler and used to normalize requests authenticated with a
	// valid rotated previous token.
	BearerToken string
	// AllowedPrincipals maps each approved caller principal to its allowed
	// swarm IDs ("*" allows any explicit swarm). Empty or nil fails closed
	// with HTTP 403 at request time. Register retains the caller's map
	// reference (matching Server.Config and evnectere.ReviewHTTPAuth) so
	// synchronous clearing or revocation takes effect on subsequent requests;
	// callers must not mutate the map concurrently while serving requests.
	AllowedPrincipals map[string][]string
	// ValidateToken verifies a trimmed bearer token using the caller's existing
	// authentication logic (including any active previous-token window). A nil
	// callback fails closed with HTTP 401.
	ValidateToken func(token string) bool
}

// Register mounts the five exact /api/review-port/* routes on mux, wrapping
// Eventum's NewReviewPortHandler with nil-port handling, bearer validation,
// empty-allowlist denial, and previous-token Authorization normalization.
func Register(mux *http.ServeMux, cfg Config) {
	if mux == nil {
		return
	}
	allowed := cfg.AllowedPrincipals
	var portHandler http.Handler
	if cfg.Port != nil {
		portHandler = evnectere.NewReviewPortHandler(cfg.Port, evnectere.ReviewHTTPAuth{
			BearerToken:       cfg.BearerToken,
			AllowedPrincipals: allowed,
		})
	}
	primaryToken := cfg.BearerToken
	validateToken := cfg.ValidateToken

	serve := func(w http.ResponseWriter, r *http.Request) {
		if portHandler == nil {
			WriteError(w, http.StatusServiceUnavailable, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "swarm manager unavailable"))
			return
		}
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		kind, token, ok := strings.Cut(authz, " ")
		trimmed := strings.TrimSpace(token)
		if !ok || !strings.EqualFold(kind, "Bearer") || validateToken == nil || !validateToken(trimmed) {
			WriteError(w, http.StatusUnauthorized, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "invalid or missing bearer token"))
			return
		}
		if len(allowed) == 0 {
			WriteError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "review port principal allowlist not configured"))
			return
		}
		// Support token rotation: if caller presented a valid previous token,
		// normalize Authorization on a shallow clone so NewReviewPortHandler accepts it.
		req := r
		if primaryToken != "" && subtle.ConstantTimeCompare([]byte(trimmed), []byte(primaryToken)) != 1 {
			cloned := r.Clone(r.Context())
			cloned.Header = r.Header.Clone()
			cloned.Header.Set("Authorization", "Bearer "+primaryToken)
			req = cloned
		}
		portHandler.ServeHTTP(w, req)
	}

	mux.HandleFunc("GET /api/review-port/capabilities", serve)
	mux.HandleFunc("GET /api/review-port/reviews", serve)
	mux.HandleFunc("GET /api/review-port/reviews/snapshot", serve)
	mux.HandleFunc("POST /api/review-port/repairs", serve)
	mux.HandleFunc("GET /api/review-port/repairs/{effect_key}", serve)
}

// WriteError writes a typed JSON review-port error response with
// Content-Type: application/json and Cache-Control: no-store.
func WriteError(w http.ResponseWriter, status int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":  err.Error(),
		"kind":   contract.ErrorKindOf(err),
		"reason": contract.ReasonOf(err),
	})
}

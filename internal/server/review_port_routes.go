package server

import (
	"encoding/json"
	"net/http"
	"strings"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
)

func (s *Server) registerReviewPortRoutes() {
	if s == nil || s.mux == nil {
		return
	}
	var portHandler http.Handler
	if s.cfg.Swarms != nil {
		portHandler = evnectere.NewReviewPortHandler(s.cfg.Swarms.ReviewPort(), evnectere.ReviewHTTPAuth{
			BearerToken:       s.cfg.Token,
			AllowedPrincipals: s.cfg.ReviewPortAllowedPrincipals,
		})
	}
	serve := func(w http.ResponseWriter, r *http.Request) {
		if portHandler == nil || s.cfg.Swarms == nil {
			writeReviewPortError(w, http.StatusServiceUnavailable, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "swarm manager unavailable"))
			return
		}
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		kind, token, ok := strings.Cut(authz, " ")
		if !ok || !strings.EqualFold(kind, "Bearer") || !s.isTokenValid(strings.TrimSpace(token)) {
			writeReviewPortError(w, http.StatusUnauthorized, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "invalid or missing bearer token"))
			return
		}
		if len(s.cfg.ReviewPortAllowedPrincipals) == 0 {
			writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "review port principal allowlist not configured"))
			return
		}
		// Support daemon token rotation: if caller presented valid PreviousToken,
		// normalize Authorization on a shallow clone so NewReviewPortHandler accepts it.
		req := r
		if strings.TrimSpace(token) != s.cfg.Token && s.cfg.Token != "" {
			cloned := r.Clone(r.Context())
			cloned.Header = r.Header.Clone()
			cloned.Header.Set("Authorization", "Bearer "+s.cfg.Token)
			req = cloned
		}
		portHandler.ServeHTTP(w, req)
	}

	s.mux.HandleFunc("GET /api/review-port/capabilities", serve)
	s.mux.HandleFunc("GET /api/review-port/reviews", serve)
	s.mux.HandleFunc("GET /api/review-port/reviews/snapshot", serve)
	s.mux.HandleFunc("POST /api/review-port/repairs", serve)
	s.mux.HandleFunc("GET /api/review-port/repairs/{effect_key}", serve)
}

func writeReviewPortError(w http.ResponseWriter, status int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error":  err.Error(),
		"kind":   contract.ErrorKindOf(err),
		"reason": contract.ReasonOf(err),
	})
}

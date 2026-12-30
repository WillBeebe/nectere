package server

import (
	"net/http"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
)

func (s *Server) registerReviewPortRoutes() {
	if s == nil || s.mux == nil {
		return
	}
	var port evnectere.ReviewPort
	if s.cfg.Swarms != nil {
		port = s.cfg.Swarms.ReviewPort()
	}
	reviewhttp.Register(s.mux, reviewhttp.Config{
		Port:              port,
		BearerToken:       s.cfg.Token,
		AllowedPrincipals: s.cfg.ReviewPortAllowedPrincipals,
		ValidateToken:     s.isTokenValid,
	})
}

func (s *Server) reviewGuardConfig() reviewhttp.GuardConfig {
	if s == nil {
		return reviewhttp.GuardConfig{}
	}
	var port evnectere.ReviewPort
	if s.cfg.Swarms != nil {
		port = s.cfg.Swarms.ReviewPort()
	}
	var effects *reviewhttp.EffectStore
	if s.watchEffects != nil {
		effects = s.watchEffects.EffectStore
	}
	var sup reviewhttp.SupervisorPolicy
	if s.cfg.Supervisor != nil {
		sup = s.cfg.Supervisor
	}
	return reviewhttp.GuardConfig{
		Port:              port,
		AllowedPrincipals: s.cfg.ReviewPortAllowedPrincipals,
		ValidateToken:     s.isTokenValid,
		Effects:           effects,
		Supervisor:        sup,
	}
}

func writeReviewPortError(w http.ResponseWriter, status int, err error) {
	reviewhttp.WriteError(w, status, err)
}

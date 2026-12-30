// Package sidecarapi exposes the shared loopback HTTP auth middleware,
// POST /api/mcp/call handler, GET /api/swarms/{id} core lookup and response
// builder, and route assembly used by both internal/server and internal/extcheck.
package sidecarapi

import (
	"net/http"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// Config configures the shared sidecar loopback routes and middleware.
type Config struct {
	Token                  string
	PreviousToken          string
	PreviousTokenExpiresAt time.Time
	Swarms                 *swarm.Manager
	MCP                    *mcp.Executor

	// SlowRPCLatencyThreshold overrides DefaultSlowRPCLatencyThreshold when positive.
	SlowRPCLatencyThreshold time.Duration
	// SlowRPCLatencyThresholdFn optionally supplies a dynamic threshold at request time.
	SlowRPCLatencyThresholdFn func() time.Duration

	// Optional production hooks (nil-safe; internal/extcheck leaves these nil).
	OnMCPToolSuccess    func(name string, boundArgs map[string]any, res mcp.CallResult)
	DashboardLink       func(r *http.Request, args map[string]any) mcp.CallResult
	ServeSwarmDetail    func(w http.ResponseWriter, r *http.Request, m *swarm.Manager, snap *swarm.SwarmSnapshot, operator bool, bbCount int)
	TryServeRemoteSwarm func(w http.ResponseWriter, r *http.Request, id string) bool
	OuterGate           func(w http.ResponseWriter, r *http.Request) (*http.Request, bool)
}

func (c Config) slowThreshold() time.Duration {
	if c.SlowRPCLatencyThresholdFn != nil {
		if d := c.SlowRPCLatencyThresholdFn(); d > 0 {
			return d
		}
	}
	if c.SlowRPCLatencyThreshold > 0 {
		return c.SlowRPCLatencyThreshold
	}
	return DefaultSlowRPCLatencyThreshold
}

// RegisterLoopbackRoutes mounts POST /api/mcp/call and GET /api/swarms/{id}
// wrapped by cfg.AuthMiddleware onto mux.
func RegisterLoopbackRoutes(mux *http.ServeMux, cfg Config) {
	RegisterLoopbackRoutesWithConfig(mux, func() Config { return cfg })
}

// RegisterLoopbackRoutesWithConfig mounts POST /api/mcp/call and
// GET /api/swarms/{id}, resolving cfg on each request so callers that replace
// backing fields after route registration stay coherent.
func RegisterLoopbackRoutesWithConfig(mux *http.ServeMux, cfgFn func() Config) {
	if mux == nil || cfgFn == nil {
		return
	}
	mux.HandleFunc("POST /api/mcp/call", func(w http.ResponseWriter, r *http.Request) {
		cfg := cfgFn()
		cfg.AuthMiddleware(cfg.HandleMCPCall)(w, r)
	})
	mux.HandleFunc("GET /api/swarms/{id}", func(w http.ResponseWriter, r *http.Request) {
		cfg := cfgFn()
		cfg.AuthMiddleware(cfg.HandleGetSwarm)(w, r)
	})
}

// WrapHandler applies defensive security headers (via reviewhttp.WithSecurityHeaders)
// and cfg.OuterGate (when non-nil) around next.
func WrapHandler(cfg Config, next http.Handler) http.Handler {
	return reviewhttp.WithSecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cfg.OuterGate != nil {
			if req, handled := cfg.OuterGate(w, r); handled {
				return
			} else if req != nil {
				r = req
			}
		}
		next.ServeHTTP(w, r)
	}))
}

// NewLoopbackHandler builds a standalone loopback http.Handler serving
// POST /api/mcp/call and GET /api/swarms/{id} via RegisterLoopbackRoutes and
// WrapHandler. When exactSwarmID is non-empty, an outer mux restricts swarm
// GET/HEAD requests strictly to /api/swarms/<exactSwarmID>.
func NewLoopbackHandler(cfg Config, exactSwarmID string) http.Handler {
	inner := http.NewServeMux()
	RegisterLoopbackRoutes(inner, cfg)
	if exactSwarmID == "" {
		return WrapHandler(cfg, inner)
	}
	outer := http.NewServeMux()
	outer.Handle("POST /api/mcp/call", inner)
	outer.Handle("GET /api/swarms/"+exactSwarmID, inner)
	return WrapHandler(cfg, outer)
}

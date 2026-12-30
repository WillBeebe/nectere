package sidecarapi

import (
	"context"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	// HeaderConvID identifies the caller conversation on sidecar-header-authenticated requests.
	HeaderConvID = "X-Nectere-Conv-ID"
	// HeaderConvSig authenticates HeaderConvID via activeconv.SignCaller(..., "mcp_conv_header").
	HeaderConvSig = "X-Nectere-Conv-Sig"

	// DefaultSlowRPCLatencyThreshold is the default threshold for slow_http and slow_mcp logs.
	DefaultSlowRPCLatencyThreshold = 500 * time.Millisecond
)

type execAuthCtxKey struct{}

// ExecContext holds verified member-scoped executable token credentials attached to a request.
type ExecContext struct {
	Token  string
	Claims execauth.Claims
}

// WithExecContext returns a shallow clone of r carrying ec in its request context.
func WithExecContext(r *http.Request, ec ExecContext) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), execAuthCtxKey{}, ec))
}

// ExecContextFromRequest returns the verified ExecContext attached to r, if any.
func ExecContextFromRequest(r *http.Request) (ExecContext, bool) {
	if r == nil {
		return ExecContext{}, false
	}
	v, ok := r.Context().Value(execAuthCtxKey{}).(ExecContext)
	return v, ok
}

// OnlyTaskCredential verifies that a FariTaskRole bearer token is not combined
// with a daemon token, member headers, conversation headers, or a conflicting bearer value.
func OnlyTaskCredential(r *http.Request, token string) bool {
	for _, header := range []string{"X-Sidecar-Token", "X-Nectere-Member", "X-Nectere-Member-Sig", "X-Nectere-Swarm-ID", HeaderConvID, HeaderConvSig} {
		if len(r.Header.Values(header)) != 0 {
			return false
		}
	}
	for _, v := range r.Header.Values("Authorization") {
		kind, value, ok := strings.Cut(strings.TrimSpace(v), " ")
		if !ok || !strings.EqualFold(kind, "Bearer") || strings.TrimSpace(value) != token {
			return false
		}
	}
	for _, v := range r.Header.Values(execauth.HeaderExecToken) {
		if strings.TrimSpace(v) != token {
			return false
		}
	}
	return true
}

// ExecAuthIssuer resolves the active execauth.Issuer from MCP or the swarm manager.
func ExecAuthIssuer(m *mcp.Executor, swarms *swarm.Manager) *execauth.Issuer {
	if m != nil && m.ExecAuth != nil {
		return m.ExecAuth
	}
	if swarms != nil {
		if iss := swarms.ExecAuthIssuer(); iss != nil {
			return iss
		}
	}
	return nil
}

// AuthenticateExecRequest verifies an NC-2 Style #3 member-scoped bearer token
// from X-Nectere-Exec-Token or Authorization: Bearer nexexec1... and enforces
// strict least-privilege route and swarm_id scoping.
// Returns (newReq, handled, statusCode, errMsg):
//   - handled=false means the request did not present an exec token.
//   - handled=true, statusCode==0 means exec auth succeeded and newReq carries ExecContext.
//   - handled=true, statusCode>0 means exec auth failed closed and the caller must reject with statusCode.
func AuthenticateExecRequest(r *http.Request, m *mcp.Executor, swarms *swarm.Manager) (*http.Request, bool, int, string) {
	rawExec := execauth.ExtractBearerToken(r.Header.Get("Authorization"), r.Header.Get(execauth.HeaderExecToken))
	if hdr := strings.TrimSpace(r.Header.Get(execauth.HeaderExecToken)); hdr != "" && hdr != rawExec {
		// Fail closed if X-Nectere-Exec-Token header was explicitly set to a malformed or conflicting value.
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if authTok := strings.TrimSpace(auth[7:]); execauth.IsExecToken(authTok) && authTok != rawExec {
			// Fail closed if Authorization carries a different exec token than X-Nectere-Exec-Token.
			return r, true, http.StatusUnauthorized, "unauthorized"
		}
	}
	if rawExec == "" {
		return r, false, 0, ""
	}
	iss := ExecAuthIssuer(m, swarms)
	if iss == nil || swarms == nil {
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	claims, err := iss.Verify(rawExec)
	if err != nil {
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	if claims.Role == swarm.FariTaskRole {
		conv, ok := swarms.FariTaskCaller(claims)
		if !ok || conv == "" || !OnlyTaskCredential(r, rawExec) {
			return r, true, http.StatusUnauthorized, "unauthorized"
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/mcp/call" {
			return r, true, http.StatusForbidden, "remote task permits only nex_fari"
		}
	} else if _, err := swarms.VerifyExecMemberBinding(claims); err != nil {
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	if !IsExecAllowedHTTPRequest(r, claims.SwarmID) {
		return r, true, http.StatusForbidden, "exec token scope forbids this endpoint"
	}
	return WithExecContext(r, ExecContext{
		Token:  rawExec,
		Claims: claims,
	}), true, 0, ""
}

// IsExecAllowedHTTPRequest enforces least-privilege HTTP endpoint scoping for
// NC-2 Style #3 member-scoped tokens (and NECTERE_EXEC_TOKEN CLI fallbacks):
//   - POST /api/mcp/call (further enforced by mcp.Executor + swarm.Manager)
//   - POST /api/verify/run (allowlisted BuildBroker verification for workers & read-only verifiers)
//   - GET /api/health
//   - GET /api/swarms/{id} and read-only subresources strictly for {id} == boundSwarmID
//   - GET /api/swarms/{id}/authority/status and POST /api/swarms/{id}/authority/{proposal,vote,view-change,checkpoint}
//     strictly for {id} == boundSwarmID (further enforced by authority handlers requiring AuthorityMembers)
//
// Operator mutating routes (/tasks/*/skip|cancel|hold|resume, /archive, /api/worktrees/prune)
// and /api/worktrees remain strictly forbidden for exec tokens.
func IsExecAllowedHTTPRequest(r *http.Request, boundSwarmID string) bool {
	if r == nil || boundSwarmID == "" {
		return false
	}
	path := r.URL.Path
	if r.Method == http.MethodPost && (path == "/api/mcp/call" || path == "/api/verify/run") {
		return true
	}
	if r.Method == http.MethodGet && path == "/api/health" {
		return true
	}
	const prefix = "/api/swarms/"
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	rest := strings.TrimPrefix(path, prefix)
	if r.Method == http.MethodGet && rest == boundSwarmID {
		return true
	}
	if !strings.HasPrefix(rest, boundSwarmID+"/") {
		return false
	}
	sub := strings.TrimPrefix(rest, boundSwarmID+"/")
	switch r.Method {
	case http.MethodGet:
		switch sub {
		case "usage", "board", "blackboard", "stats", "telemetry", "discovery", "waitfor", "authority/status":
			return true
		}
		if task, ok := strings.CutPrefix(sub, "tasks/"); ok && task != "" && !strings.Contains(task, "/") && task != "." && task != ".." {
			return true
		}
		if member, ok := strings.CutPrefix(sub, "members/"); ok {
			name := strings.TrimSuffix(member, "/pin-replay")
			return name != "" && !strings.Contains(name, "/") && name != "." && name != ".."
		}
	case http.MethodPost:
		switch sub {
		case "authority/proposal", "authority/vote", "authority/view-change", "authority/checkpoint":
			return true
		}
	}
	return false
}

// IsTokenValid delegates constant-time primary and unexpired previous token
// verification to reviewhttp.ValidateToken.
func (c Config) IsTokenValid(got string) bool {
	return reviewhttp.ValidateToken(got, c.Token, c.PreviousToken, c.PreviousTokenExpiresAt)
}

// IsSidecarHeaderAuth reports whether r was authenticated directly via the
// X-Sidecar-Token header (and not a member-scoped exec bearer token, query
// token, or Authorization Bearer fallback).
func (c Config) IsSidecarHeaderAuth(r *http.Request) bool {
	if r == nil {
		return false
	}
	if _, isExec := ExecContextFromRequest(r); isExec {
		return false
	}
	if strings.TrimSpace(r.Header.Get(execauth.HeaderExecToken)) != "" {
		return false
	}
	if strings.TrimSpace(r.Header.Get("Authorization")) != "" {
		return false
	}
	if r.URL != nil && (strings.TrimSpace(r.URL.Query().Get("token")) != "" || r.URL.Query().Has("token")) {
		return false
	}
	got := strings.TrimSpace(r.Header.Get("X-Sidecar-Token"))
	return got != "" && c.IsTokenValid(got)
}

// StatusRecorder wraps an http.ResponseWriter to capture the written HTTP status code.
type StatusRecorder struct {
	http.ResponseWriter
	status int
}

// NewStatusRecorder wraps w with an initial recorded status of 200 OK.
func NewStatusRecorder(w http.ResponseWriter) *StatusRecorder {
	return &StatusRecorder{ResponseWriter: w, status: http.StatusOK}
}

func (r *StatusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
func (r *StatusRecorder) WriteHeader(code int)        { r.status = code; r.ResponseWriter.WriteHeader(code) }
func (r *StatusRecorder) Status() int                 { return r.status }

// WriteErr writes a JSON error payload using reviewhttp.WriteJSON.
func WriteErr(w http.ResponseWriter, status int, msg string) {
	reviewhttp.WriteJSON(w, status, map[string]any{"error": msg})
}

// AuthMiddleware enforces sidecar bearer token or verified member-scoped exec
// token authentication and logs slow HTTP requests.
func (c Config) AuthMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("X-Sidecar-Token")
		if got == "" {
			if authz := strings.TrimSpace(r.Header.Get("Authorization")); len(authz) > 7 && strings.EqualFold(authz[:7], "Bearer ") {
				got = strings.TrimSpace(authz[7:])
			}
		}
		if got == "" {
			got = r.URL.Query().Get("token")
		}
		if !c.IsTokenValid(got) {
			execReq, handled, status, msg := AuthenticateExecRequest(r, c.MCP, c.Swarms)
			if !handled {
				log.Printf("[nectere/error] auth_rejected method=%s path=%s", r.Method, r.URL.Path)
				WriteErr(w, http.StatusUnauthorized, "unauthorized")
				return
			}
			if status != 0 {
				log.Printf("[nectere/error] exec_auth_rejected method=%s path=%s status=%d", r.Method, r.URL.Path, status)
				WriteErr(w, status, msg)
				return
			}
			r = execReq
		}
		start, rec := time.Now(), NewStatusRecorder(w)
		next(rec, r)
		if dur := time.Since(start); dur > c.slowThreshold() && r.URL.Path != "/api/events" && !strings.HasSuffix(r.URL.Path, "/wakes") {
			log.Printf("[nectere/rpc] slow_http method=%s path=%s status=%d duration_ms=%d", r.Method, r.URL.Path, rec.Status(), dur.Milliseconds())
		}
	}
}

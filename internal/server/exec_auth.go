package server

import (
	"context"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type execAuthCtxKey struct{}

type verifiedExecContext struct {
	Token  string
	Claims execauth.Claims
}

// A task may present the same bearer in both supported headers. Never
// combine that scope with a daemon token or a different caller identity.
func onlyTaskCredential(r *http.Request, token string) bool {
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

func (s *Server) execAuthIssuer() *execauth.Issuer {
	if s == nil {
		return nil
	}
	if s.cfg.MCP != nil && s.cfg.MCP.ExecAuth != nil {
		return s.cfg.MCP.ExecAuth
	}
	if s.cfg.Swarms != nil {
		if iss := s.cfg.Swarms.ExecAuthIssuer(); iss != nil {
			return iss
		}
	}
	return nil
}

// authenticateExecRequest verifies an NC-2 Style #3 member-scoped bearer token
// from X-Nectere-Exec-Token or Authorization: Bearer nexexec1... and enforces
// strict least-privilege route and swarm_id scoping.
// Returns (newReq, handled, statusCode, errMsg):
//   - handled=false means the request did not present an exec token.
//   - handled=true, statusCode==0 means exec auth succeeded and newReq carries verifiedExecContext.
//   - handled=true, statusCode>0 means exec auth failed closed and the caller must reject with statusCode.
func (s *Server) authenticateExecRequest(r *http.Request) (*http.Request, bool, int, string) {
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
	iss := s.execAuthIssuer()
	if iss == nil || s.cfg.Swarms == nil {
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	claims, err := iss.Verify(rawExec)
	if err != nil {
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	if claims.Role == swarm.FariTaskRole {
		conv, ok := s.cfg.Swarms.FariTaskCaller(claims)
		if !ok || conv == "" || !onlyTaskCredential(r, rawExec) {
			return r, true, http.StatusUnauthorized, "unauthorized"
		}
		if r.Method != http.MethodPost || r.URL.Path != "/api/mcp/call" {
			return r, true, http.StatusForbidden, "remote task permits only nex_fari"
		}
	} else if _, err := s.cfg.Swarms.VerifyExecMemberBinding(claims); err != nil {
		return r, true, http.StatusUnauthorized, "unauthorized"
	}
	if !isExecAllowedHTTPRequest(r, claims.SwarmID) {
		return r, true, http.StatusForbidden, "exec token scope forbids this endpoint"
	}
	ctx := context.WithValue(r.Context(), execAuthCtxKey{}, verifiedExecContext{
		Token:  rawExec,
		Claims: claims,
	})
	return r.WithContext(ctx), true, 0, ""
}

func execContextFromRequest(r *http.Request) (verifiedExecContext, bool) {
	if r == nil {
		return verifiedExecContext{}, false
	}
	v, ok := r.Context().Value(execAuthCtxKey{}).(verifiedExecContext)
	return v, ok
}

// bindExecTokenToMCPArgs ensures POST /api/mcp/call requests authenticated via
// an HTTP exec bearer token cannot smuggle a different _caller_exec_token in
// the JSON body (and auto-attaches the verified header token when omitted).
func bindExecTokenToMCPArgs(r *http.Request, args map[string]any) (map[string]any, string) {
	ec, ok := execContextFromRequest(r)
	if !ok {
		return args, ""
	}
	if args == nil {
		args = make(map[string]any, 1)
	}
	if raw, exists := args[activeconv.CallerExecTokenField]; exists {
		bodyTok, _ := raw.(string)
		bodyTok = strings.TrimSpace(bodyTok)
		if subtle.ConstantTimeCompare([]byte(bodyTok), []byte(ec.Token)) != 1 {
			return nil, "exec token mismatch between HTTP header and MCP arguments"
		}
		return args, ""
	}
	args[activeconv.CallerExecTokenField] = ec.Token
	return args, ""
}

// isExecAllowedHTTPRequest enforces least-privilege HTTP endpoint scoping for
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
func isExecAllowedHTTPRequest(r *http.Request, boundSwarmID string) bool {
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

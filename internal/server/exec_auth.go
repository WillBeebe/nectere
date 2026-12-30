package server

import (
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/sidecarapi"
)

type verifiedExecContext = sidecarapi.ExecContext

// A task may present the same bearer in both supported headers. Never
// combine that scope with a daemon token or a different caller identity.
func onlyTaskCredential(r *http.Request, token string) bool {
	return sidecarapi.OnlyTaskCredential(r, token)
}

func (s *Server) execAuthIssuer() *execauth.Issuer {
	if s == nil {
		return nil
	}
	return sidecarapi.ExecAuthIssuer(s.cfg.MCP, s.cfg.Swarms)
}

// authenticateExecRequest delegates NC-2 Style #3 member-scoped bearer token
// verification to sidecarapi.AuthenticateExecRequest.
func (s *Server) authenticateExecRequest(r *http.Request) (*http.Request, bool, int, string) {
	if s == nil {
		return r, false, 0, ""
	}
	return sidecarapi.AuthenticateExecRequest(r, s.cfg.MCP, s.cfg.Swarms)
}

func execContextFromRequest(r *http.Request) (verifiedExecContext, bool) {
	return sidecarapi.ExecContextFromRequest(r)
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

// isExecAllowedHTTPRequest delegates least-privilege HTTP endpoint scoping to
// sidecarapi.IsExecAllowedHTTPRequest.
func isExecAllowedHTTPRequest(r *http.Request, boundSwarmID string) bool {
	return sidecarapi.IsExecAllowedHTTPRequest(r, boundSwarmID)
}

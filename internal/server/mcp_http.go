package server

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	mcpProtocolVersion   = "2025-03-26"
	mcpSessionHeader     = "Mcp-Session-Id"
	mcpProtocolHeader    = "MCP-Protocol-Version"
	mcpProfileHeader     = "X-Nectere-MCP-Profile"
	maxMCPHTTPBodyBytes  = 16 << 20
	maxMCPSessionsPerSrv = 1024
	maxMCPBatchRequests  = 64
	defaultMCPBatchConc  = 32
	mcpDefaultKeepalive  = 20 * time.Second
)

type mcpRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpSession struct {
	id           string
	ownerKey     string
	createdAt    time.Time
	lastSeen     time.Time
	closed       chan struct{}
	toolsChanged chan struct{}
	closeOnce    sync.Once
}

func (ms *mcpSession) notifyToolsChanged() {
	if ms == nil || ms.toolsChanged == nil {
		return
	}
	select {
	case ms.toolsChanged <- struct{}{}:
	default:
	}
}

func (ms *mcpSession) close() {
	if ms != nil {
		ms.closeOnce.Do(func() { close(ms.closed) })
	}
}

type mcpSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*mcpSession
}

func newMCPSessionStore() *mcpSessionStore {
	return &mcpSessionStore{sessions: make(map[string]*mcpSession)}
}

func (st *mcpSessionStore) closeAll() {
	if st == nil {
		return
	}
	st.mu.Lock()
	for id, sess := range st.sessions {
		sess.close()
		delete(st.sessions, id)
	}
	st.mu.Unlock()
}

func (st *mcpSessionStore) create(ownerKey string) (*mcpSession, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	sess := &mcpSession{
		id:           hex.EncodeToString(buf[:]),
		ownerKey:     ownerKey,
		createdAt:    now,
		lastSeen:     now,
		closed:       make(chan struct{}),
		toolsChanged: make(chan struct{}, 1),
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.sessions == nil {
		st.sessions = make(map[string]*mcpSession)
	}
	for len(st.sessions) >= maxMCPSessionsPerSrv {
		var oldestID string
		var oldestAt time.Time
		for id, cand := range st.sessions {
			if oldestID == "" || cand.lastSeen.Before(oldestAt) {
				oldestID, oldestAt = id, cand.lastSeen
			}
		}
		if oldestID == "" {
			break
		}
		st.sessions[oldestID].close()
		delete(st.sessions, oldestID)
	}
	st.sessions[sess.id] = sess
	return sess, nil
}

var (
	ErrMCPSessionNotFound = errors.New("mcp session not found")
	ErrMCPSessionOwner    = errors.New("mcp session owner mismatch")
)

func (st *mcpSessionStore) lookup(id, ownerKey string) (*mcpSession, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	sess := st.sessions[id]
	if sess == nil {
		return nil, ErrMCPSessionNotFound
	}
	if sess.ownerKey != ownerKey {
		return nil, ErrMCPSessionOwner
	}
	sess.lastSeen = time.Now().UTC()
	return sess, nil
}

func (st *mcpSessionStore) remove(id, ownerKey string) error {
	st.mu.Lock()
	sess := st.sessions[id]
	if sess == nil {
		st.mu.Unlock()
		return ErrMCPSessionNotFound
	}
	if sess.ownerKey != ownerKey {
		st.mu.Unlock()
		return ErrMCPSessionOwner
	}
	delete(st.sessions, id)
	st.mu.Unlock()
	sess.close()
	return nil
}

var (
	mcpStoresMu     sync.Mutex
	mcpStores       = make(map[weak.Pointer[Server]]*mcpSessionStore)
	mcpRegisteredMu sync.Mutex
	mcpRegistered   = make(map[weak.Pointer[http.ServeMux]]struct{})
)

func (s *Server) mcpSessions() *mcpSessionStore {
	if s == nil {
		return nil
	}
	wp := weak.Make(s)
	mcpStoresMu.Lock()
	defer mcpStoresMu.Unlock()
	if st := mcpStores[wp]; st != nil {
		return st
	}
	st := newMCPSessionStore()
	mcpStores[wp] = st
	runtime.AddCleanup(s, func(key weak.Pointer[Server]) {
		mcpStoresMu.Lock()
		stale := mcpStores[key]
		delete(mcpStores, key)
		mcpStoresMu.Unlock()
		stale.closeAll()
	}, wp)
	return st
}

// RegisterDriverAndMCPRoutes registers Streamable HTTP MCP (/mcp), active host
// driver capability metadata (/api/driver), and conversation transcript
// inspection (/api/transcripts/{conv_id}) routes on mux. Registration is
// idempotent per ServeMux so callers and legacy tests that invoke it after
// server.New() will not trigger Go 1.22+ ServeMux duplicate pattern panics.
func (s *Server) RegisterDriverAndMCPRoutes(mux *http.ServeMux) {
	if s == nil || mux == nil {
		return
	}
	wp := weak.Make(mux)
	mcpRegisteredMu.Lock()
	defer mcpRegisteredMu.Unlock()
	if _, already := mcpRegistered[wp]; already {
		return
	}
	mcpHandler := s.authMCP(s.handleMCPHTTP)
	mux.HandleFunc("POST /mcp", mcpHandler)
	mux.HandleFunc("GET /mcp", mcpHandler)
	mux.HandleFunc("DELETE /mcp", mcpHandler)
	mux.HandleFunc("OPTIONS /mcp", mcpHandler)
	mux.HandleFunc("GET /api/driver", s.auth(s.handleGetDriver))
	mux.HandleFunc("GET /api/transcripts/{conv_id}", s.auth(s.handleGetTranscript))
	mcpRegistered[wp] = struct{}{}
	runtime.AddCleanup(mux, func(key weak.Pointer[http.ServeMux]) {
		mcpRegisteredMu.Lock()
		delete(mcpRegistered, key)
		mcpRegisteredMu.Unlock()
	}, wp)
}

func isLoopbackOrigin(origin string) bool {
	trimmed := strings.TrimSpace(origin)
	if trimmed == "" {
		return true
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return false
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return false
	}
	return activeconv.IsLoopbackURL(trimmed)
}

func applyMCPCORSHeaders(w http.ResponseWriter, origin string) {
	if strings.TrimSpace(origin) == "" {
		return
	}
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Set("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, X-Sidecar-Token, X-Nectere-Exec-Token, X-Nectere-Swarm-ID, X-Nectere-Member, X-Nectere-Member-Sig, X-Nectere-Conv-ID, X-Nectere-Conv-Sig, X-Nectere-Workspace, Mcp-Session-Id, MCP-Protocol-Version")
	w.Header().Set("Access-Control-Expose-Headers", "Mcp-Session-Id, MCP-Protocol-Version")
}

// authMCP enforces loopback Origin DNS-rebinding protection and authenticates
// either NC-2 Style #3 member-scoped execauth bearer tokens or the sidecar token.
func (s *Server) authMCP(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if !isLoopbackOrigin(origin) {
			log.Printf("[nectere/error] mcp_origin_rejected method=%s path=%s origin=%q", r.Method, r.URL.Path, origin)
			writeErr(w, http.StatusForbidden, "forbidden origin")
			return
		}
		if r.Method == http.MethodOptions && origin != "" {
			applyMCPCORSHeaders(w, origin)
			w.WriteHeader(http.StatusNoContent)
			return
		}

		authedReq, status, msg := s.authenticateMCPRequest(r)
		if status != 0 {
			if status == http.StatusUnauthorized {
				w.Header().Set("WWW-Authenticate", `Bearer realm="nectere-mcp"`)
			}
			writeErr(w, status, msg)
			return
		}

		applyMCPCORSHeaders(w, origin)
		start, rec := time.Now(), &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, authedReq)
		if dur := time.Since(start); dur > slowRPCLatencyThreshold && r.Method != http.MethodGet {
			log.Printf("[nectere/rpc] slow_http method=%s path=%s status=%d duration_ms=%d", r.Method, r.URL.Path, rec.status, dur.Milliseconds())
		}
	}
}

func (s *Server) authenticateMCPRequest(r *http.Request) (*http.Request, int, string) {
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	execHdr := strings.TrimSpace(r.Header.Get(execauth.HeaderExecToken))
	rawExec := execauth.ExtractBearerToken(authHdr, execHdr)

	// Fail closed if X-Nectere-Exec-Token or Authorization carries a malformed or conflicting exec token.
	if execHdr != "" && execHdr != rawExec {
		return r, http.StatusUnauthorized, "unauthorized"
	}
	var bearerTok string
	if len(authHdr) > 7 && strings.EqualFold(authHdr[:7], "Bearer ") {
		bearerTok = strings.TrimSpace(authHdr[7:])
		if execauth.IsExecToken(bearerTok) && bearerTok != rawExec {
			return r, http.StatusUnauthorized, "unauthorized"
		}
	}

	hConv := strings.TrimSpace(r.Header.Get(HeaderConvID))
	hConvSig := strings.TrimSpace(r.Header.Get(HeaderConvSig))
	hasConvHeaders := hConv != "" || hConvSig != "" || len(r.Header.Values(HeaderConvID)) > 0 || len(r.Header.Values(HeaderConvSig)) > 0

	if rawExec != "" {
		if hasConvHeaders {
			log.Printf("[nectere/error] mcp_conv_header_rejected combined_with=execauth")
			return r, http.StatusUnauthorized, "unauthorized"
		}
		iss := s.execAuthIssuer()
		if iss == nil || s.cfg.Swarms == nil {
			return r, http.StatusUnauthorized, "unauthorized"
		}
		claims, err := iss.Verify(rawExec)
		if err != nil {
			return r, http.StatusUnauthorized, "unauthorized"
		}
		if claims.Role == swarm.FariTaskRole {
			if _, ok := s.cfg.Swarms.FariTaskCaller(claims); !ok || !onlyTaskCredential(r, rawExec) {
				return r, http.StatusUnauthorized, "unauthorized"
			}
		} else if _, err := s.cfg.Swarms.VerifyExecMemberBinding(claims); err != nil {
			return r, http.StatusUnauthorized, "unauthorized"
		}
		ctx := context.WithValue(r.Context(), execAuthCtxKey{}, verifiedExecContext{
			Token:  rawExec,
			Claims: claims,
		})
		return r.WithContext(ctx), 0, ""
	}

	got := strings.TrimSpace(r.Header.Get("X-Sidecar-Token"))
	if got == "" {
		got = bearerTok
	}
	if got == "" && r.URL != nil {
		got = strings.TrimSpace(r.URL.Query().Get("token"))
	}
	if s.isTokenValid(got) {
		hSwarm := strings.TrimSpace(r.Header.Get("X-Nectere-Swarm-ID"))
		hMember := strings.TrimSpace(r.Header.Get("X-Nectere-Member"))
		hSig := strings.TrimSpace(r.Header.Get("X-Nectere-Member-Sig"))
		hasMemberHeaders := hSwarm != "" || hMember != "" || hSig != "" ||
			len(r.Header.Values("X-Nectere-Swarm-ID")) > 0 ||
			len(r.Header.Values("X-Nectere-Member")) > 0 ||
			len(r.Header.Values("X-Nectere-Member-Sig")) > 0
		if hasConvHeaders {
			if !s.isSidecarHeaderAuth(r) || hasMemberHeaders || hConv == "" || hConvSig == "" ||
				len(r.Header.Values(HeaderConvID)) != 1 || len(r.Header.Values(HeaderConvSig)) != 1 ||
				strings.ContainsAny(hConv, "\r\n\x00") || !s.verifyMCPConvHeaderSig(hConv, hConvSig) {
				log.Printf("[nectere/error] mcp_conv_header_rejected conv=%q", hConv)
				return r, http.StatusUnauthorized, "unauthorized"
			}
			ctx := context.WithValue(r.Context(), mcpConvCtxKey{}, verifiedMCPConv{
				ConvID:    hConv,
				Workspace: convWorkspaceHeader(r),
			})
			return r.WithContext(ctx), 0, ""
		}
		if hSwarm != "" || hMember != "" || hSig != "" {
			if hSwarm == "" || hMember == "" || hSig == "" || !s.verifyMCPMemberHeaderSig(hSwarm, hMember, hSig) {
				log.Printf("[nectere/error] mcp_member_header_rejected swarm=%q member=%q", hSwarm, hMember)
				return r, http.StatusUnauthorized, "unauthorized"
			}
			ctx := context.WithValue(r.Context(), mcpMemberCtxKey{}, verifiedMCPMember{
				SwarmID:    hSwarm,
				MemberName: hMember,
			})
			return r.WithContext(ctx), 0, ""
		}
		return r, 0, ""
	}
	log.Printf("[nectere/error] auth_rejected method=%s path=%s", r.Method, r.URL.Path)
	return r, http.StatusUnauthorized, "unauthorized"
}

const (
	// HeaderConvID identifies the caller conversation on sidecar-header-authenticated requests.
	HeaderConvID = "X-Nectere-Conv-ID"
	// HeaderConvSig authenticates HeaderConvID via activeconv.SignCaller(..., "mcp_conv_header").
	HeaderConvSig = "X-Nectere-Conv-Sig"
	// HeaderConvWorkspace optionally carries the caller's absolute workspace
	// directory on conv-header requests. Hook-less clients such as nectere-tui
	// send it so nex_swarm_init and nex_workspace get workspace_uris, which the
	// PreToolUse hook ticket supplies for hooked hosts.
	HeaderConvWorkspace = "X-Nectere-Workspace"
)

func isWindowsDriveAbs(p string) bool {
	return len(p) >= 3 &&
		((p[0] >= 'A' && p[0] <= 'Z') || (p[0] >= 'a' && p[0] <= 'z')) &&
		p[1] == ':' &&
		(p[2] == '\\' || p[2] == '/')
}

func cleanWindowsDriveAbs(p string) string {
	return p[:2] + path.Clean(strings.ReplaceAll(p[2:], "\\", "/"))
}

// convWorkspaceHeader returns the cleaned absolute path from a single
// X-Nectere-Workspace header, or "" when it is absent, repeated, or malformed.
// Accepts raw POSIX absolute paths, raw Windows drive absolute paths
// (C:\... / C:/...), and local ASCII percent-encoded file:// URIs.
func convWorkspaceHeader(r *http.Request) string {
	vals := r.Header.Values(HeaderConvWorkspace)
	if len(vals) != 1 {
		return ""
	}
	p := strings.TrimSpace(vals[0])
	if p == "" || len(p) > 4096 || strings.ContainsAny(p, "\r\n\x00") {
		return ""
	}
	if len(p) >= 7 && strings.EqualFold(p[:7], "file://") {
		u, err := url.Parse(p)
		if err != nil || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return ""
		}
		if u.Host != "" && !strings.EqualFold(u.Host, "localhost") {
			return ""
		}
		decoded := u.Path
		if decoded == "" || len(decoded) > 4096 || strings.ContainsAny(decoded, "\r\n\x00") {
			return ""
		}
		if len(decoded) >= 4 && decoded[0] == '/' && isWindowsDriveAbs(decoded[1:]) {
			return cleanWindowsDriveAbs(decoded[1:])
		}
		if !strings.HasPrefix(decoded, "/") {
			return ""
		}
		return path.Clean(decoded)
	}
	if isWindowsDriveAbs(p) {
		return cleanWindowsDriveAbs(p)
	}
	if !filepath.IsAbs(p) {
		return ""
	}
	return filepath.Clean(p)
}

// isSidecarHeaderAuth reports whether r was authenticated directly via the
// X-Sidecar-Token header (and not a member-scoped exec bearer token, query
// token, or Authorization Bearer fallback).
func (s *Server) isSidecarHeaderAuth(r *http.Request) bool {
	if s == nil || r == nil {
		return false
	}
	if _, isExec := execContextFromRequest(r); isExec {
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
	return got != "" && s.isTokenValid(got)
}

type mcpConvCtxKey struct{}

type verifiedMCPConv struct {
	ConvID    string
	Workspace string
}

func mcpConvFromRequest(r *http.Request) (verifiedMCPConv, bool) {
	if r == nil {
		return verifiedMCPConv{}, false
	}
	v, ok := r.Context().Value(mcpConvCtxKey{}).(verifiedMCPConv)
	return v, ok
}

func (s *Server) verifyMCPConvHeaderSig(convID, sig string) bool {
	if s == nil || convID == "" || sig == "" {
		return false
	}
	checkKey := func(key string) bool {
		key = strings.TrimSpace(key)
		if key == "" {
			return false
		}
		want := activeconv.SignCaller(key, convID, 0, "mcp_conv_header")
		return want != "" && subtle.ConstantTimeCompare([]byte(sig), []byte(want)) == 1
	}
	if checkKey(s.cfg.HMACKey) || checkKey(s.cfg.Token) {
		return true
	}
	if s.cfg.PreviousToken != "" && !s.cfg.PreviousTokenExpiresAt.IsZero() && time.Now().Before(s.cfg.PreviousTokenExpiresAt) {
		return checkKey(s.cfg.PreviousToken)
	}
	return false
}

type mcpMemberCtxKey struct{}

type verifiedMCPMember struct {
	SwarmID    string
	MemberName string
}

func mcpMemberFromRequest(r *http.Request) (verifiedMCPMember, bool) {
	if r == nil {
		return verifiedMCPMember{}, false
	}
	v, ok := r.Context().Value(mcpMemberCtxKey{}).(verifiedMCPMember)
	return v, ok
}

func (s *Server) verifyMCPMemberHeaderSig(swarmID, memberName, sig string) bool {
	if s == nil || swarmID == "" || memberName == "" || sig == "" {
		return false
	}
	checkKey := func(key string) bool {
		key = strings.TrimSpace(key)
		if key == "" {
			return false
		}
		want := activeconv.SignCaller(key, swarmID+":"+memberName, 0, "mcp_member_header")
		return want != "" && subtle.ConstantTimeCompare([]byte(sig), []byte(want)) == 1
	}
	// SECURITY: only the daemon HMAC key may sign a member header.
	//
	// The sidecar token used to be accepted as an equivalent signing key. The
	// sidecar token is a bearer credential handed to EVERY worker, so that
	// made "sign a request as any member of the swarm" available to any
	// process that could read runtime.json -- including every worker.
	//
	// The sidecar token remains valid for SIDECAR auth (X-Sidecar-Token) and
	// for the conv header; it must never be a MEMBER-HEADER signing key.
	if checkKey(s.cfg.HMACKey) {
		return true
	}
	if s.cfg.PreviousToken != "" && !s.cfg.PreviousTokenExpiresAt.IsZero() && time.Now().Before(s.cfg.PreviousTokenExpiresAt) {
		return checkKey(s.cfg.PreviousToken)
	}
	return false
}

func (s *Server) bindMemberHeaderToMCPArgs(r *http.Request, toolName string, rawArgs map[string]any) (map[string]any, string) {
	vm, ok := mcpMemberFromRequest(r)
	if !ok {
		return rawArgs, ""
	}
	if s == nil || s.cfg.Swarms == nil {
		return nil, "member header binding failed: swarm manager unavailable"
	}
	snap, exists := s.cfg.Swarms.GetSwarmReadOnly(vm.SwarmID)
	if !exists || snap == nil {
		return nil, fmt.Sprintf("member header binding failed: unknown swarm %q", vm.SwarmID)
	}
	mem := snap.Members[vm.MemberName]
	if mem == nil || mem.State == swarm.MemberStateKilled || strings.TrimSpace(mem.ConversationID) == "" {
		return nil, fmt.Sprintf("member header binding failed: unknown or inactive member %q", vm.MemberName)
	}
	args := make(map[string]any, len(rawArgs)+4)
	for k, v := range rawArgs {
		args[k] = v
	}
	if existingConv, ok := args[activeconv.CallerConvField].(string); ok && strings.TrimSpace(existingConv) != "" && strings.TrimSpace(existingConv) != strings.TrimSpace(mem.ConversationID) {
		return nil, "member header binding failed: caller identity mismatch"
	}
	// SECURITY: the daemon HMAC key is the ONLY valid caller-signing key.
	//
	// The sidecar token is a bearer credential handed to EVERY worker, so
	// using it here (or accepting it as a member-header key) made "sign a
	// request as any member of the swarm" available to any process that
	// could read runtime.json. Fail closed when no HMAC key is configured.
	signKey := strings.TrimSpace(s.cfg.HMACKey)
	if signKey == "" {
		return nil, "member header binding failed: daemon signing key unavailable"
	}
	normTool := mcp.NormalizeToolName(toolName)
	args[activeconv.CallerConvField] = mem.ConversationID
	args[activeconv.CallerStepField] = 0
	args[activeconv.CallerSigField] = activeconv.SignCaller(signKey, mem.ConversationID, 0, normTool)
	if explicitSwarm, _ := args["swarm_id"].(string); strings.TrimSpace(explicitSwarm) == "" && normTool != "nex_workspace" && normTool != "nex_federation_peers" && normTool != "nex_swarm_init" && normTool != "nex_swarm_join" {
		args["swarm_id"] = vm.SwarmID
	}
	return args, ""
}

func (s *Server) bindConvHeaderToMCPArgs(r *http.Request, toolName string, rawArgs map[string]any) (map[string]any, string) {
	vc, ok := mcpConvFromRequest(r)
	if !ok {
		return rawArgs, ""
	}
	args := make(map[string]any, len(rawArgs)+4)
	for k, v := range rawArgs {
		args[k] = v
	}
	if rawExisting, exists := args[activeconv.CallerConvField]; exists && rawExisting != nil {
		existingConv, ok := rawExisting.(string)
		if !ok || (strings.TrimSpace(existingConv) != "" && strings.TrimSpace(existingConv) != vc.ConvID) {
			return nil, "conv header binding failed: caller identity mismatch"
		}
	}
	for k := range args {
		if strings.HasPrefix(k, "_caller_") {
			delete(args, k)
		}
	}
	// SECURITY: sign with the daemon HMAC key only. The sidecar token is a
	// bearer credential held by every worker, so falling back to it would let
	// any worker forge a caller stamp for any other member. Fail closed.
	signKey := strings.TrimSpace(s.cfg.HMACKey)
	if signKey == "" {
		return nil, "conv header binding failed: daemon signing key unavailable"
	}
	normTool := mcp.NormalizeToolName(toolName)
	args[activeconv.CallerConvField] = vc.ConvID
	args[activeconv.CallerStepField] = 0
	args[activeconv.CallerSigField] = activeconv.SignCaller(signKey, vc.ConvID, 0, normTool)
	if vc.Workspace != "" && (normTool == "nex_swarm_init" || normTool == "nex_workspace") {
		if !mcp.HasWorkspaceURIs(args) {
			if uri := mcp.PathToFileURI(vc.Workspace); uri != "" {
				args["workspace_uris"] = []string{uri}
			}
		}
	}
	return args, ""
}

func mcpSessionOwnerKey(r *http.Request) string {
	if ec, ok := execContextFromRequest(r); ok {
		return fmt.Sprintf("exec:%s:%s:%s", ec.Claims.SwarmID, ec.Claims.MemberName, ec.Claims.PublicID)
	}
	if vm, ok := mcpMemberFromRequest(r); ok {
		return fmt.Sprintf("member:%s:%s", vm.SwarmID, vm.MemberName)
	}
	if vc, ok := mcpConvFromRequest(r); ok {
		return "conv:" + vc.ConvID
	}
	return "sidecar"
}

func (s *Server) handleMCPHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set(mcpProtocolHeader, mcpProtocolVersion)
	switch r.Method {
	case http.MethodPost:
		s.handleMCPHTTPPost(w, r)
	case http.MethodGet:
		s.handleMCPHTTPGet(w, r)
	case http.MethodDelete:
		s.handleMCPHTTPDelete(w, r)
	default:
		w.Header().Set("Allow", "GET, POST, DELETE, OPTIONS")
		writeErr(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) validateMCPSessionHeader(r *http.Request) (string, *mcpSession, int, string) {
	sid := strings.TrimSpace(r.Header.Get(mcpSessionHeader))
	if sid == "" {
		return "", nil, 0, ""
	}
	sess, err := s.mcpSessions().lookup(sid, mcpSessionOwnerKey(r))
	if err != nil {
		if errors.Is(err, ErrMCPSessionOwner) {
			return sid, nil, http.StatusForbidden, err.Error()
		}
		return sid, nil, http.StatusNotFound, err.Error()
	}
	return sid, sess, 0, ""
}

func (s *Server) handleMCPHTTPDelete(w http.ResponseWriter, r *http.Request) {
	sid := strings.TrimSpace(r.Header.Get(mcpSessionHeader))
	if sid == "" {
		writeErr(w, http.StatusBadRequest, mcpSessionHeader+" header is required")
		return
	}
	err := s.mcpSessions().remove(sid, mcpSessionOwnerKey(r))
	if err != nil {
		if errors.Is(err, ErrMCPSessionOwner) {
			writeErr(w, http.StatusForbidden, err.Error())
			return
		}
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"closed": true, "session_id": sid})
}

func acceptHeaderAllows(accept string, target string) bool {
	trimmed := strings.TrimSpace(accept)
	if trimmed == "" {
		return true
	}
	targetType, _, _ := strings.Cut(strings.ToLower(target), "/")
	for _, rawPart := range strings.Split(trimmed, ",") {
		media, _, _ := strings.Cut(strings.TrimSpace(rawPart), ";")
		media = strings.ToLower(strings.TrimSpace(media))
		if media == "*/*" || media == target || media == targetType+"/*" {
			return true
		}
	}
	return false
}

func (s *Server) isEventsClosed() bool {
	return s != nil && s.events.isClosed()
}

func (s *Server) handleMCPHTTPGet(w http.ResponseWriter, r *http.Request) {
	if !acceptHeaderAllows(r.Header.Get("Accept"), "text/event-stream") {
		writeErr(w, http.StatusNotAcceptable, "Accept header must permit text/event-stream")
		return
	}
	sid, sess, status, msg := s.validateMCPSessionHeader(r)
	if status != 0 {
		writeErr(w, status, msg)
		return
	}
	rc := http.NewResponseController(w)
	if sid != "" {
		w.Header().Set(mcpSessionHeader, sid)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, ": connected\n\n"); err != nil {
		return
	}
	if err := rc.Flush(); err != nil {
		return
	}
	if s.isEventsClosed() {
		return
	}

	var sessClosed <-chan struct{}
	var toolsChanged <-chan struct{}
	if sess != nil {
		sessClosed = sess.closed
		toolsChanged = sess.toolsChanged
	}
	eventsDone := s.events.doneCh()
	pingEvery := mcpDefaultKeepalive
	if s.events != nil {
		if cfg := s.events.config(); cfg.ping > 0 {
			pingEvery = cfg.ping
		}
	}
	keepalive := time.NewTicker(pingEvery)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-sessClosed:
			return
		case <-eventsDone:
			return
		case <-toolsChanged:
			if s.isEventsClosed() {
				return
			}
			if _, err := io.WriteString(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		case <-keepalive.C:
			if s.isEventsClosed() {
				return
			}
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

func writeMCPRPCError(w http.ResponseWriter, httpStatus int, id json.RawMessage, code int, msg string) {
	writeJSON(w, httpStatus, mcpRPCResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &mcpRPCError{Code: code, Message: msg},
	})
}

func isMCPNotificationID(rawID json.RawMessage) bool {
	trimmed := bytes.TrimSpace(rawID)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

func (s *Server) handleMCPHTTPPost(w http.ResponseWriter, r *http.Request) {
	sid, _, status, msg := s.validateMCPSessionHeader(r)
	if status != 0 {
		writeErr(w, status, msg)
		return
	}
	if r.Body == nil {
		writeMCPRPCError(w, http.StatusBadRequest, nil, -32700, "parse error: empty request body")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxMCPHTTPBodyBytes+1))
	if err != nil {
		writeMCPRPCError(w, http.StatusBadRequest, nil, -32700, "parse error: "+err.Error())
		return
	}
	if len(raw) > maxMCPHTTPBodyBytes {
		writeMCPRPCError(w, http.StatusRequestEntityTooLarge, nil, -32600, "request exceeds 16 MiB limit")
		return
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		writeMCPRPCError(w, http.StatusBadRequest, nil, -32700, "parse error: empty request body")
		return
	}

	var rawItems []json.RawMessage
	isBatch := false
	switch trimmed[0] {
	case '{':
		rawItems = []json.RawMessage{trimmed}
	case '[':
		isBatch = true
		if err := json.Unmarshal(trimmed, &rawItems); err != nil {
			writeMCPRPCError(w, http.StatusBadRequest, nil, -32700, "parse error: "+err.Error())
			return
		}
		if len(rawItems) == 0 {
			writeMCPRPCError(w, http.StatusBadRequest, nil, -32600, "invalid request: empty JSON-RPC batch")
			return
		}
		if len(rawItems) > maxMCPBatchRequests {
			writeMCPRPCError(w, http.StatusBadRequest, nil, -32600, fmt.Sprintf("invalid request: batch exceeds %d items", maxMCPBatchRequests))
			return
		}
	default:
		writeMCPRPCError(w, http.StatusBadRequest, nil, -32700, "parse error: expected JSON-RPC object or array")
		return
	}

	reqs := make([]mcpRPCRequest, len(rawItems))
	parseErrs := make([]*mcpRPCResponse, len(rawItems))
	hasInitialize := false
	for i, item := range rawItems {
		var req mcpRPCRequest
		if err := json.Unmarshal(item, &req); err != nil {
			parseErrs[i] = &mcpRPCResponse{JSONRPC: "2.0", Error: &mcpRPCError{Code: -32700, Message: "parse error: " + err.Error()}}
			continue
		}
		if req.JSONRPC != "" && req.JSONRPC != "2.0" {
			if !isMCPNotificationID(req.ID) {
				parseErrs[i] = &mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &mcpRPCError{Code: -32600, Message: "invalid jsonrpc version"}}
			}
			continue
		}
		if strings.TrimSpace(req.Method) == "" {
			if !isMCPNotificationID(req.ID) {
				parseErrs[i] = &mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &mcpRPCError{Code: -32600, Message: "invalid request: method is required"}}
			}
			continue
		}
		if req.Method == "initialize" && !isMCPNotificationID(req.ID) {
			hasInitialize = true
		}
		reqs[i] = req
	}

	if sid == "" && hasInitialize {
		if sess, cerr := s.mcpSessions().create(mcpSessionOwnerKey(r)); cerr == nil && sess != nil {
			sid = sess.id
		}
	}
	if sid != "" {
		w.Header().Set(mcpSessionHeader, sid)
	}

	resps := make([]*mcpRPCResponse, len(rawItems))
	forbidFlags := make([]bool, len(rawItems))
	var execWG sync.WaitGroup
	curBatchWG := &sync.WaitGroup{}
	sem := make(chan struct{}, defaultMCPBatchConc)

	for i := range rawItems {
		if parseErrs[i] != nil {
			resps[i] = parseErrs[i]
			continue
		}
		req := reqs[i]
		if req.Method == "" || isMCPNotificationID(req.ID) {
			// JSON-RPC notifications / responses produce no reply.
			continue
		}
		if req.Method != "tools/call" {
			resp := s.dispatchMCPHTTPMethod(r, req)
			resps[i] = &resp
			continue
		}
		// Preserve causal ordering when nex_wait is pipelined behind earlier tools/call items.
		if isMCPWaitCall(req.Params) {
			prevWG := curBatchWG
			curBatchWG = &sync.WaitGroup{}
			sem <- struct{}{}
			execWG.Add(1)
			go func(idx int, rr mcpRPCRequest, waitPrev *sync.WaitGroup) {
				defer execWG.Done()
				defer func() { <-sem }()
				waitPrev.Wait()
				resp, isForbid := s.dispatchMCPHTTPMethodWithStatus(r, rr)
				resps[idx] = &resp
				forbidFlags[idx] = isForbid
			}(i, req, prevWG)
			continue
		}
		sem <- struct{}{}
		curBatchWG.Add(1)
		execWG.Add(1)
		batchWG := curBatchWG
		go func(idx int, rr mcpRPCRequest, bwg *sync.WaitGroup) {
			defer execWG.Done()
			defer bwg.Done()
			defer func() { <-sem }()
			resp, isForbid := s.dispatchMCPHTTPMethodWithStatus(r, rr)
			resps[idx] = &resp
			forbidFlags[idx] = isForbid
		}(i, req, batchWG)
	}
	execWG.Wait()

	if !isBatch {
		if forbidFlags[0] && resps[0] != nil {
			writeJSON(w, http.StatusForbidden, resps[0])
			return
		}
		if resps[0] == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		s.writeMCPPostResponse(w, r, resps[0])
		return
	}

	out := make([]mcpRPCResponse, 0, len(resps))
	for _, resp := range resps {
		if resp != nil {
			out = append(out, *resp)
		}
	}
	if len(out) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	s.writeMCPPostResponse(w, r, out)
}

func (s *Server) writeMCPPostResponse(w http.ResponseWriter, r *http.Request, payload any) {
	accept := r.Header.Get("Accept")
	if strings.TrimSpace(accept) != "" && !acceptHeaderAllows(accept, "application/json") && acceptHeaderAllows(accept, "text/event-stream") {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		b, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "event: message\ndata: %s\n\n", b)
		_ = http.NewResponseController(w).Flush()
		return
	}
	writeJSON(w, http.StatusOK, payload)
}

func isMCPWaitCall(rawParams json.RawMessage) bool {
	if len(rawParams) == 0 {
		return false
	}
	var p struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(rawParams, &p) != nil {
		return false
	}
	return mcp.NormalizeToolName(p.Name) == "nex_wait"
}

func (s *Server) dispatchMCPHTTPMethod(r *http.Request, req mcpRPCRequest) mcpRPCResponse {
	resp, _ := s.dispatchMCPHTTPMethodWithStatus(r, req)
	return resp
}

func comlinkDualLaneFromEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(comlinkbridge.EnvComlinkDualLane))) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func (s *Server) comlinkConfigured() bool {
	if s != nil && s.cfg.ComlinkStatus != nil {
		return s.cfg.ComlinkStatus().Configured
	}
	_, ok := comlinkbridge.ConfigFromEnv()
	return ok
}

// NotifyMCPToolsListChanged signals all active Streamable HTTP MCP sessions
// to emit a JSON-RPC notifications/tools/list_changed SSE event.
func (s *Server) NotifyMCPToolsListChanged() {
	st := s.mcpSessions()
	if st == nil {
		return
	}
	st.mu.Lock()
	sessions := make([]*mcpSession, 0, len(st.sessions))
	for _, sess := range st.sessions {
		sessions = append(sessions, sess)
	}
	st.mu.Unlock()
	for _, sess := range sessions {
		sess.notifyToolsChanged()
	}
}

func resolveMCPHTTPProfile(r *http.Request) string {
	if r != nil {
		if hdr := strings.TrimSpace(r.Header.Get(mcpProfileHeader)); hdr != "" {
			return mcp.NormalizeMCPProfile(hdr)
		}
		if q := strings.TrimSpace(r.URL.Query().Get("profile")); q != "" {
			return mcp.NormalizeMCPProfile(q)
		}
	}
	return mcp.MCPProfileFromEnv()
}

func (s *Server) dispatchMCPHTTPMethodWithStatus(r *http.Request, req mcpRPCRequest) (mcpRPCResponse, bool) {
	ec, _ := execContextFromRequest(r)
	taskOnly := ec.Claims.Role == swarm.FariTaskRole
	if taskOnly {
		switch req.Method {
		case "initialize", "ping", "tools/list", "tools/call":
		default:
			return mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &mcpRPCError{Code: -32003, Message: "remote task permits only nex_fari"}}, true
		}
	}
	switch req.Method {
	case "initialize":
		caps := map[string]any{
			"tools": map[string]any{"listChanged": true},
			"resources": map[string]any{
				"subscribe":   false,
				"listChanged": false,
			},
			"extensions": map[string]any{
				"io.modelcontextprotocol/ui": map[string]any{
					"mimeTypes": []string{mcp.MCPAppMimeType},
				},
			},
		}
		if taskOnly {
			caps = map[string]any{"tools": caps["tools"]}
		} else if cfg, ok := comlinkbridge.ConfigFromEnv(); ok {
			caps["experimental"] = map[string]any{
				"comlink.fyi/bridge": map[string]any{
					"configured": true,
					"max_calls":  cfg.MaxCalls,
					"dual_lane":  comlinkDualLaneFromEnv(),
				},
			}
		}
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": mcpProtocolVersion,
				"capabilities":    caps,
				"serverInfo": map[string]any{
					"name":    "nectere",
					"version": activeconv.BinaryVersion,
				},
			},
		}, false

	case "ping":
		return mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}, false

	case "tools/list":
		tools := mcp.AppToolDefinitions()
		if taskOnly {
			tools = nil
			for _, def := range mcp.ToolDefinitions() {
				if def.Name == "nex_fari" {
					tools = append(tools, def)
					break
				}
			}
		} else {
			tools = mcp.FilterToolsForProfile(tools, resolveMCPHTTPProfile(r))
			if !s.comlinkConfigured() {
				tools = mcp.ToolDefinitionsWithoutMeshUI(tools)
			}
		}
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": tools},
		}, false

	case "prompts/list":
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"prompts": []any{}},
		}, false

	case "resources/list":
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"resources": mcp.MCPAppResourceDefinitionsForMesh(s.comlinkConfigured())},
		}, false

	case "resources/read":
		var params struct {
			URI string `json:"uri"`
		}
		if len(req.Params) > 0 {
			if err := json.Unmarshal(req.Params, &params); err != nil {
				return mcpRPCResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &mcpRPCError{Code: -32602, Message: "invalid resources/read params: " + err.Error()},
				}, false
			}
		}
		if strings.TrimSpace(params.URI) == "" {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32602, Message: "invalid resources/read params: uri is required"},
			}, false
		}
		content, err := mcp.ReadMCPAppResource(params.URI)
		if err != nil {
			code := -32603
			if errors.Is(err, mcp.ErrResourceNotFound) {
				code = -32002
			}
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: code, Message: err.Error()},
			}, false
		}
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"contents": []mcp.ResourceContent{content}},
		}, false

	case "tools/call":
		trimmed := bytes.TrimSpace(req.Params)
		if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32602, Message: "invalid tools/call params: expected JSON object"},
			}, false
		}
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(trimmed, &params); err != nil {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32602, Message: "invalid tools/call params: " + err.Error()},
			}, false
		}
		if strings.TrimSpace(params.Name) == "" {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32602, Message: "invalid tools/call params: name is required"},
			}, false
		}
		if s.cfg.MCP == nil {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32603, Message: "MCP executor unavailable"},
			}, false
		}
		if taskOnly && mcp.NormalizeToolName(params.Name) != "nex_fari" {
			return mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &mcpRPCError{Code: -32003, Message: "remote task permits only nex_fari"}}, true
		}
		if params.Name == mcp.DashboardLinkTool {
			return mcpRPCResponse{JSONRPC: "2.0", ID: req.ID, Result: s.dashboardLink(r, params.Arguments)}, false
		}
		boundArgs, bindErr := bindExecTokenToMCPArgs(r, params.Arguments)
		if bindErr == "" {
			boundArgs, bindErr = s.bindMemberHeaderToMCPArgs(r, params.Name, boundArgs)
		}
		if bindErr == "" {
			boundArgs, bindErr = s.bindConvHeaderToMCPArgs(r, params.Name, boundArgs)
		}
		if bindErr != "" {
			return mcpRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &mcpRPCError{Code: -32003, Message: bindErr},
			}, true
		}

		execCtx := r.Context()
		if s.isSidecarHeaderAuth(r) {
			execCtx = mcp.WithSidecarTokenAuth(execCtx)
			execCtx = mcp.WithBridgeSession(execCtx, r.Header.Get(mcp.HeaderBridgeSession))
		}
		res := s.executeMCPToolCall(execCtx, params.Name, boundArgs)
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  res,
		}, false

	default:
		return mcpRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &mcpRPCError{Code: -32601, Message: "method not found: " + req.Method},
		}, false
	}
}

func (s *Server) executeMCPToolCall(ctx context.Context, name string, boundArgs map[string]any) mcp.CallResult {
	start := time.Now()
	res := s.cfg.MCP.Execute(ctx, name, boundArgs)
	dur := time.Since(start)
	if res.IsError {
		errMsg, kind := firstMCPText(res), "mcp_error"
		if isHMACRejectionText(errMsg) {
			kind = "hmac_rejected"
		} else if isDiskErrorText(errMsg) {
			kind = "disk_error"
		}
		log.Printf("[nectere/error] %s tool=%s duration_ms=%d error=%q", kind, name, dur.Milliseconds(), errMsg)
	}
	if dur > slowRPCLatencyThreshold {
		log.Printf("[nectere/rpc] slow_mcp tool=%s is_error=%v duration_ms=%d", name, res.IsError, dur.Milliseconds())
	}
	if !res.IsError {
		s.onMCPToolSuccess(name, boundArgs, res)
	}
	_ = cmp.Or(name, "")
	return res
}

package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

const (
	// MaxMCPRequestBodyBytes caps single and batch JSON-RPC POST bodies at 16 MiB.
	MaxMCPRequestBodyBytes = 16 << 20

	mcpProtocolVersion20250326 = "2025-03-26"
	mcpProtocolVersion20250618 = "2025-06-18"
	defaultSSEKeepalive        = 20 * time.Second
	defaultMCPSessionTTL       = 24 * time.Hour

	headerMCPProtocolVersion = "MCP-Protocol-Version"
	headerMCPSessionID       = "Mcp-Session-Id"
	headerMCPProfile         = "X-Nectere-MCP-Profile"
)

// MCPHandlerConfig configures Streamable HTTP /mcp and /peers/{peer}/mcp handling.
type MCPHandlerConfig struct {
	OAuth             *OAuthHandler
	Policy            *PolicyStore
	Upstream          Upstream
	AllowedOrigins    []string
	TrustedProxyCIDRs []string
	KeepaliveInterval time.Duration
	SessionTTL        time.Duration
	ToolProfile       string
	Logger            *AuditLogger
	Now               func() time.Time
}

type mcpSession struct {
	ID              string
	UserID          string
	ClientID        string
	Resource        string
	Peer            string
	ProtocolVersion string
	CreatedAt       time.Time
	LastSeenAt      time.Time
	ExpiresAt       time.Time

	streamMu sync.Mutex
	cancels  map[uint64]context.CancelFunc
	toolsChs map[uint64]chan struct{}
	nextSub  uint64
}

func (s *mcpSession) attachStream(cancel context.CancelFunc) (uint64, <-chan struct{}) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if s.cancels == nil {
		s.cancels = make(map[uint64]context.CancelFunc)
	}
	if s.toolsChs == nil {
		s.toolsChs = make(map[uint64]chan struct{})
	}
	s.nextSub++
	id := s.nextSub
	ch := make(chan struct{}, 1)
	s.cancels[id] = cancel
	s.toolsChs[id] = ch
	return id, ch
}

func (s *mcpSession) detachStream(id uint64) {
	s.streamMu.Lock()
	delete(s.cancels, id)
	delete(s.toolsChs, id)
	s.streamMu.Unlock()
}

func (s *mcpSession) notifyToolsChanged() {
	s.streamMu.Lock()
	for _, ch := range s.toolsChs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.streamMu.Unlock()
}

func (s *mcpSession) closeStreams() {
	s.streamMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(s.cancels))
	for id, fn := range s.cancels {
		cancels = append(cancels, fn)
		delete(s.cancels, id)
		delete(s.toolsChs, id)
	}
	s.streamMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

type jsonRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func (r jsonRPCRequest) hasID() bool {
	trimmed := bytes.TrimSpace(r.ID)
	return len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null"))
}

type jsonRPCErrorObj struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type jsonRPCResponse struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      json.RawMessage  `json:"id"`
	Result  any              `json:"result,omitempty"`
	Error   *jsonRPCErrorObj `json:"error,omitempty"`
}

// MCPHandler implements Streamable HTTP /mcp and /peers/{peer}/mcp endpoints
// including CORS origin allowlisting, protocol version negotiation, session
// audience binding, scope authorization, SEP-1865 resources, and SSE wakes.
type MCPHandler struct {
	oauth             *OAuthHandler
	policy            *PolicyStore
	upstream          Upstream
	allowedOrigins    []string
	trustedProxyCIDRs []string
	keepalive         time.Duration
	sessionTTL        time.Duration
	logger            *AuditLogger
	now               func() time.Time

	sessMu   sync.RWMutex
	sessions map[string]*mcpSession

	profileMu   sync.RWMutex
	toolProfile string

	eventSeq atomic.Uint64
}

// NewMCPHandler creates a validated Streamable HTTP MCPHandler.
func NewMCPHandler(cfg MCPHandlerConfig) (*MCPHandler, error) {
	if cfg.OAuth == nil {
		return nil, fmt.Errorf("oauth handler is required")
	}
	policy := cfg.Policy
	if policy == nil {
		policy = cfg.OAuth.Policy()
	}
	if policy == nil {
		return nil, fmt.Errorf("policy store is required")
	}
	keepalive := cfg.KeepaliveInterval
	if keepalive <= 0 {
		keepalive = defaultSSEKeepalive
	}
	sessionTTL := cfg.SessionTTL
	if sessionTTL <= 0 {
		sessionTTL = defaultMCPSessionTTL
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = NewAuditLogger(nil)
	}
	return &MCPHandler{
		oauth:             cfg.OAuth,
		policy:            policy,
		upstream:          cfg.Upstream,
		allowedOrigins:    append([]string(nil), cfg.AllowedOrigins...),
		trustedProxyCIDRs: append([]string(nil), cfg.TrustedProxyCIDRs...),
		keepalive:         keepalive,
		sessionTTL:        sessionTTL,
		toolProfile:       strings.TrimSpace(cfg.ToolProfile),
		logger:            logger,
		now:               nowFn,
		sessions:          make(map[string]*mcpSession),
	}, nil
}

type mcpReqProfileCtxKey struct{}

func withMCPRequestProfile(ctx context.Context, profile string) context.Context {
	if strings.TrimSpace(profile) == "" {
		return ctx
	}
	return context.WithValue(ctx, mcpReqProfileCtxKey{}, strings.TrimSpace(profile))
}

func mcpRequestProfileFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(mcpReqProfileCtxKey{}).(string)
	return v
}

func (h *MCPHandler) effectiveToolProfile(reqProfile string) string {
	if p := strings.TrimSpace(reqProfile); p != "" {
		return mcp.NormalizeMCPProfile(p)
	}
	h.profileMu.RLock()
	p := h.toolProfile
	h.profileMu.RUnlock()
	if strings.TrimSpace(p) != "" {
		return mcp.NormalizeMCPProfile(p)
	}
	return mcp.MCPProfileFromEnv()
}

// NotifyToolsListChanged emits notifications/tools/list_changed to all active SSE streams.
func (h *MCPHandler) NotifyToolsListChanged() {
	if h == nil {
		return
	}
	h.sessMu.RLock()
	sessions := make([]*mcpSession, 0, len(h.sessions))
	for _, s := range h.sessions {
		sessions = append(sessions, s)
	}
	h.sessMu.RUnlock()
	for _, s := range sessions {
		s.notifyToolsChanged()
	}
}

// SetToolProfile updates the relay MCPHandler's role-scoped tool profile and
// broadcasts notifications/tools/list_changed to active SSE sessions on change.
func (h *MCPHandler) SetToolProfile(profile string) bool {
	next := mcp.NormalizeMCPProfile(profile)
	h.profileMu.Lock()
	prev := h.toolProfile
	if strings.TrimSpace(prev) == "" {
		prev = mcp.MCPProfileFromEnv()
	} else {
		prev = mcp.NormalizeMCPProfile(prev)
	}
	h.toolProfile = next
	h.profileMu.Unlock()
	if prev != next {
		h.NotifyToolsListChanged()
		return true
	}
	return false
}

// RegisterRoutes mounts /mcp and /peers/{peer}/mcp on mux.
func (h *MCPHandler) RegisterRoutes(mux *http.ServeMux) {
	if mux == nil {
		return
	}
	mux.HandleFunc("/mcp", h.ServeHTTP)
	mux.HandleFunc("/peers/", h.handlePeersRoute)
}

func (h *MCPHandler) handlePeersRoute(w http.ResponseWriter, r *http.Request) {
	peer, ok := parsePeerMCPPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	h.serveEndpoint(w, r, peer)
}

// ServeHTTP dispatches /mcp and /peers/{peer}/mcp requests.
func (h *MCPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/mcp" {
		h.serveEndpoint(w, r, "")
		return
	}
	if peer, ok := parsePeerMCPPath(r.URL.Path); ok {
		h.serveEndpoint(w, r, peer)
		return
	}
	http.NotFound(w, r)
}

func parsePeerMCPPath(path string) (string, bool) {
	if !strings.HasPrefix(path, "/peers/") || !strings.HasSuffix(path, "/mcp") {
		return "", false
	}
	trimmed := strings.TrimPrefix(path, "/peers/")
	trimmed = strings.TrimSuffix(trimmed, "/mcp")
	if trimmed == "" || strings.Contains(trimmed, "/") {
		return "", false
	}
	return trimmed, true
}

func (h *MCPHandler) serveEndpoint(w http.ResponseWriter, r *http.Request, peer string) {
	cfg := h.policy.Config()
	proxies := mergeTrustedProxies(cfg.TrustedProxies, h.trustedProxyCIDRs)
	clientIP := extractClientIP(r, proxies)
	origin := strings.TrimSpace(r.Header.Get("Origin"))

	if origin != "" {
		if !h.isOriginAllowed(cfg, origin) {
			h.logger.Log(AuditEvent{
				Event:    "origin_denied",
				Status:   "denied",
				Method:   r.Method,
				Path:     r.URL.Path,
				HTTPCode: http.StatusForbidden,
				Peer:     peer,
				ClientIP: clientIP,
				Origin:   origin,
			})
			writeMCPErrorJSON(w, http.StatusForbidden, "origin_denied", "Origin header is not on the allowlist")
			return
		}
		writeMCPCORSHeaders(w, origin)
	}

	if r.Method == http.MethodOptions {
		w.Header().Add("Vary", "Origin")
		w.WriteHeader(http.StatusNoContent)
		return
	}

	switch r.Method {
	case http.MethodPost, http.MethodGet, http.MethodDelete:
	default:
		w.Header().Set("Allow", "GET, POST, DELETE, OPTIONS")
		writeMCPErrorJSON(w, http.StatusMethodNotAllowed, "method_not_allowed", "only GET, POST, DELETE, and OPTIONS are supported")
		return
	}

	if peer != "" && !isValidPeerSlug(peer) {
		writeMCPErrorJSON(w, http.StatusBadRequest, "invalid_peer", "invalid peer identifier")
		return
	}

	reqProto, ok := negotiateHeaderProtocolVersion(r.Header.Get(headerMCPProtocolVersion))
	if !ok {
		writeMCPErrorJSON(w, http.StatusBadRequest, "invalid_protocol_version", "unsupported MCP-Protocol-Version header")
		return
	}

	canonicalResource, metadataURL := canonicalResourceAndMetadata(cfg.PublicURL, peer)
	auth, err := h.oauth.AuthenticateBearerForResource(r, canonicalResource, peer)
	if err != nil {
		code := http.StatusUnauthorized
		errCode := "invalid_token"
		var bErr *BearerAuthError
		if errors.As(err, &bErr) {
			code = bErr.StatusCode
			errCode = bErr.ErrorCode
		}
		h.logger.Log(AuditEvent{
			Event:     "bearer_auth_denied",
			Status:    "denied",
			Method:    r.Method,
			Path:      r.URL.Path,
			HTTPCode:  code,
			Peer:      peer,
			Resource:  canonicalResource,
			ClientIP:  clientIP,
			Origin:    origin,
			ErrorCode: errCode,
		})
		WriteBearerError(w, err)
		return
	}

	rawSessionID := strings.TrimSpace(r.Header.Get(headerMCPSessionID))
	var activeSess *mcpSession
	if rawSessionID != "" {
		sess, status, errCode, desc := h.validateSession(rawSessionID, auth.UserID, canonicalResource, peer)
		if status != 0 {
			h.logger.Log(AuditEvent{
				Event:     "mcp_session_denied",
				Status:    "denied",
				Method:    r.Method,
				Path:      r.URL.Path,
				HTTPCode:  status,
				UserID:    auth.UserID,
				ClientID:  auth.ClientID,
				SessionID: rawSessionID,
				Peer:      peer,
				Resource:  canonicalResource,
				ClientIP:  clientIP,
				ErrorCode: errCode,
			})
			writeMCPErrorJSON(w, status, errCode, desc)
			return
		}
		activeSess = sess
	}

	switch r.Method {
	case http.MethodDelete:
		h.handleDelete(w, r, auth, activeSess, rawSessionID, reqProto, canonicalResource, peer, clientIP)
	case http.MethodGet:
		h.handleGetSSE(w, r, auth, activeSess, reqProto, canonicalResource, metadataURL, peer, clientIP)
	case http.MethodPost:
		h.handlePost(w, r, auth, activeSess, reqProto, canonicalResource, metadataURL, peer, clientIP)
	}
}

func (h *MCPHandler) handleDelete(w http.ResponseWriter, r *http.Request, auth AuthContext, sess *mcpSession, rawSessionID, reqProto, canonicalResource, peer, clientIP string) {
	if rawSessionID == "" {
		writeMCPErrorJSON(w, http.StatusBadRequest, "missing_session_id", "Mcp-Session-Id header is required for DELETE")
		return
	}
	h.deleteSession(sess.ID)
	w.Header().Set(headerMCPProtocolVersion, firstNonEmpty(sess.ProtocolVersion, reqProto))
	h.logger.Log(AuditEvent{
		Event:     "mcp_session_delete",
		Status:    "ok",
		Method:    r.Method,
		Path:      r.URL.Path,
		HTTPCode:  http.StatusNoContent,
		UserID:    auth.UserID,
		ClientID:  auth.ClientID,
		SessionID: sess.ID,
		Peer:      peer,
		Resource:  canonicalResource,
		ClientIP:  clientIP,
	})
	w.WriteHeader(http.StatusNoContent)
}

func (h *MCPHandler) handleGetSSE(w http.ResponseWriter, r *http.Request, auth AuthContext, sess *mcpSession, reqProto, canonicalResource, metadataURL, peer, clientIP string) {
	if !acceptsEventStream(r.Header.Get("Accept")) {
		writeMCPErrorJSON(w, http.StatusNotAcceptable, "not_acceptable", "Accept header must permit text/event-stream")
		return
	}
	if !hasNormalizedScope(auth.Scopes, ScopeRead) {
		h.writeScopeForbidden(w, metadataURL, ScopeRead, "insufficient scope for SSE event stream", auth, peer, canonicalResource, clientIP, "")
		return
	}
	if h.upstream == nil {
		writeMCPErrorJSON(w, http.StatusServiceUnavailable, "upstream_unavailable", "no MCP upstream configured")
		return
	}

	sessionID, protoVer := resolveSessionContext(sess, auth, canonicalResource, reqProto)
	streamCtx, streamCancel := context.WithCancel(r.Context())
	defer streamCancel()

	var attachedID uint64
	var toolsChanged <-chan struct{}
	if sess != nil {
		attachedID, toolsChanged = sess.attachStream(streamCancel)
		defer sess.detachStream(attachedID)
	}

	callCtx := CallContext{
		UserID:              auth.UserID,
		SessionID:           sessionID,
		ConvID:              RelayConvID(auth.UserID, sessionID),
		Peer:                peer,
		ClientID:            auth.ClientID,
		Resource:            canonicalResource,
		Scopes:              auth.Scopes,
		AllowedPeers:        auth.Peers,
		EnforceAllowedPeers: true,
	}
	wakeCh, unsub, err := h.upstream.SubscribeWakes(streamCtx, callCtx)
	if err != nil {
		status := http.StatusServiceUnavailable
		errCode := "upstream_unavailable"
		if errors.Is(err, ErrPeerDenied) {
			status = http.StatusForbidden
			errCode = "peer_denied"
		}
		writeMCPErrorJSON(w, status, errCode, err.Error())
		return
	}
	defer unsub()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeMCPErrorJSON(w, http.StatusInternalServerError, "streaming_unsupported", "response writer does not support streaming")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set(headerMCPProtocolVersion, protoVer)
	if sess != nil {
		w.Header().Set(headerMCPSessionID, sess.ID)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, ": connected\n\n")
	flusher.Flush()

	h.logger.Log(AuditEvent{
		Event:     "sse_connect",
		Status:    "ok",
		Method:    r.Method,
		Path:      r.URL.Path,
		HTTPCode:  http.StatusOK,
		UserID:    auth.UserID,
		ClientID:  auth.ClientID,
		SessionID: sessionID,
		ConvID:    callCtx.ConvID,
		Peer:      peer,
		Resource:  canonicalResource,
		ClientIP:  clientIP,
		Protocol:  protoVer,
	})
	defer h.logger.Log(AuditEvent{
		Event:     "sse_disconnect",
		Status:    "ok",
		Method:    r.Method,
		Path:      r.URL.Path,
		UserID:    auth.UserID,
		ClientID:  auth.ClientID,
		SessionID: sessionID,
		ConvID:    callCtx.ConvID,
		Peer:      peer,
		Resource:  canonicalResource,
		ClientIP:  clientIP,
	})

	ticker := time.NewTicker(h.keepalive)
	defer ticker.Stop()

	for {
		select {
		case <-streamCtx.Done():
			return
		case <-toolsChanged:
			seq := h.eventSeq.Add(1)
			if _, err := fmt.Fprintf(w, "id: %d\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/tools/list_changed\"}\n\n", seq); err != nil {
				return
			}
			flusher.Flush()
		case <-ticker.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev, open := <-wakeCh:
			if !open {
				return
			}
			payload, err := encodeWakeNotificationJSON(ev)
			if err != nil {
				continue
			}
			seq := h.eventSeq.Add(1)
			if ev.Seq > 0 {
				seq = ev.Seq
			}
			if _, err := fmt.Fprintf(w, "id: %d\nevent: message\ndata: %s\n\n", seq, payload); err != nil {
				return
			}
			flusher.Flush()
			h.logger.Log(AuditEvent{
				Event:     "sse_wake",
				Status:    "ok",
				UserID:    auth.UserID,
				ClientID:  auth.ClientID,
				SessionID: sessionID,
				ConvID:    callCtx.ConvID,
				Peer:      firstNonEmpty(ev.Peer, peer),
				SwarmID:   ev.SwarmID,
				Resource:  canonicalResource,
				ClientIP:  clientIP,
			})
		}
	}
}

func (h *MCPHandler) handlePost(w http.ResponseWriter, r *http.Request, auth AuthContext, sess *mcpSession, reqProto, canonicalResource, metadataURL, peer, clientIP string) {
	body, status, errCode, desc := readMCPRequestBody(w, r)
	if status != 0 {
		writeMCPErrorJSON(w, status, errCode, desc)
		return
	}

	requests, isBatch, rpcErr := parseJSONRPCBody(body)
	if rpcErr != nil {
		w.Header().Set(headerMCPProtocolVersion, firstNonEmpty(sessionProto(sess), reqProto))
		writeJSONResponse(w, http.StatusBadRequest, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   rpcErr,
		})
		return
	}

	// Pre-flight scope checks across the single/batch payload before running
	// upstream side effects so scope denials fail closed with HTTP 403 + RFC 9728.
	if errResp := h.preflightAuthz(requests, auth); errResp != nil {
		h.writeScopeForbidden(w, metadataURL, errResp.RequiredScope, errResp.Error(), auth, peer, canonicalResource, clientIP, errResp.Tool)
		return
	}

	sessionID, protoVer := resolveSessionContext(sess, auth, canonicalResource, reqProto)
	responses := make([]jsonRPCResponse, 0, len(requests))

	// Execute requests strictly sequentially in arrival order so causal barriers
	// such as nex_wait always execute after preceding mutations in the batch.
	for _, req := range requests {
		if strings.TrimSpace(req.Method) == "" || req.JSONRPC != "2.0" {
			if req.hasID() {
				responses = append(responses, jsonRPCResponse{
					JSONRPC: "2.0",
					ID:      req.ID,
					Error:   &jsonRPCErrorObj{Code: -32600, Message: "invalid JSON-RPC 2.0 request"},
				})
			}
			continue
		}

		// Handle notification-only messages.
		if !req.hasID() {
			continue
		}

		reqProfile := strings.TrimSpace(r.Header.Get(headerMCPProfile))
		if reqProfile == "" {
			reqProfile = strings.TrimSpace(r.URL.Query().Get("profile"))
		}
		reqCtx := withMCPRequestProfile(r.Context(), reqProfile)
		result, rpcErrObj, httpErr := h.dispatchSingleRequest(reqCtx, req, &sess, &sessionID, &protoVer, auth, canonicalResource, metadataURL, peer, clientIP)
		if httpErr != nil {
			if httpErr.scopeErr != nil {
				h.writeScopeForbidden(w, metadataURL, httpErr.scopeErr.RequiredScope, httpErr.scopeErr.Error(), auth, peer, canonicalResource, clientIP, httpErr.scopeErr.Tool)
				return
			}
			writeMCPErrorJSON(w, httpErr.status, httpErr.code, httpErr.message)
			return
		}
		if rpcErrObj != nil {
			responses = append(responses, jsonRPCResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   rpcErrObj,
			})
			continue
		}
		responses = append(responses, jsonRPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  result,
		})
	}

	w.Header().Set(headerMCPProtocolVersion, protoVer)
	if sess != nil {
		w.Header().Set(headerMCPSessionID, sess.ID)
	}

	if len(responses) == 0 {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	if isBatch {
		writeJSONResponse(w, http.StatusOK, responses)
		return
	}
	writeJSONResponse(w, http.StatusOK, responses[0])
}

type httpRejectError struct {
	status   int
	code     string
	message  string
	scopeErr *ScopeError
}

func (h *MCPHandler) preflightAuthz(requests []jsonRPCRequest, auth AuthContext) *ScopeError {
	for _, req := range requests {
		if req.JSONRPC != "2.0" || strings.TrimSpace(req.Method) == "" {
			continue
		}
		switch req.Method {
		case "tools/list", "resources/list", "resources/read":
			if !hasNormalizedScope(auth.Scopes, ScopeRead) {
				return &ScopeError{
					Tool:          req.Method,
					RequiredScope: ScopeRead,
					Err:           ErrInsufficientScope,
				}
			}
		case "tools/call":
			var params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
				continue
			}
			if err := AuthorizeToolCall(auth.Scopes, params.Name, params.Arguments); err != nil {
				var se *ScopeError
				if errors.As(err, &se) && errors.Is(err, ErrInsufficientScope) {
					return se
				}
			}
		}
	}
	return nil
}

func (h *MCPHandler) localUpstream(peer string) bool {
	direct, ok := h.upstream.(*DirectHTTPUpstream)
	return ok && direct != nil && direct.isLoopback && peer == ""
}

func (h *MCPHandler) dispatchSingleRequest(
	ctx context.Context,
	req jsonRPCRequest,
	sessPtr **mcpSession,
	sessionIDPtr *string,
	protoVerPtr *string,
	auth AuthContext,
	canonicalResource, metadataURL, peer, clientIP string,
) (any, *jsonRPCErrorObj, *httpRejectError) {
	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if len(bytes.TrimSpace(req.Params)) > 0 {
			_ = json.Unmarshal(req.Params, &params)
		}
		negotiated := negotiateInitProtocolVersion(params.ProtocolVersion)
		newSess, err := h.createSession(auth, canonicalResource, peer, negotiated)
		if err != nil {
			return nil, &jsonRPCErrorObj{Code: -32603, Message: "failed to initialize session"}, nil
		}
		*sessPtr = newSess
		*sessionIDPtr = newSess.ID
		*protoVerPtr = negotiated
		h.logger.Log(AuditEvent{
			Event:     "mcp_initialize",
			Status:    "ok",
			UserID:    auth.UserID,
			ClientID:  auth.ClientID,
			SessionID: newSess.ID,
			ConvID:    RelayConvID(auth.UserID, newSess.ID),
			Peer:      peer,
			Resource:  canonicalResource,
			ClientIP:  clientIP,
			Protocol:  negotiated,
		})
		return map[string]any{
			"protocolVersion": negotiated,
			"capabilities": map[string]any{
				"tools":     map[string]any{"listChanged": true},
				"resources": map[string]any{"subscribe": false, "listChanged": false},
				"logging":   map[string]any{},
			},
			"serverInfo": map[string]any{
				"name":    "nectere-relay",
				"version": activeconv.BinaryVersion,
			},
		}, nil, nil

	case "ping":
		return map[string]any{}, nil, nil

	case "tools/list":
		filtered := FilterToolsForScopes(mcp.AppToolDefinitions(), auth.Scopes)
		if !h.localUpstream(peer) {
			filtered = slices.DeleteFunc(filtered, func(d mcp.ToolDef) bool { return mcp.LocalMemberOnly(d.Name, nil) })
		}
		profile := h.effectiveToolProfile(mcpRequestProfileFromContext(ctx))
		filtered = mcp.FilterToolsForProfile(filtered, profile)
		h.logger.Log(AuditEvent{
			Event:     "tools_list",
			Status:    "ok",
			UserID:    auth.UserID,
			ClientID:  auth.ClientID,
			SessionID: *sessionIDPtr,
			Peer:      peer,
			Resource:  canonicalResource,
			ClientIP:  clientIP,
			Extra:     map[string]any{"count": len(filtered), "profile": profile},
		})
		return map[string]any{"tools": filtered}, nil, nil

	case "resources/list":
		resources := mcp.MCPAppResourceDefinitions()
		return map[string]any{"resources": resources}, nil, nil

	case "resources/read":
		var params struct {
			URI string `json:"uri"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.URI) == "" {
			return nil, &jsonRPCErrorObj{Code: -32602, Message: "resources/read requires params.uri"}, nil
		}
		res, err := mcp.ReadMCPAppResource(params.URI)
		if err != nil {
			if errors.Is(err, mcp.ErrResourceNotFound) {
				return nil, &jsonRPCErrorObj{Code: -32002, Message: err.Error()}, nil
			}
			return nil, &jsonRPCErrorObj{Code: -32603, Message: err.Error()}, nil
		}
		h.logger.Log(AuditEvent{
			Event:     "resource_read",
			Status:    "ok",
			UserID:    auth.UserID,
			ClientID:  auth.ClientID,
			SessionID: *sessionIDPtr,
			Peer:      peer,
			Resource:  canonicalResource,
			ClientIP:  clientIP,
			Extra:     map[string]any{"uri": res.URI},
		})
		return map[string]any{"contents": []mcp.ResourceContent{res}}, nil, nil

	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || strings.TrimSpace(params.Name) == "" {
			return nil, &jsonRPCErrorObj{Code: -32602, Message: "tools/call requires params.name"}, nil
		}
		normalizedName := mcp.NormalizeToolName(params.Name)
		cleanArgs := StripCallerFields(params.Arguments)
		swarmID := strings.TrimSpace(stringArg(cleanArgs, "swarm_id"))

		if err := AuthorizeToolCall(auth.Scopes, normalizedName, cleanArgs); err != nil {
			var se *ScopeError
			if errors.As(err, &se) {
				switch {
				case se.HardBlocked || errors.Is(err, ErrToolHardBlocked):
					h.logger.Log(AuditEvent{
						Event:     "tool_denied",
						Status:    "blocked",
						UserID:    auth.UserID,
						ClientID:  auth.ClientID,
						SessionID: *sessionIDPtr,
						Peer:      peer,
						Resource:  canonicalResource,
						Tool:      normalizedName,
						SwarmID:   swarmID,
						ClientIP:  clientIP,
						ErrorCode: "tool_hard_blocked",
					})
					return mcpErrorResult(fmt.Sprintf("tool %q is permanently disabled on remote relay endpoints", normalizedName)), nil, nil
				case errors.Is(err, ErrInsufficientScope):
					return nil, nil, &httpRejectError{scopeErr: se}
				case errors.Is(err, ErrUnknownTool):
					h.logger.Log(AuditEvent{
						Event:     "tool_denied",
						Status:    "denied",
						UserID:    auth.UserID,
						ClientID:  auth.ClientID,
						SessionID: *sessionIDPtr,
						Peer:      peer,
						Resource:  canonicalResource,
						Tool:      normalizedName,
						ClientIP:  clientIP,
						ErrorCode: "unknown_tool",
					})
					return nil, &jsonRPCErrorObj{Code: -32602, Message: fmt.Sprintf("unknown or unsupported tool %q", params.Name)}, nil
				}
			}
			return nil, &jsonRPCErrorObj{Code: -32602, Message: err.Error()}, nil
		}

		if h.upstream == nil {
			return nil, &jsonRPCErrorObj{Code: -32000, Message: ErrUpstreamUnavailable.Error()}, nil
		}
		if !h.localUpstream(peer) && mcp.LocalMemberOnly(normalizedName, cleanArgs) {
			return mcpErrorResult(normalizedName + " operation is local-only"), nil, nil
		}

		sessionID := *sessionIDPtr
		convID := RelayConvID(auth.UserID, sessionID)
		callCtx := CallContext{
			UserID:              auth.UserID,
			SessionID:           sessionID,
			ConvID:              convID,
			Peer:                peer,
			ClientID:            auth.ClientID,
			Resource:            canonicalResource,
			Scopes:              auth.Scopes,
			AllowedPeers:        auth.Peers,
			EnforceAllowedPeers: true,
		}
		res, err := h.upstream.CallTool(ctx, callCtx, normalizedName, cleanArgs)
		if err != nil {
			if errors.Is(err, ErrPeerDenied) {
				h.logger.Log(AuditEvent{
					Event:     "tool_denied",
					Status:    "denied",
					UserID:    auth.UserID,
					ClientID:  auth.ClientID,
					SessionID: sessionID,
					ConvID:    convID,
					Peer:      peer,
					Resource:  canonicalResource,
					Tool:      normalizedName,
					SwarmID:   swarmID,
					ClientIP:  clientIP,
					ErrorCode: "peer_denied",
				})
				return nil, nil, &httpRejectError{
					status:  http.StatusForbidden,
					code:    "peer_denied",
					message: err.Error(),
				}
			}
			var rpcErr *UpstreamRPCError
			if errors.As(err, &rpcErr) {
				h.logger.Log(AuditEvent{
					Event:     "tool_call",
					Status:    "rpc_error",
					UserID:    auth.UserID,
					ClientID:  auth.ClientID,
					SessionID: sessionID,
					ConvID:    convID,
					Peer:      peer,
					Resource:  canonicalResource,
					Tool:      normalizedName,
					SwarmID:   swarmID,
					ClientIP:  clientIP,
					ErrorCode: strconv.Itoa(rpcErr.Code),
					Detail:    rpcErr.Message,
				})
				return nil, &jsonRPCErrorObj{Code: rpcErr.Code, Message: rpcErr.Message}, nil
			}
			h.logger.Log(AuditEvent{
				Event:     "tool_call",
				Status:    "error",
				UserID:    auth.UserID,
				ClientID:  auth.ClientID,
				SessionID: sessionID,
				ConvID:    convID,
				Peer:      peer,
				Resource:  canonicalResource,
				Tool:      normalizedName,
				SwarmID:   swarmID,
				ClientIP:  clientIP,
				ErrorCode: "upstream_error",
				Detail:    err.Error(),
			})
			return nil, &jsonRPCErrorObj{Code: -32603, Message: err.Error()}, nil
		}

		status := "ok"
		if res.IsError {
			status = "tool_error"
		}
		h.logger.Log(AuditEvent{
			Event:     "tool_call",
			Status:    status,
			UserID:    auth.UserID,
			ClientID:  auth.ClientID,
			SessionID: sessionID,
			ConvID:    convID,
			Peer:      peer,
			Resource:  canonicalResource,
			Tool:      normalizedName,
			SwarmID:   swarmID,
			ClientIP:  clientIP,
		})
		return res, nil, nil

	default:
		return nil, &jsonRPCErrorObj{Code: -32601, Message: fmt.Sprintf("method not found: %s", req.Method)}, nil
	}
}

func (h *MCPHandler) createSession(auth AuthContext, resource, peer, protoVer string) (*mcpSession, error) {
	id, err := generateOpaqueSecret("mcpsess_", 24)
	if err != nil {
		return nil, err
	}
	now := h.now()
	sess := &mcpSession{
		ID:              id,
		UserID:          auth.UserID,
		ClientID:        auth.ClientID,
		Resource:        resource,
		Peer:            peer,
		ProtocolVersion: protoVer,
		CreatedAt:       now,
		LastSeenAt:      now,
		ExpiresAt:       now.Add(h.sessionTTL),
	}
	var expiredStreams []*mcpSession
	h.sessMu.Lock()
	if len(h.sessions) >= 1024 {
		for k, existing := range h.sessions {
			if !existing.ExpiresAt.IsZero() && now.After(existing.ExpiresAt) {
				delete(h.sessions, k)
				expiredStreams = append(expiredStreams, existing)
			}
		}
	}
	h.sessions[id] = sess
	h.sessMu.Unlock()
	for _, stale := range expiredStreams {
		stale.closeStreams()
	}
	return sess, nil
}

func (h *MCPHandler) validateSession(sessionID, userID, resource, peer string) (*mcpSession, int, string, string) {
	now := h.now()
	h.sessMu.RLock()
	sess, ok := h.sessions[sessionID]
	h.sessMu.RUnlock()
	if !ok {
		return nil, http.StatusNotFound, "session_not_found", "unknown or terminated Mcp-Session-Id"
	}
	if !sess.ExpiresAt.IsZero() && now.After(sess.ExpiresAt) {
		h.deleteSession(sessionID)
		return nil, http.StatusNotFound, "session_expired", "Mcp-Session-Id has expired"
	}
	if sess.UserID != userID || sess.Resource != resource || sess.Peer != peer {
		return nil, http.StatusForbidden, "session_binding_mismatch", "Mcp-Session-Id is bound to a different user, resource, or peer"
	}
	h.sessMu.Lock()
	sess.LastSeenAt = now
	h.sessMu.Unlock()
	return sess, 0, "", ""
}

func (h *MCPHandler) deleteSession(sessionID string) {
	h.sessMu.Lock()
	sess, ok := h.sessions[sessionID]
	if ok {
		delete(h.sessions, sessionID)
	}
	h.sessMu.Unlock()
	if ok && sess != nil {
		sess.closeStreams()
	}
}

func (h *MCPHandler) writeScopeForbidden(w http.ResponseWriter, metadataURL, requiredScope, desc string, auth AuthContext, peer, resource, clientIP, tool string) {
	w.Header().Set("WWW-Authenticate", FormatWWWAuthenticate(metadataURL, "insufficient_scope", desc, requiredScope))
	h.logger.Log(AuditEvent{
		Event:     "tool_denied",
		Status:    "denied",
		HTTPCode:  http.StatusForbidden,
		UserID:    auth.UserID,
		ClientID:  auth.ClientID,
		Peer:      peer,
		Resource:  resource,
		Tool:      tool,
		ClientIP:  clientIP,
		ErrorCode: "insufficient_scope",
		Detail:    fmt.Sprintf("requires %s", requiredScope),
	})
	writeJSONResponse(w, http.StatusForbidden, map[string]any{
		"error":             "insufficient_scope",
		"error_description": desc,
		"scope":             requiredScope,
	})
}

func (h *MCPHandler) isOriginAllowed(cfg *Config, rawOrigin string) bool {
	normalized, isLoopback, ok := parseOrigin(rawOrigin)
	if !ok {
		return false
	}
	if isLoopback && cfg != nil && (cfg.IsInsecureLoopbackMode() || cfg.AllowLoopbackRedirects) {
		return true
	}

	candidates := make([]string, 0, len(h.allowedOrigins)+4)
	candidates = append(candidates, h.allowedOrigins...)
	if cfg != nil {
		if cfg.PublicURL != "" {
			candidates = append(candidates, cfg.PublicURL)
		}
		candidates = append(candidates, cfg.EffectiveAllowedRedirectURIs()...)
	}

	for _, rawAllowed := range candidates {
		allowedNorm, _, allowedOK := parseOrigin(rawAllowed)
		if !allowedOK {
			// Redirect URIs contain a path; extract scheme://host[:port] directly.
			if u, err := url.Parse(strings.TrimSpace(rawAllowed)); err == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") {
				allowedNorm = canonicalOriginString(u)
				allowedOK = true
			}
		}
		if allowedOK && strings.EqualFold(normalized, allowedNorm) {
			return true
		}
	}
	return false
}

func parseOrigin(raw string) (canonical string, isLoopback bool, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "null") {
		return "", false, false
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
		return "", false, false
	}
	if u.Path != "" && u.Path != "/" {
		return "", false, false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", false, false
	}
	return canonicalOriginString(u), activeconv.IsLoopbackURL(trimmed), true
}

func canonicalOriginString(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	if port == "" || (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		if strings.Contains(host, ":") {
			return scheme + "://[" + host + "]"
		}
		return scheme + "://" + host
	}
	if strings.Contains(host, ":") {
		return fmt.Sprintf("%s://[%s]:%s", scheme, host, port)
	}
	return fmt.Sprintf("%s://%s:%s", scheme, host, port)
}

func writeMCPCORSHeaders(w http.ResponseWriter, origin string) {
	w.Header().Set("Access-Control-Allow-Origin", origin)
	w.Header().Add("Vary", "Origin")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept, Mcp-Session-Id, MCP-Protocol-Version, Last-Event-ID")
	w.Header().Set("Access-Control-Expose-Headers", "Mcp-Session-Id, MCP-Protocol-Version, WWW-Authenticate")
	w.Header().Set("Access-Control-Max-Age", "600")
}

func negotiateHeaderProtocolVersion(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return mcpProtocolVersion20250326, true
	}
	switch trimmed {
	case mcpProtocolVersion20250326, mcpProtocolVersion20250618:
		return trimmed, true
	default:
		return "", false
	}
}

func negotiateInitProtocolVersion(raw string) string {
	switch strings.TrimSpace(raw) {
	case mcpProtocolVersion20250326:
		return mcpProtocolVersion20250326
	case mcpProtocolVersion20250618:
		return mcpProtocolVersion20250618
	default:
		return mcpProtocolVersion20250618
	}
}

func canonicalResourceAndMetadata(publicURL, peer string) (resource, metadataURL string) {
	base := strings.TrimRight(strings.TrimSpace(publicURL), "/")
	if peer == "" {
		return base + "/mcp", base + "/.well-known/oauth-protected-resource/mcp"
	}
	return base + "/peers/" + peer + "/mcp", base + "/.well-known/oauth-protected-resource/peers/" + peer + "/mcp"
}

func resolveSessionContext(sess *mcpSession, auth AuthContext, canonicalResource, fallbackProto string) (sessionID, protoVer string) {
	if sess != nil {
		return sess.ID, firstNonEmpty(sess.ProtocolVersion, fallbackProto)
	}
	return firstNonEmpty(auth.FamilyID, "stateless:"+canonicalResource), fallbackProto
}

func sessionProto(sess *mcpSession) string {
	if sess == nil {
		return ""
	}
	return sess.ProtocolVersion
}

func readMCPRequestBody(w http.ResponseWriter, r *http.Request) ([]byte, int, string, string) {
	if r.ContentLength > MaxMCPRequestBodyBytes {
		return nil, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 16 MiB limit"
	}
	limited := http.MaxBytesReader(w, r.Body, MaxMCPRequestBodyBytes)
	body, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 16 MiB limit"
		}
		return nil, http.StatusBadRequest, "invalid_request", "failed to read request body"
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return nil, http.StatusBadRequest, "invalid_request", "empty JSON-RPC payload"
	}
	return trimmed, 0, "", ""
}

func parseJSONRPCBody(trimmed []byte) (requests []jsonRPCRequest, isBatch bool, rpcErr *jsonRPCErrorObj) {
	switch trimmed[0] {
	case '{':
		var single jsonRPCRequest
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return nil, false, &jsonRPCErrorObj{Code: -32700, Message: "parse error"}
		}
		return []jsonRPCRequest{single}, false, nil
	case '[':
		var batch []jsonRPCRequest
		if err := json.Unmarshal(trimmed, &batch); err != nil {
			return nil, true, &jsonRPCErrorObj{Code: -32700, Message: "parse error"}
		}
		if len(batch) == 0 {
			return nil, true, &jsonRPCErrorObj{Code: -32600, Message: "empty batch request"}
		}
		return batch, true, nil
	default:
		return nil, false, &jsonRPCErrorObj{Code: -32600, Message: "expected JSON-RPC object or batch array"}
	}
}

func acceptsEventStream(acceptHeader string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(acceptHeader))
	if trimmed == "" || strings.Contains(trimmed, "*/*") || strings.Contains(trimmed, "text/event-stream") {
		return true
	}
	return false
}

func hasNormalizedScope(scopes []string, required string) bool {
	norm, err := NormalizeScopes(scopes)
	if err != nil {
		return false
	}
	for _, s := range norm {
		if s == required || (required == ScopeRead && s == ScopeCoord) {
			return true
		}
	}
	return false
}

func mergeTrustedProxies(a, b []string) []string {
	out := make([]string, 0, len(a)+len(b))
	seen := make(map[string]struct{}, len(a)+len(b))
	for _, list := range [][]string{a, b} {
		for _, item := range list {
			trimmed := strings.TrimSpace(item)
			if trimmed == "" {
				continue
			}
			if _, ok := seen[trimmed]; ok {
				continue
			}
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

func encodeWakeNotificationJSON(ev WakeEvent) ([]byte, error) {
	level := "info"
	if ev.Urgent {
		level = "notice"
	}
	msg := map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/message",
		"params": map[string]any{
			"level":  level,
			"logger": "nectere.swarm.wake",
			"data": map[string]any{
				"type":          "member_wake",
				"peer":          ev.Peer,
				"swarm_id":      ev.SwarmID,
				"member_name":   ev.MemberName,
				"conv_id":       ev.ConvID,
				"host_kind":     ev.HostKind,
				"seq":           ev.Seq,
				"reason":        ev.Reason,
				"action_prompt": ev.ActionPrompt,
				"urgent":        ev.Urgent,
			},
		},
	}
	return json.Marshal(msg)
}

func writeMCPErrorJSON(w http.ResponseWriter, status int, errCode, desc string) {
	writeJSONResponse(w, status, map[string]string{
		"error":             errCode,
		"error_description": desc,
	})
}

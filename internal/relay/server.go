package relay

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	defaultRelayReadHeaderTimeout = 15 * time.Second
	defaultRelayIdleTimeout       = 120 * time.Second
)

// ServerConfig configures the complete Nectere Relay HTTP/HTTPS server.
type ServerConfig struct {
	ListenAddr        string
	TLSCertFile       string
	TLSKeyFile        string
	TrustedProxies    []string
	AllowedOrigins    []string
	Policy            *PolicyStore
	Store             *Store
	OAuth             *OAuthHandler
	MCP               *MCPHandler
	Upstream          Upstream
	Logger            *AuditLogger
	KeepaliveInterval time.Duration
	SessionTTL        time.Duration
	ReadHeaderTimeout time.Duration
	IdleTimeout       time.Duration
}

// CertReloader safely serves and SIGHUP-reloads a TLS X.509 certificate pair.
type CertReloader struct {
	certFile string
	keyFile  string

	mu   sync.RWMutex
	cert *tls.Certificate
}

// NewCertReloader loads and validates a TLS certificate and private key pair.
func NewCertReloader(certFile, keyFile string) (*CertReloader, error) {
	certFile = strings.TrimSpace(certFile)
	keyFile = strings.TrimSpace(keyFile)
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("both --tls-cert and --tls-key must be specified together")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load TLS keypair (%s, %s): %w", certFile, keyFile, err)
	}
	return &CertReloader{
		certFile: certFile,
		keyFile:  keyFile,
		cert:     &pair,
	}, nil
}

// GetCertificate implements crypto/tls.Config.GetCertificate.
func (c *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.cert == nil {
		return nil, fmt.Errorf("no TLS certificate loaded")
	}
	return c.cert, nil
}

// Reload reloads the X.509 keypair from disk, keeping the prior certificate if loading fails.
func (c *CertReloader) Reload() error {
	if c == nil {
		return nil
	}
	pair, err := tls.LoadX509KeyPair(c.certFile, c.keyFile)
	if err != nil {
		return fmt.Errorf("reload TLS keypair: %w", err)
	}
	c.mu.Lock()
	c.cert = &pair
	c.mu.Unlock()
	return nil
}

// Server ties together OAuth 2.1 endpoints, Streamable HTTP /mcp + /peers/{peer}/mcp,
// /healthz, trusted-proxy handling, audit logging, and native TLS 1.2+.
type Server struct {
	cfg          ServerConfig
	policy       *PolicyStore
	oauth        *OAuthHandler
	mcp          *MCPHandler
	upstream     Upstream
	logger       *AuditLogger
	certReloader *CertReloader
	handler      http.Handler

	proxyMu        sync.RWMutex
	cliProxyRaw    []string
	cliProxyNets   []*net.IPNet
	configProxyRaw []string

	srvMu      sync.Mutex
	httpServer *http.Server
	listener   net.Listener
}

// PolicyLoadOptions controls CLI-level policy overrides applied before Config.Validate().
type PolicyLoadOptions struct {
	InsecureDevLoopback bool
}

// NewPolicyStoreWithOptions loads, applies CLI overrides prior to Config.Validate(),
// and stores the initial Config from path in a reloadable PolicyStore.
func NewPolicyStoreWithOptions(path string, opts PolicyLoadOptions) (*PolicyStore, []string, error) {
	cfg, warnings, err := loadConfigWithOptions(path, opts)
	if err != nil {
		return nil, warnings, err
	}
	ps := &PolicyStore{path: strings.TrimSpace(path)}
	ps.cur.Store(cfg)
	return ps, warnings, nil
}

// ReloadWithOptions re-reads and validates the backing config file atomically while
// preserving opts overrides (such as --insecure-dev-loopback). If loading or
// validation fails, the prior active Config is preserved.
func (p *PolicyStore) ReloadWithOptions(opts PolicyLoadOptions) ([]string, error) {
	if p == nil {
		return nil, errors.New("policy store is nil")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.path == "" {
		return nil, errors.New("policy store has no backing file path")
	}
	cfg, warnings, err := loadConfigWithOptions(p.path, opts)
	if err != nil {
		return warnings, err
	}
	p.cur.Store(cfg)
	return warnings, nil
}

func loadConfigWithOptions(path string, opts PolicyLoadOptions) (*Config, []string, error) {
	if !opts.InsecureDevLoopback {
		return LoadConfig(path)
	}
	cleanPath := strings.TrimSpace(path)
	if cleanPath == "" {
		return nil, nil, errors.New("relay config path is required")
	}
	info, err := os.Stat(cleanPath)
	if err != nil {
		return nil, nil, fmt.Errorf("stat relay config %q: %w", cleanPath, err)
	}
	if info.IsDir() {
		return nil, nil, fmt.Errorf("relay config %q is a directory", cleanPath)
	}
	if info.Size() > maxConfigFileBytes {
		return nil, nil, fmt.Errorf("relay config %q exceeds %d bytes", cleanPath, maxConfigFileBytes)
	}

	var warnings []string
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		warnings = append(warnings, fmt.Sprintf("config file %q has loose permissions %04o; recommend 0600", cleanPath, perm))
	}

	raw, err := os.ReadFile(cleanPath)
	if err != nil {
		return nil, nil, fmt.Errorf("read relay config %q: %w", cleanPath, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, warnings, errors.New("relay config is empty")
	}
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)

	var cfg Config
	if err := dec.Decode(&cfg); err != nil {
		return nil, warnings, fmt.Errorf("parse relay config: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, warnings, errors.New("relay config must contain a single YAML/JSON document")
		}
		return nil, warnings, fmt.Errorf("parse trailing relay config document: %w", err)
	}

	cfg.InsecureDevLoopback = true
	valWarnings, err := cfg.Validate()
	if err != nil {
		return nil, append(warnings, valWarnings...), err
	}
	warnings = append(warnings, valWarnings...)
	return &cfg, warnings, nil
}

// ParseTrustedProxies validates and compiles CIDR ranges or single IP addresses
// into *net.IPNet slices.
func ParseTrustedProxies(raw []string) ([]*net.IPNet, error) {
	var nets []*net.IPNet
	for _, entry := range raw {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		if strings.Contains(trimmed, "/") {
			_, ipNet, err := net.ParseCIDR(trimmed)
			if err != nil {
				return nil, fmt.Errorf("invalid trusted proxy CIDR %q: %w", trimmed, err)
			}
			nets = append(nets, ipNet)
			continue
		}
		ip := net.ParseIP(trimmed)
		if ip == nil {
			return nil, fmt.Errorf("invalid trusted proxy IP %q", trimmed)
		}
		bits := 32
		if ip4 := ip.To4(); ip4 != nil {
			ip = ip4
		} else {
			bits = 128
		}
		nets = append(nets, &net.IPNet{
			IP:   ip,
			Mask: net.CIDRMask(bits, bits),
		})
	}
	return nets, nil
}

// NewServer constructs a fully wired Nectere Relay Server.
func NewServer(cfg ServerConfig) (*Server, error) {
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
	logger := cfg.Logger
	if logger == nil {
		logger = NewAuditLogger(nil)
	}

	cliProxyNets, err := ParseTrustedProxies(cfg.TrustedProxies)
	if err != nil {
		return nil, err
	}
	if pCfg := policy.Config(); pCfg != nil {
		if _, err := ParseTrustedProxies(pCfg.TrustedProxies); err != nil {
			return nil, err
		}
	}

	certReloader, err := NewCertReloader(cfg.TLSCertFile, cfg.TLSKeyFile)
	if err != nil {
		return nil, err
	}

	mcpHandler := cfg.MCP
	if mcpHandler == nil {
		mcpHandler, err = NewMCPHandler(MCPHandlerConfig{
			OAuth:             cfg.OAuth,
			Policy:            policy,
			Upstream:          cfg.Upstream,
			AllowedOrigins:    cfg.AllowedOrigins,
			TrustedProxyCIDRs: cfg.TrustedProxies,
			KeepaliveInterval: cfg.KeepaliveInterval,
			SessionTTL:        cfg.SessionTTL,
			Logger:            logger,
		})
		if err != nil {
			return nil, fmt.Errorf("init MCP handler: %w", err)
		}
	}

	s := &Server{
		cfg:          cfg,
		policy:       policy,
		oauth:        cfg.OAuth,
		mcp:          mcpHandler,
		upstream:     cfg.Upstream,
		logger:       logger,
		certReloader: certReloader,
		cliProxyRaw:  cleanNonEmptyStrings(cfg.TrustedProxies),
		cliProxyNets: cliProxyNets,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	cfg.OAuth.RegisterRoutes(mux)
	mcpHandler.RegisterRoutes(mux)

	s.handler = s.wrapMiddleware(mux)
	return s, nil
}

// Handler returns the root HTTP handler (useful for tests with httptest.Server).
func (s *Server) Handler() http.Handler {
	return s.handler
}

// ReloadTLS reloads the configured TLS keypair on SIGHUP.
func (s *Server) ReloadTLS() error {
	if s == nil || s.certReloader == nil {
		return nil
	}
	err := s.certReloader.Reload()
	if err != nil {
		s.logger.Log(AuditEvent{
			Event:     "tls_reload",
			Status:    "error",
			ErrorCode: "tls_reload_failed",
			Detail:    err.Error(),
		})
		return err
	}
	s.logger.Log(AuditEvent{
		Event:  "tls_reload",
		Status: "ok",
	})
	return nil
}

// Start opens the configured listener and starts serving HTTP or HTTPS (TLS 1.2+)
// in the background. It returns the resolved bound address and an error channel.
func (s *Server) Start(ctx context.Context) (string, <-chan error, error) {
	addr := strings.TrimSpace(s.cfg.ListenAddr)
	if addr == "" {
		if cfg := s.policy.Config(); cfg != nil {
			addr = strings.TrimSpace(cfg.ListenAddr)
		}
	}
	if addr == "" {
		addr = "127.0.0.1:8787"
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", nil, fmt.Errorf("listen %s: %w", addr, err)
	}

	readHdr := s.cfg.ReadHeaderTimeout
	if readHdr <= 0 {
		readHdr = defaultRelayReadHeaderTimeout
	}
	idle := s.cfg.IdleTimeout
	if idle <= 0 {
		idle = defaultRelayIdleTimeout
	}

	httpSrv := &http.Server{
		Addr:              ln.Addr().String(),
		Handler:           s.handler,
		ReadHeaderTimeout: readHdr,
		IdleTimeout:       idle,
	}
	if s.certReloader != nil {
		httpSrv.TLSConfig = &tls.Config{
			MinVersion:     tls.VersionTLS12,
			GetCertificate: s.certReloader.GetCertificate,
		}
	}

	s.srvMu.Lock()
	s.httpServer = httpSrv
	s.listener = ln
	s.srvMu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		var serveErr error
		if s.certReloader != nil {
			serveErr = httpSrv.ServeTLS(ln, "", "")
		} else {
			serveErr = httpSrv.Serve(ln)
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	if ctx != nil {
		go func() {
			<-ctx.Done()
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = s.Shutdown(shutCtx)
		}()
	}

	s.logger.Log(AuditEvent{
		Event:  "relay_started",
		Status: "ok",
		Extra: map[string]any{
			"listen_addr": ln.Addr().String(),
			"tls":         s.certReloader != nil,
		},
	})
	return ln.Addr().String(), errCh, nil
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.srvMu.Lock()
	srv := s.httpServer
	s.srvMu.Unlock()
	if srv == nil {
		return nil
	}
	err := srv.Shutdown(ctx)
	s.logger.Log(AuditEvent{
		Event:  "relay_stopped",
		Status: "ok",
	})
	return err
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeMCPErrorJSON(w, http.StatusMethodNotAllowed, "method_not_allowed", "only GET is supported")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write([]byte(`{"ok":true}` + "\n"))
	}
}

func (s *Server) wrapMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = s.applyTrustedProxyHeaders(r)

		path := r.URL.Path
		isMCPRoute := path == "/mcp" || strings.HasPrefix(path, "/peers/")
		if !isMCPRoute && path != "/healthz" {
			origin := strings.TrimSpace(r.Header.Get("Origin"))
			if origin != "" && s.mcp.isOriginAllowed(s.policy.Config(), origin) {
				w.Header().Set("Access-Control-Allow-Origin", origin)
				w.Header().Add("Vary", "Origin")
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Accept")
				w.Header().Set("Access-Control-Expose-Headers", "WWW-Authenticate")
				if r.Method == http.MethodOptions {
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)
			s.logger.Log(AuditEvent{
				Event:    "oauth_http",
				Status:   statusLabel(rec.status),
				Method:   r.Method,
				Path:     r.URL.RequestURI(),
				HTTPCode: rec.status,
				ClientIP: s.effectiveClientIP(r),
				Origin:   origin,
			})
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) applyTrustedProxyHeaders(r *http.Request) *http.Request {
	proxies := s.effectiveTrustedProxyStrings()
	remoteIP := parseIPOrHost(r.RemoteAddr)
	if !isTrustedProxy(remoteIP, proxies) {
		cloned := r.Clone(r.Context())
		cloned.Header.Del("X-Forwarded-For")
		cloned.Header.Del("X-Forwarded-Host")
		cloned.Header.Del("X-Forwarded-Proto")
		cloned.Header.Del("X-Real-IP")
		cloned.Header.Del("Forwarded")
		return cloned
	}
	var cfgProxies []string
	if cfg := s.policy.Config(); cfg != nil {
		cfgProxies = cfg.TrustedProxies
	}
	if !isTrustedProxy(remoteIP, cfgProxies) {
		if clientIP := extractClientIP(r, proxies); clientIP != "" && clientIP != "unknown" {
			cloned := r.Clone(r.Context())
			cloned.RemoteAddr = net.JoinHostPort(clientIP, "0")
			return cloned
		}
	}
	return r
}

func (s *Server) effectiveTrustedProxyStrings() []string {
	var out []string
	out = append(out, s.cliProxyRaw...)
	if cfg := s.policy.Config(); cfg != nil && len(cfg.TrustedProxies) > 0 {
		out = append(out, cfg.TrustedProxies...)
	}
	return out
}

func (s *Server) effectiveClientIP(r *http.Request) string {
	return extractClientIP(r, s.effectiveTrustedProxyStrings())
}

type statusRecorder struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (r *statusRecorder) WriteHeader(code int) {
	if !r.wroteHeader {
		r.status = code
		r.wroteHeader = true
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func statusLabel(code int) string {
	if code >= 200 && code < 400 {
		return "ok"
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		return "denied"
	}
	return "error"
}

func cleanNonEmptyStrings(items []string) []string {
	var out []string
	for _, item := range items {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

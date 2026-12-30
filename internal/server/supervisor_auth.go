package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type (
	// SupervisorRouteGateInput aliases the Fari-generated policy input in reviewhttp.
	SupervisorRouteGateInput = reviewhttp.SupervisorRouteGateInput
	// SupervisorRouteGateResult aliases the Fari-generated policy result in reviewhttp.
	SupervisorRouteGateResult = reviewhttp.SupervisorRouteGateResult
	// SingleWriterReviewGuardInput aliases the Fari-generated policy input in reviewhttp.
	SingleWriterReviewGuardInput = reviewhttp.SingleWriterReviewGuardInput
	// SingleWriterReviewGuardResult aliases the Fari-generated policy result in reviewhttp.
	SingleWriterReviewGuardResult = reviewhttp.SingleWriterReviewGuardResult
)

// DefaultSupervisorRouteGateInput forwards to reviewhttp.DefaultSupervisorRouteGateInput.
func DefaultSupervisorRouteGateInput() SupervisorRouteGateInput {
	return reviewhttp.DefaultSupervisorRouteGateInput()
}

// SupervisorRouteGate forwards to reviewhttp.SupervisorRouteGate.
func SupervisorRouteGate(in SupervisorRouteGateInput) (SupervisorRouteGateResult, error) {
	return reviewhttp.SupervisorRouteGate(in)
}

// DefaultSingleWriterReviewGuardInput forwards to reviewhttp.DefaultSingleWriterReviewGuardInput.
func DefaultSingleWriterReviewGuardInput() SingleWriterReviewGuardInput {
	return reviewhttp.DefaultSingleWriterReviewGuardInput()
}

// SingleWriterReviewGuard forwards to reviewhttp.SingleWriterReviewGuard.
func SingleWriterReviewGuard(in SingleWriterReviewGuardInput) (SingleWriterReviewGuardResult, error) {
	return reviewhttp.SingleWriterReviewGuard(in)
}

const (
	// PrincipalEventumdSupervisor identifies the external Eventum supervisor
	// principal authenticated by supervisor.token over the Watch & Repair Port.
	PrincipalEventumdSupervisor = "eventumd-supervisor"

	supervisorTokenFileName = "supervisor.token"
	supervisorURLFileName   = "supervisor.url"
	supervisorTokenNumBytes = 32
)

type supervisorCtxKey struct{}

// Supervisor manages the separate 0600 32-byte/64-hex supervisor.token credential
// and the in-process vs external single-writer mode flag.
type Supervisor struct {
	mu            sync.RWMutex
	pluginDataDir string
	tokenPath     string
	urlPath       string
	inProcess     bool
	token         string
}

// NewSupervisor loads or securely provisions pluginDataDir/supervisor.token (32
// random bytes formatted as 64 lowercase hex chars at 0600 mode, symlink-free,
// non-colliding with runtime.json admin tokens) and binds inProcess mode.
func NewSupervisor(pluginDataDir string, inProcess bool) (*Supervisor, error) {
	dir := strings.TrimSpace(pluginDataDir)
	if dir == "" {
		return nil, errors.New("supervisor pluginDataDir is required")
	}
	if err := ensureSecureDirNoSymlink(dir); err != nil {
		return nil, err
	}
	tokPath := filepath.Join(dir, supervisorTokenFileName)
	sup := &Supervisor{
		pluginDataDir: dir,
		tokenPath:     tokPath,
		urlPath:       filepath.Join(dir, supervisorURLFileName),
		inProcess:     inProcess,
	}
	tok, err := sup.loadOrCreateToken()
	if err != nil {
		return nil, err
	}
	sup.mu.Lock()
	sup.token = tok
	sup.mu.Unlock()
	return sup, nil
}

// Reload securely re-reads supervisor.token from disk (rejecting symlinks, loose
// permissions, malformed tokens, or admin token collisions). On error the prior
// in-memory token remains intact.
func (s *Supervisor) Reload() error {
	if s == nil {
		return errors.New("nil supervisor")
	}
	if err := verifyDirNoSymlink(s.pluginDataDir); err != nil {
		return err
	}
	tok, err := s.readTokenStrict()
	if err != nil {
		return err
	}
	if err := checkNoRuntimeAdminCollision(s.pluginDataDir, tok); err != nil {
		return err
	}
	s.mu.Lock()
	s.token = tok
	s.mu.Unlock()
	return nil
}

// InProcess reports whether the daemon owns the single-writer review reconciler
// in-process (forbidding external supervisor mutations).
func (s *Supervisor) InProcess() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.inProcess
}

// TokenPath returns the absolute path to supervisor.token.
func (s *Supervisor) TokenPath() string {
	if s == nil {
		return ""
	}
	return s.tokenPath
}

// URLPath returns the absolute path to the token-free supervisor.url file.
func (s *Supervisor) URLPath() string {
	if s == nil {
		return ""
	}
	return s.urlPath
}

// WriteURL atomically writes a token-free loopback base URL to supervisor.url
// (0600, symlink-free) so external supervisors track ephemeral ports without
// reading admin runtime.json.
func (s *Supervisor) WriteURL(rawURL string) error {
	if s == nil {
		return errors.New("nil supervisor")
	}
	trimmed := strings.TrimSpace(rawURL)
	u, err := url.Parse(trimmed)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || !activeconv.IsLoopbackURL(trimmed) {
		return fmt.Errorf("supervisor.url must be a loopback http(s) URL without credentials: %q", rawURL)
	}
	if err := verifyDirNoSymlink(s.pluginDataDir); err != nil {
		return err
	}
	if lst, err := os.Lstat(s.urlPath); err == nil {
		if lst.Mode()&os.ModeSymlink != 0 {
			return errors.New("supervisor.url must not be a symlink")
		}
		if !lst.Mode().IsRegular() {
			return errors.New("supervisor.url must be a regular file")
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat supervisor url: %w", err)
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", s.urlPath, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create supervisor url temp: %w", err)
	}
	_, wErr := io.WriteString(f, trimmed+"\n")
	cErr := f.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("write supervisor url: %w", errors.Join(wErr, cErr))
	}
	if err := os.Rename(tmp, s.urlPath); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("install supervisor url: %w", err)
	}
	return nil
}

// CurrentToken returns the active supervisor token (64 lowercase hex).
func (s *Supervisor) CurrentToken() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.token
}

// VerifyToken checks whether got constant-time matches the active supervisor token.
func (s *Supervisor) VerifyToken(got string) bool {
	if s == nil || !swarm.IsLowerHex64(got) {
		return false
	}
	s.mu.RLock()
	cur := s.token
	s.mu.RUnlock()
	if !swarm.IsLowerHex64(cur) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(cur)) == 1
}

func (s *Supervisor) loadOrCreateToken() (string, error) {
	lst, err := os.Lstat(s.tokenPath)
	if err == nil {
		_ = lst
		tok, rErr := s.readTokenStrict()
		if rErr != nil {
			return "", rErr
		}
		if cErr := checkNoRuntimeAdminCollision(s.pluginDataDir, tok); cErr != nil {
			return "", cErr
		}
		return tok, nil
	}
	if !os.IsNotExist(err) {
		return "", fmt.Errorf("stat supervisor token: %w", err)
	}

	var buf [supervisorTokenNumBytes]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate supervisor token entropy: %w", err)
	}
	tok := hex.EncodeToString(buf[:])
	if cErr := checkNoRuntimeAdminCollision(s.pluginDataDir, tok); cErr != nil {
		return "", cErr
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", s.tokenPath, os.Getpid(), time.Now().UnixNano())
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", fmt.Errorf("create supervisor token temp: %w", err)
	}
	_, wErr := io.WriteString(f, tok+"\n")
	cErr := f.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("write supervisor token: %w", errors.Join(wErr, cErr))
	}
	if err := os.Rename(tmp, s.tokenPath); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("install supervisor token: %w", err)
	}
	return tok, nil
}

func (s *Supervisor) readTokenStrict() (string, error) {
	lst, err := os.Lstat(s.tokenPath)
	if err != nil {
		return "", fmt.Errorf("stat supervisor token: %w", err)
	}
	if lst.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("supervisor.token must not be a symlink")
	}
	if !lst.Mode().IsRegular() {
		return "", errors.New("supervisor.token must be a regular file")
	}
	if lst.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("supervisor.token permissions %04o too permissive (require 0600)", lst.Mode().Perm())
	}
	f, err := os.OpenFile(s.tokenPath, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return "", fmt.Errorf("open supervisor token: %w", err)
	}
	defer f.Close()
	fst, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("fstat supervisor token: %w", err)
	}
	if !os.SameFile(lst, fst) {
		return "", errors.New("supervisor.token changed concurrently during open")
	}
	if fst.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("supervisor.token permissions %04o too permissive (require 0600)", fst.Mode().Perm())
	}
	raw, err := io.ReadAll(io.LimitReader(f, 512))
	if err != nil {
		return "", fmt.Errorf("read supervisor token: %w", err)
	}
	tok := strings.TrimSpace(string(raw))
	if !swarm.IsLowerHex64(tok) {
		return "", errors.New("supervisor.token must contain exactly 64 lowercase hex characters")
	}
	return tok, nil
}

func verifyDirNoSymlink(dir string) error {
	lst, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if lst.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("supervisor directory %q must not be a symlink", dir)
	}
	if !lst.IsDir() {
		return fmt.Errorf("supervisor path %q is not a directory", dir)
	}
	return nil
}

func ensureSecureDirNoSymlink(dir string) error {
	if err := verifyDirNoSymlink(dir); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create supervisor directory %q: %w", dir, err)
	}
	return verifyDirNoSymlink(dir)
}

func checkNoRuntimeAdminCollision(pluginDataDir, supTok string) error {
	rtPath := filepath.Join(pluginDataDir, "runtime.json")
	lst, err := os.Lstat(rtPath)
	if err != nil || lst.Mode()&os.ModeSymlink != 0 || !lst.Mode().IsRegular() {
		return nil
	}
	raw, err := os.ReadFile(rtPath)
	if err != nil {
		return nil
	}
	var rt mcp.RuntimeInfo
	if err := json.Unmarshal(raw, &rt); err != nil {
		return nil
	}
	if (rt.Token != "" && subtle.ConstantTimeCompare([]byte(supTok), []byte(rt.Token)) == 1) ||
		(rt.PreviousToken != "" && subtle.ConstantTimeCompare([]byte(supTok), []byte(rt.PreviousToken)) == 1) {
		return errors.New("supervisor token collides with daemon admin token in runtime.json")
	}
	return nil
}

func extractRequestCredentials(r *http.Request) (singleToken string, presented []string, ambiguous bool) {
	if r == nil {
		return "", nil, false
	}
	addCred := func(v string) {
		presented = append(presented, v)
		if singleToken == "" {
			singleToken = v
			return
		}
		if subtle.ConstantTimeCompare([]byte(singleToken), []byte(v)) != 1 {
			ambiguous = true
		}
	}
	for _, raw := range r.Header.Values("X-Sidecar-Token") {
		val := strings.TrimSpace(raw)
		if val == "" {
			ambiguous = true
			continue
		}
		addCred(val)
	}
	for _, raw := range r.Header.Values("Authorization") {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			ambiguous = true
			continue
		}
		kind, rest, ok := strings.Cut(trimmed, " ")
		if !ok || !strings.EqualFold(kind, "Bearer") {
			ambiguous = true
			continue
		}
		val := strings.TrimSpace(rest)
		if val == "" {
			ambiguous = true
			continue
		}
		addCred(val)
	}
	if vals, hasQuery := r.URL.Query()["token"]; hasQuery {
		for _, raw := range vals {
			val := strings.TrimSpace(raw)
			if val == "" {
				ambiguous = true
				continue
			}
			addCred(val)
		}
	}
	for _, raw := range r.Header.Values(execauth.HeaderExecToken) {
		val := strings.TrimSpace(raw)
		if val != "" {
			addCred(val)
		} else {
			ambiguous = true
		}
	}
	if len(presented) == 0 {
		return "", nil, ambiguous
	}
	return singleToken, presented, ambiguous
}

func sanitizeFariPrincipal(raw string) string {
	return reviewhttp.SanitizePrincipal(raw)
}

type routeClassification struct {
	kind          string
	swarmID       string
	effectKey     string
	methodAllowed bool
	isMutation    bool
}

func classifyWatchOrReviewRoute(method, path string) routeClassification {
	switch path {
	case "/api/watch/swarms":
		return routeClassification{kind: "watch_swarms", methodAllowed: method == http.MethodGet}
	case "/api/watch/bridge/reconnect":
		return routeClassification{kind: "watch_reconnect", methodAllowed: method == http.MethodPost, isMutation: true}
	case "/api/review-port/capabilities":
		return routeClassification{kind: "review_capabilities", methodAllowed: method == http.MethodGet}
	case "/api/review-port/reviews":
		return routeClassification{kind: "review_observe", methodAllowed: method == http.MethodGet}
	case "/api/review-port/reviews/snapshot":
		return routeClassification{kind: "review_snapshot", methodAllowed: method == http.MethodGet}
	case "/api/review-port/repairs":
		return routeClassification{kind: "review_repair", methodAllowed: method == http.MethodPost, isMutation: true}
	}

	if rest, ok := strings.CutPrefix(path, "/api/watch/swarms/"); ok {
		id, action, splitOK := strings.Cut(rest, "/")
		if splitOK && isCleanPathSegment(id) {
			switch action {
			case "obligations":
				return routeClassification{kind: "watch_obligations", swarmID: id, methodAllowed: method == http.MethodGet}
			case "probe":
				return routeClassification{kind: "watch_probe", swarmID: id, methodAllowed: method == http.MethodPost, isMutation: true}
			case "escalate":
				return routeClassification{kind: "watch_escalate", swarmID: id, methodAllowed: method == http.MethodPost, isMutation: true}
			}
		}
	}
	if effKey, ok := strings.CutPrefix(path, "/api/review-port/repairs/"); ok && isCleanPathSegment(effKey) {
		return routeClassification{kind: "review_lookup", effectKey: effKey, methodAllowed: method == http.MethodGet}
	}
	return routeClassification{}
}

func isCleanPathSegment(seg string) bool {
	return seg != "" && seg != "." && seg != ".." && !strings.Contains(seg, "/") && !strings.Contains(seg, "\\")
}

// supervisorOuterGate enforces strict outer scope & single-writer admission BEFORE s.mux.
// Returns (newReq, handled): when handled=true the response has already been written.
func (s *Server) supervisorOuterGate(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	if s == nil || r == nil {
		return r, false
	}
	singleTok, presented, ambiguous := extractRequestCredentials(r)

	var anySupervisor bool
	if s.cfg.Supervisor != nil {
		for _, tok := range presented {
			if s.cfg.Supervisor.VerifyToken(tok) {
				anySupervisor = true
				break
			}
		}
	}

	if ambiguous {
		if anySupervisor {
			writeErr(w, http.StatusForbidden, "ambiguous supervisor credentials")
			return r, true
		}
		if strings.HasPrefix(r.URL.Path, "/api/watch/") {
			writeErr(w, http.StatusForbidden, "ambiguous credentials")
			return r, true
		}
	}

	isSupTok := s.cfg.Supervisor != nil && !ambiguous && singleTok != "" && s.cfg.Supervisor.VerifyToken(singleTok)
	if isSupTok {
		adminCollision := s.isTokenValid(singleTok)
		rc := classifyWatchOrReviewRoute(r.Method, r.URL.Path)
		principal := sanitizeFariPrincipal(r.Header.Get(evnectere.HeaderReviewPrincipal))
		gateRes, gErr := SupervisorRouteGate(SupervisorRouteGateInput{
			AmbiguousCredentials: ambiguous,
			IsSupervisorToken:    true,
			AdminCollision:       adminCollision,
			InProcess:            s.cfg.Supervisor.InProcess(),
			RouteKind:            rc.kind,
			MethodAllowed:        rc.methodAllowed,
			IsMutation:           rc.isMutation,
			Principal:            principal,
		})
		if gErr != nil {
			writeErr(w, http.StatusForbidden, "forbidden")
			return r, true
		}
		switch gateRes.Value {
		case "allow_watch":
			s.serveWatchRoute(w, r, rc, true)
			return r, true
		case "allow_review_port":
			s.serveSupervisorReviewPort(w, r, rc, principal)
			return r, true
		case "unauth_principal":
			writeReviewPortError(w, http.StatusUnauthorized, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "missing principal header"))
			return r, true
		case "forbid_principal", "forbid_in_process":
			if strings.HasPrefix(r.URL.Path, "/api/review-port/") {
				writeReviewPortError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, gateRes.Reason))
			} else {
				writeErr(w, http.StatusForbidden, "forbidden")
			}
			return r, true
		default:
			writeErr(w, http.StatusForbidden, "forbidden")
			return r, true
		}
	}

	// Non-supervisor token path: still enforce SingleWriterReviewGuard and
	// server-side budgets on /api/review-port/repairs before s.mux!
	if r.URL != nil && r.URL.Path == "/api/review-port/repairs" && r.Method == http.MethodPost {
		if reviewhttp.GuardAdminReviewRepair(w, r, s.reviewGuardConfig()) {
			return r, true
		}
	}

	if r != nil {
		ctx := context.WithValue(r.Context(), supervisorCtxKey{}, false)
		return r.WithContext(ctx), false
	}
	return r, false
}

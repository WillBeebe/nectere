package reviewhttp

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	evnectere "github.com/WillBeebe/eventum/adapter/nectere"
	"github.com/WillBeebe/eventum/contract"
)

var strictJSONOpts = contract.StrictJSONOptions{
	MaxBytes:            MaxJSONBodyBytes,
	MaxDepth:            contract.MaxNestingDepth,
	RejectFloats:        false,
	RequireSafeInt:      false,
	RejectDuplicateKeys: true,
}

// SetSecurityHeaders writes the defensive baseline response headers shared by
// the full server and the dedicated review-only handler.
func SetSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

// WithSecurityHeaders wraps next with SetSecurityHeaders.
func WithSecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetSecurityHeaders(w)
		next.ServeHTTP(w, r)
	})
}

// ValidateToken verifies got against primary and an optional unexpired previous
// token using constant-time comparison. An empty primary token fails closed.
func ValidateToken(got, primary, previous string, previousExpiresAt time.Time) bool {
	if primary == "" {
		return false
	}
	if subtle.ConstantTimeCompare([]byte(got), []byte(primary)) == 1 {
		return true
	}
	return previous != "" && !previousExpiresAt.IsZero() &&
		time.Now().Before(previousExpiresAt) &&
		subtle.ConstantTimeCompare([]byte(got), []byte(previous)) == 1
}

// WriteJSON writes a JSON response with Content-Type: application/json and
// Cache-Control: no-store.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteRawJSON writes pre-encoded JSON bytes with Content-Type: application/json
// and Cache-Control: no-store.
func WriteRawJSON(w http.ResponseWriter, status int, body json.RawMessage) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// DecodeJSONStrict reads a bounded, strict, duplicate-key-free, unknown-field-free
// JSON request body with no trailing data.
func DecodeJSONStrict(r *http.Request, dst any) ([]byte, error) {
	if r == nil || r.Body == nil {
		return nil, errors.New("empty request body")
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, MaxJSONBodyBytes+1))
	if err != nil {
		return nil, errors.New("read body")
	}
	if len(raw) == 0 || len(raw) > MaxJSONBodyBytes {
		return nil, errors.New("invalid body size")
	}
	if err := contract.ValidateStrictJSON(raw, strictJSONOpts); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return nil, err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, errors.New("trailing data")
	}
	return raw, nil
}

// SwarmAllowed reports whether target matches an entry in allowed ("*" matches any).
func SwarmAllowed(allowed []string, target string) bool {
	for _, s := range allowed {
		if s == "*" || subtle.ConstantTimeCompare([]byte(s), []byte(target)) == 1 {
			return true
		}
	}
	return false
}

// HTTPStatusForError maps an Eventum contract error kind/reason to its HTTP status.
func HTTPStatusForError(err error) int {
	switch contract.ErrorKindOf(err) {
	case contract.ErrKindDenied:
		return http.StatusForbidden
	case contract.ErrKindInvalid:
		return http.StatusBadRequest
	case contract.ErrKindConflict:
		return http.StatusConflict
	case contract.ErrKindUnsupported:
		return http.StatusNotImplemented
	case contract.ErrKindPermanent:
		if contract.IsReason(err, contract.ReasonNotFound) {
			return http.StatusNotFound
		}
		return http.StatusUnprocessableEntity
	case contract.ErrKindTransient:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// SanitizePrincipal validates a principal header for Fari decision inputs.
func SanitizePrincipal(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) > 128 {
		return "!"
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] < 0x20 || trimmed[i] > 0x7e {
			return "!"
		}
	}
	return trimmed
}

// SupervisorPolicy exposes the supervisor single-writer mode to GuardAdminReviewRepair.
type SupervisorPolicy interface {
	InProcess() bool
}

// GuardConfig configures the shared outer guard for non-supervisor
// POST /api/review-port/repairs requests.
type GuardConfig struct {
	Port              evnectere.ReviewPort
	AllowedPrincipals map[string][]string
	ValidateToken     func(token string) bool
	Effects           *EffectStore
	Supervisor        SupervisorPolicy
}

// GuardAdminReviewRepair enforces bearer validation, SingleWriterReviewGuard
// (when Supervisor is non-nil), and HandleGuardedAdminReviewRepair on
// POST /api/review-port/repairs before the mux runs. Returns true when a
// response has already been written.
func GuardAdminReviewRepair(w http.ResponseWriter, r *http.Request, cfg GuardConfig) bool {
	if r == nil || r.URL == nil || r.URL.Path != "/api/review-port/repairs" || r.Method != http.MethodPost {
		return false
	}
	kind, bearerTok, hasBearer := strings.Cut(strings.TrimSpace(r.Header.Get("Authorization")), " ")
	if !hasBearer || !strings.EqualFold(kind, "Bearer") || cfg.ValidateToken == nil || !cfg.ValidateToken(strings.TrimSpace(bearerTok)) {
		return false // let registered route handler return 401/503 cleanly
	}
	principal := SanitizePrincipal(r.Header.Get(evnectere.HeaderReviewPrincipal))
	if principal != "" && cfg.Supervisor != nil {
		guardRes, err := SingleWriterReviewGuard(SingleWriterReviewGuardInput{
			HasSupervisor: true,
			InProcess:     cfg.Supervisor.InProcess(),
			Principal:     principal,
			IsMutation:    true,
		})
		if err != nil || guardRes.Value != "allow" {
			WriteError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "single-writer guard forbids caller principal"))
			return true
		}
	}
	return HandleGuardedAdminReviewRepair(w, r, cfg)
}

// HandleGuardedAdminReviewRepair authorizes an admin POST /api/review-port/repairs
// caller against cfg.AllowedPrincipals (checked live at request time) and runs
// ExecuteGuardedReviewRepair. Returns false only when cfg.Port is nil.
func HandleGuardedAdminReviewRepair(w http.ResponseWriter, r *http.Request, cfg GuardConfig) bool {
	if cfg.Port == nil {
		return false
	}
	if len(cfg.AllowedPrincipals) == 0 {
		WriteError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "review port principal allowlist not configured"))
		return true
	}
	principal := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewPrincipal))
	if principal == "" {
		WriteError(w, http.StatusUnauthorized, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "missing principal header"))
		return true
	}
	allowed, ok := cfg.AllowedPrincipals[principal]
	if !ok {
		WriteError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonUnauthorized, "principal not allowlisted"))
		return true
	}
	authorizeSwarm := func(swarmID string) bool {
		if swarmID != "" && !SwarmAllowed(allowed, swarmID) {
			WriteError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch, "principal lacks scope for swarm"))
			return false
		}
		if hdrSwarm := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewSwarmID)); hdrSwarm != "" && swarmID != "" && hdrSwarm != swarmID {
			WriteError(w, http.StatusForbidden, contract.NewError(contract.ErrKindDenied, contract.ReasonAudienceMismatch, "swarm header mismatch"))
			return false
		}
		return true
	}
	ExecuteGuardedReviewRepair(w, r, cfg.Port, cfg.Effects, principal, authorizeSwarm)
	return true
}

// ExecuteGuardedReviewRepair decodes, validates, fences, rate-limits, and
// executes a single RepairPendingSlot request through effects and port.
func ExecuteGuardedReviewRepair(w http.ResponseWriter, r *http.Request, port evnectere.ReviewPort, effects *EffectStore, principal string, authorizeSwarm func(string) bool) {
	if port == nil {
		WriteError(w, http.StatusServiceUnavailable, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "swarm manager unavailable"))
		return
	}
	hdrSwarm := strings.TrimSpace(r.Header.Get(evnectere.HeaderReviewSwarmID))
	if !authorizeSwarm(hdrSwarm) {
		return
	}
	var req evnectere.RepairPendingSlotRequest
	if _, err := DecodeJSONStrict(r, &req); err != nil {
		WriteError(w, http.StatusBadRequest, contract.WrapError(contract.ErrKindInvalid, contract.ReasonUnknownField, "decode repair JSON", err))
		return
	}
	if !authorizeSwarm(req.Scope.SwarmID) {
		return
	}
	req.Scope.CallerPrincipal = principal
	if req.RequestedBy == "" {
		req.RequestedBy = principal
	}
	if err := req.Validate(); err != nil {
		WriteError(w, HTTPStatusForError(err), err)
		return
	}
	canonDig, err := req.CanonicalDigest()
	if err != nil {
		WriteError(w, http.StatusBadRequest, err)
		return
	}
	if effects == nil {
		WriteError(w, http.StatusInternalServerError, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "effect fence failure"))
		return
	}
	fenceKey := "rp:" + req.EffectKey
	fence, fErr := effects.Begin(r.Context(), fenceKey, "review_repair", req.Scope.SwarmID, canonDig)
	if fErr != nil {
		WriteError(w, http.StatusInternalServerError, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "effect fence failure"))
		return
	}
	switch fence.Decision {
	case DecisionConflict:
		WriteError(w, http.StatusConflict, contract.NewError(contract.ErrKindConflict, contract.ReasonReceiptMismatch, "effect_key conflict"))
		return
	case DecisionReplay:
		WriteRawJSON(w, fence.Status, fence.Body)
		return
	case DecisionRateLimited:
		WriteError(w, http.StatusTooManyRequests, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "repair rate limit exceeded"))
		return
	}

	res, rErr := port.RepairPendingSlot(r.Context(), req)
	if rErr != nil {
		effects.AbortPending(fenceKey, canonDig)
		WriteError(w, HTTPStatusForError(rErr), rErr)
		return
	}
	if res.Outcome == evnectere.RepairBlocked {
		// Mirror review_port_repair.go: transient blocked outcome should not lock out retries.
		effects.AbortPending(fenceKey, canonDig)
		WriteJSON(w, http.StatusOK, res)
		return
	}
	body, _ := json.Marshal(res)
	effects.Commit(fenceKey, "review_repair", req.Scope.SwarmID, canonDig, http.StatusOK, body)
	WriteRawJSON(w, http.StatusOK, body)
}

// HandlerConfig configures a standalone guarded review-only HTTP handler.
type HandlerConfig struct {
	Port              evnectere.ReviewPort
	BearerToken       string
	AllowedPrincipals map[string][]string
	ValidateToken     func(token string) bool
	Effects           *EffectStore
	Supervisor        SupervisorPolicy
}

// NewHandler constructs a dedicated review-only http.Handler mounting only the
// five /api/review-port/* routes wrapped by SetSecurityHeaders and
// GuardAdminReviewRepair. The returned close function is idempotent, does not
// close cfg.Port, and causes subsequent requests to this handler to fail closed
// with HTTP 503.
func NewHandler(cfg HandlerConfig) (http.Handler, func()) {
	mux := http.NewServeMux()
	Register(mux, Config{
		Port:              cfg.Port,
		BearerToken:       cfg.BearerToken,
		AllowedPrincipals: cfg.AllowedPrincipals,
		ValidateToken:     cfg.ValidateToken,
	})
	guardCfg := GuardConfig{
		Port:              cfg.Port,
		AllowedPrincipals: cfg.AllowedPrincipals,
		ValidateToken:     cfg.ValidateToken,
		Effects:           cfg.Effects,
		Supervisor:        cfg.Supervisor,
	}
	var closed atomic.Bool
	closeFn := func() {
		closed.Store(true)
	}
	h := WithSecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if closed.Load() {
			WriteError(w, http.StatusServiceUnavailable, contract.NewError(contract.ErrKindTransient, contract.ReasonDispatchUnknown, "review port handler closed"))
			return
		}
		if GuardAdminReviewRepair(w, r, guardCfg) {
			return
		}
		mux.ServeHTTP(w, r)
	}))
	return h, closeFn
}

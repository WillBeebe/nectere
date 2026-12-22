package commons

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

const (
	headerCallerKind = "X-Nectere-Caller"
	headerRunnerID   = "X-Nectere-Runner-ID"
	maxRPCBodyBytes  = 4 << 20
)

// PeerAuthorizer validates OS-verified local Unix peer credentials alongside
// the declared CallerKind and runner identity.
type PeerAuthorizer interface {
	AuthorizePeer(creds PeerCredentials, caller contract.CallerKind, runnerID string) error
}

// SameUIDPeerAuthorizer enforces same-UID OS peer credentials and valid caller
// identity on the private local Unix socket (Revision 5 §3:166).
type SameUIDPeerAuthorizer struct {
	AllowedUID int
}

// AuthorizePeer rejects unverified or mismatched UIDs and invalid runner IDs.
func (a SameUIDPeerAuthorizer) AuthorizePeer(creds PeerCredentials, caller contract.CallerKind, runnerID string) error {
	if !creds.Verified {
		return fmt.Errorf("%w: %w: peer credentials unverified", contract.ErrAuthorityDenied, ErrPeerUnauthorized)
	}
	if int(creds.UID) != a.AllowedUID {
		return fmt.Errorf("%w: %w: peer uid %d != allowed uid %d", contract.ErrAuthorityDenied, ErrPeerUnauthorized, creds.UID, a.AllowedUID)
	}
	switch caller {
	case contract.CallerRunner:
		if strings.TrimSpace(runnerID) == "" {
			return fmt.Errorf("%w: runner caller requires %s header", contract.ErrAuthorityDenied, headerRunnerID)
		}
	case contract.CallerSupervisor, contract.CallerPoolOwner, contract.CallerObserver, contract.CallerOptimizer, contract.CallerMemoria:
	default:
		return fmt.Errorf("%w: unknown caller kind %q", contract.ErrAuthorityDenied, caller)
	}
	return nil
}

type peerCredsCtxKey struct{}

// LocalServer exposes a single local Service over a private 0600 Unix-domain
// socket with OS peer credential enforcement so multiple independent local
// runners and the trusted supervisor share one pool owner without any network
// listener or live daemon dependency.
type LocalServer struct {
	mu         sync.Mutex
	socketPath string
	svc        *Service
	authz      PeerAuthorizer
	listener   net.Listener
	httpSrv    *http.Server
	closed     bool
	serveDone  chan struct{}
}

// ListenLocal binds a private Unix-domain socket at socketPath serving svc.
// svc must already hold the exclusive pool database lock.
func ListenLocal(socketPath string, svc *Service, authz PeerAuthorizer) (*LocalServer, error) {
	if svc == nil {
		return nil, fmt.Errorf("%w: service is required", ErrInvalidConfig)
	}
	svc.mu.Lock()
	isClosed := svc.closed
	svc.mu.Unlock()
	if isClosed {
		return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, ErrOwnerClosed)
	}
	cleanSock := filepath.Clean(strings.TrimSpace(socketPath))
	if cleanSock == "" || cleanSock == "." || strings.IndexByte(socketPath, 0) >= 0 {
		return nil, fmt.Errorf("%w: invalid socket path %q", ErrInvalidConfig, socketPath)
	}
	if err := os.MkdirAll(filepath.Dir(cleanSock), 0o700); err != nil {
		return nil, fmt.Errorf("create socket directory: %w", err)
	}
	if fi, err := os.Lstat(cleanSock); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%w: %s exists and is not a socket", ErrInvalidConfig, cleanSock)
		}
		if err := os.Remove(cleanSock); err != nil {
			return nil, fmt.Errorf("remove stale socket %s: %w", cleanSock, err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat socket path %s: %w", cleanSock, err)
	}

	if authz == nil {
		authz = SameUIDPeerAuthorizer{AllowedUID: os.Getuid()}
	}

	ln, err := net.Listen("unix", cleanSock)
	if err != nil {
		return nil, fmt.Errorf("listen unix socket %s: %w", cleanSock, err)
	}
	if err := os.Chmod(cleanSock, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(cleanSock)
		return nil, fmt.Errorf("chmod unix socket %s: %w", cleanSock, err)
	}

	s := &LocalServer{
		socketPath: cleanSock,
		svc:        svc,
		authz:      authz,
		listener:   ln,
		serveDone:  make(chan struct{}),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/submit", s.handleSubmit)
	mux.HandleFunc("/v1/demand", s.handlePublishDemand)
	mux.HandleFunc("/v1/watch", s.handleWatch)
	mux.HandleFunc("/v1/cancel", s.handleCancel)
	mux.HandleFunc("/v1/authorize_start", s.handleAuthorizeStart)
	mux.HandleFunc("/v1/report_scope_state", s.handleReportScopeState)
	mux.HandleFunc("/v1/close_hold", s.handleCloseHold)
	mux.HandleFunc("/v1/status", s.handleStatus)
	mux.HandleFunc("/v1/storage_stats", s.handleStorageStats)

	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			creds, _ := extractUnixPeerCreds(c)
			return context.WithValue(ctx, peerCredsCtxKey{}, creds)
		},
	}

	go func() {
		defer close(s.serveDone)
		_ = s.httpSrv.Serve(ln)
	}()

	return s, nil
}

// SocketPath returns the bound Unix domain socket path.
func (s *LocalServer) SocketPath() string {
	return s.socketPath
}

// Close gracefully stops the Unix-domain RPC server and unlinks its socket file.
func (s *LocalServer) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	err := s.httpSrv.Shutdown(ctx)
	<-s.serveDone
	_ = os.Remove(s.socketPath)
	return err
}

type rpcResponse[T any] struct {
	Result       T      `json:"result,omitempty"`
	ErrorCode    string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
}

type rpcWatchReq struct {
	PoolID   string `json:"pool_id"`
	SinceSeq uint64 `json:"since_seq"`
}

type rpcCancelReq struct {
	Auth   contract.CallerAuthority `json:"auth"`
	Key    contract.ExecutionKey    `json:"key"`
	Reason contract.ReasonCode      `json:"reason"`
}

func (s *LocalServer) authenticate(r *http.Request, op contract.AuthorityOperation) (contract.CallerKind, string, error) {
	creds, _ := r.Context().Value(peerCredsCtxKey{}).(PeerCredentials)
	caller := contract.CallerKind(strings.TrimSpace(r.Header.Get(headerCallerKind)))
	runnerID := strings.TrimSpace(r.Header.Get(headerRunnerID))
	if err := s.authz.AuthorizePeer(creds, caller, runnerID); err != nil {
		return "", "", err
	}
	if err := contract.CheckCallerAuthority(caller, op); err != nil {
		return "", "", err
	}
	return caller, runnerID, nil
}

func decodeJSONBody(r *http.Request, dst any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, maxRPCBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: decode rpc body: %v", contract.ErrInvalidEvent, err)
	}
	return nil
}

func writeRPCResponse[T any](w http.ResponseWriter, res T, err error) {
	w.Header().Set("Content-Type", "application/json")
	env := rpcResponse[T]{Result: res}
	status := http.StatusOK
	if err != nil {
		env.ErrorCode = encodeSentinelCode(err)
		env.ErrorMessage = err.Error()
		status = httpStatusForError(err)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(env)
}

func (s *LocalServer) handleSubmit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	caller, runnerID, err := s.authenticate(r, contract.OpSubmit)
	if err != nil {
		writeRPCResponse(w, contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonAuthorityExceeded}, err)
		return
	}
	var req contract.ExecutionRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeRPCResponse(w, contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonImpossibleProfile}, err)
		return
	}
	if caller == contract.CallerRunner && req.Key.Authority.RunnerID != runnerID {
		writeRPCResponse(w, contract.SubmitReceipt{Status: contract.SubmitDenied, Reason: contract.ReasonAuthorityExceeded},
			fmt.Errorf("%w: authenticated runner %q cannot submit for runner %q", contract.ErrAuthorityDenied, runnerID, req.Key.Authority.RunnerID))
		return
	}
	rec, err := s.svc.Submit(r.Context(), req)
	writeRPCResponse(w, rec, err)
}

func (s *LocalServer) handlePublishDemand(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, _, err := s.authenticate(r, contract.OpPublishDemand); err != nil {
		writeRPCResponse(w, contract.DemandRevisionOutcome{}, err)
		return
	}
	var spec contract.DemandSpec
	if err := decodeJSONBody(r, &spec); err != nil {
		writeRPCResponse(w, contract.DemandRevisionOutcome{}, err)
		return
	}
	out, err := s.svc.PublishDemand(r.Context(), spec)
	writeRPCResponse(w, out, err)
}

func (s *LocalServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, _, err := s.authenticate(r, contract.OpWatch); err != nil {
		writeRPCResponse(w, contract.WatchBatch{}, err)
		return
	}
	var req rpcWatchReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeRPCResponse(w, contract.WatchBatch{}, err)
		return
	}
	batch, err := s.svc.Watch(r.Context(), req.PoolID, req.SinceSeq)
	writeRPCResponse(w, batch, err)
}

func (s *LocalServer) handleCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	caller, runnerID, err := s.authenticate(r, contract.OpCancel)
	if err != nil {
		writeRPCResponse(w, contract.CancelReceipt{}, err)
		return
	}
	var req rpcCancelReq
	if err := decodeJSONBody(r, &req); err != nil {
		writeRPCResponse(w, contract.CancelReceipt{}, err)
		return
	}
	if caller == contract.CallerRunner {
		if req.Auth.RunnerID != runnerID {
			writeRPCResponse(w, contract.CancelReceipt{},
				fmt.Errorf("%w: authenticated runner %q cannot cancel as %q", contract.ErrAuthorityDenied, runnerID, req.Auth.RunnerID))
			return
		}
		if req.Key.Authority.RunnerID != runnerID {
			writeRPCResponse(w, contract.CancelReceipt{},
				fmt.Errorf("%w: authenticated runner %q cannot cancel key owned by %q", contract.ErrAuthorityDenied, runnerID, req.Key.Authority.RunnerID))
			return
		}
		rec, err := s.svc.Cancel(r.Context(), req.Auth, req.Key, req.Reason)
		writeRPCResponse(w, rec, err)
		return
	}
	rec, err := s.svc.CancelAsOwner(r.Context(), caller, req.Key, req.Reason)
	writeRPCResponse(w, rec, err)
}

func (s *LocalServer) handleAuthorizeStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	caller, _, err := s.authenticate(r, contract.OpConsumeStart)
	if err != nil {
		writeRPCResponse(w, contract.StartAuthorization{Authorized: false, Reason: contract.ReasonAuthorityExceeded}, err)
		return
	}
	var req contract.StartAuthorizationRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeRPCResponse(w, contract.StartAuthorization{Authorized: false, Reason: contract.ReasonStaleAuthority}, err)
		return
	}
	req.Caller = caller
	auth, err := s.svc.AuthorizeStart(r.Context(), req)
	writeRPCResponse(w, auth, err)
}

func (s *LocalServer) handleReportScopeState(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	caller, _, err := s.authenticate(r, contract.OpReportScopeState)
	if err != nil {
		writeRPCResponse(w, struct{}{}, err)
		return
	}
	var upd contract.ScopeStateUpdate
	if err := decodeJSONBody(r, &upd); err != nil {
		writeRPCResponse(w, struct{}{}, err)
		return
	}
	upd.Caller = caller
	err = s.svc.ReportScopeState(r.Context(), upd)
	writeRPCResponse(w, struct{}{}, err)
}

func (s *LocalServer) handleCloseHold(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	caller, _, err := s.authenticate(r, contract.OpCloseHold)
	if err != nil {
		writeRPCResponse(w, contract.TerminalReceipt{}, err)
		return
	}
	var req contract.CloseHoldRequest
	if err := decodeJSONBody(r, &req); err != nil {
		writeRPCResponse(w, contract.TerminalReceipt{}, err)
		return
	}
	req.Caller = caller
	rcpt, err := s.svc.CloseHold(r.Context(), req)
	writeRPCResponse(w, rcpt, err)
}

func (s *LocalServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, _, err := s.authenticate(r, contract.OpReadStatus); err != nil {
		writeRPCResponse(w, contract.PoolStatusSnapshot{}, err)
		return
	}
	snap, err := s.svc.Status(r.Context())
	writeRPCResponse(w, snap, err)
}

func (s *LocalServer) handleStorageStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if _, _, err := s.authenticate(r, contract.OpReadStatus); err != nil {
		writeRPCResponse(w, StorageStats{}, err)
		return
	}
	stats, err := s.svc.StorageStats(r.Context())
	writeRPCResponse(w, stats, err)
}

var _ contract.PoolOwner = (*LocalClient)(nil)

// LocalClient implements contract.PoolOwner over a LocalServer Unix-domain socket.
type LocalClient struct {
	socketPath string
	caller     contract.CallerKind
	runnerID   string
	httpClient *http.Client
}

// DialLocalClient constructs a LocalClient talking to socketPath as caller/runnerID.
func DialLocalClient(socketPath string, caller contract.CallerKind, runnerID string) *LocalClient {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socketPath)
		},
	}
	return &LocalClient{
		socketPath: socketPath,
		caller:     caller,
		runnerID:   runnerID,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   30 * time.Second,
		},
	}
}

// CloseIdleConnections closes cached Unix socket connections on the client.
func (c *LocalClient) CloseIdleConnections() {
	c.httpClient.CloseIdleConnections()
}

func (c *LocalClient) Submit(ctx context.Context, req contract.ExecutionRequest) (contract.SubmitReceipt, error) {
	return doRPCCall[contract.SubmitReceipt](ctx, c, http.MethodPost, "/v1/submit", req)
}

func (c *LocalClient) PublishDemand(ctx context.Context, spec contract.DemandSpec) (contract.DemandRevisionOutcome, error) {
	return doRPCCall[contract.DemandRevisionOutcome](ctx, c, http.MethodPost, "/v1/demand", spec)
}

func (c *LocalClient) Watch(ctx context.Context, poolID string, sinceSeq uint64) (contract.WatchBatch, error) {
	return doRPCCall[contract.WatchBatch](ctx, c, http.MethodPost, "/v1/watch", rpcWatchReq{PoolID: poolID, SinceSeq: sinceSeq})
}

func (c *LocalClient) Cancel(ctx context.Context, auth contract.CallerAuthority, key contract.ExecutionKey, reason contract.ReasonCode) (contract.CancelReceipt, error) {
	return doRPCCall[contract.CancelReceipt](ctx, c, http.MethodPost, "/v1/cancel", rpcCancelReq{Auth: auth, Key: key, Reason: reason})
}

func (c *LocalClient) AuthorizeStart(ctx context.Context, req contract.StartAuthorizationRequest) (contract.StartAuthorization, error) {
	return doRPCCall[contract.StartAuthorization](ctx, c, http.MethodPost, "/v1/authorize_start", req)
}

func (c *LocalClient) ReportScopeState(ctx context.Context, update contract.ScopeStateUpdate) error {
	_, err := doRPCCall[struct{}](ctx, c, http.MethodPost, "/v1/report_scope_state", update)
	return err
}

func (c *LocalClient) CloseHold(ctx context.Context, req contract.CloseHoldRequest) (contract.TerminalReceipt, error) {
	return doRPCCall[contract.TerminalReceipt](ctx, c, http.MethodPost, "/v1/close_hold", req)
}

func (c *LocalClient) Status(ctx context.Context) (contract.PoolStatusSnapshot, error) {
	return doRPCCall[contract.PoolStatusSnapshot](ctx, c, http.MethodGet, "/v1/status", nil)
}

// StorageStats fetches bounded storage metrics from the local pool owner.
func (c *LocalClient) StorageStats(ctx context.Context) (StorageStats, error) {
	return doRPCCall[StorageStats](ctx, c, http.MethodGet, "/v1/storage_stats", nil)
}

func doRPCCall[T any](ctx context.Context, c *LocalClient, method, path string, body any) (T, error) {
	var zero T
	if ctx == nil {
		ctx = context.Background()
	}
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return zero, err
		}
		reader = bytes.NewReader(b)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, "http://commons.local"+path, reader)
	if err != nil {
		return zero, err
	}
	httpReq.Header.Set(headerCallerKind, string(c.caller))
	if c.runnerID != "" {
		httpReq.Header.Set(headerRunnerID, c.runnerID)
	}
	if body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return zero, fmt.Errorf("%w: local rpc %s: %v", contract.ErrOwnerUnavailable, path, err)
	}
	defer resp.Body.Close()

	var env rpcResponse[T]
	if decErr := json.NewDecoder(io.LimitReader(resp.Body, maxRPCBodyBytes)).Decode(&env); decErr != nil {
		return zero, fmt.Errorf("%w: decode rpc %s response: %v", contract.ErrOwnerUnavailable, path, decErr)
	}
	if env.ErrorCode != "" {
		return env.Result, decodeSentinelError(env.ErrorCode, env.ErrorMessage)
	}
	return env.Result, nil
}

func encodeSentinelCode(err error) string {
	switch {
	case errors.Is(err, ErrPeerUnauthorized):
		return "peer_unauthorized"
	case errors.Is(err, contract.ErrAuthorityDenied):
		return "authority_denied"
	case errors.Is(err, ErrTerminalReplay):
		return "terminal_replay"
	case errors.Is(err, contract.ErrRebootInvalidated):
		return "reboot_invalidated"
	case errors.Is(err, contract.ErrClockJumpDetected):
		return "clock_jump"
	case errors.Is(err, contract.ErrLaunchGateSealed):
		return "launch_gate_sealed"
	case errors.Is(err, contract.ErrRequestConflict):
		return "request_conflict"
	case errors.Is(err, contract.ErrStaleDemandRevision):
		return "stale_demand_revision"
	case errors.Is(err, contract.ErrStaleAuthority):
		return "stale_authority"
	case errors.Is(err, contract.ErrScopeNotEmpty):
		return "scope_not_empty"
	case errors.Is(err, contract.ErrIllegalTransition):
		return "illegal_transition"
	case errors.Is(err, ErrStorageHighWater):
		return "storage_high_water"
	case errors.Is(err, ErrStorageFailure):
		return "storage_failure"
	case errors.Is(err, contract.ErrPoolCordoned):
		return "pool_cordoned"
	case errors.Is(err, ErrDeviceMappingAmbiguous):
		return "device_mapping_ambiguous"
	case errors.Is(err, ErrDeviceMappingMismatch):
		return "device_mapping_mismatch"
	case errors.Is(err, contract.ErrInvalidGrant):
		return "invalid_grant"
	case errors.Is(err, contract.ErrInvalidProfile):
		return "invalid_profile"
	case errors.Is(err, contract.ErrInvalidExecutionKey):
		return "invalid_execution_key"
	case errors.Is(err, contract.ErrInvalidReceipt):
		return "invalid_receipt"
	case errors.Is(err, contract.ErrIncompatibleSchema):
		return "incompatible_schema"
	case errors.Is(err, ErrPoolMismatch):
		return "pool_mismatch"
	case errors.Is(err, ErrIncarnationMismatch):
		return "incarnation_mismatch"
	case errors.Is(err, contract.ErrOwnerUnavailable):
		return "owner_unavailable"
	default:
		return "internal_error"
	}
}

func decodeSentinelError(code, msg string) error {
	switch code {
	case "peer_unauthorized":
		return fmt.Errorf("%w: %w: %s", contract.ErrAuthorityDenied, ErrPeerUnauthorized, msg)
	case "authority_denied":
		return fmt.Errorf("%w: %s", contract.ErrAuthorityDenied, msg)
	case "terminal_replay":
		return fmt.Errorf("%w: %w: %s", contract.ErrStaleAuthority, ErrTerminalReplay, msg)
	case "reboot_invalidated":
		return fmt.Errorf("%w: %s", contract.ErrRebootInvalidated, msg)
	case "clock_jump":
		return fmt.Errorf("%w: %s", contract.ErrClockJumpDetected, msg)
	case "launch_gate_sealed":
		return fmt.Errorf("%w: %s", contract.ErrLaunchGateSealed, msg)
	case "request_conflict":
		return fmt.Errorf("%w: %s", contract.ErrRequestConflict, msg)
	case "stale_demand_revision":
		return fmt.Errorf("%w: %s", contract.ErrStaleDemandRevision, msg)
	case "stale_authority":
		return fmt.Errorf("%w: %s", contract.ErrStaleAuthority, msg)
	case "scope_not_empty":
		return fmt.Errorf("%w: %s", contract.ErrScopeNotEmpty, msg)
	case "illegal_transition":
		return fmt.Errorf("%w: %s", contract.ErrIllegalTransition, msg)
	case "storage_high_water":
		return fmt.Errorf("%w: %w: %s", contract.ErrPoolCordoned, ErrStorageHighWater, msg)
	case "storage_failure":
		return fmt.Errorf("%w: %s", ErrStorageFailure, msg)
	case "pool_cordoned":
		return fmt.Errorf("%w: %s", contract.ErrPoolCordoned, msg)
	case "device_mapping_ambiguous":
		return fmt.Errorf("%w: %w: %s", contract.ErrInvalidGrant, ErrDeviceMappingAmbiguous, msg)
	case "device_mapping_mismatch":
		return fmt.Errorf("%w: %w: %s", ErrInvalidConfig, ErrDeviceMappingMismatch, msg)
	case "invalid_grant":
		return fmt.Errorf("%w: %s", contract.ErrInvalidGrant, msg)
	case "invalid_profile":
		return fmt.Errorf("%w: %s", contract.ErrInvalidProfile, msg)
	case "invalid_execution_key":
		return fmt.Errorf("%w: %s", contract.ErrInvalidExecutionKey, msg)
	case "invalid_receipt":
		return fmt.Errorf("%w: %s", contract.ErrInvalidReceipt, msg)
	case "incompatible_schema":
		return fmt.Errorf("%w: %s", contract.ErrIncompatibleSchema, msg)
	case "pool_mismatch":
		return fmt.Errorf("%w: %s", ErrPoolMismatch, msg)
	case "incarnation_mismatch":
		return fmt.Errorf("%w: %s", ErrIncarnationMismatch, msg)
	case "owner_unavailable":
		return fmt.Errorf("%w: %s", contract.ErrOwnerUnavailable, msg)
	default:
		return errors.New(msg)
	}
}

func httpStatusForError(err error) int {
	switch {
	case errors.Is(err, contract.ErrAuthorityDenied), errors.Is(err, ErrPeerUnauthorized):
		return http.StatusForbidden
	case errors.Is(err, contract.ErrRequestConflict), errors.Is(err, contract.ErrStaleAuthority),
		errors.Is(err, contract.ErrStaleDemandRevision), errors.Is(err, contract.ErrLaunchGateSealed),
		errors.Is(err, contract.ErrScopeNotEmpty), errors.Is(err, contract.ErrIllegalTransition),
		errors.Is(err, contract.ErrRebootInvalidated):
		return http.StatusConflict
	case errors.Is(err, contract.ErrInvalidProfile), errors.Is(err, contract.ErrInvalidExecutionKey),
		errors.Is(err, contract.ErrInvalidReceipt), errors.Is(err, contract.ErrIncompatibleSchema),
		errors.Is(err, contract.ErrInvalidEvent), errors.Is(err, contract.ErrInvalidDecision),
		errors.Is(err, contract.ErrInvalidGrant), errors.Is(err, ErrDeviceMappingAmbiguous),
		errors.Is(err, ErrDeviceMappingMismatch):
		return http.StatusBadRequest
	case errors.Is(err, contract.ErrPoolCordoned), errors.Is(err, contract.ErrOwnerUnavailable),
		errors.Is(err, ErrStorageFailure), errors.Is(err, ErrStorageHighWater):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

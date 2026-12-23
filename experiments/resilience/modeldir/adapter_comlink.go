package modeldir

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/WillBeebe/nexum/v3/circuit"
)

const (
	// ComlinkInvokeSchemaV1 identifies a signed Comlink remote model invocation request.
	ComlinkInvokeSchemaV1 = "modeldir.comlink.invoke/v1"
	// ComlinkReplySchemaV1 identifies a signed Comlink remote model reply envelope.
	ComlinkReplySchemaV1 = "modeldir.comlink.reply/v1"

	comlinkInvokeDomain = "modeldir.comlink.invoke.v1\x00"
	comlinkReplyDomain  = "modeldir.comlink.reply.v1\x00"

	defaultComlinkMaxBodyBytes int64 = 2 << 20 // 2 MiB
	defaultComlinkHTTPTimeout        = 30 * time.Second
)

// RemoteInvocationEnvelope wraps an Invocation with anti-replay nonce and optional
// Comlink caller authentication.
type RemoteInvocationEnvelope struct {
	Schema           string              `json:"schema"`
	Nonce            string              `json:"nonce"`
	IssuedAt         time.Time           `json:"issued_at"`
	ModelID          string              `json:"model_id"`
	CardDigest       string              `json:"card_digest,omitempty"`
	Invocation       Invocation          `json:"invocation"`
	InputDigest      string              `json:"input_digest"`
	CallerCredential *circuit.Credential `json:"caller_credential,omitempty"`
	CallerSignature  []byte              `json:"caller_signature,omitempty"`
}

// RemoteReplyEnvelope wraps an AttestedReply with the remote Comlink peer's
// credential and Ed25519 signature over nonce, digests, and reply fields.
type RemoteReplyEnvelope struct {
	Schema         string             `json:"schema"`
	Nonce          string             `json:"nonce"`
	ModelID        string             `json:"model_id"`
	CardDigest     string             `json:"card_digest,omitempty"`
	InputDigest    string             `json:"input_digest"`
	Reply          AttestedReply      `json:"reply"`
	PeerCredential circuit.Credential `json:"peer_credential"`
	Signature      []byte             `json:"signature"`
}

// RemoteTransport sends a RemoteInvocationEnvelope to a remote Comlink peer.
type RemoteTransport interface {
	InvokeRemote(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error)
}

// ComlinkRemoteConfig configures ComlinkRemoteAdapter with expected peer identity
// pinning and optional caller identity signing.
type ComlinkRemoteConfig struct {
	ModelID            string
	Provider           string
	CardDigest         string
	ExpectedCredential circuit.Credential
	ComlinkMotherRoots map[string]string
	CallerIdentity     *circuit.Identity
	CallerCredential   *circuit.Credential
	Transport          RemoteTransport
	Pricing            Pricing
	MaxReplySkew       time.Duration
	Clock              func() time.Time
}

// ComlinkRemoteAdapter invokes a remote model over RemoteTransport and performs
// fail-closed Comlink peer credential and Ed25519 signature verification.
type ComlinkRemoteAdapter struct {
	cfg   ComlinkRemoteConfig
	clock func() time.Time
}

// NewComlinkRemoteAdapter validates cfg and builds a ComlinkRemoteAdapter.
func NewComlinkRemoteAdapter(cfg ComlinkRemoteConfig) (*ComlinkRemoteAdapter, error) {
	if cfg.Transport == nil {
		return nil, fmt.Errorf("%w: nil RemoteTransport", ErrInvalidRemotePeer)
	}
	if err := cfg.ExpectedCredential.Verify(); err != nil {
		return nil, fmt.Errorf("%w: invalid expected_credential: %v", ErrInvalidRemotePeer, err)
	}
	if len(cfg.ComlinkMotherRoots) > 0 {
		if err := cfg.ExpectedCredential.Admitted(cfg.ComlinkMotherRoots); err != nil {
			return nil, fmt.Errorf("%w: expected_credential mother not admitted", ErrInvalidRemotePeer)
		}
	}
	if cfg.CallerIdentity != nil || cfg.CallerCredential != nil {
		if cfg.CallerIdentity == nil || cfg.CallerCredential == nil {
			return nil, fmt.Errorf("%w: caller_identity and caller_credential must both be set", ErrInvalidComlinkBinding)
		}
		if err := cfg.CallerCredential.Verify(); err != nil {
			return nil, fmt.Errorf("%w: invalid caller_credential: %v", ErrInvalidComlinkBinding, err)
		}
		pub, err := cfg.CallerIdentity.Public()
		if err != nil || !bytes.Equal(pub.Signing, cfg.CallerCredential.Owner.Signing) {
			return nil, fmt.Errorf("%w: caller_identity does not match caller_credential", ErrInvalidComlinkBinding)
		}
	}
	if err := cfg.Pricing.Validate(); err != nil {
		return nil, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	cp := cfg
	cp.ModelID = strings.TrimSpace(cfg.ModelID)
	cp.Provider = strings.TrimSpace(cfg.Provider)
	if len(cfg.ComlinkMotherRoots) > 0 {
		cp.ComlinkMotherRoots = make(map[string]string, len(cfg.ComlinkMotherRoots))
		for k, v := range cfg.ComlinkMotherRoots {
			cp.ComlinkMotherRoots[k] = v
		}
	}
	return &ComlinkRemoteAdapter{
		cfg:   cp,
		clock: clock,
	}, nil
}

// Invoke sends inv over RemoteTransport and verifies the signed Comlink peer reply.
func (a *ComlinkRemoteAdapter) Invoke(ctx context.Context, inv Invocation) (AttestedReply, error) {
	if ctx == nil {
		return AttestedReply{}, fmt.Errorf("%w: nil context", ErrInvalidInvocation)
	}
	if err := ctx.Err(); err != nil {
		return AttestedReply{}, err
	}
	invCopy := inv.Clone()
	if err := invCopy.Validate(); err != nil {
		return AttestedReply{}, err
	}
	if a.cfg.ModelID != "" && invCopy.ModelID != "" && invCopy.ModelID != a.cfg.ModelID {
		return AttestedReply{}, fmt.Errorf("%w: invocation model_id %q != adapter %q", ErrInvalidInvocation, invCopy.ModelID, a.cfg.ModelID)
	}
	inDig, err := InputDigest(invCopy)
	if err != nil {
		return AttestedReply{}, err
	}
	nonce, err := randomHexNonce(16)
	if err != nil {
		return AttestedReply{}, err
	}

	start := a.clock().UTC()
	reqEnv := RemoteInvocationEnvelope{
		Schema:      ComlinkInvokeSchemaV1,
		Nonce:       nonce,
		IssuedAt:    start,
		ModelID:     firstNonEmpty(invCopy.ModelID, a.cfg.ModelID),
		CardDigest:  a.cfg.CardDigest,
		Invocation:  invCopy,
		InputDigest: inDig,
	}
	if a.cfg.CallerIdentity != nil {
		credCopy := *a.cfg.CallerCredential
		reqEnv.CallerCredential = &credCopy
		reqEnv.CallerSignature = ed25519.Sign(a.cfg.CallerIdentity.Signing, canonicalRemoteInvokeBytes(reqEnv))
	}

	respEnv, err := a.cfg.Transport.InvokeRemote(ctx, reqEnv)
	if err != nil {
		return AttestedReply{}, err
	}
	if err := a.verifyRemoteReply(invCopy, inDig, reqEnv, respEnv); err != nil {
		return AttestedReply{}, err
	}

	reply := respEnv.Reply.Clone()
	if reply.Latency == 0 {
		reply.Latency = a.clock().UTC().Sub(start)
	}
	return reply, nil
}

func (a *ComlinkRemoteAdapter) verifyRemoteReply(inv Invocation, inDig string, req RemoteInvocationEnvelope, resp RemoteReplyEnvelope) error {
	if resp.Schema != ComlinkReplySchemaV1 {
		return fmt.Errorf("%w: invalid reply schema %q", ErrInvalidRemotePeer, resp.Schema)
	}
	if resp.Nonce == "" || resp.Nonce != req.Nonce {
		return fmt.Errorf("%w: reply nonce %q != request nonce %q", ErrInvalidRemotePeer, resp.Nonce, req.Nonce)
	}
	if req.ModelID != "" && resp.ModelID != req.ModelID {
		return fmt.Errorf("%w: reply model_id %q != request %q", ErrInvalidRemotePeer, resp.ModelID, req.ModelID)
	}
	if a.cfg.CardDigest != "" && resp.CardDigest != a.cfg.CardDigest {
		return fmt.Errorf("%w: reply card_digest %q != expected %q", ErrInvalidRemotePeer, resp.CardDigest, a.cfg.CardDigest)
	}
	if resp.InputDigest != inDig {
		return fmt.Errorf("%w: reply envelope input_digest %q != %q", ErrDigestMismatch, resp.InputDigest, inDig)
	}
	if err := resp.PeerCredential.Verify(); err != nil {
		return fmt.Errorf("%w: peer credential invalid: %v", ErrInvalidRemotePeer, err)
	}
	if len(a.cfg.ComlinkMotherRoots) > 0 {
		if err := resp.PeerCredential.Admitted(a.cfg.ComlinkMotherRoots); err != nil {
			return fmt.Errorf("%w: peer mother key not admitted", ErrInvalidRemotePeer)
		}
	}
	exp := a.cfg.ExpectedCredential
	if resp.PeerCredential.Number != exp.Number ||
		!bytes.Equal(resp.PeerCredential.Owner.Signing, exp.Owner.Signing) ||
		!bytes.Equal(resp.PeerCredential.Mother, exp.Mother) {
		return fmt.Errorf("%w: peer credential does not match expected remote peer", ErrInvalidRemotePeer)
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid remote signature length %d", ErrInvalidRemotePeer, len(resp.Signature))
	}
	if !ed25519.Verify(exp.Owner.Signing, canonicalRemoteReplyBytes(resp), resp.Signature) {
		return fmt.Errorf("%w: Ed25519 signature verification failed", ErrInvalidRemotePeer)
	}
	if resp.Reply.PeerNumber != exp.Number {
		return fmt.Errorf("%w: reply peer_number %q != %q", ErrInvalidRemotePeer, resp.Reply.PeerNumber, exp.Number)
	}
	if req.ModelID != "" && resp.Reply.ModelID != req.ModelID {
		return fmt.Errorf("%w: reply.model_id %q != %q", ErrInvalidRemotePeer, resp.Reply.ModelID, req.ModelID)
	}
	if a.cfg.Provider != "" && resp.Reply.Provider != a.cfg.Provider {
		return fmt.Errorf("%w: reply.provider %q != %q", ErrInvalidRemotePeer, resp.Reply.Provider, a.cfg.Provider)
	}
	if a.cfg.CardDigest != "" && resp.Reply.CardDigest != a.cfg.CardDigest {
		return fmt.Errorf("%w: reply.card_digest %q != %q", ErrDigestMismatch, resp.Reply.CardDigest, a.cfg.CardDigest)
	}
	if err := VerifyReplyDigests(inv, resp.Reply); err != nil {
		return err
	}
	if a.cfg.MaxReplySkew > 0 {
		now := a.clock().UTC()
		diff := now.Sub(resp.Reply.IssuedAt.UTC())
		if diff < 0 {
			diff = -diff
		}
		if diff > a.cfg.MaxReplySkew {
			return fmt.Errorf("%w: reply timestamp skew %s exceeds %s", ErrInvalidRemotePeer, diff, a.cfg.MaxReplySkew)
		}
	}
	return nil
}

// ComlinkHTTPConfig configures ComlinkHTTPTransport.
type ComlinkHTTPConfig struct {
	Endpoint         string
	HTTPClient       *http.Client
	MaxRequestBytes  int64
	MaxResponseBytes int64
	RequireLoopback  bool
}

// ComlinkHTTPTransport implements RemoteTransport over stdlib net/http.
type ComlinkHTTPTransport struct {
	endpoint         string
	client           *http.Client
	maxRequestBytes  int64
	maxResponseBytes int64
}

// NewComlinkHTTPTransport builds a ComlinkHTTPTransport from cfg.
func NewComlinkHTTPTransport(cfg ComlinkHTTPConfig) (*ComlinkHTTPTransport, error) {
	u, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid comlink endpoint %q", ErrInvalidInvocation, cfg.Endpoint)
	}
	if cfg.RequireLoopback && !isLoopbackHost(u.Hostname()) {
		return nil, fmt.Errorf("%w: host %q is not loopback", ErrNonLoopbackEndpoint, u.Hostname())
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{
			Timeout: defaultComlinkHTTPTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	maxReq := cfg.MaxRequestBytes
	if maxReq <= 0 {
		maxReq = defaultComlinkMaxBodyBytes
	}
	maxResp := cfg.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = defaultComlinkMaxBodyBytes
	}
	return &ComlinkHTTPTransport{
		endpoint:         u.String(),
		client:           client,
		maxRequestBytes:  maxReq,
		maxResponseBytes: maxResp,
	}, nil
}

// NewLoopbackComlinkHTTPTransport builds a ComlinkHTTPTransport restricted strictly
// to loopback addresses (127.0.0.1, ::1, localhost).
func NewLoopbackComlinkHTTPTransport(endpoint string) (*ComlinkHTTPTransport, error) {
	return NewComlinkHTTPTransport(ComlinkHTTPConfig{
		Endpoint:        endpoint,
		RequireLoopback: true,
	})
}

// InvokeRemote posts req to the configured Comlink HTTP handler and returns the decoded reply envelope.
func (t *ComlinkHTTPTransport) InvokeRemote(ctx context.Context, req RemoteInvocationEnvelope) (RemoteReplyEnvelope, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: marshal comlink request: %v", ErrInvalidInvocation, err)
	}
	if int64(len(body)) > t.maxRequestBytes {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: request %d bytes > cap %d", ErrRequestTooLarge, len(body), t.maxRequestBytes)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(body))
	if err != nil {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: build comlink http request: %v", ErrInvalidInvocation, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")

	resp, err := t.client.Do(httpReq)
	if err != nil {
		return RemoteReplyEnvelope{}, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, t.maxResponseBytes+1))
	if err != nil {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: read comlink response: %v", ErrUpstreamHTTP, err)
	}
	if int64(len(raw)) > t.maxResponseBytes {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: comlink response exceeds %d bytes", ErrResponseTooLarge, t.maxResponseBytes)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: comlink peer status %d", ErrUpstreamHTTP, resp.StatusCode)
	}

	var env RemoteReplyEnvelope
	if err := decodeStrictJSON(bytes.NewReader(raw), &env); err != nil {
		return RemoteReplyEnvelope{}, fmt.Errorf("%w: decode comlink reply: %v", ErrInvalidRemotePeer, err)
	}
	return env, nil
}

// ComlinkHTTPHandlerConfig configures ComlinkHTTPHandler.
type ComlinkHTTPHandlerConfig struct {
	Inner                ModelInvoker
	PeerIdentity         circuit.Identity
	PeerCredential       circuit.Credential
	ModelID              string
	Provider             string
	CardDigest           string
	Pricing              Pricing
	RequireSignedRequest bool
	AllowedCallerRoots   map[string]string
	AllowedCallerNumbers []string
	MaxBodyBytes         int64
	Clock                func() time.Time
}

// ComlinkHTTPHandler serves RemoteInvocationEnvelope over loopback HTTP,
// optionally verifies signed callers, invokes Inner, and returns a signed RemoteReplyEnvelope.
type ComlinkHTTPHandler struct {
	cfg          ComlinkHTTPHandlerConfig
	allowedPeers map[string]struct{}
	clock        func() time.Time
	maxBodyBytes int64
}

// NewComlinkHTTPHandler validates cfg and returns an http.Handler for Comlink remote invocations.
func NewComlinkHTTPHandler(cfg ComlinkHTTPHandlerConfig) (*ComlinkHTTPHandler, error) {
	if cfg.Inner == nil {
		return nil, fmt.Errorf("%w: nil inner ModelInvoker", ErrInvalidRemotePeer)
	}
	if err := cfg.PeerCredential.Verify(); err != nil {
		return nil, fmt.Errorf("%w: invalid peer_credential: %v", ErrInvalidRemotePeer, err)
	}
	pub, err := cfg.PeerIdentity.Public()
	if err != nil || !bytes.Equal(pub.Signing, cfg.PeerCredential.Owner.Signing) {
		return nil, fmt.Errorf("%w: peer_identity does not match peer_credential", ErrInvalidRemotePeer)
	}
	if err := cfg.Pricing.Validate(); err != nil {
		return nil, err
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultComlinkMaxBodyBytes
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	var allowed map[string]struct{}
	if len(cfg.AllowedCallerNumbers) > 0 {
		allowed = make(map[string]struct{}, len(cfg.AllowedCallerNumbers))
		for _, n := range cfg.AllowedCallerNumbers {
			allowed[n] = struct{}{}
		}
	}
	cp := cfg
	cp.ModelID = strings.TrimSpace(cfg.ModelID)
	cp.Provider = strings.TrimSpace(cfg.Provider)
	return &ComlinkHTTPHandler{
		cfg:          cp,
		allowedPeers: allowed,
		clock:        clock,
		maxBodyBytes: maxBody,
	}, nil
}

// ServeHTTP handles bounded POST requests containing RemoteInvocationEnvelope.
func (h *ComlinkHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, h.maxBodyBytes+1))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	if int64(len(raw)) > h.maxBodyBytes {
		http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
		return
	}

	var req RemoteInvocationEnvelope
	if err := decodeStrictJSON(bytes.NewReader(raw), &req); err != nil {
		http.Error(w, "invalid JSON request", http.StatusBadRequest)
		return
	}
	if req.Schema != ComlinkInvokeSchemaV1 || req.Nonce == "" {
		http.Error(w, "invalid envelope schema or nonce", http.StatusBadRequest)
		return
	}
	if err := req.Invocation.Validate(); err != nil {
		http.Error(w, "invalid invocation", http.StatusBadRequest)
		return
	}
	inDig, err := InputDigest(req.Invocation)
	if err != nil || req.InputDigest != inDig {
		http.Error(w, "input digest mismatch", http.StatusBadRequest)
		return
	}
	if h.cfg.ModelID != "" && req.ModelID != "" && req.ModelID != h.cfg.ModelID {
		http.Error(w, "model_id mismatch", http.StatusBadRequest)
		return
	}
	if h.cfg.ModelID != "" && req.Invocation.ModelID != "" && req.Invocation.ModelID != h.cfg.ModelID {
		http.Error(w, "invocation model_id mismatch", http.StatusBadRequest)
		return
	}
	if req.ModelID != "" && req.Invocation.ModelID != "" && req.Invocation.ModelID != req.ModelID {
		http.Error(w, "invocation model_id does not match request model_id", http.StatusBadRequest)
		return
	}
	if h.cfg.CardDigest != "" && req.CardDigest != "" && req.CardDigest != h.cfg.CardDigest {
		http.Error(w, "card_digest mismatch", http.StatusBadRequest)
		return
	}

	if h.cfg.RequireSignedRequest || req.CallerCredential != nil || len(req.CallerSignature) > 0 {
		if req.CallerCredential == nil || len(req.CallerSignature) != ed25519.SignatureSize {
			http.Error(w, "missing caller signature", http.StatusUnauthorized)
			return
		}
		if err := req.CallerCredential.Verify(); err != nil {
			http.Error(w, "invalid caller credential", http.StatusUnauthorized)
			return
		}
		if len(h.cfg.AllowedCallerRoots) > 0 {
			if err := req.CallerCredential.Admitted(h.cfg.AllowedCallerRoots); err != nil {
				http.Error(w, "caller mother root not admitted", http.StatusForbidden)
				return
			}
		}
		if h.allowedPeers != nil {
			if _, ok := h.allowedPeers[req.CallerCredential.Number]; !ok {
				http.Error(w, "caller peer not allowlisted", http.StatusForbidden)
				return
			}
		}
		if !ed25519.Verify(req.CallerCredential.Owner.Signing, canonicalRemoteInvokeBytes(req), req.CallerSignature) {
			http.Error(w, "caller signature verification failed", http.StatusUnauthorized)
			return
		}
	}

	reply, err := h.cfg.Inner.Invoke(r.Context(), req.Invocation)
	if err != nil {
		http.Error(w, "invocation failed", http.StatusBadGateway)
		return
	}

	replyCopy := reply.Clone()
	replyCopy.ModelID = firstNonEmpty(req.ModelID, req.Invocation.ModelID, replyCopy.ModelID, h.cfg.ModelID)
	replyCopy.Provider = firstNonEmpty(replyCopy.Provider, h.cfg.Provider)
	replyCopy.Adapter = "comlink_remote"
	replyCopy.PeerNumber = h.cfg.PeerCredential.Number
	if replyCopy.CardDigest == "" {
		replyCopy.CardDigest = firstNonEmpty(req.CardDigest, h.cfg.CardDigest)
	}
	if replyCopy.IssuedAt.IsZero() {
		replyCopy.IssuedAt = h.clock().UTC()
	}
	if replyCopy.Usage.EstimatedCostUSD == 0 && (h.cfg.Pricing.InputPerMillionUSD > 0 || h.cfg.Pricing.OutputPerMillionUSD > 0) {
		replyCopy.Usage.EstimatedCostUSD = h.cfg.Pricing.EstimateCostUSD(replyCopy.Usage)
	}
	if err := ComputeReplyDigests(req.Invocation, &replyCopy); err != nil {
		http.Error(w, "reply attestation failed", http.StatusInternalServerError)
		return
	}

	respEnv := RemoteReplyEnvelope{
		Schema:         ComlinkReplySchemaV1,
		Nonce:          req.Nonce,
		ModelID:        replyCopy.ModelID,
		CardDigest:     replyCopy.CardDigest,
		InputDigest:    inDig,
		Reply:          replyCopy,
		PeerCredential: h.cfg.PeerCredential,
	}
	respEnv.Signature = ed25519.Sign(h.cfg.PeerIdentity.Signing, canonicalRemoteReplyBytes(respEnv))
	respEnv.Reply.PeerSignature = bytes.Clone(respEnv.Signature)

	outBytes, err := json.Marshal(respEnv)
	if err != nil {
		http.Error(w, "encode response failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(outBytes)
}

func canonicalRemoteInvokeBytes(req RemoteInvocationEnvelope) []byte {
	var buf bytes.Buffer
	buf.WriteString(comlinkInvokeDomain)
	writeLenString(&buf, req.Schema)
	writeLenString(&buf, req.Nonce)
	writeLenString(&buf, req.IssuedAt.UTC().Format(time.RFC3339Nano))
	writeLenString(&buf, req.ModelID)
	writeLenString(&buf, req.CardDigest)
	writeLenString(&buf, req.InputDigest)
	if req.CallerCredential != nil {
		writeLenString(&buf, req.CallerCredential.Number)
	} else {
		writeLenString(&buf, "")
	}
	return buf.Bytes()
}

func canonicalRemoteReplyBytes(resp RemoteReplyEnvelope) []byte {
	var buf bytes.Buffer
	buf.WriteString(comlinkReplyDomain)
	writeLenString(&buf, resp.Schema)
	writeLenString(&buf, resp.Nonce)
	writeLenString(&buf, resp.ModelID)
	writeLenString(&buf, resp.CardDigest)
	writeLenString(&buf, resp.InputDigest)
	writeLenString(&buf, resp.Reply.OutputDigest)
	writeLenString(&buf, resp.Reply.ReceiptDigest)
	writeLenString(&buf, resp.PeerCredential.Number)
	writeLenBytes(&buf, resp.PeerCredential.Owner.Signing)
	return buf.Bytes()
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSpace(strings.ToLower(host))
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func randomHexNonce(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

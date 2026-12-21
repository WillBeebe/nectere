package comlinkbridge

import (
	"bytes"
	"cmp"
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// CustodyClaimProvider optionally supplies a CustodyApplyRequest (Claim, ReceiptJSON,
// ActionCardReplyRaw) for a swarm.ExternalCustodianApplyRequest when not embedded directly
// inside req.Payload.
type CustodyClaimProvider func(ctx context.Context, req swarm.ExternalCustodianApplyRequest) (CustodyApplyRequest, error)

// ComlinkExternalCustodian implements swarm.ExternalCustodian over authenticated
// Comlink PeerSessions RPCs with fail-closed ActionCard, policy hash, and Ed25519
// response signature verification.
type ComlinkExternalCustodian struct {
	mu             sync.RWMutex
	sessions       *PeerSessions
	ownerPub       ed25519.PublicKey
	ownerPubSource func() ed25519.PublicKey
	pinnedKeys     map[string]ed25519.PublicKey
	claimProvider  CustodyClaimProvider
	rpcTimeout     time.Duration
}

var _ swarm.ExternalCustodian = (*ComlinkExternalCustodian)(nil)

// NewComlinkExternalCustodian builds a ComlinkExternalCustodian backed by sessions.
func NewComlinkExternalCustodian(sessions *PeerSessions) *ComlinkExternalCustodian {
	return &ComlinkExternalCustodian{
		sessions:   sessions,
		pinnedKeys: make(map[string]ed25519.PublicKey),
		rpcTimeout: DefaultCustodyRPCTimeout,
	}
}

// WireExternalCustodian attaches a ComlinkExternalCustodian backed by bridge onto swarms.
// Safely returns nil without panicking if swarms or bridge is nil/unconfigured.
func WireExternalCustodian(swarms *swarm.Manager, bridge *Bridge) *ComlinkExternalCustodian {
	if swarms == nil || bridge == nil || bridge.Federation == nil || bridge.Federation.PeerSessions == nil {
		return nil
	}
	cust := NewComlinkExternalCustodian(bridge.Federation.PeerSessions)
	if bridge.Escalation != nil {
		esc := bridge.Escalation
		cust.ownerPubSource = esc.OwnerPublicKey
		if pub := esc.OwnerPublicKey(); len(pub) == ed25519.PublicKeySize {
			_ = cust.SetOwnerPublicKey(pub)
		}
	}
	swarms.SetExternalCustodian(cust)
	return cust
}

// SetOwnerPublicKey pins the owner Ed25519 public key used for local pre-flight ActionCard checks.
func (c *ComlinkExternalCustodian) SetOwnerPublicKey(pub ed25519.PublicKey) error {
	if c == nil {
		return swarm.ErrExternalCustodianUnavailable
	}
	if len(pub) > 0 {
		if err := validateEd25519PublicKey(pub); err != nil {
			return fmt.Errorf("%w: %v", swarm.ErrExternalCustodianPolicy, err)
		}
	}
	c.mu.Lock()
	c.ownerPub = bytes.Clone(pub)
	c.mu.Unlock()
	return nil
}

// PinCustodianKey pins the expected Ed25519 public key for custodian peerID.
func (c *ComlinkExternalCustodian) PinCustodianKey(peerID string, pub ed25519.PublicKey) error {
	if c == nil {
		return swarm.ErrExternalCustodianUnavailable
	}
	peerID = strings.TrimSpace(peerID)
	if peerID == "" || len(peerID) > MaxCustodyIDBytes {
		return fmt.Errorf("%w: invalid custodian peer_id", swarm.ErrExternalCustodianPolicy)
	}
	if err := validateEd25519PublicKey(pub); err != nil {
		return fmt.Errorf("%w: %v", swarm.ErrExternalCustodianPolicy, err)
	}
	c.mu.Lock()
	if c.pinnedKeys == nil {
		c.pinnedKeys = make(map[string]ed25519.PublicKey)
	}
	c.pinnedKeys[peerID] = bytes.Clone(pub)
	c.mu.Unlock()
	return nil
}

// ClearCustodianKey removes any explicit pinned key for peerID.
func (c *ComlinkExternalCustodian) ClearCustodianKey(peerID string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	delete(c.pinnedKeys, strings.TrimSpace(peerID))
	c.mu.Unlock()
}

// SetClaimProvider registers an optional builder supplying CustodyApplyRequest proofs.
func (c *ComlinkExternalCustodian) SetClaimProvider(fn CustodyClaimProvider) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.claimProvider = fn
	c.mu.Unlock()
}

// SetRPCTimeout sets the default RPC timeout when ApplyEffect ctx lacks a deadline.
func (c *ComlinkExternalCustodian) SetRPCTimeout(d time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.rpcTimeout = d
	c.mu.Unlock()
}

func (c *ComlinkExternalCustodian) effectiveOwnerPub() ed25519.PublicKey {
	c.mu.RLock()
	pub := bytes.Clone(c.ownerPub)
	src := c.ownerPubSource
	c.mu.RUnlock()
	if len(pub) == ed25519.PublicKeySize {
		return pub
	}
	if src != nil {
		return src()
	}
	return nil
}

func (c *ComlinkExternalCustodian) resolvePinnedCustodianKey(peerSpec, resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool) {
	c.mu.RLock()
	pin := bytes.Clone(c.pinnedKeys[strings.TrimSpace(peerSpec)])
	if len(pin) == 0 && resolvedPeerNum != "" {
		pin = bytes.Clone(c.pinnedKeys[resolvedPeerNum])
	}
	c.mu.RUnlock()
	if len(pin) == ed25519.PublicKeySize {
		return pin, true
	}
	if circuitPub != nil && len(circuitPub.Signing) == ed25519.PublicKeySize {
		return bytes.Clone(circuitPub.Signing), true
	}
	return nil, false
}

// ApplyEffect implements swarm.ExternalCustodian over authenticated Comlink RPCs.
func (c *ComlinkExternalCustodian) ApplyEffect(ctx context.Context, req swarm.ExternalCustodianApplyRequest) (swarm.ExternalCustodianApplyResult, error) {
	if c == nil || c.sessions == nil {
		return swarm.ExternalCustodianApplyResult{}, swarm.ErrExternalCustodianUnavailable
	}
	ns := strings.ToLower(strings.TrimSpace(req.Namespace))
	if !nex.ValidCustodyNamespace(ns) {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: unsupported custody namespace %q", swarm.ErrExternalCustodianPolicy, req.Namespace)
	}
	peerID := strings.TrimSpace(req.PeerID)
	if peerID == "" || len(peerID) > MaxCustodyIDBytes {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: peer_id is required", swarm.ErrExternalCustodianPolicy)
	}
	if !isValidSHA256Hex(req.ExpectedPolicyHash) {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: expected_policy_hash must be 64-char lowercase hex", swarm.ErrExternalCustodianPolicy)
	}

	requireActionCard := req.RequireActionCard || ns == nex.CustodyNamespaceRelease

	c.mu.RLock()
	provider := c.claimProvider
	timeout := c.rpcTimeout
	c.mu.RUnlock()

	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}

	applyReq, err := buildCustodyApplyRequestFromOutbox(ctx, req, ns, provider)
	if err != nil {
		return swarm.ExternalCustodianApplyResult{}, err
	}

	if requireActionCard && len(bytes.TrimSpace(applyReq.ActionCardReplyRaw)) == 0 && len(bytes.TrimSpace(applyReq.Claim.ActionReply)) == 0 {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: namespace %q requires signed ActionCard approval",
			swarm.ErrExternalCustodianActionCard, ns)
	}
	if ownerPub := c.effectiveOwnerPub(); len(ownerPub) == ed25519.PublicKeySize {
		if _, err := VerifyCustodyActionCardReply(applyReq.Claim, applyReq.ActionCardReplyRaw, ownerPub, time.Now().UTC()); err != nil {
			return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianActionCard, err)
		}
	}

	resp, err := c.sessions.sendCustodyApplyWithPin(ctx, peerID, applyReq, func(resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool) {
		return c.resolvePinnedCustodianKey(peerID, resolvedPeerNum, circuitPub)
	})
	if err != nil {
		return swarm.ExternalCustodianApplyResult{}, mapCustodyRPCError(err)
	}

	if resp.PolicyHash != "" && subtle.ConstantTimeCompare([]byte(resp.PolicyHash), []byte(req.ExpectedPolicyHash)) != 1 {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: policy_hash %q != expected %q",
			swarm.ErrExternalCustodianPolicy, resp.PolicyHash, req.ExpectedPolicyHash)
	}
	if resp.PayloadSHA256 != "" && applyReq.Claim.PayloadSHA256 != "" &&
		subtle.ConstantTimeCompare([]byte(resp.PayloadSHA256), []byte(applyReq.Claim.PayloadSHA256)) != 1 {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: payload_sha256 %q != expected %q",
			swarm.ErrExternalCustodianPolicy, resp.PayloadSHA256, applyReq.Claim.PayloadSHA256)
	}
	if !resp.Confirmed {
		return swarm.ExternalCustodianApplyResult{}, mapCustodianRejectError(resp.Error)
	}
	if requireActionCard && !resp.ActionCardVerified {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: %s",
			swarm.ErrExternalCustodianActionCard, cmp.Or(resp.Error, "custodian did not verify ActionCard approval"))
	}
	if resp.PolicyHash == "" {
		return swarm.ExternalCustodianApplyResult{}, fmt.Errorf("%w: custodian confirmed without policy_hash", swarm.ErrExternalCustodianPolicy)
	}

	return swarm.ExternalCustodianApplyResult{
		Confirmed:          true,
		CustodianPeerID:    cmp.Or(resp.CustodianPeerID, peerID),
		PolicyHash:         resp.PolicyHash,
		ExternalReceiptID:  resp.ExternalReceiptID,
		ReceiptSignature:   hex.EncodeToString(resp.Signature),
		PayloadSHA256:      cmp.Or(resp.PayloadSHA256, applyReq.Claim.PayloadSHA256),
		ActionCardVerified: resp.ActionCardVerified,
		Output:             maps.Clone(resp.Output),
	}, nil
}

// QueryEffectStatus queries remote custodian state over OpCustodyStatus, verifying
// any pinned custodian Ed25519 signature.
func (c *ComlinkExternalCustodian) QueryEffectStatus(ctx context.Context, peerID string, req CustodyStatusRequest) (CustodyStatusResponse, error) {
	if c == nil || c.sessions == nil {
		return CustodyStatusResponse{}, swarm.ErrExternalCustodianUnavailable
	}
	peerID = strings.TrimSpace(peerID)
	if peerID == "" {
		return CustodyStatusResponse{}, fmt.Errorf("%w: peer_id is required", swarm.ErrExternalCustodianPolicy)
	}
	resp, err := c.sessions.sendCustodyStatusWithPin(ctx, peerID, req, func(resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool) {
		return c.resolvePinnedCustodianKey(peerID, resolvedPeerNum, circuitPub)
	})
	if err != nil {
		return CustodyStatusResponse{}, mapCustodyRPCError(err)
	}
	return resp, nil
}

func buildCustodyApplyRequestFromOutbox(
	ctx context.Context,
	req swarm.ExternalCustodianApplyRequest,
	ns string,
	provider CustodyClaimProvider,
) (CustodyApplyRequest, error) {
	var out CustodyApplyRequest
	if provider != nil {
		provided, err := provider(ctx, req)
		if err != nil {
			return CustodyApplyRequest{}, err
		}
		out = provided
	}

	if out.Claim.Version == 0 && len(req.Payload) > 0 {
		for _, key := range []string{"claim", "boundary_claim"} {
			if rawVal, ok := req.Payload[key]; ok && rawVal != nil {
				b, err := json.Marshal(rawVal)
				if err != nil {
					return CustodyApplyRequest{}, fmt.Errorf("%w: marshal claim payload: %v", swarm.ErrExternalCustodianPolicy, err)
				}
				if err := json.Unmarshal(b, &out.Claim); err != nil {
					return CustodyApplyRequest{}, fmt.Errorf("%w: decode boundary claim: %v", swarm.ErrExternalCustodianPolicy, err)
				}
				break
			}
		}
	}
	if len(out.ReceiptJSON) == 0 && len(req.Payload) > 0 {
		for _, key := range []string{"receipt_json", "receipt"} {
			if rawVal, ok := req.Payload[key]; ok && rawVal != nil {
				b, err := decodeCustodyPayloadBytes(rawVal, false)
				if err != nil {
					return CustodyApplyRequest{}, fmt.Errorf("%w: decode %s: %v", swarm.ErrExternalCustodianPolicy, key, err)
				}
				out.ReceiptJSON = b
				break
			}
		}
	}
	if len(out.ActionCardReplyRaw) == 0 && len(req.Payload) > 0 {
		for _, key := range []string{"action_card_reply_raw", "action_card_reply"} {
			if rawVal, ok := req.Payload[key]; ok && rawVal != nil {
				b, err := decodeCustodyPayloadBytes(rawVal, true)
				if err != nil {
					return CustodyApplyRequest{}, fmt.Errorf("%w: decode %s: %v", swarm.ErrExternalCustodianActionCard, key, err)
				}
				out.ActionCardReplyRaw = b
				break
			}
		}
	}

	trimmedRaw := bytes.TrimSpace(out.ActionCardReplyRaw)
	trimmedClaim := bytes.TrimSpace(out.Claim.ActionReply)
	if len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return CustodyApplyRequest{}, fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", swarm.ErrExternalCustodianActionCard)
	}
	if len(trimmedRaw) > 0 && len(trimmedClaim) == 0 {
		out.Claim.ActionReply = slices.Clone(out.ActionCardReplyRaw)
	} else if len(trimmedRaw) == 0 && len(trimmedClaim) > 0 {
		out.ActionCardReplyRaw = slices.Clone(out.Claim.ActionReply)
	}

	if req.RequireActionCard || ns == nex.CustodyNamespaceRelease {
		if len(bytes.TrimSpace(out.ActionCardReplyRaw)) == 0 && len(bytes.TrimSpace(out.Claim.ActionReply)) == 0 {
			return CustodyApplyRequest{}, fmt.Errorf("%w: namespace %q requires signed ActionCard reply", swarm.ErrExternalCustodianActionCard, ns)
		}
	}

	if err := out.Claim.Validate(); err != nil {
		return CustodyApplyRequest{}, fmt.Errorf("%w: invalid boundary claim: %v", swarm.ErrExternalCustodianPolicy, err)
	}
	if out.Claim.Namespace != ns {
		return CustodyApplyRequest{}, fmt.Errorf("%w: claim namespace %q != effect namespace %q", swarm.ErrExternalCustodianPolicy, out.Claim.Namespace, ns)
	}
	if req.SwarmID != "" && out.Claim.SwarmID != req.SwarmID {
		return CustodyApplyRequest{}, fmt.Errorf("%w: claim swarm_id %q != effect swarm_id %q", swarm.ErrExternalCustodianPolicy, out.Claim.SwarmID, req.SwarmID)
	}
	if req.IdempotencyKey != "" && out.Claim.IdempotencyKey != req.IdempotencyKey {
		return CustodyApplyRequest{}, fmt.Errorf("%w: claim idempotency_key %q != effect %q", swarm.ErrExternalCustodianPolicy, out.Claim.IdempotencyKey, req.IdempotencyKey)
	}
	if out.IdempotencyKey == "" {
		out.IdempotencyKey = cmp.Or(out.Claim.IdempotencyKey, req.IdempotencyKey, req.EffectID)
	}
	if out.Namespace == "" {
		out.Namespace = ns
	}
	return out, nil
}

func decodeCustodyPayloadBytes(raw any, allowWireCard bool) ([]byte, error) {
	switch v := raw.(type) {
	case []byte:
		return slices.Clone(v), nil
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return nil, nil
		}
		if (allowWireCard && strings.HasPrefix(v, ActionCardReplyWirePrefix)) || strings.HasPrefix(trimmed, "{") {
			return []byte(v), nil
		}
		if dec, err := base64.StdEncoding.DecodeString(trimmed); err == nil {
			return dec, nil
		}
		return []byte(v), nil
	case map[string]any:
		return json.Marshal(v)
	default:
		return json.Marshal(v)
	}
}

func mapCustodyRPCError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, ErrCustodyResponseSignature):
		return fmt.Errorf("%w: %w", swarm.ErrExternalCustodianPolicy, err)
	case errors.Is(err, ErrCustodyActionCard), errors.Is(err, nex.ErrCustodyActionCardRequired):
		return fmt.Errorf("%w: %w", swarm.ErrExternalCustodianActionCard, err)
	case errors.Is(err, swarm.ErrExternalCustodianUnavailable),
		errors.Is(err, ErrCustodyHandlerUnset):
		return fmt.Errorf("%w: %w", swarm.ErrExternalCustodianUnavailable, err)
	case errors.Is(err, ErrCustodyFrameTooLarge),
		errors.Is(err, ErrCustodyInvalidRequest),
		errors.Is(err, nex.ErrCustodyClaim),
		errors.Is(err, nex.ErrCustodyPolicy),
		errors.Is(err, nex.ErrCustodyDisallowedKind),
		errors.Is(err, nex.ErrCustodySoDViolation),
		errors.Is(err, nex.ErrCustodyUnpinnedWitness),
		errors.Is(err, nex.ErrCustodyExpired),
		errors.Is(err, nex.ErrCustodyPayloadMismatch):
		return fmt.Errorf("%w: %w", swarm.ErrExternalCustodianPolicy, err)
	default:
		return err
	}
}

func mapCustodianRejectError(errText string) error {
	lower := strings.ToLower(strings.TrimSpace(errText))
	switch {
	case strings.Contains(lower, strings.ToLower(ErrCustodyHandlerUnset.Error())) ||
		strings.Contains(lower, "custody handler not configured") ||
		strings.Contains(lower, "unavailable"):
		return fmt.Errorf("%w: %s", swarm.ErrExternalCustodianUnavailable, cmp.Or(errText, "custodian unavailable"))
	case strings.Contains(lower, "action card") ||
		strings.Contains(lower, "actioncard") ||
		strings.Contains(lower, "action_card") ||
		strings.Contains(lower, "action_reply"):
		return fmt.Errorf("%w: %s", swarm.ErrExternalCustodianActionCard, cmp.Or(errText, "action card required"))
	case strings.Contains(lower, "policy") ||
		strings.Contains(lower, "sod") ||
		strings.Contains(lower, "separation of duties") ||
		strings.Contains(lower, "witness") ||
		strings.Contains(lower, "dark") ||
		strings.Contains(lower, "disallowed") ||
		strings.Contains(lower, "payload") ||
		strings.Contains(lower, "expired") ||
		strings.Contains(lower, "validity window") ||
		strings.Contains(lower, "claim"):
		return fmt.Errorf("%w: %s", swarm.ErrExternalCustodianPolicy, cmp.Or(errText, "custody policy rejected"))
	default:
		return fmt.Errorf("comlinkbridge: custody apply rejected: %s", cmp.Or(errText, "unconfirmed"))
	}
}

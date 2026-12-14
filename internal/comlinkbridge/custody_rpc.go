package comlinkbridge

import (
	"bytes"
	"crypto/ed25519"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// CustodyApplyResponseSignDomain domain-separates canonical Ed25519 signatures on CustodyApplyResponse.
	CustodyApplyResponseSignDomain = "comlink/custody-apply-response/v1\x00"
	// CustodyStatusResponseSignDomain domain-separates canonical Ed25519 signatures on CustodyStatusResponse.
	CustodyStatusResponseSignDomain = "comlink/custody-status-response/v1\x00"

	// MaxCustodyFrameBytes bounds raw inbound/outbound Comlink custody RPC JSON frames.
	MaxCustodyFrameBytes = MaxEventTextBytes // 65536 B
	// MaxCustodyPayloadBytes bounds the serialized CustodyApply/CustodyStatus payload inside a Comlink frame.
	MaxCustodyPayloadBytes = FrameChunkTriggerBytes // 56000 B
	// MaxCustodyReceiptJSONBytes bounds attached signed execution receipt JSON payloads.
	MaxCustodyReceiptJSONBytes = 16 << 10 // 16 KiB
	// MaxCustodyOutputBytes bounds serialized custodian output metadata maps.
	MaxCustodyOutputBytes = 16 << 10 // 16 KiB
	// MaxCustodyErrorBytes bounds error messages returned by remote custodians.
	MaxCustodyErrorBytes = 1024
	// MaxCustodyIDBytes bounds peer/request/receipt identifiers on custody RPC frames.
	MaxCustodyIDBytes = 256
	// MaxCustodyClockSkew bounds clock skew between claim issuance and ActionCard reply signing.
	MaxCustodyClockSkew = 1 * time.Minute
	// DefaultCustodyRPCTimeout bounds outbound custody RPC waits when ctx lacks a deadline.
	DefaultCustodyRPCTimeout = 15 * time.Second
)

var (
	ErrCustodyUnauthorized      = errors.New("comlinkbridge: unauthorized custody RPC peer")
	ErrCustodyHandlerUnset      = errors.New("comlinkbridge: custody handler not configured")
	ErrCustodyResponseSignature = errors.New("comlinkbridge: invalid custodian Ed25519 response signature")
	ErrCustodyFrameTooLarge     = errors.New("comlinkbridge: custody RPC payload exceeds size limit")
	ErrCustodyActionCard        = errors.New("comlinkbridge: invalid or missing custody action card reply")
	ErrCustodyInvalidRequest    = errors.New("comlinkbridge: invalid custody RPC request")
)

// CustodyApplyRequest carries a verifiable nex.BoundaryProofClaim, optional execution
// receipt JSON, source peer identifier, and optional signed ActionCard reply over OpCustodyApply.
type CustodyApplyRequest struct {
	RequestID          string                 `json:"request_id"`
	IdempotencyKey     string                 `json:"idempotency_key"`
	SourcePeer         string                 `json:"source_peer"`
	Namespace          string                 `json:"namespace,omitempty"`
	Claim              nex.BoundaryProofClaim `json:"claim"`
	ReceiptJSON        []byte                 `json:"receipt_json,omitempty"`
	ActionCardReplyRaw []byte                 `json:"action_card_reply_raw,omitempty"`
	TimestampUTC       string                 `json:"timestamp_utc,omitempty"`
}

// Validate enforces structural, bounds, and claim/reply consistency checks on r.
func (r CustodyApplyRequest) Validate() error {
	if !validCustodyToken(r.RequestID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid request_id", ErrCustodyInvalidRequest)
	}
	if !validCustodyToken(r.IdempotencyKey, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid idempotency_key", ErrCustodyInvalidRequest)
	}
	if !validCustodyToken(r.SourcePeer, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid source_peer", ErrCustodyInvalidRequest)
	}
	if len(r.ReceiptJSON) > MaxCustodyReceiptJSONBytes {
		return fmt.Errorf("%w: receipt_json %d bytes exceeds %d", ErrCustodyFrameTooLarge, len(r.ReceiptJSON), MaxCustodyReceiptJSONBytes)
	}
	if len(r.ReceiptJSON) > 0 && !json.Valid(r.ReceiptJSON) {
		return fmt.Errorf("%w: receipt_json is not valid JSON", ErrCustodyInvalidRequest)
	}
	if len(r.ActionCardReplyRaw) > MaxActionCardReplyBytes {
		return fmt.Errorf("%w: action_card_reply_raw %d bytes exceeds %d", ErrCustodyFrameTooLarge, len(r.ActionCardReplyRaw), MaxActionCardReplyBytes)
	}
	if len(r.Claim.ActionReply) > MaxActionCardReplyBytes {
		return fmt.Errorf("%w: claim.action_reply %d bytes exceeds %d", ErrCustodyFrameTooLarge, len(r.Claim.ActionReply), MaxActionCardReplyBytes)
	}
	if err := r.Claim.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyInvalidRequest, err)
	}
	if r.IdempotencyKey != r.Claim.IdempotencyKey {
		return fmt.Errorf("%w: idempotency_key %q != claim %q", ErrCustodyInvalidRequest, r.IdempotencyKey, r.Claim.IdempotencyKey)
	}
	if r.Namespace != "" && r.Namespace != r.Claim.Namespace {
		return fmt.Errorf("%w: namespace %q != claim %q", ErrCustodyInvalidRequest, r.Namespace, r.Claim.Namespace)
	}
	if trimmedRaw, trimmedClaim := bytes.TrimSpace(r.ActionCardReplyRaw), bytes.TrimSpace(r.Claim.ActionReply); len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", ErrCustodyActionCard)
	}
	if r.TimestampUTC != "" {
		if _, err := parsePacketTimestampUTC(r.TimestampUTC); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyInvalidRequest, err)
		}
	}
	if _, err := marshalJSONBounded(r, MaxCustodyPayloadBytes, "custody_apply_request"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}
	return nil
}

// CustodyApplyResponse is the custodian's canonically Ed25519-signed reply to OpCustodyApply.
type CustodyApplyResponse struct {
	RequestID          string         `json:"request_id"`
	IdempotencyKey     string         `json:"idempotency_key,omitempty"`
	Confirmed          bool           `json:"confirmed"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
	Signature          []byte         `json:"signature"`
}

type custodyApplyResponseSigningPayload struct {
	RequestID          string         `json:"request_id"`
	IdempotencyKey     string         `json:"idempotency_key,omitempty"`
	Confirmed          bool           `json:"confirmed"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
}

// Clone returns a deep detached copy of r.
func (r CustodyApplyResponse) Clone() CustodyApplyResponse {
	out := r
	out.Signature = slices.Clone(r.Signature)
	if r.Output != nil {
		out.Output = maps.Clone(r.Output)
	}
	return out
}

// ValidateFields checks structural and boundedness invariants on r (excluding signature check).
func (r CustodyApplyResponse) ValidateFields() error {
	if !validCustodyToken(r.RequestID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid request_id", ErrCustodyResponseSignature)
	}
	if !validCustodyToken(r.IdempotencyKey, MaxCustodyIDBytes, true) {
		return fmt.Errorf("%w: invalid idempotency_key", ErrCustodyResponseSignature)
	}
	if !validCustodyTextToken(r.CustodianPeerID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyResponseSignature)
	}
	if r.Confirmed {
		if !isValidSHA256Hex(r.PolicyHash) {
			return fmt.Errorf("%w: confirmed custody response requires 64-char hex policy_hash", ErrCustodyResponseSignature)
		}
	} else if r.PolicyHash != "" && !isValidSHA256Hex(r.PolicyHash) {
		return fmt.Errorf("%w: malformed policy_hash", ErrCustodyResponseSignature)
	}
	if !validCustodyTextToken(r.ExternalReceiptID, MaxCustodyIDBytes, true) {
		return fmt.Errorf("%w: invalid external_receipt_id", ErrCustodyResponseSignature)
	}
	if r.PayloadSHA256 != "" && !isValidSHA256Hex(r.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrCustodyResponseSignature)
	}
	if len(r.Error) > MaxCustodyErrorBytes || !validPacketUTF8NoControl(r.Error) {
		return fmt.Errorf("%w: invalid error field", ErrCustodyResponseSignature)
	}
	if err := validateCustodyOutputMap(r.Output); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	if _, err := parsePacketTimestampUTC(r.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	if _, err := marshalJSONBounded(r, MaxCustodyPayloadBytes, "custody_apply_response"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}
	return nil
}

func (r CustodyApplyResponse) signingBytes() ([]byte, error) {
	body, err := json.Marshal(custodyApplyResponseSigningPayload{
		RequestID:          r.RequestID,
		IdempotencyKey:     r.IdempotencyKey,
		Confirmed:          r.Confirmed,
		CustodianPeerID:    r.CustodianPeerID,
		PolicyHash:         r.PolicyHash,
		ExternalReceiptID:  r.ExternalReceiptID,
		PayloadSHA256:      r.PayloadSHA256,
		ActionCardVerified: r.ActionCardVerified,
		Output:             r.Output,
		Error:              r.Error,
		TimestampUTC:       r.TimestampUTC,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal response signing payload: %v", ErrCustodyResponseSignature, err)
	}
	out := make([]byte, 0, len(CustodyApplyResponseSignDomain)+len(body))
	out = append(out, CustodyApplyResponseSignDomain...)
	out = append(out, body...)
	return out, nil
}

// SignCustodyApplyResponse validates, normalizes TimestampUTC, and Ed25519-signs r under CustodyApplyResponseSignDomain.
func SignCustodyApplyResponse(priv ed25519.PrivateKey, resp CustodyApplyResponse) (CustodyApplyResponse, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return CustodyApplyResponse{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrCustodyResponseSignature, ed25519.PrivateKeySize, len(priv))
	}
	out := resp.Clone()
	out.Signature = nil
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parsePacketTimestampUTC(out.TimestampUTC)
		if err != nil {
			return CustodyApplyResponse{}, fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if err := out.ValidateFields(); err != nil {
		return CustodyApplyResponse{}, err
	}
	msg, err := out.signingBytes()
	if err != nil {
		return CustodyApplyResponse{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := marshalJSONBounded(out, MaxCustodyPayloadBytes, "custody_apply_response"); err != nil {
		return CustodyApplyResponse{}, fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}
	return out, nil
}

// SignCustodyApplyResponseWithIdentity signs resp using a Nexum v3 Identity.
func SignCustodyApplyResponseWithIdentity(id nex.Identity, resp CustodyApplyResponse) (CustodyApplyResponse, error) {
	pub, err := id.Public()
	if err != nil || pub.Validate() != nil {
		return CustodyApplyResponse{}, fmt.Errorf("%w: invalid custodian signing identity", ErrCustodyResponseSignature)
	}
	return SignCustodyApplyResponse(ed25519.PrivateKey(id.Signing), resp)
}

// VerifyCustodyApplyResponse verifies resp invariants and its Ed25519 signature against expectedPub.
func VerifyCustodyApplyResponse(resp CustodyApplyResponse, expectedPub ed25519.PublicKey) error {
	if err := validateEd25519PublicKey(expectedPub); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	if err := resp.ValidateFields(); err != nil {
		return err
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrCustodyResponseSignature, ed25519.SignatureSize, len(resp.Signature))
	}
	msg, err := resp.signingBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedPub, msg, resp.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrCustodyResponseSignature)
	}
	return nil
}

// VerifyCustodyApplyResponseWithPublic verifies resp against a Nexum v3 Public identity.
func VerifyCustodyApplyResponseWithPublic(resp CustodyApplyResponse, expected nex.Public) error {
	if err := expected.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	return VerifyCustodyApplyResponse(resp, ed25519.PublicKey(expected.Signing))
}

// CustodyStatusRequest queries idempotent custody actuation state over OpCustodyStatus.
type CustodyStatusRequest struct {
	RequestID      string `json:"request_id"`
	SourcePeer     string `json:"source_peer"`
	SwarmID        string `json:"swarm_id"`
	Namespace      string `json:"namespace"`
	IdempotencyKey string `json:"idempotency_key"`
	EffectID       string `json:"effect_id,omitempty"`
	TimestampUTC   string `json:"timestamp_utc,omitempty"`
}

// Validate enforces structural and size checks on CustodyStatusRequest.
func (r CustodyStatusRequest) Validate() error {
	if !validCustodyToken(r.RequestID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status request_id", ErrCustodyInvalidRequest)
	}
	if !validCustodyToken(r.SourcePeer, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status source_peer", ErrCustodyInvalidRequest)
	}
	if !validCustodyToken(r.SwarmID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status swarm_id", ErrCustodyInvalidRequest)
	}
	if !nex.ValidCustodyNamespace(r.Namespace) {
		return fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyInvalidRequest, r.Namespace)
	}
	if !validCustodyToken(r.IdempotencyKey, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status idempotency_key", ErrCustodyInvalidRequest)
	}
	if !validCustodyToken(r.EffectID, MaxCustodyIDBytes, true) {
		return fmt.Errorf("%w: invalid status effect_id", ErrCustodyInvalidRequest)
	}
	if r.TimestampUTC != "" {
		if _, err := parsePacketTimestampUTC(r.TimestampUTC); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyInvalidRequest, err)
		}
	}
	if _, err := marshalJSONBounded(r, MaxCustodyPayloadBytes, "custody_status_request"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}
	return nil
}

// CustodyStatusResponse is the custodian's canonically Ed25519-signed reply to OpCustodyStatus.
type CustodyStatusResponse struct {
	RequestID          string         `json:"request_id"`
	SwarmID            string         `json:"swarm_id"`
	Namespace          string         `json:"namespace"`
	IdempotencyKey     string         `json:"idempotency_key"`
	Found              bool           `json:"found"`
	Confirmed          bool           `json:"confirmed"`
	Status             string         `json:"status,omitempty"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash,omitempty"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
	Signature          []byte         `json:"signature"`
}

type custodyStatusResponseSigningPayload struct {
	RequestID          string         `json:"request_id"`
	SwarmID            string         `json:"swarm_id"`
	Namespace          string         `json:"namespace"`
	IdempotencyKey     string         `json:"idempotency_key"`
	Found              bool           `json:"found"`
	Confirmed          bool           `json:"confirmed"`
	Status             string         `json:"status,omitempty"`
	CustodianPeerID    string         `json:"custodian_peer_id"`
	PolicyHash         string         `json:"policy_hash,omitempty"`
	ExternalReceiptID  string         `json:"external_receipt_id,omitempty"`
	PayloadSHA256      string         `json:"payload_sha256,omitempty"`
	ActionCardVerified bool           `json:"action_card_verified,omitempty"`
	Output             map[string]any `json:"output,omitempty"`
	Error              string         `json:"error,omitempty"`
	TimestampUTC       string         `json:"timestamp_utc"`
}

// Clone returns a deep detached copy of r.
func (r CustodyStatusResponse) Clone() CustodyStatusResponse {
	out := r
	out.Signature = slices.Clone(r.Signature)
	if r.Output != nil {
		out.Output = maps.Clone(r.Output)
	}
	return out
}

// ValidateFields checks structural and boundedness invariants on CustodyStatusResponse.
func (r CustodyStatusResponse) ValidateFields() error {
	if !validCustodyToken(r.RequestID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status request_id", ErrCustodyResponseSignature)
	}
	if !validCustodyToken(r.SwarmID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status swarm_id", ErrCustodyResponseSignature)
	}
	if !nex.ValidCustodyNamespace(r.Namespace) {
		return fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyResponseSignature, r.Namespace)
	}
	if !validCustodyToken(r.IdempotencyKey, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid status idempotency_key", ErrCustodyResponseSignature)
	}
	if !validCustodyTextToken(r.Status, 64, true) {
		return fmt.Errorf("%w: invalid status label", ErrCustodyResponseSignature)
	}
	if !validCustodyTextToken(r.CustodianPeerID, MaxCustodyIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyResponseSignature)
	}
	if r.Confirmed {
		if !isValidSHA256Hex(r.PolicyHash) {
			return fmt.Errorf("%w: confirmed custody status requires 64-char hex policy_hash", ErrCustodyResponseSignature)
		}
	} else if r.PolicyHash != "" && !isValidSHA256Hex(r.PolicyHash) {
		return fmt.Errorf("%w: malformed policy_hash", ErrCustodyResponseSignature)
	}
	if !validCustodyTextToken(r.ExternalReceiptID, MaxCustodyIDBytes, true) {
		return fmt.Errorf("%w: invalid external_receipt_id", ErrCustodyResponseSignature)
	}
	if r.PayloadSHA256 != "" && !isValidSHA256Hex(r.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrCustodyResponseSignature)
	}
	if len(r.Error) > MaxCustodyErrorBytes || !validPacketUTF8NoControl(r.Error) {
		return fmt.Errorf("%w: invalid error field", ErrCustodyResponseSignature)
	}
	if err := validateCustodyOutputMap(r.Output); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	if _, err := parsePacketTimestampUTC(r.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	if _, err := marshalJSONBounded(r, MaxCustodyPayloadBytes, "custody_status_response"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}
	return nil
}

func (r CustodyStatusResponse) signingBytes() ([]byte, error) {
	body, err := json.Marshal(custodyStatusResponseSigningPayload{
		RequestID:          r.RequestID,
		SwarmID:            r.SwarmID,
		Namespace:          r.Namespace,
		IdempotencyKey:     r.IdempotencyKey,
		Found:              r.Found,
		Confirmed:          r.Confirmed,
		Status:             r.Status,
		CustodianPeerID:    r.CustodianPeerID,
		PolicyHash:         r.PolicyHash,
		ExternalReceiptID:  r.ExternalReceiptID,
		PayloadSHA256:      r.PayloadSHA256,
		ActionCardVerified: r.ActionCardVerified,
		Output:             r.Output,
		Error:              r.Error,
		TimestampUTC:       r.TimestampUTC,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: marshal status response signing payload: %v", ErrCustodyResponseSignature, err)
	}
	out := make([]byte, 0, len(CustodyStatusResponseSignDomain)+len(body))
	out = append(out, CustodyStatusResponseSignDomain...)
	out = append(out, body...)
	return out, nil
}

// SignCustodyStatusResponse validates, normalizes TimestampUTC, and Ed25519-signs resp.
func SignCustodyStatusResponse(priv ed25519.PrivateKey, resp CustodyStatusResponse) (CustodyStatusResponse, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return CustodyStatusResponse{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrCustodyResponseSignature, ed25519.PrivateKeySize, len(priv))
	}
	out := resp.Clone()
	out.Signature = nil
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parsePacketTimestampUTC(out.TimestampUTC)
		if err != nil {
			return CustodyStatusResponse{}, fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if err := out.ValidateFields(); err != nil {
		return CustodyStatusResponse{}, err
	}
	msg, err := out.signingBytes()
	if err != nil {
		return CustodyStatusResponse{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := marshalJSONBounded(out, MaxCustodyPayloadBytes, "custody_status_response"); err != nil {
		return CustodyStatusResponse{}, fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}
	return out, nil
}

// VerifyCustodyStatusResponse verifies resp invariants and its Ed25519 signature against expectedPub.
func VerifyCustodyStatusResponse(resp CustodyStatusResponse, expectedPub ed25519.PublicKey) error {
	if err := validateEd25519PublicKey(expectedPub); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyResponseSignature, err)
	}
	if err := resp.ValidateFields(); err != nil {
		return err
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrCustodyResponseSignature, ed25519.SignatureSize, len(resp.Signature))
	}
	msg, err := resp.signingBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedPub, msg, resp.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrCustodyResponseSignature)
	}
	return nil
}

// CustodyClaimApprovalDigest computes the canonical BoundaryProofClaim SHA-256
// digest excluding ActionReply so an owner ActionCardReply binds deterministically
// to the underlying claim before and after the reply is attached.
func CustodyClaimApprovalDigest(claim nex.BoundaryProofClaim) (string, error) {
	clean := claim
	clean.ActionReply = nil
	return nex.ComputeBoundaryClaimDigest(clean)
}

// BuildCustodyActionCard constructs a bounded ActionCard prompting the owner to
// approve or deny a boundary custody claim bound by SwarmID, ClaimID, and claim digest.
func BuildCustodyActionCard(claim nex.BoundaryProofClaim, expiresAt time.Time) (ActionCard, error) {
	digest, err := CustodyClaimApprovalDigest(claim)
	if err != nil {
		return ActionCard{}, err
	}
	if expiresAt.IsZero() {
		if parsed, err := parsePacketTimestampUTC(claim.ExpiresAtUTC); err == nil {
			expiresAt = parsed
		}
	}
	card := ActionCard{
		Schema:            ActionCardSchema,
		ID:                claim.ClaimID,
		Kind:              "custody_" + strings.ToLower(strings.TrimSpace(claim.Namespace)),
		SwarmID:           claim.SwarmID,
		GateID:            claim.Namespace,
		Title:             sanitizeActionRunes(fmt.Sprintf("[Custody %s] Approve %s", claim.Namespace, claim.ClaimID), 160, charLine),
		Summary:           sanitizeActionRunes(fmt.Sprintf("Swarm: %s\nNamespace: %s\nPayload SHA-256: %s\nClaim Digest: %s", claim.SwarmID, claim.Namespace, claim.PayloadSHA256, digest), 1600, charText),
		Actions:           []ActionOption{{ID: "approve", Label: "Approve", Style: "primary"}, {ID: "deny", Label: "Deny", Style: "destructive"}},
		ExpiresAt:         expiresAt.UTC(),
		Nonce:             digest,
		NexumVersion:      ActionCardNexumVersion,
		AgreementProtocol: ActionCardAgreementProtocol,
	}
	if err := card.Validate(); err != nil {
		return ActionCard{}, err
	}
	return card, nil
}

// VerifyCustodyActionCardReply verifies an owner's signed ActionCardReply for claim
// using action_card.go's ActionCardReplySignDomain, ParseActionCardReplyWire, and
// VerifyActionCardReply helpers.
//
// Enforces non-empty ActionCard + non-empty owner Ed25519 pubkey strictly on
// nex.CustodyNamespaceRelease ("release"), while allowing empty replies on
// autonomous namespaces ("git_push", "ci", "webhook"). Any non-empty reply on any
// namespace is fail-closed verified for Ed25519 signature, approval verb, SwarmID
// binding, claim digest binding, and expiration window.
func VerifyCustodyActionCardReply(
	claim nex.BoundaryProofClaim,
	replyRaw []byte,
	expectedOwnerPub ed25519.PublicKey,
	nowUTC time.Time,
) (bool, error) {
	return VerifyCustodyActionCardReplyWithExpiry(claim, replyRaw, expectedOwnerPub, time.Time{}, nowUTC)
}

// VerifyCustodyActionCardReplyWithExpiry behaves identically to VerifyCustodyActionCardReply
// while also enforcing an optional tighter cardExpiresAt deadline when non-zero.
func VerifyCustodyActionCardReplyWithExpiry(
	claim nex.BoundaryProofClaim,
	replyRaw []byte,
	expectedOwnerPub ed25519.PublicKey,
	cardExpiresAt, nowUTC time.Time,
) (bool, error) {
	ns := strings.ToLower(strings.TrimSpace(claim.Namespace))
	if !nex.ValidCustodyNamespace(ns) {
		return false, fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyActionCard, claim.Namespace)
	}
	requireCard := ns == nex.CustodyNamespaceRelease

	trimmedRaw := bytes.TrimSpace(replyRaw)
	trimmedClaim := bytes.TrimSpace(claim.ActionReply)
	if len(trimmedRaw) > MaxActionCardReplyBytes || len(trimmedClaim) > MaxActionCardReplyBytes {
		return false, fmt.Errorf("%w: reply exceeds %d byte cap", ErrCustodyActionCard, MaxActionCardReplyBytes)
	}
	if len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return false, fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", ErrCustodyActionCard)
	}
	effective := replyRaw
	if len(trimmedRaw) == 0 {
		effective = claim.ActionReply
	}
	if len(bytes.TrimSpace(effective)) == 0 {
		if requireCard {
			return false, fmt.Errorf("%w: %w: namespace %q requires signed ActionCard reply",
				ErrCustodyActionCard, nex.ErrCustodyActionCardRequired, ns)
		}
		return false, nil
	}

	if len(expectedOwnerPub) == 0 {
		return false, fmt.Errorf("%w: non-empty owner Ed25519 public key required", ErrCustodyActionCard)
	}
	if err := validateEd25519PublicKey(expectedOwnerPub); err != nil {
		return false, fmt.Errorf("%w: invalid owner Ed25519 public key: %v", ErrCustodyActionCard, err)
	}

	if len(effective) > MaxActionCardReplyBytes {
		return false, fmt.Errorf("%w: reply %d bytes exceeds %d byte cap",
			ErrCustodyActionCard, len(effective), MaxActionCardReplyBytes)
	}
	reply, isCard, parseErr := ParseActionCardReplyWire(string(effective))
	if !isCard {
		return false, fmt.Errorf("%w: payload is not a %s reply", ErrCustodyActionCard, ActionCardReplySchema)
	}
	if parseErr != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyActionCard, parseErr)
	}
	if err := VerifyActionCardReply(reply, expectedOwnerPub); err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyActionCard, err)
	}

	if !strings.EqualFold(strings.TrimSpace(reply.ActionID), "approve") {
		return false, fmt.Errorf("%w: action_id %q is not an approval", ErrCustodyActionCard, reply.ActionID)
	}
	if strings.TrimSpace(claim.SwarmID) == "" || strings.TrimSpace(reply.SwarmID) == "" ||
		subtle.ConstantTimeCompare([]byte(reply.SwarmID), []byte(claim.SwarmID)) != 1 {
		return false, fmt.Errorf("%w: reply swarm_id %q does not match claim %q",
			ErrCustodyActionCard, reply.SwarmID, claim.SwarmID)
	}

	claimDigest, err := CustodyClaimApprovalDigest(claim)
	if err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyActionCard, err)
	}
	nonceMatch := subtle.ConstantTimeCompare([]byte(reply.Nonce), []byte(claimDigest)) == 1
	cardMatch := subtle.ConstantTimeCompare([]byte(reply.CardID), []byte(claimDigest)) == 1
	gateMatch := subtle.ConstantTimeCompare([]byte(reply.GateID), []byte(claimDigest)) == 1
	if !nonceMatch && !cardMatch && !gateMatch {
		return false, fmt.Errorf("%w: reply does not bind to boundary claim digest", ErrCustodyActionCard)
	}
	if !cardMatch && subtle.ConstantTimeCompare([]byte(reply.CardID), []byte(claim.ClaimID)) != 1 {
		return false, fmt.Errorf("%w: reply card_id %q does not match claim %q",
			ErrCustodyActionCard, reply.CardID, claim.ClaimID)
	}
	if reply.GateID != "" && !gateMatch && reply.GateID != ns && reply.GateID != claim.IdempotencyKey {
		return false, fmt.Errorf("%w: reply gate_id %q does not match claim namespace/idempotency",
			ErrCustodyActionCard, reply.GateID)
	}

	if nowUTC.IsZero() {
		nowUTC = time.Now().UTC()
	} else {
		nowUTC = nowUTC.UTC()
	}
	claimCreated, err := parsePacketTimestampUTC(claim.CreatedAtUTC)
	if err != nil {
		return false, fmt.Errorf("%w: claim created_at_utc: %v", ErrCustodyActionCard, err)
	}
	claimExpires, err := parsePacketTimestampUTC(claim.ExpiresAtUTC)
	if err != nil {
		return false, fmt.Errorf("%w: claim expires_at_utc: %v", ErrCustodyActionCard, err)
	}
	if !claimExpires.After(claimCreated) || claimExpires.Sub(claimCreated) > nex.MaxCustodyClaimAge {
		return false, fmt.Errorf("%w: invalid claim validity window", ErrCustodyActionCard)
	}
	effectiveExpiry := claimExpires
	if !cardExpiresAt.IsZero() && cardExpiresAt.UTC().Before(effectiveExpiry) {
		effectiveExpiry = cardExpiresAt.UTC()
	}
	if nowUTC.Before(claimCreated) || nowUTC.After(effectiveExpiry) {
		return false, fmt.Errorf("%w: action card approval window expired", ErrCustodyActionCard)
	}
	signedAt := reply.SignedAt.UTC()
	if signedAt.After(effectiveExpiry) {
		return false, fmt.Errorf("%w: action card reply signed after expiration", ErrCustodyActionCard)
	}
	if signedAt.After(nowUTC.Add(MaxCustodyClockSkew)) {
		return false, fmt.Errorf("%w: action card reply signed_at is in the future", ErrCustodyActionCard)
	}
	if signedAt.Before(claimCreated.Add(-MaxCustodyClockSkew)) {
		return false, fmt.Errorf("%w: action card reply predates claim issuance", ErrCustodyActionCard)
	}
	return true, nil
}

func custodyPendingKey(peerNum, reqID string) string {
	return peerNum + "\x00" + reqID
}

func truncateCustodyError(msg string) string {
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return ""
	}
	msg = strings.Map(func(r rune) rune {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return ' '
		}
		return r
	}, msg)
	return truncateUTF8Valid(msg, MaxCustodyErrorBytes)
}

func validCustodyToken(s string, maxLen int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > maxLen || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r <= 0x1f || r == 0x7f || r == ' ' || r == '\t' {
			return false
		}
	}
	return true
}

func validCustodyTextToken(s string, maxLen int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > maxLen || strings.TrimSpace(s) != s || !validPacketUTF8NoControl(s) {
		return false
	}
	return true
}

func validateCustodyOutputMap(out map[string]any) error {
	if len(out) == 0 {
		return nil
	}
	if _, err := marshalJSONBounded(out, MaxCustodyOutputBytes, "custody_output"); err != nil {
		return err
	}
	return nil
}

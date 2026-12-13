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
	"log"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"weak"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nectere/internal/telemetry"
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

// CustodyHandler executes authenticated inbound OpCustodyApply and OpCustodyStatus
// RPCs on a custodian daemon. Unset handlers fail closed.
type CustodyHandler interface {
	ApplyCustody(ctx context.Context, meta InboundMessageContext, req CustodyApplyRequest) (CustodyApplyResponse, error)
	CustodyStatus(ctx context.Context, meta InboundMessageContext, req CustodyStatusRequest) (CustodyStatusResponse, error)
}

type custodyReplyEnvelope struct {
	op      string
	payload json.RawMessage
	peerPub *nex.Public
	peerNum string
	callID  string
	recvErr error
}

type pendingCustodyCall struct {
	expectedOp string
	ch         chan custodyReplyEnvelope
}

type peerSessionsCustodyState struct {
	mu      sync.RWMutex
	handler CustodyHandler
	pending map[string]*pendingCustodyCall
}

var (
	custodyStatesMu sync.Mutex
	custodyStates   = make(map[weak.Pointer[PeerSessions]]*peerSessionsCustodyState)
)

func cleanupPeerSessionsCustodyState(wp weak.Pointer[PeerSessions]) {
	custodyStatesMu.Lock()
	delete(custodyStates, wp)
	custodyStatesMu.Unlock()
}

func getOrCreateCustodyState(f *PeerSessions) *peerSessionsCustodyState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	custodyStatesMu.Lock()
	defer custodyStatesMu.Unlock()
	if st := custodyStates[wp]; st != nil {
		return st
	}
	st := &peerSessionsCustodyState{
		pending: make(map[string]*pendingCustodyCall),
	}
	custodyStates[wp] = st
	runtime.AddCleanup(f, cleanupPeerSessionsCustodyState, wp)
	return st
}

func getCustodyState(f *PeerSessions) *peerSessionsCustodyState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	custodyStatesMu.Lock()
	st := custodyStates[wp]
	custodyStatesMu.Unlock()
	return st
}

// SetCustodyHandler registers the inbound handler for OpCustodyApply and OpCustodyStatus
// on f. Passing nil clears the handler and restores fail-closed rejection.
func (f *PeerSessions) SetCustodyHandler(h CustodyHandler) {
	if f == nil {
		return
	}
	st := getOrCreateCustodyState(f)
	st.mu.Lock()
	st.handler = h
	st.mu.Unlock()
}

// CustodyHandler returns the currently registered CustodyHandler on f, or nil.
func (f *PeerSessions) CustodyHandler() CustodyHandler {
	if f == nil {
		return nil
	}
	st := getCustodyState(f)
	if st == nil {
		return nil
	}
	st.mu.RLock()
	h := st.handler
	st.mu.RUnlock()
	return h
}

// SetCustodyHandler registers the inbound CustodyHandler on b's underlying PeerSessions.
func (b *FederationBridge) SetCustodyHandler(h CustodyHandler) {
	b.sessionOwner().SetCustodyHandler(h)
}

// CustodyHandler returns the registered CustodyHandler on b's underlying PeerSessions, or nil.
func (b *FederationBridge) CustodyHandler() CustodyHandler {
	return b.sessionOwner().CustodyHandler()
}

func (f *PeerSessions) handleInboundCustodyOp(ctx context.Context, peerNum, callID string, rawFrameLen int, op remoteOpMessage) {
	if f == nil || f.InitializationError() != nil {
		return
	}
	if rawFrameLen > MaxCustodyFrameBytes || len(op.CustodyPayload) == 0 || len(op.CustodyPayload) > MaxCustodyPayloadBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrFrameTooLarge)
		log.Printf("[comlinkbridge/custody] rejected oversized or empty custody op %s (frame=%d payload=%d) from %.16s",
			op.NectereOp, rawFrameLen, len(op.CustodyPayload), peerNum)
		return
	}

	isReply := op.NectereOp == OpCustodyApplyReply || op.NectereOp == OpCustodyStatusReply

	f.mu.Lock()
	c := f.circuits[peerNum]
	if c == nil || c.callID != callID || c.state != CircuitOnline ||
		(c.protoVersion != ComlinkProtoV2 && c.protoVersion != ComlinkProtoV3) || !c.helloVerified {
		f.mu.Unlock()
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/custody] rejected %s on unverified/offline circuit %.16s", op.NectereOp, peerNum)
		return
	}
	if isReply {
		wkPin, inWorkers := f.allowedWorkers[peerNum]
		pPin, inParents := f.allowedParents[peerNum]
		if c.inbound && !inWorkers && !inParents {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			log.Printf("[comlinkbridge/custody] rejected inbound %s from unallowlisted peer %.16s", op.NectereOp, peerNum)
			return
		}
		if (wkPin != "" && c.peerPubID != wkPin) || (pPin != "" && c.peerPubID != pPin) {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			log.Printf("[comlinkbridge/custody] rejected %s from peer %.16s with mismatched Ed25519 key pin", op.NectereOp, peerNum)
			return
		}
	} else {
		pin, allowed := f.allowedParents[peerNum]
		if !allowed {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerNotAllowed)
			log.Printf("[comlinkbridge/custody] rejected %s from non-allowlisted peer %.16s", op.NectereOp, peerNum)
			return
		}
		if pin != "" && c.peerPubID != pin {
			f.mu.Unlock()
			telemetry.Default().Comlink.ObserveSentinelError(sentinelErrPeerKeyPinMismatch)
			log.Printf("[comlinkbridge/custody] rejected %s from peer %.16s lacking pinned Ed25519 key", op.NectereOp, peerNum)
			return
		}
	}
	if op.MsgID != "" && f.isDuplicateMsg(peerNum, op.MsgID) {
		f.mu.Unlock()
		return
	}
	client := f.client
	daemonID := f.daemonID
	selfID := cmp.Or(f.selfNumber, f.daemonPub.ID())
	meta := f.buildMetaLocked(peerNum, callID, op.MsgID)
	f.mu.Unlock()

	if isReply {
		f.deliverCustodyReply(peerNum, callID, op, meta)
		return
	}

	handler := f.CustodyHandler()
	switch op.NectereOp {
	case OpCustodyApply:
		f.handleInboundCustodyApply(ctx, client, daemonID, selfID, peerNum, callID, meta, op, handler)
	case OpCustodyStatus:
		f.handleInboundCustodyStatus(ctx, client, daemonID, selfID, peerNum, callID, meta, op, handler)
	}
}

func (f *PeerSessions) deliverCustodyReply(peerNum, callID string, op remoteOpMessage, meta InboundMessageContext) {
	reqID := strings.TrimSpace(op.CustodyRequestID)
	if reqID == "" {
		return
	}
	st := getCustodyState(f)
	if st == nil {
		return
	}
	key := custodyPendingKey(peerNum, reqID)
	st.mu.Lock()
	waiter := st.pending[key]
	if waiter != nil && waiter.expectedOp == op.NectereOp {
		delete(st.pending, key)
	} else {
		waiter = nil
	}
	st.mu.Unlock()
	if waiter == nil {
		return
	}
	select {
	case waiter.ch <- custodyReplyEnvelope{
		op:      op.NectereOp,
		payload: slices.Clone(op.CustodyPayload),
		peerPub: meta.PeerPub,
		peerNum: peerNum,
		callID:  callID,
	}:
	default:
	}
}

func (f *PeerSessions) handleInboundCustodyApply(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, peerNum, callID string,
	meta InboundMessageContext,
	op remoteOpMessage,
	handler CustodyHandler,
) {
	var req CustodyApplyRequest
	if err := json.Unmarshal(op.CustodyPayload, &req); err != nil {
		log.Printf("[comlinkbridge/custody] rejected malformed custody_apply from %.16s: %v", peerNum, err)
		if validCustodyToken(op.CustodyRequestID, MaxCustodyIDBytes, false) {
			f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, op.CustodyRequestID, "", "malformed custody_apply payload")
		}
		return
	}
	if op.CustodyRequestID != "" && op.CustodyRequestID != req.RequestID {
		log.Printf("[comlinkbridge/custody] rejected custody_apply request_id mismatch from %.16s", peerNum)
		return
	}
	if handler == nil {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/custody] rejected custody_apply from %.16s: custody handler unset", peerNum)
		f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, req.RequestID, req.IdempotencyKey, ErrCustodyHandlerUnset.Error())
		return
	}
	if err := req.Validate(); err != nil {
		log.Printf("[comlinkbridge/custody] rejected invalid custody_apply from %.16s: %v", peerNum, err)
		f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, req.RequestID, req.IdempotencyKey, err.Error())
		return
	}

	resp, hErr := handler.ApplyCustody(ctx, meta, req)
	resp = resp.Clone()
	resp.RequestID = req.RequestID
	if resp.IdempotencyKey == "" {
		resp.IdempotencyKey = req.IdempotencyKey
	}
	if resp.CustodianPeerID == "" {
		resp.CustodianPeerID = selfID
	}
	if hErr != nil {
		resp.Confirmed = false
		if resp.Error == "" {
			resp.Error = truncateCustodyError(hErr.Error())
		}
	}
	if resp.TimestampUTC == "" {
		resp.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if len(resp.Signature) == 0 && len(daemonID.Signing) == ed25519.PrivateKeySize {
		signed, sErr := SignCustodyApplyResponse(daemonID.Signing, resp)
		if sErr != nil {
			f.sendSignedCustodyApplyError(ctx, client, daemonID, selfID, callID, req.RequestID, req.IdempotencyKey, sErr.Error())
			return
		}
		resp = signed
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyApplyReply, req.RequestID, resp)
}

func (f *PeerSessions) handleInboundCustodyStatus(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, peerNum, callID string,
	meta InboundMessageContext,
	op remoteOpMessage,
	handler CustodyHandler,
) {
	var req CustodyStatusRequest
	if err := json.Unmarshal(op.CustodyPayload, &req); err != nil {
		log.Printf("[comlinkbridge/custody] rejected malformed custody_status from %.16s: %v", peerNum, err)
		return
	}
	if op.CustodyRequestID != "" && op.CustodyRequestID != req.RequestID {
		log.Printf("[comlinkbridge/custody] rejected custody_status request_id mismatch from %.16s", peerNum)
		return
	}
	if handler == nil {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrUnauthorizedStream)
		log.Printf("[comlinkbridge/custody] rejected custody_status from %.16s: custody handler unset", peerNum)
		if err := req.Validate(); err == nil {
			f.sendSignedCustodyStatusError(ctx, client, daemonID, selfID, callID, req, ErrCustodyHandlerUnset.Error())
		}
		return
	}
	if err := req.Validate(); err != nil {
		log.Printf("[comlinkbridge/custody] rejected invalid custody_status from %.16s: %v", peerNum, err)
		if validCustodyToken(req.RequestID, MaxCustodyIDBytes, false) &&
			validCustodyToken(req.SwarmID, MaxCustodyIDBytes, false) &&
			nex.ValidCustodyNamespace(req.Namespace) &&
			validCustodyToken(req.IdempotencyKey, MaxCustodyIDBytes, false) {
			f.sendSignedCustodyStatusError(ctx, client, daemonID, selfID, callID, req, err.Error())
		}
		return
	}

	resp, hErr := handler.CustodyStatus(ctx, meta, req)
	resp = resp.Clone()
	resp.RequestID = req.RequestID
	resp.SwarmID = req.SwarmID
	resp.Namespace = req.Namespace
	resp.IdempotencyKey = req.IdempotencyKey
	if resp.CustodianPeerID == "" {
		resp.CustodianPeerID = selfID
	}
	if hErr != nil {
		resp.Confirmed = false
		if resp.Error == "" {
			resp.Error = truncateCustodyError(hErr.Error())
		}
	}
	if resp.TimestampUTC == "" {
		resp.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if len(resp.Signature) == 0 && len(daemonID.Signing) == ed25519.PrivateKeySize {
		signed, sErr := SignCustodyStatusResponse(daemonID.Signing, resp)
		if sErr != nil {
			f.sendSignedCustodyStatusError(ctx, client, daemonID, selfID, callID, req, sErr.Error())
			return
		}
		resp = signed
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyStatusReply, req.RequestID, resp)
}

func (f *PeerSessions) sendSignedCustodyApplyError(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, callID, reqID, idemKey, errMsg string,
) {
	if client == nil || callID == "" || !validCustodyToken(reqID, MaxCustodyIDBytes, false) {
		return
	}
	if !validCustodyToken(idemKey, MaxCustodyIDBytes, true) {
		idemKey = ""
	}
	custodianID := cmp.Or(selfID, "custodian")
	if !validCustodyTextToken(custodianID, MaxCustodyIDBytes, false) {
		custodianID = "custodian"
	}
	resp := CustodyApplyResponse{
		RequestID:       reqID,
		IdempotencyKey:  idemKey,
		Confirmed:       false,
		CustodianPeerID: custodianID,
		Error:           truncateCustodyError(errMsg),
		TimestampUTC:    time.Now().UTC().Format(time.RFC3339Nano),
	}
	if len(daemonID.Signing) == ed25519.PrivateKeySize {
		if signed, err := SignCustodyApplyResponse(daemonID.Signing, resp); err == nil {
			resp = signed
		}
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyApplyReply, reqID, resp)
}

func (f *PeerSessions) sendSignedCustodyStatusError(
	ctx context.Context,
	client *Client,
	daemonID nex.Identity,
	selfID, callID string,
	req CustodyStatusRequest,
	errMsg string,
) {
	if client == nil || callID == "" {
		return
	}
	resp := CustodyStatusResponse{
		RequestID:       req.RequestID,
		SwarmID:         req.SwarmID,
		Namespace:       req.Namespace,
		IdempotencyKey:  req.IdempotencyKey,
		Found:           false,
		Confirmed:       false,
		CustodianPeerID: cmp.Or(selfID, "custodian"),
		Error:           truncateCustodyError(errMsg),
		TimestampUTC:    time.Now().UTC().Format(time.RFC3339Nano),
	}
	if len(daemonID.Signing) == ed25519.PrivateKeySize {
		if signed, err := SignCustodyStatusResponse(daemonID.Signing, resp); err == nil {
			resp = signed
		}
	}
	f.sendCustodyReplyFrame(ctx, client, callID, OpCustodyStatusReply, req.RequestID, resp)
}

func (f *PeerSessions) sendCustodyReplyFrame(ctx context.Context, client *Client, callID, opName, reqID string, payloadObj any) {
	if client == nil || callID == "" {
		return
	}
	payloadRaw, err := marshalJSONBounded(payloadObj, MaxCustodyPayloadBytes, opName)
	if err != nil {
		log.Printf("[comlinkbridge/custody] reply %s exceeds payload cap: %v", opName, err)
		return
	}
	frameRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:        opName,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            newMsgID(),
		CustodyRequestID: reqID,
		CustodyPayload:   payloadRaw,
	})
	if err != nil || len(frameRaw) > MaxCustodyFrameBytes {
		log.Printf("[comlinkbridge/custody] reply %s frame invalid or oversized (len=%d err=%v)", opName, len(frameRaw), err)
		return
	}
	_ = client.SayFrame(ctx, callID, string(frameRaw))
}

func (f *PeerSessions) ensureCustodyCircuit(ctx context.Context, peer string) (peerNum, callID string, peerPub *nex.Public, client *Client, err error) {
	if f == nil {
		return "", "", nil, nil, fmt.Errorf("%w: peer sessions unavailable", swarm.ErrExternalCustodianUnavailable)
	}
	if err := f.InitializationError(); err != nil {
		return "", "", nil, nil, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianUnavailable, err)
	}
	peer = strings.TrimSpace(peer)
	if peer == "" {
		return "", "", nil, nil, fmt.Errorf("%w: custodian peer is required", swarm.ErrExternalCustodianUnavailable)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	resolved := peer
	f.mu.Lock()
	client = f.client
	c := f.circuits[resolved]
	if c == nil && client != nil && !numberBase36Regex.MatchString(resolved) {
		f.mu.Unlock()
		num, rErr := client.ResolvePeerNumber(ctx, peer)
		if rErr != nil {
			return "", "", nil, nil, fmt.Errorf("%w: resolve custodian peer %q: %v", swarm.ErrExternalCustodianUnavailable, peer, rErr)
		}
		resolved = num
		f.mu.Lock()
		c = f.circuits[resolved]
	}

	if c == nil || c.state == CircuitClosed {
		if client == nil {
			f.mu.Unlock()
			return "", "", nil, nil, fmt.Errorf("%w: no active circuit for custodian peer %q", swarm.ErrExternalCustodianUnavailable, peer)
		}
		f.mu.Unlock()
		if err := f.dialCustodyCircuit(ctx, client, resolved, peer); err != nil {
			return "", "", nil, nil, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianUnavailable, err)
		}
	} else {
		f.mu.Unlock()
	}

	helloTimeout := f.helloTimeout
	if helloTimeout <= 0 {
		helloTimeout = DefaultHelloTimeout
	}
	waitDeadline := time.Now().Add(max(helloTimeout*3, 3*time.Second))
	if dl, ok := ctx.Deadline(); ok && dl.Before(waitDeadline) {
		waitDeadline = dl
	}

	pollInterval := 2 * time.Millisecond
	for {
		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			return "", "", nil, nil, fmt.Errorf("%w: peer sessions closed", swarm.ErrExternalCustodianUnavailable)
		}
		curClient := f.client
		cur := f.circuits[resolved]
		if cur != nil && cur.state == CircuitOnline && cur.answered &&
			(cur.protoVersion == ComlinkProtoV2 || cur.protoVersion == ComlinkProtoV3) &&
			cur.helloVerified && cur.callID != "" {
			var pubCopy *nex.Public
			if cur.peerPub != nil {
				cp := *cur.peerPub
				pubCopy = &cp
			}
			cid := cur.callID
			f.mu.Unlock()
			if curClient == nil {
				return "", "", nil, nil, fmt.Errorf("%w: comlink client unavailable", swarm.ErrExternalCustodianUnavailable)
			}
			return resolved, cid, pubCopy, curClient, nil
		}
		f.mu.Unlock()

		if time.Now().After(waitDeadline) {
			return "", "", nil, nil, fmt.Errorf("%w: custodian peer %.16s circuit not online/verified", swarm.ErrExternalCustodianUnavailable, resolved)
		}
		select {
		case <-ctx.Done():
			return "", "", nil, nil, fmt.Errorf("%w: %v", swarm.ErrExternalCustodianUnavailable, ctx.Err())
		case <-time.After(pollInterval):
			if pollInterval < 15*time.Millisecond {
				pollInterval *= 2
			}
		}
	}
}

func (f *PeerSessions) dialCustodyCircuit(ctx context.Context, client *Client, peerNum, peerSpec string) error {
	if !numberBase36Regex.MatchString(peerNum) {
		num, err := client.ResolvePeerNumber(ctx, peerSpec)
		if err != nil {
			return err
		}
		peerNum = num
	}
	online, err := client.Whois(ctx, peerNum)
	if err != nil {
		return fmt.Errorf("whois %q: %w", peerSpec, err)
	}
	if !online {
		return fmt.Errorf("custodian peer %q is offline", peerSpec)
	}

	now := time.Now().UTC()
	var dialDone chan struct{}
	var c *hostCircuit
	f.mu.Lock()
	for {
		if f.closed {
			f.mu.Unlock()
			return errors.New("peer sessions closed")
		}
		existing := f.circuits[peerNum]
		if existing == nil || existing.state == CircuitClosed {
			dialDone = make(chan struct{})
			c = &hostCircuit{
				peerNumber:   peerNum,
				peerSpec:     peerSpec,
				state:        CircuitDialing,
				dialing:      true,
				dialDone:     dialDone,
				streams:      make(map[streamKey]*virtualStream),
				protocols:    make(map[string]string),
				lastActivity: now,
			}
			f.circuits[peerNum] = c
			f.mu.Unlock()
			break
		}
		if existing.dialing && existing.dialDone != nil && existing.callID == "" {
			waitCh := existing.dialDone
			f.mu.Unlock()
			select {
			case <-waitCh:
				f.mu.Lock()
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		f.mu.Unlock()
		return nil
	}

	callID, err := client.Dial(ctx, peerNum)
	f.mu.Lock()
	c.dialing = false
	var closeDialDone chan struct{}
	if c.dialDone == dialDone {
		c.dialDone = nil
		closeDialDone = dialDone
	}
	if err != nil {
		if cur := f.circuits[peerNum]; cur == c && cur.callID == "" && len(cur.streams) == 0 && !cur.inbound && !f.isWorkspacePeerLocked(peerNum) {
			cur.state = CircuitClosed
			delete(f.circuits, peerNum)
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		return fmt.Errorf("dial custodian peer %q: %w", peerSpec, err)
	}
	if cur := f.circuits[peerNum]; cur != c {
		existingCall := ""
		if cur != nil && cur.state != CircuitClosed {
			existingCall = cur.callID
		}
		f.mu.Unlock()
		if closeDialDone != nil {
			close(closeDialDone)
		}
		if existingCall != callID {
			_ = client.Hangup(ctx, callID)
		}
		if cur == nil || cur.state == CircuitClosed {
			return fmt.Errorf("custodian circuit closed during dial for %q", peerSpec)
		}
		return nil
	}
	var duplicateCall string
	if c.callID == "" {
		c.callID = callID
		f.callToPeer[callID] = peerNum
	} else if c.callID != callID {
		duplicateCall = callID
	}
	f.mu.Unlock()
	if closeDialDone != nil {
		close(closeDialDone)
	}
	if duplicateCall != "" {
		_ = client.Hangup(ctx, duplicateCall)
	}
	return nil
}

func (f *PeerSessions) invokeCustodyRPC(
	ctx context.Context,
	peer, reqOp, replyOp, reqID string,
	payload any,
) (json.RawMessage, string, *nex.Public, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultCustodyRPCTimeout)
		defer cancel()
	}

	payloadRaw, err := marshalJSONBounded(payload, MaxCustodyPayloadBytes, reqOp)
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: %v", ErrCustodyFrameTooLarge, err)
	}

	peerNum, callID, peerPub, client, err := f.ensureCustodyCircuit(ctx, peer)
	if err != nil {
		return nil, "", nil, err
	}

	frameRaw, err := json.Marshal(remoteOpMessage{
		NectereOp:        reqOp,
		ProtoVersion:     ComlinkProtoV2,
		MsgID:            newMsgID(),
		CustodyRequestID: reqID,
		CustodyPayload:   payloadRaw,
	})
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: marshal custody frame: %v", ErrCustodyInvalidRequest, err)
	}
	if len(frameRaw) > MaxCustodyFrameBytes {
		return nil, "", nil, fmt.Errorf("%w: frame %d bytes exceeds %d", ErrCustodyFrameTooLarge, len(frameRaw), MaxCustodyFrameBytes)
	}

	st := getOrCreateCustodyState(f)
	key := custodyPendingKey(peerNum, reqID)
	waiter := &pendingCustodyCall{
		expectedOp: replyOp,
		ch:         make(chan custodyReplyEnvelope, 1),
	}
	st.mu.Lock()
	if _, dup := st.pending[key]; dup {
		st.mu.Unlock()
		return nil, "", nil, fmt.Errorf("%w: duplicate in-flight custody request_id %q", ErrCustodyInvalidRequest, reqID)
	}
	st.pending[key] = waiter
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		if st.pending[key] == waiter {
			delete(st.pending, key)
		}
		st.mu.Unlock()
	}()

	if err := client.SayFrame(ctx, callID, string(frameRaw)); err != nil {
		return nil, "", nil, fmt.Errorf("%w: send %s: %v", swarm.ErrExternalCustodianUnavailable, reqOp, err)
	}

	select {
	case env := <-waiter.ch:
		if env.recvErr != nil {
			return nil, peerNum, peerPub, env.recvErr
		}
		effPub := peerPub
		if env.peerPub != nil {
			effPub = env.peerPub
		}
		return env.payload, peerNum, effPub, nil
	case <-ctx.Done():
		return nil, peerNum, peerPub, fmt.Errorf("%w: await %s: %v", swarm.ErrExternalCustodianUnavailable, replyOp, ctx.Err())
	}
}

// SendCustodyApply dispatches an authenticated OpCustodyApply RPC to peer and verifies
// the returned CustodyApplyResponse signature against the circuit's verified daemon key
// (when available).
func (f *PeerSessions) SendCustodyApply(ctx context.Context, peer string, req CustodyApplyRequest) (CustodyApplyResponse, error) {
	return f.sendCustodyApplyWithPin(ctx, peer, req, nil)
}

// SendCustodyApply dispatches an authenticated OpCustodyApply RPC via b's PeerSessions.
func (b *FederationBridge) SendCustodyApply(ctx context.Context, peer string, req CustodyApplyRequest) (CustodyApplyResponse, error) {
	return b.sessionOwner().SendCustodyApply(ctx, peer, req)
}

func (f *PeerSessions) sendCustodyApplyWithPin(
	ctx context.Context,
	peer string,
	req CustodyApplyRequest,
	resolvePin func(resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool),
) (CustodyApplyResponse, error) {
	if f == nil {
		return CustodyApplyResponse{}, fmt.Errorf("%w: peer sessions unavailable", swarm.ErrExternalCustodianUnavailable)
	}
	if req.RequestID == "" {
		req.RequestID = "cust-" + generateRandomHex(16)
	}
	if req.IdempotencyKey == "" {
		req.IdempotencyKey = req.Claim.IdempotencyKey
	}
	if req.SourcePeer == "" {
		f.mu.Lock()
		req.SourcePeer = cmp.Or(f.selfNumber, f.daemonPub.ID())
		f.mu.Unlock()
	}
	if req.Namespace == "" {
		req.Namespace = req.Claim.Namespace
	}
	if req.TimestampUTC == "" {
		req.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if err := req.Validate(); err != nil {
		return CustodyApplyResponse{}, err
	}

	raw, peerNum, circuitPub, err := f.invokeCustodyRPC(ctx, peer, OpCustodyApply, OpCustodyApplyReply, req.RequestID, req)
	if err != nil {
		return CustodyApplyResponse{}, err
	}
	if len(raw) == 0 || len(raw) > MaxCustodyPayloadBytes {
		return CustodyApplyResponse{}, fmt.Errorf("%w: invalid custody_apply_reply payload size %d", ErrCustodyFrameTooLarge, len(raw))
	}
	var resp CustodyApplyResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return CustodyApplyResponse{}, fmt.Errorf("%w: decode custody_apply_reply: %v", ErrCustodyResponseSignature, err)
	}
	if resp.RequestID != req.RequestID {
		return CustodyApplyResponse{}, fmt.Errorf("%w: reply request_id %q != %q", ErrCustodyResponseSignature, resp.RequestID, req.RequestID)
	}
	if resp.IdempotencyKey != "" && resp.IdempotencyKey != req.IdempotencyKey {
		return CustodyApplyResponse{}, fmt.Errorf("%w: reply idempotency_key %q != %q", ErrCustodyResponseSignature, resp.IdempotencyKey, req.IdempotencyKey)
	}

	var expectedPub ed25519.PublicKey
	var hasPin bool
	if resolvePin != nil {
		expectedPub, hasPin = resolvePin(peerNum, circuitPub)
	} else if circuitPub != nil {
		expectedPub, hasPin = ed25519.PublicKey(circuitPub.Signing), true
	}
	if hasPin {
		if err := VerifyCustodyApplyResponse(resp, expectedPub); err != nil {
			return CustodyApplyResponse{}, err
		}
	} else if err := resp.ValidateFields(); err != nil {
		return CustodyApplyResponse{}, err
	}
	return resp, nil
}

// SendCustodyStatus dispatches an authenticated OpCustodyStatus RPC to peer and verifies
// the returned CustodyStatusResponse signature against the circuit's verified daemon key
// (when available).
func (f *PeerSessions) SendCustodyStatus(ctx context.Context, peer string, req CustodyStatusRequest) (CustodyStatusResponse, error) {
	return f.sendCustodyStatusWithPin(ctx, peer, req, nil)
}

// SendCustodyStatus dispatches an authenticated OpCustodyStatus RPC via b's PeerSessions.
func (b *FederationBridge) SendCustodyStatus(ctx context.Context, peer string, req CustodyStatusRequest) (CustodyStatusResponse, error) {
	return b.sessionOwner().SendCustodyStatus(ctx, peer, req)
}

func (f *PeerSessions) sendCustodyStatusWithPin(
	ctx context.Context,
	peer string,
	req CustodyStatusRequest,
	resolvePin func(resolvedPeerNum string, circuitPub *nex.Public) (ed25519.PublicKey, bool),
) (CustodyStatusResponse, error) {
	if f == nil {
		return CustodyStatusResponse{}, fmt.Errorf("%w: peer sessions unavailable", swarm.ErrExternalCustodianUnavailable)
	}
	if req.RequestID == "" {
		req.RequestID = "custst-" + generateRandomHex(16)
	}
	if req.SourcePeer == "" {
		f.mu.Lock()
		req.SourcePeer = cmp.Or(f.selfNumber, f.daemonPub.ID())
		f.mu.Unlock()
	}
	if req.TimestampUTC == "" {
		req.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if err := req.Validate(); err != nil {
		return CustodyStatusResponse{}, err
	}

	raw, peerNum, circuitPub, err := f.invokeCustodyRPC(ctx, peer, OpCustodyStatus, OpCustodyStatusReply, req.RequestID, req)
	if err != nil {
		return CustodyStatusResponse{}, err
	}
	if len(raw) == 0 || len(raw) > MaxCustodyPayloadBytes {
		return CustodyStatusResponse{}, fmt.Errorf("%w: invalid custody_status_reply payload size %d", ErrCustodyFrameTooLarge, len(raw))
	}
	var resp CustodyStatusResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		return CustodyStatusResponse{}, fmt.Errorf("%w: decode custody_status_reply: %v", ErrCustodyResponseSignature, err)
	}
	if resp.RequestID != req.RequestID {
		return CustodyStatusResponse{}, fmt.Errorf("%w: status reply request_id %q != %q", ErrCustodyResponseSignature, resp.RequestID, req.RequestID)
	}
	if resp.SwarmID != req.SwarmID || resp.Namespace != req.Namespace || resp.IdempotencyKey != req.IdempotencyKey {
		return CustodyStatusResponse{}, fmt.Errorf("%w: status reply scope mismatch", ErrCustodyResponseSignature)
	}

	var expectedPub ed25519.PublicKey
	var hasPin bool
	if resolvePin != nil {
		expectedPub, hasPin = resolvePin(peerNum, circuitPub)
	} else if circuitPub != nil {
		expectedPub, hasPin = ed25519.PublicKey(circuitPub.Signing), true
	}
	if hasPin {
		if err := VerifyCustodyStatusResponse(resp, expectedPub); err != nil {
			return CustodyStatusResponse{}, err
		}
	} else if err := resp.ValidateFields(); err != nil {
		return CustodyStatusResponse{}, err
	}
	return resp, nil
}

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

package execagents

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

	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Wire-Compatible Canonical Signing & Verification (Zero comlinkbridge imports) ---

// Clone returns a deep detached copy of r.
func (r CustodyGateApplyResponse) Clone() CustodyGateApplyResponse {
	out := r
	out.Signature = slices.Clone(r.Signature)
	if r.Output != nil {
		out.Output = maps.Clone(r.Output)
	}
	return out
}

// ValidateFields checks structural and boundedness invariants on r (excluding signature).
func (r CustodyGateApplyResponse) ValidateFields() error {
	if !validCustodyGateToken(r.RequestID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid request_id", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateToken(r.IdempotencyKey, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid idempotency_key", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.CustodianPeerID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyGateResponseSig)
	}
	if r.Confirmed {
		if !isValidCustodySHA256Hex(r.PolicyHash) {
			return fmt.Errorf("%w: confirmed custody response requires 64-char hex policy_hash", ErrCustodyGateResponseSig)
		}
	} else if r.PolicyHash != "" && !isValidCustodySHA256Hex(r.PolicyHash) {
		return fmt.Errorf("%w: malformed policy_hash", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.ExternalReceiptID, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid external_receipt_id", ErrCustodyGateResponseSig)
	}
	if r.PayloadSHA256 != "" && !isValidCustodySHA256Hex(r.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrCustodyGateResponseSig)
	}
	if len(r.Error) > MaxCustodyGateErrorBytes || !validCustodyUTF8NoControl(r.Error) {
		return fmt.Errorf("%w: invalid error field", ErrCustodyGateResponseSig)
	}
	if len(r.Output) > 0 {
		if _, err := marshalCustodyJSONBounded(r.Output, MaxCustodyGateOutputBytes, "custody_output"); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
	}
	if _, err := parseCustodyTimestampUTC(r.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if _, err := marshalCustodyJSONBounded(r, MaxCustodyGateResponseBytes, "custody_apply_response"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return nil
}

// CanonicalSigningBytes returns the exact domain-separated bytes signed by
// comlinkbridge.SignCustodyApplyResponse ("comlink/custody-apply-response/v1\x00" + JSON).
func (r CustodyGateApplyResponse) CanonicalSigningBytes() ([]byte, error) {
	body, err := json.Marshal(custodyGateApplyResponseSigningPayload{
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
		return nil, fmt.Errorf("%w: marshal response signing payload: %v", ErrCustodyGateResponseSig, err)
	}
	out := make([]byte, 0, len(CustodyGateApplyResponseSignDomain)+len(body))
	out = append(out, CustodyGateApplyResponseSignDomain...)
	out = append(out, body...)
	return out, nil
}

// SignCustodyGateApplyResponse validates, normalizes TimestampUTC, and Ed25519-signs resp
// under CustodyGateApplyResponseSignDomain matching comlinkbridge.SignCustodyApplyResponse verbatim.
func SignCustodyGateApplyResponse(priv ed25519.PrivateKey, resp CustodyGateApplyResponse) (CustodyGateApplyResponse, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrCustodyGateResponseSig, ed25519.PrivateKeySize, len(priv))
	}
	out := resp.Clone()
	out.Signature = nil
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parseCustodyTimestampUTC(out.TimestampUTC)
		if err != nil {
			return CustodyGateApplyResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if err := out.ValidateFields(); err != nil {
		return CustodyGateApplyResponse{}, err
	}
	msg, err := out.CanonicalSigningBytes()
	if err != nil {
		return CustodyGateApplyResponse{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := marshalCustodyJSONBounded(out, MaxCustodyGateResponseBytes, "custody_apply_response"); err != nil {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return out, nil
}

// VerifyCustodyGateApplyResponse verifies resp invariants and its Ed25519 signature against expectedPub.
func VerifyCustodyGateApplyResponse(resp CustodyGateApplyResponse, expectedPub ed25519.PublicKey) error {
	if err := validateCustodyEd25519Pub(expectedPub); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if err := resp.ValidateFields(); err != nil {
		return err
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrCustodyGateResponseSig, ed25519.SignatureSize, len(resp.Signature))
	}
	msg, err := resp.CanonicalSigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedPub, msg, resp.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrCustodyGateResponseSig)
	}
	return nil
}

// Clone returns a deep detached copy of r.
func (r CustodyGateStatusResponse) Clone() CustodyGateStatusResponse {
	out := r
	out.Signature = slices.Clone(r.Signature)
	if r.Output != nil {
		out.Output = maps.Clone(r.Output)
	}
	return out
}

// ValidateFields checks structural and boundedness invariants on CustodyGateStatusResponse.
func (r CustodyGateStatusResponse) ValidateFields() error {
	if !validCustodyGateToken(r.RequestID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status request_id", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateToken(r.SwarmID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status swarm_id", ErrCustodyGateResponseSig)
	}
	if !nex.ValidCustodyNamespace(r.Namespace) {
		return fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyGateResponseSig, r.Namespace)
	}
	if !validCustodyGateToken(r.IdempotencyKey, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status idempotency_key", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.Status, 64, true) {
		return fmt.Errorf("%w: invalid status label", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.CustodianPeerID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid custodian_peer_id", ErrCustodyGateResponseSig)
	}
	if r.Confirmed {
		if !isValidCustodySHA256Hex(r.PolicyHash) {
			return fmt.Errorf("%w: confirmed custody status requires 64-char hex policy_hash", ErrCustodyGateResponseSig)
		}
	} else if r.PolicyHash != "" && !isValidCustodySHA256Hex(r.PolicyHash) {
		return fmt.Errorf("%w: malformed policy_hash", ErrCustodyGateResponseSig)
	}
	if !validCustodyGateTextToken(r.ExternalReceiptID, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid external_receipt_id", ErrCustodyGateResponseSig)
	}
	if r.PayloadSHA256 != "" && !isValidCustodySHA256Hex(r.PayloadSHA256) {
		return fmt.Errorf("%w: malformed payload_sha256", ErrCustodyGateResponseSig)
	}
	if len(r.Error) > MaxCustodyGateErrorBytes || !validCustodyUTF8NoControl(r.Error) {
		return fmt.Errorf("%w: invalid error field", ErrCustodyGateResponseSig)
	}
	if len(r.Output) > 0 {
		if _, err := marshalCustodyJSONBounded(r.Output, MaxCustodyGateOutputBytes, "custody_output"); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
	}
	if _, err := parseCustodyTimestampUTC(r.TimestampUTC); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if _, err := marshalCustodyJSONBounded(r, MaxCustodyGateResponseBytes, "custody_status_response"); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return nil
}

// CanonicalSigningBytes returns the exact domain-separated bytes signed by
// comlinkbridge.SignCustodyStatusResponse ("comlink/custody-status-response/v1\x00" + JSON).
func (r CustodyGateStatusResponse) CanonicalSigningBytes() ([]byte, error) {
	body, err := json.Marshal(custodyGateStatusResponseSigningPayload{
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
		return nil, fmt.Errorf("%w: marshal status response signing payload: %v", ErrCustodyGateResponseSig, err)
	}
	out := make([]byte, 0, len(CustodyGateStatusResponseSignDomain)+len(body))
	out = append(out, CustodyGateStatusResponseSignDomain...)
	out = append(out, body...)
	return out, nil
}

// SignCustodyGateStatusResponse validates, normalizes TimestampUTC, and Ed25519-signs resp.
func SignCustodyGateStatusResponse(priv ed25519.PrivateKey, resp CustodyGateStatusResponse) (CustodyGateStatusResponse, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrCustodyGateResponseSig, ed25519.PrivateKeySize, len(priv))
	}
	out := resp.Clone()
	out.Signature = nil
	if out.TimestampUTC == "" {
		out.TimestampUTC = time.Now().UTC().Format(time.RFC3339Nano)
	} else {
		ts, err := parseCustodyTimestampUTC(out.TimestampUTC)
		if err != nil {
			return CustodyGateStatusResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
		}
		out.TimestampUTC = ts.Format(time.RFC3339Nano)
	}
	if err := out.ValidateFields(); err != nil {
		return CustodyGateStatusResponse{}, err
	}
	msg, err := out.CanonicalSigningBytes()
	if err != nil {
		return CustodyGateStatusResponse{}, err
	}
	out.Signature = ed25519.Sign(priv, msg)
	if _, err := marshalCustodyJSONBounded(out, MaxCustodyGateResponseBytes, "custody_status_response"); err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	return out, nil
}

// VerifyCustodyGateStatusResponse verifies resp invariants and its Ed25519 signature against expectedPub.
func VerifyCustodyGateStatusResponse(resp CustodyGateStatusResponse, expectedPub ed25519.PublicKey) error {
	if err := validateCustodyEd25519Pub(expectedPub); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateResponseSig, err)
	}
	if err := resp.ValidateFields(); err != nil {
		return err
	}
	if len(resp.Signature) != ed25519.SignatureSize {
		return fmt.Errorf("%w: expected %d-byte signature, got %d",
			ErrCustodyGateResponseSig, ed25519.SignatureSize, len(resp.Signature))
	}
	msg, err := resp.CanonicalSigningBytes()
	if err != nil {
		return err
	}
	if !ed25519.Verify(expectedPub, msg, resp.Signature) {
		return fmt.Errorf("%w: Ed25519 verification failed", ErrCustodyGateResponseSig)
	}
	return nil
}

// --- ActionCard Reply Verification (Matches comlinkbridge/action_card.go & custody_rpc.go verbatim) ---

// CustodyClaimApprovalDigest computes the canonical BoundaryProofClaim SHA-256
// digest excluding ActionReply, matching comlinkbridge.CustodyClaimApprovalDigest verbatim.
func CustodyClaimApprovalDigest(claim nex.BoundaryProofClaim) (string, error) {
	clean := claim
	clean.ActionReply = nil
	return nex.ComputeBoundaryClaimDigest(clean)
}

type custodyActionCardReply struct {
	Schema       string    `json:"schema"`
	CardID       string    `json:"card_id"`
	ActionID     string    `json:"action_id"`
	Text         string    `json:"text,omitempty"`
	Nonce        string    `json:"nonce"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	GateID       string    `json:"gate_id,omitempty"`
	CallID       string    `json:"call_id,omitempty"`
	SignerNumber string    `json:"signer_number,omitempty"`
	OwnerPubKey  []byte    `json:"owner_pub_key"`
	SignedAt     time.Time `json:"signed_at"`
	Signature    []byte    `json:"signature"`
}

type custodyActionCardReplySigningPayload struct {
	Schema       string    `json:"schema"`
	CardID       string    `json:"card_id"`
	ActionID     string    `json:"action_id"`
	Text         string    `json:"text,omitempty"`
	Nonce        string    `json:"nonce"`
	SwarmID      string    `json:"swarm_id,omitempty"`
	TaskName     string    `json:"task_name,omitempty"`
	GateID       string    `json:"gate_id,omitempty"`
	CallID       string    `json:"call_id,omitempty"`
	SignerNumber string    `json:"signer_number,omitempty"`
	OwnerPubKey  []byte    `json:"owner_pub_key"`
	SignedAt     time.Time `json:"signed_at"`
}

func (r custodyActionCardReply) signingBytes() []byte {
	raw, _ := json.Marshal(custodyActionCardReplySigningPayload{
		Schema:       r.Schema,
		CardID:       r.CardID,
		ActionID:     r.ActionID,
		Text:         r.Text,
		Nonce:        r.Nonce,
		SwarmID:      r.SwarmID,
		TaskName:     r.TaskName,
		GateID:       r.GateID,
		CallID:       r.CallID,
		SignerNumber: r.SignerNumber,
		OwnerPubKey:  r.OwnerPubKey,
		SignedAt:     r.SignedAt.UTC(),
	})
	return append(append([]byte(CustodyGateActionCardSignDomain), 0), raw...)
}

func (r custodyActionCardReply) validateFields() error {
	if r.Schema != CustodyGateActionCardReplySchema {
		return errors.New("action_card_reply: unexpected schema")
	}
	if !validCustodyActionRunes(r.CardID, 128, false, custodyCharToken) {
		return errors.New("action_card_reply: invalid card_id")
	}
	if !validCustodyActionRunes(r.ActionID, 64, false, custodyCharToken) {
		return errors.New("action_card_reply: invalid action_id")
	}
	if !validCustodyActionRunes(r.Text, 2000, true, custodyCharText) {
		return errors.New("action_card_reply: invalid text")
	}
	if !validCustodyActionRunes(r.Nonce, 128, false, custodyCharToken) {
		return errors.New("action_card_reply: invalid nonce")
	}
	for _, meta := range []string{r.SwarmID, r.TaskName, r.GateID, r.CallID, r.SignerNumber} {
		if !validCustodyActionRunes(meta, 128, true, custodyCharToken) {
			return errors.New("action_card_reply: invalid metadata field")
		}
	}
	if r.SignedAt.IsZero() {
		return errors.New("action_card_reply: signed_at required")
	}
	if len(r.OwnerPubKey) != ed25519.PublicKeySize {
		return errors.New("action_card_reply: invalid owner public key")
	}
	return nil
}

func parseCustodyActionCardReplyWire(text string) (custodyActionCardReply, bool, error) {
	var body string
	prefixed := false
	if strings.HasPrefix(text, CustodyGateActionCardWirePrefix) {
		body, prefixed = strings.TrimPrefix(text, CustodyGateActionCardWirePrefix), true
	} else {
		trimmed := strings.TrimSpace(text)
		if !strings.HasPrefix(trimmed, "{") {
			return custodyActionCardReply{}, false, nil
		}
		if len(trimmed) > MaxCustodyGateActionCardBytes {
			head := trimmed[:min(len(trimmed), MaxCustodyGateActionCardBytes)]
			if strings.Contains(head, `"schema"`) && strings.Contains(head, CustodyGateActionCardReplySchema) {
				return custodyActionCardReply{}, true, fmt.Errorf("action_card_reply: invalid payload size %d", len(trimmed))
			}
			return custodyActionCardReply{}, false, nil
		}
		var probe struct {
			Schema string `json:"schema"`
		}
		if json.Unmarshal([]byte(trimmed), &probe) != nil || probe.Schema != CustodyGateActionCardReplySchema {
			return custodyActionCardReply{}, false, nil
		}
		body = trimmed
	}
	if len(body) == 0 || len(body) > MaxCustodyGateActionCardBytes {
		return custodyActionCardReply{}, true, fmt.Errorf("action_card_reply: invalid payload size %d", len(body))
	}
	var reply custodyActionCardReply
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		return custodyActionCardReply{}, true, err
	}
	if prefixed && reply.Schema == "" {
		reply.Schema = CustodyGateActionCardReplySchema
	}
	if reply.Schema != CustodyGateActionCardReplySchema {
		return custodyActionCardReply{}, true, errors.New("action_card_reply: unexpected schema")
	}
	return reply, true, nil
}

// VerifyCustodyGateActionCardReplyWithExpiry verifies a signed ActionCard reply bound to claim
// using the exact wire format of comlinkbridge/action_card.go and comlinkbridge/custody_rpc.go.
func VerifyCustodyGateActionCardReplyWithExpiry(
	claim nex.BoundaryProofClaim,
	replyRaw []byte,
	expectedOwnerPub ed25519.PublicKey,
	requireActionCard bool,
	cardExpiresAt, nowUTC time.Time,
) (bool, error) {
	ns := strings.ToLower(strings.TrimSpace(claim.Namespace))
	if !nex.ValidCustodyNamespace(ns) {
		return false, fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyGateActionCard, claim.Namespace)
	}
	mustHaveCard := requireActionCard || ns == nex.CustodyNamespaceRelease

	trimmedRaw := bytes.TrimSpace(replyRaw)
	trimmedClaim := bytes.TrimSpace(claim.ActionReply)
	if len(trimmedRaw) > MaxCustodyGateActionCardBytes || len(trimmedClaim) > MaxCustodyGateActionCardBytes {
		return false, fmt.Errorf("%w: reply exceeds %d byte cap", ErrCustodyGateActionCard, MaxCustodyGateActionCardBytes)
	}
	if len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return false, fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", ErrCustodyGateActionCard)
	}
	effective := replyRaw
	if len(trimmedRaw) == 0 {
		effective = claim.ActionReply
	}
	if len(bytes.TrimSpace(effective)) == 0 {
		if mustHaveCard {
			return false, fmt.Errorf("%w: %w: namespace %q requires signed ActionCard reply",
				ErrCustodyGateActionCard, nex.ErrCustodyActionCardRequired, ns)
		}
		return false, nil
	}

	if len(expectedOwnerPub) == 0 {
		return false, fmt.Errorf("%w: non-empty owner Ed25519 public key required", ErrCustodyGateActionCard)
	}
	if err := validateCustodyEd25519Pub(expectedOwnerPub); err != nil {
		return false, fmt.Errorf("%w: invalid owner Ed25519 public key: %v", ErrCustodyGateActionCard, err)
	}
	if len(effective) > MaxCustodyGateActionCardBytes {
		return false, fmt.Errorf("%w: reply %d bytes exceeds %d byte cap", ErrCustodyGateActionCard, len(effective), MaxCustodyGateActionCardBytes)
	}

	reply, isCard, parseErr := parseCustodyActionCardReplyWire(string(effective))
	if !isCard {
		return false, fmt.Errorf("%w: payload is not a %s reply", ErrCustodyGateActionCard, CustodyGateActionCardReplySchema)
	}
	if parseErr != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, parseErr)
	}
	if err := reply.validateFields(); err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, err)
	}
	if len(reply.Signature) != ed25519.SignatureSize {
		return false, fmt.Errorf("%w: invalid signature length", ErrCustodyGateActionCard)
	}
	normalizedReply := reply
	normalizedReply.SignedAt = normalizedReply.SignedAt.UTC()
	if _, err := marshalCustodyJSONBounded(normalizedReply, MaxCustodyGateActionCardBytes, "action_card_reply"); err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, err)
	}
	if !ed25519.Verify(ed25519.PublicKey(reply.OwnerPubKey), reply.signingBytes(), reply.Signature) {
		return false, fmt.Errorf("%w: invalid Ed25519 signature", ErrCustodyGateActionCard)
	}
	if subtle.ConstantTimeCompare(reply.OwnerPubKey, expectedOwnerPub) != 1 {
		return false, fmt.Errorf("%w: owner public key mismatch", ErrCustodyGateActionCard)
	}

	if !strings.EqualFold(strings.TrimSpace(reply.ActionID), "approve") {
		return false, fmt.Errorf("%w: action_id %q is not an approval", ErrCustodyGateActionCard, reply.ActionID)
	}
	if strings.TrimSpace(claim.SwarmID) == "" || strings.TrimSpace(reply.SwarmID) == "" ||
		subtle.ConstantTimeCompare([]byte(reply.SwarmID), []byte(claim.SwarmID)) != 1 {
		return false, fmt.Errorf("%w: reply swarm_id %q does not match claim %q", ErrCustodyGateActionCard, reply.SwarmID, claim.SwarmID)
	}

	claimDigest, err := CustodyClaimApprovalDigest(claim)
	if err != nil {
		return false, fmt.Errorf("%w: %v", ErrCustodyGateActionCard, err)
	}
	nonceMatch := subtle.ConstantTimeCompare([]byte(reply.Nonce), []byte(claimDigest)) == 1
	cardMatch := subtle.ConstantTimeCompare([]byte(reply.CardID), []byte(claimDigest)) == 1
	gateMatch := subtle.ConstantTimeCompare([]byte(reply.GateID), []byte(claimDigest)) == 1
	if !nonceMatch && !cardMatch && !gateMatch {
		return false, fmt.Errorf("%w: reply does not bind to boundary claim digest", ErrCustodyGateActionCard)
	}
	if !cardMatch && subtle.ConstantTimeCompare([]byte(reply.CardID), []byte(claim.ClaimID)) != 1 {
		return false, fmt.Errorf("%w: reply card_id %q does not match claim %q", ErrCustodyGateActionCard, reply.CardID, claim.ClaimID)
	}
	if reply.GateID != "" && !gateMatch && reply.GateID != ns && reply.GateID != claim.IdempotencyKey {
		return false, fmt.Errorf("%w: reply gate_id %q does not match claim namespace/idempotency", ErrCustodyGateActionCard, reply.GateID)
	}

	if nowUTC.IsZero() {
		nowUTC = time.Now().UTC()
	} else {
		nowUTC = nowUTC.UTC()
	}
	claimCreated, err := parseCustodyTimestampUTC(claim.CreatedAtUTC)
	if err != nil {
		return false, fmt.Errorf("%w: claim created_at_utc: %v", ErrCustodyGateActionCard, err)
	}
	claimExpires, err := parseCustodyTimestampUTC(claim.ExpiresAtUTC)
	if err != nil {
		return false, fmt.Errorf("%w: claim expires_at_utc: %v", ErrCustodyGateActionCard, err)
	}
	if !claimExpires.After(claimCreated) || claimExpires.Sub(claimCreated) > nex.MaxCustodyClaimAge {
		return false, fmt.Errorf("%w: invalid claim validity window", ErrCustodyGateActionCard)
	}
	effectiveExpiry := claimExpires
	if !cardExpiresAt.IsZero() && cardExpiresAt.UTC().Before(effectiveExpiry) {
		effectiveExpiry = cardExpiresAt.UTC()
	}
	if nowUTC.Before(claimCreated) || nowUTC.After(effectiveExpiry) {
		return false, fmt.Errorf("%w: action card approval window expired", ErrCustodyGateActionCard)
	}
	signedAt := reply.SignedAt.UTC()
	if signedAt.After(effectiveExpiry) {
		return false, fmt.Errorf("%w: action card reply signed after expiration", ErrCustodyGateActionCard)
	}
	if signedAt.After(nowUTC.Add(MaxCustodyGateClockSkew)) {
		return false, fmt.Errorf("%w: action card reply signed_at is in the future", ErrCustodyGateActionCard)
	}
	if signedAt.Before(claimCreated.Add(-MaxCustodyGateClockSkew)) {
		return false, fmt.Errorf("%w: action card reply predates claim issuance", ErrCustodyGateActionCard)
	}
	return true, nil
}

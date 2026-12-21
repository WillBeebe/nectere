package execagents

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Apply verifies and executes a blind-effect custody request strictly fail-closed in order:
//  1. request/size bounds
//  2. namespace & release RequireActionCard check
//  3. SQLite (namespace, idempotency_key) replay lookup under per-key concurrency serialization
//  4. nex.VerifyBoundaryProofClaim
//  5. broker ExecutionReceipt SHA-256, pinned key, Ed25519 signature, ExitCode==0, SoD, OutputArtifactSHA256
//  6. AllowedKinds-only non-dark packet reassembly + SHA-256 binding
//  7. ActionCard Ed25519 reply verification (required on release / RequireActionCard; verified if non-empty elsewhere)
//  8. actuation
//  9. durable SQLite persist
//  10. hash-chained JSONL audit log append (rejected attempts are also logged)
//  11. custodian Ed25519 response signature matching comlinkbridge.SignCustodyApplyResponse verbatim
func (e *CustodyGateEngine) Apply(ctx context.Context, req CustodyGateApplyRequest) (CustodyGateApplyResponse, error) {
	if e == nil {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: nil custody gate engine", ErrCustodyGateConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CustodyGateApplyResponse{}, err
	}

	e.initMu.Lock()
	configured := e.configured
	closed := e.closed
	e.initMu.Unlock()
	if closed || !configured {
		return CustodyGateApplyResponse{}, fmt.Errorf("%w: custody gate engine not initialized", ErrCustodyGateConfig)
	}

	now := e.nowUTC()
	reject := func(claimDigest string, cause error) (CustodyGateApplyResponse, error) {
		auditErr := e.appendAuditEntry(CustodyAuditEntry{
			TimestampUTC:    now.Format(time.RFC3339Nano),
			CustodianPeerID: e.cfg.CustodianPeerID,
			PolicyHash:      e.policyHash,
			Action:          "reject",
			RequestID:       sanitizeAuditString(req.RequestID, MaxCustodyGateIDBytes),
			SourcePeer:      sanitizeAuditString(req.SourcePeer, MaxCustodyGateIDBytes),
			SwarmID:         sanitizeAuditString(req.Claim.SwarmID, MaxCustodyGateIDBytes),
			Namespace:       sanitizeAuditString(firstNonEmpty(req.Claim.Namespace, req.Namespace), 64),
			IdempotencyKey:  sanitizeAuditString(firstNonEmpty(req.IdempotencyKey, req.Claim.IdempotencyKey), MaxCustodyGateIDBytes),
			ClaimDigest:     claimDigest,
			PayloadSHA256:   sanitizeAuditString(req.Claim.PayloadSHA256, 64),
			Confirmed:       false,
			Error:           truncateCustodyGateError(cause.Error()),
		})
		if auditErr != nil {
			cause = fmt.Errorf("%w (audit log error: %v)", cause, auditErr)
		}
		resp := e.buildRejectedApplyResponse(req, now, cause)
		return resp, cause
	}

	// Step 1: Request & size bounds validation.
	effectiveReply, err := e.validateApplyRequestBounds(req)
	if err != nil {
		return reject("", err)
	}

	// Step 2: Namespace & release RequireActionCard enforcement.
	ns := strings.ToLower(strings.TrimSpace(req.Claim.Namespace))
	if ns != e.cfg.Policy.Namespace {
		return reject("", fmt.Errorf("%w: request namespace %q does not match configured namespace %q",
			ErrCustodyGatePolicy, ns, e.cfg.Policy.Namespace))
	}
	if ns == nex.CustodyNamespaceRelease && !e.cfg.Policy.RequireActionCard {
		return reject("", fmt.Errorf("%w: %w: namespace %q requires require_action_card=true",
			ErrCustodyGatePolicy, nex.ErrCustodyActionCardRequired, ns))
	}
	requireActionCard := e.cfg.Policy.RequireActionCard || ns == nex.CustodyNamespaceRelease
	if requireActionCard && len(bytes.TrimSpace(effectiveReply)) == 0 {
		return reject("", fmt.Errorf("%w: %w: namespace %q requires signed ActionCard approval",
			ErrCustodyGateActionCard, nex.ErrCustodyActionCardRequired, ns))
	}

	normalizedClaim := req.Claim
	if len(bytes.TrimSpace(effectiveReply)) > 0 {
		normalizedClaim.ActionReply = slices.Clone(effectiveReply)
	}
	claimDigest, err := nex.ComputeBoundaryClaimDigest(normalizedClaim)
	if err != nil {
		return reject("", fmt.Errorf("%w: compute claim digest: %v", ErrCustodyGateInvalidRequest, err))
	}

	// Step 3: SQLite (namespace, idempotency_key) replay lookup under per-key lock.
	unlockKey := e.lockIdempotencyKey(ns, req.IdempotencyKey)
	defer unlockKey()

	if cached, found, err := e.lookupReplayRecord(ctx, ns, req.IdempotencyKey, claimDigest, req.Claim.PayloadSHA256); err != nil {
		return reject(claimDigest, err)
	} else if found {
		outResp := cached
		if outResp.RequestID != req.RequestID {
			rebound := outResp.Clone()
			rebound.RequestID = req.RequestID
			signedRebound, sErr := SignCustodyGateApplyResponse(e.custodianSignerKey, rebound)
			if sErr != nil {
				return reject(claimDigest, sErr)
			}
			outResp = signedRebound
		}
		if err := e.appendAuditEntry(CustodyAuditEntry{
			TimestampUTC:       now.Format(time.RFC3339Nano),
			CustodianPeerID:    e.cfg.CustodianPeerID,
			PolicyHash:         e.policyHash,
			Action:             "replay",
			RequestID:          req.RequestID,
			SourcePeer:         req.SourcePeer,
			SwarmID:            req.Claim.SwarmID,
			Namespace:          ns,
			IdempotencyKey:     req.IdempotencyKey,
			ClaimDigest:        claimDigest,
			PayloadSHA256:      outResp.PayloadSHA256,
			Confirmed:          outResp.Confirmed,
			ActionCardVerified: outResp.ActionCardVerified,
			ExternalReceiptID:  outResp.ExternalReceiptID,
		}); err != nil {
			return reject(claimDigest, err)
		}
		return outResp, nil
	}

	// Step 4: Verify Nexum v3.3 BoundaryProofClaim (witness pinning, SoD, Merkle proofs, non-dark kind, window).
	if err := nex.VerifyBoundaryProofClaim(normalizedClaim, e.cfg.Policy, now); err != nil {
		return reject(claimDigest, err)
	}
	if err := e.verifyWitnessSigningKeyDisjointness(normalizedClaim); err != nil {
		return reject(claimDigest, err)
	}

	// Step 5: Verify broker ExecutionReceipt (digest, pinned key, Ed25519 sig, ExitCode==0, SoD, OutputArtifactSHA256).
	receipt, err := e.verifyExecutionReceipt(req.ReceiptJSON, normalizedClaim)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 6: AllowedKinds-only non-dark packet reassembly + constant-time SHA-256 == PayloadSHA256 == OutputArtifactSHA256.
	payload, err := e.reassembleAndVerifyPayload(ctx, normalizedClaim, receipt)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 7: ActionCard Ed25519 reply verification.
	actionCardVerified, err := VerifyCustodyGateActionCardReplyWithExpiry(
		normalizedClaim,
		req.ActionCardReplyRaw,
		e.ownerPub,
		requireActionCard,
		time.Time{},
		now,
	)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 8: Actuate verified effect.
	actRes, err := e.actuate(ctx, CustodyActuationInput{
		Request:            req,
		Receipt:            receipt,
		Payload:            payload,
		ClaimDigest:        claimDigest,
		ActionCardVerified: actionCardVerified,
	})
	if err != nil {
		return reject(claimDigest, err)
	}

	// Normalize Output through JSON round-trip before signing so SQLite cached copies
	// always produce byte-for-byte identical canonical signing bytes after unmarshaling.
	normOutput, err := canonicalizeCustodyOutputMap(actRes.Output)
	if err != nil {
		return reject(claimDigest, fmt.Errorf("%w: %v", ErrCustodyGateActuation, err))
	}

	// Step 11 (sign response before durable SQLite storage so replays serve the signed response).
	unsignedResp := CustodyGateApplyResponse{
		RequestID:          req.RequestID,
		IdempotencyKey:     req.IdempotencyKey,
		Confirmed:          true,
		CustodianPeerID:    e.cfg.CustodianPeerID,
		PolicyHash:         e.policyHash,
		ExternalReceiptID:  actRes.ExternalReceiptID,
		PayloadSHA256:      normalizedClaim.PayloadSHA256,
		ActionCardVerified: actionCardVerified,
		Output:             normOutput,
		TimestampUTC:       now.Format(time.RFC3339Nano),
	}
	signedResp, err := SignCustodyGateApplyResponse(e.custodianSignerKey, unsignedResp)
	if err != nil {
		return reject(claimDigest, err)
	}

	// Step 9: Durable SQLite persist (strict INSERT on PRIMARY KEY (namespace, idempotency_key)).
	if err := e.persistActuationRecord(ctx, ns, req.IdempotencyKey, normalizedClaim.SwarmID, claimDigest, normalizedClaim.PayloadSHA256, signedResp); err != nil {
		return reject(claimDigest, err)
	}

	// Step 10: Hash-chained JSONL audit log append.
	if err := e.appendAuditEntry(CustodyAuditEntry{
		TimestampUTC:       now.Format(time.RFC3339Nano),
		CustodianPeerID:    e.cfg.CustodianPeerID,
		PolicyHash:         e.policyHash,
		Action:             "apply",
		RequestID:          req.RequestID,
		SourcePeer:         req.SourcePeer,
		SwarmID:            normalizedClaim.SwarmID,
		Namespace:          ns,
		IdempotencyKey:     req.IdempotencyKey,
		ClaimDigest:        claimDigest,
		PayloadSHA256:      normalizedClaim.PayloadSHA256,
		Confirmed:          true,
		ActionCardVerified: actionCardVerified,
		ExternalReceiptID:  signedResp.ExternalReceiptID,
	}); err != nil {
		return signedResp, err
	}

	return signedResp, nil
}

// Status queries durable SQLite actuation state for (namespace, idempotency_key)
// and returns a canonically Ed25519-signed CustodyGateStatusResponse.
func (e *CustodyGateEngine) Status(ctx context.Context, req CustodyGateStatusRequest) (CustodyGateStatusResponse, error) {
	if e == nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: nil custody gate engine", ErrCustodyGateConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return CustodyGateStatusResponse{}, err
	}

	e.initMu.Lock()
	configured := e.configured
	closed := e.closed
	e.initMu.Unlock()
	if closed || !configured {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: custody gate engine not initialized", ErrCustodyGateConfig)
	}

	if err := validateCustodyGateStatusRequest(req); err != nil {
		return CustodyGateStatusResponse{}, err
	}
	ns := strings.ToLower(strings.TrimSpace(req.Namespace))
	if ns != e.cfg.Policy.Namespace {
		return CustodyGateStatusResponse{}, fmt.Errorf("%w: status namespace %q does not match configured namespace %q",
			ErrCustodyGatePolicy, ns, e.cfg.Policy.Namespace)
	}

	now := e.nowUTC()
	var (
		swarmID string
		rawResp []byte
	)
	err := retryCustodySQLiteBusy(ctx, func() error {
		return e.db.QueryRowContext(
			ctx,
			`SELECT swarm_id, response_json FROM custody_actuations WHERE namespace = ? AND idempotency_key = ?`,
			ns, req.IdempotencyKey,
		).Scan(&swarmID, &rawResp)
	})
	if errors.Is(err, sql.ErrNoRows) {
		resp := CustodyGateStatusResponse{
			RequestID:       req.RequestID,
			SwarmID:         req.SwarmID,
			Namespace:       ns,
			IdempotencyKey:  req.IdempotencyKey,
			Found:           false,
			Confirmed:       false,
			Status:          "not_found",
			CustodianPeerID: e.cfg.CustodianPeerID,
			PolicyHash:      e.policyHash,
			TimestampUTC:    now.Format(time.RFC3339Nano),
		}
		return SignCustodyGateStatusResponse(e.custodianSignerKey, resp)
	}
	if err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("custody-gate: query status: %w", err)
	}

	// Prevent cross-swarm status probing.
	if subtle.ConstantTimeCompare([]byte(swarmID), []byte(req.SwarmID)) != 1 {
		resp := CustodyGateStatusResponse{
			RequestID:       req.RequestID,
			SwarmID:         req.SwarmID,
			Namespace:       ns,
			IdempotencyKey:  req.IdempotencyKey,
			Found:           false,
			Confirmed:       false,
			Status:          "not_found",
			CustodianPeerID: e.cfg.CustodianPeerID,
			PolicyHash:      e.policyHash,
			TimestampUTC:    now.Format(time.RFC3339Nano),
		}
		return SignCustodyGateStatusResponse(e.custodianSignerKey, resp)
	}

	var cached CustodyGateApplyResponse
	if err := json.Unmarshal(rawResp, &cached); err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("custody-gate: decode cached actuation response: %w", err)
	}
	if err := VerifyCustodyGateApplyResponse(cached, e.custodianSignerPub); err != nil {
		return CustodyGateStatusResponse{}, fmt.Errorf("custody-gate: cached actuation signature check failed: %w", err)
	}

	statusLabel := "confirmed"
	if !cached.Confirmed {
		statusLabel = "rejected"
	}
	resp := CustodyGateStatusResponse{
		RequestID:          req.RequestID,
		SwarmID:            req.SwarmID,
		Namespace:          ns,
		IdempotencyKey:     req.IdempotencyKey,
		Found:              true,
		Confirmed:          cached.Confirmed,
		Status:             statusLabel,
		CustodianPeerID:    e.cfg.CustodianPeerID,
		PolicyHash:         e.policyHash,
		ExternalReceiptID:  cached.ExternalReceiptID,
		PayloadSHA256:      cached.PayloadSHA256,
		ActionCardVerified: cached.ActionCardVerified,
		Output:             maps.Clone(cached.Output),
		Error:              cached.Error,
		TimestampUTC:       now.Format(time.RFC3339Nano),
	}
	return SignCustodyGateStatusResponse(e.custodianSignerKey, resp)
}

func (e *CustodyGateEngine) validateApplyRequestBounds(req CustodyGateApplyRequest) ([]byte, error) {
	if !validCustodyGateToken(req.RequestID, MaxCustodyGateIDBytes, false) {
		return nil, fmt.Errorf("%w: invalid request_id", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.IdempotencyKey, MaxCustodyGateIDBytes, false) {
		return nil, fmt.Errorf("%w: invalid idempotency_key", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.SourcePeer, MaxCustodyGateIDBytes, false) {
		return nil, fmt.Errorf("%w: invalid source_peer", ErrCustodyGateInvalidRequest)
	}
	if len(req.ReceiptJSON) > MaxCustodyGateReceiptJSONBytes {
		return nil, fmt.Errorf("%w: receipt_json %d bytes exceeds %d", ErrCustodyGateInvalidRequest, len(req.ReceiptJSON), MaxCustodyGateReceiptJSONBytes)
	}
	if len(req.ReceiptJSON) > 0 && !json.Valid(req.ReceiptJSON) {
		return nil, fmt.Errorf("%w: receipt_json is not valid JSON", ErrCustodyGateInvalidRequest)
	}
	if len(req.ActionCardReplyRaw) > MaxCustodyGateActionCardBytes {
		return nil, fmt.Errorf("%w: action_card_reply_raw %d bytes exceeds %d", ErrCustodyGateActionCard, len(req.ActionCardReplyRaw), MaxCustodyGateActionCardBytes)
	}
	if len(req.Claim.ActionReply) > MaxCustodyGateActionCardBytes {
		return nil, fmt.Errorf("%w: claim.action_reply %d bytes exceeds %d", ErrCustodyGateActionCard, len(req.Claim.ActionReply), MaxCustodyGateActionCardBytes)
	}
	trimmedRaw := bytes.TrimSpace(req.ActionCardReplyRaw)
	trimmedClaim := bytes.TrimSpace(req.Claim.ActionReply)
	if len(trimmedRaw) > 0 && len(trimmedClaim) > 0 && !bytes.Equal(trimmedRaw, trimmedClaim) {
		return nil, fmt.Errorf("%w: action_card_reply_raw conflicts with claim.action_reply", ErrCustodyGateActionCard)
	}
	effectiveReply := req.ActionCardReplyRaw
	if len(trimmedRaw) == 0 {
		effectiveReply = req.Claim.ActionReply
	}
	if err := req.Claim.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateInvalidRequest, err)
	}
	if req.IdempotencyKey != req.Claim.IdempotencyKey {
		return nil, fmt.Errorf("%w: idempotency_key %q != claim %q", ErrCustodyGateInvalidRequest, req.IdempotencyKey, req.Claim.IdempotencyKey)
	}
	if req.Namespace != "" && req.Namespace != req.Claim.Namespace {
		return nil, fmt.Errorf("%w: namespace %q != claim %q", ErrCustodyGateInvalidRequest, req.Namespace, req.Claim.Namespace)
	}
	if req.TimestampUTC != "" {
		if _, err := parseCustodyTimestampUTC(req.TimestampUTC); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCustodyGateInvalidRequest, err)
		}
	}
	if _, err := marshalCustodyJSONBounded(req, e.maxRequestBytes, "custody_apply_request"); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCustodyGateInvalidRequest, err)
	}
	return effectiveReply, nil
}

func (e *CustodyGateEngine) verifyWitnessSigningKeyDisjointness(claim nex.BoundaryProofClaim) error {
	seenSigning := make(map[string]string, len(claim.Reviews))
	authorSigningHex := hex.EncodeToString(claim.AuthorPub.Signing)
	for _, rev := range claim.Reviews {
		pw, ok := e.cfg.Policy.PinnedWitnesses[rev.ReviewerID]
		if !ok {
			return fmt.Errorf("%w: witness %q not pinned", nex.ErrCustodyUnpinnedWitness, rev.ReviewerID)
		}
		wHex := hex.EncodeToString(pw.Public.Signing)
		if subtle.ConstantTimeCompare([]byte(wHex), []byte(authorSigningHex)) == 1 {
			return fmt.Errorf("%w: witness %q shares Ed25519 signing key with author", nex.ErrCustodySoDViolation, rev.ReviewerID)
		}
		if prevID, dup := seenSigning[wHex]; dup {
			return fmt.Errorf("%w: witnesses %q and %q share the same Ed25519 signing key", nex.ErrCustodySoDViolation, prevID, rev.ReviewerID)
		}
		seenSigning[wHex] = rev.ReviewerID
	}
	return nil
}

func (e *CustodyGateEngine) verifyExecutionReceipt(receiptJSON []byte, claim nex.BoundaryProofClaim) (buildbroker.ExecutionReceipt, error) {
	if len(bytes.TrimSpace(receiptJSON)) == 0 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: receipt_json is required", ErrCustodyGateReceipt)
	}
	gotDigest := sha256HexBytes(receiptJSON)
	if subtle.ConstantTimeCompare([]byte(gotDigest), []byte(claim.ExecutionReceiptDigest)) != 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: sha256(receipt_json) %s != claim.execution_receipt_digest %s",
			ErrCustodyGateReceipt, gotDigest, claim.ExecutionReceiptDigest)
	}
	var receipt buildbroker.ExecutionReceipt
	if err := json.Unmarshal(receiptJSON, &receipt); err != nil {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: decode receipt_json: %v", ErrCustodyGateReceipt, err)
	}
	brokerID := strings.TrimSpace(claim.BrokerID)
	if brokerID == "" {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w: claim.broker_id is required", ErrCustodyGateReceipt, nex.ErrCustodySoDViolation)
	}
	if subtle.ConstantTimeCompare([]byte(receipt.RunnerID), []byte(brokerID)) != 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w: receipt runner_id %q does not match claim.broker_id %q",
			ErrCustodyGateReceipt, nex.ErrCustodySoDViolation, receipt.RunnerID, brokerID)
	}

	authorID := claim.AuthorPub.ID()
	if receipt.RunnerID == authorID {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: receipt runner_id %q matches claim author", nex.ErrCustodySoDViolation, receipt.RunnerID)
	}
	for _, rev := range claim.Reviews {
		if receipt.RunnerID == rev.ReviewerID {
			return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: receipt runner_id %q matches witness %q", nex.ErrCustodySoDViolation, receipt.RunnerID, rev.ReviewerID)
		}
	}

	brokerPub, ok := e.pinnedBrokerKeys[brokerID]
	if !ok {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: broker_id %q is not in pinned_broker_keys", ErrCustodyGateUnpinnedBroker, brokerID)
	}
	if subtle.ConstantTimeCompare(brokerPub, claim.AuthorPub.Signing) == 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: broker %q Ed25519 key collides with claim author", nex.ErrCustodySoDViolation, brokerID)
	}
	for _, rev := range claim.Reviews {
		if pw, hasW := e.cfg.Policy.PinnedWitnesses[rev.ReviewerID]; hasW && subtle.ConstantTimeCompare(brokerPub, pw.Public.Signing) == 1 {
			return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: broker %q Ed25519 key collides with witness %q", nex.ErrCustodySoDViolation, brokerID, rev.ReviewerID)
		}
	}

	if err := buildbroker.VerifyExecutionReceipt(receipt, brokerPub); err != nil {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w", ErrCustodyGateReceipt, err)
	}
	if receipt.ExitCode != 0 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: non-zero exit_code %d", ErrCustodyGateReceipt, receipt.ExitCode)
	}
	if receipt.OutputArtifactSHA256 == "" ||
		subtle.ConstantTimeCompare([]byte(receipt.OutputArtifactSHA256), []byte(claim.PayloadSHA256)) != 1 {
		return buildbroker.ExecutionReceipt{}, fmt.Errorf("%w: %w: receipt output_artifact_sha256 %q != claim payload_sha256 %q",
			ErrCustodyGateReceipt, nex.ErrCustodyPayloadMismatch, receipt.OutputArtifactSHA256, claim.PayloadSHA256)
	}
	return receipt, nil
}

func (e *CustodyGateEngine) reassembleAndVerifyPayload(
	ctx context.Context,
	claim nex.BoundaryProofClaim,
	receipt buildbroker.ExecutionReceipt,
) ([]byte, error) {
	if nex.IsDarkPacketKind(claim.PayloadKind) || nex.IsDarkPacketKind(claim.Manifest.Kind) || nex.IsDarkPacketKind(claim.Seal.Kind) {
		return nil, fmt.Errorf("%w: dark packet kind %q is forbidden", nex.ErrCustodyDisallowedKind, claim.PayloadKind)
	}
	if !slices.Contains(e.cfg.Policy.AllowedKinds, claim.PayloadKind) {
		return nil, fmt.Errorf("%w: packet kind %q not in allowed_kinds", nex.ErrCustodyDisallowedKind, claim.PayloadKind)
	}
	if claim.Manifest.Kind != claim.PayloadKind || claim.Seal.Kind != claim.PayloadKind {
		return nil, fmt.Errorf("%w: stream kind mismatch between claim, manifest, and seal", ErrCustodyGatePacket)
	}
	if claim.Manifest.TotalBytes > uint64(e.maxPayloadBytes) {
		return nil, fmt.Errorf("%w: stream total_bytes %d exceeds max_payload_bytes %d", ErrCustodyGatePacket, claim.Manifest.TotalBytes, e.maxPayloadBytes)
	}

	verifier, err := nex.NewPacketStreamVerifierFromManifest(claim.AuthorPub, claim.Manifest)
	if err != nil {
		return nil, fmt.Errorf("%w: init stream verifier: %v", ErrCustodyGatePacket, err)
	}

	var selectedBuf bytes.Buffer
	for i, pkt := range claim.SelectedPackets {
		if nex.IsDarkPacketKind(pkt.Kind) {
			return nil, fmt.Errorf("%w: dark packet kind %q in selected_packets[%d]", nex.ErrCustodyDisallowedKind, pkt.Kind, i)
		}
		if !slices.Contains(e.cfg.Policy.AllowedKinds, pkt.Kind) || pkt.Kind != claim.PayloadKind {
			return nil, fmt.Errorf("%w: disallowed packet kind %q in selected_packets[%d]", nex.ErrCustodyDisallowedKind, pkt.Kind, i)
		}
		if err := verifier.VerifyPacketAt(pkt, claim.Proofs[i]); err != nil {
			return nil, fmt.Errorf("%w: verify selected packet[%d]: %v", ErrCustodyGatePacket, i, err)
		}
		if selectedBuf.Len()+len(pkt.PayloadBytes) > e.maxPayloadBytes {
			return nil, fmt.Errorf("%w: selected payload exceeds max_payload_bytes %d", ErrCustodyGatePacket, e.maxPayloadBytes)
		}
		_, _ = selectedBuf.Write(pkt.PayloadBytes)
	}

	var payload []byte
	if verifier.Complete() {
		if err := verifier.VerifySeal(claim.Seal); err != nil {
			return nil, fmt.Errorf("%w: verify stream seal: %v", ErrCustodyGatePacket, err)
		}
		var fullBuf bytes.Buffer
		if _, err := verifier.Reassemble(&fullBuf); err != nil {
			return nil, fmt.Errorf("%w: reassemble complete stream: %v", ErrCustodyGatePacket, err)
		}
		payload = fullBuf.Bytes()
	} else if e.opts.packetFetcher != nil {
		missing := verifier.MissingRanges()
		fetched, err := e.opts.packetFetcher.FetchPackets(ctx, CustodyPacketFetchRequest{
			SwarmID:       claim.SwarmID,
			Namespace:     claim.Namespace,
			StreamID:      claim.Manifest.StreamID,
			Kind:          claim.PayloadKind,
			AuthorPub:     claim.AuthorPub,
			Manifest:      claim.Manifest,
			MissingRanges: missing,
		})
		if err != nil {
			return nil, fmt.Errorf("%w: fetch missing packets: %v", ErrCustodyGatePacket, err)
		}
		sort.Slice(fetched, func(i, j int) bool { return fetched[i].Packet.Seq < fetched[j].Packet.Seq })
		for i, item := range fetched {
			if nex.IsDarkPacketKind(item.Packet.Kind) {
				return nil, fmt.Errorf("%w: fetched packet[%d] has dark kind %q", nex.ErrCustodyDisallowedKind, i, item.Packet.Kind)
			}
			if !slices.Contains(e.cfg.Policy.AllowedKinds, item.Packet.Kind) || item.Packet.Kind != claim.PayloadKind {
				return nil, fmt.Errorf("%w: fetched packet[%d] has disallowed kind %q", nex.ErrCustodyDisallowedKind, i, item.Packet.Kind)
			}
			if verifier.HasSeq(item.Packet.Seq) {
				continue
			}
			if item.Proof != nil {
				if err := verifier.VerifyPacketAt(item.Packet, *item.Proof); err != nil {
					return nil, fmt.Errorf("%w: verify fetched packet seq=%d: %v", ErrCustodyGatePacket, item.Packet.Seq, err)
				}
			} else {
				if err := verifier.VerifyNext(item.Packet); err != nil {
					return nil, fmt.Errorf("%w: verify fetched sequential packet seq=%d: %v", ErrCustodyGatePacket, item.Packet.Seq, err)
				}
			}
		}
		if !verifier.Complete() {
			return nil, fmt.Errorf("%w: packet stream still incomplete after fetch (missing=%v)", ErrCustodyGatePacket, verifier.MissingRanges())
		}
		if err := verifier.VerifySeal(claim.Seal); err != nil {
			return nil, fmt.Errorf("%w: verify fetched stream seal: %v", ErrCustodyGatePacket, err)
		}
		var fullBuf bytes.Buffer
		if _, err := verifier.Reassemble(&fullBuf); err != nil {
			return nil, fmt.Errorf("%w: reassemble fetched stream: %v", ErrCustodyGatePacket, err)
		}
		fullSHA := sha256HexBytes(fullBuf.Bytes())
		if subtle.ConstantTimeCompare([]byte(fullSHA), []byte(claim.PayloadSHA256)) == 1 {
			payload = fullBuf.Bytes()
		} else {
			payload = selectedBuf.Bytes()
		}
	} else {
		// Selective disclosure without PacketFetcher: SelectedPackets were already verified
		// against Manifest.MerkleRoot via PacketStreamVerifier.VerifyPacketAt, and Seal was
		// verified against AuthorPub & Manifest by nex.VerifyBoundaryProofClaim.
		if e.cfg.Policy.RequireCompleteStream {
			return nil, fmt.Errorf("%w: complete stream required (have %d of %d packets)",
				ErrCustodyGatePacket, len(claim.SelectedPackets), claim.Manifest.TotalPackets)
		}
		payload = selectedBuf.Bytes()
	}

	if len(payload) > e.maxPayloadBytes {
		return nil, fmt.Errorf("%w: reassembled payload %d bytes exceeds max %d", ErrCustodyGatePacket, len(payload), e.maxPayloadBytes)
	}
	gotSHA := sha256HexBytes(payload)
	if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(claim.PayloadSHA256)) != 1 {
		return nil, fmt.Errorf("%w: reassembled sha256 %s != claim payload_sha256 %s",
			nex.ErrCustodyPayloadMismatch, gotSHA, claim.PayloadSHA256)
	}
	if subtle.ConstantTimeCompare([]byte(gotSHA), []byte(receipt.OutputArtifactSHA256)) != 1 {
		return nil, fmt.Errorf("%w: reassembled sha256 %s != receipt output_artifact_sha256 %s",
			nex.ErrCustodyPayloadMismatch, gotSHA, receipt.OutputArtifactSHA256)
	}
	return payload, nil
}

func (e *CustodyGateEngine) actuate(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
	if e.opts.actuator != nil {
		return e.opts.actuator.Actuate(ctx, in)
	}
	switch e.cfg.Policy.Namespace {
	case nex.CustodyNamespaceRelease:
		return e.actuateRelease(in)
	case nex.CustodyNamespaceGitPush:
		return e.actuateGitPush(ctx, in)
	default:
		return CustodyActuationResult{}, fmt.Errorf("%w: no built-in actuator configured for namespace %q", ErrCustodyGateActuation, e.cfg.Policy.Namespace)
	}
}

func (e *CustodyGateEngine) actuateRelease(in CustodyActuationInput) (CustodyActuationResult, error) {
	if len(e.releaseSignerKey) != ed25519.PrivateKeySize || len(e.releaseSignerPub) != ed25519.PublicKeySize {
		return CustodyActuationResult{}, fmt.Errorf("%w: release signing key not configured", ErrCustodyGateActuation)
	}
	manifest, err := release.ParseManifestJSON(in.Payload)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: parse release manifest: %v", ErrCustodyGateActuation, err)
	}
	if err := manifest.ValidateUnsigned(); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: validate release manifest: %v", ErrCustodyGateActuation, err)
	}
	keyID := release.KeyID(e.releaseSignerPub)
	if manifest.KeyID != "" && manifest.KeyID != keyID {
		return CustodyActuationResult{}, fmt.Errorf("%w: manifest key_id %q does not match release signer key_id %q",
			ErrCustodyGateActuation, manifest.KeyID, keyID)
	}
	sig, err := release.SignManifestDetached(manifest, e.releaseSignerKey)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: sign detached release manifest: %v", ErrCustodyGateActuation, err)
	}
	sigHex, err := release.EncodeSignatureHex(sig)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: encode detached signature: %v", ErrCustodyGateActuation, err)
	}
	if _, err := release.VerifyManifestJSON(in.Payload, []byte(sigHex), e.releaseSignerPub); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: self-verify release manifest signature failed: %v", ErrCustodyGateActuation, err)
	}
	return CustodyActuationResult{
		ExternalReceiptID: fmt.Sprintf("release:%s:%s:%s", manifest.Version, keyID, shortHex(in.Request.Claim.PayloadSHA256)),
		Output: map[string]any{
			"signature_hex": sigHex,
			"key_id":        keyID,
			"version":       manifest.Version,
			"channel":       manifest.Channel,
			"git_sha":       manifest.GitSHA,
		},
	}, nil
}

func (e *CustodyGateEngine) actuateGitPush(ctx context.Context, in CustodyActuationInput) (CustodyActuationResult, error) {
	remote := firstNonEmpty(in.Request.Remote, custodyStringParam(in.Request.Params, "remote"))
	rawBranch := firstNonEmpty(in.Request.TargetRef, in.Request.Branch, custodyStringParam(in.Request.Params, "target_ref"), custodyStringParam(in.Request.Params, "branch"))
	sourceRef := firstNonEmpty(in.Request.SourceRef, custodyStringParam(in.Request.Params, "source_ref"))

	if err := validateGitPushRemote(remote); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
	}
	targetRef, err := normalizeAndValidateGitPushBranch(rawBranch)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
	}
	if sourceRef != "" {
		if err := validateGitBundleSourceRef(sourceRef); err != nil {
			return CustodyActuationResult{}, fmt.Errorf("%w: %w", ErrCustodyGatePolicy, err)
		}
	}
	if _, ok := e.allowedRemotes[remote]; !ok {
		return CustodyActuationResult{}, fmt.Errorf("%w: remote %q is not in allowed_push_remotes", ErrCustodyGatePolicy, remote)
	}
	if _, ok := e.allowedBranches[targetRef]; !ok {
		return CustodyActuationResult{}, fmt.Errorf("%w: target branch %q is not in allowed_push_branches", ErrCustodyGatePolicy, targetRef)
	}

	if len(in.Payload) == 0 || (!bytes.HasPrefix(in.Payload, []byte("# v2 git bundle\n")) && !bytes.HasPrefix(in.Payload, []byte("# v3 git bundle\n"))) {
		return CustodyActuationResult{}, fmt.Errorf("%w: payload is not a valid git bundle", ErrCustodyGateActuation)
	}

	tmpDir, err := os.MkdirTemp("", "nectere-custody-git-*")
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: create temp dir: %v", ErrCustodyGateActuation, err)
	}
	defer os.RemoveAll(tmpDir)
	_ = os.Chmod(tmpDir, 0o700)

	bundlePath := filepath.Join(tmpDir, "verified.bundle")
	if err := os.WriteFile(bundlePath, in.Payload, 0o600); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: write bundle file: %v", ErrCustodyGateActuation, err)
	}
	bareDir := filepath.Join(tmpDir, "bare.git")
	if err := os.Mkdir(bareDir, 0o700); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: mkdir bare repo: %v", ErrCustodyGateActuation, err)
	}

	if _, err := e.runGit(ctx, tmpDir, "", "init", "--bare", "--quiet", bareDir); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git init --bare: %v", ErrCustodyGateActuation, err)
	}
	if _, err := e.runGit(ctx, tmpDir, bareDir, "bundle", "verify", bundlePath); err != nil {
		// Support incremental bundles whose prerequisites already live on the allowlisted target ref.
		_, fetchErr := e.runGit(ctx, tmpDir, bareDir, "fetch", "--no-tags", "--", remote, targetRef+":refs/custody/remote-base")
		if fetchErr != nil {
			return CustodyActuationResult{}, fmt.Errorf("%w: git bundle verify failed: %v", ErrCustodyGateActuation, err)
		}
		if _, verifyErr := e.runGit(ctx, tmpDir, bareDir, "bundle", "verify", bundlePath); verifyErr != nil {
			return CustodyActuationResult{}, fmt.Errorf("%w: git bundle verify failed: %v", ErrCustodyGateActuation, verifyErr)
		}
	}

	unbundleOut, err := e.runGit(ctx, tmpDir, bareDir, "bundle", "unbundle", bundlePath)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git bundle unbundle failed: %v", ErrCustodyGateActuation, err)
	}
	oid, err := selectBundleCommitOID(unbundleOut, sourceRef, targetRef)
	if err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: %v", ErrCustodyGateActuation, err)
	}
	objType, err := e.runGit(ctx, tmpDir, bareDir, "cat-file", "-t", oid)
	if err != nil || strings.TrimSpace(objType) != "commit" {
		return CustodyActuationResult{}, fmt.Errorf("%w: bundle ref %s is not a commit object", ErrCustodyGateActuation, oid)
	}

	const dstRef = "refs/custody/verified"
	if _, err := e.runGit(ctx, tmpDir, bareDir, "update-ref", "--", dstRef, oid); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git update-ref failed: %v", ErrCustodyGateActuation, err)
	}

	// Non-force push with explicit "--" separator, GIT_TERMINAL_PROMPT=0, and zero shell interpolation.
	refspec := dstRef + ":" + targetRef
	if _, err := e.runGit(ctx, tmpDir, bareDir, "push", "--", remote, refspec); err != nil {
		return CustodyActuationResult{}, fmt.Errorf("%w: git push failed: %v", ErrCustodyGateActuation, err)
	}

	return CustodyActuationResult{
		ExternalReceiptID: fmt.Sprintf("git_push:%s:%s", shortHex(oid), shortHex(in.Request.Claim.PayloadSHA256)),
		Output: map[string]any{
			"remote":     remote,
			"target_ref": targetRef,
			"commit_sha": oid,
		},
	}, nil
}

func (e *CustodyGateEngine) runGit(ctx context.Context, workDir, gitDir string, args ...string) (string, error) {
	fullArgs := make([]string, 0, len(args)+6)
	if gitDir != "" {
		fullArgs = append(fullArgs, "--git-dir="+gitDir)
	}
	fullArgs = append(fullArgs, "-c", "core.hooksPath=/dev/null", "-c", "gc.auto=0")
	fullArgs = append(fullArgs, args...)

	cmd := exec.CommandContext(ctx, e.gitBinary, fullArgs...)
	cmd.Dir = workDir
	cmd.Env = scrubbedGitEnv(workDir)

	var stdout, stderr custodyLimitedBuffer
	stdout.limit = maxGitCommandOutputBytes
	stderr.limit = maxGitCommandOutputBytes
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail == "" {
			detail = strings.TrimSpace(stdout.String())
		}
		if detail != "" {
			return "", fmt.Errorf("%v: %s", err, truncateString(detail, 512))
		}
		return "", err
	}
	return stdout.String(), nil
}

func scrubbedGitEnv(homeDir string) []string {
	env := []string{
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"HOME=" + homeDir,
	}
	pathVal := os.Getenv("PATH")
	if strings.TrimSpace(pathVal) == "" {
		pathVal = "/usr/bin:/bin"
	}
	env = append(env, "PATH="+pathVal)
	for _, k := range []string{"SSH_AUTH_SOCK", "GIT_SSL_CAINFO", "SSL_CERT_FILE", "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY"} {
		if v, ok := os.LookupEnv(k); ok && strings.IndexByte(v, 0) < 0 {
			env = append(env, k+"="+v)
		}
	}
	return env
}

type custodyLimitedBuffer struct {
	buf   bytes.Buffer
	limit int
}

func (b *custodyLimitedBuffer) Write(p []byte) (int, error) {
	if b.limit <= 0 {
		return len(p), nil
	}
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			_, _ = b.buf.Write(p[:rem])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *custodyLimitedBuffer) String() string { return b.buf.String() }

func selectBundleCommitOID(unbundleOutput, sourceRef, targetRef string) (string, error) {
	type refEntry struct {
		oid string
		ref string
	}
	var entries []refEntry
	for _, line := range strings.Split(unbundleOutput, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		oid, ref, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		oid = strings.TrimSpace(oid)
		ref = strings.TrimSpace(ref)
		if !isValidGitOIDHex(oid) || ref == "" {
			continue
		}
		entries = append(entries, refEntry{oid: oid, ref: ref})
	}
	if len(entries) == 0 {
		return "", errors.New("git bundle contained no refs")
	}
	if sourceRef != "" {
		wantFull := sourceRef
		if !strings.HasPrefix(wantFull, "refs/") && wantFull != "HEAD" {
			wantFull = "refs/heads/" + wantFull
		}
		for _, ent := range entries {
			if ent.ref == sourceRef || ent.ref == wantFull {
				return ent.oid, nil
			}
		}
		return "", fmt.Errorf("requested source_ref %q not found in git bundle", sourceRef)
	}
	for _, ent := range entries {
		if ent.ref == targetRef {
			return ent.oid, nil
		}
	}
	if len(entries) == 1 {
		return entries[0].oid, nil
	}
	for _, ent := range entries {
		if ent.ref == "HEAD" {
			return ent.oid, nil
		}
	}
	return "", fmt.Errorf("git bundle has %d refs and none matched %q; specify source_ref", len(entries), targetRef)
}

func isValidGitOIDHex(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func (e *CustodyGateEngine) buildRejectedApplyResponse(req CustodyGateApplyRequest, now time.Time, cause error) CustodyGateApplyResponse {
	resp := CustodyGateApplyResponse{
		RequestID:       req.RequestID,
		IdempotencyKey:  req.IdempotencyKey,
		Confirmed:       false,
		CustodianPeerID: e.cfg.CustodianPeerID,
		PolicyHash:      e.policyHash,
		PayloadSHA256:   req.Claim.PayloadSHA256,
		Error:           truncateCustodyGateError(cause.Error()),
		TimestampUTC:    now.Format(time.RFC3339Nano),
	}
	if !isValidCustodySHA256Hex(resp.PayloadSHA256) {
		resp.PayloadSHA256 = ""
	}
	if !validCustodyGateToken(resp.IdempotencyKey, MaxCustodyGateIDBytes, true) {
		resp.IdempotencyKey = ""
	}
	if validCustodyGateToken(resp.RequestID, MaxCustodyGateIDBytes, false) && len(e.custodianSignerKey) == ed25519.PrivateKeySize {
		if signed, err := SignCustodyGateApplyResponse(e.custodianSignerKey, resp); err == nil {
			return signed
		}
	}
	return resp
}

package execagents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/accordaction"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	actuationActionVerifyOnly    = "verify_only"
	actuationActionExternalEff   = "external_effect"
	actuationActionTaskCreate    = "task_create"
	actuationActionBlackboardPut = "blackboard_put"
)

// ActuatorPayload is the deterministic turn payload for binding-actuation-executor.
type ActuatorPayload struct {
	SwarmID                   string                   `json:"swarm_id,omitempty"`
	TaskName                  string                   `json:"task_name,omitempty"`
	NowUTC                    string                   `json:"now_utc,omitempty"`
	Bundle                    nex.V3AccordExportBundle `json:"bundle"`
	ExpectedAccordID          string                   `json:"expected_accord_id"`
	ExpectedHead              string                   `json:"expected_head"`
	ExpectedPolicyHash        string                   `json:"expected_policy_hash,omitempty"`
	ExpectedWinningOptionID   string                   `json:"expected_winning_option_id,omitempty"`
	ExpectedWinningCommitment string                   `json:"expected_winning_commitment,omitempty"`
	ExpectedDisposition       string                   `json:"expected_disposition,omitempty"`
	ExpectedActionHash        string                   `json:"expected_action_hash,omitempty"`
	ExpectedParametersHash    string                   `json:"expected_parameters_hash,omitempty"`
	ActionKind                string                   `json:"action_kind,omitempty"`
	IdempotencyKey            string                   `json:"idempotency_key,omitempty"`
	EffectType                string                   `json:"effect_type,omitempty"`
	Target                    string                   `json:"target,omitempty"`
	Parameters                map[string]any           `json:"parameters,omitempty"`
	TaskCreateArgs            map[string]any           `json:"task_create_args,omitempty"`
	BlackboardTitle           string                   `json:"blackboard_title,omitempty"`
	BlackboardBody            string                   `json:"blackboard_body,omitempty"`
	DryRun                    bool                     `json:"dry_run,omitempty"`
	RecordReceipt             bool                     `json:"record_receipt,omitempty"`
}

// ActuationReceipt is the deterministic, content-addressed receipt emitted per actuation attempt.
type ActuationReceipt struct {
	IdempotencyKey    string `json:"idempotency_key"`
	ReceiptSHA256     string `json:"receipt_sha256"`
	AccordID          string `json:"accord_id"`
	AccordHead        string `json:"accord_head"`
	AccordPhase       string `json:"accord_phase"`
	PolicyHash        string `json:"policy_hash,omitempty"`
	WinningOptionID   string `json:"winning_option_id"`
	WinningCommitment string `json:"winning_commitment"`
	BindingKind       string `json:"binding_kind,omitempty"`
	Disposition       string `json:"disposition,omitempty"`
	ActionKind        string `json:"action_kind"`
	Target            string `json:"target,omitempty"`
	DryRun            bool   `json:"dry_run,omitempty"`
	Duplicate         bool   `json:"duplicate,omitempty"`
	Status            string `json:"status"`
	MCPToolCalled     string `json:"mcp_tool_called,omitempty"`
	MCPResultSummary  string `json:"mcp_result_summary,omitempty"`
	ReceiptRecorded   bool   `json:"receipt_recorded,omitempty"`
	ExecutedAtUTC     string `json:"executed_at_utc"`
}

// ActuatorEngine implements Wave-2 Style #3 Agent "binding-actuation-executor".
type ActuatorEngine struct {
	mu       sync.Mutex
	receipts map[string]ActuationReceipt
	now      func() time.Time
}

// NewActuatorEngine constructs a deterministic zero-token binding-actuation-executor.
func NewActuatorEngine() *ActuatorEngine {
	return &ActuatorEngine{receipts: make(map[string]ActuationReceipt), now: func() time.Time { return time.Now().UTC() }}
}

func (e *ActuatorEngine) Name() string { return "binding-actuation-executor" }
func (e *ActuatorEngine) Capabilities() []string {
	return []string{"verify_accord_bundle", "verify_winning_commitment", "idempotent_actuation", "fenced_external_effect", "offline_zero_private_key"}
}

func (e *ActuatorEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, now, errResp, err := parseTurnAndNow(req, "actuator", e.now, func(p *ActuatorPayload) string { return p.NowUTC })
	if err != nil {
		return errResp, err
	}
	if strings.TrimSpace(in.ExpectedAccordID) == "" || strings.TrimSpace(in.ExpectedHead) == "" {
		return failClosed("actuator", "expected_accord_id and expected_head are required")
	}
	res, winningCommitment, err := VerifyAccordForActuation(in)
	if err != nil {
		return TurnResponse{Action: "verification_failed", Summary: fmt.Sprintf("binding-actuation-executor fail-closed: %v", err)}, err
	}
	actionKind := normalizeActuationAction(in.ActionKind, in.DryRun)
	if actionKind == "" {
		return failClosed("actuator", fmt.Sprintf("unsupported action_kind %q", in.ActionKind))
	}

	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	idemKey := deriveActuationIdempotencyKey(res.AccordID, res.Head, winningCommitment, actionKind, strings.TrimSpace(in.Target))
	if actionKind != actuationActionVerifyOnly && !in.DryRun {
		if in.IdempotencyKey != "" && in.IdempotencyKey != idemKey {
			return failClosed("actuator", "unexpected idempotency key")
		}
		if actionKind != actuationActionExternalEff || in.RecordReceipt || len(in.TaskCreateArgs) > 0 || in.BlackboardBody != "" || in.BlackboardTitle != "" {
			return failClosed("actuator", "unsupported live actuation form")
		}
		payload, err := json.Marshal(in.Parameters)
		if err != nil {
			return TurnResponse{}, err
		}
		if err := accordaction.Verify(res.WinningBinding, swarmID, in.EffectType, in.EffectType, in.Target, payload); err != nil {
			return failClosed("actuator", err.Error())
		}
		e.mu.Lock()
		prev, exists := e.receipts[idemKey]
		e.mu.Unlock()
		if exists {
			prev.Duplicate, prev.Status = true, "duplicate_suppressed"
			return TurnResponse{Action: "duplicate_suppressed", Summary: fmt.Sprintf("binding-actuation-executor idempotent replay for %s (key=%s)", res.AccordID, shortHex(idemKey)), Data: prev}, nil
		}
	}

	receipt := ActuationReceipt{
		IdempotencyKey: idemKey, AccordID: res.AccordID, AccordHead: res.Head, AccordPhase: string(res.Phase),
		PolicyHash: accordExportPolicyHash(in.Bundle), WinningOptionID: res.Decision.WinningOptionID,
		WinningCommitment: winningCommitment, ActionKind: actionKind, Target: strings.TrimSpace(in.Target),
		DryRun: in.DryRun || actionKind == actuationActionVerifyOnly, ExecutedAtUTC: now.Format(time.RFC3339),
	}
	if res.WinningBinding != nil {
		receipt.BindingKind, receipt.Disposition = string(res.WinningBinding.Kind), res.WinningBinding.Disposition
	}
	if receipt.DryRun {
		receipt.Status = "verified_dry_run"
		receipt.ReceiptSHA256 = computeReceiptSHA256(receipt)
		return TurnResponse{Action: "verified_dry_run", Summary: fmt.Sprintf("binding-actuation-executor verified %s (option=%s, commitment=%s, dry_run=true)", res.AccordID, receipt.WinningOptionID, shortHex(winningCommitment)), Data: receipt}, nil
	}
	if client == nil {
		return failClosed("actuator", "sidecar client unavailable")
	}

	var mcpTool string
	var callRes *MCPCallResult
	var callErr error
	switch actionKind {
	case actuationActionExternalEff:
		effectType := firstNonEmpty(in.EffectType, receipt.Disposition, receipt.BindingKind)
		if effectType == "" {
			return failClosed("actuator", "effect_type is required for external_effect")
		}
		mcpTool = "nex_external_effect"
		args := map[string]any{"accord_id": res.AccordID, "accord_head": res.Head, "winning_option_id": receipt.WinningOptionID, "winning_commitment": winningCommitment, "idempotency_key": idemKey, "effect_type": effectType, "dry_run": false}
		setIfNonEmpty(args, "swarm_id", swarmID)
		setIfNonEmpty(args, "target", receipt.Target)
		if len(in.Parameters) > 0 {
			args["payload"] = in.Parameters
		}
		callRes, callErr = client.CallMCP(ctx, mcpTool, args)

	}

	mcpCalls := 1
	if callErr != nil {
		return TurnResponse{Action: "actuation_failed", Summary: fmt.Sprintf("binding-actuation-executor %s failed: %v", mcpTool, callErr), Data: receipt, MCPCalls: mcpCalls}, callErr
	}
	receipt.Status, receipt.MCPToolCalled, receipt.MCPResultSummary = "executed", mcpTool, truncateString(callRes.FirstText(), 512)
	receipt.ReceiptSHA256 = computeReceiptSHA256(receipt)

	e.mu.Lock()
	e.receipts[idemKey] = receipt
	e.mu.Unlock()

	return TurnResponse{Action: "executed", Summary: fmt.Sprintf("binding-actuation-executor executed %s for accord %s (option=%s, commitment=%s)", mcpTool, shortHex(res.AccordID), receipt.WinningOptionID, shortHex(winningCommitment)), Data: receipt, MCPCalls: mcpCalls}, nil
}

func accordExportPolicyHash(bundle nex.V3AccordExportBundle) string {
	switch {
	case bundle.Public != nil:
		return bundle.Public.Spec.PolicyHash
	case bundle.TwoPhaseSealed != nil:
		return bundle.TwoPhaseSealed.Spec.PolicyHash
	case bundle.Threshold != nil:
		return bundle.Threshold.Accord.Spec.PolicyHash
	default:
		return ""
	}
}

// VerifyAccordForActuation performs strict offline public-key verification of an exported V3AccordExportBundle.
func VerifyAccordForActuation(in ActuatorPayload) (nex.V3AccordVerifiedResult, string, error) {
	res, err := nex.VerifyV3AccordBundle(in.Bundle, in.ExpectedAccordID, in.ExpectedHead, nex.TrustedSoDContextV3{})
	if err != nil {
		return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: accord bundle verification failed: %w", err)
	}
	if want := strings.TrimSpace(in.ExpectedPolicyHash); want != "" {
		gotPolicy := accordExportPolicyHash(in.Bundle)
		if gotPolicy != want {
			return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: policy_hash mismatch: got %s want %s", gotPolicy, want)
		}
	}
	if res.Phase != nex.AccordPhaseDecided || strings.TrimSpace(res.Decision.WinningOptionID) == "" {
		return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: accord %s is not decided (phase=%s)", res.AccordID, res.Phase)
	}
	if want := strings.TrimSpace(in.ExpectedWinningOptionID); want != "" && res.Decision.WinningOptionID != want {
		return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: winning_option_id mismatch: got %q want %q", res.Decision.WinningOptionID, want)
	}
	if res.WinningBinding == nil {
		return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: accord %s winning option %q has nil WinningBinding", res.AccordID, res.Decision.WinningOptionID)
	}
	computed := res.WinningBinding.Commitment()
	if strings.TrimSpace(computed) == "" {
		return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: accord %s has empty binding commitment", res.AccordID)
	}
	if res.WinningCommitment != "" && res.WinningCommitment != computed {
		return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: winning_commitment mismatch: outcome=%s binding=%s", res.WinningCommitment, computed)
	}
	for _, p := range [][3]string{
		{"expected_winning_commitment", computed, in.ExpectedWinningCommitment},
		{"disposition", res.WinningBinding.Disposition, in.ExpectedDisposition},
		{"action_hash", res.WinningBinding.ActionHash, in.ExpectedActionHash},
		{"parameters_hash", res.WinningBinding.ParametersHash, in.ExpectedParametersHash},
	} {
		if want := strings.TrimSpace(p[2]); want != "" && p[1] != want {
			return nex.V3AccordVerifiedResult{}, "", fmt.Errorf("actuator: %s mismatch: got %q want %q", p[0], p[1], want)
		}
	}
	return res, computed, nil
}

func normalizeActuationAction(kind string, dryRun bool) string {
	switch k := strings.ToLower(strings.TrimSpace(kind)); k {
	case "":
		if dryRun {
			return actuationActionVerifyOnly
		}
		return actuationActionExternalEff
	case actuationActionVerifyOnly, actuationActionExternalEff, actuationActionTaskCreate, actuationActionBlackboardPut:
		return k
	default:
		return ""
	}
}

func deriveActuationIdempotencyKey(accordID, accordHead, winningCommitment, actionKind, target string) string {
	return nex.Hash(struct {
		Domain            string `json:"domain"`
		AccordID          string `json:"accord_id"`
		AccordHead        string `json:"accord_head"`
		WinningCommitment string `json:"winning_commitment"`
		ActionKind        string `json:"action_kind"`
		Target            string `json:"target,omitempty"`
	}{"nectere/actuation-idempotency/v1", accordID, accordHead, winningCommitment, actionKind, target})
}

func computeReceiptSHA256(r ActuationReceipt) string {
	r.ReceiptSHA256 = ""
	raw, _ := json.Marshal(r)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

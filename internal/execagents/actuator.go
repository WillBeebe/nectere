package execagents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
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
	SwarmID                   string           `json:"swarm_id,omitempty"`
	TaskName                  string           `json:"task_name,omitempty"`
	NowUTC                    string           `json:"now_utc,omitempty"`
	Bundle                    nex.AccordBundle `json:"bundle"`
	ExpectedAccordID          string           `json:"expected_accord_id"`
	ExpectedHead              string           `json:"expected_head"`
	ExpectedPolicyHash        string           `json:"expected_policy_hash,omitempty"`
	ExpectedWinningOptionID   string           `json:"expected_winning_option_id,omitempty"`
	ExpectedWinningCommitment string           `json:"expected_winning_commitment,omitempty"`
	ExpectedDisposition       string           `json:"expected_disposition,omitempty"`
	ExpectedActionHash        string           `json:"expected_action_hash,omitempty"`
	ExpectedParametersHash    string           `json:"expected_parameters_hash,omitempty"`
	ActionKind                string           `json:"action_kind,omitempty"`
	IdempotencyKey            string           `json:"idempotency_key,omitempty"`
	EffectType                string           `json:"effect_type,omitempty"`
	Target                    string           `json:"target,omitempty"`
	Parameters                map[string]any   `json:"parameters,omitempty"`
	TaskCreateArgs            map[string]any   `json:"task_create_args,omitempty"`
	BlackboardTitle           string           `json:"blackboard_title,omitempty"`
	BlackboardBody            string           `json:"blackboard_body,omitempty"`
	DryRun                    bool             `json:"dry_run,omitempty"`
	RecordReceipt             bool             `json:"record_receipt,omitempty"`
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
	view, winningCommitment, err := VerifyAccordForActuation(in)
	if err != nil {
		return TurnResponse{Action: "verification_failed", Summary: fmt.Sprintf("binding-actuation-executor fail-closed: %v", err)}, err
	}
	actionKind := normalizeActuationAction(in.ActionKind, in.DryRun)
	if actionKind == "" {
		return failClosed("actuator", fmt.Sprintf("unsupported action_kind %q", in.ActionKind))
	}

	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	idemKey := firstNonEmpty(in.IdempotencyKey, deriveActuationIdempotencyKey(view.ID, view.Head, winningCommitment, actionKind, strings.TrimSpace(in.Target)))
	if actionKind != actuationActionVerifyOnly && !in.DryRun {
		e.mu.Lock()
		prev, exists := e.receipts[idemKey]
		e.mu.Unlock()
		if exists {
			prev.Duplicate, prev.Status = true, "duplicate_suppressed"
			return TurnResponse{Action: "duplicate_suppressed", Summary: fmt.Sprintf("binding-actuation-executor idempotent replay for %s (key=%s)", view.ID, shortHex(idemKey)), Data: prev}, nil
		}
	}

	receipt := ActuationReceipt{
		IdempotencyKey: idemKey, AccordID: view.ID, AccordHead: view.Head, AccordPhase: string(view.Phase),
		PolicyHash: in.Bundle.Spec.PolicyHash, WinningOptionID: view.Outcome.WinningOptionID,
		WinningCommitment: winningCommitment, ActionKind: actionKind, Target: strings.TrimSpace(in.Target),
		DryRun: in.DryRun || actionKind == actuationActionVerifyOnly, ExecutedAtUTC: now.Format(time.RFC3339),
	}
	if view.Outcome.WinningBinding != nil {
		receipt.BindingKind, receipt.Disposition = string(view.Outcome.WinningBinding.Kind), view.Outcome.WinningBinding.Disposition
	}
	if receipt.DryRun {
		receipt.Status = "verified_dry_run"
		receipt.ReceiptSHA256 = computeReceiptSHA256(receipt)
		return TurnResponse{Action: "verified_dry_run", Summary: fmt.Sprintf("binding-actuation-executor verified %s (option=%s, commitment=%s, dry_run=true)", view.ID, receipt.WinningOptionID, shortHex(winningCommitment)), Data: receipt}, nil
	}
	if client == nil {
		return failClosed("actuator", "sidecar client unavailable")
	}

	var mcpTool string
	var res *MCPCallResult
	var callErr error
	switch actionKind {
	case actuationActionExternalEff:
		effectType := firstNonEmpty(in.EffectType, receipt.Disposition, receipt.BindingKind)
		if effectType == "" {
			return failClosed("actuator", "effect_type is required for external_effect")
		}
		mcpTool = "nex_external_effect"
		args := map[string]any{"accord_id": view.ID, "accord_head": view.Head, "winning_option_id": receipt.WinningOptionID, "winning_commitment": winningCommitment, "idempotency_key": idemKey, "effect_type": effectType, "dry_run": false}
		setIfNonEmpty(args, "swarm_id", swarmID)
		setIfNonEmpty(args, "target", receipt.Target)
		if len(in.Parameters) > 0 {
			args["parameters"] = in.Parameters
		}
		res, callErr = client.CallMCP(ctx, mcpTool, args)

	case actuationActionTaskCreate:
		if len(in.TaskCreateArgs) == 0 {
			return failClosed("actuator", "task_create_args is required for task_create")
		}
		mcpTool = "nex_task_create"
		args := maps.Clone(in.TaskCreateArgs)
		if swarmID != "" && args["swarm_id"] == nil {
			args["swarm_id"] = swarmID
		}
		args["idempotency_key"] = idemKey
		res, callErr = client.CallMCP(ctx, mcpTool, args)

	case actuationActionBlackboardPut:
		if swarmID == "" {
			return failClosed("actuator", "swarm_id is required for blackboard_put")
		}
		mcpTool = "nex_blackboard_put"
		res, callErr = postBlackboardAdvisory(ctx, client, swarmID, "contract", "actuation",
			firstNonEmpty(in.BlackboardTitle, fmt.Sprintf("Accord %s actuation (%s)", shortHex(view.ID), receipt.WinningOptionID)),
			firstNonEmpty(in.BlackboardBody, fmt.Sprintf("Verified winning_commitment=%s option=%s idempotency_key=%s", winningCommitment, receipt.WinningOptionID, idemKey)), "contracts")
	}

	mcpCalls := 1
	if callErr != nil {
		return TurnResponse{Action: "actuation_failed", Summary: fmt.Sprintf("binding-actuation-executor %s failed: %v", mcpTool, callErr), Data: receipt, MCPCalls: mcpCalls}, callErr
	}
	receipt.Status, receipt.MCPToolCalled, receipt.MCPResultSummary = "executed", mcpTool, truncateString(res.FirstText(), 512)
	receipt.ReceiptSHA256 = computeReceiptSHA256(receipt)

	e.mu.Lock()
	e.receipts[idemKey] = receipt
	e.mu.Unlock()

	if in.RecordReceipt && mcpTool != "nex_blackboard_put" && swarmID != "" {
		receipt.ReceiptRecorded = tryPostAdvisory(ctx, client, swarmID, "finding", "actuation",
			fmt.Sprintf("Actuation receipt %s (%s)", shortHex(receipt.ReceiptSHA256), receipt.WinningOptionID),
			fmt.Sprintf("accord=%s head=%s option=%s commitment=%s tool=%s key=%s", receipt.AccordID, receipt.AccordHead, receipt.WinningOptionID, receipt.WinningCommitment, receipt.MCPToolCalled, receipt.IdempotencyKey),
			"contracts", &mcpCalls)
	}
	return TurnResponse{Action: "executed", Summary: fmt.Sprintf("binding-actuation-executor executed %s for accord %s (option=%s, commitment=%s)", mcpTool, shortHex(view.ID), receipt.WinningOptionID, shortHex(winningCommitment)), Data: receipt, MCPCalls: mcpCalls}, nil
}

// VerifyAccordForActuation performs strict offline public-key verification of an exported AccordBundle.
func VerifyAccordForActuation(in ActuatorPayload) (nex.AccordView, string, error) {
	view, err := nex.VerifyAccordBundle(in.Bundle, in.ExpectedAccordID, in.ExpectedHead)
	if err != nil {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord bundle verification failed: %w", err)
	}
	if want := strings.TrimSpace(in.ExpectedPolicyHash); want != "" && in.Bundle.Spec.PolicyHash != want {
		return nex.AccordView{}, "", fmt.Errorf("actuator: policy_hash mismatch: got %s want %s", in.Bundle.Spec.PolicyHash, want)
	}
	if view.Phase != nex.AccordPhaseDecided || view.Outcome == nil {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord %s is not decided (phase=%s)", view.ID, view.Phase)
	}
	if want := strings.TrimSpace(in.ExpectedWinningOptionID); want != "" && view.Outcome.WinningOptionID != want {
		return nex.AccordView{}, "", fmt.Errorf("actuator: winning_option_id mismatch: got %q want %q", view.Outcome.WinningOptionID, want)
	}
	if view.Outcome.WinningBinding == nil {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord %s winning option %q has nil WinningBinding", view.ID, view.Outcome.WinningOptionID)
	}
	computed := view.Outcome.WinningBinding.Commitment()
	if strings.TrimSpace(computed) == "" {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord %s has empty binding commitment", view.ID)
	}
	if view.Outcome.WinningCommitment != "" && view.Outcome.WinningCommitment != computed {
		return nex.AccordView{}, "", fmt.Errorf("actuator: winning_commitment mismatch: outcome=%s binding=%s", view.Outcome.WinningCommitment, computed)
	}
	for _, p := range [][3]string{
		{"expected_winning_commitment", computed, in.ExpectedWinningCommitment},
		{"disposition", view.Outcome.WinningBinding.Disposition, in.ExpectedDisposition},
		{"action_hash", view.Outcome.WinningBinding.ActionHash, in.ExpectedActionHash},
		{"parameters_hash", view.Outcome.WinningBinding.ParametersHash, in.ExpectedParametersHash},
	} {
		if want := strings.TrimSpace(p[2]); want != "" && p[1] != want {
			return nex.AccordView{}, "", fmt.Errorf("actuator: %s mismatch: got %q want %q", p[0], p[1], want)
		}
	}
	return view, computed, nil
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

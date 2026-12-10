package execagents

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
// It verifies an exported Nexum AccordBundle + WinningCommitment offline (pure
// public-key verification, zero private keys / vault access) and executes or tracks
// an idempotent actuation via loopback CallMCP at 0 LLM tokens.
type ActuatorPayload struct {
	SwarmID                   string           `json:"swarm_id,omitempty"`
	TaskName                  string           `json:"task_name,omitempty"`
	NowUTC                    string           `json:"now_utc,omitempty"` // optional RFC3339 override for deterministic replay
	Bundle                    nex.AccordBundle `json:"bundle"`
	ExpectedAccordID          string           `json:"expected_accord_id"`
	ExpectedHead              string           `json:"expected_head"`
	ExpectedPolicyHash        string           `json:"expected_policy_hash,omitempty"`
	ExpectedWinningOptionID   string           `json:"expected_winning_option_id,omitempty"`
	ExpectedWinningCommitment string           `json:"expected_winning_commitment,omitempty"`
	ExpectedDisposition       string           `json:"expected_disposition,omitempty"`
	ExpectedActionHash        string           `json:"expected_action_hash,omitempty"`
	ExpectedParametersHash    string           `json:"expected_parameters_hash,omitempty"`

	// Actuation execution parameters (fenced & idempotent).
	ActionKind      string         `json:"action_kind,omitempty"` // verify_only | external_effect | task_create | blackboard_put
	IdempotencyKey  string         `json:"idempotency_key,omitempty"`
	EffectType      string         `json:"effect_type,omitempty"` // e.g. ci_trigger, pr_comment, webhook, release_tag
	Target          string         `json:"target,omitempty"`
	Parameters      map[string]any `json:"parameters,omitempty"`
	TaskCreateArgs  map[string]any `json:"task_create_args,omitempty"`
	BlackboardTitle string         `json:"blackboard_title,omitempty"`
	BlackboardBody  string         `json:"blackboard_body,omitempty"`
	DryRun          bool           `json:"dry_run,omitempty"`
	RecordReceipt   bool           `json:"record_receipt,omitempty"`
}

// ActuationReceipt is the deterministic, content-addressed receipt emitted for
// every verified actuation attempt or idempotent replay.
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
	Status            string `json:"status"` // verified_dry_run | executed | duplicate_suppressed
	MCPToolCalled     string `json:"mcp_tool_called,omitempty"`
	MCPResultSummary  string `json:"mcp_result_summary,omitempty"`
	ReceiptRecorded   bool   `json:"receipt_recorded,omitempty"`
	ExecutedAtUTC     string `json:"executed_at_utc"`
}

// ActuatorEngine implements Wave-2 Style #3 Agent "binding-actuation-executor":
// offline AccordBundle + WinningCommitment verifier and idempotent MCP actuator
// with zero LLM tokens and zero private-key/vault access.
type ActuatorEngine struct {
	mu       sync.Mutex
	receipts map[string]ActuationReceipt
	now      func() time.Time
}

// NewActuatorEngine constructs a deterministic zero-token binding-actuation-executor.
func NewActuatorEngine() *ActuatorEngine {
	return &ActuatorEngine{
		receipts: make(map[string]ActuationReceipt),
		now:      func() time.Time { return time.Now().UTC() },
	}
}

func (e *ActuatorEngine) Name() string { return "binding-actuation-executor" }

func (e *ActuatorEngine) Capabilities() []string {
	return []string{
		"verify_accord_bundle",
		"verify_winning_commitment",
		"idempotent_actuation",
		"fenced_external_effect",
		"offline_zero_private_key",
	}
}

func (e *ActuatorEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var in ActuatorPayload
	if err := decodePayloadOrPrompt(req, &in); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid actuator payload"}, fmt.Errorf("actuator: parse payload: %w", err)
	}
	if strings.TrimSpace(in.ExpectedAccordID) == "" || strings.TrimSpace(in.ExpectedHead) == "" {
		return TurnResponse{Action: "fail_closed", Summary: "expected_accord_id and expected_head are required"}, errors.New("actuator: expected_accord_id and expected_head are required (fail closed)")
	}

	now := e.now().UTC()
	if ts := strings.TrimSpace(in.NowUTC); ts != "" {
		parsed, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return TurnResponse{Action: "error", Summary: "invalid now_utc"}, fmt.Errorf("actuator: invalid now_utc: %w", err)
		}
		now = parsed.UTC()
	}

	// 1. Offline cryptographic verification of AccordBundle (zero private keys / vault access).
	view, winningCommitment, err := VerifyAccordForActuation(in)
	if err != nil {
		return TurnResponse{
			Action:  "verification_failed",
			Summary: fmt.Sprintf("binding-actuation-executor fail-closed: %v", err),
		}, err
	}

	actionKind := normalizeActuationAction(in.ActionKind, in.DryRun)
	if actionKind == "" {
		return TurnResponse{
			Action:  "fail_closed",
			Summary: fmt.Sprintf("unsupported action_kind %q", in.ActionKind),
		}, fmt.Errorf("actuator: unsupported action_kind %q", in.ActionKind)
	}

	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	idemKey := strings.TrimSpace(in.IdempotencyKey)
	if idemKey == "" {
		idemKey = deriveActuationIdempotencyKey(view.ID, view.Head, winningCommitment, actionKind, strings.TrimSpace(in.Target))
	}

	// 2. Idempotency check: suppress duplicate non-dry-run execution cleanly.
	if actionKind != actuationActionVerifyOnly && !in.DryRun {
		e.mu.Lock()
		prev, exists := e.receipts[idemKey]
		e.mu.Unlock()
		if exists {
			replay := prev
			replay.Duplicate = true
			replay.Status = "duplicate_suppressed"
			return TurnResponse{
				Action:  "duplicate_suppressed",
				Summary: fmt.Sprintf("binding-actuation-executor idempotent replay for %s (key=%s)", view.ID, shortHex(idemKey)),
				Data:    replay,
			}, nil
		}
	}

	receipt := ActuationReceipt{
		IdempotencyKey:    idemKey,
		AccordID:          view.ID,
		AccordHead:        view.Head,
		AccordPhase:       string(view.Phase),
		PolicyHash:        in.Bundle.Spec.PolicyHash,
		WinningOptionID:   view.Outcome.WinningOptionID,
		WinningCommitment: winningCommitment,
		ActionKind:        actionKind,
		Target:            strings.TrimSpace(in.Target),
		DryRun:            in.DryRun || actionKind == actuationActionVerifyOnly,
		ExecutedAtUTC:     now.Format(time.RFC3339),
	}
	if view.Outcome.WinningBinding != nil {
		receipt.BindingKind = string(view.Outcome.WinningBinding.Kind)
		receipt.Disposition = view.Outcome.WinningBinding.Disposition
	}

	mcpCalls := 0
	if receipt.DryRun {
		receipt.Status = "verified_dry_run"
		receipt.ReceiptSHA256 = computeReceiptSHA256(receipt)
		return TurnResponse{
			Action:   "verified_dry_run",
			Summary:  fmt.Sprintf("binding-actuation-executor verified %s (option=%s, commitment=%s, dry_run=true)", view.ID, receipt.WinningOptionID, shortHex(winningCommitment)),
			Data:     receipt,
			MCPCalls: mcpCalls,
		}, nil
	}

	if client == nil {
		return TurnResponse{
			Action:  "fail_closed",
			Summary: "sidecar client unavailable for live actuation",
		}, errors.New("actuator: sidecar client unavailable (fail closed)")
	}

	// 3. Execute fenced actuation via CallMCP at 0 LLM tokens.
	var mcpTool string
	var mcpArgs map[string]any
	switch actionKind {
	case actuationActionExternalEff:
		effectType := firstNonEmpty(in.EffectType, receipt.Disposition, receipt.BindingKind)
		if effectType == "" {
			return TurnResponse{Action: "fail_closed", Summary: "effect_type is required for external_effect"}, errors.New("actuator: effect_type is required")
		}
		mcpTool = "nex_external_effect"
		mcpArgs = map[string]any{
			"accord_id":          view.ID,
			"accord_head":        view.Head,
			"winning_option_id":  receipt.WinningOptionID,
			"winning_commitment": winningCommitment,
			"idempotency_key":    idemKey,
			"effect_type":        effectType,
			"dry_run":            false,
		}
		if swarmID != "" {
			mcpArgs["swarm_id"] = swarmID
		}
		if receipt.Target != "" {
			mcpArgs["target"] = receipt.Target
		}
		if len(in.Parameters) > 0 {
			mcpArgs["parameters"] = in.Parameters
		}

	case actuationActionTaskCreate:
		if len(in.TaskCreateArgs) == 0 {
			return TurnResponse{Action: "fail_closed", Summary: "task_create_args is required for task_create"}, errors.New("actuator: task_create_args is required")
		}
		mcpTool = "nex_task_create"
		mcpArgs = make(map[string]any, len(in.TaskCreateArgs)+3)
		for k, v := range in.TaskCreateArgs {
			mcpArgs[k] = v
		}
		if swarmID != "" {
			if _, ok := mcpArgs["swarm_id"]; !ok {
				mcpArgs["swarm_id"] = swarmID
			}
		}
		mcpArgs["idempotency_key"] = idemKey

	case actuationActionBlackboardPut:
		if swarmID == "" {
			return TurnResponse{Action: "fail_closed", Summary: "swarm_id is required for blackboard_put"}, errors.New("actuator: swarm_id is required for blackboard_put")
		}
		title := firstNonEmpty(in.BlackboardTitle, fmt.Sprintf("Accord %s actuation (%s)", shortHex(view.ID), receipt.WinningOptionID))
		body := firstNonEmpty(in.BlackboardBody, fmt.Sprintf("Verified winning_commitment=%s option=%s idempotency_key=%s", winningCommitment, receipt.WinningOptionID, idemKey))
		mcpTool = "nex_blackboard_put"
		mcpArgs = map[string]any{
			"swarm_id":       swarmID,
			"kind":           "contract",
			"domain":         "actuation",
			"title":          title,
			"body":           body,
			"notify_channel": "contracts",
		}
	}

	res, callErr := client.CallMCP(ctx, mcpTool, mcpArgs)
	mcpCalls++
	if callErr != nil {
		return TurnResponse{
			Action:   "actuation_failed",
			Summary:  fmt.Sprintf("binding-actuation-executor %s failed: %v", mcpTool, callErr),
			Data:     receipt,
			MCPCalls: mcpCalls,
		}, callErr
	}

	receipt.Status = "executed"
	receipt.MCPToolCalled = mcpTool
	receipt.MCPResultSummary = truncateString(res.FirstText(), 512)
	receipt.ReceiptSHA256 = computeReceiptSHA256(receipt)

	// Record durable receipt in memory for idempotency suppression.
	e.mu.Lock()
	e.receipts[idemKey] = receipt
	e.mu.Unlock()

	// Optional audit trail publication to blackboard (when not already a blackboard_put).
	if in.RecordReceipt && mcpTool != "nex_blackboard_put" && swarmID != "" {
		_, bbErr := client.CallMCP(ctx, "nex_blackboard_put", map[string]any{
			"swarm_id":       swarmID,
			"kind":           "finding",
			"domain":         "actuation",
			"title":          fmt.Sprintf("Actuation receipt %s (%s)", shortHex(receipt.ReceiptSHA256), receipt.WinningOptionID),
			"body":           fmt.Sprintf("accord=%s head=%s option=%s commitment=%s tool=%s key=%s", receipt.AccordID, receipt.AccordHead, receipt.WinningOptionID, receipt.WinningCommitment, receipt.MCPToolCalled, receipt.IdempotencyKey),
			"notify_channel": "contracts",
		})
		if bbErr == nil {
			mcpCalls++
			receipt.ReceiptRecorded = true
		}
	}

	summary := fmt.Sprintf("binding-actuation-executor executed %s for accord %s (option=%s, commitment=%s)",
		mcpTool, shortHex(view.ID), receipt.WinningOptionID, shortHex(winningCommitment))
	return TurnResponse{
		Action:   "executed",
		Summary:  summary,
		Data:     receipt,
		MCPCalls: mcpCalls,
	}, nil
}

// VerifyAccordForActuation performs strict offline public-key verification of an
// exported Nexum AccordBundle and validates its terminal Decided WinningCommitment
// and binding invariants with zero private-key or vault access.
func VerifyAccordForActuation(in ActuatorPayload) (nex.AccordView, string, error) {
	view, err := nex.VerifyAccordBundle(in.Bundle, in.ExpectedAccordID, in.ExpectedHead)
	if err != nil {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord bundle verification failed: %w", err)
	}
	if wantPolicy := strings.TrimSpace(in.ExpectedPolicyHash); wantPolicy != "" && in.Bundle.Spec.PolicyHash != wantPolicy {
		return nex.AccordView{}, "", fmt.Errorf("actuator: policy_hash mismatch: got %s want %s", in.Bundle.Spec.PolicyHash, wantPolicy)
	}
	if view.Phase != nex.AccordPhaseDecided || view.Outcome == nil {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord %s is not decided (phase=%s)", view.ID, view.Phase)
	}
	if wantOpt := strings.TrimSpace(in.ExpectedWinningOptionID); wantOpt != "" && view.Outcome.WinningOptionID != wantOpt {
		return nex.AccordView{}, "", fmt.Errorf("actuator: winning_option_id mismatch: got %q want %q", view.Outcome.WinningOptionID, wantOpt)
	}
	if view.Outcome.WinningBinding == nil {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord %s winning option %q has nil WinningBinding", view.ID, view.Outcome.WinningOptionID)
	}
	computedCommitment := view.Outcome.WinningBinding.Commitment()
	if strings.TrimSpace(computedCommitment) == "" {
		return nex.AccordView{}, "", fmt.Errorf("actuator: accord %s has empty binding commitment", view.ID)
	}
	if view.Outcome.WinningCommitment != "" && view.Outcome.WinningCommitment != computedCommitment {
		return nex.AccordView{}, "", fmt.Errorf("actuator: winning_commitment mismatch: outcome=%s binding=%s", view.Outcome.WinningCommitment, computedCommitment)
	}
	if wantCommit := strings.TrimSpace(in.ExpectedWinningCommitment); wantCommit != "" && computedCommitment != wantCommit {
		return nex.AccordView{}, "", fmt.Errorf("actuator: expected_winning_commitment mismatch: got %s want %s", computedCommitment, wantCommit)
	}
	if wantDisp := strings.TrimSpace(in.ExpectedDisposition); wantDisp != "" && view.Outcome.WinningBinding.Disposition != wantDisp {
		return nex.AccordView{}, "", fmt.Errorf("actuator: disposition mismatch: got %q want %q", view.Outcome.WinningBinding.Disposition, wantDisp)
	}
	if wantAction := strings.TrimSpace(in.ExpectedActionHash); wantAction != "" && view.Outcome.WinningBinding.ActionHash != wantAction {
		return nex.AccordView{}, "", fmt.Errorf("actuator: action_hash mismatch: got %s want %s", view.Outcome.WinningBinding.ActionHash, wantAction)
	}
	if wantParams := strings.TrimSpace(in.ExpectedParametersHash); wantParams != "" && view.Outcome.WinningBinding.ParametersHash != wantParams {
		return nex.AccordView{}, "", fmt.Errorf("actuator: parameters_hash mismatch: got %s want %s", view.Outcome.WinningBinding.ParametersHash, wantParams)
	}
	return view, computedCommitment, nil
}

func normalizeActuationAction(kind string, dryRun bool) string {
	k := strings.ToLower(strings.TrimSpace(kind))
	if k == "" {
		if dryRun {
			return actuationActionVerifyOnly
		}
		return actuationActionExternalEff
	}
	switch k {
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
	}{
		Domain:            "nectere/actuation-idempotency/v1",
		AccordID:          accordID,
		AccordHead:        accordHead,
		WinningCommitment: winningCommitment,
		ActionKind:        actionKind,
		Target:            target,
	})
}

func computeReceiptSHA256(r ActuationReceipt) string {
	r.ReceiptSHA256 = ""
	raw, _ := json.Marshal(r)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func shortHex(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= 12 {
		return s
	}
	return s[:12]
}

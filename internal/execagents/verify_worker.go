package execagents

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
)

const (
	verifyWorkerAgentName     = "brokered-verify-worker"
	verifyWorkerMaxTailReport = 4096
)

// VerifyWorkerPayload configures one deterministic brokered verification turn.
type VerifyWorkerPayload struct {
	SwarmID         string `json:"swarm_id,omitempty"`
	TaskName        string `json:"task_name,omitempty"`
	WorkspaceDir    string `json:"workspace_dir,omitempty"`
	BrokerPublicKey string `json:"broker_public_key,omitempty"`
	PubKey          string `json:"pubkey,omitempty"`
	PublicKey       string `json:"public_key,omitempty"`
	WorkspaceKey    string `json:"workspace_key,omitempty"`
	BaseCommitSHA   string `json:"base_commit_sha,omitempty"`
	TreeSHA256      string `json:"tree_sha256,omitempty"`
	PkgClosureHash  string `json:"pkg_closure_hash,omitempty"`
	Park            *bool  `json:"park,omitempty"`
	EmitHazard      *bool  `json:"emit_hazard,omitempty"`
	WakeMode        string `json:"wake_mode,omitempty"`
}

// VerifyTaskCommandSpec is the parsed verification command extracted from a leased task spec.
type VerifyTaskCommandSpec struct {
	Argv            []string          `json:"argv"`
	Env             map[string]string `json:"env,omitempty"`
	TimeoutSeconds  int               `json:"timeout_seconds,omitempty"`
	TimeoutMS       int64             `json:"timeout_ms,omitempty"`
	BypassCache     bool              `json:"bypass_cache,omitempty"`
	WorkspaceDir    string            `json:"workspace_dir,omitempty"`
	BrokerPublicKey string            `json:"broker_public_key,omitempty"`
	WorkspaceKey    string            `json:"workspace_key,omitempty"`
	BaseCommitSHA   string            `json:"base_commit_sha,omitempty"`
	TreeSHA256      string            `json:"tree_sha256,omitempty"`
	PkgClosureHash  string            `json:"pkg_closure_hash,omitempty"`
}

// VerifyWorkerResult is the structured turn output of brokered-verify-worker.
type VerifyWorkerResult struct {
	SwarmID         string                        `json:"swarm_id"`
	TaskName        string                        `json:"task_name"`
	Outcome         string                        `json:"outcome"`
	Argv            []string                      `json:"argv,omitempty"`
	WorkspaceDir    string                        `json:"workspace_dir,omitempty"`
	ExitCode        int                           `json:"exit_code,omitempty"`
	DurationMs      int64                         `json:"duration_ms,omitempty"`
	CacheHit        bool                          `json:"cache_hit,omitempty"`
	Coalesced       bool                          `json:"coalesced,omitempty"`
	ReceiptVerified bool                          `json:"receipt_verified,omitempty"`
	HazardEmitted   bool                          `json:"hazard_emitted,omitempty"`
	WorkReported    bool                          `json:"work_reported,omitempty"`
	Parked          bool                          `json:"parked,omitempty"`
	DefectReason    string                        `json:"defect_reason,omitempty"`
	Receipt         *buildbroker.ExecutionReceipt `json:"receipt,omitempty"`
}

// VerifyWorkerEngine implements Tier-1 Style #3 zero-token RoleWorker "brokered-verify-worker".
// It NEVER imports or calls os/exec; all verification runs exclusively via POST /api/verify/run.
type VerifyWorkerEngine struct{}

// NewVerifyWorkerEngine constructs a deterministic zero-token brokered-verify-worker.
func NewVerifyWorkerEngine() *VerifyWorkerEngine {
	return &VerifyWorkerEngine{}
}

func (e *VerifyWorkerEngine) Name() string { return verifyWorkerAgentName }

func (e *VerifyWorkerEngine) Capabilities() []string {
	return []string{
		"brokered_verify_run",
		"zero_os_exec",
		"execution_receipt_verify",
		"nex_work_report",
		"hazard_advisory",
	}
}

type verifySwarmResp struct {
	Swarm struct {
		SwarmID       string                     `json:"swarm_id"`
		WorkspaceURIs []string                   `json:"workspace_uris"`
		Tasks         map[string]json.RawMessage `json:"tasks"`
	} `json:"swarm"`
}

type verifyRunHTTPReq struct {
	TaskName       string            `json:"task_name,omitempty"`
	WorkspaceDir   string            `json:"workspace_dir"`
	WorkspaceKey   string            `json:"workspace_key,omitempty"`
	BaseCommitSHA  string            `json:"base_commit_sha,omitempty"`
	TreeSHA256     string            `json:"tree_sha256,omitempty"`
	PkgClosureHash string            `json:"pkg_closure_hash,omitempty"`
	Argv           []string          `json:"argv"`
	Env            map[string]string `json:"env,omitempty"`
	TimeoutSeconds int               `json:"timeout_seconds,omitempty"`
	TimeoutMS      int64             `json:"timeout_ms,omitempty"`
	BypassCache    bool              `json:"bypass_cache,omitempty"`
}

func (e *VerifyWorkerEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	in, _, errResp, err := parseTurnAndNow[VerifyWorkerPayload](req, verifyWorkerAgentName, nil, nil)
	if err != nil {
		return errResp, err
	}
	if client == nil {
		return failClosed(verifyWorkerAgentName, "sidecar client unavailable")
	}
	swarmID := firstNonEmpty(in.SwarmID, req.SwarmID, auth.SwarmID)
	if swarmID == "" {
		return failClosed(verifyWorkerAgentName, "swarm_id is required")
	}

	var swarmResp verifySwarmResp
	if err := client.GetJSON(ctx, "/api/swarms/"+url.PathEscape(swarmID), &swarmResp); err != nil {
		return TurnResponse{Action: "error", Summary: fmt.Sprintf("fetch swarm %s failed", swarmID)}, fmt.Errorf("%s: fetch swarm %s: %w", verifyWorkerAgentName, swarmID, err)
	}

	taskName, taskRaw, err := resolveLeasedVerifyTask(swarmResp, firstNonEmpty(in.TaskName, req.TaskName), auth.MemberName)
	if err != nil {
		return failClosed(verifyWorkerAgentName, err.Error())
	}

	park := derefOr(in.Park, true)
	if in.Park == nil && req.Park {
		park = true
	}

	defaultWS := firstNonEmpty(in.WorkspaceDir, req.WorkspaceRoot, auth.WorkspaceRoot)
	if defaultWS == "" {
		for _, uri := range swarmResp.Swarm.WorkspaceURIs {
			if strings.TrimSpace(uri) != "" {
				defaultWS = uri
				break
			}
		}
	}

	mcpCalls := 0
	spec, specErr := parseLeasedTaskVerifySpec(taskRaw, defaultWS)
	if specErr != nil {
		return e.reportSpecDefect(ctx, client, swarmID, taskName, specErr.Error(), park, in.WakeMode, &mcpCalls)
	}

	pubKeyRaw := firstNonEmpty(
		in.BrokerPublicKey,
		in.PubKey,
		in.PublicKey,
		req.Meta["broker_public_key"],
		req.Meta["pubkey"],
		req.Meta["public_key"],
		spec.BrokerPublicKey,
	)
	var pubKey ed25519.PublicKey
	if pubKeyRaw != "" {
		pubKey, err = decodeEd25519PublicKey(pubKeyRaw)
		if err != nil {
			return failClosed(verifyWorkerAgentName, fmt.Sprintf("invalid broker public key: %v", err))
		}
	}

	runReq := verifyRunHTTPReq{
		TaskName:       taskName,
		WorkspaceDir:   spec.WorkspaceDir,
		WorkspaceKey:   firstNonEmpty(spec.WorkspaceKey, in.WorkspaceKey),
		BaseCommitSHA:  firstNonEmpty(spec.BaseCommitSHA, in.BaseCommitSHA),
		TreeSHA256:     firstNonEmpty(spec.TreeSHA256, in.TreeSHA256),
		PkgClosureHash: firstNonEmpty(spec.PkgClosureHash, in.PkgClosureHash),
		Argv:           slices.Clone(spec.Argv),
		Env:            spec.Env,
		TimeoutSeconds: spec.TimeoutSeconds,
		TimeoutMS:      spec.TimeoutMS,
		BypassCache:    spec.BypassCache,
	}

	var runRes buildbroker.RunResult
	if err := client.PostJSON(ctx, "/api/verify/run", runReq, &runRes); err != nil {
		if isVerifyHTTP400Error(err) {
			return e.reportSpecDefect(ctx, client, swarmID, taskName, fmt.Sprintf("BuildBroker rejected command spec: %v", err), park, in.WakeMode, &mcpCalls)
		}
		return TurnResponse{
			Action:   "verify_error",
			Summary:  fmt.Sprintf("brokered verify failed on %s: %v", taskName, err),
			MCPCalls: mcpCalls,
		}, fmt.Errorf("%s: POST /api/verify/run: %w", verifyWorkerAgentName, err)
	}

	receiptVerified := false
	if len(pubKey) == ed25519.PublicKeySize {
		if vErr := buildbroker.VerifyExecutionReceipt(runRes.Receipt, pubKey); vErr != nil {
			_ = tryPostAdvisory(ctx, client, swarmID, "hazard", "verification",
				fmt.Sprintf("Brokered ExecutionReceipt verification failed on %s", taskName),
				fmt.Sprintf("task=%s argv=%q error=%v", taskName, spec.Argv, vErr),
				"hazards", &mcpCalls)
			return TurnResponse{
				Action:   "receipt_verification_failed",
				Summary:  fmt.Sprintf("ExecutionReceipt verification failed on %s: %v", taskName, vErr),
				MCPCalls: mcpCalls,
			}, fmt.Errorf("%s: verify ExecutionReceipt: %w", verifyWorkerAgentName, vErr)
		}
		receiptVerified = true
	}

	receiptBytes, err := json.Marshal(runRes.Receipt)
	if err != nil {
		return failClosed(verifyWorkerAgentName, fmt.Sprintf("marshal execution receipt: %v", err))
	}

	outcome := "completed"
	hazardEmitted := false
	if runRes.Receipt.ExitCode != 0 {
		outcome = "failed_safely"
		if derefOr(in.EmitHazard, true) {
			hazardTitle := fmt.Sprintf("Brokered verify exited %d on %s", runRes.Receipt.ExitCode, taskName)
			hazardBody := fmt.Sprintf("task=%s argv=%q workspace=%s exit_code=%d duration_ms=%d stdout_sha256=%s\ntail:\n%s",
				taskName, spec.Argv, spec.WorkspaceDir, runRes.Receipt.ExitCode, runRes.Receipt.DurationMs, runRes.Receipt.StdoutSHA256,
				truncateString(runRes.Receipt.StdoutTail, 1500))
			hazardEmitted = tryPostAdvisory(ctx, client, swarmID, "hazard", "verification", hazardTitle, hazardBody, "hazards", &mcpCalls)
		}
	}

	reportSummary := formatVerifyWorkSummary(taskName, spec.Argv, runRes, receiptVerified)
	reportContent := formatVerifyWorkReport(taskName, spec, runRes, receiptVerified, hazardEmitted)
	reportArgs := map[string]any{
		"swarm_id":         swarmID,
		"task_name":        taskName,
		"slot":             "output",
		"additional_slots": map[string]string{"execution_receipt": string(receiptBytes)},
		"outcome":          outcome,
		"summary":          reportSummary,
		"content":          reportContent,
		"park":             park,
	}
	if wm := strings.TrimSpace(in.WakeMode); wm != "" {
		reportArgs["wake_mode"] = wm
	}

	mcpCalls++
	if _, err := client.CallMCP(ctx, "nex_work_report", reportArgs); err != nil {
		return TurnResponse{
			Action:   "report_failed",
			Summary:  fmt.Sprintf("brokered verify ran (exit=%d) but nex_work_report failed: %v", runRes.Receipt.ExitCode, err),
			MCPCalls: mcpCalls,
		}, fmt.Errorf("%s: nex_work_report: %w", verifyWorkerAgentName, err)
	}

	res := VerifyWorkerResult{
		SwarmID:         swarmID,
		TaskName:        taskName,
		Outcome:         outcome,
		Argv:            slices.Clone(spec.Argv),
		WorkspaceDir:    spec.WorkspaceDir,
		ExitCode:        runRes.Receipt.ExitCode,
		DurationMs:      runRes.Receipt.DurationMs,
		CacheHit:        runRes.CacheHit,
		Coalesced:       runRes.Coalesced,
		ReceiptVerified: receiptVerified,
		HazardEmitted:   hazardEmitted,
		WorkReported:    true,
		Parked:          park,
		Receipt:         &runRes.Receipt,
	}
	return TurnResponse{
		Action:   outcome,
		Summary:  reportSummary,
		Data:     res,
		MCPCalls: mcpCalls,
	}, nil
}

func (e *VerifyWorkerEngine) reportSpecDefect(ctx context.Context, client SidecarClient, swarmID, taskName, reason string, park bool, wakeMode string, mcpCalls *int) (TurnResponse, error) {
	summary := truncateString(fmt.Sprintf("Specification defect on %s: %s", taskName, reason), 200)
	content := fmt.Sprintf("# Specification Defect Report\n- **Task:** `%s`\n- **Outcome:** `specification_defect_reported`\n- **Reason:** %s\n", taskName, reason)
	args := map[string]any{
		"swarm_id":  swarmID,
		"task_name": taskName,
		"slot":      "output",
		"outcome":   "specification_defect_reported",
		"summary":   summary,
		"content":   content,
		"park":      park,
	}
	if wm := strings.TrimSpace(wakeMode); wm != "" {
		args["wake_mode"] = wm
	}
	*mcpCalls++
	if _, err := client.CallMCP(ctx, "nex_work_report", args); err != nil {
		return TurnResponse{
			Action:   "report_failed",
			Summary:  fmt.Sprintf("specification defect detected but nex_work_report failed: %v", err),
			MCPCalls: *mcpCalls,
		}, fmt.Errorf("%s: nex_work_report(specification_defect_reported): %w", verifyWorkerAgentName, err)
	}
	return TurnResponse{
		Action:   "specification_defect_reported",
		Summary:  summary,
		MCPCalls: *mcpCalls,
		Data: VerifyWorkerResult{
			SwarmID:      swarmID,
			TaskName:     taskName,
			Outcome:      "specification_defect_reported",
			WorkReported: true,
			Parked:       park,
			DefectReason: reason,
		},
	}, nil
}

func resolveLeasedVerifyTask(resp verifySwarmResp, requestedTask, memberName string) (string, json.RawMessage, error) {
	if len(resp.Swarm.Tasks) == 0 {
		return "", nil, errors.New("swarm contains no tasks")
	}
	if tn := strings.TrimSpace(requestedTask); tn != "" {
		raw, ok := resp.Swarm.Tasks[tn]
		if !ok {
			return "", nil, fmt.Errorf("leased task %q not found in swarm", tn)
		}
		return tn, raw, nil
	}
	member := strings.TrimSpace(memberName)
	var matched []string
	for tn, raw := range resp.Swarm.Tasks {
		var meta struct {
			Assignee string `json:"assignee"`
			Status   string `json:"status"`
		}
		if json.Unmarshal(raw, &meta) != nil {
			continue
		}
		if member != "" && strings.EqualFold(strings.TrimSpace(meta.Assignee), member) &&
			(strings.EqualFold(meta.Status, "active") || strings.EqualFold(meta.Status, "claimed")) {
			matched = append(matched, tn)
		}
	}
	slices.Sort(matched)
	if len(matched) == 1 {
		return matched[0], resp.Swarm.Tasks[matched[0]], nil
	}
	if len(matched) > 1 {
		return "", nil, fmt.Errorf("task_name is required (multiple active leased tasks: %s)", strings.Join(matched, ", "))
	}
	return "", nil, errors.New("task_name is required")
}

type rawVerifyTaskDoc struct {
	Purpose            string          `json:"purpose"`
	AcceptanceCriteria string          `json:"acceptance_criteria"`
	Scope              string          `json:"scope"`
	Spec               json.RawMessage `json:"spec"`
	Argv               json.RawMessage `json:"argv"`
	CommandArgv        json.RawMessage `json:"command_argv"`
	Command            json.RawMessage `json:"command"`
	Env                json.RawMessage `json:"env"`
	Timeout            json.RawMessage `json:"timeout"`
	TimeoutSeconds     json.RawMessage `json:"timeout_seconds"`
	TimeoutSec         json.RawMessage `json:"timeout_sec"`
	TimeoutMS          json.RawMessage `json:"timeout_ms"`
	BypassCache        json.RawMessage `json:"bypass_cache"`
	ForceRefresh       json.RawMessage `json:"force_refresh"`
	WorkspaceDir       json.RawMessage `json:"workspace_dir"`
	BrokerPublicKey    string          `json:"broker_public_key"`
	PubKey             string          `json:"pubkey"`
	PublicKey          string          `json:"public_key"`
	WorkspaceKey       string          `json:"workspace_key"`
	BaseCommitSHA      string          `json:"base_commit_sha"`
	TreeSHA256         string          `json:"tree_sha256"`
	PkgClosureHash     string          `json:"pkg_closure_hash"`
}

func (d rawVerifyTaskDoc) hasArgvField() bool {
	return (len(bytes.TrimSpace(d.Argv)) > 0 && !bytes.Equal(bytes.TrimSpace(d.Argv), []byte("null"))) ||
		(len(bytes.TrimSpace(d.CommandArgv)) > 0 && !bytes.Equal(bytes.TrimSpace(d.CommandArgv), []byte("null"))) ||
		(len(bytes.TrimSpace(d.Command)) > 0 && !bytes.Equal(bytes.TrimSpace(d.Command), []byte("null")))
}

func (d rawVerifyTaskDoc) hasAnySpecField() bool {
	return d.hasArgvField() ||
		len(bytes.TrimSpace(d.Env)) > 0 ||
		len(bytes.TrimSpace(d.Timeout)) > 0 ||
		len(bytes.TrimSpace(d.TimeoutSeconds)) > 0 ||
		len(bytes.TrimSpace(d.TimeoutSec)) > 0 ||
		len(bytes.TrimSpace(d.TimeoutMS)) > 0 ||
		len(bytes.TrimSpace(d.BypassCache)) > 0 ||
		len(bytes.TrimSpace(d.ForceRefresh)) > 0 ||
		len(bytes.TrimSpace(d.WorkspaceDir)) > 0
}

func firstRawNonNull(vals ...json.RawMessage) json.RawMessage {
	for _, v := range vals {
		t := bytes.TrimSpace(v)
		if len(t) > 0 && !bytes.Equal(t, []byte("null")) {
			return t
		}
	}
	return nil
}

func mergeRawVerifySpec(base, override rawVerifyTaskDoc) rawVerifyTaskDoc {
	return rawVerifyTaskDoc{
		Argv:            firstRawNonNull(override.Argv, base.Argv),
		CommandArgv:     firstRawNonNull(override.CommandArgv, base.CommandArgv),
		Command:         firstRawNonNull(override.Command, base.Command),
		Env:             firstRawNonNull(override.Env, base.Env),
		Timeout:         firstRawNonNull(override.Timeout, base.Timeout),
		TimeoutSeconds:  firstRawNonNull(override.TimeoutSeconds, base.TimeoutSeconds),
		TimeoutSec:      firstRawNonNull(override.TimeoutSec, base.TimeoutSec),
		TimeoutMS:       firstRawNonNull(override.TimeoutMS, base.TimeoutMS),
		BypassCache:     firstRawNonNull(override.BypassCache, base.BypassCache),
		ForceRefresh:    firstRawNonNull(override.ForceRefresh, base.ForceRefresh),
		WorkspaceDir:    firstRawNonNull(override.WorkspaceDir, base.WorkspaceDir),
		BrokerPublicKey: firstNonEmpty(override.BrokerPublicKey, base.BrokerPublicKey),
		PubKey:          firstNonEmpty(override.PubKey, base.PubKey),
		PublicKey:       firstNonEmpty(override.PublicKey, base.PublicKey),
		WorkspaceKey:    firstNonEmpty(override.WorkspaceKey, base.WorkspaceKey),
		BaseCommitSHA:   firstNonEmpty(override.BaseCommitSHA, base.BaseCommitSHA),
		TreeSHA256:      firstNonEmpty(override.TreeSHA256, base.TreeSHA256),
		PkgClosureHash:  firstNonEmpty(override.PkgClosureHash, base.PkgClosureHash),
	}
}

func parseLeasedTaskVerifySpec(taskRaw json.RawMessage, defaultWorkspaceDir string) (VerifyTaskCommandSpec, error) {
	var doc rawVerifyTaskDoc
	if err := json.Unmarshal(taskRaw, &doc); err != nil {
		return VerifyTaskCommandSpec{}, fmt.Errorf("unparseable task JSON: %w", err)
	}

	specDoc := doc
	foundSpec := doc.hasArgvField()

	if len(bytes.TrimSpace(doc.Spec)) > 0 && !bytes.Equal(bytes.TrimSpace(doc.Spec), []byte("null")) {
		var sub rawVerifyTaskDoc
		if err := json.Unmarshal(doc.Spec, &sub); err != nil {
			return VerifyTaskCommandSpec{}, fmt.Errorf("unparseable task.spec JSON: %w", err)
		}
		specDoc = mergeRawVerifySpec(doc, sub)
		foundSpec = specDoc.hasAnySpecField()
	}

	if !specDoc.hasArgvField() {
		for _, field := range []struct {
			name string
			text string
		}{
			{"purpose", doc.Purpose},
			{"acceptance_criteria", doc.AcceptanceCriteria},
			{"scope", doc.Scope},
		} {
			candidate, hasJSON, err := extractJSONSpecFromText(field.text)
			if err != nil {
				return VerifyTaskCommandSpec{}, fmt.Errorf("unparseable JSON spec in task.%s: %w", field.name, err)
			}
			if hasJSON {
				var sub rawVerifyTaskDoc
				if err := json.Unmarshal(candidate, &sub); err != nil {
					return VerifyTaskCommandSpec{}, fmt.Errorf("unparseable JSON spec in task.%s: %w", field.name, err)
				}
				if sub.hasAnySpecField() {
					specDoc = mergeRawVerifySpec(specDoc, sub)
					foundSpec = true
					if specDoc.hasArgvField() {
						break
					}
				}
			}
		}
	}

	if !foundSpec && !specDoc.hasAnySpecField() {
		return VerifyTaskCommandSpec{}, errors.New("missing verification command spec (argv is required)")
	}

	argv, err := parseStrictArgv(specDoc.Argv, specDoc.CommandArgv, specDoc.Command)
	if err != nil {
		return VerifyTaskCommandSpec{}, err
	}
	envMap, err := parseStrictEnv(specDoc.Env)
	if err != nil {
		return VerifyTaskCommandSpec{}, err
	}
	timeoutSec, timeoutMS, err := parseStrictTimeout(specDoc.TimeoutSeconds, specDoc.TimeoutSec, specDoc.TimeoutMS, specDoc.Timeout)
	if err != nil {
		return VerifyTaskCommandSpec{}, err
	}
	bypassCache, err := parseStrictBool(specDoc.BypassCache, specDoc.ForceRefresh)
	if err != nil {
		return VerifyTaskCommandSpec{}, err
	}
	rawWS, err := parseStrictOptionalString(specDoc.WorkspaceDir, "workspace_dir")
	if err != nil {
		return VerifyTaskCommandSpec{}, err
	}
	wsDir, err := normalizeVerifyWorkspaceDir(firstNonEmpty(rawWS, defaultWorkspaceDir))
	if err != nil {
		return VerifyTaskCommandSpec{}, err
	}

	return VerifyTaskCommandSpec{
		Argv:            argv,
		Env:             envMap,
		TimeoutSeconds:  timeoutSec,
		TimeoutMS:       timeoutMS,
		BypassCache:     bypassCache,
		WorkspaceDir:    wsDir,
		BrokerPublicKey: firstNonEmpty(specDoc.BrokerPublicKey, specDoc.PubKey, specDoc.PublicKey, doc.BrokerPublicKey, doc.PubKey, doc.PublicKey),
		WorkspaceKey:    firstNonEmpty(specDoc.WorkspaceKey, doc.WorkspaceKey),
		BaseCommitSHA:   firstNonEmpty(specDoc.BaseCommitSHA, doc.BaseCommitSHA),
		TreeSHA256:      firstNonEmpty(specDoc.TreeSHA256, doc.TreeSHA256),
		PkgClosureHash:  firstNonEmpty(specDoc.PkgClosureHash, doc.PkgClosureHash),
	}, nil
}

func extractJSONSpecFromText(raw string) ([]byte, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, false, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		if !json.Valid([]byte(trimmed)) {
			return nil, true, errors.New("malformed JSON object")
		}
		return []byte(trimmed), true, nil
	}
	if idx := strings.Index(trimmed, "```json"); idx >= 0 {
		rest := trimmed[idx+len("```json"):]
		end := strings.Index(rest, "```")
		if end < 0 {
			return nil, true, errors.New("unclosed ```json block")
		}
		block := strings.TrimSpace(rest[:end])
		if !json.Valid([]byte(block)) {
			return nil, true, errors.New("malformed JSON inside ```json block")
		}
		return []byte(block), true, nil
	}
	if start := strings.IndexByte(trimmed, '{'); start >= 0 {
		sub := trimmed[start:]
		lo := strings.ToLower(sub)
		if strings.Contains(lo, `"argv"`) || strings.Contains(lo, `"command_argv"`) ||
			strings.Contains(lo, `"workspace_dir"`) || strings.Contains(lo, `"timeout"`) ||
			strings.Contains(lo, `"bypass_cache"`) {
			dec := json.NewDecoder(strings.NewReader(sub))
			var obj json.RawMessage
			if err := dec.Decode(&obj); err != nil {
				return nil, true, err
			}
			return obj, true, nil
		}
	}
	return nil, false, nil
}

func parseStrictArgv(argvRaw, cmdArgvRaw, cmdRaw json.RawMessage) ([]string, error) {
	var raw json.RawMessage
	switch {
	case len(bytes.TrimSpace(argvRaw)) > 0 && !bytes.Equal(bytes.TrimSpace(argvRaw), []byte("null")):
		raw = argvRaw
	case len(bytes.TrimSpace(cmdArgvRaw)) > 0 && !bytes.Equal(bytes.TrimSpace(cmdArgvRaw), []byte("null")):
		raw = cmdArgvRaw
	case len(bytes.TrimSpace(cmdRaw)) > 0 && !bytes.Equal(bytes.TrimSpace(cmdRaw), []byte("null")):
		raw = cmdRaw
	default:
		return nil, errors.New("missing command argv")
	}

	var argv []string
	if err := json.Unmarshal(raw, &argv); err != nil {
		return nil, fmt.Errorf("invalid command argv (must be string array): %w", err)
	}
	if len(argv) == 0 {
		return nil, errors.New("command argv cannot be empty")
	}
	if strings.TrimSpace(argv[0]) == "" {
		return nil, errors.New("command argv[0] cannot be empty")
	}
	for i, tok := range argv {
		if strings.IndexByte(tok, 0) >= 0 || !utf8.ValidString(tok) {
			return nil, fmt.Errorf("invalid NUL or non-UTF-8 byte in argv[%d]", i)
		}
	}
	return argv, nil
}

func parseStrictEnv(raw json.RawMessage) (map[string]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var envMap map[string]string
	if err := json.Unmarshal(trimmed, &envMap); err != nil {
		return nil, fmt.Errorf("invalid env (must be map[string]string): %w", err)
	}
	for k, v := range envMap {
		if strings.TrimSpace(k) == "" || strings.Contains(k, "=") || strings.IndexByte(k, 0) >= 0 || strings.IndexByte(v, 0) >= 0 {
			return nil, fmt.Errorf("invalid env entry %q", k)
		}
	}
	return envMap, nil
}

func parseStrictTimeout(secRaw, secAliasRaw, msRaw, genericRaw json.RawMessage) (int, int64, error) {
	if dur, ok, err := parseNumericTimeout(msRaw, "timeout_ms"); err != nil {
		return 0, 0, err
	} else if ok {
		return 0, dur, nil
	}
	for _, item := range []struct {
		name string
		raw  json.RawMessage
	}{
		{"timeout_seconds", secRaw},
		{"timeout_sec", secAliasRaw},
	} {
		if val, ok, err := parseNumericTimeout(item.raw, item.name); err != nil {
			return 0, 0, err
		} else if ok {
			return int(val), 0, nil
		}
	}
	trimmed := bytes.TrimSpace(genericRaw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, 0, nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, 0, fmt.Errorf("invalid timeout string: %w", err)
		}
		s = strings.TrimSpace(s)
		if s == "" {
			return 0, 0, nil
		}
		if secs, err := strconv.Atoi(s); err == nil {
			if secs <= 0 {
				return 0, 0, fmt.Errorf("timeout must be positive (got %d)", secs)
			}
			return secs, 0, nil
		}
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return 0, 0, fmt.Errorf("invalid timeout duration %q", s)
		}
		if d%time.Second == 0 {
			return int(d / time.Second), 0, nil
		}
		return 0, max(int64(1), d.Milliseconds()), nil
	}
	val, ok, err := parseNumericTimeout(trimmed, "timeout")
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		return 0, 0, nil
	}
	if val >= int64(time.Millisecond) {
		d := time.Duration(val)
		if d%time.Second == 0 {
			return int(d / time.Second), 0, nil
		}
		return 0, max(int64(1), d.Milliseconds()), nil
	}
	return int(val), 0, nil
}

func parseNumericTimeout(raw json.RawMessage, field string) (int64, bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false, nil
	}
	var val int64
	if err := json.Unmarshal(trimmed, &val); err != nil {
		return 0, false, fmt.Errorf("invalid %s (must be positive integer): %w", field, err)
	}
	if val <= 0 {
		return 0, false, fmt.Errorf("%s must be positive (got %d)", field, val)
	}
	return val, true, nil
}

func parseStrictBool(primary, alias json.RawMessage) (bool, error) {
	for _, raw := range []json.RawMessage{primary, alias} {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			continue
		}
		var b bool
		if err := json.Unmarshal(trimmed, &b); err != nil {
			return false, fmt.Errorf("invalid boolean field: %w", err)
		}
		return b, nil
	}
	return false, nil
}

func parseStrictOptionalString(raw json.RawMessage, field string) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", nil
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err != nil {
		return "", fmt.Errorf("invalid %s (must be string): %w", field, err)
	}
	return strings.TrimSpace(s), nil
}

func normalizeVerifyWorkspaceDir(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("workspace_dir is required")
	}
	if strings.IndexByte(trimmed, 0) >= 0 {
		return "", errors.New("workspace_dir contains NUL byte")
	}
	if strings.HasPrefix(strings.ToLower(trimmed), "file://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			return "", fmt.Errorf("invalid workspace_dir URI %q: %w", raw, err)
		}
		if host := strings.TrimSpace(u.Host); host != "" && !strings.EqualFold(host, "localhost") {
			return "", fmt.Errorf("non-local workspace_dir URI host %q rejected", host)
		}
		trimmed = u.Path
	}
	if trimmed == "" {
		return "", errors.New("workspace_dir is empty")
	}
	parts := strings.FieldsFunc(trimmed, func(r rune) bool { return r == '/' || r == '\\' })
	if trimmed == ".." || slices.Contains(parts, "..") {
		return "", fmt.Errorf("workspace_dir path traversal %q rejected", raw)
	}
	return filepath.Clean(trimmed), nil
}

func decodeEd25519PublicKey(raw string) (ed25519.PublicKey, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, errors.New("empty public key")
	}
	if b, err := hex.DecodeString(s); err == nil && len(b) == ed25519.PublicKeySize {
		return ed25519.PublicKey(b), nil
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil && len(b) == ed25519.PublicKeySize {
			return ed25519.PublicKey(b), nil
		}
	}
	return nil, errors.New("expected 32-byte Ed25519 public key (hex or base64)")
}

func isVerifyHTTP400Error(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "returned HTTP 400:")
}

func formatVerifyWorkSummary(taskName string, argv []string, runRes buildbroker.RunResult, receiptVerified bool) string {
	status := "passed"
	if runRes.Receipt.ExitCode != 0 {
		status = fmt.Sprintf("failed (exit=%d)", runRes.Receipt.ExitCode)
	}
	return truncateString(fmt.Sprintf("Brokered verify %s on %s (`%s`, %dms, cache_hit=%v, receipt_verified=%v)",
		status, taskName, strings.Join(argv, " "), runRes.Receipt.DurationMs, runRes.CacheHit, receiptVerified), 220)
}

func formatVerifyWorkReport(taskName string, spec VerifyTaskCommandSpec, runRes buildbroker.RunResult, receiptVerified, hazardEmitted bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Brokered Verification Report (`%s`)\n", taskName)
	fmt.Fprintf(&b, "- **Argv:** `%s`\n", strings.Join(spec.Argv, " "))
	fmt.Fprintf(&b, "- **WorkspaceDir:** `%s`\n", spec.WorkspaceDir)
	fmt.Fprintf(&b, "- **ExitCode:** `%d`\n", runRes.Receipt.ExitCode)
	fmt.Fprintf(&b, "- **DurationMs:** `%d`\n", runRes.Receipt.DurationMs)
	fmt.Fprintf(&b, "- **CacheHit / Coalesced:** `%v` / `%v`\n", runRes.CacheHit, runRes.Coalesced)
	fmt.Fprintf(&b, "- **TreeSHA256:** `%s`\n", runRes.Receipt.TreeSHA256)
	fmt.Fprintf(&b, "- **StdoutSHA256:** `%s`\n", runRes.Receipt.StdoutSHA256)
	fmt.Fprintf(&b, "- **ReceiptVerified:** `%v`\n", receiptVerified)
	fmt.Fprintf(&b, "- **HazardEmitted:** `%v`\n", hazardEmitted)
	if tail := strings.TrimSpace(runRes.Receipt.StdoutTail); tail != "" {
		b.WriteString("\n## Output Tail\n```text\n")
		b.WriteString(truncateString(tail, verifyWorkerMaxTailReport))
		b.WriteString("\n```\n")
	}
	return b.String()
}

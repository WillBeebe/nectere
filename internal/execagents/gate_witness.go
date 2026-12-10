package execagents

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	defaultCheckTimeout   = 60 * time.Second
	maxCheckOutputBytes   = 8192
	maxAssessmentOutBytes = 4000
)

// GateCheckSpec describes one deterministic pass/fail verification check.
type GateCheckSpec struct {
	Name            string   `json:"name"`
	Kind            string   `json:"kind"` // command | file_exists | artifact_check | json_valid
	Required        *bool    `json:"required,omitempty"`
	Argv            []string `json:"argv,omitempty"`
	WorkDir         string   `json:"work_dir,omitempty"`
	TimeoutSeconds  int      `json:"timeout_seconds,omitempty"`
	ExpectedExit    int      `json:"expected_exit,omitempty"`
	Path            string   `json:"path,omitempty"`
	Slot            string   `json:"slot,omitempty"`
	MinBytes        int      `json:"min_bytes,omitempty"`
	MaxBytes        int      `json:"max_bytes,omitempty"`
	MaxLines        int      `json:"max_lines,omitempty"`
	ExpectedSHA256  string   `json:"expected_sha256,omitempty"`
	MustContain     []string `json:"must_contain,omitempty"`
	MustNotContain  []string `json:"must_not_contain,omitempty"`
	RequiredKeys    []string `json:"required_keys,omitempty"`
	InlineContent   string   `json:"inline_content,omitempty"`
}

func (c GateCheckSpec) isRequired() bool {
	if c.Required == nil {
		return true
	}
	return *c.Required
}

// GateWitnessPayload configures a single deterministic witness verification turn.
type GateWitnessPayload struct {
	SwarmID       string          `json:"swarm_id,omitempty"`
	TaskName      string          `json:"task_name,omitempty"`
	WorkDir       string          `json:"work_dir,omitempty"`
	Checks        []GateCheckSpec `json:"checks"`
	SubmitReview  *bool           `json:"submit_review,omitempty"`
	Park          *bool           `json:"park,omitempty"`
	ChallengeNote string          `json:"challenge_note,omitempty"`
}

// GateCheckResult captures the deterministic pass/fail evidence for one check.
type GateCheckResult struct {
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Required   bool   `json:"required"`
	Passed     bool   `json:"passed"`
	ExitCode   int    `json:"exit_code,omitempty"`
	DurationMs int64  `json:"duration_ms"`
	Detail     string `json:"detail,omitempty"`
	Output     string `json:"output,omitempty"`
}

// GateWitnessResult is the structured output of one gate-witness turn.
type GateWitnessResult struct {
	SwarmID         string            `json:"swarm_id,omitempty"`
	TaskName        string            `json:"task_name,omitempty"`
	Passed          bool              `json:"passed"`
	Dissent         bool              `json:"dissent"`
	ChecksTotal     int               `json:"checks_total"`
	ChecksPassed    int               `json:"checks_passed"`
	ChecksFailed    int               `json:"checks_failed"`
	ReviewSubmitted bool              `json:"review_submitted"`
	Assessment      string            `json:"assessment"`
	Results         []GateCheckResult `json:"results"`
}

// GateWitnessEngine implements Core-20 Agent "zero-token-gate-witness":
// a deterministic pass/fail check runner that submits Ed25519-backed
// nex_witness_review verdicts via the sidecar without consuming LLM tokens.
type GateWitnessEngine struct {
	// DefaultCommandRunner can be overridden in tests to avoid spawning real subprocesses.
	CommandRunner func(ctx context.Context, argv []string, workDir string, timeout time.Duration) (exitCode int, output string, err error)
}

// NewGateWitnessEngine constructs a deterministic gate-witness engine.
func NewGateWitnessEngine() *GateWitnessEngine {
	return &GateWitnessEngine{
		CommandRunner: runSanitizedCommand,
	}
}

func (e *GateWitnessEngine) Name() string { return "zero-token-gate-witness" }

func (e *GateWitnessEngine) Capabilities() []string {
	return []string{"command_check", "file_exists", "artifact_check", "json_valid", "nex_witness_review"}
}

func (e *GateWitnessEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	var payload GateWitnessPayload
	if err := decodePayloadOrPrompt(req, &payload); err != nil {
		return TurnResponse{Action: "error", Summary: "invalid gate-witness payload"}, fmt.Errorf("gate-witness: parse payload: %w", err)
	}
	swarmID := firstNonEmpty(payload.SwarmID, req.SwarmID, auth.SwarmID)
	taskName := firstNonEmpty(payload.TaskName, req.TaskName)
	baseDir := firstNonEmpty(payload.WorkDir, req.WorkspaceRoot, auth.WorkspaceRoot)

	// Fail closed if no checks were specified so a gate witness can never rubber-stamp approval.
	if len(payload.Checks) == 0 {
		return TurnResponse{Action: "fail_closed", Summary: "no deterministic checks specified"}, errors.New("gate-witness: at least one check is required (fail closed)")
	}

	results := make([]GateCheckResult, 0, len(payload.Checks))
	passedAllRequired := true
	passedCount := 0
	failedCount := 0
	mcpCalls := 0

	for idx, chk := range payload.Checks {
		name := strings.TrimSpace(chk.Name)
		if name == "" {
			name = fmt.Sprintf("check_%d", idx+1)
		}
		res, calls := e.runOneCheck(ctx, client, swarmID, taskName, baseDir, name, chk)
		mcpCalls += calls
		results = append(results, res)
		if res.Passed {
			passedCount++
		} else {
			failedCount++
			if res.Required {
				passedAllRequired = false
			}
		}
	}

	dissent := !passedAllRequired
	assessment := formatGateAssessment(taskName, passedCount, len(results), results, payload.ChallengeNote)

	submitReview := client != nil && taskName != ""
	if payload.SubmitReview != nil {
		submitReview = *payload.SubmitReview
	}
	reviewSubmitted := false
	if submitReview {
		if client == nil {
			return TurnResponse{Action: "error", Summary: "sidecar client unavailable for nex_witness_review"}, errors.New("gate-witness: sidecar client required to submit nex_witness_review")
		}
		if taskName == "" {
			return TurnResponse{Action: "error", Summary: "task_name required for nex_witness_review"}, errors.New("gate-witness: task_name required to submit nex_witness_review")
		}
		reviewArgs := map[string]any{
			"task_name":  taskName,
			"dissent":    dissent,
			"assessment": assessment,
		}
		if swarmID != "" {
			reviewArgs["swarm_id"] = swarmID
		}
		park := req.Park
		if payload.Park != nil {
			park = *payload.Park
		}
		if park {
			reviewArgs["park"] = true
		}
		if _, err := client.CallMCP(ctx, "nex_witness_review", reviewArgs); err != nil {
			out := GateWitnessResult{
				SwarmID:         swarmID,
				TaskName:        taskName,
				Passed:          passedAllRequired,
				Dissent:         dissent,
				ChecksTotal:     len(results),
				ChecksPassed:    passedCount,
				ChecksFailed:    failedCount,
				ReviewSubmitted: false,
				Assessment:      assessment,
				Results:         results,
			}
			return TurnResponse{Action: "review_failed", Summary: "deterministic checks ran but nex_witness_review failed", Data: out, MCPCalls: mcpCalls + 1}, err
		}
		mcpCalls++
		reviewSubmitted = true
	}

	action := "approve"
	if dissent {
		action = "dissent"
	}
	summary := fmt.Sprintf("gate-witness %s on %s (%d/%d checks passed, review_submitted=%v)",
		action, firstNonEmpty(taskName, "<local>"), passedCount, len(results), reviewSubmitted)

	return TurnResponse{
		Action:  action,
		Summary: summary,
		Data: GateWitnessResult{
			SwarmID:         swarmID,
			TaskName:        taskName,
			Passed:          passedAllRequired,
			Dissent:         dissent,
			ChecksTotal:     len(results),
			ChecksPassed:    passedCount,
			ChecksFailed:    failedCount,
			ReviewSubmitted: reviewSubmitted,
			Assessment:      assessment,
			Results:         results,
		},
		MCPCalls: mcpCalls,
	}, nil
}

func (e *GateWitnessEngine) runOneCheck(ctx context.Context, client SidecarClient, swarmID, taskName, baseDir, name string, chk GateCheckSpec) (GateCheckResult, int) {
	start := time.Now()
	kind := strings.ToLower(strings.TrimSpace(chk.Kind))
	res := GateCheckResult{
		Name:     name,
		Kind:     kind,
		Required: chk.isRequired(),
	}
	mcpCalls := 0

	switch kind {
	case "command":
		if len(chk.Argv) == 0 || strings.TrimSpace(chk.Argv[0]) == "" {
			res.Detail = "command check requires non-empty argv"
			res.DurationMs = time.Since(start).Milliseconds()
			return res, 0
		}
		workDir, err := resolveSafePath(baseDir, chk.WorkDir)
		if err != nil {
			res.Detail = err.Error()
			res.DurationMs = time.Since(start).Milliseconds()
			return res, 0
		}
		timeout := defaultCheckTimeout
		if chk.TimeoutSeconds > 0 {
			timeout = time.Duration(chk.TimeoutSeconds) * time.Second
		}
		runner := e.CommandRunner
		if runner == nil {
			runner = runSanitizedCommand
		}
		exitCode, out, err := runner(ctx, chk.Argv, workDir, timeout)
		res.ExitCode = exitCode
		res.Output = truncateString(out, 1024)
		var exitErr *exec.ExitError
		if err != nil && !errors.As(err, &exitErr) {
			res.Detail = err.Error()
		} else if exitCode != chk.ExpectedExit {
			res.Detail = fmt.Sprintf("exit_code=%d want=%d", exitCode, chk.ExpectedExit)
		} else if assertErr := evaluateContentAssertions(out, chk); assertErr != nil {
			res.Detail = assertErr.Error()
		} else {
			res.Passed = true
			res.Detail = fmt.Sprintf("exit_code=%d ok", exitCode)
		}

	case "file_exists":
		target, err := resolveSafePath(baseDir, chk.Path)
		if err != nil || target == "" {
			if err != nil {
				res.Detail = err.Error()
			} else {
				res.Detail = "file_exists check requires path"
			}
			res.DurationMs = time.Since(start).Milliseconds()
			return res, 0
		}
		info, err := os.Stat(target)
		if err != nil {
			res.Detail = fmt.Sprintf("stat %q: %v", chk.Path, err)
			res.DurationMs = time.Since(start).Milliseconds()
			return res, 0
		}
		if info.IsDir() {
			res.Detail = fmt.Sprintf("path %q is a directory, want file", chk.Path)
			res.DurationMs = time.Since(start).Milliseconds()
			return res, 0
		}
		raw, err := os.ReadFile(target)
		if err != nil {
			res.Detail = fmt.Sprintf("read %q: %v", chk.Path, err)
			res.DurationMs = time.Since(start).Milliseconds()
			return res, 0
		}
		if assertErr := evaluateContentAssertions(string(raw), chk); assertErr != nil {
			res.Detail = assertErr.Error()
		} else {
			res.Passed = true
			res.Detail = fmt.Sprintf("file %q verified (%d bytes)", chk.Path, len(raw))
		}

	case "artifact_check", "json_valid":
		var content string
		if chk.InlineContent != "" {
			content = chk.InlineContent
		} else if chk.Path != "" {
			target, err := resolveSafePath(baseDir, chk.Path)
			if err != nil {
				res.Detail = err.Error()
				res.DurationMs = time.Since(start).Milliseconds()
				return res, 0
			}
			raw, err := os.ReadFile(target)
			if err != nil {
				res.Detail = fmt.Sprintf("read %q: %v", chk.Path, err)
				res.DurationMs = time.Since(start).Milliseconds()
				return res, 0
			}
			content = string(raw)
		} else {
			if client == nil || taskName == "" {
				res.Detail = "artifact_check requires inline_content, path, or sidecar client + task_name"
				res.DurationMs = time.Since(start).Milliseconds()
				return res, 0
			}
			args := map[string]any{"task_name": taskName}
			if swarmID != "" {
				args["swarm_id"] = swarmID
			}
			if strings.TrimSpace(chk.Slot) != "" {
				args["slot"] = strings.TrimSpace(chk.Slot)
			}
			callRes, err := client.CallMCP(ctx, "nex_artifact_read", args)
			mcpCalls++
			if err != nil {
				res.Detail = fmt.Sprintf("nex_artifact_read: %v", err)
				res.DurationMs = time.Since(start).Milliseconds()
				return res, mcpCalls
			}
			content = extractArtifactText(callRes)
		}

		if kind == "json_valid" {
			var parsed map[string]any
			if err := json.Unmarshal([]byte(content), &parsed); err != nil {
				res.Detail = fmt.Sprintf("invalid JSON object: %v", err)
				res.DurationMs = time.Since(start).Milliseconds()
				return res, mcpCalls
			}
			for _, rk := range chk.RequiredKeys {
				if _, ok := parsed[rk]; !ok {
					res.Detail = fmt.Sprintf("missing required JSON key %q", rk)
					res.DurationMs = time.Since(start).Milliseconds()
					return res, mcpCalls
				}
			}
		}

		if assertErr := evaluateContentAssertions(content, chk); assertErr != nil {
			res.Detail = assertErr.Error()
		} else {
			res.Passed = true
			res.Detail = fmt.Sprintf("%s verified (%d bytes)", kind, len(content))
		}

	default:
		res.Detail = fmt.Sprintf("unsupported check kind %q", chk.Kind)
	}

	res.DurationMs = time.Since(start).Milliseconds()
	return res, mcpCalls
}

func evaluateContentAssertions(content string, chk GateCheckSpec) error {
	if chk.MinBytes > 0 && len(content) < chk.MinBytes {
		return fmt.Errorf("size %d < min_bytes %d", len(content), chk.MinBytes)
	}
	if chk.MaxBytes > 0 && len(content) > chk.MaxBytes {
		return fmt.Errorf("size %d > max_bytes %d", len(content), chk.MaxBytes)
	}
	if chk.MaxLines > 0 {
		lines := countLines(content)
		if lines > chk.MaxLines {
			return fmt.Errorf("lines %d > max_lines %d", lines, chk.MaxLines)
		}
	}
	if wantHash := strings.ToLower(strings.TrimSpace(chk.ExpectedSHA256)); wantHash != "" {
		sum := sha256.Sum256([]byte(content))
		got := hex.EncodeToString(sum[:])
		if got != wantHash {
			return fmt.Errorf("sha256 mismatch: got %s want %s", got, wantHash)
		}
	}
	for _, needle := range chk.MustContain {
		if needle != "" && !strings.Contains(content, needle) {
			return fmt.Errorf("output missing required substring %q", needle)
		}
	}
	for _, banned := range chk.MustNotContain {
		if banned != "" && strings.Contains(content, banned) {
			return fmt.Errorf("output contains forbidden substring %q", banned)
		}
	}
	return nil
}

func runSanitizedCommand(ctx context.Context, argv []string, workDir string, timeout time.Duration) (int, string, error) {
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(runCtx, argv[0], argv[1:]...)
	if workDir != "" {
		cmd.Dir = workDir
	}
	cmd.Env = activeconv.SanitizedSubprocessEnv(os.Environ(), nil)
	var buf limitedBuffer
	buf.limit = maxCheckOutputBytes
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	err := cmd.Run()
	if err == nil {
		return 0, buf.String(), nil
	}
	if runCtx.Err() != nil {
		return -1, buf.String(), runCtx.Err()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), buf.String(), err
	}
	return -1, buf.String(), err
}

func resolveSafePath(baseDir, relOrAbs string) (string, error) {
	base := strings.TrimSpace(baseDir)
	p := strings.TrimSpace(relOrAbs)
	if p == "" {
		return base, nil
	}
	if base == "" {
		return filepath.Clean(p), nil
	}
	absBase, err := filepath.Abs(base)
	if err != nil {
		return "", fmt.Errorf("invalid base dir: %w", err)
	}
	var target string
	if filepath.IsAbs(p) {
		target = filepath.Clean(p)
	} else {
		target = filepath.Clean(filepath.Join(absBase, p))
	}
	rel, err := filepath.Rel(absBase, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes workspace root %q", relOrAbs, absBase)
	}

	// Enforce symlink containment so symlinks inside workspace_root cannot escape it.
	evalBase := absBase
	if resolvedBase, rerr := filepath.EvalSymlinks(absBase); rerr == nil {
		evalBase = resolvedBase
	}
	evalTarget, ok := evalPathOrExistingParent(target)
	if ok {
		evalRel, rerr := filepath.Rel(evalBase, evalTarget)
		if rerr != nil || evalRel == ".." || strings.HasPrefix(evalRel, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("path %q escapes workspace root %q via symlink", relOrAbs, absBase)
		}
	}
	return target, nil
}

func evalPathOrExistingParent(target string) (string, bool) {
	if resolved, err := filepath.EvalSymlinks(target); err == nil {
		return resolved, true
	}
	cur := target
	var tail []string
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", false
		}
		tail = append(tail, filepath.Base(cur))
		if resolvedParent, err := filepath.EvalSymlinks(parent); err == nil {
			parts := make([]string, 0, len(tail)+1)
			parts = append(parts, resolvedParent)
			for i := len(tail) - 1; i >= 0; i-- {
				parts = append(parts, tail[i])
			}
			return filepath.Join(parts...), true
		}
		cur = parent
	}
}

func extractArtifactText(res *MCPCallResult) string {
	if res == nil {
		return ""
	}
	if m, ok := res.StructuredContent.(map[string]any); ok {
		if c, ok := m["content"].(string); ok {
			return c
		}
		if items, ok := m["items"].([]any); ok && len(items) > 0 {
			if first, ok := items[0].(map[string]any); ok {
				if c, ok := first["content"].(string); ok {
					return c
				}
			}
		}
	}
	return res.FirstText()
}

func formatGateAssessment(taskName string, passed, total int, results []GateCheckResult, note string) string {
	var b strings.Builder
	verdict := "APPROVE"
	if passed < total {
		for _, r := range results {
			if r.Required && !r.Passed {
				verdict = "DISSENT"
				break
			}
		}
	}
	fmt.Fprintf(&b, "%s (zero-token-gate-witness): %d/%d checks passed for %s.", verdict, passed, total, firstNonEmpty(taskName, "target"))
	if strings.TrimSpace(note) != "" {
		fmt.Fprintf(&b, " %s", strings.TrimSpace(note))
	}
	for _, r := range results {
		status := "PASS"
		if !r.Passed {
			status = "FAIL"
		}
		fmt.Fprintf(&b, "\n- [%s] %s (%s, %dms): %s", status, r.Name, r.Kind, r.DurationMs, r.Detail)
	}
	return truncateString(b.String(), maxAssessmentOutBytes)
}

type limitedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.limit <= 0 {
		return l.buf.Write(p)
	}
	remain := l.limit - l.buf.Len()
	if remain > 0 {
		if len(p) <= remain {
			_, _ = l.buf.Write(p)
		} else {
			_, _ = l.buf.Write(p[:remain])
			l.truncated = true
		}
	} else {
		l.truncated = true
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string {
	if l.truncated {
		return l.buf.String() + "\n...[truncated]"
	}
	return l.buf.String()
}

func countLines(s string) int {
	if s == "" {
		return 0
	}
	n := strings.Count(s, "\n")
	if !strings.HasSuffix(s, "\n") {
		n++
	}
	return n
}

func truncateString(s string, max int) string {
	if max <= 0 || len(s) <= max {
		return s
	}
	if max <= 3 {
		return s[:max]
	}
	return s[:max-3] + "..."
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

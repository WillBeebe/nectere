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
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
)

const (
	defaultCheckTimeout = 60 * time.Second
	maxCheckOutputBytes = 8192
)

// GateCheckSpec describes one deterministic pass/fail verification check.
type GateCheckSpec struct {
	Name           string   `json:"name"`
	Kind           string   `json:"kind"`
	Required       *bool    `json:"required,omitempty"`
	Argv           []string `json:"argv,omitempty"`
	WorkDir        string   `json:"work_dir,omitempty"`
	TimeoutSeconds int      `json:"timeout_seconds,omitempty"`
	ExpectedExit   int      `json:"expected_exit,omitempty"`
	Path           string   `json:"path,omitempty"`
	Slot           string   `json:"slot,omitempty"`
	MinBytes       int      `json:"min_bytes,omitempty"`
	MaxBytes       int      `json:"max_bytes,omitempty"`
	MaxLines       int      `json:"max_lines,omitempty"`
	ExpectedSHA256 string   `json:"expected_sha256,omitempty"`
	MustContain    []string `json:"must_contain,omitempty"`
	MustNotContain []string `json:"must_not_contain,omitempty"`
	RequiredKeys   []string `json:"required_keys,omitempty"`
	InlineContent  string   `json:"inline_content,omitempty"`
}

// GateWitnessPayload configures a single deterministic witness verification turn.
type GateWitnessPayload struct {
	ExpectedReportHash string          `json:"expected_report_hash,omitempty"`
	SwarmID            string          `json:"swarm_id,omitempty"`
	TaskName           string          `json:"task_name,omitempty"`
	WorkDir            string          `json:"work_dir,omitempty"`
	Checks             []GateCheckSpec `json:"checks"`
	SubmitReview       *bool           `json:"submit_review,omitempty"`
	Park               *bool           `json:"park,omitempty"`
	ChallengeNote      string          `json:"challenge_note,omitempty"`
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

// GateWitnessEngine implements Core-20 Agent "zero-token-gate-witness".
type GateWitnessEngine struct {
	CommandRunner func(ctx context.Context, argv []string, workDir string, timeout time.Duration) (int, string, error)
}

// NewGateWitnessEngine constructs a deterministic gate-witness engine.
func NewGateWitnessEngine() *GateWitnessEngine {
	return &GateWitnessEngine{CommandRunner: runSanitizedCommand}
}

func (e *GateWitnessEngine) Name() string { return "zero-token-gate-witness" }
func (e *GateWitnessEngine) Capabilities() []string {
	return []string{"command_check", "file_exists", "artifact_check", "json_valid", "nex_witness_review"}
}

func (e *GateWitnessEngine) HandleTurn(ctx context.Context, client SidecarClient, auth activeconv.ExecAuthEnvelope, req TurnRequest) (TurnResponse, error) {
	payload, _, errResp, err := parseTurnAndNow[GateWitnessPayload](req, "gate-witness", nil, nil)
	if err != nil {
		return errResp, err
	}
	swarmID, taskName, baseDir := firstNonEmpty(payload.SwarmID, req.SwarmID, auth.SwarmID), firstNonEmpty(payload.TaskName, req.TaskName), firstNonEmpty(payload.WorkDir, req.WorkspaceRoot, auth.WorkspaceRoot)
	if len(payload.Checks) == 0 {
		return failClosed("gate-witness", "at least one check is required")
	}

	results := make([]GateCheckResult, 0, len(payload.Checks))
	passedAllRequired, passedCount, failedCount, mcpCalls := true, 0, 0, 0
	for idx, chk := range payload.Checks {
		res, calls := e.runOneCheck(ctx, client, swarmID, taskName, baseDir, firstNonEmpty(chk.Name, fmt.Sprintf("check_%d", idx+1)), chk)
		mcpCalls += calls
		results = append(results, res)
		if res.Passed {
			passedCount++
		} else {
			failedCount++
			passedAllRequired = passedAllRequired && !res.Required
		}
	}

	dissent, assessment := !passedAllRequired, formatGateAssessment(taskName, passedCount, len(results), results, payload.ChallengeNote)
	out := GateWitnessResult{
		SwarmID: swarmID, TaskName: taskName, Passed: passedAllRequired, Dissent: dissent,
		ChecksTotal: len(results), ChecksPassed: passedCount, ChecksFailed: failedCount, Assessment: assessment, Results: results,
	}
	if derefOr(payload.SubmitReview, client != nil && taskName != "") {
		if client == nil || taskName == "" {
			return TurnResponse{Action: "error", Summary: "sidecar client and task_name required for nex_witness_review"}, errors.New("gate-witness: sidecar client and task_name required to submit nex_witness_review")
		}
		if err := postWitnessReview(ctx, client, swarmID, taskName, dissent, assessment, derefOr(payload.Park, req.Park), payload.ExpectedReportHash); err != nil {
			return TurnResponse{Action: "review_failed", Summary: "deterministic checks ran but nex_witness_review failed", Data: out, MCPCalls: mcpCalls + 1}, err
		}
		mcpCalls++
		out.ReviewSubmitted = true
	}

	action := "approve"
	if dissent {
		action = "dissent"
	}
	return TurnResponse{
		Action: action, Data: out, MCPCalls: mcpCalls,
		Summary: fmt.Sprintf("gate-witness %s on %s (%d/%d checks passed, review_submitted=%v)", action, firstNonEmpty(taskName, "<local>"), passedCount, len(results), out.ReviewSubmitted),
	}, nil
}

func (e *GateWitnessEngine) runOneCheck(ctx context.Context, client SidecarClient, swarmID, taskName, baseDir, name string, chk GateCheckSpec) (res GateCheckResult, mcpCalls int) {
	start := time.Now()
	defer func() { res.DurationMs = time.Since(start).Milliseconds() }()
	kind := strings.ToLower(strings.TrimSpace(chk.Kind))
	res = GateCheckResult{Name: name, Kind: kind, Required: derefOr(chk.Required, true)}

	var content, okDetail string
	var err error
	switch kind {
	case "command":
		if len(chk.Argv) == 0 || strings.TrimSpace(chk.Argv[0]) == "" {
			res.Detail = "command check requires non-empty argv"
			return
		}
		workDir, rerr := resolveSafePath(baseDir, chk.WorkDir)
		if rerr != nil {
			res.Detail = rerr.Error()
			return
		}
		runner := e.CommandRunner
		if runner == nil {
			runner = runSanitizedCommand
		}
		var exitErr *exec.ExitError
		res.ExitCode, content, err = runner(ctx, chk.Argv, workDir, time.Duration(posOr(chk.TimeoutSeconds, int(defaultCheckTimeout/time.Second)))*time.Second)
		res.Output = truncateString(content, 1024)
		if err != nil && !errors.As(err, &exitErr) {
			res.Detail = err.Error()
			return
		}
		if res.ExitCode != chk.ExpectedExit {
			res.Detail = fmt.Sprintf("exit_code=%d want=%d", res.ExitCode, chk.ExpectedExit)
			return
		}
		err = nil // Non-zero exit matching ExpectedExit still returns *exec.ExitError; clear before content assertions.
		okDetail = fmt.Sprintf("exit_code=%d ok", res.ExitCode)
	case "file_exists":
		content, err = readWorkspaceFile(baseDir, chk.Path, true)
		okDetail = fmt.Sprintf("file %q verified (%d bytes)", chk.Path, len(content))
	case "artifact_check", "json_valid":
		var calls int
		content, calls, err = loadArtifactContent(ctx, client, swarmID, taskName, baseDir, chk)
		mcpCalls += calls
		if err == nil && kind == "json_valid" {
			var parsed map[string]any
			if err = json.Unmarshal([]byte(content), &parsed); err != nil {
				err = fmt.Errorf("invalid JSON object: %w", err)
			} else {
				for _, rk := range chk.RequiredKeys {
					if _, ok := parsed[rk]; !ok {
						err = fmt.Errorf("missing required JSON key %q", rk)
						break
					}
				}
			}
		}
		okDetail = fmt.Sprintf("%s verified (%d bytes)", kind, len(content))
	default:
		res.Detail = fmt.Sprintf("unsupported check kind %q", chk.Kind)
		return
	}
	if err == nil {
		err = evaluateContentAssertions(content, chk)
	}
	if err != nil {
		res.Detail = err.Error()
		return
	}
	res.Passed, res.Detail = true, okDetail
	return
}

func loadArtifactContent(ctx context.Context, client SidecarClient, swarmID, taskName, baseDir string, chk GateCheckSpec) (string, int, error) {
	if chk.InlineContent != "" {
		return chk.InlineContent, 0, nil
	}
	if chk.Path != "" {
		c, err := readWorkspaceFile(baseDir, chk.Path, false)
		return c, 0, err
	}
	if client == nil || taskName == "" {
		return "", 0, errors.New("artifact_check requires inline_content, path, or sidecar client + task_name")
	}
	args := map[string]any{"task_name": taskName, "max_bytes": maxProtocolLineBytes}
	setIfNonEmpty(args, "swarm_id", swarmID)
	setIfNonEmpty(args, "slot", strings.TrimSpace(chk.Slot))
	callRes, err := client.CallMCP(ctx, "nex_artifact_read", args)
	if err != nil {
		return "", 1, fmt.Errorf("nex_artifact_read: %w", err)
	}
	if chk.ExpectedSHA256 != "" {
		if callRes == nil {
			return "", 1, errors.New("missing artifact response")
		}
		item, _ := callRes.StructuredContent.(map[string]any)
		content, hasContent := item["content"].(string)
		truncated, hasTruncation := item["truncated"].(bool)
		digest, _ := item["digest"].(string)
		if !hasContent || !hasTruncation || truncated || digest != fmt.Sprintf("%x", sha256.Sum256([]byte(content))) {
			return "", 1, errors.New("artifact response lacks complete digest-verified content")
		}
		return content, 1, nil
	}
	return extractArtifactText(callRes), 1, nil
}

func readWorkspaceFile(baseDir, path string, requireNonDir bool) (string, error) {
	target, err := resolveSafePath(baseDir, path)
	if err != nil {
		return "", err
	}
	if target == "" {
		return "", errors.New("file_exists check requires path")
	}
	if requireNonDir {
		info, err := os.Stat(target)
		if err != nil {
			return "", fmt.Errorf("stat %q: %w", path, err)
		}
		if info.IsDir() {
			return "", fmt.Errorf("path %q is a directory, want file", path)
		}
	}
	raw, err := os.ReadFile(target)
	if err != nil {
		return "", fmt.Errorf("read %q: %w", path, err)
	}
	return string(raw), nil
}

func evaluateContentAssertions(content string, chk GateCheckSpec) error {
	if chk.MinBytes > 0 && len(content) < chk.MinBytes {
		return fmt.Errorf("size %d < min_bytes %d", len(content), chk.MinBytes)
	}
	if chk.MaxBytes > 0 && len(content) > chk.MaxBytes {
		return fmt.Errorf("size %d > max_bytes %d", len(content), chk.MaxBytes)
	}
	if chk.MaxLines > 0 {
		if lines := countLines(content); lines > chk.MaxLines {
			return fmt.Errorf("lines %d > max_lines %d", lines, chk.MaxLines)
		}
	}
	if wantHash := strings.ToLower(strings.TrimSpace(chk.ExpectedSHA256)); wantHash != "" {
		sum := sha256.Sum256([]byte(content))
		if got := hex.EncodeToString(sum[:]); got != wantHash {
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
	cmd.Dir, cmd.Env = workDir, activeconv.SanitizedSubprocessEnv(os.Environ(), nil)
	buf := limitedBuffer{limit: maxCheckOutputBytes}
	cmd.Stdout, cmd.Stderr = &buf, &buf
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
	base, p := strings.TrimSpace(baseDir), strings.TrimSpace(relOrAbs)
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
	target := filepath.Clean(p)
	if !filepath.IsAbs(p) {
		target = filepath.Clean(filepath.Join(absBase, p))
	}
	if escapesRoot(absBase, target) {
		return "", fmt.Errorf("path %q escapes workspace root %q", relOrAbs, absBase)
	}
	evalBase := absBase
	if resolved, rerr := filepath.EvalSymlinks(absBase); rerr == nil {
		evalBase = resolved
	}
	// Resolve deepest existing parent so symlinks inside workspace_root cannot escape it.
	for cur, tail := target, []string(nil); ; cur = filepath.Dir(cur) {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			slices.Reverse(tail)
			if escapesRoot(evalBase, filepath.Join(append([]string{resolved}, tail...)...)) {
				return "", fmt.Errorf("path %q escapes workspace root %q via symlink", relOrAbs, absBase)
			}
			break
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		tail = append(tail, filepath.Base(cur))
	}
	return target, nil
}

func escapesRoot(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	return err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator))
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
	if slices.ContainsFunc(results, func(r GateCheckResult) bool { return r.Required && !r.Passed }) {
		verdict = "DISSENT"
	}
	fmt.Fprintf(&b, "%s (zero-token-gate-witness): %d/%d checks passed for %s.", verdict, passed, total, firstNonEmpty(taskName, "target"))
	if n := strings.TrimSpace(note); n != "" {
		b.WriteString(" " + n)
	}
	for _, r := range results {
		st := "FAIL"
		if r.Passed {
			st = "PASS"
		}
		fmt.Fprintf(&b, "\n- [%s] %s (%s, %dms): %s", st, r.Name, r.Kind, r.DurationMs, r.Detail)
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
	if remain := max(l.limit-l.buf.Len(), 0); remain > 0 {
		_, _ = l.buf.Write(p[:min(len(p), remain)])
		l.truncated = l.truncated || len(p) > remain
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
	return strings.Count(strings.TrimSuffix(s, "\n"), "\n") + 1
}

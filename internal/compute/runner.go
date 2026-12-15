package compute

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/leaseworker"
)

const maxRunnerOutput = 64 << 10

// NewProviderRunner is the admission boundary for jobs from a peer. A
// cooperative provider must prevent creation of detached descendants. The
// local harness runner alone cannot establish that guarantee.
func NewProviderRunner(spec leaseworker.Spec, isolation, stateDir string) (Runner, error) {
	if isolation == Cooperative {
		return singleProcessRunner(spec, stateDir)
	}
	return NewRunner(spec, isolation, stateDir)
}

// NewRunner constructs a compute Runner for an operator-defined profile spec
// and isolation mode. On Linux with Isolated ("linux-isolated"), NewRunner
// executes a real harmless sandbox probe using the profile's exact resource
// limits and mount layout before returning a Runner.
func NewRunner(spec leaseworker.Spec, isolation string, stateDir string) (Runner, error) {
	if err := spec.Validate(); err != nil {
		return nil, fmt.Errorf("invalid worker spec: %w", err)
	}
	info, err := os.Stat(spec.Workspace)
	if err != nil {
		return nil, fmt.Errorf("stat worker workspace: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("worker workspace %q is not a directory", spec.Workspace)
	}
	switch isolation {
	case Isolated:
		return newIsolatedRunner(spec, stateDir)
	case Cooperative:
		return newCooperativeRunner(spec, stateDir)
	default:
		return nil, fmt.Errorf("unsupported isolation mode %q", isolation)
	}
}

type templateWorkspaceKey struct{}

type templateWorkspaceScope struct {
	workspace string
	digest    string
}

func contextWithTemplateWorkspace(ctx context.Context, workspace, digest string) context.Context {
	return context.WithValue(ctx, templateWorkspaceKey{}, templateWorkspaceScope{
		workspace: workspace,
		digest:    digest,
	})
}

func templateWorkspaceFromContext(ctx context.Context) (templateWorkspaceScope, bool) {
	if ctx == nil {
		return templateWorkspaceScope{}, false
	}
	scope, ok := ctx.Value(templateWorkspaceKey{}).(templateWorkspaceScope)
	return scope, ok
}

// validateDecision enforces the exact operator profile digest, isolation mode,
// resource limits, pre-recorded unit name, fence, and effective deadline.
func validateDecision(d Decision, spec leaseworker.Spec, isolation string, now time.Time) (time.Time, error) {
	return validateDecisionContext(context.Background(), d, spec, isolation, now)
}

func validateDecisionContext(ctx context.Context, d Decision, spec leaseworker.Spec, isolation string, now time.Time) (time.Time, error) {
	if d.State != Running {
		return time.Time{}, fmt.Errorf("decision state %q is not %q", d.State, Running)
	}
	if d.Fence <= 0 {
		return time.Time{}, errors.New("decision fence must be positive")
	}
	if err := leaseworker.ValidateUnit(d.Unit); err != nil {
		return time.Time{}, err
	}
	j := d.Request.Job
	if j.Isolation != isolation {
		return time.Time{}, fmt.Errorf("job isolation %q does not match runner isolation %q", j.Isolation, isolation)
	}
	want := spec.Digest(spec.Workspace)
	if scope, ok := templateWorkspaceFromContext(ctx); ok && scope.workspace != "" && scope.digest == j.ProfileDigest {
		want = spec.Digest(scope.workspace)
	}
	if j.ProfileDigest == "" || j.ProfileDigest != want {
		return time.Time{}, errors.New("job profile digest does not match operator profile")
	}
	req := j.Request
	if int64(spec.CPUPercent) > 1<<50 ||
		req.CPUMilli != int64(spec.CPUPercent)*10 ||
		spec.MemoryBytes%(1<<20) != 0 ||
		req.MemoryMiB != spec.MemoryBytes>>20 ||
		req.DurationSeconds <= 0 ||
		req.DurationSeconds > int64(spec.TimeoutSeconds) ||
		!acceleratorsMatch(spec.Accelerators, req.Accelerators) {
		return time.Time{}, errors.New("requested resources differ from worker limits")
	}
	if d.Expires.IsZero() && j.Deadline.IsZero() {
		return time.Time{}, errors.New("decision missing deadline")
	}
	deadline := now.Add(time.Duration(req.DurationSeconds) * time.Second)
	if specLimit := now.Add(time.Duration(spec.TimeoutSeconds) * time.Second); specLimit.Before(deadline) {
		deadline = specLimit
	}
	if !d.Expires.IsZero() && d.Expires.Before(deadline) {
		deadline = d.Expires
	}
	if !j.Deadline.IsZero() && j.Deadline.Before(deadline) {
		deadline = j.Deadline
	}
	if !deadline.After(now) {
		return time.Time{}, context.DeadlineExceeded
	}
	return deadline, nil
}

func validateStateDir(stateDir, workspace string, required bool) (string, error) {
	if stateDir == "" {
		if required {
			return "", errors.New("state directory is required")
		}
		return "", nil
	}
	if strings.IndexByte(stateDir, 0) >= 0 {
		return "", errors.New("state directory contains NUL")
	}
	absState, err := filepath.Abs(stateDir)
	if err != nil {
		return "", fmt.Errorf("resolve state directory: %w", err)
	}
	absState = filepath.Clean(absState)
	if absState == "/" {
		return "", errors.New("state directory cannot be /")
	}
	if err := os.MkdirAll(absState, 0700); err != nil {
		return "", fmt.Errorf("create state directory: %w", err)
	}
	info, err := os.Stat(absState)
	if err != nil {
		return "", fmt.Errorf("stat state directory: %w", err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("state path %q is not a directory", absState)
	}
	realState, err := filepath.EvalSymlinks(absState)
	if err != nil {
		return "", fmt.Errorf("canonicalize state directory: %w", err)
	}
	realWS, err := filepath.EvalSymlinks(workspace)
	if err != nil {
		return "", fmt.Errorf("canonicalize worker workspace: %w", err)
	}
	if pathWithin(realWS, realState) || pathWithin(realState, realWS) {
		return "", errors.New("state directory and worker workspace must be disjoint")
	}
	return realState, nil
}

func pathWithin(root, candidate string) bool {
	return root == candidate || strings.HasPrefix(candidate, root+string(filepath.Separator))
}

type boundedOutput struct {
	buf       bytes.Buffer
	truncated bool
}

func (b *boundedOutput) Write(p []byte) (int, error) {
	n := min(len(p), maxRunnerOutput-b.buf.Len())
	_, _ = b.buf.Write(p[:n])
	b.truncated = b.truncated || n < len(p)
	return len(p), nil
}

func (b *boundedOutput) Bytes() []byte {
	if b.truncated {
		prefix := b.buf.Bytes()
		for i := max(0, len(prefix)-utf8.UTFMax+1); i < len(prefix); i++ {
			if utf8.RuneStart(prefix[i]) && !utf8.FullRune(prefix[i:]) {
				prefix = prefix[:i]
				break
			}
		}
		out := make([]byte, 0, len(prefix)+len("\n[output truncated]"))
		out = append(out, prefix...)
		out = append(out, "\n[output truncated]"...)
		return out
	}
	return append([]byte(nil), b.buf.Bytes()...)
}

func (b *boundedOutput) summary() string {
	s := strings.TrimSpace(b.buf.String())
	if s == "" {
		return ""
	}
	if len(s) > 1024 {
		s = s[:1024] + "..."
	}
	return ": " + strconv.QuoteToASCII(s)
}

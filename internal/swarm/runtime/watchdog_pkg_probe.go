package runtime

import (
	"context"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultPkgProbeTimeout bounds each read-only watchdog `go build` probe.
	DefaultPkgProbeTimeout = 15 * time.Second

	// MaxPkgProbeRedFailures is the number of consecutive red `go build` probes
	// allowed on a typed-barrier wait before escalating to the breaking peer and @coordinator.
	MaxPkgProbeRedFailures = 2
)

// PkgProbeResult captures the outcome of a bounded read-only BuildBroker `go build` probe.
type PkgProbeResult struct {
	Package       string `json:"package"`
	NormalizedPkg string `json:"normalized_pkg"`
	Green         bool   `json:"green"`
	ExitCode      int    `json:"exit_code"`
	StdoutTail    string `json:"stdout_tail,omitempty"`
	ReceiptHash   string `json:"receipt_hash,omitempty"`
	DurationMs    int64  `json:"duration_ms,omitempty"`
	Err           error  `json:"-"`
}

// PkgBuildExecutor abstracts bounded read-only build command execution (backed by
// BuildBroker in internal/swarm) so internal/swarm/runtime stays decoupled from
// internal/buildbroker per model architecture boundary rules.
type PkgBuildExecutor interface {
	ExecutePkgBuild(ctx context.Context, workspaceDir string, argv []string, timeout time.Duration) PkgProbeResult
}

// PkgBuildExecutorFunc adapts a function to PkgBuildExecutor.
type PkgBuildExecutorFunc func(ctx context.Context, workspaceDir string, argv []string, timeout time.Duration) PkgProbeResult

func (f PkgBuildExecutorFunc) ExecutePkgBuild(ctx context.Context, workspaceDir string, argv []string, timeout time.Duration) PkgProbeResult {
	return f(ctx, workspaceDir, argv, timeout)
}

// NormalizeGoPkgTarget converts a workspace package reference, relative path, or
// `.go` file path into a safe `go build` package argument (e.g., `./internal/foo`).
func NormalizeGoPkgTarget(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty blocked_on_pkg")
	}
	if strings.HasPrefix(s, "-") {
		return "", fmt.Errorf("invalid blocked_on_pkg %q: leading flag rejected", raw)
	}
	if strings.ContainsAny(s, ";|&$`><\n\r\t ") || strings.Contains(s, `\`) {
		return "", fmt.Errorf("invalid blocked_on_pkg %q: unsafe characters rejected", raw)
	}
	if filepath.IsAbs(s) {
		return "", fmt.Errorf("invalid blocked_on_pkg %q: absolute path rejected", raw)
	}
	cleaned := path.Clean(strings.TrimPrefix(s, "./"))
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("invalid blocked_on_pkg %q: path traversal rejected", raw)
	}
	if strings.HasSuffix(cleaned, ".go") {
		dir := path.Dir(cleaned)
		if dir == "." {
			return ".", nil
		}
		return "./" + dir, nil
	}
	if cleaned == "." || cleaned == "..." {
		return "./" + cleaned, nil
	}
	// Preserve qualified import paths such as github.com/org/repo/pkg or domain/pkg.
	firstSeg, _, hasSlash := strings.Cut(cleaned, "/")
	if hasSlash && strings.Contains(firstSeg, ".") && !strings.HasPrefix(s, "./") {
		return cleaned, nil
	}
	return "./" + cleaned, nil
}

// PackageTargetsMatch reports whether recoveredTarget (package pattern or file
// path from a build/verify receipt or task OwnedPaths) satisfies blockedPkg.
func PackageTargetsMatch(blockedPkg, recoveredTarget string) bool {
	want, err := NormalizeGoPkgTarget(blockedPkg)
	if err != nil {
		return false
	}
	got, err := NormalizeGoPkgTarget(recoveredTarget)
	if err != nil {
		return false
	}
	if want == got {
		return true
	}
	wantTrim := strings.TrimPrefix(want, "./")
	gotTrim := strings.TrimPrefix(got, "./")
	if wantTrim == gotTrim {
		return true
	}
	// Compare unqualified suffix against full import path (e.g. module/internal/foo vs ./internal/foo).
	if strings.HasSuffix(gotTrim, "/"+wantTrim) || strings.HasSuffix(wantTrim, "/"+gotTrim) {
		return true
	}
	// Match recursive wildcard verification (`./...` or `./internal/...`).
	if gotTrim == "..." {
		return true
	}
	if strings.HasSuffix(gotTrim, "/...") {
		prefix := strings.TrimSuffix(gotTrim, "/...")
		if wantTrim == prefix || strings.HasPrefix(wantTrim, prefix+"/") {
			return true
		}
	}
	if strings.HasSuffix(wantTrim, "/...") {
		prefix := strings.TrimSuffix(wantTrim, "/...")
		if gotTrim == prefix || strings.HasPrefix(gotTrim, prefix+"/") {
			return true
		}
	}
	return false
}

// ProbePackageBuild runs a bounded read-only `go build <pkg>` check using exec.
func ProbePackageBuild(ctx context.Context, exec PkgBuildExecutor, workspaceDir, pkg string) PkgProbeResult {
	res := PkgProbeResult{Package: strings.TrimSpace(pkg)}
	normPkg, err := NormalizeGoPkgTarget(pkg)
	if err != nil {
		res.Err = err
		res.ExitCode = -1
		return res
	}
	res.NormalizedPkg = normPkg

	wsDir := strings.TrimSpace(strings.TrimPrefix(workspaceDir, "file://"))
	if wsDir == "" {
		res.Err = errors.New("workspace_dir is required for BuildBroker package probe")
		res.ExitCode = -1
		return res
	}
	if exec == nil {
		res.Err = errors.New("pkg build executor is required")
		res.ExitCode = -1
		return res
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, DefaultPkgProbeTimeout)
	defer cancel()

	out := exec.ExecutePkgBuild(probeCtx, wsDir, []string{"go", "build", normPkg}, DefaultPkgProbeTimeout)
	if out.Package == "" {
		out.Package = res.Package
	}
	if out.NormalizedPkg == "" {
		out.NormalizedPkg = res.NormalizedPkg
	}
	return out
}

// ResetActiveTaskRecovery clears cached active-lease recovery and escalation latches
// for (swarmID, taskName, gen, assignee) so repeat parks or early wakes on the same
// task generation receive a fresh 2-probe recovery/escalation cycle.
func (w *Watchdog) ResetActiveTaskRecovery(swarmID, taskName string, gen uint64, assignee string) {
	if w == nil || swarmID == "" || taskName == "" || assignee == "" {
		return
	}
	key := watchdogActiveTaskKey(swarmID, taskName, gen, assignee)
	w.mu.Lock()
	delete(w.activeRecovered, key)
	delete(w.activeEscalated, key)
	w.mu.Unlock()
}

// ResetActiveTaskEscalation clears the escalation latch and refreshes activeRecovered
// to now when EscalateActive observes fewer than MaxPkgProbeRedFailures red probes,
// guaranteeing a follow-up probe after activeStallTimeout rather than wedging silently.
func (w *Watchdog) ResetActiveTaskEscalation(swarmID, taskName string, gen uint64, assignee string, now time.Time) {
	if w == nil || swarmID == "" || taskName == "" || assignee == "" {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	key := watchdogActiveTaskKey(swarmID, taskName, gen, assignee)
	w.mu.Lock()
	delete(w.activeEscalated, key)
	if w.activeRecovered == nil {
		w.activeRecovered = make(map[string]time.Time)
	}
	w.activeRecovered[key] = now
	w.mu.Unlock()
}

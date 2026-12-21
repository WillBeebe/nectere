package swarm

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/internal/buildbroker"
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
	"github.com/WillBeebe/nexum/v3/nex"
)

// PkgBuildProbeFunc overrides the default BuildBroker package probe in tests.
type PkgBuildProbeFunc func(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult

type pkgProbeHookEntry struct {
	probeFn PkgBuildProbeFunc
}

var (
	pkgProbeHooksMu sync.RWMutex
	pkgProbeHooks   = make(map[weak.Pointer[Manager]]*pkgProbeHookEntry)
)

func (m *Manager) getOrCreatePkgHooks(create bool) *pkgProbeHookEntry {
	if m == nil {
		return nil
	}
	wp := weak.Make(m)
	pkgProbeHooksMu.RLock()
	entry := pkgProbeHooks[wp]
	pkgProbeHooksMu.RUnlock()
	if entry != nil || !create {
		return entry
	}
	pkgProbeHooksMu.Lock()
	defer pkgProbeHooksMu.Unlock()
	for k := range pkgProbeHooks {
		if k.Value() == nil {
			delete(pkgProbeHooks, k)
		}
	}
	if entry = pkgProbeHooks[wp]; entry == nil {
		entry = &pkgProbeHookEntry{}
		pkgProbeHooks[wp] = entry
	}
	return entry
}

// SetPkgBuildProbe overrides the package probe executor for deterministic tests.
func (m *Manager) SetPkgBuildProbe(fn PkgBuildProbeFunc) {
	if m == nil {
		return
	}
	entry := m.getOrCreatePkgHooks(true)
	pkgProbeHooksMu.Lock()
	entry.probeFn = fn
	pkgProbeHooksMu.Unlock()
}

var (
	defaultPkgProbeBrokerOnce sync.Once
	defaultPkgProbeBroker     *buildbroker.Broker
	defaultPkgProbeBrokerErr  error
)

func getDefaultPkgProbeBroker() (*buildbroker.Broker, error) {
	defaultPkgProbeBrokerOnce.Do(func() {
		home := filepath.Join(os.TempDir(), "nectere-watchdog-probe")
		_ = os.MkdirAll(home, 0o750)
		defaultPkgProbeBroker, defaultPkgProbeBrokerErr = buildbroker.NewBroker(buildbroker.Config{
			RunnerID:       "watchdog-pkg-probe",
			MaxConcurrent:  1,
			HomeDir:        home,
			DefaultTimeout: swarmruntime.DefaultPkgProbeTimeout,
			MaxTimeout:     swarmruntime.DefaultPkgProbeTimeout,
		})
	})
	return defaultPkgProbeBroker, defaultPkgProbeBrokerErr
}

// probePackageWithBuildBroker executes a bounded read-only `go build` probe via
// broker (or lazy default broker when nil) through runtime.ProbePackageBuild.
func probePackageWithBuildBroker(ctx context.Context, broker *buildbroker.Broker, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
	exec := swarmruntime.PkgBuildExecutorFunc(func(pCtx context.Context, wsDir string, argv []string, timeout time.Duration) swarmruntime.PkgProbeResult {
		b := broker
		if b == nil {
			var bErr error
			b, bErr = getDefaultPkgProbeBroker()
			if bErr != nil || b == nil {
				return swarmruntime.PkgProbeResult{ExitCode: -1, Err: fmt.Errorf("default probe buildbroker unavailable: %w", bErr)}
			}
		}
		runRes, runErr := b.Run(pCtx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         argv,
			Timeout:      timeout,
			BypassCache:  true,
		})
		if runErr != nil {
			return swarmruntime.PkgProbeResult{ExitCode: -1, Err: runErr}
		}
		return swarmruntime.PkgProbeResult{
			Green:       runRes.Receipt.ExitCode == 0,
			ExitCode:    runRes.Receipt.ExitCode,
			StdoutTail:  strings.TrimSpace(runRes.Receipt.StdoutTail),
			ReceiptHash: runRes.CacheKey,
			DurationMs:  runRes.Receipt.DurationMs,
		}
	})
	return swarmruntime.ProbePackageBuild(ctx, exec, workspaceDir, pkg)
}

func (m *Manager) runPkgBuildProbe(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
	var probeFn PkgBuildProbeFunc
	if entry := m.getOrCreatePkgHooks(false); entry != nil {
		pkgProbeHooksMu.RLock()
		probeFn = entry.probeFn
		pkgProbeHooksMu.RUnlock()
	}
	if probeFn != nil {
		return probeFn(ctx, workspaceDir, pkg)
	}
	return probePackageWithBuildBroker(ctx, m.BuildBroker(), workspaceDir, pkg)
}

var goCmdValueFlags = map[string]bool{
	"-C": true, "-o": true, "-p": true, "-run": true, "-bench": true,
	"-benchtime": true, "-count": true, "-coverprofile": true, "-coverpkg": true,
	"-cpu": true, "-cpuprofile": true, "-memprofile": true, "-mutexprofile": true,
	"-blockprofile": true, "-outputdir": true, "-tags": true, "-ldflags": true,
	"-gcflags": true, "-asmflags": true, "-mod": true, "-modfile": true,
	"-overlay": true, "-pkgdir": true, "-timeout": true, "-vet": true,
	"-fuzz": true, "-fuzztime": true, "-fuzzminimizetime": true,
	"-skip": true, "-list": true, "-parallel": true, "-shuffle": true,
}

// ExtractGoVerifyPackages returns candidate Go package targets referenced by a
// BuildBroker `go build` or `go test` invocation.
func ExtractGoVerifyPackages(argv []string) []string {
	if len(argv) < 2 || filepath.Base(strings.TrimSpace(argv[0])) != "go" {
		return nil
	}
	sub := strings.TrimSpace(argv[1])
	if sub != "build" && sub != "test" && sub != "vet" {
		return nil
	}
	var pkgs []string
	skipNext := false
	for _, raw := range argv[2:] {
		tok := strings.TrimSpace(raw)
		if tok == "" {
			continue
		}
		if skipNext {
			skipNext = false
			continue
		}
		if tok == "--" {
			break
		}
		if strings.HasPrefix(tok, "-") {
			if !strings.Contains(tok, "=") && goCmdValueFlags[tok] {
				skipNext = true
			}
			continue
		}
		if _, err := swarmruntime.NormalizeGoPkgTarget(tok); err == nil {
			pkgs = append(pkgs, tok)
		}
	}
	if len(pkgs) == 0 {
		pkgs = []string{"."}
	}
	return pkgs
}

func packagesFromOwnedPaths(ownedPaths []string) []string {
	if len(ownedPaths) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]bool, len(ownedPaths))
	for _, raw := range ownedPaths {
		p := strings.TrimSpace(raw)
		if p == "" {
			continue
		}
		switch {
		case p == "**" || p == "./**":
			p = "./..."
		case strings.HasSuffix(p, "/**"):
			p = strings.TrimSuffix(p, "/**") + "/..."
		case p == "*" || p == "./*":
			p = "."
		case strings.HasSuffix(p, "/*"):
			p = strings.TrimSuffix(p, "/*")
		}
		norm, err := swarmruntime.NormalizeGoPkgTarget(p)
		if err != nil {
			continue
		}
		// Normalize directory paths directly and treat nested file paths via parent package dir.
		if ext := path.Ext(p); ext != "" && !strings.HasSuffix(p, ".go") && !strings.HasSuffix(p, "/...") && p != "..." && p != "./..." {
			dir := path.Dir(strings.TrimPrefix(p, "./"))
			if dir == "." {
				norm = "./."
			} else {
				norm = "./" + dir
			}
		}
		if !seen[norm] {
			seen[norm] = true
			out = append(out, norm)
		}
	}
	return out
}

func workspaceDirMatchesSwarmLocked(ls *liveSwarm, wsDir string) bool {
	want := cleanNormalizedDir(wsDir)
	if want == "" {
		return true
	}
	for _, uri := range ls.aggregate.WorkspaceURIs() {
		if cleanNormalizedDir(uri) == want {
			return true
		}
	}
	if cleanNormalizedDir(ls.dir) == want {
		return true
	}
	for _, mem := range ls.aggregate.Members() {
		if mem != nil && mem.Worktree != nil && cleanNormalizedDir(mem.Worktree.Path) == want {
			return true
		}
	}
	return false
}

func cleanNormalizedDir(raw string) string {
	s := strings.TrimSpace(strings.TrimPrefix(raw, "file://"))
	if s == "" {
		return ""
	}
	return filepath.Clean(s)
}

func firstActiveTaskForMemberLocked(ls *liveSwarm, memberName string) string {
	if ls == nil || !ls.aggregate.Hydrated() {
		return ""
	}
	for _, tn := range ls.aggregate.TaskOrder() {
		if t := ls.aggregate.Task(tn); t != nil && t.Status == TaskStatusActive && t.Assignee == memberName {
			return t.Name
		}
	}
	return ""
}

// NotifyVerifyRunReceipt triggers package-build recovery wakes when a BuildBroker /
// nex_verify_run command exits 0 for Go package(s) matching parked BlockedOnPkg members.
func (m *Manager) NotifyVerifyRunReceipt(swarmID, wsDir string, argv []string, receipt buildbroker.ExecutionReceipt) int {
	if m == nil || receipt.ExitCode != 0 {
		return 0
	}
	pkgs := ExtractGoVerifyPackages(argv)
	if len(pkgs) == 0 {
		return 0
	}
	return m.NotifyPackageBuildRecovered(swarmID, wsDir, pkgs, strings.Join(argv, " "))
}

// NotifyPackageBuildRecovered wakes parked members (including wake_mode='mentions')
// whose BlockedOnPkg matches any recovered package target.
func (m *Manager) NotifyPackageBuildRecovered(swarmID, wsDir string, packages []string, detail string) int {
	if m == nil || len(packages) == 0 {
		return 0
	}
	targets := m.resolveRecoverySwarmTargets(swarmID)
	totalWoken := 0
	for _, ls := range targets {
		if ls == nil || !ls.active.Load() {
			continue
		}
		if swarmID == "" && wsDir != "" {
			ls.mu.RLock()
			matchWS := ls.aggregate.Hydrated() && workspaceDirMatchesSwarmLocked(ls, wsDir)
			ls.mu.RUnlock()
			if !matchWS {
				continue
			}
		}
		totalWoken += m.wakeMatchingParkedMembers(ls, "", packages, nonEmpty(detail, "package build verified green"))
	}
	return totalWoken
}

// NotifyTaskReportedOrAccepted wakes parked members waiting on taskName via BlockedOnTask
// or whose BlockedOnPkg overlaps the task's OwnedPaths.
func (m *Manager) NotifyTaskReportedOrAccepted(swarmID, taskName string) int {
	if m == nil || strings.TrimSpace(swarmID) == "" || strings.TrimSpace(taskName) == "" {
		return 0
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || ls == nil || !ls.active.Load() {
		return 0
	}
	ls.mu.RLock()
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		ls.mu.RUnlock()
		return 0
	}
	rec := ls.aggregate.Task(sanitizeName(taskName))
	if rec == nil {
		rec = ls.aggregate.Task(strings.TrimSpace(taskName))
	}
	if rec == nil {
		ls.mu.RUnlock()
		return 0
	}
	var triggerTask string
	var triggerPkgs []string
	switch rec.Status {
	case TaskStatusAccepted:
		triggerTask = rec.Name
		triggerPkgs = packagesFromOwnedPaths(rec.OwnedPaths)
	case TaskStatusReported, TaskStatusReviewed:
		triggerTask = rec.Name
		if rec.ReportOutcome != nex.WorkFailedSafely && rec.ReportOutcome != nex.WorkSpecDefect {
			triggerPkgs = packagesFromOwnedPaths(rec.OwnedPaths)
		}
	default:
		ls.mu.RUnlock()
		return 0
	}
	status := string(rec.Status)
	ls.mu.RUnlock()

	if triggerTask == "" && len(triggerPkgs) == 0 {
		return 0
	}
	return m.wakeMatchingParkedMembers(ls, triggerTask, triggerPkgs, fmt.Sprintf("task %q %s", triggerTask, status))
}

func (m *Manager) resolveRecoverySwarmTargets(swarmID string) []*liveSwarm {
	if strings.TrimSpace(swarmID) != "" {
		ls, err := m.getLiveShallow(swarmID)
		if err != nil || ls == nil {
			return nil
		}
		return []*liveSwarm{ls}
	}
	m.mu.RLock()
	list := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			list = append(list, ls)
		}
	}
	m.mu.RUnlock()
	return list
}

func memberMatchesRecoveryTrigger(mem *MemberRecord, triggerTask string, triggerPkgs []string) (matched bool, reason string) {
	if mem == nil || !mem.WaitingExplicit || mem.State == MemberStateKilled {
		return false, ""
	}
	if triggerTask != "" && mem.BlockedOnTask != "" && strings.EqualFold(sanitizeName(mem.BlockedOnTask), sanitizeName(triggerTask)) {
		return true, fmt.Sprintf("upstream task %q transitioned", triggerTask)
	}
	if mem.BlockedOnPkg != "" {
		for _, pkg := range triggerPkgs {
			if swarmruntime.PackageTargetsMatch(mem.BlockedOnPkg, pkg) {
				return true, fmt.Sprintf("package build recovered for %s", mem.BlockedOnPkg)
			}
		}
	}
	return false, ""
}

func (m *Manager) wakeMatchingParkedMembers(ls *liveSwarm, triggerTask string, triggerPkgs []string, triggerDetail string) int {
	if ls == nil || m.lockHydrated(ls) != nil {
		return 0
	}
	if ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
		ls.mu.Unlock()
		return 0
	}
	now := m.nowForLineage().UTC()
	var wakes []wakeRequest
	var recoveredNames []string

	for _, mem := range ls.aggregate.Members() {
		if mem == nil || !mem.WaitingExplicit || mem.State == MemberStateKilled {
			continue
		}
		matched, matchReason := memberMatchesRecoveryTrigger(mem, triggerTask, triggerPkgs)
		if !matched {
			continue
		}
		activeTask := firstActiveTaskForMemberLocked(ls, mem.Name)
		blockedPkg := mem.BlockedOnPkg
		blockedTask := mem.BlockedOnTask
		obs := lifecycle.ObserveEnrollment(mem)
		if _, err := ls.aggregate.ResumeMemberForWork(obs, true, now); err != nil {
			continue
		}
		taskForEntry := nonEmpty(activeTask, nonEmpty(triggerTask, blockedTask))
		msg := fmt.Sprintf("Package/blocker recovery for @%s: %s (%s)", mem.Name, matchReason, triggerDetail)
		entry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "package_build_recovered",
			Author:   RoleCoordinator,
			Mentions: []string{mem.Name},
			TaskName: taskForEntry,
			Text:     msg,
			Meta: map[string]string{
				"member":          mem.Name,
				"blocked_on_pkg":  blockedPkg,
				"blocked_on_task": blockedTask,
				"trigger":         triggerDetail,
			},
		})
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         fmt.Sprintf("pkg-recover-%s-%d", mem.Name, entry.Seq),
			Timestamp:  now,
			MemberName: mem.Name,
			TaskName:   taskForEntry,
			Kind:       "package_build_recovered",
			Summary:    truncateText(msg, 180),
			Detail:     triggerDetail,
		})
		m.dirtySetMarkMemberAndMetaLocked(ls, mem.Name)
		recoveredNames = append(recoveredNames, mem.Name)

		if mem.ConversationID != "" {
			actionPrompt := fmt.Sprintf("- [PACKAGE BUILD RECOVERED] %s (%s).", matchReason, triggerDetail)
			if activeTask != "" {
				actionPrompt += fmt.Sprintf(" Resume active TaskLease %q, verify, and submit via `nex_work_report(swarm_id=%q, task_name=%q, ...)`.", activeTask, ls.aggregate.SwarmID(), activeTask)
			}
			wakes = append(wakes, wakeRequest{
				swarmID:      ls.aggregate.SwarmID(),
				memberName:   mem.Name,
				convID:       mem.ConversationID,
				modelEnum:    mem.ModelEnum,
				seq:          entry.Seq,
				reason:       matchReason,
				actionPrompt: actionPrompt,
				urgent:       true,
				commitment:   true,
			})
		}
	}
	if len(recoveredNames) > 0 {
		ls.aggregate.Touch(now)
		m.scheduleDirtyFlushLocked(ls)
	}
	ls.mu.Unlock()

	if len(recoveredNames) > 0 {
		m.scheduleActiveConvsSync()
	}
	for _, wk := range wakes {
		if m.waker != nil {
			m.waker.ScheduleEvent(wk)
		}
	}
	return len(recoveredNames)
}

func (m *Manager) dirtySetMarkMemberAndMetaLocked(ls *liveSwarm, memberName string) {
	if ls == nil {
		return
	}
	ls.dirtySet.MarkMeta()
	m.markDirtyMemberLocked(ls, memberName)
}

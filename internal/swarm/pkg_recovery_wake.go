package swarm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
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
// Direct callers without swarm/task scope stay unmanaged-only; managed probes
// must route through runScopedPkgBuildProbe with trusted AuthTaskLease CallerMeta.
func probePackageWithBuildBroker(ctx context.Context, broker *buildbroker.Broker, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
	return probePackageWithBuildBrokerAuth(ctx, broker, workspaceDir, pkg, nil, true)
}

func probePackageWithBuildBrokerAuth(
	ctx context.Context,
	broker *buildbroker.Broker,
	workspaceDir, pkg string,
	callerMeta map[string]string,
	allowDefaultFallback bool,
) swarmruntime.PkgProbeResult {
	exec := swarmruntime.PkgBuildExecutorFunc(func(pCtx context.Context, wsDir string, argv []string, timeout time.Duration) swarmruntime.PkgProbeResult {
		b := broker
		if b == nil {
			if !allowDefaultFallback {
				return swarmruntime.PkgProbeResult{
					ExitCode: -1,
					Err:      fmt.Errorf("%w: managed build broker unavailable for package recovery probe (legacy fallback disabled)", contract.ErrAuthorityDenied),
				}
			}
			var bErr error
			b, bErr = getDefaultPkgProbeBroker()
			if bErr != nil || b == nil {
				return swarmruntime.PkgProbeResult{ExitCode: -1, Err: fmt.Errorf("default probe buildbroker unavailable: %w", bErr)}
			}
		}
		reqTimeout := timeout
		if deadline, ok := pCtx.Deadline(); ok {
			rem := time.Until(deadline)
			if rem <= 0 {
				return swarmruntime.PkgProbeResult{
					ExitCode: -1,
					Err:      fmt.Errorf("%w: package recovery probe authority deadline elapsed", contract.ErrStaleAuthority),
				}
			}
			if rem < reqTimeout {
				reqTimeout = rem
			}
		}
		runRes, runErr := b.Run(pCtx, buildbroker.RunRequest{
			WorkspaceDir: wsDir,
			Argv:         argv,
			Timeout:      reqTimeout,
			BypassCache:  true,
			CallerMeta:   maps.Clone(callerMeta),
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

type scopedPkgProbeOutcome struct {
	Result    swarmruntime.PkgProbeResult
	Deferred  bool
	DeferErr  error
	Authority internalTaskLeaseVerifyAuthority
}

func (m *Manager) lookupPkgBuildProbeHook() PkgBuildProbeFunc {
	if entry := m.getOrCreatePkgHooks(false); entry != nil {
		pkgProbeHooksMu.RLock()
		fn := entry.probeFn
		pkgProbeHooksMu.RUnlock()
		return fn
	}
	return nil
}

// runScopedPkgBuildProbe derives trusted server-side AuthTaskLease authority
// for the parked worker's active task lease (strictly outside ls.mu), rejects
// shadow/legacy BuildBroker fallback when native TurnLoop managed mode is active,
// clamps execution timeout to the remaining authority deadline, and returns
// Deferred=true when current authorization is missing, expired, foreign, or
// unavailable.
func (m *Manager) runScopedPkgBuildProbe(
	ctx context.Context,
	swarmID, taskName string,
	generation uint64,
	expectedAssignee, workspaceDir, pkg string,
) scopedPkgProbeOutcome {
	auth, authErr := m.resolveInternalTaskLeaseVerifyAuthority(swarmID, taskName, generation, expectedAssignee, workspaceDir)
	if authErr != nil {
		return scopedPkgProbeOutcome{
			Deferred: true,
			DeferErr: authErr,
		}
	}

	probeCtx := ctx
	if probeCtx == nil {
		probeCtx = context.Background()
	}
	if !auth.Deadline.IsZero() {
		remaining := auth.Deadline.Sub(m.verifyAuthorityNow())
		if remaining <= 0 {
			return scopedPkgProbeOutcome{
				Deferred:  true,
				DeferErr:  fmt.Errorf("%w: authority deadline elapsed before package recovery probe", contract.ErrStaleAuthority),
				Authority: auth,
			}
		}
		var cancel context.CancelFunc
		probeCtx, cancel = context.WithTimeout(probeCtx, remaining)
		defer cancel()
	}

	if probeFn := m.lookupPkgBuildProbeHook(); probeFn != nil {
		res := probeFn(probeCtx, workspaceDir, pkg)
		if isVerifyAuthorityFailure(res.Err) {
			return scopedPkgProbeOutcome{
				Result:    res,
				Deferred:  true,
				DeferErr:  res.Err,
				Authority: auth,
			}
		}
		return scopedPkgProbeOutcome{
			Result:    res,
			Authority: auth,
		}
	}

	managed := m.hasActiveTurnLoop()
	broker := m.BuildBroker()
	if managed && broker == nil {
		return scopedPkgProbeOutcome{
			Deferred:  true,
			DeferErr:  fmt.Errorf("%w: managed build broker unavailable for package recovery probe (legacy fallback disabled)", contract.ErrAuthorityDenied),
			Authority: auth,
		}
	}

	res := probePackageWithBuildBrokerAuth(probeCtx, broker, workspaceDir, pkg, auth.CallerMeta, !managed)
	if isVerifyAuthorityFailure(res.Err) {
		return scopedPkgProbeOutcome{
			Result:    res,
			Deferred:  true,
			DeferErr:  res.Err,
			Authority: auth,
		}
	}
	return scopedPkgProbeOutcome{
		Result:    res,
		Authority: auth,
	}
}

func (m *Manager) runPkgBuildProbe(ctx context.Context, workspaceDir, pkg string) swarmruntime.PkgProbeResult {
	if m.hasActiveTurnLoop() {
		return swarmruntime.PkgProbeResult{
			ExitCode: -1,
			Err:      fmt.Errorf("%w: unscoped package recovery probe rejected in managed mode", contract.ErrAuthorityDenied),
		}
	}
	if probeFn := m.lookupPkgBuildProbeHook(); probeFn != nil {
		return probeFn(ctx, workspaceDir, pkg)
	}
	return probePackageWithBuildBrokerAuth(ctx, m.BuildBroker(), workspaceDir, pkg, nil, true)
}

func pkgProbeDeferReason(err error) string {
	switch {
	case errors.Is(err, contract.ErrStaleAuthority):
		return "stale_or_expired_authority"
	case errors.Is(err, contract.ErrAuthorityDenied):
		return "authority_denied"
	default:
		return "probe_deferred"
	}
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
	if ls == nil {
		return 0
	}
	m.refreshChildEligibilitySnapshot(ls)
	if m.lockHydrated(ls) != nil {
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
		guard := ls.memberCursorGuardLocked(mem, activeTask, mem.Role == RoleVerifier)
		if _, err := ls.aggregate.ResumeMemberForWorkGuarded(obs, true, now, guard); err != nil {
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
				deliveryKey:  fmt.Sprintf("pkg-recover-%s-%d", sanitizeTurnLoopToken(mem.Name, 24), entry.Seq),
				reason:       matchReason,
				actionPrompt: actionPrompt,
				urgent:       true,
				commitment:   true,
				freshStatus:  true,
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
	if m.waker != nil {
		for _, wk := range m.filterEligibleWakeRequests(ls, wakes) {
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

type stalledActiveTask struct {
	swarmID            string
	taskName           string
	generation         uint64
	assignee           string
	assigneeConvID     string
	assigneeModel      string
	assigneeLabel      string
	assigneeKilled     bool
	purpose            string
	criteria           string
	boardSeq           uint64
	coordConvID        string
	coordModel         string
	waitingExplicit    bool
	emptyChildSwarmIDs []string
}

func resolveMemberWorkspaceDirLocked(ls *liveSwarm, am *MemberRecord) string {
	if am != nil && am.Worktree != nil && strings.TrimSpace(am.Worktree.Path) != "" {
		return cleanNormalizedDir(am.Worktree.Path)
	}
	if ls != nil && ls.aggregate.Hydrated() {
		if uris := ls.aggregate.WorkspaceURIs(); len(uris) > 0 {
			if dir := cleanNormalizedDir(uris[0]); dir != "" {
				return dir
			}
		}
	}
	if ls != nil {
		return cleanNormalizedDir(ls.dir)
	}
	return ""
}

func identifyBreakingPeerLocked(ls *liveSwarm, waiter *MemberRecord, blockedPkg, blockedTask string) (peerName string, peerTask string) {
	if ls == nil || !ls.aggregate.Hydrated() || waiter == nil {
		return "", ""
	}
	if waiter.BlockedOnMember != "" && waiter.BlockedOnMember != waiter.Name && waiter.BlockedOnMember != RoleCoordinator {
		if pm := ls.aggregate.Member(waiter.BlockedOnMember); pm != nil && pm.State != MemberStateKilled {
			return pm.Name, blockedTask
		}
	}
	if blockedTask != "" {
		if bt := ls.aggregate.Task(sanitizeName(blockedTask)); bt != nil && bt.Assignee != "" && bt.Assignee != waiter.Name && bt.Assignee != RoleCoordinator {
			if pm := ls.aggregate.Member(bt.Assignee); pm != nil && pm.State != MemberStateKilled {
				return pm.Name, bt.Name
			}
		}
	}
	if blockedPkg != "" {
		var bestTask *TaskRecord
		for _, tn := range ls.aggregate.TaskOrder() {
			t := ls.aggregate.Task(tn)
			if t == nil || t.Assignee == "" || t.Assignee == waiter.Name || t.Assignee == RoleCoordinator {
				continue
			}
			if t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed {
				continue
			}
			pm := ls.aggregate.Member(t.Assignee)
			if pm == nil || pm.State == MemberStateKilled {
				continue
			}
			for _, pkg := range packagesFromOwnedPaths(t.OwnedPaths) {
				if swarmruntime.PackageTargetsMatch(blockedPkg, pkg) {
					if bestTask == nil || t.UpdatedAt.After(bestTask.UpdatedAt) {
						bestTask = t
					}
					break
				}
			}
		}
		if bestTask != nil {
			return bestTask.Assignee, bestTask.Name
		}
	}
	return "", ""
}

// runWaitingPkgProbeDecision enforces MaxWaitSec + BuildBroker go build probes for
// AllowParkWithActiveLease waits carrying BlockedOnPkg. Returns true when this helper
// handled the stalled waiting lease (woken on green, deferred explicitly when no
// current scoped authority is valid, kept parked after 1st red probe, or escalated
// after 2 consecutive red probes).
func (m *Manager) runWaitingPkgProbeDecision(sa stalledActiveTask, fromEscalate bool) bool {
	ls, err := m.getLiveShallow(sa.swarmID)
	if err != nil || m.rlockHydrated(ls) != nil {
		return false
	}
	task := ls.aggregate.Task(sa.taskName)
	am := ls.aggregate.Member(sa.assignee)
	if task == nil || task.Status != TaskStatusActive || task.Generation != sa.generation || task.Assignee != sa.assignee ||
		am == nil || am.State == MemberStateKilled || am.State == MemberStateMCPDetached ||
		!am.WaitingExplicit || strings.TrimSpace(am.BlockedOnPkg) == "" || ls.hasActiveChildSwarmLocked(task) {
		ls.mu.RUnlock()
		return false
	}
	expected := lifecycle.ObserveEnrollment(am)
	blockedPkg := strings.TrimSpace(am.BlockedOnPkg)
	blockedTask := am.BlockedOnTask
	wsDir := resolveMemberWorkspaceDirLocked(ls, am)
	ls.mu.RUnlock()

	outcome := m.runScopedPkgBuildProbe(context.Background(), sa.swarmID, sa.taskName, sa.generation, sa.assignee, wsDir, blockedPkg)

	m.refreshChildEligibilitySnapshot(ls)
	if m.lockHydrated(ls) != nil {
		return true
	}
	task = ls.aggregate.Task(sa.taskName)
	am = ls.aggregate.Member(sa.assignee)
	if task == nil || task.Status != TaskStatusActive || task.Generation != sa.generation || task.Assignee != sa.assignee ||
		!expected.Matches(am) || am.State == MemberStateKilled || am.State == MemberStateMCPDetached ||
		!am.WaitingExplicit || strings.TrimSpace(am.BlockedOnPkg) == "" {
		ls.mu.Unlock()
		return true
	}

	now := m.nowForLineage().UTC()
	authNow := m.verifyAuthorityNow()
	parkedKey := am.ParkedSince.UnixNano()

	// Visibility-boundary guard: atomically re-verify pinned task-lease authority
	// under ls.mu before waking on green or counting red build evidence.
	if !outcome.Deferred {
		if reErr := m.verifyInternalTaskLeaseAuthorityLocked(ls, task, am, sa.generation, outcome.Authority, wsDir, authNow); reErr != nil {
			outcome.Deferred = true
			outcome.DeferErr = fmt.Errorf("package recovery probe stale after execution: %w", reErr)
		}
	}

	if outcome.Deferred {
		detail := "scoped verification authority unavailable"
		if outcome.DeferErr != nil {
			detail = truncateText(outcome.DeferErr.Error(), 240)
		}
		reasonCode := pkgProbeDeferReason(outcome.DeferErr)
		evID := fmt.Sprintf("pkg-probe-deferred-%s-%d-%s-%d", sa.taskName, sa.generation, sa.assignee, parkedKey)
		if !ls.aggregate.HasAttentionID(evID) {
			deferMsg := fmt.Sprintf("Watchdog package recovery probe DEFERRED (`go build %s`) for parked @%s on task %q (%s): %s",
				blockedPkg, sa.assignee, sa.taskName, reasonCode, detail)
			_, _ = m.appendBoardLocked(ls, BoardEntry{
				Kind:     BoardKindSystem,
				Action:   "package_probe_deferred",
				Author:   RoleCoordinator,
				TaskName: sa.taskName,
				Text:     deferMsg,
				Meta: map[string]string{
					"member":         sa.assignee,
					"blocked_on_pkg": blockedPkg,
					"reason":         reasonCode,
					"detail":         detail,
				},
			})
			ls.aggregate.AppendAttention(AttentionEvent{
				ID:         evID,
				Timestamp:  now,
				MemberName: sa.assignee,
				TaskName:   sa.taskName,
				Kind:       "package_probe_deferred",
				Summary:    truncateText(deferMsg, 200),
				Detail:     detail,
				Pending:    true,
			})
			ls.aggregate.Touch(now)
			m.dirtySetMarkMemberAndMetaLocked(ls, sa.assignee)
			m.scheduleDirtyFlushLocked(ls)
		}
		ls.mu.Unlock()
		m.scheduleActiveConvsSync()
		return true
	}

	probeRes := outcome.Result
	if probeRes.Green {
		guard := ls.memberCursorGuardLocked(am, sa.taskName, am.Role == RoleVerifier)
		if !guard.Allowed {
			ls.mu.Unlock()
			return true
		}
		if _, pErr := ls.aggregate.RecordMemberPkgProbe(expected, now, false); pErr != nil {
			ls.mu.Unlock()
			return true
		}
		resumed, rErr := ls.aggregate.ResumeMemberForWorkGuarded(expected, true, now, guard)
		if rErr != nil {
			ls.mu.Unlock()
			return true
		}
		msg := fmt.Sprintf("Watchdog TTL probe confirmed `go build %s` is GREEN for parked @%s (task=%q)", blockedPkg, sa.assignee, sa.taskName)
		entry, _ := m.appendBoardLocked(ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "package_build_recovered",
			Author:   RoleCoordinator,
			Mentions: []string{sa.assignee},
			TaskName: sa.taskName,
			Text:     msg,
			Meta: map[string]string{
				"member":         sa.assignee,
				"blocked_on_pkg": blockedPkg,
				"receipt_hash":   probeRes.ReceiptHash,
				"probe":          "watchdog_ttl",
			},
		})
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         fmt.Sprintf("pkg-probe-green-%s-%d-%s-%d", sa.taskName, sa.generation, sa.assignee, parkedKey),
			Timestamp:  now,
			MemberName: sa.assignee,
			TaskName:   sa.taskName,
			Kind:       "package_build_recovered",
			Summary:    truncateText(msg, 180),
			Detail:     nonEmpty(probeRes.ReceiptHash, "green"),
		})
		ls.aggregate.Touch(now)
		m.dirtySetMarkMemberAndMetaLocked(ls, sa.assignee)
		m.scheduleDirtyFlushLocked(ls)
		convID := resumed.ConversationID
		ls.mu.Unlock()

		m.scheduleActiveConvsSync()
		if convID != "" && m.waker != nil {
			freshModel, ok := m.verifyWakeTargetEligibility(sa.swarmID, sa.assignee, convID, "", []string{sa.taskName}, nil)
			if !ok {
				return true
			}
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:      sa.swarmID,
				memberName:   sa.assignee,
				convID:       convID,
				modelEnum:    freshModel,
				seq:          entry.Seq,
				deliveryKey:  fmt.Sprintf("pkg-green-%s-%d", sanitizeTurnLoopToken(sa.assignee, 24), entry.Seq),
				reason:       fmt.Sprintf("package build recovered for %s (task %q)", blockedPkg, sa.taskName),
				actionPrompt: fmt.Sprintf("- [PACKAGE BUILD RECOVERED] Watchdog BuildBroker probe confirmed `go build %s` passed (receipt=%.12s). Resume active TaskLease %q and submit via `nex_work_report(swarm_id=%q, task_name=%q, ...)`.", blockedPkg, probeRes.ReceiptHash, sa.taskName, sa.swarmID, sa.taskName),
				urgent:       true,
				commitment:   true,
				freshStatus:  true,
			})
		}
		return true
	}

	updated, pErr := ls.aggregate.RecordMemberPkgProbe(expected, now, true)
	if pErr != nil {
		ls.mu.Unlock()
		return true
	}
	failures := updated.RedProbeFailures
	tail := truncateText(probeRes.StdoutTail, 240)
	if tail == "" && probeRes.Err != nil {
		tail = truncateText(probeRes.Err.Error(), 240)
	}
	failMsg := fmt.Sprintf("Watchdog BuildBroker probe #%d/%d FAILED (`go build %s` exit=%d) for parked @%s on task %q",
		failures, swarmruntime.MaxPkgProbeRedFailures, blockedPkg, probeRes.ExitCode, sa.assignee, sa.taskName)
	if tail != "" {
		failMsg += ": " + tail
	}
	failEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "package_probe_failed",
		Author:   RoleCoordinator,
		TaskName: sa.taskName,
		Text:     failMsg,
		Meta: map[string]string{
			"member":             sa.assignee,
			"blocked_on_pkg":     blockedPkg,
			"red_probe_failures": fmt.Sprintf("%d", failures),
			"exit_code":          fmt.Sprintf("%d", probeRes.ExitCode),
		},
	})
	m.dirtySetMarkMemberAndMetaLocked(ls, sa.assignee)

	if failures < swarmruntime.MaxPkgProbeRedFailures {
		m.scheduleDirtyFlushLocked(ls)
		ls.mu.Unlock()
		m.scheduleActiveConvsSync()
		return true
	}

	breakingPeer, breakingTask := identifyBreakingPeerLocked(ls, updated, blockedPkg, blockedTask)
	var wakes []wakeRequest
	mentions := []string{RoleCoordinator}
	var peerConvID, peerModel string
	if breakingPeer != "" {
		mentions = append(mentions, breakingPeer)
		if pm := ls.aggregate.Member(breakingPeer); pm != nil && pm.State != MemberStateKilled && pm.ConversationID != "" {
			if ls.memberCursorGuardLocked(pm, breakingTask, pm.Role == RoleVerifier).Allowed {
				peerConvID = pm.ConversationID
				peerModel = pm.ModelEnum
			}
		}
	}
	coordConvID := sa.coordConvID
	coordModel := sa.coordModel
	if cm := ls.aggregate.Member(RoleCoordinator); cm != nil && cm.State != MemberStateKilled {
		if coordConvID == "" {
			coordConvID = cm.ConversationID
		}
		if coordModel == "" {
			coordModel = cm.ModelEnum
		}
	}

	peerTag := "unknown"
	if breakingPeer != "" {
		peerTag = "@" + breakingPeer
	}
	escSummary := fmt.Sprintf("Blocked package %s failed %d red BuildBroker probes; @%s (task=%q) escalated to %s and @coordinator",
		blockedPkg, failures, sa.assignee, sa.taskName, peerTag)
	escDetail := failMsg
	evID := fmt.Sprintf("pkg-probe-escalate-%s-%d-%s-%d", sa.taskName, sa.generation, sa.assignee, parkedKey)
	alreadyRecorded := ls.aggregate.HasAttentionID(evID)
	escEntry, _ := m.appendBoardLocked(ls, BoardEntry{
		Kind:     BoardKindSystem,
		Action:   "package_probe_escalated",
		Author:   RoleCoordinator,
		Mentions: mentions,
		TaskName: sa.taskName,
		Text:     escSummary,
		Meta: map[string]string{
			"member":             sa.assignee,
			"blocked_on_pkg":     blockedPkg,
			"blocked_on_task":    blockedTask,
			"breaking_peer":      breakingPeer,
			"red_probe_failures": fmt.Sprintf("%d", failures),
		},
	})
	if !alreadyRecorded {
		ls.aggregate.AppendAttention(AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: sa.assignee,
			TaskName:   sa.taskName,
			Kind:       "package_probe_escalated",
			Summary:    truncateText(escSummary, 200),
			Detail:     escDetail,
			Pending:    true,
		})
	}
	ls.aggregate.Touch(now)
	m.dirtySetMarkMemberAndMetaLocked(ls, sa.assignee)
	m.scheduleDirtyFlushLocked(ls)
	ls.mu.Unlock()

	m.scheduleActiveConvsSync()
	if alreadyRecorded && fromEscalate {
		return true
	}
	seq := max(failEntry.Seq, escEntry.Seq)
	if peerConvID != "" && m.waker != nil {
		wakes = append(wakes, wakeRequest{
			swarmID:      sa.swarmID,
			memberName:   breakingPeer,
			convID:       peerConvID,
			modelEnum:    peerModel,
			seq:          seq,
			deliveryKey:  fmt.Sprintf("pkg-esc-%s-%d", sanitizeTurnLoopToken(breakingPeer, 24), seq),
			reason:       fmt.Sprintf("breaking package %s stalled @%s (%d red probes)", blockedPkg, sa.assignee, failures),
			actionPrompt: fmt.Sprintf("- [BREAKING PACKAGE BUILD ESCALATION] Parked teammate @%s (task %q) waited past MaxWaitSec and hit %d consecutive RED BuildBroker `go build %s` probes (blocking task=%q). Fix compilation in %s and verify via `nex_verify_run` or report status immediately. Output: %s", sa.assignee, sa.taskName, failures, blockedPkg, nonEmpty(breakingTask, "unknown"), blockedPkg, nonEmpty(tail, "exit non-zero")),
			urgent:       true,
			commitment:   true,
			freshStatus:  true,
		})
	}
	if coordConvID != "" && m.waker != nil {
		wakes = append(wakes, wakeRequest{
			swarmID:      sa.swarmID,
			memberName:   RoleCoordinator,
			convID:       coordConvID,
			modelEnum:    coordModel,
			seq:          seq,
			deliveryKey:  fmt.Sprintf("pkg-esc-coord-%d", seq),
			reason:       fmt.Sprintf("typed wait TTL expired with %d red BuildBroker probes on %s (@%s stalled)", failures, blockedPkg, sa.assignee),
			actionPrompt: fmt.Sprintf("- [TYPED WAIT ESCALATION] Worker @%s (task %q, gen=%d) waited past MaxWaitSec on BlockedOnPkg=%s with %d consecutive RED BuildBroker probes (breaking_peer=%s, blocked_on_task=%q). Repair/unblock %s or resolve/re-assign via `nex_task_resolve`. Output: %s", sa.assignee, sa.taskName, sa.generation, blockedPkg, failures, peerTag, nonEmpty(blockedTask, "none"), blockedPkg, nonEmpty(tail, "exit non-zero")),
			urgent:       true,
			commitment:   true,
			freshStatus:  true,
		})
	}
	if m.waker != nil {
		for _, wk := range m.filterEligibleWakeRequests(ls, wakes) {
			m.waker.ScheduleEvent(wk)
		}
	}
	return true
}

const maxWaitSecOverflowCap = math.MaxInt64 / int64(time.Second)

func isMemberMaxWaitExpired(mem *MemberRecord, now time.Time) bool {
	if mem == nil || !mem.WaitingExplicit || mem.State == MemberStateKilled || mem.State == MemberStateMCPDetached {
		return false
	}
	if mem.MaxWaitSec <= 0 || mem.ParkedSince.IsZero() {
		return false
	}
	if int64(mem.MaxWaitSec) > maxWaitSecOverflowCap {
		return false
	}
	return now.Sub(mem.ParkedSince) >= time.Duration(mem.MaxWaitSec)*time.Second
}

// sweepExpiredMaxWait enforces MaxWaitSec > 0 universally across ALL parked
// WaitingExplicit members (with or without blocked_on_pkg or an active lease)
// once now - ParkedSince >= MaxWaitSec. Before expiration, waits and any
// blocked_on_pkg probe policy are left untouched. At or after expiration, the
// TTL wake takes unconditional precedence over probe cooldown, failure-cap,
// and deferral gates.
func (m *Manager) sweepExpiredMaxWait(ctx context.Context) int {
	if m == nil || m.closing.Load() {
		return 0
	}
	if ctx != nil && ctx.Err() != nil {
		return 0
	}
	now := m.nowForLineage().UTC()
	m.mu.RLock()
	swarms := make([]*liveSwarm, 0, len(m.swarms))
	for _, ls := range m.swarms {
		if ls != nil && ls.active.Load() {
			swarms = append(swarms, ls)
		}
	}
	m.mu.RUnlock()

	type maxWaitCandidate struct {
		ls         *liveSwarm
		swarmID    string
		memberName string
	}
	var candidates []maxWaitCandidate

	for _, ls := range swarms {
		if m.rlockHydrated(ls) != nil {
			continue
		}
		if ls.aggregate.Status() != SwarmStatusActive || ls.aggregate.Paused() {
			ls.mu.RUnlock()
			continue
		}
		swarmID := ls.aggregate.SwarmID()
		for _, mem := range ls.aggregate.Members() {
			if !isMemberMaxWaitExpired(mem, now) {
				continue
			}
			parkedKey := mem.ParkedSince.UnixNano()
			evID := fmt.Sprintf("max-wait-expired-%s-%d", mem.Name, parkedKey)
			if !ls.aggregate.HasAttentionID(evID) {
				candidates = append(candidates, maxWaitCandidate{ls: ls, swarmID: swarmID, memberName: mem.Name})
			}
		}
		ls.mu.RUnlock()
	}

	woken := 0
	for _, cand := range candidates {
		if m.closing.Load() || (ctx != nil && ctx.Err() != nil) {
			break
		}
		m.refreshChildEligibilitySnapshot(cand.ls)
		if m.lockHydrated(cand.ls) != nil {
			continue
		}
		if !cand.ls.active.Load() || cand.ls.aggregate.Status() != SwarmStatusActive || cand.ls.aggregate.Paused() {
			cand.ls.mu.Unlock()
			continue
		}
		mem := cand.ls.aggregate.Member(cand.memberName)
		if !isMemberMaxWaitExpired(mem, now) {
			cand.ls.mu.Unlock()
			continue
		}
		memberName := mem.Name
		parkedKey := mem.ParkedSince.UnixNano()
		maxWaitSec := mem.MaxWaitSec
		blockedPkg := strings.TrimSpace(mem.BlockedOnPkg)
		evID := fmt.Sprintf("max-wait-expired-%s-%d", memberName, parkedKey)
		if cand.ls.aggregate.HasAttentionID(evID) {
			cand.ls.mu.Unlock()
			continue
		}
		activeTask := firstActiveTaskForMemberLocked(cand.ls, memberName)
		guard := cand.ls.memberCursorGuardLocked(mem, activeTask, mem.Role == RoleVerifier)
		resumed, rErr := cand.ls.aggregate.ResumeMemberForWorkGuarded(lifecycle.ObserveEnrollment(mem), true, now, guard)
		if rErr != nil {
			cand.ls.mu.Unlock()
			continue
		}
		msg := fmt.Sprintf("Wait TTL expired (max_wait_sec=%ds) for parked @%s", maxWaitSec, memberName)
		meta := map[string]string{
			"member":       memberName,
			"max_wait_sec": fmt.Sprintf("%d", maxWaitSec),
		}
		if blockedPkg != "" {
			msg += fmt.Sprintf(" (blocked_on_pkg=%s)", blockedPkg)
			meta["blocked_on_pkg"] = blockedPkg
		}
		entry, _ := m.appendBoardLocked(cand.ls, BoardEntry{
			Kind:     BoardKindSystem,
			Action:   "wait_ttl_expired",
			Author:   RoleCoordinator,
			Mentions: []string{memberName},
			TaskName: activeTask,
			Text:     msg,
			Meta:     meta,
		})
		cand.ls.aggregate.AppendAttention(AttentionEvent{
			ID:         evID,
			Timestamp:  now,
			MemberName: memberName,
			TaskName:   activeTask,
			Kind:       "wait_ttl_expired",
			Summary:    truncateText(msg, 180),
			Pending:    false,
		})
		cand.ls.aggregate.Touch(now)
		m.dirtySetMarkMemberAndMetaLocked(cand.ls, memberName)
		m.scheduleDirtyFlushLocked(cand.ls)
		convID := resumed.ConversationID
		eff := cand.ls.takePostUnlockEffectsLocked()
		cand.ls.mu.Unlock()
		m.runPostUnlockEffects(eff)
		m.scheduleActiveConvsSync()

		if convID != "" && m.waker != nil {
			var taskSlice []string
			if activeTask != "" {
				taskSlice = []string{activeTask}
			}
			freshModel, ok := m.verifyWakeTargetEligibility(cand.swarmID, memberName, convID, "", taskSlice, nil)
			if !ok {
				continue
			}
			actionPrompt := fmt.Sprintf("- [WAIT TTL EXPIRED] max_wait_sec=%ds elapsed while parked.", maxWaitSec)
			if blockedPkg != "" {
				actionPrompt = fmt.Sprintf("- [WAIT TTL EXPIRED] max_wait_sec=%ds elapsed while parked (blocked_on_pkg=%s).", maxWaitSec, blockedPkg)
			}
			if activeTask != "" {
				actionPrompt += fmt.Sprintf(" Check active TaskLease %q and continue or submit via `nex_work_report(swarm_id=%q, task_name=%q, ...)`.", activeTask, cand.swarmID, activeTask)
			} else {
				actionPrompt += fmt.Sprintf(" Check swarm status (`nex_swarm_status(swarm_id=%q)`) or `nex_task_claim(next_ready=true)`.", cand.swarmID)
			}
			m.waker.ScheduleEvent(wakeRequest{
				swarmID:      cand.swarmID,
				memberName:   memberName,
				convID:       convID,
				modelEnum:    freshModel,
				seq:          entry.Seq,
				deliveryKey:  fmt.Sprintf("maxwait-%s-%d", memberName, parkedKey),
				reason:       fmt.Sprintf("max_wait_sec (%ds) elapsed", maxWaitSec),
				actionPrompt: actionPrompt,
				urgent:       true,
				commitment:   true,
				freshStatus:  true,
			})
		}
		woken++
	}
	return woken
}

package replay

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/cogito"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/collective"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/evidence"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/runtime"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/supervisor"
)

// ExecutedRecord captures one actuator execution recorded by FakeStateProvider.
type ExecutedRecord struct {
	SwarmID    string
	DecisionID string
	Action     contract.Action
	Result     contract.ActionResult
}

// FakeStateProvider implements runtime.StateProvider, runtime.SwarmLister, and
// runtime.Actuator with deterministic, concurrency-safe live revision tracking
// and lost-reply reconciliation via LookupActionResult.
type FakeStateProvider struct {
	mu          sync.Mutex
	clock       *contract.FakeClock
	swarms      map[string]*runtime.LiveSwarmState
	poolSwarms  map[string][]runtime.SwarmTarget
	byActionKey map[string]contract.ActionResult
	execCounts  map[string]int
	executed    []ExecutedRecord
	lookupErr   error
	onExecute   func(swarmID, decisionID string, action contract.Action, state *runtime.LiveSwarmState) (contract.ActionResult, bool, error)
}

// NewFakeStateProvider creates a state provider and actuator backed by clk.
func NewFakeStateProvider(clk *contract.FakeClock) *FakeStateProvider {
	if clk == nil {
		clk = contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-replay-01")
	}
	return &FakeStateProvider{
		clock:       clk,
		swarms:      make(map[string]*runtime.LiveSwarmState),
		poolSwarms:  make(map[string][]runtime.SwarmTarget),
		byActionKey: make(map[string]contract.ActionResult),
		execCounts:  make(map[string]int),
	}
}

// SeedFromSnapshot initializes live state for snap.SwarmID from snap.
func (f *FakeStateProvider) SeedFromSnapshot(snap contract.DecisionSnapshot) {
	cl := snap.Clone()
	fr := cl.Frontier
	live := runtime.LiveSwarmState{
		SwarmID:         cl.SwarmID,
		RootSwarmID:     cl.RootSwarmID,
		PlanHead:        cl.PlanHead,
		WorkforceRev:    cl.WorkforceRev,
		DemandRev:       cl.DemandRev,
		PoolRev:         cl.PoolRev,
		CapabilityRev:   cl.CapabilityRev,
		QuotaRev:        cl.QuotaRev,
		Workforce:       cl.Workforce,
		Frontier:        &fr,
		TaskGenerations: cl.TaskGenerations,
		Pool:            cl.Pool,
		Quota:           cl.Quota,
		MemoryPin:       cl.MemoryPin,
	}
	f.SeedLiveState(live, cl.Pool.PoolID)
}

// SeedLiveState stores a deep copy of live and optionally binds it to poolID.
func (f *FakeStateProvider) SeedLiveState(live runtime.LiveSwarmState, poolID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := cloneLiveSwarmState(live)
	f.swarms[cp.SwarmID] = &cp
	if poolID != "" {
		f.registerPoolTargetLocked(poolID, runtime.SwarmTarget{
			SwarmID:     cp.SwarmID,
			RootSwarmID: cp.RootSwarmID,
		})
	}
}

// UpdateLiveState mutates the stored live state atomically under lock.
func (f *FakeStateProvider) UpdateLiveState(swarmID string, fn func(*runtime.LiveSwarmState)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.swarms[swarmID]
	if !ok {
		return fmt.Errorf("unknown swarm %q", swarmID)
	}
	fn(st)
	return nil
}

// SetLookupError configures LookupActionResult to return err (simulating an
// actuator lacking action-ID reconciliation).
func (f *FakeStateProvider) SetLookupError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lookupErr = err
}

// SetExecuteHook registers an optional intercept before default execution.
func (f *FakeStateProvider) SetExecuteHook(fn func(swarmID, decisionID string, action contract.Action, state *runtime.LiveSwarmState) (contract.ActionResult, bool, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onExecute = fn
}

func (f *FakeStateProvider) registerPoolTargetLocked(poolID string, target runtime.SwarmTarget) {
	for _, existing := range f.poolSwarms[poolID] {
		if existing.SwarmID == target.SwarmID {
			return
		}
	}
	f.poolSwarms[poolID] = append(f.poolSwarms[poolID], target)
}

func (f *FakeStateProvider) ReadSwarmState(_ context.Context, swarmID string) (runtime.LiveSwarmState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.swarms[swarmID]
	if !ok {
		return runtime.LiveSwarmState{}, fmt.Errorf("unknown swarm %q", swarmID)
	}
	return cloneLiveSwarmState(*st), nil
}

func (f *FakeStateProvider) ReadLiveRevisions(_ context.Context, swarmID string) (contract.LiveRevisionState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.swarms[swarmID]
	if !ok {
		return contract.LiveRevisionState{}, fmt.Errorf("unknown swarm %q", swarmID)
	}
	active := make(map[string]bool)
	if st.Frontier != nil {
		for _, al := range st.Frontier.ActiveLeases {
			active[al.TaskName] = true
		}
	}
	return contract.LiveRevisionState{
		PlanHead:        st.PlanHead,
		TaskGenerations: maps.Clone(st.TaskGenerations),
		ActiveLeases:    active,
		DemandRev:       st.DemandRev,
		WorkforceRev:    st.WorkforceRev,
		PoolRev:         st.PoolRev,
	}, nil
}

func (f *FakeStateProvider) ListSwarmsForPool(_ context.Context, poolID string) ([]runtime.SwarmTarget, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.poolSwarms[poolID]), nil
}

func (f *FakeStateProvider) ExecuteAction(_ context.Context, swarmID, decisionID string, action contract.Action) (contract.ActionResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.swarms[swarmID]
	if !ok {
		return contract.ActionResult{}, fmt.Errorf("unknown swarm %q", swarmID)
	}
	key := actionKey(swarmID, decisionID, action.ActionID)
	f.execCounts[key]++

	if f.onExecute != nil {
		res, handled, err := f.onExecute(swarmID, decisionID, action, st)
		if err != nil {
			return contract.ActionResult{}, err
		}
		if handled {
			f.byActionKey[key] = res
			f.executed = append(f.executed, ExecutedRecord{SwarmID: swarmID, DecisionID: decisionID, Action: action, Result: res})
			return res, nil
		}
	}

	now := f.clock.NowUTC()
	var addedPending int
	switch action.Kind {
	case contract.ActionWakeMember:
		woken := max(action.Params.ReuseIdleCount, len(action.Params.AssignTaskNames))
		if woken == 0 && action.Params.DeltaSlots > 0 {
			woken = action.Params.DeltaSlots
		}
		if woken == 0 {
			woken = 1
		}
		addedPending = woken
		if st.Workforce.Parked >= woken {
			st.Workforce.Parked -= woken
		}
		st.Workforce.Starting += woken
		st.Workforce.AdditionalOpenings = max(0, st.Workforce.AdditionalOpenings-woken)
		if st.Frontier != nil {
			st.Frontier.PendingLaunches += woken
		}
		st.WorkforceRev++
		st.DemandRev++
	case contract.ActionExpand:
		spawn := action.Params.SpawnBatchCount
		if spawn == 0 && action.Params.DeltaSlots > 0 {
			spawn = action.Params.DeltaSlots
		}
		addedPending = spawn
		st.Workforce.Starting += spawn
		st.Workforce.AdditionalOpenings = max(0, st.Workforce.AdditionalOpenings-spawn)
		if st.Frontier != nil {
			st.Frontier.PendingLaunches += spawn
		}
		st.WorkforceRev++
		st.DemandRev++
	case contract.ActionStartVerification:
		spawn := action.Params.SpawnBatchCount
		if spawn == 0 {
			spawn = len(action.Params.ReviewTaskNames)
		}
		if spawn == 0 {
			spawn = 1
		}
		addedPending = spawn
		st.Workforce.Starting += spawn
		st.Workforce.AdditionalOpenings = max(0, st.Workforce.AdditionalOpenings-spawn)
		if st.Frontier != nil {
			st.Frontier.PendingLaunches += spawn
		}
		st.WorkforceRev++
		st.DemandRev++
	case contract.ActionContract:
		st.Workforce.Desired = action.Params.TargetSlots
		st.WorkforceRev++
		st.DemandRev++
	case contract.ActionSplitTask:
		st.PlanHead = st.PlanHead + "-split"
	default:
		st.WorkforceRev++
	}

	pendingNow := 0
	if st.Frontier != nil {
		pendingNow = st.Frontier.PendingLaunches
	}
	res := contract.ActionResult{
		DecisionID:            decisionID,
		ActionID:              action.ActionID,
		Status:                contract.ApplyApplied,
		Reason:                contract.ReasonOK,
		ReceiptRef:            fmt.Sprintf("rcpt-%s-%d", action.Kind, len(f.executed)+1),
		ResultingPlanHead:     st.PlanHead,
		ResultingDemandRev:    st.DemandRev,
		ResultingWorkforceRev: st.WorkforceRev,
		PendingLaunchCount:    pendingNow,
		RecordedAt:            now,
	}
	if addedPending < 0 {
		res.PendingLaunchCount = 0
	}
	f.byActionKey[key] = res
	f.executed = append(f.executed, ExecutedRecord{SwarmID: swarmID, DecisionID: decisionID, Action: action, Result: res})
	return res, nil
}

func (f *FakeStateProvider) LookupActionResult(_ context.Context, swarmID, decisionID, actionID string) (contract.ActionResult, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return contract.ActionResult{}, false, f.lookupErr
	}
	res, ok := f.byActionKey[actionKey(swarmID, decisionID, actionID)]
	return res, ok, nil
}

// Executed returns a snapshot of all recorded action executions.
func (f *FakeStateProvider) Executed() []ExecutedRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.executed)
}

// ExecutionCount returns how many times ExecuteAction ran for (swarmID, decisionID, actionID).
func (f *FakeStateProvider) ExecutionCount(swarmID, decisionID, actionID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.execCounts[actionKey(swarmID, decisionID, actionID)]
}

// TotalPlannedStartsApplied sums WakeMember + Expand + StartVerification starts
// actually executed across all recorded actions for swarmID.
func (f *FakeStateProvider) TotalPlannedStartsApplied(swarmID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, rec := range f.executed {
		if swarmID != "" && rec.SwarmID != swarmID {
			continue
		}
		switch rec.Action.Kind {
		case contract.ActionWakeMember:
			n := max(rec.Action.Params.ReuseIdleCount, len(rec.Action.Params.AssignTaskNames))
			if n == 0 {
				n = rec.Action.Params.DeltaSlots
			}
			total += n
		case contract.ActionExpand:
			n := rec.Action.Params.SpawnBatchCount
			if n == 0 {
				n = rec.Action.Params.DeltaSlots
			}
			total += n
		case contract.ActionStartVerification:
			n := rec.Action.Params.SpawnBatchCount
			if n == 0 {
				n = len(rec.Action.Params.ReviewTaskNames)
			}
			total += n
		}
	}
	return total
}

func actionKey(swarmID, decisionID, actionID string) string {
	return swarmID + "|" + decisionID + "|" + actionID
}

func cloneLiveSwarmState(s runtime.LiveSwarmState) runtime.LiveSwarmState {
	cp := s
	if s.Frontier != nil {
		f := *s.Frontier
		f.ReadyTasks = slices.Clone(s.Frontier.ReadyTasks)
		f.EligibleReviews = slices.Clone(s.Frontier.EligibleReviews)
		f.BlockedTasks = slices.Clone(s.Frontier.BlockedTasks)
		f.ActiveLeases = slices.Clone(s.Frontier.ActiveLeases)
		f.SplitCandidates = slices.Clone(s.Frontier.SplitCandidates)
		cp.Frontier = &f
	}
	cp.TaskGenerations = maps.Clone(s.TaskGenerations)
	if s.MemoryPin != nil {
		pin := *s.MemoryPin
		cp.MemoryPin = &pin
	}
	if s.GraphState != nil {
		gs := s.GraphState.Clone()
		cp.GraphState = &gs
	}
	cp.CandidateSplits = slices.Clone(s.CandidateSplits)
	cp.CandidateMerges = slices.Clone(s.CandidateMerges)
	if s.ProfileContext != nil {
		pc := *s.ProfileContext
		pc.AvailableProfiles = slices.Clone(s.ProfileContext.AvailableProfiles)
		if s.ProfileContext.ObservedPeakUsage != nil {
			u := *s.ProfileContext.ObservedPeakUsage
			pc.ObservedPeakUsage = &u
		}
		cp.ProfileContext = &pc
	}
	return cp
}

// MakeStdProfile builds a zero-priced test/build ResourceProfile.
func MakeStdProfile(id string, cpuMilli, memMiB int64) contract.ResourceProfile {
	return contract.ResourceProfile{
		ProfileID:       id,
		ProfileRevision: 1,
		WorkClass:       contract.WorkClassTest,
		Vector:          contract.ResourceVector{CPUMilli: cpuMilli, MemoryMiB: memMiB},
		MaxRuntime:      5 * time.Minute,
		ZeroPriced:      true,
	}
}

// MakeLeaseAuth builds a valid AuthTaskLease CallerAuthority.
func MakeLeaseAuth(poolID, inc, runnerID, rootSwarm, swarmID, taskID, leaseID string) contract.CallerAuthority {
	return contract.CallerAuthority{
		PoolID:            poolID,
		PoolIncarnation:   inc,
		OperatorPrincipal: "principal-local",
		RunnerID:          runnerID,
		RootSwarmID:       rootSwarm,
		SwarmID:           swarmID,
		AuthKind:          contract.AuthTaskLease,
		TaskID:            taskID,
		LeaseID:           leaseID,
		LeaseGeneration:   1,
		ProtocolID:        "nexum/v2",
		WorkerID:          "worker-" + runnerID,
		GrantDigest:       strings.Repeat("c", 64),
	}
}

// MakeBoundedAuth builds a valid AuthBoundedLocalRun CallerAuthority.
func MakeBoundedAuth(poolID, inc, runnerID, rootSwarm, localRunID string, expires time.Time) contract.CallerAuthority {
	return contract.CallerAuthority{
		PoolID:            poolID,
		PoolIncarnation:   inc,
		OperatorPrincipal: "principal-local",
		RunnerID:          runnerID,
		RootSwarmID:       rootSwarm,
		SwarmID:           rootSwarm,
		AuthKind:          contract.AuthBoundedLocalRun,
		LocalRunID:        localRunID,
		RunExpiresAt:      expires,
		AuthorizedBy:      "operator-local",
		ScopeDigest:       strings.Repeat("d", 64),
	}
}

// MakeLeaseSpec builds a bounded leaseworker.Spec compatible with TestDoubleBackend.
func MakeLeaseSpec(workDir string, cpuPct int, memBytes int64, timeoutSec int) leaseworker.Spec {
	return leaseworker.Spec{
		Command:        []string{"/bin/true"},
		Workspace:      workDir,
		WriteDirs:      []string{"out"},
		CPUPercent:     cpuPct,
		MemoryBytes:    memBytes,
		TimeoutSeconds: timeoutSec,
	}
}

// MakeExecReq builds a validated ExecutionRequest bound to clk and prof.
func MakeExecReq(
	clk contract.Clock,
	auth contract.CallerAuthority,
	invID string,
	attempt uint64,
	prof contract.ResourceProfile,
	band contract.PriorityBand,
	depUnlock bool,
) (contract.ExecutionRequest, error) {
	return supervisor.NewExecutionRequest(supervisor.ExecutionRequestParams{
		Key: contract.ExecutionKey{
			Authority:    auth,
			InvocationID: invID,
			Attempt:      attempt,
		},
		Profile:             prof,
		RecipeDigest:        strings.Repeat("1", 64),
		InputSnapshotDigest: strings.Repeat("2", 64),
		PermittedScope:      "scope/workspace",
		PriorityBand:        band,
		DependencyUnlocking: depUnlock,
		StartWindow:         60 * time.Second,
		Clock:               clk,
	})
}

// MakeShortSocketPath allocates a short temp directory under os.TempDir() so
// AF_UNIX sun_path never exceeds 104–108 bytes. Callers MUST call cleanup().
func MakeShortSocketPath(prefix string) (sockPath string, cleanup func(), err error) {
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return "", nil, err
	}
	return filepath.Join(dir, "o.sock"), func() {
		_ = os.RemoveAll(dir)
	}, nil
}

// LegacyGateDouble records Revision 5 §8.4 cutover/rollback gate calls.
type LegacyGateDouble struct {
	mu           sync.Mutex
	Calls        []string
	PauseErr     error
	DrainErr     error
	RestoreErr   error
	RestoreCount int
}

func (g *LegacyGateDouble) PauseLegacyStarts(_ context.Context) error {
	g.mu.Lock()
	g.Calls = append(g.Calls, "pause")
	err := g.PauseErr
	g.mu.Unlock()
	return err
}

func (g *LegacyGateDouble) DrainAndVerifyEmpty(_ context.Context) error {
	g.mu.Lock()
	g.Calls = append(g.Calls, "drain")
	err := g.DrainErr
	g.mu.Unlock()
	return err
}

func (g *LegacyGateDouble) RestoreLegacyGate(_ context.Context) error {
	g.mu.Lock()
	g.Calls = append(g.Calls, "restore")
	g.RestoreCount++
	err := g.RestoreErr
	g.mu.Unlock()
	return err
}

func (g *LegacyGateDouble) SnapshotCalls() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.Calls)
}

// OpenWiredStack opens an integrated runtime.Service + admission.Coordinator
// sharing one EvidenceSink, FakeClock, TestDoubleBackend, and TurnObserver.
type WiredStack struct {
	WorkDir string
	Clock   *contract.FakeClock
	Backend *supervisor.TestDoubleBackend
	State   *FakeStateProvider
	Runtime *runtime.Service
	Coord   *admission.Coordinator
	sockDir func()
}

// Close releases Coordinator, runtime.Service, and any short UDS socket dir.
func (w *WiredStack) Close(ctx context.Context) {
	if w.Coord != nil {
		_ = w.Coord.Close(ctx)
	}
	if w.Runtime != nil {
		_ = w.Runtime.Close()
	}
	if w.sockDir != nil {
		w.sockDir()
	}
}

// OpenWiredStack constructs a unified Revision 5 pre-integration stack inside
// workDir (creating runtime.db and commons.db, plus optional UDS socket).
func OpenWiredStack(
	ctx context.Context,
	workDir string,
	poolID string,
	inc string,
	caps contract.ResourceVector,
	profiles map[string]contract.ResourceProfile,
	withUDS bool,
) (*WiredStack, error) {
	clk := contract.NewFakeClock(time.Date(2026, 12, 20, 6, 0, 0, 0, time.UTC), "boot-wired-1")
	state := NewFakeStateProvider(clk)
	evStore := evidence.NewStore(evidence.Config{
		MaxTurns:           512,
		MaxTimelinePoints:  1024,
		MaxMissedIntervals: 512,
		MaxOutcomes:        512,
		MaxReceipts:        512,
		MaxLatencySamples:  1024,
		Clock:              clk,
	})
	rtSvc, err := runtime.OpenService(ctx, runtime.Config{
		DBPath:        filepath.Join(workDir, "runtime.db"),
		StateProvider: state,
		Actuator:      state,
		SwarmLister:   state,
		Clock:         clk,
		Evidence:      evStore,
	})
	if err != nil {
		return nil, err
	}

	var sockPath string
	var cleanupSock func()
	if withUDS {
		sockPath, cleanupSock, err = MakeShortSocketPath("nrp-")
		if err != nil {
			_ = rtSvc.Close()
			return nil, err
		}
	}

	backend := supervisor.NewTestDoubleBackend(supervisor.TestDoubleFaults{})
	coord, _, err := admission.OpenAndCutover(ctx, admission.Config{
		DBPath:               filepath.Join(workDir, "commons.db"),
		SocketPath:           sockPath,
		PoolID:               poolID,
		PoolIncarnation:      inc,
		OperatorCaps:         caps,
		ParentLimits:         caps,
		EnforcementMode:      contract.EnforcementTestDouble,
		HostOS:               "linux",
		Clock:                clk,
		Backend:              backend,
		Profiles:             profiles,
		EvidenceSink:         rtSvc.Evidence(),
		TurnObserver:         rtSvc,
		StartWindow:          60 * time.Second,
		DrainTimeout:         5 * time.Second,
		RollbackDrainTimeout: 5 * time.Second,
	})
	if err != nil {
		_ = rtSvc.Close()
		if cleanupSock != nil {
			cleanupSock()
		}
		return nil, err
	}

	return &WiredStack{
		WorkDir: workDir,
		Clock:   clk,
		Backend: backend,
		State:   state,
		Runtime: rtSvc,
		Coord:   coord,
		sockDir: cleanupSock,
	}, nil
}

// Unused helper guard for static analyzers.
var _ = revision.DefaultMinSplitSpeedup
var _ = cogito.ModeDriver
var _ = collective.DefaultDeterministicPolicyVersion

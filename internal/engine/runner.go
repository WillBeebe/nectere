// Package engine orchestrates concurrent composable DAG runs backed by the
// embedded Nexum v3 ledger, Zero-HITL Coordinator supervisor, and Antigravity
// Language Server Connect API.
package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/notify"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Manager owns DAG run lifecycle, persistence, cancellation, and checkpoint resume.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type Manager struct {
	ls                  lsclient.API
	swarms              *swarm.Manager
	jevRunner           *decisions.ShadowRunner
	fallbackBucketCtrl  *swarm.BucketQuotaController
	fallbackCongestion  *swarm.CongestionLoader
	poolOwner           contract.PoolOwner
	poolClock           contract.Clock
	poolStateDirs       []string
	onChange            atomic.Pointer[func(runID, status string)]
	runWorker           func(context.Context, leaseworker.Spec, string, time.Time) (string, error)
	runWorkerWithGrant  func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error)
	runs                map[string]*RunState
	runIndex            map[string]runSummary
	coldCache           *coldRunLRU
	cancels             map[string]context.CancelFunc
	runLifetimes        map[string]int  // execution plus in-flight cancellation cleanup, guarded by mu
	observedWorkspaces  map[string]bool // Conspectus observation windows, guarded by mu
	pendingPersist      map[string]*RunState
	inFlightPersistSnap *RunState
	persistDone         chan struct{} // current writer's completion, guarded by mu
	dataDir             string
	inFlightPersistID   string
	vaultKey            []byte
	pendingOrder        []string
	pollInterval        time.Duration
	wg                  sync.WaitGroup
	mu                  sync.Mutex
	coordFallbackMu     sync.Mutex
	forceLLMGoalGate    bool
	persistActive       bool
	shuttingDown        bool
}

// SetChangeListener registers a lightweight non-blocking observer notified
// whenever a DAG run snapshot is persisted.
func (m *Manager) SetChangeListener(fn func(runID, status string)) {
	if m == nil {
		return
	}
	if fn == nil {
		m.onChange.Store(nil)
		return
	}
	m.onChange.Store(&fn)
}

// NewManager initializes the DAG run manager and loads prior persisted runs from dataDir.
func NewManager(ls lsclient.API, dataDir string) (*Manager, error) {
	if err := os.MkdirAll(filepath.Join(dataDir, "runs"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(dataDir, "nexum"), 0o700); err != nil {
		return nil, err
	}
	key, err := nexumledger.LoadOrCreateVaultKey(filepath.Join(dataDir, "vault.key"))
	if err != nil {
		return nil, err
	}
	m := &Manager{
		ls:             ls,
		runs:           make(map[string]*RunState),
		runIndex:       make(map[string]runSummary),
		coldCache:      newColdRunLRU(defaultColdRunCacheCap),
		cancels:        make(map[string]context.CancelFunc),
		runLifetimes:   make(map[string]int),
		pendingPersist: make(map[string]*RunState),
		dataDir:        dataDir,
		vaultKey:       key,
		pollInterval:   1200 * time.Millisecond,
	}
	m.loadExistingRuns()
	return m, nil
}

// SetPollInterval overrides the Coordinator watchdog interval (useful in tests).
func (m *Manager) SetPollInterval(d time.Duration) {
	if d > 0 {
		m.pollInterval = d
	}
}

// SetSwarmManager attaches the live Nexum Swarm manager so YAML DAG nodes with
// swarm_mode: nexum can coordinate and settle interactive Nexum Swarms cleanly.
func (m *Manager) SetSwarmManager(sm *swarm.Manager) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.swarms = sm
}

// SetJevRunner attaches an optional Jev shadow evaluation runner propagated to
// every new Supervisor created by this Manager.
func (m *Manager) SetJevRunner(r *decisions.ShadowRunner) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jevRunner = r
}

// SetPoolOwner attaches (or clears when owner == nil) the single-owner
// contract.PoolOwner (*commons.Service) used to gate lease_worker executions
// on this host.
func (m *Manager) SetPoolOwner(owner contract.PoolOwner) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poolOwner = owner
}

// PoolOwner returns the configured contract.PoolOwner, or nil.
func (m *Manager) PoolOwner() contract.PoolOwner {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.poolOwner
}

// SetPoolClock sets the monotonic host clock paired with PoolOwner for
// boot-scoped execution deadlines and scope empty evidence.
func (m *Manager) SetPoolClock(clk contract.Clock) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poolClock = clk
}

// PoolClock returns the configured pool clock, or nil.
func (m *Manager) PoolClock() contract.Clock {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.poolClock
}

// SetPoolStateDirs records external state directories owned by the configured
// PoolOwner that must remain disjoint from worker workspaces.
func (m *Manager) SetPoolStateDirs(dirs ...string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.poolStateDirs = slices.Clone(dirs)
}

// PoolStateDirs returns a copy of configured external pool state directories.
func (m *Manager) PoolStateDirs() []string {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.poolStateDirs)
}

// JevRunner returns the currently attached Jev shadow evaluation runner, if any.
func (m *Manager) JevRunner() *decisions.ShadowRunner {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.jevRunner
}

// SetForceLLMGoalGate forces LLM Goal-Gate re-judging even for Nexum Swarms whose
// cryptographic task/Accord proofs are complete (useful for strict custom rubrics or tests).
func (m *Manager) SetForceLLMGoalGate(force bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.forceLLMGoalGate = force
}

// WaitAll blocks until all active background DAG run goroutines and pending
// snapshot writes exit. Callers must stop concurrent StartRun/ResumeRun admission;
// Shutdown does that atomically before waiting.
func (m *Manager) WaitAll() {
	m.wg.Wait()
	m.FlushPersist()
}

// FlushPersist blocks until any asynchronously queued run snapshot writes have
// finished flushing to disk. Writes queued after this call's snapshot may be
// handled by a later writer; callers that need quiescence must close admission.
func (m *Manager) FlushPersist() {
	if m == nil {
		return
	}
	m.mu.Lock()
	done := m.persistDone
	m.mu.Unlock()
	if done != nil {
		<-done
	}
}

// Shutdown closes run admission, revokes active work, and waits for workers
// to finish their process-tree cleanup before the sidecar exits.
func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	m.shuttingDown = true
	for _, cancel := range m.cancels {
		cancel()
	}
	m.mu.Unlock()
	done := make(chan struct{})
	go func() {
		m.WaitAll()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StartRun creates a new DAG run backed by a fresh encrypted Nexum ledger and launches
// asynchronous execution.
func (m *Manager) StartRun(ctx context.Context, plan *schema.ValidatedPlan, suppliedInputs map[string]string, workspaceURIs []string) (*RunState, error) {
	resolvedInputs, err := schema.ResolveInputs(plan.Pipeline, suppliedInputs)
	if err != nil {
		return nil, err
	}
	runID := newRunID()
	now := time.Now().UTC()

	effectivePlan := plan
	requiresLS := slices.ContainsFunc(plan.Pipeline.Nodes, func(n schema.NodeSpec) bool { return n.LeaseWorker == "" })
	if requiresLS && m.ls == nil {
		return nil, fmt.Errorf("pipeline %q includes agent nodes and requires a language server client", plan.Pipeline.Name)
	}
	var coordErr error
	var coordEnum string
	needCoord := requiresLS && (plan.Pipeline.Coordinator.IsEnabled() || strings.TrimSpace(plan.Pipeline.Coordinator.Model) != "")

	type nodeModelResolveResult struct {
		res  lsclient.ResolvedModel
		note string
		err  error
	}
	nodeResults := make([]nodeModelResolveResult, len(plan.Pipeline.Nodes))
	var resolveWG sync.WaitGroup
	resolveSem := make(chan struct{}, 8)

	if needCoord {
		coordReq := nonEmpty(plan.Pipeline.Coordinator.Model, schema.DefaultCoordinatorModel)
		resolveWG.Add(1)
		go func() {
			defer resolveWG.Done()
			select {
			case resolveSem <- struct{}{}:
				defer func() { <-resolveSem }()
			case <-ctx.Done():
				coordErr = ctx.Err()
				return
			}
			coordRes, _, err := m.resolveModelWithCascade(ctx, coordReq, swarm.RoleCoordinator, 0, "", "")
			if err != nil {
				coordErr = err
				return
			}
			coordEnum = coordRes.Enum
		}()
	}

	for i, n := range plan.Pipeline.Nodes {
		if strings.TrimSpace(n.Model) == "" {
			continue
		}
		idx := i
		nodeSpec := n
		resolveWG.Add(1)
		go func() {
			defer resolveWG.Done()
			select {
			case resolveSem <- struct{}{}:
				defer func() { <-resolveSem }()
			case <-ctx.Done():
				nodeResults[idx].err = ctx.Err()
				return
			}
			res, note, err := m.resolveModelWithCascadeQuota(ctx, nodeSpec.Model, m.roleForNode(nodeSpec), m.quotaClassForNode(nodeSpec), 0, "", "")
			nodeResults[idx] = nodeModelResolveResult{res: res, note: note, err: err}
		}()
	}
	resolveWG.Wait()

	if coordErr != nil {
		return nil, fmt.Errorf("coordinator model resolution failed: %w", coordErr)
	}
	if coordEnum != "" && coordEnum != plan.Pipeline.Coordinator.Model {
		cloned := *plan
		cloned.Pipeline.Coordinator.Model = coordEnum
		effectivePlan = &cloned
	}

	nodes := make(map[string]*NodeRunState, len(effectivePlan.Pipeline.Nodes))
	for i, n := range effectivePlan.Pipeline.Nodes {
		ns := &NodeRunState{
			ID:             n.ID,
			Name:           n.Name,
			Agent:          n.Agent,
			LeaseWorker:    n.LeaseWorker,
			SessionMode:    n.SessionMode,
			SessionFrom:    n.SessionFrom,
			Swarm:          n.Swarm,
			SwarmMode:      n.SwarmMode,
			ModelRequested: n.Model,
			Status:         NodeStatusPending,
		}
		if strings.TrimSpace(n.Model) != "" {
			r := nodeResults[i]
			if r.err != nil {
				return nil, fmt.Errorf("node %q model resolution failed: %w", n.ID, r.err)
			}
			ns.ModelEnum = r.res.Enum
			ns.ModelLabel = r.res.Label
			ns.ModelWarning = joinModelNotes(r.res.Warning, r.note)
		}
		nodes[n.ID] = ns
	}
	gates := make(map[string]*GateRunState, len(effectivePlan.Pipeline.Gates))
	for _, g := range effectivePlan.Pipeline.Gates {
		gates[g.ID] = &GateRunState{ID: g.ID, Status: "pending"}
	}

	st := &RunState{
		Evidence:            &RunEvidence{},
		RunID:               runID,
		PipelineName:        effectivePlan.Pipeline.Name,
		PipelineDescription: effectivePlan.Pipeline.Description,
		Pipeline:            clonePipeline(effectivePlan.Pipeline),
		Layers:              effectivePlan.Layers,
		Inputs:              resolvedInputs,
		WorkspaceURIs:       slices.Clone(workspaceURIs),
		Status:              RunStatusRunning,
		Nodes:               nodes,
		Gates:               gates,
		CreatedAt:           now,
		UpdatedAt:           now,
	}

	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return nil, errors.New("DAG manager is shutting down")
	}
	m.runs[runID] = st
	if m.runIndex == nil {
		m.runIndex = make(map[string]runSummary)
	}
	m.runIndex[runID] = summarizeRunState(st)
	runCtx, cancel := context.WithCancel(context.Background())
	m.cancels[runID] = cancel
	m.runLifetimes[runID]++
	m.persistLocked(st)
	snap := cloneRunState(st)
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		defer m.releaseRunLifetime(runID)
		m.executeRun(runCtx, effectivePlan, runID)
	}()
	return snap, nil
}

// ResumeRun re-executes failed, cancelled, or pending nodes of a prior run while
// preserving completed upstream outputs, conversation IDs, and Nexum digests.
func (m *Manager) ResumeRun(ctx context.Context, runID string) (*RunState, error) {
	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return nil, errors.New("DAG manager is shutting down")
	}
	st, ok := m.runs[runID]
	var needDiskLoad bool
	if !ok {
		if p, pOK := m.pendingPersist[runID]; pOK {
			st, ok = cloneRunState(p), true
		} else if m.inFlightPersistID == runID && m.inFlightPersistSnap != nil {
			st, ok = cloneRunState(m.inFlightPersistSnap), true
		} else if c, cOK := m.coldCache.get(runID); cOK {
			st, ok = c, true
		} else if _, indexed := m.runIndex[runID]; indexed {
			needDiskLoad = true
		}
	}
	m.mu.Unlock()

	var diskLoaded *RunState
	if needDiskLoad {
		var lOK bool
		diskLoaded, lOK = m.loadColdRunFromDisk(runID)
		if !lOK {
			return nil, fmt.Errorf("run %q not found", runID)
		}
	}

	m.mu.Lock()
	if m.shuttingDown {
		m.mu.Unlock()
		return nil, errors.New("DAG manager is shutting down")
	}
	if r, active := m.runs[runID]; active {
		st, ok = r, true
	} else if !ok {
		if p, pOK := m.pendingPersist[runID]; pOK {
			st, ok = cloneRunState(p), true
		} else if m.inFlightPersistID == runID && m.inFlightPersistSnap != nil {
			st, ok = cloneRunState(m.inFlightPersistSnap), true
		} else if c, cOK := m.coldCache.get(runID); cOK {
			st, ok = c, true
		} else if diskLoaded != nil {
			st, ok = diskLoaded, true
		}
	}
	if !ok {
		m.mu.Unlock()
		return nil, fmt.Errorf("run %q not found", runID)
	}
	if st.Status == RunStatusRunning || st.Status == RunStatusCancelling {
		m.mu.Unlock()
		return nil, fmt.Errorf("run %q is already running", runID)
	}
	if m.runLifetimes[runID] > 0 || m.pendingPersist[runID] != nil || m.inFlightPersistID == runID {
		m.mu.Unlock()
		return nil, fmt.Errorf("run %q is still finishing execution or cancellation cleanup", runID)
	}
	m.verifyEvidence(st)
	plan, err := schema.Validate(st.Pipeline)
	if err != nil {
		m.mu.Unlock()
		return nil, fmt.Errorf("revalidate stored pipeline: %w", err)
	}
	if m.ls == nil {
		for _, node := range plan.Pipeline.Nodes {
			if node.LeaseWorker == "" && st.Nodes[node.ID].Status != NodeStatusCompleted {
				m.mu.Unlock()
				return nil, fmt.Errorf("resuming agent node %q requires a language server client", node.ID)
			}
		}
	}
	m.coldCache.remove(runID)
	m.runs[runID] = st
	st.Status = RunStatusRunning
	st.Error = ""
	st.FinishedAt = nil
	st.UpdatedAt = time.Now().UTC()
	for _, n := range st.Nodes {
		if n.Status == NodeStatusFailed || n.Status == NodeStatusCancelled || n.Status == NodeStatusSkipped {
			if n.StartedAt != nil || n.FinishedAt != nil {
				n.Previous = append(n.Previous, n.interval())
			}
			n.Status = NodeStatusPending
			n.Error = ""
			n.Outcome = ""
			n.StartedAt = nil
			n.FinishedAt = nil
			if n.LeaseWorker != "" {
				n.Finalized, n.WorkerReceipt = nil, nil
				n.WorkerGrantDigest, n.NexumHead, n.HandoffDigest = "", "", ""
				n.FabricaReservationID, n.FabricaTranscriptDigest = "", ""
				n.NexumTaskID, n.NexumProtocolID = "", ""
				n.Output, n.Assessment = "", ""
				n.Attempts = 0
			}
		}
	}
	for id := range st.Gates {
		// Each resumed run opens a new goal namespace. Replay its resolutions
		// with the reanchored voters before claiming tasks gated on that goal.
		st.Gates[id] = &GateRunState{ID: id, Status: "pending"}
	}
	if m.runIndex == nil {
		m.runIndex = make(map[string]runSummary)
	}
	m.runIndex[runID] = summarizeRunState(st)
	runCtx, cancel := context.WithCancel(context.Background())
	m.cancels[runID] = cancel
	m.runLifetimes[runID]++
	m.persistLocked(st)
	snap := cloneRunState(st)
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		defer m.releaseRunLifetime(runID)
		m.executeRun(runCtx, plan, runID)
	}()
	return snap, nil
}

// CancelRun cancels an active run and best-effort cancels running Antigravity conversations.
func (m *Manager) CancelRun(runID string) error {
	m.mu.Lock()
	st, ok := m.runs[runID]
	if !ok {
		_, indexed := m.runIndex[runID]
		m.mu.Unlock()
		if indexed {
			return nil
		}
		return fmt.Errorf("run %q not found", runID)
	}
	cancel := m.cancels[runID]
	var activeConvs []string
	for _, n := range st.Nodes {
		if n.Status == NodeStatusRunning && n.ConversationID != "" {
			activeConvs = append(activeConvs, n.ConversationID)
		}
	}
	if st.Status == RunStatusRunning {
		st.Status = RunStatusCancelling
		st.UpdatedAt = time.Now().UTC()
		if m.runIndex != nil {
			m.runIndex[runID] = summarizeRunState(st)
		}
		m.persistLocked(st)
	}
	// A cancelled node can finish before the host cancellation RPC returns.
	// Keep resume fenced until those RPCs can no longer cancel a reused session.
	m.runLifetimes[runID]++
	m.mu.Unlock()
	defer m.releaseRunLifetime(runID)

	if cancel != nil {
		cancel()
	}
	for _, cid := range activeConvs {
		cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = m.ls.CancelCascadeInvocation(cCtx, cid, true)
		cCancel()
	}
	return nil
}

func (m *Manager) releaseRunLifetime(runID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.runLifetimes[runID] <= 1 {
		delete(m.runLifetimes, runID)
	} else {
		m.runLifetimes[runID]--
	}
}

func (m *Manager) executeRun(ctx context.Context, plan *schema.ValidatedPlan, runID string) {
	m.mu.Lock()
	st := m.runs[runID]
	inputs := st.Inputs
	wsURIs := slices.Clone(st.WorkspaceURIs)
	m.mu.Unlock()

	// Open encrypted Nexum v3 ledger for this run.
	ledgerRunKey := runID
	if st.NexumGoalID != "" {
		// On resume, open a fresh ledger namespace so immutable PlanRevisions don't collide on nonces.
		ledgerRunKey = runID + "-resume-" + newRunID()
	}
	ledger, err := nexumledger.OpenRunLedger(
		filepath.Join(m.dataDir, "nexum"),
		ledgerRunKey,
		plan.Pipeline.Description,
		fmt.Sprintf("pipeline=%s permission_policy=%s", plan.Pipeline.Name, plan.Pipeline.Coordinator.PermissionPolicy),
		"Verify all node handoffs via ProtocolV3 and AccordGates",
		m.vaultKey,
	)
	if err != nil {
		m.finishRun(runID, RunStatusFailed, fmt.Sprintf("open nexum ledger: %v", err))
		return
	}
	defer func() { _ = ledger.Close() }()

	m.mu.Lock()
	st.NexumGoalID = ledger.GoalID()
	st.NexumPlanHead = ledger.PlanHead()
	if m.runIndex != nil {
		m.runIndex[runID] = summarizeRunState(st)
	}
	m.persistLocked(st)
	jevRunner := m.jevRunner
	m.mu.Unlock()

	// Re-anchor already-completed upstream nodes on Resume so downstream TaskDependency pins stay valid.
	if err := m.rehydrateCompletedIntoLedger(ctx, runID, plan, ledger); err != nil {
		if ctx.Err() != nil {
			m.finishRun(runID, RunStatusCancelled, ctx.Err().Error())
		} else {
			m.finishRun(runID, RunStatusFailed, fmt.Sprintf("verify checkpoint: %v", err))
		}
		return
	}

	sup := coordinator.NewSupervisor(
		m.ls,
		plan.Pipeline.Coordinator,
		runID,
		plan.Pipeline.Name,
		nonEmpty(plan.Pipeline.Description, plan.Pipeline.Name),
		wsURIs,
		func(ev coordinator.Event) {
			m.mu.Lock()
			st := m.runs[runID]
			st.Events = append(st.Events, ev)
			if cid := ev.ConversationID; cid != "" {
				st.UpdatedAt = time.Now().UTC()
			}
			m.persistLocked(st)
			m.mu.Unlock()
		},
	)
	sup.SetPollInterval(m.pollInterval)
	sup.SetJevRunner(jevRunner)

	maxConc := plan.Pipeline.Defaults.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 4
	}
	sem := make(chan struct{}, maxConc)
	wakeCh := make(chan struct{}, len(plan.Pipeline.Nodes)*2+4)
	signalWake := func() {
		select {
		case wakeCh <- struct{}{}:
		default:
		}
	}

	inFlight := 0
	var runErr string
	var inFlightMu sync.Mutex
	failFastTriggered := false

	for {
		// 1. Evaluate any pending Nexum AccordGates whose voters are all finished.
		m.tryResolveGates(runID, plan, ledger)

		// 2. Determine which pending nodes are ready, blocked-impossible (skip), or still waiting.
		var toLaunch []schema.NodeSpec
		pendingCount := 0
		m.mu.Lock()
		for _, id := range plan.TopoOrder {
			ns := st.Nodes[id]
			if ns.Status != NodeStatusPending {
				continue
			}
			if ctx.Err() != nil || failFastTriggered {
				st.finishPendingNode(ns, NodeStatusCancelled)
				continue
			}
			spec := plan.NodesByID[id]
			readyState := m.evaluateReadinessLocked(st, spec)
			switch readyState {
			case "ready":
				// Check optional `condition:` expression before launching.
				if strings.TrimSpace(spec.Condition) != "" {
					tmplCtx := m.buildTemplateContextLocked(st, inputs)
					condOK, condErr := schema.EvaluateCondition(spec.Condition, tmplCtx)
					if condErr != nil {
						st.finishPendingNode(ns, NodeStatusFailed)
						ns.Error = fmt.Sprintf("condition evaluation error: %v", condErr)
						if spec.OnFailure == schema.OnFailureFailFast {
							failFastTriggered = true
							runErr = ns.Error
						}
						continue
					}
					if !condOK {
						st.finishPendingNode(ns, NodeStatusSkipped)
						ns.Assessment = "skipped: condition evaluated to false (" + spec.Condition + ")"
						continue
					}
				}
				now := time.Now().UTC()
				ns.Status = NodeStatusRunning
				ns.StartedAt = &now
				toLaunch = append(toLaunch, spec)
			case "impossible":
				st.finishPendingNode(ns, NodeStatusSkipped)
				ns.Assessment = "skipped: upstream outcome or AccordGate branch not selected"
			case "waiting":
				pendingCount++
			}
		}
		m.persistLocked(st)
		m.mu.Unlock()

		for _, spec := range toLaunch {
			inFlightMu.Lock()
			inFlight++
			inFlightMu.Unlock()

			go func(node schema.NodeSpec) {
				sem <- struct{}{}
				defer func() {
					<-sem
					inFlightMu.Lock()
					inFlight--
					inFlightMu.Unlock()
					signalWake()
				}()

				err := m.runSingleNode(ctx, runID, plan, node, inputs, wsURIs, ledger, sup)
				if err != nil {
					m.mu.Lock()
					if node.OnFailure == schema.OnFailureFailFast && ctx.Err() == nil {
						failFastTriggered = true
						if runErr == "" {
							runErr = fmt.Sprintf("node %q failed: %v", node.ID, err)
						}
					}
					m.mu.Unlock()
				}
			}(spec)
		}

		inFlightMu.Lock()
		active := inFlight
		inFlightMu.Unlock()

		if active == 0 && len(toLaunch) == 0 {
			if pendingCount == 0 {
				break
			}
			// Re-check gates one more time before concluding deadlock/skip.
			if m.tryResolveGates(runID, plan, ledger) {
				continue
			}
			// Any remaining pending nodes have unsatisfiable deps (e.g. deadlocked gate).
			m.mu.Lock()
			for _, id := range plan.TopoOrder {
				if st.Nodes[id].Status == NodeStatusPending {
					st.finishPendingNode(st.Nodes[id], NodeStatusSkipped)
					st.Nodes[id].Assessment = "skipped: upstream dependencies or AccordGate did not unlock"
				}
			}
			m.persistLocked(st)
			m.mu.Unlock()
			break
		}

		select {
		case <-wakeCh:
		case <-ctx.Done():
			// Wait for in-flight goroutines to notice cancellation and exit cleanly.
			time.Sleep(30 * time.Millisecond)
		}
	}

	// Capture final coordinator conv ID & Nexum plan head.
	m.mu.Lock()
	if ccid := sup.CoordinatorConversationID(); ccid != "" {
		st.CoordinatorConvID = ccid
	}
	st.NexumPlanHead = ledger.PlanHead()
	m.checkpoint(st, m.forceLLMGoalGate)
	m.mu.Unlock()

	finalStatus := RunStatusCompleted
	if ctx.Err() != nil {
		finalStatus = RunStatusCancelled
		if runErr == "" {
			runErr = "cancelled by user"
		}
	} else if runErr != "" {
		finalStatus = RunStatusFailed
	} else {
		// Check if any node failed even under on_failure=continue.
		m.mu.Lock()
		for _, n := range st.Nodes {
			if n.Status == NodeStatusFailed {
				finalStatus = RunStatusFailed
				if runErr == "" {
					runErr = fmt.Sprintf("node %q failed: %s", n.ID, n.Error)
				}
			}
		}
		m.mu.Unlock()
	}

	m.finishRun(runID, finalStatus, runErr)
}

// The scheduler can settle a node before it ever starts a worker. Record
// when the decision happened and leave StartedAt unset.
func (st *RunState) finishPendingNode(node *NodeRunState, status string) {
	now := time.Now().UTC()
	node.Status = status
	node.FinishedAt = &now
	st.UpdatedAt = now
}

func (m *Manager) finishRun(runID, status, errMsg string) {
	now := time.Now().UTC()
	var notifySpec schema.NotifySpec
	var summary string
	var tmplCtx schema.NodeTemplateContext
	var wantNotify bool

	m.mu.Lock()
	st := m.runs[runID]
	st.Status = status
	delete(m.cancels, runID)
	st.Error = errMsg
	st.FinishedAt = &now
	st.UpdatedAt = now
	notifySpec = st.Pipeline.Notify
	wantNotify = strings.TrimSpace(notifySpec.ComlinkContact) != "" &&
		((status == RunStatusCompleted && notifySpec.OnComplete) ||
			((status == RunStatusFailed || status == RunStatusCancelled) && notifySpec.OnFailure))
	if wantNotify {
		tmplCtx = m.buildTemplateContextLocked(st, st.Inputs)
		summary = formatRunSummary(st)
	}
	if m.runIndex == nil {
		m.runIndex = make(map[string]runSummary)
	}
	m.runIndex[runID] = summarizeRunState(st)
	m.persistLocked(st)
	m.mu.Unlock()

	if wantNotify {
		contact := strings.TrimSpace(schema.RenderTemplate(notifySpec.ComlinkContact, tmplCtx))
		if contact != "" {
			if err := notify.SendComlink(context.Background(), contact, summary); err != nil {
				m.mu.Lock()
				st.NotifyStatus = "comlink notify warning: " + err.Error()
				m.runIndex[runID] = summarizeRunState(st)
				m.persistLocked(st)
				m.mu.Unlock()
			} else {
				m.mu.Lock()
				st.NotifyStatus = "notified " + contact
				m.runIndex[runID] = summarizeRunState(st)
				m.persistLocked(st)
				m.mu.Unlock()
			}
		}
	}
	// Flush terminal persistence via channel-backed FlushPersist (safe concurrently
	// with active persistLocked calls) before retiring out of hot RAM so ResumeRun
	// cannot overlap terminal persistence and disk state is durable before LRU eviction.
	m.FlushPersist()
	if m.dataDir != "" && isTerminalRunStatus(status) {
		m.mu.Lock()
		if m.runs[runID] == st && isTerminalRunStatus(st.Status) {
			delete(m.runs, runID)
			m.runIndex[runID] = summarizeRunState(st)
			m.ensureColdCacheLocked().put(st)
		}
		m.mu.Unlock()
	}
}

func (m *Manager) evaluateReadinessLocked(st *RunState, spec schema.NodeSpec) string {
	for _, dep := range spec.DependsOn {
		up := st.Nodes[dep.Node]
		if up == nil {
			return "impossible"
		}
		switch up.Status {
		case NodeStatusPending, NodeStatusRunning:
			return "waiting"
		case NodeStatusCancelled:
			return "impossible"
		case NodeStatusSkipped:
			if dep.Outcome != schema.OutcomeAny {
				return "impossible"
			}
		case NodeStatusFailed:
			matchesWorkerReceipt := up.LeaseWorker != "" && up.Finalized != nil && dep.Outcome == up.Outcome
			if dep.Outcome != schema.OutcomeAny && !matchesWorkerReceipt {
				return "impossible"
			}
		case NodeStatusCompleted:
			if dep.Outcome != schema.OutcomeAny && up.Outcome != dep.Outcome {
				return "impossible"
			}
		}
	}
	for _, gd := range spec.GateDependencies {
		gs := st.Gates[gd.Gate]
		if gs == nil {
			return "impossible"
		}
		if gs.Status == "pending" {
			return "waiting"
		}
		if gs.Status != "resolved" {
			return "impossible"
		}
		if gd.RequiredPhase != "" && gs.Phase != gd.RequiredPhase {
			return "impossible"
		}
		if gd.RequiredPhase == "decided" && gd.Option != "" && gs.WinningOption != gd.Option {
			return "impossible"
		}
	}
	return "ready"
}

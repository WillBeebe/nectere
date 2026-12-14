// Package engine orchestrates concurrent composable DAG runs backed by the
// embedded Nexum v2.3.1 ledger, Zero-HITL Coordinator supervisor, and Antigravity
// Language Server Connect API.
package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/coordinator"
	"github.com/WillBeebe/nectere/internal/decisions"
	"github.com/WillBeebe/nectere/internal/fabricaadmit"
	"github.com/WillBeebe/nectere/internal/leaseworker"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/nexumledger"
	"github.com/WillBeebe/nectere/internal/notify"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	RunStatusPending    = "pending"
	RunStatusRunning    = "running"
	RunStatusCompleted  = "completed"
	RunStatusFailed     = "failed"
	RunStatusCancelled  = "cancelled"
	RunStatusCancelling = "cancelling"

	NodeStatusPending   = "pending"
	NodeStatusRunning   = "running"
	NodeStatusCompleted = "completed"
	NodeStatusFailed    = "failed"
	NodeStatusSkipped   = "skipped"
	NodeStatusCancelled = "cancelled"
)

// NodeRunState holds durable live state, Nexum receipt pointers, and outputs for one DAG node.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type NodeRunState struct {
	StartedAt               *time.Time                 `json:"started_at,omitempty"`
	FinishedAt              *time.Time                 `json:"finished_at,omitempty"`
	Finalized               *nexumledger.FinalizedNode `json:"finalized,omitempty"`
	WorkerReceipt           *nexumledger.FinalizedNode `json:"worker_receipt,omitempty"` // original handoff retained across resume
	ID                      string                     `json:"id"`
	Name                    string                     `json:"name"`
	Agent                   string                     `json:"agent"`
	LeaseWorker             string                     `json:"lease_worker,omitempty"`
	WorkerGrantDigest       string                     `json:"worker_grant_digest,omitempty"`
	FabricaReservationID    string                     `json:"fabrica_reservation_id,omitempty"`
	FabricaTranscriptDigest string                     `json:"fabrica_transcript_digest,omitempty"`
	SessionMode             string                     `json:"session_mode"`
	SessionFrom             string                     `json:"session_from,omitempty"`
	SwarmMode               string                     `json:"swarm_mode,omitempty"`
	NexumSwarmID            string                     `json:"nexum_swarm_id,omitempty"`
	ModelRequested          string                     `json:"model_requested,omitempty"`
	ModelEnum               string                     `json:"model_enum,omitempty"`
	ModelLabel              string                     `json:"model_label,omitempty"`
	ModelWarning            string                     `json:"model_warning,omitempty"`
	Status                  string                     `json:"status"`
	Outcome                 string                     `json:"outcome,omitempty"` // accepted | incomplete | rejected
	ConversationID          string                     `json:"conversation_id,omitempty"`
	Output                  string                     `json:"output,omitempty"`
	Assessment              string                     `json:"assessment,omitempty"`
	Error                   string                     `json:"error,omitempty"`
	NexumTaskID             string                     `json:"nexum_task_id,omitempty"`
	NexumProtocolID         string                     `json:"nexum_protocol_id,omitempty"`
	NexumHead               string                     `json:"nexum_head,omitempty"`
	HandoffDigest           string                     `json:"handoff_digest,omitempty"`
	Turns                   int                        `json:"turns,omitempty"`
	QuestionsAnswered       int                        `json:"questions_answered,omitempty"`
	PermissionsSolved       int                        `json:"permissions_solved,omitempty"`
	Attempts                int                        `json:"attempts,omitempty"`
	EndStepIndex            int32                      `json:"end_step_index,omitempty"`
	Swarm                   bool                       `json:"swarm"`
}

// GateRunState records the verified Nexum AccordGate resolution for a pipeline gate.
// Pointer-containing fields are ordered so trailing slice metadata sits outside GC ptrdata.
type GateRunState struct {
	Resolution    *nex.GateResolution      `json:"resolution,omitempty"`
	ID            string                   `json:"id"`
	Status        string                   `json:"status"` // pending | resolved | failed
	Phase         string                   `json:"phase,omitempty"`
	WinningOption string                   `json:"winning_option,omitempty"`
	AccordID      string                   `json:"accord_id,omitempty"`
	OutcomeHash   string                   `json:"outcome_hash,omitempty"`
	Error         string                   `json:"error,omitempty"`
	Votes         []nexumledger.AccordVote `json:"votes,omitempty"`
}

// RunState is the complete persisted snapshot of one DAG run.
// Pointer-containing fields are ordered before trailing scalar/time fields to minimize GC ptrdata.
type RunState struct {
	FinishedAt          *time.Time               `json:"finished_at,omitempty"`
	Nodes               map[string]*NodeRunState `json:"nodes"`
	Gates               map[string]*GateRunState `json:"gates,omitempty"`
	Inputs              map[string]string        `json:"inputs"`
	RunID               string                   `json:"run_id"`
	PipelineName        string                   `json:"pipeline_name"`
	PipelineDescription string                   `json:"pipeline_description,omitempty"`
	Status              string                   `json:"status"`
	Error               string                   `json:"error,omitempty"`
	NexumGoalID         string                   `json:"nexum_goal_id,omitempty"`
	NexumPlanHead       string                   `json:"nexum_plan_head,omitempty"`
	CoordinatorConvID   string                   `json:"coordinator_conversation_id,omitempty"`
	NotifyStatus        string                   `json:"notify_status,omitempty"`
	Pipeline            schema.Pipeline          `json:"pipeline"`
	CreatedAt           time.Time                `json:"created_at"`
	UpdatedAt           time.Time                `json:"updated_at"`
	Layers              [][]string               `json:"layers"`
	WorkspaceURIs       []string                 `json:"workspace_uris,omitempty"`
	Events              []coordinator.Event      `json:"events,omitempty"`
}

const defaultColdRunCacheCap = 16

type runSummary struct {
	FinishedAt          *time.Time `json:"finished_at,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
	RunID               string     `json:"run_id"`
	PipelineName        string     `json:"pipeline_name"`
	PipelineDescription string     `json:"pipeline_description,omitempty"`
	Status              string     `json:"status"`
	Error               string     `json:"error,omitempty"`
	NexumGoalID         string     `json:"nexum_goal_id,omitempty"`
	NexumPlanHead       string     `json:"nexum_plan_head,omitempty"`
	CoordinatorConvID   string     `json:"coordinator_conversation_id,omitempty"`
	NotifyStatus        string     `json:"notify_status,omitempty"`
}

func summarizeRunState(st *RunState) runSummary {
	return runSummary{
		FinishedAt:          cloneTimePtr(st.FinishedAt),
		CreatedAt:           st.CreatedAt,
		UpdatedAt:           st.UpdatedAt,
		RunID:               st.RunID,
		PipelineName:        st.PipelineName,
		PipelineDescription: st.PipelineDescription,
		Status:              st.Status,
		Error:               st.Error,
		NexumGoalID:         st.NexumGoalID,
		NexumPlanHead:       st.NexumPlanHead,
		CoordinatorConvID:   st.CoordinatorConvID,
		NotifyStatus:        st.NotifyStatus,
	}
}

func (s runSummary) toRunState() *RunState {
	return &RunState{
		FinishedAt:          cloneTimePtr(s.FinishedAt),
		Nodes:               map[string]*NodeRunState{},
		Inputs:              map[string]string{},
		Layers:              [][]string{},
		Pipeline:            schema.Pipeline{Name: s.PipelineName, Description: s.PipelineDescription, Nodes: []schema.NodeSpec{}},
		CreatedAt:           s.CreatedAt,
		UpdatedAt:           s.UpdatedAt,
		RunID:               s.RunID,
		PipelineName:        s.PipelineName,
		PipelineDescription: s.PipelineDescription,
		Status:              s.Status,
		Error:               s.Error,
		NexumGoalID:         s.NexumGoalID,
		NexumPlanHead:       s.NexumPlanHead,
		CoordinatorConvID:   s.CoordinatorConvID,
		NotifyStatus:        s.NotifyStatus,
	}
}

type coldCacheNode struct {
	prev  *coldCacheNode
	next  *coldCacheNode
	state *RunState
	runID string
}

type coldRunLRU struct {
	nodes map[string]*coldCacheNode
	head  *coldCacheNode
	tail  *coldCacheNode
	cap   int
}

func newColdRunLRU(cap int) *coldRunLRU {
	if cap <= 0 {
		cap = defaultColdRunCacheCap
	}
	return &coldRunLRU{
		nodes: make(map[string]*coldCacheNode, cap),
		cap:   cap,
	}
}

func (c *coldRunLRU) len() int {
	if c == nil {
		return 0
	}
	return len(c.nodes)
}

func (c *coldRunLRU) get(runID string) (*RunState, bool) {
	if c == nil {
		return nil, false
	}
	n, ok := c.nodes[runID]
	if !ok {
		return nil, false
	}
	c.moveToFront(n)
	return n.state, true
}

func (c *coldRunLRU) put(st *RunState) {
	if c == nil || st == nil || st.RunID == "" || c.cap <= 0 {
		return
	}
	if n, ok := c.nodes[st.RunID]; ok {
		n.state = st
		c.moveToFront(n)
		return
	}
	n := &coldCacheNode{runID: st.RunID, state: st}
	c.nodes[st.RunID] = n
	c.pushFront(n)
	for len(c.nodes) > c.cap && c.tail != nil {
		evict := c.tail
		c.unlink(evict)
		delete(c.nodes, evict.runID)
		evict.state = nil
	}
}

func (c *coldRunLRU) remove(runID string) {
	if c == nil {
		return
	}
	n, ok := c.nodes[runID]
	if !ok {
		return
	}
	c.unlink(n)
	delete(c.nodes, runID)
	n.state = nil
}

func (c *coldRunLRU) pushFront(n *coldCacheNode) {
	n.prev = nil
	n.next = c.head
	if c.head != nil {
		c.head.prev = n
	} else {
		c.tail = n
	}
	c.head = n
}

func (c *coldRunLRU) unlink(n *coldCacheNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		c.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		c.tail = n.prev
	}
	n.prev = nil
	n.next = nil
}

func (c *coldRunLRU) moveToFront(n *coldCacheNode) {
	if c.head == n {
		return
	}
	c.unlink(n)
	c.pushFront(n)
}

// Manager owns DAG run lifecycle, persistence, cancellation, and checkpoint resume.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type Manager struct {
	ls                  lsclient.API
	swarms              *swarm.Manager
	jevRunner           *decisions.ShadowRunner
	fallbackBucketCtrl  *swarm.BucketQuotaController
	fallbackCongestion  *swarm.CongestionLoader
	fabrica             *fabricaadmit.Admitter
	onChange            atomic.Pointer[func(runID, status string)]
	runWorker           func(context.Context, leaseworker.Spec, string, time.Time) (string, error)
	runWorkerWithGrant  func(context.Context, leaseworker.Spec, string, time.Time, leaseworker.RuntimeGrant) (string, error)
	runs                map[string]*RunState
	runIndex            map[string]runSummary
	coldCache           *coldRunLRU
	cancels             map[string]context.CancelFunc
	runLifetimes        map[string]int // execution plus in-flight cancellation cleanup, guarded by mu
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

// SetFabricaAdmitter attaches (or clears when a == nil) the durable Fabrica
// admission controller used to gate lease_worker executions on this host.
func (m *Manager) SetFabricaAdmitter(a *fabricaadmit.Admitter) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fabrica = a
}

// FabricaAdmitter returns the configured Fabrica admitter, or nil.
func (m *Manager) FabricaAdmitter() *fabricaadmit.Admitter {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.fabrica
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

func isTerminalRunStatus(status string) bool {
	return status == RunStatusCompleted || status == RunStatusFailed || status == RunStatusCancelled
}

func normalizeInterruptedRun(st *RunState) bool {
	if st == nil || (st.Status != RunStatusRunning && st.Status != RunStatusCancelling) {
		return false
	}
	st.Status = RunStatusFailed
	st.Error = "interrupted by sidecar restart (ready to resume from checkpoint)"
	for _, n := range st.Nodes {
		if n != nil && n.Status == NodeStatusRunning {
			n.Status = NodeStatusFailed
			n.Error = "interrupted by sidecar restart"
		}
	}
	return true
}

func (m *Manager) loadExistingRuns() {
	entries, err := os.ReadDir(filepath.Join(m.dataDir, "runs"))
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(m.dataDir, "runs", e.Name()))
		if err != nil {
			continue
		}
		var sum runSummary
		if json.Unmarshal(raw, &sum) != nil || sum.RunID == "" {
			continue
		}
		// Any run left in "running" across a sidecar crash becomes resumable "failed".
		if sum.Status == RunStatusRunning || sum.Status == RunStatusCancelling {
			var st RunState
			if json.Unmarshal(raw, &st) == nil && st.RunID != "" {
				if normalizeInterruptedRun(&st) {
					m.writeRunSnapshot(&st)
				}
				sum = summarizeRunState(&st)
			}
		}
		// Keep only lightweight metadata in RAM at boot; full RunState is lazy-loaded on demand.
		m.runIndex[sum.RunID] = sum
	}
}

// ListRuns returns deep-cloned active run snapshots and lightweight summaries for cold runs, sorted newest first.
func (m *Manager) ListRuns() []*RunState {
	m.mu.Lock()
	total := len(m.runs)
	for id := range m.runIndex {
		if _, active := m.runs[id]; !active {
			total++
		}
	}
	out := make([]*RunState, 0, total)
	for _, r := range m.runs {
		out = append(out, cloneRunState(r))
	}
	for id, sum := range m.runIndex {
		if _, active := m.runs[id]; !active {
			out = append(out, sum.toRunState())
		}
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out
}

func (m *Manager) loadColdRunFromDisk(runID string) (*RunState, bool) {
	if m.dataDir == "" || runID == "" || filepath.Base(runID) != runID {
		return nil, false
	}
	raw, err := os.ReadFile(filepath.Join(m.dataDir, "runs", runID+".json"))
	if err != nil {
		return nil, false
	}
	var st RunState
	if json.Unmarshal(raw, &st) != nil || st.RunID == "" {
		return nil, false
	}
	if normalizeInterruptedRun(&st) {
		m.writeRunSnapshot(&st)
	}
	return &st, true
}

func (m *Manager) ensureColdCacheLocked() *coldRunLRU {
	if m.coldCache == nil {
		m.coldCache = newColdRunLRU(defaultColdRunCacheCap)
	}
	return m.coldCache
}

// getOrLoadRun returns a cloned snapshot of runID from hot memory, pending/in-flight persist, bounded LRU, or disk.
func (m *Manager) getOrLoadRun(runID string) (*RunState, bool) {
	m.mu.Lock()
	if r, ok := m.runs[runID]; ok {
		snap := cloneRunState(r)
		m.mu.Unlock()
		return snap, true
	}
	if p, ok := m.pendingPersist[runID]; ok {
		snap := cloneRunState(p)
		m.mu.Unlock()
		return snap, true
	}
	if m.inFlightPersistID == runID && m.inFlightPersistSnap != nil {
		snap := cloneRunState(m.inFlightPersistSnap)
		m.mu.Unlock()
		return snap, true
	}
	if c, ok := m.coldCache.get(runID); ok {
		snap := cloneRunState(c)
		m.mu.Unlock()
		return snap, true
	}
	_, indexed := m.runIndex[runID]
	m.mu.Unlock()
	if !indexed {
		return nil, false
	}

	loaded, ok := m.loadColdRunFromDisk(runID)
	if !ok {
		return nil, false
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.runs[runID]; ok {
		return cloneRunState(r), true
	}
	if p, ok := m.pendingPersist[runID]; ok {
		return cloneRunState(p), true
	}
	if m.inFlightPersistID == runID && m.inFlightPersistSnap != nil {
		return cloneRunState(m.inFlightPersistSnap), true
	}
	if c, ok := m.coldCache.get(runID); ok {
		return cloneRunState(c), true
	}
	if _, stillIndexed := m.runIndex[runID]; stillIndexed {
		m.runIndex[runID] = summarizeRunState(loaded)
		m.ensureColdCacheLocked().put(loaded)
	}
	return cloneRunState(loaded), true
}

// GetRun returns a deep-cloned snapshot of runID, lazy-loading cold runs from disk on demand.
func (m *Manager) GetRun(runID string) (*RunState, bool) {
	return m.getOrLoadRun(runID)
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
		RunID:               runID,
		PipelineName:        effectivePlan.Pipeline.Name,
		PipelineDescription: effectivePlan.Pipeline.Description,
		Pipeline:            effectivePlan.Pipeline,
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
			n.Status = NodeStatusPending
			n.Error = ""
			n.Outcome = ""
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

	// Open encrypted Nexum v2.3.1 ledger for this run.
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
		"Verify all node handoffs via ProtocolV2 and AccordGates",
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
				ns.Status = NodeStatusCancelled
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
						ns.Status = NodeStatusFailed
						ns.Error = fmt.Sprintf("condition evaluation error: %v", condErr)
						if spec.OnFailure == schema.OnFailureFailFast {
							failFastTriggered = true
							runErr = ns.Error
						}
						continue
					}
					if !condOK {
						ns.Status = NodeStatusSkipped
						ns.Assessment = "skipped: condition evaluated to false (" + spec.Condition + ")"
						continue
					}
				}
				now := time.Now().UTC()
				ns.Status = NodeStatusRunning
				ns.StartedAt = &now
				toLaunch = append(toLaunch, spec)
			case "impossible":
				ns.Status = NodeStatusSkipped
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
					st.Nodes[id].Status = NodeStatusSkipped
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
		case NodeStatusSkipped, NodeStatusCancelled:
			return "impossible"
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

func (m *Manager) tryResolveGates(runID string, plan *schema.ValidatedPlan, ledger *nexumledger.RunLedger) bool {
	resolvedAny := false
	for _, g := range plan.Pipeline.Gates {
		if m.tryResolveGate(runID, g, ledger) {
			resolvedAny = true
		}
	}
	return resolvedAny
}

func (m *Manager) tryResolveGate(runID string, g schema.GateSpec, ledger *nexumledger.RunLedger) bool {
	m.mu.Lock()
	st := m.runs[runID]
	gs := st.Gates[g.ID]
	if gs == nil || gs.Status != "pending" {
		m.mu.Unlock()
		return false
	}
	allDone := true
	anyFailed := false
	voterOutputs := make(map[string]string, len(g.Voters))
	for _, vID := range g.Voters {
		vn := st.Nodes[vID]
		if vn == nil || vn.Status == NodeStatusPending || vn.Status == NodeStatusRunning {
			allDone = false
			break
		}
		if vn.Status != NodeStatusCompleted {
			anyFailed = true
		}
		voterOutputs[vID] = vn.Output
	}
	m.mu.Unlock()

	if !allDone {
		return false
	}
	if anyFailed {
		m.mu.Lock()
		gs.Status = "failed"
		gs.Error = "one or more voter nodes did not complete"
		m.persistLocked(st)
		m.mu.Unlock()
		return true
	}

	votes := make([]nexumledger.AccordVote, 0, len(g.Voters))
	for _, vID := range g.Voters {
		opt, vetoOpt := extractAccordVote(voterOutputs[vID], g.Options)
		votes = append(votes, nexumledger.AccordVote{
			VoterNodeID: vID,
			OptionID:    opt,
			VetoOption:  vetoOpt,
			Rationale:   fmt.Sprintf("voter %s output vote=%s", vID, opt),
		})
	}

	res, err := ledger.ResolveAccordGate(g, votes)
	m.mu.Lock()
	if err != nil {
		gs.Status = "failed"
		gs.Error = err.Error()
	} else {
		gs.Status = "resolved"
		gs.Phase = string(res.Phase)
		gs.WinningOption = res.WinningOptionID
		gs.AccordID = res.AccordID
		gs.OutcomeHash = res.OutcomeHash
		gs.Votes = votes
		gs.Resolution = res
		st.NexumPlanHead = ledger.PlanHead()
	}
	m.persistLocked(st)
	m.mu.Unlock()
	return true
}

func (m *Manager) runSingleNode(
	ctx context.Context,
	runID string,
	plan *schema.ValidatedPlan,
	node schema.NodeSpec,
	inputs map[string]string,
	wsURIs []string,
	ledger *nexumledger.RunLedger,
	sup *coordinator.Supervisor,
) error {
	// Gather cryptographically pinned upstream TaskHandoffs + render templates.
	m.mu.Lock()
	st := m.runs[runID]
	tmplCtx := m.buildTemplateContextLocked(st, inputs)
	ns := st.Nodes[node.ID]
	modelEnum := ns.ModelEnum
	modelLabel := ns.ModelLabel

	var pinnedDeps []nexumledger.PinnedDep
	var upstreamInputs []nex.NamedArtifact
	for _, dep := range node.DependsOn {
		up := st.Nodes[dep.Node]
		if node.LeaseWorker != "" && (up == nil || up.Finalized == nil) {
			err := fmt.Errorf("worker dependency %q has no finalized handoff", dep.Node)
			ns.Status, ns.Error = NodeStatusFailed, err.Error()
			now := time.Now().UTC()
			ns.FinishedAt = &now
			m.persistLocked(st)
			m.mu.Unlock()
			return err
		}
		if up != nil && up.Finalized != nil {
			verifiedArt, err := nexumledger.VerifyUpstreamInput(*up.Finalized, dep.Node, up.Output)
			if err != nil {
				ns.Status = NodeStatusFailed
				ns.Error = fmt.Sprintf("upstream Nexum handoff verification failed for %q: %v", dep.Node, err)
				now := time.Now().UTC()
				ns.FinishedAt = &now
				m.persistLocked(st)
				m.mu.Unlock()
				return err
			}
			upstreamInputs = append(upstreamInputs, verifiedArt)
			pinnedDeps = append(pinnedDeps, nexumledger.PinnedDep{
				Input:      dep.Node,
				TaskID:     up.Finalized.TaskID,
				ProtocolID: up.Finalized.ProtocolID,
				Head:       up.Finalized.Head,
				Slot:       up.Finalized.Slot,
				Digest:     up.Finalized.Digest,
				Outcome:    up.Finalized.Outcome,
			})
		}
	}
	var nexGateDeps []nex.TaskGateDependency
	for _, gd := range node.GateDependencies {
		nexGateDeps = append(nexGateDeps, nex.TaskGateDependency{
			GateID:        gd.Gate,
			RequiredPhase: nex.AccordPhase(gd.RequiredPhase),
			OptionID:      gd.Option,
		})
	}
	var sessionFromConvID string
	var sessionFromStep int32
	if node.SessionFrom != "" {
		if up := st.Nodes[node.SessionFrom]; up != nil {
			sessionFromConvID = up.ConversationID
			sessionFromStep = up.EndStepIndex
		}
	}
	m.mu.Unlock()

	renderedPrompt := schema.RenderTemplate(node.Prompt, tmplCtx)
	renderedGoal := schema.RenderTemplate(nonEmpty(node.Goal, node.Name), tmplCtx)
	renderedAcceptance := schema.RenderTemplate(nonEmpty(node.AcceptanceCriteria, "Satisfy prompt thoroughly"), tmplCtx)

	if node.LeaseWorker != "" {
		return m.runLeaseWorkerNode(ctx, runID, node, wsURIs, ledger, renderedGoal,
			schema.RenderTemplate(nonEmpty(node.AcceptanceCriteria, "Worker exits successfully within its grant"), tmplCtx),
			pinnedDeps, nexGateDeps, upstreamInputs)
	}

	isNexumSwarm := node.SwarmMode == schema.SwarmModeNexum
	if isNexumSwarm {
		renderedPrompt = nexumSwarmDirective(plan.Pipeline.Name, node.ID, renderedGoal) + "\n\n" + renderedPrompt
	}

	maxAttempts := node.MaxRetries + 1
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	for attemptIdx := 0; attemptIdx < maxAttempts; attemptIdx++ {
		if ctx.Err() != nil {
			lastErr = ctx.Err()
			break
		}
		if attemptIdx > 0 && (strings.TrimSpace(node.Model) != "" || strings.TrimSpace(modelEnum) != "") {
			prevEnum := modelEnum
			prevLabel := modelLabel
			reqModel := nonEmpty(node.Model, prevEnum)
			nextRes, note, resErr := m.resolveModelWithCascadeQuota(ctx, reqModel, m.roleForNode(node), m.quotaClassForNode(node), attemptIdx, prevEnum, prevLabel)
			if resErr != nil {
				if errors.Is(resErr, swarm.ErrStrictCrossFamilyExhausted) {
					lastErr = resErr
					break
				}
			} else if nextRes.Enum != "" && (nextRes.Enum != prevEnum || nextRes.Label != prevLabel) {
				modelEnum = nextRes.Enum
				modelLabel = nextRes.Label
				escNote := note
				if escNote == "" {
					escNote = fmt.Sprintf("retry attempt %d switched model %s -> %s", attemptIdx+1, nonEmpty(prevLabel, prevEnum), nonEmpty(modelLabel, modelEnum))
				}
				m.mu.Lock()
				ns := st.Nodes[node.ID]
				ns.ModelEnum = modelEnum
				ns.ModelLabel = modelLabel
				ns.ModelWarning = joinModelNotes(ns.ModelWarning, joinModelNotes(nextRes.Warning, escNote))
				prevConvID := ns.ConversationID
				st.UpdatedAt = time.Now().UTC()
				m.persistLocked(st)
				m.mu.Unlock()
				m.recordCoordinatorEvent(runID, coordinator.Event{
					NodeID:         node.ID,
					ConversationID: prevConvID,
					Kind:           "model_escalated",
					Summary:        escNote,
					Detail:         fmt.Sprintf("%s (%s) -> %s (%s)", prevLabel, prevEnum, modelLabel, modelEnum),
				})
			}
		}
		attempt, err := ledger.RegisterAndClaimTask(node.ID, renderedGoal, renderedAcceptance, pinnedDeps, nexGateDeps, uint64(attemptIdx))
		if err != nil {
			lastErr = err
			continue
		}
		releaseAttemptForRetry := func(reasonErr error) {
			if attemptIdx+1 < maxAttempts && reasonErr != nil {
				_, _ = ledger.CompleteAttempt(attempt, nex.TaskRejected, "", reasonErr.Error(), upstreamInputs)
			}
		}

		// Acquire or reuse conversation based on SessionMode.
		var convID string
		switch node.SessionMode {
		case schema.SessionModeContinue:
			if sessionFromConvID == "" {
				lastErr = fmt.Errorf("continue_session from %q has no conversation ID", node.SessionFrom)
				releaseAttemptForRetry(lastErr)
				continue
			}
			convID = sessionFromConvID
		case schema.SessionModeFork:
			if sessionFromConvID == "" {
				lastErr = fmt.Errorf("fork_session from %q has no conversation ID", node.SessionFrom)
				releaseAttemptForRetry(lastErr)
				continue
			}
			convID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
				AgentName:      node.Agent,
				RequestedModel: modelEnum,
				WorkspaceURIs:  wsURIs,
				Tags:           []string{"nectere", "dag-run:" + runID, "dag-node:" + node.ID},
				ForkFromID:     sessionFromConvID,
				ForkStepIndex:  sessionFromStep,
				Title:          fmt.Sprintf("[Nectere Fork] %s / %s", plan.Pipeline.Name, node.Name),
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
				lastErr = err
				releaseAttemptForRetry(lastErr)
				continue
			}
		default: // new_session
			convID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
				AgentName:      node.Agent,
				RequestedModel: modelEnum,
				WorkspaceURIs:  wsURIs,
				Tags:           []string{"nectere", "dag-run:" + runID, "dag-node:" + node.ID},
				Title:          fmt.Sprintf("[Nectere] %s / %s", plan.Pipeline.Name, node.Name),
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
				lastErr = err
				releaseAttemptForRetry(lastErr)
				continue
			}
		}

		m.mu.Lock()
		ns := st.Nodes[node.ID]
		ns.ConversationID = convID
		ns.Attempts = attemptIdx + 1
		ns.NexumTaskID = attempt.Task.ID()
		ns.NexumProtocolID = attempt.Lease.ProtocolID
		st.NexumPlanHead = ledger.PlanHead()
		st.UpdatedAt = time.Now().UTC()
		m.persistLocked(st)
		m.mu.Unlock()

		var waitSwarm func(context.Context, string) (string, error)
		if isNexumSwarm {
			waitSwarm = func(wctx context.Context, cid string) (string, error) {
				return m.waitForNexumSwarmSettled(wctx, runID, node.ID, cid)
			}
		}

		var execRes coordinator.NodeExecResult
		if isNexumSwarm && plan.Pipeline.Coordinator.IsEnabled() && !node.SkipGoalGate {
			// Run turn 1 with SkipGoalGate=true so Zero-HITL watchInteractions +
			// waitForNexumSwarmSettled execute without cold-booting dag-coordinator.
			// After settlement, deterministically verify all Nexum task/Accord proofs;
			// only invoke the LLM Goal-Gate judge on fallback!
			turn1Node := node
			turn1Node.SkipGoalGate = true
			execRes, err = sup.RunNodeToGoal(ctx, coordinator.NodeExecRequest{
				RunID:            runID,
				PipelineName:     plan.Pipeline.Name,
				Node:             turn1Node,
				NodeConvID:       convID,
				Prompt:           renderedPrompt,
				ModelEnum:        modelEnum,
				Goal:             renderedGoal,
				Acceptance:       renderedAcceptance,
				IsInitialSwarm:   false,
				WaitSwarmSettled: waitSwarm,
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
			} else {
				fastOK, fastAssessment, fallbackReason := m.verifyNexumSwarmGoalGate(execRes.NexumSwarmID, node, execRes.Output)
				if fastOK {
					execRes.Outcome = nex.TaskAccepted
					execRes.Assessment = fastAssessment
					m.replaceProvisionalGoalGateEvent(runID, node.ID, coordinator.Event{
						Timestamp:      time.Now().UTC(),
						NodeID:         node.ID,
						ConversationID: convID,
						Kind:           "goal_gate_accept",
						Summary:        "Nexum cryptographic Goal-Gate fast-path ACCEPTED (bypassed LLM judge)",
						Detail:         fastAssessment,
					})
				} else {
					m.dropProvisionalGoalGateEvent(runID, node.ID)
					execRes, err = m.runNexumFallbackGoalGate(
						ctx, runID, plan, node, convID, modelEnum, wsURIs,
						renderedGoal, renderedAcceptance, fallbackReason, execRes, sup, waitSwarm,
					)
				}
			}
		} else {
			execRes, err = sup.RunNodeToGoal(ctx, coordinator.NodeExecRequest{
				RunID:            runID,
				PipelineName:     plan.Pipeline.Name,
				Node:             node,
				NodeConvID:       convID,
				Prompt:           renderedPrompt,
				ModelEnum:        modelEnum,
				Goal:             renderedGoal,
				Acceptance:       renderedAcceptance,
				IsInitialSwarm:   node.Swarm && !isNexumSwarm,
				WaitSwarmSettled: waitSwarm,
			})
			if err != nil {
				m.recordRateLimitErr(err, modelEnum, modelLabel)
			}
		}
		if err != nil {
			lastErr = err
			releaseAttemptForRetry(lastErr)
			continue
		}

		fin, err := ledger.CompleteAttempt(attempt, execRes.Outcome, execRes.Output, execRes.Assessment, upstreamInputs)
		if err != nil {
			lastErr = err
			continue
		}

		now := time.Now().UTC()
		m.mu.Lock()
		ns = st.Nodes[node.ID]
		ns.Status = NodeStatusCompleted
		ns.Outcome = string(fin.Outcome)
		ns.Output = execRes.Output
		ns.Assessment = execRes.Assessment
		ns.EndStepIndex = execRes.EndStepIndex
		ns.Turns = execRes.Turns
		ns.QuestionsAnswered = execRes.QuestionsAnswered
		ns.PermissionsSolved = execRes.PermissionsSolved
		if execRes.NexumSwarmID != "" {
			ns.NexumSwarmID = execRes.NexumSwarmID
		}
		ns.NexumHead = fin.Head
		ns.HandoffDigest = fin.Digest
		ns.Finalized = fin
		ns.FinishedAt = &now
		if ccid := sup.CoordinatorConversationID(); ccid != "" {
			st.CoordinatorConvID = ccid
		}
		st.UpdatedAt = now
		m.persistLocked(st)
		m.mu.Unlock()
		return nil
	}

	now := time.Now().UTC()
	m.mu.Lock()
	ns = st.Nodes[node.ID]
	if ctx.Err() != nil {
		ns.Status = NodeStatusCancelled
	} else {
		ns.Status = NodeStatusFailed
	}
	if lastErr != nil {
		ns.Error = lastErr.Error()
	}
	ns.FinishedAt = &now
	st.UpdatedAt = now
	m.persistLocked(st)
	m.mu.Unlock()
	return lastErr
}

func (m *Manager) rehydrateCompletedIntoLedger(ctx context.Context, runID string, plan *schema.ValidatedPlan, ledger *nexumledger.RunLedger) error {
	m.mu.Lock()
	st := m.runs[runID]
	completedNodes := make([]schema.NodeSpec, 0)
	for _, id := range plan.TopoOrder {
		if st.Nodes[id].Status == NodeStatusCompleted {
			completedNodes = append(completedNodes, plan.NodesByID[id])
		}
	}
	m.mu.Unlock()

	for _, node := range completedNodes {
		m.mu.Lock()
		ns := st.Nodes[node.ID]
		out := ns.Output
		original, grant := ns.WorkerReceipt, ns.WorkerGrantDigest
		if original == nil {
			original = ns.Finalized
		}
		outcome := nex.TaskOutcome(ns.Outcome)
		if outcome == "" {
			outcome = nex.TaskAccepted
		}
		var pinned []nexumledger.PinnedDep
		var upstreamArts []nex.NamedArtifact
		for _, dep := range node.DependsOn {
			up := st.Nodes[dep.Node]
			if up != nil && up.Finalized != nil {
				if art, err := nexumledger.VerifyUpstreamInput(*up.Finalized, dep.Node, up.Output); err == nil {
					upstreamArts = append(upstreamArts, art)
					pinned = append(pinned, nexumledger.PinnedDep{
						Input:      dep.Node,
						TaskID:     up.Finalized.TaskID,
						ProtocolID: up.Finalized.ProtocolID,
						Head:       up.Finalized.Head,
						Slot:       up.Finalized.Slot,
						Digest:     up.Finalized.Digest,
						Outcome:    up.Finalized.Outcome,
					})
				}
			}
		}
		m.mu.Unlock()

		var fin *nexumledger.FinalizedNode
		var err error
		purpose, acceptance := nonEmpty(node.Goal, node.Name), nonEmpty(node.AcceptanceCriteria, "resumed checkpoint")
		if node.LeaseWorker != "" {
			spec, workspace, err := m.resolveWorker(node.LeaseWorker, st.WorkspaceURIs)
			if err != nil {
				return err
			}
			if spec.Digest(workspace) != grant {
				return fmt.Errorf("worker grant for checkpoint %q differs from its configured profile", node.ID)
			}
			if original == nil || original.NodeID != node.ID || original.Outcome != outcome || grant == "" {
				return fmt.Errorf("missing or inconsistent lease worker receipt for %q", node.ID)
			}
			if err := nexumledger.VerifyWorkerHandoff(*original, grant, out); err != nil {
				return fmt.Errorf("invalid worker receipt for %q: %w", node.ID, err)
			}
			// The historical handoff includes its original input and gate pins.
			// A fresh namespace imports that receipt; retrying an upstream node
			// in this run must never replace the inputs it actually consumed.
			receiptHash := sha256.Sum256(original.HandoffJSON)
			purpose = fmt.Sprintf("Import verified worker handoff %x for node %s", receiptHash, node.ID)
			attempt, err := ledger.RegisterAndClaimWorkerTask(node.ID, purpose, "Verify signed source receipt and artifact digest", nil, nil, 0, grant, 30*time.Second)
			if err != nil {
				return err
			}
			fin, err = ledger.CompleteWorkerAttempt(ctx, attempt, grant, outcome, out, purpose, nil)
			if err != nil {
				return err
			}
		} else {
			var attempt *nexumledger.ActiveAttempt
			var gateDeps []nex.TaskGateDependency
			for _, gd := range node.GateDependencies {
				m.tryResolveGate(runID, plan.GatesByID[gd.Gate], ledger)
				gateDeps = append(gateDeps, nex.TaskGateDependency{GateID: gd.Gate, RequiredPhase: nex.AccordPhase(gd.RequiredPhase), OptionID: gd.Option})
			}
			attempt, err = ledger.RegisterAndClaimTask(node.ID, purpose, acceptance, pinned, gateDeps, 0)
			if err != nil {
				continue
			}
			fin, err = ledger.CompleteAttempt(attempt, outcome, out, "rehydrated from checkpoint", upstreamArts)
			if err != nil {
				continue
			}
		}
		m.mu.Lock()
		if node.LeaseWorker != "" {
			ns.WorkerReceipt = original
		}
		ns.Finalized = fin
		ns.NexumTaskID = fin.TaskID
		ns.NexumProtocolID = fin.ProtocolID
		ns.NexumHead = fin.Head
		ns.HandoffDigest = fin.Digest
		m.mu.Unlock()
	}
	return nil
}

func (m *Manager) buildTemplateContextLocked(st *RunState, inputs map[string]string) schema.NodeTemplateContext {
	ws := ""
	if len(st.WorkspaceURIs) > 0 {
		ws = st.WorkspaceURIs[0]
	}
	nodeCtx := make(map[string]schema.NodeOutputContext, len(st.Nodes))
	for id, n := range st.Nodes {
		nodeCtx[id] = schema.NodeOutputContext{
			Output:         n.Output,
			ConversationID: n.ConversationID,
			HandoffDigest:  n.HandoffDigest,
			Outcome:        n.Outcome,
		}
	}
	return schema.NodeTemplateContext{
		RunID:     st.RunID,
		Workspace: ws,
		Inputs:    inputs,
		Nodes:     nodeCtx,
	}
}

func (m *Manager) persistLocked(st *RunState) {
	if st == nil {
		return
	}
	if fn := m.onChange.Load(); fn != nil && *fn != nil {
		(*fn)(st.RunID, st.Status)
	}
	if m.dataDir == "" {
		return
	}
	snap := cloneRunState(st)
	if m.pendingPersist == nil {
		m.pendingPersist = make(map[string]*RunState)
	}
	if _, exists := m.pendingPersist[st.RunID]; !exists {
		m.pendingOrder = append(m.pendingOrder, st.RunID)
	}
	m.pendingPersist[st.RunID] = snap
	if !m.persistActive {
		m.persistActive = true
		done := make(chan struct{})
		m.persistDone = done
		go m.runPersistWorker(done)
	}
}

func (m *Manager) runPersistWorker(done chan struct{}) {
	for {
		m.mu.Lock()
		m.inFlightPersistID = ""
		m.inFlightPersistSnap = nil
		if len(m.pendingOrder) == 0 {
			m.persistActive = false
			m.pendingOrder = m.pendingOrder[:0]
			if m.persistDone == done {
				m.persistDone = nil
			}
			close(done)
			m.mu.Unlock()
			return
		}
		runID := m.pendingOrder[0]
		m.pendingOrder[0] = ""
		m.pendingOrder = m.pendingOrder[1:]
		snap := m.pendingPersist[runID]
		delete(m.pendingPersist, runID)
		m.inFlightPersistID = runID
		m.inFlightPersistSnap = snap
		m.mu.Unlock()
		if snap != nil {
			m.writeRunSnapshot(snap)
		}
	}
}

func (m *Manager) writeRunSnapshot(st *RunState) {
	raw, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return
	}
	target := filepath.Join(m.dataDir, "runs", st.RunID+".json")
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, target)
}

var (
	accordVoteRe = regexp.MustCompile(`(?im)^\s*(?:\*\*)?ACCORD_VOTE(?:\*\*)?\s*:\s*([a-zA-Z0-9_-]+)`)
	accordVetoRe = regexp.MustCompile(`(?im)^\s*(?:\*\*)?ACCORD_VETO(?:\*\*)?\s*:\s*([a-zA-Z0-9_-]+)`)
)

func extractAccordVote(output string, options []string) (vote string, veto string) {
	if m := accordVoteRe.FindStringSubmatch(output); len(m) >= 2 {
		cand := strings.ToLower(strings.TrimSpace(m[1]))
		for _, opt := range options {
			if strings.EqualFold(opt, cand) {
				vote = opt
				break
			}
		}
	}
	if m := accordVetoRe.FindStringSubmatch(output); len(m) >= 2 {
		cand := strings.ToLower(strings.TrimSpace(m[1]))
		for _, opt := range options {
			if strings.EqualFold(opt, cand) {
				veto = opt
				break
			}
		}
	}
	if vote == "" {
		// Fall back to VERDICT: PASS / NEEDS_REVISION or first option.
		up := strings.ToUpper(output)
		for _, opt := range options {
			lo := strings.ToLower(opt)
			if strings.Contains(up, "VERDICT: NEEDS_REVISION") && (strings.Contains(lo, "revis") || strings.Contains(lo, "reject")) {
				vote = opt
				break
			}
			if strings.Contains(up, "VERDICT: PASS") && (strings.Contains(lo, "approv") || strings.Contains(lo, "pass")) {
				vote = opt
				break
			}
		}
	}
	if vote == "" && len(options) > 0 {
		vote = options[0]
	}
	return vote, veto
}

func formatRunSummary(st *RunState) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Nectere (nectere) run %s (%s): %s\n", st.RunID, st.PipelineName, strings.ToUpper(st.Status))
	if st.Error != "" {
		fmt.Fprintf(&b, "Error: %s\n", st.Error)
	}
	for _, layer := range st.Layers {
		for _, id := range layer {
			n := st.Nodes[id]
			fmt.Fprintf(&b, "- %s: %s (outcome=%s, model=%s, digest=%.12s)\n", id, n.Status, n.Outcome, nonEmpty(n.ModelLabel, n.ModelRequested), n.HandoffDigest)
		}
	}
	return b.String()
}

func cloneTimePtr(tp *time.Time) *time.Time {
	if tp == nil {
		return nil
	}
	t := *tp
	return &t
}

func cloneNodeRunState(n *NodeRunState) *NodeRunState {
	if n == nil {
		return nil
	}
	cp := *n
	cp.StartedAt = cloneTimePtr(n.StartedAt)
	cp.FinishedAt = cloneTimePtr(n.FinishedAt)
	cp.Finalized = cloneFinalizedNode(n.Finalized)
	cp.WorkerReceipt = cloneFinalizedNode(n.WorkerReceipt)
	return &cp
}

func cloneFinalizedNode(node *nexumledger.FinalizedNode) *nexumledger.FinalizedNode {
	if node == nil {
		return nil
	}
	cp := *node
	cp.HandoffJSON = slices.Clone(node.HandoffJSON)
	cp.Result.Artifacts = slices.Clone(node.Result.Artifacts)
	return &cp
}

func cloneGateRunState(g *GateRunState) *GateRunState {
	if g == nil {
		return nil
	}
	cp := *g
	cp.Votes = slices.Clone(g.Votes)
	if g.Resolution != nil {
		res := *g.Resolution
		cp.Resolution = &res
	}
	return &cp
}

func cloneRunState(st *RunState) *RunState {
	if st == nil {
		return nil
	}
	cp := *st
	cp.FinishedAt = cloneTimePtr(st.FinishedAt)
	cp.Inputs = maps.Clone(st.Inputs)
	cp.WorkspaceURIs = slices.Clone(st.WorkspaceURIs)
	cp.Events = slices.Clone(st.Events)
	if st.Layers != nil {
		cp.Layers = make([][]string, len(st.Layers))
		for i, layer := range st.Layers {
			cp.Layers[i] = slices.Clone(layer)
		}
	}
	if st.Nodes != nil {
		cp.Nodes = make(map[string]*NodeRunState, len(st.Nodes))
		for k, v := range st.Nodes {
			cp.Nodes[k] = cloneNodeRunState(v)
		}
	}
	if st.Gates != nil {
		cp.Gates = make(map[string]*GateRunState, len(st.Gates))
		for k, v := range st.Gates {
			cp.Gates[k] = cloneGateRunState(v)
		}
	}
	return &cp
}

func newRunID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("dag-%s-%s", time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) != "" {
		return s
	}
	return fallback
}

func nexumSwarmDirective(pipelineName, nodeID, goal string) string {
	return fmt.Sprintf(`<nectere_nexum_swarm_mode pipeline=%q node=%q>
Run this stage as an interactive **Nectere Nexum Swarm** using the `+"`nectere_nectere`"+` MCP server tools (`+"`nex_*`"+`). Do NOT call Antigravity's built-in `+"`swarm`"+` tool.
1. Initialize the Nexum Swarm via `+"`nex_swarm_init`"+` (`+"`title`"+`=%q, `+"`goal_purpose`"+`=%q, `+"`permission_policy: \"yolo\"`"+`, `+"`auto_settle: true`"+`, `+"`auto_dispatch: true`"+`, `+"`auto_escalate: true`"+`, `+"`annealing_mode: \"balanced\"`"+`, `+"`auto_depth_decay: true`"+`, `+"`default_witness_strategy: \"cross_family\"`"+`, `+"`default_witness_count: 2`"+`).
2. Batch-declare the task DAG in one `+"`nex_task_create(tasks=[...])`"+` call following the 4-stage tapered pattern (Warm Recon -> Crystallize -> Execute -> Cross-Family Verify; using `+"`depends_on`"+`, `+"`owned_paths`"+` for shared-filesystem safety, `+"`cost_tier`"+` in `+"`trivial|standard|complex|critical`"+` — carve out fast recon, inventory, extraction, summary, and mechanical shards as `+"`cost_tier=\"trivial\"`"+`, optional explicit `+"`witnesses`"+`, and `+"`acceptance_criteria`"+`).
3. Spawn tier-matched independent cross-family read-only verifiers FIRST (`+"`role: \"verifier\"`"+`, `+"`start_parked: true`"+`: Anthropic `+"`opus-low`"+` for trivial/standard, `+"`opus-medium`"+` for complex, `+"`opus-high`"+` for critical; paired with Google `+"`flash`"+` for trivial/standard/complex/general or `+"`pro-max`"+` for critical) and scoped `+"`role: \"worker\"`"+` teammates via `+"`nex_worker_spawn`"+` (use `+"`workspace: \"worktree\"`"+` when multiple workers edit overlapping files in a git repo, or `+"`owned_paths`"+` on `+"`workspace: \"inherit\"`"+` when edits are disjoint).
   - Quota-aware routing & cost-optimal ladder (`+"`flash-lite -> flash -> pro -> pro-max`"+`, pacing primary call-metered buckets first with a `+"`~2%%`"+` residual lead margin via `+"`DefaultNextLeadMarginPct = 2.0`"+` / `+"`NECTERE_NEXT_LEAD_MARGIN_PCT`"+`, `+"`DefaultSecondaryScoreFloorPct = 2.0`"+`, `+"`4%%`"+` soft floor via `+"`DefaultSoftQuotaFloorPct = 4.0`"+` / `+"`NECTERE_SOFT_QUOTA_FLOOR_PCT`"+` (`+"`2%%`"+` hard freeze), TTR-aware expiring-bucket drain at `+"`<=6h`"+` TTR & `+"`>=1.5x`"+` burn pace, and expiring `+"`pro-next`"+` protection at `+"`<=3h`"+` TTR across the full 20h TTR horizon): `+"`trivial`"+` -> `+"`flash-lite`"+` (auto-promoting to next-gen Flash Lite when exposed; spills to `+"`flash`"+` at `+"`<= 5%%`"+`), `+"`standard`"+` / untagged -> `+"`flash`"+` (Op A spillover: `+"`pro`"+`), `+"`complex`"+` -> `+"`pro`"+` (narrow <6) or `+"`flash`"+` (wide >=6, annealing down to `+"`flash`"+`), reserving WTU-metered tiers for explicit pins or soft-offload (`+"`<= 10%%`"+` via `+"`DefaultWTUSoftOffloadPct = 10.0`"+` / `+"`NECTERE_WTU_SOFT_OFFLOAD_PCT`"+` or `+"`>= 80k`"+` ctx -> `+"`flash`"+` / `+"`pro`"+`; Op B intra-bucket throttle `+"`2%%–15%%`"+` via `+"`DefaultWTUOpBFloorPct = 15.0`"+`), `+"`critical`"+` -> `+"`pro-max`"+` (offloading to `+"`pro`"+` / `+"`flash`"+` when primary quota `+"`<= 3%%`"+` via `+"`DefaultCriticalOrchestratorOffloadPct = 3.0`"+` / `+"`NECTERE_CRITICAL_OFFLOAD_PCT`"+`). Under `+"`annealing_mode: \"balanced\"`"+` and `+"`auto_depth_decay: true`"+`, workers anneal top-down at safe dispatch/claim boundaries (without interrupting mid-turn) while `+"`auto_escalate: true`"+` symmetrically re-heats annealed workers or promotes failing workers up the ladder up to `+"`pro-max`"+`.
   - Output budget: instruct workers to keep `+"`nex_work_report`"+` concise (`+"`<=200 lines`"+`, evidence-cited) and pass `+"`park: true`"+`. Instruct verifiers to use `+"`nex_artifact_read(task_names=[...])`"+` and `+"`nex_witness_review(reviews=[...], park=true)`"+`.
4. Park cleanly with `+"`nex_wait(wake_mode=\"events\")`"+`; under `+"`auto_settle: true`"+` the engine settles unanimous approvals, dispatches downstream tasks, and handles `+"`gen+1`"+` escalations automatically without coordinator turns, waking you when all tasks are terminal or if a task exceeds `+"`max_auto_rework`"+`.
5. Use `+"`nex_accord_open`"+` (`+"`public`"+` or `+"`sealed_paillier`"+`) for multi-agent consensus when needed, and close the swarm cleanly via `+"`nex_worker_manage(action=\"finish\", status=\"completed\", kill_members=true)`"+` before returning your final structured output.
</nectere_nexum_swarm_mode>`, pipelineName, nodeID, pipelineName+" / "+nodeID, goal)
}

func (m *Manager) waitForNexumSwarmSettled(ctx context.Context, runID, nodeID, convID string) (string, error) {
	m.mu.Lock()
	sm := m.swarms
	poll := m.pollInterval
	m.mu.Unlock()
	if sm == nil {
		return "", nil
	}
	if poll <= 0 {
		poll = 1200 * time.Millisecond
	}

	var lastSwarmID string
	baseWait := min(poll, 150*time.Millisecond)
	curWait := baseWait
	for {
		// O(1) zero-clone lookup of the swarm linked to convID.
		sid, ok := sm.SwarmIDForConversation(convID)
		if !ok || sid == "" {
			return lastSwarmID, nil
		}
		if sid != lastSwarmID {
			lastSwarmID = sid
			curWait = baseWait
			m.mu.Lock()
			if st, exists := m.runs[runID]; exists {
				if ns := st.Nodes[nodeID]; ns != nil && ns.NexumSwarmID != lastSwarmID {
					ns.NexumSwarmID = lastSwarmID
					st.UpdatedAt = time.Now().UTC()
					m.persistLocked(st)
				}
			}
			m.mu.Unlock()
		}

		// Zero-clone status check via lightweight SwarmSummary metadata.
		status, found := swarmStatusByID(sm, sid)
		if !found {
			return lastSwarmID, nil
		}
		if status != swarm.SwarmStatusActive {
			if _, err := m.ls.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
				return lastSwarmID, err
			}
			return lastSwarmID, nil
		}

		// Check SwarmSettled first (zero-clone); when settled and coordinator is
		// no longer waiting on the board, verify LS idle state once rather than
		// paying a blind multi-tick sleep.
		if sm.SwarmSettled(sid) {
			coordWaiting := false
			if snap, exists := sm.GetSwarm(sid); exists && snap != nil {
				if cm, ok := snap.Members[swarm.RoleCoordinator]; ok && cm != nil && cm.State == swarm.MemberStateWaiting {
					coordWaiting = true
				}
			}
			if !coordWaiting {
				if _, err := m.ls.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
					return lastSwarmID, err
				}
				if sidNow, okNow := sm.SwarmIDForConversation(convID); !okNow || sidNow == "" {
					return lastSwarmID, nil
				} else if stNow, foundNow := swarmStatusByID(sm, sidNow); !foundNow || stNow != swarm.SwarmStatusActive {
					return lastSwarmID, nil
				} else if sm.SwarmSettled(sidNow) {
					coordNowWaiting := false
					if snapNow, existsNow := sm.GetSwarm(sidNow); existsNow && snapNow != nil {
						if cmNow, okNow := snapNow.Members[swarm.RoleCoordinator]; okNow && cmNow != nil && cmNow.State == swarm.MemberStateWaiting {
							coordNowWaiting = true
						}
					}
					if !coordNowWaiting {
						return lastSwarmID, nil
					}
				}
			}
		}

		timer := time.NewTimer(curWait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return lastSwarmID, ctx.Err()
		case <-timer.C:
		}
		if curWait < poll {
			curWait *= 2
			if curWait > poll {
				curWait = poll
			}
		}
		if _, err := m.ls.WaitForConversationFullyIdle(ctx, convID, true); err != nil {
			return lastSwarmID, err
		}
	}
}

func swarmStatusByID(sm *swarm.Manager, swarmID string) (string, bool) {
	for _, sum := range sm.ListSwarmSummaries() {
		if sum.SwarmID == swarmID {
			return sum.Status, true
		}
	}
	return "", false
}

func (m *Manager) forceLLMGoalGateEnabled(node schema.NodeSpec) bool {
	m.mu.Lock()
	forced := m.forceLLMGoalGate
	m.mu.Unlock()
	if forced {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("NECTERE_FORCE_LLM_GOAL_GATE"))) {
	case "1", "true", "yes":
		return true
	}
	combined := strings.ToLower(node.AcceptanceCriteria + "\n" + node.Goal)
	return strings.Contains(combined, "force_llm_goal_gate") ||
		strings.Contains(combined, "require_llm_goal_gate") ||
		strings.Contains(combined, "llm_goal_gate: required")
}

// verifyNexumSwarmGoalGate deterministically verifies whether a completed Nexum Swarm
// satisfies every cryptographic proof invariant required to bypass the LLM Goal-Gate judge:
//
//	(a) at least 1 task was declared,
//	(b) EVERY declared task is finalized as accepted with a non-empty ResultHash and
//	    passes offline VerifySwarmProofs (AllVerified == true),
//	(c) ZERO Accords remain open and every Accord resolved cleanly to decided (not deadlocked/expired),
//	(d) no explicit force_llm_goal_gate / custom rubric override requires LLM re-judging.
func (m *Manager) verifyNexumSwarmGoalGate(swarmID string, node schema.NodeSpec, output string) (ok bool, assessment string, fallbackReason string) {
	if m.forceLLMGoalGateEnabled(node) {
		return false, "", "force_llm_goal_gate override active"
	}
	if strings.TrimSpace(output) == "" {
		return false, "", "node produced empty final output"
	}
	m.mu.Lock()
	sm := m.swarms
	m.mu.Unlock()
	if sm == nil || strings.TrimSpace(swarmID) == "" {
		return false, "", "no Nexum swarm linked to node"
	}
	snap, exists := sm.GetSwarm(swarmID)
	if !exists || snap == nil {
		return false, "", fmt.Sprintf("swarm %q snapshot unavailable", swarmID)
	}
	if snap.Status != swarm.SwarmStatusCompleted {
		return false, "", fmt.Sprintf("swarm %q status is %q (require completed)", swarmID, snap.Status)
	}
	if len(snap.Tasks) == 0 {
		return false, "", fmt.Sprintf("swarm %q declared 0 Nexum tasks", swarmID)
	}
	for name, t := range snap.Tasks {
		if t == nil {
			return false, "", fmt.Sprintf("task %q record is nil", name)
		}
		if t.Status != swarm.TaskStatusAccepted {
			return false, "", fmt.Sprintf("task %q status is %q (require accepted)", name, t.Status)
		}
		if t.Outcome != "" && t.Outcome != nex.TaskAccepted {
			return false, "", fmt.Sprintf("task %q outcome is %q (require accepted)", name, t.Outcome)
		}
		if strings.TrimSpace(t.ResultHash) == "" || t.Result == nil {
			return false, "", fmt.Sprintf("task %q missing finalized TaskResult/ResultHash", name)
		}
	}
	for gid, ac := range snap.Accords {
		if ac == nil {
			return false, "", fmt.Sprintf("accord %q record is nil", gid)
		}
		if ac.Phase == nex.AccordPhaseOpen {
			return false, "", fmt.Sprintf("accord %q is still open", gid)
		}
		if ac.Phase != nex.AccordPhaseDecided {
			return false, "", fmt.Sprintf("accord %q resolved in phase %q (require decided)", gid, ac.Phase)
		}
		if ac.Outcome == nil || strings.TrimSpace(ac.Outcome.WinningOptionID) == "" {
			return false, "", fmt.Sprintf("accord %q missing winning option outcome", gid)
		}
	}

	rep, err := sm.VerifySwarmProofs(swarmID, false)
	if err != nil {
		return false, "", fmt.Sprintf("VerifySwarmProofs failed: %v", err)
	}
	if rep == nil || !rep.AllVerified {
		return false, "", fmt.Sprintf("VerifySwarmProofs reported AllVerified=false for swarm %q", swarmID)
	}
	verifiedTasks := make(map[string]bool, len(snap.Tasks))
	verifiedAccords := make(map[string]bool, len(snap.Accords))
	for _, item := range rep.Items {
		if !item.Verified {
			return false, "", fmt.Sprintf("proof item %s/%s failed verification: %s", item.Kind, item.Name, item.Error)
		}
		switch item.Kind {
		case "task_handoff":
			verifiedTasks[item.Name] = true
		case "accord_bundle":
			verifiedAccords[item.Name] = true
		}
	}
	for name := range snap.Tasks {
		if !verifiedTasks[name] {
			return false, "", fmt.Sprintf("task %q missing verified TaskHandoff proof", name)
		}
	}
	for gid := range snap.Accords {
		if !verifiedAccords[gid] {
			return false, "", fmt.Sprintf("accord %q missing verified AccordBundle proof", gid)
		}
	}

	return true, fmt.Sprintf("Nexum cryptographic Goal-Gate fast-path accepted: swarm=%s tasks=%d/%d accepted accords=%d decided proofs=%d verified",
		swarmID, len(snap.Tasks), len(snap.Tasks), len(snap.Accords), rep.TotalChecked), ""
}

func (m *Manager) replaceProvisionalGoalGateEvent(runID, nodeID string, ev coordinator.Event) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.runs[runID]
	if !ok {
		return
	}
	for i := len(st.Events) - 1; i >= 0; i-- {
		if st.Events[i].NodeID == nodeID && st.Events[i].Kind == "goal_gate_accept" && strings.Contains(st.Events[i].Summary, "goal gate skipped") {
			st.Events[i] = ev
			st.UpdatedAt = time.Now().UTC()
			m.persistLocked(st)
			return
		}
	}
	st.Events = append(st.Events, ev)
	st.UpdatedAt = time.Now().UTC()
	m.persistLocked(st)
}

func (m *Manager) dropProvisionalGoalGateEvent(runID, nodeID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.runs[runID]
	if !ok {
		return
	}
	for i := len(st.Events) - 1; i >= 0; i-- {
		if st.Events[i].NodeID == nodeID && st.Events[i].Kind == "goal_gate_accept" && strings.Contains(st.Events[i].Summary, "goal gate skipped") {
			st.Events = append(st.Events[:i], st.Events[i+1:]...)
			st.UpdatedAt = time.Now().UTC()
			m.persistLocked(st)
			return
		}
	}
}

func (m *Manager) recordCoordinatorEvent(runID string, ev coordinator.Event) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if st, ok := m.runs[runID]; ok {
		st.Events = append(st.Events, ev)
		st.UpdatedAt = time.Now().UTC()
		m.persistLocked(st)
	}
}

type fallbackGoalGateVerdict = coordinator.GoalGateVerdict

func (m *Manager) runNexumFallbackGoalGate(
	ctx context.Context,
	runID string,
	plan *schema.ValidatedPlan,
	node schema.NodeSpec,
	convID string,
	modelEnum string,
	wsURIs []string,
	goal string,
	acceptance string,
	fallbackReason string,
	turn1Res coordinator.NodeExecResult,
	sup *coordinator.Supervisor,
	waitSwarm func(context.Context, string) (string, error),
) (coordinator.NodeExecResult, error) {
	// Turn one bypassed its goal gate provisionally; only an explicit fallback
	// decision may promote that result to accepted.
	turn1Res.Outcome = ""
	maxTurns := plan.Pipeline.Coordinator.MaxTurnsPerNode
	if maxTurns <= 0 {
		maxTurns = 5
	}
	verdict, err := m.judgeFallbackGoalGate(ctx, runID, plan, node, convID, wsURIs, goal, acceptance, turn1Res.Output, fallbackReason, maxTurns, sup)
	if err != nil {
		return turn1Res, fmt.Errorf("node %q coordinator goal-gate review failed: %w", node.ID, err)
	}

	switch strings.ToUpper(strings.TrimSpace(verdict.Verdict)) {
	case "ACCEPT":
		turn1Res.Outcome = nex.TaskAccepted
		turn1Res.Assessment = nonEmpty(verdict.Assessment, "goal satisfied")
		m.recordCoordinatorEvent(runID, coordinator.Event{
			NodeID:         node.ID,
			ConversationID: convID,
			Kind:           "goal_gate_accept",
			Summary:        fmt.Sprintf("Coordinator ACCEPTED after turn 1 (fallback: %s)", fallbackReason),
			Detail:         turn1Res.Assessment,
		})
		return turn1Res, nil

	case "REJECT":
		turn1Res.Outcome = nex.TaskRejected
		turn1Res.Assessment = nonEmpty(verdict.Assessment, "rejected by coordinator")
		m.recordCoordinatorEvent(runID, coordinator.Event{
			NodeID:         node.ID,
			ConversationID: convID,
			Kind:           "goal_gate_reject",
			Summary:        fmt.Sprintf("Coordinator REJECTED after turn 1 (fallback: %s)", fallbackReason),
			Detail:         turn1Res.Assessment,
		})
		return turn1Res, nil

	case "CONTINUE":
		if maxTurns <= 1 {
			return m.fallbackBudgetExhausted(runID, plan.Pipeline.Coordinator, node, convID, turn1Res, nonEmpty(verdict.Assessment, "reached max_turns_per_node"))
		}
		reply := strings.TrimSpace(verdict.ReplyToAgent)
		if reply == "" {
			reply = "Please complete all remaining Nexum swarm tasks/Accords and deliver the full final output without pausing."
		}
		m.recordCoordinatorEvent(runID, coordinator.Event{
			NodeID:         node.ID,
			ConversationID: convID,
			Kind:           "goal_gate_continue",
			Summary:        fmt.Sprintf("Coordinator steering node (turn 2/%d; fallback: %s)", maxTurns, fallbackReason),
			Detail:         reply,
		})
		nextRes, err := sup.RunNodeToGoal(ctx, coordinator.NodeExecRequest{
			RunID:            runID,
			PipelineName:     plan.Pipeline.Name,
			Node:             node,
			NodeConvID:       convID,
			Prompt:           reply,
			ModelEnum:        modelEnum,
			Goal:             goal,
			Acceptance:       acceptance,
			IsInitialSwarm:   false,
			WaitSwarmSettled: waitSwarm,
		})
		if err != nil {
			m.recordRateLimitErr(err, modelEnum, "")
			return turn1Res, err
		}
		nextRes.Turns += turn1Res.Turns
		nextRes.QuestionsAnswered += turn1Res.QuestionsAnswered
		nextRes.PermissionsSolved += turn1Res.PermissionsSolved
		if nextRes.NexumSwarmID == "" {
			nextRes.NexumSwarmID = turn1Res.NexumSwarmID
		}
		return nextRes, nil

	default:
		return turn1Res, fmt.Errorf("node %q received unsupported coordinator verdict %q", node.ID, verdict.Verdict)
	}
}

func (m *Manager) fallbackBudgetExhausted(runID string, spec schema.CoordinatorSpec, node schema.NodeSpec, convID string, res coordinator.NodeExecResult, reason string) (coordinator.NodeExecResult, error) {
	m.recordCoordinatorEvent(runID, coordinator.Event{
		NodeID:         node.ID,
		ConversationID: convID,
		Kind:           "budget_exhausted",
		Summary:        fmt.Sprintf("Budget exhausted (%s) -> policy=%s", reason, spec.OnBudgetExhausted),
		Detail:         reason,
	})
	switch spec.OnBudgetExhausted {
	case schema.BudgetPolicyAccept:
		res.Outcome = nex.TaskAccepted
		res.Assessment = "accepted on budget exhaustion: " + reason
		return res, nil
	case schema.BudgetPolicyFail:
		return res, fmt.Errorf("node %q budget exhausted: %s", node.ID, reason)
	default:
		res.Outcome = nex.TaskIncomplete
		res.Assessment = "closed incomplete: " + reason
		return res, nil
	}
}

func (m *Manager) judgeFallbackGoalGate(
	ctx context.Context,
	runID string,
	plan *schema.ValidatedPlan,
	node schema.NodeSpec,
	convID string,
	wsURIs []string,
	goal string,
	acceptance string,
	agentOutput string,
	fallbackReason string,
	maxTurns int,
	sup *coordinator.Supervisor,
) (fallbackGoalGateVerdict, error) {
	m.coordFallbackMu.Lock()
	defer m.coordFallbackMu.Unlock()

	coordSpec := plan.Pipeline.Coordinator
	coordModel := nonEmpty(coordSpec.Model, schema.DefaultCoordinatorModel)
	coordAgent := nonEmpty(coordSpec.Agent, schema.DefaultCoordinatorAgent)

	resolved, _, err := m.resolveModelWithCascade(ctx, coordModel, swarm.RoleCoordinator, 0, "", "")
	if err != nil {
		return fallbackGoalGateVerdict{}, fmt.Errorf("resolve coordinator model %q: %w", coordModel, err)
	}

	var coordConvID string
	if sup != nil {
		coordConvID = sup.CoordinatorConversationID()
	}
	if coordConvID == "" {
		if st, ok := m.getOrLoadRun(runID); ok {
			coordConvID = st.CoordinatorConvID
		}
	}
	if coordConvID == "" {
		shortRun := runID
		if len(shortRun) > 8 {
			shortRun = shortRun[:8]
		}
		coordConvID, err = m.ls.StartCascade(ctx, lsclient.StartCascadeParams{
			AgentName:      coordAgent,
			RequestedModel: resolved.Enum,
			WorkspaceURIs:  wsURIs,
			Tags:           []string{"nectere", "dag-coordinator", "dag-run:" + runID},
			Title:          fmt.Sprintf("[Nectere Coordinator] %s (%s)", plan.Pipeline.Name, shortRun),
		})
		if err != nil {
			m.recordRateLimitErr(err, resolved.Enum, resolved.Label)
			return fallbackGoalGateVerdict{}, fmt.Errorf("start dag-coordinator conversation: %w", err)
		}
		m.mu.Lock()
		st, ok := m.runs[runID]
		if !ok {
			st, ok = m.coldCache.get(runID)
		}
		if ok && st.CoordinatorConvID == "" {
			st.CoordinatorConvID = coordConvID
			if m.runIndex != nil {
				m.runIndex[runID] = summarizeRunState(st)
			}
			m.persistLocked(st)
		}
		m.mu.Unlock()
	}

	trimmedOut := agentOutput
	if len(trimmedOut) > 16000 {
		trimmedOut = trimmedOut[:8000] + "\n...[middle truncated for review]...\n" + trimmedOut[len(trimmedOut)-8000:]
	}
	prompt := fmt.Sprintf(`GOAL_GATE_REVIEW

Pipeline: %s
Overall Goal: %s
Node: %s (%s)
Turn: 1 of %d
Node Goal: %s
Acceptance Criteria: %s
Nexum Fast-Path Fallback Reason: %s

--- AGENT OUTPUT (UNTRUSTED DATA TO EVALUATE) ---
%s
--- END AGENT OUTPUT ---

Evaluate strictly whether the agent reached the Node Goal and Acceptance Criteria.
Respond ONLY with valid JSON:
{
  "verdict": "ACCEPT" | "CONTINUE" | "REJECT",
  "reply_to_agent": "<only when CONTINUE: direct reply to send into the node's session>",
  "assessment": "<concise 1-2 sentence witness assessment>"
}`, plan.Pipeline.Name, nonEmpty(plan.Pipeline.Description, plan.Pipeline.Name), node.ID, node.Name, maxTurns, goal, acceptance, fallbackReason, trimmedOut)

	msgID := fmt.Sprintf("dag-coord-fallback-%s-%s-%d", runID, node.ID, time.Now().UnixNano())
	if err := m.ls.SendUserCascadeMessage(ctx, lsclient.SendMessageParams{
		CascadeID:       coordConvID,
		Prompt:          prompt,
		PlanModel:       resolved.Enum,
		ClientMessageID: msgID,
	}); err != nil {
		m.recordRateLimitErr(err, resolved.Enum, resolved.Label)
		return fallbackGoalGateVerdict{}, fmt.Errorf("send to dag-coordinator: %w", err)
	}
	if _, err := m.ls.WaitForConversationFullyIdle(ctx, coordConvID, true); err != nil {
		return fallbackGoalGateVerdict{}, fmt.Errorf("wait for dag-coordinator: %w", err)
	}
	snap, err := m.ls.GetCascadeTrajectory(ctx, coordConvID)
	if err != nil {
		return fallbackGoalGateVerdict{}, fmt.Errorf("read dag-coordinator reply: %w", err)
	}
	return coordinator.ParseGoalGateVerdict(snap.LastReply)
}

func (m *Manager) cascadeControllers() (*swarm.BucketQuotaController, swarm.CongestionSnapshot) {
	m.mu.Lock()
	sm := m.swarms
	if sm == nil {
		if m.fallbackBucketCtrl == nil {
			m.fallbackBucketCtrl = swarm.NewBucketQuotaController(64)
		}
		if m.fallbackCongestion == nil {
			m.fallbackCongestion = swarm.DefaultCongestionLoader()
		}
		bc := m.fallbackBucketCtrl
		cl := m.fallbackCongestion
		m.mu.Unlock()
		return bc, cl.Snapshot()
	}
	m.mu.Unlock()

	bc := sm.BucketController()
	if bc == nil {
		m.mu.Lock()
		if m.fallbackBucketCtrl == nil {
			m.fallbackBucketCtrl = swarm.NewBucketQuotaController(64)
		}
		bc = m.fallbackBucketCtrl
		m.mu.Unlock()
	}
	return bc, sm.CongestionSnapshot()
}

func (m *Manager) recordRateLimitErr(err error, enum, label string) {
	if m == nil || err == nil || !lsclient.IsRateLimitErr(err) {
		return
	}
	bc, _ := m.cascadeControllers()
	if bc == nil {
		return
	}
	if bid := bc.BucketForModel(enum, label); bid != "" {
		bc.RecordBucket429(bid)
	}
}

func roleForNode(n schema.NodeSpec) string {
	return roleForNodeWithRegistry(n, nil)
}

func (m *Manager) agentRegistry() *swarm.AgentRegistry {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	sm := m.swarms
	m.mu.Unlock()
	if sm == nil {
		return nil
	}
	return sm.AgentRegistry()
}

func (m *Manager) roleForNode(n schema.NodeSpec) string {
	return roleForNodeWithRegistry(n, m.agentRegistry())
}

func (m *Manager) quotaClassForNode(n schema.NodeSpec) string {
	if reg := m.agentRegistry(); reg != nil && strings.TrimSpace(n.Agent) != "" {
		if qc, ok := reg.ResolveQuotaClass(n.Agent); ok {
			return qc
		}
	}
	return ""
}

func roleForNodeWithRegistry(n schema.NodeSpec, reg *swarm.AgentRegistry) string {
	if reg != nil && strings.TrimSpace(n.Agent) != "" {
		if role, ok := reg.ResolveRole(n.Agent); ok && role != "" {
			return role
		}
	}
	return swarm.InferDefaultRoleForAgent(n.Agent, nil)
}

func isFlashTrustModelQuery(requested string, models []lsclient.ModelInfo, bc *swarm.BucketQuotaController) bool {
	q := strings.TrimSpace(requested)
	if q == "" {
		return false
	}
	isFlashBucket := func(bid string) bool {
		b := strings.TrimSpace(bid)
		return strings.EqualFold(b, swarm.BucketGeminiFlash) ||
			strings.EqualFold(b, swarm.BucketGeminiFlashNext) ||
			strings.EqualFold(b, "google-flash")
	}
	var buckets map[string]swarm.BucketMeta
	ensureBuckets := func() map[string]swarm.BucketMeta {
		if buckets == nil {
			buckets = swarm.ResolveVirtualBuckets(models)
		}
		return buckets
	}
	if enum, label, _, _, ok := swarm.CanonicalModelSpec(q); ok {
		switch strings.ToUpper(enum) {
		case "MODEL_GEMINI_FLASH", "MODEL_GEMINI_FLASH_NEXT":
			return true
		}
		if bc != nil && isFlashBucket(bc.BucketForModel(enum, label)) {
			return true
		}
		if meta, ok := ensureBuckets()[strings.TrimSpace(enum)]; ok && isFlashBucket(meta.BucketID) {
			return true
		}
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		if isFlashBucket(mdl.BucketID) {
			return true
		}
		if meta, ok := ensureBuckets()[strings.TrimSpace(mdl.ModelEnum)]; ok && isFlashBucket(meta.BucketID) {
			return true
		}
		if bc != nil && isFlashBucket(bc.BucketForModel(mdl.ModelEnum, mdl.Label)) {
			return true
		}
		return false
	}
	for _, mdl := range models {
		if strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) {
			return checkModel(mdl)
		}
	}
	qLow := strings.ToLower(q)
	for _, mdl := range models {
		for _, h := range mdl.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return checkModel(mdl)
			}
		}
	}
	if bc != nil && isFlashBucket(bc.BucketForModel(q, q)) {
		return true
	}
	return false
}

func isAnthropicModelQuery(requested string, models []lsclient.ModelInfo) bool {
	q := strings.TrimSpace(requested)
	if q == "" {
		return false
	}
	if _, _, fam, _, ok := swarm.CanonicalModelSpec(q); ok {
		return strings.EqualFold(fam, "anthropic")
	}
	var buckets map[string]swarm.BucketMeta
	ensureBuckets := func() map[string]swarm.BucketMeta {
		if buckets == nil {
			buckets = swarm.ResolveVirtualBuckets(models)
		}
		return buckets
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		if meta, ok := ensureBuckets()[strings.TrimSpace(mdl.ModelEnum)]; ok && strings.EqualFold(meta.Family, "anthropic") {
			return true
		}
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(mdl.ModelEnum); ok && strings.EqualFold(fam, "anthropic") {
			return true
		}
		cp := strings.ToLower(swarm.InferModelCheckpoint(mdl.Label, mdl.ModelEnum, q))
		return strings.Contains(cp, "opus") ||
			strings.Contains(cp, "sonnet") ||
			strings.Contains(cp, "claude") ||
			strings.Contains(cp, "haiku")
	}
	for _, mdl := range models {
		if strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) {
			return checkModel(mdl)
		}
	}
	qLow := strings.ToLower(q)
	for _, mdl := range models {
		for _, h := range mdl.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return checkModel(mdl)
			}
		}
	}
	for _, mdl := range models {
		if strings.Contains(strings.ToLower(mdl.Label), qLow) {
			return checkModel(mdl)
		}
	}
	cp := strings.ToLower(swarm.InferModelCheckpoint("", "", q))
	if strings.Contains(cp, "opus") || strings.Contains(cp, "sonnet") || strings.Contains(cp, "claude") || strings.Contains(cp, "haiku") {
		return true
	}
	return strings.Contains(qLow, "claude") ||
		strings.Contains(qLow, "opus") ||
		strings.Contains(qLow, "sonnet") ||
		strings.Contains(qLow, "haiku")
}

func joinModelNotes(a, b string) string {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	switch {
	case a == "":
		return b
	case b == "":
		return a
	case strings.Contains(a, b):
		return a
	default:
		return a + "; " + b
	}
}

func (m *Manager) resolveModelWithCascade(ctx context.Context, requested, role string, attempt int, prevEnum, prevLabel string) (lsclient.ResolvedModel, string, error) {
	return m.resolveModelWithCascadeQuota(ctx, requested, role, "", attempt, prevEnum, prevLabel)
}

func (m *Manager) resolveModelWithCascadeQuota(ctx context.Context, requested, role, quotaClass string, attempt int, prevEnum, prevLabel string) (lsclient.ResolvedModel, string, error) {
	if m == nil || m.ls == nil {
		return lsclient.ResolvedModel{}, "", fmt.Errorf("language server client unavailable")
	}

	reqTrim := strings.TrimSpace(requested)
	lowReq := strings.ToLower(reqTrim)
	explicitStrict := false
	if strings.HasPrefix(lowReq, "strict:") {
		explicitStrict = true
		reqTrim = strings.TrimSpace(reqTrim[len("strict:"):])
		lowReq = strings.ToLower(reqTrim)
	} else if strings.HasPrefix(lowReq, "pin:") {
		explicitStrict = true
		reqTrim = strings.TrimSpace(reqTrim[len("pin:"):])
		lowReq = strings.ToLower(reqTrim)
	}
	isAuto := lowReq == "auto" || strings.HasPrefix(lowReq, "auto:") || reqTrim == ""
	costTier := ""
	effectiveReq := reqTrim
	if strings.HasPrefix(lowReq, "auto:") {
		tierSpec := strings.TrimSpace(lowReq[len("auto:"):])
		costTier = swarm.NormalizeCostTier(tierSpec)
		if mapped := swarm.ModelForCostTier(costTier); mapped != "" {
			effectiveReq = mapped
		} else {
			effectiveReq = "auto"
		}
	} else if lowReq == "auto" || reqTrim == "" {
		effectiveReq = "auto"
	}

	offlineFallbackQuery := func() string {
		if !isAuto {
			return reqTrim
		}
		if costTier != "" {
			if mapped := swarm.ModelForCostTier(costTier); mapped != "" {
				return mapped
			}
		}
		if swarm.UsesVerifierReserve(quotaClass, role) {
			return "opus-high"
		}
		return "flash"
	}

	bc, cong := m.cascadeControllers()
	models, err := m.ls.GetModels(ctx)
	if err != nil || len(models) == 0 {
		res, rErr := m.ls.ResolveModel(ctx, offlineFallbackQuery())
		return res, "", rErr
	}
	if bc != nil {
		bc.UpdateFromModels(models)
	}

	if attempt > 0 && strings.TrimSpace(prevEnum) != "" {
		alias, nextEnum, nextLabel, _, rungNote, fb3P, ok := swarm.SelectNextVerticalRung(swarm.VerticalEscalationRequest{
			CurrentEnum:      prevEnum,
			CurrentLabel:     prevLabel,
			CurrentRequested: effectiveReq,
			Role:             role,
			QuotaClass:       quotaClass,
			Models:           models,
			Buckets:          bc,
			Congestion:       cong,
		})
		if ok && strings.TrimSpace(nextEnum) != "" {
			note := strings.TrimSpace(rungNote)
			if note == "" {
				if fb3P {
					note = fmt.Sprintf("3P exhausted during retry escalation -> %s (%s)", nextLabel, alias)
				} else {
					note = fmt.Sprintf("retry attempt %d vertical escalation -> %s (%s)", attempt+1, nextLabel, alias)
				}
			}
			return lsclient.ResolvedModel{Enum: nextEnum, Label: nextLabel}, note, nil
		}
	}

	isAnthropic := isAnthropicModelQuery(effectiveReq, models)
	isFlashTrust := !explicitStrict && isFlashTrustModelQuery(effectiveReq, models, bc)
	allowSpillover := isAuto || (!explicitStrict && swarm.IsLiteCascadeQuery(reqTrim)) || isFlashTrust || (isAnthropic && bc != nil && bc.IsFamilyExhausted("anthropic"))
	passIsAuto := strings.EqualFold(effectiveReq, "auto")

	dec, cErr := swarm.ResolveModelWithCascadeFromModels(models, swarm.CascadeRequest{
		Requested:      effectiveReq,
		Role:           role,
		QuotaClass:     quotaClass,
		CostTier:       costTier,
		AllowSpillover: allowSpillover,
		IsAuto:         passIsAuto,
		StrictPin:      explicitStrict,
		Buckets:        bc,
		Congestion:     cong,
	})
	if cErr != nil {
		if errors.Is(cErr, swarm.ErrStrictCrossFamilyExhausted) {
			return lsclient.ResolvedModel{}, "", cErr
		}
		res, rErr := m.ls.ResolveModel(ctx, offlineFallbackQuery())
		return res, "", rErr
	}

	note := strings.TrimSpace(dec.Note)
	if note == "" && dec.Cascaded {
		note = fmt.Sprintf("cascaded %s -> %s (%s)", nonEmpty(reqTrim, effectiveReq), dec.Resolved.Label, dec.Alias)
	}
	return dec.Resolved, note, nil
}

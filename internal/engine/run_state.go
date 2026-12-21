package engine

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/coordinator"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
	"github.com/WillBeebe/nectere/v2/internal/schema"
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

// NodeInterval records one scheduler pass. A skipped node can have only a
// finish time, and an interrupted one can have only a start time.
type NodeInterval struct {
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Status     string     `json:"status"`
}

// NodeRunState holds durable live state, Nexum receipt pointers, and outputs for one DAG node.
// Pointer-containing fields are grouped before scalar fields to eliminate padding and cut GC ptrdata.
type NodeRunState struct {
	StartedAt               *time.Time                 `json:"started_at,omitempty"`
	FinishedAt              *time.Time                 `json:"finished_at,omitempty"`
	Previous                []NodeInterval             `json:"previous,omitempty"`
	Conspectus              []ConspectusRecord         `json:"conspectus,omitempty"`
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

func (n *NodeRunState) interval() NodeInterval {
	return NodeInterval{StartedAt: n.StartedAt, FinishedAt: n.FinishedAt, Status: n.Status}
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
	Evidence            *RunEvidence             `json:"evidence,omitempty"`
	evidenceNodes       map[string]string        // previous commitments for detecting node changes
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

func isTerminalRunStatus(status string) bool {
	if len(status) > 2048 || !isPrintableASCIIStatus(status) {
		return false
	}
	in := DefaultDecideTerminalRunStatusInput()
	in.Status = status
	res, err := DecideTerminalRunStatus(in)
	return err == nil && res == "yes"
}

func isPrintableASCIIStatus(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func (m *Manager) normalizeInterruptedRun(st *RunState) bool {
	if st == nil || (st.Status != RunStatusRunning && st.Status != RunStatusCancelling) {
		return false
	}
	m.verifyEvidence(st)
	st.Status = RunStatusFailed
	st.Error = "interrupted by sidecar restart (ready to resume from checkpoint)"
	for _, n := range st.Nodes {
		if n != nil && n.Status == NodeStatusRunning {
			n.Status = NodeStatusFailed
			n.Error = "interrupted by sidecar restart"
		}
	}
	if e := st.Evidence; e != nil && e.InvalidAt == 0 {
		m.checkpoint(st, e.Checkpoints[len(e.Checkpoints)-1].ForcedGate)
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
		if json.Unmarshal(raw, &sum) != nil || sum.RunID == "" || sum.RunID+".json" != e.Name() {
			continue
		}
		// Any run left in "running" across a sidecar crash becomes resumable "failed".
		if sum.Status == RunStatusRunning || sum.Status == RunStatusCancelling {
			var st RunState
			if json.Unmarshal(raw, &st) == nil && st.RunID != "" {
				if m.normalizeInterruptedRun(&st) {
					m.writeRunSnapshot(&st)
				}
				sum = summarizeRunState(&st)
			}
		}
		// Keep only lightweight metadata in RAM at boot; full RunState is lazy-loaded on demand.
		m.runIndex[sum.RunID] = sum
	}
}

// CountRuns returns the total number of known runs (resident + indexed cold runs)
// and how many are currently running without cloning any RunState.
func (m *Manager) CountRuns() (total int, active int) {
	if m == nil {
		return 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	total = len(m.runs)
	for _, r := range m.runs {
		if r != nil && r.Status == RunStatusRunning {
			active++
		}
	}
	for id, sum := range m.runIndex {
		if _, inMem := m.runs[id]; !inMem {
			total++
			if sum.Status == RunStatusRunning {
				active++
			}
		}
	}
	return total, active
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
	if json.Unmarshal(raw, &st) != nil || st.RunID != runID {
		return nil, false
	}
	if m.normalizeInterruptedRun(&st) {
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

func (m *Manager) persistLocked(st *RunState) {
	if st == nil {
		return
	}
	m.checkpoint(st, m.forceLLMGoalGate)
	if fn := m.onChange.Load(); fn != nil && *fn != nil {
		(*fn)(st.RunID, st.Status)
	}
	if m.dataDir == "" {
		return
	}
	snap := clonePersistSnapshot(st)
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
	cp.Previous = slices.Clone(n.Previous)
	cp.Conspectus = slices.Clone(n.Conspectus)
	for i := range cp.Previous {
		cp.Previous[i].StartedAt = cloneTimePtr(n.Previous[i].StartedAt)
		cp.Previous[i].FinishedAt = cloneTimePtr(n.Previous[i].FinishedAt)
	}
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
	cp := clonePersistSnapshot(st)
	if cp != nil {
		cp.Evidence = st.Evidence.clone()
		cp.Pipeline = clonePipeline(st.Pipeline)
	}
	return cp
}

// Execution owns its pipeline and published checkpoints never change. The
// writer only needs its own history header to pin an immutable prefix. Callers
// that can mutate the result get a full copy through cloneRunState instead.
func clonePersistSnapshot(st *RunState) *RunState {
	if st == nil {
		return nil
	}
	cp := *st
	if st.Evidence != nil {
		e := *st.Evidence
		cp.Evidence = &e
	}
	cp.evidenceNodes = nil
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

func clonePipeline(p schema.Pipeline) schema.Pipeline {
	if p.Coordinator.Enabled != nil {
		enabled := *p.Coordinator.Enabled
		p.Coordinator.Enabled = &enabled
	}
	p.Inputs = maps.Clone(p.Inputs)
	p.Gates = slices.Clone(p.Gates)
	for i := range p.Gates {
		g := &p.Gates[i]
		g.Voters = slices.Clone(g.Voters)
		g.Options = slices.Clone(g.Options)
		g.Weights = maps.Clone(g.Weights)
	}
	p.Nodes = slices.Clone(p.Nodes)
	for i := range p.Nodes {
		n := &p.Nodes[i]
		n.DependsOn = slices.Clone(n.DependsOn)
		n.GateDependencies = slices.Clone(n.GateDependencies)
		n.With = maps.Clone(n.With)
	}
	return p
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

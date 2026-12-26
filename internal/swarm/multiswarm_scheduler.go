package swarm

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/difficulty"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/meshbalance"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/overlay"
)

const (
	defaultTurn1MaxFanout      = 16
	defaultMaxActiveHedges     = 4
	maxHedgeWorktreeSearchSlot = 64

	tagLocalOnly         = "local_only"
	tagLowPrioSaturation = "low_prio_saturation"
	tagSaturation        = "saturation"
	tagOpportunistic     = "opportunistic"
	tagBackfill          = "backfill"
	tagPriorityLow       = "priority:low"
)

var (
	// ErrMeshCrossSwarmConflict indicates an operation would violate cross-swarm
	// DisjointPathEnvelope isolation against currently active work.
	ErrMeshCrossSwarmConflict = errors.New("swarm/mesh: cross-swarm DisjointPathEnvelope conflict")

	errMeshCancelPreconditionFailed = errors.New("swarm/mesh: conditional cancel precondition no longer holds")
)

type cachedEnvelopeEntry struct {
	SwarmID          string
	TaskName         string
	SpeculativeGroup string
	Active           bool
	Terminal         bool
	Envelope         meshbalance.DisjointPathEnvelope
}

type pendingEnvelopeEntry struct {
	Token          uint64
	ActionID       string
	SnapshotID     string
	TriggerEventID string
	SnapshotDigest string
	DecisionID     string
	OutboxAttempts int
	OutboxBound    bool
	OutboxAmbig    bool
	FromAuthorizer bool
	Entry          cachedEnvelopeEntry
}

type multiSwarmSchedulerState struct {
	indexMu                    sync.Mutex // strictly ordered BEFORE ls.mu and mu; never acquired under ls.mu
	mu                         sync.Mutex
	defaultRepo                string
	activeCycles               map[string]bool
	swarmEnvelopes             map[string][]cachedEnvelopeEntry
	pendingEnvs                map[string]pendingEnvelopeEntry
	nextPendingToken           uint64
	saturationSlots            map[string]bool
	lastTurn1                  map[string]*MultiSwarmTurn1Plan
	lastHedges                 map[string]*MultiSwarmHedgePlan
	lastSpace                  map[string]*MultiSwarmSpaceMakerResult
	beforeSpaceMakerCancel     func(targetSwarm, taskName string) // test hook only
	beforeSettleEnvelopeUpdate func(swarmID string)               // test hook only
}

var multiSwarmStates sync.Map // weak.Pointer[Manager] -> *multiSwarmSchedulerState

func newMultiSwarmSchedulerState() *multiSwarmSchedulerState {
	return &multiSwarmSchedulerState{
		activeCycles:    make(map[string]bool),
		swarmEnvelopes:  make(map[string][]cachedEnvelopeEntry),
		pendingEnvs:     make(map[string]pendingEnvelopeEntry),
		saturationSlots: make(map[string]bool),
		lastTurn1:       make(map[string]*MultiSwarmTurn1Plan),
		lastHedges:      make(map[string]*MultiSwarmHedgePlan),
		lastSpace:       make(map[string]*MultiSwarmSpaceMakerResult),
	}
}

func pendingEnvKey(swarmID, taskName string) string { return swarmID + "\x00" + taskName }

func peekMeshSchedulerState(m *Manager) *multiSwarmSchedulerState {
	if m == nil {
		return nil
	}
	if v, ok := multiSwarmStates.Load(weak.Make(m)); ok {
		return v.(*multiSwarmSchedulerState)
	}
	return nil
}

func meshSchedulerStateForManager(m *Manager) *multiSwarmSchedulerState {
	if m == nil {
		return newMultiSwarmSchedulerState()
	}
	wp := weak.Make(m)
	if v, ok := multiSwarmStates.Load(wp); ok {
		return v.(*multiSwarmSchedulerState)
	}
	st := newMultiSwarmSchedulerState()
	actual, loaded := multiSwarmStates.LoadOrStore(wp, st)
	if !loaded {
		runtime.AddCleanup(m, func(k weak.Pointer[Manager]) {
			multiSwarmStates.Delete(k)
		}, wp)
	}
	return actual.(*multiSwarmSchedulerState)
}

// MeshRuntimeStatusInfo captures verified provenance for the active Layer-3
// .f32 Mesh Balancing Cogito ensemble alongside its embedded Fari policy hash.
type MeshRuntimeStatusInfo struct {
	Status       overlay.F32LoadStatus `json:"status"`
	ModelID      string                `json:"model_id"`
	ModelSHA256  string                `json:"model_sha256"`
	PolicySHA256 string                `json:"policy_sha256"`
}

// ActiveMeshRuntimeStatus reports the active (verified Layer-3 or embedded)
// meshbalance ensemble status without mutating global runtime state.
func ActiveMeshRuntimeStatus() MeshRuntimeStatusInfo {
	return MeshRuntimeStatusInfo{
		Status:       meshbalance.RuntimeStatus(),
		ModelID:      meshbalance.ModelID(),
		ModelSHA256:  meshbalance.ModelSHA256(),
		PolicySHA256: meshbalance.PolicySourceSHA256(),
	}
}

// ReloadMeshBalanceRuntime loads and validates Layer-3 runtime .f32 weights for
// meshbalance using dir (or $NECTERE_MODEL_DIR / default config directory when
// dir is empty). Signature, SHA-256 pin, and expiry checks are always enforced
// fail-closed via overlay.LoadF32ModelFromDir, reverting cleanly to embedded
// weights on failure.
func (m *Manager) ReloadMeshBalanceRuntime(dir string, opts ...overlay.VerifyOption) (MeshRuntimeStatusInfo, error) {
	var loadErr error
	if trimmed := strings.TrimSpace(dir); trimmed != "" {
		_, loadErr = meshbalance.LoadRuntimeFromDir(trimmed, opts...)
	} else {
		_, loadErr = meshbalance.Reload(opts...)
	}
	return ActiveMeshRuntimeStatus(), loadErr
}

// SetMeshDefaultRepo configures the repository slug associated with Manager for
// DisjointPathEnvelope normalization across swarms.
func (m *Manager) SetMeshDefaultRepo(repo string) {
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	st.defaultRepo = strings.TrimSpace(repo)
	st.mu.Unlock()
}

// MarkTaskSaturationSlot explicitly classifies an active or pending task slot as
// low-priority opportunistic saturation backfill for Space-Maker eviction order.
func (m *Manager) MarkTaskSaturationSlot(swarmID, taskName string, saturation bool) {
	st := meshSchedulerStateForManager(m)
	key := swarmID + "\x00" + sanitizeName(taskName)
	st.mu.Lock()
	if saturation {
		st.saturationSlots[key] = true
	} else {
		delete(st.saturationSlots, key)
	}
	st.mu.Unlock()
}

// MeshNodeDescriptor describes a healthy local or remote Comlink mesh node's
// normalized capacity and supported host kinds.
type MeshNodeDescriptor struct {
	State          meshbalance.MeshNodeState `json:"state"`
	HostKinds      []string                  `json:"host_kinds,omitempty"`
	Transport      string                    `json:"transport"`
	MaxWorkers     int                       `json:"max_workers"`
	ActiveWorkers  int                       `json:"active_workers"`
	SupportsGitRef bool                      `json:"supports_git_ref"`
	Eligible       bool                      `json:"eligible"`
}

// CollectMeshNodes discovers local execution capacity plus healthy online
// Comlink peers from FederationPeerDirectory.
func (m *Manager) CollectMeshNodes(ctx context.Context) ([]MeshNodeDescriptor, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	localMax := m.maxLocalActiveLimit()
	if localMax <= 0 {
		localMax = MaxLocalActiveFromEnv()
	}
	localActive := 0
	if m.localActive != nil {
		localActive = m.localActive.Count()
	}
	localFree := max(0, localMax-localActive)
	localBusy := clampUnit(m.localBusyRatio())
	localKind := NormalizeHostKind(m.localHostKind(nil))
	var localKinds []string
	if localKind != "" {
		localKinds = []string{localKind}
	}

	localCapNorm := clampRange(float64(max(localMax, 1))/16.0, 0.25, 0.85)
	nodes := []MeshNodeDescriptor{{
		State: meshbalance.MeshNodeState{
			NodeID: "local", IsLocal: true, Healthy: true, FreeSlots: localFree,
			CapacityNorm: localCapNorm, HealthScore: 1.0, RTTMS: 0, BusyRatio: localBusy,
		},
		HostKinds: localKinds, Transport: TransportLocal, MaxWorkers: localMax, ActiveWorkers: localActive, Eligible: true,
	}}

	snap, err := m.ListFederationPeers(ctx, FederationPeerQuery{RequireOnline: true})
	allSnaps := m.ListActiveSwarms()
	liveLocalActive, livePeerActive := countLiveActiveTasksByNode(allSnaps)
	effectiveLocalActive := max(localActive, liveLocalActive)
	nodes[0].ActiveWorkers = effectiveLocalActive
	nodes[0].State.FreeSlots = max(0, localMax-effectiveLocalActive)
	nodes[0].State.BusyRatio = max(localBusy, clampUnit(float64(effectiveLocalActive)/float64(max(1, localMax))))
	if err != nil {
		return nodes, err
	}
	for _, p := range snap.Peers {
		peerID := nonEmpty(strings.TrimSpace(p.PeerNumber), strings.TrimSpace(p.PeerShortID))
		if peerID == "" {
			continue
		}
		// Deduct locally dispatched active tasks that peer telemetry may not have echoed yet.
		inFlightExcess := max(0, livePeerActive[peerID]-max(0, p.ActiveWorkers))
		effectiveFree := max(0, p.FreeSlots-inFlightExcess)
		healthy := p.Online && p.Eligible && effectiveFree > 0 && p.IneligibleReason == ""
		nodes = append(nodes, MeshNodeDescriptor{
			State: meshbalance.MeshNodeState{
				NodeID: peerID, Healthy: healthy, FreeSlots: effectiveFree,
				CapacityNorm: computePeerCapacityNorm(p), HealthScore: computePeerHealthScore(p, healthy),
				RTTMS: float64(max(int64(0), p.RTTMs)), BusyRatio: computePeerBusyRatio(p),
			},
			HostKinds: normalizeHostKindList(p.HostKinds), Transport: TransportComlink,
			MaxWorkers: max(0, p.MaxLocalWorkers), ActiveWorkers: max(max(0, p.ActiveWorkers), livePeerActive[peerID]),
			SupportsGitRef: p.SupportsGitRefRemote, Eligible: p.Eligible,
		})
	}
	return nodes, nil
}

func countLiveActiveTasksByNode(allSnaps []*SwarmSnapshot) (localActive int, peerActive map[string]int) {
	peerActive = make(map[string]int)
	for _, s := range allSnaps {
		if s == nil || s.Status != SwarmStatusActive {
			continue
		}
		for _, t := range s.Tasks {
			if t == nil || (t.Status != TaskStatusActive && t.Status != TaskStatusReported && t.Status != TaskStatusReviewed) {
				continue
			}
			peer := ""
			if t.Assignee != "" {
				if mem := s.Members[t.Assignee]; mem != nil && mem.Transport == TransportComlink {
					peer = strings.TrimSpace(mem.ComlinkPeer)
				}
			}
			if peer != "" {
				peerActive[peer]++
			} else {
				localActive++
			}
		}
	}
	return localActive, peerActive
}

func normalizeHostKindList(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, k := range raw {
		if nk := NormalizeHostKind(k); nk != "" {
			if _, dup := seen[nk]; !dup {
				seen[nk] = struct{}{}
				out = append(out, nk)
			}
		}
	}
	return out
}

func nodeSupportsHostKind(node MeshNodeDescriptor, want string) bool {
	if want = NormalizeHostKind(want); want == "" {
		return true
	}
	return slices.ContainsFunc(node.HostKinds, func(hk string) bool { return NormalizeHostKind(hk) == want })
}

func computePeerBusyRatio(p FederationPeerInfo) float64 {
	if p.MaxLocalWorkers > 0 {
		return clampUnit(float64(max(0, p.ActiveWorkers)) / float64(p.MaxLocalWorkers))
	}
	if p.CPUIdlePct > 0 || p.ActiveWorkers == 0 {
		idle := min(100, max(0, p.CPUIdlePct))
		return clampUnit(1.0 - float64(idle)/100.0)
	}
	return 0.5
}

func computePeerCapacityNorm(p FederationPeerInfo) float64 {
	slotScore := clampUnit(float64(max(p.FreeSlots, p.MaxLocalWorkers)) / 16.0)
	coreScore := clampUnit(float64(max(0, p.CPUCores)) / 32.0)
	memScore := clampUnit(float64(p.MemAvailBytes) / float64(64<<30))
	raw := max(slotScore, 0.5*coreScore+0.3*slotScore+0.2*memScore)
	if p.Score > 0 {
		raw = clampUnit(0.75*raw + 0.25*clampUnit(float64(p.Score)/1000.0))
	}
	return clampRange(raw, 0.2, 1.0)
}

func computePeerHealthScore(p FederationPeerInfo, healthy bool) float64 {
	if !healthy {
		return 0
	}
	score := 0.85
	if p.HelloVerified {
		score += 0.08
	}
	if p.DualLaneReady || p.DualLaneActive {
		score += 0.05
	}
	if p.RTTMs > 250 {
		score -= min(0.25, float64(p.RTTMs-250)/2000.0)
	}
	return clampRange(score, 0.2, 1.0)
}

// TaskPlacementConstraints holds scheduling constraints extracted from a TaskRecord.
type TaskPlacementConstraints struct {
	LocalOnly         bool   `json:"local_only,omitempty"`
	RequiredHostKind  string `json:"required_host_kind,omitempty"`
	PreferredHostKind string `json:"preferred_host_kind,omitempty"`
	HeavyCompute      bool   `json:"heavy_compute"`
	LowPrioSaturation bool   `json:"low_prio_saturation,omitempty"`
}

func extractTaskPlacementConstraints(t *TaskRecord, heavy DecisionWithScore) TaskPlacementConstraints {
	c := TaskPlacementConstraints{
		HeavyCompute: heavy.HeavyCompute,
	}
	if t == nil {
		return c
	}
	for _, raw := range t.CapabilityTags {
		tag := strings.ToLower(strings.TrimSpace(raw))
		switch {
		case tag == tagLocalOnly || tag == "local-only" || tag == "placement:local_only" || tag == "placement=local_only" || tag == "host:local":
			c.LocalOnly = true
		case strings.HasPrefix(tag, "host_kind:") || strings.HasPrefix(tag, "host_kind=") ||
			strings.HasPrefix(tag, "required_host_kind:") || strings.HasPrefix(tag, "required_host_kind="):
			_, val, _ := strings.Cut(tag, ":")
			if val == "" {
				_, val, _ = strings.Cut(tag, "=")
			}
			if hk := NormalizeHostKind(val); hk != "" {
				c.RequiredHostKind = hk
			}
		case strings.HasPrefix(tag, "preferred_host_kind:") || strings.HasPrefix(tag, "preferred_host_kind="):
			_, val, _ := strings.Cut(tag, ":")
			if val == "" {
				_, val, _ = strings.Cut(tag, "=")
			}
			if hk := NormalizeHostKind(val); hk != "" {
				c.PreferredHostKind = hk
			}
		case tag == tagLowPrioSaturation || tag == tagSaturation || tag == tagOpportunistic || tag == tagBackfill:
			c.LowPrioSaturation = true
		case tag == tagPriorityLow && t.CostTier == "trivial" && !heavy.HeavyCompute:
			c.LowPrioSaturation = true
		}
	}
	if strings.EqualFold(strings.TrimSpace(t.Scope), tagLocalOnly) {
		c.LocalOnly = true
	}
	if strings.EqualFold(strings.TrimSpace(t.Scope), tagLowPrioSaturation) || strings.EqualFold(strings.TrimSpace(t.Scope), tagSaturation) {
		c.LowPrioSaturation = true
	}
	return c
}

type DecisionWithScore struct {
	HeavyCompute     bool
	DifficultyScore  float64
	DifficultyResult difficulty.Result
	Assessment       TaskDifficultyAssessment
	IsArticulation   bool
	DownstreamFanout int
	GraphDepth       int
	ReworkRisk       float64
}

type graphTaskMetrics struct {
	fanOut         int
	depth          int
	isArticulation bool
}

func computeGraphTaskMetrics(tasks map[string]*TaskRecord) map[string]graphTaskMetrics {
	out := make(map[string]graphTaskMetrics, len(tasks))
	if len(tasks) == 0 {
		return out
	}

	children := make(map[string][]string, len(tasks))
	inDeg := make(map[string]int, len(tasks))
	for name, t := range tasks {
		if t == nil {
			continue
		}
		out[name] = graphTaskMetrics{}
		for _, dep := range t.PendingDeps {
			if dep.TaskName == "" || dep.TaskName == name {
				continue
			}
			if _, exists := tasks[dep.TaskName]; !exists {
				continue
			}
			children[dep.TaskName] = append(children[dep.TaskName], name)
			inDeg[name]++
		}
	}

	for name := range tasks {
		// BFS for transitive downstream fanout.
		seen := make(map[string]bool)
		queue := append([]string(nil), children[name]...)
		for len(queue) > 0 {
			cur := queue[0]
			queue = queue[1:]
			if seen[cur] {
				continue
			}
			seen[cur] = true
			queue = append(queue, children[cur]...)
		}

		// Shortest/max path depth from roots using memoized DFS (guarded against cycles).
		m := out[name]
		m.fanOut = len(seen)
		m.depth = maxTaskDepth(name, tasks, make(map[string]bool))
		out[name] = m
	}

	order := slices.Sorted(maps.Keys(tasks))
	widthReport := AnalyzeTaskRecordsDAGWidth(tasks, order, DAGComputeBudget{})
	for _, b := range widthReport.Bottlenecks {
		if m, ok := out[b.TaskName]; ok {
			if b.IsArticulation {
				m.isArticulation = true
			}
			if b.DownstreamCount > m.fanOut {
				m.fanOut = b.DownstreamCount
			}
			out[b.TaskName] = m
		}
	}
	for name, m := range out {
		if !m.isArticulation && m.fanOut > 0 && inDeg[name] == 0 && len(children[name]) >= 2 {
			m.isArticulation = true
			out[name] = m
		}
	}
	return out
}

func maxTaskDepth(name string, tasks map[string]*TaskRecord, visiting map[string]bool) int {
	t := tasks[name]
	if t == nil || len(t.PendingDeps) == 0 || visiting[name] {
		return 0
	}
	visiting[name] = true
	best := 0
	for _, dep := range t.PendingDeps {
		if _, ok := tasks[dep.TaskName]; !ok {
			continue
		}
		d := 1 + maxTaskDepth(dep.TaskName, tasks, visiting)
		if d > best {
			best = d
		}
	}
	delete(visiting, name)
	return best
}

func (m *Manager) taskRepoSlug(snap *SwarmSnapshot, t *TaskRecord) string {
	if t != nil && strings.HasPrefix(strings.TrimSpace(t.Scope), "repo:") {
		if slug := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(t.Scope), "repo:")); slug != "" {
			return slug
		}
	}
	var defRepo string
	if st := peekMeshSchedulerState(m); st != nil {
		st.mu.Lock()
		defRepo = st.defaultRepo
		st.mu.Unlock()
	}
	if defRepo != "" {
		return defRepo
	}
	if snap != nil && len(snap.WorkspaceURIs) > 0 && strings.TrimSpace(snap.WorkspaceURIs[0]) != "" {
		base := strings.TrimPrefix(strings.TrimSpace(snap.WorkspaceURIs[0]), "file://")
		if clean := filepath.Clean(base); clean != "." && clean != "/" {
			return filepath.Base(clean)
		}
	}
	return "default"
}

func (m *Manager) envelopeForTask(swarmID string, snap *SwarmSnapshot, t *TaskRecord) meshbalance.DisjointPathEnvelope {
	if t == nil {
		return meshbalance.DisjointPathEnvelope{SwarmID: swarmID}
	}
	return meshbalance.NormalizeEnvelope(meshbalance.DisjointPathEnvelope{
		SwarmID:    swarmID,
		Repo:       m.taskRepoSlug(snap, t),
		OwnedPaths: slices.Clone(t.OwnedPaths),
		ReadPaths:  slices.Clone(t.ReadPaths),
		ReadOnly:   t.ReadOnly,
	})
}

func evaluateTaskProfile(t *TaskRecord, gm graphTaskMetrics, policy string, localBusy float64, remoteFree int) DecisionWithScore {
	if t == nil {
		return DecisionWithScore{}
	}
	sched := taskRecordHeavyDecision(t, policy, localBusy, remoteFree)
	assess := AssessTaskDifficulty(TaskDifficultyInput{
		OwnedPaths:           t.OwnedPaths,
		ReadPaths:            t.ReadPaths,
		ReadOnly:             t.ReadOnly,
		DepFanIn:             len(t.PendingDeps),
		DepFanOut:            gm.fanOut,
		IsArticulationPoint:  gm.isArticulation,
		GraphDepth:           gm.depth,
		GraphDifficultyPrior: t.GraphDifficultyPrior,
		WitnessCount:         len(t.RequiredWitnesses),
	})
	heavy := sched.HeavyCompute || assess.PredictedCompileHeavy
	if t.HeavyComputeExplicit {
		heavy = t.HeavyCompute
	}
	reworkRisk := clampUnit(float64(t.CodeReworkCount) * 0.25)
	if heavy {
		reworkRisk = max(reworkRisk, 0.25)
	}
	return DecisionWithScore{
		HeavyCompute:    heavy,
		DifficultyScore: assess.DifficultyScore,
		DifficultyResult: difficulty.Result{
			DifficultyScore: assess.DifficultyScore, ClampedScore: assess.ClampedScore,
			Tier: assess.Tier, Confidence: assess.Confidence, PredictedCompileHeavy: heavy,
			CompileHeavyProb: assess.CompileHeavyProb, DurationBucket: assess.DurationBucket,
			SplitCandidate: assess.SplitCandidate, SplitProb: assess.SplitProb,
			ModelID: assess.ModelID, PolicySHA256: assess.PolicySHA256, FallbackUsed: assess.FallbackUsed,
		},
		Assessment: assess, IsArticulation: gm.isArticulation,
		DownstreamFanout: gm.fanOut, GraphDepth: gm.depth, ReworkRisk: reworkRisk,
	}
}

// RefreshMeshEnvelopeIndex rebuilds the active cross-swarm DisjointPathEnvelope
// snapshot independently of pending dispatch reservations so authorizers and planners
// stay consistent without nested ls.mu locking or clobbering in-flight admissions.
func (m *Manager) RefreshMeshEnvelopeIndex() {
	if m != nil {
		m.updateEnvelopeIndex(nil)
	}
}

func (m *Manager) updateEnvelopeIndex(onLocked func(*multiSwarmSchedulerState)) {
	st := meshSchedulerStateForManager(m)
	st.indexMu.Lock()
	idx := m.buildMeshEnvelopeIndex()
	st.mu.Lock()
	swapEnvelopeIndexLocked(st, idx)
	if onLocked != nil {
		onLocked(st)
	}
	st.mu.Unlock()
	st.indexMu.Unlock()
}

func cloneCachedEnvelopeEntry(e cachedEnvelopeEntry) cachedEnvelopeEntry {
	e.Envelope.OwnedPaths = slices.Clone(e.Envelope.OwnedPaths)
	e.Envelope.ReadPaths = slices.Clone(e.Envelope.ReadPaths)
	return e
}

func isPendingAuthorizerShadowed(idx map[string][]cachedEnvelopeEntry, pe pendingEnvelopeEntry) bool {
	if !pe.FromAuthorizer {
		return false
	}
	for _, e := range idx[pe.Entry.SwarmID] {
		if e.TaskName == pe.Entry.TaskName && (e.Active || e.Terminal) {
			return true
		}
	}
	return false
}

func swapEnvelopeIndexLocked(st *multiSwarmSchedulerState, idx map[string][]cachedEnvelopeEntry) {
	st.swarmEnvelopes = idx
	for k, pe := range st.pendingEnvs {
		if isPendingAuthorizerShadowed(idx, pe) {
			delete(st.pendingEnvs, k)
		}
	}
}

func (m *Manager) buildMeshEnvelopeIndex() map[string][]cachedEnvelopeEntry {
	allSnaps := m.ListActiveSwarms()
	idx := make(map[string][]cachedEnvelopeEntry, len(allSnaps))
	for _, s := range allSnaps {
		if s == nil || s.Status != SwarmStatusActive {
			continue
		}
		entries := make([]cachedEnvelopeEntry, 0, len(s.Tasks))
		for _, t := range s.Tasks {
			if t == nil {
				continue
			}
			active := t.Status == TaskStatusActive || t.Status == TaskStatusReported || t.Status == TaskStatusReviewed
			entries = append(entries, cachedEnvelopeEntry{
				SwarmID:          s.SwarmID,
				TaskName:         t.Name,
				SpeculativeGroup: t.SpeculativeGroup,
				Active:           active,
				Terminal:         IsTaskTerminalStatus(t.Status),
				Envelope:         m.envelopeForTask(s.SwarmID, s, t),
			})
		}
		idx[s.SwarmID] = entries
	}
	return idx
}

func (m *Manager) refreshAndCollectActiveEnvelopes() []cachedEnvelopeEntry {
	var active []cachedEnvelopeEntry
	m.updateEnvelopeIndex(func(st *multiSwarmSchedulerState) {
		active = collectActiveEnvelopeEntriesLocked(st)
	})
	return active
}

// snapshotActiveEnvelopesReadOnly builds a private live-envelope snapshot paired
// with deep-copied pending reservations without swapping st.swarmEnvelopes,
// deleting st.pendingEnvs, or lazily inserting into multiSwarmStates.
func (m *Manager) snapshotActiveEnvelopesReadOnly() []cachedEnvelopeEntry {
	var idx map[string][]cachedEnvelopeEntry
	var pendingCopy []pendingEnvelopeEntry
	if st := peekMeshSchedulerState(m); st != nil {
		// Preserve indexMu -> ls.mu -> mu ordering so idx and pendingCopy are mutually consistent.
		st.indexMu.Lock()
		idx = m.buildMeshEnvelopeIndex()
		st.mu.Lock()
		if len(st.pendingEnvs) > 0 {
			pendingCopy = make([]pendingEnvelopeEntry, 0, len(st.pendingEnvs))
			for _, pe := range st.pendingEnvs {
				pe.Entry = cloneCachedEnvelopeEntry(pe.Entry)
				pendingCopy = append(pendingCopy, pe)
			}
		}
		st.mu.Unlock()
		st.indexMu.Unlock()
	} else {
		idx = m.buildMeshEnvelopeIndex()
	}
	var out []cachedEnvelopeEntry
	for _, entries := range idx {
		for _, e := range entries {
			if e.Active {
				out = append(out, cloneCachedEnvelopeEntry(e))
			}
		}
	}
	for _, pe := range pendingCopy {
		if isPendingAuthorizerShadowed(idx, pe) {
			continue
		}
		e := cloneCachedEnvelopeEntry(pe.Entry)
		e.Active = true
		out = append(out, e)
	}
	return out
}

// CrossSwarmConflictHit identifies a specific colliding task and path detail.
type CrossSwarmConflictHit struct {
	OtherSwarmID string                     `json:"other_swarm_id"`
	OtherTask    string                     `json:"other_task"`
	Detail       meshbalance.ConflictDetail `json:"detail"`
}

// CrossSwarmConflictResult reports whether an incoming envelope overlaps any
// currently executing or pending-dispatch task across active swarms.
type CrossSwarmConflictResult struct {
	Conflict bool                    `json:"conflict"`
	Hits     []CrossSwarmConflictHit `json:"hits,omitempty"`
}

// CheckCrossSwarmPathConflict checks incoming against active and pending-dispatch
// tasks across all active swarms (and outside skipSpecGroup within swarmID)
// using meshbalance.EnvelopesConflict symmetric glob/path matching.
func (m *Manager) CheckCrossSwarmPathConflict(
	_ context.Context,
	swarmID string,
	incoming meshbalance.DisjointPathEnvelope,
	skipSpecGroup string,
) (CrossSwarmConflictResult, error) {
	if m == nil {
		return CrossSwarmConflictResult{}, errors.New("swarm manager unavailable")
	}
	hits := checkEnvAgainstActive(swarmID, incoming, skipSpecGroup, m.refreshAndCollectActiveEnvelopes())
	sortConflictHits(hits)
	return CrossSwarmConflictResult{Conflict: len(hits) > 0, Hits: hits}, nil
}

func sortConflictHits(hits []CrossSwarmConflictHit) {
	slices.SortStableFunc(hits, func(a, b CrossSwarmConflictHit) int {
		if c := cmp.Compare(a.OtherSwarmID, b.OtherSwarmID); c != 0 {
			return c
		}
		return cmp.Compare(a.OtherTask, b.OtherTask)
	})
}

// MultiSwarmTurn1Assignment maps one ready task onto a concrete local or
// Comlink remote node for Turn-1 saturation.
type MultiSwarmTurn1Assignment struct {
	SwarmID          string                           `json:"swarm_id"`
	TaskName         string                           `json:"task_name"`
	SpeculativeGroup string                           `json:"speculative_group,omitempty"`
	Generation       uint64                           `json:"generation"`
	NodeID           string                           `json:"node_id"`
	IsLocal          bool                             `json:"is_local"`
	Transport        string                           `json:"transport"`
	ComlinkPeer      string                           `json:"comlink_peer,omitempty"`
	HostKind         string                           `json:"host_kind,omitempty"`
	MemberName       string                           `json:"member_name,omitempty"`
	HeavyCompute     bool                             `json:"heavy_compute"`
	RequiredAgent    string                           `json:"required_agent,omitempty"`
	CapabilityTags   []string                         `json:"capability_tags,omitempty"`
	DifficultyScore  float64                          `json:"difficulty_score"`
	PlacementScore   float64                          `json:"placement_score"`
	Envelope         meshbalance.DisjointPathEnvelope `json:"envelope"`
}

// MultiSwarmTurn1Plan captures planned or executed Turn-1 fanout and constraint
// diagnostics produced via the Mesh Balancing ensemble.
type MultiSwarmTurn1Plan struct {
	SwarmID           string                        `json:"swarm_id"`
	EagerDecision     meshbalance.EagerFillDecision `json:"eager_decision"`
	Assignments       []MultiSwarmTurn1Assignment   `json:"assignments,omitempty"`
	SkippedConflict   []string                      `json:"skipped_conflict,omitempty"`
	SkippedConstraint []string                      `json:"skipped_constraint,omitempty"`
	SkippedCapacity   []string                      `json:"skipped_capacity,omitempty"`
	TotalFreeSlots    int                           `json:"total_free_slots"`
	AssignedCount     int                           `json:"assigned_count"`
	Saturated         bool                          `json:"saturated"`
	ModelInfo         MeshRuntimeStatusInfo         `json:"model_info"`
}

// PlanMultiSwarmTurn1 computes an immediate Turn-1 fanout plan across healthy
// local and Comlink nodes without mutating swarm state, refreshing the shared
// envelope index and recording the resulting plan in scheduler lastTurn1 state.
func (m *Manager) PlanMultiSwarmTurn1(ctx context.Context, swarmID string, maxTurn1Fanout int) (*MultiSwarmTurn1Plan, error) {
	return m.planMultiSwarmTurn1(ctx, swarmID, maxTurn1Fanout, true)
}

// PreviewMultiSwarmTurn1 computes the same Turn-1 fanout plan strictly read-only
// using a private live-envelope snapshot and copied pending reservations. It
// never swaps swarmEnvelopes, deletes pendingEnvs, writes lastTurn1, or lazily
// allocates scheduler state.
func (m *Manager) PreviewMultiSwarmTurn1(ctx context.Context, swarmID string, maxTurn1Fanout int) (*MultiSwarmTurn1Plan, error) {
	return m.planMultiSwarmTurn1(ctx, swarmID, maxTurn1Fanout, false)
}

func (m *Manager) planMultiSwarmTurn1(ctx context.Context, swarmID string, maxTurn1Fanout int, publish bool) (*MultiSwarmTurn1Plan, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if maxTurn1Fanout <= 0 {
		maxTurn1Fanout = defaultTurn1MaxFanout
	}

	snap, readyTasks, allTasks, err := m.snapshotReadyTasksForMesh(swarmID)
	if err != nil {
		return nil, err
	}
	var activeEnvs []cachedEnvelopeEntry
	if publish {
		activeEnvs = m.refreshAndCollectActiveEnvelopes()
	} else {
		activeEnvs = m.snapshotActiveEnvelopesReadOnly()
	}

	nodes, _ := m.CollectMeshNodes(ctx)
	remSlots := make(map[string]int, len(nodes))
	nodeByID := make(map[string]MeshNodeDescriptor, len(nodes))
	var localFree, remoteFree, healthyPeers int
	var maxRemoteCap, avgPeerHealth, bestRTT float64
	for _, nd := range nodes {
		nodeByID[nd.State.NodeID] = nd
		remSlots[nd.State.NodeID] = nd.State.FreeSlots
		if nd.State.IsLocal {
			localFree += nd.State.FreeSlots
			continue
		}
		if nd.State.Healthy && nd.State.FreeSlots > 0 {
			healthyPeers++
			remoteFree += nd.State.FreeSlots
			if nd.State.CapacityNorm > maxRemoteCap {
				maxRemoteCap = nd.State.CapacityNorm
			}
			avgPeerHealth += nd.State.HealthScore
			if bestRTT == 0 || (nd.State.RTTMS > 0 && nd.State.RTTMS < bestRTT) {
				bestRTT = nd.State.RTTMS
			}
		}
	}
	if healthyPeers > 0 {
		avgPeerHealth /= float64(healthyPeers)
	}

	metrics := computeGraphTaskMetrics(allTasks)
	localBusy := clampUnit(m.localBusyRatio())

	type candidateItem struct {
		rec         *TaskRecord
		profile     DecisionWithScore
		constraints TaskPlacementConstraints
		cand        meshbalance.FillTaskCandidate
	}

	var anyHeavy bool
	var maxDiff float64
	var maxFanout int
	var eligible []candidateItem
	var skippedConflict []string
	var plannedEnvs []meshbalance.DisjointPathEnvelope

	slices.SortStableFunc(readyTasks, func(a, b *TaskRecord) int {
		return cmp.Compare(a.Name, b.Name)
	})

	for _, t := range readyTasks {
		gm := metrics[t.Name]
		prof := evaluateTaskProfile(t, gm, PlacementPolicyAutoResource, localBusy, remoteFree)
		cons := extractTaskPlacementConstraints(t, prof)
		env := m.envelopeForTask(swarmID, snap, t)

		if len(checkEnvAgainstActive(swarmID, env, t.SpeculativeGroup, activeEnvs)) > 0 ||
			hasEnvelopeOverlapSlice(env, plannedEnvs, t.SpeculativeGroup, t.SpeculativeGroup != "") {
			skippedConflict = append(skippedConflict, t.Name)
			continue
		}
		plannedEnvs = append(plannedEnvs, env)

		if prof.HeavyCompute {
			anyHeavy = true
		}
		if prof.DifficultyScore > maxDiff {
			maxDiff = prof.DifficultyScore
		}
		if gm.fanOut > maxFanout {
			maxFanout = gm.fanOut
		}
		eligible = append(eligible, candidateItem{
			rec:         t,
			profile:     prof,
			constraints: cons,
			cand: meshbalance.FillTaskCandidate{
				TaskID:             t.Name,
				DifficultyFeatures: prof.Assessment.Features,
				DifficultyResult:   &prof.DifficultyResult,
				DownstreamFanout:   gm.fanOut,
				ReworkRisk:         prof.ReworkRisk,
				Envelope:           env,
			},
		})
	}

	eagerDec := meshbalance.EvaluateEagerFill(meshbalance.EagerFillInput{
		Features: meshbalance.Features{
			ReadyTasks:       len(eligible),
			IdleMeshSlots:    localFree + remoteFree,
			RemoteFreeSlots:  remoteFree,
			LocalBusyRatio:   localBusy,
			PeerHealthScore:  avgPeerHealth,
			PeerCapacityNorm: maxRemoteCap,
			PeerRTTMS:        bestRTT,
			DifficultyScore:  maxDiff,
			CompileHeavy:     anyHeavy,
			DownstreamFanout: maxFanout,
		},
		LocalFreeSlots:   localFree,
		RemoteFreeSlots:  remoteFree,
		HealthyPeers:     healthyPeers,
		RemoteCapacityOK: healthyPeers > 0 && remoteFree > 0,
		MaxTurn1Fanout:   maxTurn1Fanout,
	})

	slices.SortStableFunc(eligible, func(a, b candidateItem) int {
		if a.constraints.HeavyCompute != b.constraints.HeavyCompute {
			if a.constraints.HeavyCompute {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(b.profile.DifficultyScore, a.profile.DifficultyScore); c != 0 {
			return c
		}
		return cmp.Compare(a.rec.Name, b.rec.Name)
	})

	assignments := make([]MultiSwarmTurn1Assignment, 0, len(eligible))
	var skippedConstraint, skippedCapacity []string
	remainingBudget := min(maxTurn1Fanout, localFree+remoteFree)

	recordAssign := func(a meshbalance.Turn1Assignment, item candidateItem) {
		remSlots[a.NodeID]--
		remainingBudget--
		nd := nodeByID[a.NodeID]
		hostKind := item.constraints.RequiredHostKind
		if hostKind == "" && len(nd.HostKinds) > 0 {
			hostKind = nd.HostKinds[0]
		}
		assignments = append(assignments, MultiSwarmTurn1Assignment{
			SwarmID:          swarmID,
			TaskName:         item.rec.Name,
			SpeculativeGroup: item.rec.SpeculativeGroup,
			Generation:       item.rec.Generation,
			NodeID:           a.NodeID,
			IsLocal:          a.IsLocal,
			Transport:        nd.Transport,
			ComlinkPeer:      comlinkPeerForNode(a.NodeID, a.IsLocal),
			HostKind:         hostKind,
			HeavyCompute:     item.constraints.HeavyCompute || a.CompileHeavy,
			RequiredAgent:    item.rec.RequiredAgent,
			CapabilityTags:   slices.Clone(item.rec.CapabilityTags),
			DifficultyScore:  item.profile.DifficultyScore,
			PlacementScore:   a.PlacementScore,
			Envelope:         item.cand.Envelope,
		})
	}

	assignOne := func(item candidateItem, filterNodes []MeshNodeDescriptor) bool {
		if remainingBudget <= 0 || len(filterNodes) == 0 {
			return false
		}
		meshNodes := buildMeshNodesSubset(filterNodes, remSlots)
		if len(meshNodes) == 0 {
			return false
		}
		subPlan := meshbalance.PlanTurn1Saturation(meshNodes, []meshbalance.FillTaskCandidate{item.cand}, 1)
		if len(subPlan.Assignments) == 0 || remSlots[subPlan.Assignments[0].NodeID] <= 0 {
			return false
		}
		recordAssign(subPlan.Assignments[0], item)
		return true
	}

	var unconstrained []candidateItem
	for _, item := range eligible {
		if !item.constraints.LocalOnly && item.constraints.RequiredHostKind == "" {
			unconstrained = append(unconstrained, item)
			continue
		}
		matching := filterMatchingNodes(nodes, remSlots, item.constraints)
		if len(matching) == 0 {
			skippedConstraint = append(skippedConstraint, item.rec.Name)
			continue
		}
		if !assignOne(item, matching) {
			skippedCapacity = append(skippedCapacity, item.rec.Name)
		}
	}

	if len(unconstrained) > 0 && remainingBudget > 0 {
		var deferredUnmatched []candidateItem
		for _, item := range unconstrained {
			if item.constraints.PreferredHostKind != "" {
				prefNodes := filterMatchingNodes(nodes, remSlots, TaskPlacementConstraints{RequiredHostKind: item.constraints.PreferredHostKind})
				if len(prefNodes) > 0 && assignOne(item, prefNodes) {
					continue
				}
			}
			deferredUnmatched = append(deferredUnmatched, item)
		}

		if len(deferredUnmatched) > 0 && remainingBudget > 0 {
			meshNodes := buildMeshNodesSubset(nodes, remSlots)
			fillCands := make([]meshbalance.FillTaskCandidate, 0, len(deferredUnmatched))
			byName := make(map[string]candidateItem, len(deferredUnmatched))
			for _, item := range deferredUnmatched {
				fillCands = append(fillCands, item.cand)
				byName[item.rec.Name] = item
			}
			batchPlan := meshbalance.PlanTurn1Saturation(meshNodes, fillCands, remainingBudget)
			assignedSet := make(map[string]bool, len(batchPlan.Assignments))
			for _, a := range batchPlan.Assignments {
				if remSlots[a.NodeID] <= 0 || remainingBudget <= 0 {
					continue
				}
				assignedSet[a.TaskID] = true
				recordAssign(a, byName[a.TaskID])
			}
			for _, item := range deferredUnmatched {
				if !assignedSet[item.rec.Name] {
					skippedCapacity = append(skippedCapacity, item.rec.Name)
				}
			}
		}
	} else {
		for _, item := range unconstrained {
			skippedCapacity = append(skippedCapacity, item.rec.Name)
		}
	}

	plan := &MultiSwarmTurn1Plan{
		SwarmID:           swarmID,
		EagerDecision:     eagerDec,
		Assignments:       assignments,
		SkippedConflict:   skippedConflict,
		SkippedConstraint: skippedConstraint,
		SkippedCapacity:   skippedCapacity,
		TotalFreeSlots:    localFree + remoteFree,
		AssignedCount:     len(assignments),
		Saturated:         len(assignments) > 0 && (localFree+remoteFree == len(assignments) || len(skippedCapacity) == 0),
		ModelInfo:         ActiveMeshRuntimeStatus(),
	}
	if publish {
		st := meshSchedulerStateForManager(m)
		st.mu.Lock()
		st.lastTurn1[swarmID] = plan
		st.mu.Unlock()
	}
	return plan, nil
}

func collectActiveEnvelopeEntriesLocked(st *multiSwarmSchedulerState) []cachedEnvelopeEntry {
	var out []cachedEnvelopeEntry
	for _, entries := range st.swarmEnvelopes {
		for _, e := range entries {
			if e.Active {
				out = append(out, e)
			}
		}
	}
	for _, pe := range st.pendingEnvs {
		e := pe.Entry
		e.Active = true
		out = append(out, e)
	}
	return out
}

func checkEnvAgainstActive(swarmID string, incoming meshbalance.DisjointPathEnvelope, skipSpecGroup string, active []cachedEnvelopeEntry) []CrossSwarmConflictHit {
	normIn := meshbalance.NormalizeEnvelope(incoming)
	var hits []CrossSwarmConflictHit
	for _, o := range active {
		if o.SwarmID == swarmID && skipSpecGroup != "" && o.SpeculativeGroup == skipSpecGroup {
			continue
		}
		if overlap, det := meshbalance.EnvelopesConflict(normIn, o.Envelope); overlap {
			hits = append(hits, CrossSwarmConflictHit{
				OtherSwarmID: o.SwarmID,
				OtherTask:    o.TaskName,
				Detail:       det,
			})
		}
	}
	return hits
}

func buildMeshNodesSubset(nodes []MeshNodeDescriptor, remSlots map[string]int) []meshbalance.MeshNodeState {
	out := make([]meshbalance.MeshNodeState, 0, len(nodes))
	for _, nd := range nodes {
		if remSlots[nd.State.NodeID] <= 0 || !nd.State.Healthy {
			continue
		}
		ns := nd.State
		ns.FreeSlots = remSlots[nd.State.NodeID]
		out = append(out, ns)
	}
	return out
}

func filterMatchingNodes(nodes []MeshNodeDescriptor, remSlots map[string]int, cons TaskPlacementConstraints) []MeshNodeDescriptor {
	var out []MeshNodeDescriptor
	for _, nd := range nodes {
		if !nd.State.Healthy || remSlots[nd.State.NodeID] <= 0 {
			continue
		}
		if cons.LocalOnly && !nd.State.IsLocal {
			continue
		}
		if cons.RequiredHostKind != "" && !nodeSupportsHostKind(nd, cons.RequiredHostKind) {
			continue
		}
		out = append(out, nd)
	}
	return out
}

func comlinkPeerForNode(nodeID string, isLocal bool) string {
	if isLocal || nodeID == "local" {
		return ""
	}
	return nodeID
}

func memberHasActiveTask(tasks map[string]*TaskRecord, memberName string) bool {
	if memberName == "" {
		return false
	}
	for _, t := range tasks {
		if t != nil && !IsTaskTerminalStatus(t.Status) && t.Assignee == memberName {
			return true
		}
	}
	return false
}

// SpaceMakerOption configures non-conflicting cross-swarm eviction behavior.
type SpaceMakerOption func(*spaceMakerConfig)

// MultiSwarmEvictionAction records one concrete evicted slot and reason.
type MultiSwarmEvictionAction struct {
	SwarmID       string `json:"swarm_id"`
	TaskName      string `json:"task_name"`
	NodeID        string `json:"node_id"`
	TierBand      int    `json:"tier_band"`
	EvictTier     string `json:"evict_tier"`
	RetiredWorker string `json:"retired_worker,omitempty"`
}

// MultiSwarmSpaceMakerResult reports conflict checks, hedge-first eviction plan,
// and concrete task cancellations executed to admit a non-conflicting graph.
type MultiSwarmSpaceMakerResult struct {
	Plan           meshbalance.SpaceMakerPlan `json:"plan"`
	Evicted        []MultiSwarmEvictionAction `json:"evicted,omitempty"`
	ProtectedCount int                        `json:"protected_count"`
}

type spaceMakerConfig struct {
	retireEvictedWorkers bool
	excludeSwarmID       string
}

// WithRetireEvictedWorkers controls whether evicted workers are retired immediately.
func WithRetireEvictedWorkers(retire bool) SpaceMakerOption {
	return func(c *spaceMakerConfig) { c.retireEvictedWorkers = retire }
}

// WithExcludeSwarm skips slots owned by excludeSwarmID during eviction checks.
func WithExcludeSwarm(swarmID string) SpaceMakerOption {
	return func(c *spaceMakerConfig) { c.excludeSwarmID = swarmID }
}

// MakeSpaceForNonConflictingGraph enforces DisjointPathEnvelope safety across
// all active swarms before shedding any work:
//   - If incoming conflicts with any in-flight slot, sheds NOTHING and fails closed.
//   - Otherwise sheds duplicate speculative hedges first, then low-priority
//     saturation slots via meshbalance.RankEvictionCandidates + CancelTask, while
//     NEVER aborting unique primary work.
func (m *Manager) MakeSpaceForNonConflictingGraph(
	ctx context.Context,
	incomingSwarmID string,
	incoming meshbalance.DisjointPathEnvelope,
	neededSlots int,
	opts ...SpaceMakerOption,
) (*MultiSwarmSpaceMakerResult, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := spaceMakerConfig{retireEvictedWorkers: true}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	normIn := meshbalance.NormalizeEnvelope(incoming)
	if normIn.SwarmID == "" {
		normIn.SwarmID = incomingSwarmID
	}
	if neededSlots <= 0 {
		return &MultiSwarmSpaceMakerResult{Plan: meshbalance.SpaceMakerPlan{CanMakeSpace: true}}, nil
	}

	m.RefreshMeshEnvelopeIndex()
	slots, coordBySwarm, metaBySlot := m.collectInFlightSlots(incomingSwarmID, cfg.excludeSwarmID)
	plan := meshbalance.RankEvictionCandidates(normIn, neededSlots, slots)
	res := &MultiSwarmSpaceMakerResult{Plan: plan, ProtectedCount: plan.UniqueProtected}
	if plan.IncomingConflict || len(plan.EvictCandidates) == 0 {
		return res, nil
	}

	st := meshSchedulerStateForManager(m)
	for _, cand := range plan.EvictCandidates {
		// Defensive invariant: never abort unique primary slots.
		if cand.Slot.Kind == meshbalance.SlotUniquePrimary || cand.TierBand == meshbalance.SlotUniquePrimary {
			continue
		}
		precond, ok := metaBySlot[cand.Slot.SlotID]
		if !ok {
			continue
		}
		precond.checkGeneration = true
		precond.checkSpecGroup = true
		precond.requireOtherLive = cand.Slot.Kind == meshbalance.SlotDuplicateHedge

		targetSwarm := cand.Slot.SwarmID
		coordConv := coordBySwarm[targetSwarm]
		if coordConv == "" {
			var err error
			coordConv, err = m.coordinatorConvIDForSwarm(targetSwarm)
			if err != nil {
				continue
			}
		}

		st.mu.Lock()
		hook := st.beforeSpaceMakerCancel
		st.mu.Unlock()
		if hook != nil {
			hook(targetSwarm, cand.Slot.TaskID)
		}

		reason := fmt.Sprintf("space-making for non-conflicting swarm %s (tier=%s)", nonEmpty(incomingSwarmID, "incoming"), cand.EvictTier)
		retire := cfg.retireEvictedWorkers
		retired, cErr := m.cancelAndReleaseMeshTaskConditional(ctx, targetSwarm, coordConv, cand.Slot.TaskID, reason, precond, func(assignee string) bool {
			return retire || strings.HasPrefix(assignee, "hedge-") || strings.HasPrefix(assignee, "mesh-")
		})
		if cErr == nil {
			res.Evicted = append(res.Evicted, MultiSwarmEvictionAction{
				SwarmID:       targetSwarm,
				TaskName:      cand.Slot.TaskID,
				NodeID:        cand.Slot.NodeID,
				TierBand:      cand.TierBand,
				EvictTier:     cand.EvictTier,
				RetiredWorker: retired,
			})
		}
	}

	m.RefreshMeshEnvelopeIndex()
	return res, nil
}

type meshCancelPrecondition struct {
	checkGeneration       bool
	expectedGeneration    uint64
	checkSpecGroup        bool
	expectedSpecGroup     string
	expectedKind          int
	requireOtherLive      bool
	requireAcceptedWinner string
}

func isLiveInFlightTaskStatus(status string) bool {
	return status == TaskStatusActive || status == TaskStatusReported || status == TaskStatusReviewed
}

func (m *Manager) collectInFlightSlots(incomingSwarmID, excludeSwarmID string) ([]meshbalance.InFlightSlot, map[string]string, map[string]meshCancelPrecondition) {
	allSnaps := m.ListActiveSwarms()
	st := meshSchedulerStateForManager(m)
	st.mu.Lock()
	satMarks := make(map[string]bool, len(st.saturationSlots))
	for k, v := range st.saturationSlots {
		satMarks[k] = v
	}
	st.mu.Unlock()

	now := time.Now().UTC()
	var slots []meshbalance.InFlightSlot
	seenActive := make(map[string]bool)
	coordBySwarm := make(map[string]string, len(allSnaps))
	metaBySlot := make(map[string]meshCancelPrecondition)

	for _, s := range allSnaps {
		if s == nil || s.Status != SwarmStatusActive {
			continue
		}
		if s.SwarmID == excludeSwarmID || s.SwarmID == incomingSwarmID {
			continue
		}
		for _, mem := range s.Members {
			if mem != nil && mem.Role == RoleCoordinator && mem.ConversationID != "" {
				coordBySwarm[s.SwarmID] = mem.ConversationID
				break
			}
		}

		// Identify one live in-flight primary task to protect per SpeculativeGroup so
		// Space-Maker NEVER cancels the sole live attempt (unclaimed tasks do not count).
		groupLive, groupHasAccepted := countLiveInFlightBySpecGroup(s.Tasks)
		protectedPrimary := pickProtectedLivePrimaryPerSpecGroup(s.Tasks)
		metrics := computeGraphTaskMetrics(s.Tasks)

		for _, tn := range slices.Sorted(maps.Keys(s.Tasks)) {
			t := s.Tasks[tn]
			if t == nil || !isLiveInFlightTaskStatus(t.Status) {
				continue
			}
			seenActive[pendingEnvKey(s.SwarmID, tn)] = true
			nodeID := "local"
			if t.Assignee != "" {
				if mem := s.Members[t.Assignee]; mem != nil && mem.Transport == TransportComlink && mem.ComlinkPeer != "" {
					nodeID = mem.ComlinkPeer
				}
			}

			gm := metrics[tn]
			isCrit := gm.isArticulation || gm.fanOut > 0
			kind := meshbalance.SlotUniquePrimary
			slotPrio := 0.85
			if !t.SpeculativeWinner && t.SpeculativeGroup != "" &&
				(groupHasAccepted[t.SpeculativeGroup] || (groupLive[t.SpeculativeGroup] >= 2 && protectedPrimary[t.SpeculativeGroup] != t.Name)) {
				kind = meshbalance.SlotDuplicateHedge
				slotPrio = 0.25
			} else if isLowPrioSaturationTask(s.SwarmID, t, satMarks, isCrit) {
				kind = meshbalance.SlotLowPrioSaturation
				slotPrio = 0.35
			}
			if isCrit && kind == meshbalance.SlotUniquePrimary {
				slotPrio = 0.95
			}

			prog := 0.15
			if t.Status == TaskStatusReported || t.Status == TaskStatusReviewed {
				prog = 0.9
			} else if t.ClaimedAt != nil {
				elapsed := now.Sub(*t.ClaimedAt).Seconds()
				prog = clampRange(0.1+elapsed/300.0, 0.1, 0.8)
			}

			slotID := s.SwarmID + ":" + t.Name
			metaBySlot[slotID] = meshCancelPrecondition{
				expectedGeneration: t.Generation,
				expectedSpecGroup:  t.SpeculativeGroup,
				expectedKind:       kind,
			}
			slots = append(slots, meshbalance.InFlightSlot{
				SlotID:             slotID,
				SwarmID:            s.SwarmID,
				TaskID:             t.Name,
				NodeID:             nodeID,
				Kind:               kind,
				Envelope:           m.envelopeForTask(s.SwarmID, s, t),
				ProgressRatio:      prog,
				RemainingWorkRatio: clampUnit(1.0 - prog),
				IsCriticalPath:     isCrit,
				SlotPriority:       slotPrio,
			})
		}
	}
	st.mu.Lock()
	for k, pe := range st.pendingEnvs {
		sid := pe.Entry.SwarmID
		if sid == incomingSwarmID || sid == excludeSwarmID || seenActive[k] {
			continue
		}
		slots = append(slots, meshbalance.InFlightSlot{
			SlotID: sid + ":" + pe.Entry.TaskName, SwarmID: sid, TaskID: pe.Entry.TaskName,
			NodeID: "local", Kind: meshbalance.SlotUniquePrimary, Envelope: pe.Entry.Envelope,
			RemainingWorkRatio: 1.0, SlotPriority: 0.95,
		})
	}
	st.mu.Unlock()
	return slots, coordBySwarm, metaBySlot
}

func countLiveInFlightBySpecGroup(tasks map[string]*TaskRecord) (map[string]int, map[string]bool) {
	counts := make(map[string]int)
	accepted := make(map[string]bool)
	for _, t := range tasks {
		if t == nil || t.SpeculativeGroup == "" {
			continue
		}
		if t.Status == TaskStatusAccepted {
			accepted[t.SpeculativeGroup] = true
			continue
		}
		if isLiveInFlightTaskStatus(t.Status) {
			counts[t.SpeculativeGroup]++
		}
	}
	return counts, accepted
}

func countActiveTasksBySpecGroup(tasks map[string]*TaskRecord) map[string]int {
	counts := make(map[string]int)
	for _, t := range tasks {
		if t == nil || t.SpeculativeGroup == "" || IsTaskTerminalStatus(t.Status) {
			continue
		}
		counts[t.SpeculativeGroup]++
	}
	return counts
}

func countDuplicateActiveHedgeArms(groupCounts map[string]int) int {
	dups := 0
	for _, c := range groupCounts {
		if c > 1 {
			dups += c - 1
		}
	}
	return dups
}

func pickProtectedLivePrimaryPerSpecGroup(tasks map[string]*TaskRecord) map[string]string {
	best := make(map[string]*TaskRecord)
	for _, t := range tasks {
		if t == nil || t.SpeculativeGroup == "" || !isLiveInFlightTaskStatus(t.Status) {
			continue
		}
		cur := best[t.SpeculativeGroup]
		if cur == nil || betterPrimaryCandidate(t, cur) {
			best[t.SpeculativeGroup] = t
		}
	}
	out := make(map[string]string, len(best))
	for g, t := range best {
		out[g] = t.Name
	}
	return out
}

func betterPrimaryCandidate(a, b *TaskRecord) bool {
	if a.SpeculativeWinner != b.SpeculativeWinner {
		return a.SpeculativeWinner
	}
	aAtt := parseAttemptNumber(a.SpeculativeAttemptID)
	bAtt := parseAttemptNumber(b.SpeculativeAttemptID)
	if aAtt != bAtt && aAtt > 0 && bAtt > 0 {
		return aAtt < bAtt
	}
	if ra, rb := primaryCandidateStatusRank(a.Status), primaryCandidateStatusRank(b.Status); ra != rb {
		return ra > rb
	}
	return a.Name < b.Name
}

func primaryCandidateStatusRank(status string) int {
	switch status {
	case TaskStatusReviewed:
		return 2
	case TaskStatusReported:
		return 1
	default:
		return 0
	}
}

func parseAttemptNumber(id string) int {
	rest, ok := strings.CutPrefix(strings.TrimSpace(id), "attempt-")
	if !ok {
		return 0
	}
	n, err := strconv.Atoi(rest)
	if err != nil {
		return 0
	}
	return n
}

func isLowPrioSaturationTask(swarmID string, t *TaskRecord, explicitMarks map[string]bool, isCritical bool) bool {
	if t == nil || isCritical || t.HeavyCompute {
		return false
	}
	if explicitMarks[swarmID+"\x00"+t.Name] {
		return true
	}
	cons := extractTaskPlacementConstraints(t, DecisionWithScore{HeavyCompute: t.HeavyCompute})
	return cons.LowPrioSaturation
}

func (m *Manager) withLiveSwarmLocked(swarmID string, fn func(*liveSwarm) error) error {
	ls, err := m.getLive(swarmID)
	if err != nil {
		return err
	}
	if err := m.lockHydrated(ls); err != nil {
		return err
	}
	defer ls.mu.Unlock()
	return fn(ls)
}

func (m *Manager) verifyMeshCancelPreconditionLocked(ls *liveSwarm, swarmID string, rec *TaskRecord, pre meshCancelPrecondition) bool {
	if rec == nil || IsTaskTerminalStatus(rec.Status) || rec.SpeculativeWinner {
		return false
	}
	if pre.checkGeneration && rec.Generation != pre.expectedGeneration {
		return false
	}
	if pre.checkSpecGroup && rec.SpeculativeGroup != pre.expectedSpecGroup {
		return false
	}
	if pre.requireAcceptedWinner != "" {
		w := ls.aggregate.Task(pre.requireAcceptedWinner)
		return w != nil && w.Status == TaskStatusAccepted && w.SpeculativeGroup == pre.expectedSpecGroup
	}
	tasks := ls.aggregate.Tasks()
	if pre.requireOtherLive {
		if pre.expectedSpecGroup == "" || !isLiveInFlightTaskStatus(rec.Status) {
			return false
		}
		otherLive, hasAccepted := false, false
		for _, other := range tasks {
			if other == nil || other.Name == rec.Name || other.SpeculativeGroup != pre.expectedSpecGroup {
				continue
			}
			if other.Status == TaskStatusAccepted {
				hasAccepted = true
				break
			}
			if isLiveInFlightTaskStatus(other.Status) {
				otherLive = true
			}
		}
		if !hasAccepted && (!otherLive || pickProtectedLivePrimaryPerSpecGroup(tasks)[pre.expectedSpecGroup] == rec.Name) {
			return false
		}
		return true
	}
	if pre.expectedKind == meshbalance.SlotLowPrioSaturation {
		if !isLiveInFlightTaskStatus(rec.Status) {
			return false
		}
		gm := computeGraphTaskMetrics(tasks)[rec.Name]
		isCrit := gm.isArticulation || gm.fanOut > 0
		st := meshSchedulerStateForManager(m)
		st.mu.Lock()
		marked := st.saturationSlots[swarmID+"\x00"+rec.Name]
		st.mu.Unlock()
		var marks map[string]bool
		if marked {
			marks = map[string]bool{swarmID + "\x00" + rec.Name: true}
		}
		return isLowPrioSaturationTask(swarmID, rec, marks, isCrit)
	}
	return true
}

// cancelAndReleaseMeshTaskConditional atomically verifies precond and cancels taskName
// under ls.mu, then releases execution/quota/remote reservations and optionally retires
// an idle evicted worker.
func (m *Manager) cancelAndReleaseMeshTaskConditional(
	ctx context.Context,
	swarmID, callerConvID, taskName, reason string,
	precond meshCancelPrecondition,
	shouldRetire func(string) bool,
) (string, error) {
	if ctrl := m.TurnLoop(); ctrl != nil && !ctrl.closed.Load() {
		leave := ctrl.enterActuation(swarmID)
		defer leave()
	}
	ls, caller, err := m.resolveSwarmAndMember(swarmID, callerConvID)
	if err != nil {
		return "", err
	}
	if err := m.lockHydrated(ls); err != nil {
		return "", err
	}
	rec, ok := ls.aggregate.LookupTask(sanitizeName(taskName))
	if !ok || !m.verifyMeshCancelPreconditionLocked(ls, swarmID, rec, precond) {
		ls.mu.Unlock()
		return "", errMeshCancelPreconditionFailed
	}
	assignee, priorGen, prevStatus := rec.Assignee, rec.Generation, rec.Status
	req := CancelTaskRequest{SwarmID: swarmID, CallerConvID: callerConvID, TaskName: taskName, Reason: reason}
	_, wakes, affectedSwarms, cancelRemoteReq, staleCancelSeq, staleMembers, err := m.cancelTaskLocked(ls, caller, req, false)
	shouldPostDispatch := err == nil && ls.aggregate.AutoDispatch()
	eff := ls.takePostUnlockEffectsLocked()
	ls.mu.Unlock()
	m.runPostUnlockEffects(eff)
	if err != nil {
		return "", err
	}
	if m.waker != nil && len(staleMembers) > 0 {
		for _, mn := range staleMembers {
			m.waker.CancelStale(swarmID, mn, staleCancelSeq)
		}
	}
	if cancelRemoteReq != nil {
		_ = m.cancelRemoteTask(ctx, *cancelRemoteReq)
	}
	if len(affectedSwarms) > 0 {
		m.DrainWaitingPathsForSwarms(affectedSwarms)
	}
	if shouldPostDispatch {
		m.runPostSettlementAutoDispatch(ls)
	}
	m.scheduleActiveConvsSync()
	if m.waker != nil {
		for _, wk := range wakes {
			m.waker.ScheduleEvent(wk)
		}
	}
	if prevStatus == TaskStatusActive {
		m.taskResources.ReleaseExecution(swarmID, taskName, priorGen)
		m.releaseAIMDTaskSlot(swarmID, taskName, priorGen, false)
		m.releaseRemotePeerTaskSlot(swarmID, taskName)
	}
	if assignee != "" && shouldRetire != nil && shouldRetire(assignee) && m.killWorkerIfIdle(ctx, swarmID, callerConvID, assignee) {
		return assignee, nil
	}
	return "", nil
}

func (m *Manager) killWorkerIfIdle(ctx context.Context, swarmID, callerConvID, memberName string) bool {
	idle := false
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		mem := ls.aggregate.Member(memberName)
		idle = mem != nil && mem.State != MemberStateKilled && mem.Role == RoleWorker && !mem.HasLeasedTask && !memberHasActiveTask(ls.aggregate.Tasks(), memberName)
		return nil
	}); err != nil || !idle {
		return false
	}
	_, kErr := m.KillMember(ctx, swarmID, callerConvID, memberName, false)
	return kErr == nil
}

func (m *Manager) snapshotReadyTasksForMesh(swarmID string) (snap *SwarmSnapshot, ready []*TaskRecord, clonedAll map[string]*TaskRecord, err error) {
	err = m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		if !ls.active.Load() || ls.aggregate.Status() != SwarmStatusActive {
			return fmt.Errorf("swarm %q is not active", swarmID)
		}
		snap = ls.snapshotLocked()
		tasks := ls.aggregate.Tasks()
		clonedAll = make(map[string]*TaskRecord, len(tasks))
		for name, t := range tasks {
			if t == nil {
				continue
			}
			cp := cloneTaskRecordForMesh(t)
			clonedAll[name] = cp
			if t.Status == TaskStatusUnclaimed && t.PlanRegistered && ls.taskDepsAndGatesReadyLocked(t) {
				ready = append(ready, cp)
			}
		}
		return nil
	})
	return snap, ready, clonedAll, err
}

func (m *Manager) coordinatorConvIDForSwarm(swarmID string) (string, error) {
	var convID string
	if err := m.withLiveSwarmLocked(swarmID, func(ls *liveSwarm) error {
		for _, mem := range ls.aggregate.Members() {
			if mem != nil && mem.Role == RoleCoordinator && mem.ConversationID != "" {
				convID = mem.ConversationID
				return nil
			}
		}
		return fmt.Errorf("coordinator conversation unavailable for swarm %q", swarmID)
	}); err != nil {
		return "", err
	}
	return convID, nil
}

func taskDepsReadyInSnapshot(snap *SwarmSnapshot, t *TaskRecord) bool {
	if snap == nil || t == nil {
		return false
	}
	for _, dep := range t.PendingDeps {
		if dt := snap.Tasks[dep.TaskName]; dt == nil || dt.Status != TaskStatusAccepted {
			return false
		}
	}
	return true
}

func hasEnvelopeOverlapSlice(env meshbalance.DisjointPathEnvelope, others []meshbalance.DisjointPathEnvelope, group string, sameGroup bool) bool {
	if sameGroup && group != "" {
		return false
	}
	return slices.ContainsFunc(others, func(o meshbalance.DisjointPathEnvelope) bool {
		overlap, _ := meshbalance.EnvelopesConflict(env, o)
		return overlap
	})
}

func cloneTaskRecordForMesh(t *TaskRecord) *TaskRecord {
	if t == nil {
		return nil
	}
	cp := *t
	cp.CapabilityTags, cp.OwnedPaths, cp.ReadPaths = slices.Clone(t.CapabilityTags), slices.Clone(t.OwnedPaths), slices.Clone(t.ReadPaths)
	cp.PendingDeps, cp.RequiredWitnesses = slices.Clone(t.PendingDeps), slices.Clone(t.RequiredWitnesses)
	return &cp
}

func clampUnit(v float64) float64 { return clampRange(v, 0, 1) }

func clampRange(v, lo, hi float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, -1) || v < lo {
		return lo
	}
	if math.IsInf(v, 1) || v > hi {
		return hi
	}
	return v
}

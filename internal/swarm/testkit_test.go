package swarm

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

type fakeSwarmLS = testFakeLS

func newFakeSwarmLS() *testFakeLS { return newTestFakeLS() }

// testFakeLS is a race-safe lsclient.API + TokenUsageProvider test double.
type testFakeLS struct {
	mu                sync.Mutex
	nextID            int
	failStartCascade  bool
	nextStartConvID   string
	started           map[string]lsclient.StartCascadeParams
	sent              []lsclient.SendMessageParams
	statuses          map[string]string
	stepCounts        map[string]uint32
	killed            map[string]bool
	waitingSteps      map[string][]lsclient.WaitingStep
	permAllowed       []bool
	qAnswered         []lsclient.AskQuestionEntry
	cancelled         []string
	resolveModelCalls []string
	failNextSend      map[string]int
	models            []lsclient.ModelInfo
	modelsErr         error
	trajErr           error
	replyQueue        map[string][]string
	snapshots         map[string]*lsclient.TrajectorySnapshot
	usageByConv       map[string]*lsclient.TokenUsage
	trajs             map[string]lsclient.TrajectorySummary
	perConv           map[string]int
	rpcDelay          time.Duration
	sendDelay         time.Duration
	defaultStepCount  int32
	defaultIdle       bool
	tokenCalls        atomic.Int64
	trajCalls         atomic.Int64
	sendCalls         atomic.Int64
	inFlightSend      atomic.Int64
	maxInFlight       atomic.Int64
}

func newTestFakeLS() *testFakeLS {
	return &testFakeLS{
		started:          make(map[string]lsclient.StartCascadeParams),
		statuses:         make(map[string]string),
		stepCounts:       make(map[string]uint32),
		killed:           make(map[string]bool),
		waitingSteps:     make(map[string][]lsclient.WaitingStep),
		failNextSend:     make(map[string]int),
		replyQueue:       make(map[string][]string),
		snapshots:        make(map[string]*lsclient.TrajectorySnapshot),
		usageByConv:      make(map[string]*lsclient.TokenUsage),
		perConv:          make(map[string]int),
		defaultStepCount: 4,
	}
}

func (f *testFakeLS) locked(fn func()) { f.mu.Lock(); fn(); f.mu.Unlock() }

func (f *testFakeLS) sentFor(convID string) []lsclient.SendMessageParams {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []lsclient.SendMessageParams
	for _, s := range f.sent {
		if s.CascadeID == convID {
			out = append(out, s)
		}
	}
	return out
}

func (f *testFakeLS) sentAll() []lsclient.SendMessageParams {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sent)
}

func (f *testFakeLS) sentPrompts(convID string) []string {
	msgs := f.sentFor(convID)
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = m.Prompt
	}
	return out
}

func (f *testFakeLS) setStatus(convID, status string) {
	f.locked(func() { f.statuses[convID] = status })
}
func (f *testFakeLS) setKilled(convID string, killed bool) {
	f.locked(func() { f.killed[convID] = killed })
}
func (f *testFakeLS) setModels(models []lsclient.ModelInfo) {
	f.locked(func() { f.models = slices.Clone(models) })
}
func (f *testFakeLS) setModelsErr(err error) { f.locked(func() { f.modelsErr = err }) }
func (f *testFakeLS) setTrajErr(err error)   { f.locked(func() { f.trajErr = err }) }
func (f *testFakeLS) enqueueReplies(cid string, replies ...string) {
	f.locked(func() { f.replyQueue[cid] = append(f.replyQueue[cid], replies...) })
}
func (f *testFakeLS) setSnapshot(cid string, snap *lsclient.TrajectorySnapshot) {
	f.locked(func() {
		if snap == nil {
			delete(f.snapshots, cid)
			return
		}
		cp := *snap
		f.snapshots[cid] = &cp
	})
}

func (f *testFakeLS) setStepCount(convID string, steps uint32) {
	f.locked(func() {
		f.stepCounts[convID] = steps
		if _, ok := f.statuses[convID]; !ok {
			f.statuses[convID] = "CASCADE_RUN_STATUS_RUNNING"
		}
	})
}

func (f *testFakeLS) setUsage(convID string, input, output int64) {
	f.locked(func() {
		f.usageByConv[convID] = &lsclient.TokenUsage{InputTokens: input, OutputTokens: output, ModelCalls: 1}
		f.stepCounts[convID]++
	})
}

func (f *testFakeLS) setWaitingSteps(convID string, steps ...lsclient.WaitingStep) {
	f.locked(func() { f.waitingSteps[convID] = slices.Clone(steps) })
}

func (f *testFakeLS) cancelledList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cancelled)
}

func (f *testFakeLS) waitSentContains(t *testing.T, convID, substr string, timeout time.Duration) string {
	t.Helper()
	var matched string
	waitFor(t, timeout, fmt.Sprintf("wake to %s containing %q", convID, substr), func() bool {
		for _, m := range f.sentFor(convID) {
			if strings.Contains(m.Prompt, substr) {
				matched = m.Prompt
				return true
			}
		}
		return false
	})
	return matched
}

func (f *testFakeLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.modelsErr != nil {
		return nil, f.modelsErr
	}
	if f.models != nil {
		return slices.Clone(f.models), nil
	}
	return []lsclient.ModelInfo{
		{Label: "Gemini Pro Max", ModelEnum: "MODEL_GEMINI_PRO_MAX"},
		{Label: "Gemini Pro", ModelEnum: "MODEL_GEMINI_PRO"},
		{Label: "Claude Opus (High)", ModelEnum: "MODEL_CLAUDE_OPUS_HIGH"},
	}, nil
}

var fakeModelTable = []struct {
	keys        []string
	enum, label string
}{
	{[]string{"flash-lite", "flash lite", "gemini-flash-lite"}, "MODEL_GEMINI_FLASH_LITE", "Gemini Flash Lite"},
	{[]string{"flash-next", "flash next", "flash"}, "MODEL_GEMINI_FLASH_NEXT", "Gemini Flash Next"},
	{[]string{"pro-max", "pro max", "pro-next", "pro next"}, "MODEL_GEMINI_PRO_MAX", "Gemini Pro Max"},
	{[]string{"pro-high", "pro high", "gemini-pro", "pro"}, "MODEL_GEMINI_PRO", "Gemini Pro"},
	{[]string{"opus-low", "opus (low)"}, "MODEL_CLAUDE_OPUS_LOW", "Claude Opus (Low)"},
	{[]string{"opus-medium", "opus (medium)", "opus-med"}, "MODEL_CLAUDE_OPUS_MEDIUM", "Claude Opus (Medium)"},
	{[]string{"opus-max", "opus (max)"}, "MODEL_CLAUDE_OPUS_MAX", "Claude Opus (Max)"},
	{[]string{"opus", "claude"}, "MODEL_CLAUDE_OPUS_HIGH", "Claude Opus (High)"},
	{[]string{"sonnet"}, "MODEL_CLAUDE_SONNET", "Claude Sonnet"},
}

func (f *testFakeLS) ResolveModel(_ context.Context, q string) (lsclient.ResolvedModel, error) {
	f.mu.Lock()
	f.resolveModelCalls = append(f.resolveModelCalls, q)
	f.mu.Unlock()
	low := strings.ToLower(strings.TrimSpace(q))
	if enum, label, _, _, ok := CanonicalModelSpec(q); ok && strings.HasPrefix(enum, "MODEL_") {
		return lsclient.ResolvedModel{Enum: enum, Label: label}, nil
	}
	if low == "lite" {
		return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_FLASH_LITE", Label: "Gemini Flash Lite"}, nil
	}
	for _, row := range fakeModelTable {
		for _, k := range row.keys {
			if strings.Contains(low, k) {
				return lsclient.ResolvedModel{Enum: row.enum, Label: row.label}, nil
			}
		}
	}
	if enum, label, _, _, ok := CanonicalModelSpec(q); ok {
		return lsclient.ResolvedModel{Enum: enum, Label: label}, nil
	}
	return lsclient.ResolvedModel{Enum: "MODEL_GEMINI_PRO", Label: "Gemini Pro"}, nil
}

func (f *testFakeLS) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failStartCascade {
		return "", errors.New("simulated StartCascade failure")
	}
	f.nextID++
	cid := f.nextStartConvID
	f.nextStartConvID = ""
	if cid == "" {
		cid = fmt.Sprintf("conv-%s-%d", sanitizeName(p.AgentName), f.nextID)
	}
	f.started[cid] = p
	f.statuses[cid] = "CASCADE_RUN_STATUS_IDLE"
	return cid, nil
}

func (f *testFakeLS) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	if f.sendDelay > 0 {
		cur := f.inFlightSend.Add(1)
		for prev := f.maxInFlight.Load(); cur > prev && !f.maxInFlight.CompareAndSwap(prev, cur); prev = f.maxInFlight.Load() {
		}
		time.Sleep(f.sendDelay)
		f.inFlightSend.Add(-1)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failNextSend[p.CascadeID] > 0 {
		f.failNextSend[p.CascadeID]--
		return errors.New("simulated transient LS send failure")
	}
	f.sendCalls.Add(1)
	f.sent = append(f.sent, p)
	return nil
}

func (f *testFakeLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return f.defaultIdle, nil
}

func (f *testFakeLS) GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.trajCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.trajErr != nil {
		return nil, f.trajErr
	}
	if f.trajs != nil {
		return maps.Clone(f.trajs), nil
	}
	out := make(map[string]lsclient.TrajectorySummary, len(f.statuses))
	for cid, st := range f.statuses {
		out[cid] = lsclient.TrajectorySummary{
			CascadeID:    cid,
			TrajectoryID: "traj-" + cid,
			Status:       st,
			StepCount:    f.stepCounts[cid],
			Killed:       f.killed[cid],
			WaitingSteps: slices.Clone(f.waitingSteps[cid]),
		}
	}
	return out, nil
}

func (f *testFakeLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	reply := `{"answers":[{"question_index":0,"selected_option_ids":["opt1"],"write_in_response":"Proceed autonomously"}]}`
	f.mu.Lock()
	if snap := f.snapshots[cid]; snap != nil {
		cp := *snap
		if cp.CascadeID == "" {
			cp.CascadeID = cid
		}
		if cp.StepCount == 0 {
			if sc := int32(f.stepCounts[cid]); sc > 0 {
				cp.StepCount = sc
			} else {
				cp.StepCount = f.defaultStepCount
			}
		}
		f.mu.Unlock()
		return &cp, nil
	}
	if q := f.replyQueue[cid]; len(q) > 0 {
		reply = q[0]
		f.replyQueue[cid] = q[1:]
	} else if q := f.replyQueue["*"]; len(q) > 0 {
		reply = q[0]
		f.replyQueue["*"] = q[1:]
	}
	sc := int32(f.stepCounts[cid])
	if sc == 0 {
		sc = f.defaultStepCount
	}
	f.mu.Unlock()
	return &lsclient.TrajectorySnapshot{CascadeID: cid, StepCount: sc, LastReply: reply}, nil
}

func (f *testFakeLS) HandleAskQuestion(_ context.Context, cid, _ string, _ uint32, responses []lsclient.AskQuestionEntry) error {
	f.mu.Lock()
	f.qAnswered = append(f.qAnswered, responses...)
	delete(f.waitingSteps, cid)
	f.mu.Unlock()
	return nil
}

func (f *testFakeLS) HandlePermission(_ context.Context, cid, _ string, _ uint32, allow bool, _, _ string) error {
	f.mu.Lock()
	f.permAllowed = append(f.permAllowed, allow)
	delete(f.waitingSteps, cid)
	f.mu.Unlock()
	return nil
}

func (f *testFakeLS) CancelCascadeInvocation(_ context.Context, cid string, _ bool) error {
	f.mu.Lock()
	f.cancelled = append(f.cancelled, cid)
	f.killed[cid] = true
	f.mu.Unlock()
	return nil
}

func (f *testFakeLS) GetCascadeTokenUsage(_ context.Context, cid string) (*lsclient.TokenUsage, error) {
	if f.rpcDelay > 0 {
		time.Sleep(f.rpcDelay)
	}
	f.tokenCalls.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.perConv[cid]++
	if u := f.usageByConv[cid]; u != nil {
		cp := *u
		return &cp, nil
	}
	return &lsclient.TokenUsage{}, nil
}

// testFakeFed is a race-safe FederationDispatcher mock.
type testFakeFed struct {
	mu         sync.Mutex
	registered []string
	closed     []string
	closedName []string
	dispatched []string
}

func (d *testFakeFed) addLocked(dst *[]string, val string) {
	d.mu.Lock()
	*dst = append(*dst, val)
	d.mu.Unlock()
}
func (d *testFakeFed) RegisterRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) (string, error) {
	d.addLocked(&d.registered, swarmID+":"+mem.Name)
	return "call-" + mem.Name, nil
}
func (d *testFakeFed) DispatchRemoteTask(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, _ []string) error {
	d.addLocked(&d.dispatched, swarmID+":"+mem.Name+":"+task.Name)
	return nil
}
func (d *testFakeFed) DispatchRemoteReview(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, _ string, _ []byte) error {
	d.addLocked(&d.dispatched, "review:"+swarmID+":"+mem.Name+":"+task.Name)
	return nil
}
func (d *testFakeFed) CloseRemoteMember(_ context.Context, swarmID string, mem *MemberRecord) error {
	d.mu.Lock()
	d.closed = append(d.closed, swarmID+":"+mem.Name)
	d.closedName = append(d.closedName, mem.Name)
	d.mu.Unlock()
	return nil
}
func (d *testFakeFed) closedList() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.closed)
}
func (d *testFakeFed) closedNames() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.closedName)
}

// testFakeMesh records WorkspaceMeshDispatcher broadcasts.
type testFakeMesh struct {
	mu          sync.Mutex
	announces   []RemoteWorkspaceAnnounce
	deltas      []RemoteWorkspaceLeaseDelta
	messages    []WorkspaceEvent
	blackboards []WorkspaceEvent
}

func (m *testFakeMesh) add(fn func()) error { m.mu.Lock(); fn(); m.mu.Unlock(); return nil }
func (m *testFakeMesh) BroadcastWorkspaceAnnounce(_ context.Context, a RemoteWorkspaceAnnounce) error {
	return m.add(func() { m.announces = append(m.announces, a) })
}
func (m *testFakeMesh) BroadcastWorkspaceLeaseDelta(_ context.Context, d RemoteWorkspaceLeaseDelta) error {
	return m.add(func() { m.deltas = append(m.deltas, d) })
}
func (m *testFakeMesh) SendWorkspaceMessage(_ context.Context, _ string, ev WorkspaceEvent) error {
	return m.add(func() { m.messages = append(m.messages, ev) })
}
func (m *testFakeMesh) BroadcastWorkspaceBlackboard(_ context.Context, ev WorkspaceEvent) error {
	return m.add(func() { m.blackboards = append(m.blackboards, ev) })
}

// testTelemetrySink captures telemetry events safely across goroutines.
type testTelemetrySink struct {
	mu     sync.Mutex
	events []telemetry.Event
	onEmit func(telemetry.Event)
}

func newTestTelemetrySink(t *testing.T) *testTelemetrySink {
	t.Helper()
	s := &testTelemetrySink{}
	prev := telemetry.Default().Sink()
	telemetry.Default().SetSink(s)
	t.Cleanup(func() { telemetry.Default().SetSink(prev) })
	return s
}

func (s *testTelemetrySink) setOnEmit(fn func(telemetry.Event)) {
	s.mu.Lock()
	s.onEmit = fn
	s.mu.Unlock()
}
func (s *testTelemetrySink) Emit(ev telemetry.Event) {
	s.mu.Lock()
	fn := s.onEmit
	s.mu.Unlock()
	if fn != nil {
		fn(ev)
	}
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}
func (s *testTelemetrySink) snapshot() []telemetry.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

func (s *testTelemetrySink) count(component, action, outcome string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, ev := range s.events {
		if (component == "" || ev.Component == component) &&
			(action == "" || ev.Action == action) &&
			(outcome == "" || ev.Outcome == outcome) {
			n++
		}
	}
	return n
}

// testHarness manages a Manager, TempDir, LS double, optional fed/mesh/clock, and cleanup.
type testHarness struct {
	t        *testing.T
	ctx      context.Context
	dir      string
	brainDir string
	ls       *testFakeLS
	mgr      *Manager
	fed      *testFakeFed
	mesh     *testFakeMesh
	clockMu  sync.Mutex
	curNow   time.Time
}

type harnessConfig struct {
	noLS         bool
	ls           *testFakeLS
	poll, wake   time.Duration
	brainDir             bool
	stopPromptSupervisor bool
	stopWaker            bool
	fed          bool
	mesh         bool
	hasClock     bool
	clockStart   time.Time
	stepCount    int32
	idleWait     bool
}

type harnessOpt func(*harnessConfig)

func withNoLS() harnessOpt             { return func(c *harnessConfig) { c.noLS = true } }
func withLS(ls *testFakeLS) harnessOpt { return func(c *harnessConfig) { c.ls = ls } }
func withTiming(wd, wk time.Duration) harnessOpt {
	return func(c *harnessConfig) { c.poll, c.wake = wd, wk }
}
func withBrainDir() harnessOpt              { return func(c *harnessConfig) { c.brainDir = true } }
func withStoppedPromptSupervisor() harnessOpt { return func(c *harnessConfig) { c.stopPromptSupervisor = true } }
func withStoppedWaker() harnessOpt          { return func(c *harnessConfig) { c.stopWaker = true } }
func withFed() harnessOpt              { return func(c *harnessConfig) { c.fed = true } }
func withMesh() harnessOpt             { return func(c *harnessConfig) { c.mesh = true } }
func withStepCount(n int32) harnessOpt { return func(c *harnessConfig) { c.stepCount = n } }
func withIdleWait(b bool) harnessOpt   { return func(c *harnessConfig) { c.idleWait = b } }
func withClock(t0 time.Time) harnessOpt {
	return func(c *harnessConfig) { c.hasClock, c.clockStart = true, t0 }
}

func (h *testHarness) initManager(api lsclient.API, cfg harnessConfig) *Manager {
	h.t.Helper()
	mgr, err := NewManager(api, h.dir, h.dir, nil)
	noErr(h.t, err, "NewManager")
	h.t.Cleanup(mgr.Close)
	if cfg.poll > 0 || cfg.wake > 0 {
		mgr.SetTimingForTests(cfg.poll, cfg.wake)
	}
	return mgr
}

func roTask(r *CreateTaskRequest)  { r.ReadOnly = true }
func parked(r *SpawnMemberRequest) { r.StartParked = true }
func newFastHarness(t *testing.T, opts ...harnessOpt) *testHarness {
	t.Helper()
	base := []harnessOpt{withTiming(50*time.Millisecond, 10*time.Millisecond), withIdleWait(true)}
	return newTestHarness(t, append(base, opts...)...)
}

func newTestHarness(t *testing.T, opts ...harnessOpt) *testHarness {
	t.Helper()
	cfg := harnessConfig{stepCount: 4}
	for _, o := range opts {
		o(&cfg)
	}
	dir := t.TempDir()
	var ls *testFakeLS
	var api lsclient.API
	if !cfg.noLS {
		ls = cfg.ls
		if ls == nil {
			ls = newTestFakeLS()
		}
		if cfg.stepCount > 0 {
			ls.defaultStepCount = cfg.stepCount
		}
		ls.defaultIdle = cfg.idleWait
		api = ls
	}
	h := &testHarness{t: t, ctx: context.Background(), dir: dir, ls: ls}
	h.mgr = h.initManager(api, cfg)
	if cfg.brainDir {
		h.brainDir = t.TempDir()
		h.mgr.SetBrainDirForTests(h.brainDir)
	}
	if cfg.stopPromptSupervisor {
		h.mgr.promptSupervisor.Stop()
	}
	if cfg.stopWaker {
		h.mgr.waker.Stop()
	}
	if cfg.fed {
		h.fed = &testFakeFed{}
		h.mgr.SetFederationDispatcher(h.fed)
	}
	if cfg.mesh {
		h.mesh = &testFakeMesh{}
		h.mgr.SetWorkspaceMeshDispatcher(h.mesh)
	}
	if cfg.hasClock {
		h.curNow = cfg.clockStart
		h.mgr.SetLineageClockForTests(h.now)
	}
	return h
}

func (h *testHarness) now() time.Time {
	h.clockMu.Lock()
	defer h.clockMu.Unlock()
	return h.curNow
}

func (h *testHarness) advance(d time.Duration) {
	h.clockMu.Lock()
	h.curNow = h.curNow.Add(d)
	h.clockMu.Unlock()
}

func (h *testHarness) reopen(opts ...harnessOpt) *Manager {
	h.t.Helper()
	h.mgr.Close()
	cfg := harnessConfig{}
	for _, o := range opts {
		o(&cfg)
	}
	var api lsclient.API
	if h.ls != nil && !cfg.noLS {
		api = h.ls
	}
	h.mgr = h.initManager(api, cfg)
	return h.mgr
}

func (h *testHarness) sqlBackend() *SQLStoreBackend {
	h.t.Helper()
	switch b := h.mgr.backend.(type) {
	case *SQLStoreBackend:
		return b
	case *autoDetectStoreBackend:
		return b.SQLBackend()
	default:
		h.t.Fatalf("unexpected backend type %T", h.mgr.backend)
		return nil
	}
}

func applyMods[T any](v T, mods []func(*T)) T {
	for _, fn := range mods {
		fn(&v)
	}
	return v
}

func (h *testHarness) initSwarm(coordConv, title, purpose string, mod ...func(*InitSwarmRequest)) *swarmFixture {
	h.t.Helper()
	req := applyMods(InitSwarmRequest{Title: title, GoalPurpose: purpose, CoordinatorConvID: coordConv}, mod)
	snap, err := h.mgr.InitSwarm(h.ctx, req)
	noErr(h.t, err, "InitSwarm", title)
	return &swarmFixture{
		t: h.t, h: h, mgr: h.mgr, ls: h.ls, id: snap.SwarmID, coordConv: coordConv, snap: snap,
		convs: map[string]string{RoleCoordinator: coordConv},
	}
}

// swarmFixture provides fluent Swarm, Member, Task, Witness, and Accord helpers.
type swarmFixture struct {
	t         *testing.T
	h         *testHarness
	mgr       *Manager
	ls        *testFakeLS
	id        string
	coordConv string
	snap      *SwarmSnapshot
	convs     map[string]string
}

func (f *swarmFixture) bind(mgr *Manager) *swarmFixture { cp := *f; cp.mgr = mgr; return &cp }
func (f *swarmFixture) conv(nameOrID string) string {
	if cid, ok := f.convs[nameOrID]; ok {
		return cid
	}
	return nameOrID
}

func (f *swarmFixture) spawn(name, role, model string, mod ...func(*SpawnMemberRequest)) *MemberRecord {
	f.t.Helper()
	req := applyMods(SpawnMemberRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: name, Role: role, Model: model, Brief: "member " + name}, mod)
	m, err := f.mgr.SpawnMember(f.h.ctx, req)
	noErr(f.t, err, "SpawnMember", name)
	f.convs[m.Name] = m.ConversationID
	return m
}
func (f *swarmFixture) spawnDualVerifiers() (*MemberRecord, *MemberRecord) {
	f.t.Helper()
	va, vg := spawnDualVerifiers(f.t, f.mgr, f.id, f.coordConv)
	f.convs[va.Name], f.convs[vg.Name] = va.ConversationID, vg.ConversationID
	return va, vg
}
func (f *swarmFixture) spawnMixed(witnessPool []string, reqs ...SpawnMemberRequest) []*MemberRecord {
	f.t.Helper()
	mems, err := f.mgr.SpawnMembersMixed(f.h.ctx, SpawnMembersMixedRequest{SwarmID: f.id, CallerConvID: f.coordConv, WitnessPool: witnessPool, Members: reqs})
	noErr(f.t, err, "SpawnMembersMixed")
	for _, m := range mems {
		f.convs[m.Name] = m.ConversationID
	}
	return mems
}
func (f *swarmFixture) task(name, purpose string, mod ...func(*CreateTaskRequest)) *TaskRecord {
	f.t.Helper()
	rec, err := f.mgr.CreateTask(applyMods(CreateTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, Name: name, Purpose: purpose}, mod))
	noErr(f.t, err, "CreateTask", name)
	return rec
}
func (f *swarmFixture) tasks(reqs ...CreateTaskRequest) []*TaskRecord {
	f.t.Helper()
	recs, err := f.mgr.CreateTasksBatch(f.id, f.coordConv, reqs)
	noErr(f.t, err, "CreateTasksBatch")
	return recs
}
func (f *swarmFixture) claim(taskName, assignee string, mod ...func(*ClaimTaskRequest)) *TaskRecord {
	f.t.Helper()
	rec, err := f.mgr.ClaimTask(applyMods(ClaimTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: taskName, Assignee: assignee}, mod))
	noErr(f.t, err, "ClaimTask", taskName)
	return rec
}
func (f *swarmFixture) selfClaim(taskName, worker string, mod ...func(*ClaimTaskRequest)) *TaskRecord {
	f.t.Helper()
	return f.claim(taskName, "", append([]func(*ClaimTaskRequest){func(r *ClaimTaskRequest) { r.CallerConvID = f.conv(worker) }}, mod...)...)
}

// A parked worker receives its first lease before reporting work. Otherwise
// the late claim wake can mark the worker working again after MarkWait.
func (f *swarmFixture) waitForKickoff(worker string) {
	f.t.Helper()
	waitFor(f.t, 2*time.Second, "initial lease delivery to "+worker, func() bool {
		return f.state().Members[worker].KickoffDelivered
	})
}

func (f *swarmFixture) report(worker, taskName, content string, mod ...func(*ReportWorkRequest)) *TaskRecord {
	f.t.Helper()
	rec, err := f.mgr.ReportWork(applyMods(ReportWorkRequest{SwarmID: f.id, CallerConvID: f.conv(worker), TaskName: taskName, Content: content, Summary: "done " + taskName}, mod))
	noErr(f.t, err, "ReportWork", taskName)
	return rec
}
func (f *swarmFixture) review(witness, taskName string, dissent bool, assessment string) *TaskRecord {
	f.t.Helper()
	rec, err := f.mgr.WitnessReview(WitnessReviewRequest{SwarmID: f.id, CallerConvID: f.conv(witness), TaskName: taskName, Dissent: dissent, Assessment: assessment})
	noErr(f.t, err, "WitnessReview", taskName)
	return rec
}
func (f *swarmFixture) resolve(taskName, outcome, reason string, mod ...func(*ResolveTaskRequest)) *TaskRecord {
	f.t.Helper()
	rec, err := f.mgr.ResolveTask(applyMods(ResolveTaskRequest{SwarmID: f.id, CallerConvID: f.coordConv, TaskName: taskName, Outcome: outcome, Reason: reason}, mod))
	noErr(f.t, err, "ResolveTask", taskName)
	return rec
}
func (f *swarmFixture) complete(taskName, worker, witness, content string) *TaskRecord {
	f.t.Helper()
	f.report(worker, taskName, content)
	f.review(witness, taskName, false, "verified "+taskName)
	return f.resolve(taskName, "accept", "verified")
}
func (f *swarmFixture) sprout(parentWorker, parentTask, title string, mod ...func(*InitSwarmRequest)) *swarmFixture {
	f.t.Helper()
	cc := f.conv(parentWorker)
	snap, err := f.mgr.InitSwarm(f.h.ctx, applyMods(InitSwarmRequest{Title: title, GoalPurpose: "sub " + title, CoordinatorConvID: cc, ParentSwarmID: f.id, ParentTaskName: parentTask}, mod))
	noErr(f.t, err, "InitSwarm child", title)
	convs := maps.Clone(f.convs)
	convs[RoleCoordinator] = cc
	return &swarmFixture{t: f.t, h: f.h, mgr: f.mgr, ls: f.ls, id: snap.SwarmID, coordConv: cc, snap: snap, convs: convs}
}
func (f *swarmFixture) finish(status string, killMembers bool) *SwarmSnapshot {
	f.t.Helper()
	snap, err := f.mgr.FinishSwarmWithOptions(f.h.ctx, f.id, f.coordConv, status, killMembers)
	noErr(f.t, err, "FinishSwarm", f.id)
	return snap
}
func (f *swarmFixture) openAccord(gateID, purpose string, voters []string, options []AccordOptionSpec, mod ...func(*OpenAccordRequest)) *AccordRecord {
	f.t.Helper()
	rec, err := f.mgr.OpenAccord(applyMods(OpenAccordRequest{SwarmID: f.id, CallerConvID: f.coordConv, GateID: gateID, Purpose: purpose, Voters: voters, Options: options}, mod))
	noErr(f.t, err, "OpenAccord", gateID)
	return rec
}
func (f *swarmFixture) vote(voter, gateID, optionID string, pos nex.BallotPosition, rationale string, mod ...func(*CastBallotRequest)) *AccordRecord {
	f.t.Helper()
	rec, err := f.mgr.CastAccordBallot(applyMods(CastBallotRequest{SwarmID: f.id, CallerConvID: f.conv(voter), GateID: gateID, OptionID: optionID, Position: pos, Rationale: rationale}, mod))
	noErr(f.t, err, "CastAccordBallot", gateID)
	return rec
}
func (f *swarmFixture) state() *SwarmSnapshot {
	f.t.Helper()
	s, ok := f.mgr.GetSwarm(f.id)
	wantTrue(f.t, ok, "GetSwarm(%s) not found", f.id)
	return s
}
func (f *swarmFixture) live() *liveSwarm {
	f.t.Helper()
	ls, err := f.mgr.getLive(f.id)
	noErr(f.t, err, "getLive", f.id)
	return ls
}
func (f *swarmFixture) resolveAccord(gateID, reason string) *AccordRecord {
	f.t.Helper()
	rec, err := f.mgr.ResolveAccord(ResolveAccordRequest{SwarmID: f.id, CallerConvID: f.coordConv, GateID: gateID, Reason: reason})
	noErr(f.t, err, "ResolveAccord", gateID)
	return rec
}

func (f *swarmFixture) post(caller, text string, mod ...func(*PostBoardRequest)) BoardEntry {
	f.t.Helper()
	e, err := f.mgr.PostBoard(applyMods(PostBoardRequest{SwarmID: f.id, CallerConvID: f.conv(caller), Text: text}, mod))
	noErr(f.t, err, "PostBoard")
	if e == nil {
		return BoardEntry{}
	}
	return *e
}

func (f *swarmFixture) verifyProofs(includeArchive bool) *SwarmProofReport {
	f.t.Helper()
	rep, err := f.mgr.VerifySwarmProofs(f.id, includeArchive)
	noErr(f.t, err, "VerifySwarmProofs", f.id)
	return rep
}

func (f *swarmFixture) verifyTree(includeArchive bool) *SwarmProofReport {
	f.t.Helper()
	rep, err := f.mgr.VerifySwarmTree(f.id, includeArchive)
	noErr(f.t, err, "VerifySwarmTree", f.id)
	return rep
}

func initTestGitRepo(t *testing.T, files ...string) string {
	t.Helper()
	dir := t.TempDir()
	gitRun(t, dir, "init", "-b", "main")
	if len(files) == 0 {
		files = []string{"file_a.go", "file_b.go", "file_c.go"}
	}
	for _, rel := range files {
		writeTestFile(t, filepath.Join(dir, rel), "package demo\n// "+rel+"\n")
	}
	gitRun(t, dir, "add", ".")
	gitRun(t, dir, "commit", "-m", "init")
	return dir
}

func gitRun(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
	}
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// drop discards a helper return value so `noErr(t, drop(fn()), ctx)` unpacks `(T, error)` in one line.
func drop[T any](_ T, err error) error { return err }

func noErr(t *testing.T, err error, ctx ...string) {
	t.Helper()
	if err != nil {
		if len(ctx) > 0 {
			t.Fatalf("%s: %v", strings.Join(ctx, " "), err)
		}
		t.Fatalf("unexpected error: %v", err)
	}
}

func wantErr(t *testing.T, err error, substr ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error (want=%v), got nil", substr)
	}
	for _, sub := range substr {
		if !strings.Contains(err.Error(), sub) {
			t.Fatalf("expected error containing %q, got: %v", sub, err)
		}
	}
}

func wantEq[T comparable](t *testing.T, got, want T, ctx ...string) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %v, want %v", strings.Join(ctx, " "), got, want)
	}
}

func wantTrue(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func wantContains(t *testing.T, s, sub string, ctx ...string) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("%s: expected %q in %q", strings.Join(ctx, " "), sub, s)
	}
}

func writeTestFile(t *testing.T, path, body string) {
	t.Helper()
	noErr(t, os.MkdirAll(filepath.Dir(path), 0o755), "mkdir", path)
	noErr(t, os.WriteFile(path, []byte(body), 0o600), "write", path)
}

func walkDirFiles(root string, ignoreMissing bool, fn func(fs.DirEntry)) error {
	return filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			if ignoreMissing && os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			fn(d)
		}
		return nil
	})
}

func dirSizeBytes(root string) int64 {
	var total int64
	_ = walkDirFiles(root, false, func(d fs.DirEntry) {
		if info, err := d.Info(); err == nil {
			total += info.Size()
		}
	})
	return total
}

func countFilesInDir(t *testing.T, dir string) int {
	t.Helper()
	count := 0
	noErr(t, walkDirFiles(dir, true, func(fs.DirEntry) { count++ }), "walk", dir)
	return count
}

func boolPtr(b bool) *bool { return &b }

func (m *Manager) GetSwarmOrNil(swarmID string) *SwarmSnapshot {
	st, _ := m.GetSwarm(swarmID)
	return st
}

func newLineageTestManager(t *testing.T) (*Manager, *testFakeLS, string) {
	t.Helper()
	h := newTestHarness(t, withIdleWait(true), withTiming(50*time.Millisecond, 10*time.Millisecond))
	return h.mgr, h.ls, h.dir
}

func spawnDualVerifiers(t *testing.T, mgr *Manager, swarmID, coordConv string) (*MemberRecord, *MemberRecord) {
	t.Helper()
	ctx := context.Background()
	va, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: swarmID, CallerConvID: coordConv, Name: "ver-opus", Role: RoleVerifier,
		Model: "opus-high", StartParked: true, Brief: "Anthropic verifier",
	})
	noErr(t, err, "spawn ver-opus")
	vg, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: swarmID, CallerConvID: coordConv, Name: "ver-google", Role: RoleVerifier,
		Model: "pro", StartParked: true, Brief: "Google verifier",
	})
	noErr(t, err, "spawn ver-google")
	return va, vg
}

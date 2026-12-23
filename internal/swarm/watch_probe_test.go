package swarm

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
	"github.com/WillBeebe/nexum/v3/nex"
)

type recordedRemoteReviewDispatch struct {
	SwarmID  string
	Member   *MemberRecord
	Task     *TaskRecord
	Digest   string
	RawBytes []byte
}

type watchProbeFedMock struct {
	mu sync.Mutex

	configured      bool
	peers           []FederationPeerInfo
	peerErr         error
	turnStatusByKey map[string]RemoteReviewTurnStatus
	turnErr         error
	reviewErr       error
	reviews         []recordedRemoteReviewDispatch
	tasks           []string

	blockReviewOnce atomic.Bool
	enteredReviewCh chan struct{}
	releaseReviewCh chan struct{}
}

// watchProbeInspectorFedMock adds optional RemoteReviewTurnInspector capability
// on top of watchProbeFedMock; tests without a turn inspector use *watchProbeFedMock
// directly so disp.(RemoteReviewTurnInspector) is false.
type watchProbeInspectorFedMock struct {
	*watchProbeFedMock
}

var (
	_ FederationDispatcher      = (*watchProbeFedMock)(nil)
	_ FederationBridgeStatus    = (*watchProbeFedMock)(nil)
	_ FederationPeerDirectory   = (*watchProbeFedMock)(nil)
	_ FederationDispatcher      = (*watchProbeInspectorFedMock)(nil)
	_ FederationBridgeStatus    = (*watchProbeInspectorFedMock)(nil)
	_ FederationPeerDirectory   = (*watchProbeInspectorFedMock)(nil)
	_ RemoteReviewTurnInspector = (*watchProbeInspectorFedMock)(nil)
	_ FederationDispatcher      = (*watchProbeBareFedMock)(nil)
)

func newWatchProbeFedMock(peers ...FederationPeerInfo) *watchProbeFedMock {
	return &watchProbeFedMock{
		configured:      true,
		peers:           slices.Clone(peers),
		turnStatusByKey: make(map[string]RemoteReviewTurnStatus),
	}
}

func (f *watchProbeFedMock) withInspector() *watchProbeInspectorFedMock {
	return &watchProbeInspectorFedMock{watchProbeFedMock: f}
}

func (f *watchProbeFedMock) RegisterRemoteMember(_ context.Context, _ string, mem *MemberRecord) (string, error) {
	if mem == nil {
		return "call-remote", nil
	}
	return "call-" + mem.ComlinkPeer + "-" + mem.Name, nil
}

func (f *watchProbeFedMock) CloseRemoteMember(_ context.Context, _ string, _ *MemberRecord) error {
	return nil
}

func (f *watchProbeFedMock) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, task *TaskRecord, _ []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if task != nil {
		f.tasks = append(f.tasks, task.Name)
	}
	return nil
}

func (f *watchProbeFedMock) DispatchRemoteReview(
	ctx context.Context,
	swarmID string,
	mem *MemberRecord,
	task *TaskRecord,
	artifactDigest string,
	artifactBytes []byte,
) error {
	if f.blockReviewOnce.CompareAndSwap(true, false) {
		if f.enteredReviewCh != nil {
			close(f.enteredReviewCh)
		}
		if f.releaseReviewCh != nil {
			select {
			case <-f.releaseReviewCh:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reviewErr != nil {
		return f.reviewErr
	}
	f.reviews = append(f.reviews, recordedRemoteReviewDispatch{
		SwarmID:  swarmID,
		Member:   cloneMember(mem),
		Task:     cloneTask(task),
		Digest:   artifactDigest,
		RawBytes: slices.Clone(artifactBytes),
	})
	return nil
}

func (f *watchProbeFedMock) FederationStatus() FederationStatusSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return FederationStatusSnapshot{
		Configured: f.configured,
		SelfNumber: "self-coord-00",
		HostLabel:  "coord-host",
	}
}

func (f *watchProbeFedMock) ListFederationPeersForSwarm(_ context.Context, _ FederationPeerQuery) ([]FederationPeerInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.peerErr != nil {
		return nil, f.peerErr
	}
	return slices.Clone(f.peers), nil
}

func (f *watchProbeInspectorFedMock) InspectRemoteReviewTurn(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord) (RemoteReviewTurnStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.turnErr != nil {
		return RemoteReviewTurnStatus{}, f.turnErr
	}
	key := swarmID + ":" + task.Name + ":" + mem.Name
	if st, ok := f.turnStatusByKey[key]; ok {
		return st, nil
	}
	return RemoteReviewTurnStatus{Known: false, State: "unknown"}, nil
}

func (f *watchProbeFedMock) setPeers(peers ...FederationPeerInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.peers = slices.Clone(peers)
}

func (f *watchProbeFedMock) setPeerErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.peerErr = err
}

func (f *watchProbeFedMock) setConfigured(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.configured = v
}

func (f *watchProbeFedMock) setReviewErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reviewErr = err
}

func (f *watchProbeFedMock) clearReviews() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reviews = nil
}

func (f *watchProbeFedMock) reviewCalls() []recordedRemoteReviewDispatch {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedRemoteReviewDispatch, len(f.reviews))
	copy(out, f.reviews)
	return out
}

func (f *watchProbeFedMock) setTurnStatus(swarmID, taskName, memberName string, st RemoteReviewTurnStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.turnStatusByKey[swarmID+":"+taskName+":"+memberName] = st
}

// watchProbeBareFedMock intentionally omits FederationPeerDirectory and
// RemoteReviewTurnInspector so the probe cannot verify remote reachability or turn state.
type watchProbeBareFedMock struct {
	mu      sync.Mutex
	reviews []recordedRemoteReviewDispatch
}

func (*watchProbeBareFedMock) RegisterRemoteMember(_ context.Context, _ string, mem *MemberRecord) (string, error) {
	if mem == nil {
		return "call-bare", nil
	}
	return "call-bare-" + mem.Name, nil
}

func (*watchProbeBareFedMock) CloseRemoteMember(_ context.Context, _ string, _ *MemberRecord) error {
	return nil
}

func (*watchProbeBareFedMock) DispatchRemoteTask(_ context.Context, _ string, _ *MemberRecord, _ *TaskRecord, _ []string) error {
	return nil
}

func (b *watchProbeBareFedMock) DispatchRemoteReview(_ context.Context, swarmID string, mem *MemberRecord, task *TaskRecord, digest string, raw []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reviews = append(b.reviews, recordedRemoteReviewDispatch{
		SwarmID:  swarmID,
		Member:   cloneMember(mem),
		Task:     cloneTask(task),
		Digest:   digest,
		RawBytes: slices.Clone(raw),
	})
	return nil
}

func (b *watchProbeBareFedMock) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.reviews)
}

func onlinePeer(peerNum string) FederationPeerInfo {
	short := peerNum
	if len(short) > 16 {
		short = short[:16]
	}
	return FederationPeerInfo{
		PeerNumber:    peerNum,
		PeerShortID:   short,
		State:         "open",
		Online:        true,
		HelloVerified: true,
		FreeSlots:     4,
	}
}

func offlinePeer(peerNum string) FederationPeerInfo {
	p := onlinePeer(peerNum)
	p.Online = false
	p.HelloVerified = false
	return p
}

func attachComlinkVerifierForTest(f *swarmFixture, name, model, peer, convID string, mod ...func(*SpawnMemberRequest)) *MemberRecord {
	f.t.Helper()
	m := f.spawn(name, RoleVerifier, model, append([]func(*SpawnMemberRequest){parked}, mod...)...)
	ls := f.live()
	ls.mu.Lock()
	mutateMemberForTest(ls, m.Name, func(cur *MemberRecord) {
		cur.Transport = TransportComlink
		cur.ComlinkPeer = peer
		cur.ConversationID = convID
	})
	ls.dirtySet.MarkMember(m.Name)
	_ = ls.flushDirtyLocked()
	ls.mu.Unlock()
	f.convs[m.Name] = convID
	return f.state().Members[m.Name]
}

type pinnedRemoteFixture struct {
	h          *testHarness
	f          *swarmFixture
	fed        *watchProbeFedMock
	w1         *MemberRecord
	verR02     *MemberRecord
	verN06     *MemberRecord
	verSib     *MemberRecord
	t0         time.Time
	slotR02ID  string
	slotN06ID  string
	r02Content string
	n06Content string
}

func setupPinnedRemoteReviewSwarm(t *testing.T, guided bool) *pinnedRemoteFixture {
	t.Helper()
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))

	peerR02 := onlinePeer("peer-ver-r02-0001")
	peerN06 := onlinePeer("peer-ver-n06-0002")
	peerSib := onlinePeer("peer-ver-sib-0003")
	fed := newWatchProbeFedMock(offlinePeer("peer-ver-r02-0001"), offlinePeer("peer-ver-n06-0002"), peerSib)
	fed.setReviewErr(errors.New("comlinkbridge: git bundle exceeds NECTERE_COMLINK_MAX_TRANSFER_MB"))
	h.mgr.SetFederationDispatcher(fed)

	f := h.initSwarm("coord-wp", "PinnedRemoteReview", "Test pinned Comlink review probe recovery", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.GuidedReview = guided
	})

	w1 := f.spawn("w1", RoleWorker, "pro")
	verR02 := attachComlinkVerifierForTest(f, "ver-r02", "opus-high", peerR02.PeerNumber, "comlink:peer-ver-r02-0001:ver-r02")
	verN06 := attachComlinkVerifierForTest(f, "ver-n06", "opus-high", peerN06.PeerNumber, "comlink:peer-ver-n06-0002:ver-n06")
	verSib := attachComlinkVerifierForTest(f, "ver-sib", "opus-high", peerSib.PeerNumber, "comlink:peer-ver-sib-0003:ver-sib")

	f.task("r02_ctrl_viewpoint", "Verify R02 control viewpoint CodeSync", func(r *CreateTaskRequest) {
		r.Witnesses = []string{verR02.Name}
	})
	f.task("n06_fari_ctrl", "Verify N06 Fari control CodeSync", func(r *CreateTaskRequest) {
		r.Witnesses = []string{verN06.Name}
	})

	r02Content := "deliverable CodeSync payload for r02_ctrl_viewpoint"
	n06Content := "deliverable CodeSync payload for n06_fari_ctrl"

	f.claim("r02_ctrl_viewpoint", w1.Name)
	f.report(w1.Name, "r02_ctrl_viewpoint", r02Content)
	f.claim("n06_fari_ctrl", w1.Name)
	f.report(w1.Name, "n06_fari_ctrl", n06Content)

	waitFor(t, 2*time.Second, "initial dropped remote review hazards recorded", func() bool {
		return len(boardEntriesWithAction(t, f, boardActionRemoteDispatchFailed)) >= 2
	})

	fed.clearReviews()
	fed.setReviewErr(nil)
	fed.setPeers(peerR02, peerN06, peerSib)

	st := f.state()
	slotR02ID := "slot-1"
	if rs := st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState; rs != nil && len(rs.Slots) > 0 {
		slotR02ID = rs.Slots[0].SlotID
	}
	slotN06ID := "slot-1"
	if rs := st.Tasks["n06_fari_ctrl"].ReviewSlotState; rs != nil && len(rs.Slots) > 0 {
		slotN06ID = rs.Slots[0].SlotID
	}
	return &pinnedRemoteFixture{
		h:          h,
		f:          f,
		fed:        fed,
		w1:         w1,
		verR02:     verR02,
		verN06:     verN06,
		verSib:     verSib,
		t0:         t0,
		slotR02ID:  slotR02ID,
		slotN06ID:  slotN06ID,
		r02Content: r02Content,
		n06Content: n06Content,
	}
}

func cloneSlotStateForTest(st *ReviewSlotTaskState) *ReviewSlotTaskState {
	if st == nil {
		return nil
	}
	cp := *st
	cp.Slots = slices.Clone(st.Slots)
	cp.CountedVerdicts = slices.Clone(st.CountedVerdicts)
	cp.LateAuditVerdicts = slices.Clone(st.LateAuditVerdicts)
	cp.SubjectCanonicalJSON = slices.Clone(st.SubjectCanonicalJSON)
	if st.MemberByPrincipalID != nil {
		cp.MemberByPrincipalID = make(map[string]string, len(st.MemberByPrincipalID))
		for k, v := range st.MemberByPrincipalID {
			cp.MemberByPrincipalID[k] = v
		}
	}
	return &cp
}

func TestWatchProbe_DroppedRemoteReviewCodeSync_R02AndN06(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)

	// Confirm GuidedPin was established on both dropped review tasks before restart.
	stBefore := fx.f.state()
	r02SlotBefore := cloneSlotStateForTest(stBefore.Tasks["r02_ctrl_viewpoint"].ReviewSlotState)
	n06SlotBefore := cloneSlotStateForTest(stBefore.Tasks["n06_fari_ctrl"].ReviewSlotState)
	wantTrue(t, r02SlotBefore != nil && len(r02SlotBefore.Slots) == 1, "r02 must have 1 review slot")
	wantTrue(t, r02SlotBefore.Slots[0].GuidedPin && r02SlotBefore.Slots[0].PinnedPrincipalID == fx.verR02.PublicID, "r02 must preserve GuidedPin")
	wantTrue(t, n06SlotBefore != nil && len(n06SlotBefore.Slots) == 1, "n06 must have 1 review slot")
	wantTrue(t, n06SlotBefore.Slots[0].GuidedPin && n06SlotBefore.Slots[0].PinnedPrincipalID == fx.verN06.PublicID, "n06 must preserve GuidedPin")

	// Restart Manager and reconnect FederationDispatcher to simulate daemon restart/reconnect.
	mgr2 := fx.h.reopen(withStoppedPromptSupervisor(), withStoppedWaker())
	mgr2.SetLineageClockForTests(fx.h.now)
	mgr2.SetFederationDispatcher(fx.fed)
	f2 := fx.f.bind(mgr2)

	r02SentBefore := len(fx.h.ls.sentFor(fx.verR02.ConversationID))
	n06SentBefore := len(fx.h.ls.sentFor(fx.verN06.ConversationID))
	sibSentBefore := len(fx.h.ls.sentFor(fx.verSib.ConversationID))
	w1SentBefore := len(fx.h.ls.sentFor(fx.w1.ConversationID))
	coordSentBefore := len(fx.h.ls.sentFor(fx.f.coordConv))

	// Probe r02_ctrl_viewpoint after restart/reconnect without turn inspector or fresh progress:
	// must fail closed as unknown_remote_status rather than assuming idle from peer online status.
	resR02Unknown, err := mgr2.ProbeSilentReviewSlot(
		fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name,
		stBefore.Tasks["r02_ctrl_viewpoint"].Generation,
		r02SlotBefore.Slots[0].CurrentEpoch,
		"probe-r02-reconnect-no-oracle",
	)
	noErr(t, err, "ProbeSilentReviewSlot(r02_ctrl_viewpoint without turn oracle)")
	wantEq(t, resR02Unknown.Action, "unknown_remote_status", "r02 probe without turn oracle must fail closed")
	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatches while turn state is unknown")

	// Wire RemoteReviewTurnInspector confirming r02 dropped/idle -> re-dispatches via Comlink.
	inspFed := fx.fed.withInspector()
	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{
		Known:         true,
		Idle:          true,
		State:         "idle",
		ConfirmedDrop: true,
	})
	mgr2.SetFederationDispatcher(inspFed)
	resR02, err := mgr2.ProbeSilentReviewSlot(
		fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name,
		stBefore.Tasks["r02_ctrl_viewpoint"].Generation,
		r02SlotBefore.Slots[0].CurrentEpoch,
		"probe-r02-reconnect-1",
	)
	noErr(t, err, "ProbeSilentReviewSlot(r02_ctrl_viewpoint)")
	wantEq(t, resR02.Action, "redispatched_remote", "r02 probe should re-dispatch via Comlink")
	wantEq(t, resR02.Reviewer, fx.verR02.Name, "r02 reviewer name")

	// Probe n06_fari_ctrl after restart/reconnect without turn inspector using fresh IDLE progress.
	mgr2.SetFederationDispatcher(fx.fed)
	mgr2.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verN06.Name,
		TaskName:   "n06_fari_ctrl",
		ConvID:     fx.verN06.ConversationID,
		Peer:       fx.verN06.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Generation: stBefore.Tasks["n06_fari_ctrl"].Generation,
		ObservedAt: fx.h.now(),
	})
	resN06, err := mgr2.ProbeSilentReviewSlot(
		fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name,
		stBefore.Tasks["n06_fari_ctrl"].Generation,
		n06SlotBefore.Slots[0].CurrentEpoch,
		"probe-n06-reconnect-1",
	)
	noErr(t, err, "ProbeSilentReviewSlot(n06_fari_ctrl)")
	wantEq(t, resN06.Action, "redispatched_remote", "n06 probe should re-dispatch via Comlink")
	wantEq(t, resN06.Reviewer, fx.verN06.Name, "n06 reviewer name")

	waitFor(t, 2*time.Second, "both canonical remote reviews dispatched", func() bool {
		return len(fx.fed.reviewCalls()) == 2
	})

	calls := fx.fed.reviewCalls()
	byTask := map[string]recordedRemoteReviewDispatch{}
	for _, c := range calls {
		byTask[c.Task.Name] = c
	}

	gotR02, ok := byTask["r02_ctrl_viewpoint"]
	wantTrue(t, ok, "expected DispatchRemoteReview for r02_ctrl_viewpoint")
	wantEq(t, gotR02.SwarmID, fx.f.id, "r02 swarmID")
	wantEq(t, gotR02.Member.Name, fx.verR02.Name, "r02 pinned member name")
	wantEq(t, gotR02.Member.PublicID, fx.verR02.PublicID, "r02 pinned PublicID")
	wantEq(t, gotR02.Member.ComlinkPeer, fx.verR02.ComlinkPeer, "r02 pinned ComlinkPeer")
	wantEq(t, gotR02.Member.ConversationID, fx.verR02.ConversationID, "r02 pinned ConversationID")
	wantEq(t, gotR02.Member.Transport, TransportComlink, "r02 transport")
	wantEq(t, gotR02.Task.Generation, stBefore.Tasks["r02_ctrl_viewpoint"].Generation, "r02 gen")
	wantEq(t, gotR02.Task.ReportHash, stBefore.Tasks["r02_ctrl_viewpoint"].ReportHash, "r02 ReportHash")
	wantTrue(t, gotR02.Digest != "", "r02 non-empty artifact digest")
	wantEq(t, string(gotR02.RawBytes), fx.r02Content, "r02 CodeSync deliverable bytes")

	gotN06, ok := byTask["n06_fari_ctrl"]
	wantTrue(t, ok, "expected DispatchRemoteReview for n06_fari_ctrl")
	wantEq(t, gotN06.SwarmID, fx.f.id, "n06 swarmID")
	wantEq(t, gotN06.Member.Name, fx.verN06.Name, "n06 pinned member name")
	wantEq(t, gotN06.Member.PublicID, fx.verN06.PublicID, "n06 pinned PublicID")
	wantEq(t, gotN06.Member.ComlinkPeer, fx.verN06.ComlinkPeer, "n06 pinned ComlinkPeer")
	wantEq(t, gotN06.Member.ConversationID, fx.verN06.ConversationID, "n06 pinned ConversationID")
	wantEq(t, gotN06.Member.Transport, TransportComlink, "n06 transport")
	wantEq(t, gotN06.Task.Generation, stBefore.Tasks["n06_fari_ctrl"].Generation, "n06 gen")
	wantEq(t, gotN06.Task.ReportHash, stBefore.Tasks["n06_fari_ctrl"].ReportHash, "n06 ReportHash")
	wantTrue(t, gotN06.Digest != "", "n06 non-empty artifact digest")
	wantEq(t, string(gotN06.RawBytes), fx.n06Content, "n06 CodeSync deliverable bytes")

	// Zero local LS wakes, zero sibling wakes, zero coordinator wakes, zero slot mutations.
	wantEq(t, len(fx.h.ls.sentFor(fx.verR02.ConversationID)), r02SentBefore, "zero LS wake to r02")
	wantEq(t, len(fx.h.ls.sentFor(fx.verN06.ConversationID)), n06SentBefore, "zero LS wake to n06")
	wantEq(t, len(fx.h.ls.sentFor(fx.verSib.ConversationID)), sibSentBefore, "zero sibling LS wake")
	wantEq(t, len(fx.h.ls.sentFor(fx.w1.ConversationID)), w1SentBefore, "zero worker LS wake")
	wantEq(t, len(fx.h.ls.sentFor(fx.f.coordConv)), coordSentBefore, "zero coordinator LS wake")

	stAfter := f2.state()
	wantEq(t, stAfter.Tasks["r02_ctrl_viewpoint"].Generation, stBefore.Tasks["r02_ctrl_viewpoint"].Generation, "no gen rewrite on r02")
	wantEq(t, stAfter.Tasks["n06_fari_ctrl"].Generation, stBefore.Tasks["n06_fari_ctrl"].Generation, "no gen rewrite on n06")
	wantTrue(t, reflect.DeepEqual(stAfter.Tasks["r02_ctrl_viewpoint"].ReviewSlotState, r02SlotBefore), "r02 ReviewSlotState must not mutate on probe")
	wantTrue(t, reflect.DeepEqual(stAfter.Tasks["n06_fari_ctrl"].ReviewSlotState, n06SlotBefore), "n06 ReviewSlotState must not mutate on probe")
}

func TestWatchProbe_InFlightAndConcurrencyNoDuplicateTurn(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	epoch := st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState.Slots[0].CurrentEpoch

	// 1. Active turn reported via RecordRemoteTaskProgress suppresses duplicate dispatch.
	fx.h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verR02.Name,
		TaskName:   "r02_ctrl_viewpoint",
		ConvID:     fx.verR02.ConversationID,
		Peer:       fx.verR02.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_RUNNING",
		Generation: gen,
		ObservedAt: fx.h.now(),
	})
	res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-active-1")
	noErr(t, err, "ProbeSilentReviewSlot(running)")
	wantEq(t, res.Action, "running_ok", "active remote progress must suppress re-dispatch")
	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatch while active")

	// 2. Active turn via RemoteReviewTurnInspector also suppresses duplicate dispatch.
	fx.h.advance(time.Minute) // expire dynamicModel snapshot
	inspFed := fx.fed.withInspector()
	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{
		Known:  true,
		Active: true,
		State:  "running",
	})
	fx.h.mgr.SetFederationDispatcher(inspFed)
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-insp-active")
	noErr(t, err, "ProbeSilentReviewSlot(inspector running)")
	wantEq(t, res.Action, "running_ok", "active inspector status must suppress re-dispatch")
	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatch while inspector reports running")

	// Clear inspector back to no-inspector mock and record fresh IDLE progress for r02 and n06.
	fx.h.mgr.SetFederationDispatcher(fx.fed)
	fx.h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verR02.Name,
		TaskName:   "r02_ctrl_viewpoint",
		ConvID:     fx.verR02.ConversationID,
		Peer:       fx.verR02.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Generation: gen,
		ObservedAt: fx.h.now(),
	})
	n06Gen := st.Tasks["n06_fari_ctrl"].Generation
	n06Epoch := st.Tasks["n06_fari_ctrl"].ReviewSlotState.Slots[0].CurrentEpoch
	fx.h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verN06.Name,
		TaskName:   "n06_fari_ctrl",
		ConvID:     fx.verN06.ConversationID,
		Peer:       fx.verN06.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Generation: n06Gen,
		ObservedAt: fx.h.now(),
	})

	// 3. Concurrency storm: block first DispatchRemoteReview and fire 12 concurrent probes.
	fx.fed.enteredReviewCh = make(chan struct{})
	fx.fed.releaseReviewCh = make(chan struct{})
	fx.fed.blockReviewOnce.Store(true)

	const callers = 12
	startGate := make(chan struct{})
	results := make([]ProbeSilentReviewResult, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	for i := 0; i < callers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-startGate
			results[i], errs[i] = fx.h.mgr.ProbeSilentReviewSlot(
				fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name,
				gen, epoch, fmt.Sprintf("probe-conc-%d", i),
			)
		}()
	}
	close(startGate)
	<-fx.fed.enteredReviewCh

	// All 12 callers complete while DispatchRemoteReview is in flight; exactly 1 dispatched, 11 deduplicated as running_ok.
	wg.Wait()
	redispatched := 0
	runningOK := 0
	for i := 0; i < callers; i++ {
		noErr(t, errs[i], fmt.Sprintf("concurrent probe %d", i))
		switch results[i].Action {
		case "redispatched_remote":
			redispatched++
		case "running_ok":
			runningOK++
		default:
			t.Fatalf("unexpected concurrent probe action[%d]: %q", i, results[i].Action)
		}
	}
	wantEq(t, redispatched, 1, "exactly 1 concurrent caller may initiate remote review dispatch")
	wantEq(t, runningOK, callers-1, "remaining concurrent callers must see running_ok")

	close(fx.fed.releaseReviewCh)
	waitFor(t, 2*time.Second, "blocked DispatchRemoteReview completes", func() bool {
		return len(fx.fed.reviewCalls()) == 1
	})

	// Immediate follow-up probe right after completion within cooldown window also stays deduplicated.
	resAfter, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-post-fast")
	noErr(t, err, "ProbeSilentReviewSlot(immediate post)")
	wantEq(t, resAfter.Action, "running_ok", "post-dispatch cooldown suppresses redundant turn")
	wantEq(t, len(fx.fed.reviewCalls()), 1, "still only 1 DispatchRemoteReview")

	// 4. Failed remote dispatch clears in-flight block after error so a new reconnect probe on n06 succeeds.
	fx.fed.setReviewErr(errors.New("comlinkbridge: git bundle exceeds NECTERE_COMLINK_MAX_TRANSFER_MB"))
	resFail, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-fail-then-retry-1")
	noErr(t, err, "probe launching dispatch")
	wantEq(t, resFail.Action, "redispatched_remote", "initial dispatch queued")
	waitFor(t, 2*time.Second, "failed remote dispatch recorded hazard", func() bool {
		return len(boardEntriesWithAction(t, fx.f, boardActionRemoteDispatchFailed)) >= 3
	})
	fx.fed.setReviewErr(nil)
	resRetry, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-fail-then-retry-2")
	noErr(t, err, "retry probe after failed remote dispatch")
	wantEq(t, resRetry.Action, "redispatched_remote", "subsequent probe with new probeID recovers after failed dispatch")
	waitFor(t, 2*time.Second, "n06 recovered dispatch recorded", func() bool {
		return len(fx.fed.reviewCalls()) == 2
	})
}

func TestWatchProbe_FailClosedOnUnknownRemoteState(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	epoch := st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState.Slots[0].CurrentEpoch

	// 1. Offline / unverified peer fails closed.
	fx.fed.setPeers(offlinePeer(fx.verR02.ComlinkPeer), onlinePeer(fx.verN06.ComlinkPeer))
	res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-offline")
	noErr(t, err, "offline peer probe should not panic")
	wantEq(t, res.Action, "unknown_remote_status", "offline peer must fail closed")

	// 2. Peer missing from directory fails closed.
	fx.fed.setPeers(onlinePeer(fx.verN06.ComlinkPeer))
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-missing-peer")
	noErr(t, err, "missing peer probe")
	wantEq(t, res.Action, "unknown_remote_status", "missing peer must fail closed")

	// 3. Peer with unverified hello fails closed even if Online=true.
	unverified := onlinePeer(fx.verR02.ComlinkPeer)
	unverified.HelloVerified = false
	fx.fed.setPeers(unverified)
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-unverified")
	noErr(t, err, "unverified hello")
	wantEq(t, res.Action, "unknown_remote_status", "unverified peer must fail closed")

	// 4. Directory RPC error fails closed and propagates error.
	fx.fed.setPeers(onlinePeer(fx.verR02.ComlinkPeer))
	fx.fed.setPeerErr(errors.New("comlink directory timeout"))
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-dir-err")
	wantTrue(t, err != nil, "expected error on peer directory failure")
	wantEq(t, res.Action, "unknown_remote_status", "directory error must fail closed")
	fx.fed.setPeerErr(nil)

	// 5. Bridge unconfigured fails closed.
	fx.fed.setConfigured(false)
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-unconfigured")
	noErr(t, err, "unconfigured bridge")
	wantEq(t, res.Action, "unknown_remote_status", "unconfigured bridge must fail closed")
	fx.fed.setConfigured(true)

	// 6. RemoteReviewTurnInspector returning Known=false / unrecognized State / error fails closed.
	inspFed := fx.fed.withInspector()
	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{Known: false, State: "unknown"})
	fx.h.mgr.SetFederationDispatcher(inspFed)
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-insp-unknown")
	noErr(t, err, "unknown turn inspector")
	wantEq(t, res.Action, "unknown_remote_status", "inspector Known=false must fail closed")

	fx.fed.mu.Lock()
	fx.fed.turnErr = errors.New("turn inspector rpc failed")
	fx.fed.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-insp-err")
	wantTrue(t, err != nil, "inspector RPC error should propagate")
	wantEq(t, res.Action, "unknown_remote_status", "inspector RPC error must fail closed")

	// 6b. Inspector returning idle for mismatched task or generation fails closed.
	fx.fed.mu.Lock()
	fx.fed.turnErr = nil
	fx.fed.mu.Unlock()
	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{
		Known:      true,
		Idle:       true,
		State:      "idle",
		TaskName:   "n06_fari_ctrl",
		Generation: gen,
	})
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-insp-task-mismatch")
	noErr(t, err, "inspector task mismatch")
	wantEq(t, res.Action, "unknown_remote_status", "inspector idle for mismatched task must fail closed")

	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{
		Known:      true,
		Idle:       true,
		State:      "idle",
		TaskName:   "r02_ctrl_viewpoint",
		Generation: gen + 1,
	})
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-insp-gen-mismatch")
	noErr(t, err, "inspector gen mismatch")
	wantEq(t, res.Action, "unknown_remote_status", "inspector idle for mismatched generation must fail closed")

	// Quota waiting via inspector returns quota_waiting without dispatch.
	resetAt := fx.h.now().Add(2 * time.Minute)
	inspFed.setTurnStatus(fx.f.id, "r02_ctrl_viewpoint", fx.verR02.Name, RemoteReviewTurnStatus{
		Known:          true,
		QuotaExhausted: true,
		QuotaResetAt:   resetAt,
		State:          "quota_waiting",
	})
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-insp-quota")
	noErr(t, err, "inspector quota_waiting")
	wantEq(t, res.Action, "quota_waiting", "quota waiting returns quota_waiting")
	wantEq(t, res.QuotaResetAt, resetAt, "quota reset timestamp propagated")

	// 7. Without RemoteReviewTurnInspector: unknown status, Killed=true with IDLE status,
	// and empty/expired dynamicModel all fail closed.
	fx.h.mgr.SetFederationDispatcher(fx.fed)
	fx.h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verR02.Name,
		TaskName:   "r02_ctrl_viewpoint",
		ConvID:     fx.verR02.ConversationID,
		Peer:       fx.verR02.ComlinkPeer,
		Status:     "MYSTERY_UNRECOGNIZED_STATUS",
		Generation: gen,
		ObservedAt: fx.h.now(),
	})
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-dyn-unknown")
	noErr(t, err, "unknown progress status")
	wantEq(t, res.Action, "unknown_remote_status", "unknown dynamicModel status must fail closed")

	fx.h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verR02.Name,
		TaskName:   "r02_ctrl_viewpoint",
		ConvID:     fx.verR02.ConversationID,
		Peer:       fx.verR02.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Killed:     true,
		Generation: gen,
		ObservedAt: fx.h.now(),
	})
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-dyn-killed-idle")
	noErr(t, err, "killed progress snapshot with idle status")
	wantEq(t, res.Action, "unknown_remote_status", "Killed=true snapshot must fail closed without turn inspector")

	fx.h.mgr.RecordRemoteTaskProgress(RemoteTaskProgressSnapshot{
		SwarmID:    fx.f.id,
		MemberName: fx.verR02.Name,
		TaskName:   "r02_ctrl_viewpoint",
		ConvID:     fx.verR02.ConversationID,
		Peer:       fx.verR02.ComlinkPeer,
		Status:     "CASCADE_RUN_STATUS_IDLE",
		Generation: gen + 1,
		ObservedAt: fx.h.now(),
	})
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-dyn-stale-gen-idle")
	noErr(t, err, "stale-gen idle progress snapshot")
	wantEq(t, res.Action, "unknown_remote_status", "mismatched-generation IDLE progress must fail closed without turn inspector")

	fx.h.advance(time.Minute) // expire dynamicModel snapshot
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-empty-dyn-no-inspector")
	noErr(t, err, "empty dynamicModel without inspector")
	wantEq(t, res.Action, "unknown_remote_status", "empty dynamicModel without inspector must fail closed even when peer is online")

	// 8. Bare FederationDispatcher (neither directory nor turn inspector) and nil dispatcher fail closed.
	fx.h.advance(time.Minute)
	bare := &watchProbeBareFedMock{}
	fx.h.mgr.SetFederationDispatcher(bare)
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-bare-disp")
	noErr(t, err, "bare dispatcher")
	wantEq(t, res.Action, "unknown_remote_status", "bare dispatcher without peer/turn oracle must fail closed")
	wantEq(t, bare.count(), 0, "bare dispatcher must receive 0 dispatches")

	fx.h.mgr.SetFederationDispatcher(nil)
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-nil-disp")
	noErr(t, err, "nil dispatcher")
	wantEq(t, res.Action, "unknown_remote_status", "nil dispatcher must fail closed")

	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero total remote dispatches across all unknown cases")
	wantEq(t, len(fx.h.ls.sentFor(fx.verR02.ConversationID)), 0, "zero LS fallback wakes")
}

func TestWatchProbe_StaleGenerationAndEpoch(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	slotBefore := cloneSlotStateForTest(st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState)
	epoch := slotBefore.Slots[0].CurrentEpoch

	cases := []struct {
		name   string
		slotID string
		gen    uint64
		epoch  uint64
	}{
		{name: "zero_gen", slotID: fx.slotR02ID, gen: 0, epoch: epoch},
		{name: "stale_gen_lower", slotID: fx.slotR02ID, gen: gen + 1, epoch: epoch},
		{name: "zero_epoch", slotID: fx.slotR02ID, gen: gen, epoch: 0},
		{name: "stale_epoch_mismatch", slotID: fx.slotR02ID, gen: gen, epoch: epoch + 1},
		{name: "missing_slot", slotID: "slot-99", gen: gen, epoch: epoch},
		{name: "empty_slot", slotID: "", gen: gen, epoch: epoch},
		{name: "aliased_slot_whitespace", slotID: " " + fx.slotR02ID + " ", gen: gen, epoch: epoch},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", tc.slotID, fx.verR02.Name, tc.gen, tc.epoch, "probe-"+tc.name)
			noErr(t, err, tc.name)
			wantEq(t, res.Action, "noop_not_pending", tc.name)
		})
	}

	// Bump task generation / slot epoch via state mutation and verify old gen/epoch rejected.
	ls := fx.f.live()
	ls.mu.Lock()
	mutateTaskForTest(ls, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.Generation = gen + 1
		rec.ReviewSlotState.Slots[0].CurrentEpoch = epoch + 1
	})
	ls.mu.Unlock()
	res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch+1, "probe-old-gen-after-bump")
	noErr(t, err, "old generation after bump")
	wantEq(t, res.Action, "noop_not_pending", "stale generation after bump rejected")
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen+1, epoch, "probe-old-epoch-after-bump")
	noErr(t, err, "old epoch after bump")
	wantEq(t, res.Action, "noop_not_pending", "stale epoch after bump rejected")

	// SubjectDigest / SelectedReportDigest binding mismatch fails closed as noop_not_pending.
	n06Gen := st.Tasks["n06_fari_ctrl"].Generation
	n06Epoch := st.Tasks["n06_fari_ctrl"].ReviewSlotState.Slots[0].CurrentEpoch
	ls.mu.Lock()
	mutateTaskForTest(ls, "n06_fari_ctrl", func(rec *TaskRecord) {
		rec.ReviewSlotState.SelectedReportDigest = "deadbeef"
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-selected-digest-mismatch")
	noErr(t, err, "selected report digest mismatch")
	wantEq(t, res.Action, "noop_not_pending", "SelectedReportDigest mismatch with ReviewSubject must fail closed")

	ls.mu.Lock()
	mutateTaskForTest(ls, "n06_fari_ctrl", func(rec *TaskRecord) {
		rec.ReviewSubjectDigest = "tampered-subject-digest"
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-subject-digest-mismatch")
	noErr(t, err, "review subject digest mismatch")
	wantEq(t, res.Action, "noop_not_pending", "ReviewSubjectDigest mismatch must fail closed")

	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatches on stale generation/epoch")
}

func TestWatchProbe_SettledAndLifecycleNegatives(t *testing.T) {
	// 1. Confirmed loss negative on r02, already reviewed / accepted / paused / safety hold.
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	epoch := st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState.Slots[0].CurrentEpoch

	// Confirmed loss recorded on review port blocks re-dispatch cleanly.
	noErr(t, fx.h.mgr.MarkReviewerConfirmedLoss(fx.f.id, "n06_fari_ctrl", fx.verN06.Name, "remote-lost", nex.TransitionReasonConfirmedTerminalLoss), "MarkReviewerConfirmedLoss")
	n06Gen := st.Tasks["n06_fari_ctrl"].Generation
	n06Epoch := st.Tasks["n06_fari_ctrl"].ReviewSlotState.Slots[0].CurrentEpoch
	resLoss, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-loss")
	noErr(t, err, "confirmed loss probe")
	wantEq(t, resLoss.Action, "confirmed_loss", "confirmed loss returns confirmed_loss")

	// Already reviewed & settled r02_ctrl_viewpoint fails closed.
	fx.f.review(fx.verR02.Name, "r02_ctrl_viewpoint", false, "approved r02")
	resSettled, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-settled")
	noErr(t, err, "settled task probe")
	wantEq(t, resSettled.Action, "noop_not_pending", "settled review must return noop_not_pending")

	// 2. Fresh fixture for safety hold, pending reclaim, paused swarm, killed member, and non-reported task.
	fx2 := setupPinnedRemoteReviewSwarm(t, true)
	st2 := fx2.f.state()
	gen2 := st2.Tasks["r02_ctrl_viewpoint"].Generation
	epoch2 := st2.Tasks["r02_ctrl_viewpoint"].ReviewSlotState.Slots[0].CurrentEpoch
	ls2 := fx2.f.live()

	// Safety hold.
	ls2.mu.Lock()
	mutateTaskForTest(ls2, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.ReviewSlotState.SafetyHold = true
	})
	ls2.mu.Unlock()
	res, err := fx2.h.mgr.ProbeSilentReviewSlot(fx2.h.ctx, fx2.f.id, "r02_ctrl_viewpoint", fx2.slotR02ID, fx2.verR02.Name, gen2, epoch2, "probe-hold")
	noErr(t, err, "safety hold")
	wantEq(t, res.Action, "noop_not_pending", "safety hold fails closed")

	// Clear safety hold, test paused swarm.
	ls2.mu.Lock()
	mutateTaskForTest(ls2, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.ReviewSlotState.SafetyHold = false
	})
	ls2.mu.Unlock()
	_, err = fx2.h.mgr.SetSwarmPaused(fx2.f.id, fx2.f.coordConv, true, "maintenance")
	noErr(t, err, "SetSwarmPaused(true)")
	res, err = fx2.h.mgr.ProbeSilentReviewSlot(fx2.h.ctx, fx2.f.id, "r02_ctrl_viewpoint", fx2.slotR02ID, fx2.verR02.Name, gen2, epoch2, "probe-paused")
	noErr(t, err, "paused swarm")
	wantEq(t, res.Action, "noop_not_pending", "paused swarm fails closed")

	_, err = fx2.h.mgr.SetSwarmPaused(fx2.f.id, fx2.f.coordConv, false, "resume")
	noErr(t, err, "SetSwarmPaused(false)")

	// Killed member fails closed.
	ls2.mu.Lock()
	mutateMemberForTest(ls2, fx2.verR02.Name, func(m *MemberRecord) {
		m.State = MemberStateKilled
	})
	ls2.mu.Unlock()
	res, err = fx2.h.mgr.ProbeSilentReviewSlot(fx2.h.ctx, fx2.f.id, "r02_ctrl_viewpoint", fx2.slotR02ID, fx2.verR02.Name, gen2, epoch2, "probe-killed-member")
	noErr(t, err, "killed member")
	wantEq(t, res.Action, "noop_not_pending", "killed member fails closed")

	// Finished swarm fails closed.
	n6Gen2 := st2.Tasks["n06_fari_ctrl"].Generation
	n6Epoch2 := st2.Tasks["n06_fari_ctrl"].ReviewSlotState.Slots[0].CurrentEpoch
	fx2.f.finish(SwarmStatusCancelled, false)
	res, err = fx2.h.mgr.ProbeSilentReviewSlot(fx2.h.ctx, fx2.f.id, "n06_fari_ctrl", fx2.slotN06ID, fx2.verN06.Name, n6Gen2, n6Epoch2, "probe-finished-swarm")
	noErr(t, err, "finished swarm")
	wantEq(t, res.Action, "noop_not_pending", "finished swarm fails closed")

	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatches on settled/loss fixture")
	wantEq(t, len(fx2.fed.reviewCalls()), 0, "zero dispatches on lifecycle negatives")
}

func TestWatchProbe_IdentityNoAliasOrSiblingSubstitution(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	slotBefore := cloneSlotStateForTest(st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState)
	epoch := slotBefore.Slots[0].CurrentEpoch

	badNames := []struct {
		name     string
		reviewer string
	}{
		{name: "empty", reviewer: ""},
		{name: "at_alias", reviewer: "@" + fx.verR02.Name},
		{name: "uppercase_alias", reviewer: "VER-R02"},
		{name: "whitespace_alias", reviewer: " " + fx.verR02.Name + " "},
		{name: "sibling_reviewer", reviewer: fx.verSib.Name},
		{name: "other_task_reviewer", reviewer: fx.verN06.Name},
		{name: "wrong_unknown_reviewer", reviewer: "ver-impostor"},
	}

	for _, tc := range badNames {
		t.Run(tc.name, func(t *testing.T) {
			res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, tc.reviewer, gen, epoch, "probe-"+tc.name)
			noErr(t, err, tc.name)
			wantEq(t, res.Action, "noop_not_pending", tc.name+" must fail closed without substitution")
		})
	}

	// Principal drift between PinnedPrincipalID and CurrentPrincipalID fails closed.
	ls := fx.f.live()
	ls.mu.Lock()
	mutateTaskForTest(ls, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.ReviewSlotState.Slots[0].CurrentPrincipalID = fx.verSib.PublicID
	})
	ls.mu.Unlock()
	res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-principal-drift")
	noErr(t, err, "principal drift")
	wantEq(t, res.Action, "noop_not_pending", "principal drift from PinnedPrincipalID must fail closed")

	// Member PublicID mismatch fails closed.
	ls.mu.Lock()
	mutateTaskForTest(ls, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.ReviewSlotState.Slots[0].CurrentPrincipalID = fx.verR02.PublicID
	})
	mutateMemberForTest(ls, fx.verR02.Name, func(m *MemberRecord) {
		m.PublicID = "tampered-public-id"
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, epoch, "probe-pubid-mismatch")
	noErr(t, err, "member PublicID mismatch")
	wantEq(t, res.Action, "noop_not_pending", "member PublicID mismatch must fail closed")

	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatches across identity/alias/sibling negatives")
}

func TestWatchProbe_WorkerSoDAndTransportNegatives(t *testing.T) {
	fx := setupPinnedRemoteReviewSwarm(t, true)
	st := fx.f.state()
	ls := fx.f.live()

	// 1. Worker identity passed directly -> noop_not_pending.
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	epoch := st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState.Slots[0].CurrentEpoch
	res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.w1.Name, gen, epoch, "probe-worker-arg")
	noErr(t, err, "worker reviewer arg")
	wantEq(t, res.Action, "noop_not_pending", "worker name passed as reviewer must fail closed")

	// 2. RoleWorker pinned into slot (tampered slot) violates role SoD -> noop_not_pending.
	wRemote := attachComlinkMemberForTest(fx.f, "w-comlink", "pro", fx.verSib.ComlinkPeer, "comlink:peer-ver-sib-0003:w-comlink")
	ls.mu.Lock()
	mutateTaskForTest(ls, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.RequiredWitnesses = []string{wRemote.Name}
		rec.ReviewSlotState.Slots[0].CurrentMember = wRemote.Name
		rec.ReviewSlotState.Slots[0].CurrentPrincipalID = wRemote.PublicID
		rec.ReviewSlotState.Slots[0].PinnedPrincipalID = wRemote.PublicID
		rec.ReviewSlotState.Slots[0].GuidedPin = true
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, wRemote.Name, gen, epoch, "probe-worker-slot")
	noErr(t, err, "worker role in slot")
	wantEq(t, res.Action, "noop_not_pending", "RoleWorker member in review slot must fail SoD")

	// 3. Verifier sharing Assignee PublicID / ConversationID / sod:worker tag fails SoD on n06_fari_ctrl.
	n06Gen := st.Tasks["n06_fari_ctrl"].Generation
	n06Epoch := st.Tasks["n06_fari_ctrl"].ReviewSlotState.Slots[0].CurrentEpoch

	origTag := slices.Clone(fx.verN06.CapabilityTags)
	ls.mu.Lock()
	mutateMemberForTest(ls, fx.verN06.Name, func(m *MemberRecord) {
		m.CapabilityTags = append(slices.Clone(m.CapabilityTags), capabilityTagSoDPrefix+ActorClassWorker)
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-sod-tag")
	noErr(t, err, "sod:worker tag")
	wantEq(t, res.Action, "noop_not_pending", "sod:worker tag on verifier must fail SoD")

	// Restore tags, break cross-tree disjointness via shared ForkRootConvID with assignee.
	ls.mu.Lock()
	mutateMemberForTest(ls, fx.verN06.Name, func(m *MemberRecord) {
		m.CapabilityTags = origTag
		m.ForkRootConvID = fx.w1.ConversationID
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-fork-sod")
	noErr(t, err, "shared fork root SoD")
	wantEq(t, res.Action, "noop_not_pending", "shared fork root with worker must fail SoD")

	ls.mu.Lock()
	mutateMemberForTest(ls, fx.verN06.Name, func(m *MemberRecord) {
		m.ForkRootConvID = ""
		m.ConversationID = "malformed-non-comlink-conv"
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-bad-convid")
	noErr(t, err, "malformed Comlink ConversationID")
	wantEq(t, res.Action, "noop_not_pending", "Comlink member with non-comlink ConversationID must fail closed without LS wake")

	// Restore ConversationID, test missing ComlinkPeer / TransportExec negatives.
	ls.mu.Lock()
	mutateMemberForTest(ls, fx.verN06.Name, func(m *MemberRecord) {
		m.ConversationID = fx.verN06.ConversationID
		m.ComlinkPeer = ""
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-empty-peer")
	noErr(t, err, "empty ComlinkPeer")
	wantEq(t, res.Action, "noop_not_pending", "Comlink member missing peer must fail closed without LS wake")

	ls.mu.Lock()
	mutateMemberForTest(ls, fx.verN06.Name, func(m *MemberRecord) {
		m.Transport = TransportExec
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "n06_fari_ctrl", fx.slotN06ID, fx.verN06.Name, n06Gen, n06Epoch, "probe-exec-transport")
	noErr(t, err, "exec transport")
	wantEq(t, res.Action, "skipped_remote", "TransportExec returns skipped_remote")

	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatches across worker/SoD/transport negatives")
	wantEq(t, len(fx.h.ls.sentFor(fx.verN06.ConversationID)), 0, "zero LS fallback wakes")
}

func TestWatchProbe_UnpinnedSlotNegative(t *testing.T) {
	// 1. Swarm with GuidedReview=false leaves slots unpinned (GuidedPin=false, PinnedPrincipalID="").
	fx := setupPinnedRemoteReviewSwarm(t, false)
	st := fx.f.state()
	gen := st.Tasks["r02_ctrl_viewpoint"].Generation
	slot := st.Tasks["r02_ctrl_viewpoint"].ReviewSlotState.Slots[0]
	wantTrue(t, !slot.GuidedPin && slot.PinnedPrincipalID == "", "expected unguided slot to be unpinned")

	res, err := fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, slot.CurrentEpoch, "probe-unpinned")
	noErr(t, err, "unpinned slot")
	wantEq(t, res.Action, "noop_not_pending", "unpinned slot must fail closed")

	// 2. Empty PinnedPrincipalID with GuidedPin=true also fails closed.
	ls := fx.f.live()
	ls.mu.Lock()
	mutateTaskForTest(ls, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.ReviewSlotState.Slots[0].GuidedPin = true
		rec.ReviewSlotState.Slots[0].PinnedPrincipalID = ""
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, slot.CurrentEpoch, "probe-empty-pin-pub")
	noErr(t, err, "empty PinnedPrincipalID")
	wantEq(t, res.Action, "noop_not_pending", "empty PinnedPrincipalID must fail closed")

	// 3. Nil ReviewSlotState fails closed for remote Comlink reviewer.
	ls.mu.Lock()
	mutateTaskForTest(ls, "r02_ctrl_viewpoint", func(rec *TaskRecord) {
		rec.ReviewSlotState = nil
	})
	ls.mu.Unlock()
	res, err = fx.h.mgr.ProbeSilentReviewSlot(fx.h.ctx, fx.f.id, "r02_ctrl_viewpoint", fx.slotR02ID, fx.verR02.Name, gen, slot.CurrentEpoch, "probe-nil-slot-state")
	noErr(t, err, "nil ReviewSlotState")
	wantEq(t, res.Action, "noop_not_pending", "nil ReviewSlotState must fail closed")

	wantEq(t, len(fx.fed.reviewCalls()), 0, "zero dispatches for unpinned negatives")
}

func TestWatchProbe_PreservesLocalLSPath(t *testing.T) {
	t.Setenv(EnvGuidedReview, "")
	t0 := time.Date(2026, 12, 23, 14, 15, 0, 0, time.UTC)
	h := newFastHarness(t, withClock(t0), withTiming(10*time.Millisecond, 5*time.Millisecond))
	fed := newWatchProbeFedMock(onlinePeer("peer-unused"))
	h.mgr.SetFederationDispatcher(fed)

	f := h.initSwarm("coord-ls", "PreserveLSPath", "Preserve local LS ProbeSilentReviewSlot path", func(r *InitSwarmRequest) {
		r.AutoSettle = true
		r.AutoDispatch = boolPtr(false)
		r.GuidedReview = true
	})
	w1 := f.spawn("w1", RoleWorker, "pro")
	vLocal := f.spawn("v-local", RoleVerifier, "opus-high", parked)
	f.task("t-local", "Local LS review", func(r *CreateTaskRequest) { r.Witnesses = []string{vLocal.Name} })
	f.claim("t-local", w1.Name)
	f.report(w1.Name, "t-local", "local ls artifact")
	h.ls.waitSentContains(t, vLocal.ConversationID, "t-local", 2*time.Second)

	st := f.state()
	gen := st.Tasks["t-local"].Generation
	epoch := st.Tasks["t-local"].ReviewSlotState.Slots[0].CurrentEpoch
	sent0 := len(h.ls.sentFor(vLocal.ConversationID))

	// 1. RUNNING local LS stays running_ok.
	h.ls.setStatus(vLocal.ConversationID, "CASCADE_RUN_STATUS_RUNNING")
	res, err := h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t-local", "slot-1", vLocal.Name, gen, epoch, "probe-ls-run")
	noErr(t, err, "local RUNNING")
	wantEq(t, res.Action, "running_ok", "local RUNNING stays running_ok")

	// 2. IDLE local LS wakes strictly via local LS waker with Action="rewoken".
	h.ls.setStatus(vLocal.ConversationID, "CASCADE_RUN_STATUS_IDLE")
	res, err = h.mgr.ProbeSilentReviewSlot(h.ctx, f.id, "t-local", "slot-1", vLocal.Name, gen, epoch, "probe-ls-idle")
	noErr(t, err, "local IDLE")
	wantEq(t, res.Action, "rewoken", "local IDLE uses LS rewoken path")
	h.ls.waitSentContains(t, vLocal.ConversationID, "EVENTUM PROBE probe-ls-idle", 2*time.Second)
	wantEq(t, len(h.ls.sentFor(vLocal.ConversationID)), sent0+1, "exactly 1 local LS re-wake")
	wantEq(t, len(fed.reviewCalls()), 0, "zero Comlink dispatches for local reviewer")
}

func TestWatchProbe_FariCheckGeneratedAndDecisionParity(t *testing.T) {
	fariSrc, err := os.ReadFile("watch_probe.fari")
	noErr(t, err, "read watch_probe.fari")
	genSrc, err := os.ReadFile("watch_probe_gen.go")
	noErr(t, err, "read watch_probe_gen.go")
	noErr(t, faribuild.CheckGenerated("swarm", fariSrc, genSrc), "CheckGenerated(watch_probe)")

	// Valid pinned idle Comlink review -> redispatched_remote.
	in := DefaultWatchProbeRemoteProbeActionInput()
	in.LifecycleOk = true
	in.AssignmentOk = true
	in.PinnedOk = true
	in.IdentityOk = true
	in.SodOk = true
	in.TransportKind = "comlink"
	in.DispatcherReady = true
	in.TurnState = "idle"
	out, err := WatchProbeRemoteProbeAction(in)
	noErr(t, err, "WatchProbeRemoteProbeAction(valid)")
	wantEq(t, out.Value, "redispatched_remote", "valid pinned comlink idle must redispatch")

	// Unknown turn state fails closed.
	unknownIn := in
	unknownIn.TurnState = "unknown"
	out, err = WatchProbeRemoteProbeAction(unknownIn)
	noErr(t, err, "WatchProbeRemoteProbeAction(unknown)")
	wantEq(t, out.Value, "unknown_remote_status", "unknown turn state must fail closed")

	// Dispatcher not ready fails closed.
	notReadyIn := in
	notReadyIn.DispatcherReady = false
	out, err = WatchProbeRemoteProbeAction(notReadyIn)
	noErr(t, err, "WatchProbeRemoteProbeAction(not_ready)")
	wantEq(t, out.Value, "unknown_remote_status", "unready dispatcher must fail closed")

	// Active/in-flight -> running_ok.
	for _, ts := range []string{"running", "in_flight"} {
		actIn := in
		actIn.TurnState = ts
		out, err = WatchProbeRemoteProbeAction(actIn)
		noErr(t, err, ts)
		wantEq(t, out.Value, "running_ok", ts)
	}

	// Gate failures -> noop_not_pending.
	gateCases := []struct {
		name string
		mut  func(*WatchProbeRemoteProbeActionInput)
	}{
		{"lifecycle_false", func(x *WatchProbeRemoteProbeActionInput) { x.LifecycleOk = false }},
		{"assignment_false", func(x *WatchProbeRemoteProbeActionInput) { x.AssignmentOk = false }},
		{"pinned_false", func(x *WatchProbeRemoteProbeActionInput) { x.PinnedOk = false }},
		{"identity_false", func(x *WatchProbeRemoteProbeActionInput) { x.IdentityOk = false }},
		{"sod_false", func(x *WatchProbeRemoteProbeActionInput) { x.SodOk = false }},
	}
	for _, tc := range gateCases {
		cp := in
		tc.mut(&cp)
		out, err = WatchProbeRemoteProbeAction(cp)
		noErr(t, err, tc.name)
		wantEq(t, out.Value, "noop_not_pending", tc.name)
	}

	// Progress status classifier parity.
	statusCases := []struct {
		status  string
		waiting uint64
		killed  bool
		want    string
	}{
		{"CASCADE_RUN_STATUS_IDLE", 0, false, "idle"},
		{"IDLE", 0, false, "idle"},
		{"COMPLETED", 0, false, "idle"},
		{"RUNNING", 0, false, "running"},
		{"CASCADE_RUN_STATUS_RUNNING", 0, false, "running"},
		{"IDLE", 1, false, "running"},
		{"CASCADE_RUN_STATUS_IDLE", 0, true, "killed"},
		{"", 0, true, "killed"},
		{"MYSTERY", 0, false, "unknown"},
		{"", 0, false, "unknown"},
	}
	for _, sc := range statusCases {
		pIn := DefaultWatchProbeClassifyProgressStateInput()
		pIn.Status = sc.status
		pIn.WaitingSteps = sc.waiting
		pIn.Killed = sc.killed
		pOut, err := WatchProbeClassifyProgressState(pIn)
		noErr(t, err, sc.status)
		wantEq(t, pOut.Value, sc.want, sc.status)
	}
}

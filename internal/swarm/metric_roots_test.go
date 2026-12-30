package swarm

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/memoria"
	metrics "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func metricTestKey() []byte {
	return bytes.Repeat([]byte{0x42}, 32)
}

func enableMetricRootsForTest(t *testing.T) {
	t.Helper()
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	t.Setenv("NECTERE_JEV_SOURCE", "")
	t.Setenv("NECTERE_USAGE_SCOPE", "")
}

func writeMetricRootFixtureDB(t *testing.T, dataDir, id string, meta map[string]any, status string, coordMember map[string]any) string {
	t.Helper()
	dbPath := filepath.Join(dataDir, "swarms", id, "nexum.db")
	noErr(t, os.MkdirAll(filepath.Dir(dbPath), 0o700))
	db, err := sql.Open("sqlite", dbPath)
	noErr(t, err)
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE swarm_meta(swarm_id TEXT PRIMARY KEY, status TEXT, board_seq INTEGER, updated_at TEXT, meta_json BLOB)`)
	noErr(t, err)
	rawMeta, err := json.Marshal(meta)
	noErr(t, err)
	updatedAt := time.Date(2026, 12, 15, 13, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	_, err = db.Exec(`INSERT INTO swarm_meta VALUES(?, ?, 1, ?, ?)`, id, status, updatedAt, rawMeta)
	noErr(t, err)
	if coordMember != nil {
		_, err = db.Exec(`CREATE TABLE swarm_members(swarm_id TEXT, name TEXT, conv_id TEXT, role TEXT, state TEXT, last_read_seq INTEGER, last_seen_seq INTEGER, fork_source_conv_id TEXT, fork_root_conv_id TEXT, member_json BLOB)`)
		noErr(t, err)
		rawMem, err := json.Marshal(coordMember)
		noErr(t, err)
		convID, _ := coordMember["conversation_id"].(string)
		_, err = db.Exec(`INSERT INTO swarm_members VALUES(?, ?, ?, ?, 'working', 0, 0, '', '', ?)`, id, RoleCoordinator, convID, RoleCoordinator, rawMem)
		noErr(t, err)
	}
	return dbPath
}

func TestMetricRootsRealManagerLifecycleAndParity(t *testing.T) {
	enableMetricRootsForTest(t)
	start := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	h := newTestHarness(t, withClock(start))
	key := metricTestKey()

	// SetMetricNotify must be safe to register/replace after Manager creation.
	var firstFired atomic.Bool
	h.mgr.SetMetricNotify(func(string) { firstFired.Store(true) })

	var (
		notifyMu       sync.Mutex
		notifiedIDs    []string
		liveReadInHook metrics.Root
		liveReadOK     bool
		liveReadErr    error
		lockFreeInHook bool
	)
	f := h.initSwarm("conv-live-root-secret", "SECRET-TITLE-ALPHA", "SECRET-GOAL-BETA", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
		r.AutoSettle = true
	})
	spawnParked(f, "worker", RoleWorker, "pro-next")
	spawnParked(f, "reviewer", RoleVerifier, "opus-high")

	h.mgr.SetMetricNotify(func(id string) {
		// Verify no swarm lock is held during callback by acquiring ls.mu.RLock.
		ls := f.live()
		ls.mu.RLock()
		ls.mu.RUnlock()

		// Read immediately while WAL is open (before MarkClosing runs).
		r, ok, err := ReadMetricRoot(t.Context(), h.dir, id, key)
		notifyMu.Lock()
		notifiedIDs = append(notifiedIDs, id)
		liveReadInHook = r
		liveReadOK = ok
		liveReadErr = err
		lockFreeInHook = true
		notifyMu.Unlock()
	})

	// Task 1: fast (<60s), 0 reworks (known zero must survive CodeReworkCount omitempty).
	f.task("SECRET-TASK-FAST", "Implement fast unit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"secret/path/fast.go"}
	})
	f.claim("SECRET-TASK-FAST", "worker")
	h.advance(20 * time.Second)
	f.report("worker", "SECRET-TASK-FAST", "SECRET-REPORT-FAST")
	f.review("reviewer", "SECRET-TASK-FAST", false, "lgtm")

	// Task 2: medium (60-299s), 1 code rework via witness dissent + auto-rework.
	f.task("SECRET-TASK-MED", "Implement medium unit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"secret/path/med.go"}
	})
	f.claim("SECRET-TASK-MED", "worker")
	h.advance(30 * time.Second)
	f.report("worker", "SECRET-TASK-MED", "SECRET-REPORT-MED-1")
	f.review("reviewer", "SECRET-TASK-MED", true, "needs fix")
	if f.state().Tasks["SECRET-TASK-MED"].Status != TaskStatusActive {
		f.claim("SECRET-TASK-MED", "worker")
	}
	h.advance(90 * time.Second)
	f.report("worker", "SECRET-TASK-MED", "SECRET-REPORT-MED-2")
	f.review("reviewer", "SECRET-TASK-MED", false, "fixed")

	// Task 3: slow (>=300s), 2 code reworks -> bucket 2 for both elapsed and rework.
	f.task("SECRET-TASK-SLOW", "Implement slow unit", func(r *CreateTaskRequest) {
		r.OwnedPaths = []string{"secret/path/slow.go"}
	})
	f.claim("SECRET-TASK-SLOW", "worker")
	h.advance(100 * time.Second)
	f.report("worker", "SECRET-TASK-SLOW", "SECRET-REPORT-SLOW-1")
	f.review("reviewer", "SECRET-TASK-SLOW", true, "issue 1")
	if f.state().Tasks["SECRET-TASK-SLOW"].Status != TaskStatusActive {
		f.claim("SECRET-TASK-SLOW", "worker")
	}
	h.advance(120 * time.Second)
	f.report("worker", "SECRET-TASK-SLOW", "SECRET-REPORT-SLOW-2")
	f.review("reviewer", "SECRET-TASK-SLOW", true, "issue 2")
	if f.state().Tasks["SECRET-TASK-SLOW"].Status != TaskStatusActive {
		f.claim("SECRET-TASK-SLOW", "worker")
	}
	h.advance(150 * time.Second)
	f.report("worker", "SECRET-TASK-SLOW", "SECRET-REPORT-SLOW-3")
	f.review("reviewer", "SECRET-TASK-SLOW", false, "all good")

	// Verify real CodeReworkCount recorded by workflow before normalizing test timestamps.
	stBefore := f.state()
	if stBefore.Tasks["SECRET-TASK-FAST"].CodeReworkCount != 0 ||
		stBefore.Tasks["SECRET-TASK-MED"].CodeReworkCount != 1 ||
		stBefore.Tasks["SECRET-TASK-SLOW"].CodeReworkCount != 2 {
		t.Fatalf("unexpected workflow CodeReworkCount: fast=%d med=%d slow=%d",
			stBefore.Tasks["SECRET-TASK-FAST"].CodeReworkCount,
			stBefore.Tasks["SECRET-TASK-MED"].CodeReworkCount,
			stBefore.Tasks["SECRET-TASK-SLOW"].CodeReworkCount)
	}

	// Task 4: terminal non-accepted task (skipped) -> counted in Tasks, not Accepted.
	f.task("SECRET-TASK-SKIP", "Optional task", func(r *CreateTaskRequest) {
		r.ReadOnly = true
	})
	_, err := h.mgr.SkipTask(SkipTaskRequest{
		SwarmID:      f.id,
		CallerConvID: f.coordConv,
		TaskName:     "SECRET-TASK-SKIP",
		Reason:       "unneeded",
	})
	noErr(t, err)

	h.advance(10 * time.Second)
	// Align real timestamps on claimed/reported tasks with controlled clock so elapsed buckets are exact.
	ls := f.live()
	ls.mu.Lock()
	cAt := ls.aggregate.CreatedAt()
	ls.mu.Unlock()
	setTaskTimes := func(name string, elapsed time.Duration, reworks int) {
		t.Helper()
		ls.mu.Lock()
		defer ls.mu.Unlock()
		rec := ls.aggregate.Task(name)
		if rec == nil {
			t.Fatalf("missing task %s", name)
		}
		claimed := cAt.Add(time.Second)
		reported := claimed.Add(elapsed)
		rec.CreatedAt = cAt
		rec.ClaimedAt = &claimed
		rec.ReportedAt = &reported
		rec.UpdatedAt = reported
		rec.CodeReworkCount = reworks
		ls.aggregate.RestoreTasks(func() map[string]*model.TaskRecord {
			all := ls.aggregate.Tasks()
			all[name] = rec
			return all
		}(), ls.aggregate.TaskOrder())
	}
	setTaskTimes("SECRET-TASK-FAST", 20*time.Second, 0)
	setTaskTimes("SECRET-TASK-MED", 120*time.Second, 1)
	setTaskTimes("SECRET-TASK-SLOW", 360*time.Second, 2)
	h.advance(10 * time.Minute)
	finishTime := h.now()

	snap := f.finish(SwarmStatusCompleted, false)
	if snap.MetricOutcome == nil {
		t.Fatal("expected MetricOutcome persisted on completed live root")
	}
	if firstFired.Load() {
		t.Fatal("replaced notify callback should not have fired")
	}
	notifyMu.Lock()
	gotNotified := append([]string(nil), notifiedIDs...)
	inHook := liveReadInHook
	inHookOK := liveReadOK
	inHookErr := liveReadErr
	lockFree := lockFreeInHook
	notifyMu.Unlock()

	if len(gotNotified) != 1 || gotNotified[0] != f.id {
		t.Fatalf("unexpected notify ids: %v (want [%s])", gotNotified, f.id)
	}
	if !lockFree {
		t.Fatal("callback did not run")
	}
	if inHookErr != nil || !inHookOK {
		t.Fatalf("live ReadMetricRoot inside notify failed: ok=%v err=%v", inHookOK, inHookErr)
	}
	if inHook.EndMS != finishTime.UnixMilli() {
		t.Fatalf("EndMS = %d, want %d", inHook.EndMS, finishTime.UnixMilli())
	}
	if inHook.Tasks != 4 || inHook.Accepted != 3 {
		t.Fatalf("Tasks/Accepted = %d/%d, want 4/3", inHook.Tasks, inHook.Accepted)
	}
	if inHook.Elapsed != [4]uint64{1, 1, 1, 0} {
		t.Fatalf("Elapsed = %v, want [1 1 1 0]", inHook.Elapsed)
	}
	if inHook.Rework != [4]uint64{1, 1, 1, 0} {
		t.Fatalf("Rework = %v, want [1 1 1 0]", inHook.Rework)
	}
	noErr(t, inHook.Validate())

	// Post-completion metadata mutations (e.g. ArchiveSwarm touching updated_at)
	// must NEVER alter the frozen persisted root projection.
	h.advance(5 * time.Minute)
	_, err = h.mgr.SetSwarmArchived(f.id, true)
	noErr(t, err)

	afterArchive, ok, err := ReadMetricRoot(t.Context(), h.dir, f.id, key)
	noErr(t, err)
	if !ok {
		t.Fatal("ReadMetricRoot missed root after archive")
	}
	liveBytes, err := metrics.EncodeRoot(inHook)
	noErr(t, err)
	archiveBytes, err := metrics.EncodeRoot(afterArchive)
	noErr(t, err)
	if !bytes.Equal(liveBytes, archiveBytes) {
		t.Fatalf("archive mutated root projection:\nlive:    %s\narchive: %s", liveBytes, archiveBytes)
	}

	// Close manager cleanly (cold state) and verify WalkMetricRoots parity.
	h.mgr.Close()
	dbPath := filepath.Join(h.dir, "swarms", f.id, "nexum.db")
	beforeInfo, err := os.Stat(dbPath)
	noErr(t, err)

	var walked []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h.dir, key, func(r metrics.Root) error {
		walked = append(walked, r)
		return nil
	}))
	if len(walked) != 1 {
		t.Fatalf("WalkMetricRoots returned %d roots, want 1", len(walked))
	}
	coldBytes, err := metrics.EncodeRoot(walked[0])
	noErr(t, err)
	if !bytes.Equal(liveBytes, coldBytes) {
		t.Fatalf("cold recovery mismatch:\nlive: %s\ncold: %s", liveBytes, coldBytes)
	}
	afterInfo, err := os.Stat(dbPath)
	noErr(t, err)
	if !beforeInfo.ModTime().Equal(afterInfo.ModTime()) {
		t.Fatal("cold WalkMetricRoots modified nexum.db mtime")
	}

	// Keyed numeric only: verify no planted sensitive strings or raw swarm ID appear.
	encoded := string(coldBytes)
	for _, secret := range []string{
		f.id, "conv-live-root-secret", "SECRET-TITLE-ALPHA", "SECRET-GOAL-BETA",
		"SECRET-TASK-FAST", "SECRET-TASK-MED", "SECRET-TASK-SLOW", "SECRET-TASK-SKIP",
		"secret/path/", "SECRET-REPORT",
	} {
		if strings.Contains(encoded, secret) {
			t.Fatalf("metric root payload leaked %q: %s", secret, encoded)
		}
	}
	otherKey := bytes.Repeat([]byte{0x99}, 32)
	otherRoot, ok, err := ReadMetricRoot(t.Context(), h.dir, f.id, otherKey)
	noErr(t, err)
	if !ok || otherRoot.Key == inHook.Key || len(otherRoot.Key) != 64 {
		t.Fatalf("expected distinct 64-hex HMAC key for different secret: %q vs %q", otherRoot.Key, inHook.Key)
	}
}

func TestMetricRootsOptOutAndNoPreOptInBackfill(t *testing.T) {
	key := metricTestKey()
	cases := []struct {
		name     string
		metrics  string
		telOff   string
		agTelOff string
	}{
		{"unset", "", "", ""},
		{"off", "off", "", ""},
		{"invalid_value", "yes", "", ""},
		{"nectere_telemetry_disabled", "local", "1", ""},
		{"antigravity_telemetry_disabled", "local", "", "true"},
	}

	h := newTestHarness(t, withClock(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)))
	var notified atomic.Int32
	h.mgr.SetMetricNotify(func(string) { notified.Add(1) })

	var disabledIDs []string
	for i, tc := range cases {
		t.Setenv("NECTERE_MEMORIA_METRICS", tc.metrics)
		t.Setenv("NECTERE_TELEMETRY_DISABLED", tc.telOff)
		t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", tc.agTelOff)

		f := h.initSwarm(fmt.Sprintf("conv-optout-%d", i), "OptOut "+tc.name, "Verify no collection", func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		})
		spawnParked(f, "worker", RoleWorker, "pro-next")
		spawnParked(f, "reviewer", RoleVerifier, "opus-high")
		f.task("t1", "work", func(r *CreateTaskRequest) { r.ReadOnly = true })
		f.claim("t1", "worker")
		f.complete("t1", "worker", "reviewer", "done")
		h.advance(time.Minute)
		snap := f.finish(SwarmStatusCompleted, false)
		if snap.MetricOutcome != nil {
			t.Fatalf("%s: expected nil MetricOutcome when opted out", tc.name)
		}
		disabledIDs = append(disabledIDs, f.id)
	}
	if notified.Load() != 0 {
		t.Fatalf("opt-out runs fired notify %d times", notified.Load())
	}

	// Verify persisted meta_json carries no collection marker at all.
	for _, id := range disabledIDs {
		db, err := sql.Open("sqlite", filepath.Join(h.dir, "swarms", id, "nexum.db"))
		noErr(t, err)
		var raw []byte
		noErr(t, db.QueryRow(`SELECT meta_json FROM swarm_meta WHERE swarm_id = ?`, id).Scan(&raw))
		noErr(t, db.Close())
		if strings.Contains(string(raw), "metric_root_outcome") {
			t.Fatalf("disabled swarm %s persisted metric_root_outcome marker", id)
		}
		if _, ok, err := ReadMetricRoot(t.Context(), h.dir, id, key); err != nil || ok {
			t.Fatalf("ReadMetricRoot returned (%v, %v) for disabled swarm %s", ok, err, id)
		}
	}

	// Enable opt-in later and reopen: pre-opt-in roots must NEVER backfill.
	enableMetricRootsForTest(t)
	h.reopen(withClock(h.now().Add(time.Hour)))
	var preOptIn []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h.dir, key, func(r metrics.Root) error {
		preOptIn = append(preOptIn, r)
		return nil
	}))
	if len(preOptIn) != 0 {
		t.Fatalf("pre-opt-in roots backfilled: got %d", len(preOptIn))
	}

	// Re-finishing an already-completed pre-opt-in root must not retroactively mark it.
	_, _ = h.mgr.FinishSwarm(disabledIDs[0], "conv-optout-0", SwarmStatusCompleted)
	if _, ok, err := ReadMetricRoot(t.Context(), h.dir, disabledIDs[0], key); err != nil || ok {
		t.Fatalf("re-finished pre-opt-in root became eligible: ok=%v err=%v", ok, err)
	}

	// Newly completed root after opt-in IS captured.
	live := h.initSwarm("conv-after-optin", "After opt-in", "Capture new root", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(live, "worker", RoleWorker, "pro-next")
	spawnParked(live, "reviewer", RoleVerifier, "opus-high")
	live.task("t1", "work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	live.claim("t1", "worker")
	live.complete("t1", "worker", "reviewer", "done")
	h.advance(time.Minute)
	live.finish(SwarmStatusCompleted, false)

	var postOptIn []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h.dir, key, func(r metrics.Root) error {
		postOptIn = append(postOptIn, r)
		return nil
	}))
	if len(postOptIn) != 1 {
		t.Fatalf("expected exactly 1 newly eligible root, got %d", len(postOptIn))
	}
}

type failSaveStateStore struct{ SwarmStateStore }

func (failSaveStateStore) SaveDirty(*SwarmSnapshot, SwarmDirtySet) error {
	return errors.New("injected flush failure")
}

func (failSaveStateStore) SaveSnapshot(*SwarmSnapshot) error {
	return errors.New("injected flush failure")
}

func TestMetricRootsPersistedWithoutCallbackAndInterruptionSides(t *testing.T) {
	enableMetricRootsForTest(t)
	key := metricTestKey()

	// Side A: Interruption AFTER visibility point (no callback registered / dropped notify).
	h := newTestHarness(t, withClock(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)))
	f := h.initSwarm("conv-no-cb", "No callback root", "Persist eligibility independently", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f, "worker", RoleWorker, "pro-next")
	spawnParked(f, "reviewer", RoleVerifier, "opus-high")
	f.task("t1", "work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	f.claim("t1", "worker")
	f.complete("t1", "worker", "reviewer", "done")
	h.advance(30 * time.Second)
	f.finish(SwarmStatusCompleted, false)

	// Cold recovery via WalkMetricRoots must recover the exact same root as ReadMetricRoot.
	direct, ok, err := ReadMetricRoot(t.Context(), h.dir, f.id, key)
	noErr(t, err)
	if !ok {
		t.Fatal("expected persisted eligible root without callback")
	}
	var recovered []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h.dir, key, func(r metrics.Root) error {
		recovered = append(recovered, r)
		return nil
	}))
	if len(recovered) != 1 || recovered[0] != direct {
		t.Fatalf("recovery mismatch: got %+v, want %+v", recovered, direct)
	}

	// Side B: Interruption BEFORE visibility point (flush fails -> nothing committed, no notify).
	h2 := newTestHarness(t, withClock(time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)))
	var notifiedOnFail atomic.Int32
	h2.mgr.SetMetricNotify(func(string) { notifiedOnFail.Add(1) })
	f2 := h2.initSwarm("conv-fail-flush", "Flush fail root", "Verify pre-commit interruption", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f2, "worker", RoleWorker, "pro-next")
	spawnParked(f2, "reviewer", RoleVerifier, "opus-high")
	f2.task("t1", "work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	f2.claim("t1", "worker")
	f2.complete("t1", "worker", "reviewer", "done")
	h2.advance(30 * time.Second)

	// Inject a persistence failure right at ls.flushDirtyLocked() (the visibility point)
	// so terminal status and metric_root_outcome never commit to SQLite.
	ls2 := f2.live()
	ls2.mu.Lock()
	ls2.stateStore = failSaveStateStore{ls2.stateStore}
	ls2.mu.Unlock()
	_, _ = h2.mgr.FinishSwarm(f2.id, f2.coordConv, SwarmStatusCompleted)

	if notifiedOnFail.Load() != 0 {
		t.Fatalf("notify fired despite failed terminal commit (%d times)", notifiedOnFail.Load())
	}
	if _, ok, err := ReadMetricRoot(t.Context(), h2.dir, f2.id, key); err != nil || ok {
		t.Fatalf("failed commit became visible via ReadMetricRoot: ok=%v err=%v", ok, err)
	}
	var phantom []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h2.dir, key, func(r metrics.Root) error {
		phantom = append(phantom, r)
		return nil
	}))
	if len(phantom) != 0 {
		t.Fatalf("failed commit became visible via WalkMetricRoots: %+v", phantom)
	}
}

func TestMetricRootsEligibilityAndExclusions(t *testing.T) {
	enableMetricRootsForTest(t)
	key := metricTestKey()
	h := newTestHarness(t, withClock(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)))
	var notified []string
	var mu sync.Mutex
	h.mgr.SetMetricNotify(func(id string) {
		mu.Lock()
		notified = append(notified, id)
		mu.Unlock()
	})

	finishSimple := func(coordConv, title, goal string, status string, mod ...func(*InitSwarmRequest)) *swarmFixture {
		t.Helper()
		f := h.initSwarm(coordConv, title, goal, append([]func(*InitSwarmRequest){func(r *InitSwarmRequest) {
			r.AutoDispatch = boolPtr(false)
		}}, mod...)...)
		spawnParked(f, "worker", RoleWorker, "pro-next")
		spawnParked(f, "reviewer", RoleVerifier, "opus-high")
		f.task("t1", "work", func(r *CreateTaskRequest) { r.ReadOnly = true })
		f.claim("t1", "worker")
		f.complete("t1", "worker", "reviewer", "done")
		h.advance(30 * time.Second)
		if status != SwarmStatusActive {
			f.finish(status, status != SwarmStatusCompleted)
		}
		return f
	}

	// 1. Eligible parent root + nested child swarm: child must be excluded, and child tasks
	// must NOT count toward parent's Tasks/Accepted.
	parent := h.initSwarm("conv-parent", "Parent Root", "Real live work", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(parent, "worker", RoleWorker, "pro-next")
	spawnParked(parent, "reviewer", RoleVerifier, "opus-high")
	parent.task("parent-task", "delegate work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	parent.claim("parent-task", "worker")

	childSnap, err := h.mgr.InitSwarm(t.Context(), InitSwarmRequest{
		Title:             "Nested Child",
		GoalPurpose:       "Sub-work",
		CoordinatorConvID: parent.convs["worker"],
		ParentSwarmID:     parent.id,
		ParentTaskName:    "parent-task",
		AutoDispatch:      boolPtr(false),
	})
	noErr(t, err)
	child := &swarmFixture{t: t, h: h, mgr: h.mgr, ls: h.ls, id: childSnap.SwarmID, coordConv: parent.convs["worker"], snap: childSnap, convs: map[string]string{RoleCoordinator: parent.convs["worker"]}}
	spawnParked(child, "cw", RoleWorker, "pro-next")
	spawnParked(child, "cv", RoleVerifier, "opus-high")
	child.task("child-task-1", "child work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	child.claim("child-task-1", "cw")
	child.complete("child-task-1", "cw", "cv", "child done")
	h.advance(20 * time.Second)
	child.finish(SwarmStatusCompleted, false)

	parent.report("worker", "parent-task", "parent done")
	parent.review("reviewer", "parent-task", false, "approved")
	parent.resolve("parent-task", "accept", "verified")
	h.advance(20 * time.Second)
	parent.finish(SwarmStatusCompleted, false)

	// 2. Cancelled root and active unfinished root.
	cancelled := finishSimple("conv-cancel", "Cancelled", "Normal", SwarmStatusCancelled)
	active := finishSimple("conv-active", "Active", "Normal", SwarmStatusActive)

	// 3. Remote-parent child root.
	remoteParent := h.initSwarm("conv-rp", "Remote Parent Child", "Normal", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	noErr(t, h.mgr.SetRemoteParentPeer(remoteParent.id, "peer-parent-1"))
	h.advance(10 * time.Second)
	remoteParent.finish(SwarmStatusCompleted, false)

	// 4. Remote-coordinated (replica/remote-origin) root.
	remoteCoord := finishSimple("comlink:peer-1:conv-rc", "Remote Coord", "Normal", SwarmStatusCompleted, func(r *InitSwarmRequest) {
		r.CoordinatorPeer = "peer-remote-1"
	})

	// 5. Explicit decision traffic overrides (replay & stress).
	explicitReplay := h.initSwarm("conv-exp-replay", "Normal Title", "Normal Goal", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	h.mgr.SetSwarmDecisionSource(explicitReplay.id, DecisionTrafficSourceReplay)
	h.advance(10 * time.Second)
	explicitReplay.finish(SwarmStatusCompleted, false)

	explicitStress := h.initSwarm("conv-exp-stress", "Normal Title", "Normal Goal", func(r *InitSwarmRequest) { r.AutoDispatch = boolPtr(false) })
	h.mgr.SetSwarmDecisionSource(explicitStress.id, DecisionTrafficSourceStress)
	h.advance(10 * time.Second)
	explicitStress.finish(SwarmStatusCompleted, false)

	// SpawnMember rightly fails closed (hold:unresolved_facts) on [unclassified] swarms;
	// finish the [unclassified] root directly to preserve the metric-root exclusion check.
	unclassified := h.initSwarm("conv-u1", "Run [unclassified]", "Normal", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	h.advance(30 * time.Second)
	unclassified.finish(SwarmStatusCompleted, false)

	// 6. Tagged/prefixed benchmark, replay, stress, exercise, held-out, unclassified, replica.
	excludedFixtures := []*swarmFixture{
		child, cancelled, active, remoteParent, remoteCoord, explicitReplay, explicitStress,
		finishSimple("conv-b1", "[BENCHMARK-SOAK] run", "Normal", SwarmStatusCompleted),
		finishSimple("conv-r1", "Run [replay]", "Normal", SwarmStatusCompleted),
		finishSimple("conv-s1", "Run [stress]", "Normal", SwarmStatusCompleted),
		finishSimple("conv-e1", "Run [exercise]", "Normal", SwarmStatusCompleted),
		finishSimple("conv-h1", "Run [held-out]", "Normal", SwarmStatusCompleted),
		finishSimple("conv-h2", "Normal", "usage_scope=held_out", SwarmStatusCompleted),
		unclassified,
		finishSimple("conv-rep1", "Run [replica]", "Normal", SwarmStatusCompleted),
		finishSimple("exercise-conv-1", "Normal", "Normal", SwarmStatusCompleted),
		finishSimple("held-out-conv-1", "Normal", "Normal", SwarmStatusCompleted),
		finishSimple("replay-conv-1", "Normal", "Normal", SwarmStatusCompleted),
	}

	// 7. Environment exclusions (benchmark, exercise, unclassified).
	for _, envCase := range []struct{ k, v, tag string }{
		{"NECTERE_JEV_SOURCE", "benchmark", "env-bench"},
		{"NECTERE_JEV_SOURCE", "replay", "env-replay"},
		{"NECTERE_USAGE_SCOPE", "exercise", "env-exercise"},
		{"NECTERE_USAGE_SCOPE", "unclassified", "env-unclassified"},
	} {
		t.Run(envCase.tag, func(t *testing.T) {
			t.Setenv(envCase.k, envCase.v)
			ex := finishSimple("conv-"+envCase.tag, "Normal Title", "Normal Goal", SwarmStatusCompleted)
			if _, ok, err := ReadMetricRoot(t.Context(), h.dir, ex.id, key); err != nil || ok {
				t.Fatalf("%s unexpectedly eligible: ok=%v err=%v", envCase.tag, ok, err)
			}
		})
	}

	// Only the single eligible live parent root should be notified and recovered!
	mu.Lock()
	gotNotified := append([]string(nil), notified...)
	mu.Unlock()
	if len(gotNotified) != 1 || gotNotified[0] != parent.id {
		t.Fatalf("expected only parent %s notified, got %v", parent.id, gotNotified)
	}
	for _, ex := range excludedFixtures {
		if _, ok, err := ReadMetricRoot(t.Context(), h.dir, ex.id, key); err != nil || ok {
			t.Fatalf("excluded swarm %s (%s) returned ok=%v err=%v", ex.id, ex.snap.Title, ok, err)
		}
	}

	var walked []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h.dir, key, func(r metrics.Root) error {
		walked = append(walked, r)
		return nil
	}))
	if len(walked) != 1 {
		t.Fatalf("expected 1 eligible root from WalkMetricRoots, got %d", len(walked))
	}
	if walked[0].Tasks != 1 || walked[0].Accepted != 1 {
		t.Fatalf("parent root counted child tasks: Tasks=%d Accepted=%d, want 1/1", walked[0].Tasks, walked[0].Accepted)
	}

	// 8. Defense-in-depth on read: even if a DB carries a forged metric_root_outcome,
	// ReadMetricRoot rejects unmarked, child, remote-coord, wrong-version, and invalid-sum rows.
	dir2 := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	validOutcome := map[string]any{
		"version": 1, "end_ms": now.Add(time.Minute).UnixMilli(),
		"tasks": 1, "accepted": 1, "elapsed": [4]uint64{1, 0, 0, 0}, "rework": [4]uint64{1, 0, 0, 0},
	}
	writeMetricRootFixtureDB(t, dir2, "unmarked", map[string]any{"swarm_id": "unmarked", "status": SwarmStatusCompleted, "created_at": now}, SwarmStatusCompleted, nil)
	writeMetricRootFixtureDB(t, dir2, "bad-ver", map[string]any{"swarm_id": "bad-ver", "status": SwarmStatusCompleted, "created_at": now, "metric_root_outcome": map[string]any{"version": 99, "end_ms": now.Add(time.Minute).UnixMilli()}}, SwarmStatusCompleted, nil)
	writeMetricRootFixtureDB(t, dir2, "bad-sum", map[string]any{"swarm_id": "bad-sum", "status": SwarmStatusCompleted, "created_at": now, "metric_root_outcome": map[string]any{"version": 1, "end_ms": now.Add(time.Minute).UnixMilli(), "tasks": 1, "accepted": 1, "elapsed": [4]uint64{0, 0, 0, 0}, "rework": [4]uint64{1, 0, 0, 0}}}, SwarmStatusCompleted, nil)
	writeMetricRootFixtureDB(t, dir2, "forged-child", map[string]any{"swarm_id": "forged-child", "status": SwarmStatusCompleted, "created_at": now, "lineage": map[string]any{"parent_swarm_id": "p1", "depth": 1}, "metric_root_outcome": validOutcome}, SwarmStatusCompleted, nil)
	writeMetricRootFixtureDB(t, dir2, "forged-remote", map[string]any{"swarm_id": "forged-remote", "status": SwarmStatusCompleted, "created_at": now, "metric_root_outcome": validOutcome}, SwarmStatusCompleted, map[string]any{"conversation_id": "c1", "comlink_peer": "peer-9"})
	writeMetricRootFixtureDB(t, dir2, "forged-heldout", map[string]any{"swarm_id": "forged-heldout", "title": "[held-out] eval", "status": SwarmStatusCompleted, "created_at": now, "metric_root_outcome": validOutcome}, SwarmStatusCompleted, nil)
	writeMetricRootFixtureDB(t, dir2, "forged-mismatch", map[string]any{"swarm_id": "other-id", "status": SwarmStatusCompleted, "created_at": now, "metric_root_outcome": validOutcome}, SwarmStatusCompleted, nil)

	var gotForged []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), dir2, key, func(r metrics.Root) error {
		gotForged = append(gotForged, r)
		return nil
	}))
	if len(gotForged) != 0 {
		t.Fatalf("forged/ineligible fixtures leaked through WalkMetricRoots: %+v", gotForged)
	}
}

func TestMetricRootsMissingCountsAndPureProjection(t *testing.T) {
	created := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	end := created.Add(20 * time.Minute)
	tClaim := created.Add(time.Minute)
	tFast := tClaim.Add(30 * time.Second)
	tMed := tClaim.Add(2 * time.Minute)
	tSlow := tClaim.Add(6 * time.Minute)
	tBefore := created.Add(-time.Second)
	tAfterEnd := end.Add(time.Second)

	inputs := []metricTaskProjectionInput{
		// Valid fast + known 0 rework (gen 1).
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: &tClaim, ReportedAt: &tFast, UpdatedAt: tFast, Generation: 1, CodeReworkCount: 0, ReworkPresent: true},
		// Valid med + known 0 rework via infra retry (gen 2, infra 1).
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: &tClaim, ReportedAt: &tMed, UpdatedAt: tMed, Generation: 2, InfraRetryCount: 1, CodeReworkCount: 0, ReworkPresent: true},
		// Valid slow + known 1 rework.
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: &tClaim, ReportedAt: &tSlow, UpdatedAt: tSlow, Generation: 2, CodeReworkCount: 1, ReworkPresent: true},
		// Missing ClaimedAt -> Elapsed unknown; known 3 reworks -> Rework[2].
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: nil, ReportedAt: &tFast, UpdatedAt: tFast, Generation: 4, CodeReworkCount: 3, ReworkPresent: true},
		// Inverted timestamps -> Elapsed unknown; missing rework field -> Rework unknown (NEVER 0!).
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: &tFast, ReportedAt: &tClaim, UpdatedAt: tFast, Generation: 1, CodeReworkCount: 0, ReworkPresent: false},
		// UpdatedAt after root end -> Elapsed unknown; unexplained multi-gen 0 rework -> Rework unknown.
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: &tClaim, ReportedAt: &tFast, UpdatedAt: tAfterEnd, Generation: 3, InfraRetryCount: 0, CodeReworkCount: 0, ReworkPresent: true},
		// CreatedAt before root start -> Elapsed unknown; negative rework -> Rework unknown.
		{Status: TaskStatusAccepted, CreatedAt: tBefore, ClaimedAt: &tClaim, ReportedAt: &tFast, UpdatedAt: tFast, Generation: 1, CodeReworkCount: -1, ReworkPresent: true},
		// Zero generation -> Rework unknown; zero elapsed -> Elapsed unknown.
		{Status: TaskStatusAccepted, CreatedAt: created, ClaimedAt: &tClaim, ReportedAt: &tClaim, UpdatedAt: tClaim, Generation: 0, CodeReworkCount: 0, ReworkPresent: true},
		// Non-accepted task -> counted in Tasks only.
		{Status: TaskStatusSkipped, CreatedAt: created, UpdatedAt: tFast},
	}

	out, ok := projectMetricRootOutcome(created, end, inputs)
	if !ok {
		t.Fatal("projectMetricRootOutcome failed on valid inputs")
	}
	if out.Tasks != 9 || out.Accepted != 8 {
		t.Fatalf("Tasks/Accepted = %d/%d, want 9/8", out.Tasks, out.Accepted)
	}
	if out.Elapsed != [4]uint64{1, 1, 1, 5} {
		t.Fatalf("Elapsed = %v, want [1 1 1 5]", out.Elapsed)
	}
	if out.Rework != [4]uint64{2, 1, 1, 4} {
		t.Fatalf("Rework = %v, want [2 1 1 4]", out.Rework)
	}
	k, err := metricRootKey("swm-proj-check", metricTestKey())
	noErr(t, err)
	root := metrics.Root{Key: k, EndMS: out.EndMS, Tasks: out.Tasks, Accepted: out.Accepted, Elapsed: out.Elapsed, Rework: out.Rework}
	noErr(t, root.Validate())

	// Invalid root timestamps rejected.
	if _, ok := projectMetricRootOutcome(time.Time{}, end, inputs); ok {
		t.Fatal("zero CreatedAt accepted")
	}
	if _, ok := projectMetricRootOutcome(end, created, inputs); ok {
		t.Fatal("inverted root timestamps accepted")
	}
}

func TestMetricRootsWalkPagingBusyWALPrunedAndSymlinkSafety(t *testing.T) {
	key := metricTestKey()
	dataDir := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	// Create 70 eligible roots (> metricRootWalkPageSize=64) to exercise multi-page streaming.
	const totalRoots = 70
	for i := range totalRoots {
		id := fmt.Sprintf("swm-page-%03d", i)
		writeMetricRootFixtureDB(t, dataDir, id, map[string]any{
			"swarm_id":   id,
			"status":     SwarmStatusCompleted,
			"created_at": now,
			"metric_root_outcome": map[string]any{
				"version": 1, "end_ms": now.Add(time.Duration(i+1) * time.Second).UnixMilli(),
				"tasks": 1, "accepted": 1,
				"elapsed": [4]uint64{1, 0, 0, 0},
				"rework":  [4]uint64{1, 0, 0, 0},
			},
		}, SwarmStatusCompleted, map[string]any{"conversation_id": "conv-local"})
	}

	seen := make(map[string]bool)
	noErr(t, WalkMetricRoots(t.Context(), dataDir, key, func(r metrics.Root) error {
		if seen[r.Key] {
			t.Fatalf("duplicate key emitted: %s", r.Key)
		}
		seen[r.Key] = true
		return nil
	}))
	if len(seen) != totalRoots {
		t.Fatalf("WalkMetricRoots emitted %d roots across pages, want %d", len(seen), totalRoots)
	}

	// Early stop from emit callback stops streaming immediately.
	stopErr := errors.New("stop early")
	count := 0
	if err := WalkMetricRoots(t.Context(), dataDir, key, func(metrics.Root) error {
		count++
		if count == 3 {
			return stopErr
		}
		return nil
	}); !errors.Is(err, stopErr) || count != 3 {
		t.Fatalf("early stop failed: count=%d err=%v", count, err)
	}

	// Busy WAL / exclusive lock on one DB must NOT stall or hide other roots,
	// must return a sanitized deferred error (no path/ID leak), and recover once unlocked.
	busyID := "swm-page-000"
	busyPath := filepath.Join(dataDir, "swarms", busyID, "nexum.db")
	holder, err := sql.Open("sqlite", busyPath)
	noErr(t, err)
	defer holder.Close()
	_, err = holder.Exec(`PRAGMA journal_mode=WAL`)
	noErr(t, err)
	_, err = holder.Exec(`PRAGMA locking_mode=EXCLUSIVE`)
	noErr(t, err)
	tx, err := holder.BeginTx(t.Context(), nil)
	noErr(t, err)
	_, err = tx.Exec(`UPDATE swarm_meta SET board_seq = board_seq + 1 WHERE swarm_id = ?`, busyID)
	noErr(t, err)

	_, ok, rErr := ReadMetricRoot(t.Context(), dataDir, busyID, key)
	if ok || rErr == nil {
		t.Fatalf("expected deferred error on exclusively locked DB, got ok=%v err=%v", ok, rErr)
	}
	if strings.Contains(rErr.Error(), busyID) || strings.Contains(rErr.Error(), dataDir) {
		t.Fatalf("error leaked sensitive path/ID: %v", rErr)
	}

	var duringBusy int
	wErr := WalkMetricRoots(t.Context(), dataDir, key, func(metrics.Root) error {
		duringBusy++
		return nil
	})
	if wErr == nil {
		t.Fatal("expected deferred error from WalkMetricRoots while one DB is locked")
	}
	if strings.Contains(wErr.Error(), busyID) || strings.Contains(wErr.Error(), dataDir) {
		t.Fatalf("walk error leaked sensitive path/ID: %v", wErr)
	}
	if duringBusy != totalRoots-1 {
		t.Fatalf("WalkMetricRoots emitted %d unlocked roots during lock, want %d", duringBusy, totalRoots-1)
	}

	// Release exclusive lock -> next sweep recovers all 70 roots with nil error.
	noErr(t, tx.Commit())
	_, err = holder.Exec(`PRAGMA locking_mode=NORMAL`)
	noErr(t, err)
	noErr(t, holder.Close())

	afterUnlockRoot, ok, err := ReadMetricRoot(t.Context(), dataDir, busyID, key)
	noErr(t, err)
	if !ok || afterUnlockRoot.Tasks != 1 {
		t.Fatalf("failed to recover after unlock: ok=%v root=%+v", ok, afterUnlockRoot)
	}
	var afterUnlock int
	noErr(t, WalkMetricRoots(t.Context(), dataDir, key, func(metrics.Root) error {
		afterUnlock++
		return nil
	}))
	if afterUnlock != totalRoots {
		t.Fatalf("after unlock emitted %d, want %d", afterUnlock, totalRoots)
	}

	// Pruned source: deleted DB returns (zero, false, nil) without error.
	noErr(t, os.Remove(busyPath))
	if _, ok, err := ReadMetricRoot(t.Context(), dataDir, busyID, key); err != nil || ok {
		t.Fatalf("pruned DB returned ok=%v err=%v", ok, err)
	}

	// Symlink and path traversal refusal.
	targetDB := filepath.Join(dataDir, "swarms", "swm-page-001", "nexum.db")
	symSwarm := filepath.Join(dataDir, "swarms", "swm-sym-db")
	noErr(t, os.MkdirAll(symSwarm, 0o700))
	noErr(t, os.Symlink(targetDB, filepath.Join(symSwarm, "nexum.db")))
	if _, ok, err := ReadMetricRoot(t.Context(), dataDir, "swm-sym-db", key); ok || err == nil {
		t.Fatalf("symlinked nexum.db not refused: ok=%v err=%v", ok, err)
	}
	if _, ok, err := ReadMetricRoot(t.Context(), dataDir, "../escape", key); ok || err == nil {
		t.Fatalf("traversal id not refused: ok=%v err=%v", ok, err)
	}
	symDir := filepath.Join(dataDir, "swarms", "swm-sym-dir")
	noErr(t, os.Symlink(filepath.Join(dataDir, "swarms", "swm-page-001"), symDir))
	if _, ok, err := ReadMetricRoot(t.Context(), dataDir, "swm-sym-dir", key); ok || err == nil {
		t.Fatalf("symlinked swarm dir not refused: ok=%v err=%v", ok, err)
	}

	// WalkMetricRoots skips symlinked entries safely without duplicating target or erroring.
	var safeWalk int
	noErr(t, WalkMetricRoots(t.Context(), dataDir, key, func(metrics.Root) error {
		safeWalk++
		return nil
	}))
	if safeWalk != totalRoots-1 { // minus pruned swm-page-000
		t.Fatalf("WalkMetricRoots after prune+symlinks = %d, want %d", safeWalk, totalRoots-1)
	}

	// Context cancellation honored cleanly.
	cCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := WalkMetricRoots(cCtx, dataDir, key, func(metrics.Root) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("WalkMetricRoots ignored cancel: %v", err)
	}
	if _, _, err := ReadMetricRoot(cCtx, dataDir, "swm-page-001", key); !errors.Is(err, context.Canceled) {
		t.Fatalf("ReadMetricRoot ignored cancel: %v", err)
	}
}

func TestMetricRootsQueueOverflowAndExistingPredictionUnchanged(t *testing.T) {
	enableMetricRootsForTest(t)
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "forecast")
	key := metricTestKey()

	h := newTestHarness(t)
	// Simulate a full nonblocking hint queue (as in metricmemory.Service.Notify).
	hints := make(chan string, 1)
	hints <- "already-full"
	var dropped atomic.Uint64
	h.mgr.SetMetricNotify(func(id string) {
		select {
		case hints <- id:
		default:
			dropped.Add(1)
		}
	})

	f := h.initSwarm("conv-predict", "Prediction parity", "Keep task-elapsed-v1 intact", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f, "worker", RoleWorker, "pro-next")
	spawnParked(f, "reviewer", RoleVerifier, "opus-high")
	for i := range 12 {
		name := fmt.Sprintf("t%d", i)
		f.task(name, "measure", func(r *CreateTaskRequest) { r.ReadOnly = true })
		f.claim(name, "worker")
		f.complete(name, "worker", "reviewer", "ok")
	}
	snap := f.finish(SwarmStatusCompleted, false)

	// 1. Overflowed queue never blocked FinishSwarm and deferred drop was counted.
	if dropped.Load() != 1 {
		t.Fatalf("dropped = %d, want 1", dropped.Load())
	}
	// 2. WalkMetricRoots still recovers the dropped hint cleanly.
	var walked []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), h.dir, key, func(r metrics.Root) error {
		walked = append(walked, r)
		return nil
	}))
	if len(walked) != 1 || walked[0].Tasks != 12 || walked[0].Accepted != 12 {
		t.Fatalf("unexpected walked root after queue overflow: %+v", walked)
	}
	// 3. Existing task-elapsed-v1 prediction room behavior is completely unchanged.
	if events := MemoriaEvents(snap); len(events) != 12 {
		t.Fatalf("MemoriaEvents = %d, want 12", len(events))
	}
	pin, err := memoria.Current(h.mgr.memory.dir, "task-elapsed-v1")
	noErr(t, err)
	if pin == "" {
		t.Fatal("existing task-elapsed-v1 prediction pin missing")
	}

	// 4. Independent of NECTERE_COGITAMUS_MEMORIA: disabling prediction room still captures metric root.
	t.Setenv("NECTERE_COGITAMUS_MEMORIA", "off")
	h2 := newTestHarness(t)
	if h2.mgr.memory != nil {
		t.Fatal("expected prediction memory disabled")
	}
	f2 := h2.initSwarm("conv-no-pred", "Metrics without prediction", "Independent opt-in", func(r *InitSwarmRequest) {
		r.AutoDispatch = boolPtr(false)
	})
	spawnParked(f2, "worker", RoleWorker, "pro-next")
	spawnParked(f2, "reviewer", RoleVerifier, "opus-high")
	f2.task("only", "work", func(r *CreateTaskRequest) { r.ReadOnly = true })
	f2.claim("only", "worker")
	f2.complete("only", "worker", "reviewer", "ok")
	f2.finish(SwarmStatusCompleted, false)

	r2, ok, err := ReadMetricRoot(t.Context(), h2.dir, f2.id, key)
	noErr(t, err)
	if !ok || r2.Tasks != 1 || r2.Accepted != 1 {
		t.Fatalf("metrics capture failed when NECTERE_COGITAMUS_MEMORIA=off: ok=%v root=%+v", ok, r2)
	}
}

func TestMetricRootsImmutableOnlyWithoutSidecar(t *testing.T) {
	key := metricTestKey()
	dataDir := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

	idCold := "swm-cold-wal-clean"
	dbPath := writeMetricRootFixtureDB(t, dataDir, idCold, map[string]any{
		"swarm_id":   idCold,
		"status":     SwarmStatusCompleted,
		"created_at": now,
		"metric_root_outcome": map[string]any{
			"version": 1, "end_ms": now.Add(time.Minute).UnixMilli(),
			"tasks": 1, "accepted": 1,
			"elapsed": [4]uint64{1, 0, 0, 0},
			"rework":  [4]uint64{1, 0, 0, 0},
		},
	}, SwarmStatusCompleted, map[string]any{"conversation_id": "conv-local"})

	// Put DB into WAL mode and close cleanly so WAL header persists with zero sidecars.
	db, err := sql.Open("sqlite", dbPath)
	noErr(t, err)
	_, err = db.Exec(`PRAGMA journal_mode=WAL`)
	noErr(t, err)
	noErr(t, db.Close())

	exists, hasSidecar, err := checkMetricSQLiteFiles(dbPath)
	noErr(t, err)
	if !exists || hasSidecar {
		t.Fatalf("expected clean cold DB without sidecars, got exists=%v hasSidecar=%v", exists, hasSidecar)
	}
	immDSN, err := metricRootSQLiteURI(dbPath, true)
	noErr(t, err)
	if !strings.Contains(immDSN, "immutable=1") {
		t.Fatalf("expected immutable=1 in URI when immutable=true: %s", immDSN)
	}
	mutDSN, err := metricRootSQLiteURI(dbPath, false)
	noErr(t, err)
	if strings.Contains(mutDSN, "immutable=1") {
		t.Fatalf("expected no immutable=1 in URI when immutable=false: %s", mutDSN)
	}

	// Read-only swarm directory proves SQLite immutable=1 does not create -shm/-wal or touch dir.
	swarmDir := filepath.Dir(dbPath)
	noErr(t, os.Chmod(swarmDir, 0o555))
	t.Cleanup(func() { _ = os.Chmod(swarmDir, 0o755) })
	beforeDirInfo, err := os.Stat(swarmDir)
	noErr(t, err)

	var walked []metrics.Root
	noErr(t, WalkMetricRoots(t.Context(), dataDir, key, func(r metrics.Root) error {
		walked = append(walked, r)
		return nil
	}))
	if len(walked) != 1 || walked[0].Tasks != 1 {
		t.Fatalf("WalkMetricRoots on read-only cold WAL dir got %+v", walked)
	}
	afterDirInfo, err := os.Stat(swarmDir)
	noErr(t, err)
	if !beforeDirInfo.ModTime().Equal(afterDirInfo.ModTime()) {
		t.Fatal("WalkMetricRoots modified cold swarm directory mtime")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, statErr := os.Stat(dbPath + suffix); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("WalkMetricRoots left unexpected sidecar %s (err=%v)", suffix, statErr)
		}
	}

	// Restore writable dir and open live WAL transaction: checkMetricSQLiteFiles detects sidecar
	// so immutable=1 is NOT used and live uncommitted/uncheckpointed WAL rows stay readable.
	noErr(t, os.Chmod(swarmDir, 0o755))
	liveDB, err := sql.Open("sqlite", dbPath)
	noErr(t, err)
	defer liveDB.Close()
	_, err = liveDB.Exec(`PRAGMA journal_mode=WAL`)
	noErr(t, err)
	_, err = liveDB.Exec(`UPDATE swarm_meta SET board_seq = board_seq + 1 WHERE swarm_id = ?`, idCold)
	noErr(t, err)

	exists2, hasSidecar2, err := checkMetricSQLiteFiles(dbPath)
	noErr(t, err)
	if !exists2 || !hasSidecar2 {
		t.Fatalf("expected active WAL sidecar detected, got exists=%v hasSidecar=%v", exists2, hasSidecar2)
	}
	gotLive, ok, err := ReadMetricRoot(t.Context(), dataDir, idCold, key)
	noErr(t, err)
	if !ok || gotLive.Tasks != 1 {
		t.Fatalf("ReadMetricRoot with active WAL sidecar failed: ok=%v root=%+v", ok, gotLive)
	}
}

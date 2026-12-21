package swarm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

type sqlTestSink struct {
	mu     sync.Mutex
	events []telemetry.Event
}

func (s *sqlTestSink) Emit(ev telemetry.Event) {
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
}

func (s *sqlTestSink) snapshot() []telemetry.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]telemetry.Event, len(s.events))
	copy(out, s.events)
	return out
}

func newTestSQLStore(t *testing.T, sid string) (*SQLStoreBackend, *sqlStateStore, string) {
	t.Helper()
	baseDir := t.TempDir()
	key := testVaultKey(t)
	backend, err := NewSQLiteFileBackend(baseDir, "sqlite", "", key)
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	swarmDir := filepath.Join(baseDir, sid)
	st, err := NewSwarmStateStore(swarmDir, sid, 0, backend)
	if err != nil {
		t.Fatalf("NewSwarmStateStore: %v", err)
	}
	sqlSt, ok := st.(*sqlStateStore)
	if !ok {
		t.Fatalf("expected *sqlStateStore, got %T", st)
	}
	return backend, sqlSt, swarmDir
}

func TestSQLStateTelemetry_WALFlushAndDBSize(t *testing.T) {
	sid := "swm-sql-tel-basic"
	_, st, swarmDir := newTestSQLStore(t, sid)

	sink := &sqlTestSink{}
	telemetry.Default().SetSink(sink)
	t.Cleanup(func() { telemetry.Default().SetSink(nil) })

	before := telemetry.Default().Nexum.Snapshot()

	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID:     sid,
		Title:       "SQL Telemetry Basic",
		GoalPurpose: "Verify WAL flush latency and DB size buckets",
		Status:      SwarmStatusActive,
		BoardSeq:    1,
		Members: map[string]*MemberRecord{
			"coord": {Name: "coord", Role: RoleCoordinator, ConversationID: "c-coord", State: MemberStateWorking},
			"w1":    {Name: "w1", Role: RoleWorker, ConversationID: "c-w1", State: MemberStateWaiting},
		},
		Tasks: map[string]*TaskRecord{
			"t1": {Name: "t1", Purpose: "Task 1", Status: TaskStatusActive, Assignee: "w1", Generation: 1},
		},
		Accords:   map[string]*AccordRecord{},
		CreatedAt: now,
		UpdatedAt: now,
	}

	// 1. SaveSnapshot -> SaveDirty(All: true)
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	// 2. Empty SaveDirty must NOT record a WAL flush.
	if err := st.SaveDirty(snap, SwarmDirtySet{}); err != nil {
		t.Fatalf("SaveDirty(empty): %v", err)
	}

	// 3. Non-empty SaveDirty.
	snap.BoardSeq = 2
	var dirty SwarmDirtySet
	dirty.MarkMeta()
	dirty.MarkMember("w1")
	if err := st.SaveDirty(snap, dirty); err != nil {
		t.Fatalf("SaveDirty: %v", err)
	}

	// 4. UpdateMemberCursor.
	if err := st.UpdateMemberCursor(snap, "w1", 2, 2); err != nil {
		t.Fatalf("UpdateMemberCursor: %v", err)
	}

	// 5. AppendBoard.
	if err := st.AppendBoard(BoardEntry{
		Seq:       1,
		Timestamp: now,
		Kind:      BoardKindChat,
		Action:    "post",
		Author:    "coord",
		Text:      "hello sql telemetry",
	}); err != nil {
		t.Fatalf("AppendBoard: %v", err)
	}

	// 6. AppendBlackboard.
	if err := st.AppendBlackboard(sid, BlackboardEntry{
		ID:          "bb-sql-tel-1",
		Seq:         1,
		SwarmID:     sid,
		Kind:        BlackboardKindFinding,
		Domain:      "sql",
		Status:      BlackboardStatusOpen,
		Author:      "w1",
		Title:       "Telemetry test",
		Body:        "Checking WAL flush instrumentation",
		EntrySHA256: "abc",
		CreatedAt:   now,
	}); err != nil {
		t.Fatalf("AppendBlackboard: %v", err)
	}

	// Read paths must NOT record WAL flushes.
	if _, err := st.LoadSnapshot(); err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if _, err := st.QueryBoard(BoardPageQuery{Limit: 10}); err != nil {
		t.Fatalf("QueryBoard: %v", err)
	}
	if _, err := st.LoadBlackboard(sid); err != nil {
		t.Fatalf("LoadBlackboard: %v", err)
	}
	if _, err := st.QueryBlackboard(sid, BlackboardQuery{Domain: "sql"}); err != nil {
		t.Fatalf("QueryBlackboard: %v", err)
	}

	after := telemetry.Default().Nexum.Snapshot()
	gotDelta := after.WALFlush.Count - before.WALFlush.Count
	if gotDelta != 5 {
		t.Fatalf("WALFlush.Count delta = %d, want 5", gotDelta)
	}

	if after.DBSizeBuckets["<1MB"] <= before.DBSizeBuckets["<1MB"] {
		t.Fatalf("expected DBSizeBuckets[<1MB] to increase: before=%+v after=%+v",
			before.DBSizeBuckets, after.DBSizeBuckets)
	}

	// Verify emitted Phase 2 events match the 5 write operations.
	events := sink.snapshot()
	var nexumEvents []telemetry.Event
	for _, ev := range events {
		if ev.Component == "nexum" {
			nexumEvents = append(nexumEvents, ev)
		}
	}
	wantActions := []string{
		"wal_save_dirty",
		"wal_save_dirty",
		"wal_update_cursor",
		"wal_append_board",
		"wal_append_blackboard",
	}
	if len(nexumEvents) != len(wantActions) {
		t.Fatalf("emitted nexum events = %d (%+v), want %d", len(nexumEvents), nexumEvents, len(wantActions))
	}
	for i, wantAct := range wantActions {
		if nexumEvents[i].Action != wantAct || nexumEvents[i].Outcome != "ok" {
			t.Errorf("event[%d] = %+v, want Action=%q Outcome=ok", i, nexumEvents[i], wantAct)
		}
	}

	// Verify no path or swarmID leaks in serialized snapshot.
	raw, err := json.Marshal(telemetry.Default().Snapshot())
	if err != nil {
		t.Fatalf("json.Marshal snapshot: %v", err)
	}
	s := string(raw)
	if strings.Contains(s, swarmDir) || strings.Contains(s, sid) || strings.Contains(s, "nexum.db") {
		t.Fatalf("sensitive path or swarmID leaked into telemetry JSON: %s", s)
	}
}

func TestSQLStateTelemetry_IncludesWALSize(t *testing.T) {
	sid := "swm-sql-tel-wal"
	_, st, swarmDir := newTestSQLStore(t, sid)

	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID:     sid,
		Title:       "SQL WAL Size Test",
		GoalPurpose: "Verify nexum.db + nexum.db-wal combined size bucket",
		Status:      SwarmStatusActive,
		Members:     map[string]*MemberRecord{},
		Tasks:       map[string]*TaskRecord{},
		Accords:     map[string]*AccordRecord{},
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	mid := telemetry.Default().Nexum.Snapshot()
	base1To10 := mid.DBSizeBuckets["1-10MB"]

	// Write ~1.3 MiB across board entries without checkpointing so nexum.db stays
	// <1 MiB while nexum.db + nexum.db-wal crosses >= 1 MiB into "1-10MB".
	payload := strings.Repeat("x", 64*1024)
	for seq := uint64(1); seq <= 22; seq++ {
		if err := st.AppendBoard(BoardEntry{
			Seq:       seq,
			Timestamp: now,
			Kind:      BoardKindChat,
			Action:    "post",
			Author:    "coord",
			Text:      payload,
		}); err != nil {
			t.Fatalf("AppendBoard(%d): %v", seq, err)
		}
	}

	dbPath := filepath.Join(swarmDir, "nexum.db")
	dbInfo, err := os.Stat(dbPath)
	if err != nil {
		t.Fatalf("stat nexum.db: %v", err)
	}
	walInfo, err := os.Stat(dbPath + "-wal")
	if err != nil {
		t.Fatalf("stat nexum.db-wal: %v", err)
	}
	if dbInfo.Size() >= 1<<20 {
		t.Fatalf("expected nexum.db alone <1MB to isolate -wal contribution, got %d bytes", dbInfo.Size())
	}
	if dbInfo.Size()+walInfo.Size() < 1<<20 {
		t.Fatalf("expected nexum.db + nexum.db-wal >=1MB, got db=%d wal=%d", dbInfo.Size(), walInfo.Size())
	}

	after := telemetry.Default().Nexum.Snapshot()
	if after.DBSizeBuckets["1-10MB"] != base1To10+1 {
		t.Fatalf("DBSizeBuckets[1-10MB] = %d, want %d (before=%+v after=%+v)",
			after.DBSizeBuckets["1-10MB"], base1To10+1, mid.DBSizeBuckets, after.DBSizeBuckets)
	}
}

func TestSQLStateTelemetry_FlushFailureRecordsError(t *testing.T) {
	sid := "swm-sql-tel-err"
	backend, st, _ := newTestSQLStore(t, sid)

	sink := &sqlTestSink{}
	telemetry.Default().SetSink(sink)
	t.Cleanup(func() { telemetry.Default().SetSink(nil) })

	now := time.Now().UTC().Truncate(time.Millisecond)
	entry := BlackboardEntry{
		ID:          "bb-dup-id",
		Seq:         1,
		SwarmID:     sid,
		Kind:        BlackboardKindFinding,
		Domain:      "sql",
		Status:      BlackboardStatusOpen,
		Author:      "w1",
		Title:       "First",
		Body:        "First entry",
		EntrySHA256: "abc",
		CreatedAt:   now,
	}
	if err := st.AppendBlackboard(sid, entry); err != nil {
		t.Fatalf("first AppendBlackboard: %v", err)
	}

	before := telemetry.Default().Nexum.Snapshot()
	entry.Seq = 2
	err := st.AppendBlackboard(sid, entry)
	if !errors.Is(err, ErrDuplicateBlackboardID) {
		t.Fatalf("expected ErrDuplicateBlackboardID, got %v", err)
	}

	// Also force an error on SaveDirtyWithLease using a closed handle.
	lease, lErr := backend.AcquireSwarmDB(sid, 0)
	if lErr != nil {
		t.Fatalf("AcquireSwarmDB: %v", lErr)
	}
	_ = lease.WriteDB().Close()
	_ = lease.Release()

	snap := &SwarmSnapshot{
		SwarmID: sid,
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{},
		Tasks:   map[string]*TaskRecord{},
		Accords: map[string]*AccordRecord{},
	}
	if sErr := st.SaveDirtyWithLease(lease, snap, SwarmDirtySet{All: true}); sErr == nil {
		t.Fatal("expected SaveDirtyWithLease on closed DB to fail")
	}
	if cErr := st.UpdateMemberCursorWithLease(lease, snap, "w1", 1, 1); cErr == nil {
		t.Fatal("expected UpdateMemberCursorWithLease on closed DB to fail")
	}
	if bErr := st.AppendBoardWithLease(lease, BoardEntry{Seq: 99, Kind: BoardKindChat, Action: "post", Author: "coord"}); bErr == nil {
		t.Fatal("expected AppendBoardWithLease on closed DB to fail")
	}

	after := telemetry.Default().Nexum.Snapshot()
	if got := after.WALFlush.Count - before.WALFlush.Count; got != 4 {
		t.Fatalf("WALFlush.Count delta on errors = %d, want 4", got)
	}

	var errOutcomes int
	for _, ev := range sink.snapshot() {
		if ev.Component == "nexum" && ev.Outcome == "error" {
			errOutcomes++
		}
	}
	if errOutcomes != 4 {
		t.Fatalf("emitted error outcomes = %d, want 4", errOutcomes)
	}
}

func TestSQLStateTelemetry_DisabledEnv(t *testing.T) {
	sid := "swm-sql-tel-disabled"
	_, st, _ := newTestSQLStore(t, sid)

	sink := &sqlTestSink{}
	telemetry.Default().SetSink(sink)
	t.Cleanup(func() { telemetry.Default().SetSink(nil) })

	before := telemetry.Default().Nexum.Snapshot()
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")

	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID: sid,
		Title:   "Disabled Telemetry",
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"w1": {Name: "w1", Role: RoleWorker, ConversationID: "c-w1", State: MemberStateWorking},
		},
		Tasks:     map[string]*TaskRecord{},
		Accords:   map[string]*AccordRecord{},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := st.UpdateMemberCursor(snap, "w1", 1, 1); err != nil {
		t.Fatalf("UpdateMemberCursor: %v", err)
	}
	if err := st.AppendBoard(BoardEntry{Seq: 1, Kind: BoardKindChat, Action: "post", Author: "w1", Text: "hi"}); err != nil {
		t.Fatalf("AppendBoard: %v", err)
	}
	if err := st.AppendBlackboard(sid, BlackboardEntry{
		ID: "bb-dis", Seq: 1, SwarmID: sid, Kind: BlackboardKindFinding,
		Domain: "sql", Status: BlackboardStatusOpen, Author: "w1", Title: "t", Body: "b",
	}); err != nil {
		t.Fatalf("AppendBlackboard: %v", err)
	}

	after := telemetry.Default().Nexum.Snapshot()
	if after.WALFlush.Count != before.WALFlush.Count {
		t.Fatalf("WALFlush.Count changed while disabled: before=%d after=%d",
			before.WALFlush.Count, after.WALFlush.Count)
	}
	if len(sink.snapshot()) != 0 {
		t.Fatalf("expected 0 emitted events while disabled, got %+v", sink.snapshot())
	}
}

func TestSQLStateTelemetry_ConcurrentRace(t *testing.T) {
	sid := "swm-sql-tel-race"
	_, st, _ := newTestSQLStore(t, sid)

	now := time.Now().UTC().Truncate(time.Millisecond)
	snap := &SwarmSnapshot{
		SwarmID: sid,
		Title:   "SQL Telemetry Race",
		Status:  SwarmStatusActive,
		Members: map[string]*MemberRecord{
			"w1": {Name: "w1", Role: RoleWorker, ConversationID: "c-w1", State: MemberStateWorking},
		},
		Tasks:     map[string]*TaskRecord{},
		Accords:   map[string]*AccordRecord{"g1": {GateID: "g1", Phase: nex.AccordPhaseOpen}},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	before := telemetry.Default().Nexum.Snapshot()
	const workers = 8
	const iters = 10

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				seq := uint64(id*iters + i + 1)
				if err := st.AppendBoard(BoardEntry{
					Seq:       seq,
					Timestamp: now,
					Kind:      BoardKindChat,
					Action:    "post",
					Author:    "w1",
					Text:      fmt.Sprintf("msg-%d-%d", id, i),
				}); err != nil {
					errCh <- err
					return
				}
				if err := st.UpdateMemberCursor(snap, "w1", seq, seq); err != nil {
					errCh <- err
					return
				}
				if err := st.AppendBlackboard(sid, BlackboardEntry{
					ID:        fmt.Sprintf("bb-%d-%d", id, i),
					Seq:       seq,
					SwarmID:   sid,
					Kind:      BlackboardKindFinding,
					Domain:    "sql",
					Status:    BlackboardStatusOpen,
					Author:    "w1",
					Title:     "race",
					Body:      "concurrent",
					CreatedAt: now,
				}); err != nil {
					errCh <- err
					return
				}
				_ = telemetry.Default().Snapshot()
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent sql telemetry error: %v", err)
	}

	after := telemetry.Default().Nexum.Snapshot()
	wantDelta := uint64(workers * iters * 3)
	if got := after.WALFlush.Count - before.WALFlush.Count; got != wantDelta {
		t.Fatalf("concurrent WALFlush.Count delta = %d, want %d", got, wantDelta)
	}
	_ = context.Background()
}

func TestSQLTelemetry_FlushDirtyDurationP99AndErrors(t *testing.T) {
	sid := "swm-sql-tel-flush-dirty"
	_, st, _ := newTestSQLStore(t, sid)

	now := time.Now().UTC().Truncate(time.Millisecond)
	ls := &liveSwarm{swarmID: sid, stateStore: st, sqlState: st}
	ls.active.Store(true)
	ls.aggregate.Restore(&SwarmSnapshot{
		SwarmID:     sid,
		Title:       "FlushDirty Telemetry",
		GoalPurpose: "Verify FlushDirty duration/p99 and error telemetry",
		Status:      SwarmStatusActive,
		BoardSeq:    1,
		Members:     map[string]*MemberRecord{"coord": {Name: "coord", Role: RoleCoordinator}},
		Tasks:       map[string]*TaskRecord{"t1": {Name: "t1", Purpose: "task 1", Status: TaskStatusUnclaimed}},
		Accords:     map[string]*AccordRecord{},
		CreatedAt:   now,
		UpdatedAt:   now,
	})

	before := telemetry.Default().Nexum.Snapshot()

	for i := 0; i < 5; i++ {
		ls.mu.Lock()
		ls.dirtySet.MarkMeta()
		ls.dirtySet.MarkTask("t1")
		ls.dirty.Store(true)
		ls.mu.Unlock()
		if err := ls.flushDirtyIfNeeded(true); err != nil {
			t.Fatalf("flushDirtyIfNeeded(%d): %v", i, err)
		}
	}

	// Inject a flush failure and verify FlushDirtyErrors increments alongside FlushDirty.Count.
	ls.mu.Lock()
	ls.stateStore = &hookableStateStore{
		SwarmStateStore: st,
		onSaveDirty: func(*SwarmSnapshot, SwarmDirtySet) error {
			time.Sleep(2 * time.Millisecond)
			return errors.New("simulated flush error")
		},
	}
	ls.dirtySet.MarkTask("t1")
	ls.dirty.Store(true)
	ls.mu.Unlock()
	if err := ls.flushDirtyIfNeeded(true); err == nil {
		t.Fatal("expected simulated flush error")
	}

	after := telemetry.Default().Nexum.Snapshot()
	if got := after.FlushDirty.Count - before.FlushDirty.Count; got != 6 {
		t.Fatalf("FlushDirty.Count delta = %d, want 6", got)
	}
	if got := after.FlushDirtyErrors - before.FlushDirtyErrors; got != 1 {
		t.Fatalf("FlushDirtyErrors delta = %d, want 1", got)
	}
	if after.FlushDirty.MaxNs == 0 || after.FlushDirty.SumNs == 0 || len(after.FlushDirty.Buckets) == 0 {
		t.Fatalf("expected populated FlushDirty duration histogram, got %+v", after.FlushDirty)
	}

	// Disabled telemetry must NOT increment FlushDirty counters.
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "1")
	disabledBefore := telemetry.Default().Nexum.Snapshot()
	ls.mu.Lock()
	ls.stateStore = st
	ls.dirtySet.MarkTask("t1")
	ls.dirty.Store(true)
	ls.mu.Unlock()
	if err := ls.flushDirtyIfNeeded(true); err != nil {
		t.Fatalf("disabled-telemetry flushDirtyIfNeeded: %v", err)
	}
	disabledAfter := telemetry.Default().Nexum.Snapshot()
	if disabledAfter.FlushDirty.Count != disabledBefore.FlushDirty.Count {
		t.Fatalf("FlushDirty.Count changed while telemetry disabled: before=%d after=%d", disabledBefore.FlushDirty.Count, disabledAfter.FlushDirty.Count)
	}
}

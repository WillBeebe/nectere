package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func durableTestSnapshot() *model.SwarmSnapshot {
	return &model.SwarmSnapshot{SwarmID: "child", Status: model.SwarmStatusActive, UpdatedAt: time.Now().UTC(),
		Tasks:   map[string]*model.TaskRecord{"task": {Name: "task", TaskID: "task-id", Status: model.TaskStatusActive, Generation: 1}},
		Members: map[string]*model.MemberRecord{}, Accords: map[string]*model.AccordRecord{}}
}

func TestDurableSnapshotUsesPhysicalPerTreeLeaseAndReopens(t *testing.T) {
	base := t.TempDir()
	key := bytes.Repeat([]byte{1}, 32)
	b, err := backend.NewSQLiteFileBackend(base, "sqlite", "", key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if err := b.BindSwarmDBOwner("child", "root"); err != nil {
		t.Fatal(err)
	}
	s := New(b, "child", 1, "")
	snapshot := durableTestSnapshot()
	if err := s.AppendBoard(model.BoardEntry{Seq: 1, Kind: "system", Text: "claim", Timestamp: snapshot.UpdatedAt}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshotDurably(snapshot); err != nil {
		t.Fatal(err)
	}
	if err := s.SyncBoard(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	b2, err := backend.NewSQLiteFileBackend(base, "sqlite", "", key)
	if err != nil {
		t.Fatal(err)
	}
	defer b2.Close()
	if err := b2.BindSwarmDBOwner("child", "root"); err != nil {
		t.Fatal(err)
	}
	reopened := New(b2, "child", 1, "")
	got, err := reopened.LoadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if got.Tasks["task"].Generation != 1 {
		t.Fatalf("snapshot lost: %+v", got)
	}
	board, err := reopened.ReadBoard(0, 10)
	if err != nil || len(board) != 1 {
		t.Fatalf("board=%+v err=%v", board, err)
	}
}

func TestDurableSnapshotRefusesIncompleteCheckpoint(t *testing.T) {
	b, err := backend.NewSQLiteFileBackend(t.TempDir(), "sqlite", "", bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	s := New(b, "child", 0, "")
	snapshot := durableTestSnapshot()
	if err := s.SaveSnapshotDurably(snapshot); err != nil {
		t.Fatal(err)
	}
	lease, err := b.AcquireSwarmDB("child", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if _, err := lease.WriteDB().Exec(`PRAGMA busy_timeout=1`); err != nil {
		t.Fatal(err)
	}
	tx, err := lease.ReadDB().BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var count int
	if err := tx.QueryRow(`SELECT count(*) FROM swarm_tasks`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	snapshot.Tasks["task"].Generation = 2
	if err := s.SaveSnapshotDurably(snapshot); err == nil || !strings.Contains(err.Error(), "checkpoint incomplete") {
		t.Fatalf("blocked durability was acknowledged: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshotDurably(snapshot); err != nil {
		t.Fatal(err)
	}
}

func TestDurableSnapshotRejectsMemoryDatabase(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	b, err := backend.NewSQLStoreBackend(db, nex.SQLDialectSQLite, bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if err := New(b, "child", 0, "").SaveSnapshotDurably(durableTestSnapshot()); err == nil {
		t.Fatal("in-memory state acknowledged durable persistence")
	}
}

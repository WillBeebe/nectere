// Package flatfile implements the legacy snapshot, board and blackboard persistence format.
package flatfile

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

type Store struct {
	mu                        sync.Mutex
	dir, statePath, boardPath string
	blackboard                *JSONLBlackboardPersistence
}

var (
	_ state.SwarmStateStore       = (*Store)(nil)
	_ state.BlackboardPersistence = (*Store)(nil)
)

func New(swarmDir string) *Store {
	return &Store{
		dir: swarmDir, statePath: filepath.Join(swarmDir, "state.json"),
		boardPath: filepath.Join(swarmDir, "board.jsonl"), blackboard: NewJSONLBlackboardPersistence(filepath.Join(swarmDir, "blackboard.jsonl")),
	}
}
func (s *Store) BackendMode() string { return backend.StoreBackendLocal }
func (s *Store) LoadSnapshot() (*model.SwarmSnapshot, error) {
	if s == nil {
		return nil, errors.New("nil flatFileStateStore")
	}
	s.mu.Lock()
	raw, err := os.ReadFile(s.statePath)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var st model.SwarmSnapshot
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("unmarshal state.json: %w", err)
	}
	state.NormalizeLoadedSnapshot(&st)
	return &st, nil
}
func (s *Store) SaveSnapshot(snap *model.SwarmSnapshot) error {
	if s == nil || snap == nil {
		return errors.New("nil flatFileStateStore or SwarmSnapshot")
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return WriteFileAtomic(s.statePath, raw, true)
}
func (s *Store) SaveDirty(snap *model.SwarmSnapshot, dirty state.SwarmDirtySet) error {
	if dirty.Empty() {
		return nil
	}
	return s.SaveSnapshot(snap)
}
func (s *Store) UpdateMemberCursor(snap *model.SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error {
	if snap == nil {
		return errors.New("flatFileStateStore.UpdateMemberCursor requires non-nil snapshot")
	}
	if mem := snap.Members[memberName]; mem != nil {
		mem.LastReadSeq, mem.LastSeenPromptSeq = lastReadSeq, lastSeenSeq
	}
	return s.SaveSnapshot(snap)
}
func (s *Store) AppendBoard(entry model.BoardEntry) error {
	if s == nil {
		return errors.New("nil flatFileStateStore")
	}
	if entry.Timestamp.IsZero() {
		entry.Timestamp = time.Now().UTC()
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	return appendJSONLLineLocked(&s.mu, s.boardPath, raw)
}

func (s *Store) SyncBoard() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := os.OpenFile(s.boardPath, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
func (s *Store) ReadBoard(sinceSeq uint64, limit int) ([]model.BoardEntry, error) {
	return s.QueryBoard(state.BoardPageQuery{SinceSeq: sinceSeq, Limit: limit})
}
func (s *Store) QueryBoard(q state.BoardPageQuery) ([]model.BoardEntry, error) {
	if s == nil {
		return nil, errors.New("nil flatFileStateStore")
	}
	s.mu.Lock()
	all, err := readJSONLLines[model.BoardEntry](s.boardPath, 4*1024*1024, true, nil)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return state.FilterBoardEntries(all, q), nil
}
func (s *Store) LoadBlackboard(id string) ([]model.BlackboardEntry, error) {
	return s.blackboard.LoadBlackboard(id)
}
func (s *Store) AppendBlackboard(id string, e model.BlackboardEntry) error {
	return s.blackboard.AppendBlackboard(id, e)
}
func (s *Store) QueryBlackboard(id string, q model.BlackboardQuery) ([]model.BlackboardEntry, error) {
	return s.blackboard.QueryBlackboard(id, q)
}

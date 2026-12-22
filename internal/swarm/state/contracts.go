// Package state defines durable swarm projection contracts.
package state

import (
	"errors"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

var ErrDuplicateBlackboardID = errors.New("duplicate blackboard entry id")

type BlackboardPersistence interface {
	LoadBlackboard(swarmID string) ([]model.BlackboardEntry, error)
	AppendBlackboard(swarmID string, entry model.BlackboardEntry) error
	QueryBlackboard(swarmID string, q model.BlackboardQuery) ([]model.BlackboardEntry, error)
}

// SwarmDirtySet tracks row-level dirty entities for a liveSwarm.
type SwarmDirtySet struct {
	All, Meta                                    bool
	Members, CursorMembers, DeletedMembers       map[string]struct{}
	Tasks, DeletedTasks, Accords, DeletedAccords map[string]struct{}
}

func (d SwarmDirtySet) Empty() bool {
	return !d.All && !d.Meta && len(d.Members) == 0 && len(d.CursorMembers) == 0 && len(d.DeletedMembers) == 0 &&
		len(d.Tasks) == 0 && len(d.DeletedTasks) == 0 && len(d.Accords) == 0 && len(d.DeletedAccords) == 0
}
func markDirtySetKey(add *map[string]struct{}, key string, clear ...map[string]struct{}) {
	if key == "" {
		return
	}
	if *add == nil {
		*add = make(map[string]struct{})
	}
	(*add)[key] = struct{}{}
	for _, c := range clear {
		delete(c, key)
	}
}
func (d *SwarmDirtySet) MarkAll()                     { d.All = true }
func (d *SwarmDirtySet) MarkMeta()                    { d.Meta = true }
func (d *SwarmDirtySet) MarkMember(name string)       { markDirtySetKey(&d.Members, name, d.DeletedMembers) }
func (d *SwarmDirtySet) MarkMemberCursor(name string) { markDirtySetKey(&d.CursorMembers, name) }
func (d *SwarmDirtySet) MarkDeletedMember(name string) {
	markDirtySetKey(&d.DeletedMembers, name, d.Members, d.CursorMembers)
}
func (d *SwarmDirtySet) MarkTask(name string)        { markDirtySetKey(&d.Tasks, name, d.DeletedTasks) }
func (d *SwarmDirtySet) MarkDeletedTask(name string) { markDirtySetKey(&d.DeletedTasks, name, d.Tasks) }
func (d *SwarmDirtySet) MarkAccord(gateID string) {
	markDirtySetKey(&d.Accords, gateID, d.DeletedAccords)
}
func (d *SwarmDirtySet) MarkDeletedAccord(gateID string) {
	markDirtySetKey(&d.DeletedAccords, gateID, d.Accords)
}
func (d *SwarmDirtySet) Reset() { *d = SwarmDirtySet{} }

// Merge folds a newer dirty set into d using standard Mark* precedence.
func (d *SwarmDirtySet) Merge(newer SwarmDirtySet) {
	if newer.All {
		d.MarkAll()
	}
	if newer.Meta {
		d.MarkMeta()
	}
	for k := range newer.Members {
		d.MarkMember(k)
	}
	for k := range newer.CursorMembers {
		d.MarkMemberCursor(k)
	}
	for k := range newer.DeletedMembers {
		d.MarkDeletedMember(k)
	}
	for k := range newer.Tasks {
		d.MarkTask(k)
	}
	for k := range newer.DeletedTasks {
		d.MarkDeletedTask(k)
	}
	for k := range newer.Accords {
		d.MarkAccord(k)
	}
	for k := range newer.DeletedAccords {
		d.MarkDeletedAccord(k)
	}
}

// RestoreFailed merges an older failed dirty set back into d without
// overriding newer conflicting transitions (for example, a newer deletion
// keeps precedence over an older upsert of the same entity).
func (d *SwarmDirtySet) RestoreFailed(failed SwarmDirtySet) {
	if failed.All {
		d.All = true
	}
	if failed.Meta {
		d.Meta = true
	}
	restoreKey := func(dst *map[string]struct{}, src, conflict map[string]struct{}) {
		for k := range src {
			if _, blocked := conflict[k]; blocked {
				continue
			}
			if *dst == nil {
				*dst = make(map[string]struct{}, len(src))
			}
			(*dst)[k] = struct{}{}
		}
	}
	restoreKey(&d.Members, failed.Members, d.DeletedMembers)
	restoreKey(&d.CursorMembers, failed.CursorMembers, d.DeletedMembers)
	restoreKey(&d.DeletedMembers, failed.DeletedMembers, d.Members)
	restoreKey(&d.Tasks, failed.Tasks, d.DeletedTasks)
	restoreKey(&d.DeletedTasks, failed.DeletedTasks, d.Tasks)
	restoreKey(&d.Accords, failed.Accords, d.DeletedAccords)
	restoreKey(&d.DeletedAccords, failed.DeletedAccords, d.Accords)
}

type BoardPageQuery struct {
	SinceSeq                                          uint64
	Limit                                             int
	TaskName, Kind, Action, Channel, ThreadID, Intent string
	AccordGateID, Author                              string
	Kinds, Actions                                    []string
	Tail                                              bool
}

type BoardDigestCounts struct {
	ByKind, ByAction, ByKindAction map[string]int
	LatestSeq                      uint64
	Total                          int
}

type SwarmStateStore interface {
	BackendMode() string
	LoadSnapshot() (*model.SwarmSnapshot, error)
	SaveSnapshot(snap *model.SwarmSnapshot) error
	SaveDirty(snap *model.SwarmSnapshot, dirty SwarmDirtySet) error
	UpdateMemberCursor(snap *model.SwarmSnapshot, memberName string, lastReadSeq, lastSeenSeq uint64) error
	AppendBoard(entry model.BoardEntry) error
	ReadBoard(sinceSeq uint64, limit int) ([]model.BoardEntry, error)
	QueryBoard(q BoardPageQuery) ([]model.BoardEntry, error)
	BlackboardPersistence
}

// DurableSnapshotWriter acknowledges only after the snapshot is durably
// recoverable. Coalescible writes retain the existing SaveSnapshot contract.
type DurableSnapshotWriter interface {
	SaveSnapshotDurably(*model.SwarmSnapshot) error
}

// DurableBoardSync is implemented by append-only projections that require an
// explicit flush before acknowledging a durable multi-stage operation.
type DurableBoardSync interface{ SyncBoard() error }

// IndexedBlackboardReader exposes indexed queries without selecting a concrete backend.
type IndexedBlackboardReader interface {
	BlackboardPersistence
	SupportsIndexedBlackboard() bool
}

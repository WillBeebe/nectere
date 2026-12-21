package sqlstore

import (
	"context"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

var _ state.DurableSnapshotWriter = (*Store)(nil)
var _ state.DurableBoardSync = (*Store)(nil)

func (s *Store) SaveSnapshotDurably(snapshot *model.SwarmSnapshot) error {
	return withLeaseVoid(s, func(lease *backend.SwarmDBLease) error {
		if err := s.SaveDirtyWithLease(lease, snapshot, state.SwarmDirtySet{All: true}); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
		defer cancel()
		return lease.SyncStateDurability(ctx)
	})
}

func (s *Store) SyncBoard() error {
	return withLeaseVoid(s, func(lease *backend.SwarmDBLease) error {
		ctx, cancel := context.WithTimeout(context.Background(), sqlStateOpTimeout)
		defer cancel()
		return lease.SyncStateDurability(ctx)
	})
}

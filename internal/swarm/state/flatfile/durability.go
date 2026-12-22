package flatfile

import (
	"encoding/json"
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
)

var _ state.DurableSnapshotWriter = (*Store)(nil)

func (s *Store) SaveSnapshotDurably(snapshot *model.SwarmSnapshot) error {
	if s == nil || snapshot == nil {
		return errors.New("nil durable flat-file snapshot")
	}
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return backend.WriteFileDurably(s.statePath, raw)
}

package lifecycle

import (
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

// Binding and definitive-failure cleanup both change the inputs observed by
// report and settlement. The caller must hold the parent's task reservation.
func (a *Aggregate) SetDelegatedChild(name string, expected TaskVersion, token uint64, child string, attach bool, now time.Time) (bool, error) {
	t, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return false, err
	}
	has := slices.Contains(t.ChildSwarmIDs, child)
	if attach {
		if t.Status != model.TaskStatusActive {
			return false, fmt.Errorf("parent task %q is not active (status=%s)", name, t.Status)
		}
		if has && t.DelegatedChildSwarmID == child {
			return false, nil
		}
		if !has {
			t.ChildSwarmIDs = append(t.ChildSwarmIDs, child)
		}
		t.DelegatedChildSwarmID = child
	} else {
		if !has && t.DelegatedChildSwarmID != child {
			return false, nil
		}
		if t.DelegatedChildSwarmID == child {
			t.DelegatedChildSwarmID = ""
		}
		t.ChildSwarmIDs = slices.DeleteFunc(t.ChildSwarmIDs, func(id string) bool { return id == child })
	}
	t.UpdatedAt = now
	return true, nil
}

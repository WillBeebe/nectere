package swarm

import "github.com/WillBeebe/nectere/internal/swarm/lifecycle"

// A child prune owns the parent's task operation across external teardown. The
// child's signed lineage supplies the generation; a later generation is skipped.
type pruneParentReservation struct {
	parent           *liveSwarm
	taskName, taskID string
	version          lifecycle.TaskVersion
	token            uint64
	owned            bool
}

func (m *Manager) reservePruneParent(node *liveSwarm) (*pruneParentReservation, error) {
	node.mu.RLock()
	var parentID, taskName, taskID string
	var generation uint64
	if node.state != nil && node.state.Lineage != nil {
		lin := node.state.Lineage
		parentID, taskName, taskID, generation = lin.ParentSwarmID, lin.ParentTaskName, lin.ParentTaskID, lin.ParentGeneration
	}
	node.mu.RUnlock()
	if parentID == "" || taskName == "" {
		return nil, nil
	}
	parent, err := m.getLiveShallow(parentID)
	if err != nil || parent == nil {
		return nil, nil
	}
	parent.mu.Lock()
	defer parent.mu.Unlock()
	if parent.state == nil || parent.state.Status != SwarmStatusActive {
		return nil, nil
	}
	task := parent.state.Tasks[taskName]
	if task == nil || task.TaskID != taskID || task.Generation != generation {
		return nil, nil
	}
	token, owned, err := parent.acquireTaskOpLocked(taskName, 0)
	if err != nil {
		return nil, err
	}
	return &pruneParentReservation{parent: parent, taskName: taskName, taskID: taskID, version: lifecycle.VersionOf(task), token: token, owned: owned}, nil
}

func (r *pruneParentReservation) release() {
	if r == nil {
		return
	}
	r.parent.mu.Lock()
	r.parent.releaseTaskOpLocked(r.taskName, r.token, r.owned)
	r.parent.mu.Unlock()
}

func (r *pruneParentReservation) matchesLocked() bool {
	if r == nil || r.parent.state == nil || r.parent.state.Status != SwarmStatusActive || r.parent.aggregate.TaskOperationToken(r.taskName) != r.token {
		return false
	}
	task := r.parent.state.Tasks[r.taskName]
	return r.version.Matches(task) && task.TaskID == r.taskID
}

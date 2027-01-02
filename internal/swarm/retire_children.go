package swarm

import "errors"

// ErrChildCreationRetired tells a planner to decompose the task within its
// current authority. Do not retry as an unrelated root.
var ErrChildCreationRetired = errors.New("nested swarm creation retired: delegate ordinary tasks within the current plan")

// RetireChildCreation is a one-way admission gate for running daemons.
// Existing grants can still return, drain, settle budgets and verify proofs.
func (m *Manager) RetireChildCreation()       { m.childCreationRetired.Store(true) }
func (m *Manager) ChildCreationRetired() bool { return m != nil && m.childCreationRetired.Load() }

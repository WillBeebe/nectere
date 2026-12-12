package lifecycle

import "github.com/WillBeebe/nectere/internal/swarm/model"

type EpochStatusCommand struct {
	Height              uint64
	HeadHash, StateRoot string
}

func ApplyEpochStatus(st *model.SwarmSnapshot, cmd EpochStatusCommand) bool {
	if st == nil || cmd.Height < st.EpochHeight {
		return false
	}
	if cmd.Height > st.EpochHeight {
		st.EpochHeight = cmd.Height
	}
	if cmd.HeadHash != "" {
		st.EpochHead = cmd.HeadHash
	}
	if cmd.StateRoot != "" {
		st.StateRoot = cmd.StateRoot
	}
	return true
}

type TaskAnchorObservation struct {
	Version            TaskVersion
	TaskID, ProtocolID string
}

type TaskAnchorCommand struct {
	TaskName string
	Observed TaskAnchorObservation
	Status   EpochStatusCommand
}

type TaskAnchorResult struct{ MetaChanged, TaskChanged bool }

func ApplyTaskAnchor(st *model.SwarmSnapshot, cmd TaskAnchorCommand) TaskAnchorResult {
	if st == nil {
		return TaskAnchorResult{}
	}
	result := TaskAnchorResult{MetaChanged: ApplyEpochStatus(st, cmd.Status)}
	current := st.Tasks[cmd.TaskName]
	if current != nil && cmd.Observed.Version.Matches(current) && current.TaskID == cmd.Observed.TaskID && current.ProtocolID == cmd.Observed.ProtocolID && cmd.Status.Height > current.EpochHeight {
		current.EpochHeight = cmd.Status.Height
		result.TaskChanged = true
	}
	return result
}

// ObserveTaskAnchor installs a monotonic annotation only on the exact attempt
// that supplied the authority evidence. It does not change protocol lifecycle.
func (a *Aggregate) ObserveTaskAnchor(cmd TaskAnchorCommand) bool {
	current := a.tasks[cmd.TaskName]
	if current == nil || !cmd.Observed.Version.Matches(current) || current.TaskID != cmd.Observed.TaskID || current.ProtocolID != cmd.Observed.ProtocolID || cmd.Status.Height <= current.EpochHeight {
		return false
	}
	current.EpochHeight = cmd.Status.Height
	return true
}

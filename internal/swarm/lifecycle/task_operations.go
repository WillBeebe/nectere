package lifecycle

import (
	"fmt"
	"slices"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

type taskOperation struct {
	token     uint64
	witnesses []string
	hold      string
}

// TaskOperations owns per-task reservations and provisional witness assignments.
// The enclosing aggregate lock serializes all methods so checks and state
// changes remain atomic. No state records, callbacks, or separate locks are kept.
// Its zero value is ready to use.
type TaskOperations struct {
	next   uint64
	byTask map[string]taskOperation
}

func (ops *TaskOperations) Acquire(task string, inherited uint64) (uint64, bool, error) {
	if inherited != 0 {
		if ops.Token(task) != inherited || ops.byTask[task].hold != "" {
			return 0, false, fmt.Errorf("task %q in-flight operation token mismatch", task)
		}
		return inherited, false, nil
	}
	if ops.Token(task) != 0 {
		return 0, false, fmt.Errorf("task %q has another operation already in progress", task)
	}
	ops.next++
	if ops.byTask == nil {
		ops.byTask = make(map[string]taskOperation)
	}
	ops.byTask[task] = taskOperation{token: ops.next}
	return ops.next, true, nil
}

func (ops *TaskOperations) Release(task string, token uint64, owned bool) {
	if owned && token != 0 && ops.Token(task) == token && ops.byTask[task].hold == "" {
		delete(ops.byTask, task)
	}
}
func (ops *TaskOperations) Token(task string) uint64 { return ops.byTask[task].token }
func (ops *TaskOperations) Len() int                 { return len(ops.byTask) }

// Hold retains a reservation across caller cleanup while a durable operation's
// outcome is unresolved. Only reconciliation of that operation may release it.
func (ops *TaskOperations) Hold(task string, token uint64, operationID string) error {
	op := ops.byTask[task]
	if token == 0 || op.token != token || operationID == "" || (op.hold != "" && op.hold != operationID) {
		return fmt.Errorf("task %q durable operation hold mismatch", task)
	}
	op.hold = operationID
	ops.byTask[task] = op
	return nil
}

func (ops *TaskOperations) CompleteHold(task string, token uint64, operationID string) error {
	op := ops.byTask[task]
	if token == 0 || op.token != token || op.hold != operationID || operationID == "" {
		return fmt.Errorf("task %q durable operation hold mismatch", task)
	}
	op.hold = ""
	ops.byTask[task] = op
	return nil
}

func (ops *TaskOperations) HeldOperation(task string) string { return ops.byTask[task].hold }

func (ops *TaskOperations) SetWitnesses(task string, token uint64, witnesses []string) error {
	op := ops.byTask[task]
	if token == 0 || op.token != token {
		return fmt.Errorf("task %q in-flight operation token mismatch", task)
	}
	op.witnesses = slices.Clone(witnesses)
	ops.byTask[task] = op
	return nil
}
func (ops *TaskOperations) ClearWitnesses(task string, token uint64) {
	if op, ok := ops.byTask[task]; ok && op.token == token && op.hold == "" {
		op.witnesses = nil
		ops.byTask[task] = op
	}
}

// ProvisionalWitnessLoads excludes assignments already reflected in task state.
// Returned counters are detached; neither input is retained.
func (ops *TaskOperations) ProvisionalWitnessLoads(tasks map[string]*model.TaskRecord, eligible []string) map[string]int {
	loads := make(map[string]int)
	for name, op := range ops.byTask {
		if task := tasks[name]; task != nil && (task.Status == model.TaskStatusActive || task.Status == model.TaskStatusReported || task.Status == model.TaskStatusReviewed) {
			continue
		}
		for _, witness := range op.witnesses {
			if slices.Contains(eligible, witness) {
				loads[witness]++
			}
		}
	}
	return loads
}

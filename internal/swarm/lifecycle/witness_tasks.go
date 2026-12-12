package lifecycle

import (
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func (a *Aggregate) ApplyWitnessSwap(name string, token uint64, transition WitnessSwapTransition) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, transition.Expected, token)
	if err != nil {
		return nil, err
	}
	next, err := ApplyWitnessSwap(current, transition)
	if err != nil {
		return nil, err
	}
	a.tasks[name] = next
	return model.CloneTask(next), nil
}
func (a *Aggregate) TouchTask(name string, token uint64, expected TaskVersion, now time.Time) (*model.TaskRecord, error) {
	current, err := a.requireTaskVersion(name, expected, token)
	if err != nil {
		return nil, err
	}
	next, err := TouchTask(current, expected, now)
	if err != nil {
		return nil, err
	}
	a.tasks[name] = next
	return model.CloneTask(next), nil
}

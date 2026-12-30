package runtime

import (
	"slices"
	"strings"
	"time"
)

type WakeObservationKind uint8

const (
	WakeDelivered WakeObservationKind = iota + 1
	WakeDeferred
	WakeRateLimited
)

// WakeTaskIdentity preserves a queued wake's task, generation, and review intent
// across coalescing, retries, and journaled host wake delivery.
type WakeTaskIdentity struct {
	TaskName   string `json:"task_name,omitempty"`
	Generation uint64 `json:"generation,omitempty"`
	Review     bool   `json:"review,omitempty"`
}

type WakeObservation struct {
	Enrollment                                     time.Time
	SwarmID, MemberName, ConversationID, ModelEnum string
	Reason, DeliveryKey                            string
	TaskName                                       string             `json:"task_name,omitempty"`
	Tasks                                          []WakeTaskIdentity `json:"tasks,omitempty"`
	Seq                                            uint64
	Generation                                     uint64 `json:"generation,omitempty"`
	Kind                                           WakeObservationKind
	Review                                         bool `json:"review,omitempty"`
	TasksOverflow                                  bool `json:"tasks_overflow,omitempty"`
}

// TaskIdentities returns the deduplicated set of task identities carried by o,
// preserving per-task review flags when coalesced wakes are present in o.Tasks.
func (o WakeObservation) TaskIdentities() []WakeTaskIdentity {
	tn := strings.TrimSpace(o.TaskName)
	if len(o.Tasks) == 0 {
		if tn == "" && !o.Review {
			return nil
		}
		return []WakeTaskIdentity{{TaskName: tn, Generation: o.Generation, Review: o.Review}}
	}
	out := make([]WakeTaskIdentity, 0, len(o.Tasks)+1)
	hasTopTask := false
	hasAnyReview := false
	for _, ti := range o.Tasks {
		ti.TaskName = strings.TrimSpace(ti.TaskName)
		if ti.TaskName == "" && !ti.Review {
			continue
		}
		if tn != "" && ti.TaskName == tn && ti.Generation == o.Generation {
			hasTopTask = true
		}
		if ti.Review {
			hasAnyReview = true
		}
		if !slices.Contains(out, ti) {
			out = append(out, ti)
		}
	}
	if tn != "" && !hasTopTask {
		ti := WakeTaskIdentity{TaskName: tn, Generation: o.Generation, Review: o.Review}
		if !slices.Contains(out, ti) {
			out = append(out, ti)
		}
		if o.Review {
			hasAnyReview = true
		}
	}
	if o.Review && !hasAnyReview {
		out = append(out, WakeTaskIdentity{Review: true})
	}
	return out
}

func (t *wakeTarget) observation(kind WakeObservationKind, reason string) WakeObservation {
	return WakeObservation{
		Kind:           kind,
		SwarmID:        t.swarmID,
		MemberName:     t.memberName,
		ConversationID: t.convID,
		ModelEnum:      t.modelEnum,
		Seq:            t.latestSeq,
		Reason:         reason,
		DeliveryKey:    t.deliveryKey,
		TaskName:       t.taskName,
		Generation:     t.generation,
		Review:         t.review,
		Tasks:          slices.Clone(t.tasks),
		TasksOverflow:  t.tasksOverflow,
	}
}

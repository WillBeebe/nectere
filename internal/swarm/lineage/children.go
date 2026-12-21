package lineage

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

type ChildParentRequest struct{ CoordinatorConvID, ParentTaskName string }
type PreparedParent struct {
	Worker            *model.MemberRecord
	Task              *model.TaskRecord
	Lineage           model.SwarmLineage
	AncestorWitnesses []string
}

// PrepareParent validates the lease and witness lineage without retaining parent state.
func PrepareParent(st *model.SwarmSnapshot, parentSwarmID string, req ChildParentRequest) (*PreparedParent, error) {
	if st.Status != model.SwarmStatusActive {
		return nil, fmt.Errorf("parent swarm %q is not active (status=%s)", parentSwarmID, st.Status)
	}

	var parentWorker *model.MemberRecord
	for _, mem := range st.Members {
		if mem != nil && mem.ConversationID == req.CoordinatorConvID {
			parentWorker = mem
			break
		}
	}
	if parentWorker == nil || parentWorker.State == model.MemberStateKilled {
		return nil, fmt.Errorf("caller conversation %q is not an active member of parent swarm %q", req.CoordinatorConvID, parentSwarmID)
	}
	if parentWorker.Role != model.RoleWorker {
		return nil, fmt.Errorf("only an active leased RoleWorker may sprout a nested child swarm (caller @%s has role=%s)", parentWorker.Name, parentWorker.Role)
	}

	// Cycle check against parent coordinator and ancestor LineageConvIDs.
	var parentLineage model.SwarmLineage
	if st.Lineage != nil {
		parentLineage = *st.Lineage
	}
	if req.CoordinatorConvID == st.CoordinatorConvID || slices.Contains(parentLineage.LineageConvIDs, req.CoordinatorConvID) {
		return nil, fmt.Errorf("recursion cycle rejected: conversation %q already coordinates an ancestor swarm in lineage", req.CoordinatorConvID)
	}

	// Resolve parent task (auto-infer if worker holds exactly 1 active lease).
	var parentTask *model.TaskRecord
	if tn := model.SanitizeName(req.ParentTaskName); tn != "" {
		t := st.Tasks[tn]
		if t == nil {
			t = st.Tasks[strings.TrimSpace(req.ParentTaskName)]
		}
		if t == nil {
			return nil, fmt.Errorf("parent task %q not found in swarm %q", req.ParentTaskName, parentSwarmID)
		}
		if t.Status != model.TaskStatusActive || t.Assignee != parentWorker.Name || t.Lease == nil {
			return nil, fmt.Errorf("parent task %q must be active and leased to @%s (status=%s assignee=@%s)", t.Name, parentWorker.Name, t.Status, t.Assignee)
		}
		parentTask = t
	} else {
		var activeHeld []*model.TaskRecord
		for _, tn := range st.TaskOrder {
			if t := st.Tasks[tn]; t != nil && t.Status == model.TaskStatusActive && t.Assignee == parentWorker.Name && t.Lease != nil {
				activeHeld = append(activeHeld, t)
			}
		}
		if len(activeHeld) != 1 {
			return nil, fmt.Errorf("parent_task_name is required (worker @%s holds %d active tasks in %s)", parentWorker.Name, len(activeHeld), parentSwarmID)
		}
		parentTask = activeHeld[0]
	}

	// Compute ancestor witnesses (both ConversationID and PublicID) and reject witness->descendant reuse.
	ancWitnessSet := make(map[string]struct{}, len(parentLineage.AncestorWitnessIDs)+len(parentTask.RequiredWitnesses)*2)
	var ancWitnesses []string
	addAncWit := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		if _, dup := ancWitnessSet[id]; !dup {
			ancWitnessSet[id] = struct{}{}
			ancWitnesses = append(ancWitnesses, id)
		}
	}
	for _, id := range parentLineage.AncestorWitnessIDs {
		addAncWit(id)
	}
	for _, wn := range parentTask.RequiredWitnesses {
		if wm := st.Members[wn]; wm != nil {
			addAncWit(wm.ConversationID)
			addAncWit(wm.PublicID)
		}
	}
	for _, rv := range parentTask.Reviews {
		addAncWit(rv.WitnessID)
		if wm := st.Members[rv.Witness]; wm != nil {
			addAncWit(wm.ConversationID)
			addAncWit(wm.PublicID)
		}
	}
	if _, blocked := ancWitnessSet[req.CoordinatorConvID]; blocked {
		return nil, fmt.Errorf("cross-tree witness independence violation: ancestor witness conversation %q cannot coordinate child swarm", req.CoordinatorConvID)
	}
	if _, blocked := ancWitnessSet[parentWorker.PublicID]; blocked {
		return nil, fmt.Errorf("cross-tree witness independence violation: ancestor witness public_id %s cannot coordinate child swarm", parentWorker.PublicID)
	}

	return &PreparedParent{model.CloneMember(parentWorker), model.CloneTask(parentTask), *model.CloneSwarmLineage(&parentLineage), slices.Clone(ancWitnesses)}, nil
}

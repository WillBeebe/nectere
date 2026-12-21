package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	lsmodel "github.com/WillBeebe/nectere/v2/internal/lsclient/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/worktree"
	wtmodel "github.com/WillBeebe/nectere/v2/internal/worktree/model"
)

// Assignment checks preserve source compatibility for callers using the facade,
// including custom decoder receiver sets and cross-package record fields.
var (
	_ *TaskRecord                = (*model.TaskRecord)(nil)
	_ *SwarmSnapshot             = (*model.SwarmSnapshot)(nil)
	_ *PendingTaskDep            = (*model.PendingTaskDep)(nil)
	_ *EvidenceProtocolSpec      = (*model.EvidenceProtocolSpec)(nil)
	_ *TaskLifecycleReceipt      = (*model.TaskLifecycleReceipt)(nil)
	_ *SwarmDirtySet             = (*state.SwarmDirtySet)(nil)
	_ *BoardPageQuery            = (*state.BoardPageQuery)(nil)
	_ *lsclient.AskQuestionEntry = (*lsmodel.AskQuestionEntry)(nil)
	_ *worktree.Info             = (*wtmodel.Info)(nil)
)

func TestModelAliasesRetainCustomDecoders(t *testing.T) {
	var dependency PendingTaskDep
	if err := dependency.UnmarshalJSON([]byte(`"task"`)); err != nil || dependency.TaskName != "task" {
		t.Fatalf("dependency alias lost decoder: %+v %v", dependency, err)
	}
	var evidence EvidenceProtocolSpec
	if err := evidence.UnmarshalJSON([]byte(`"task name"`)); err != nil || evidence.TaskName != "task-name" {
		t.Fatalf("evidence alias lost decoder: %+v %v", evidence, err)
	}
}

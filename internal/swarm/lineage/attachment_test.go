package lineage

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func leasedParent() *model.SwarmSnapshot {
	return &model.SwarmSnapshot{SwarmID: "parent", Status: model.SwarmStatusActive, CoordinatorConvID: "coord", TaskOrder: []string{"task"},
		Members: map[string]*model.MemberRecord{"worker": {Name: "worker", Role: model.RoleWorker, State: model.MemberStateWorking, ConversationID: "worker-conv", PublicID: "worker-pub", Permissions: []string{"read"}}, "verifier": {Name: "verifier", Role: model.RoleVerifier, State: model.MemberStateWaiting, ConversationID: "verifier-conv", PublicID: "verifier-pub"}},
		Tasks:   map[string]*model.TaskRecord{"task": {Name: "task", TaskID: "task-id", Status: model.TaskStatusActive, Assignee: "worker", Generation: 2, ProtocolHead: "head", Lease: &nex.TaskLease{TaskID: "task-id", WorkerID: "worker-pub", Generation: 2}, RequiredWitnesses: []string{"verifier"}, OwnedPaths: []string{"pkg"}}},
		Lineage: &model.SwarmLineage{RootSwarmID: "root", PathEnvelope: []string{"pkg"}, LineageConvIDs: []string{"ancestor"}, GrantChain: []model.DelegationGrant{{PathEnvelope: []string{"pkg"}, ParentAuthorityPub: nex.Public{Signing: []byte{1}, Encryption: []byte{2}}}}, DelegationGrant: &model.DelegationGrant{PathEnvelope: []string{"pkg"}, ParentAuthorityPub: nex.Public{Signing: []byte{3}, Encryption: []byte{4}}}}}
}
func attachment(st *model.SwarmSnapshot) ChildAttachment {
	return ChildAttachment{ParentTaskName: "task", ParentTaskID: "task-id", ParentWorker: "worker", RootSwarmID: "root", ChildSwarmID: "child", Version: lifecycle.VersionOf(st.Tasks["task"]), Grant: model.DelegationGrant{RootSwarmID: "root", ParentSwarmID: "parent", ParentTaskID: "task-id", ParentGeneration: 2, ChildSwarmID: "child", DelegatePubID: "worker-pub"}, Now: time.Unix(100, 0).UTC()}
}
func TestPrepareParentLeaseWitnessAndDetachment(t *testing.T) {
	st := leasedParent()
	got, err := PrepareParent(st, "parent", ChildParentRequest{CoordinatorConvID: "worker-conv"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got.AncestorWitnesses, []string{"verifier-conv", "verifier-pub"}) {
		t.Fatalf("witness ancestry=%v", got.AncestorWitnesses)
	}
	got.Worker.Permissions[0] = "write"
	got.Task.OwnedPaths[0] = "other"
	got.Lineage.PathEnvelope[0] = "other"
	got.Lineage.GrantChain[0].PathEnvelope[0] = "other"
	if st.Members["worker"].Permissions[0] != "read" || st.Tasks["task"].OwnedPaths[0] != "pkg" || st.Lineage.PathEnvelope[0] != "pkg" || st.Lineage.GrantChain[0].PathEnvelope[0] != "pkg" {
		t.Fatal("prepare retained mutable aggregate slices")
	}
	for name, mutate := range map[string]func(*model.SwarmSnapshot){"not active": func(s *model.SwarmSnapshot) { s.Status = model.SwarmStatusCancelled }, "no lease": func(s *model.SwarmSnapshot) { s.Tasks["task"].Lease = nil }, "wrong worker": func(s *model.SwarmSnapshot) { s.Tasks["task"].Assignee = "someone" }, "ancestor conversation": func(s *model.SwarmSnapshot) { s.Lineage.LineageConvIDs = []string{"worker-conv"} }, "ancestor public identity": func(s *model.SwarmSnapshot) { s.Lineage.AncestorWitnessIDs = []string{"worker-pub"} }, "multiple leases": func(s *model.SwarmSnapshot) {
		other := model.CloneTask(s.Tasks["task"])
		other.Name = "other"
		s.Tasks["other"] = other
		s.TaskOrder = append(s.TaskOrder, "other")
	}} {
		t.Run(name, func(t *testing.T) {
			s := leasedParent()
			mutate(s)
			if _, err := PrepareParent(s, "parent", ChildParentRequest{CoordinatorConvID: "worker-conv"}); err == nil {
				t.Fatal("accepted invalid parent")
			}
		})
	}
}
func TestPreparedAndAttachedGrantKeysAreDetached(t *testing.T) {
	for _, which := range []string{"prepared", "attached"} {
		t.Run(which, func(t *testing.T) {
			st := leasedParent()
			var lin *model.SwarmLineage
			if which == "prepared" {
				p, err := PrepareParent(st, "parent", ChildParentRequest{CoordinatorConvID: "worker-conv"})
				if err != nil {
					t.Fatal(err)
				}
				lin = &p.Lineage
			} else {
				a, err := AttachChild(st, attachment(st))
				if err != nil {
					t.Fatal(err)
				}
				lin = a.Lineage
			}
			lin.GrantChain[0].ParentAuthorityPub.Signing[0] = 9
			lin.DelegationGrant.ParentAuthorityPub.Encryption[0] = 9
			if st.Lineage.GrantChain[0].ParentAuthorityPub.Signing[0] != 1 || st.Lineage.DelegationGrant.ParentAuthorityPub.Encryption[0] != 4 {
				t.Fatal("detached lineage aliases authority public key bytes")
			}
		})
	}
}
func TestAttachChildFencesAndUniqueDetachedIDs(t *testing.T) {
	st := leasedParent()
	cmd := attachment(st)
	before := model.CloneSwarmSnapshot(st)
	got, err := AttachChild(st, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, st) {
		t.Fatal("AttachChild mutated parent before commit")
	}
	if !slices.Equal(got.Task.ChildSwarmIDs, []string{"child"}) || !slices.Equal(got.Lineage.ChildSwarmIDs, []string{"child"}) || got.Task.DelegatedChildSwarmID != "child" {
		t.Fatalf("attachment=%+v", got)
	}
	st.Tasks["task"], st.Lineage = got.Task, got.Lineage
	twice, err := AttachChild(st, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if len(twice.Task.ChildSwarmIDs) != 1 || len(twice.Lineage.ChildSwarmIDs) != 1 {
		t.Fatal("duplicate child IDs")
	}
	twice.Task.ChildSwarmIDs[0] = "mutated"
	twice.Lineage.ChildSwarmIDs[0] = "mutated"
	if st.Tasks["task"].ChildSwarmIDs[0] != "child" || st.Lineage.ChildSwarmIDs[0] != "child" {
		t.Fatal("attachment retained mutable parent state")
	}
	for name, mutate := range map[string]func(*model.SwarmSnapshot, *ChildAttachment){"generation": func(s *model.SwarmSnapshot, c *ChildAttachment) { s.Tasks["task"].Generation++ }, "head": func(s *model.SwarmSnapshot, c *ChildAttachment) { s.Tasks["task"].ProtocolHead = "new" }, "status": func(s *model.SwarmSnapshot, c *ChildAttachment) { s.Tasks["task"].Status = model.TaskStatusReported }, "lease generation": func(s *model.SwarmSnapshot, c *ChildAttachment) { s.Tasks["task"].Lease.Generation++ }, "lease missing": func(s *model.SwarmSnapshot, c *ChildAttachment) { s.Tasks["task"].Lease = nil }, "grant generation": func(s *model.SwarmSnapshot, c *ChildAttachment) { c.Grant.ParentGeneration++ }, "grant task": func(s *model.SwarmSnapshot, c *ChildAttachment) { c.Grant.ParentTaskID = "other" }, "grant child": func(s *model.SwarmSnapshot, c *ChildAttachment) { c.Grant.ChildSwarmID = "other" }, "parent assignee": func(s *model.SwarmSnapshot, c *ChildAttachment) { s.Tasks["task"].Assignee = "other" }} {
		t.Run(name, func(t *testing.T) {
			s := leasedParent()
			c := attachment(s)
			mutate(s, &c)
			before := model.CloneSwarmSnapshot(s)
			if _, err := AttachChild(s, c); err == nil {
				t.Fatal("accepted stale/mismatched child")
			}
			if !reflect.DeepEqual(before, s) {
				t.Fatal("failed attach mutated parent")
			}
		})
	}
}
func TestAttachRollupRejectsStaleAndDetachesArtifacts(t *testing.T) {
	st := leasedParent()
	task := st.Tasks["task"]
	cmd := RollupAttachment{Version: lifecycle.VersionOf(task), Rollup: model.ChildSwarmProofRollup{ChildSwarmID: "child", ParentTaskID: task.TaskID, ParentGeneration: task.Generation}, RollupRef: nex.ArtifactRef{Digest: "rollup"}, ArchiveRef: nex.ArtifactRef{Digest: "archive"}}
	got, err := AttachRollup(task, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if task.Artifacts != nil || len(task.ChildSwarmIDs) != 0 {
		t.Fatal("rollup mutated original")
	}
	twice, err := AttachRollup(got, cmd)
	if err != nil {
		t.Fatal(err)
	}
	if len(twice.ChildSwarmIDs) != 1 || len(twice.ChildRollupDigests) != 1 {
		t.Fatal("duplicate rollup attachment")
	}
	twice.Artifacts["child_rollup:child"] = nex.ArtifactRef{Digest: "mutated"}
	if got.Artifacts["child_rollup:child"].Digest != "rollup" {
		t.Fatal("shared artifacts map")
	}
	for _, field := range []string{"generation", "head", "status", "parent task", "rollup generation"} {
		t.Run(field, func(t *testing.T) {
			task := model.CloneTask(task)
			c := cmd
			switch field {
			case "generation":
				task.Generation++
			case "head":
				task.ProtocolHead = "new"
			case "status":
				task.Status = model.TaskStatusAccepted
			case "parent task":
				c.Rollup.ParentTaskID = "other"
			case "rollup generation":
				c.Rollup.ParentGeneration++
			}
			if _, err := AttachRollup(task, c); err == nil {
				t.Fatal("accepted stale rollup")
			}
		})
	}
}

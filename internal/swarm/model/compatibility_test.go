package model

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestLegacyDependencyAndEvidenceEncodings(t *testing.T) {
	var dep PendingTaskDep
	if err := json.Unmarshal([]byte(`"upstream"`), &dep); err != nil || dep.TaskName != "upstream" {
		t.Fatalf("shorthand dependency: %+v, %v", dep, err)
	}
	if err := json.Unmarshal([]byte(`{"input":"source","task_name":"upstream","outcome":"accepted","slot":"report"}`), &dep); err != nil {
		t.Fatal(err)
	}
	if dep.Input != "source" || dep.TaskName != "upstream" || dep.Outcome != "accepted" || dep.Slot != "report" {
		t.Fatalf("structured dependency changed: %+v", dep)
	}

	for _, tc := range []struct {
		input, id, protocol, task string
	}{
		{`"` + strings.Repeat("a", 64) + `"`, "proto-aaaaaaaaaaaa", strings.Repeat("a", 64), ""},
		{`"Research / audit"`, "Research---audit", "", "Research---audit"},
		{`{"id":"evidence","protocol_id":"protocol","task_name":"task","expected_head":"head","expected_authority":"authority"}`, "evidence", "protocol", "task"},
	} {
		var evidence EvidenceProtocolSpec
		if err := json.Unmarshal([]byte(tc.input), &evidence); err != nil {
			t.Fatal(err)
		}
		if evidence.ID != tc.id || evidence.ProtocolID != tc.protocol || evidence.TaskName != tc.task {
			t.Fatalf("evidence %s decoded as %+v", tc.input, evidence)
		}
		if strings.HasPrefix(tc.input, "{") && (evidence.ExpectedHead != "head" || evidence.ExpectedAuthority != "authority") {
			t.Fatalf("evidence pins lost: %+v", evidence)
		}
	}
}

func TestSnapshotClonePreservesLifecycleAndOverlayRecords(t *testing.T) {
	const saved = `{
		"swarm_id":"swarm","status":"active","placement_policy":"prefer_mesh","paused":true,"archived":true,
		"members":{"worker":{"name":"worker","role":"worker","worktree":{"repo_root":"/repo","path":"/worktree","uri":"file:///worktree","branch":"branch","base_commit":"base"}}},
		"tasks":{"old":{"name":"old","status":"superseded","generation":3,"heavy_compute":true,
			"superseded_by":["new"],"superseded_from":"previous","bypassed_by_task":"other","bypassed_by_gate":"gate",
			"hold_reason":"review","pre_hold_status":"active","spec_revision":2,"prior_task_ids":["task-v1"],
			"lifecycle_receipt":{"version":1,"swarm_id":"swarm","task_name":"old","task_id":"task-v2",
				"from_status":"active","to_status":"superseded","reason":"replacement","superseded_by":["new"],
				"actor":"coordinator","authority_pub_id":"authority","signature":"signed"}}},
		"accords":{},"attention":[{"id":"question","questions":[{"question":"Proceed?","options":[{"id":"yes","text":"Yes"}],"isMultiSelect":true,"selectedOptionIds":["yes"],"writeInResponse":"Proceed"}]}]
	}`
	var original SwarmSnapshot
	if err := json.Unmarshal([]byte(saved), &original); err != nil {
		t.Fatal(err)
	}
	cloned := CloneSwarmSnapshot(&original)
	if !reflect.DeepEqual(cloned, &original) {
		t.Fatal("snapshot clone dropped persisted state")
	}
	tr := cloned.Tasks["old"]
	if !cloned.Paused || !cloned.Archived || cloned.PlacementPolicy != PlacementPolicyPreferMesh || !tr.HeavyCompute || tr.SpecRevision != 2 || tr.LifecycleReceipt.Signature != "signed" {
		t.Fatal("current lifecycle/overlay fields did not survive decoding and cloning")
	}
	q := cloned.Attention[0].Questions[0]
	if !q.IsMultiSelect || q.SelectedOptionIDs[0] != "yes" || q.WriteInResponse != "Proceed" {
		t.Fatalf("host question wire spelling changed: %+v", q)
	}
	before, err := json.Marshal(&original)
	if err != nil {
		t.Fatal(err)
	}
	copyJSON, err := json.Marshal(cloned)
	if err != nil || string(copyJSON) != string(before) {
		t.Fatalf("clone changed persisted representation: %v", err)
	}
	tr.PriorTaskIDs[0] = "changed"
	tr.SupersededBy[0] = "changed"
	tr.LifecycleReceipt.SupersededBy[0] = "changed"
	cloned.Members["worker"].Worktree.Path = "/changed"
	after, err := json.Marshal(&original)
	if err != nil || string(after) != string(before) {
		t.Fatalf("detached task/worktree mutation changed source snapshot: %v", err)
	}
}

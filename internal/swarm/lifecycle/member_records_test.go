package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func memberOwnerForTest() *Aggregate {
	a := &Aggregate{meta: &model.SwarmSnapshot{Status: model.SwarmStatusActive, BoardSeq: 9}}
	a.RestoreMembers(map[string]*model.MemberRecord{"worker": {Name: "worker", ConversationID: "same-conversation", PublicID: "same-key", State: model.MemberStateWorking, CreatedAt: time.Unix(10, 0)}})
	return a
}
func TestMemberEnrollmentTeardownCannotKillReplacement(t *testing.T) {
	a := memberOwnerForTest()
	prior := a.Member("worker")
	lease, err := a.ReserveEnrollment("worker", prior)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.EnrollMember(&model.MemberRecord{Name: "worker"}, time.Unix(12, 0)); err == nil {
		t.Fatal("published while teardown reserved")
	}
	killed, err := a.FinalizeMemberTeardown(lease, time.Unix(13, 0))
	if err != nil {
		t.Fatal(err)
	}
	if killed.State != model.MemberStateKilled || killed.PendingWakeSeq != 0 {
		t.Fatalf("bad teardown projection: %+v", killed)
	}
	a.ReleaseEnrollment(lease)
	replacement := model.CloneMember(prior)
	replacement.CreatedAt = time.Unix(14, 0)
	installed, err := a.EnrollMember(replacement, time.Unix(14, 0))
	if err != nil {
		t.Fatal(err)
	}
	installed.PublicID = "caller mutation"
	replacement.ConversationID = "caller mutation"
	if current := a.Member("worker"); current.PublicID != prior.PublicID || current.ConversationID != prior.ConversationID || current.LastReadSeq != 9 {
		t.Fatalf("enrollment alias/cursor leak: %+v", current)
	}
	if _, err = a.FinalizeMemberTeardown(lease, time.Unix(15, 0)); err == nil {
		t.Fatal("old teardown killed successor")
	}
	if _, err = a.SwitchMemberModel(MemberModelSwitch{Expected: ObserveEnrollment(prior), Requested: "changed", Now: time.Unix(15, 0)}); err == nil {
		t.Fatal("same-name/conversation/key successor accepted old enrollment command")
	}
}
func TestMemberWorktreeMergeChecksObservedTreeAndDetachesResult(t *testing.T) {
	a := memberOwnerForTest()
	members := a.Members()
	members["worker"].Worktree = &model.WorktreeInfo{Path: "child", Branch: "old"}
	a.RestoreMembers(members)
	before := *a.Member("worker").Worktree
	after := before
	after.MergedCommit = "commit"
	cmd := MemberWorktreeMerge{Expected: ObserveEnrollment(a.Member("worker")), Before: before, After: &after}
	result, err := a.InstallMemberWorktreeMerge(cmd)
	if err != nil {
		t.Fatal(err)
	}
	after.MergedCommit = "changed"
	result.Worktree.MergedCommit = "changed"
	if a.Member("worker").Worktree.MergedCommit != "commit" {
		t.Fatal("worktree result aliases caller")
	}
	if _, err = a.InstallMemberWorktreeMerge(cmd); err == nil {
		t.Fatal("old worktree observation accepted after merge")
	}
}

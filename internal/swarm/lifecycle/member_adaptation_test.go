package lifecycle

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func adaptationFixture() (*Aggregate, *model.MemberRecord, time.Time) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	mem := &model.MemberRecord{Name: "worker", ConversationID: "exec:shared", PublicID: "key", CreatedAt: now, State: model.MemberStateWorking, ModelEnum: "initial", ModelRequested: "initial", LastModelSwitchAt: now, ExecTokenGeneration: 5}
	a := new(Aggregate)
	a.RestoreMembers(map[string]*model.MemberRecord{mem.Name: mem})
	return a, mem, now
}
func TestMemberAdaptationRejectsReplacementAndStaleModelDecision(t *testing.T) {
	a, mem, now := adaptationFixture()
	cmd := AutomaticModelChange{Expected: ObserveMemberModel(mem), Kind: ModelAnneal, Enum: "lower", Requested: "lower", PreviousModel: "initial", Now: now.Add(time.Second)}
	next, err := a.AdaptMemberModel(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if next.AnnealStep != 1 || next.InitialModel != "initial" || next.AnnealedFrom != "initial" {
		t.Fatalf("anneal projection=%+v", next)
	}
	next.ModelEnum = "output mutation"
	if a.Member(mem.Name).ModelEnum != "lower" {
		t.Fatal("adaptation output aliased owner")
	}
	if _, err := a.AdaptMemberModel(cmd); err == nil {
		t.Fatal("stale automatic decision overwrote model")
	}
	current := a.Member(mem.Name)
	reheat := AutomaticModelChange{Expected: ObserveMemberModel(current), Kind: ModelReheat, Enum: "initial", Requested: "initial", BlockGeneration: 7, Now: now.Add(2 * time.Second)}
	reheated, err := a.AdaptMemberModel(reheat)
	if err != nil {
		t.Fatal(err)
	}
	if reheated.AnnealStep != 0 || reheated.AnnealedFrom != "" || reheated.AnnealBlockedGen != 7 || reheated.EscalationRung != 1 {
		t.Fatalf("reheat projection=%+v", reheated)
	}
	replacement := model.CloneMember(reheated)
	replacement.CreatedAt = now.Add(time.Minute)
	a.RestoreMembers(map[string]*model.MemberRecord{replacement.Name: replacement})
	if _, err := a.SetAnnealBlock(ObserveEnrollment(reheated), 0); err == nil {
		t.Fatal("old generation cleared successor anneal fence")
	}
	if _, err := a.SetMemberBucket(ObserveMemberModel(reheated), "stale-bucket"); err == nil {
		t.Fatal("old decision changed replacement bucket")
	}
	if _, err := a.MarkMemberStepAnnealEligible(ObserveEnrollment(reheated)); err == nil {
		t.Fatal("old observation annealed replacement")
	}
}
func TestExecCredentialInstallationIsMonotonicAndDetached(t *testing.T) {
	a, mem, now := adaptationFixture()
	cmd := ExecCredentialInstallation{Expected: ObserveEnrollment(mem), PreviousGeneration: 5, Generation: 6, TokenID: "successor", ExpiresAt: now.Add(time.Hour)}
	next, err := a.InstallExecCredential(cmd)
	if err != nil {
		t.Fatal(err)
	}
	*next.ExecTokenExpiresAt = now
	if !a.Member(mem.Name).ExecTokenExpiresAt.Equal(cmd.ExpiresAt) {
		t.Fatal("expiry output aliases owner")
	}
	if _, err := a.InstallExecCredential(cmd); err == nil {
		t.Fatal("older rotation overwrote successor token")
	}
	replacement := a.Member(mem.Name)
	replacement.CreatedAt = now.Add(time.Second)
	a.RestoreMembers(map[string]*model.MemberRecord{mem.Name: replacement})
	cmd.PreviousGeneration, cmd.Generation = 6, 7
	if _, err := a.InstallExecCredential(cmd); err == nil {
		t.Fatal("old enrollment installed token on replacement")
	}
	if got := a.Member(mem.Name); got.ExecTokenID != "successor" || got.ExecTokenGeneration != 6 {
		t.Fatal("rejected install mutated successor")
	}
}

func TestMemberModelRestorePreservesCountersAndSubscriptionsDetach(t *testing.T) {
	a, mem, now := adaptationFixture()
	mem.FallbackFrom3P = true
	mem.OriginalModel = "third-party"
	mem.AnnealStep = 2
	mem.HorizontalSwitches = 4
	mem.EscalationRung = 3
	a.RestoreMembers(map[string]*model.MemberRecord{mem.Name: mem})
	result, err := a.AdaptMemberModel(AutomaticModelChange{Expected: ObserveMemberModel(mem), Kind: ModelRestore, Enum: "third-party", Requested: "third-party", Now: now.Add(time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if result.FallbackFrom3P || result.OriginalModel != "" || result.AnnealStep != 2 || result.HorizontalSwitches != 4 || result.EscalationRung != 3 {
		t.Fatal("restore altered unrelated model history")
	}
	input := []string{"task:one"}
	result, err = a.ReplaceMemberSubscriptions(ObserveEnrollment(result), input)
	if err != nil {
		t.Fatal(err)
	}
	input[0] = "changed-input"
	result.Subscriptions[0] = "changed-output"
	if a.Member(mem.Name).Subscriptions[0] != "task:one" {
		t.Fatal("subscription boundary retained alias")
	}
}

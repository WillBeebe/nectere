package host

import (
	"context"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"reflect"
	"testing"
)

type fakeClient struct {
	lsclient.API
	calls          []string
	start          lsclient.StartCascadeParams
	send           lsclient.SendMessageParams
	cancelID       string
	killBackground bool
	fresh          bool
}

func (f *fakeClient) StartCascade(_ context.Context, p lsclient.StartCascadeParams) (string, error) {
	f.calls = append(f.calls, "start")
	f.start = p
	return "forked", nil
}
func (f *fakeClient) SendUserCascadeMessage(_ context.Context, p lsclient.SendMessageParams) error {
	f.calls = append(f.calls, "continue")
	f.send = p
	return nil
}
func (f *fakeClient) CancelCascadeInvocation(_ context.Context, id string, bg bool) error {
	f.calls = append(f.calls, "cancel")
	f.cancelID = id
	f.killBackground = bg
	return nil
}
func (f *fakeClient) GetAllCascadeTrajectories(_ context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.calls = append(f.calls, "observe")
	return map[string]lsclient.TrajectorySummary{}, nil
}
func (f *fakeClient) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	f.fresh = true
	return f.GetAllCascadeTrajectories(ctx)
}
func TestAdapterPreservesForkContinueAndCancellationContract(t *testing.T) {
	f := &fakeClient{}
	a := New(f)
	ctx := context.Background()
	start := lsclient.StartCascadeParams{AgentName: "worker", RequestedModel: "MODEL_X", WorkspaceURIs: []string{"file:///work"}, Tags: []string{"nectere", "member:w"}, ForkFromID: "parent", ForkStepIndex: 3, Title: "worker"}
	id, err := a.StartCascade(ctx, start)
	if err != nil || id != "forked" || !reflect.DeepEqual(f.start, start) {
		t.Fatalf("start=%+v err=%v", f.start, err)
	}
	// A parked start has no implicit message; the facade chooses when to continue.
	if !reflect.DeepEqual(f.calls, []string{"start"}) {
		t.Fatalf("parked calls=%v", f.calls)
	}
	send := lsclient.SendMessageParams{CascadeID: id, Prompt: "kickoff", PlanModel: "MODEL_Y", ClientMessageID: "stable-id"}
	if err := a.Continue(ctx, send); err != nil {
		t.Fatal(err)
	}
	if err := a.CancelCascadeInvocation(ctx, id, true); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f.send, send) || f.cancelID != id || !f.killBackground || !reflect.DeepEqual(f.calls, []string{"start", "continue", "cancel"}) {
		t.Fatalf("host contract=%+v", f)
	}
	_, _ = a.GetAllCascadeTrajectoriesFresh(ctx)
	if !f.fresh {
		t.Fatal("fresh capability lost")
	}
}

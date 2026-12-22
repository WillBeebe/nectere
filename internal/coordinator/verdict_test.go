package coordinator

import (
	"context"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestParseGoalGateVerdict(t *testing.T) {
	for _, tc := range []struct {
		reply string
		want  string
	}{
		{`{"verdict":"ACCEPT","assessment":"verified"}`, "ACCEPT"},
		{"```json\n{\"verdict\":\" reject \"}\n```", "REJECT"},
		{`{"verdict":"CONTINUE","reply_to_agent":"Finish the tests"}`, "CONTINUE"},
		{"", ""}, {"ACCEPT", ""}, {"The answer seems fine", ""},
		{`{"verdict":"ACCEPT"`, ""}, {`{}`, ""}, {`{"verdict":null}`, ""},
		{`{"verdict":"APPROVE"}`, ""}, {`{"verdict":true}`, ""},
		{`[{"verdict":"ACCEPT"}]`, ""}, {`{"verdict":"ACCEPT"} trailing prose`, ""},
	} {
		t.Run(tc.reply, func(t *testing.T) {
			got, err := ParseGoalGateVerdict(tc.reply)
			if tc.want == "" {
				if err == nil || got.Verdict != "" {
					t.Fatalf("malformed review produced verdict=%q err=%v", got.Verdict, err)
				}
			} else if err != nil || got.Verdict != tc.want {
				t.Fatalf("verdict=%q err=%v, want %s", got.Verdict, err, tc.want)
			}
		})
	}
}

type malformedReviewLS struct {
	fakeLS
	reply string
}

func (*malformedReviewLS) SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error {
	return nil
}
func (*malformedReviewLS) WaitForConversationFullyIdle(context.Context, string, bool) (bool, error) {
	return false, nil
}
func (f *malformedReviewLS) GetCascadeTrajectory(_ context.Context, cid string) (*lsclient.TrajectorySnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := ""
	if cid == f.coordID {
		reply = f.reply
	}
	return &lsclient.TrajectorySnapshot{CascadeID: cid, LastReply: reply}, nil
}

func TestSupervisor_MalformedReviewCannotAcceptEmptyWork(t *testing.T) {
	for _, reply := range []string{"", "Looks good", `{"verdict":"APPROVE"}`, `{"verdict":`} {
		t.Run(reply, func(t *testing.T) {
			ls := &malformedReviewLS{reply: reply}
			var events []Event
			spec := testCoordSpec(1)
			// Even an explicit accept-on-budget policy cannot turn a parse error
			// into a successfully reviewed result.
			spec.OnBudgetExhausted = schema.BudgetPolicyAccept
			s := NewSupervisor(ls, spec, "run", "pipeline", "goal", nil, func(ev Event) { events = append(events, ev) })
			res, err := s.RunNodeToGoal(t.Context(), NodeExecRequest{
				RunID: "run", NodeConvID: "worker", Prompt: "do work",
				Node: schema.NodeSpec{ID: "task", TimeoutSeconds: 5},
			})
			if err == nil || res.Outcome == nex.TaskAccepted {
				t.Fatalf("empty work accepted: result=%+v err=%v", res, err)
			}
			for _, ev := range events {
				if ev.Kind == "goal_gate_accept" {
					t.Fatalf("malformed review emitted acceptance: %+v", ev)
				}
			}
		})
	}
}
